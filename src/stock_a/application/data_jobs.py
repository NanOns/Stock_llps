"""数据初始化与手动日更的共享计划器和单后台执行协调器。"""

from __future__ import annotations

import gc
import threading
import hashlib
import json
import os
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import TYPE_CHECKING, Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from stock_a.domain import FieldValue
from stock_a.research.entry import _load_calendar
from stock_a.research.entry_context.sessions import CORE_MAX_ACTUAL_LOOKBACK
from stock_a.storage.postgres import data_jobs as data_job_pg
from stock_a.storage.postgres.source_raw import has_applied_migration
from stock_a.storage.postgres import business_reset as business_reset_pg

if TYPE_CHECKING:
    from stock_a.storage.postgres.catalysts import (
        SourceSearchReceipt,
        VerifiedExpectation,
        VerifiedPublicEvidence,
    )


class DataJobError(Exception):
    """数据任务计划或后台执行错误。"""

    def __init__(self, code: str, message: str, *, status: int = 400):
        self.code = code
        self.status = status
        super().__init__(message)


def _r03_stale_missing_metric_days(
    config: Mapping[str, Any],
    *,
    check_days: Sequence[date],
    official_sessions: Sequence[date],
    official_idx: Mapping[date, int],
) -> tuple[set[str], set[str]]:
    """仅识别上游 t-3/t-1 在旧 R03 之后补齐/修订且存在真实非空指标、导致旧 R03 缺 dq5/bd1 的日期。

    短窗口下合法历史不足导致的 dq5/breadth_delta1 全未知不视为过时，避免重复补缺无意义重算。
    """
    if not check_days:
        return set(), set()
    from stock_a.storage.postgres import source_raw as _r03_raw_pg

    t1_by_day: dict[date, date] = {}
    t3_by_day: dict[date, date] = {}
    for d in check_days:
        pos = official_idx.get(d, -1)
        if pos >= 1:
            t1_by_day[d] = official_sessions[pos - 1]
        if pos >= 3:
            t3_by_day[d] = official_sessions[pos - 3]
    all_t1 = sorted(set(t1_by_day.values()))
    all_t3 = sorted(set(t3_by_day.values()))
    all_prog_days = sorted(set(check_days) | set(all_t1) | set(all_t3))

    with _r03_raw_pg._transaction(config, write=False) as (_conn, cur, _scope):
        cur.execute(
            """
            SELECT trade_date,
                   count(*) FILTER (WHERE dq5 IS NOT NULL)::bigint,
                   count(*) FILTER (WHERE breadth_delta1 IS NOT NULL)::bigint
            FROM stock.r03_sector_native_day_facts
            WHERE trade_date = ANY(%s::date[])
            GROUP BY trade_date
            """,
            (list(check_days),),
        )
        known_counts = {
            td: (int(dq5_c or 0), int(bd1_c or 0))
            for td, dq5_c, bd1_c in cur.fetchall()
        }
        zero_dq5_days = [d for d in check_days if known_counts.get(d, (0, 0))[0] == 0]
        zero_bd1_days = [d for d in check_days if known_counts.get(d, (0, 0))[1] == 0]
        if not zero_dq5_days and not zero_bd1_days:
            return set(), set()

        cur.execute(
            """
            SELECT stage_code, target_session, MAX(completed_at)
            FROM stock.data_job_progress
            WHERE target_session = ANY(%s::date[])
              AND stage_code IN ('R03_SECTOR_NATIVE', 'CORE_PROFILE', 'CROSS_SECTION')
              AND status IN ('COMPLETED', 'ALREADY_COMPLETE')
              AND completed_at IS NOT NULL
            GROUP BY stage_code, target_session
            """,
            (all_prog_days,),
        )
        completed_at_map = {
            (str(st), td): ts for st, td, ts in cur.fetchall() if ts is not None
        }
        t3_has_rps5: set[date] = set()
        if zero_dq5_days and all_t3:
            cur.execute(
                """
                SELECT target_session
                FROM stock.source_cross_section_day_facts
                WHERE target_session = ANY(%s::date[])
                  AND rps5 IS NOT NULL
                GROUP BY target_session
                """,
                (all_t3,),
            )
            t3_has_rps5 = {r[0] for r in cur.fetchall()}
        t1_has_ma20: set[date] = set()
        if zero_bd1_days and all_t1:
            cur.execute(
                """
                SELECT target_session
                FROM stock.source_symbol_price_profiles
                WHERE target_session = ANY(%s::date[])
                  AND ma20 IS NOT NULL
                GROUP BY target_session
                """,
                (all_t1,),
            )
            t1_has_ma20 = {r[0] for r in cur.fetchall()}

    stale_dq5: set[str] = set()
    for d in zero_dq5_days:
        t3_d = t3_by_day.get(d)
        if t3_d is None or t3_d not in t3_has_rps5:
            continue
        r03_ts = completed_at_map.get(("R03_SECTOR_NATIVE", d))
        up_ts = max(
            (
                ts
                for ts in (
                    completed_at_map.get(("CORE_PROFILE", t3_d)),
                    completed_at_map.get(("CROSS_SECTION", t3_d)),
                )
                if ts is not None
            ),
            default=None,
        )
        if up_ts is not None and (r03_ts is None or up_ts > r03_ts):
            stale_dq5.add(d.isoformat())

    stale_bd1: set[str] = set()
    for d in zero_bd1_days:
        t1_d = t1_by_day.get(d)
        if t1_d is None or t1_d not in t1_has_ma20:
            continue
        r03_ts = completed_at_map.get(("R03_SECTOR_NATIVE", d))
        up_ts = completed_at_map.get(("CORE_PROFILE", t1_d))
        if up_ts is not None and (r03_ts is None or up_ts > r03_ts):
            stale_bd1.add(d.isoformat())

    return stale_dq5, stale_bd1


def _formal_structure_events_fill_can_skip(
    maturity_day: Mapping[str, Any], completed_readback: Mapping[str, Any]
) -> bool:
    """仅在到期键集合与正式Reader读回均完整时复用结构事件结果。"""
    if (
        maturity_day.get("formal_structure_events_complete") is not True
        or completed_readback.get("status") != "AVAILABLE"
    ):
        return False
    expected_by_table = maturity_day.get("formal_structure_events_expected_rows")
    if not isinstance(expected_by_table, Mapping):
        return False
    expected_rows = expected_by_table.get("stock.formal_structure_first_events")
    readback_rows = completed_readback.get("expected_rows")
    return (
        type(expected_rows) is int
        and expected_rows >= 0
        and type(readback_rows) is int
        and expected_rows >= readback_rows
    )


def _formal_benchmark_m5_fill_can_skip(
    maturity_day: Mapping[str, Any], completed_readback: Mapping[str, Any]
) -> bool:
    """仅在固定基准/M5成熟且正式Reader读回可用（或已证诚实UNKNOWN/NOT_DUE终态）时复用结果。"""
    if maturity_day.get("formal_benchmark_m5_complete") is not True:
        return False
    expected_by_table = maturity_day.get("formal_benchmark_m5_expected_rows")
    required_tables = {
        "stock.formal_forward_benchmark_members",
        "stock.formal_forward_target_outcomes",
        "stock.formal_forward_benchmarks",
        "stock.formal_m5_matched_controls",
        "stock.formal_m5_control_outcomes",
    }
    if (
        not isinstance(expected_by_table, Mapping)
        or set(expected_by_table) != required_tables
        or not all(
            type(expected_by_table[table]) is int and expected_by_table[table] >= 0
            for table in required_tables
        )
    ):
        return False
    rb_status = completed_readback.get("status")
    if rb_status == "AVAILABLE":
        return True
    if rb_status == "NOT_DUE" and not maturity_day.get("due_horizons"):
        return True
    if rb_status == "INCOMPLETE":
        _honest_unknown_benchmark_reasons = {
            "SELF_BASKET_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT",
            "PRIMARY_INDUSTRY_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT",
            "SUPPORT_CONCEPT_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT",
            "T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS",
        }
        benchmarks = completed_readback.get("benchmarks") or ()
        targets = completed_readback.get("target_outcomes") or ()
        outcomes = completed_readback.get("m5_outcomes") or ()
        if (
            completed_readback.get("result_count")
            == expected_by_table["stock.formal_forward_benchmarks"]
            and not any(
                r.get("read_status") in {"INCOMPLETE", "NOT_COMPUTED"}
                for r in (*targets, *outcomes)
            )
            and all(
                r.get("read_status") != "INCOMPLETE"
                or (
                    r.get("outcome_quality") == "UNKNOWN"
                    and bool(
                        set(r.get("reason_codes") or ())
                        & _honest_unknown_benchmark_reasons
                    )
                )
                for r in benchmarks
            )
            and not any(r.get("read_status") == "NOT_COMPUTED" for r in benchmarks)
        ):
            return True
    return False


def _market_breadth_symbol_readback_mismatches(
    expected: Any, actual: Any
) -> tuple[str, ...]:
    """逐代码核对QFQ宽度计算与跨事务PG Reader读取的全部typed值。"""
    fields = (
        "ret1_t",
        "ret1_t_minus_3",
        "positive_t",
        "positive_t_minus_3",
        "delta_indicator",
        "classification",
        "primary_unknown_reason",
        "unknown_reason_detail",
    )
    expected_rows = {row.source_symbol: row for row in getattr(expected, "symbols", ())}
    actual_rows = {row.source_symbol: row for row in getattr(actual, "symbols", ())}
    if not expected_rows or set(expected_rows) != set(actual_rows):
        return ("source_symbol_set",)
    mismatches = set()
    for symbol, expected_row in expected_rows.items():
        actual_row = actual_rows[symbol]
        mismatches.update(
            field
            for field in fields
            if getattr(expected_row, field) != getattr(actual_row, field)
        )
    return tuple(sorted(mismatches))


def _market_breadth_change_readback_mismatches(
    expected: Mapping[str, Any], actual: Mapping[str, Any]
) -> tuple[str, ...]:
    """核对相邻宽度事实的精确身份、集合、计数和有理数。"""
    scalar_fields = (
        "before_session",
        "target_session",
        "before_source_capture_id",
        "target_source_capture_id",
        "before_calendar_id",
        "target_calendar_id",
        "before_calendar_revision",
        "target_calendar_revision",
        "before_contract_version",
        "target_contract_version",
        "before_price_coordinate",
        "target_price_coordinate",
        "comparison_status",
        "reason_code",
        "source_sets_equal",
        "eligible_sets_equal",
        "unknown_sets_equal",
        "unknown_reason_mismatch_count",
        "source_count_before",
        "source_count_target",
        "common_source_count",
        "eligible_count_before",
        "eligible_count_target",
        "common_eligible_count",
        "unknown_count_before",
        "unknown_count_target",
        "breadth_direction",
        "improved_symbol_count",
        "deteriorated_symbol_count",
        "unchanged_symbol_count",
        "unknown_symbol_count",
    )
    mismatches = {
        name for name in scalar_fields if actual.get(name) != expected.get(name)
    }
    for name in ("breadth_before", "breadth_target", "breadth_delta"):
        ratio = expected.get(name)
        numerator = actual.get(f"{name}_numerator")
        denominator = actual.get(f"{name}_denominator")
        if ratio is None:
            if numerator is not None or denominator is not None:
                mismatches.add(name)
            continue
        if (
            not isinstance(ratio, Fraction)
            or numerator is None
            or denominator is None
            or int(numerator) != ratio.numerator
            or int(denominator) != ratio.denominator
        ):
            mismatches.add(name)
    return tuple(sorted(mismatches))


_MAX_SESSION_COUNT = 32767
_MAX_PRICE_HISTORY_SESSIONS = 250
_BAOSTOCK_KNOWN_SECURITY_TYPES = frozenset({"1", "2", "3", "4", "5"})
_BAOSTOCK_SOURCE_BOARDS = frozenset(
    {"MAIN_BOARD", "GEM", "STAR_BOARD", "BEIJING_BOARD"}
)
_BAOSTOCK_SYMBOL_RE = re.compile(r"^(SH|SZ|BJ)\.[0-9]{6}$")
_LIMIT_RESEARCH_STAGE_TABLES = {
    "LIMIT_RESEARCH_EVENTS": "stock.limit_research_event",
    "LIMIT_RESEARCH_DAY": "stock.limit_tracking_day",
    "LIMIT_RESEARCH_OUTCOME": "stock.limit_research_outcome",
}

_STAGE_TABLES = {
    **{stage: (table,) for stage, table in _LIMIT_RESEARCH_STAGE_TABLES.items()},
    "FUND_QUARTER": ("stock.fund_quarter_check",),
    "FUND_CHANGE": ("stock.fund_change_fact",),
    "FUND_VALUATION": ("stock.fund_valuation_day",),
    "SOURCE_BAOSTOCK_PRICES": ("stock.source_raw_daily",),
    "SOURCE_BAOSTOCK_UNIVERSE": (
        "stock.source_baostock_stock_basic",
        "stock.source_baostock_session_directory",
    ),
    "SOURCE_BAOSTOCK_MARKET_INDICES": ("stock.source_market_index_daily",),
    "SOURCE_SECTOR_MEMBERS": (
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    ),
    "CORE_PROFILE": ("stock.source_symbol_price_profiles",),
    "CROSS_SECTION": (
        "stock.source_cross_section_day_facts",
        "stock.source_cross_section_endpoints",
    ),
    "PRICE_LIMITS": ("stock.source_price_limit_day_facts",),
    "LIMIT_UP_LADDER": ("stock.source_limit_up_streak_day_facts",),
    "MARKET_BREADTH": (
        "stock.source_market_breadth_days",
        "stock.source_market_breadth_symbols",
        "stock.source_market_breadth_change_days",
        "stock.r03_formal_market_breadth_facts",
    ),
    "MARKET_PARTICIPATION": (
        "stock.source_market_participation_days",
        "stock.source_market_participation_unknown_reasons",
    ),
    "MARKET_INDICES_ENV": (
        "stock.source_market_index_day_facts",
        "stock.source_market_environment_day_facts",
    ),
    "STATIC_RESEARCH": (
        "stock.source_d0_scenario_day_facts",
        "stock.source_pool_seed_day_facts",
    ),
    "D0_D1": (
        "stock.source_d0_launch_day_facts",
        "stock.source_d1_structure_day_facts",
        "stock.source_d1_material_anchor_day_facts",
        "stock.source_d1_anchor_day_observations",
        "stock.source_research_enrollments",
    ),
    "FOCUS_FORMAL": ("stock.source_d0_formal_admission_day_facts",),
    "D2_LIFECYCLE": (
        "stock.d2_episode_day_states",
        "stock.d2_primary_episode_day_facts",
        "stock.stock_risk_day_facts",
        "stock.stock_priority_day_facts",
        "stock.stock_radar_day_events",
        "stock.stock_near_miss_day_facts",
        "stock.d0_parent_scenario_detail_facts",
    ),
    "FOCUS_RESEARCH_CONTEXT": (
        "stock.source_rule_evaluations",
        "stock.source_t0_early_observation_facts",
    ),
    "SECTOR_PULSE": ("stock.source_sector_cross_period_pulse_facts",),
    "SECTOR_TRANSITION": ("stock.source_sector_pulse_adjacent_transitions",),
    "SECTOR_FOLLOWUP": (
        "stock.source_sector_pulse_followup_facts",
        "stock.source_sector_pulse_cohort_group_facts",
        "stock.source_sector_pulse_cohort_reason_facts",
    ),
    "FORWARD_PATH": ("stock.source_forward_path_facts",),
    "COHORT_STATS": ("stock.source_cohort_group_stats",),
    "FORMAL_FOCUS": ("stock.formal_focus_episode_day_facts",),
    "FORMAL_COHORT": (
        "stock.formal_cohort_evaluations",
        "stock.formal_cohort_event_subrows",
        "stock.formal_research_observations",
    ),
    "FORMAL_BENCHMARK_M5": (
        "stock.formal_forward_benchmark_members",
        "stock.formal_forward_target_outcomes",
        "stock.formal_forward_benchmarks",
        "stock.formal_m5_matched_controls",
        "stock.formal_m5_control_outcomes",
    ),
    "FORMAL_STRUCTURE_EVENTS": ("stock.formal_structure_first_events",),
    "FEP_BASELINE": ("stock.source_fep_baseline_facts",),
    "OBSERVATION_SEGMENTS": ("stock.source_research_observation_segment_days",),
    "RPS_PULSE_GROUPS": ("stock.source_rps_pulse_t0_change_facts",),
}
_R03_TABLE_BY_MODULE: dict[str, str] = {
    "R03_SECTOR_NATIVE": "stock.r03_sector_native_day_facts",
    "R03_SECTOR_ROTATION": "stock.r03_sector_rotation_board_day_facts",
    "R03_SECTOR_OVERLAP": "stock.r03_sector_overlap_clusters",
    "R03_SECTOR_LOO": "stock.r03_sector_loo_support_facts",
}
from stock_a.application.data_jobs_exdiv import _DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD


def _validated_baostock_symbol(value: Any, *, label: str) -> str:
    from stock_a.storage.postgres.baostock_universe import normalize_baostock_symbol

    parsed = normalize_baostock_symbol(value)
    if parsed is None:
        raise DataJobError(
            "BAOSTOCK_RESPONSE_SYMBOL_INVALID", f"{label}证券代码无法规范化"
        )
    return parsed[0]


def _validate_basic_catalog_response(rows: Any) -> tuple[str, ...]:
    """按响应字段合同独立核验本次主资料响应键，不推断权威在市总量。"""
    if not isinstance(rows, (tuple, list)) or not rows:
        raise DataJobError(
            "BAOSTOCK_STOCK_BASIC_RESPONSE_EMPTY", "BaoStock基本资料成功响应为空"
        )
    symbols = []
    required_fields = ("code", "code_name", "ipoDate", "outDate", "type", "status")
    for row in rows:
        if not isinstance(row, Mapping) or any(
            name not in row for name in required_fields
        ):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_RESPONSE_FIELDS_INVALID",
                "BaoStock基本资料行缺少SDK响应合同字段",
            )
        symbol = _validated_baostock_symbol(row.get("code"), label="基本资料")
        if not isinstance(row.get("code_name"), str):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_NAME_INVALID", f"{symbol}证券名称字段类型无效"
            )
        if str(row.get("type") or "").strip() not in _BAOSTOCK_KNOWN_SECURITY_TYPES:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_TYPE_INVALID", f"{symbol}证券类型代码无效"
            )
        if str(row.get("status") or "").strip() not in {"0", "1"}:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_STATUS_INVALID", f"{symbol}上市状态代码无效"
            )
        ipo_text = str(row.get("ipoDate") or "").strip()
        out_text = str(row.get("outDate") or "").strip()
        dates = []
        for text in (ipo_text, out_text):
            if not text:
                dates.append(None)
                continue
            try:
                parsed_date = date.fromisoformat(text)
            except ValueError as error:
                raise DataJobError(
                    "BAOSTOCK_STOCK_BASIC_DATE_INVALID",
                    f"{symbol}上市或退市日期格式无效",
                ) from error
            if parsed_date.isoformat() != text:
                raise DataJobError(
                    "BAOSTOCK_STOCK_BASIC_DATE_INVALID",
                    f"{symbol}上市或退市日期格式无效",
                )
            dates.append(parsed_date)
        if dates[0] is not None and dates[1] is not None and dates[1] < dates[0]:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_DATE_ORDER_INVALID",
                f"{symbol}退市日期早于上市日期",
            )
        symbols.append(symbol)
    if len(symbols) != len(set(symbols)):
        raise DataJobError(
            "BAOSTOCK_STOCK_BASIC_DUPLICATE_SYMBOL", "基本资料响应含重复证券代码"
        )
    return tuple(sorted(symbols))


def _validate_session_directory_response(
    rows_by_session: Any, *, requested_sessions: Sequence[date]
) -> dict[date, tuple[tuple[str, str], ...]]:
    """要求逐日响应键完整、每个官方会话有成员且身份/交易状态有效。"""
    if not isinstance(rows_by_session, Mapping):
        raise DataJobError(
            "BAOSTOCK_SESSION_DIRECTORY_RESPONSE_INVALID", "逐日名录响应不是按会话分组"
        )
    expected_keys = {session.isoformat() for session in requested_sessions}
    if set(rows_by_session) != expected_keys:
        raise DataJobError(
            "BAOSTOCK_SESSION_DIRECTORY_DATES_INCOMPLETE",
            "逐日名录响应会话键与本次官方请求范围不一致",
        )
    normalized: dict[date, tuple[tuple[str, str], ...]] = {}
    for session in requested_sessions:
        rows = rows_by_session[session.isoformat()]
        if not isinstance(rows, (tuple, list)) or not rows:
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_DAY_EMPTY",
                f"{session.isoformat()}逐日名录成功响应为空",
            )
        members: list[tuple[str, str]] = []
        for row in rows:
            if (
                not isinstance(row, Mapping)
                or any(name not in row for name in ("code", "tradeStatus", "code_name"))
                or not isinstance(row.get("code_name"), str)
            ):
                raise DataJobError(
                    "BAOSTOCK_SESSION_DIRECTORY_FIELDS_INVALID",
                    f"{session.isoformat()}名录行缺少必需字段",
                )
            symbol = _validated_baostock_symbol(row.get("code"), label="逐日名录")
            status = str(row.get("tradeStatus") or "").strip()
            if status not in {"0", "1"}:
                raise DataJobError(
                    "BAOSTOCK_SESSION_DIRECTORY_STATUS_INVALID",
                    f"{session.isoformat()} {symbol}交易状态无效",
                )
            members.append((symbol, "TRADING" if status == "1" else "SUSPENDED"))
        if len({symbol for symbol, _ in members}) != len(members):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_DUPLICATE_SYMBOL",
                f"{session.isoformat()}逐日名录存在重复证券代码",
            )
        normalized[session] = tuple(sorted(members))
    return normalized


def _basic_cache_rows_valid(rows: Any) -> bool:
    """复用主资料实际消费者合同决定缓存准入。"""
    try:
        _validate_basic_catalog_response(rows)
    except DataJobError:
        return False
    return True


def _directory_cache_rows_valid(day: str, rows: Any) -> bool:
    """复用逐日名录实际消费者合同决定缓存准入。"""
    try:
        session = date.fromisoformat(day)
        _validate_session_directory_response({day: rows}, requested_sessions=(session,))
    except (DataJobError, ValueError):
        return False
    return True


def _index_decimal(value: Any, *, field: str, required: bool) -> Decimal | None:
    if value is None or isinstance(value, bool) or not str(value).strip():
        if required:
            raise DataJobError(
                "BAOSTOCK_INDEX_FIELD_MISSING", f"指数响应缺少必需数值字段{field}"
            )
        return None
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as error:
        raise DataJobError(
            "BAOSTOCK_INDEX_FIELD_INVALID", f"指数响应数值字段{field}格式无效"
        ) from error
    if not parsed.is_finite():
        raise DataJobError(
            "BAOSTOCK_INDEX_FIELD_INVALID", f"指数响应数值字段{field}不是有限值"
        )
    return parsed


_STAGE_ORDER = {
    "BUSINESS_RESET": 1,
    "SOURCE_BAOSTOCK_PRICES": 1,
    "SOURCE_BAOSTOCK_UNIVERSE": 1,
    "SOURCE_BAOSTOCK_MARKET_INDICES": 1,
    "FUND_QUARTER": 2,
    "FUND_CHANGE": 2,
    "FUND_VALUATION": 2,
    "SOURCE_SECTOR_MEMBERS": 2,
    "PRICE_LIMITS": 2,
    "LIMIT_UP_LADDER": 3,
    "LIMIT_RESEARCH_EVENTS": 3,
    "LIMIT_RESEARCH_DAY": 3,
    "LIMIT_RESEARCH_OUTCOME": 3,
    "CROSS_SECTION": 3,
    "MARKET_BREADTH": 3,
    "CORE_PROFILE": 4,
    "MARKET_PARTICIPATION": 5,
    "MARKET_INDICES_ENV": 6,
    "D0_D1": 6,
    "STATIC_RESEARCH": 7,
    "FOCUS_FORMAL": 8,
    "FOCUS_RESEARCH_CONTEXT": 8,
    "SECTOR_PULSE": 9,
    "R03_SECTOR_NATIVE": 9,
    "SECTOR_TRANSITION": 10,
    "R03_SECTOR_ROTATION": 10,
    "R03_SECTOR_OVERLAP": 10,
    "SECTOR_FOLLOWUP": 11,
    "R03_SECTOR_LOO": 11,
    "D2_LIFECYCLE": 12,
    "FORWARD_PATH": 12,
    "COHORT_STATS": 13,
    "FORMAL_FOCUS": 14,
    "FORMAL_COHORT": 15,
    "FORMAL_BENCHMARK_M5": 16,
    "FORMAL_STRUCTURE_EVENTS": 17,
    "FEP_BASELINE": 18,
    "OBSERVATION_SEGMENTS": 19,
    "RPS_PULSE_GROUPS": 20,
}
_RAW_JOB_SCOPE = "STOCK_A_R08_BIZ08_DATA_JOB_RAW_IMPORT_R1"

_MODULES = {
    "BAOSTOCK_PRICES": ("SOURCE", "BaoStock股票日线价格", True, True),
    "BAOSTOCK_UNIVERSE": ("SOURCE", "BaoStock证券主资料与逐日名录", True, True),
    "BAOSTOCK_MARKET_INDICES": ("SOURCE", "BaoStock通用参考指数日线", True, True),
    "TDX_SECTOR_MEMBERS": ("SOURCE", "行业与GN概念成员来源", True, True),
    "CORE_PROFILE": ("BASE", "Core / Profile", True, True),
    "CROSS_SECTION": ("BASE", "全市场横截面10因子", True, True),
    "PRICE_LIMITS": ("BASE", "涨跌停限价", True, True),
    "LIMIT_UP_LADDER": ("BASE", "连板梯队", True, True),
    "MARKET_BREADTH": ("BASE", "市场宽度", True, True),
    "MARKET_PARTICIPATION": ("BASE", "成交参与", True, True),
    "MARKET_INDICES_ENV": ("BASE", "参考指数因子与市场复合环境", True, True),
    "D0": ("RESEARCH", "D0 / Seed研究", True, True),
    "D1": ("RESEARCH", "D1结构与材料变化", True, True),
    "FOCUS_FORMAL": ("RESEARCH", "Focus正式准入", True, True),
    "SECTOR_PULSE": ("RESEARCH", "行业 / GN概念PULSE", True, True),
    "SECTOR_TRANSITION": ("RESEARCH", "行业 / GN概念相邻变化", True, True),
    "SECTOR_FOLLOWUP": ("RESEARCH", "板块跨日跟踪", True, True),
    "R03_SECTOR_NATIVE": ("RESEARCH", "R03正式板块Native与资格", True, True),
    "R03_SECTOR_ROTATION": ("RESEARCH", "R03正式Rotation生命周期", True, True),
    "R03_SECTOR_OVERLAP": ("RESEARCH", "R03正式Overlap簇与代表", True, True),
    "R03_SECTOR_LOO": ("RESEARCH", "R03正式LOO与支持板块", True, True),
    "D2_LIFECYCLE": ("RESEARCH", "R04正式D2生命周期与风险排序", True, True),
    "FORWARD_PATH": ("RESEARCH", "Forward路径", True, True),
    "COHORT_STATS": ("RESEARCH", "Cohort分组统计", True, True),
    "FORMAL_FOCUS": ("RESEARCH", "R05正式Focus自动跟踪", True, True),
    "FORMAL_COHORT": ("RESEARCH", "R05正式13规则Cohort与T0登记", True, True),
    "FORMAL_BENCHMARK_M5": ("RESEARCH", "R05固定基准与M5对照", True, True),
    "FORMAL_STRUCTURE_EVENTS": ("RESEARCH", "R05原T0结构首事件", True, True),
    "FEP_BASELINE": ("RESEARCH", "FEP条件基线", True, True),
    "OBSERVATION_SEGMENTS": ("RESEARCH", "观察持续分段", True, True),
    "RPS_PULSE_GROUPS": ("RESEARCH", "RPS位次变化×板块PULSE分组", True, True),
}
_ALL_SOURCE_MODULES = frozenset(
    {
        "BAOSTOCK_PRICES",
        "BAOSTOCK_UNIVERSE",
        "BAOSTOCK_MARKET_INDICES",
        "TDX_SECTOR_MEMBERS",
    }
)
_ALL_BASE_MODULES = tuple(
    code
    for code, (layer, _label, impl, avail) in _MODULES.items()
    if layer == "BASE" and impl and avail
)
_ALL_RESEARCH_MODULES = tuple(
    code
    for code, (layer, _label, impl, avail) in _MODULES.items()
    if layer == "RESEARCH" and impl and avail
)
_ALL_SOURCE_MODULES_ORDERED = tuple(
    code
    for code, (layer, _label, impl, avail) in _MODULES.items()
    if layer == "SOURCE" and impl and avail
)
_MODULE_ORDER = tuple(_MODULES.keys())
_MODULE_DIRECT_DOWNSTREAM: dict[str, tuple[str, ...]] = {
    "PRICE_LIMITS": ("LIMIT_UP_LADDER", "CROSS_SECTION", "D0", "D1"),
    "LIMIT_UP_LADDER": ("MARKET_BREADTH", "D0"),
    "MARKET_BREADTH": ("MARKET_INDICES_ENV", "R03_SECTOR_NATIVE"),
    "MARKET_INDICES_ENV": ("R03_SECTOR_NATIVE", "D2_LIFECYCLE"),
    "CROSS_SECTION": (
        "CORE_PROFILE",
        "D0",
        "D1",
        "FOCUS_FORMAL",
        "SECTOR_PULSE",
        "R03_SECTOR_NATIVE",
        "D2_LIFECYCLE",
        "RPS_PULSE_GROUPS",
    ),
    "CORE_PROFILE": (
        "MARKET_BREADTH",
        "MARKET_PARTICIPATION",
        "D0",
        "D1",
        "FOCUS_FORMAL",
        "R03_SECTOR_NATIVE",
        "D2_LIFECYCLE",
    ),
    "MARKET_PARTICIPATION": (),
    "D0": (
        "D1",
        "FOCUS_FORMAL",
        "R03_SECTOR_NATIVE",
        "D2_LIFECYCLE",
        "FORWARD_PATH",
        "COHORT_STATS",
        "FORMAL_COHORT",
        "OBSERVATION_SEGMENTS",
        "RPS_PULSE_GROUPS",
    ),
    "D1": (
        "FOCUS_FORMAL",
        "D2_LIFECYCLE",
        "FORMAL_COHORT",
        "FORMAL_STRUCTURE_EVENTS",
        "OBSERVATION_SEGMENTS",
    ),
    "FOCUS_FORMAL": (
        "D2_LIFECYCLE",
        "COHORT_STATS",
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "OBSERVATION_SEGMENTS",
        "RPS_PULSE_GROUPS",
    ),
    "SECTOR_PULSE": (
        "FOCUS_FORMAL",
        "SECTOR_TRANSITION",
        "SECTOR_FOLLOWUP",
        "RPS_PULSE_GROUPS",
    ),
    "SECTOR_TRANSITION": ("FOCUS_FORMAL", "SECTOR_FOLLOWUP"),
    "SECTOR_FOLLOWUP": (),
    "R03_SECTOR_NATIVE": (
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
        "D2_LIFECYCLE",
    ),
    "R03_SECTOR_ROTATION": ("R03_SECTOR_OVERLAP", "R03_SECTOR_LOO", "D2_LIFECYCLE"),
    "R03_SECTOR_OVERLAP": ("R03_SECTOR_LOO",),
    "R03_SECTOR_LOO": (
        "D2_LIFECYCLE",
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "FORMAL_BENCHMARK_M5",
    ),
    "D2_LIFECYCLE": (
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "FORMAL_STRUCTURE_EVENTS",
        "FEP_BASELINE",
        "OBSERVATION_SEGMENTS",
    ),
    "FORWARD_PATH": ("COHORT_STATS", "FEP_BASELINE"),
    "COHORT_STATS": ("FEP_BASELINE",),
    "FORMAL_FOCUS": (),
    "FORMAL_COHORT": ("FORMAL_BENCHMARK_M5", "FORMAL_STRUCTURE_EVENTS"),
    "FORMAL_BENCHMARK_M5": (),
    "FORMAL_STRUCTURE_EVENTS": (),
    "FEP_BASELINE": (),
    "OBSERVATION_SEGMENTS": (),
    "RPS_PULSE_GROUPS": (),
}


def _summarize_planned_stages(
    units: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """按执行顺序汇总计划 stage_units 的各阶段单元数及覆盖日期范围。"""
    stage_summary_map: dict[str, dict[str, Any]] = {}
    for item in units:
        st_code = str(item.get("stage_code") or "")
        st_sess = str(item.get("target_session") or "")
        entry = stage_summary_map.get(st_code)
        if entry is None:
            entry = {
                "stage_code": st_code,
                "stage_label": _STAGE_LABELS.get(st_code, st_code),
                "unit_count": 0,
                "session_start": st_sess or None,
                "session_end": st_sess or None,
            }
            stage_summary_map[st_code] = entry
        entry["unit_count"] += 1
        if st_sess:
            if entry["session_start"] is None or st_sess < entry["session_start"]:
                entry["session_start"] = st_sess
            if entry["session_end"] is None or st_sess > entry["session_end"]:
                entry["session_end"] = st_sess
    return list(stage_summary_map.values())


def resolve_downstream_modules(selected_modules: Sequence[str]) -> tuple[str, ...]:
    """按真实业务依赖图推导选定模块之外的全部必要传递下游模块（按模块定义顺序返回）。"""
    initial = {code for code in selected_modules if code in _MODULES}
    visited = set(initial)
    queue = list(initial)
    while queue:
        cur = queue.pop(0)
        for nxt in _MODULE_DIRECT_DOWNSTREAM.get(cur, ()):
            if nxt in _MODULES and nxt not in visited:
                visited.add(nxt)
                queue.append(nxt)
    added = visited - initial
    return tuple(code for code in _MODULE_ORDER if code in added)


_R03_UPSTREAM_INVALIDATION_TRIGGERS: tuple[str, ...] = (
    "CROSS_SECTION",
    "CORE_PROFILE",
    "D0",
)


def _preview_unplanned_r03_invalidation(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    planned_modules: set[str],
    module_output_sessions: Mapping[str, Sequence[str]],
) -> dict[str, Any] | None:
    """复用 _resolve_r03_upstream_cascade_plan 预览关闭下游联动时仍将失效且不在本次重算内的真实 R03 范围。"""
    trigger_modules = [
        mod
        for mod in _R03_UPSTREAM_INVALIDATION_TRIGGERS
        if mod in planned_modules and module_output_sessions.get(mod)
    ]
    if not trigger_modules:
        return None
    from stock_a.storage.postgres import source_raw as _sr_inv

    sector_sessions: set[date] = set()
    market_sessions: set[date] = set()
    counts_by_table: dict[str, int] = {}
    env_sessions: list[date] = []
    formal_breadth_existing_days: list[date] = []
    with _sr_inv._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _,
    ):
        for up_mod in trigger_modules:
            versions = [
                {"target_session": date.fromisoformat(str(day_text)), "version_key": {}}
                for day_text in module_output_sessions.get(up_mod, ())
            ]
            if not versions:
                continue
            r03_plan = data_job_pg._resolve_r03_upstream_cascade_plan(
                cursor,
                module_code=up_mod,
                versions=versions,
                cutoff=cutoff,
            )
            sector_sessions.update(r03_plan.get("sector_sessions") or ())
            market_sessions.update(r03_plan.get("market_sessions") or ())
            for tbl, cnt in (r03_plan.get("counts_by_table") or {}).items():
                counts_by_table[tbl] = max(counts_by_table.get(tbl, 0), int(cnt))
        if market_sessions:
            cursor.execute(
                """SELECT DISTINCT trade_date
                   FROM stock.r03_formal_market_breadth_facts
                   WHERE trade_date = ANY(%s)
                   ORDER BY trade_date""",
                (sorted(market_sessions),),
            )
            formal_breadth_existing_days = [
                row[0] for row in cursor.fetchall() if type(row[0]) is date
            ]
            counts_by_table["stock.r03_formal_market_breadth_facts"] = len(
                formal_breadth_existing_days
            )
            if formal_breadth_existing_days:
                cursor.execute(
                    """SELECT DISTINCT target_session
                       FROM stock.source_market_environment_day_facts
                       WHERE target_session >= %s AND target_session <= %s
                       ORDER BY target_session""",
                    (min(formal_breadth_existing_days), cutoff),
                )
                env_sessions = [
                    row[0] for row in cursor.fetchall() if type(row[0]) is date
                ]
                if env_sessions:
                    counts_by_table["stock.source_market_environment_day_facts"] = len(
                        env_sessions
                    )

    if not sector_sessions and not market_sessions:
        return None

    module_specs: tuple[tuple[str, set[date], tuple[str, ...]], ...] = (
        (
            "MARKET_BREADTH",
            market_sessions,
            ("stock.r03_formal_market_breadth_facts",),
        ),
        (
            "MARKET_INDICES_ENV",
            set(env_sessions),
            ("stock.source_market_environment_day_facts",),
        ),
        (
            "R03_SECTOR_NATIVE",
            sector_sessions,
            ("stock.r03_sector_native_day_facts",),
        ),
        (
            "R03_SECTOR_ROTATION",
            sector_sessions,
            (
                "stock.r03_sector_rotation_board_day_facts",
                "stock.r03_sector_rotation_day_states",
                "stock.r03_sector_rotation_episodes",
                "stock.r03_sector_rotation_basket_members",
            ),
        ),
        (
            "R03_SECTOR_OVERLAP",
            sector_sessions,
            (
                "stock.r03_sector_overlap_clusters",
                "stock.r03_sector_overlap_board_facts",
                "stock.r03_sector_overlap_pair_facts",
            ),
        ),
        (
            "R03_SECTOR_LOO",
            sector_sessions,
            (
                "stock.r03_sector_loo_support_facts",
                "stock.r03_sector_loo_candidate_facts",
            ),
        ),
    )

    affected_modules: list[dict[str, Any]] = []
    total_existing_rows = 0
    for mod_code, aff_days, tables in module_specs:
        if not aff_days:
            continue
        planned_days = (
            {
                date.fromisoformat(str(d))
                for d in module_output_sessions.get(mod_code, ())
            }
            if mod_code in planned_modules
            else set()
        )
        uncovered = sorted(aff_days - planned_days)
        if not uncovered:
            continue
        row_count = sum(int(counts_by_table.get(tbl, 0)) for tbl in tables)
        total_existing_rows += row_count
        affected_modules.append(
            {
                "module_code": mod_code,
                "module_label": _MODULES[mod_code][1],
                "uncovered_sessions": [d.isoformat() for d in uncovered],
                "session_start": uncovered[0].isoformat(),
                "session_end": uncovered[-1].isoformat(),
                "session_count": len(uncovered),
                "existing_row_count": row_count,
            }
        )

    if not affected_modules:
        return None

    trigger_labels = [_MODULES[m][1] for m in trigger_modules]
    parts = [
        (
            f"{item['module_label']}（{item['session_start']}~{item['session_end']}，"
            f"共{item['session_count']}日"
            + (
                f"，已存{item['existing_row_count']}行"
                if item["existing_row_count"] > 0
                else "，当前无已存行"
            )
            + "）"
        )
        for item in affected_modules
    ]
    if total_existing_rows > 0:
        summary = (
            f"当前已关闭自动下游联动，但重算 {'、'.join(trigger_labels)} 仍会触发 R03 上游级联失效，"
            f"以下不在本次重算计划内的模块对应日期事实将被失效/删除（共涉及已存 {total_existing_rows} 行），"
            f"执行后需后续补算：{'；'.join(parts)}。"
        )
    else:
        summary = (
            f"当前已关闭自动下游联动；重算 {'、'.join(trigger_labels)} 会触发 R03 上游级联失效检查，"
            f"涉及以下不在本次重算计划内的模块日期范围（当前库中对应范围暂无已存事实）：{'；'.join(parts)}。"
        )
    return {
        "has_unplanned_invalidation": True,
        "trigger_modules": trigger_modules,
        "trigger_module_labels": trigger_labels,
        "affected_modules": affected_modules,
        "total_existing_rows": total_existing_rows,
        "summary": summary,
    }


_STAGE_LABELS: dict[str, str] = {
    "BUSINESS_RESET": "清理业务事实",
    "SOURCE_RAW": "BaoStock股票日线价格",
    "SOURCE_BAOSTOCK": "BaoStock股票日线价格",
    "SOURCE_BAOSTOCK_PRICES": "BaoStock股票日线价格",
    "SOURCE_BAOSTOCK_UNIVERSE": "BaoStock证券主资料与逐日名录",
    "SOURCE_BAOSTOCK_MARKET_INDICES": "BaoStock通用参考指数日线",
    "FUND_QUARTER": "季频财务检查",
    "FUND_CHANGE": "共享经营变化",
    "FUND_VALUATION": "RAW3 日频估值",
    "SOURCE_SECTOR_MEMBERS": "TDX行业 / GN概念成员快照",
    "CORE_PROFILE": "Core / Profile基础画像",
    "CROSS_SECTION": "全市场横截面10因子",
    "PRICE_LIMITS": "涨跌停限价",
    "LIMIT_UP_LADDER": "连板梯队",
    "LIMIT_RESEARCH_EVENTS": "涨停专题出生",
    "LIMIT_RESEARCH_DAY": "涨停专题活动观察",
    "LIMIT_RESEARCH_OUTCOME": "涨停专题期限结果",
    "MARKET_BREADTH": "市场宽度",
    "MARKET_PARTICIPATION": "成交参与",
    "MARKET_INDICES_ENV": "参考指数因子与市场复合环境",
    "STATIC_RESEARCH": "D0场景与Seed池",
    "D0_D1": "D0启动与D1结构材料",
    "FOCUS_FORMAL": "Focus正式准入",
    "FOCUS_RESEARCH_CONTEXT": "冻结规则与T0早期板内观察",
    "SECTOR_PULSE": "行业 / 概念PULSE",
    "SECTOR_TRANSITION": "行业 / 概念相邻变化",
    "SECTOR_FOLLOWUP": "板块跨日跟踪",
    "R03_SECTOR_NATIVE": "R03正式板块Native与资格",
    "R03_SECTOR_ROTATION": "R03正式Rotation生命周期",
    "R03_SECTOR_OVERLAP": "R03正式Overlap簇与代表",
    "R03_SECTOR_LOO": "R03正式LOO与支持板块",
    "D2_LIFECYCLE": "D2生命周期、风险排序与雷达",
    "FORWARD_PATH": "Forward路径",
    "COHORT_STATS": "Cohort分组统计",
    "FORMAL_FOCUS": "R05正式Focus自动跟踪",
    "FORMAL_COHORT": "R05正式13规则Cohort与T0登记",
    "FORMAL_BENCHMARK_M5": "R05固定基准与M5对照",
    "FORMAL_STRUCTURE_EVENTS": "R05原T0结构首事件",
    "FEP_BASELINE": "FEP条件基线",
    "OBSERVATION_SEGMENTS": "观察持续分段",
    "RPS_PULSE_GROUPS": "RPS位次变化×板块PULSE分组",
}
_UNCOORDINATED_RESEARCH_CONSUMERS: tuple[tuple[str, str, str], ...] = ()
_CLEANUP_OPERATIONS = {"CLEAR_DERIVED", "CLEAR_AND_REGENERATE"}
_OPERATIONS = {
    "FILL_MISSING",
    "RECOMPUTE",
    "CLEAR_DERIVED",
    "CLEAR_AND_REGENERATE",
}


def _positive_integer(value: Any, name: str, *, allow_zero: bool = False) -> int:
    minimum = 0 if allow_zero else 1
    if type(value) is not int or not minimum <= value <= _MAX_SESSION_COUNT:
        raise DataJobError(
            "DATA_JOB_INPUT_INVALID",
            f"{name}必须是{minimum}至{_MAX_SESSION_COUNT}之间的整数。",
        )
    return value


def _request_fields(body: Any) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise DataJobError("DATA_JOB_INPUT_INVALID", "任务参数必须是JSON对象。")
    allowed = {
        "mode",
        "target_session",
        "history_session_count",
        "business_output_session_count",
        "profile_history_session_count",
        "d1_history_session_count",
        "d0_output_session_count",
        "d1_output_session_count",
        "source_modules",
        "base_modules",
        "research_modules",
        "module_output_session_counts",
        "output_session_count",
        "operation",
        "initialization_mode",
        "daily_mode",
        "observation_rule_ids",
        "formal_cohort_rule_ids",
        "replace_known_incomplete_observation_successors",
        "reset_confirmed",
        "reset_preview_fingerprint",
        "sector_snapshot_ids_by_session",
        "include_downstream",
        "force_probe",
        "confirm_large_invalidation",
        "large_invalidation_fingerprint",
    }
    if set(body) - allowed:
        raise DataJobError("DATA_JOB_INPUT_INVALID", "任务参数包含未登记字段。")
    mode = body.get("mode")
    if mode not in {"INITIALIZE", "MANUAL_DAILY"}:
        raise DataJobError(
            "DATA_JOB_MODE_INVALID", "任务模式须为INITIALIZE或MANUAL_DAILY。"
        )
    has_module_selection = any(
        key in body for key in ("source_modules", "base_modules", "research_modules")
    )
    has_legacy_d0_d1 = any(
        key in body for key in ("d0_output_session_count", "d1_output_session_count")
    )
    simplified_init = (
        mode == "INITIALIZE"
        and not has_module_selection
        and ("business_output_session_count" in body or not has_legacy_d0_d1)
    )
    simplified_daily = (
        mode == "MANUAL_DAILY"
        and not has_module_selection
        and not has_legacy_d0_d1
        and body.get("daily_mode") in (None, "FULL_THREE_LAYERS")
    )
    initialization_mode = body.get("initialization_mode", "REUSE_RAW")
    daily_mode = body.get(
        "daily_mode",
        "FULL_THREE_LAYERS" if simplified_daily else "CUSTOM",
    )
    if mode == "INITIALIZE":
        if initialization_mode not in {"REUSE_RAW", "RESET_ALL_BUSINESS_FACTS"}:
            raise DataJobError(
                "DATA_JOB_INITIALIZATION_MODE_INVALID", "初始化方式无效。"
            )
        if daily_mode != "CUSTOM":
            raise DataJobError(
                "DATA_JOB_DAILY_MODE_INVALID", "初始化任务不能使用日更预设。"
            )
    elif initialization_mode != "REUSE_RAW" or daily_mode not in {
        "FULL_THREE_LAYERS",
        "SOURCE_ONLY",
        "CUSTOM",
    }:
        raise DataJobError("DATA_JOB_DAILY_MODE_INVALID", "手动日更方式无效。")
    operation = body.get("operation", "FILL_MISSING")
    if operation not in _OPERATIONS:
        raise DataJobError("DATA_JOB_OPERATION_INVALID", "任务执行方式无效。")
    if simplified_daily and operation != "FILL_MISSING":
        raise DataJobError(
            "DATA_JOB_DAILY_OPERATION_INVALID",
            "正式一键日更仅支持自动补齐缺口（FILL_MISSING），不允许清理或整库重算。",
        )

    include_downstream = body.get("include_downstream", False)
    if type(include_downstream) is not bool:
        raise DataJobError(
            "DATA_JOB_INPUT_INVALID", "include_downstream 必须是布尔值。"
        )
    requested_modules: list[str] = []
    auto_included_downstream: list[str] = []
    business_output_session_count: int | None = None
    if simplified_init:
        history_count = _positive_integer(
            body.get("history_session_count"),
            "history_session_count",
            allow_zero=True,
        )
        if history_count > _MAX_PRICE_HISTORY_SESSIONS:
            raise DataJobError(
                "DATA_JOB_HISTORY_WINDOW_INVALID",
                f"基础数据会话数必须不超过{_MAX_PRICE_HISTORY_SESSIONS}。",
            )
        business_output_session_count = _positive_integer(
            body.get("business_output_session_count", 0),
            "business_output_session_count",
            allow_zero=True,
        )
        if history_count == 0 and business_output_session_count == 0:
            raise DataJobError(
                "DATA_JOB_SCOPE_EMPTY",
                "基础数据会话数与系统业务数据会话数不能同时为0。",
            )
        if (
            history_count > 0
            and business_output_session_count > 0
            and history_count <= business_output_session_count
        ):
            raise DataJobError(
                "DATA_JOB_SCOPE_NM_INVALID",
                "基础数据会话数N与系统业务数据会话数M同时大于0时，必须满足N>M。",
            )
        if operation in _CLEANUP_OPERATIONS:
            raise DataJobError(
                "DATA_JOB_CLEANUP_SCOPE_INVALID",
                "普通初始化菜单不支持批量清除系统业务数据；请使用“重新计算系统业务数据”或内部单模块精确维护接口。",
            )
        elif operation == "RECOMPUTE":
            if business_output_session_count <= 0:
                raise DataJobError(
                    "DATA_JOB_RECOMPUTE_SCOPE_INVALID",
                    "重新计算系统业务数据时，系统业务数据会话数必须大于0。",
                )
            selections = {
                "source": [],
                "base": list(_ALL_BASE_MODULES),
                "research": list(_ALL_RESEARCH_MODULES),
            }
            history_count = 0
        else:
            selections = {
                "source": list(_ALL_SOURCE_MODULES_ORDERED)
                if history_count > 0
                else [],
                "base": list(_ALL_BASE_MODULES)
                if business_output_session_count > 0
                else [],
                "research": (
                    list(_ALL_RESEARCH_MODULES)
                    if business_output_session_count > 0
                    else []
                ),
            }
        modules = {value for values in selections.values() for value in values}
        counts = {
            mod: business_output_session_count
            for mod in (*selections["base"], *selections["research"])
        }
        legacy = False
    elif simplified_daily:
        selections = {
            "source": list(_ALL_SOURCE_MODULES_ORDERED),
            "base": list(_ALL_BASE_MODULES),
            "research": list(_ALL_RESEARCH_MODULES),
        }
        modules = {value for values in selections.values() for value in values}
        counts = {}
        legacy = False
    else:
        source_modules = body.get("source_modules")
        base_modules = body.get("base_modules")
        research_modules = body.get("research_modules")
        selections = {
            "source": list(source_modules)
            if isinstance(source_modules, list)
            else ([] if source_modules is None else source_modules),
            "base": list(base_modules)
            if isinstance(base_modules, list)
            else ([] if base_modules is None else base_modules),
            "research": list(research_modules)
            if isinstance(research_modules, list)
            else ([] if research_modules is None else research_modules),
        }
        if any(
            not isinstance(values, list)
            or any(
                not isinstance(value, str) or value not in _MODULES for value in values
            )
            or len(values) != len(set(values))
            for values in selections.values()
        ):
            raise DataJobError("DATA_JOB_MODULE_INVALID", "任务模块选择无效。")
        modules = {value for values in selections.values() for value in values}
        for layer, values in selections.items():
            expected_layer = {
                "source": "SOURCE",
                "base": "BASE",
                "research": "RESEARCH",
            }[layer]
            if any(_MODULES[value][0] != expected_layer for value in values):
                raise DataJobError(
                    "DATA_JOB_MODULE_LAYER_INVALID", "模块被放入错误的数据层。"
                )
        counts = body.get("module_output_session_counts", {})
        if not isinstance(counts, dict) or any(
            not isinstance(key, str)
            or key not in modules
            or type(value) is not int
            or not 1 <= value <= _MAX_SESSION_COUNT
            for key, value in counts.items()
        ):
            raise DataJobError(
                "DATA_JOB_OUTPUT_COUNT_INVALID", "模块输出会话配置无效。"
            )
        if operation in _CLEANUP_OPERATIONS and (
            selections["source"]
            or len(selections["base"]) + len(selections["research"]) != 1
        ):
            raise DataJobError(
                "DATA_JOB_CLEANUP_SCOPE_INVALID",
                "派生清理只允许单个基础或研究模块，不能包含基础来源。",
            )
        legacy = not has_module_selection
        if legacy:
            # BIZ08请求保持兼容；新界面始终显式发送两类范围或模块列表。
            selections = {
                "source": ["BAOSTOCK_PRICES", "TDX_SECTOR_MEMBERS"],
                "base": ["CORE_PROFILE", "MARKET_BREADTH", "MARKET_PARTICIPATION"],
                "research": [],
            }
            if body.get("d0_output_session_count", 0):
                selections["research"].append("D0")
            if body.get("d1_output_session_count", 0):
                selections["research"].append("D1")
            modules = {value for values in selections.values() for value in values}
            counts = {}
        if not modules:
            raise DataJobError(
                "DATA_JOB_MODULE_SELECTION_EMPTY", "至少选择一个实际模块。"
            )
        requested_modules = [code for code in _MODULE_ORDER if code in modules]
        if has_module_selection and include_downstream:
            auto_included_downstream = list(
                resolve_downstream_modules(requested_modules)
            )
            for code in auto_included_downstream:
                layer = _MODULES[code][0]
                if layer == "BASE" and code not in selections["base"]:
                    selections["base"].append(code)
                elif layer == "RESEARCH" and code not in selections["research"]:
                    selections["research"].append(code)
            selections["base"] = [
                code for code in _MODULE_ORDER if code in set(selections["base"])
            ]
            selections["research"] = [
                code for code in _MODULE_ORDER if code in set(selections["research"])
            ]
            modules = {value for values in selections.values() for value in values}
    observation_rule_ids = body.get("observation_rule_ids")
    if observation_rule_ids is not None:
        from stock_a.storage.postgres.research_facts import RULES

        if (
            not isinstance(observation_rule_ids, list)
            or not observation_rule_ids
            or any(
                not isinstance(rule_id, str) or rule_id not in RULES
                for rule_id in observation_rule_ids
            )
            or len(observation_rule_ids) != len(set(observation_rule_ids))
            or "OBSERVATION_SEGMENTS" not in modules
        ):
            raise DataJobError(
                "DATA_JOB_OBSERVATION_RULE_SCOPE_INVALID",
                "观察段规则过滤必须是现行登记规则的非空唯一子集。",
            )
        observation_rule_ids = sorted(observation_rule_ids)
    formal_cohort_rule_ids = body.get("formal_cohort_rule_ids")
    if formal_cohort_rule_ids is not None:
        from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

        if (
            not isinstance(formal_cohort_rule_ids, list)
            or not formal_cohort_rule_ids
            or any(
                not isinstance(rule_id, str) or rule_id not in ALL_FORMAL_COHORT_RULES
                for rule_id in formal_cohort_rule_ids
            )
            or len(formal_cohort_rule_ids) != len(set(formal_cohort_rule_ids))
            or "FORMAL_COHORT" not in modules
        ):
            raise DataJobError(
                "DATA_JOB_FORMAL_COHORT_RULE_SCOPE_INVALID",
                "正式Cohort规则过滤必须是现行登记规则的非空唯一子集。",
            )
        formal_cohort_rule_ids = sorted(formal_cohort_rule_ids)
    elif "FORMAL_COHORT" in modules:
        from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

        formal_cohort_rule_ids = sorted(ALL_FORMAL_COHORT_RULES)
    replace_known_incomplete = body.get(
        "replace_known_incomplete_observation_successors", False
    )
    if type(replace_known_incomplete) is not bool:
        raise DataJobError(
            "DATA_JOB_OBSERVATION_REPAIR_SCOPE_INVALID",
            "观察段陈旧后继修复范围必须是布尔值。",
        )
    if replace_known_incomplete and (
        mode != "MANUAL_DAILY"
        or daily_mode != "CUSTOM"
        or selections["source"]
        or selections["base"]
        or selections["research"] != ["OBSERVATION_SEGMENTS"]
        or operation != "FILL_MISSING"
        or counts.get("OBSERVATION_SEGMENTS") != 1
        or observation_rule_ids is None
        or len(observation_rule_ids) != 1
    ):
        raise DataJobError(
            "DATA_JOB_OBSERVATION_REPAIR_SCOPE_INVALID",
            "陈旧观察后继修复仅允许单会话、单规则观察段FILL_MISSING任务。",
        )
    profile_history_count = body.get("profile_history_session_count")
    if profile_history_count is not None:
        profile_history_count = _positive_integer(
            profile_history_count, "profile_history_session_count"
        )
    elif legacy and mode == "INITIALIZE":
        # BIZ08/BIZ09请求曾把Raw历史数同时作为Profile窗口；旧请求仍按原语义解析。
        profile_history_count = body.get("history_session_count")
    d1_history_count = body.get("d1_history_session_count")
    if d1_history_count is not None:
        d1_history_count = _positive_integer(
            d1_history_count, "d1_history_session_count"
        )
        if d1_history_count < 2 or d1_history_count > 60:
            raise DataJobError(
                "DATA_JOB_D1_WINDOW_INVALID", "D1历史窗口须为2至60个官方会话。"
            )
    if mode == "INITIALIZE" and initialization_mode == "RESET_ALL_BUSINESS_FACTS":
        if not {"BAOSTOCK_PRICES", "TDX_SECTOR_MEMBERS"}.issubset(
            set(selections["source"])
        ):
            raise DataJobError(
                "DATA_JOB_RESET_SOURCE_SELECTION_INVALID",
                "清空全部业务事实后重建必须包含BaoStock价格与行业/GN成员来源。",
            )
    if mode == "MANUAL_DAILY" and daily_mode == "SOURCE_ONLY":
        if (
            selections["base"]
            or selections["research"]
            or not selections["source"]
            or not set(selections["source"]).issubset(_ALL_SOURCE_MODULES)
        ):
            raise DataJobError(
                "DATA_JOB_SOURCE_ONLY_SCOPE_INVALID",
                "SOURCE_ONLY只允许BaoStock价格、证券主资料/名录、参考指数和/或TDX行业成员来源，不得选择基础画像或研究模块。",
            )
    if mode == "MANUAL_DAILY" and daily_mode == "FULL_THREE_LAYERS":
        required_sources = set(_ALL_SOURCE_MODULES)
        required_base = {
            code
            for code, (layer, _label, implemented, available) in _MODULES.items()
            if layer == "BASE" and implemented and available
        }
        required_research = {
            code
            for code, (layer, _label, implemented, available) in _MODULES.items()
            if layer == "RESEARCH" and implemented and available
        }
        if (
            not required_sources.issubset(set(selections["source"]))
            or set(selections["base"]) != required_base
            or set(selections["research"]) != required_research
        ):
            raise DataJobError(
                "DATA_JOB_FULL_THREE_LAYERS_SCOPE_INVALID",
                "完整三层日更必须选择全部现役基础画像与研究模块，以及BaoStock价格/主资料名录/参考指数和TDX行业/GN成员来源。",
            )
    reuse_raw_recompute = (
        mode == "INITIALIZE"
        and operation == "RECOMPUTE"
        and not selections["source"]
        and bool(selections["base"] or selections["research"])
    )
    if mode == "INITIALIZE" and not simplified_init:
        history_count = _positive_integer(
            body.get("history_session_count"),
            "history_session_count",
            allow_zero=reuse_raw_recompute,
        )
        if history_count > _MAX_PRICE_HISTORY_SESSIONS:
            raise DataJobError(
                "DATA_JOB_HISTORY_WINDOW_INVALID",
                f"初始化历史会话数必须不超过{_MAX_PRICE_HISTORY_SESSIONS}。",
            )
    resolved_history_count = (
        history_count if simplified_init else body.get("history_session_count")
    )
    return {
        "mode": mode,
        "target_session": body.get("target_session"),
        "history_session_count": resolved_history_count,
        "business_output_session_count": business_output_session_count,
        "simplified_init": simplified_init,
        "reuse_raw_recompute": reuse_raw_recompute,
        "include_downstream": include_downstream,
        "requested_modules": requested_modules
        or [code for code in _MODULE_ORDER if code in modules],
        "auto_included_downstream_modules": auto_included_downstream,
        "simplified_daily": simplified_daily,
        "profile_history_session_count": profile_history_count,
        "d1_history_session_count": d1_history_count,
        "d0_output_session_count": body.get("d0_output_session_count", 0),
        "d1_output_session_count": body.get("d1_output_session_count", 0),
        "source_modules": selections["source"],
        "base_modules": selections["base"],
        "research_modules": selections["research"],
        "selected_modules": sorted(modules),
        "module_output_session_counts": counts,
        "output_session_count": body.get("output_session_count"),
        "operation": operation,
        "initialization_mode": initialization_mode,
        "daily_mode": daily_mode,
        "observation_rule_ids": observation_rule_ids,
        "formal_cohort_rule_ids": formal_cohort_rule_ids,
        "replace_known_incomplete_observation_successors": replace_known_incomplete,
        "reset_confirmed": body.get("reset_confirmed") is True,
        "reset_preview_fingerprint": body.get("reset_preview_fingerprint"),
        "confirm_large_invalidation": body.get("confirm_large_invalidation") is True,
        "large_invalidation_fingerprint": (
            str(body.get("large_invalidation_fingerprint")).strip()
            if isinstance(body.get("large_invalidation_fingerprint"), str)
            and str(body.get("large_invalidation_fingerprint")).strip()
            else None
        ),
        "has_module_selection": has_module_selection
        or simplified_init
        or simplified_daily,
        "legacy_request": legacy,
        "sector_snapshot_ids_by_session": (
            body.get("sector_snapshot_ids_by_session")
            if isinstance(body.get("sector_snapshot_ids_by_session"), Mapping)
            else None
        ),
    }


def _parse_session(value: Any) -> date:
    if not isinstance(value, str):
        raise DataJobError("DATA_JOB_TARGET_INVALID", "目标会话必须是YYYY-MM-DD日期。")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as error:
        raise DataJobError(
            "DATA_JOB_TARGET_INVALID", "目标会话必须是YYYY-MM-DD有效日期。"
        ) from error
    if parsed.isoformat() != value:
        raise DataJobError("DATA_JOB_TARGET_INVALID", "目标会话日期格式无效。")
    return parsed


def _load_official_sessions(target: date) -> tuple[str, str, tuple[date, ...]]:
    try:
        payload, _metadata, _revision_chain, sessions = _load_calendar(target)
    except Exception as error:
        raise DataJobError(
            "OFFICIAL_CALENDAR_UNAVAILABLE",
            "没有已核验官方日历覆盖所选目标会话。",
            status=503,
        ) from error
    calendar_id = payload.get("calendar_id")
    calendar_revision = payload.get("revision")
    if not isinstance(calendar_id, str) or not isinstance(calendar_revision, str):
        raise DataJobError(
            "OFFICIAL_CALENDAR_INVALID", "官方日历身份或修订缺失。", status=503
        )
    return calendar_id, calendar_revision, tuple(sessions)


def recent_official_sessions(
    official_sessions: Sequence[date], *, through: date, count: int
) -> tuple[date, ...]:
    """按正式日历选择最近N个会话，不用自然日偏移推算交易日。"""
    if (
        type(through) is not date
        or type(count) is not int
        or count < 0
        or any(type(session) is not date for session in official_sessions)
        or tuple(sorted(set(official_sessions))) != tuple(official_sessions)
    ):
        raise DataJobError("OFFICIAL_SESSION_WINDOW_INVALID", "官方会话窗口参数无效。")
    if count == 0:
        return ()
    eligible = tuple(session for session in official_sessions if session <= through)
    if len(eligible) < count:
        raise DataJobError(
            "OFFICIAL_SESSION_WINDOW_INSUFFICIENT",
            "已核验官方日历会话不足以形成请求窗口。",
        )
    return eligible[-count:]


def select_session_windows(
    official_sessions: Sequence[date],
    *,
    through: date,
    raw_history_count: int,
    d0_output_count: int,
    d1_output_count: int,
) -> dict[str, tuple[date, ...]]:
    """分别解析Raw、D0、D1最近官方会话窗口，所有窗口使用同一官方日历。"""
    raw_count = _positive_integer(raw_history_count, "raw_history_count")
    d0_count = _positive_integer(d0_output_count, "d0_output_count", allow_zero=True)
    d1_count = _positive_integer(d1_output_count, "d1_output_count", allow_zero=True)
    return {
        "raw": recent_official_sessions(
            official_sessions, through=through, count=raw_count
        ),
        "d0": recent_official_sessions(
            official_sessions, through=through, count=d0_count
        ),
        "d1": recent_official_sessions(
            official_sessions, through=through, count=d1_count
        ),
    }


def _module_output_sessions(
    *,
    module: str,
    requested_count: int,
    sessions: Sequence[date],
    target: date,
    operation: str,
    raw_coverage: Mapping[str, Any],
) -> tuple[date, ...]:
    requested = _positive_integer(requested_count, f"{module}输出会话数")
    chosen = recent_official_sessions(sessions, through=target, count=requested)
    # FILL_MISSING候选不能按日期水位先行剔除。是否可跳过由任务完整请求键、
    # 来源包/捕获、算法/窗口身份以及实际PG表读回共同决定。
    return chosen


def _forward_path_dependency_status(
    due_horizons: Sequence[int], *, t1_seed_available: bool
) -> tuple[str, str | None, str | None]:
    if not due_horizons:
        return (
            "NOT_DUE",
            "FORWARD_PATH_NOT_DUE",
            "研究截止内尚无到期Forward后继会话。",
        )
    if not t1_seed_available:
        return (
            "NOT_COMPUTED",
            "FORWARD_T1_SEED_UNAVAILABLE",
            "T+1官方会话的精确Seed事实未在本任务计划或已存结果中闭合；保留未计算，可补齐依赖后重试。",
        )
    return "NOT_STARTED", None, None


def _unit(
    units: list[dict[str, Any]],
    *,
    stage: str,
    target_session: date,
    business_table: str,
    status: str = "NOT_STARTED",
    error_code: str | None = None,
    error_message: str | None = None,
    source_capture_id: int | None = None,
    price_coordinates: Sequence[str] | None = None,
) -> None:
    units.append(
        {
            "stage_order": _STAGE_ORDER[stage],
            "stage_code": stage,
            "target_session": target_session,
            "business_table": business_table,
            "planned_units": 1,
            "status": status,
            "error_code": error_code,
            "error_message": error_message,
            "source_capture_id": source_capture_id,
            "price_coordinates": list(price_coordinates or ()),
        }
    )


def _append_formal_cohort_rule_units(
    units: list[dict[str, Any]],
    *,
    target_session: date,
    rule_id: str,
    tables: Sequence[str] | None = None,
    status: str = "NOT_STARTED",
) -> list[dict[str, Any]]:
    """正常计划与动态补算共享的 FORMAL_COHORT 规则单元构造函数（统一业务键与字段）。"""
    created: list[dict[str, Any]] = []
    for tbl in tables or _STAGE_TABLES["FORMAL_COHORT"]:
        _unit(
            units,
            stage="FORMAL_COHORT",
            target_session=target_session,
            business_table=tbl,
            status=status,
        )
        rule_unit = units[-1]
        rule_unit["stage_code"] = f"FORMAL_COHORT:{rule_id}"
        rule_unit["formal_cohort_rule_id"] = rule_id
        created.append(rule_unit)
    return created


def _dynamic_recompute_progress_tables(
    stage_code: str,
    module_code: str,
) -> tuple[str, ...]:
    """返回与正常计划及执行器一致的标准进度业务表清单（不混入无进度子表或跨模块表）。"""
    if stage_code == "D0_D1":
        if module_code == "D0":
            return (
                "stock.source_d0_launch_day_facts",
                "stock.source_research_enrollments",
            )
        if module_code == "D1":
            return (
                "stock.source_d1_structure_day_facts",
                "stock.source_d1_material_anchor_day_facts",
                "stock.source_d1_anchor_day_observations",
            )
    if stage_code == "MARKET_INDICES_ENV":
        return ("stock.source_market_environment_day_facts",)
    if stage_code in _R03_TABLE_BY_MODULE:
        return (_R03_TABLE_BY_MODULE[stage_code],)
    return tuple(_STAGE_TABLES.get(stage_code, ()))


def _apply_dynamic_recompute_units_to_plan(
    plan: dict[str, Any],
    *,
    recompute_sessions_by_table: Mapping[str, Sequence[str]],
    base_modules: set[str],
    research_modules: set[str],
    cohort_rule_ids_by_session: Mapping[str, Sequence[str]] | None = None,
) -> tuple[list[dict[str, Any]], list[date], dict[tuple[str, str, str], set[str]]]:
    """将价格变化/换基失效返回的表级重算日期按现役正常计划契约合并到 plan['stage_units']。

    - 复用正常 FORMAL_COHORT:{rule_id} + formal_cohort_rule_id 构造契约，正确复位已有 NO_CHANGE/完成任务并补充新任务；
    - 复用正常 R03/D0_D1/MARKET_INDICES_ENV 等标准业务表映射，同一模块同一业务日多个子表失效仅登记一次；
    - 返回 (需注册或复位的 PG 进度单元列表, 全部动态重算日期列表, 按 (stage_code, mod_code, layer) 归并的重算日期)。
    """
    from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

    # N06：SOURCE_ONLY 或纯来源初始化模式允许在来源事务内完成必要物理删除与旧进度失效，
    # 但绝不擅自扩大为全套研究计划，留待后续正常 FILL/日更按当前键核验补齐。
    if plan.get("daily_mode") == "SOURCE_ONLY" or (
        plan.get("mode") == "SOURCE_INIT"
        and not base_modules
        and not research_modules
        and not plan.get("base_modules")
        and not plan.get("research_modules")
    ):
        return [], [], {}

    stage_units_list = list(plan.get("stage_units", ()))

    def _unit_session_date(value: Any) -> date | None:
        if isinstance(value, date):
            return value
        if isinstance(value, str) and value:
            return date.fromisoformat(value)
        return None

    unit_index_by_key: dict[tuple[str, date, str], int] = {
        (
            str(u["stage_code"]),
            sess_d,
            str(u["business_table"]),
        ): idx
        for idx, u in enumerate(stage_units_list)
        if isinstance(u, Mapping)
        and (sess_d := _unit_session_date(u.get("target_session"))) is not None
    }
    mod_out_map = dict(plan.get("module_output_sessions") or {})
    dyn_units_to_register: list[dict[str, Any]] = []
    extra_days_by_stage_mod: dict[tuple[str, str, str], set[str]] = {}
    for tbl_name, day_isos in recompute_sessions_by_table.items():
        mapping_entry = _DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD.get(tbl_name)
        if mapping_entry is None:
            continue
        extra_days_by_stage_mod.setdefault(mapping_entry, set()).update(
            str(d) for d in day_isos
        )

    plan_cohort_rules_raw = plan.get("formal_cohort_rule_ids")
    default_cohort_rules = tuple(
        sorted(
            {
                str(r)
                for r in (
                    plan_cohort_rules_raw
                    if isinstance(plan_cohort_rules_raw, Sequence)
                    and not isinstance(plan_cohort_rules_raw, (str, bytes))
                    and plan_cohort_rules_raw
                    else ALL_FORMAL_COHORT_RULES
                )
                if str(r) in ALL_FORMAL_COHORT_RULES
            }
        )
    )

    for (
        st_code,
        mod_code,
        mod_layer,
    ), d_isos in extra_days_by_stage_mod.items():
        if not d_isos:
            continue
        if mod_layer == "LIMIT_SPECIALTY":
            tables_for_stage = _dynamic_recompute_progress_tables(st_code, mod_code)
            for d_iso in sorted(d_isos):
                d_obj = date.fromisoformat(d_iso)
                for b_tbl in tables_for_stage:
                    uk = (st_code, d_obj, b_tbl)
                    if uk in unit_index_by_key:
                        idx = unit_index_by_key[uk]
                        existing_u = dict(stage_units_list[idx])
                        # Q02：不依赖内存旧 status（同任务已完成单元在内存可能仍为 NOT_STARTED 或 PG 已同事务失效为 NOT_COMPUTED），
                        # 凡进入失效报告的受影响专题单元均须复位为 NOT_STARTED 并交 PG register_dynamic_progress_units 同步（PG 侧保护 RUNNING）。
                        existing_u["status"] = "NOT_STARTED"
                        existing_u["error_code"] = None
                        existing_u["error_message"] = None
                        stage_units_list[idx] = existing_u
                        dyn_units_to_register.append(existing_u)
                    else:
                        _unit(
                            stage_units_list,
                            stage=st_code,
                            target_session=d_obj,
                            business_table=b_tbl,
                            status="NOT_STARTED",
                        )
                        new_u = stage_units_list[-1]
                        unit_index_by_key[uk] = len(stage_units_list) - 1
                        dyn_units_to_register.append(new_u)
            continue
        if mod_layer == "BASE":
            base_modules.add(mod_code)
        else:
            research_modules.add(mod_code)
        merged_mod_days = sorted(set(mod_out_map.get(mod_code, ())) | d_isos)
        mod_out_map[mod_code] = merged_mod_days
        if mod_code == "CORE_PROFILE":
            plan["profile_output_sessions"] = sorted(
                set(plan.get("profile_output_sessions", ())) | d_isos
            )
        elif mod_code == "D0":
            plan["d0_output_sessions"] = sorted(
                set(plan.get("d0_output_sessions", ())) | d_isos
            )
        elif mod_code == "D1":
            plan["d1_output_sessions"] = sorted(
                set(plan.get("d1_output_sessions", ())) | d_isos
            )

        if st_code == "FORMAL_COHORT":
            cohort_tables = _STAGE_TABLES["FORMAL_COHORT"]
            for d_iso in sorted(d_isos):
                d_obj = date.fromisoformat(d_iso)
                override_rules = (
                    cohort_rule_ids_by_session.get(d_iso)
                    if isinstance(cohort_rule_ids_by_session, Mapping)
                    else None
                )
                if override_rules:
                    rules_for_day = tuple(
                        sorted(
                            {
                                str(r)
                                for r in override_rules
                                if str(r) in ALL_FORMAL_COHORT_RULES
                            }
                        )
                    )
                else:
                    existing_day_rules = {
                        str(
                            u.get("formal_cohort_rule_id")
                            or str(u.get("stage_code", "")).removeprefix(
                                "FORMAL_COHORT:"
                            )
                        )
                        for u in stage_units_list
                        if isinstance(u, Mapping)
                        and _unit_session_date(u.get("target_session")) == d_obj
                        and str(u.get("stage_code", "")).startswith("FORMAL_COHORT:")
                    }
                    rules_for_day = tuple(
                        sorted(
                            (set(default_cohort_rules) | existing_day_rules)
                            & set(ALL_FORMAL_COHORT_RULES)
                        )
                    )
                for rule_id in rules_for_day:
                    rule_stage_code = f"FORMAL_COHORT:{rule_id}"
                    for b_tbl in cohort_tables:
                        uk = (rule_stage_code, d_obj, b_tbl)
                        if uk in unit_index_by_key:
                            idx = unit_index_by_key[uk]
                            existing_u = dict(stage_units_list[idx])
                            existing_u["formal_cohort_rule_id"] = rule_id
                            if existing_u.get("status") != "NOT_STARTED":
                                existing_u["status"] = "NOT_STARTED"
                                existing_u["error_code"] = None
                                existing_u["error_message"] = None
                                stage_units_list[idx] = existing_u
                                dyn_units_to_register.append(existing_u)
                            else:
                                stage_units_list[idx] = existing_u
                        else:
                            created_units = _append_formal_cohort_rule_units(
                                stage_units_list,
                                target_session=d_obj,
                                rule_id=rule_id,
                                tables=(b_tbl,),
                                status="NOT_STARTED",
                            )
                            new_u = created_units[0]
                            unit_index_by_key[uk] = len(stage_units_list) - 1
                            dyn_units_to_register.append(new_u)
            continue

        tables_for_stage = _dynamic_recompute_progress_tables(st_code, mod_code)
        for d_iso in sorted(d_isos):
            d_obj = date.fromisoformat(d_iso)
            for b_tbl in tables_for_stage:
                uk = (st_code, d_obj, b_tbl)
                if uk in unit_index_by_key:
                    idx = unit_index_by_key[uk]
                    existing_u = dict(stage_units_list[idx])
                    if existing_u.get("status") != "NOT_STARTED":
                        existing_u["status"] = "NOT_STARTED"
                        existing_u["error_code"] = None
                        existing_u["error_message"] = None
                        stage_units_list[idx] = existing_u
                        dyn_units_to_register.append(existing_u)
                else:
                    _unit(
                        stage_units_list,
                        stage=st_code,
                        target_session=d_obj,
                        business_table=b_tbl,
                        status="NOT_STARTED",
                    )
                    new_u = stage_units_list[-1]
                    unit_index_by_key[uk] = len(stage_units_list) - 1
                    dyn_units_to_register.append(new_u)

    plan["module_output_sessions"] = mod_out_map
    plan["stage_units"] = stage_units_list
    plan["planned_unit_count"] = len(stage_units_list)
    all_dyn_days = sorted(
        {
            date.fromisoformat(d_iso)
            for d_set in extra_days_by_stage_mod.values()
            for d_iso in d_set
        }
    )
    return dyn_units_to_register, all_dyn_days, extra_days_by_stage_mod


_COMPLETED_PROGRESS_STATUSES = frozenset({"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"})


def _is_verified_completed_progress_row(row: Mapping[str, Any]) -> bool:
    """复用现有正式完成条件判定历史进度行是否有效完成，排除仅计划性质的 NO_CHANGE。"""
    status = str(row.get("status") or "")
    if status not in _COMPLETED_PROGRESS_STATUSES:
        return False
    completed_at = row.get("completed_at")
    if not isinstance(completed_at, datetime):
        return False
    expected_rows = row.get("expected_rows")
    verified_rows = row.get("verified_rows")
    if (
        type(expected_rows) is not int
        or type(verified_rows) is not int
        or expected_rows < 0
        or verified_rows != expected_rows
    ):
        return False
    return True


def _valid_snapshot_pair_ids(value: Any) -> dict[str, int] | None:
    """校验并返回合法、互异、正整数的行业/概念快照 ID 配对。"""
    if not isinstance(value, Mapping) or set(value) != {"INDUSTRY", "CONCEPT"}:
        return None
    ind_id = value.get("INDUSTRY")
    con_id = value.get("CONCEPT")
    if (
        type(ind_id) is not int
        or type(con_id) is not int
        or ind_id <= 0
        or con_id <= 0
        or ind_id == con_id
    ):
        return None
    return {"INDUSTRY": ind_id, "CONCEPT": con_id}


def _reduce_completed_r03_snapshot_binding_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    exclude_job_id: Any = None,
    allowed_tables: frozenset[str] | set[str] | None = None,
) -> tuple[dict[str, dict[str, int]], dict[str, str]]:
    """从候选进度记录中严格归约每个历史研究日已有效完成的唯一合法 R03 成员快照原绑定。

    规则：
    1) 复用现有正式完成条件：status 属于 COMPLETED / ALREADY_COMPLETE / NO_CHANGE，
       且具备实际完成时间 completed_at、expected_rows >= 0 且 verified_rows == expected_rows；
       严禁采纳仅计划性质的 NO_CHANGE（completed_at/expected_rows/verified_rows 为空）
       及未有效完成的进度（RUNNING / FAILED / INTERRUPTED / INCOMPLETE / NOT_COMPUTED / CLEARED 等）；
    2) 排除当前运行任务自身（exclude_job_id）；
    3) 按 (target_session, business_table) 以实际完成时间 completed_at 取最新一条有效已完成进度行，
       严禁在最新有效完成行缺少合法配对快照时静默退回更老记录；
    4) 校验行业/概念快照 ID 互异为正整数，且在提供来源元数据时确认来源类别与 observed_at 同次观察一致；
    5) 同日多张 R03 业务表最新有效已完成绑定若不一致，标记冲突而不盲选。
    """
    valid_tables = (
        frozenset(allowed_tables)
        if allowed_tables is not None
        else frozenset(_R03_TABLE_BY_MODULE.values())
    )
    excl_job_str = str(exclude_job_id) if exclude_job_id is not None else None
    latest_by_day_table: dict[
        tuple[str, str], tuple[tuple[Any, ...], Mapping[str, Any]]
    ] = {}

    for seq_idx, row in enumerate(rows):
        if not isinstance(row, Mapping):
            continue
        if not _is_verified_completed_progress_row(row):
            continue
        row_job_id = row.get("job_id")
        if (
            excl_job_str is not None
            and row_job_id is not None
            and str(row_job_id) == excl_job_str
        ):
            continue
        b_tbl = str(row.get("business_table") or "")
        if b_tbl not in valid_tables:
            continue
        ts_raw = row.get("target_session")
        if isinstance(ts_raw, date):
            day_iso = ts_raw.isoformat()
        elif isinstance(ts_raw, str) and ts_raw:
            day_iso = ts_raw
        else:
            continue
        completed_at = row["completed_at"]
        assert isinstance(completed_at, datetime)
        completed_ts = completed_at.timestamp()
        updated_at = row.get("updated_at")
        updated_ts = (
            updated_at.timestamp()
            if isinstance(updated_at, datetime)
            else float(updated_at)
            if isinstance(updated_at, (int, float))
            else float("-inf")
        )
        rank_key = (
            completed_ts,
            updated_ts,
            str(row_job_id or ""),
            -seq_idx,
        )
        dt_key = (day_iso, b_tbl)
        prev = latest_by_day_table.get(dt_key)
        if prev is None or rank_key > prev[0]:
            latest_by_day_table[dt_key] = (rank_key, row)

    pairs_by_day: dict[str, set[tuple[int, int]]] = {}
    invalid_days: set[str] = set()
    for (day_iso, _b_tbl), (_rk, row) in latest_by_day_table.items():
        ind_id = row.get("industry_snapshot_id")
        con_id = row.get("concept_snapshot_id")
        if (
            type(ind_id) is not int
            or type(con_id) is not int
            or ind_id <= 0
            or con_id <= 0
            or ind_id == con_id
        ):
            invalid_days.add(day_iso)
            continue
        has_meta = any(
            k in row
            for k in (
                "industry_source_kind",
                "concept_source_kind",
                "industry_observed_at",
                "concept_observed_at",
            )
        )
        if has_meta:
            ind_kind = row.get("industry_source_kind")
            con_kind = row.get("concept_source_kind")
            ind_obs = row.get("industry_observed_at")
            con_obs = row.get("concept_observed_at")
            if (
                ind_kind != "TDX_TDXHY_CFG"
                or con_kind != "TDX_INFOHARBOR_BLOCK_DAT"
                or ind_obs is None
                or con_obs is None
                or ind_obs != con_obs
            ):
                invalid_days.add(day_iso)
                continue
        pairs_by_day.setdefault(day_iso, set()).add((ind_id, con_id))

    bindings: dict[str, dict[str, int]] = {}
    errors: dict[str, str] = {}
    for day_iso in sorted(set(pairs_by_day) | invalid_days):
        if day_iso in invalid_days:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
            continue
        day_pairs = pairs_by_day.get(day_iso, set())
        if len(day_pairs) == 1:
            ind_id, con_id = next(iter(day_pairs))
            bindings[day_iso] = {"INDUSTRY": ind_id, "CONCEPT": con_id}
        elif len(day_pairs) > 1:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
    return bindings, errors


def _read_completed_r03_historical_snapshot_bindings_in_cursor(
    cursor: Any,
    *,
    cutoff: date,
    exclude_job_id: Any = None,
) -> tuple[dict[str, dict[str, int]], dict[str, str]]:
    """在失效前只读查询截止日内各历史研究日已有效完成的 R03 成员快照原绑定。"""
    cursor.execute(
        """SELECT p.target_session,
                  p.business_table,
                  p.job_id,
                  p.status,
                  p.completed_at,
                  p.expected_rows,
                  p.verified_rows,
                  p.industry_snapshot_id,
                  p.concept_snapshot_id,
                  ind_s.source_kind AS industry_source_kind,
                  con_s.source_kind AS concept_source_kind,
                  ind_s.observed_at AS industry_observed_at,
                  con_s.observed_at AS concept_observed_at,
                  COALESCE(p.updated_at, j.updated_at) AS updated_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id = p.job_id
           LEFT JOIN stock.tdx_sector_source_snapshots ind_s
             ON ind_s.snapshot_id = p.industry_snapshot_id
           LEFT JOIN stock.tdx_sector_source_snapshots con_s
             ON con_s.snapshot_id = p.concept_snapshot_id
           WHERE p.target_session <= %s
             AND p.business_table = ANY(%s::text[])
             AND p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
             AND NOT (
                 p.status = 'NO_CHANGE'
                 AND p.completed_at IS NULL
                 AND p.expected_rows IS NULL
             )
             AND p.completed_at IS NOT NULL
             AND p.expected_rows IS NOT NULL
             AND p.verified_rows IS NOT NULL
             AND p.expected_rows >= 0
             AND p.verified_rows = p.expected_rows
             AND (%s::uuid IS NULL OR p.job_id <> %s)
           ORDER BY p.target_session,
                    p.business_table,
                    p.completed_at DESC,
                    COALESCE(p.updated_at, j.updated_at) DESC,
                    p.job_id DESC""",
        (
            cutoff,
            list(_R03_TABLE_BY_MODULE.values()),
            exclude_job_id,
            exclude_job_id,
        ),
    )
    cols = (
        "target_session",
        "business_table",
        "job_id",
        "status",
        "completed_at",
        "expected_rows",
        "verified_rows",
        "industry_snapshot_id",
        "concept_snapshot_id",
        "industry_source_kind",
        "concept_source_kind",
        "industry_observed_at",
        "concept_observed_at",
        "updated_at",
    )
    rows = [dict(zip(cols, raw, strict=True)) for raw in cursor.fetchall()]
    return _reduce_completed_r03_snapshot_binding_rows(
        rows, exclude_job_id=exclude_job_id
    )


def _read_completed_r03_historical_snapshot_bindings(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    exclude_job_id: Any = None,
) -> tuple[dict[str, dict[str, int]], dict[str, str]]:
    """通过独立只读事务在失效前捕获历史研究日已有效完成的 R03 成员快照原绑定。"""
    from stock_a.storage.postgres import source_raw as _sr_snap

    with _sr_snap._transaction(
        config,
        write=False,
        statement_timeout_ms=10000,
    ) as (_conn_sn, cur_sn, _):
        return _read_completed_r03_historical_snapshot_bindings_in_cursor(
            cur_sn,
            cutoff=cutoff,
            exclude_job_id=exclude_job_id,
        )


def _reduce_upstream_invalidated_r03_snapshot_binding_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    candidate_days: Sequence[date] | None = None,
    allowed_tables: Sequence[str] | None = None,
    exclude_job_id: Any = None,
) -> tuple[list[date], dict[str, dict[str, int]], dict[str, str]]:
    """从被 UPSTREAM_SOURCE_CHANGED 失效的历史 R03 进度行中恢复中断前原绑定。

    - 仅识别 status='NOT_COMPUTED' 且 error_code='UPSTREAM_SOURCE_CHANGED' 的历史 R03 行；
    - 仅作用于 candidate_days 指定的待补算历史日（若传入）；
    - 严禁使用失效操作覆盖后的 updated_at 或 job_id 冒充原有效完成顺序：
      * 仅当同一 (target_session, business_table) 下全部候选行都具备真实原 completed_at 时，
        才按真实 completed_at 选出最新完成记录（并列不同绑定则标冲突）；
      * 当候选行缺少真实 completed_at（PG 失效已清空）时，仅当该 (target_session, business_table)
        下全部候选行合法且一致指向唯一快照对时才保留原绑定；若混杂非法/缺失记录或存在多个不同快照对，
        诚实标为 UNVERIFIED / CONFLICT。
    """
    valid_tables = (
        frozenset(allowed_tables)
        if allowed_tables is not None
        else frozenset(_R03_TABLE_BY_MODULE.values())
    )
    cand_iso = (
        frozenset(d.isoformat() for d in candidate_days if isinstance(d, date))
        if candidate_days is not None
        else None
    )
    excl_job_str = str(exclude_job_id) if exclude_job_id is not None else None
    rows_by_day_table: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    recovery_day_isos: set[str] = set()

    for row in rows:
        if not isinstance(row, Mapping):
            continue
        if (
            row.get("status") != "NOT_COMPUTED"
            or row.get("error_code") != "UPSTREAM_SOURCE_CHANGED"
        ):
            continue
        row_job_id = row.get("job_id")
        if (
            excl_job_str is not None
            and row_job_id is not None
            and str(row_job_id) == excl_job_str
        ):
            continue
        b_tbl = str(row.get("business_table") or "")
        if b_tbl not in valid_tables:
            continue
        ts_raw = row.get("target_session")
        if isinstance(ts_raw, date):
            day_iso = ts_raw.isoformat()
        elif isinstance(ts_raw, str) and ts_raw:
            day_iso = ts_raw
        else:
            continue
        if cand_iso is not None and day_iso not in cand_iso:
            continue
        recovery_day_isos.add(day_iso)
        rows_by_day_table.setdefault((day_iso, b_tbl), []).append(row)

    def _extract_valid_pair(row: Mapping[str, Any]) -> tuple[int, int] | None:
        ind_id = row.get("industry_snapshot_id")
        con_id = row.get("concept_snapshot_id")
        if (
            type(ind_id) is not int
            or type(con_id) is not int
            or ind_id <= 0
            or con_id <= 0
            or ind_id == con_id
        ):
            return None
        has_meta = any(
            k in row
            for k in (
                "industry_source_kind",
                "concept_source_kind",
                "industry_observed_at",
                "concept_observed_at",
            )
        )
        if has_meta:
            ind_kind = row.get("industry_source_kind")
            con_kind = row.get("concept_source_kind")
            ind_obs = row.get("industry_observed_at")
            con_obs = row.get("concept_observed_at")
            if (
                ind_kind != "TDX_TDXHY_CFG"
                or con_kind != "TDX_INFOHARBOR_BLOCK_DAT"
                or ind_obs is None
                or con_obs is None
                or ind_obs != con_obs
            ):
                return None
        return (ind_id, con_id)

    pairs_by_day: dict[str, set[tuple[int, int]]] = {}
    invalid_days: set[str] = set()
    conflict_days: set[str] = set()
    for (day_iso, _b_tbl), tbl_rows in rows_by_day_table.items():
        if all(isinstance(r.get("completed_at"), datetime) for r in tbl_rows):
            max_comp = max(r["completed_at"].timestamp() for r in tbl_rows)
            selected_rows = [
                r for r in tbl_rows if r["completed_at"].timestamp() == max_comp
            ]
        else:
            # 缺少真实原完成时间时，绝不用失效操作更新后的 updated_at 排序冒充原完成顺序
            selected_rows = tbl_rows

        tbl_pairs: set[tuple[int, int]] = set()
        tbl_invalid = False
        for row in selected_rows:
            pair = _extract_valid_pair(row)
            if pair is None:
                tbl_invalid = True
                break
            tbl_pairs.add(pair)
        if tbl_invalid:
            invalid_days.add(day_iso)
            continue
        if len(tbl_pairs) > 1:
            conflict_days.add(day_iso)
            continue
        if len(tbl_pairs) == 1:
            pairs_by_day.setdefault(day_iso, set()).update(tbl_pairs)

    bindings: dict[str, dict[str, int]] = {}
    errors: dict[str, str] = {}
    for day_iso in sorted(recovery_day_isos):
        if day_iso in invalid_days:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
            continue
        if day_iso in conflict_days:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
            continue
        day_pairs = pairs_by_day.get(day_iso, set())
        if len(day_pairs) == 1:
            ind_id, con_id = next(iter(day_pairs))
            bindings[day_iso] = {"INDUSTRY": ind_id, "CONCEPT": con_id}
        elif len(day_pairs) > 1:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
        else:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
    recovery_days = [date.fromisoformat(d) for d in sorted(recovery_day_isos)]
    return recovery_days, bindings, errors


def _read_persisted_upstream_invalidated_r03_snapshot_bindings_in_cursor(
    cursor: Any,
    *,
    cutoff: date,
    candidate_days: Sequence[date],
    exclude_job_id: Any = None,
) -> tuple[list[date], dict[str, dict[str, int]], dict[str, str]]:
    """只读恢复因除权换基中途退出而残留的 UPSTREAM_SOURCE_CHANGED 历史 R03 原绑定。"""
    cand_list = sorted(
        {d for d in candidate_days if isinstance(d, date) and d <= cutoff}
    )
    if not cand_list:
        return [], {}, {}
    cursor.execute(
        """SELECT p.target_session,
                  p.business_table,
                  p.job_id,
                  p.status,
                  p.error_code,
                  p.completed_at,
                  p.industry_snapshot_id,
                  p.concept_snapshot_id,
                  ind_s.source_kind AS industry_source_kind,
                  con_s.source_kind AS concept_source_kind,
                  ind_s.observed_at AS industry_observed_at,
                  con_s.observed_at AS concept_observed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id = p.job_id
           LEFT JOIN stock.tdx_sector_source_snapshots ind_s
             ON ind_s.snapshot_id = p.industry_snapshot_id
           LEFT JOIN stock.tdx_sector_source_snapshots con_s
             ON con_s.snapshot_id = p.concept_snapshot_id
           WHERE p.target_session = ANY(%s)
             AND p.business_table = ANY(%s::text[])
             AND p.status = 'NOT_COMPUTED'
             AND p.error_code = 'UPSTREAM_SOURCE_CHANGED'
             AND (%s::uuid IS NULL OR p.job_id <> %s)
           ORDER BY p.target_session,
                    p.business_table,
                    p.job_id""",
        (
            cand_list,
            list(_R03_TABLE_BY_MODULE.values()),
            exclude_job_id,
            exclude_job_id,
        ),
    )
    cols = (
        "target_session",
        "business_table",
        "job_id",
        "status",
        "error_code",
        "completed_at",
        "industry_snapshot_id",
        "concept_snapshot_id",
        "industry_source_kind",
        "concept_source_kind",
        "industry_observed_at",
        "concept_observed_at",
    )
    inv_rows = [dict(zip(cols, raw, strict=True)) for raw in cursor.fetchall()]
    recovery_days, inv_bindings, inv_errors = (
        _reduce_upstream_invalidated_r03_snapshot_binding_rows(
            inv_rows,
            candidate_days=cand_list,
            exclude_job_id=exclude_job_id,
        )
    )
    if not recovery_days:
        return [], {}, {}

    # 同步读取截止日内其他仍处于有效完成状态的历史 R03 原绑定（供 t-1 / t-3 端点与同日未失效表核对）
    comp_bindings, comp_errors = (
        _read_completed_r03_historical_snapshot_bindings_in_cursor(
            cursor,
            cutoff=cutoff,
            exclude_job_id=exclude_job_id,
        )
    )
    merged_bindings: dict[str, dict[str, int]] = dict(comp_bindings)
    merged_errors: dict[str, str] = dict(comp_errors)
    for rec_day in recovery_days:
        day_iso = rec_day.isoformat()
        if day_iso in inv_errors:
            merged_bindings.pop(day_iso, None)
            merged_errors[day_iso] = inv_errors[day_iso]
        elif day_iso in inv_bindings:
            comp_pair = comp_bindings.get(day_iso)
            if day_iso in comp_errors:
                merged_bindings.pop(day_iso, None)
                merged_errors[day_iso] = comp_errors[day_iso]
            elif comp_pair is not None and comp_pair != inv_bindings[day_iso]:
                merged_bindings.pop(day_iso, None)
                merged_errors[day_iso] = (
                    "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
                )
            else:
                merged_bindings[day_iso] = dict(inv_bindings[day_iso])
                merged_errors.pop(day_iso, None)
    return recovery_days, merged_bindings, merged_errors


def _restore_persisted_dynamic_historical_r03_snapshot_bindings(
    config: Mapping[str, Any],
    plan: dict[str, Any],
    *,
    exclude_job_id: Any = None,
) -> dict[str, Any]:
    """重新建立计划时，从 PG 持久化失效记录恢复中断前历史 R03 成员快照原绑定。

    - 不影响 RESET_ALL_BUSINESS_FACTS、首次 NON_PIT 初始化与当日目标会话生产；
    - 仅当存在早于 target_session 的待补算 R03 单元，且 PG 中存在 UPSTREAM_SOURCE_CHANGED 失效记录时生效。
    """
    if (
        not isinstance(plan, dict)
        or plan.get("initialization_mode") == "RESET_ALL_BUSINESS_FACTS"
        or plan.get("status")
        in {"NOT_INITIALIZED", "NO_CHANGE", "BLOCKED_NOT_AUTHORIZED"}
    ):
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    target_raw = plan.get("target_session")
    cutoff_raw = plan.get("research_cutoff")
    try:
        target_day = (
            target_raw
            if isinstance(target_raw, date)
            else date.fromisoformat(str(target_raw))
        )
        cutoff_day = (
            cutoff_raw
            if isinstance(cutoff_raw, date)
            else date.fromisoformat(str(cutoff_raw))
        )
    except (TypeError, ValueError):
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    candidate_days: set[date] = set()
    for unit in plan.get("stage_units", ()):
        if (
            not isinstance(unit, Mapping)
            or unit.get("stage_code") not in _R03_TABLE_BY_MODULE
            or unit.get("status") != "NOT_STARTED"
        ):
            continue
        u_sess = unit.get("target_session")
        u_day = (
            u_sess
            if isinstance(u_sess, date)
            else (
                date.fromisoformat(u_sess)
                if isinstance(u_sess, str) and u_sess
                else None
            )
        )
        if u_day is not None and u_day < target_day:
            candidate_days.add(u_day)
    if not candidate_days:
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    from stock_a.storage.postgres import source_raw as _sr_snap

    with _sr_snap._transaction(
        config,
        write=False,
        statement_timeout_ms=10000,
    ) as (_conn_rec, cur_rec, _):
        recovery_days, rec_bindings, rec_errors = (
            _read_persisted_upstream_invalidated_r03_snapshot_bindings_in_cursor(
                cur_rec,
                cutoff=cutoff_day,
                candidate_days=sorted(candidate_days),
                exclude_job_id=exclude_job_id,
            )
        )
    if not recovery_days:
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    return _apply_dynamic_historical_r03_snapshot_bindings(
        plan,
        dynamic_r03_days=recovery_days,
        historical_completed_bindings=rec_bindings,
        historical_binding_errors=rec_errors,
    )


def _apply_dynamic_historical_r03_snapshot_bindings(
    plan: dict[str, Any],
    *,
    dynamic_r03_days: Sequence[date],
    historical_completed_bindings: Mapping[str, Mapping[str, int]],
    historical_binding_errors: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """委托 data_jobs_exdiv 为动态历史 R03 补算路径写入已验证原绑定。"""
    from stock_a.application.data_jobs_exdiv import (
        apply_dynamic_historical_r03_snapshot_bindings_impl,
    )

    return apply_dynamic_historical_r03_snapshot_bindings_impl(
        plan,
        dynamic_r03_days=dynamic_r03_days,
        historical_completed_bindings=historical_completed_bindings,
        historical_binding_errors=historical_binding_errors,
    )


def _resolve_protected_dynamic_historical_snapshot_pair(
    plan: Mapping[str, Any],
    day_text: str,
) -> tuple[bool, dict[str, int] | None]:
    """若 day_text 属于动态历史保护日，仅返回已验证历史原绑定，缺证或冲突时直接抛 DataJobError。"""
    dyn_hist_days = plan.get("_dynamic_historical_r03_sessions")
    is_dynamic_historical = (
        isinstance(dyn_hist_days, (set, frozenset, list, tuple))
        and day_text in dyn_hist_days
    )
    if not is_dynamic_historical:
        return False, None
    verified_map = plan.get("_dynamic_historical_r03_verified_snapshots")
    bound_pair = (
        _valid_snapshot_pair_ids(verified_map.get(day_text))
        if isinstance(verified_map, Mapping)
        else None
    )
    if bound_pair is None:
        err_map = plan.get("_dynamic_historical_r03_snapshot_errors")
        err_code = (
            str(err_map.get(day_text))
            if isinstance(err_map, Mapping) and err_map.get(day_text)
            else "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
        )
        raise DataJobError(
            err_code,
            f"动态历史R03研究日({day_text})无法确认已有效完成的原绑定TDX行业/概念成员快照，拒绝以未完成进度或本次新快照替代。",
            status=409,
        )
    return True, dict(bound_pair)


def _resolve_day_sector_snapshots_for_execution(
    plan: Mapping[str, Any],
    *,
    day_key: str,
    fallback_snapshot_ids: Mapping[str, int] | None,
    fallback_resolver: Callable[[], dict[str, int]],
) -> dict[str, int]:
    """按日期解析业务执行所需板块成员快照，严禁动态历史保护日回退本次新快照。"""
    is_protected, bound_pair = _resolve_protected_dynamic_historical_snapshot_pair(
        plan, day_key
    )
    if is_protected:
        assert bound_pair is not None
        return dict(bound_pair)
    snap_by_day = plan.get("sector_snapshot_ids_by_session")
    if isinstance(snap_by_day, Mapping) and day_key in snap_by_day:
        return dict(snap_by_day[day_key])
    return (
        dict(fallback_snapshot_ids)
        if fallback_snapshot_ids is not None
        else fallback_resolver()
    )


def _resolve_sector_transition_snapshots_for_execution(
    plan: Mapping[str, Any],
    *,
    target_text: str,
    previous_text: str,
    stored_prev_snapshots: Mapping[str, int] | None,
    fallback_snapshot_ids: Mapping[str, int] | None,
    fallback_resolver: Callable[[], dict[str, int]],
) -> tuple[dict[str, int], dict[str, int]]:
    """解析 SECTOR_TRANSITION 的目标日与前一日成员快照，严禁受保护历史日回退新快照。"""
    target_snapshots = _resolve_day_sector_snapshots_for_execution(
        plan,
        day_key=target_text,
        fallback_snapshot_ids=fallback_snapshot_ids,
        fallback_resolver=fallback_resolver,
    )
    if stored_prev_snapshots is not None:
        prev_snapshots = dict(stored_prev_snapshots)
    else:
        is_prev_protected, prev_bound = (
            _resolve_protected_dynamic_historical_snapshot_pair(plan, previous_text)
        )
        if is_prev_protected:
            assert prev_bound is not None
            prev_snapshots = dict(prev_bound)
        else:
            explicit_snap_map = plan.get("sector_snapshot_ids_by_session")
            if (
                isinstance(explicit_snap_map, Mapping)
                and previous_text in explicit_snap_map
            ):
                prev_snapshots = dict(explicit_snap_map[previous_text])
            else:
                prev_snapshots = dict(target_snapshots)
    return target_snapshots, prev_snapshots


def _update_plan_sector_snapshots_after_membership_stage(
    plan: dict[str, Any],
    *,
    snapshot_ids: Mapping[str, int],
    units: Sequence[Mapping[str, Any]],
    stored_prev_snaps: Mapping[date, Mapping[str, int]],
) -> None:
    """在板块成员阶段完成后更新计划默认快照映射，同时保护已确认历史绑定及缺证保护日不被覆盖。"""
    plan["sector_snapshot_ids"] = dict(snapshot_ids)
    snap_by_day = plan.get("sector_snapshot_ids_by_session")
    if not isinstance(snap_by_day, dict):
        return
    protected_days = {
        str(x) for x in (plan.get("_dynamic_historical_r03_sessions") or ()) if x
    }
    verified_map = plan.get("_dynamic_historical_r03_verified_snapshots")
    verified_days = (
        {
            str(k): valid_p
            for k, v in verified_map.items()
            if (valid_p := _valid_snapshot_pair_ids(v)) is not None
        }
        if isinstance(verified_map, Mapping)
        else {}
    )

    def _assign_if_unprotected(day_key: str) -> None:
        if not day_key:
            return
        if day_key in protected_days:
            if day_key in verified_days:
                snap_by_day[day_key] = dict(verified_days[day_key])
            else:
                snap_by_day.pop(day_key, None)
            return
        if day_key in verified_days:
            snap_by_day[day_key] = dict(verified_days[day_key])
            return
        snap_by_day[day_key] = dict(snapshot_ids)

    target_day_key = plan.get("target_session")
    if isinstance(target_day_key, str) and target_day_key:
        _assign_if_unprotected(target_day_key)
    for unit in units:
        u_day = unit.get("target_session")
        u_day_key = u_day.isoformat() if isinstance(u_day, date) else str(u_day or "")
        if u_day_key:
            _assign_if_unprotected(u_day_key)
    transition_pairs = plan.get("sector_transition_pairs")
    if isinstance(transition_pairs, Mapping):
        for prev_text in transition_pairs.values():
            if not isinstance(prev_text, str) or not prev_text:
                continue
            prev_day = date.fromisoformat(prev_text)
            if prev_day not in stored_prev_snaps:
                _assign_if_unprotected(prev_text)


def _resolve_r03_session_snapshots_for_execution(
    plan: Mapping[str, Any],
    *,
    day_text: str,
    t1_day: date | None,
    t3_day: date | None,
    fallback_snapshot_ids: Mapping[str, int] | None,
    fallback_resolver: Callable[[], dict[str, int]],
) -> tuple[dict[str, int], dict[str, dict[str, int] | None]]:
    """在 R03 实际执行入口解析主日与 t-1/t-3 端点成员快照。

    - 动态历史补算路径（day_text 属于 plan['_dynamic_historical_r03_sessions']）：
      仅允许使用经前置有效完成进度验证的原绑定快照，严禁回退至 fallback_snapshot_ids 或本次新快照；
      无法确认合法原绑定时抛出 DataJobError 诚实披露缺证。
      t-1 / t-3 端点同样只使用已验证历史原绑定，缺失时传 None。
    - 正常 NON_PIT 初始化与常规当日执行路径：
      完全保留既有解析与回退规则不变。
    """
    is_dynamic_historical, bound_pair = (
        _resolve_protected_dynamic_historical_snapshot_pair(plan, day_text)
    )
    if is_dynamic_historical:
        assert bound_pair is not None
        verified_map = plan.get("_dynamic_historical_r03_verified_snapshots")

        def _verified_ep(ep_day: date | None) -> dict[str, int] | None:
            if ep_day is None or not isinstance(verified_map, Mapping):
                return None
            return _valid_snapshot_pair_ids(verified_map.get(ep_day.isoformat()))

        snaps_for_endpoints: dict[str, dict[str, int] | None] = {
            "t": dict(bound_pair),
            "t1": _verified_ep(t1_day),
            "t3": _verified_ep(t3_day),
        }
        return dict(bound_pair), snaps_for_endpoints

    snap_by_day = plan.get("sector_snapshot_ids_by_session")
    if isinstance(snap_by_day, Mapping) and day_text in snap_by_day:
        resolved_snapshots = dict(snap_by_day[day_text])
    else:
        resolved_snapshots = (
            dict(fallback_snapshot_ids)
            if fallback_snapshot_ids is not None
            else fallback_resolver()
        )
    if isinstance(snap_by_day, Mapping):
        snaps_for_endpoints = {
            "t": resolved_snapshots,
            "t1": (
                snap_by_day.get(t1_day.isoformat())
                if t1_day is not None and t1_day.isoformat() in snap_by_day
                else None
            ),
            "t3": (
                snap_by_day.get(t3_day.isoformat())
                if t3_day is not None and t3_day.isoformat() in snap_by_day
                else None
            ),
        }
    else:
        snaps_for_endpoints = {
            "t": resolved_snapshots,
            "t1": resolved_snapshots,
            "t3": resolved_snapshots,
        }
    return resolved_snapshots, snaps_for_endpoints


def _price_coordinate_versions(
    raw_coverage: Mapping[str, Any], *, cutoff: date
) -> tuple[dict[str, dict[str, Mapping[str, Any]]], str]:
    """按session×坐标读取PG paired capture；TDX package和进程内票据不能回退充数。"""
    if "price_coordinate_versions" not in raw_coverage:
        return {}, "WAITING_FOR_SOURCE_CAPTURE_READER"
    rows = raw_coverage.get("price_coordinate_versions")
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
    versions: dict[str, dict[str, Mapping[str, Any]]] = {}
    seen_coordinates: set[tuple[str, str]] = set()
    for item in rows:
        if not isinstance(item, Mapping):
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        session_text = item.get("session_date")
        capture_id = item.get("source_capture_id")
        coordinate = item.get("price_coordinate")
        if (
            not isinstance(session_text, str)
            or capture_id is not None
            and (type(capture_id) is not int or capture_id <= 0)
            or coordinate not in {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
        ):
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        try:
            session = date.fromisoformat(session_text)
        except ValueError:
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        if session.isoformat() != session_text or session > cutoff:
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        key = (session_text, coordinate)
        if key in seen_coordinates:
            return {}, "PRICE_COORDINATE_COVERAGE_DUPLICATE"
        seen_coordinates.add(key)
        by_coordinate = versions.setdefault(session_text, {})
        if (
            item.get("coverage_status") == "COMPLETE"
            and type(item.get("row_count")) is int
            and item.get("row_count", -1) >= 0
            and type(item.get("expected_row_count")) is int
            and item.get("expected_row_count", -1) >= 0
            and item.get("row_count") == item.get("expected_row_count")
        ):
            by_coordinate[coordinate] = item
    return versions, str(
        raw_coverage.get("price_coordinate_reader_status", "AVAILABLE")
    )


def build_data_job_plan(
    body: Any,
    *,
    cutoff: date,
    raw_coverage: Mapping[str, Any],
    execution_authorized: bool,
    sector_pair: Mapping[str, Any] | None = None,
    _forward_path_seed_availability_out: dict[str, bool] | None = None,
    auto_daily_scope: Mapping[str, Any] | None = None,
    fundamental_source_authorized: bool = False,
    valuation_source_authorized: bool = False,
    specialty_ready: bool = False,
) -> dict[str, Any]:
    from datetime import datetime

    """按官方日历、BaoStock坐标捕获和截止日生成不写数据的任务计划。"""
    request = _request_fields(body)
    sector_pair = sector_pair if isinstance(sector_pair, Mapping) else {}
    if type(cutoff) is not date:
        raise DataJobError("DATA_JOB_CUTOFF_REQUIRED", "服务必须绑定明确研究截止日。")
    mode = request["mode"]
    latest_raw = raw_coverage.get("last_stored_session")
    raw_history_count = request["history_session_count"]
    profile_history = request["profile_history_session_count"]
    retrying_daily = mode == "MANUAL_DAILY" and request["target_session"] is not None
    if mode == "INITIALIZE":
        allow_zero_raw = bool(
            request.get("simplified_init") or request.get("reuse_raw_recompute")
        )
        raw_history_count = _positive_integer(
            raw_history_count,
            "history_session_count",
            allow_zero=allow_zero_raw,
        )
        if profile_history is None:
            biz_span = int(
                request.get("business_output_session_count")
                or request.get("output_session_count")
                or 1
            )
            stored_raw_count = int(raw_coverage.get("stored_session_count") or 0)
            stored_profile = raw_coverage.get("current_profile_history_session_count")
            # 闭合月趋势需覆盖至少 4 个完整自然闭合月 + 当前月，推荐 120 个官方会话（不低于 CORE_MAX_ACTUAL_LOOKBACK）
            recommended_profile_lookback = max(CORE_MAX_ACTUAL_LOOKBACK, 120)
            desired_profile_lookback = (
                max(recommended_profile_lookback, stored_profile)
                if type(stored_profile) is int and stored_profile > 0
                else recommended_profile_lookback
            )
            if raw_history_count > 0:
                available_base = (
                    max(raw_history_count, stored_raw_count)
                    if allow_zero_raw
                    else raw_history_count
                )
            else:
                available_base = stored_raw_count
            usable_for_earliest = max(1, available_base - max(0, biz_span - 1))
            profile_history = min(desired_profile_lookback, usable_for_earliest)
        profile_history = _positive_integer(
            profile_history, "profile_history_session_count"
        )
        if not allow_zero_raw and profile_history > raw_history_count:
            raise DataJobError(
                "DATA_JOB_HISTORY_WINDOW_INVALID",
                "Profile历史窗口不能超过用户显式选择的价格来源会话数。",
            )
    else:
        needs_profile_window = bool(
            {"CORE_PROFILE", "MARKET_PARTICIPATION", "D0", "FOCUS_FORMAL"}
            & set(request["selected_modules"])
        )
        if profile_history is None:
            stored_profile = raw_coverage.get("current_profile_history_session_count")
            if needs_profile_window:
                recommended_profile_lookback = max(CORE_MAX_ACTUAL_LOOKBACK, 120)
                profile_history = (
                    max(recommended_profile_lookback, stored_profile)
                    if type(stored_profile) is int and stored_profile > 0
                    else recommended_profile_lookback
                )
            elif type(stored_profile) is int and stored_profile > 0:
                profile_history = stored_profile
            else:
                profile_history = 1
        profile_history = _positive_integer(
            profile_history, "profile_history_session_count"
        )

    output_counts = request["module_output_session_counts"]
    default_output_count = request["output_session_count"]
    if default_output_count is not None:
        default_output_count = _positive_integer(
            default_output_count, "output_session_count"
        )
    selected_modules = set(request["selected_modules"])
    output_count_fallback = (
        default_output_count if default_output_count is not None else 5
    )
    if request["legacy_request"]:
        d0_requested = _positive_integer(
            request["d0_output_session_count"],
            "d0_output_session_count",
            allow_zero=True,
        )
        d1_requested = _positive_integer(
            request["d1_output_session_count"],
            "d1_output_session_count",
            allow_zero=True,
        )
    else:
        d0_requested = output_counts.get(
            "D0", output_count_fallback if "D0" in selected_modules else 0
        )
        d1_requested = output_counts.get(
            "D1", output_count_fallback if "D1" in selected_modules else 0
        )
        d0_requested = _positive_integer(d0_requested, "D0输出会话数", allow_zero=True)
        d1_requested = _positive_integer(d1_requested, "D1输出会话数", allow_zero=True)
    selected_source_modules = set(request["source_modules"])
    selected_base_modules = set(request["base_modules"])
    selected_research_modules = set(request["research_modules"])
    operation = request["operation"]
    reset_preflight_required = (
        mode == "INITIALIZE"
        and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
    )
    capture_versions, price_reader_status = _price_coordinate_versions(
        raw_coverage, cutoff=cutoff
    )
    if (
        mode == "INITIALIZE"
        and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
    ):
        # 重置预览不能把随后会删除的PG捕获事实当成可复用版本。
        capture_versions = {}
    if mode == "INITIALIZE":
        calendar_id, calendar_revision, all_sessions = _load_official_sessions(cutoff)
        target = (
            _parse_session(request["target_session"])
            if request["target_session"] is not None
            else max((day for day in all_sessions if day <= cutoff), default=None)
        )
        if target is None:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "OFFICIAL_CALENDAR_UNAVAILABLE",
                ["NO_OFFICIAL_SESSION_THROUGH_CUTOFF"],
            )
        if target > cutoff:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "BLOCKED_NOT_AUTHORIZED",
                ["TARGET_AFTER_RESEARCH_CUTOFF"],
                target_session=target.isoformat(),
            )
        if target not in all_sessions:
            raise DataJobError(
                "DATA_JOB_TARGET_NOT_TRADING_SESSION",
                "目标日期不是官方交易会话。",
            )
        eligible = tuple(day for day in all_sessions if day <= target and day <= cutoff)
        daily_sessions = ()
    else:
        calendar_id, calendar_revision, all_sessions = _load_official_sessions(cutoff)
        if retrying_daily:
            target = _parse_session(request["target_session"])
            if target > cutoff:
                return _blocked_plan(
                    mode,
                    cutoff,
                    raw_coverage,
                    "BLOCKED_NOT_AUTHORIZED",
                    ["TARGET_AFTER_RESEARCH_CUTOFF"],
                    target_session=target.isoformat(),
                    calendar_id=calendar_id,
                    calendar_revision=calendar_revision,
                )
            if target not in all_sessions:
                raise DataJobError(
                    "DATA_JOB_TARGET_NOT_TRADING_SESSION",
                    "待恢复任务的目标日期不是官方交易会话。",
                )
            eligible = tuple(
                day for day in all_sessions if day <= target and day <= cutoff
            )
            daily_sessions = ()
        else:
            eligible = tuple(day for day in all_sessions if day <= cutoff)
            if not eligible:
                return _blocked_plan(
                    mode,
                    cutoff,
                    raw_coverage,
                    "OFFICIAL_CALENDAR_UNAVAILABLE",
                    ["NO_OFFICIAL_SESSION_THROUGH_CUTOFF"],
                    target_session=None,
                    calendar_id=calendar_id,
                    calendar_revision=calendar_revision,
                )
            if request["legacy_request"]:
                last_completed = raw_coverage.get("last_completed_research_session")
                last = (
                    _parse_session(last_completed)
                    if last_completed
                    else _parse_session(latest_raw)
                    if latest_raw
                    else None
                )
                daily_sessions = tuple(
                    day for day in eligible if last is None or day > last
                )
                if not daily_sessions:
                    if operation in {"RECOMPUTE", *_CLEANUP_OPERATIONS}:
                        daily_sessions = (eligible[-1],)
                    else:
                        return _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "BLOCKED_NOT_AUTHORIZED",
                            ["NO_AUTHORIZED_NEW_OFFICIAL_SESSION"],
                            target_session=None,
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                target = daily_sessions[-1]
            else:
                # 新版自动断档或逐模块水位决定补算日期；全局研究水位不能遮住落后的单域。
                target = eligible[-1]
                daily_sessions = (target,)
                if isinstance(auto_daily_scope, Mapping):
                    scope_kind = auto_daily_scope.get("kind")
                    if scope_kind == "NOT_INITIALIZED":
                        blocked = _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "NOT_INITIALIZED",
                            ["INITIALIZATION_REQUIRED"],
                            target_session=target.isoformat(),
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                        blocked["daily_scope_summary"] = dict(auto_daily_scope)
                        return blocked
                    if scope_kind == "NO_CHANGE":
                        no_change_plan = _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "NO_CHANGE",
                            [],
                            target_session=target.isoformat(),
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                        no_change_plan["executable"] = False
                        no_change_plan["daily_scope_summary"] = dict(auto_daily_scope)
                        no_change_plan["stage_units"] = []
                        no_change_plan["planned_unit_count"] = 0
                        return no_change_plan
                    if scope_kind == "MATURATION_CHECK_UNAVAILABLE":
                        blocked = _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "BLOCKED_INPUT_UNAVAILABLE",
                            ["MATURATION_SCOPE_CHECK_UNAVAILABLE"],
                            target_session=target.isoformat(),
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                        mat_err = auto_daily_scope.get("maturation_check_error")
                        if mat_err:
                            blocked["reason"] = str(mat_err)
                        blocked["daily_scope_summary"] = dict(auto_daily_scope)
                        return blocked

    use_auto_daily = (
        mode == "MANUAL_DAILY"
        and isinstance(auto_daily_scope, Mapping)
        and auto_daily_scope.get("kind") in {"CONTINUOUS_DAILY", "GAP_BACKFILL"}
    )
    if use_auto_daily:
        baostock_output_sessions = tuple(
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in auto_daily_scope.get("baostock_price_sessions", ())
        )
        raw_request_count = len(baostock_output_sessions)
        raw_history_count = raw_request_count
    else:
        raw_request_count = (
            raw_history_count
            if mode == "INITIALIZE"
            else _positive_integer(
                output_counts.get("BAOSTOCK_PRICES", 1),
                "BaoStock价格输出会话数",
            )
        )
        if mode == "MANUAL_DAILY":
            raw_history_count = raw_request_count
        if (
            mode == "INITIALIZE"
            and raw_request_count > 0
            and len(eligible) < raw_request_count
        ):
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "HISTORY_INSUFFICIENT",
                ["OFFICIAL_CALENDAR_WINDOW_TOO_SHORT"],
                target_session=target.isoformat(),
                requested_history_session_count=raw_request_count,
                official_sessions_available=len(eligible),
                calendar_id=calendar_id,
                calendar_revision=calendar_revision,
            )
        baostock_output_sessions = (
            recent_official_sessions(eligible, through=target, count=raw_request_count)
            if "BAOSTOCK_PRICES" in selected_source_modules and raw_request_count > 0
            else ()
        )
    if mode == "INITIALIZE":
        requested_target_count = raw_request_count
        if requested_target_count > 0 and len(eligible) < requested_target_count:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "HISTORY_INSUFFICIENT",
                ["OFFICIAL_CALENDAR_WINDOW_TOO_SHORT"],
                target_session=target.isoformat(),
                requested_history_session_count=requested_target_count,
                official_sessions_available=len(eligible),
                calendar_id=calendar_id,
                calendar_revision=calendar_revision,
            )
        if requested_target_count > 0:
            windows = select_session_windows(
                eligible,
                through=target,
                raw_history_count=requested_target_count,
                d0_output_count=d0_requested,
                d1_output_count=d1_requested,
            )
            raw_window = (
                windows["raw"] if "BAOSTOCK_PRICES" in selected_source_modules else ()
            )
        else:
            windows = {
                "raw": (),
                "d0": recent_official_sessions(
                    eligible, through=target, count=d0_requested
                ),
                "d1": recent_official_sessions(
                    eligible, through=target, count=d1_requested
                ),
            }
            raw_window = ()
        d0_count = d0_requested
        d1_count = d1_requested
    else:
        if (
            request["profile_history_session_count"] is None
            and len(eligible) > 0
            and profile_history > len(eligible)
        ):
            profile_history = len(eligible)
        if len(eligible) < profile_history:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "HISTORY_INSUFFICIENT",
                ["OFFICIAL_CALENDAR_WINDOW_TOO_SHORT"],
                target_session=target.isoformat(),
                requested_history_session_count=profile_history,
                official_sessions_available=len(eligible),
                calendar_id=calendar_id,
                calendar_revision=calendar_revision,
            )
        raw_window = (
            baostock_output_sessions
            if use_auto_daily
            else recent_official_sessions(
                eligible, through=target, count=raw_request_count
            )
            if "BAOSTOCK_PRICES" in selected_source_modules and raw_request_count > 0
            else ()
        )
        d0_count = (
            len(daily_sessions)
            if request["legacy_request"] and not retrying_daily
            else d0_requested
        )
        d1_count = (
            len(daily_sessions)
            if request["legacy_request"] and not retrying_daily
            else d1_requested
        )

    if d0_count > len(eligible) or d1_count > len(eligible):
        return _blocked_plan(
            mode,
            cutoff,
            raw_coverage,
            "HISTORY_INSUFFICIENT",
            ["REQUESTED_OUTPUT_SESSION_COUNT_EXCEEDS_CALENDAR"],
            target_session=target.isoformat(),
            requested_history_session_count=profile_history,
            official_sessions_available=len(eligible),
            d0_output_session_count=d0_count,
            d1_output_session_count=d1_count,
            calendar_id=calendar_id,
            calendar_revision=calendar_revision,
        )

    module_counts = request["module_output_session_counts"]
    module_output_sessions: dict[str, tuple[date, ...]] = {}
    if use_auto_daily:
        auto_mod_map = auto_daily_scope.get("module_sessions", {})
        for module in sorted(selected_base_modules | selected_research_modules):
            days_list = auto_mod_map.get(module, ())
            module_output_sessions[module] = tuple(
                sorted(
                    {
                        date.fromisoformat(d) if isinstance(d, str) else d
                        for d in days_list
                    }
                )
            )
    else:
        for module in sorted(selected_base_modules | selected_research_modules):
            if module == "D0":
                count = d0_count
            elif module == "D1":
                count = d1_count
            else:
                fallback = (
                    output_count_fallback
                    if module
                    in {
                        "CORE_PROFILE",
                        "CROSS_SECTION",
                        "PRICE_LIMITS",
                        "LIMIT_UP_LADDER",
                        "MARKET_BREADTH",
                        "MARKET_PARTICIPATION",
                        "MARKET_INDICES_ENV",
                        "SECTOR_PULSE",
                        "SECTOR_TRANSITION",
                        "SECTOR_FOLLOWUP",
                        "R03_SECTOR_NATIVE",
                        "R03_SECTOR_ROTATION",
                        "R03_SECTOR_OVERLAP",
                        "R03_SECTOR_LOO",
                        "FOCUS_FORMAL",
                        "D2_LIFECYCLE",
                        "D0",
                        "D1",
                        "FORWARD_PATH",
                        "COHORT_STATS",
                        "FORMAL_FOCUS",
                        "FORMAL_COHORT",
                        "FORMAL_BENCHMARK_M5",
                        "FORMAL_STRUCTURE_EVENTS",
                        "FEP_BASELINE",
                        "OBSERVATION_SEGMENTS",
                        "RPS_PULSE_GROUPS",
                    }
                    else 5
                )
                count = module_counts.get(module, default_output_count or fallback)
            if count == 0:
                module_output_sessions[module] = ()
                continue
            module_output_sessions[module] = _module_output_sessions(
                module=module,
                requested_count=count,
                sessions=eligible,
                target=target,
                operation=operation,
                raw_coverage=raw_coverage,
            )

    sector_followup_due: dict[str, dict[int, date]] = {}
    if "SECTOR_FOLLOWUP" in selected_research_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for t0 in module_output_sessions.get("SECTOR_FOLLOWUP", ()):
            index = official_through_cutoff.index(t0)
            due = {}
            for horizon in (1, 3, 5, 10, 20):
                endpoint_index = index + horizon
                if endpoint_index < len(official_through_cutoff):
                    due[horizon] = official_through_cutoff[endpoint_index]
            sector_followup_due[t0.isoformat()] = due

    sector_transition_pairs: dict[str, str | None] = {}
    if "SECTOR_TRANSITION" in selected_research_modules:
        transition_targets = module_output_sessions.get("SECTOR_TRANSITION", ())
        if not transition_targets:
            transition_targets = module_output_sessions.get("SECTOR_PULSE", ())
        for target_day in transition_targets:
            previous = tuple(session for session in eligible if session < target_day)
            sector_transition_pairs[target_day.isoformat()] = (
                previous[-1].isoformat() if previous else None
            )

    # A05：R03 板块输出日需要官方 t-1 / t-3 端点的 CORE_PROFILE（以及 Rotation 所需 t-1 的
    # CROSS_SECTION / D0 Seed），仅在合法可用基础日范围内做最小前序依赖预热，保持用户业务输出日不变。
    r03_warmup_mods = selected_research_modules & {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }
    r03_warmup_only_profile_days: set[date] = set()
    available_raw_sessions_for_warmup: set[date] = set(raw_window) | {
        date.fromisoformat(s)
        for s, versions in capture_versions.items()
        if {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}.issubset(versions)
    }
    if r03_warmup_mods and operation != "CLEAR_DERIVED":
        r03_t1_warmup: set[date] = set()
        r03_t3_warmup: set[date] = set()
        for r03_mod in r03_warmup_mods:
            for r03_day in module_output_sessions.get(r03_mod, ()):
                if r03_day in eligible:
                    r03_idx = eligible.index(r03_day)
                    if (
                        r03_idx >= 1
                        and r03_idx >= CORE_MAX_ACTUAL_LOOKBACK
                        and eligible[r03_idx - 1] in available_raw_sessions_for_warmup
                    ):
                        r03_t1_warmup.add(eligible[r03_idx - 1])
                    if (
                        r03_idx >= 3
                        and r03_idx - 2 >= CORE_MAX_ACTUAL_LOOKBACK
                        and eligible[r03_idx - 3] in available_raw_sessions_for_warmup
                    ):
                        r03_t3_warmup.add(eligible[r03_idx - 3])
        if "CORE_PROFILE" in selected_base_modules:
            orig_cp = set(module_output_sessions.get("CORE_PROFILE", ()))
            extra_cp = (r03_t1_warmup | r03_t3_warmup) - orig_cp
            if extra_cp:
                r03_warmup_only_profile_days = extra_cp
                module_output_sessions["CORE_PROFILE"] = tuple(
                    sorted(orig_cp | extra_cp)
                )
                # CORE_PROFILE 在带显式研究总体捕获下强制依赖同日 CROSS_SECTION，
                # 必须同步将预热日并入 CROSS_SECTION，避免全新 INITIALIZE (N>M) 报 PROFILE_CROSS_SECTION_SCOPE_NOT_FOUND
                if "CROSS_SECTION" in selected_base_modules:
                    orig_cs_for_cp = set(
                        module_output_sessions.get("CROSS_SECTION", ())
                    )
                    if extra_cp - orig_cs_for_cp:
                        module_output_sessions["CROSS_SECTION"] = tuple(
                            sorted(orig_cs_for_cp | extra_cp)
                        )
        if "R03_SECTOR_ROTATION" in r03_warmup_mods and r03_t1_warmup:
            if "CROSS_SECTION" in selected_base_modules:
                orig_cs = set(module_output_sessions.get("CROSS_SECTION", ()))
                if r03_t1_warmup - orig_cs:
                    module_output_sessions["CROSS_SECTION"] = tuple(
                        sorted(orig_cs | r03_t1_warmup)
                    )
            if "D0" in selected_research_modules:
                orig_d0 = set(module_output_sessions.get("D0", ()))
                if r03_t1_warmup - orig_d0:
                    module_output_sessions["D0"] = tuple(
                        sorted(orig_d0 | r03_t1_warmup)
                    )

    d0_sessions = module_output_sessions.get("D0", ())
    d1_sessions = module_output_sessions.get("D1", ())
    if request["legacy_request"] and mode == "MANUAL_DAILY" and not retrying_daily:
        d0_sessions = daily_sessions if d0_count else ()
        d1_sessions = daily_sessions if d1_count else ()
        module_output_sessions["D0"] = d0_sessions
        module_output_sessions["D1"] = d1_sessions
    focus_sessions = (
        module_output_sessions.get("FOCUS_FORMAL", ())
        if not request["legacy_request"]
        else d0_sessions
    )
    profile_dates = (
        tuple(sorted(module_output_sessions.get("CORE_PROFILE", ())))
        if not request["legacy_request"]
        else tuple(
            sorted(
                set(d0_sessions)
                | set(d1_sessions)
                | ({target} if mode == "INITIALIZE" else set())
            )
        )
    )
    market_sessions = (
        tuple(sorted(module_output_sessions.get("MARKET_BREADTH", ())))
        if not request["legacy_request"]
        else raw_window
        if mode == "INITIALIZE"
        else daily_sessions
    )
    participation_sessions = (
        tuple(sorted(module_output_sessions.get("MARKET_PARTICIPATION", ())))
        if not request["legacy_request"]
        else profile_dates
    )

    if (
        request["profile_history_session_count"] is None
        and (
            mode == "MANUAL_DAILY" or (mode == "INITIALIZE" and raw_history_count == 0)
        )
        and selected_modules
        & {"CORE_PROFILE", "MARKET_PARTICIPATION", "D0", "FOCUS_FORMAL"}
    ):
        # 未显式指定画像窗口时，按最早实际正式画像输出日，从PG真实paired capture和本次待采日
        # 自动确定合法窗口上限（保留基础覆盖限制，不触发额外采集，且不被旧 70/73 锁死）。
        formal_profile_days = set(profile_dates) - set(r03_warmup_only_profile_days)
        profile_target_days = tuple(
            sorted(
                formal_profile_days
                | set(d0_sessions)
                | set(focus_sessions)
                | set(participation_sessions)
            )
        )
        paired_capture_sessions = {
            date.fromisoformat(session_text)
            for session_text, versions in capture_versions.items()
            if {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}.issubset(versions)
        }
        if "BAOSTOCK_PRICES" in selected_source_modules:
            paired_capture_sessions.update(baostock_output_sessions)
        if profile_target_days:
            available_windows = [
                sum(session <= day for session in paired_capture_sessions)
                for day in profile_target_days
            ]
            minimum_available_window = min(available_windows)
            if minimum_available_window > 0:
                profile_history = min(profile_history, minimum_available_window)

    stored_d1_window = raw_coverage.get("current_d1_history_session_count")
    d1_window_ambiguous = raw_coverage.get("d1_history_window_ambiguous") is True
    current_d1_window = request["d1_history_session_count"]
    if current_d1_window is None:
        current_d1_window = stored_d1_window
    if current_d1_window is None and not d1_window_ambiguous:
        from stock_a.application.source_research_day import (
            D1_DEFAULT_HISTORY_SESSION_COUNT,
        )

        current_d1_window = D1_DEFAULT_HISTORY_SESSION_COUNT
    required_raw_sessions: set[date] = set(raw_window)
    profile_inputs: dict[date, tuple[date, ...]] = {}
    d0_inputs: dict[date, tuple[date, ...]] = {}
    d0_profile_inputs: dict[date, tuple[date, ...]] = {}
    market_inputs: dict[date, tuple[date, ...]] = {}
    d1_inputs: dict[date, tuple[date, ...]] = {}
    for day in profile_dates:
        try:
            eff_prof_hist = profile_history
            if day in r03_warmup_only_profile_days:
                avail_upto = sum(
                    1
                    for s in eligible
                    if s <= day and s in available_raw_sessions_for_warmup
                )
                if avail_upto > 0:
                    eff_prof_hist = min(profile_history, avail_upto)
            profile_inputs[day] = recent_official_sessions(
                eligible, through=day, count=eff_prof_hist
            )
            required_raw_sessions.update(profile_inputs[day])
        except DataJobError:
            profile_inputs[day] = ()
    for day in market_sessions:
        try:
            market_inputs[day] = recent_official_sessions(
                eligible, through=day, count=5
            )
            required_raw_sessions.update(market_inputs[day])
        except DataJobError:
            market_inputs[day] = ()
    for day in d0_sessions:
        previous = tuple(session for session in eligible if session < day)
        if previous:
            d0_inputs[day] = (previous[-1], day)
            required_raw_sessions.update(d0_inputs[day])
            if day in r03_warmup_only_profile_days and profile_inputs.get(day):
                d0_profile_inputs[day] = profile_inputs[day]
                required_raw_sessions.update(d0_profile_inputs[day])
            else:
                try:
                    d0_profile_inputs[day] = recent_official_sessions(
                        eligible, through=day, count=profile_history
                    )
                    required_raw_sessions.update(d0_profile_inputs[day])
                except DataJobError:
                    d0_profile_inputs[day] = profile_inputs.get(day, ())
                    required_raw_sessions.update(d0_profile_inputs[day])
        else:
            d0_inputs[day] = ()
    if d1_sessions and current_d1_window is not None:
        for day in d1_sessions:
            try:
                d1_inputs[day] = recent_official_sessions(
                    eligible, through=day, count=max(2, current_d1_window)
                )
                required_raw_sessions.update(d1_inputs[day])
            except DataJobError:
                d1_inputs[day] = ()
    if "SECTOR_PULSE" in selected_research_modules:
        required_raw_sessions.update(module_output_sessions.get("SECTOR_PULSE", ()))
    if "FOCUS_FORMAL" in selected_research_modules:
        required_raw_sessions.update(module_output_sessions.get("FOCUS_FORMAL", ()))
    if "D2_LIFECYCLE" in selected_research_modules:
        required_raw_sessions.update(module_output_sessions.get("D2_LIFECYCLE", ()))
    if "SECTOR_TRANSITION" in selected_research_modules:
        eligible_pos_trans = {session: idx for idx, session in enumerate(eligible)}
        for target_text, previous_text in sector_transition_pairs.items():
            target_day_t = date.fromisoformat(target_text)
            required_raw_sessions.add(target_day_t)
            if previous_text is not None:
                prev_day_t = date.fromisoformat(previous_text)
                required_raw_sessions.add(prev_day_t)
                prev_idx_t = eligible_pos_trans.get(prev_day_t)
                if prev_idx_t is not None:
                    required_raw_sessions.update(
                        eligible[max(0, prev_idx_t - 23) : prev_idx_t + 1]
                    )
    if "SECTOR_FOLLOWUP" in selected_research_modules:
        for t0_text, due_targets in sector_followup_due.items():
            required_raw_sessions.add(date.fromisoformat(t0_text))
            required_raw_sessions.update(due_targets.values())
    if "MARKET_PARTICIPATION" in selected_base_modules:
        required_raw_sessions.update(
            module_output_sessions.get("MARKET_PARTICIPATION", ())
        )
    # 派生模块仍需从PG已存Raw输入绑定唯一paired capture；仅显式选择来源层
    # 时才允许发起来源请求。Forward还需加入截止内实际到期的端点会话。
    for module in (
        "PRICE_LIMITS",
        "LIMIT_UP_LADDER",
        "CROSS_SECTION",
        "MARKET_INDICES_ENV",
        "FORWARD_PATH",
        "COHORT_STATS",
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "FORMAL_BENCHMARK_M5",
        "FORMAL_STRUCTURE_EVENTS",
        "FEP_BASELINE",
        "OBSERVATION_SEGMENTS",
        "RPS_PULSE_GROUPS",
    ):
        required_raw_sessions.update(module_output_sessions.get(module, ()))
    if "RPS_PULSE_GROUPS" in selected_research_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for rps_day in module_output_sessions.get("RPS_PULSE_GROUPS", ()):
            if rps_day in official_through_cutoff:
                rps_idx = official_through_cutoff.index(rps_day)
                if rps_idx > 0:
                    required_raw_sessions.add(official_through_cutoff[rps_idx - 1])
    # C03：单选 CROSS_SECTION 时自动纳入最多 24 个官方会话预热（覆盖 rps20_delta3 = target - 23）
    if "CROSS_SECTION" in selected_base_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for cs_day in module_output_sessions.get("CROSS_SECTION", ()):
            if cs_day in official_through_cutoff:
                cs_idx = official_through_cutoff.index(cs_day)
                required_raw_sessions.update(
                    official_through_cutoff[max(0, cs_idx - 23) : cs_idx + 1]
                )
    if "FORWARD_PATH" in selected_research_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for target_day in module_output_sessions.get("FORWARD_PATH", ()):
            target_index = official_through_cutoff.index(target_day)
            for horizon in (1, 3, 5, 10, 20):
                endpoint_index = target_index + horizon
                if endpoint_index < len(official_through_cutoff):
                    required_raw_sessions.add(official_through_cutoff[endpoint_index])
    r03_plan_mods = selected_research_modules & {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }
    if r03_plan_mods:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for r03_mod in r03_plan_mods:
            for target_day in module_output_sessions.get(r03_mod, ()):
                required_raw_sessions.add(target_day)
                if target_day in official_through_cutoff:
                    t_idx = official_through_cutoff.index(target_day)
                    if t_idx >= 1:
                        required_raw_sessions.add(official_through_cutoff[t_idx - 1])
                    if t_idx >= 3:
                        required_raw_sessions.add(official_through_cutoff[t_idx - 3])
    raw_window = tuple(sorted(required_raw_sessions))
    if operation == "CLEAR_DERIVED":
        raw_window = ()

    price_coordinates = ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
    price_capture_inputs: list[dict[str, Any]] = []
    raw_window_sessions = {session.isoformat() for session in raw_window}
    for session_text, by_coordinate in sorted(capture_versions.items()):
        if session_text not in raw_window_sessions:
            continue
        for coordinate in price_coordinates:
            version = by_coordinate.get(coordinate)
            if version is not None:
                price_capture_inputs.append(
                    {
                        "session_date": session_text,
                        "source_capture_id": version["source_capture_id"],
                        "price_coordinate": coordinate,
                    }
                )
    stored_price_sessions = {
        session_text
        for session_text, versions in capture_versions.items()
        if all(coordinate in versions for coordinate in price_coordinates)
    }
    missing_price_inputs: list[dict[str, str]] = []
    for day in raw_window:
        session_text = day.isoformat()
        by_coordinate = capture_versions.get(session_text, {})
        missing_coordinates = [
            coordinate
            for coordinate in price_coordinates
            if coordinate not in by_coordinate
        ]
        if missing_coordinates:
            missing_price_inputs.extend(
                {
                    "session_date": session_text,
                    "price_coordinate": coordinate,
                }
                for coordinate in missing_coordinates
            )
    selected_window_capture_ids = {
        item["source_capture_id"]
        for item in price_capture_inputs
        if item["session_date"] in raw_window_sessions
        and type(item["source_capture_id"]) is int
        and item["source_capture_id"] > 0
    }
    has_any_captured_facts = any(
        any(coordinate in by_coordinate for coordinate in price_coordinates)
        for session_text, by_coordinate in capture_versions.items()
        if session_text in raw_window_sessions
    )
    endpoint_capture_ids_by_session: dict[str, int] = {}
    endpoint_capture_ids_by_coordinate: dict[str, dict[str, int]] = {
        coordinate: {} for coordinate in price_coordinates
    }
    for day in raw_window:
        day_text = day.isoformat()
        by_coord = capture_versions.get(day_text, {})
        for coordinate in price_coordinates:
            version = by_coord.get(coordinate)
            capture_id = version.get("source_capture_id") if version else None
            if type(capture_id) is int and capture_id > 0:
                endpoint_capture_ids_by_coordinate[coordinate][day_text] = capture_id
        qfq_capture_id = endpoint_capture_ids_by_coordinate["FORWARD_ADJUSTED"].get(
            day_text
        )
        if qfq_capture_id is not None:
            # 历史 R03/Profile 默认所需坐标是 QFQ；未复权消费者从坐标映射单独取 RAW。
            endpoint_capture_ids_by_session[day_text] = qfq_capture_id
    has_capture_split = any(
        by_coordinate.get("RAW_UNADJUSTED", {}).get("source_capture_id")
        != by_coordinate.get("FORWARD_ADJUSTED", {}).get("source_capture_id")
        for session_text, by_coordinate in capture_versions.items()
        if session_text in raw_window_sessions
        and all(coordinate in by_coordinate for coordinate in price_coordinates)
    )
    price_capture_window_status = (
        "NO_CAPTURE_YET"
        if not has_any_captured_facts
        else "PER_SESSION_COORDINATE_CAPTURES"
        if (
            len(selected_window_capture_ids) > 1
            or has_capture_split
            or any(
                by_coordinate.get(coordinate, {}).get("source_capture_id") is None
                for session_text, by_coordinate in capture_versions.items()
                if session_text in raw_window_sessions
                for coordinate in price_coordinates
                if coordinate in by_coordinate
            )
        )
        and not missing_price_inputs
        else "PAIRED_CAPTURE_ID_AVAILABLE"
        if not missing_price_inputs
        else "PAIRED_CAPTURE_INCOMPLETE"
    )
    endpoint_capture_ids_by_session_coordinate = endpoint_capture_ids_by_coordinate
    missing_raw = sorted({item["session_date"] for item in missing_price_inputs})
    source_will_fill_prices = "BAOSTOCK_PRICES" in selected_source_modules
    fillable_price_sessions = {day.isoformat() for day in baostock_output_sessions}
    raw_input_unavailable = {
        session
        for session in missing_raw
        if not source_will_fill_prices or session not in fillable_price_sessions
    }
    d0_insufficient = [
        day.isoformat()
        for day in d0_sessions
        if not d0_inputs.get(day)
        or (
            not source_will_fill_prices
            and any(
                session.isoformat() in raw_input_unavailable
                for session in (
                    *d0_inputs.get(day, ()),
                    *d0_profile_inputs.get(day, ()),
                )
            )
        )
    ]
    d1_insufficient = [
        day.isoformat()
        for day in d1_sessions
        if current_d1_window is None
        or len(d1_inputs.get(day, ())) < max(2, current_d1_window)
        or (
            not source_will_fill_prices
            and any(
                item.isoformat() in raw_input_unavailable
                for item in d1_inputs.get(day, ())
            )
        )
    ]
    profile_window_by_date = {
        day: len(profile_inputs.get(day, ())) for day in profile_dates
    }
    profile_insufficient = [
        day.isoformat()
        for day in profile_dates
        if profile_window_by_date.get(day, 0)
        < min(CORE_MAX_ACTUAL_LOOKBACK, profile_history)
        or (
            not source_will_fill_prices
            and any(
                item.isoformat() in raw_input_unavailable
                for item in profile_inputs.get(day, ())
            )
        )
    ]
    completed_sessions_by_module = raw_coverage.get("module_completed_sessions", {})
    if not isinstance(completed_sessions_by_module, Mapping):
        completed_sessions_by_module = {}

    def _module_completed_for_session(module: str, session: date) -> bool:
        completed_list = completed_sessions_by_module.get(module, ())
        return isinstance(completed_list, Sequence) and session.isoformat() in set(
            completed_list
        )

    planned_profile_ready = {
        item.isoformat()
        for item in profile_dates
        if item.isoformat() not in profile_insufficient
    }
    stored_profile_ready = {
        day.isoformat()
        for day in set(d0_sessions) | set(focus_sessions) | set(participation_sessions)
        if _module_completed_for_session("CORE_PROFILE", day)
    }
    profile_ready_sessions = planned_profile_ready | stored_profile_ready
    sector_pulse_insufficient = {
        day.isoformat()
        for day in module_output_sessions.get("SECTOR_PULSE", ())
        if not source_will_fill_prices and day.isoformat() in raw_input_unavailable
    }
    d0_ready_sessions = {
        day.isoformat() for day in d0_sessions if day.isoformat() not in d0_insufficient
    } | {
        day.isoformat()
        for day in focus_sessions
        if _module_completed_for_session("D0", day)
    }
    planned_breadth_ready = {
        day.isoformat()
        for day in market_sessions
        if len(market_inputs.get(day, ())) == 5
        and (
            source_will_fill_prices
            or not any(
                item.isoformat() in raw_input_unavailable
                for item in market_inputs.get(day, ())
            )
        )
        and operation != "CLEAR_DERIVED"
    }
    stored_breadth_ready = {
        day.isoformat()
        for day in participation_sessions
        if _module_completed_for_session("MARKET_BREADTH", day)
    }
    breadth_ready_sessions = planned_breadth_ready | stored_breadth_ready
    if "D0" in selected_research_modules:
        profile_insufficient.extend(
            day.isoformat()
            for day in d0_sessions
            if day.isoformat() not in profile_ready_sessions
        )
    if "FOCUS_FORMAL" in selected_research_modules:
        profile_insufficient.extend(
            day.isoformat()
            for day in focus_sessions
            if day.isoformat() not in profile_ready_sessions
        )
    profile_insufficient = sorted(set(profile_insufficient))
    eligible_index = {session: idx for idx, session in enumerate(eligible)}
    sector_transition_insufficient: set[str] = set()
    for target_text, previous_text in sector_transition_pairs.items():
        if previous_text is None:
            sector_transition_insufficient.add(target_text)
            continue
        prev_idx_t = eligible_index.get(date.fromisoformat(previous_text), -1)
        target_idx_t = eligible_index.get(date.fromisoformat(target_text), -1)
        if prev_idx_t < 23 or target_idx_t <= prev_idx_t:
            sector_transition_insufficient.add(target_text)
            continue
        trans_required_window = eligible[prev_idx_t - 23 : target_idx_t + 1]
        if any(
            day_req.isoformat() in raw_input_unavailable
            for day_req in trans_required_window
        ):
            sector_transition_insufficient.add(target_text)
    planned_seed_sessions = {
        day
        for day in d0_sessions
        if day.isoformat() not in d0_insufficient
        and day.isoformat() not in profile_insufficient
    }

    def seed_available(session: date) -> bool:
        if session in planned_seed_sessions:
            return True
        return _module_completed_for_session("SEED", session)

    forward_path_sessions = module_output_sessions.get("FORWARD_PATH", ())
    if _forward_path_seed_availability_out is not None and forward_path_sessions:
        sessions_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        session_indexes = {
            session: index for index, session in enumerate(sessions_through_cutoff)
        }
        for target_session in forward_path_sessions:
            index = session_indexes.get(target_session)
            if index is None or index + 1 >= len(sessions_through_cutoff):
                continue
            t1_session = sessions_through_cutoff[index + 1]
            _forward_path_seed_availability_out[t1_session.isoformat()] = (
                seed_available(t1_session)
            )

    sector_pulse_insufficient = sorted(
        {
            *sector_pulse_insufficient,
            *(
                day.isoformat()
                for day in module_output_sessions.get("SECTOR_PULSE", ())
                if not seed_available(day)
            ),
        }
    )
    focus_insufficient = {
        day.isoformat()
        for day in focus_sessions
        if day.isoformat() in d0_insufficient
        or day.isoformat() in profile_insufficient
        or day.isoformat() not in d0_ready_sessions
    }
    market_insufficient = {
        day.isoformat()
        for day in market_sessions
        if len(market_inputs.get(day, ())) < 5
        or (
            not source_will_fill_prices
            and any(
                item.isoformat() in raw_input_unavailable
                for item in market_inputs.get(day, ())
            )
        )
    }
    market_participation_insufficient = {
        day.isoformat()
        for day in participation_sessions
        if day.isoformat() in profile_insufficient
        or day.isoformat() in market_insufficient
        or day.isoformat() not in profile_ready_sessions
        or day.isoformat() not in breadth_ready_sessions
        or (not source_will_fill_prices and day.isoformat() in raw_input_unavailable)
    }
    sector_followup_insufficient = {
        t0
        for t0, due in sector_followup_due.items()
        if not source_will_fill_prices
        and any(
            session.isoformat() in raw_input_unavailable
            for session in (date.fromisoformat(t0), *due.values())
        )
    }
    units: list[dict[str, Any]] = []
    planned_valuation_days: set[date] = set()
    if use_auto_daily and "BAOSTOCK_PRICES" in selected_source_modules:
        valuation_day = auto_daily_scope.get("valuation_pending_session")
        if isinstance(valuation_day, str):
            val_day_obj = date.fromisoformat(valuation_day)
            planned_valuation_days.add(val_day_obj)
            _unit(
                units,
                stage="FUND_VALUATION",
                target_session=val_day_obj,
                business_table="stock.fund_valuation_day",
            )
    if (
        fundamental_source_authorized
        and operation == "FILL_MISSING"
        and selected_source_modules & {"BAOSTOCK_PRICES", "BAOSTOCK_UNIVERSE"}
        and (
            not use_auto_daily
            or auto_daily_scope.get("fundamental_due_checks") != 0
            or auto_daily_scope.get("basic_needed")
        )
    ):
        _unit(
            units,
            stage="FUND_QUARTER",
            target_session=target,
            business_table="stock.fund_quarter_check",
        )
    if (
        specialty_ready
        and operation in {"FILL_MISSING", "RECOMPUTE"}
        and (
            (use_auto_daily and auto_daily_scope.get("fund_change_pending"))
            or (not use_auto_daily and profile_history > 0)
        )
    ):
        _unit(
            units,
            stage="FUND_CHANGE",
            target_session=target,
            business_table="stock.fund_change_fact",
        )
    if "BAOSTOCK_PRICES" in selected_source_modules:
        for day in baostock_output_sessions:
            versions = capture_versions.get(day.isoformat(), {})
            paired_capture_id = None
            if all(coordinate in versions for coordinate in price_coordinates):
                capture_ids = {
                    versions[coordinate].get("source_capture_id")
                    for coordinate in price_coordinates
                    if type(versions[coordinate].get("source_capture_id")) is int
                    and versions[coordinate]["source_capture_id"] > 0
                }
                if len(capture_ids) == 1 and all(
                    type(versions[coordinate].get("source_capture_id")) is int
                    and versions[coordinate]["source_capture_id"] > 0
                    for coordinate in price_coordinates
                ):
                    paired_capture_id = next(iter(capture_ids))
            waiting_for_reader = price_reader_status != "AVAILABLE"
            _unit(
                units,
                stage="SOURCE_BAOSTOCK_PRICES",
                target_session=day,
                business_table="stock.source_raw_daily",
                status="NOT_COMPUTED" if waiting_for_reader else "NOT_STARTED",
                error_code=(
                    (
                        "SOURCE_CAPTURE_READER_NOT_CONNECTED"
                        if price_reader_status.startswith("WAITING")
                        else "PRICE_COORDINATE_COVERAGE_UNAVAILABLE"
                    )
                    if waiting_for_reader
                    else None
                ),
                error_message=(
                    (
                        "尚无BaoStock价格capture只读覆盖读取器；等待接通后再确认可复用输入。"
                        if price_reader_status.startswith("WAITING")
                        else "BaoStock价格capture只读覆盖读取无效或未通过；保留未计算状态。"
                    )
                    if waiting_for_reader
                    else None
                ),
                source_capture_id=paired_capture_id,
                price_coordinates=price_coordinates,
            )
            if (
                valuation_source_authorized
                and "RAW_UNADJUSTED" in price_coordinates
                and day not in planned_valuation_days
            ):
                planned_valuation_days.add(day)
                _unit(
                    units,
                    stage="FUND_VALUATION",
                    target_session=day,
                    business_table="stock.fund_valuation_day",
                )
    if "TDX_SECTOR_MEMBERS" in selected_source_modules:
        if not use_auto_daily or bool(
            isinstance(auto_daily_scope, Mapping)
            and auto_daily_scope.get("tdx_needed", True)
        ):
            for table in _STAGE_TABLES["SOURCE_SECTOR_MEMBERS"]:
                _unit(
                    units,
                    stage="SOURCE_SECTOR_MEMBERS",
                    target_session=target,
                    business_table=table,
                )
    if "BAOSTOCK_UNIVERSE" in selected_source_modules:
        basic_unit_needed = True
        if use_auto_daily and isinstance(auto_daily_scope, Mapping):
            basic_unit_needed = bool(auto_daily_scope.get("basic_needed", False))
            universe_output_sessions = tuple(
                date.fromisoformat(d) if isinstance(d, str) else d
                for d in auto_daily_scope.get("universe_sessions", ())
            )
        elif raw_window:
            universe_output_sessions = tuple(raw_window)
        elif mode == "INITIALIZE":
            universe_output_sessions = tuple(windows["raw"])
        else:
            univ_count = _positive_integer(
                output_counts.get("BAOSTOCK_UNIVERSE", 1),
                "BaoStock名录输出会话数",
            )
            universe_output_sessions = tuple(
                recent_official_sessions(eligible, through=target, count=univ_count)
            )
        if basic_unit_needed:
            _unit(
                units,
                stage="SOURCE_BAOSTOCK_UNIVERSE",
                target_session=target,
                business_table="stock.source_baostock_stock_basic",
            )
        for day in universe_output_sessions:
            _unit(
                units,
                stage="SOURCE_BAOSTOCK_UNIVERSE",
                target_session=day,
                business_table="stock.source_baostock_session_directory",
            )
    else:
        universe_output_sessions = ()
    if "BAOSTOCK_MARKET_INDICES" in selected_source_modules:
        if use_auto_daily and isinstance(auto_daily_scope, Mapping):
            index_output_sessions = tuple(
                date.fromisoformat(d) if isinstance(d, str) else d
                for d in auto_daily_scope.get("index_sessions", ())
            )
        elif raw_window:
            index_output_sessions = tuple(raw_window)
        elif mode == "INITIALIZE":
            index_output_sessions = tuple(windows["raw"])
        else:
            index_output_sessions = (target,)
        if not use_auto_daily or index_output_sessions:
            for table in _STAGE_TABLES["SOURCE_BAOSTOCK_MARKET_INDICES"]:
                _unit(
                    units,
                    stage="SOURCE_BAOSTOCK_MARKET_INDICES",
                    target_session=target,
                    business_table=table,
                )
    else:
        index_output_sessions = ()
    for day in module_output_sessions.get("PRICE_LIMITS", ()):
        _unit(
            units,
            stage="PRICE_LIMITS",
            target_session=date.fromisoformat(day) if isinstance(day, str) else day,
            business_table="stock.source_price_limit_day_facts",
            status="NOT_STARTED",
        )
    planned_ladder_days = module_output_sessions.get("LIMIT_UP_LADDER", ())
    for day in planned_ladder_days:
        day_obj = date.fromisoformat(day) if isinstance(day, str) else day
        _unit(
            units,
            stage="LIMIT_UP_LADDER",
            target_session=day_obj,
            business_table="stock.source_limit_up_streak_day_facts",
        )
    limit_output_days = {
        date.fromisoformat(day) if isinstance(day, str) else day
        for day in planned_ladder_days
    }
    limit_birth_only_days: set[date] = set()
    limit_outcome_only_days: set[date] = set()
    if use_auto_daily:
        limit_output_days.update(
            date.fromisoformat(day)
            for day in auto_daily_scope.get("limit_research_only_sessions", ())
        )
        limit_outcome_only_days.update(
            date.fromisoformat(day)
            for day in auto_daily_scope.get("limit_outcome_only_sessions", ())
        )
        limit_birth_only_days.update(
            date.fromisoformat(day)
            for day in auto_daily_scope.get("limit_birth_only_sessions", ())
        )
        limit_outcome_only_days -= limit_output_days
        limit_birth_only_days -= limit_output_days | limit_outcome_only_days
    for day_obj in sorted(limit_birth_only_days) if specialty_ready else ():
        _unit(
            units,
            stage="LIMIT_RESEARCH_EVENTS",
            target_session=day_obj,
            business_table=_LIMIT_RESEARCH_STAGE_TABLES["LIMIT_RESEARCH_EVENTS"],
        )
    for day_obj in sorted(limit_outcome_only_days) if specialty_ready else ():
        _unit(
            units,
            stage="LIMIT_RESEARCH_OUTCOME",
            target_session=day_obj,
            business_table=_LIMIT_RESEARCH_STAGE_TABLES["LIMIT_RESEARCH_OUTCOME"],
        )
    for day_obj in sorted(limit_output_days) if specialty_ready else ():
        for stage, table in _LIMIT_RESEARCH_STAGE_TABLES.items():
            _unit(units, stage=stage, target_session=day_obj, business_table=table)
    for day in module_output_sessions.get("CROSS_SECTION", ()):
        day_obj = date.fromisoformat(day) if isinstance(day, str) else day
        for table in _STAGE_TABLES["CROSS_SECTION"]:
            _unit(
                units,
                stage="CROSS_SECTION",
                target_session=day_obj,
                business_table=table,
                status="NOT_STARTED",
            )
    for day in module_output_sessions.get("MARKET_INDICES_ENV", ()):
        day_obj = date.fromisoformat(day) if isinstance(day, str) else day
        for table in _STAGE_TABLES["MARKET_INDICES_ENV"]:
            _unit(
                units,
                stage="MARKET_INDICES_ENV",
                target_session=day_obj,
                business_table=table,
                status="NOT_STARTED",
            )
    for day in market_sessions:
        status = (
            "NOT_COMPUTED" if day.isoformat() in market_insufficient else "NOT_STARTED"
        )
        for table in _STAGE_TABLES["MARKET_BREADTH"]:
            _unit(
                units,
                stage="MARKET_BREADTH",
                target_session=day,
                business_table=table,
                status=status,
                error_code="MARKET_BREADTH_HISTORY_INSUFFICIENT"
                if status == "NOT_COMPUTED"
                else None,
                error_message="市场宽度要求的前序官方Raw会话不在本任务范围内。"
                if status == "NOT_COMPUTED"
                else None,
            )
    for day in profile_dates:
        status = (
            "NOT_COMPUTED" if day.isoformat() in profile_insufficient else "NOT_STARTED"
        )
        _unit(
            units,
            stage="CORE_PROFILE",
            target_session=day,
            business_table="stock.source_symbol_price_profiles",
            status=status,
            error_code="PROFILE_HISTORY_INSUFFICIENT"
            if status == "NOT_COMPUTED"
            else None,
            error_message="请求的历史窗口不在本任务Raw范围内，保留未计算状态。"
            if status == "NOT_COMPUTED"
            else None,
        )
    for day in participation_sessions:
        status = (
            "NOT_COMPUTED"
            if day.isoformat() in market_participation_insufficient
            else "NOT_STARTED"
        )
        for table in _STAGE_TABLES["MARKET_PARTICIPATION"]:
            _unit(
                units,
                stage="MARKET_PARTICIPATION",
                target_session=day,
                business_table=table,
                status=status,
                error_code="MARKET_PARTICIPATION_INPUT_UNAVAILABLE"
                if status == "NOT_COMPUTED"
                else None,
                error_message="市场宽度或该日Core/Profile窗口未闭合。"
                if status == "NOT_COMPUTED"
                else None,
            )
    for day in d0_sessions:
        insufficient_output = day.isoformat() in d0_insufficient
        insufficient_profile = day.isoformat() in profile_insufficient
        status = (
            "NOT_COMPUTED"
            if insufficient_output or insufficient_profile
            else "NOT_STARTED"
        )
        code = (
            "D0_OUTPUT_HISTORY_INSUFFICIENT"
            if insufficient_output
            else "PROFILE_HISTORY_INSUFFICIENT"
            if insufficient_profile
            else None
        )
        message = (
            "输出目标日或其前一官方会话不在本任务Raw范围内。"
            if insufficient_output
            else "静态研究所需Core/Profile历史窗口不可用。"
            if insufficient_profile
            else None
        )
        for table in _STAGE_TABLES["STATIC_RESEARCH"]:
            _unit(
                units,
                stage="STATIC_RESEARCH",
                target_session=day,
                business_table=table,
                status=status,
                error_code=code,
                error_message=message,
            )
    for day in d0_sessions:
        status = "NOT_COMPUTED" if day.isoformat() in d0_insufficient else "NOT_STARTED"
        for table in (
            "stock.source_d0_launch_day_facts",
            "stock.source_research_enrollments",
        ):
            _unit(
                units,
                stage="D0_D1",
                target_session=day,
                business_table=table,
                status=status,
                error_code="D0_OUTPUT_HISTORY_INSUFFICIENT"
                if status == "NOT_COMPUTED"
                else None,
                error_message="输出目标日或其前一官方会话不在本任务Raw范围内。"
                if status == "NOT_COMPUTED"
                else None,
            )
    for day in focus_sessions:
        formal_status = (
            "NOT_COMPUTED" if day.isoformat() in focus_insufficient else "NOT_STARTED"
        )
        rules_status = (
            "NOT_COMPUTED"
            if day.isoformat() in focus_insufficient
            or day.isoformat() in d1_insufficient
            else "NOT_STARTED"
        )
        t0_status = (
            "NOT_COMPUTED"
            if day.isoformat() in focus_insufficient
            or (
                sector_pair.get("status") != "AVAILABLE"
                and "TDX_SECTOR_MEMBERS" not in selected_source_modules
            )
            else "NOT_STARTED"
        )
        _unit(
            units,
            stage="FOCUS_FORMAL",
            target_session=day,
            business_table="stock.source_d0_formal_admission_day_facts",
            status=formal_status,
            error_code="FORMAL_ADMISSION_INPUT_INSUFFICIENT"
            if formal_status == "NOT_COMPUTED"
            else None,
            error_message="D0或Core/Profile前置事实未闭合，正式Focus准入保留未计算。"
            if formal_status == "NOT_COMPUTED"
            else None,
        )
        _unit(
            units,
            stage="FOCUS_RESEARCH_CONTEXT",
            target_session=day,
            business_table="stock.source_rule_evaluations",
            status=rules_status,
            error_code=(
                "FROZEN_RULE_INPUTS_UNAVAILABLE"
                if rules_status == "NOT_COMPUTED"
                else None
            ),
            error_message=(
                "冻结规则所需的D0/Seed/Profile或D1 QFQ输入不可用；不补造规则值。"
                if rules_status == "NOT_COMPUTED"
                else None
            ),
        )
        _unit(
            units,
            stage="FOCUS_RESEARCH_CONTEXT",
            target_session=day,
            business_table="stock.source_t0_early_observation_facts",
            status=t0_status,
            error_code=(
                "T0_EARLY_INPUTS_UNAVAILABLE" if t0_status == "NOT_COMPUTED" else None
            ),
            error_message=(
                "T0观察所需的D0/Profile输入或行业/GN快照对不可用；保留未计算。"
                if t0_status == "NOT_COMPUTED"
                else None
            ),
        )
    for day in d1_sessions:
        status = "NOT_COMPUTED" if day.isoformat() in d1_insufficient else "NOT_STARTED"
        for table in (
            "stock.source_d1_structure_day_facts",
            "stock.source_d1_material_anchor_day_facts",
        ):
            _unit(
                units,
                stage="D0_D1",
                target_session=day,
                business_table=table,
                status=status,
                error_code="D1_HISTORY_WINDOW_UNAVAILABLE"
                if status == "NOT_COMPUTED"
                else None,
                error_message="现行D1算法窗口不在本任务Raw范围内或窗口配置不唯一。"
                if status == "NOT_COMPUTED"
                else None,
            )
    if d0_count == 0 and request["legacy_request"]:
        for stage, table in (
            ("STATIC_RESEARCH", "stock.source_d0_scenario_day_facts"),
            ("STATIC_RESEARCH", "stock.source_pool_seed_day_facts"),
            ("D0_D1", "stock.source_d0_launch_day_facts"),
            ("D0_D1", "stock.source_research_enrollments"),
            ("FOCUS_RESEARCH_CONTEXT", "stock.source_rule_evaluations"),
        ):
            _unit(
                units,
                stage=stage,
                target_session=target,
                business_table=table,
                status="SKIPPED_BY_USER",
                error_code="SKIPPED_BY_USER",
                error_message="用户关闭D0输出。",
            )
        _unit(
            units,
            stage="FOCUS_FORMAL",
            target_session=target,
            business_table="stock.source_d0_formal_admission_day_facts",
            status="SKIPPED_BY_USER",
            error_code="SKIPPED_BY_USER",
            error_message="用户关闭D0输出，正式Focus准入随之跳过。",
        )
        _unit(
            units,
            stage="FOCUS_RESEARCH_CONTEXT",
            target_session=target,
            business_table="stock.source_t0_early_observation_facts",
            status="SKIPPED_BY_USER",
            error_code="SKIPPED_BY_USER",
            error_message="用户关闭D0输出，T0早期观察随之跳过。",
        )
    if d1_count == 0 and request["legacy_request"]:
        for table in (
            "stock.source_d1_structure_day_facts",
            "stock.source_d1_material_anchor_day_facts",
        ):
            _unit(
                units,
                stage="D0_D1",
                target_session=target,
                business_table=table,
                status="SKIPPED_BY_USER",
                error_code="SKIPPED_BY_USER",
                error_message="用户关闭D1输出。",
            )

    from stock_a.application.data_jobs_exdiv import (
        mark_completed_history_units_no_change,
    )

    # 仅以本次实际缺失且将由 BAOSTOCK_PRICES 新采集的价格会话作为价格变动下界；
    # 已完整落库的历史价格会话不得阻断已完成历史业务单元的 NO_CHANGE 复用（B01）。
    actual_fillable_price_sessions = (
        fillable_price_sessions & set(missing_raw) if source_will_fill_prices else set()
    )
    mark_completed_history_units_no_change(
        units,
        operation=operation,
        source_will_fill_prices=bool(actual_fillable_price_sessions),
        fillable_price_sessions=actual_fillable_price_sessions,
        replace_known_incomplete_observation_successors=bool(
            request.get("replace_known_incomplete_observation_successors")
        ),
        module_completed_fn=_module_completed_for_session,
        auto_daily_scope=(
            auto_daily_scope
            if use_auto_daily and isinstance(auto_daily_scope, Mapping)
            else None
        ),
    )

    if operation in _CLEANUP_OPERATIONS:
        for unit in units:
            unit["status"] = "NOT_STARTED"
            unit["error_code"] = None
            unit["error_message"] = None

    blockers: list[str] = []
    source_io_required = bool(selected_source_modules & _ALL_SOURCE_MODULES)
    price_reader_required = (
        bool(raw_window) or "BAOSTOCK_PRICES" in selected_source_modules
    ) and not reset_preflight_required
    if not execution_authorized and source_io_required:
        blockers.append("DATA_EXECUTION_NOT_AUTHORIZED")
    if d1_sessions and current_d1_window is None:
        blockers.append(
            "D1_HISTORY_WINDOW_AMBIGUOUS"
            if d1_window_ambiguous
            else "D1_HISTORY_WINDOW_NOT_ESTABLISHED"
        )
    if any(item["status"] == "NOT_COMPUTED" for item in units):
        blockers.append("HISTORY_INSUFFICIENT_FOR_SOME_OUTPUT_DATES")
    if price_reader_required and price_reader_status != "AVAILABLE":
        blockers.append("SOURCE_CAPTURE_READER_NOT_CONNECTED")

    executable = (execution_authorized or not source_io_required) and (
        not price_reader_required or price_reader_status == "AVAILABLE"
    )
    if not executable:
        status = (
            "WAITING_FOR_SOURCE_READER"
            if price_reader_required and price_reader_status != "AVAILABLE"
            else "BLOCKED_NOT_AUTHORIZED"
        )
    elif any(item["status"] == "NOT_COMPUTED" for item in units):
        status = "READY_WITH_INCOMPLETE_UNITS"
    elif missing_raw:
        status = "READY_SOURCE_CHECK_REQUIRED"
    else:
        status = "READY"

    return {
        "mode": mode,
        "status": status,
        "executable": executable,
        "blocked_reasons": blockers,
        "target_session": target.isoformat(),
        "research_cutoff": cutoff.isoformat(),
        "history_session_count": raw_request_count,
        "business_output_session_count": request.get("business_output_session_count"),
        "simplified_init": bool(request.get("simplified_init")),
        "reuse_raw_recompute": bool(request.get("reuse_raw_recompute")),
        "include_downstream": bool(request.get("include_downstream")),
        "requested_modules": list(request.get("requested_modules") or ()),
        "auto_included_downstream_modules": list(
            request.get("auto_included_downstream_modules") or ()
        ),
        "planned_unit_count": len(units),
        "planned_stage_summary": _summarize_planned_stages(units),
        "simplified_daily": bool(request.get("simplified_daily")),
        "daily_scope_summary": (
            dict(auto_daily_scope) if isinstance(auto_daily_scope, Mapping) else None
        ),
        "profile_history_session_count": profile_history,
        "d0_output_session_count": d0_count,
        "d1_output_session_count": d1_count,
        "d1_calculation_session_count": current_d1_window,
        "calendar_id": calendar_id,
        "calendar_revision": calendar_revision,
        "raw_history_sessions": [day.isoformat() for day in raw_window],
        "baostock_price_output_sessions": [
            day.isoformat() for day in baostock_output_sessions
        ],
        "price_coordinates": list(price_coordinates),
        "price_capture_inputs": price_capture_inputs,
        "price_capture_reader_status": (
            "RESET_PREFLIGHT_REQUIRED"
            if reset_preflight_required
            else price_reader_status
        ),
        "missing_price_inputs": missing_price_inputs,
        "raw_history_session_count_available": len(raw_window),
        "raw_history_sessions_in_pg": len(raw_window) - len(missing_raw),
        "missing_raw_sessions": missing_raw,
        "source_capture_preview": {
            "status": (
                "RESET_PREFLIGHT_REQUIRED"
                if reset_preflight_required
                else price_reader_status
            ),
            "versions": price_capture_inputs,
            "window_status": price_capture_window_status,
            "source_capture_id": (
                next(iter(selected_window_capture_ids))
                if len(selected_window_capture_ids) == 1
                else None
            ),
            "identity_fields": ["source_capture_id", "price_coordinate"],
        },
        "d0_output_sessions": [day.isoformat() for day in d0_sessions],
        "d1_output_sessions": [day.isoformat() for day in d1_sessions],
        "profile_output_sessions": [day.isoformat() for day in profile_dates],
        "profile_history_session_counts_by_session": {
            day.isoformat(): len(
                profile_inputs.get(day, ()) or d0_profile_inputs.get(day, ())
            )
            for day in sorted(set(profile_dates) | set(d0_sessions))
        },
        "d0_profile_history_session_counts_by_session": {
            day.isoformat(): len(d0_profile_inputs.get(day, ())) for day in d0_sessions
        },
        "d1_history_session_counts_by_session": {
            day.isoformat(): len(d1_inputs.get(day, ())) for day in d1_sessions
        },
        "market_participation_sessions": [
            day.isoformat() for day in participation_sessions
        ],
        "market_breadth_sessions": [day.isoformat() for day in market_sessions],
        "sector_pulse_sessions": [
            day.isoformat() for day in module_output_sessions.get("SECTOR_PULSE", ())
        ],
        "sector_transition_pairs": sector_transition_pairs,
        "sector_transition_sessions": sorted(sector_transition_pairs),
        "sector_transition_insufficient_sessions": sorted(
            sector_transition_insufficient
        ),
        "sector_followup_sessions": [
            day.isoformat() for day in module_output_sessions.get("SECTOR_FOLLOWUP", ())
        ],
        "sector_followup_due_targets": {
            t0: {
                str(horizon): endpoint.isoformat() for horizon, endpoint in due.items()
            }
            for t0, due in sector_followup_due.items()
        },
        "sector_pulse_insufficient_sessions": sorted(sector_pulse_insufficient),
        "sector_followup_insufficient_sessions": sorted(sector_followup_insufficient),
        "ordered_sessions": [day.isoformat() for day in eligible],
        "allow_revision": operation in {"RECOMPUTE", "CLEAR_AND_REGENERATE"},
        "module_output_sessions": {
            **{
                module: [day.isoformat() for day in sessions]
                for module, sessions in module_output_sessions.items()
            },
            **(
                {
                    "BAOSTOCK_PRICES": [
                        day.isoformat() for day in baostock_output_sessions
                    ]
                }
                if "BAOSTOCK_PRICES" in selected_source_modules
                else {}
            ),
            **(
                {
                    "BAOSTOCK_UNIVERSE": [
                        day.isoformat() for day in universe_output_sessions
                    ]
                }
                if "BAOSTOCK_UNIVERSE" in selected_source_modules
                else {}
            ),
            **(
                {
                    "BAOSTOCK_MARKET_INDICES": [
                        day.isoformat() for day in index_output_sessions
                    ]
                }
                if "BAOSTOCK_MARKET_INDICES" in selected_source_modules
                else {}
            ),
            **(
                {
                    "TDX_SECTOR_MEMBERS": (
                        [target.isoformat()]
                        if not use_auto_daily
                        or bool(
                            isinstance(auto_daily_scope, Mapping)
                            and auto_daily_scope.get("tdx_needed", True)
                        )
                        else []
                    )
                }
                if "TDX_SECTOR_MEMBERS" in selected_source_modules
                else {}
            ),
        },
        "market_breadth_insufficient_history_sessions": sorted(market_insufficient),
        "market_participation_insufficient_sessions": sorted(
            market_participation_insufficient
        ),
        "unplanned_producers": [],
        "d0_insufficient_previous_sessions": d0_insufficient,
        "d1_insufficient_history_sessions": d1_insufficient,
        "profile_insufficient_history_sessions": profile_insufficient,
        "source_coverage": {
            "status": "RESET_SOURCE_PREFLIGHT_REQUIRED"
            if reset_preflight_required
            else "PG_PRICE_CAPTURE_REUSE_AVAILABLE"
            if price_capture_inputs and not missing_price_inputs
            else "WAITING_FOR_SOURCE_CAPTURE_READER"
            if price_reader_required and price_reader_status != "AVAILABLE"
            else "NOT_EXECUTED_DATA_FREEZE"
            if source_io_required and not execution_authorized
            else "NOT_CHECKED_NO_NETWORK"
            if source_io_required
            else "PG_PRICE_INPUT_UNAVAILABLE"
            if missing_price_inputs
            else "NO_SOURCE_IO_REQUIRED",
            "verified_external_sessions": None,
            "source_request_performed": False,
            "pg_closed_raw_session_count": raw_coverage.get("stored_session_count", 0),
            "pg_first_session": raw_coverage.get("first_stored_session"),
            "pg_last_session": raw_coverage.get("last_stored_session"),
            "price_coordinate_reader_status": (
                "RESET_PREFLIGHT_REQUIRED"
                if reset_preflight_required
                else price_reader_status
            ),
            "price_capture_version_count": len(price_capture_inputs),
        },
        "stage_units": units,
        "endpoint_capture_ids_by_session": endpoint_capture_ids_by_session,
        "endpoint_capture_ids_by_session_coordinate": (
            endpoint_capture_ids_by_session_coordinate
        ),
        "sector_snapshot_ids_by_session": (
            {
                str(k): {
                    "INDUSTRY": int(v["INDUSTRY"]),
                    "CONCEPT": int(v["CONCEPT"]),
                }
                for k, v in request["sector_snapshot_ids_by_session"].items()
                if isinstance(v, Mapping)
                and type(v.get("INDUSTRY")) is int
                and type(v.get("CONCEPT")) is int
            }
            if request.get("sector_snapshot_ids_by_session")
            else dict(sector_pair.get("snapshot_ids_by_session") or {})
        ),
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def _blocked_plan(
    mode: str,
    cutoff: date,
    raw_coverage: Mapping[str, Any],
    status: str,
    reasons: list[str],
    **extra: Any,
) -> dict[str, Any]:
    price_versions, price_reader_status = _price_coordinate_versions(
        raw_coverage, cutoff=cutoff
    )
    price_capture_inputs = [
        {
            "session_date": session_text,
            "source_capture_id": version["source_capture_id"],
            "price_coordinate": coordinate,
        }
        for session_text, versions in sorted(price_versions.items())
        for coordinate, version in sorted(versions.items())
    ]
    return {
        "mode": mode,
        "status": status,
        "executable": False,
        "blocked_reasons": reasons,
        "research_cutoff": cutoff.isoformat(),
        "source_coverage": {
            "status": "WAITING_FOR_SOURCE_CAPTURE_READER"
            if price_reader_status != "AVAILABLE"
            else "NOT_CHECKED_NO_NETWORK",
            "verified_external_sessions": None,
            "source_request_performed": False,
            "pg_closed_raw_session_count": raw_coverage.get("stored_session_count", 0),
            "pg_first_session": raw_coverage.get("first_stored_session"),
            "pg_last_session": raw_coverage.get("last_stored_session"),
            "price_coordinate_reader_status": price_reader_status,
            "price_capture_version_count": len(price_capture_inputs),
        },
        "price_coordinates": ["RAW_UNADJUSTED", "FORWARD_ADJUSTED"],
        "price_capture_inputs": price_capture_inputs,
        "source_capture_preview": {
            "status": price_reader_status,
            "versions": price_capture_inputs,
            "identity_fields": ["source_capture_id", "price_coordinate"],
        },
        "stage_units": [],
        "planned_unit_count": 0,
        "database_write_attempted": False,
        "source_io_attempted": False,
        **extra,
    }


def _canonical_observation_rule_ids(plan: Mapping[str, Any]) -> list[str] | None:
    if "OBSERVATION_SEGMENTS" not in plan.get("selected_modules", ()):
        return None
    from stock_a.storage.postgres.research_facts import RULES

    raw = plan.get("observation_rule_ids")
    if raw is None:
        return sorted(RULES)
    normalized = sorted({str(item) for item in raw})
    if set(normalized) == set(RULES):
        return sorted(RULES)
    return normalized


def _canonical_formal_cohort_rule_ids(plan: Mapping[str, Any]) -> list[str] | None:
    if "FORMAL_COHORT" not in plan.get("selected_modules", ()):
        return None
    from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

    raw = plan.get("formal_cohort_rule_ids")
    return sorted(ALL_FORMAL_COHORT_RULES) if raw is None else sorted(set(raw))


def _job_request_key(plan: Mapping[str, Any]) -> str:
    raw_snapshots = plan.get("sector_snapshot_ids_by_session")
    canonical_snapshots = (
        {
            str(sess): {str(k): v for k, v in sorted(val.items())}
            if isinstance(val, Mapping)
            else val
            for sess, val in sorted(raw_snapshots.items())
        }
        if isinstance(raw_snapshots, Mapping)
        else None
    )
    raw_mod_sessions = plan.get("module_output_sessions")
    canonical_mod_sessions = (
        {
            str(mod): sorted(
                d.isoformat() if isinstance(d, date) else str(d) for d in (days or ())
            )
            for mod, days in sorted(raw_mod_sessions.items())
        }
        if isinstance(raw_mod_sessions, Mapping)
        else None
    )
    canonical_stage_unit_keys = sorted(
        {
            (
                str(unit.get("stage_code") or ""),
                (
                    unit["target_session"].isoformat()
                    if isinstance(unit.get("target_session"), date)
                    else str(unit.get("target_session") or "")
                ),
                str(unit.get("business_table") or ""),
            )
            for unit in plan.get("stage_units", ())
            if isinstance(unit, Mapping)
        }
    )
    identity = {
        "mode": plan["mode"],
        "target_session": plan["target_session"],
        "history_session_count": plan["history_session_count"],
        "profile_history_session_count": plan.get("profile_history_session_count"),
        "d1_calculation_session_count": plan.get("d1_calculation_session_count"),
        "d0_output_session_count": plan["d0_output_session_count"],
        "d1_output_session_count": plan["d1_output_session_count"],
        "calendar_id": plan["calendar_id"],
        "calendar_revision": plan["calendar_revision"],
        "research_cutoff": plan["research_cutoff"],
        "selected_modules": plan.get("selected_modules", []),
        "module_output_session_counts": plan.get("module_output_session_counts", {}),
        "baostock_price_output_sessions": sorted(
            d.isoformat() if isinstance(d, date) else str(d)
            for d in (plan.get("baostock_price_output_sessions") or ())
        ),
        "module_output_sessions": canonical_mod_sessions,
        "stage_unit_keys": canonical_stage_unit_keys,
        "observation_rule_ids": _canonical_observation_rule_ids(plan),
        "formal_cohort_rule_ids": _canonical_formal_cohort_rule_ids(plan),
        "replace_known_incomplete_observation_successors": bool(
            plan.get("replace_known_incomplete_observation_successors", False)
        ),
        "operation": plan.get("operation", "FILL_MISSING"),
        "initialization_mode": plan.get("initialization_mode", "REUSE_RAW"),
        "daily_mode": plan.get("daily_mode", "CUSTOM"),
        "reset_preview_fingerprint": plan.get("reset_preview_fingerprint"),
        "sector_snapshot_ids": plan.get("sector_snapshot_ids"),
        "sector_snapshot_ids_by_session": canonical_snapshots,
        "cleanup_preview_key": plan.get("cleanup_preview", {}).get("preview_key"),
    }
    canonical = json.dumps(
        identity, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _require_persisted_baostock_session_rows(
    actual_rows_by_session: Mapping[date, int],
    expected_rows_by_session: Mapping[date, int],
) -> None:
    """要求PG来源行闭合；缺失的规范事实不能由外部文件补造。"""
    if actual_rows_by_session != expected_rows_by_session:
        raise DataJobError(
            "SOURCE_BLOCKED",
            "PG已存BaoStock双坐标价格行与有效证券×会话总体不一致；不能从外部文件补造。",
            status=409,
        )


class DataJobCoordinator:
    """在单个预览服务进程中运行一项后台任务并持久化读回进度。"""

    def __init__(
        self,
        *,
        config: Mapping[str, Any],
        research_cutoff: date | None = None,
        execution_authorized: bool = False,
    ) -> None:
        self.config = config
        self._pinned_research_cutoff: date | None = research_cutoff
        self.execution_authorized = execution_authorized is True
        self._lock = threading.Lock()
        self._live_progress_lock = threading.Lock()
        self._live_progress: dict[str, dict[str, Any]] = {}
        self._job_trackers: dict[str, Any] = {}
        self._finished_cache_stats: dict[str, dict[str, Any]] = {}
        self._thread: threading.Thread | None = None
        self._cache_maintenance_op: str | None = None
        self._retry_wake_event = threading.Event()
        self._retry_cancel_requested = False
        self._retry_delay_schedule_seconds: tuple[float, ...] = (900.0, 1800.0, 1800.0)
        self._daily_schedule_lock = threading.Lock()
        self._daily_scheduler_stop_event = threading.Event()
        self._daily_scheduler_wake_event = threading.Event()
        self._daily_scheduler_thread: threading.Thread | None = None
        self._daily_schedule_runtime: dict[str, Any] = {
            "last_handled_session": None,
            "last_triggered_session": None,
            "last_triggered_on_date": None,
            "last_triggered_job_id": None,
            "last_check_at": None,
            "last_trigger_at": None,
            "last_outcome": "IDLE",
            "last_message": None,
            "last_deferred_monotonic": 0.0,
        }
        self.startup_recovery = data_job_pg.recover_interrupted_jobs(config)

    @property
    def research_cutoff(self) -> date:
        if getattr(self, "_pinned_research_cutoff", None) is not None:
            return self._pinned_research_cutoff  # type: ignore[return-value]
        from stock_a.application.trading_day_resolver import (
            resolve_effective_daily_session,
        )

        return resolve_effective_daily_session(pinned_cutoff=None, enable_probe=False)[
            "effective_session"
        ]

    @research_cutoff.setter
    def research_cutoff(self, value: date | None) -> None:
        self._pinned_research_cutoff = value

    @property
    def research_write_busy(self) -> bool:
        """报告当前写入窗口的瞬时状态，正式提交仍由同一把锁裁定。"""
        return self._lock.locked() or (
            self._thread is not None and self._thread.is_alive()
        )

    def submit_research_auto(
        self,
        payload: Mapping[str, Any],
        *,
        source_receipts: Mapping[tuple[str, str, str, str, str], SourceSearchReceipt]
        | None = None,
        verified_expectations: tuple[VerifiedExpectation, ...] = (),
        verified_evidence: tuple[VerifiedPublicEvidence, ...] = (),
    ) -> dict[str, Any]:
        """使用现役协调器的写入窗口接收真实研究提交。"""
        from stock_a.storage.postgres.catalysts import submit_research_facts

        if not has_applied_migration(self.config, 127):
            raise DataJobError(
                "EXTENSION_SCHEMA_NOT_APPLIED",
                "事件研究扩展迁移（0120-0127）尚未完整部署。",
                status=409,
            )
        if not self.execution_authorized:
            raise DataJobError(
                "RESEARCH_AUTO_WRITE_NOT_AUTHORIZED",
                "当前服务没有研究提交写入授权。",
                status=403,
            )
        if not self._lock.acquire(blocking=False):
            raise DataJobError(
                "DATA_JOB_BUSY", "现有任务正在占用写入窗口。", status=409
            )
        try:
            if self._thread is not None and self._thread.is_alive():
                raise DataJobError("DATA_JOB_BUSY", "现有任务正在执行。", status=409)
            try:
                return submit_research_facts(
                    self.config,
                    payload,
                    cutoff=self.research_cutoff,
                    source_receipts=source_receipts,
                    verified_expectations=verified_expectations,
                    verified_evidence=verified_evidence,
                )
            except ValueError as error:
                raise DataJobError(
                    "RESEARCH_AUTO_PAYLOAD_INVALID", str(error), status=400
                ) from error
        finally:
            self._lock.release()

    def _safe_quota_status(self) -> dict[str, Any] | None:
        try:
            from stock_a.storage.postgres.baostock_quota import (
                DEFAULT_DAILY_ENGINEERING_BUDGET,
                read_baostock_daily_quota_usage,
            )

            usage = read_baostock_daily_quota_usage(self.config)
            used = int(usage.get("total_calls") or 0)
            limit = int(DEFAULT_DAILY_ENGINEERING_BUDGET)
            return {
                "quota_date": usage.get("quota_date"),
                "daily_limit": limit,
                "used_calls": used,
                "remaining_calls": max(0, limit - used),
                "total_failed": int(usage.get("total_failed") or 0),
            }
        except Exception:  # noqa: BLE001
            return None

    def read_source_cache_settings(self) -> dict[str, Any]:
        """只读查询共享本地原始来源缓存配置与当前校验状态（不创建目录，不写文件）。"""
        from stock_a.sources import local_cache

        settings = local_cache.read_source_cache_settings(self.config)
        running_job = data_job_pg.read_running_job(self.config)
        with self._lock:
            thread_alive = self._thread is not None and self._thread.is_alive()
            maintenance_op = self._cache_maintenance_op
        settings["maintenance_running"] = maintenance_op is not None
        settings["maintenance_operation"] = maintenance_op
        settings["can_modify"] = (
            running_job is None and not thread_alive and maintenance_op is None
        )
        return settings

    def update_source_cache_settings(self, body: Any) -> dict[str, Any]:
        """校验并持久化保存共享本地原始来源缓存目录；运行中拒绝换根，不搬移不删旧文件。"""
        from stock_a.sources import local_cache

        if not isinstance(body, Mapping):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "来源缓存设置请求必须是JSON对象。",
                status=400,
            )
        raw_root = body.get("cache_root")
        enabled = body.get("enabled", True)
        if type(enabled) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "enabled 必须是布尔值。",
                status=400,
            )
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_IN_PROGRESS",
                    "来源缓存正在维护中，暂不允许修改缓存目录配置。",
                    status=409,
                )
            running_job = data_job_pg.read_running_job(self.config)
            if running_job is not None or (
                self._thread is not None and self._thread.is_alive()
            ):
                raise DataJobError(
                    "SOURCE_CACHE_CHANGE_WHILE_RUNNING",
                    "数据任务运行中禁止更换来源缓存目录，请等待当前任务结束后再修改。",
                    status=409,
                )
            try:
                saved = local_cache.save_source_cache_settings(
                    self.config,
                    cache_root=str(raw_root or ""),
                    enabled=enabled,
                )
            except local_cache.SourceCacheError as error:
                raise DataJobError(error.code, str(error), status=400) from error
        saved["can_modify"] = True
        return saved

    def reorganize_source_cache(self, body: Any = None) -> dict[str, Any]:
        """将历史平铺在 raw3/ 与 qfq2/ 根目录的日线缓存同盘原子归位至二级分桶子目录。"""
        from stock_a.sources import local_cache

        if body is None:
            body = {}
        if not isinstance(body, Mapping):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "缓存归位请求必须是 JSON 对象。",
                status=400,
            )
        dry_run = body.get("dry_run", False)
        if type(dry_run) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "dry_run 必须是布尔值。",
                status=400,
            )
        if dry_run:
            try:
                return local_cache.reorganize_baostock_daily_cache_buckets(
                    self.config, dry_run=True
                )
            except local_cache.SourceCacheError as error:
                raise DataJobError(
                    error.code,
                    str(error),
                    status=409
                    if "RUNNING" in error.code or "BUSY" in error.code
                    else 400,
                ) from error
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_BUSY",
                    "已有进行中的来源缓存维护操作，拒绝并发整理。",
                    status=409,
                )
            running_job = data_job_pg.read_running_job(self.config)
            if running_job is not None or (
                self._thread is not None and self._thread.is_alive()
            ):
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_WHILE_RUNNING",
                    "数据任务运行中禁止整理来源缓存目录，请等待当前任务结束后再操作。",
                    status=409,
                )
            self._cache_maintenance_op = "reorganize"
        try:
            return local_cache.reorganize_baostock_daily_cache_buckets(
                self.config, dry_run=False
            )
        except local_cache.SourceCacheError as error:
            raise DataJobError(
                error.code,
                str(error),
                status=409 if "RUNNING" in error.code or "BUSY" in error.code else 400,
            ) from error
        finally:
            with self._lock:
                self._cache_maintenance_op = None

    def prune_source_cache(self, body: Any = None) -> dict[str, Any]:
        """清理过期 QFQ2 观察日缓存与被更大区间完全覆盖的冗余 RAW3 切片。"""
        from stock_a.sources import local_cache

        if body is None:
            body = {}
        if not isinstance(body, Mapping):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "缓存清理请求必须是 JSON 对象。",
                status=400,
            )
        dry_run = body.get("dry_run", False)
        if type(dry_run) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "dry_run 必须是布尔值。",
                status=400,
            )
        keep_raw = body.get("keep_recent_qfq_obs_count", 5)
        if type(keep_raw) is not int or not (1 <= keep_raw <= 30):
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "keep_recent_qfq_obs_count 必须是 1 到 30 之间的整数。",
                status=400,
            )
        prune_raw3 = body.get("prune_covered_raw3", True)
        if type(prune_raw3) is not bool:
            raise DataJobError(
                "SOURCE_CACHE_REQUEST_INVALID",
                "prune_covered_raw3 必须是布尔值。",
                status=400,
            )
        if dry_run:
            try:
                return local_cache.prune_baostock_daily_cache(
                    self.config,
                    keep_recent_qfq_obs_count=keep_raw,
                    prune_covered_raw3=prune_raw3,
                    dry_run=True,
                )
            except local_cache.SourceCacheError as error:
                raise DataJobError(
                    error.code,
                    str(error),
                    status=409
                    if "RUNNING" in error.code or "BUSY" in error.code
                    else 400,
                ) from error
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_BUSY",
                    "已有进行中的来源缓存维护操作，拒绝并发清理。",
                    status=409,
                )
            running_job = data_job_pg.read_running_job(self.config)
            if running_job is not None or (
                self._thread is not None and self._thread.is_alive()
            ):
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_WHILE_RUNNING",
                    "数据任务运行中禁止清理来源缓存文件，请等待当前任务结束后再操作。",
                    status=409,
                )
            self._cache_maintenance_op = "prune"
        try:
            return local_cache.prune_baostock_daily_cache(
                self.config,
                keep_recent_qfq_obs_count=keep_raw,
                prune_covered_raw3=prune_raw3,
                dry_run=False,
            )
        except local_cache.SourceCacheError as error:
            raise DataJobError(
                error.code,
                str(error),
                status=409 if "RUNNING" in error.code or "BUSY" in error.code else 400,
            ) from error
        finally:
            with self._lock:
                self._cache_maintenance_op = None

    def read_daily_schedule_status(
        self, *, now_dt: datetime | None = None
    ) -> dict[str, Any]:
        """只读读取盘后定时日更开关、触发时间与实时调度状态。"""
        from stock_a.application import daily_scheduler

        settings = daily_scheduler.read_daily_schedule_settings(self.config)
        pinned = getattr(self, "_pinned_research_cutoff", None)
        with self._daily_schedule_lock:
            rt = dict(self._daily_schedule_runtime)
            scheduler_running = (
                self._daily_scheduler_thread is not None
                and self._daily_scheduler_thread.is_alive()
            )
        last_triggered_job_id = rt.get("last_triggered_job_id")
        last_triggered_job_status: str | None = None
        if isinstance(last_triggered_job_id, str) and last_triggered_job_id:
            try:
                job_row = data_job_pg.read_job(
                    self.config,
                    job_id=UUID(last_triggered_job_id),
                    include_progress=False,
                )
                if isinstance(job_row, Mapping):
                    last_triggered_job_status = str(job_row.get("status") or "") or None
            except Exception:  # noqa: BLE001
                last_triggered_job_status = None
        next_trigger_at = (
            daily_scheduler.compute_next_trigger_at(
                trigger_time=settings["trigger_time"],
                now_dt=now_dt,
                last_handled_session=rt.get("last_handled_session"),
            )
            if settings["enabled"] and pinned is None
            else None
        )
        return {
            **settings,
            "cutoff_mode": "PINNED" if pinned is not None else "DYNAMIC",
            "execution_authorized": self.execution_authorized,
            "scheduler_running": scheduler_running,
            "effective_active": bool(
                settings["enabled"] and self.execution_authorized and pinned is None
            ),
            "next_trigger_at": next_trigger_at,
            "last_handled_session": rt.get("last_handled_session"),
            "last_triggered_session": rt.get("last_triggered_session"),
            "last_triggered_job_id": last_triggered_job_id,
            "last_triggered_job_status": last_triggered_job_status,
            "last_check_at": rt.get("last_check_at"),
            "last_trigger_at": rt.get("last_trigger_at"),
            "last_outcome": rt.get("last_outcome"),
            "last_message": rt.get("last_message"),
        }

    def update_daily_schedule_settings(self, body: Any) -> dict[str, Any]:
        """校验并持久化更新盘后定时日更开关与触发时间，同时唤醒调度器刷新。"""
        from stock_a.application import daily_scheduler

        if not isinstance(body, Mapping):
            raise DataJobError(
                "DAILY_SCHEDULE_REQUEST_INVALID",
                "定时日更设置请求必须是 JSON 对象。",
                status=400,
            )
        current = daily_scheduler.read_daily_schedule_settings(self.config)
        enabled = body.get("enabled", current["enabled"])
        trigger_time = body.get("trigger_time", current["trigger_time"])
        if type(enabled) is not bool:
            raise DataJobError(
                "DAILY_SCHEDULE_REQUEST_INVALID",
                "enabled 必须是布尔值。",
                status=400,
            )
        try:
            daily_scheduler.save_daily_schedule_settings(
                self.config,
                enabled=enabled,
                trigger_time=str(trigger_time) if trigger_time is not None else None,
            )
        except daily_scheduler.DailyScheduleError as error:
            raise DataJobError(error.code, str(error), status=400) from error
        with self._daily_schedule_lock:
            self._daily_schedule_runtime["last_deferred_monotonic"] = 0.0
            if not enabled:
                self._daily_schedule_runtime["last_outcome"] = "DISABLED"
                self._daily_schedule_runtime["last_message"] = (
                    "已由用户关闭定时自动日更。"
                )
            else:
                self._daily_schedule_runtime["last_outcome"] = "ARMED"
                self._daily_schedule_runtime["last_message"] = (
                    f"已开启定时自动日更（北京时间 {trigger_time}）。"
                )
        self._daily_scheduler_wake_event.set()
        return self.read_daily_schedule_status()

    def start_daily_scheduler(self) -> None:
        """随常驻服务启动盘后定时日更后台守护线程（幂等）。"""
        with self._daily_schedule_lock:
            if (
                self._daily_scheduler_thread is not None
                and self._daily_scheduler_thread.is_alive()
            ):
                return
            self._daily_scheduler_stop_event.clear()
            self._daily_scheduler_wake_event.clear()
            thread = threading.Thread(
                target=self._daily_scheduler_loop,
                name="stock-a-daily-scheduler",
                daemon=True,
            )
            self._daily_scheduler_thread = thread
            thread.start()

    def stop_daily_scheduler(self) -> None:
        """优雅停止盘后定时日更后台守护线程。"""
        self._daily_scheduler_stop_event.set()
        self._daily_scheduler_wake_event.set()
        thread = self._daily_scheduler_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)

    def _daily_scheduler_loop(self) -> None:
        while not self._daily_scheduler_stop_event.is_set():
            try:
                self._run_daily_schedule_tick()
            except Exception as error:  # noqa: BLE001
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_outcome"] = "CHECK_ERROR"
                    self._daily_schedule_runtime["last_message"] = (
                        f"定时日更检查异常：{type(error).__name__}: {error}"
                    )
            self._daily_scheduler_wake_event.wait(timeout=30.0)
            self._daily_scheduler_wake_event.clear()

    def _inspect_finished_daily_job_for_schedule(
        self, *, today_iso: str, sh_tz: Any
    ) -> dict[str, Any] | None:
        """复用现有 PG 任务状态与 error_code，核验当日归属的已结束 MANUAL_DAILY 任务。"""
        from stock_a.application.trading_day_resolver import (
            _is_baostock_risk_control_10001011,
        )

        def _date_iso(val: Any) -> str | None:
            if isinstance(val, datetime):
                dt = val if val.tzinfo is not None else val.replace(tzinfo=sh_tz)
                return dt.astimezone(sh_tz).date().isoformat()
            if isinstance(val, date):
                return val.isoformat()
            if isinstance(val, str) and val.strip():
                text = val.strip()
                if len(text) == 10:
                    return text
                try:
                    dt = datetime.fromisoformat(text)
                    dt = dt if dt.tzinfo is not None else dt.replace(tzinfo=sh_tz)
                    return dt.astimezone(sh_tz).date().isoformat()
                except ValueError:
                    return None
            return None

        def _ts_key(job: Mapping[str, Any]) -> str:
            for field in ("created_at", "started_at", "updated_at", "completed_at"):
                v = job.get(field)
                if isinstance(v, datetime):
                    dt = v if v.tzinfo is not None else v.replace(tzinfo=sh_tz)
                    return dt.astimezone(sh_tz).isoformat()
                if isinstance(v, str) and v.strip():
                    return v.strip()
            return ""

        def _belongs_to_today(job: Mapping[str, Any]) -> bool:
            if _date_iso(job.get("target_session")) == today_iso:
                return True
            if _date_iso(job.get("research_cutoff")) == today_iso:
                return True
            for field in ("completed_at", "updated_at", "started_at", "created_at"):
                if _date_iso(job.get(field)) == today_iso:
                    return True
            return False

        with self._daily_schedule_lock:
            tracked_id = self._daily_schedule_runtime.get("last_triggered_job_id")
            tracked_on = self._daily_schedule_runtime.get("last_triggered_on_date")

        tracked_job: dict[str, Any] | None = None
        if isinstance(tracked_id, str) and tracked_id and tracked_on == today_iso:
            try:
                row = data_job_pg.read_job(
                    self.config, job_id=UUID(tracked_id), include_progress=False
                )
                if isinstance(row, Mapping):
                    tracked_job = dict(row)
            except Exception:  # noqa: BLE001
                tracked_job = None

        latest_daily: dict[str, Any] | None = None
        try:
            row = data_job_pg.read_job(
                self.config, mode="MANUAL_DAILY", include_progress=False
            )
            if isinstance(row, Mapping) and _belongs_to_today(row):
                latest_daily = dict(row)
        except Exception:  # noqa: BLE001
            latest_daily = None

        candidate: dict[str, Any] | None = None
        if latest_daily is not None and tracked_job is not None:
            if str(latest_daily.get("job_id") or "") == str(
                tracked_job.get("job_id") or ""
            ):
                candidate = latest_daily
            elif _ts_key(latest_daily) >= _ts_key(tracked_job):
                candidate = latest_daily
            else:
                candidate = tracked_job
        elif latest_daily is not None:
            candidate = latest_daily
        elif tracked_job is not None:
            candidate = tracked_job

        if candidate is None:
            return None

        status = str(candidate.get("status") or "").upper()
        if not status or status == "RUNNING":
            return None
        job_id_str = str(candidate.get("job_id") or "") or None
        target_iso = _date_iso(candidate.get("target_session"))
        err_code = str(candidate.get("last_error_code") or "").upper()
        err_msg = str(candidate.get("last_error_message") or "")

        if status in {"COMPLETED", "NO_CHANGE", "ALREADY_COMPLETE"}:
            return {
                "category": (
                    "COMPLETED_TODAY"
                    if target_iso == today_iso
                    else "COMPLETED_PRIOR_SESSION"
                ),
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": err_code or None,
                "error_message": err_msg or None,
            }
        if _is_baostock_risk_control_10001011(err_code, err_msg):
            return {
                "category": "BLACKLIST_10001011",
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": "BAOSTOCK_IP_BLACKLIST_10001011",
                "error_message": err_msg
                or "BaoStock 触发风控黑名单限制（10001011），已立即长停保护。",
            }
        if err_code == "RETRY_CANCELLED_BY_USER" or status == "CANCELLED":
            return {
                "category": "USER_CANCELLED",
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": err_code or "RETRY_CANCELLED_BY_USER",
                "error_message": err_msg or "用户已取消等待自动续跑。",
            }
        if err_code == "BAOSTOCK_RETRY_EXHAUSTED" or "RETRY_EXHAUSTED" in err_code:
            return {
                "category": "RETRY_EXHAUSTED",
                "job_id": job_id_str,
                "status": status,
                "target_session": target_iso,
                "error_code": err_code or "BAOSTOCK_RETRY_EXHAUSTED",
                "error_message": err_msg or "自动断点续跑已达到重试上限并停止。",
            }
        # 服务重启导致的中断（INTERRUPTED / PROCESS_RESTARTED）属于可恢复断点，
        # 交回现有 plan/start 断点恢复机制从已核验单元继续执行，不得归为不可恢复错误。
        if status == "INTERRUPTED" and err_code in {"", "PROCESS_RESTARTED"}:
            return None
        # 上游变更、派生结果清理或部分单元待补齐造成的 INCOMPLETE（非显式阻断/合同致命错）
        # 应交由现役 plan 按实际业务完成水位与补缺计划判断，不得一律停止当日更新。
        if status == "INCOMPLETE" and not err_code.startswith(
            ("BLOCKED_", "NOT_AUTHORIZED", "DATA_JOB_")
        ):
            return None
        return {
            "category": "UNRECOVERABLE_ERROR",
            "job_id": job_id_str,
            "status": status,
            "target_session": target_iso,
            "error_code": err_code or status,
            "error_message": err_msg or f"日更任务以终态 {status} 停止。",
        }

    def _run_daily_schedule_tick(
        self, *, now_dt: datetime | None = None
    ) -> dict[str, Any]:
        """执行单次定时日更判定；纯时间与配置校验，满足条件时经权威 plan/start 启动。"""
        from zoneinfo import ZoneInfo
        import time as _time
        from stock_a.application import daily_scheduler
        from stock_a.application.trading_day_resolver import (
            _is_baostock_risk_control_10001011,
            record_baostock_risk_control_block,
        )

        sh_tz = ZoneInfo("Asia/Shanghai")
        now_sh = now_dt.astimezone(sh_tz) if now_dt is not None else datetime.now(sh_tz)
        now_iso = now_sh.isoformat()
        settings = daily_scheduler.read_daily_schedule_settings(self.config)
        if not settings["enabled"]:
            return {"action": "DISABLED"}
        pinned = getattr(self, "_pinned_research_cutoff", None)
        today = now_sh.date()
        today_iso = today.isoformat()
        if pinned is not None:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = "DISABLED_PINNED_MODE"
                self._daily_schedule_runtime["last_message"] = (
                    f"服务处于历史锁定模式（research_cutoff={pinned.isoformat()}），已禁用自动定时日更。"
                )
            return {
                "action": "DISABLED_PINNED_MODE",
                "date": today_iso,
                "pinned_cutoff": pinned.isoformat(),
            }
        if not self.execution_authorized:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = "BLOCKED_READ_ONLY"
                self._daily_schedule_runtime["last_message"] = (
                    "服务未开启写授权，定时开关已保存但暂不自动启动。"
                )
            return {"action": "BLOCKED_READ_ONLY"}

        if not daily_scheduler.is_official_trading_day(today):
            return {"action": "NON_TRADING_DAY", "date": today_iso}
        _, target_t = daily_scheduler.parse_trigger_time(settings["trigger_time"])
        if now_sh.time() < target_t:
            return {"action": "BEFORE_TRIGGER_TIME", "date": today_iso}

        now_mono = _time.monotonic()
        with self._daily_schedule_lock:
            if self._daily_schedule_runtime.get("last_handled_session") == today_iso:
                return {"action": "ALREADY_HANDLED", "date": today_iso}
            last_def = float(
                self._daily_schedule_runtime.get("last_deferred_monotonic") or 0.0
            )
            if last_def > 0.0 and (now_mono - last_def) < 300.0:
                return {"action": "DEFERRED_COOLDOWN", "date": today_iso}

        with self._lock:
            cache_maint_op = self._cache_maintenance_op
            thread_alive = self._thread is not None and self._thread.is_alive()
        if cache_maint_op is not None:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = (
                    "SKIPPED_CACHE_MAINTENANCE"
                )
                self._daily_schedule_runtime["last_message"] = (
                    "当前正在执行来源缓存维护，跳过本次定时自动日更触发。"
                )
            return {"action": "SKIPPED_CACHE_MAINTENANCE", "date": today_iso}

        running_job = data_job_pg.read_running_job(self.config)
        if running_job is not None or thread_alive:
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_outcome"] = "SKIPPED_JOB_RUNNING"
                self._daily_schedule_runtime["last_message"] = (
                    "当前已有数据任务运行或等待重试，跳过本次定时触发。"
                )
            return {"action": "SKIPPED_JOB_RUNNING", "date": today_iso}

        finished = self._inspect_finished_daily_job_for_schedule(
            today_iso=today_iso, sh_tz=sh_tz
        )
        if finished is not None:
            cat = finished["category"]
            fin_job_id = finished.get("job_id")
            fin_err_code = finished.get("error_code")
            fin_err_msg = str(finished.get("error_message") or "")
            if cat == "COMPLETED_TODAY":
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = "ALREADY_UP_TO_DATE"
                    self._daily_schedule_runtime["last_message"] = (
                        f"{today_iso} 全链日更任务已正常完成（{finished.get('status')}），本日不再重复启动。"
                    )
                return {
                    "action": "ALREADY_UP_TO_DATE",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "job_status": finished.get("status"),
                }
            if cat == "COMPLETED_PRIOR_SESSION":
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_triggered_job_id"] = None
                    self._daily_schedule_runtime["last_triggered_on_date"] = None
            elif cat == "BLACKLIST_10001011":
                record_baostock_risk_control_block(
                    now_shanghai=now_sh, error_message=fin_err_msg
                )
                reason = (
                    fin_err_msg
                    or "正式日更任务命中 BaoStock 风控黑名单（10001011），本日已暂停自动调度。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "BLOCKED_RISK_CONTROL"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "BLOCKED_RISK_CONTROL",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "error_code": "BAOSTOCK_IP_BLACKLIST_10001011",
                    "reason": reason,
                }
            elif cat == "USER_CANCELLED":
                reason = (
                    fin_err_msg
                    or "用户已手动取消当日日更自动续跑，调度器不再自动重启。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "STOPPED_USER_CANCELLED"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "STOPPED_USER_CANCELLED",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "error_code": fin_err_code,
                    "reason": reason,
                }
            elif cat == "RETRY_EXHAUSTED":
                reason = (
                    fin_err_msg
                    or "当日日更任务重试次数已耗尽并停止，调度器不再自动重启。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "STOPPED_RETRY_EXHAUSTED"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "STOPPED_RETRY_EXHAUSTED",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "error_code": fin_err_code,
                    "reason": reason,
                }
            else:
                reason = (
                    fin_err_msg
                    or f"当日日更任务因不可恢复错误停止（{finished.get('status')}/{fin_err_code}），调度器不再自动重启。"
                )
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = fin_job_id
                    self._daily_schedule_runtime["last_outcome"] = (
                        "STOPPED_UNRECOVERABLE_ERROR"
                    )
                    self._daily_schedule_runtime["last_message"] = reason
                return {
                    "action": "STOPPED_UNRECOVERABLE_ERROR",
                    "date": today_iso,
                    "job_id": fin_job_id,
                    "job_status": finished.get("status"),
                    "error_code": fin_err_code,
                    "reason": reason,
                }

        plan = self.plan({"mode": "MANUAL_DAILY"})
        plan_status = str(plan.get("status") or "")
        scope_kind = str((plan.get("daily_scope_summary") or {}).get("kind") or "")
        plan_target = str(plan.get("target_session") or "")
        resolution = (
            plan.get("daily_cutoff_resolution")
            if isinstance(plan.get("daily_cutoff_resolution"), Mapping)
            else {}
        )
        source_ready_verified = bool(resolution.get("source_ready_verified"))
        target_is_today = bool(plan_target == today_iso)
        blocked_reason_str = str(resolution.get("blocked_reason") or "")
        is_blacklist_block = plan_status == "BLOCKED_RISK_CONTROL" or (
            resolution.get("auto_download_blocked") is True
            and _is_baostock_risk_control_10001011(
                blocked_reason_str, resolution.get("reason")
            )
        )

        if is_blacklist_block:
            reason = str(
                plan.get("reason")
                or resolution.get("reason")
                or "BaoStock 触发风控限制（10001011），已停止自动下载。"
            )
            record_baostock_risk_control_block(
                now_shanghai=now_sh, error_message=reason
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_handled_session"] = today_iso
                self._daily_schedule_runtime["last_outcome"] = "BLOCKED_RISK_CONTROL"
                self._daily_schedule_runtime["last_message"] = reason
            return {
                "action": "BLOCKED_RISK_CONTROL",
                "date": today_iso,
                "error_code": "BAOSTOCK_IP_BLACKLIST_10001011",
                "reason": reason,
            }

        if (
            plan_status == "BLOCKED_NO_PROBE_SYMBOL"
            or resolution.get("auto_download_blocked") is True
        ):
            reason = str(
                plan.get("reason")
                or resolution.get("reason")
                or "缺少代表股真实来源就绪证据，已阻断自动下载。"
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                self._daily_schedule_runtime["last_outcome"] = "BLOCKED_NO_PROBE_SYMBOL"
                self._daily_schedule_runtime["last_message"] = reason
            return {
                "action": "BLOCKED_NO_PROBE_SYMBOL",
                "date": today_iso,
                "blocked_reason": blocked_reason_str or "PROBE_SYMBOL_UNRESOLVED",
                "reason": reason,
            }

        if plan_status == "WAITING_SOURCE_READY" or resolution.get(
            "waiting_for_source_ready"
        ):
            reason = str(
                plan.get("reason")
                or resolution.get("reason")
                or "BaoStock 来源尚未获得双坐标真实就绪证据。"
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                self._daily_schedule_runtime["last_outcome"] = "DEFERRED_NOT_READY"
                self._daily_schedule_runtime["last_message"] = (
                    f"{today_iso} 日更暂未就绪（{reason}），将在 5 分钟后再次检查。"
                )
            return {
                "action": "DEFERRED_NOT_READY",
                "date": today_iso,
                "reason": reason,
            }

        if plan.get("executable") is True:
            result = self.start({"mode": "MANUAL_DAILY"})
            accepted = bool(result.get("accepted"))
            start_status = str(result.get("status") or "")
            job_id_str = str(result.get("job_id") or "") or None
            completed_immediately = (
                start_status == "ALREADY_COMPLETE"
                or result.get("completed_from_verified_progress") is True
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                if (
                    accepted
                    and completed_immediately
                    and target_is_today
                    and source_ready_verified
                ):
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_session"] = today_iso
                    self._daily_schedule_runtime["last_triggered_on_date"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = job_id_str
                    self._daily_schedule_runtime["last_outcome"] = "ALREADY_UP_TO_DATE"
                    self._daily_schedule_runtime["last_message"] = (
                        f"{today_iso} 全链日更经 PG 任务核验已实际业务完成，无需重复执行。"
                    )
                elif accepted:
                    # 启动成功不等同于业务完成：不设置 last_handled_session，待后台任务在 PG 真实完成后再确认。
                    self._daily_schedule_runtime["last_triggered_session"] = (
                        plan_target or today_iso
                    )
                    self._daily_schedule_runtime["last_triggered_on_date"] = today_iso
                    self._daily_schedule_runtime["last_triggered_job_id"] = job_id_str
                    self._daily_schedule_runtime["last_trigger_at"] = now_iso
                    self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                    self._daily_schedule_runtime["last_outcome"] = "TRIGGERED"
                    if target_is_today:
                        self._daily_schedule_runtime["last_message"] = (
                            f"已于 {now_sh.strftime('%H:%M:%S')} 自动启动 {today_iso} 全链日更任务（待后台执行并核验业务完成）。"
                        )
                    else:
                        self._daily_schedule_runtime["last_message"] = (
                            f"已于 {now_sh.strftime('%H:%M:%S')} 自动启动历史交易日 {plan_target} 补齐任务"
                            f"（今日 {today_iso} 尚未就绪，完成后将继续检查今日行情）。"
                        )
                else:
                    self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                    self._daily_schedule_runtime["last_outcome"] = "START_REJECTED"
                    self._daily_schedule_runtime["last_message"] = (
                        "计划可运行但启动被拒绝，将在 5 分钟后重试检查。"
                    )
            if (
                accepted
                and completed_immediately
                and target_is_today
                and source_ready_verified
            ):
                return {
                    "action": "ALREADY_UP_TO_DATE",
                    "date": today_iso,
                    "target_session": plan_target,
                    "job_id": job_id_str,
                }
            return {
                "action": "TRIGGERED" if accepted else "START_REJECTED",
                "date": today_iso,
                "target_session": plan_target,
                "job_id": job_id_str,
            }

        if plan_status == "NO_CHANGE" or scope_kind == "NO_CHANGE":
            if target_is_today and source_ready_verified:
                with self._daily_schedule_lock:
                    self._daily_schedule_runtime["last_check_at"] = now_iso
                    self._daily_schedule_runtime["last_handled_session"] = today_iso
                    self._daily_schedule_runtime["last_outcome"] = "ALREADY_UP_TO_DATE"
                    self._daily_schedule_runtime["last_message"] = (
                        f"{today_iso} 数据经实测就绪且已完整无变化，本次无需重复启动。"
                    )
                return {
                    "action": "ALREADY_UP_TO_DATE",
                    "date": today_iso,
                    "target_session": plan_target,
                }
            reason = (
                f"当前探测目标仍为旧交易日 {plan_target}（该日虽已完整，但今日 {today_iso} 行情尚未就绪）"
                if plan_target and not target_is_today
                else f"今日 {today_iso} 尚未获得 BaoStock 来源真实就绪证据"
            )
            with self._daily_schedule_lock:
                self._daily_schedule_runtime["last_check_at"] = now_iso
                self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
                self._daily_schedule_runtime["last_outcome"] = "DEFERRED_NOT_READY"
                self._daily_schedule_runtime["last_message"] = (
                    f"{reason}，将在 5 分钟后继续检查。"
                )
            return {
                "action": "DEFERRED_NOT_READY",
                "date": today_iso,
                "target_session": plan_target,
                "reason": reason,
            }

        reason = str(
            plan.get("reason")
            or (plan.get("daily_scope_summary") or {}).get("reason")
            or plan_status
            or "暂未就绪"
        )
        with self._daily_schedule_lock:
            self._daily_schedule_runtime["last_check_at"] = now_iso
            self._daily_schedule_runtime["last_deferred_monotonic"] = now_mono
            self._daily_schedule_runtime["last_outcome"] = "DEFERRED_NOT_READY"
            self._daily_schedule_runtime["last_message"] = (
                f"{today_iso} 日更暂未就绪（{reason}），将在 5 分钟后再次检查。"
            )
        return {"action": "DEFERRED_NOT_READY", "date": today_iso, "reason": reason}

    def _set_live_progress(self, job_id: UUID, patch: Mapping[str, Any]) -> None:
        from datetime import datetime, timezone

        key = str(job_id)
        with self._live_progress_lock:
            current = dict(self._live_progress.get(key, {}))
            current.update(patch)
            current["updated_at"] = datetime.now(timezone.utc).isoformat()
            self._live_progress[key] = current

    def _clear_live_progress(self, job_id: UUID) -> None:
        key = str(job_id)
        with self._live_progress_lock:
            tracker = self._job_trackers.pop(key, None)
            if tracker is not None:
                self._finished_cache_stats[key] = tracker.snapshot()
                if len(self._finished_cache_stats) > 32:
                    oldest = next(iter(self._finished_cache_stats))
                    self._finished_cache_stats.pop(oldest, None)
            self._live_progress.pop(key, None)

    def _get_live_progress(self, job_id: UUID) -> dict[str, Any] | None:
        key = str(job_id)
        with self._live_progress_lock:
            item = self._live_progress.get(key)
            tracker = self._job_trackers.get(key)
            finished_stats = self._finished_cache_stats.get(key)
        if isinstance(item, Mapping):
            merged = dict(item)
            if tracker is not None:
                merged["source_cache_stats"] = tracker.snapshot()
            quota = self._safe_quota_status()
            if isinstance(quota, Mapping):
                merged["baostock_quota"] = {
                    "quota_date": quota.get("quota_date"),
                    "daily_limit": quota.get("daily_limit"),
                    "used_calls": quota.get("used_calls"),
                    "remaining_calls": quota.get("remaining_calls"),
                }
            return merged
        if finished_stats is not None:
            return {"phase": "FINISHED", "source_cache_stats": dict(finished_stats)}
        return None

    def _resolve_daily_cutoff_info(
        self,
        *,
        enable_probe: bool = False,
        force_probe: bool = False,
    ) -> dict[str, Any]:
        """解析自动日更有效截止日：
        - 常驻动态模式（未锁定 research_cutoff）：结合北京时间 18:30 门槛与代表股双坐标探测；
        - 显式锁定模式：若锁定日覆盖上海当日且早于 18:30，退回前一个交易日。
        """
        from stock_a.application.trading_day_resolver import (
            BAOSTOCK_READY_HOUR,
            BAOSTOCK_READY_MINUTE,
            BAOSTOCK_READY_TIME_TEXT,
            resolve_effective_daily_session,
        )

        pinned = getattr(self, "_pinned_research_cutoff", None)
        if pinned is None:
            return resolve_effective_daily_session(
                config=self.config,
                pinned_cutoff=None,
                enable_probe=enable_probe,
                force_probe=force_probe,
            )
        now_sh = _current_shanghai_datetime()
        today_sh = now_sh.date()
        effective = pinned
        adjusted = False
        reason = f"服务以显式锁定截止日 {pinned.isoformat()} 运行。"
        if pinned >= today_sh and (now_sh.hour, now_sh.minute) < (
            BAOSTOCK_READY_HOUR,
            BAOSTOCK_READY_MINUTE,
        ):
            effective = min(pinned, today_sh - timedelta(days=1))
            adjusted = effective < pinned
            reason = (
                f"当前早于 BaoStock 盘后缓冲门槛 {BAOSTOCK_READY_TIME_TEXT}，"
                f"目标日已自动对齐至 {effective.isoformat()}。"
            )
        return {
            "cutoff_mode": "PINNED",
            "effective_session": effective,
            "effective_session_iso": effective.isoformat(),
            "clock_session_iso": effective.isoformat(),
            "probe_session_iso": None,
            "resolution_source": "PINNED_CUTOFF",
            "ready_time_threshold": BAOSTOCK_READY_TIME_TEXT,
            "intraday_cutoff_adjusted": adjusted,
            "probe": None,
            "reason": reason,
        }

    def _effective_daily_cutoff(
        self,
        *,
        enable_probe: bool = False,
        force_probe: bool = False,
    ) -> date:
        """自动日更有效截止日。"""
        info = self._resolve_daily_cutoff_info(
            enable_probe=enable_probe, force_probe=force_probe
        )
        return info["effective_session"]

    def _coverage(
        self, *, cutoff: date | None = None, fast_plan_mode: bool = False
    ) -> dict[str, Any]:
        return data_job_pg.read_raw_coverage(
            self.config,
            cutoff=cutoff or self.research_cutoff,
            fast_plan_mode=fast_plan_mode,
        )

    @staticmethod
    def _contiguous_coverage(
        official_sessions: Sequence[date],
        completed_set: set[str],
        *,
        anchor_start: date | None,
        target: date,
    ) -> dict[str, Any]:
        eligible = [d for d in official_sessions if d <= target]
        if anchor_start is None or not eligible:
            return {
                "initialized": False,
                "anchor_start": None,
                "contiguous_through": None,
                "covered_count": len(completed_set),
                "expected_count": 0,
                "missing_sessions": [],
                "internal_gap_sessions": [],
                "tail_missing_sessions": [],
            }
        expected = [d for d in eligible if anchor_start <= d <= target]
        contiguous_through: str | None = None
        missing: list[str] = []
        hit_gap = False
        for d in expected:
            iso = d.isoformat()
            if iso in completed_set:
                if not hit_gap:
                    contiguous_through = iso
            else:
                hit_gap = True
                missing.append(iso)
        latest_complete_idx = -1
        for idx, d in enumerate(expected):
            if d.isoformat() in completed_set:
                latest_complete_idx = idx
        internal_gaps = [
            expected[idx].isoformat()
            for idx in range(0, max(0, latest_complete_idx))
            if expected[idx].isoformat() not in completed_set
        ]
        tail_missing = [
            expected[idx].isoformat()
            for idx in range(latest_complete_idx + 1, len(expected))
            if expected[idx].isoformat() not in completed_set
        ]
        return {
            "initialized": True,
            "anchor_start": anchor_start.isoformat(),
            "contiguous_through": contiguous_through,
            "covered_count": sum(1 for d in expected if d.isoformat() in completed_set),
            "expected_count": len(expected),
            "missing_sessions": missing,
            "internal_gap_sessions": internal_gaps,
            "tail_missing_sessions": tail_missing,
        }

    def _compute_auto_daily_scope(
        self,
        *,
        coverage: Mapping[str, Any],
        official_sessions: Sequence[date],
        target: date,
        cutoff: date | None = None,
    ) -> dict[str, Any]:
        """基于官方日历、合法初始化请求范围、各独立来源覆盖、模块完成水位与到期后继，自动求取日更范围。"""
        scope_cutoff = cutoff or self.research_cutoff
        eligible = [d for d in official_sessions if d <= target]
        if not eligible:
            return {
                "kind": "NOT_INITIALIZED",
                "target_session": target.isoformat(),
                "reason": "没有截止内官方交易会话。",
            }
        capture_versions, _ = _price_coordinate_versions(coverage, cutoff=scope_cutoff)
        complete_price_days = {
            sess
            for sess, coords in capture_versions.items()
            if "RAW_UNADJUSTED" in coords and "FORWARD_ADJUSTED" in coords
        }
        any_price_days = {
            sess
            for sess, coords in capture_versions.items()
            if "RAW_UNADJUSTED" in coords or "FORWARD_ADJUSTED" in coords
        }
        completed_by_mod = coverage.get("completed_sessions_by_module")
        if not isinstance(completed_by_mod, Mapping):
            watermarks = data_job_pg.read_module_completion_watermarks(
                self.config, cutoff=scope_cutoff, fast_plan_mode=True
            )
            completed_by_mod = watermarks.get("completed_sessions_by_module", {})

        # 仅以实时 PG 实测完成水位为准，避免旧 coverage 快照掩盖真实缺口
        def _mod_done(mod_key: str) -> set[str]:
            return set(completed_by_mod.get(mod_key, ()))

        core_done = _mod_done("CORE_PROFILE")
        d0_done = _mod_done("D0")
        _warmup_only_mods = {
            "CORE_PROFILE",
            "CROSS_SECTION",
            "D0",
            "SEED",
            "STATIC_RESEARCH",
        }
        formal_biz_done_union: set[str] = set()
        all_biz_done_union: set[str] = set()
        for mod in (*_ALL_BASE_MODULES, *_ALL_RESEARCH_MODULES):
            done_mod_days = _mod_done(mod)
            all_biz_done_union.update(done_mod_days)
            if mod not in _warmup_only_mods:
                formal_biz_done_union.update(done_mod_days)

        # 复用现役 stock.data_jobs 中的合法初始化请求范围，确保已知请求首日未完成但后日完成时不被排除
        req_base_anchors: list[date] = []
        req_biz_anchors: list[date] = []
        recent_init_jobs = data_job_pg.read_recent_jobs(
            self.config, limit=20, mode="INITIALIZE"
        )
        for init_job in recent_init_jobs:
            if not isinstance(init_job, Mapping):
                continue
            if init_job.get("operation") in _CLEANUP_OPERATIONS:
                continue
            raw_t = init_job.get("target_session")
            job_target = (
                raw_t
                if isinstance(raw_t, date)
                else (date.fromisoformat(str(raw_t)) if raw_t else None)
            )
            if job_target is None or job_target > target:
                continue
            eligible_to_job = [d for d in eligible if d <= job_target]
            if not eligible_to_job:
                continue
            sel_mods = list(init_job.get("selected_modules") or ())
            mod_cnts = list(init_job.get("module_output_session_counts") or ())
            if "BAOSTOCK_PRICES" in sel_mods:
                hist_cnt = int(init_job.get("history_session_count") or 0)
                if hist_cnt > 0:
                    req_base_anchors.append(
                        eligible_to_job[-min(len(eligible_to_job), hist_cnt)]
                    )
            _warmup_expanded_mods = {
                "CORE_PROFILE",
                "CROSS_SECTION",
                "D0",
                "SEED",
                "STATIC_RESEARCH",
            }
            formal_biz_cnts = [
                int(mod_cnts[idx])
                for idx, mod in enumerate(sel_mods)
                if mod not in _ALL_SOURCE_MODULES
                and mod not in _warmup_expanded_mods
                and idx < len(mod_cnts)
                and isinstance(mod_cnts[idx], int)
                and mod_cnts[idx] > 0
            ]
            biz_cnts = formal_biz_cnts or [
                int(mod_cnts[idx])
                for idx, mod in enumerate(sel_mods)
                if mod not in _ALL_SOURCE_MODULES
                and idx < len(mod_cnts)
                and isinstance(mod_cnts[idx], int)
                and mod_cnts[idx] > 0
            ]
            if biz_cnts:
                biz_span = max(biz_cnts)
                req_biz_anchors.append(
                    eligible_to_job[-min(len(eligible_to_job), biz_span)]
                )

        base_anchor_candidates: list[date] = list(req_base_anchors)
        for s in any_price_days:
            d = date.fromisoformat(s)
            if d <= target:
                base_anchor_candidates.append(d)
        biz_anchor_candidates_dates: list[date] = list(req_biz_anchors)
        biz_fact_days_for_anchor = (
            formal_biz_done_union
            if (formal_biz_done_union or req_biz_anchors)
            else (d0_done or core_done or all_biz_done_union)
        )
        for s in biz_fact_days_for_anchor:
            d = date.fromisoformat(s)
            if d <= target:
                biz_anchor_candidates_dates.append(d)

        if not base_anchor_candidates and not biz_anchor_candidates_dates:
            return {
                "kind": "NOT_INITIALIZED",
                "target_session": target.isoformat(),
                "base_coverage": self._contiguous_coverage(
                    eligible, set(), anchor_start=None, target=target
                ),
                "business_coverage": self._contiguous_coverage(
                    eligible, set(), anchor_start=None, target=target
                ),
                "reason": "尚未完成数据初始化；请先在“数据初始化”菜单完成基础与业务数据初始化。",
            }

        base_anchor = min(base_anchor_candidates) if base_anchor_candidates else None
        biz_anchor = (
            min(biz_anchor_candidates_dates) if biz_anchor_candidates_dates else None
        )
        if biz_anchor is None:
            return {
                "kind": "NOT_INITIALIZED",
                "target_session": target.isoformat(),
                "base_coverage": self._contiguous_coverage(
                    eligible,
                    complete_price_days,
                    anchor_start=base_anchor,
                    target=target,
                ),
                "business_coverage": self._contiguous_coverage(
                    eligible, set(), anchor_start=None, target=target
                ),
                "reason": "当前仅存在基础行情数据，尚未初始化系统业务数据；请先在“数据初始化”菜单初始化系统业务数据。",
            }
        if base_anchor is None:
            base_anchor = biz_anchor

        base_expected_days = [d for d in eligible if base_anchor <= d <= target]
        px_window_check = _check_baostock_prices_window_complete(
            self.config,
            sessions=base_expected_days,
            cutoff=scope_cutoff,
            preloaded_price_versions=coverage.get("price_coordinate_versions"),
        )
        verified_price_days = {
            iso
            for iso, ok in px_window_check.get("session_complete_by_day", {}).items()
            if ok
        }
        base_cov = self._contiguous_coverage(
            eligible, verified_price_days, anchor_start=base_anchor, target=target
        )
        biz_expected_days = [d for d in eligible if biz_anchor <= d <= target]
        biz_expected_isos = [d.isoformat() for d in biz_expected_days]

        # 独立检查各必需来源（价格双坐标、基本资料/名称、逐日名录、启用指数、TDX 行业/GN 快照）
        missing_base_days = set(base_cov["missing_sessions"])
        univ_check = _check_baostock_universe_complete(
            self.config,
            sessions=base_expected_days,
            cutoff=scope_cutoff,
        )
        needed_univ_days = sorted(
            d.isoformat()
            for d in base_expected_days
            if not univ_check.get("directory_complete_by_day", {}).get(
                d.isoformat(), False
            )
        )
        basic_needed = (not bool(univ_check.get("basic_complete"))) or (
            not bool(univ_check.get("display_names_complete"))
        )
        missing_index_days = [
            d.isoformat()
            for d in _missing_baostock_market_index_sessions(
                self.config, sessions=base_expected_days
            )
        ]
        from stock_a.application.source_sector_pulse import (
            resolve_source_sector_snapshot_pair,
        )
        from stock_a.storage.postgres.sector_pulse_facts import (
            read_stored_sector_pulse_snapshots_by_session,
        )

        tdx_pair = resolve_source_sector_snapshot_pair(self.config)
        tdx_needed = not _check_tdx_sector_members_complete(
            self.config,
            target_session=target,
            cutoff=scope_cutoff,
            sector_pair=tdx_pair,
            preloaded_watermarks=coverage,
        )
        qfq_price_days = {
            sess
            for sess, coords in capture_versions.items()
            if "FORWARD_ADJUSTED" in coords
        } | verified_price_days
        eligible_idx_by_day = {d: idx for idx, d in enumerate(eligible)}
        pulse_check_days: set[date] = set(biz_expected_days)
        for d in biz_expected_days:
            d_idx = eligible_idx_by_day.get(d, -1)
            if d_idx > 0:
                pulse_check_days.add(eligible[d_idx - 1])
        stored_pulse_snaps = read_stored_sector_pulse_snapshots_by_session(
            self.config, sessions=sorted(pulse_check_days)
        )

        # 检查每个业务模块在 [biz_anchor, target] 的缺失日
        missing_by_module: dict[str, set[str]] = {}
        fully_complete_biz_days = set(biz_expected_isos)
        sector_transition_boundary_sessions: dict[str, str] = {}
        for mod in (*_ALL_BASE_MODULES, *_ALL_RESEARCH_MODULES):
            done_set = _mod_done(mod)
            if mod in {"FORWARD_PATH", "SECTOR_FOLLOWUP", "FORMAL_STRUCTURE_EVENTS"}:
                expected_for_mod = {
                    d.isoformat()
                    for idx, d in enumerate(eligible)
                    if biz_anchor <= d <= target and idx + 1 < len(eligible)
                }
            elif mod == "SECTOR_TRANSITION":
                expected_for_mod = set()
                for d in biz_expected_days:
                    d_iso = d.isoformat()
                    if d_iso in done_set:
                        expected_for_mod.add(d_iso)
                        continue
                    d_idx = eligible_idx_by_day.get(d, -1)
                    if d_idx < 24:
                        sector_transition_boundary_sessions[d_iso] = (
                            "CALENDAR_LOOKBACK_BOUNDARY"
                        )
                        continue
                    prev_d = eligible[d_idx - 1]
                    warmup_window = eligible[d_idx - 24 : d_idx]
                    if any(
                        w_day < base_anchor and w_day.isoformat() not in qfq_price_days
                        for w_day in warmup_window
                    ):
                        sector_transition_boundary_sessions[d_iso] = (
                            "PRIOR_SESSION_OUTSIDE_INITIALIZED_BASE_SCOPE"
                        )
                        continue
                    if (
                        (not tdx_needed or d < target)
                        and prev_d in stored_pulse_snaps
                        and d in stored_pulse_snaps
                        and stored_pulse_snaps[prev_d] != stored_pulse_snaps[d]
                    ):
                        sector_transition_boundary_sessions[d_iso] = (
                            "ADJACENT_SNAPSHOT_INCOMPARABLE"
                        )
                        continue
                    expected_for_mod.add(d_iso)
            elif mod == "FEP_BASELINE":
                # FEP_BASELINE 由下方 inspect_fep_baseline_scope_completeness 按完整 biz_expected_days 核验
                missing_by_module[mod] = set()
                continue
            else:
                expected_for_mod = set(biz_expected_isos)
            mod_missing = expected_for_mod - done_set
            missing_by_module[mod] = mod_missing
            fully_complete_biz_days -= mod_missing

        biz_missing_from_base = {
            d for d in missing_base_days if d >= biz_anchor.isoformat()
        }
        eligible_iso_list = [d.isoformat() for d in eligible]
        eligible_pos = {iso: i for i, iso in enumerate(eligible_iso_list)}

        stateful_modules = {
            "LIMIT_UP_LADDER",
            "MARKET_INDICES_ENV",
            "R03_SECTOR_NATIVE",
            "R03_SECTOR_ROTATION",
            "D2_LIFECYCLE",
            "FORMAL_FOCUS",
            "OBSERVATION_SEGMENTS",
        }
        adjacent_modules = {
            "D0",
            "SECTOR_TRANSITION",
            "RPS_PULSE_GROUPS",
        }
        module_sessions: dict[str, list[str]] = {}
        for mod in (*_ALL_BASE_MODULES, *_ALL_RESEARCH_MODULES):
            mod_days = set(missing_by_module.get(mod, set())) | biz_missing_from_base
            if mod in adjacent_modules and biz_missing_from_base:
                for m_iso in list(biz_missing_from_base):
                    pos = eligible_pos.get(m_iso)
                    if pos is not None and pos + 1 < len(eligible_iso_list):
                        nxt = eligible_iso_list[pos + 1]
                        if nxt in biz_expected_isos:
                            mod_days.add(nxt)
            if mod in stateful_modules and mod_days:
                earliest_gap = min(mod_days)
                for iso in biz_expected_isos:
                    if iso >= earliest_gap:
                        mod_days.add(iso)
            module_sessions[mod] = sorted(mod_days)

        # A02：市场宽度(r03_formal_market_breadth_facts)补齐/更新 → 自动联动 MARKET_INDICES_ENV 当日及滞回后继
        mkt_breadth_scheduled = {
            iso
            for iso in module_sessions.get("MARKET_BREADTH", ())
            if iso in biz_expected_isos
        }
        stale_env_breadth_days: set[str] = set(mkt_breadth_scheduled)
        if biz_expected_days:
            try:
                from stock_a.storage.postgres.source_raw import (
                    _transaction as _env_chk_tx,
                )

                with _env_chk_tx(
                    self.config, write=False, statement_timeout_ms=10000
                ) as (_conn, _chk_cur, _):
                    _chk_cur.execute(
                        """
                        SELECT b.trade_date
                        FROM stock.r03_formal_market_breadth_facts b
                        LEFT JOIN stock.source_market_environment_day_facts e
                          ON e.target_session = b.trade_date
                        WHERE b.trade_date = ANY(%s::date[])
                          AND b.status = 'OBSERVED'
                          AND (
                              e.target_session IS NULL
                              OR e.breadth_source_kind IS DISTINCT FROM 'FORMAL_UNIVERSE'
                              OR e.breadth_axis = 'UNKNOWN'
                          )
                        """,
                        (list(biz_expected_days),),
                    )
                    for (td_val,) in _chk_cur.fetchall():
                        if isinstance(td_val, date):
                            stale_env_breadth_days.add(td_val.isoformat())
            except Exception:  # noqa: BLE001
                pass
        if stale_env_breadth_days:
            earliest_env_day = min(stale_env_breadth_days)
            env_cascade = {
                iso for iso in biz_expected_isos if iso >= earliest_env_day
            } | stale_env_breadth_days
            module_sessions["MARKET_INDICES_ENV"] = sorted(
                set(module_sessions.get("MARKET_INDICES_ENV", ())) | env_cascade
            )

        # A02-3 / T18-A04：核查已完成的 R03_SECTOR_NATIVE 对应 t-1/t-3 合法预热端点是否缺失，
        # 或历史仍残留已正式排除的非题材GN板块/行数与进度失配
        r03_native_done = _mod_done("R03_SECTOR_NATIVE")
        r03_existing_check_days = [
            d for d in biz_expected_days if d.isoformat() in r03_native_done
        ]
        r03_stale_dq5_days, r03_stale_bd1_days = _r03_stale_missing_metric_days(
            self.config,
            check_days=r03_existing_check_days,
            official_sessions=eligible,
            official_idx=eligible_idx_by_day,
        )
        r03_dep_recompute_days: set[str] = set()
        if r03_existing_check_days:
            try:
                from stock_a.sources.tdx.sector_members import (
                    EXCLUDED_NON_CONCEPT_GN_BOARD_IDS,
                )
                from stock_a.storage.postgres.source_raw import (
                    _transaction as _r03_chk_tx,
                )

                with _r03_chk_tx(
                    self.config, write=False, statement_timeout_ms=10000
                ) as (_conn, _r03_cur, _):
                    _r03_cur.execute(
                        """
                        SELECT DISTINCT trade_date
                        FROM stock.r03_sector_native_day_facts
                        WHERE trade_date = ANY(%s::date[])
                          AND board_kind = 'CONCEPT'
                          AND board_id = ANY(%s::text[])
                        """,
                        (
                            list(r03_existing_check_days),
                            sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS),
                        ),
                    )
                    for (td_val,) in _r03_cur.fetchall():
                        if isinstance(td_val, date):
                            r03_dep_recompute_days.add(td_val.isoformat())
                    # A03：即使表内已无排除 GN 残留，也必须核验实际板块键集/行数与
                    # data_job_progress(expected_rows/verified_rows) 及绑定合法 TDX 目录一致
                    _r03_cur.execute(
                        """
                        SELECT trade_date,
                               array_agg(DISTINCT (board_kind || ':' || board_id) ORDER BY (board_kind || ':' || board_id))
                        FROM stock.r03_sector_native_day_facts
                        WHERE trade_date = ANY(%s::date[])
                        GROUP BY trade_date
                        """,
                        (list(r03_existing_check_days),),
                    )
                    actual_r03_keys_by_day: dict[date, set[str]] = {
                        td_val: {str(k) for k in (keys_arr or ())}
                        for td_val, keys_arr in _r03_cur.fetchall()
                        if isinstance(td_val, date)
                    }
                    _r03_cur.execute(
                        """
                        SELECT DISTINCT ON (target_session)
                               target_session,
                               expected_rows,
                               verified_rows,
                               industry_snapshot_id,
                               concept_snapshot_id
                        FROM stock.data_job_progress
                        WHERE target_session = ANY(%s::date[])
                          AND business_table = 'stock.r03_sector_native_day_facts'
                          AND status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                        ORDER BY target_session, completed_at DESC NULLS LAST, id DESC
                        """,
                        (list(r03_existing_check_days),),
                    )
                    prog_by_day: dict[date, tuple[Any, ...]] = {}
                    snap_ids_to_check: set[int] = set()
                    for row_p in _r03_cur.fetchall():
                        td_p = row_p[0]
                        if isinstance(td_p, date):
                            prog_by_day[td_p] = row_p
                            for sid_val in (row_p[3], row_p[4]):
                                if type(sid_val) is int and sid_val > 0:
                                    snap_ids_to_check.add(sid_val)
                    catalog_keys_by_snap: dict[tuple[int, str], set[str]] = {}
                    if snap_ids_to_check:
                        _r03_cur.execute(
                            """
                            SELECT snapshot_id, board_kind, board_native_id
                            FROM stock.tdx_sector_catalog
                            WHERE snapshot_id = ANY(%s::bigint[])
                              AND NOT (board_kind = 'CONCEPT' AND board_native_id = ANY(%s::text[]))
                            """,
                            (
                                sorted(snap_ids_to_check),
                                sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS),
                            ),
                        )
                        for s_id, b_kind, b_id in _r03_cur.fetchall():
                            catalog_keys_by_snap.setdefault(
                                (int(s_id), str(b_kind)), set()
                            ).add(f"{b_kind}:{b_id}")
                    for chk_day in r03_existing_check_days:
                        actual_keys = actual_r03_keys_by_day.get(chk_day, set())
                        actual_cnt = len(actual_keys)
                        prog_row = prog_by_day.get(chk_day)
                        if prog_row is None or actual_cnt <= 0:
                            r03_dep_recompute_days.add(chk_day.isoformat())
                            continue
                        _td_p, exp_r, ver_r, ind_sid, con_sid = prog_row
                        if (
                            exp_r is None
                            or ver_r is None
                            or int(exp_r) != actual_cnt
                            or int(ver_r) != actual_cnt
                        ):
                            r03_dep_recompute_days.add(chk_day.isoformat())
                            continue
                        if (
                            type(ind_sid) is int
                            and ind_sid > 0
                            and type(con_sid) is int
                            and con_sid > 0
                        ):
                            expected_cat_keys = catalog_keys_by_snap.get(
                                (ind_sid, "INDUSTRY"), set()
                            ) | catalog_keys_by_snap.get((con_sid, "CONCEPT"), set())
                            if expected_cat_keys and actual_keys != expected_cat_keys:
                                r03_dep_recompute_days.add(chk_day.isoformat())
            except Exception:  # noqa: BLE001
                pass
        r03_missing_core_endpoints: set[str] = set()
        r03_missing_cs_d0_endpoints: set[str] = set()
        for d in r03_existing_check_days:
            d_iso = d.isoformat()
            d_idx = eligible_idx_by_day.get(d, -1)
            t1_d = eligible[d_idx - 1] if d_idx >= 1 else None
            t3_d = eligible[d_idx - 3] if d_idx >= 3 else None
            if t1_d is not None and t1_d >= base_anchor:
                t1_iso = t1_d.isoformat()
                if t1_iso not in core_done:
                    r03_missing_core_endpoints.add(t1_iso)
                    r03_dep_recompute_days.add(d_iso)
                elif d_iso in r03_stale_bd1_days:
                    r03_dep_recompute_days.add(d_iso)
                if t1_iso not in _mod_done("CROSS_SECTION"):
                    r03_missing_cs_d0_endpoints.add(t1_iso)
                    r03_dep_recompute_days.add(d_iso)
                if t1_iso not in d0_done:
                    r03_missing_cs_d0_endpoints.add(t1_iso)
                    r03_dep_recompute_days.add(d_iso)
            if t3_d is not None and t3_d >= base_anchor:
                t3_iso = t3_d.isoformat()
                if t3_iso not in core_done:
                    r03_missing_core_endpoints.add(t3_iso)
                    r03_dep_recompute_days.add(d_iso)
                elif d_iso in r03_stale_dq5_days:
                    r03_dep_recompute_days.add(d_iso)
        if r03_missing_core_endpoints:
            module_sessions["CORE_PROFILE"] = sorted(
                set(module_sessions.get("CORE_PROFILE", ()))
                | r03_missing_core_endpoints
            )
            module_sessions["CROSS_SECTION"] = sorted(
                set(module_sessions.get("CROSS_SECTION", ()))
                | r03_missing_core_endpoints
            )
        if r03_missing_cs_d0_endpoints:
            for _ep_mod in ("CROSS_SECTION", "D0"):
                module_sessions[_ep_mod] = sorted(
                    set(module_sessions.get(_ep_mod, ())) | r03_missing_cs_d0_endpoints
                )
        if r03_dep_recompute_days:
            min_r03_dep = min(r03_dep_recompute_days)
            stateful_after = {
                iso for iso in biz_expected_isos if iso >= min_r03_dep
            } | r03_dep_recompute_days
            for _r03_m in ("R03_SECTOR_OVERLAP", "R03_SECTOR_LOO"):
                module_sessions[_r03_m] = sorted(
                    set(module_sessions.get(_r03_m, ())) | r03_dep_recompute_days
                )
            for _st_m in ("R03_SECTOR_NATIVE", "R03_SECTOR_ROTATION", "D2_LIFECYCLE"):
                module_sessions[_st_m] = sorted(
                    set(module_sessions.get(_st_m, ())) | stateful_after
                )

        # A03：D2_LIFECYCLE 或 R03 存在缺口/需级联重算时，自动将受影响日期同步并入下游 R05 消费者，
        # 具体到规则级别的精准筛选由 _complete_plan 负责，无关规则保持 NO_CHANGE。
        d2_auto_days = set(module_sessions.get("D2_LIFECYCLE", ()))
        if d2_auto_days:
            for r05_dep_mod in (
                "FORMAL_FOCUS",
                "FORMAL_COHORT",
                "FORMAL_BENCHMARK_M5",
                "FORMAL_STRUCTURE_EVENTS",
            ):
                module_sessions[r05_dep_mod] = sorted(
                    set(module_sessions.get(r05_dep_mod, ())) | d2_auto_days
                )
            min_d2_day = min(d2_auto_days)
            earlier_se_days = {iso for iso in biz_expected_isos if iso < min_d2_day}
            if earlier_se_days:
                module_sessions["FORMAL_STRUCTURE_EVENTS"] = sorted(
                    set(module_sessions.get("FORMAL_STRUCTURE_EVENTS", ()))
                    | earlier_se_days
                )
        r03_auto_days = set(module_sessions.get("R03_SECTOR_NATIVE", ())) | set(
            module_sessions.get("R03_SECTOR_ROTATION", ())
        )
        if r03_auto_days:
            min_r03_day = min(r03_auto_days)
            r03_cascade_days = {
                iso for iso in biz_expected_isos if iso >= min_r03_day
            } | r03_auto_days
            for r05_dep_mod in ("FORMAL_COHORT", "FORMAL_BENCHMARK_M5"):
                module_sessions[r05_dep_mod] = sorted(
                    set(module_sessions.get(r05_dep_mod, ())) | r03_cascade_days
                )

        # 检查已登记旧 T0 刚到期的后继（严禁吞异常假报 NO_CHANGE；使用增量轻量模式）
        mature_followup_sessions: set[str] = set()
        mature_forward_sessions: set[str] = set()
        maturation_check_unavailable = False
        maturation_check_error: str | None = None
        r05_scope: dict[str, Any] = {}
        try:
            _, _, _scope_cal_rev, _ = _load_calendar(scope_cutoff)
            r05_scope = data_job_pg.read_formal_maturation_work_scope(
                self.config,
                cutoff=scope_cutoff,
                official_sessions=tuple(eligible),
                target_sessions=tuple(biz_expected_days),
                lightweight_plan=True,
                calendar_revision=_scope_cal_rev,
            )
            if r05_scope.get("status") != "AVAILABLE":
                maturation_check_unavailable = True
                maturation_check_error = (
                    f"正式成熟范围检查不可用: {r05_scope.get('status')}"
                )
            else:
                for mod_key, field_name in (
                    ("FORMAL_BENCHMARK_M5", "formal_benchmark_m5_work_sessions"),
                    (
                        "FORMAL_STRUCTURE_EVENTS",
                        "formal_structure_events_work_sessions",
                    ),
                ):
                    work_days = {
                        d.isoformat()
                        for d in r05_scope.get(field_name, ())
                        if isinstance(d, date)
                    }
                    if work_days:
                        mature_followup_sessions.update(work_days)
                        module_sessions[mod_key] = sorted(
                            set(module_sessions.get(mod_key, ())) | work_days
                        )
        except Exception as error:  # noqa: BLE001
            maturation_check_unavailable = True
            maturation_check_error = f"正式成熟范围检查异常: {error}"

        # 批量检查 FORWARD_PATH 与 SECTOR_FOLLOWUP 已存在但有新到期 horizon 的旧日
        due_horizons_by_day: dict[date, tuple[int, ...]] = {}
        due_targets_by_day: dict[date, tuple[date, ...]] = {}
        for d in biz_expected_days:
            idx = eligible_pos.get(d.isoformat(), -1)
            due_h = tuple(
                h for h in (1, 3, 5, 10, 20) if idx >= 0 and idx + h < len(eligible)
            )
            if due_h:
                due_horizons_by_day[d] = due_h
                due_targets_by_day[d] = tuple(eligible[idx + h] for h in due_h)

        fp_complete_by_day: dict[date, bool] = {}
        if due_horizons_by_day:
            try:
                fp_complete_by_day = data_job_pg.read_forward_path_due_complete_batch(
                    self.config,
                    due_horizons_by_session=due_horizons_by_day,
                    research_cutoff=scope_cutoff,
                )
            except Exception as error:  # noqa: BLE001
                maturation_check_unavailable = True
                maturation_check_error = (
                    maturation_check_error or f"Forward到期检查异常: {error}"
                )
                fp_complete_by_day = {d: False for d in due_horizons_by_day}

        sf_complete_by_day: dict[date, bool] = {}
        if due_targets_by_day:
            try:
                sf_complete_by_day = (
                    data_job_pg.read_sector_followup_due_complete_batch(
                        self.config,
                        due_targets_by_t0=due_targets_by_day,
                        research_cutoff=scope_cutoff,
                    )
                )
            except Exception as error:  # noqa: BLE001
                maturation_check_unavailable = True
                maturation_check_error = (
                    maturation_check_error or f"板块跟踪到期检查异常: {error}"
                )
                sf_complete_by_day = {d: False for d in due_targets_by_day}

        for d in biz_expected_days:
            if d not in due_horizons_by_day:
                continue
            fp_complete = bool(fp_complete_by_day.get(d, False))
            if not fp_complete:
                mature_followup_sessions.add(d.isoformat())
                mature_forward_sessions.add(d.isoformat())
                module_sessions["FORWARD_PATH"] = sorted(
                    set(module_sessions.get("FORWARD_PATH", ())) | {d.isoformat()}
                )
            elif d.isoformat() not in biz_missing_from_base:
                module_sessions["FORWARD_PATH"] = [
                    x
                    for x in module_sessions.get("FORWARD_PATH", ())
                    if x != d.isoformat()
                ]
                missing_by_module.get("FORWARD_PATH", set()).discard(d.isoformat())
            sf_complete = bool(sf_complete_by_day.get(d, False))
            if not sf_complete:
                mature_followup_sessions.add(d.isoformat())
                module_sessions["SECTOR_FOLLOWUP"] = sorted(
                    set(module_sessions.get("SECTOR_FOLLOWUP", ())) | {d.isoformat()}
                )
            elif d.isoformat() not in biz_missing_from_base:
                module_sessions["SECTOR_FOLLOWUP"] = [
                    x
                    for x in module_sessions.get("SECTOR_FOLLOWUP", ())
                    if x != d.isoformat()
                ]
                missing_by_module.get("SECTOR_FOLLOWUP", set()).discard(d.isoformat())

        # 当 TDX 需要为 target 刷新或修复时，确保 target 的板块下游模块可联动更新
        if tdx_needed and target.isoformat() in biz_expected_isos:
            target_iso_tdx = target.isoformat()
            for sec_mod in (
                "SECTOR_PULSE",
                "SECTOR_TRANSITION",
                "R03_SECTOR_NATIVE",
                "R03_SECTOR_ROTATION",
                "R03_SECTOR_OVERLAP",
                "R03_SECTOR_LOO",
            ):
                module_sessions[sec_mod] = sorted(
                    set(module_sessions.get(sec_mod, ())) | {target_iso_tdx}
                )

        # 当旧 T0 的 Forward 路径有新到期补算时，联动更新受影响的旧 T0 与最新 target 的 Cohort 统计
        if mature_forward_sessions:
            target_iso = target.isoformat()
            module_sessions["COHORT_STATS"] = sorted(
                set(module_sessions.get("COHORT_STATS", ()))
                | set(mature_forward_sessions)
                | {target_iso}
            )

        # 复用现役轻量只读核验 inspect_fep_baseline_scope_completeness 检查完整已初始化业务区间
        # [biz_anchor, target] 的 T0 完整性、成熟更新与 EQUAL_DATE 区间闭合（不缩成单日 target），
        # 并完整消费其返回的上游 QFQ 总体/登记/Forward 缺口，按真实依赖安排有界上游补缺。
        fep_non_mature_missing_days: set[str] = set()
        fep_upstream_recompute_by_module: dict[str, set[str]] = {}

        def _schedule_fep_upstream(mod_name: str, days_to_add: set[str]) -> None:
            valid_days = {d for d in days_to_add if d in biz_expected_isos}
            if not valid_days:
                return
            module_sessions[mod_name] = sorted(
                set(module_sessions.get(mod_name, ())) | valid_days
            )
            fep_upstream_recompute_by_module.setdefault(mod_name, set()).update(
                valid_days
            )
            fully_complete_biz_days.difference_update(valid_days)

        if biz_expected_days:
            from stock_a.storage.postgres.fep_baseline import (
                inspect_fep_baseline_scope_completeness,
            )

            fep_rules = (
                "LAUNCH_CONFIRM",
                "RECOVERY_TURN",
                "s1",
                "s2",
                "seed",
            )
            fep_horizons = (1, 3, 5)
            fep_scope_check: dict[str, Any] = {}
            try:
                fep_scope_check = inspect_fep_baseline_scope_completeness(
                    self.config,
                    research_cutoff=scope_cutoff,
                    target_sessions=tuple(biz_expected_days),
                    rule_ids=fep_rules,
                    horizons=fep_horizons,
                    lightweight=True,
                )
            except Exception as error:  # noqa: BLE001
                maturation_check_unavailable = True
                maturation_check_error = (
                    maturation_check_error or f"FEP基线完整性检查异常: {error}"
                )
                fep_scope_check = {"is_complete": False}

            qfq_pool_gap_days: set[str] = {
                str(item["target_session"])
                for item in (fep_scope_check.get("incomplete_upstream_qfq_pool") or ())
                if isinstance(item, Mapping)
                and isinstance(item.get("target_session"), str)
            }
            missing_ctx_gap_days: set[str] = {
                str(item["target_session"])
                for item in (fep_scope_check.get("missing_upstream_contexts") or ())
                if isinstance(item, Mapping)
                and isinstance(item.get("target_session"), str)
            }
            enroll_gap_days: set[str] = {
                str(item["target_session"])
                for item in (
                    fep_scope_check.get("incomplete_upstream_enrollments") or ()
                )
                if isinstance(item, Mapping)
                and isinstance(item.get("target_session"), str)
            }
            forward_gap_days: set[str] = {
                str(item["target_session"])
                for item in (fep_scope_check.get("incomplete_upstream_forward") or ())
                if isinstance(item, Mapping)
                and isinstance(item.get("target_session"), str)
            }

            # 1) QFQ 合法研究总体与规则评价集合不一致：按真实公式窗口、横截面与状态连续性安排有界重算
            #    不触碰 BaoStock/TDX 来源采集，不扩大到无关历史日。
            if qfq_pool_gap_days:
                valid_qfq_days = {
                    d for d in qfq_pool_gap_days if d in biz_expected_isos
                }
                if valid_qfq_days:
                    min_qfq_day = min(valid_qfq_days)
                    qfq_stateful_days = {
                        iso for iso in biz_expected_isos if iso >= min_qfq_day
                    }
                    qfq_adj_days = set(valid_qfq_days)
                    for q_iso in valid_qfq_days:
                        q_pos = eligible_pos.get(q_iso)
                        if q_pos is not None and q_pos + 1 < len(eligible_iso_list):
                            nxt_iso = eligible_iso_list[q_pos + 1]
                            if nxt_iso in biz_expected_isos:
                                qfq_adj_days.add(nxt_iso)
                    for direct_mod in (
                        "CORE_PROFILE",
                        "CROSS_SECTION",
                        "MARKET_BREADTH",
                        "MARKET_PARTICIPATION",
                        "SEED",
                        "D1",
                        "FOCUS_FORMAL",
                        "FOCUS_RESEARCH_CONTEXT",
                        "R03_SECTOR_OVERLAP",
                        "R03_SECTOR_LOO",
                        "SECTOR_PULSE",
                    ):
                        _schedule_fep_upstream(direct_mod, valid_qfq_days)
                    _schedule_fep_upstream("D0", qfq_adj_days)
                    # E09：RAW-only 模块（PRICE_LIMITS / LIMIT_UP_LADDER）与 QFQ 总体缺口解耦，
                    # 仅在独立核验确认存在真实 RAW3 证券总体或事实表缺口时才排入重算。
                    from stock_a.application.data_jobs_exdiv import (
                        find_raw_price_limit_gap_sessions,
                    )

                    raw_pl_gaps, raw_st_gaps = find_raw_price_limit_gap_sessions(
                        self.config,
                        session_isos=valid_qfq_days,
                        research_cutoff=scope_cutoff,
                    )
                    if raw_pl_gaps:
                        pl_sched = set(raw_pl_gaps)
                        for p_iso in raw_pl_gaps:
                            p_pos = eligible_pos.get(p_iso)
                            if p_pos is not None and p_pos + 1 < len(eligible_iso_list):
                                nxt_p = eligible_iso_list[p_pos + 1]
                                if nxt_p in biz_expected_isos:
                                    pl_sched.add(nxt_p)
                        _schedule_fep_upstream("PRICE_LIMITS", pl_sched)
                    raw_streak_seed = raw_pl_gaps | raw_st_gaps
                    if raw_streak_seed:
                        min_raw_st = min(raw_streak_seed)
                        _schedule_fep_upstream(
                            "LIMIT_UP_LADDER",
                            {iso for iso in biz_expected_isos if iso >= min_raw_st},
                        )
                    for st_mod in (
                        "MARKET_INDICES_ENV",
                        "R03_SECTOR_NATIVE",
                        "R03_SECTOR_ROTATION",
                        "D2_LIFECYCLE",
                        "FORMAL_FOCUS",
                        "FORMAL_COHORT",
                        "FORMAL_BENCHMARK_M5",
                        "OBSERVATION_SEGMENTS",
                        "RPS_PULSE_GROUPS",
                    ):
                        _schedule_fep_upstream(st_mod, qfq_stateful_days)
                    qfq_due_se_days = {
                        iso
                        for iso in qfq_stateful_days
                        if eligible_pos.get(iso, -1) + 1 < len(eligible_iso_list)
                    }
                    if qfq_due_se_days:
                        _schedule_fep_upstream(
                            "FORMAL_STRUCTURE_EVENTS", qfq_due_se_days
                        )
                    qfq_due_fwd_days = {
                        d.isoformat()
                        for d in due_horizons_by_day
                        if d.isoformat() in valid_qfq_days
                    }
                    if qfq_due_fwd_days:
                        _schedule_fep_upstream("FORWARD_PATH", qfq_due_fwd_days)
                        _schedule_fep_upstream(
                            "COHORT_STATS", qfq_due_fwd_days | {target.isoformat()}
                        )
                        mature_forward_sessions.update(qfq_due_fwd_days)
                    fep_non_mature_missing_days.update(valid_qfq_days)

            # 2) 缺失规则评价上下文：仅安排受影响日的规则评价与登记，不盲目扩大到全市场重算
            if missing_ctx_gap_days:
                valid_ctx_days = {
                    d for d in missing_ctx_gap_days if d in biz_expected_isos
                }
                if valid_ctx_days:
                    _schedule_fep_upstream("FOCUS_RESEARCH_CONTEXT", valid_ctx_days)
                    _schedule_fep_upstream("D0", valid_ctx_days)
                    fep_non_mature_missing_days.update(valid_ctx_days)

            # 3) TRUE 规则事实与研究登记不一致：仅安排 D0（生产 source_research_enrollments）及直接下游
            if enroll_gap_days:
                valid_en_days = {d for d in enroll_gap_days if d in biz_expected_isos}
                if valid_en_days:
                    min_en_day = min(valid_en_days)
                    en_seg_days = {
                        iso for iso in biz_expected_isos if iso >= min_en_day
                    }
                    en_rps_days = set(valid_en_days)
                    for e_iso in valid_en_days:
                        e_pos = eligible_pos.get(e_iso)
                        if e_pos is not None and e_pos + 1 < len(eligible_iso_list):
                            nxt_iso = eligible_iso_list[e_pos + 1]
                            if nxt_iso in biz_expected_isos:
                                en_rps_days.add(nxt_iso)
                    _schedule_fep_upstream("D0", valid_en_days)
                    _schedule_fep_upstream("OBSERVATION_SEGMENTS", en_seg_days)
                    _schedule_fep_upstream("RPS_PULSE_GROUPS", en_rps_days)
                    fep_non_mature_missing_days.update(valid_en_days)

            # 4) 已到期 Forward 路径缺行或与合法总体不一致：仅安排 FORWARD_PATH 与 COHORT_STATS
            if forward_gap_days:
                valid_fwd_days = {
                    d.isoformat()
                    for d in due_horizons_by_day
                    if d.isoformat() in forward_gap_days
                }
                if valid_fwd_days:
                    _schedule_fep_upstream("FORWARD_PATH", valid_fwd_days)
                    _schedule_fep_upstream(
                        "COHORT_STATS", valid_fwd_days | {target.isoformat()}
                    )
                    mature_followup_sessions.update(valid_fwd_days)
                    mature_forward_sessions.update(valid_fwd_days)

            fep_needs_run = (
                not bool(fep_scope_check.get("is_complete"))
                or bool(mature_forward_sessions)
                or bool(biz_missing_from_base)
            )
            if fep_needs_run:
                module_sessions["FEP_BASELINE"] = list(biz_expected_isos)
                for item in (
                    *(fep_scope_check.get("missing_t0_scopes") or ()),
                    *(fep_scope_check.get("invalid_t0_scopes") or ()),
                    *(fep_scope_check.get("missing_upstream_contexts") or ()),
                    *(fep_scope_check.get("incomplete_upstream_qfq_pool") or ()),
                    *(fep_scope_check.get("incomplete_upstream_enrollments") or ()),
                ):
                    day_s = (
                        item.get("target_session")
                        if isinstance(item, Mapping)
                        else None
                    )
                    if isinstance(day_s, str):
                        fep_non_mature_missing_days.add(day_s)
                if fep_non_mature_missing_days:
                    missing_by_module["FEP_BASELINE"] = set(fep_non_mature_missing_days)
                    fully_complete_biz_days -= fep_non_mature_missing_days
                elif not bool(fep_scope_check.get("is_complete")):
                    missing_by_module["FEP_BASELINE"] = {target.isoformat()}
                    fully_complete_biz_days.discard(target.isoformat())
            else:
                module_sessions["FEP_BASELINE"] = []
                missing_by_module["FEP_BASELINE"] = set()

        limit_research_only_sessions: list[str] = []
        limit_outcome_only_sessions: list[str] = []
        limit_birth_only_sessions: list[str] = []
        limit_candidate_days = tuple(
            day for day in biz_expected_days if day in eligible
        )
        limit_scope_error = None
        if limit_candidate_days and has_applied_migration(self.config, 127):
            from stock_a.storage.postgres.limit_research import read_limit_refresh_days

            try:
                (
                    missing_births,
                    missing_tracking,
                    missing_outcomes,
                ) = read_limit_refresh_days(
                    self.config,
                    through=target,
                    cutoff=scope_cutoff,
                    candidates=limit_candidate_days,
                    sessions=official_sessions,
                    split_outcomes=True,
                )
            except Exception as error:  # noqa: BLE001
                limit_scope_error = f"涨停专题完整性检查异常: {error}"
            else:
                candidate_set = set(limit_candidate_days)
                pending_in_scope = {
                    day.isoformat()
                    for day in (missing_births & candidate_set)
                    | (missing_tracking & candidate_set)
                    | (missing_outcomes & candidate_set)
                    if day <= target
                }
                pending_tracking_all = {
                    day.isoformat()
                    for day in (missing_births & candidate_set) | missing_tracking
                    if day <= target
                }
                pending_outcome_only = {
                    day.isoformat()
                    for day in missing_outcomes - missing_tracking
                    if day <= target and day.isoformat() not in pending_tracking_all
                }
                pending_hist_births = {
                    day.isoformat()
                    for day in (
                        missing_births
                        - candidate_set
                        - missing_tracking
                        - missing_outcomes
                    )
                    if day <= target
                }
                ladder_pending = set(module_sessions.get("LIMIT_UP_LADDER", ()))
                limit_research_only_sessions = sorted(
                    pending_tracking_all - ladder_pending
                )
                limit_outcome_only_sessions = sorted(
                    pending_outcome_only - ladder_pending
                )
                limit_birth_only_sessions = sorted(pending_hist_births - ladder_pending)
                # 仅正式输出窗内的缺口扣减普通业务覆盖，绝不将历史预热出生日倒推为普通业务起点
                if pending_in_scope:
                    fully_complete_biz_days -= pending_in_scope

        biz_cov = self._contiguous_coverage(
            eligible, fully_complete_biz_days, anchor_start=biz_anchor, target=target
        )
        all_pending_biz = sorted(
            {d for days in module_sessions.values() for d in days}
            | set(limit_research_only_sessions)
            | set(limit_outcome_only_sessions)
            | set(limit_birth_only_sessions)
        )
        non_mature_pending_biz = sorted(
            {
                d
                for mod, days in module_sessions.items()
                for d in days
                if mod
                not in {
                    "FORWARD_PATH",
                    "SECTOR_FOLLOWUP",
                    "FORMAL_BENCHMARK_M5",
                    "FORMAL_STRUCTURE_EVENTS",
                    "COHORT_STATS",
                    "FEP_BASELINE",
                }
                or (
                    mod == "FEP_BASELINE"
                    and d in fep_non_mature_missing_days
                    and d not in mature_followup_sessions
                )
                or (
                    mod != "FEP_BASELINE"
                    and d not in mature_followup_sessions
                    and not (mature_forward_sessions and d == target.isoformat())
                )
            }
        )
        # C02：双坐标齐全不等于跨日QFQ经济连续；对已初始化业务区间做一次有界未对齐除权检测
        from stock_a.application.data_jobs_exdiv import (
            detect_pending_exdiv_sessions_for_scope,
        )

        pending_exdiv_sessions, pending_exdiv_symbols = (
            detect_pending_exdiv_sessions_for_scope(
                self.config, sessions=biz_expected_days
            )
            if biz_expected_days
            else ([], [])
        )
        all_pending_base = sorted(missing_base_days | set(pending_exdiv_sessions))
        financial_capture = univ_check.get("basic_capture_id")
        financial_due = None
        financial_plan_error = None
        valuation_pending_session = None
        policy = self.config.get("fundamental_source")
        if (
            self.execution_authorized
            and has_applied_migration(self.config, 127)
            and isinstance(policy, Mapping)
            and policy.get("network_authorized") is True
            and type(financial_capture) is int
        ):
            from stock_a.application.fundamental import count_configured_due_quarters

            try:
                financial_due = count_configured_due_quarters(
                    self.config,
                    target_session=target,
                    cutoff=scope_cutoff,
                    stock_basic_capture_id=financial_capture,
                )
            except Exception as error:  # noqa: BLE001
                financial_plan_error = f"季频财务到期检查异常: {error}"
        if (
            self.execution_authorized
            and has_applied_migration(self.config, 120)
            and not all_pending_base
            and isinstance(policy, Mapping)
            and policy.get("valuation_network_authorized") is True
        ):
            from stock_a.storage.postgres.fundamental import read_missing_valuation_keys

            try:
                pending_valuation = read_missing_valuation_keys(
                    self.config,
                    sessions=base_expected_days,
                    cutoff=scope_cutoff,
                    limit=1,
                )
            except Exception as error:  # noqa: BLE001
                financial_plan_error = (
                    financial_plan_error or f"估值缺键检查异常: {error}"
                )
            else:
                if pending_valuation:
                    valuation_pending_session = pending_valuation[0][0].isoformat()

        from stock_a.storage.postgres.fundamental import repair_missing_fund_changes

        fund_change_pending = False
        if has_applied_migration(self.config, 127):
            try:
                fund_change_pending = repair_missing_fund_changes(
                    self.config, through=target, budget=1, inspect_only=True
                )["pending"]
            except Exception as error:  # noqa: BLE001
                financial_plan_error = (
                    financial_plan_error or f"财务派生缺键检查异常: {error}"
                )
        if maturation_check_unavailable:
            kind = "MATURATION_CHECK_UNAVAILABLE"
        elif (
            not all_pending_base
            and not all_pending_biz
            and not needed_univ_days
            and not basic_needed
            and not missing_index_days
            and not tdx_needed
            and not financial_due
            and not fund_change_pending
            and limit_scope_error is None
            and financial_plan_error is None
            and valuation_pending_session is None
        ):
            kind = "NO_CHANGE"
        elif (
            len(base_cov["internal_gap_sessions"]) > 0
            or len(biz_cov["internal_gap_sessions"]) > 0
            or len(all_pending_base) > 1
            or len(non_mature_pending_biz) > 1
            or any(d < target.isoformat() for d in needed_univ_days)
            or any(d < target.isoformat() for d in missing_index_days)
        ):
            kind = "GAP_BACKFILL"
        else:
            kind = "CONTINUOUS_DAILY"

        return {
            "kind": kind,
            "target_session": target.isoformat(),
            "base_coverage": base_cov,
            "business_coverage": biz_cov,
            "baostock_price_sessions": all_pending_base,
            "pending_exdiv_sessions": pending_exdiv_sessions,
            "pending_exdiv_symbols": pending_exdiv_symbols,
            "universe_sessions": needed_univ_days,
            "basic_needed": basic_needed,
            "index_sessions": missing_index_days,
            "tdx_needed": tdx_needed,
            "maturation_check_unavailable": maturation_check_unavailable,
            "maturation_check_error": maturation_check_error,
            "missing_business_sessions": all_pending_biz,
            "internal_gap_sessions": sorted(
                set(base_cov["internal_gap_sessions"])
                | set(biz_cov["internal_gap_sessions"])
            ),
            "mature_followup_sessions": sorted(mature_followup_sessions),
            "limit_research_only_sessions": limit_research_only_sessions,
            "limit_outcome_only_sessions": limit_outcome_only_sessions,
            "limit_birth_only_sessions": limit_birth_only_sessions,
            "limit_scope_error": limit_scope_error,
            "fundamental_due_checks": financial_due,
            "fund_change_pending": fund_change_pending,
            "fundamental_basic_capture_id": financial_capture,
            "fundamental_plan_error": financial_plan_error,
            "valuation_pending_session": valuation_pending_session,
            "sector_transition_boundary_sessions": dict(
                sorted(sector_transition_boundary_sessions.items())
            ),
            "module_sessions": module_sessions,
            "fep_upstream_recompute_by_module": {
                k: sorted(v) for k, v in fep_upstream_recompute_by_module.items() if v
            },
            "_plan_reuse": {
                "scope_cutoff": scope_cutoff,
                "r05_maturity_scope": r05_scope,
                "fep_scope_check": fep_scope_check if biz_expected_days else None,
                "fep_checked_sessions": tuple(biz_expected_days),
                "univ_check": univ_check,
                "univ_checked_sessions": tuple(base_expected_days),
                "px_window_check": px_window_check,
                "px_checked_sessions": tuple(base_expected_days),
                "tdx_needed": tdx_needed,
                "tdx_target": target,
                "missing_index_days": set(missing_index_days),
                "index_checked_sessions": tuple(base_expected_days),
                "r03_stale_dq5_days": r03_stale_dq5_days,
                "r03_stale_bd1_days": r03_stale_bd1_days,
                "r03_checked_days": tuple(r03_existing_check_days),
                "fp_complete_by_day": fp_complete_by_day,
                "sf_complete_by_day": sf_complete_by_day,
                "fep_upstream_recompute_by_module": {
                    k: sorted(v)
                    for k, v in sorted(fep_upstream_recompute_by_module.items())
                    if v
                },
            },
        }

    def clear_capabilities_cache(self) -> None:
        """进程级 capabilities/plan 缓存已由台账替代并移除，保留无副作用兼容入口。"""
        return None

    def _clear_all_process_caches(self) -> None:
        data_job_pg.clear_raw_coverage_caches()

    def capabilities(self) -> dict[str, Any]:
        with data_job_pg.readonly_watermark_cache(self.config):
            return self._capabilities_impl()

    def _capabilities_impl(self) -> dict[str, Any]:
        coverage = self._coverage(fast_plan_mode=True)
        source_policy = self.config.get("source_policy", {})
        primary_policy = (
            source_policy.get("baostock_primary", {})
            if isinstance(source_policy, Mapping)
            else {}
        )
        primary_budget = (
            primary_policy.get("request_budget", {})
            if isinstance(primary_policy, Mapping)
            else {}
        )
        configured_history_limit = (
            primary_budget.get("max_history_session_count")
            if isinstance(primary_budget, Mapping)
            else None
        )
        history_session_limit = (
            configured_history_limit
            if type(configured_history_limit) is int
            and 1 <= configured_history_limit <= _MAX_PRICE_HISTORY_SESSIONS
            else None
        )
        recent_all = data_job_pg.read_recent_jobs(self.config, limit=8)
        recent_init = data_job_pg.read_recent_jobs(
            self.config, limit=8, mode="INITIALIZE"
        )
        recent_daily = data_job_pg.read_recent_jobs(
            self.config, limit=8, mode="MANUAL_DAILY"
        )
        running_job = data_job_pg.read_running_job(self.config)
        from stock_a.application.source_sector_pulse import (
            resolve_source_sector_snapshot_pair,
        )

        sector_pair = resolve_source_sector_snapshot_pair(self.config)
        daily_cutoff = self._effective_daily_cutoff()
        daily_coverage = (
            coverage
            if daily_cutoff == self.research_cutoff
            else self._coverage(cutoff=daily_cutoff, fast_plan_mode=True)
        )
        try:
            _calendar_id, _calendar_revision, all_sessions = _load_official_sessions(
                daily_cutoff
            )
            eligible_sessions = [item for item in all_sessions if item <= daily_cutoff]
            target_sessions = [item.isoformat() for item in eligible_sessions]
        except DataJobError:
            eligible_sessions = []
            target_sessions = list(daily_coverage.get("closed_sessions", ()))

        daily_scope_preview = (
            self._compute_auto_daily_scope(
                coverage=daily_coverage,
                official_sessions=eligible_sessions,
                target=eligible_sessions[-1],
                cutoff=daily_cutoff,
            )
            if eligible_sessions
            else {"kind": "NOT_INITIALIZED", "reason": "官方日历不可用。"}
        )
        if isinstance(daily_scope_preview, dict):
            daily_scope_preview.pop("_plan_reuse", None)
        modules = []
        sector_source_can_be_planned = True
        for code, (layer, label, implemented, available) in _MODULES.items():
            reason = None
            if (
                code in {"SECTOR_PULSE", "SECTOR_TRANSITION"}
                and sector_pair.get("status") != "AVAILABLE"
            ):
                reason = (
                    "PG当前没有已配对快照；在本次任务中选择行业/GN成员来源后，"
                    "可先生成同次快照再计算。"
                    if sector_source_can_be_planned
                    else sector_pair.get("reason_code") or "行业与概念快照对不可用。"
                )
            cleanup_allowed = _MODULES[code][0] != "SOURCE"
            modules.append(
                {
                    "code": code,
                    "label": label,
                    "layer": layer,
                    "implemented": implemented,
                    "available": available,
                    "reason": reason,
                    "cleanup_allowed": cleanup_allowed,
                    "direct_downstream_modules": list(
                        _MODULE_DIRECT_DOWNSTREAM.get(code, ())
                    ),
                    "transitive_downstream_modules": list(
                        resolve_downstream_modules([code])
                    ),
                    "default_selected": (
                        code in _ALL_SOURCE_MODULES if layer == "SOURCE" else True
                    ),
                    "default_output_session_count": 5,
                }
            )
        return {
            "status": "AVAILABLE",
            "execution_authorized": self.execution_authorized,
            "execution_reason": None
            if self.execution_authorized
            else "BLOCKED_NOT_AUTHORIZED",
            "research_cutoff": self.research_cutoff.isoformat(),
            "effective_daily_cutoff": daily_cutoff.isoformat(),
            "intraday_cutoff_adjusted": daily_cutoff < self.research_cutoff,
            "raw_coverage": coverage,
            "coverage_summary": {
                "target_session": target_sessions[-1] if target_sessions else None,
                "base_coverage": daily_scope_preview.get("base_coverage"),
                "business_coverage": daily_scope_preview.get("business_coverage"),
                "daily_kind": daily_scope_preview.get("kind"),
                "missing_base_sessions": daily_scope_preview.get(
                    "baostock_price_sessions", []
                ),
                "missing_business_sessions": daily_scope_preview.get(
                    "missing_business_sessions", []
                ),
                "internal_gap_sessions": daily_scope_preview.get(
                    "internal_gap_sessions", []
                ),
                "mature_followup_sessions": daily_scope_preview.get(
                    "mature_followup_sessions", []
                ),
            },
            "default_initialize_counts": {
                "base_sessions": 200,
                "business_sessions": 5,
            },
            "stage_labels": dict(_STAGE_LABELS),
            "history_session_count_required_for_initialize": False,
            "history_session_count_limits": {
                "minimum": 0,
                "maximum": history_session_limit,
            },
            "baostock_primary_policy": {
                key: primary_budget.get(key)
                for key in (
                    "max_login_batches",
                    "max_api_calls_per_batch",
                    "query_timeout_seconds",
                    "max_history_session_count",
                    "max_identity_total_seconds",
                    "max_retry_attempts",
                    "retry_backoff_seconds",
                )
            }
            if isinstance(primary_budget, Mapping)
            else {},
            "current_profile_history_session_count": coverage.get(
                "current_profile_history_session_count"
            ),
            "core_max_actual_lookback": CORE_MAX_ACTUAL_LOOKBACK,
            "modules": modules,
            "available_target_sessions": target_sessions,
            "sector_snapshot_pair": sector_pair,
            "running_job": running_job,
            "source_cache": self.read_source_cache_settings(),
            "baostock_quota": self._safe_quota_status(),
            "cutoff_mode": (
                "PINNED"
                if getattr(self, "_pinned_research_cutoff", None) is not None
                else "DYNAMIC"
            ),
            "daily_cutoff_resolution": {
                k: v
                for k, v in self._resolve_daily_cutoff_info(enable_probe=False).items()
                if k != "effective_session"
            },
            "latest_job": recent_all[0] if recent_all else None,
            "latest_initialize_job": recent_init[0] if recent_init else None,
            "latest_daily_job": recent_daily[0] if recent_daily else None,
            "recent_jobs": recent_all,
            "recent_initialize_jobs": recent_init,
            "recent_daily_jobs": recent_daily,
            "source_request_performed": False,
            "database_write_attempted": False,
        }

    def plan(self, body: Any) -> dict[str, Any]:
        import time as _plan_outer_time

        _t_req_start = _plan_outer_time.perf_counter()
        with data_job_pg.readonly_watermark_cache(self.config):
            payload = self._plan_impl(body)
        total_ms = round((_plan_outer_time.perf_counter() - _t_req_start) * 1000.0, 2)
        inner_timing = payload.get("plan_timing")
        if isinstance(inner_timing, Mapping):
            probe_performed = bool(inner_timing.get("source_probe_performed"))
            probe_ms = (
                round(float(inner_timing.get("source_probe_elapsed_ms") or 0.0), 2)
                if probe_performed
                else 0.0
            )
        else:
            probe_performed = False
            probe_ms = 0.0
        payload["plan_timing"] = {
            "total_elapsed_ms": total_ms,
            "pg_plan_elapsed_ms": round(max(0.0, total_ms - probe_ms), 2),
            "cache_check_elapsed_ms": 0.0,
            "source_probe_elapsed_ms": probe_ms,
            "source_probe_performed": probe_performed,
            "plan_cache_hit": False,
        }
        return payload

    def _plan_impl(self, body: Any, *, for_execution: bool = False) -> dict[str, Any]:
        import time as _plan_time

        _t_plan_start = _plan_time.perf_counter()
        request = _request_fields(body)
        is_auto_daily = bool(
            request.get("simplified_daily") and request["target_session"] is None
        )
        force_probe = bool(
            isinstance(body, Mapping) and body.get("force_probe") is True
        )
        _probe_enabled = bool(
            is_auto_daily
            and (for_execution or force_probe)
            and getattr(self, "_pinned_research_cutoff", None) is None
            and self.execution_authorized
        )
        _t_probe_start = _plan_time.perf_counter()
        daily_cutoff_info = (
            self._resolve_daily_cutoff_info(
                enable_probe=_probe_enabled,
                force_probe=force_probe,
            )
            if is_auto_daily
            else self._resolve_daily_cutoff_info(enable_probe=False)
        )
        _probe_raw_elapsed_ms = round(
            (_plan_time.perf_counter() - _t_probe_start) * 1000.0, 2
        )
        _probe_payload = (
            daily_cutoff_info.get("probe")
            if isinstance(daily_cutoff_info, Mapping)
            else None
        )
        _source_probe_performed = bool(
            _probe_enabled
            and daily_cutoff_info.get("resolution_source") != "PINNED_CUTOFF"
            and isinstance(_probe_payload, Mapping)
            and _probe_payload.get("cached") is not True
        )
        _probe_elapsed_ms = _probe_raw_elapsed_ms if _source_probe_performed else 0.0
        plan_cutoff = (
            daily_cutoff_info["effective_session"]
            if is_auto_daily
            else self.research_cutoff
        )
        cutoff_resolution_out = {
            k: v for k, v in daily_cutoff_info.items() if k != "effective_session"
        }
        cutoff_resolution_out["probe_elapsed_ms"] = _probe_elapsed_ms
        cutoff_resolution_out["probe_performed_in_request"] = _source_probe_performed

        # 提前短路：外部来源风控黑名单或来源未就绪时立即返回，禁止先执行大规模历史研究检查。
        if is_auto_daily and daily_cutoff_info.get("auto_download_blocked") is True:
            from stock_a.application.trading_day_resolver import (
                _is_baostock_risk_control_10001011,
            )

            blocked_reason = str(
                daily_cutoff_info.get("blocked_reason") or "AUTO_DOWNLOAD_BLOCKED"
            )
            reason_text = str(daily_cutoff_info.get("reason") or "")
            is_risk_control = _is_baostock_risk_control_10001011(
                blocked_reason, reason_text
            )
            total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
            return {
                "mode": request["mode"],
                "operation": request["operation"],
                "initialization_mode": request["initialization_mode"],
                "daily_mode": request["daily_mode"],
                "target_session": plan_cutoff.isoformat(),
                "research_cutoff": plan_cutoff.isoformat(),
                "executable": False,
                "status": (
                    "BLOCKED_RISK_CONTROL"
                    if is_risk_control
                    else "BLOCKED_NO_PROBE_SYMBOL"
                ),
                "reason": reason_text
                or (
                    "BaoStock 触发风控限制（10001011），已停止自动下载。"
                    if is_risk_control
                    else "尚未获得代表股真实来源就绪证据，已阻断自动下载。"
                ),
                "blocked_reasons": [blocked_reason],
                "daily_cutoff_resolution": cutoff_resolution_out,
                "plan_timing": {
                    "total_elapsed_ms": total_ms,
                    "source_probe_elapsed_ms": _probe_elapsed_ms,
                    "source_probe_performed": _source_probe_performed,
                    "pg_plan_elapsed_ms": round(
                        max(0.0, total_ms - _probe_elapsed_ms), 2
                    ),
                },
                "selected_modules": request["selected_modules"],
                "source_modules": request["source_modules"],
                "base_modules": request["base_modules"],
                "research_modules": request["research_modules"],
                "stage_units": [],
                "planned_unit_count": 0,
                "planned_stage_summary": [],
                "source_io_attempted": False,
                "database_write_attempted": False,
            }
        if is_auto_daily and daily_cutoff_info.get("waiting_for_source_ready") is True:
            total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
            return {
                "mode": request["mode"],
                "operation": request["operation"],
                "initialization_mode": request["initialization_mode"],
                "daily_mode": request["daily_mode"],
                "target_session": plan_cutoff.isoformat(),
                "research_cutoff": plan_cutoff.isoformat(),
                "executable": False,
                "status": "WAITING_SOURCE_READY",
                "reason": str(
                    daily_cutoff_info.get("reason")
                    or "尚未获得 BaoStock 双坐标真实就绪证据，请等待来源就绪后再执行日更。"
                ),
                "blocked_reasons": [
                    str(
                        daily_cutoff_info.get("blocked_reason")
                        or "BAOSTOCK_SOURCE_NOT_READY_UNVERIFIED"
                    )
                ],
                "daily_cutoff_resolution": cutoff_resolution_out,
                "plan_timing": {
                    "total_elapsed_ms": total_ms,
                    "source_probe_elapsed_ms": _probe_elapsed_ms,
                    "source_probe_performed": _source_probe_performed,
                    "pg_plan_elapsed_ms": round(
                        max(0.0, total_ms - _probe_elapsed_ms), 2
                    ),
                },
                "selected_modules": request["selected_modules"],
                "source_modules": request["source_modules"],
                "base_modules": request["base_modules"],
                "research_modules": request["research_modules"],
                "stage_units": [],
                "planned_unit_count": 0,
                "planned_stage_summary": [],
                "source_io_attempted": False,
                "database_write_attempted": False,
            }

        reset_preflight_required = (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
        )
        use_fast_plan = (
            not for_execution
            and not reset_preflight_required
            and request["operation"] not in _CLEANUP_OPERATIONS
        )
        coverage = self._coverage(cutoff=plan_cutoff, fast_plan_mode=use_fast_plan)
        _, _, _all_sess = _load_official_sessions(plan_cutoff)
        _eligible_through_cutoff = tuple(s for s in _all_sess if s <= plan_cutoff)
        auto_daily_scope: dict[str, Any] | None = None
        plan_reuse: dict[str, Any] | None = None
        if is_auto_daily and _eligible_through_cutoff:
            auto_daily_scope = self._compute_auto_daily_scope(
                coverage=coverage,
                official_sessions=_eligible_through_cutoff,
                target=_eligible_through_cutoff[-1],
                cutoff=plan_cutoff,
            )
            if isinstance(auto_daily_scope, dict):
                plan_reuse = auto_daily_scope.pop("_plan_reuse", None)
        sector_pair = {"status": "NOT_REQUESTED", "snapshot_ids": None}
        if {
            "SECTOR_PULSE",
            "SECTOR_TRANSITION",
            "SECTOR_FOLLOWUP",
            "R03_SECTOR_NATIVE",
            "R03_SECTOR_ROTATION",
            "R03_SECTOR_OVERLAP",
            "R03_SECTOR_LOO",
            "FOCUS_FORMAL",
        } & set(request["selected_modules"]):
            from stock_a.application.source_sector_pulse import (
                resolve_source_sector_snapshot_pair,
                resolve_source_sector_snapshot_pairs_by_session,
            )

            sector_pair = resolve_source_sector_snapshot_pair(self.config)
            if sector_pair.get("status") == "AVAILABLE" and _eligible_through_cutoff:
                needed_span = max(
                    30,
                    int(request.get("history_session_count") or 0),
                    int(request.get("business_output_session_count") or 0),
                    int(coverage.get("stored_session_count") or 0),
                    max(
                        (
                            int(v)
                            for v in (
                                request.get("module_output_session_counts") or {}
                            ).values()
                            if isinstance(v, int)
                        ),
                        default=0,
                    ),
                )
                if isinstance(auto_daily_scope, Mapping):
                    biz_cov = auto_daily_scope.get("business_coverage")
                    if isinstance(biz_cov, Mapping) and biz_cov.get("expected_count"):
                        needed_span = max(
                            needed_span, int(biz_cov["expected_count"]) + 5
                        )
                _needed_sess = recent_official_sessions(
                    _eligible_through_cutoff,
                    through=_eligible_through_cutoff[-1],
                    count=min(len(_eligible_through_cutoff), needed_span),
                )
                sector_pair = {
                    **sector_pair,
                    "snapshot_ids_by_session": resolve_source_sector_snapshot_pairs_by_session(
                        self.config, _needed_sess
                    ),
                }
        forward_path_seed_availability: dict[str, bool] = {}
        fundamental_policy = self.config.get("fundamental_source")
        plan = build_data_job_plan(
            body,
            cutoff=plan_cutoff,
            raw_coverage=coverage,
            execution_authorized=self.execution_authorized,
            sector_pair=sector_pair,
            _forward_path_seed_availability_out=forward_path_seed_availability,
            auto_daily_scope=auto_daily_scope,
            specialty_ready=has_applied_migration(self.config, 127),
            fundamental_source_authorized=(
                has_applied_migration(self.config, 127)
                and isinstance(fundamental_policy, Mapping)
                and fundamental_policy.get("network_authorized") is True
            ),
            valuation_source_authorized=(
                has_applied_migration(self.config, 120)
                and isinstance(fundamental_policy, Mapping)
                and fundamental_policy.get("valuation_network_authorized") is True
            ),
        )
        _restore_persisted_dynamic_historical_r03_snapshot_bindings(self.config, plan)
        if plan_cutoff < self.research_cutoff or daily_cutoff_info.get(
            "intraday_cutoff_adjusted"
        ):
            plan["intraday_cutoff_adjusted"] = True
            plan["configured_research_cutoff"] = self.research_cutoff.isoformat()
        plan["daily_cutoff_resolution"] = cutoff_resolution_out
        if plan.get("status") in {
            "NOT_INITIALIZED",
            "NO_CHANGE",
            "BLOCKED_INPUT_UNAVAILABLE",
        } and request.get("simplified_daily"):
            total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
            plan["plan_timing"] = {
                "total_elapsed_ms": total_ms,
                "source_probe_elapsed_ms": _probe_elapsed_ms,
                "source_probe_performed": _source_probe_performed,
                "pg_plan_elapsed_ms": round(max(0.0, total_ms - _probe_elapsed_ms), 2),
            }
            plan["selected_modules"] = request["selected_modules"]
            plan["source_modules"] = request["source_modules"]
            plan["base_modules"] = request["base_modules"]
            plan["research_modules"] = request["research_modules"]
            plan["operation"] = request["operation"]
            plan["daily_mode"] = request["daily_mode"]
            plan["source_io_attempted"] = False
            plan["database_write_attempted"] = False
            return plan
        source_policy = self.config.get("source_policy", {})
        primary_policy = (
            source_policy.get("baostock_primary", {})
            if isinstance(source_policy, Mapping)
            else {}
        )
        primary_budget = (
            primary_policy.get("request_budget", {})
            if isinstance(primary_policy, Mapping)
            else {}
        )
        if "BAOSTOCK_PRICES" in request["source_modules"]:
            required_policy_keys = (
                "max_login_batches",
                "max_api_calls_per_batch",
                "query_timeout_seconds",
                "max_history_session_count",
                "max_identity_total_seconds",
                "max_retry_attempts",
                "retry_backoff_seconds",
            )
            policy_valid = (
                isinstance(primary_budget, Mapping)
                and all(key in primary_budget for key in required_policy_keys)
                and type(primary_budget.get("max_login_batches")) is int
                and 1 <= primary_budget["max_login_batches"] <= 10000
                and type(primary_budget.get("max_api_calls_per_batch")) is int
                and 1 <= primary_budget["max_api_calls_per_batch"] <= 100
                and type(primary_budget.get("max_history_session_count")) is int
                and 1 <= primary_budget["max_history_session_count"] <= 250
                and type(primary_budget.get("max_retry_attempts")) is int
                and 0 <= primary_budget["max_retry_attempts"] <= 3
                and isinstance(
                    primary_budget.get("query_timeout_seconds"), (int, float)
                )
                and not isinstance(primary_budget.get("query_timeout_seconds"), bool)
                and 0.2 <= primary_budget["query_timeout_seconds"] <= 30
                and isinstance(
                    primary_budget.get("max_identity_total_seconds"), (int, float)
                )
                and not isinstance(
                    primary_budget.get("max_identity_total_seconds"), bool
                )
                and 0.5 <= primary_budget["max_identity_total_seconds"] <= 120
                and isinstance(
                    primary_budget.get("retry_backoff_seconds"), (int, float)
                )
                and not isinstance(primary_budget.get("retry_backoff_seconds"), bool)
                and 0 <= primary_budget["retry_backoff_seconds"] <= 60
            )
            policy_values = (
                {key: primary_budget.get(key) for key in required_policy_keys}
                if policy_valid
                else {}
            )
            universe_preview = coverage.get("baostock_universe_preview")
            symbol_count = (
                universe_preview.get("symbol_count")
                if isinstance(universe_preview, Mapping)
                else None
            )
            required_capture_pairs = {
                (session, coordinate)
                for session in plan.get("raw_history_sessions", ())
                for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
            }
            capture_inputs = [
                item
                for item in plan.get("price_capture_inputs", ())
                if isinstance(item, Mapping)
            ]
            existing_capture_pairs = {
                (item.get("session_date"), item.get("price_coordinate"))
                for item in capture_inputs
            }
            existing_capture_ids = {
                item.get("source_capture_id")
                for item in capture_inputs
                if type(item.get("source_capture_id")) is int
                and item.get("source_capture_id") > 0
            }
            capture_reuse_ready = (
                not reset_preflight_required
                and plan.get("price_capture_reader_status") == "AVAILABLE"
                and bool(required_capture_pairs)
                and required_capture_pairs.issubset(existing_capture_pairs)
                and len(existing_capture_ids) == 1
            )
            budget_plan: dict[str, Any] = {
                "status": (
                    "PREFLIGHT_AT_EXECUTION"
                    if reset_preflight_required
                    else "READY_CAPTURE_REUSE"
                    if capture_reuse_ready
                    else "WAITING_FOR_SOURCE_UNIVERSE_READER"
                ),
                "api_calls_per_symbol_coordinate": 1,
                "coordinates": ["RAW_UNADJUSTED", "FORWARD_ADJUSTED"],
                "target_sessions": plan.get("baostock_price_output_sessions", []),
                "source_capture_inputs": plan.get("price_capture_inputs", []),
                "symbol_count": None,
                "identity_login_batches": 1,
                "identity_api_calls": 2,
                "planned_api_calls_total": None,
                "required_initial_login_batches": None,
                "configured": policy_values,
                "source_reader_status": coverage.get(
                    "baostock_universe_reader_status", "WAITING_FOR_SOURCE_READER"
                ),
                "network_requests_performed": False,
                "dynamic_universe_resolved_during": (
                    "RESET_SOURCE_PREFLIGHT_BEFORE_CLEAR"
                    if reset_preflight_required
                    else None
                ),
                "source_preflight_required_before_clear": reset_preflight_required,
            }
            if reset_preflight_required and policy_valid:
                budget_plan["status"] = "PREFLIGHT_AT_EXECUTION"
                if type(symbol_count) is int and symbol_count > 0:
                    max_api = int(primary_budget["max_api_calls_per_batch"])
                    budget_plan["estimated_symbol_count"] = symbol_count
                    budget_plan["estimated_price_api_calls"] = 2 * symbol_count
                    budget_plan["estimated_initial_login_batches"] = 1 + 2 * (
                        (symbol_count + max_api - 1) // max_api
                    )
            elif policy_valid and capture_reuse_ready:
                budget_plan.update(
                    {
                        "status": "READY_CAPTURE_REUSE",
                        "symbol_count": len(
                            {
                                str(item.get("source_symbol"))
                                for item in capture_inputs
                                if isinstance(item.get("source_symbol"), str)
                            }
                        )
                        or None,
                        "identity_login_batches": 0,
                        "identity_api_calls": 0,
                        "price_login_batches": 0,
                        "price_api_calls": 0,
                        "planned_api_calls_total": 0,
                        "required_initial_login_batches": 0,
                        "capture_reused": True,
                        "network_requests_performed": False,
                    }
                )
            elif policy_valid and type(symbol_count) is int and symbol_count > 0:
                max_api = int(primary_budget["max_api_calls_per_batch"])
                max_logins = int(primary_budget["max_login_batches"])
                identity_login_batches = 1
                identity_api_calls = 2
                price_login_batches = 2 * ((symbol_count + max_api - 1) // max_api)
                required_batches = identity_login_batches + price_login_batches
                price_api_calls = 2 * symbol_count
                planned_calls = identity_api_calls + price_api_calls
                budget_plan.update(
                    {
                        "status": (
                            "READY"
                            if required_batches <= max_logins
                            and planned_calls <= max_logins * max_api
                            else "BLOCKED_BUDGET"
                        ),
                        "symbol_count": symbol_count,
                        "identity_login_batches": identity_login_batches,
                        "identity_api_calls": identity_api_calls,
                        "price_login_batches": price_login_batches,
                        "price_api_calls": price_api_calls,
                        "planned_api_calls_total": planned_calls,
                        "required_initial_login_batches": required_batches,
                        "max_api_calls_per_batch": max_api,
                        "max_login_batches": max_logins,
                        "max_identity_total_seconds": primary_budget[
                            "max_identity_total_seconds"
                        ],
                        "max_retry_attempts": primary_budget["max_retry_attempts"],
                        "retry_backoff_seconds": primary_budget[
                            "retry_backoff_seconds"
                        ],
                    }
                )
            elif policy_valid and symbol_count in (None, 0):
                # 首次合法来源导入不能依赖尚未建立的PG目录名册。
                # 正常BaoStock来源阶段先读取身份/目标名录，再按整任务预算
                # 预检并开始价格请求；实际来源失败仍在执行阶段分类返回。
                budget_plan.update(
                    {
                        "status": "PREFLIGHT_AT_EXECUTION",
                        "symbol_count": None,
                        "dynamic_universe_resolved_during": (
                            "BAOSTOCK_PRICE_SOURCE_EXECUTION_BEFORE_PRICE_FETCH"
                        ),
                    }
                )
            plan["baostock_price_budget_plan"] = budget_plan
            plan["baostock_price_request_status"] = {
                "source_availability": "NOT_CHECKED_NO_NETWORK",
                "execution_authorized": self.execution_authorized,
                "network_requests_performed": False,
                "price_capture_reader_status": plan.get("price_capture_reader_status"),
            }
            if not policy_valid:
                plan.setdefault("blocked_reasons", []).append(
                    "BAOSTOCK_PRIMARY_POLICY_INVALID"
                )
                plan["executable"] = False
                plan["status"] = "BLOCKED_INPUT_UNAVAILABLE"
            elif budget_plan["status"] == "BLOCKED_BUDGET":
                plan.setdefault("blocked_reasons", []).append(
                    "BAOSTOCK_REQUEST_BUDGET_EXCEEDED"
                )
                plan["executable"] = False
                plan["status"] = "BLOCKED_REQUEST_BUDGET"
            elif budget_plan["status"] in {
                "WAITING_FOR_SOURCE_UNIVERSE_READER",
                "BLOCKED_EMPTY_SOURCE_UNIVERSE",
            }:
                wait_code = (
                    "BAOSTOCK_UNIVERSE_EMPTY"
                    if budget_plan["status"] == "BLOCKED_EMPTY_SOURCE_UNIVERSE"
                    else "BAOSTOCK_UNIVERSE_READER_NOT_CONNECTED"
                )
                plan.setdefault("blocked_reasons", []).append(wait_code)
                plan["executable"] = False
                plan["status"] = "WAITING_FOR_SOURCE_READER"
            if (
                policy_valid
                and request["mode"] == "INITIALIZE"
                and request["history_session_count"]
                > primary_budget.get("max_history_session_count", 0)
            ):
                plan.setdefault("blocked_reasons", []).append(
                    "HISTORY_SESSION_COUNT_EXCEEDS_BAOSTOCK_POLICY"
                )
                plan["executable"] = False
                plan["status"] = "BLOCKED_HISTORY_WINDOW"
        plan["sector_snapshot_pair"] = sector_pair
        plan["sector_snapshot_ids"] = sector_pair.get("snapshot_ids")
        completed = self._complete_plan(
            plan,
            request,
            coverage,
            sector_pair,
            forward_path_seed_availability,
            plan_reuse=plan_reuse,
        )
        total_ms = round((_plan_time.perf_counter() - _t_plan_start) * 1000.0, 2)
        completed["plan_timing"] = {
            "total_elapsed_ms": total_ms,
            "source_probe_elapsed_ms": _probe_elapsed_ms,
            "source_probe_performed": _source_probe_performed,
            "pg_plan_elapsed_ms": round(max(0.0, total_ms - _probe_elapsed_ms), 2),
        }
        if (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
            and isinstance(request.get("reset_preview_fingerprint"), str)
        ):
            for recent in data_job_pg.read_recent_jobs(self.config, limit=20):
                if (
                    recent.get("mode") != "INITIALIZE"
                    or recent.get("initialization_mode") != "RESET_ALL_BUSINESS_FACTS"
                    or recent.get("reset_preview_fingerprint")
                    != request["reset_preview_fingerprint"]
                    or recent.get("status")
                    not in {
                        "RUNNING",
                        "FAILED",
                        "INTERRUPTED",
                        "INCOMPLETE",
                        "BLOCKED",
                    }
                ):
                    continue
                if (
                    recent.get("target_session").isoformat()
                    != completed.get("target_session")
                    or recent.get("history_session_count")
                    != completed.get("history_session_count")
                    or recent.get("profile_history_session_count")
                    != completed.get("profile_history_session_count")
                    or recent.get("selected_modules")
                    != completed.get("selected_modules")
                    or recent.get("module_output_session_counts")
                    != [
                        completed["module_output_session_counts"][module]
                        for module in completed["selected_modules"]
                    ]
                ):
                    continue
                saved = data_job_pg.read_job(self.config, job_id=recent["job_id"])
                saved_reset_units = [
                    unit
                    for unit in (saved or {}).get("progress", ())
                    if unit.get("stage_code") == "BUSINESS_RESET"
                ]
                reset_already_cleared = bool(saved_reset_units) and all(
                    unit.get("status") == "CLEARED" for unit in saved_reset_units
                )
                if not (
                    reset_already_cleared
                    or recent.get("status") == "RUNNING"
                    or completed.get("reset_preview_fingerprint")
                    == request["reset_preview_fingerprint"]
                ):
                    continue
                completed["resume_existing_job"] = True
                completed["resume_request_key"] = recent["request_key"]
                completed["resume_job_id"] = str(recent["job_id"])
                completed["reset_preview_fingerprint"] = request[
                    "reset_preview_fingerprint"
                ]
                preview = completed.get("reset_preview")
                if isinstance(preview, dict):
                    preview["reset_preview_fingerprint"] = request[
                        "reset_preview_fingerprint"
                    ]
                    preview["resume_existing_reset"] = True
                    preview["resume_job_id"] = str(recent["job_id"])
                    preview["source_preflight_status"] = "REQUIRED_BEFORE_CONTINUE"
                    preview["source_preflight_message"] = (
                        "上次任务已提交清理事务；本次只会恢复尚未完成的来源/算法单元，不会再次清空业务事实。"
                    )
                    preview["irreversible_warning"] = (
                        "当前为既有任务恢复；不会再次执行全库清理。"
                    )
                source_reader_ready = (
                    completed.get("price_capture_reader_status")
                    == "RESET_PREFLIGHT_REQUIRED"
                    and completed.get("baostock_price_budget_plan", {}).get("status")
                    == "PREFLIGHT_AT_EXECUTION"
                    if request["mode"] == "INITIALIZE"
                    and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
                    else completed.get("price_capture_reader_status") == "AVAILABLE"
                    and completed.get("baostock_price_budget_plan", {}).get("status")
                    == "READY"
                )
                completed["executable"] = (
                    self.execution_authorized and source_reader_ready
                )
                completed["status"] = (
                    "RESET_RESUME_READY"
                    if completed["executable"]
                    else "WAITING_FOR_SOURCE_READER"
                    if self.execution_authorized
                    else "BLOCKED_NOT_AUTHORIZED"
                )
                if completed["executable"]:
                    completed["blocked_reasons"] = [
                        reason
                        for reason in completed.get("blocked_reasons", ())
                        if reason != "DATA_EXECUTION_NOT_AUTHORIZED"
                    ]
                break
        return completed

    def _complete_plan(
        self,
        plan: dict[str, Any],
        request: Mapping[str, Any],
        coverage: Mapping[str, Any],
        sector_pair: Mapping[str, Any],
        forward_path_seed_availability: Mapping[str, bool],
        *,
        plan_reuse: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        _reuse = plan_reuse if isinstance(plan_reuse, Mapping) else {}
        _plan_cutoff_date = date.fromisoformat(plan["research_cutoff"])
        _reuse_same_cutoff = _reuse.get("scope_cutoff") == _plan_cutoff_date
        plan["selected_modules"] = request["selected_modules"]
        plan["source_modules"] = request["source_modules"]
        plan["base_modules"] = request["base_modules"]
        plan["research_modules"] = request["research_modules"]
        plan["initialization_mode"] = request["initialization_mode"]
        plan["daily_mode"] = request["daily_mode"]
        plan["observation_rule_ids"] = request["observation_rule_ids"]
        plan["formal_cohort_rule_ids"] = request["formal_cohort_rule_ids"]
        plan["replace_known_incomplete_observation_successors"] = request[
            "replace_known_incomplete_observation_successors"
        ]
        output_counts = dict(request["module_output_session_counts"])
        for module in request["selected_modules"]:
            if module in output_counts:
                continue
            if module == "BAOSTOCK_PRICES":
                output_counts[module] = max(
                    1, len(plan.get("baostock_price_output_sessions", ()))
                )
            elif module == "TDX_SECTOR_MEMBERS":
                output_counts[module] = 1
            elif module == "D0":
                output_counts[module] = max(
                    1, int(plan.get("d0_output_session_count") or 1)
                )
            elif module == "D1":
                output_counts[module] = max(
                    1, int(plan.get("d1_output_session_count") or 1)
                )
            else:
                output_counts[module] = max(
                    1,
                    int(request.get("output_session_count") or 5),
                )
        plan["module_output_session_counts"] = output_counts
        plan["operation"] = request["operation"]
        if "SECTOR_PULSE" in request["selected_modules"]:
            sector_source_will_generate = (
                "TDX_SECTOR_MEMBERS" in request["source_modules"]
            )
            pulse_days = plan.get("sector_pulse_sessions", ())
            unavailable_days = set(plan.get("sector_pulse_insufficient_sessions", ()))
            for day in pulse_days:
                day_status = (
                    "NOT_COMPUTED"
                    if (
                        sector_pair.get("status") != "AVAILABLE"
                        and not sector_source_will_generate
                    )
                    or day in unavailable_days
                    else "NOT_STARTED"
                )
                _unit(
                    plan["stage_units"],
                    stage="SECTOR_PULSE",
                    target_session=date.fromisoformat(day),
                    business_table="stock.source_sector_cross_period_pulse_facts",
                    status=day_status,
                    error_code=(
                        "SECTOR_RAW_INPUT_UNAVAILABLE"
                        if day in unavailable_days
                        else sector_pair.get("reason_code")
                    )
                    if day_status == "NOT_COMPUTED"
                    else None,
                    error_message=(
                        "行业与GN概念来源快照对不存在；保留未计算。"
                        if (
                            sector_pair.get("status") != "AVAILABLE"
                            and not sector_source_will_generate
                        )
                        else "目标日QFQ不在已存完整paired capture中；保留未计算。"
                    )
                    if day_status == "NOT_COMPUTED"
                    else None,
                )
            plan["planned_unit_count"] = len(plan["stage_units"])
            if (
                sector_pair.get("status") != "AVAILABLE"
                and not sector_source_will_generate
            ):
                plan.setdefault("unplanned_producers", []).append(
                    {
                        "stage_code": "SECTOR_PULSE",
                        "status": "NOT_COMPUTED",
                        "reason_code": sector_pair.get("reason_code"),
                        "message": "行业与GN概念来源快照对不可用。",
                    }
                )
        _cov_wm_by_mod = coverage.get("completed_sessions_by_module")
        if isinstance(_cov_wm_by_mod, Mapping):
            _r03_watermarks = {"completed_sessions_by_module": _cov_wm_by_mod}
        else:
            _r03_watermarks = (
                data_job_pg.read_module_completion_watermarks(
                    self.config, cutoff=_plan_cutoff_date, fast_plan_mode=True
                )
                if any(m in request["selected_modules"] for m in _R03_TABLE_BY_MODULE)
                and request["operation"] == "FILL_MISSING"
                else {}
            )
        _wm_by_mod = _r03_watermarks.get("completed_sessions_by_module", {})
        _fep_forced_by_mod: dict[str, set[str]] = (
            {
                str(k): {str(d) for d in v}
                for k, v in (
                    _reuse.get("fep_upstream_recompute_by_module") or {}
                ).items()
                if isinstance(v, (list, tuple, set))
            }
            if _reuse_same_cutoff
            and isinstance(_reuse.get("fep_upstream_recompute_by_module"), Mapping)
            else {}
        )
        if request["operation"] == "FILL_MISSING":
            _core_planned_run_days = (
                set(plan.get("module_output_sessions", {}).get("CORE_PROFILE", ()))
                - set(_wm_by_mod.get("CORE_PROFILE", ()))
            ) | _fep_forced_by_mod.get("CORE_PROFILE", set())
            _cs_seed_d0_planned_run_days = (
                (
                    set(plan.get("module_output_sessions", {}).get("CROSS_SECTION", ()))
                    - set(_wm_by_mod.get("CROSS_SECTION", ()))
                )
                | (
                    set(plan.get("module_output_sessions", {}).get("D0", ()))
                    - set(_wm_by_mod.get("D0", ()))
                )
                | _fep_forced_by_mod.get("CROSS_SECTION", set())
                | _fep_forced_by_mod.get("SEED", set())
                | _fep_forced_by_mod.get("D0", set())
            )
        else:
            _core_planned_run_days = set(
                plan.get("module_output_sessions", {}).get("CORE_PROFILE", ())
            )
            _cs_seed_d0_planned_run_days = set(
                plan.get("module_output_sessions", {}).get("CROSS_SECTION", ())
            ) | set(plan.get("module_output_sessions", {}).get("D0", ()))
        _r03_official_sessions: list[date] = []
        _r03_official_idx: dict[date, int] = {}
        _r03_stale_dq5_days: set[str] = set()
        _r03_stale_bd1_days: set[str] = set()
        if any(m in request["selected_modules"] for m in _R03_TABLE_BY_MODULE):
            try:
                _c_id, _c_rev, _off_sess = _load_official_sessions(
                    date.fromisoformat(plan["research_cutoff"])
                )
                _r03_official_sessions = [
                    d
                    for d in _off_sess
                    if d <= date.fromisoformat(plan["research_cutoff"])
                ]
                _r03_official_idx = {d: i for i, d in enumerate(_r03_official_sessions)}
            except Exception:
                _r03_official_sessions = []
                _r03_official_idx = {}
            _r03_native_done_set = set(_wm_by_mod.get("R03_SECTOR_NATIVE", ()))
            _r03_native_days_dates = [
                date.fromisoformat(d)
                for d in plan.get("module_output_sessions", {}).get(
                    "R03_SECTOR_NATIVE", ()
                )
                if d in _r03_native_done_set
            ]
            if _r03_native_days_dates and request["operation"] == "FILL_MISSING":
                _reused_r03_days = set(_reuse.get("r03_checked_days") or ())
                if _reuse_same_cutoff and set(_r03_native_days_dates).issubset(
                    _reused_r03_days
                ):
                    _r03_stale_dq5_days = set(_reuse.get("r03_stale_dq5_days") or ())
                    _r03_stale_bd1_days = set(_reuse.get("r03_stale_bd1_days") or ())
                else:
                    _r03_stale_dq5_days, _r03_stale_bd1_days = (
                        _r03_stale_missing_metric_days(
                            self.config,
                            check_days=_r03_native_days_dates,
                            official_sessions=_r03_official_sessions,
                            official_idx=_r03_official_idx,
                        )
                    )
        _core_completed_watermarks = set(
            _r03_watermarks.get("completed_sessions_by_module", {}).get(
                "CORE_PROFILE", ()
            )
        )
        _r03_native_triggered_days: set[str] = set()
        _r03_rotation_triggered = False
        for r03_mod, r03_table in _R03_TABLE_BY_MODULE.items():
            if r03_mod in request["selected_modules"]:
                sector_source_will_generate = (
                    "TDX_SECTOR_MEMBERS" in request["source_modules"]
                )
                r03_completed_sessions = set(
                    _r03_watermarks.get("completed_sessions_by_module", {}).get(
                        r03_mod, ()
                    )
                )
                for day in sorted(
                    plan.get("module_output_sessions", {}).get(r03_mod, ())
                ):
                    day_d = date.fromisoformat(day)
                    d_pos = _r03_official_idx.get(day_d, -1)
                    t1_iso = (
                        _r03_official_sessions[d_pos - 1].isoformat()
                        if d_pos >= 1
                        else None
                    )
                    t3_iso = (
                        _r03_official_sessions[d_pos - 3].isoformat()
                        if d_pos >= 3
                        else None
                    )
                    dep_changed = False
                    if r03_mod == "R03_SECTOR_NATIVE":
                        if any(
                            ep is not None and ep in _core_planned_run_days
                            for ep in (day, t1_iso, t3_iso)
                        ):
                            dep_changed = True
                        elif day in _cs_seed_d0_planned_run_days:
                            dep_changed = True
                        elif (
                            t3_iso is not None
                            and t3_iso in _core_completed_watermarks
                            and day in _r03_stale_dq5_days
                        ):
                            dep_changed = True
                        elif (
                            t1_iso is not None
                            and t1_iso in _core_completed_watermarks
                            and day in _r03_stale_bd1_days
                        ):
                            dep_changed = True
                    elif r03_mod in {"R03_SECTOR_OVERLAP", "R03_SECTOR_LOO"}:
                        if (
                            day in _r03_native_triggered_days
                            or day in _core_planned_run_days
                            or day in _cs_seed_d0_planned_run_days
                        ):
                            dep_changed = True
                    elif r03_mod == "R03_SECTOR_ROTATION":
                        if (
                            _r03_rotation_triggered
                            or day in _r03_native_triggered_days
                            or (
                                t1_iso is not None
                                and t1_iso in _cs_seed_d0_planned_run_days
                            )
                            or day in _cs_seed_d0_planned_run_days
                        ):
                            dep_changed = True
                    if (
                        sector_pair.get("status") != "AVAILABLE"
                        and not sector_source_will_generate
                    ) or day in set(plan.get("raw_input_unavailable_sessions", ())):
                        day_status = "NOT_COMPUTED"
                    elif (
                        request["operation"] == "FILL_MISSING"
                        and not sector_source_will_generate
                        and day in r03_completed_sessions
                        and not dep_changed
                    ):
                        day_status = "NO_CHANGE"
                    else:
                        day_status = "NOT_STARTED"
                        if r03_mod == "R03_SECTOR_NATIVE":
                            _r03_native_triggered_days.add(day)
                        elif r03_mod == "R03_SECTOR_ROTATION":
                            _r03_rotation_triggered = True
                    _unit(
                        plan["stage_units"],
                        stage=r03_mod,
                        target_session=day_d,
                        business_table=r03_table,
                        status=day_status,
                        error_code=sector_pair.get("reason_code")
                        if day_status == "NOT_COMPUTED"
                        else None,
                        error_message="行业与GN概念来源快照对不可用；保留未计算。"
                        if day_status == "NOT_COMPUTED"
                        else None,
                    )
                plan["planned_unit_count"] = len(plan["stage_units"])
        if "SECTOR_FOLLOWUP" in request["selected_modules"]:
            due_by_session = plan.get("sector_followup_due_targets", {})
            insufficient = set(plan.get("sector_followup_insufficient_sessions", ()))
            for day in plan.get("sector_followup_sessions", ()):
                due = due_by_session.get(day, {})
                status = (
                    "NOT_COMPUTED"
                    if day in insufficient
                    else "NOT_STARTED"
                    if due
                    else "NOT_DUE"
                )
                for table in _STAGE_TABLES["SECTOR_FOLLOWUP"]:
                    _unit(
                        plan["stage_units"],
                        stage="SECTOR_FOLLOWUP",
                        target_session=date.fromisoformat(day),
                        business_table=table,
                        status=status,
                        error_code=(
                            "FOLLOWUP_RAW_INPUT_UNAVAILABLE"
                            if day in insufficient
                            else None
                            if due
                            else "FOLLOWUP_NOT_DUE"
                        ),
                        error_message=None
                        if due and day not in insufficient
                        else "后继会话没有绑定到同一完整paired capture；保留未计算。"
                        if day in insufficient
                        else "研究截止内尚无到期后继会话；不读取截止后的行情。",
                    )
        if "FORWARD_PATH" in request["selected_modules"]:
            official_through_cutoff = _load_calendar(
                date.fromisoformat(plan["research_cutoff"])
            )[3]
            cutoff_date = date.fromisoformat(plan["research_cutoff"])
            eligible_cutoff = tuple(
                s for s in official_through_cutoff if s <= cutoff_date
            )
            fp_completed_sessions = set(
                coverage.get("module_completed_sessions", {}).get("FORWARD_PATH", ())
            )
            reused_fp_complete = (
                _reuse.get("fp_complete_by_day") if _reuse_same_cutoff else None
            )
            fp_day_infos: list[
                tuple[str, date, list[int], str, str | None, str | None]
            ] = []
            fp_batch_need: dict[date, tuple[int, ...]] = {}
            for day_text in plan.get("module_output_sessions", {}).get(
                "FORWARD_PATH", ()
            ):
                day_date = date.fromisoformat(day_text)
                idx = (
                    eligible_cutoff.index(day_date)
                    if day_date in eligible_cutoff
                    else -1
                )
                due_horizons = [
                    h
                    for h in (1, 3, 5, 10, 20)
                    if idx >= 0 and idx + h < len(eligible_cutoff)
                ]
                t1_session = (
                    eligible_cutoff[idx + 1]
                    if idx >= 0 and idx + 1 < len(eligible_cutoff)
                    else None
                )
                status, error_code, error_message = _forward_path_dependency_status(
                    due_horizons,
                    t1_seed_available=(
                        t1_session is not None
                        and forward_path_seed_availability.get(t1_session.isoformat())
                        is True
                    ),
                )
                if (
                    status == "NOT_STARTED"
                    and request["operation"] == "FILL_MISSING"
                    and day_text in fp_completed_sessions
                ):
                    if not isinstance(reused_fp_complete, Mapping) or (
                        day_date not in reused_fp_complete
                    ):
                        fp_batch_need[day_date] = tuple(due_horizons)
                fp_day_infos.append(
                    (
                        day_text,
                        day_date,
                        due_horizons,
                        status,
                        error_code,
                        error_message,
                    )
                )
            fp_batch_res: dict[date, bool] = {}
            if fp_batch_need:
                fp_batch_res = data_job_pg.read_forward_path_due_complete_batch(
                    self.config,
                    due_horizons_by_session=fp_batch_need,
                    research_cutoff=cutoff_date,
                )
            for (
                day_text,
                day_date,
                due_horizons,
                status,
                error_code,
                error_message,
            ) in fp_day_infos:
                if (
                    status == "NOT_STARTED"
                    and request["operation"] == "FILL_MISSING"
                    and day_text in fp_completed_sessions
                    and day_text not in _fep_forced_by_mod.get("FORWARD_PATH", set())
                ):
                    is_fp_done = (
                        bool(reused_fp_complete[day_date])
                        if isinstance(reused_fp_complete, Mapping)
                        and day_date in reused_fp_complete
                        else bool(fp_batch_res.get(day_date, False))
                    )
                    if is_fp_done:
                        status = "NO_CHANGE"
                _unit(
                    plan["stage_units"],
                    stage="FORWARD_PATH",
                    target_session=day_date,
                    business_table="stock.source_forward_path_facts",
                    status=status,
                    error_code=error_code,
                    error_message=error_message,
                )
        if "COHORT_STATS" in request["selected_modules"]:
            cs_completed_sessions = set(
                coverage.get("module_completed_sessions", {}).get("COHORT_STATS", ())
            )
            fp_pending_sessions = {
                u["target_session"].isoformat()
                for u in plan["stage_units"]
                if u.get("stage_code") == "FORWARD_PATH"
                and u.get("status") == "NOT_STARTED"
                and isinstance(u.get("target_session"), date)
            }
            for day_text in plan.get("module_output_sessions", {}).get(
                "COHORT_STATS", ()
            ):
                day_date = date.fromisoformat(day_text)
                cs_status = (
                    "NO_CHANGE"
                    if request["operation"] == "FILL_MISSING"
                    and day_text in cs_completed_sessions
                    and not fp_pending_sessions
                    and day_text not in _fep_forced_by_mod.get("COHORT_STATS", set())
                    and (
                        _reuse_same_cutoff
                        or data_job_pg.read_cohort_stats_complete(
                            self.config,
                            target_session=day_date,
                            research_cutoff=_plan_cutoff_date,
                        )
                    )
                    else "NOT_STARTED"
                )
                _unit(
                    plan["stage_units"],
                    stage="COHORT_STATS",
                    target_session=day_date,
                    business_table="stock.source_cohort_group_stats",
                    status=cs_status,
                )
        d2_planned_run_sessions: set[str] = set()
        if "D2_LIFECYCLE" in request["selected_modules"]:
            d2_wm = _r03_watermarks
            if not d2_wm and request["operation"] == "FILL_MISSING":
                d2_wm = data_job_pg.read_module_completion_watermarks(
                    self.config, cutoff=date.fromisoformat(plan["research_cutoff"])
                )
            d2_completed_sessions = set(
                coverage.get("module_completed_sessions", {}).get("D2_LIFECYCLE", ())
            ) | set(
                d2_wm.get("completed_sessions_by_module", {}).get("D2_LIFECYCLE", ())
            )
            d2_upstream_planned_days = (
                _core_planned_run_days
                | _cs_seed_d0_planned_run_days
                | _r03_native_triggered_days
            )
            prior_d2_needs_run = False
            for day_text in sorted(
                plan.get("module_output_sessions", {}).get("D2_LIFECYCLE", ())
            ):
                if (
                    request["operation"] == "FILL_MISSING"
                    and day_text in d2_completed_sessions
                    and not prior_d2_needs_run
                    and day_text not in d2_upstream_planned_days
                ):
                    day_status = "NO_CHANGE"
                else:
                    day_status = "NOT_STARTED"
                    prior_d2_needs_run = True
                    d2_planned_run_sessions.add(day_text)
                for d2_tbl in (
                    "stock.d2_episode_day_states",
                    "stock.d2_primary_episode_day_facts",
                    "stock.stock_risk_day_facts",
                    "stock.stock_priority_day_facts",
                    "stock.stock_radar_day_events",
                    "stock.stock_near_miss_day_facts",
                    "stock.d0_parent_scenario_detail_facts",
                ):
                    _unit(
                        plan["stage_units"],
                        stage="D2_LIFECYCLE",
                        target_session=date.fromisoformat(day_text),
                        business_table=d2_tbl,
                        status=day_status,
                    )
        r03_native_planned_run_sessions: set[str] = {
            u["target_session"].isoformat()
            for u in plan["stage_units"]
            if u.get("stage_code") == "R03_SECTOR_NATIVE"
            and u.get("status") == "NOT_STARTED"
            and isinstance(u.get("target_session"), date)
        }
        r03_rotation_planned_run_sessions: set[str] = {
            u["target_session"].isoformat()
            for u in plan["stage_units"]
            if u.get("stage_code") == "R03_SECTOR_ROTATION"
            and u.get("status") == "NOT_STARTED"
            and isinstance(u.get("target_session"), date)
        }
        r05_maturity_scope: dict[str, Any] = {}
        r05_calendar_revision: str | None = None
        if request["operation"] == "FILL_MISSING" and {
            "FORMAL_BENCHMARK_M5",
            "FORMAL_STRUCTURE_EVENTS",
        } & set(request["selected_modules"]):
            try:
                cutoff_d = date.fromisoformat(plan["research_cutoff"])
                _calendar_id, _single_year_rev, official_sessions = (
                    _load_official_sessions(cutoff_d)
                )
                _, _, r05_calendar_revision, _ = _load_calendar(cutoff_d)
                requested_t0 = tuple(
                    date.fromisoformat(value)
                    for module in (
                        "FORMAL_BENCHMARK_M5",
                        "FORMAL_STRUCTURE_EVENTS",
                    )
                    if module in request["selected_modules"]
                    for value in plan.get("module_output_sessions", {}).get(module, ())
                )
                reused_r05 = (
                    _reuse.get("r05_maturity_scope")
                    if _reuse_same_cutoff
                    and isinstance(_reuse.get("r05_maturity_scope"), Mapping)
                    and _reuse["r05_maturity_scope"].get("status") == "AVAILABLE"
                    else None
                )
                if reused_r05 is not None and all(
                    d.isoformat() in reused_r05.get("by_session", {})
                    for d in requested_t0
                ):
                    r05_maturity_scope = dict(reused_r05)
                else:
                    r05_maturity_scope = data_job_pg.read_formal_maturation_work_scope(
                        self.config,
                        cutoff=cutoff_d,
                        official_sessions=tuple(
                            session
                            for session in official_sessions
                            if session <= cutoff_d
                        ),
                        target_sessions=tuple(sorted(set(requested_t0))),
                        lightweight_plan=True,
                        calendar_revision=r05_calendar_revision,
                    )
                if r05_maturity_scope.get("status") == "AVAILABLE":
                    work_by_module = {
                        "FORMAL_BENCHMARK_M5": set(
                            r05_maturity_scope.get(
                                "formal_benchmark_m5_work_sessions", ()
                            )
                        ),
                        "FORMAL_STRUCTURE_EVENTS": set(
                            r05_maturity_scope.get(
                                "formal_structure_events_work_sessions", ()
                            )
                        ),
                    }
                    for module, work_days in work_by_module.items():
                        if module not in request["selected_modules"]:
                            continue
                        planned = set(
                            plan.get("module_output_sessions", {}).get(module, ())
                        )
                        planned.update(day.isoformat() for day in work_days)
                        plan.setdefault("module_output_sessions", {})[module] = sorted(
                            planned
                        )
                else:
                    r05_maturity_scope = {
                        "status": "NOT_COMPUTED",
                        "reason_code": "FORMAL_MATURITY_SCOPE_UNAVAILABLE",
                    }
            except Exception as error:  # noqa: BLE001 - preserve per-module blocker.
                r05_maturity_scope = {
                    "status": "NOT_COMPUTED",
                    "reason_code": str(
                        getattr(error, "code", "FORMAL_MATURITY_SCOPE_UNAVAILABLE")
                    ),
                }
        plan["formal_maturation_scope"] = r05_maturity_scope

        from stock_a.storage.postgres.formal_cohort import FORMAL_SECTOR_RULES

        cohort_planned_run_sessions: set[str] = set()
        _d2_cohort_rules = {
            "STOCK_WARM",
            "STOCK_CONFIRMED",
            "STOCK_D0_STRONG_PULLBACK",
            "STOCK_D0_TREND_CONTINUE",
        }
        _seed_d0_cohort_rules = {
            "STOCK_SEED",
            "STOCK_D0_LAUNCH_CONFIRM",
            "STOCK_D0_RECOVERY_TURN",
        }
        _r03_native_cohort_rules = set(FORMAL_SECTOR_RULES[:3])
        _r03_rotation_cohort_rules = set(FORMAL_SECTOR_RULES[3:])
        for r05_mod, r05_tables in (
            ("FORMAL_FOCUS", ("stock.formal_focus_episode_day_facts",)),
            (
                "FORMAL_COHORT",
                (
                    "stock.formal_cohort_evaluations",
                    "stock.formal_cohort_event_subrows",
                    "stock.formal_research_observations",
                ),
            ),
            (
                "FORMAL_BENCHMARK_M5",
                (
                    "stock.formal_forward_benchmark_members",
                    "stock.formal_forward_target_outcomes",
                    "stock.formal_forward_benchmarks",
                    "stock.formal_m5_matched_controls",
                    "stock.formal_m5_control_outcomes",
                ),
            ),
            ("FORMAL_STRUCTURE_EVENTS", ("stock.formal_structure_first_events",)),
        ):
            if r05_mod not in request["selected_modules"]:
                continue
            if r05_mod == "FORMAL_COHORT":
                from stock_a.storage.postgres.formal_cohort import (
                    read_formal_cohort_rule_completion_statuses,
                )

                cohort_completed_wm = set(_wm_by_mod.get("FORMAL_COHORT", ()))
                cohort_rule_needs_run: set[str] = set()
                for day_text in sorted(
                    plan.get("module_output_sessions", {}).get(r05_mod, ())
                ):
                    day = date.fromisoformat(day_text)
                    fast_all_rules_done = (
                        request["operation"] == "FILL_MISSING"
                        and day_text in cohort_completed_wm
                    )
                    rule_statuses = (
                        {
                            r_id: ("AVAILABLE", None)
                            for r_id in request["formal_cohort_rule_ids"]
                        }
                        if fast_all_rules_done
                        else (
                            read_formal_cohort_rule_completion_statuses(
                                self.config,
                                target_session=day,
                                rule_ids=request["formal_cohort_rule_ids"],
                                time_lane="H",
                            )
                            if request["operation"] == "FILL_MISSING"
                            else {}
                        )
                    )
                    for rule_id in request["formal_cohort_rule_ids"]:
                        upstream_changed = (
                            rule_id in cohort_rule_needs_run
                            or (
                                day_text in d2_planned_run_sessions
                                and rule_id in _d2_cohort_rules
                            )
                            or (
                                day_text in _cs_seed_d0_planned_run_days
                                and rule_id in _seed_d0_cohort_rules
                            )
                            or (
                                day_text in r03_native_planned_run_sessions
                                and rule_id in _r03_native_cohort_rules
                            )
                            or (
                                day_text in r03_rotation_planned_run_sessions
                                and rule_id in _r03_rotation_cohort_rules
                            )
                        )
                        rule_status = (
                            "NO_CHANGE"
                            if request["operation"] == "FILL_MISSING"
                            and not upstream_changed
                            and rule_statuses.get(rule_id, (None, None))[0]
                            == "AVAILABLE"
                            else "NOT_STARTED"
                        )
                        if rule_status == "NOT_STARTED":
                            cohort_rule_needs_run.add(rule_id)
                            cohort_planned_run_sessions.add(day_text)
                        _append_formal_cohort_rule_units(
                            plan["stage_units"],
                            target_session=day,
                            rule_id=rule_id,
                            tables=r05_tables,
                            status=rule_status,
                        )
                continue
            maturity_scope_available = (
                r05_mod not in {"FORMAL_BENCHMARK_M5", "FORMAL_STRUCTURE_EVENTS"}
                or request["operation"] != "FILL_MISSING"
                or r05_maturity_scope.get("status") == "AVAILABLE"
            )
            planned_mod_sessions = set(
                plan.get("module_output_sessions", {}).get(r05_mod, ())
            )
            r05_completed = set()
            if r05_mod == "FORMAL_BENCHMARK_M5":
                # 普通计划阶段直接复用增量成熟范围判据，不再逐日调用 read_formal_benchmarks_and_m5 拉取全明细行。
                bm_invalidated_days = (
                    d2_planned_run_sessions | cohort_planned_run_sessions
                )
                for candidate_day, state in r05_maturity_scope.get(
                    "by_session", {}
                ).items():
                    if (
                        candidate_day not in planned_mod_sessions
                        or candidate_day in bm_invalidated_days
                        or state.get("formal_benchmark_m5_complete") is not True
                    ):
                        continue
                    r05_completed.add(candidate_day)
            elif r05_mod == "FORMAL_STRUCTURE_EVENTS":
                # 普通计划阶段直接复用增量成熟范围判据，不再逐日调用 read_formal_structure_complete_rows 拉取全明细行。
                se_direct_invalidated = (
                    d2_planned_run_sessions | cohort_planned_run_sessions
                )
                min_d2_run_day = (
                    min(d2_planned_run_sessions) if d2_planned_run_sessions else None
                )
                if r05_calendar_revision is not None:
                    for candidate_day, state in r05_maturity_scope.get(
                        "by_session", {}
                    ).items():
                        due_horizons = tuple(state.get("due_horizons") or ())
                        if (
                            candidate_day not in planned_mod_sessions
                            or candidate_day in se_direct_invalidated
                            or (
                                min_d2_run_day is not None
                                and candidate_day <= min_d2_run_day
                            )
                            or state.get("formal_structure_events_complete") is not True
                            or not due_horizons
                        ):
                            continue
                        r05_completed.add(candidate_day)
            elif r05_mod == "FORMAL_FOCUS" and request["operation"] == "FILL_MISSING":
                focus_completed_wm = set(_wm_by_mod.get("FORMAL_FOCUS", ()))
                prior_focus_needs_run = False
                for candidate_day in sorted(
                    plan.get("module_output_sessions", {}).get(r05_mod, ())
                ):
                    if (
                        prior_focus_needs_run
                        or candidate_day in d2_planned_run_sessions
                    ):
                        prior_focus_needs_run = True
                        continue
                    if candidate_day in focus_completed_wm:
                        r05_completed.add(candidate_day)
                    else:
                        prior_focus_needs_run = True
            for day_text in plan.get("module_output_sessions", {}).get(r05_mod, ()):
                maturity_day = r05_maturity_scope.get("by_session", {}).get(
                    day_text, {}
                )
                day_status = (
                    "NOT_COMPUTED"
                    if not maturity_scope_available
                    else "NOT_DUE"
                    if request["operation"] == "FILL_MISSING"
                    and r05_mod == "FORMAL_STRUCTURE_EVENTS"
                    and not maturity_day.get("due_horizons")
                    else "NO_CHANGE"
                    if request["operation"] == "FILL_MISSING"
                    and day_text in r05_completed
                    else "NOT_STARTED"
                )
                for r05_tbl in r05_tables:
                    _unit(
                        plan["stage_units"],
                        stage=r05_mod,
                        target_session=date.fromisoformat(day_text),
                        business_table=r05_tbl,
                        status=day_status,
                        error_code=(
                            r05_maturity_scope.get("reason_code")
                            or "FORMAL_MATURITY_SCOPE_UNAVAILABLE"
                        )
                        if day_status == "NOT_COMPUTED"
                        else "FORMAL_STRUCTURE_EVENTS_NOT_DUE"
                        if day_status == "NOT_DUE"
                        else None,
                        error_message=(
                            "正式R05上游成熟度范围无法独立核验；保留未计算。"
                            if day_status == "NOT_COMPUTED"
                            else "截止日内没有到期的官方结构观察期限。"
                            if day_status == "NOT_DUE"
                            else None
                        ),
                    )
        if (
            request["operation"] == "FILL_MISSING"
            and "BAOSTOCK_MARKET_INDICES" in request["source_modules"]
        ):
            idx_units = [
                u
                for u in plan["stage_units"]
                if u.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
                and u.get("status") == "NOT_STARTED"
            ]
            if idx_units:
                idx_sessions = _resolve_authorized_source_window(
                    plan, module_code="BAOSTOCK_MARKET_INDICES"
                )
                reused_idx_checked = set(_reuse.get("index_checked_sessions") or ())
                if (
                    idx_sessions
                    and _reuse_same_cutoff
                    and set(idx_sessions).issubset(reused_idx_checked)
                ):
                    idx_missing_set = set(_reuse.get("missing_index_days") or ())
                    idx_complete = not any(
                        d.isoformat() in idx_missing_set for d in idx_sessions
                    )
                else:
                    idx_complete = bool(
                        idx_sessions
                        and _check_baostock_market_indices_complete(
                            self.config, sessions=idx_sessions
                        )
                    )
                if idx_complete:
                    for u in idx_units:
                        u["status"] = "NO_CHANGE"
        if (
            request["operation"] == "FILL_MISSING"
            and "BAOSTOCK_UNIVERSE" in request["source_modules"]
        ):
            univ_units = [
                u
                for u in plan["stage_units"]
                if u.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
                and u.get("status") == "NOT_STARTED"
            ]
            if univ_units:
                dir_sessions = _resolve_authorized_source_window(
                    plan, module_code="BAOSTOCK_UNIVERSE"
                )
                check_dir_sessions = dir_sessions or (
                    date.fromisoformat(plan["target_session"]),
                )
                reused_univ_checked = set(_reuse.get("univ_checked_sessions") or ())
                if (
                    _reuse_same_cutoff
                    and isinstance(_reuse.get("univ_check"), Mapping)
                    and set(check_dir_sessions).issubset(reused_univ_checked)
                ):
                    univ_status = dict(_reuse["univ_check"])
                else:
                    univ_status = _check_baostock_universe_complete(
                        self.config,
                        sessions=check_dir_sessions,
                        cutoff=_plan_cutoff_date,
                    )
                dir_complete_by_day = univ_status.get("directory_complete_by_day", {})
                for u in univ_units:
                    tbl = u.get("business_table")
                    u_sess = u.get("target_session")
                    u_iso = (
                        u_sess.isoformat()
                        if isinstance(u_sess, date)
                        else str(u_sess or "")
                    )
                    if (
                        tbl == "stock.source_baostock_stock_basic"
                        and univ_status["basic_complete"]
                        and univ_status.get("display_names_complete", True)
                    ) or (
                        tbl == "stock.source_baostock_session_directory"
                        and (
                            univ_status["directory_complete"]
                            or dir_complete_by_day.get(u_iso) is True
                        )
                    ):
                        u["status"] = "NO_CHANGE"
        if (
            request["operation"] == "FILL_MISSING"
            and "TDX_SECTOR_MEMBERS" in request["source_modules"]
        ):
            tdx_units = [
                u
                for u in plan["stage_units"]
                if u.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
                and u.get("status") == "NOT_STARTED"
            ]
            tdx_target_d = date.fromisoformat(plan["target_session"])
            if (
                _reuse_same_cutoff
                and _reuse.get("tdx_target") == tdx_target_d
                and "tdx_needed" in _reuse
            ):
                tdx_complete = not bool(_reuse.get("tdx_needed"))
            else:
                tdx_complete = bool(
                    tdx_units
                    and _check_tdx_sector_members_complete(
                        self.config,
                        target_session=tdx_target_d,
                        cutoff=_plan_cutoff_date,
                        sector_pair=sector_pair,
                        preloaded_watermarks=coverage,
                    )
                )
            if tdx_units and tdx_complete:
                for u in tdx_units:
                    u["status"] = "NO_CHANGE"
        if (
            request["operation"] == "FILL_MISSING"
            and "BAOSTOCK_PRICES" in request["source_modules"]
        ):
            price_units = [
                u
                for u in plan["stage_units"]
                if u.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
                and u.get("status") == "NOT_STARTED"
            ]
            if price_units:
                price_days_needed = tuple(
                    date.fromisoformat(d) if isinstance(d, str) else d
                    for d in (
                        plan.get("baostock_price_output_sessions")
                        if plan.get("baostock_price_output_sessions") is not None
                        else plan.get("raw_history_sessions", ())
                    )
                )
                if price_days_needed:
                    reused_px_checked = set(_reuse.get("px_checked_sessions") or ())
                    if (
                        _reuse_same_cutoff
                        and isinstance(_reuse.get("px_window_check"), Mapping)
                        and set(price_days_needed).issubset(reused_px_checked)
                    ):
                        px_check = dict(_reuse["px_window_check"])
                    else:
                        px_check = _check_baostock_prices_window_complete(
                            self.config,
                            sessions=price_days_needed,
                            cutoff=_plan_cutoff_date,
                            preloaded_price_versions=coverage.get(
                                "price_coordinate_versions"
                            ),
                        )
                    by_day = px_check.get("session_complete_by_day", {})
                    scope_summary = plan.get("daily_scope_summary")
                    pending_exdiv_set = {
                        str(d)
                        for d in (
                            scope_summary.get("pending_exdiv_sessions")
                            if isinstance(scope_summary, Mapping)
                            else ()
                        )
                        or ()
                    }
                    if not pending_exdiv_set and px_check["complete"]:
                        from stock_a.application.data_jobs_exdiv import (
                            detect_pending_exdiv_sessions_for_scope,
                        )

                        p_days, _ = detect_pending_exdiv_sessions_for_scope(
                            self.config, sessions=price_days_needed
                        )
                        pending_exdiv_set = set(p_days)
                    if pending_exdiv_set and px_check["complete"]:
                        plan["_pending_exdiv_rebase_only"] = True
                    for u in price_units:
                        u_sess = u.get("target_session")
                        u_iso = (
                            u_sess.isoformat()
                            if isinstance(u_sess, date)
                            else str(u_sess or "")
                        )
                        if u_iso in pending_exdiv_set:
                            continue
                        if px_check["complete"] or by_day.get(u_iso) is True:
                            u["status"] = "NO_CHANGE"
        if request["operation"] == "FILL_MISSING" and not bool(
            request.get("replace_known_incomplete_observation_successors")
        ):
            prices_pending = any(
                u.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
                and u.get("status") == "NOT_STARTED"
                for u in plan["stage_units"]
            )
            tdx_pending = any(
                u.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
                and u.get("status") == "NOT_STARTED"
                for u in plan["stage_units"]
            )
            if not prices_pending:
                completed_by_mod = coverage.get("module_completed_sessions", {})
                watermarks = (
                    _cov_wm_by_mod
                    if isinstance(_cov_wm_by_mod, Mapping)
                    else data_job_pg.read_module_completion_watermarks(
                        self.config,
                        cutoff=_plan_cutoff_date,
                        fast_plan_mode=True,
                    ).get("completed_sessions_by_module", {})
                )
                _scope_summary_cp = plan.get("daily_scope_summary")
                _auto_sched_by_mod = (
                    _scope_summary_cp.get("module_sessions")
                    if isinstance(_scope_summary_cp, Mapping)
                    else None
                ) or {}
                for u in plan["stage_units"]:
                    if u.get("status") != "NOT_STARTED":
                        continue
                    stage = str(u.get("stage_code") or "")
                    day_iso = (
                        u["target_session"].isoformat()
                        if isinstance(u.get("target_session"), date)
                        else str(u.get("target_session") or "")
                    )
                    tbl = str(u.get("business_table") or "")
                    mod_key: str | None = None
                    if stage in {"CORE_PROFILE", "CROSS_SECTION"}:
                        mod_key = stage
                    elif stage == "STATIC_RESEARCH":
                        mod_key = (
                            "SEED"
                            if tbl == "stock.source_pool_seed_day_facts"
                            else "D0"
                        )
                    elif stage == "D0_D1":
                        mod_key = (
                            "D1"
                            if tbl
                            in {
                                "stock.source_d1_structure_day_facts",
                                "stock.source_d1_material_anchor_day_facts",
                                "stock.source_d1_anchor_day_observations",
                            }
                            else "D0"
                        )
                    elif stage in {"FOCUS_FORMAL", "FOCUS_RESEARCH_CONTEXT"}:
                        mod_key = stage
                    if (
                        mod_key is not None
                        and day_iso not in _fep_forced_by_mod.get(mod_key, set())
                        and day_iso not in (_auto_sched_by_mod.get(mod_key) or ())
                        and (
                            day_iso in set(completed_by_mod.get(mod_key, ()))
                            or day_iso in set(watermarks.get(mod_key, ()))
                        )
                    ):
                        u["status"] = "NO_CHANGE"
        if "FEP_BASELINE" in request["selected_modules"]:
            fep_days = plan.get("module_output_sessions", {}).get("FEP_BASELINE", ())
            if fep_days:
                fep_target_dates = tuple(date.fromisoformat(d) for d in fep_days)
                fep_status = "NOT_STARTED"
                if request["operation"] == "FILL_MISSING":
                    # C1: 计划阶段严禁调用 prepare_fep_baseline 重算完整统计，
                    # 统一复用轻量只读完整性核验 inspect_fep_baseline_scope_completeness。
                    from stock_a.storage.postgres.fep_baseline import (
                        inspect_fep_baseline_scope_completeness,
                    )

                    fep_rules = (
                        "LAUNCH_CONFIRM",
                        "RECOVERY_TURN",
                        "s1",
                        "s2",
                        "seed",
                    )
                    fep_horizons = (1, 3, 5)
                    try:
                        if (
                            _reuse_same_cutoff
                            and isinstance(_reuse.get("fep_scope_check"), Mapping)
                            and tuple(sorted(set(fep_target_dates)))
                            == tuple(
                                sorted(set(_reuse.get("fep_checked_sessions") or ()))
                            )
                        ):
                            scope_check = dict(_reuse["fep_scope_check"])
                        else:
                            scope_check = inspect_fep_baseline_scope_completeness(
                                self.config,
                                research_cutoff=_plan_cutoff_date,
                                target_sessions=fep_target_dates,
                                rule_ids=fep_rules,
                                horizons=fep_horizons,
                                lightweight=True,
                            )
                        if scope_check.get("is_complete") and not any(
                            u.get("status") == "NOT_STARTED"
                            and u.get("stage_code")
                            in {
                                "CORE_PROFILE",
                                "CROSS_SECTION",
                                "STATIC_RESEARCH",
                                "D0_D1",
                                "FOCUS_RESEARCH_CONTEXT",
                                "FORWARD_PATH",
                                "MARKET_BREADTH",
                            }
                            for u in plan["stage_units"]
                        ):
                            fep_status = "NO_CHANGE"
                    except Exception:  # noqa: BLE001 - 上游未就绪或冲突时交由执行阶段按真实依赖处理。
                        fep_status = "NOT_STARTED"
                _unit(
                    plan["stage_units"],
                    stage="FEP_BASELINE",
                    target_session=date.fromisoformat(fep_days[-1]),
                    business_table="stock.source_fep_baseline_facts",
                    status=fep_status,
                )
        if "OBSERVATION_SEGMENTS" in request["selected_modules"]:
            seg_days = plan.get("module_output_sessions", {}).get(
                "OBSERVATION_SEGMENTS", ()
            )
            for day_text in seg_days:
                _unit(
                    plan["stage_units"],
                    stage="OBSERVATION_SEGMENTS",
                    target_session=date.fromisoformat(day_text),
                    business_table="stock.source_research_observation_segment_days",
                    status="NOT_STARTED",
                )
        if "RPS_PULSE_GROUPS" in request["selected_modules"]:
            from stock_a.storage.postgres.source_rps_pulse_groups import (
                inspect_rps_pulse_groups_day_completeness,
            )

            rps_days = plan.get("module_output_sessions", {}).get(
                "RPS_PULSE_GROUPS", ()
            )
            rps_cutoff = date.fromisoformat(plan["research_cutoff"])
            _, _, _, rps_official = _load_calendar(rps_cutoff)
            rps_pos = {d: i for i, d in enumerate(rps_official)}
            upstream_pending_days: set[date] = {
                u["target_session"]
                for u in plan.get("stage_units", ())
                if u.get("status") == "NOT_STARTED"
                and u.get("stage_code")
                in {
                    "CORE_PROFILE",
                    "CROSS_SECTION",
                    "STATIC_RESEARCH",
                    "D0_D1",
                    "D0",
                    "D1",
                    "FOCUS_FORMAL",
                    "FOCUS_RESEARCH_CONTEXT",
                    "SECTOR_PULSE",
                    "SECTOR_TRANSITION",
                    "SOURCE_BAOSTOCK_PRICES",
                    "SOURCE_SECTOR_MEMBERS",
                }
                and isinstance(u.get("target_session"), date)
            }
            ep_caps_plan = plan.get("endpoint_capture_ids_by_session") or {}
            rps_completed_wm = set(_wm_by_mod.get("RPS_PULSE_GROUPS", ()))
            for day_text in rps_days:
                day_obj = date.fromisoformat(day_text)
                prev_obj = (
                    rps_official[rps_pos[day_obj] - 1]
                    if day_obj in rps_pos and rps_pos[day_obj] > 0
                    else None
                )
                rps_status = "NOT_STARTED"
                upstream_dirty = day_obj in upstream_pending_days or (
                    prev_obj is not None and prev_obj in upstream_pending_days
                )
                if request["operation"] == "FILL_MISSING" and not upstream_dirty:
                    if day_text in rps_completed_wm:
                        rps_status = "NO_CHANGE"
                    else:
                        day_qfq_cap = (
                            int(ep_caps_plan[day_text])
                            if day_text in ep_caps_plan
                            else None
                        )
                        try:
                            rps_check = inspect_rps_pulse_groups_day_completeness(
                                self.config,
                                target_session=day_obj,
                                research_cutoff=rps_cutoff,
                                source_capture_id=day_qfq_cap,
                            )
                            if rps_check.get("is_complete"):
                                rps_status = "NO_CHANGE"
                        except Exception:  # noqa: BLE001 - 上游异常时交执行阶段按真实依赖处理。
                            rps_status = "NOT_STARTED"
                _unit(
                    plan["stage_units"],
                    stage="RPS_PULSE_GROUPS",
                    target_session=day_obj,
                    business_table="stock.source_rps_pulse_t0_change_facts",
                    status=rps_status,
                )
        if "SECTOR_TRANSITION" in request["selected_modules"]:
            sector_source_will_generate = (
                "TDX_SECTOR_MEMBERS" in request["source_modules"]
            )
            unavailable = set(plan.get("sector_transition_insufficient_sessions", ()))
            for day in plan.get("sector_transition_sessions", ()):
                status = (
                    "NOT_COMPUTED"
                    if day in unavailable
                    or (
                        sector_pair.get("status") != "AVAILABLE"
                        and not sector_source_will_generate
                    )
                    else "NOT_STARTED"
                )
                _unit(
                    plan["stage_units"],
                    stage="SECTOR_TRANSITION",
                    target_session=date.fromisoformat(day),
                    business_table="stock.source_sector_pulse_adjacent_transitions",
                    status=status,
                    error_code=(
                        "SECTOR_TRANSITION_INPUT_UNAVAILABLE"
                        if status == "NOT_COMPUTED"
                        else None
                    ),
                    error_message=(
                        "精确前序QFQ捕获或行业/GN快照输入不可用；相邻变化保留未计算。"
                        if status == "NOT_COMPUTED"
                        else None
                    ),
                )
        if request["daily_mode"] == "FULL_THREE_LAYERS" or (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
        ):
            for table, label, message in _UNCOORDINATED_RESEARCH_CONSUMERS:
                plan.setdefault("unplanned_producers", []).append(
                    {
                        "stage_code": label,
                        "business_table": f"stock.{table}",
                        "status": "SKIPPED_NOT_IMPLEMENTED",
                        "reason_code": "PRODUCER_NOT_IN_JOB_COORDINATOR",
                        "message": message,
                    }
                )
        if (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
        ):
            target_sessions = tuple(plan.get("raw_history_sessions", ()))
            reset_preview = business_reset_pg.preview_business_fact_reset(
                self.config,
                target_sessions=target_sessions,
                source_modules=tuple(request["source_modules"]),
                history_session_count=int(plan["history_session_count"]),
                module_output_session_counts=output_counts,
            )
            reset_preview.update(
                {
                    "source_ready": False,
                    "sources_ready": False,
                    "source_preflight_status": "REQUIRED_BEFORE_DELETE",
                    "source_preflight_required_before_delete": True,
                    "source_preflight_message": "任务启动后将先验证BaoStock双坐标价格来源及TDX行业/GN成员来源；任一必需来源不完整时保留现有事实，不执行清理。",
                    "irreversible_warning": "业务事实清理提交后不能直接撤销；只有删除前的全部来源与窗口预检通过才会清理。",
                }
            )
            plan["reset_preview"] = reset_preview
            plan["reset_preview_fingerprint"] = reset_preview[
                "reset_preview_fingerprint"
            ]
            if reset_preview.get("complete") is not True:
                plan["executable"] = False
                plan["status"] = "RESET_PREVIEW_INCOMPLETE"
                plan.setdefault("blocked_reasons", []).append(
                    "RESET_PREVIEW_OR_DATABASE_IDENTITY_INCOMPLETE"
                )
            reset_target = date.fromisoformat(plan["target_session"])
            for row in reset_preview["affected_tables"]:
                _unit(
                    plan["stage_units"],
                    stage="BUSINESS_RESET",
                    target_session=reset_target,
                    business_table=row["table"],
                )
            if not self.execution_authorized:
                plan["executable"] = False
                plan["status"] = "BLOCKED_NOT_AUTHORIZED"
                plan["blocked_reasons"] = list(
                    dict.fromkeys(
                        [
                            *plan.get("blocked_reasons", ()),
                            "DATA_EXECUTION_NOT_AUTHORIZED",
                        ]
                    )
                )
        if request["operation"] in _CLEANUP_OPERATIONS:
            derived_mods = list(request["base_modules"]) + list(
                request["research_modules"]
            )
            if len(derived_mods) == 1 and not request["source_modules"]:
                cleanup_module = derived_mods[0]
                cleanup_days = plan.get("module_output_sessions", {}).get(
                    cleanup_module, []
                )
                plan["cleanup_preview"] = data_job_pg.preview_derived_cleanup(
                    self.config,
                    module_code=cleanup_module,
                    target_sessions=tuple(
                        date.fromisoformat(day) for day in cleanup_days
                    ),
                    cutoff=self.research_cutoff,
                    formal_cohort_rule_ids=(
                        request.get("formal_cohort_rule_ids")
                        if cleanup_module == "FORMAL_COHORT"
                        else None
                    ),
                )
                plan["cleanup_preview"]["module_label"] = _MODULES[cleanup_module][1]
            else:
                plan["cleanup_preview"] = {
                    "complete": False,
                    "reason": "ONLY_SINGLE_DERIVED_MODULE_ALLOWED",
                    "raw_rows_untouched": True,
                }
            if plan["cleanup_preview"].get("complete") is not True:
                plan["executable"] = False
                plan["status"] = "CLEANUP_SCOPE_UNAVAILABLE"
                plan["blocked_reasons"] = list(
                    dict.fromkeys(
                        [
                            *plan.get("blocked_reasons", ()),
                            "CLEANUP_SCOPE_UNAVAILABLE",
                        ]
                    )
                )
        cache_settings = self.read_source_cache_settings()
        plan["source_cache"] = cache_settings
        pending_external_source = any(
            u.get("stage_code")
            in {
                "SOURCE_BAOSTOCK_PRICES",
                "SOURCE_BAOSTOCK_UNIVERSE",
                "SOURCE_BAOSTOCK_MARKET_INDICES",
                "SOURCE_SECTOR_MEMBERS",
            }
            and u.get("status") == "NOT_STARTED"
            for u in plan.get("stage_units", ())
        )
        if (
            pending_external_source
            and cache_settings.get("source") != "DISABLED_BY_OVERRIDE"
            and not bool((cache_settings.get("validation") or {}).get("valid"))
        ):
            plan["executable"] = False
            plan["blocked_reasons"] = list(
                dict.fromkeys(
                    [
                        *plan.get("blocked_reasons", ()),
                        "SOURCE_CACHE_UNAVAILABLE",
                    ]
                )
            )
            if plan.get("status") in {"READY", "READY_WITH_INCOMPLETE_UNITS"}:
                plan["status"] = "BLOCKED_SOURCE_CACHE_UNAVAILABLE"

        # 最终写入门统一兜底：未获执行授权或存在任何阻断原因时，绝不允许被预览覆盖为可执行
        final_units = plan.get("stage_units") or ()
        plan["planned_unit_count"] = len(final_units)
        plan["planned_stage_summary"] = _summarize_planned_stages(final_units)
        if plan.get("operation") == "RECOMPUTE" and not plan.get(
            "include_downstream", False
        ):
            plan["unplanned_invalidation_warning"] = (
                _preview_unplanned_r03_invalidation(
                    self.config,
                    cutoff=date.fromisoformat(plan["research_cutoff"]),
                    planned_modules={
                        *request.get("base_modules", ()),
                        *request.get("research_modules", ()),
                    },
                    module_output_sessions=plan.get("module_output_sessions") or {},
                )
            )
        else:
            plan["unplanned_invalidation_warning"] = None
        if not self.execution_authorized:
            plan["executable"] = False
            plan["blocked_reasons"] = list(
                dict.fromkeys(
                    [
                        *plan.get("blocked_reasons", ()),
                        "DATA_EXECUTION_NOT_AUTHORIZED",
                    ]
                )
            )
            if plan.get("status") in {"READY", "READY_WITH_INCOMPLETE_UNITS"}:
                plan["status"] = "BLOCKED_NOT_AUTHORIZED"
        elif plan.get("blocked_reasons"):
            plan["executable"] = False
        # 两类汇总摘要，供前端首屏清晰展示
        base_sessions_planned = list(plan.get("baostock_price_output_sessions") or ())
        raw_warmup_all = list(plan.get("raw_history_sessions") or ())
        warmup_earlier = [
            s
            for s in raw_warmup_all
            if not base_sessions_planned or s < base_sessions_planned[0]
        ]
        biz_sessions_union = sorted(
            {
                d
                for mod in (*request["base_modules"], *request["research_modules"])
                for d in plan.get("module_output_sessions", {}).get(mod, ())
            }
        )
        source_stage_codes = {
            "SOURCE_BAOSTOCK_PRICES",
            "SOURCE_BAOSTOCK_UNIVERSE",
            "SOURCE_BAOSTOCK_MARKET_INDICES",
            "SOURCE_SECTOR_MEMBERS",
        }
        base_units = [
            u for u in plan["stage_units"] if u.get("stage_code") in source_stage_codes
        ]
        biz_units = [
            u
            for u in plan["stage_units"]
            if u.get("stage_code") not in source_stage_codes
            and u.get("stage_code") != "BUSINESS_RESET"
        ]
        plan["two_layer_summary"] = {
            "base": {
                "requested_session_count": int(plan.get("history_session_count") or 0),
                "start_session": base_sessions_planned[0]
                if base_sessions_planned
                else None,
                "end_session": base_sessions_planned[-1]
                if base_sessions_planned
                else None,
                "planned_units": len(base_units),
                "pending_units": sum(
                    1 for u in base_units if u.get("status") == "NOT_STARTED"
                ),
                "no_change_units": sum(
                    1 for u in base_units if u.get("status") == "NO_CHANGE"
                ),
                "warmup_earlier_sessions": warmup_earlier,
                "missing_price_sessions": list(plan.get("missing_raw_sessions") or ()),
            },
            "business": {
                "requested_session_count": (
                    int(request["business_output_session_count"])
                    if request.get("business_output_session_count") is not None
                    else len(biz_sessions_union)
                ),
                "start_session": biz_sessions_union[0] if biz_sessions_union else None,
                "end_session": biz_sessions_union[-1] if biz_sessions_union else None,
                "planned_sessions_count": len(biz_sessions_union),
                "planned_units": len(biz_units),
                "pending_units": sum(
                    1 for u in biz_units if u.get("status") == "NOT_STARTED"
                ),
                "no_change_units": sum(
                    1 for u in biz_units if u.get("status") == "NO_CHANGE"
                ),
                "not_due_units": sum(
                    1 for u in biz_units if u.get("status") == "NOT_DUE"
                ),
                "not_computed_units": sum(
                    1 for u in biz_units if u.get("status") == "NOT_COMPUTED"
                ),
            },
        }
        plan["planned_unit_count"] = len(plan["stage_units"])
        plan["source_io_attempted"] = False
        plan["database_write_attempted"] = False
        return plan

    @staticmethod
    def _summarize_progress(
        progress_rows: Sequence[Mapping[str, Any]],
    ) -> tuple[dict[str, int], list[dict[str, Any]]]:
        counts = {
            "total": len(progress_rows),
            "succeeded": 0,
            "no_change": 0,
            "not_due": 0,
            "skipped_by_user": 0,
            "skipped_not_implemented": 0,
            "skipped": 0,
            "failed": 0,
            "incomplete": 0,
            "running": 0,
            "not_started": 0,
        }
        by_stage: dict[str, dict[str, Any]] = {}
        stage_sessions: dict[str, dict[str, dict[str, Any]]] = {}
        done_statuses = {
            "COMPLETED",
            "ALREADY_COMPLETE",
            "CLEARED",
            "NO_CHANGE",
            "NOT_DUE",
            "SKIPPED_BY_USER",
            "SKIPPED_NOT_IMPLEMENTED",
        }
        for row in progress_rows:
            st = str(row.get("status") or "NOT_STARTED")
            if st in {"COMPLETED", "ALREADY_COMPLETE", "CLEARED"}:
                counts["succeeded"] += 1
            elif st == "NO_CHANGE":
                counts["succeeded"] += 1
                counts["no_change"] += 1
            elif st == "NOT_DUE":
                counts["not_due"] += 1
            elif st == "SKIPPED_BY_USER":
                counts["skipped_by_user"] += 1
                counts["skipped"] += 1
            elif st == "SKIPPED_NOT_IMPLEMENTED":
                counts["skipped_not_implemented"] += 1
                counts["skipped"] += 1
            elif st == "FAILED":
                counts["failed"] += 1
            elif st in {"INCOMPLETE", "BLOCKED", "NOT_COMPUTED", "INTERRUPTED"}:
                counts["incomplete"] += 1
            elif st == "RUNNING":
                counts["running"] += 1
            else:
                counts["not_started"] += 1
            stage_code = str(row.get("stage_code") or "UNKNOWN")
            base_stage = stage_code.split(":", 1)[0]
            group = by_stage.get(stage_code)
            if group is None:
                label = _STAGE_LABELS.get(stage_code) or (
                    f"{_STAGE_LABELS.get(base_stage, base_stage)}（{stage_code.split(':', 1)[1]}）"
                    if ":" in stage_code
                    else stage_code
                )
                group = {
                    "stage_order": int(row.get("stage_order") or 99),
                    "stage_code": stage_code,
                    "stage_label": label,
                    "layer": (
                        "BASE_SOURCE"
                        if base_stage
                        in {
                            "SOURCE_BAOSTOCK_PRICES",
                            "SOURCE_BAOSTOCK_UNIVERSE",
                            "SOURCE_BAOSTOCK_MARKET_INDICES",
                            "SOURCE_SECTOR_MEMBERS",
                        }
                        else "SYSTEM_BUSINESS"
                    ),
                    "total": 0,
                    "succeeded": 0,
                    "no_change": 0,
                    "not_due": 0,
                    "skipped_by_user": 0,
                    "skipped_not_implemented": 0,
                    "failed": 0,
                    "incomplete": 0,
                    "running": 0,
                    "not_started": 0,
                    "verified_rows": 0,
                    "inserted_rows": 0,
                    "updated_rows": 0,
                    "deleted_rows": 0,
                    "first_session": None,
                    "last_session": None,
                }
                by_stage[stage_code] = group
            group["total"] += 1
            if st in {"COMPLETED", "ALREADY_COMPLETE", "CLEARED"}:
                group["succeeded"] += 1
            elif st == "NO_CHANGE":
                group["succeeded"] += 1
                group["no_change"] += 1
            elif st == "NOT_DUE":
                group["not_due"] += 1
            elif st == "SKIPPED_BY_USER":
                group["skipped_by_user"] += 1
            elif st == "SKIPPED_NOT_IMPLEMENTED":
                group["skipped_not_implemented"] += 1
            elif st == "FAILED":
                group["failed"] += 1
            elif st in {"INCOMPLETE", "BLOCKED", "NOT_COMPUTED", "INTERRUPTED"}:
                group["incomplete"] += 1
            elif st == "RUNNING":
                group["running"] += 1
            else:
                group["not_started"] += 1
            group["verified_rows"] += int(row.get("verified_rows") or 0)
            group["inserted_rows"] += int(row.get("inserted_rows") or 0)
            group["updated_rows"] += int(row.get("updated_rows") or 0)
            group["deleted_rows"] += int(row.get("deleted_rows") or 0)
            sess = row.get("target_session")
            sess_iso = (
                sess.isoformat()
                if isinstance(sess, date)
                else (str(sess) if sess else None)
            )
            if sess_iso:
                if group["first_session"] is None or sess_iso < group["first_session"]:
                    group["first_session"] = sess_iso
                if group["last_session"] is None or sess_iso > group["last_session"]:
                    group["last_session"] = sess_iso
                s_map = stage_sessions.setdefault(stage_code, {})
                s_entry = s_map.get(sess_iso)
                if s_entry is None:
                    s_entry = {
                        "total": 0,
                        "done": 0,
                        "running": 0,
                        "failed": 0,
                        "incomplete": 0,
                        "started_at": None,
                        "completed_at": None,
                        "error": None,
                    }
                    s_map[sess_iso] = s_entry
                s_entry["total"] += 1
                if st in done_statuses:
                    s_entry["done"] += 1
                elif st == "RUNNING":
                    s_entry["running"] += 1
                elif st == "FAILED":
                    s_entry["failed"] += 1
                elif st in {"INCOMPLETE", "BLOCKED", "NOT_COMPUTED", "INTERRUPTED"}:
                    s_entry["incomplete"] += 1
                r_started = row.get("started_at")
                if isinstance(r_started, datetime) and (
                    s_entry["started_at"] is None or r_started < s_entry["started_at"]
                ):
                    s_entry["started_at"] = r_started
                r_completed = row.get("completed_at")
                if isinstance(r_completed, datetime) and (
                    s_entry["completed_at"] is None
                    or r_completed > s_entry["completed_at"]
                ):
                    s_entry["completed_at"] = r_completed
                if s_entry["error"] is None and (
                    row.get("error_code") or row.get("error_message")
                ):
                    ec = str(row.get("error_code") or "").strip()
                    em = str(row.get("error_message") or "").strip()
                    s_entry["error"] = f"[{ec}] {em}" if ec and em else (em or ec)

        for sc, group in by_stage.items():
            s_map = stage_sessions.get(sc, {})
            total_s = len(s_map)
            completed_s = 0
            running_s: list[str] = []
            failed_s: list[str] = []
            incomplete_s: list[str] = []
            cur_started: datetime | None = None
            last_done_sess: str | None = None
            last_done_at: datetime | None = None
            durations: list[float] = []
            first_err: str | None = None
            for s_iso in sorted(s_map):
                se = s_map[s_iso]
                if se["failed"] > 0:
                    failed_s.append(s_iso)
                    if first_err is None and se["error"]:
                        first_err = f"{s_iso}: {se['error']}"
                elif se["running"] > 0:
                    running_s.append(s_iso)
                    if se["started_at"] is not None and (
                        cur_started is None or se["started_at"] < cur_started
                    ):
                        cur_started = se["started_at"]
                elif se["incomplete"] > 0:
                    incomplete_s.append(s_iso)
                    if first_err is None and se["error"]:
                        first_err = f"{s_iso}: {se['error']}"
                elif se["total"] > 0 and se["done"] >= se["total"]:
                    completed_s += 1
                    c_at = se["completed_at"]
                    s_at = se["started_at"]
                    if c_at is not None and (
                        last_done_at is None or c_at > last_done_at
                    ):
                        last_done_at = c_at
                        last_done_sess = s_iso
                    if c_at is not None and s_at is not None:
                        dur = (c_at - s_at).total_seconds()
                        if 0.05 <= dur <= 1800.0:
                            durations.append(dur)
            avg_sec: float | None = None
            eta_sec: float | None = None
            if durations:
                durations.sort()
                mid = len(durations) // 2
                avg_sec = round(
                    durations[mid]
                    if len(durations) % 2 == 1
                    else (durations[mid - 1] + durations[mid]) / 2.0,
                    1,
                )
                remaining_s = max(0, total_s - completed_s)
                if remaining_s > 0:
                    eta_sec = round(remaining_s * avg_sec, 1)
            group["total_sessions"] = total_s
            group["completed_sessions"] = completed_s
            group["running_sessions"] = running_s
            group["failed_sessions"] = failed_s
            group["incomplete_sessions"] = incomplete_s
            group["current_session"] = running_s[0] if running_s else None
            group["current_started_at"] = (
                cur_started.isoformat() if cur_started is not None else None
            )
            group["last_completed_session"] = last_done_sess
            group["last_completed_at"] = (
                last_done_at.isoformat() if last_done_at is not None else None
            )
            group["avg_session_seconds"] = avg_sec
            group["eta_seconds"] = eta_sec
            group["first_error"] = first_err
        stage_summary = sorted(
            by_stage.values(),
            key=lambda item: (item["stage_order"], item["stage_code"]),
        )
        return counts, stage_summary

    @staticmethod
    def _recent_activity(
        progress_rows: Sequence[Mapping[str, Any]], *, limit: int = 8
    ) -> list[dict[str, Any]]:
        by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for row in progress_rows:
            st = str(row.get("status") or "")
            if st not in {
                "COMPLETED",
                "NO_CHANGE",
                "ALREADY_COMPLETE",
                "FAILED",
                "INCOMPLETE",
            }:
                continue
            c_at = row.get("completed_at") or row.get("updated_at")
            if not isinstance(c_at, datetime):
                continue
            stage_code = str(row.get("stage_code") or "")
            base_stage = stage_code.split(":", 1)[0]
            label = _STAGE_LABELS.get(stage_code) or (
                f"{_STAGE_LABELS.get(base_stage, base_stage)}（{stage_code.split(':', 1)[1]}）"
                if ":" in stage_code
                else stage_code
            )
            sess = row.get("target_session")
            sess_iso = (
                sess.isoformat()
                if isinstance(sess, date)
                else (str(sess) if sess else "—")
            )
            key = (stage_code, sess_iso)
            item = by_key.get(key)
            s_at = row.get("started_at")
            if item is None:
                by_key[key] = {
                    "stage_code": stage_code,
                    "stage_label": label,
                    "target_session": sess_iso,
                    "status": st,
                    "started_at": s_at if isinstance(s_at, datetime) else None,
                    "completed_at": c_at,
                    "unit_count": 1,
                }
            else:
                item["unit_count"] += 1
                if c_at > item["completed_at"]:
                    item["completed_at"] = c_at
                if isinstance(s_at, datetime) and (
                    item["started_at"] is None or s_at < item["started_at"]
                ):
                    item["started_at"] = s_at
                if st in {"FAILED", "INCOMPLETE"}:
                    item["status"] = st
        events = sorted(by_key.values(), key=lambda x: x["completed_at"], reverse=True)[
            :limit
        ]
        out: list[dict[str, Any]] = []
        for ev in events:
            dur = None
            if ev["started_at"] is not None:
                d = (ev["completed_at"] - ev["started_at"]).total_seconds()
                if 0 <= d <= 3600:
                    dur = round(d, 1)
            out.append(
                {
                    "stage_code": ev["stage_code"],
                    "stage_label": ev["stage_label"],
                    "target_session": ev["target_session"],
                    "status": ev["status"],
                    "completed_at": ev["completed_at"].isoformat(),
                    "duration_seconds": dur,
                    "unit_count": ev["unit_count"],
                }
            )
        return out

    def read_job(
        self,
        job_id: UUID | None = None,
        *,
        mode: str | None = None,
        include_progress: bool = True,
        stage: str | None = None,
    ) -> dict[str, Any] | None:
        task = data_job_pg.read_job(
            self.config,
            job_id=job_id,
            mode=mode,
            include_progress=True,
        )
        if task is None:
            return None
        all_rows = task.get("progress") or []
        unit_counts, stage_summary = self._summarize_progress(all_rows)
        task["unit_counts"] = unit_counts
        task["stage_summary"] = stage_summary
        task["recent_activity"] = self._recent_activity(all_rows, limit=8)
        if task.get("status") == "RUNNING":
            live = self._get_live_progress(task["job_id"])
            if live is not None:
                task["live_progress"] = live
        if not include_progress:
            task["progress"] = []
            task["progress_omitted"] = True
        elif stage:
            task["progress"] = [
                r for r in all_rows if str(r.get("stage_code") or "") == stage
            ]
            task["progress_filtered_stage"] = stage
        return task

    def recent_jobs(
        self, *, limit: int = 8, mode: str | None = None
    ) -> list[dict[str, Any]]:
        return data_job_pg.read_recent_jobs(self.config, limit=limit, mode=mode)

    def read_running_job(self) -> dict[str, Any] | None:
        running = data_job_pg.read_running_job(self.config)
        if running is not None:
            live = self._get_live_progress(running["job_id"])
            if live is not None:
                running["live_progress"] = live
        return running

    def start(self, body: Any) -> dict[str, Any]:
        resume_job = None
        if isinstance(body, dict) and "resume_job_id" in body:
            if not self.execution_authorized:
                raise DataJobError(
                    "DATA_EXECUTION_NOT_AUTHORIZED",
                    "当前服务未开启数据任务写授权。",
                    status=403,
                )
            if (
                set(body)
                != {
                    "resume_job_id",
                    "confirm_large_invalidation",
                    "large_invalidation_fingerprint",
                }
                or body.get("confirm_large_invalidation") is not True
            ):
                raise DataJobError(
                    "DATA_JOB_RESUME_INVALID", "熔断恢复必须绑定原任务和确认范围。"
                )
            try:
                resume_id = UUID(str(body["resume_job_id"]))
            except (ValueError, TypeError) as error:
                raise DataJobError(
                    "DATA_JOB_RESUME_INVALID", "原任务编号无效。"
                ) from error
            resume_job = data_job_pg.read_job(self.config, job_id=resume_id)
            supplied = body.get("large_invalidation_fingerprint")
            guard_text = str((resume_job or {}).get("last_error_message") or "")
            tokens = re.findall(r"invfp:[0-9a-f]{16}\b", guard_text)
            if (
                resume_job is None
                or resume_job.get("last_error_code")
                != "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
                or not tokens
                or supplied != tokens[-1]
            ):
                raise DataJobError(
                    "DATA_JOB_RESUME_SCOPE_CHANGED",
                    "原任务或最新熔断范围已变化，请重新查看进度。",
                    status=409,
                )
            selected = resume_job["selected_modules"]
            body = {
                "mode": resume_job["mode"],
                "operation": resume_job["operation"],
                "daily_mode": resume_job["daily_mode"],
                "initialization_mode": resume_job["initialization_mode"],
                "target_session": resume_job["target_session"].isoformat(),
                "history_session_count": resume_job["history_session_count"],
                "profile_history_session_count": resume_job[
                    "profile_history_session_count"
                ],
                "confirm_large_invalidation": True,
                "large_invalidation_fingerprint": supplied,
            }
            if resume_job["daily_mode"] != "FULL_THREE_LAYERS":
                for layer, key in (
                    ("SOURCE", "source_modules"),
                    ("BASE", "base_modules"),
                    ("RESEARCH", "research_modules"),
                ):
                    body[key] = [
                        m for m in selected if m in _MODULES and _MODULES[m][0] == layer
                    ]
                body["module_output_session_counts"] = dict(
                    zip(
                        selected,
                        resume_job["module_output_session_counts"],
                        strict=True,
                    )
                )
        # 提前参数解析与明确阻断条件判定，避免无写授权/维护中/参数错误时先执行大规模计划检查。
        request = _request_fields(body)
        is_reset_mode = (
            request["mode"] == "INITIALIZE"
            and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
        )
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_IN_PROGRESS",
                    "来源缓存正在维护中，暂不允许启动数据任务，请等待维护完成后再试。",
                    status=409,
                )
            if not self.execution_authorized and not is_reset_mode:
                return {
                    "accepted": False,
                    "plan": {
                        "mode": request["mode"],
                        "operation": request["operation"],
                        "initialization_mode": request["initialization_mode"],
                        "daily_mode": request["daily_mode"],
                        "executable": False,
                        "status": "BLOCKED_NOT_AUTHORIZED",
                        "blocked_reasons": ["DATA_EXECUTION_NOT_AUTHORIZED"],
                        "reason": "当前服务未开启数据任务写授权（--authorize-data-jobs）。",
                        "source_io_attempted": False,
                        "database_write_attempted": False,
                    },
                }
        with data_job_pg.readonly_watermark_cache(self.config):
            plan = self._plan_impl(body, for_execution=True)
        if is_reset_mode:
            preview = plan.get("reset_preview")
            if not isinstance(preview, Mapping) or preview.get("complete") is not True:
                raise DataJobError(
                    "RESET_PREVIEW_INCOMPLETE",
                    "数据库身份或完整清理预览未通过，拒绝创建全库清理任务。",
                    status=409,
                )
            if request["reset_confirmed"] is not True:
                raise DataJobError(
                    "RESET_CONFIRMATION_REQUIRED",
                    "清理本项目全部业务事实前需要在菜单再次确认。",
                    status=409,
                )
            if not isinstance(preview, Mapping) or request[
                "reset_preview_fingerprint"
            ] != preview.get("reset_preview_fingerprint"):
                raise DataJobError(
                    "RESET_PREVIEW_STALE",
                    "重置影响范围自预览后发生变化；未创建任务，也未清理数据。请重新读取预览。",
                    status=409,
                )
        if not self.execution_authorized or not plan.get("executable"):
            return {"accepted": False, "plan": plan}
        request_key = plan.get("resume_request_key") or _job_request_key(plan)
        if resume_job is not None and request_key != resume_job["request_key"]:
            raise DataJobError(
                "DATA_JOB_RESUME_SCOPE_CHANGED",
                "重新核验的实际会话、模块或其他输入与原任务不同。原任务保留，需按当前范围重新确认。",
                status=409,
            )
        with self._lock:
            if self._cache_maintenance_op is not None:
                raise DataJobError(
                    "SOURCE_CACHE_MAINTENANCE_IN_PROGRESS",
                    "来源缓存正在维护中，暂不允许启动数据任务，请等待维护完成后再试。",
                    status=409,
                )
            if self._thread is not None and self._thread.is_alive():
                latest = data_job_pg.read_job(self.config)
                if latest is not None and latest.get("request_key") == request_key:
                    return {
                        "accepted": True,
                        "status": "RUNNING",
                        "job": latest,
                        "reused": True,
                    }
                raise DataJobError(
                    "DATA_JOB_BUSY",
                    "已有不同模块、来源版本或操作范围的任务运行中。",
                    status=409,
                )
            task_id = uuid4()
            job = {
                "job_id": task_id,
                "request_key": request_key,
                "mode": plan["mode"],
                "target_session": date.fromisoformat(plan["target_session"]),
                "research_cutoff": date.fromisoformat(plan["research_cutoff"]),
                "history_session_count": (
                    int(plan["history_session_count"])
                    if int(plan.get("history_session_count") or 0) > 0
                    else max(1, len(plan.get("raw_history_sessions") or ()))
                ),
                "profile_history_session_count": plan.get(
                    "profile_history_session_count"
                ),
                "d0_output_session_count": plan["d0_output_session_count"],
                "d1_output_session_count": plan["d1_output_session_count"],
                "operation": plan["operation"],
                "initialization_mode": plan["initialization_mode"],
                "daily_mode": plan["daily_mode"],
                "reset_preview_fingerprint": plan.get("reset_preview_fingerprint"),
                "selected_modules": plan["selected_modules"],
                "module_output_session_counts": [
                    plan["module_output_session_counts"][module]
                    for module in plan["selected_modules"]
                ],
                "calendar_id": plan["calendar_id"],
                "calendar_revision": plan["calendar_revision"],
                "planned_units": plan["planned_unit_count"],
            }
            can_reuse_completed = plan["operation"] == "FILL_MISSING" and not bool(
                plan.get("replace_known_incomplete_observation_successors")
            )
            source_stage_by_module = {
                "BAOSTOCK_PRICES": "SOURCE_BAOSTOCK_PRICES",
                "BAOSTOCK_UNIVERSE": "SOURCE_BAOSTOCK_UNIVERSE",
                "BAOSTOCK_MARKET_INDICES": "SOURCE_BAOSTOCK_MARKET_INDICES",
                "TDX_SECTOR_MEMBERS": "SOURCE_SECTOR_MEMBERS",
            }
            incomplete_unit_keys: set[tuple[str, date, str]] = set()
            if can_reuse_completed:
                for unit in plan.get("stage_units", ()):
                    if unit.get("status") != "NOT_STARTED":
                        continue
                    stage = str(unit["stage_code"])
                    sess = unit["target_session"]
                    tbl = str(unit["business_table"])
                    # 凡 _complete_plan 明确判为 NOT_STARTED（含缺失与上游D2/R03级联受影响单元），
                    # 均不可沿用旧任务已过期的 COMPLETED/verified_rows，须在续跑/补缺中重置为待执行。
                    incomplete_unit_keys.add((stage, sess, tbl))
                if incomplete_unit_keys:
                    can_reuse_completed = False
            if can_reuse_completed:
                selected_sources = set(plan.get("source_modules", ()))
                pending_sources = {
                    source_module
                    for source_module, source_stage in source_stage_by_module.items()
                    if source_module in selected_sources
                    and any(
                        unit.get("stage_code") == source_stage
                        and unit.get("status") == "NOT_STARTED"
                        for unit in plan.get("stage_units", ())
                    )
                }
                if pending_sources:
                    # An explicitly selected source stage must resolve its current
                    # identity roster before any prior date watermark can be reused.
                    # Reuse is decided by the source capture request roster later in
                    # the worker, not by date-only business row counts here.
                    for unit in plan.get("stage_units", ()):
                        if (
                            unit.get("stage_code")
                            in {
                                source_stage_by_module[module]
                                for module in pending_sources
                            }
                            and unit.get("status") == "NOT_STARTED"
                        ):
                            incomplete_unit_keys.add(
                                (
                                    str(unit["stage_code"]),
                                    unit["target_session"],
                                    str(unit["business_table"]),
                                )
                            )
                    derived_stages = set()
                    if pending_sources & {"BAOSTOCK_PRICES", "BAOSTOCK_UNIVERSE"}:
                        derived_stages.update(
                            str(unit.get("stage_code"))
                            for unit in plan.get("stage_units", ())
                            if unit.get("stage_code")
                            not in set(source_stage_by_module.values())
                            and unit.get("stage_code") != "BUSINESS_RESET"
                        )
                    if "BAOSTOCK_MARKET_INDICES" in pending_sources:
                        derived_stages.add("MARKET_INDICES_ENV")
                    if "TDX_SECTOR_MEMBERS" in pending_sources:
                        derived_stages.update(
                            {
                                "SECTOR_PULSE",
                                "SECTOR_TRANSITION",
                                "SECTOR_FOLLOWUP",
                                "T0_EARLY_OBSERVATIONS",
                                "R03_SECTOR_NATIVE",
                                "R03_SECTOR_ROTATION",
                                "R03_SECTOR_OVERLAP",
                                "R03_SECTOR_LOO",
                                "FORMAL_COHORT",
                                "FORMAL_BENCHMARK_M5",
                            }
                        )
                    for unit in plan.get("stage_units", ()):
                        if str(unit.get("stage_code")) in derived_stages and unit.get(
                            "status"
                        ) in {
                            "NOT_STARTED",
                            "COMPLETED",
                            "NO_CHANGE",
                            "ALREADY_COMPLETE",
                            "COMPLETED_EMPTY",
                            "COMPLETED_WITH_ROWS",
                        }:
                            unit["status"] = "NOT_STARTED"
                            unit["error_code"] = None
                            unit["error_message"] = None
                            incomplete_unit_keys.add(
                                (
                                    str(unit["stage_code"]),
                                    unit["target_session"],
                                    str(unit["business_table"]),
                                )
                            )
                    if incomplete_unit_keys:
                        # 来源待刷新时，至少重跑本计划实际选择的后继生产者；
                        # 真实值变化时下游按各自生产者触发精确级联，纯溯源变化保持幂等。
                        can_reuse_completed = False
            if not can_reuse_completed and not incomplete_unit_keys:
                # 非FILL执行必须真正重跑本计划的NOT_STARTED业务单元。
                # 否则同请求复用旧COMPLETED进度会在清理/替换前被短路为finish。
                incomplete_unit_keys = {
                    (
                        str(unit["stage_code"]),
                        unit["target_session"],
                        str(unit["business_table"]),
                    )
                    for unit in plan.get("stage_units", ())
                    if unit.get("status") == "NOT_STARTED"
                }
            result = data_job_pg.create_or_resume_job(
                self.config,
                job=job,
                progress=plan["stage_units"],
                can_reuse_completed=can_reuse_completed,
                incomplete_unit_keys=incomplete_unit_keys,
            )
            if result["status"] == "ALREADY_COMPLETE":
                return {"accepted": True, **result}
            if result.get("active") and result["status"] == "RUNNING":
                return {
                    "accepted": True,
                    **result,
                    "job": data_job_pg.read_job(self.config, job_id=result["job_id"]),
                }
            if result.get("reused") is True:
                resumed = data_job_pg.read_job(self.config, job_id=result["job_id"])
                closed_statuses = {
                    "COMPLETED",
                    "ALREADY_COMPLETE",
                    "NO_CHANGE",
                    "CLEARED",
                    "NOT_DUE",
                    "SKIPPED_BY_USER",
                    "SKIPPED_NOT_IMPLEMENTED",
                }
                persisted_progress = (
                    resumed.get("progress", ()) if isinstance(resumed, Mapping) else ()
                )
                if len(persisted_progress) == len(plan.get("stage_units", ())) and all(
                    isinstance(unit, Mapping) and unit.get("status") in closed_statuses
                    for unit in persisted_progress
                ):
                    completed = data_job_pg.finish_job(
                        self.config, job_id=result["job_id"]
                    )
                    return {
                        "accepted": True,
                        **completed,
                        "reused": True,
                        "completed_from_verified_progress": True,
                    }
                # 断点续跑（含未完成的 RECOMPUTE）：将本任务已核验落盘的完成状态同步回内存 plan，
                # 避免执行器把本轮已重算变绿的阶段/日期再从头重跑一遍。
                if persisted_progress and plan.get("stage_units"):
                    persisted_closed_map: dict[tuple[str, date, str], str] = {}
                    for p_unit in persisted_progress:
                        if not isinstance(p_unit, Mapping):
                            continue
                        p_status = p_unit.get("status")
                        if p_status in closed_statuses and (
                            p_status
                            in {"NOT_DUE", "SKIPPED_BY_USER", "SKIPPED_NOT_IMPLEMENTED"}
                            or p_unit.get("verified_at") is not None
                        ):
                            p_sess = p_unit.get("target_session")
                            if isinstance(p_sess, str):
                                p_sess = date.fromisoformat(p_sess)
                            if isinstance(p_sess, date):
                                persisted_closed_map[
                                    (
                                        str(p_unit.get("stage_code") or ""),
                                        p_sess,
                                        str(p_unit.get("business_table") or ""),
                                    )
                                ] = str(p_status)
                    if persisted_closed_map:
                        synced_units = []
                        for unit in plan.get("stage_units", ()):
                            if isinstance(unit, Mapping):
                                u_sess = unit.get("target_session")
                                if isinstance(u_sess, str):
                                    u_sess = date.fromisoformat(u_sess)
                                u_key = (
                                    str(unit.get("stage_code") or ""),
                                    u_sess,
                                    str(unit.get("business_table") or ""),
                                )
                                closed_st = persisted_closed_map.get(u_key)
                                if (
                                    closed_st is not None
                                    and unit.get("status") == "NOT_STARTED"
                                ):
                                    updated_unit = dict(unit)
                                    updated_unit["status"] = closed_st
                                    synced_units.append(updated_unit)
                                    continue
                            synced_units.append(unit)
                        plan = {**plan, "stage_units": synced_units}
            self._clear_all_process_caches()
            if request.get("confirm_large_invalidation") is True:
                plan = {**plan, "_confirm_large_invalidation": True}
            if request.get("large_invalidation_fingerprint"):
                plan = {
                    **plan,
                    "_large_invalidation_fingerprint": request[
                        "large_invalidation_fingerprint"
                    ],
                }
            self._thread = threading.Thread(
                target=self._execute_job,
                args=(result["job_id"], plan),
                name="stock-a-data-job",
                daemon=True,
            )
            self._thread.start()
        return {
            "accepted": True,
            "status": "RUNNING",
            "job_id": result["job_id"],
            "reused": result.get("reused", False),
        }

    def trigger_retry_now(self) -> dict[str, Any]:
        """立即唤醒处于 WAITING_RETRY 状态的后台任务，不等倒计时结束直接断点续跑。"""
        self._retry_cancel_requested = False
        self._retry_wake_event.set()
        return {"ok": True, "action": "RETRY_NOW", "message": "已触发立即断点续跑。"}

    def cancel_waiting_retry(self) -> dict[str, Any]:
        """取消处于 WAITING_RETRY 状态的延时等待并结束当前任务。"""
        self._retry_cancel_requested = True
        self._retry_wake_event.set()
        return {
            "ok": True,
            "action": "CANCEL_RETRY",
            "message": "已请求取消等待自动续跑。",
        }

    @staticmethod
    def _classify_baostock_retry_error(
        error_code: str, error_message: str
    ) -> tuple[str, str]:
        """分类任务异常：BLACKLIST_STOP（风控长停）、TRANSIENT_RETRY（可延时续跑）、FATAL（立即失败）。"""
        code_u = str(error_code or "").upper()
        msg_l = str(error_message or "").lower()
        if "10001011" in msg_l or "10001011" in code_u or "黑名单" in error_message:
            return (
                "BLACKLIST_STOP",
                "BaoStock 触发风控黑名单限制（10001011），已立即长停保护；请勿短时间重复请求，建议间隔数小时或次日再试。",
            )
        if code_u.startswith(("BLOCKED_", "NOT_AUTHORIZED", "DATA_JOB_")) or (
            code_u.startswith("EX_DIVIDEND_")
            and not any(
                kw in msg_l
                for kw in (
                    "timed out",
                    "timeout",
                    "连接超时",
                    "网络",
                    "socket",
                    "10002007",
                    "connection reset",
                    "temporarily unavailable",
                )
            )
        ):
            return ("FATAL", error_message)
        transient_codes = (
            "BAOSTOCK_NETWORK",
            "BAOSTOCK_TIMEOUT",
            "BAOSTOCK_QUERY",
            "BAOSTOCK_LOGIN",
            "BAOSTOCK_SOURCE_UNAVAILABLE",
            "BAOSTOCK_RATE_LIMIT",
            "TIMEOUTERROR",
            "CONNECTIONERROR",
            "BROKENPIPEERROR",
            "CONNECTIONRESETERROR",
            "OSERROR",
        )
        transient_keywords = (
            "timed out",
            "timeout",
            "连接超时",
            "网络",
            "socket",
            "10002007",
            "服务器",
            "baostock",
            "接收数据异常",
            "connection reset",
            "temporarily unavailable",
        )
        if any(code_u.startswith(p) for p in transient_codes) or any(
            kw in msg_l for kw in transient_keywords
        ):
            return ("TRANSIENT_RETRY", error_message)
        return ("FATAL", error_message)

    def _sync_plan_with_persisted_progress(
        self, job_id: UUID, plan: Mapping[str, Any]
    ) -> dict[str, Any]:
        """断点续跑前将 PG 已核验落盘的完成单元同步回内存 plan，避免重跑已完成阶段。"""
        resumed = data_job_pg.read_job(self.config, job_id=job_id)
        closed_statuses = {
            "COMPLETED",
            "ALREADY_COMPLETE",
            "NO_CHANGE",
            "CLEARED",
            "NOT_DUE",
            "SKIPPED_BY_USER",
            "SKIPPED_NOT_IMPLEMENTED",
        }
        persisted_progress = (
            resumed.get("progress", ()) if isinstance(resumed, Mapping) else ()
        )
        persisted_closed_map: dict[tuple[str, date, str], str] = {}
        for p_unit in persisted_progress:
            if not isinstance(p_unit, Mapping):
                continue
            p_status = p_unit.get("status")
            if p_status in closed_statuses and (
                p_status in {"NOT_DUE", "SKIPPED_BY_USER", "SKIPPED_NOT_IMPLEMENTED"}
                or p_unit.get("verified_at") is not None
            ):
                p_sess = p_unit.get("target_session")
                if isinstance(p_sess, str):
                    p_sess = date.fromisoformat(p_sess)
                if isinstance(p_sess, date):
                    persisted_closed_map[
                        (
                            str(p_unit.get("stage_code") or ""),
                            p_sess,
                            str(p_unit.get("business_table") or ""),
                        )
                    ] = str(p_status)
        if not persisted_closed_map:
            return dict(plan)
        synced_units = []
        for unit in plan.get("stage_units", ()):
            if isinstance(unit, Mapping):
                u_sess = unit.get("target_session")
                if isinstance(u_sess, str):
                    u_sess = date.fromisoformat(u_sess)
                u_key = (
                    str(unit.get("stage_code") or ""),
                    u_sess,
                    str(unit.get("business_table") or ""),
                )
                closed_st = persisted_closed_map.get(u_key)
                if closed_st is not None and unit.get("status") == "NOT_STARTED":
                    updated_unit = dict(unit)
                    updated_unit["status"] = closed_st
                    synced_units.append(updated_unit)
                    continue
            synced_units.append(unit)
        return {**plan, "stage_units": synced_units}

    def _execute_job(self, job_id: UUID, plan: Mapping[str, Any]) -> None:
        from stock_a.sources import local_cache

        prepared_reset_inputs = None
        tracker = local_cache.SourceCacheRunTracker()
        pg_reused = sum(
            1
            for unit in plan.get("stage_units", ())
            if isinstance(unit, Mapping)
            and unit.get("status") in {"NO_CHANGE", "ALREADY_COMPLETE"}
        )
        tracker.inc("pg_reused_units", pg_reused)
        with self._live_progress_lock:
            self._job_trackers[str(job_id)] = tracker
        self._retry_cancel_requested = False
        self._retry_wake_event.clear()
        retry_schedule = tuple(
            getattr(self, "_retry_delay_schedule_seconds", (900.0, 1800.0, 1800.0))
        )
        retry_attempt = 0
        current_plan = dict(plan)
        try:
            with local_cache.bind_source_cache_tracker(tracker):
                while True:
                    execution_plan = dict(current_plan)
                    execution_plan["_live_progress_callback"] = lambda patch: (
                        self._set_live_progress(job_id, patch)
                    )
                    self._set_live_progress(
                        job_id,
                        {
                            "stage_code": "INITIALIZING",
                            "stage_label": (
                                f"正在断点续跑（第 {retry_attempt} 次自动重试）"
                                if retry_attempt > 0
                                else "正在准备执行任务"
                            ),
                            "phase": "STARTING",
                            "retry_state": None,
                        },
                    )
                    try:
                        if (
                            current_plan.get("mode") == "INITIALIZE"
                            and current_plan.get("initialization_mode")
                            == "RESET_ALL_BUSINESS_FACTS"
                        ):
                            progress_job = data_job_pg.read_job(
                                self.config, job_id=job_id
                            )
                            reset_progress = [
                                item
                                for item in (progress_job or {}).get("progress", ())
                                if item.get("stage_code") == "BUSINESS_RESET"
                            ]
                            reset_already_completed = bool(reset_progress) and all(
                                item.get("status") == "CLEARED"
                                for item in reset_progress
                            )
                            expected_input_fingerprint = (
                                None
                                if reset_already_completed
                                else data_job_pg.read_reset_preflight_fingerprint(
                                    self.config, job_id=job_id
                                )
                            )
                            prepared = _prepare_reset_source_inputs(
                                self.config,
                                current_plan,
                                job_id=job_id,
                                expected_preflight_fingerprint=expected_input_fingerprint,
                                reset_already_completed=reset_already_completed,
                                live_progress_callback=execution_plan[
                                    "_live_progress_callback"
                                ],
                            )
                            prepared_reset_inputs = prepared
                            if not reset_already_completed:
                                data_job_pg.bind_reset_preflight_fingerprint(
                                    self.config,
                                    job_id=job_id,
                                    fingerprint=prepared["preflight_fingerprint"],
                                )
                            execution_plan["_prepared_baostock_reset_inputs"] = (
                                prepared_reset_inputs
                            )
                            execution_plan["_prepared_sector_snapshots"] = prepared[
                                "sector_snapshots"
                            ]
                            if not reset_already_completed:
                                reset_units = [
                                    unit
                                    for unit in current_plan.get("stage_units", ())
                                    if unit.get("stage_code") == "BUSINESS_RESET"
                                ]
                                begin_callback = self._begin_units
                                begin_callback(job_id=job_id, units=reset_units)
                                preview = current_plan.get("reset_preview")
                                if not isinstance(preview, Mapping):
                                    raise DataJobError(
                                        "RESET_PREVIEW_REQUIRED",
                                        "清理前缺少完整业务事实影响预览。",
                                        status=409,
                                    )
                                self._set_live_progress(
                                    job_id,
                                    {
                                        "stage_code": "BUSINESS_RESET",
                                        "stage_label": f"正在事务清理业务事实表（共 {len(preview.get('affected_tables', ()))} 张）",
                                        "phase": "PERSISTING",
                                    },
                                )
                                expected_counts = {
                                    str(item["table"]): int(item["row_count"])
                                    for item in preview.get("affected_tables", ())
                                }
                                reset_result = business_reset_pg.clear_business_facts(
                                    self.config,
                                    job_id=job_id,
                                    expected_preview_fingerprint=str(
                                        preview.get("reset_preview_fingerprint") or ""
                                    ),
                                    expected_table_counts=expected_counts,
                                    target_sessions=tuple(
                                        preview.get("target_sessions", ())
                                    ),
                                    source_modules=tuple(
                                        preview.get("source_modules", ())
                                    ),
                                    history_session_count=int(
                                        preview.get("history_session_count") or 0
                                    ),
                                    module_output_session_counts=preview.get(
                                        "module_output_session_counts", {}
                                    ),
                                )
                                deleted_rows = reset_result.get(
                                    "deleted_rows_by_table", {}
                                )
                                for unit in reset_units:
                                    data_job_pg.mark_business_reset_progress(
                                        self.config,
                                        job_id=job_id,
                                        target_session=unit["target_session"],
                                        business_table=unit["business_table"],
                                        deleted_rows=int(
                                            deleted_rows.get(unit["business_table"], 0)
                                        ),
                                    )
                        if current_plan.get("operation") in _CLEANUP_OPERATIONS:
                            cleanup_result = _execute_derived_cleanup(
                                config=self.config,
                                job_id=job_id,
                                plan=current_plan,
                                begin_callback=self._begin_units,
                            )
                            self._clear_all_process_caches()
                            if current_plan.get("operation") == "CLEAR_DERIVED":
                                data_job_pg.finish_job(self.config, job_id=job_id)
                                return
                            # P05：CLEAR_AND_REGENERATE 消费 clear_derived_module 真实返回的涨停专题失效范围，
                            # 仅对确实被删/标待核的 <= cutoff 后继动态登记并传入后续生产链，不依赖旧 progress。
                            cleanup_limit_inv = (
                                cleanup_result.get("limit_invalidation")
                                if isinstance(cleanup_result, Mapping)
                                else None
                            )
                            cleanup_rec_map = (
                                cleanup_limit_inv.get("recompute_sessions_by_table")
                                if isinstance(cleanup_limit_inv, Mapping)
                                else None
                            )
                            if isinstance(cleanup_rec_map, Mapping) and cleanup_rec_map:
                                dyn_cleanup_units, _, _ = (
                                    _apply_dynamic_recompute_units_to_plan(
                                        execution_plan,
                                        recompute_sessions_by_table=cleanup_rec_map,
                                        base_modules=set(
                                            execution_plan.get("base_modules") or ()
                                        ),
                                        research_modules=set(
                                            execution_plan.get("research_modules") or ()
                                        ),
                                    )
                                )
                                if dyn_cleanup_units:
                                    data_job_pg.register_dynamic_progress_units(
                                        self.config,
                                        job_id=job_id,
                                        units=dyn_cleanup_units,
                                    )
                                execution_plan["_cleanup_limit_recompute_by_table"] = {
                                    str(k): list(v)
                                    for k, v in cleanup_rec_map.items()
                                    if v
                                }
                        effective_plan_cutoff = (
                            date.fromisoformat(str(execution_plan["research_cutoff"]))
                            if isinstance(execution_plan.get("research_cutoff"), str)
                            and execution_plan.get("research_cutoff")
                            else self.research_cutoff
                        )
                        _execute_shared_production_chain(
                            config=self.config,
                            job_id=job_id,
                            plan=execution_plan,
                            progress_callback=lambda **kwargs: (
                                self._record_verified_unit(
                                    research_cutoff=effective_plan_cutoff,
                                    **kwargs,
                                )
                            ),
                            begin_callback=self._begin_units,
                        )
                        data_job_pg.finish_job(self.config, job_id=job_id)
                        return
                    except Exception as error:  # noqa: BLE001
                        error_code = str(getattr(error, "code", type(error).__name__))
                        error_message = str(error)[:1000]
                        err_kind, friendly_msg = self._classify_baostock_retry_error(
                            error_code, error_message
                        )
                        if err_kind == "BLACKLIST_STOP":
                            from stock_a.application.trading_day_resolver import (
                                record_baostock_risk_control_block,
                            )

                            record_baostock_risk_control_block(
                                error_message=friendly_msg
                            )
                            data_job_pg.fail_job(
                                self.config,
                                job_id=job_id,
                                status="FAILED",
                                error_code="BAOSTOCK_IP_BLACKLIST_10001011",
                                error_message=friendly_msg,
                            )
                            return
                        if err_kind == "TRANSIENT_RETRY" and retry_attempt < len(
                            retry_schedule
                        ):
                            delay_s = float(retry_schedule[retry_attempt])
                            retry_attempt += 1
                            next_at = (
                                _current_shanghai_datetime()
                                + timedelta(seconds=delay_s)
                            ).isoformat()
                            self._retry_wake_event.clear()
                            self._set_live_progress(
                                job_id,
                                {
                                    "stage_code": "WAITING_RETRY",
                                    "stage_label": (
                                        f"外部来源异常，等待自动断点续跑（第 {retry_attempt}/{len(retry_schedule)} 次）"
                                    ),
                                    "phase": "WAITING_RETRY",
                                    "detail": (
                                        f"将在约 {max(1, int(round(delay_s / 60)))} 分钟后自动续跑"
                                        if delay_s >= 60
                                        else f"将在 {int(round(delay_s))} 秒后自动续跑"
                                    ),
                                    "retry_state": {
                                        "waiting": True,
                                        "attempt": retry_attempt,
                                        "max_attempts": len(retry_schedule),
                                        "delay_seconds": delay_s,
                                        "next_retry_at": next_at,
                                        "last_error_code": error_code,
                                        "last_error_message": error_message,
                                    },
                                },
                            )
                            self._retry_wake_event.wait(timeout=delay_s)
                            if self._retry_cancel_requested:
                                data_job_pg.fail_job(
                                    self.config,
                                    job_id=job_id,
                                    status="FAILED",
                                    error_code="RETRY_CANCELLED_BY_USER",
                                    error_message=(
                                        f"用户已取消等待自动续跑（上次错误：[{error_code}] {error_message}）"
                                    )[:1000],
                                )
                                return
                            current_plan = self._sync_plan_with_persisted_progress(
                                job_id, current_plan
                            )
                            continue
                        if err_kind == "TRANSIENT_RETRY" and retry_attempt >= len(
                            retry_schedule
                        ):
                            data_job_pg.fail_job(
                                self.config,
                                job_id=job_id,
                                status="FAILED",
                                error_code="BAOSTOCK_RETRY_EXHAUSTED",
                                error_message=(
                                    f"自动断点续跑重试次数已耗尽（已重试 {retry_attempt}/{len(retry_schedule)} 次，"
                                    f"最后错误：[{error_code}] {error_message}）"
                                )[:1000],
                            )
                            return
                        status = (
                            "BLOCKED"
                            if error_code.startswith(("BLOCKED_", "NOT_AUTHORIZED"))
                            else "FAILED"
                        )
                        data_job_pg.fail_job(
                            self.config,
                            job_id=job_id,
                            status=status,
                            error_code=error_code,
                            error_message=error_message,
                        )
                        return
        finally:
            prepared_reset_inputs = None
            self._clear_live_progress(job_id)
            self._clear_all_process_caches()

    def _begin_units(self, *, job_id: UUID, units: Sequence[Mapping[str, Any]]) -> None:
        if units:
            first = units[0]
            stage_code = str(first.get("stage_code") or "")
            base_stage = stage_code.split(":", 1)[0]
            stage_label = _STAGE_LABELS.get(stage_code) or _STAGE_LABELS.get(
                base_stage, stage_code
            )
            sessions = sorted(
                {
                    u["target_session"].isoformat()
                    if isinstance(u.get("target_session"), date)
                    else str(u.get("target_session") or "")
                    for u in units
                    if u.get("target_session")
                }
            )
            self._set_live_progress(
                job_id,
                {
                    "stage_code": stage_code,
                    "stage_label": stage_label,
                    "business_table": str(first.get("business_table") or "") or None,
                    "phase": "RUNNING",
                    "current_session": sessions[-1] if sessions else None,
                    "session_range": (
                        f"{sessions[0]} 至 {sessions[-1]}"
                        if len(sessions) > 1
                        else (sessions[0] if sessions else None)
                    ),
                    "active_unit_count": len(units),
                    "directory_progress": None,
                },
            )
        data_job_pg.mark_progress_running_batch(self.config, job_id=job_id, units=units)

    def _record_verified_unit(
        self,
        *,
        job_id: UUID,
        stage_code: str,
        target_session: date,
        business_table: str,
        source_capture_id: int | None,
        profile_history_session_count: int | None,
        d1_history_session_count: int | None,
        expected_rows: int | None,
        inserted_rows: int,
        updated_rows: int = 0,
        quality_status: str | None,
        no_change: bool = False,
        profile_revision: str | None = None,
        producer_version: str | Sequence[str] | None = None,
        calendar_revision: str | None = None,
        sector_snapshot_ids: Mapping[str, int] | None = None,
        followup_target_sessions: Sequence[date] | None = None,
        rule_ids: Sequence[str] | None = None,
        time_lane: str | None = None,
        warning_code: str | None = None,
        warning_message: str | None = None,
        research_cutoff: date | None = None,
    ) -> None:
        scope_rule_ids = tuple(sorted(set(rule_ids))) if rule_ids is not None else None
        scope_followup_sessions = (
            tuple(sorted(set(followup_target_sessions)))
            if followup_target_sessions is not None
            else None
        )
        stored_producer_version = (
            "|".join(str(value) for value in producer_version)
            if isinstance(producer_version, Sequence)
            and not isinstance(producer_version, (str, bytes))
            else producer_version
        )
        ind_id = (
            sector_snapshot_ids.get("INDUSTRY")
            if isinstance(sector_snapshot_ids, Mapping)
            else None
        )
        con_id = (
            sector_snapshot_ids.get("CONCEPT")
            if isinstance(sector_snapshot_ids, Mapping)
            else None
        )
        running = data_job_pg.mark_progress_running(
            self.config,
            job_id=job_id,
            stage_code=stage_code,
            target_session=target_session,
            business_table=business_table,
            source_capture_id=source_capture_id,
            profile_revision=profile_revision,
            producer_version=stored_producer_version,
            calendar_revision=calendar_revision,
            industry_snapshot_id=ind_id,
            concept_snapshot_id=con_id,
        )
        actual_rows = data_job_pg.read_business_table_count(
            self.config,
            business_table=business_table,
            target_session=target_session,
            research_cutoff=research_cutoff or self.research_cutoff,
            source_capture_id=source_capture_id,
            profile_history_session_count=profile_history_session_count,
            d1_history_session_count=d1_history_session_count,
            producer_version=producer_version,
            calendar_revision=calendar_revision,
            sector_snapshot_ids=sector_snapshot_ids,
            followup_target_sessions=followup_target_sessions,
            rule_ids=rule_ids,
            time_lane=time_lane,
        )
        if not running:
            previous = data_job_pg.read_progress_unit(
                self.config,
                job_id=job_id,
                stage_code=stage_code,
                target_session=target_session,
                business_table=business_table,
            )
            expected_identity = {
                "source_capture_id": source_capture_id,
                "profile_revision": profile_revision,
                "producer_version": stored_producer_version,
                "profile_history_session_count": profile_history_session_count,
                "d1_history_session_count": d1_history_session_count,
                "calendar_revision": calendar_revision,
                "industry_snapshot_id": (
                    sector_snapshot_ids.get("INDUSTRY")
                    if isinstance(sector_snapshot_ids, Mapping)
                    else None
                ),
                "concept_snapshot_id": (
                    sector_snapshot_ids.get("CONCEPT")
                    if isinstance(sector_snapshot_ids, Mapping)
                    else None
                ),
                "rule_ids": list(scope_rule_ids)
                if scope_rule_ids is not None
                else None,
                "followup_target_sessions": (
                    list(scope_followup_sessions)
                    if scope_followup_sessions is not None
                    else None
                ),
            }
            previous_rules = previous.get("rule_ids") if previous else None
            previous_followups = (
                previous.get("followup_target_sessions") if previous else None
            )
            if previous is not None:
                previous["rule_ids"] = (
                    list(sorted(set(previous_rules)))
                    if previous_rules is not None
                    else None
                )
                previous["followup_target_sessions"] = (
                    list(sorted(set(previous_followups)))
                    if previous_followups is not None
                    else None
                )
            identity_matches = previous is not None and all(
                previous.get(key) == value for key, value in expected_identity.items()
            )
            if (
                previous is None
                or previous.get("verified_rows") != actual_rows
                or not identity_matches
            ):
                identity_differences = {
                    key: {
                        "stored": str(previous.get(key))[:160]
                        if previous is not None
                        else None,
                        "current": str(value)[:160],
                    }
                    for key, value in expected_identity.items()
                    if previous is None or previous.get(key) != value
                }
                raise DataJobError(
                    "DATA_JOB_READBACK_IDENTITY_CHANGED",
                    "已核验进度与本次读回身份不一致："
                    f"stage={stage_code}，target={target_session.isoformat()}，"
                    f"table={business_table}，actual_rows={actual_rows}，"
                    f"stored_verified_rows={previous.get('verified_rows') if previous is not None else None}，"
                    f"identity_differences={identity_differences}。",
                    status=409,
                )
            return
        data_job_pg.mark_progress_verified(
            self.config,
            job_id=job_id,
            stage_code=stage_code,
            target_session=target_session,
            business_table=business_table,
            verified_rows=actual_rows,
            inserted_rows=inserted_rows,
            updated_rows=updated_rows,
            expected_rows=expected_rows,
            quality_status=quality_status,
            source_capture_id=source_capture_id,
            profile_revision=profile_revision,
            producer_version=stored_producer_version,
            profile_history_session_count=profile_history_session_count,
            d1_history_session_count=d1_history_session_count,
            calendar_revision=calendar_revision,
            industry_snapshot_id=ind_id,
            concept_snapshot_id=con_id,
            rule_ids=scope_rule_ids,
            followup_target_sessions=scope_followup_sessions,
            no_change=no_change,
            warning_code=warning_code,
            warning_message=warning_message,
        )


def _prepare_reset_resume_inputs_from_persisted_capture(
    config: Mapping[str, Any],
    plan: Mapping[str, Any],
    *,
    job_id: UUID,
    sessions: tuple[date, ...],
    cutoff: date,
    budget: Mapping[str, Any],
) -> dict[str, Any]:
    """在清理后的续跑中，仅从PG已闭合的捕获与价格行恢复。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from stock_a.sources.baostock.identity import (
        classify_baostock_board,
        normalize_baostock_symbol,
        parse_baostock_optional_date,
    )
    from stock_a.sources.tdx.remote_sector import (
        fetch_remote_sector_files,
        remote_sector_source_inputs,
        validate_remote_sector_files,
    )
    from stock_a.sources.tdx.sector_members import (
        parse_remote_sector_source_inputs_with_status,
    )
    from stock_a.storage.postgres import baostock_price_facts, source_raw
    from stock_a.storage.postgres.tdx_sector_members import _validate_limits

    saved_job = data_job_pg.read_job(config, job_id=job_id)
    source_capture_id = (
        saved_job.get("source_capture_id") if isinstance(saved_job, Mapping) else None
    )
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise DataJobError(
            "RESET_RESUME_CAPTURE_MISSING",
            "既有重初始化任务没有已存BaoStock捕获；拒绝重复请求价格或推断证券池。",
            status=409,
        )
    roster = baostock_price_facts.read_baostock_capture_roster(
        dict(config), source_capture_id=source_capture_id, cutoff=cutoff
    )
    if (
        roster.get("status") != "AVAILABLE"
        or roster.get("source_capture_id") != source_capture_id
        or roster.get("range_start_session") != sessions[0].isoformat()
        or roster.get("range_end_session") != sessions[-1].isoformat()
        or roster.get("requested_symbol_count") != len(roster.get("symbols", ()))
    ):
        raise DataJobError(
            "RESET_RESUME_CAPTURE_SCOPE_INVALID",
            "已存BaoStock捕获证券池、会话范围或配对请求目录未闭合；不重发价格请求。",
            status=409,
        )

    roster_rows = tuple(roster.get("symbols", ()))
    universe = tuple(
        sorted(
            str(item.get("source_symbol"))
            for item in roster_rows
            if isinstance(item, Mapping) and isinstance(item.get("source_symbol"), str)
        )
    )
    if (
        len(universe) != len(roster_rows)
        or not universe
        or len(set(universe)) != len(universe)
        or any(normalize_baostock_symbol(symbol) != symbol for symbol in universe)
    ):
        raise DataJobError(
            "RESET_RESUME_CAPTURE_SYMBOLS_INVALID",
            "已存BaoStock捕获证券代码集合无效或重复；不重发价格请求。",
            status=409,
        )

    eligible_sessions_by_symbol: dict[str, tuple[date, ...]] = {}
    board_by_symbol: dict[str, str] = {}
    board_counts: dict[str, int] = {}
    for item in roster_rows:
        symbol = str(item["source_symbol"])
        board_identity = classify_baostock_board(symbol)
        coordinates = item.get("coordinates")
        if (
            board_identity is None
            or board_identity[1] not in {"MAIN_BOARD", "GEM", "STAR_BOARD"}
            or item.get("eligible_windows_match") is not True
            or item.get("request_complete") is not True
            or not isinstance(coordinates, Mapping)
            or set(coordinates) != {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
            or any(
                coordinates[coordinate].get("request_status")
                not in {"COMPLETED", "NO_DATA"}
                for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
            )
        ):
            raise DataJobError(
                "RESET_RESUME_CAPTURE_REQUESTS_INCOMPLETE",
                f"已存捕获{symbol}的板别、RAW/QFQ请求或有效窗口未闭合；不重发价格请求。",
                status=409,
            )
        try:
            eligible_start = date.fromisoformat(item["eligible_start_session"])
            eligible_end = date.fromisoformat(item["eligible_end_session"])
        except (KeyError, TypeError, ValueError) as error:
            raise DataJobError(
                "RESET_RESUME_ELIGIBLE_WINDOW_INVALID",
                f"已存捕获{symbol}的官方会话有效窗口无效。",
                status=409,
            ) from error
        eligible = tuple(
            day for day in sessions if eligible_start <= day <= eligible_end
        )
        if not eligible:
            raise DataJobError(
                "RESET_RESUME_ELIGIBLE_WINDOW_EMPTY",
                f"已存捕获{symbol}在当前价格会话窗口内没有有效交易会话。",
                status=409,
            )
        eligible_sessions_by_symbol[symbol] = eligible
        board_by_symbol[symbol] = board_identity[1]
        board_counts[board_identity[1]] = board_counts.get(board_identity[1], 0) + 1

    names_snapshot = baostock_price_facts.read_baostock_basic_names_for_capture(
        dict(config), source_capture_id=source_capture_id
    )
    names = tuple(names_snapshot.get("names", ()))
    named_symbols = tuple(
        sorted(
            normalize_baostock_symbol(item.get("code"))
            for item in names
            if isinstance(item, Mapping)
        )
    )
    if (
        names_snapshot.get("status") != "AVAILABLE"
        or names_snapshot.get("source_capture_id") != source_capture_id
        or named_symbols != universe
        or len(names) != len(universe)
    ):
        raise DataJobError(
            "RESET_RESUME_BASIC_NAMES_INCOMPLETE",
            "已存BaoStock基本资料名称快照与捕获证券集合不一致。",
            status=409,
        )

    captured_at = names_snapshot.get("captured_at")
    if (
        not isinstance(captured_at, datetime)
        or captured_at.tzinfo is None
        or captured_at.utcoffset() is None
    ):
        raise DataJobError(
            "RESET_RESUME_BASIC_NAMES_CLOCK_INVALID",
            "已存BaoStock名称快照缺少真实带时区捕获时钟。",
            status=409,
        )

    capture_uuid = UUID(str(roster.get("capture_uuid")))
    from stock_a.storage.postgres.baostock_price_facts import (
        paired_baostock_capture_uuid,
    )

    expected_capture_uuid = paired_baostock_capture_uuid(
        sessions[0], sessions[-1], universe
    )
    if capture_uuid != expected_capture_uuid:
        raise DataJobError(
            "RESET_RESUME_CAPTURE_UUID_MISMATCH",
            "已存BaoStock捕获UUID与其会话窗口和证券总体不一致。",
            status=409,
        )

    expected_rows_by_session = {
        day: sum(day in eligible for eligible in eligible_sessions_by_symbol.values())
        for day in sessions
    }
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _scope,
    ):
        cursor.execute(
            """SELECT session_date,count(*)::bigint
               FROM stock.source_raw_daily WHERE source_capture_id=%s
               GROUP BY session_date ORDER BY session_date""",
            (source_capture_id,),
        )
        actual_rows_by_session = {row[0]: int(row[1]) for row in cursor.fetchall()}
    _require_persisted_baostock_session_rows(
        actual_rows_by_session, expected_rows_by_session
    )
    # PG中的RAW/QFQ规范行和配对捕获目录是本路径唯一的来源事实与恢复依据。

    from stock_a.application.tdx_sector_members import (
        read_tdx_sector_source_snapshot_catalog,
    )

    planned_pair = plan.get("sector_snapshot_pair")
    snapshot_ids = (
        planned_pair.get("snapshot_ids") if isinstance(planned_pair, Mapping) else None
    )
    if (
        not isinstance(snapshot_ids, Mapping)
        or set(snapshot_ids) != {"INDUSTRY", "CONCEPT"}
        or any(type(value) is not int or value <= 0 for value in snapshot_ids.values())
        or snapshot_ids["INDUSTRY"] == snapshot_ids["CONCEPT"]
    ):
        raise DataJobError(
            "RESET_RESUME_SECTOR_SNAPSHOT_PAIR_INVALID",
            "既有PG恢复任务缺少已验证的行业/GN快照身份；不重复请求来源。",
            status=409,
        )
    try:
        catalog = read_tdx_sector_source_snapshot_catalog(dict(config))
        if catalog.get("status") != "AVAILABLE":
            raise ValueError("PG行业/GN快照目录不可用")
        catalog_by_id = {
            int(item["snapshot_id"]): item
            for item in catalog.get("snapshots", ())
            if isinstance(item, Mapping) and type(item.get("snapshot_id")) is int
        }
        expected_kind = {
            "INDUSTRY": "TDX_TDXHY_CFG",
            "CONCEPT": "TDX_INFOHARBOR_BLOCK_DAT",
        }
        snapshots = []
        for kind in ("INDUSTRY", "CONCEPT"):
            item = catalog_by_id.get(snapshot_ids[kind])
            if (
                not isinstance(item, Mapping)
                or item.get("source_kind") != expected_kind[kind]
                or int(item.get("catalog_rows", 0)) <= 0
                or int(item.get("member_rows", 0)) <= 0
                or int(item.get("invalid_membership_quality_rows", 0)) != 0
            ):
                raise ValueError(f"既有{kind}快照身份或PG读回不完整")
            snapshots.append(dict(item))
    except Exception as error:
        raise DataJobError(
            "RESET_RESUME_SECTOR_PREFLIGHT_FAILED",
            "既有PG行业/GN成员快照未闭合；恢复时不重复请求行业来源。",
            status=503,
        ) from error
    sector_file_fingerprint = {
        "reuse_existing_pg_snapshot_ids": {
            kind: snapshot_ids[kind] for kind in ("INDUSTRY", "CONCEPT")
        },
        "snapshots": [
            {
                key: item.get(key)
                for key in (
                    "snapshot_id",
                    "source_kind",
                    "observed_at",
                    "parse_contract_version",
                    "source_quality",
                    "catalog_rows",
                    "member_rows",
                )
            }
            for item in snapshots
        ],
    }
    max_api = int(budget["max_api_calls_per_batch"])
    max_logins = int(budget["max_login_batches"])
    preflight = {
        "mode": "PERSISTED_CAPTURE_RESUME",
        "status": "EXISTING_CAPTURE_COMPLETE",
        "completion_status": "PERSISTED_CAPTURE_COMPLETE",
        "identity_requests_performed": False,
        "price_requests_performed": False,
        "source_network_called": False,
        "requested_symbols": len(universe),
        "target_sessions": [day.isoformat() for day in sessions],
        "price_api_calls": 0,
        "planned_price_api_calls": 0,
        "identity_api_calls": 0,
        "planned_total_api_calls": 0,
        "identity_login_batches": 0,
        "price_login_batches": 0,
        "planned_initial_price_login_batches": 0,
        "planned_total_login_batches": 0,
        "max_login_batches": max_logins,
        "max_api_calls_per_batch": max_api,
        "effective_total_api_budget": max_logins * max_api,
        "effective_price_retry_attempts": 0,
        "full_capture_deferred_until_after_clear": True,
        "source_requests_repeated_after_clear": False,
        "capture_reused": True,
    }
    identity = {
        "status": "REUSED_PERSISTED_BAOSTOCK_CAPTURE",
        "request_completed_at": captured_at.isoformat(),
        "login_attempted": False,
        "verified_source_capture_id": None,
        "source_capture_id": source_capture_id,
        "capture_uuid": str(capture_uuid),
    }
    fingerprint_material = {
        "contract": "STOCK_A_RESET_PERSISTED_CAPTURE_RESUME_R1",
        "source_capture_id": source_capture_id,
        "capture_uuid": str(capture_uuid),
        "target_sessions": [day.isoformat() for day in sessions],
        "source_symbols": list(universe),
        "basic_names_capture_clock": captured_at.isoformat(),
        "sector_parse_contract": "|".join(
            sorted(str(item["parse_contract_version"]) for item in snapshots)
        ),
        "sector_sources": sector_file_fingerprint,
    }
    preflight_fingerprint = hashlib.sha256(
        json.dumps(
            fingerprint_material,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    return {
        "identity_snapshot": identity,
        "source_symbols": universe,
        "eligible_sessions_by_symbol": eligible_sessions_by_symbol,
        "board_by_symbol": board_by_symbol,
        "board_counts": board_counts,
        "basic_names": names,
        "price_preflight": preflight,
        "capture_uuid": capture_uuid,
        "price_preflight_symbols": universe,
        "preflight_login_batches": 0,
        "price_preflight_sessions": sessions,
        "sector_snapshots": {
            "reuse_existing_snapshot_ids": {
                kind: snapshot_ids[kind] for kind in ("INDUSTRY", "CONCEPT")
            }
        },
        "sector_source_root": "PG_EXISTING_TDX_SOURCE_SNAPSHOTS",
        "sector_source_fingerprint": sector_file_fingerprint,
        "preflight_fingerprint": preflight_fingerprint,
        "preflight_status": "REUSED_PERSISTED_PAIRED_CAPTURE",
        "source_request_performed": False,
    }


def _identity_reference_complete(identity: Any, target_text: str) -> bool:
    if not isinstance(identity, Mapping):
        return False
    if (
        identity.get("status") != "RESPONSE_RECEIVED"
        or identity.get("login_attempted") is not True
        or identity.get("logout_attempted") is not True
        or identity.get("logout_error_code") != "0"
    ):
        return False
    calls = identity.get("calls")
    if not isinstance(calls, Mapping):
        return False
    basic = calls.get("stock_basic")
    daily_lists = calls.get("all_stock")
    target_list = (
        daily_lists.get(target_text) if isinstance(daily_lists, Mapping) else None
    )
    return (
        isinstance(basic, Mapping)
        and basic.get("status") == "RESPONSE_RECEIVED"
        and basic.get("complete") is True
        and isinstance(target_list, Mapping)
        and target_list.get("status") == "RESPONSE_RECEIVED"
        and target_list.get("complete") is True
    )


def _query_identity_reference_with_retry(
    query_fn: Any,
    target_text: str,
    *,
    max_retry_attempts: int = 0,
    retry_backoff_seconds: float = 0.0,
    live_progress_callback: Any = None,
    stage_code: str = "SOURCE_BAOSTOCK_UNIVERSE",
    stage_label: str = "核验 BaoStock 身份与全市场名录",
    **kwargs: Any,
) -> dict[str, Any]:
    """按预算对 BaoStock 身份与名录查询执行断连重连重试，并推送实时进度。"""
    import time

    total_attempts = max(1, int(max_retry_attempts) + 1)
    backoff = max(0.0, float(retry_backoff_seconds))
    last_result: dict[str, Any] | None = None
    last_error: Exception | None = None
    for attempt in range(total_attempts):
        if callable(live_progress_callback):
            attempt_suffix = (
                f"（第 {attempt + 1}/{total_attempts} 次）"
                if total_attempts > 1
                else ""
            )
            live_progress_callback(
                {
                    "stage_code": stage_code,
                    "stage_label": f"{stage_label}{attempt_suffix}",
                    "phase": "FETCHING",
                    "retry_count": attempt,
                }
            )
        try:
            result = query_fn((target_text,), **kwargs)
            last_result = result
            last_error = None
        except Exception as error:  # noqa: BLE001 - 外部网络异常在预算内自动重连重试
            last_error = error
            result = None
        if result is not None and _identity_reference_complete(result, target_text):
            return result
        if attempt + 1 < total_attempts:
            if callable(live_progress_callback):
                live_progress_callback(
                    {
                        "stage_code": stage_code,
                        "stage_label": f"{stage_label}失败，{backoff:g}秒后自动重连重试（第 {attempt + 2}/{total_attempts} 次）",
                        "phase": "FETCHING",
                        "retry_count": attempt + 1,
                    }
                )
            if backoff > 0:
                time.sleep(backoff)
    if last_error is not None:
        raise last_error
    return last_result if isinstance(last_result, dict) else {}


def _prepare_reset_source_inputs(
    config: Mapping[str, Any],
    plan: Mapping[str, Any],
    *,
    job_id: UUID,
    expected_preflight_fingerprint: str | None = None,
    reset_already_completed: bool = False,
    live_progress_callback: Any = None,
) -> dict[str, Any]:
    """清理前完成BaoStock双坐标小样本与TDX成员来源预检。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from stock_a.application.baostock_daily_jobs import (
        BaoStockDailyJobError,
        fetch_baostock_price_window,
    )
    from stock_a.sources.baostock.client import query_identity_reference
    from stock_a.sources.baostock.evidence import _UNITS as documented_units
    from stock_a.sources.baostock.identity import (
        classify_baostock_board,
        normalize_baostock_symbol,
        parse_baostock_optional_date,
    )
    from stock_a.sources.tdx.remote_sector import (
        fetch_remote_sector_files,
        remote_sector_source_inputs,
        validate_remote_sector_files,
    )
    from stock_a.sources.tdx.sector_members import (
        parse_remote_sector_source_inputs_with_status,
    )
    from stock_a.storage.postgres.tdx_sector_members import _validate_limits

    sessions = tuple(
        date.fromisoformat(value) for value in plan.get("raw_history_sessions", ())
    )
    cutoff = date.fromisoformat(plan["research_cutoff"])
    if (
        not isinstance(job_id, UUID)
        or not sessions
        or tuple(sorted(set(sessions))) != sessions
        or sessions[-1] > cutoff
        or any(session > cutoff for session in sessions)
    ):
        raise DataJobError(
            "RESET_PRICE_WINDOW_INVALID",
            "清理预检要求完整、递增且不超过预算的BaoStock官方价格窗口。",
            status=409,
        )
    _calendar_id, _calendar_revision, official_sessions = _load_official_sessions(
        cutoff
    )
    if any(session not in official_sessions for session in sessions):
        raise DataJobError(
            "RESET_PRICE_WINDOW_NOT_OFFICIAL",
            "清理预检窗口包含非官方会话；现有业务事实保持不变。",
            status=409,
        )

    source_policy = config.get("source_policy")
    primary = (
        source_policy.get("baostock_primary")
        if isinstance(source_policy, Mapping)
        else None
    )
    request_budget = (
        primary.get("request_budget") if isinstance(primary, Mapping) else None
    )
    if not isinstance(request_budget, Mapping):
        raise DataJobError(
            "RESET_BAOSTOCK_POLICY_INVALID",
            "清理预检缺少BaoStock唯一来源请求预算；现有业务事实保持不变。",
            status=409,
        )
    budget = dict(request_budget)
    required_budget = {
        "max_login_batches",
        "max_api_calls_per_batch",
        "query_timeout_seconds",
        "max_identity_total_seconds",
        "max_history_session_count",
        "max_retry_attempts",
        "retry_backoff_seconds",
    }
    if (
        set(budget) != required_budget
        or type(budget.get("max_login_batches")) is not int
        or not 1 <= budget["max_login_batches"] <= 1000
        or type(budget.get("max_api_calls_per_batch")) is not int
        or not 1 <= budget["max_api_calls_per_batch"] <= 100
        or type(budget.get("max_history_session_count")) is not int
        or not 1 <= budget["max_history_session_count"] <= 250
        or len(sessions) > budget.get("max_history_session_count", 0)
        or type(budget.get("max_retry_attempts")) is not int
        or not 0 <= budget["max_retry_attempts"] <= 3
        or isinstance(budget.get("query_timeout_seconds"), bool)
        or not isinstance(budget.get("query_timeout_seconds"), (int, float))
        or not 0.2 <= float(budget["query_timeout_seconds"]) <= 30
        or isinstance(budget.get("max_identity_total_seconds"), bool)
        or not isinstance(budget.get("max_identity_total_seconds"), (int, float))
        or not 0.5 <= float(budget["max_identity_total_seconds"]) <= 120
        or isinstance(budget.get("retry_backoff_seconds"), bool)
        or not isinstance(budget.get("retry_backoff_seconds"), (int, float))
        or not 0 <= float(budget["retry_backoff_seconds"]) <= 60
    ):
        raise DataJobError(
            "RESET_BAOSTOCK_POLICY_INVALID",
            "清理预检的BaoStock来源预算超出有界合同；现有业务事实保持不变。",
            status=409,
        )

    if reset_already_completed:
        return _prepare_reset_resume_inputs_from_persisted_capture(
            config,
            plan,
            job_id=job_id,
            sessions=sessions,
            cutoff=cutoff,
            budget=budget,
        )

    target_text = sessions[-1].isoformat()
    try:
        identity = _query_identity_reference_with_retry(
            query_identity_reference,
            target_text,
            max_retry_attempts=int(budget["max_retry_attempts"]),
            retry_backoff_seconds=float(budget["retry_backoff_seconds"]),
            live_progress_callback=live_progress_callback,
            stage_code="BUSINESS_RESET",
            stage_label="清理前核验：BaoStock 身份与全市场名录",
            timeout_seconds=float(budget["query_timeout_seconds"]),
            max_total_seconds=float(budget["max_identity_total_seconds"]),
            config=config,
            basic_rows_valid=_basic_cache_rows_valid,
            directory_rows_valid=_directory_cache_rows_valid,
        )
    except Exception as error:
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_PREFLIGHT_FAILED",
            "清理前BaoStock身份与动态证券名录预检失败；现有业务事实保持不变。",
            status=503,
        ) from error
    calls = identity.get("calls") if isinstance(identity, Mapping) else None
    basic = calls.get("stock_basic") if isinstance(calls, Mapping) else None
    daily_lists = calls.get("all_stock") if isinstance(calls, Mapping) else None
    target_list = (
        daily_lists.get(target_text) if isinstance(daily_lists, Mapping) else None
    )

    def identity_stage_summary(value: Any) -> str:
        if not isinstance(value, Mapping):
            return "MISSING"
        return "/".join(
            (
                str(value.get("status", "UNKNOWN")),
                f"complete={value.get('complete')}",
                f"code={value.get('query_error_code')}",
                f"local={value.get('local_error')}",
                f"rows={value.get('rows_seen', len(value.get('rows', ())))}",
            )
        )

    if (
        not isinstance(identity, Mapping)
        or identity.get("status") != "RESPONSE_RECEIVED"
        or identity.get("login_attempted") is not True
        or identity.get("logout_attempted") is not True
        or identity.get("logout_error_code") != "0"
        or not isinstance(basic, Mapping)
        or basic.get("status") != "RESPONSE_RECEIVED"
        or basic.get("complete") is not True
        or not isinstance(basic.get("response_fields"), list)
        or any(
            not isinstance(field, str) or not field
            for field in basic["response_fields"]
        )
        or len(set(basic["response_fields"])) != len(basic["response_fields"])
        or not {"code", "code_name", "ipoDate", "outDate", "type", "status"}.issubset(
            set(basic["response_fields"])
        )
        or not isinstance(basic.get("rows"), list)
        or not isinstance(target_list, Mapping)
        or target_list.get("status") != "RESPONSE_RECEIVED"
        or target_list.get("complete") is not True
        or not isinstance(target_list.get("response_fields"), list)
        or any(
            not isinstance(field, str) or not field
            for field in target_list["response_fields"]
        )
        or len(set(target_list["response_fields"]))
        != len(target_list["response_fields"])
        or not {"code", "code_name", "tradeStatus"}.issubset(
            set(target_list["response_fields"])
        )
        or not isinstance(target_list.get("rows"), list)
    ):
        identity_summary = (
            f"status={identity.get('status', 'UNKNOWN') if isinstance(identity, Mapping) else 'MISSING'}; "
            f"reason={str(identity.get('reason', ''))[:180] if isinstance(identity, Mapping) else ''}; "
            f"login={identity.get('login_error_code') if isinstance(identity, Mapping) else None}; "
            f"logout={identity.get('logout_error_code') if isinstance(identity, Mapping) else None}; "
            f"verified_capture={identity.get('verified_source_capture_id') if isinstance(identity, Mapping) else None}; "
            f"basic[{identity_stage_summary(basic)}]; "
            f"all_stock[{identity_stage_summary(target_list)}]"
        )
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_PREFLIGHT_INCOMPLETE",
            "BaoStock身份、基本资料或目标日名录未完整真实返回；"
            f"现有业务事实保持不变。{identity_summary}",
            status=503,
        )

    identity_completed_at = identity.get("request_completed_at")
    try:
        identity_completed = datetime.fromisoformat(identity_completed_at)
    except (TypeError, ValueError) as error:
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_CLOCK_INVALID",
            "BaoStock清理前身份目录响应时钟无效，原业务事实保留。",
            status=503,
        ) from error
    if identity_completed.tzinfo is None or identity_completed.utcoffset() is None:
        raise DataJobError(
            "RESET_BAOSTOCK_IDENTITY_CLOCK_INVALID",
            "BaoStock清理前身份目录响应时钟缺少时区，原业务事实保留。",
            status=503,
        )

    basic_by_symbol: dict[str, Mapping[str, Any]] = {}
    for row in basic["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "RESET_BAOSTOCK_BASIC_ROW_INVALID",
                "BaoStock基本资料行无效。",
                status=503,
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "RESET_BAOSTOCK_BASIC_CODE_INVALID",
                "BaoStock基本资料含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if row.get("type") not in _BAOSTOCK_KNOWN_SECURITY_TYPES:
            raise DataJobError(
                "RESET_BAOSTOCK_SECURITY_TYPE_UNKNOWN",
                f"BaoStock基本资料证券{symbol}类型缺失或不在已登记值域；不能从来源分母静默排除。",
                status=503,
            )
        if symbol in basic_by_symbol:
            raise DataJobError(
                "RESET_BAOSTOCK_BASIC_DUPLICATE",
                "BaoStock基本资料代码重复。",
                status=503,
            )
        basic_by_symbol[symbol] = row

    target_symbols: set[str] = set()
    target_trade_status_by_symbol: dict[str, str] = {}
    for row in target_list["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_LIST_ROW_INVALID",
                "BaoStock目标日名录行无效。",
                status=503,
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_CODE_INVALID",
                "BaoStock目标日名录含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if symbol in target_symbols:
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_LIST_DUPLICATE",
                "BaoStock目标日名录代码重复。",
                status=503,
            )
        target_symbols.add(symbol)
        trade_status = row.get("tradeStatus")
        if trade_status not in {"0", "1"}:
            raise DataJobError(
                "RESET_BAOSTOCK_TARGET_TRADE_STATUS_INVALID",
                f"BaoStock目标日名录证券{symbol}交易状态不是0/1。",
                status=503,
            )
        target_trade_status_by_symbol[symbol] = trade_status

    missing_basic_symbols = target_symbols - set(basic_by_symbol)
    if missing_basic_symbols:
        raise DataJobError(
            "RESET_BAOSTOCK_TARGET_BASIC_MISMATCH",
            "BaoStock目标日名录中的代码缺少对应基本资料："
            + ",".join(sorted(missing_basic_symbols)[:10]),
            status=503,
        )

    universe: list[str] = []
    basic_names: list[dict[str, str]] = []
    eligible_sessions_by_symbol: dict[str, tuple[date, ...]] = {}
    board_by_symbol: dict[str, str] = {}
    active_universe_at_target: set[str] = set()
    unsupported_board_symbols: list[str] = []
    source_type_stock_count = 0
    known_nonstock_count = 0
    for symbol, row in sorted(basic_by_symbol.items()):
        if row["type"] != "1":
            known_nonstock_count += 1
            continue
        source_type_stock_count += 1
        board_identity = classify_baostock_board(symbol)
        if board_identity is None:
            raise DataJobError(
                "RESET_BAOSTOCK_BOARD_IDENTITY_UNKNOWN",
                f"BaoStock证券{symbol}无法分类板别；现有业务事实保持不变。",
                status=503,
            )
        if board_identity[1] not in _BAOSTOCK_SOURCE_BOARDS:
            unsupported_board_symbols.append(symbol)
            continue
        try:
            ipo_date = parse_baostock_optional_date(row["ipoDate"])
            out_date = parse_baostock_optional_date(row.get("outDate"))
            if ipo_date is None:
                raise ValueError("ipoDate不得为空")
        except (KeyError, TypeError, ValueError) as error:
            raise DataJobError(
                "RESET_BAOSTOCK_LISTING_DATE_INVALID",
                f"BaoStock基本资料证券{symbol}的上市区间无效；现有业务事实保持不变。",
                status=503,
            ) from error
        if out_date is not None and ipo_date > out_date:
            raise DataJobError(
                "RESET_BAOSTOCK_LISTING_INTERVAL_CONFLICT",
                f"BaoStock基本资料证券{symbol}上市日晚于退市日；现有业务事实保持不变。",
                status=503,
            )
        eligible = tuple(
            session
            for session in sessions
            if session >= ipo_date and (out_date is None or session < out_date)
        )
        if not eligible:
            continue
        display_name = row.get("code_name")
        if not isinstance(display_name, str) or not display_name.strip():
            raise DataJobError(
                "RESET_BAOSTOCK_NAME_MISSING",
                f"BaoStock基本资料证券{symbol}缺少名称。",
                status=503,
            )
        universe.append(symbol)
        eligible_sessions_by_symbol[symbol] = eligible
        board_by_symbol[symbol] = board_identity[1]
        basic_names.append({"code": symbol.lower(), "code_name": display_name.strip()})
        if sessions[-1] in eligible:
            active_universe_at_target.add(symbol)
    if not universe:
        raise DataJobError(
            "RESET_BAOSTOCK_UNIVERSE_EMPTY",
            "BaoStock类型、上市区间与目标日名录交集为空；现有业务事实保持不变。",
            status=503,
        )
    board_counts: dict[str, int] = {}
    for board in board_by_symbol.values():
        board_counts[board] = board_counts.get(board, 0) + 1
    identity_scope = {
        "basic_rows_received": len(basic["rows"]),
        "basic_codes_normalized": len(basic_by_symbol),
        "target_rows_received": len(target_list["rows"]),
        "target_codes_normalized": len(target_symbols),
        "source_type_stock_count": source_type_stock_count,
        "known_nonstock_count": known_nonstock_count,
        "source_candidate_count": len(universe),
        "unsupported_board_count": len(unsupported_board_symbols),
        "unsupported_board_symbols": tuple(unsupported_board_symbols),
        "board_counts": board_counts,
    }
    target_stock_symbols = {
        symbol
        for symbol in target_symbols
        if symbol in basic_by_symbol
        and basic_by_symbol[symbol].get("type") == "1"
        and classify_baostock_board(symbol) is not None
        and classify_baostock_board(symbol)[1] in _BAOSTOCK_SOURCE_BOARDS
    }
    if target_stock_symbols != active_universe_at_target:
        raise DataJobError(
            "RESET_BAOSTOCK_TARGET_UNIVERSE_MISMATCH",
            "BaoStock截止日all-stock名录与基本资料有效type=1上市证券总体不一致；现有业务事实保持不变。",
            status=503,
        )

    max_api_calls = int(budget["max_api_calls_per_batch"])
    max_login_batches = int(budget["max_login_batches"])
    identity_login_batches = int(identity.get("login_attempted") is True)
    identity_api_calls = 2
    probe_symbols = tuple(
        symbol
        for symbol in universe
        if symbol in active_universe_at_target
        and target_trade_status_by_symbol.get(symbol) == "1"
    )[: min(3, max_api_calls)]
    if not probe_symbols:
        raise DataJobError(
            "RESET_BAOSTOCK_PRICE_PROBE_UNAVAILABLE",
            "清理前没有可用于双坐标行情验证的目标日交易证券；现有业务事实保持不变。",
            status=503,
        )
    probe_login_batches = 2
    required_price_login_batches = 2 * (
        (len(universe) + max_api_calls - 1) // max_api_calls
    )
    planned_price_api_calls = 2 * len(universe)
    planned_total_api_calls = (
        identity_api_calls + 2 * len(probe_symbols) + planned_price_api_calls
    )
    planned_total_login_batches = (
        identity_login_batches + probe_login_batches + required_price_login_batches
    )
    effective_total_api_budget = max_login_batches * max_api_calls
    if (
        identity_login_batches != 1
        or planned_total_login_batches > max_login_batches
        or planned_total_api_calls > effective_total_api_budget
    ):
        raise DataJobError(
            "RESET_BAOSTOCK_REQUEST_BUDGET_EXCEEDED",
            "身份目录后完整RAW/QFQ捕获超出runtime请求预算，尚未清理原业务事实。",
            status=409,
        )
    if callable(live_progress_callback):
        live_progress_callback(
            {
                "stage_code": "BUSINESS_RESET",
                "stage_label": "清理前核验：BaoStock 双坐标行情探针",
                "phase": "FETCHING",
            }
        )
    try:
        probe = fetch_baostock_price_window(
            probe_symbols,
            (sessions[-1],),
            cutoff=cutoff,
            units=documented_units,
            max_api_calls_per_batch=max_api_calls,
            max_login_batches=probe_login_batches
            * (int(budget["max_retry_attempts"]) + 1),
            query_timeout_seconds=float(budget["query_timeout_seconds"]),
            max_history_session_count=int(budget["max_history_session_count"]),
            max_retry_attempts=int(budget["max_retry_attempts"]),
            retry_backoff_seconds=float(budget["retry_backoff_seconds"]),
            config=config,
        )
    except BaoStockDailyJobError as error:
        raise DataJobError(
            "RESET_BAOSTOCK_PRICE_PREFLIGHT_FAILED",
            "清理前BaoStock双坐标行情验证异常；现有业务事实保持不变。",
            status=503,
        ) from error
    valid_probe = any(
        record.raw_observation is not None
        and record.qfq_observation is not None
        and all(
            getattr(observation, field).quality == "OBSERVED"
            for observation in (record.raw_observation, record.qfq_observation)
            for field in ("open", "high", "low", "close", "volume", "amount")
        )
        for record in probe.get("records", ())
    )
    if (
        probe.get("status") != "COMPLETED"
        or probe.get("source_network_called") is not True
        or not valid_probe
    ):
        raise DataJobError(
            "RESET_BAOSTOCK_PRICE_PREFLIGHT_FAILED",
            "清理前未能验证BaoStock目标日RAW/QFQ价格和量额字段；现有业务事实保持不变。",
            status=503,
        )
    preflight_login_batches = int(probe.get("login_budget_batches", 0))
    price_preflight = {
        "mode": "IDENTITY_AND_PRICE_PROBE",
        "status": "IDENTITY_AND_PRICE_PROBE_COMPLETE",
        "completion_status": "IDENTITY_AND_PRICE_PROBE_COMPLETE",
        "identity_requests_performed": True,
        "price_requests_performed": True,
        "source_network_called": True,
        "requested_symbols": len(universe),
        "target_sessions": [session.isoformat() for session in sessions],
        "price_api_calls": int(probe.get("api_calls", 0)),
        "planned_price_api_calls": planned_price_api_calls,
        "identity_api_calls": identity_api_calls,
        "planned_total_api_calls": planned_total_api_calls,
        "identity_login_batches": identity_login_batches,
        "price_login_batches": preflight_login_batches,
        "planned_initial_price_login_batches": required_price_login_batches,
        "planned_total_login_batches": planned_total_login_batches,
        "max_login_batches": max_login_batches,
        "max_api_calls_per_batch": max_api_calls,
        "effective_total_api_budget": effective_total_api_budget,
        "effective_price_retry_attempts": 0,
        "full_capture_deferred_until_after_clear": True,
        "source_requests_repeated_after_clear": True,
    }
    if callable(live_progress_callback):
        live_progress_callback(
            {
                "stage_code": "BUSINESS_RESET",
                "stage_label": "清理前核验：TDX 行业 / GN 概念成员来源",
                "phase": "FETCHING",
            }
        )
    try:
        remote_config = dict(config)
        remote_policy = dict(source_policy)
        remote_policy["configured_tdx_source_roots"] = []
        remote_config["source_policy"] = remote_policy
        remote = fetch_remote_sector_files(remote_config)
        validate_remote_sector_files(remote)
        inputs = remote_sector_source_inputs(host=remote.host, files=remote.files)
        parse_outcome = parse_remote_sector_source_inputs_with_status(
            inputs,
            observed_at=datetime.now(ZoneInfo("Asia/Shanghai")),
        )
        snapshots = parse_outcome.snapshots
        if parse_outcome.rejected_sources or {
            item.source_kind for item in snapshots
        } != {"TDX_TDXHY_CFG", "TDX_INFOHARBOR_BLOCK_DAT"}:
            raise ValueError("行业与GN概念来源未同时闭合")
        _validate_limits(snapshots)
    except Exception as error:
        raise DataJobError(
            "RESET_SECTOR_SOURCE_PREFLIGHT_FAILED",
            "清理前无法在线只读验证完整行业与GN概念成员来源；现有业务事实保持不变。",
            status=503,
        ) from error
    sector_file_fingerprint = {
        relative: {
            "size_bytes": evidence.size_bytes,
            "sha256": hashlib.sha256(evidence.raw).hexdigest(),
        }
        for relative, evidence in sorted(inputs.files.items())
    }
    from stock_a.storage.postgres.baostock_price_facts import (
        paired_baostock_capture_uuid,
    )

    capture_uuid = paired_baostock_capture_uuid(sessions[0], sessions[-1], universe)
    fingerprint_material = {
        "contract": "STOCK_A_RESET_BAOSTOCK_IDENTITY_PREFLIGHT_R1",
        "target_sessions": [session.isoformat() for session in sessions],
        "source_symbols": universe,
        "board_counts": board_counts,
        "identity_scope": identity_scope,
        "eligible_sessions_by_symbol": {
            symbol: [session.isoformat() for session in eligible]
            for symbol, eligible in sorted(eligible_sessions_by_symbol.items())
        },
        "identity_target_session": target_text,
        "capture_uuid": str(capture_uuid),
        "identity_api_calls": price_preflight["identity_api_calls"],
        "planned_price_api_calls": price_preflight["planned_price_api_calls"],
        "planned_total_api_calls": price_preflight["planned_total_api_calls"],
        "planned_total_login_batches": price_preflight["planned_total_login_batches"],
        "sector_parse_contract": snapshots[0].parse_contract_version,
        "sector_sources": sector_file_fingerprint,
    }
    preflight_fingerprint = hashlib.sha256(
        json.dumps(
            fingerprint_material,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    if (
        expected_preflight_fingerprint is not None
        and preflight_fingerprint != expected_preflight_fingerprint
    ):
        raise DataJobError(
            "RESET_INPUT_IDENTITY_CHANGED",
            "恢复任务时BaoStock身份股票池、有效上市窗或TDX成员来源已改变，拒绝使用旧预览。",
            status=409,
        )
    return {
        "identity_snapshot": identity,
        "source_symbols": tuple(universe),
        "eligible_sessions_by_symbol": eligible_sessions_by_symbol,
        "board_by_symbol": board_by_symbol,
        "board_counts": board_counts,
        "identity_scope": identity_scope,
        "basic_names": tuple(basic_names),
        "price_preflight": price_preflight,
        "capture_uuid": capture_uuid,
        "price_preflight_symbols": tuple(universe),
        "preflight_login_batches": preflight_login_batches,
        "price_preflight_sessions": sessions,
        "sector_snapshots": tuple(snapshots),
        "sector_source_root": inputs.root,
        "sector_source_fingerprint": sector_file_fingerprint,
        "preflight_fingerprint": preflight_fingerprint,
        "preflight_status": "COMPLETE_BEFORE_DELETE",
        "source_request_performed": True,
    }


def _execute_derived_cleanup(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    begin_callback: Any,
) -> dict[str, Any]:
    preview = plan.get("cleanup_preview")
    if not isinstance(preview, Mapping) or preview.get("complete") is not True:
        raise DataJobError(
            "DATA_JOB_CLEANUP_PREVIEW_REQUIRED",
            "精确清理预检缺失或不完整；未执行清理。",
            status=409,
        )
    derived_mods = list(plan.get("base_modules") or ()) + list(
        plan.get("research_modules") or ()
    )
    if preview.get("multi_module") is True or len(derived_mods) != 1:
        raise DataJobError(
            "DATA_JOB_CLEANUP_SCOPE_INVALID",
            "派生清理仅允许单模块内部精确维护，不支持多模块批量清除。",
            status=409,
        )
    module = derived_mods[0]
    targets = tuple(
        date.fromisoformat(item)
        for item in plan.get("module_output_sessions", {}).get(module, ())
    )
    affected_tables = set(preview.get("affected_tables", ()))
    progress_tables = set(preview.get("progress_tables") or affected_tables)
    target_set = set(targets)
    units = [
        unit
        for unit in plan["stage_units"]
        if unit["target_session"] in target_set
        and unit["business_table"] in progress_tables
    ]
    expected_rule_slices = (
        len(plan.get("formal_cohort_rule_ids") or ())
        if module == "FORMAL_COHORT"
        else 1
    )
    if (
        not targets
        or not progress_tables
        or len(units) != len(targets) * len(progress_tables) * expected_rule_slices
    ):
        raise DataJobError(
            "DATA_JOB_CLEANUP_PLAN_MISMATCH",
            "清理预览与当前任务进度单元不一致；未执行清理。",
            status=409,
        )
    begin_callback(job_id=job_id, units=units)
    result = data_job_pg.clear_derived_module(
        config,
        module,
        targets,
        date.fromisoformat(plan["research_cutoff"]),
        expected_preview_key=preview.get("preview_key"),
        current_job_id=job_id,
        formal_cohort_rule_ids=(
            plan.get("formal_cohort_rule_ids") if module == "FORMAL_COHORT" else None
        ),
    )
    deleted = result.get("deleted_rows_by_session", {})
    deleted_by_rule = result.get("deleted_rows_by_rule_session", {})
    for unit in units:
        session = unit["target_session"].isoformat()
        table = unit["business_table"]
        rule_id = unit.get("formal_cohort_rule_id")
        deleted_rows = int(
            deleted_by_rule.get(session, {}).get(str(rule_id), {}).get(table, 0)
            if rule_id
            else deleted.get(session, {}).get(table, 0)
        )
        data_job_pg.mark_progress_cleared(
            config,
            job_id=job_id,
            stage_code=unit["stage_code"],
            target_session=unit["target_session"],
            business_table=table,
            deleted_rows=deleted_rows,
            rule_ids=(
                (str(unit["formal_cohort_rule_id"]),)
                if unit.get("formal_cohort_rule_id")
                else None
            ),
        )
    return result


def _persist_sector_membership_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    progress_callback: Any,
    begin_callback: Any,
    prepared_snapshots: Sequence[Any] | Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    if "TDX_SECTOR_MEMBERS" not in set(plan.get("source_modules", ())):
        return None
    units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not units:
        return None
    begin_callback(job_id=job_id, units=units)
    from stock_a.application.tdx_sector_members import (
        read_tdx_sector_source_snapshot_catalog,
        refresh_remote_tdx_sector_members,
    )
    from stock_a.storage.postgres.tdx_sector_members import (
        persist_sector_source_snapshots,
    )

    tdx_target_day = date.fromisoformat(plan["target_session"])
    tdx_cutoff_day = date.fromisoformat(plan["research_cutoff"])

    def _invalidate_tdx_revision_in_tx(cursor: Any) -> dict[str, Any]:
        return data_job_pg.invalidate_sector_derived_for_tdx_revision_in_cursor(
            cursor,
            target_session=tdx_target_day,
            cutoff=tdx_cutoff_day,
            current_job_id=job_id,
        )

    if prepared_snapshots is None:
        result = refresh_remote_tdx_sector_members(
            dict(config),
            validate_only=False,
            on_inserted_in_transaction=_invalidate_tdx_revision_in_tx,
            observation_day=tdx_target_day.isoformat(),
            bypass_cache=(plan.get("operation") == "RECOMPUTE"),
        )
    elif isinstance(prepared_snapshots, Mapping) and isinstance(
        prepared_snapshots.get("reuse_existing_snapshot_ids"), Mapping
    ):
        snapshot_ids = prepared_snapshots["reuse_existing_snapshot_ids"]
        if (
            set(snapshot_ids) != {"INDUSTRY", "CONCEPT"}
            or any(
                type(value) is not int or value <= 0 for value in snapshot_ids.values()
            )
            or snapshot_ids["INDUSTRY"] == snapshot_ids["CONCEPT"]
        ):
            raise DataJobError(
                "SECTOR_REUSE_SNAPSHOT_IDS_INVALID",
                "复用行业/GN来源快照必须提供一对不同的正整数PG身份。",
                status=409,
            )
        catalog = read_tdx_sector_source_snapshot_catalog(dict(config))
        catalog_by_id = {
            int(item["snapshot_id"]): item
            for item in catalog.get("snapshots", ())
            if isinstance(item, Mapping) and type(item.get("snapshot_id")) is int
        }
        source_kind = {
            "INDUSTRY": "TDX_TDXHY_CFG",
            "CONCEPT": "TDX_INFOHARBOR_BLOCK_DAT",
        }
        snapshots = []
        independent_readback: dict[str, dict[str, int]] = {}
        for kind in ("INDUSTRY", "CONCEPT"):
            snapshot = catalog_by_id.get(snapshot_ids[kind])
            if (
                not isinstance(snapshot, Mapping)
                or snapshot.get("source_kind") != source_kind[kind]
                or int(snapshot.get("catalog_rows", 0)) <= 0
                or int(snapshot.get("member_rows", 0)) <= 0
                or int(snapshot.get("invalid_membership_quality_rows", 0)) != 0
            ):
                raise DataJobError(
                    "SECTOR_REUSE_SNAPSHOT_READBACK_INCOMPLETE",
                    f"复用的{kind}行业/GN快照未通过独立PG目录与成员行读回。",
                    status=409,
                )
            snapshots.append(dict(snapshot))
            independent_readback[str(snapshot_ids[kind])] = {
                "catalog_rows": int(snapshot["catalog_rows"]),
                "member_rows": int(snapshot["member_rows"]),
            }
        # 核对同次观察配对一致性，并防止历史已受损快照（目录或成员行少于历史独立读回记录）被复用洗白为完成。
        if snapshots[0].get("observed_at") != snapshots[1].get("observed_at"):
            raise DataJobError(
                "SECTOR_REUSE_SNAPSHOT_PAIR_MISMATCH",
                "复用的行业与GN快照不是同一次来源观察配对，拒绝静默替换。",
                status=409,
            )
        actual_pair_catalog = sum(int(s["catalog_rows"]) for s in snapshots)
        actual_pair_members = sum(int(s["member_rows"]) for s in snapshots)
        from stock_a.storage.postgres import source_raw as _sr_tdx_reuse

        with _sr_tdx_reuse._transaction(
            config, write=False, statement_timeout_ms=5000
        ) as (_, _rcur, _):
            _rcur.execute(
                """SELECT business_table, max(expected_rows)::bigint
                   FROM stock.data_job_progress
                   WHERE stage_code='SOURCE_SECTOR_MEMBERS'
                     AND industry_snapshot_id=%s
                     AND concept_snapshot_id=%s
                     AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND expected_rows IS NOT NULL
                     AND expected_rows > 0
                   GROUP BY business_table""",
                (snapshot_ids["INDUSTRY"], snapshot_ids["CONCEPT"]),
            )
            hist_expected = {str(r[0]): int(r[1]) for r in _rcur.fetchall()}
        if actual_pair_catalog < hist_expected.get(
            "stock.tdx_sector_catalog", 0
        ) or actual_pair_members < hist_expected.get("stock.tdx_sector_members", 0):
            raise DataJobError(
                "SECTOR_REUSE_SNAPSHOT_DAMAGED",
                "复用的历史行业/GN快照目录或成员行已受损且不可用当前远端伪造历史，保留未完成。",
                status=409,
            )
        result = {
            "status": "IDEMPOTENT_ZERO_WRITE",
            "snapshots": snapshots,
            "source_root": "PG_EXISTING_TDX_SOURCE_SNAPSHOTS",
            "source_modified": False,
            "source_downloaded": False,
            "source_files_persisted_to_disk": False,
            "tdx_install_modified": False,
            "write_summary": {
                "status": "IDEMPOTENT_READBACK",
                "independent_readback": independent_readback,
            },
        }
    else:
        persisted = persist_sector_source_snapshots(
            dict(config),
            prepared_snapshots,
            on_inserted_in_transaction=_invalidate_tdx_revision_in_tx,
        )
        result = {
            **persisted,
            "source_root": "TDX_REMOTE_PREVALIDATED_IN_MEMORY",
            "source_modified": False,
            "source_downloaded": True,
            "source_files_persisted_to_disk": False,
            "tdx_install_modified": False,
        }
    snapshots = result.get("snapshots", ())
    snapshot_ids = {
        "INDUSTRY": next(
            (
                int(item["snapshot_id"])
                for item in snapshots
                if item.get("source_kind") == "TDX_TDXHY_CFG"
            ),
            None,
        ),
        "CONCEPT": next(
            (
                int(item["snapshot_id"])
                for item in snapshots
                if item.get("source_kind") == "TDX_INFOHARBOR_BLOCK_DAT"
            ),
            None,
        ),
    }
    if any(value is None for value in snapshot_ids.values()):
        raise DataJobError(
            "SECTOR_SOURCE_SNAPSHOT_PAIR_INCOMPLETE",
            "行业与GN概念成员源快照没有在同一生产批次中闭合。",
            status=409,
        )
    if isinstance(plan, dict):
        old_sector_reason = plan.get("sector_snapshot_pair", {}).get("reason_code")
        stored_prev_snaps: dict[date, dict[str, int]] = {}
        transition_pairs = plan.get("sector_transition_pairs")
        if isinstance(plan.get("sector_snapshot_ids_by_session"), dict) and isinstance(
            transition_pairs, Mapping
        ):
            from stock_a.storage.postgres.sector_pulse_facts import (
                read_stored_sector_pulse_snapshots_by_session,
            )

            prev_days = [
                date.fromisoformat(prev_text)
                for prev_text in transition_pairs.values()
                if isinstance(prev_text, str) and prev_text
            ]
            stored_prev_snaps = (
                read_stored_sector_pulse_snapshots_by_session(
                    config, sessions=prev_days
                )
                if prev_days
                else {}
            )
        _update_plan_sector_snapshots_after_membership_stage(
            plan,
            snapshot_ids=snapshot_ids,
            units=units,
            stored_prev_snaps=stored_prev_snaps,
        )
        plan["sector_snapshot_pair"] = {
            "status": "AVAILABLE",
            "snapshot_ids": snapshot_ids,
            "source_kinds": {
                "INDUSTRY": "TDX_TDXHY_CFG",
                "CONCEPT": "TDX_INFOHARBOR_BLOCK_DAT",
            },
            "research_mode": "NON_PIT_RETROSPECTIVE_CURRENT_SNAPSHOT",
        }
        for unit in plan.get("stage_units", ()):
            if (
                unit.get("stage_code") in {"SECTOR_PULSE", "SECTOR_TRANSITION"}
                and unit.get("status") == "NOT_COMPUTED"
                and (
                    unit.get("error_code") == old_sector_reason
                    or str(unit.get("error_code") or "").startswith("SECTOR_SNAPSHOT")
                )
            ):
                unit.update(
                    {"status": "NOT_STARTED", "error_code": None, "error_message": None}
                )
        plan["unplanned_producers"] = [
            item
            for item in plan.get("unplanned_producers", ())
            if item.get("stage_code") != "SECTOR_PULSE"
        ]
    write_summary = result.get("write_summary", {})
    if not isinstance(write_summary, Mapping):
        write_summary = {}
    readback = result.get(
        "independent_readback",
        write_summary.get("independent_readback", {}),
    )
    if not isinstance(readback, Mapping):
        raise DataJobError(
            "SECTOR_SOURCE_READBACK_UNAVAILABLE",
            "行业与GN概念成员源缺少独立PG读回。",
            status=409,
        )
    catalog_rows = 0
    member_rows = 0
    for snapshot_id in snapshot_ids.values():
        counts = readback.get(str(snapshot_id), {})
        if not isinstance(counts, Mapping):
            raise DataJobError(
                "SECTOR_SOURCE_READBACK_INCOMPLETE",
                "行业或GN概念成员源缺少精确快照读回计数。",
                status=409,
            )
        catalog_rows += int(counts.get("catalog_rows", 0))
        member_rows += int(counts.get("member_rows", 0))
    table_counts = {
        "stock.tdx_sector_source_snapshots": len(snapshot_ids),
        "stock.tdx_sector_catalog": catalog_rows,
        "stock.tdx_sector_members": member_rows,
    }
    persistence = write_summary or result
    for unit in units:
        table = unit["business_table"]
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_SECTOR_MEMBERS",
            target_session=unit["target_session"],
            business_table=table,
            source_capture_id=None,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=table_counts[table],
            inserted_rows=int(
                persistence.get(
                    {
                        "stock.tdx_sector_source_snapshots": "inserted_snapshot_rows",
                        "stock.tdx_sector_catalog": "inserted_catalog_rows",
                        "stock.tdx_sector_members": "inserted_member_rows",
                    }[table],
                    0,
                )
            ),
            quality_status="COMPLETE_NON_PIT_CURRENT_MEMBERSHIP",
            no_change=(
                persistence.get("status") == "IDEMPOTENT_READBACK"
                or result.get("status") in {"IDEMPOTENT_ZERO_WRITE", "VALIDATED_ONLY"}
            ),
            producer_version="STOCK_A_TDX_SECTOR_SOURCE_MEMBERS_R1",
            sector_snapshot_ids=snapshot_ids,
        )
    return {**result, "sector_snapshot_ids": snapshot_ids}


def _baostock_universe_from_identity(
    identity: Mapping[str, Any],
    sessions: Sequence[date],
) -> dict[str, Any]:
    """按一次BaoStock基本资料与目标日名录构造动态股票有效窗口。"""
    from stock_a.sources.baostock.identity import (
        classify_baostock_board,
        normalize_baostock_symbol,
        parse_baostock_optional_date,
    )

    if not sessions:
        raise DataJobError(
            "BAOSTOCK_SESSION_WINDOW_EMPTY", "BaoStock股票池缺少官方会话范围。"
        )
    target_text = sessions[-1].isoformat()
    calls = identity.get("calls")
    basic = calls.get("stock_basic") if isinstance(calls, Mapping) else None
    all_stock = calls.get("all_stock") if isinstance(calls, Mapping) else None
    target_list = all_stock.get(target_text) if isinstance(all_stock, Mapping) else None
    session_ok = (
        identity.get("from_local_cache") is True
        and identity.get("login_attempted") is False
        and int(identity.get("query_calls") or 0) == 0
    ) or (
        identity.get("login_attempted") is True
        and identity.get("logout_attempted") is True
        and identity.get("logout_error_code") == "0"
    )
    if (
        identity.get("status") != "RESPONSE_RECEIVED"
        or not session_ok
        or not isinstance(basic, Mapping)
        or basic.get("status") != "RESPONSE_RECEIVED"
        or basic.get("complete") is not True
        or not isinstance(basic.get("response_fields"), list)
        or any(
            not isinstance(field, str) or not field
            for field in basic["response_fields"]
        )
        or len(set(basic["response_fields"])) != len(basic["response_fields"])
        or not {"code", "code_name", "ipoDate", "outDate", "type", "status"}.issubset(
            set(basic["response_fields"])
        )
        or not isinstance(basic.get("rows"), list)
        or not isinstance(target_list, Mapping)
        or target_list.get("status") != "RESPONSE_RECEIVED"
        or target_list.get("complete") is not True
        or not isinstance(target_list.get("response_fields"), list)
        or any(
            not isinstance(field, str) or not field
            for field in target_list["response_fields"]
        )
        or len(set(target_list["response_fields"]))
        != len(target_list["response_fields"])
        or not {"code", "code_name"}.issubset(set(target_list["response_fields"]))
        or not isinstance(target_list.get("rows"), list)
    ):
        raise DataJobError(
            "BAOSTOCK_IDENTITY_UNIVERSE_INCOMPLETE",
            "BaoStock基本资料或目标日all-stock响应未通过完整性核验。",
            status=503,
        )
    basic_by_symbol: dict[str, Mapping[str, Any]] = {}
    for row in basic["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "BAOSTOCK_BASIC_ROW_INVALID", "BaoStock基本资料包含非法行。", status=503
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "BAOSTOCK_BASIC_CODE_INVALID",
                "BaoStock基本资料含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if row.get("type") not in _BAOSTOCK_KNOWN_SECURITY_TYPES:
            raise DataJobError(
                "BAOSTOCK_SECURITY_TYPE_UNKNOWN",
                f"BaoStock基本资料证券{symbol}类型缺失或不在已登记值域；不能从来源分母静默排除。",
                status=503,
            )
        if symbol in basic_by_symbol:
            raise DataJobError(
                "BAOSTOCK_BASIC_DUPLICATE", "BaoStock基本资料证券代码重复。", status=503
            )
        basic_by_symbol[symbol] = row
    target_symbols: set[str] = set()
    for row in target_list["rows"]:
        if not isinstance(row, Mapping):
            raise DataJobError(
                "BAOSTOCK_TARGET_LIST_ROW_INVALID",
                "BaoStock目标日名录包含非法行。",
                status=503,
            )
        symbol = normalize_baostock_symbol(row.get("code"))
        if symbol is None:
            raise DataJobError(
                "BAOSTOCK_TARGET_CODE_INVALID",
                "BaoStock目标日名录含无法规范化的来源代码；不能静默缩小身份分母。",
                status=503,
            )
        if symbol in target_symbols:
            raise DataJobError(
                "BAOSTOCK_TARGET_LIST_DUPLICATE",
                "BaoStock目标日名录证券代码重复。",
                status=503,
            )
        target_symbols.add(symbol)

    missing_basic_symbols = target_symbols - set(basic_by_symbol)
    if missing_basic_symbols:
        raise DataJobError(
            "BAOSTOCK_TARGET_BASIC_MISMATCH",
            "BaoStock目标日名录中的代码缺少对应基本资料："
            + ",".join(sorted(missing_basic_symbols)[:10]),
            status=503,
        )

    symbols: list[str] = []
    eligible: dict[str, tuple[date, ...]] = {}
    boards: dict[str, str] = {}
    names: list[dict[str, str]] = []
    active_at_target: set[str] = set()
    unsupported_board_symbols: list[str] = []
    source_type_stock_count = 0
    known_nonstock_count = 0
    for symbol, row in sorted(basic_by_symbol.items()):
        if row["type"] != "1":
            known_nonstock_count += 1
            continue
        source_type_stock_count += 1
        board_identity = classify_baostock_board(symbol)
        if board_identity is None:
            raise DataJobError(
                "BAOSTOCK_BOARD_IDENTITY_UNKNOWN",
                f"BaoStock证券{symbol}无法分类板别；不能静默缩小来源分母。",
                status=503,
            )
        if board_identity[1] not in _BAOSTOCK_SOURCE_BOARDS:
            unsupported_board_symbols.append(symbol)
            continue
        try:
            ipo_date = parse_baostock_optional_date(row["ipoDate"])
            out_date = parse_baostock_optional_date(row.get("outDate"))
            if ipo_date is None:
                raise ValueError("ipoDate不得为空")
        except (KeyError, TypeError, ValueError) as error:
            raise DataJobError(
                "BAOSTOCK_LISTING_DATE_INVALID",
                f"BaoStock证券{symbol}上市区间日期无效。",
                status=503,
            ) from error
        if out_date is not None and ipo_date > out_date:
            raise DataJobError(
                "BAOSTOCK_LISTING_INTERVAL_CONFLICT",
                f"BaoStock证券{symbol}上市日晚于退市日。",
                status=503,
            )
        window = tuple(
            day
            for day in sessions
            if day >= ipo_date and (out_date is None or day < out_date)
        )
        if not window:
            continue
        name = row.get("code_name")
        if not isinstance(name, str) or not name.strip():
            raise DataJobError(
                "BAOSTOCK_BASIC_NAME_MISSING",
                f"BaoStock证券{symbol}缺少code_name。",
                status=503,
            )
        symbols.append(symbol)
        eligible[symbol] = window
        boards[symbol] = board_identity[1]
        names.append({"code": symbol.lower(), "code_name": name.strip()})
        if sessions[-1] in window:
            active_at_target.add(symbol)
    target_stock_symbols = {
        symbol
        for symbol in target_symbols
        if symbol in basic_by_symbol
        and basic_by_symbol[symbol]["type"] == "1"
        and classify_baostock_board(symbol) is not None
        and classify_baostock_board(symbol)[1] in _BAOSTOCK_SOURCE_BOARDS
    }
    if not symbols or target_stock_symbols != active_at_target:
        raise DataJobError(
            "BAOSTOCK_TARGET_LIST_CROSSCHECK_FAILED",
            "BaoStock截止日all-stock名录与基本资料有效type=1上市证券总体不一致。",
            status=503,
        )
    board_counts: dict[str, int] = {}
    for board in boards.values():
        board_counts[board] = board_counts.get(board, 0) + 1
    return {
        "source_symbols": tuple(symbols),
        "eligible_sessions_by_symbol": eligible,
        "board_by_symbol": boards,
        "board_counts": board_counts,
        "basic_names": tuple(names),
        "target_symbols": target_symbols,
        "identity_scope": {
            "basic_rows_received": len(basic["rows"]),
            "basic_codes_normalized": len(basic_by_symbol),
            "target_rows_received": len(target_list["rows"]),
            "target_codes_normalized": len(target_symbols),
            "source_type_stock_count": source_type_stock_count,
            "known_nonstock_count": known_nonstock_count,
            "source_candidate_count": len(symbols),
            "unsupported_board_count": len(unsupported_board_symbols),
            "unsupported_board_symbols": tuple(unsupported_board_symbols),
            "board_counts": board_counts,
        },
        "identity_snapshot": identity,
    }


def _allocate_baostock_aux_capture(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    stage_kind: str,
    range_start_session: date,
    range_end_session: date,
    requested_symbol_count: int,
    parser_contract: str,
) -> int:
    """为BaoStock主资料/名录或参考指数来源阶段幂等分配真实source_capture_id。"""
    from datetime import datetime, timezone

    from stock_a.sources.baostock.evidence import _UNITS as documented_units
    from stock_a.storage.postgres.source_raw import _transaction as _raw_tx

    capture_uuid = uuid5(
        NAMESPACE_URL,
        f"stock_a:{stage_kind}:{job_id}:{range_start_session.isoformat()}:{range_end_session.isoformat()}",
    )
    started = datetime.now(timezone.utc)
    with _raw_tx(config, write=True, statement_timeout_ms=30000) as (_, cursor, _):
        cursor.execute(
            """SELECT capture_id FROM stock.source_captures
               WHERE capture_uuid = %s""",
            (capture_uuid,),
        )
        existing = cursor.fetchone()
        if existing is not None:
            return int(existing[0])
        cursor.execute(
            """INSERT INTO stock.source_captures
                 (provider, capture_uuid, range_start_session, range_end_session,
                  price_coordinates, parser_contract, read_started_at, validated_at,
                  source_available_at, source_time_quality, source_clock_role,
                  normalized_count, requested_symbol_count, unit_contract_version)
               VALUES ('BAOSTOCK', %s, %s, %s, %s, %s, %s, %s, NULL,
                       'NON_PIT_OBSERVED', %s, 0, %s, %s)
               ON CONFLICT (capture_uuid) WHERE capture_uuid IS NOT NULL DO NOTHING
               RETURNING capture_id""",
            (
                capture_uuid,
                range_start_session,
                range_end_session,
                ["RAW_UNADJUSTED"],
                parser_contract,
                started,
                started,
                f"BAOSTOCK_{stage_kind}_OBSERVED_AT_CAPTURE",
                max(1, int(requested_symbol_count)),
                documented_units.version,
            ),
        )
        row = cursor.fetchone()
        if row is not None:
            return int(row[0])
        cursor.execute(
            "SELECT capture_id FROM stock.source_captures WHERE capture_uuid = %s",
            (capture_uuid,),
        )
        readback = cursor.fetchone()
        if readback is None:
            raise DataJobError(
                "BAOSTOCK_AUX_CAPTURE_ALLOCATION_FAILED",
                f"{stage_kind} 来源捕获记录写入后无法读回。",
                status=500,
            )
        return int(readback[0])


def _selected_source_modules(plan: Mapping[str, Any]) -> set[str]:
    """解析Coordinator现役扁平source_modules及旧阶段测试/适配器嵌套选择格式。"""
    source_modules = plan.get("source_modules")
    if isinstance(source_modules, Sequence) and not isinstance(
        source_modules, (str, bytes)
    ):
        return {value for value in source_modules if isinstance(value, str)}
    selected = plan.get("selected_modules", ())
    if isinstance(selected, Mapping):
        nested = selected.get("source", ())
        if isinstance(nested, Sequence) and not isinstance(nested, (str, bytes)):
            return {value for value in nested if isinstance(value, str)}
    if isinstance(selected, Sequence) and not isinstance(selected, (str, bytes)):
        return set(selected).intersection(_ALL_SOURCE_MODULES)
    return set()


def _resolve_authorized_source_window(
    plan: Mapping[str, Any], *, module_code: str | None = None
) -> tuple[date, ...]:
    """统一解析现役授权来源窗口：若模块显式定义了精确输出窗口（含空集）则严格遵循，否则回退 raw_history_sessions/target。"""
    mod_map = plan.get("module_output_sessions")
    if module_code and isinstance(mod_map, Mapping) and module_code in mod_map:
        return tuple(
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in (mod_map.get(module_code) or ())
        )
    raw_sessions = tuple(
        date.fromisoformat(d) if isinstance(d, str) else d
        for d in plan.get("raw_history_sessions", ())
    )
    if raw_sessions:
        return raw_sessions
    target_val = plan.get("target_session")
    if isinstance(target_val, date):
        return (target_val,)
    if isinstance(target_val, str) and target_val:
        return (date.fromisoformat(target_val),)
    return ()


def _missing_baostock_market_index_sessions(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
) -> tuple[date, ...]:
    """返回合同启用参考指数在给定官方会话中实际缺失的日期键集合。"""
    from pathlib import Path

    from stock_a.contracts.loader import load_market_reference_indices_contract
    from stock_a.storage.postgres import source_raw as _sr_idx

    ordered_sessions = tuple(sorted(set(sessions)))
    if not ordered_sessions:
        return ()
    cfg_root = config.get("paths", {}).get("configuration_root")
    if not cfg_root:
        return ordered_sessions
    index_contract = load_market_reference_indices_contract(Path(cfg_root))
    enabled_symbols = tuple(
        str(item["source_symbol"])
        for item in index_contract.get("indices", ())
        if item.get("enabled")
    )
    if not enabled_symbols:
        return ordered_sessions
    with _sr_idx._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cur,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            read_source_session_completeness_in_cursor,
        )
        from stock_a.storage.postgres.market_indices import (
            verify_market_index_source_in_cursor,
        )

        ledger = read_source_session_completeness_in_cursor(
            cur,
            source_domain="BAOSTOCK_MARKET_INDICES",
            sessions=ordered_sessions,
        )
        statuses = {
            day: rec["completeness_status"] == "COMPLETE"
            and rec["input_through_session"] <= ordered_sessions[-1]
            for day, rec in ledger.items()
            if rec["input_through_session"] is not None
        }
        remaining = [day for day in ordered_sessions if day not in statuses]
        if remaining:
            statuses.update(
                {
                    day: proof["complete"]
                    for day, proof in verify_market_index_source_in_cursor(
                        cur,
                        sessions=remaining,
                        enabled_symbols=enabled_symbols,
                        cutoff=ordered_sessions[-1],
                    ).items()
                }
            )
    return tuple(day for day in ordered_sessions if not statuses[day])


def _check_baostock_market_indices_complete(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
) -> bool:
    """按合同启用指数列表与授权官方会话键集合核验指数日线真实完整。"""
    if not sessions:
        return False
    return not _missing_baostock_market_index_sessions(config, sessions=sessions)


def _check_baostock_universe_complete(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    cutoff: date | None = None,
    exclude_job_id: UUID | None = None,
) -> dict[str, Any]:
    """按现役PG事实、来源捕获边界与完成证据独立核验BaoStock基本资料与逐日名录完整。"""
    from stock_a.storage.postgres import source_raw as _sr_univ
    from stock_a.storage.postgres.baostock_universe import (
        read_baostock_stock_basic_scope,
    )

    session_set = set(sessions)
    if not session_set:
        return {
            "basic_complete": False,
            "directory_complete": False,
            "directory_complete_by_day": {},
            "basic_capture_id": None,
            "basic_row_count": None,
            "directory_capture_ids": {},
            "directory_row_count": None,
        }
    window_end = max(session_set)
    effective_cutoff = cutoff if cutoff is not None else window_end
    complete_statuses = ("COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE")

    basic_ok = False
    basic_capture_id: int | None = None
    basic_row_count: int | None = None
    directory_ok = False
    directory_complete_by_day: dict[str, bool] = {
        d.isoformat(): False for d in sorted(session_set)
    }
    directory_capture_ids: dict[str, int] = {}
    directory_row_count: int | None = None

    with _sr_univ._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cur,
        _,
    ):
        # 1) 核验 stock.source_baostock_stock_basic：要求存在覆盖当前窗口末日的最新有效完成进度，
        #    且对应合法 BAOSTOCK 捕获在 PG 中实际读回行数严格等于 expected_rows（>0）。
        cur.execute(
            """SELECT p.status, p.completed_at, p.expected_rows, p.verified_rows,
                      p.source_capture_id, p.target_session,
                      c.provider, c.range_end_session
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               LEFT JOIN stock.source_captures c ON c.capture_id=p.source_capture_id
               WHERE p.stage_code='SOURCE_BAOSTOCK_UNIVERSE'
                 AND p.business_table='stock.source_baostock_stock_basic'
                 AND p.target_session<=%s
                 AND (%s::uuid IS NULL OR p.job_id<>%s::uuid)
                 AND NOT (
                     p.status IN ('NO_CHANGE', 'NOT_STARTED')
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
               ORDER BY COALESCE(p.updated_at, j.updated_at) DESC, p.job_id DESC
               LIMIT 1""",
            (effective_cutoff, exclude_job_id, exclude_job_id),
        )
        basic_prog = cur.fetchone()

        # 2) 核验 stock.source_baostock_session_directory：
        #    按单日当前合法 BAOSTOCK 捕获（每官方日必须恰好唯一捕获）核验逐日完成证据；
        #    同时兼容未被滚动替换的既有历史整窗累计完成记录，杜绝旧捕获总数下降误判或单日多捕获假完成。
        cur.execute(
            """SELECT d.session_date, d.source_capture_id, count(*)::bigint
               FROM stock.source_baostock_session_directory d
               JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
               WHERE d.session_date=ANY(%s::date[])
                 AND c.provider='BAOSTOCK'
                 AND c.range_start_session<=d.session_date
                 AND c.range_end_session>=d.session_date
                 AND c.range_end_session<=%s
               GROUP BY d.session_date, d.source_capture_id""",
            (sorted(session_set), effective_cutoff),
        )
        dir_day_rows = cur.fetchall()
        by_day_caps: dict[date, list[tuple[int, int]]] = {}
        involved_dir_caps: set[int] = set()
        for sess_d, cap_id_val, cnt_val in dir_day_rows:
            if sess_d is None or cap_id_val is None or int(cnt_val) <= 0:
                continue
            cap_int = int(cap_id_val)
            by_day_caps.setdefault(sess_d, []).append((cap_int, int(cnt_val)))
            involved_dir_caps.add(cap_int)

        if involved_dir_caps:
            cur.execute(
                """SELECT DISTINCT ON (p.target_session, p.source_capture_id)
                          p.target_session, p.status, p.completed_at,
                          p.expected_rows, p.verified_rows, p.source_capture_id
                   FROM stock.data_job_progress p
                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                   WHERE p.stage_code='SOURCE_BAOSTOCK_UNIVERSE'
                     AND p.business_table='stock.source_baostock_session_directory'
                     AND p.source_capture_id=ANY(%s::bigint[])
                     AND p.target_session<=%s
                     AND NOT (
                         p.status='NO_CHANGE'
                         AND p.completed_at IS NULL
                         AND p.expected_rows IS NULL
                     )
                   ORDER BY p.target_session, p.source_capture_id,
                            COALESCE(p.updated_at, j.updated_at) DESC,
                            p.job_id DESC""",
                (sorted(involved_dir_caps), effective_cutoff),
            )
            valid_per_day_prog: dict[tuple[date, int], int] = {}
            valid_window_prog_by_cap: dict[int, tuple[date, int]] = {}
            for (
                prog_session,
                prog_status,
                prog_completed_at,
                prog_expected,
                prog_verified,
                prog_cap_id,
            ) in cur.fetchall():
                if (
                    prog_status in complete_statuses
                    and prog_completed_at is not None
                    and prog_expected is not None
                    and int(prog_expected) > 0
                    and prog_verified == prog_expected
                    and prog_cap_id is not None
                ):
                    cap_int = int(prog_cap_id)
                    exp_int = int(prog_expected)
                    valid_per_day_prog[(prog_session, cap_int)] = exp_int
                    prev = valid_window_prog_by_cap.get(cap_int)
                    if prev is None or prog_session > prev[0]:
                        valid_window_prog_by_cap[cap_int] = (prog_session, exp_int)

            cap_window_verified_cache: dict[int, bool] = {}
            total_verified_rows = 0
            all_days_ok = True
            for sess_d in sorted(session_set):
                entries = by_day_caps.get(sess_d, ())
                if len(entries) != 1:
                    all_days_ok = False
                    continue
                cap_int, day_actual_cnt = entries[0]
                day_ok = False
                # 路径1：逐日完成证据精确匹配
                day_expected = valid_per_day_prog.get((sess_d, cap_int))
                if day_expected is not None and day_expected == day_actual_cnt:
                    day_ok = True
                else:
                    # 路径2：兼容未被滚动替换的既有历史整窗累计完成证据
                    win_info = valid_window_prog_by_cap.get(cap_int)
                    if win_info is not None and win_info[0] >= sess_d:
                        if cap_int not in cap_window_verified_cache:
                            prog_session, expected_total = win_info
                            cur.execute(
                                """SELECT count(*)::bigint
                                   FROM stock.source_baostock_session_directory d
                                   JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
                                   WHERE d.source_capture_id=%s
                                     AND d.session_date<=%s
                                     AND c.provider='BAOSTOCK'
                                     AND c.range_end_session<=%s""",
                                (cap_int, prog_session, effective_cutoff),
                            )
                            actual_total = int(cur.fetchone()[0])
                            cap_window_verified_cache[cap_int] = (
                                actual_total == expected_total
                            )
                        day_ok = cap_window_verified_cache[cap_int]
                directory_complete_by_day[sess_d.isoformat()] = day_ok
                if day_ok:
                    directory_capture_ids[sess_d.isoformat()] = cap_int
                    total_verified_rows += day_actual_cnt
                else:
                    all_days_ok = False

            if all_days_ok and len(directory_capture_ids) == len(session_set):
                directory_ok = True
                directory_row_count = total_verified_rows

    if basic_prog is not None:
        (
            b_status,
            b_completed_at,
            b_expected,
            b_verified,
            b_cap_id,
            b_target_session,
            b_provider,
            b_range_end,
        ) = basic_prog
        if (
            b_status in complete_statuses
            and b_completed_at is not None
            and b_expected is not None
            and int(b_expected) > 0
            and b_verified == b_expected
            and b_cap_id is not None
            and b_provider == "BAOSTOCK"
            and b_range_end is not None
            and b_range_end <= effective_cutoff
            and (b_range_end >= window_end or b_target_session >= window_end)
        ):
            actual_basic_rows = read_baostock_stock_basic_scope(
                config,
                source_capture_id=int(b_cap_id),
                cutoff=effective_cutoff,
            )
            if len(actual_basic_rows) == int(b_expected):
                basic_ok = True
                basic_capture_id = int(b_cap_id)
                basic_row_count = len(actual_basic_rows)

    display_names_ok = False
    if basic_ok and basic_capture_id is not None:
        with _sr_univ._transaction(config, write=False, statement_timeout_ms=10000) as (
            _,
            dn_cur,
            _,
        ):
            dn_cur.execute(
                """SELECT source_symbol, btrim(code_name)
                   FROM stock.source_baostock_stock_basic
                   WHERE source_capture_id=%s
                     AND security_type='STOCK'
                     AND board IN ('MAIN_BOARD','GEM','STAR_BOARD','BEIJING_BOARD')
                     AND code_name IS NOT NULL
                     AND btrim(code_name)<>''
                   ORDER BY source_symbol""",
                (basic_capture_id,),
            )
            expected_names = {str(r[0]): str(r[1]) for r in dn_cur.fetchall()}
            if not expected_names:
                display_names_ok = True
            else:
                dn_cur.execute(
                    """SELECT source_symbol, display_name, source_capture_id
                       FROM stock.source_symbol_display_names
                       WHERE source_symbol = ANY(%s::text[])
                       ORDER BY source_symbol""",
                    (list(expected_names.keys()),),
                )
                stored_dn = dn_cur.fetchall()
                stored_names = {str(r[0]): str(r[1]) for r in stored_dn}
                all_have_capture = all(
                    r[2] is not None and int(r[2]) > 0 for r in stored_dn
                )
                display_names_ok = stored_names == expected_names and all_have_capture

    return {
        "basic_complete": basic_ok,
        "display_names_complete": display_names_ok,
        "directory_complete": directory_ok,
        "directory_complete_by_day": directory_complete_by_day,
        "basic_capture_id": basic_capture_id,
        "basic_row_count": basic_row_count,
        "directory_capture_ids": directory_capture_ids,
        "directory_row_count": directory_row_count,
    }


def _check_tdx_sector_members_complete(
    config: Mapping[str, Any],
    *,
    target_session: date,
    cutoff: date,
    sector_pair: Mapping[str, Any],
    preloaded_watermarks: Mapping[str, Any] | None = None,
) -> bool:
    """复用现役水位与快照目录独立核验TDX三表完整且与本次合法行业/GN快照对一致。"""
    if not isinstance(sector_pair, Mapping) or sector_pair.get("status") != "AVAILABLE":
        return False
    snap_ids = sector_pair.get("snapshot_ids")
    if not isinstance(snap_ids, Mapping):
        return False
    ind_id = snap_ids.get("INDUSTRY")
    con_id = snap_ids.get("CONCEPT")
    if (
        type(ind_id) is not int
        or type(con_id) is not int
        or ind_id <= 0
        or con_id <= 0
        or ind_id == con_id
    ):
        return False

    from stock_a.storage.postgres import completeness_ledger as _tdx_ledger
    from stock_a.storage.postgres.tdx_sector_members import (
        TDX_CONCEPT_SOURCE_KIND,
        TDX_INDUSTRY_SOURCE_KIND,
        is_tdx_snapshot_side_complete,
    )

    # 优先读取第一层来源完整度台账：台账已有该日记录时，与写入/校准采用同一完成判断
    ledger_tdx = _tdx_ledger.read_source_session_completeness(
        config,
        source_domain="TDX_SECTOR_MEMBERS",
        sessions=(target_session,),
    ).get(target_session)
    if ledger_tdx is not None:
        if (
            ledger_tdx.get("completeness_status") == "COMPLETE"
            and ledger_tdx.get("industry_snapshot_id") == ind_id
            and ledger_tdx.get("concept_snapshot_id") == con_id
            and ledger_tdx.get("industry_completeness_status") == "COMPLETE"
            and ledger_tdx.get("concept_completeness_status") == "COMPLETE"
        ):
            return True
        if (
            ledger_tdx.get("completeness_status") in {"STALE", "INCOMPLETE"}
            and ledger_tdx.get("industry_snapshot_id") == ind_id
            and ledger_tdx.get("concept_snapshot_id") == con_id
        ):
            return False

    watermarks = (
        preloaded_watermarks
        if isinstance(preloaded_watermarks, Mapping)
        and isinstance(preloaded_watermarks.get("completed_units_by_module"), Mapping)
        else data_job_pg.read_module_completion_watermarks(
            config, cutoff=cutoff, fast_plan_mode=True
        )
    )
    completed_tdx = watermarks.get("completed_units_by_module", {}).get(
        "TDX_SECTOR_MEMBERS", ()
    )
    target_iso = target_session.isoformat()
    matched_unit = next(
        (
            unit
            for unit in completed_tdx
            if isinstance(unit, Mapping)
            and unit.get("target_session") == target_iso
            and unit.get("industry_snapshot_id") == ind_id
            and unit.get("concept_snapshot_id") == con_id
        ),
        None,
    )
    if matched_unit is None:
        return False
    # 确认三张业务表在完成单元中均存在且预期行数 > 0（实际PG行数已由 read_module_completion_watermarks 精确核对）
    tables_by_name = {
        str(tbl.get("business_table")): tbl
        for tbl in matched_unit.get("business_tables", ())
        if isinstance(tbl, Mapping)
    }
    required_tables = (
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    )
    if any(
        tbl not in tables_by_name
        or int(tables_by_name[tbl].get("expected_rows") or 0) <= 0
        or int(tables_by_name[tbl].get("verified_rows") or 0)
        != int(tables_by_name[tbl].get("expected_rows") or 0)
        for tbl in required_tables
    ):
        return False

    from stock_a.application.tdx_sector_members import (
        read_tdx_sector_source_snapshot_catalog,
    )

    catalog = read_tdx_sector_source_snapshot_catalog(dict(config))
    if catalog.get("status") != "AVAILABLE":
        return False
    by_id = {
        int(item["snapshot_id"]): item
        for item in catalog.get("snapshots", ())
        if isinstance(item, Mapping) and type(item.get("snapshot_id")) is int
    }
    ind_snap = by_id.get(ind_id)
    con_snap = by_id.get(con_id)
    if (
        not isinstance(ind_snap, Mapping)
        or not isinstance(con_snap, Mapping)
        or ind_snap.get("source_kind") != TDX_INDUSTRY_SOURCE_KIND
        or con_snap.get("source_kind") != TDX_CONCEPT_SOURCE_KIND
        or not is_tdx_snapshot_side_complete(
            ind_snap.get("source_quality"),
            clock_quality=ind_snap.get("clock_quality"),
            catalog_rows=int(ind_snap.get("catalog_rows", 0)),
            member_rows=int(ind_snap.get("member_rows", 0)),
            invalid_membership_quality_rows=int(
                ind_snap.get("invalid_membership_quality_rows", 0)
            ),
        )
        or not is_tdx_snapshot_side_complete(
            con_snap.get("source_quality"),
            clock_quality=con_snap.get("clock_quality"),
            catalog_rows=int(con_snap.get("catalog_rows", 0)),
            member_rows=int(con_snap.get("member_rows", 0)),
            invalid_membership_quality_rows=int(
                con_snap.get("invalid_membership_quality_rows", 0)
            ),
        )
        or ind_snap.get("observed_at") != con_snap.get("observed_at")
    ):
        return False
    return int(ind_snap["catalog_rows"]) + int(con_snap["catalog_rows"]) == int(
        tables_by_name["stock.tdx_sector_catalog"]["expected_rows"]
    ) and int(ind_snap["member_rows"]) + int(con_snap["member_rows"]) == int(
        tables_by_name["stock.tdx_sector_members"]["expected_rows"]
    )


def _check_baostock_prices_window_complete(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    cutoff: date,
    preloaded_price_versions: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """复用read_baostock_price_catalog（或已读入coverage中的price_coordinate_versions）按真实日期×坐标覆盖核验股票价格完整性。"""
    from stock_a.storage.postgres import baostock_price_facts

    ordered_sessions = tuple(sorted(set(sessions)))
    if not ordered_sessions:
        return {
            "complete": False,
            "window_status": "PAIRED_CAPTURE_INCOMPLETE",
            "endpoint_capture_ids_by_session_coordinate": {
                "RAW_UNADJUSTED": {},
                "FORWARD_ADJUSTED": {},
            },
            "endpoint_capture_ids_by_session": {},
            "price_capture_inputs": [],
            "target_capture_id": None,
            "coordinate_complete": {
                "RAW_UNADJUSTED": False,
                "FORWARD_ADJUSTED": False,
            },
            "session_complete_by_day": {},
            "session_row_count_by_day": {},
            "incomplete_reasons": ["EMPTY_SESSION_WINDOW"],
        }
    if preloaded_price_versions is not None:
        raw_versions = preloaded_price_versions
    else:
        catalog = baostock_price_facts.read_baostock_price_catalog(
            config,
            cutoff=cutoff,
            source_capture_id=None,
        )
        raw_versions = catalog.get("price_coordinate_versions", ())
    by_session_coord: dict[tuple[str, str], Mapping[str, Any]] = {}
    for item in raw_versions:
        if isinstance(item, Mapping):
            by_session_coord[
                (str(item.get("session_date")), str(item.get("price_coordinate")))
            ] = item
    endpoint_by_coord: dict[str, dict[str, int]] = {
        "RAW_UNADJUSTED": {},
        "FORWARD_ADJUSTED": {},
    }
    endpoint_by_session: dict[str, int] = {}
    price_capture_inputs: list[dict[str, Any]] = []
    coordinate_complete: dict[str, bool] = {
        "RAW_UNADJUSTED": True,
        "FORWARD_ADJUSTED": True,
    }
    session_complete_by_day: dict[str, bool] = {}
    session_row_count_by_day: dict[str, int] = {}
    incomplete_reasons: list[str] = []
    complete = True
    for day in ordered_sessions:
        day_text = day.isoformat()
        day_ok = True
        coord_row_counts: list[int] = []
        for coord in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"):
            ver = by_session_coord.get((day_text, coord))
            cap_id = ver.get("source_capture_id") if isinstance(ver, Mapping) else None
            cap_count = (
                int(ver.get("capture_count") or 0) if isinstance(ver, Mapping) else 0
            )
            # 单日多捕获（如单股除权换基产生的新 QFQ capture）只要业务键覆盖完整闭合即合法放行；
            # 仅在未完整闭合或缺少代表捕获ID时判为不完整/冲突。
            coord_closed = (
                isinstance(ver, Mapping)
                and ver.get("coverage_status") == "COMPLETE"
                and (
                    (
                        preloaded_price_versions is not None
                        and ver.get("scope_capture_id") is not None
                    )
                    or (cap_count >= 1 and type(cap_id) is int and cap_id > 0)
                )
            )
            if not coord_closed:
                complete = False
                day_ok = False
                coordinate_complete[coord] = False
                if not isinstance(ver, Mapping):
                    incomplete_reasons.append(f"{day_text}:{coord}:MISSING")
                elif ver.get("coverage_status") in ("STALE", "UNVERIFIED_AT_CUTOFF"):
                    incomplete_reasons.append(
                        f"{day_text}:{coord}:{ver.get('coverage_status')}(rows={ver.get('row_count')}/{ver.get('expected_row_count')})"
                    )
                elif cap_count != 1 and ver.get("coverage_status") != "COMPLETE":
                    incomplete_reasons.append(
                        f"{day_text}:{coord}:CAPTURE_CONFLICT(caps={cap_count})"
                    )
                else:
                    incomplete_reasons.append(
                        f"{day_text}:{coord}:INCOMPLETE(rows={ver.get('row_count')}/{ver.get('expected_row_count')})"
                    )
            else:
                coord_row_counts.append(int(ver.get("row_count", 0)))
            if (
                isinstance(ver, Mapping)
                and (cap_count == 1 or ver.get("coverage_status") == "COMPLETE")
                and type(cap_id) is int
                and cap_id > 0
            ):
                endpoint_by_coord[coord][day_text] = cap_id
                price_capture_inputs.append(
                    {
                        "session_date": day_text,
                        "source_capture_id": cap_id,
                        "price_coordinate": coord,
                    }
                )
        session_complete_by_day[day_text] = day_ok
        session_row_count_by_day[day_text] = (
            min(coord_row_counts) if len(coord_row_counts) == 2 else 0
        )
        qfq_cap = endpoint_by_coord["FORWARD_ADJUSTED"].get(day_text)
        if qfq_cap is not None:
            endpoint_by_session[day_text] = qfq_cap
    unique_caps = {
        item["source_capture_id"]
        for item in price_capture_inputs
        if type(item.get("source_capture_id")) is int
    }
    if not complete:
        window_status = (
            "NO_CAPTURE_YET"
            if not price_capture_inputs
            else "PAIRED_CAPTURE_INCOMPLETE"
        )
    elif not unique_caps:
        window_status = "COVERAGE_VERIFIED_CAPTURE_DEFERRED"
    elif len(unique_caps) == 1:
        window_status = "PAIRED_CAPTURE_ID_AVAILABLE"
    else:
        window_status = "PER_SESSION_COORDINATE_CAPTURES"
    target_day_text = ordered_sessions[-1].isoformat()
    target_cap = endpoint_by_session.get(target_day_text) or endpoint_by_coord[
        "RAW_UNADJUSTED"
    ].get(target_day_text)
    return {
        "complete": complete,
        "window_status": window_status,
        "endpoint_capture_ids_by_session_coordinate": endpoint_by_coord,
        "endpoint_capture_ids_by_session": endpoint_by_session,
        "price_capture_inputs": price_capture_inputs,
        "target_capture_id": target_cap,
        "coordinate_complete": coordinate_complete,
        "session_complete_by_day": session_complete_by_day,
        "session_row_count_by_day": session_row_count_by_day,
        "incomplete_reasons": incomplete_reasons,
    }


def _execute_baostock_universe_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    official_sessions: Sequence[date],
    progress_callback: Any,
    begin_callback: Any,
) -> dict[str, Any] | None:
    """采集并持久化BaoStock证券基本资料与逐日全证券在市名录，独立完成不随研究失败回滚。"""
    from stock_a.sources.baostock.client import (
        query_session_directory_rows,
        query_stock_basic_catalog,
    )
    from stock_a.storage.postgres.baostock_universe import (
        persist_baostock_session_directory,
        persist_baostock_stock_basic,
        read_baostock_session_directory_scope,
        read_baostock_stock_basic_scope,
    )

    selected_sources = _selected_source_modules(plan)
    if "BAOSTOCK_UNIVERSE" not in selected_sources:
        return None
    stage_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not stage_units:
        return None

    target_day = date.fromisoformat(plan["target_session"])
    cutoff = date.fromisoformat(plan["research_cutoff"])
    eligible_sessions = [d for d in official_sessions if d <= min(target_day, cutoff)]
    if not eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_UNIVERSE_SESSION_EMPTY",
            "BaoStock证券主资料与逐日名录没有合法官方会话范围。",
            status=409,
        )
    if target_day not in eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_UNIVERSE_TARGET_NOT_OFFICIAL",
            "逐日名录目标日必须是截止内官方交易会话",
            status=409,
        )
    basic_unit = next(
        (
            u
            for u in stage_units
            if u["business_table"] == "stock.source_baostock_stock_basic"
        ),
        None,
    )
    dir_units = [
        u
        for u in stage_units
        if u["business_table"] == "stock.source_baostock_session_directory"
    ]
    approved_end = min(target_day, cutoff)
    if dir_units:
        dir_sessions = tuple(
            sorted(
                {
                    u["target_session"]
                    if isinstance(u["target_session"], date)
                    else date.fromisoformat(str(u["target_session"]))
                    for u in dir_units
                }
            )
        )
        if any(d not in official_sessions or d > approved_end for d in dir_sessions):
            raise DataJobError(
                "BAOSTOCK_DIRECTORY_WINDOW_OUTSIDE_AUTHORITY",
                "逐日名录窗口必须是目标日及其之前、截止内的唯一官方会话范围",
                status=409,
            )
    else:
        # 仅修复 basic/display_names 且无逐日名录待补单元时，不拉取任何名录
        dir_sessions = (target_day,)
    existing_univ_status = _check_baostock_universe_complete(
        config, sessions=dir_sessions, cutoff=cutoff, exclude_job_id=job_id
    )
    basic_names_only_repair = (
        basic_unit is not None
        and plan.get("operation") == "FILL_MISSING"
        and bool(existing_univ_status.get("basic_complete"))
        and not bool(existing_univ_status.get("display_names_complete"))
        and existing_univ_status.get("basic_capture_id") is not None
    )

    transport = plan.get("_baostock_transport")
    all_universe_units = [
        u
        for u in plan.get("stage_units", ())
        if u.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
    ]
    reused_capture_id = next(
        (
            int(u["source_capture_id"])
            for u in all_universe_units
            if u.get("status") == "COMPLETED" and u.get("source_capture_id") is not None
        ),
        None,
    )
    if basic_names_only_repair and not dir_units:
        capture_id = int(existing_univ_status["basic_capture_id"])
    else:
        capture_id = (
            reused_capture_id
            if reused_capture_id is not None
            else _allocate_baostock_aux_capture(
                config,
                job_id=job_id,
                stage_kind="BAOSTOCK_UNIVERSE",
                range_start_session=dir_sessions[0],
                range_end_session=dir_sessions[-1],
                requested_symbol_count=len(dir_sessions),
                parser_contract="BAOSTOCK_UNIVERSE_BASIC_AND_DIRECTORY_R1",
            )
        )
    begin_callback(job_id=job_id, units=stage_units)
    basic_write: dict[str, Any] | None = None
    basic_row_count: int | None = None
    basic_source_capture_id: int | None = None
    universe_recompute_by_tbl: dict[str, set[str]] = {}
    universe_deleted_by_tbl: dict[str, int] = {}
    guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
    confirmed_fp = (
        plan.get("_large_invalidation_fingerprint")
        if isinstance(plan.get("_large_invalidation_fingerprint"), str)
        else None
    )

    def _merge_universe_invalidation(inv_report: Any) -> None:
        if not isinstance(inv_report, Mapping):
            return
        rec_map = inv_report.get("recompute_sessions_by_table")
        if isinstance(rec_map, Mapping):
            for tbl_k, days_v in rec_map.items():
                if days_v:
                    eligible_days = [
                        str(d)
                        for d in days_v
                        if d and date.fromisoformat(str(d)) <= cutoff
                    ]
                    if eligible_days:
                        universe_recompute_by_tbl.setdefault(str(tbl_k), set()).update(
                            eligible_days
                        )
        del_map = inv_report.get("deleted_by_table")
        if isinstance(del_map, Mapping):
            for tbl_k, cnt_v in del_map.items():
                if int(cnt_v or 0) > 0:
                    universe_deleted_by_tbl[str(tbl_k)] = universe_deleted_by_tbl.get(
                        str(tbl_k), 0
                    ) + int(cnt_v)

    if basic_unit is not None and basic_names_only_repair:
        from stock_a.storage.postgres import baostock_price_facts

        reused_basic_cap = int(existing_univ_status["basic_capture_id"])
        baostock_price_facts.sync_display_names_from_stored_basic(
            dict(config), source_capture_id=reused_basic_cap
        )
        basic_row_count = int(existing_univ_status.get("basic_row_count") or 0)
        basic_source_capture_id = reused_basic_cap
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            target_session=target_day,
            business_table="stock.source_baostock_stock_basic",
            source_capture_id=reused_basic_cap,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=basic_row_count,
            inserted_rows=0,
            quality_status="NON_PIT_OBSERVED_DISPLAY_NAMES_SYNCED",
            no_change=False,
            producer_version="BAOSTOCK_STOCK_BASIC_R1",
            calendar_revision=plan.get("calendar_revision"),
        )
    elif basic_unit is not None:
        basic_res = query_stock_basic_catalog(
            config=config,
            transport=transport,
            enforce_quota=True,
            bypass_cache=(plan.get("operation") == "RECOMPUTE"),
            rows_valid=_basic_cache_rows_valid,
        )
        if (
            not basic_res.get("complete")
            or basic_res.get("status") != "RESPONSE_RECEIVED"
        ):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_FETCH_FAILED",
                f"BaoStock证券基本资料采集未完成: {basic_res.get('status')} ({basic_res.get('reason')})",
                status=502,
            )
        expected_basic_symbols = _validate_basic_catalog_response(basic_res.get("rows"))
        from stock_a.storage.postgres.data_jobs_invalidation import (
            LargeInvalidationConfirmationRequiredError,
        )

        try:
            basic_write = persist_baostock_stock_basic(
                config,
                source_capture_id=capture_id,
                rows=basic_res.get("rows", ()),
                expected_symbols=expected_basic_symbols,
                captured_at=datetime.fromisoformat(basic_res["request_completed_at"]),
                cutoff=cutoff,
                current_job_id=job_id,
                max_unconfirmed_invalidation_days=guard_days,
                confirmed_invalidation_fingerprint=confirmed_fp,
            )
        except LargeInvalidationConfirmationRequiredError as guard_err:
            raise DataJobError(
                "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                str(guard_err),
                status=409,
            ) from guard_err
        _merge_universe_invalidation(basic_write.get("invalidation"))
        if basic_write.get("invalidation"):
            data_job_pg.clear_watermark_caches()
        actual_basic_rows = read_baostock_stock_basic_scope(
            config, source_capture_id=capture_id, cutoff=cutoff
        )
        actual_basic_symbols = tuple(
            item["source_symbol"] for item in actual_basic_rows
        )
        if actual_basic_symbols != expected_basic_symbols:
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_READBACK_MISMATCH",
                "证券基本资料PG读回代码集合与本次规范化响应不一致",
                status=409,
            )
        actual_basic = data_job_pg.read_business_table_count(
            config,
            business_table="stock.source_baostock_stock_basic",
            target_session=target_day,
            source_capture_id=capture_id,
            calendar_revision=plan.get("calendar_revision") or "",
            producer_version="BAOSTOCK_STOCK_BASIC_R1",
            research_cutoff=cutoff,
        )
        if actual_basic != len(expected_basic_symbols):
            raise DataJobError(
                "BAOSTOCK_STOCK_BASIC_READBACK_COUNT_MISMATCH",
                "证券基本资料独立读回总数与本次响应独立预期不一致",
                status=409,
            )
        basic_row_count = int(basic_write["row_count"])
        basic_source_capture_id = capture_id
        from datetime import timezone

        from stock_a.sources.baostock.identity import classify_baostock_board
        from stock_a.storage.postgres import baostock_price_facts

        universe_basic_names: list[dict[str, str]] = []
        seen_display_symbols: set[str] = set()
        for raw_row in basic_res.get("rows", ()):
            if not isinstance(raw_row, Mapping):
                continue
            if str(raw_row.get("type", "")).strip() != "1":
                continue
            raw_code = raw_row.get("code", raw_row.get("source_code"))
            norm_sym = (
                baostock_price_facts.normalize_baostock_symbol(raw_code)
                if raw_code is not None
                else None
            )
            if norm_sym is None or norm_sym in seen_display_symbols:
                continue
            board_info = classify_baostock_board(norm_sym)
            if board_info is None or board_info[1] not in _BAOSTOCK_SOURCE_BOARDS:
                continue
            raw_name = raw_row.get("code_name")
            if not isinstance(raw_name, str) or not raw_name.strip():
                continue
            seen_display_symbols.add(norm_sym)
            universe_basic_names.append(
                {"code": norm_sym.lower(), "code_name": raw_name.strip()}
            )
        if universe_basic_names:
            baostock_price_facts.persist_baostock_basic_names(
                dict(config),
                source_capture_id=capture_id,
                names=universe_basic_names,
                captured_at=datetime.fromisoformat(basic_res["request_completed_at"]),
                allow_replace_same_capture=True,
            )
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            target_session=target_day,
            business_table="stock.source_baostock_stock_basic",
            source_capture_id=capture_id,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=len(expected_basic_symbols),
            inserted_rows=basic_row_count,
            quality_status="NON_PIT_OBSERVED",
            no_change=basic_write.get("status") == "NO_CHANGE",
            producer_version="BAOSTOCK_STOCK_BASIC_R1",
            calendar_revision=plan.get("calendar_revision") or "",
        )
    else:
        # basic 未列入本轮补缺时保留既有独立 basic 捕获，不用新分配的 directory capture_id 误读或重写。
        existing_basic_cap = (
            existing_univ_status.get("basic_capture_id")
            if isinstance(existing_univ_status, Mapping)
            else None
        )
        if type(existing_basic_cap) is int and existing_basic_cap > 0:
            actual_basic_rows = read_baostock_stock_basic_scope(
                config, source_capture_id=existing_basic_cap, cutoff=cutoff
            )
            basic_source_capture_id = existing_basic_cap
            basic_row_count = len(actual_basic_rows)
        else:
            actual_basic_rows = ()

    if not dir_units:
        existing_dir_count = (
            existing_univ_status.get("directory_row_count")
            if isinstance(existing_univ_status, Mapping)
            else None
        )
        return {
            "status": "COMPLETED",
            "source_capture_id": capture_id,
            "basic_source_capture_id": basic_source_capture_id,
            "basic_row_count": basic_row_count if basic_row_count is not None else 0,
            "directory_row_count": (
                int(existing_dir_count) if type(existing_dir_count) is int else 0
            ),
            "directory_sessions": [],
            "invalidation_recompute_sessions_by_table": {
                tbl: sorted(days)
                for tbl, days in sorted(universe_recompute_by_tbl.items())
                if days
            },
            "invalidation_deleted_by_table": dict(universe_deleted_by_tbl),
        }

    pending_dir_sessions = tuple(
        sorted(
            {
                u["target_session"]
                if isinstance(u["target_session"], date)
                else date.fromisoformat(str(u["target_session"]))
                for u in dir_units
            }
        )
    )
    live_callback = plan.get("_live_progress_callback")
    directory_progress = {
        "step": "RECEIVE",
        "total_sessions": len(pending_dir_sessions),
        "downloaded_sessions": 0,
        "cache_hit_sessions": 0,
        "verified_sessions": 0,
        "last_session": None,
    }

    def publish_directory_progress(**patch: Any) -> None:
        directory_progress.update(patch)
        if callable(live_callback):
            live_callback({"directory_progress": dict(directory_progress)})

    def on_directory_received(day: str, from_cache: bool) -> None:
        key = "cache_hit_sessions" if from_cache else "downloaded_sessions"
        publish_directory_progress(
            **{key: directory_progress[key] + 1},
            last_session=day,
            retry_session=(
                None
                if day == directory_progress.get("retry_session")
                else directory_progress.get("retry_session")
            ),
        )

    from time import sleep

    budget = config["source_policy"]["baostock_primary"]["request_budget"]
    retry_limit = budget["max_retry_attempts"]
    retry_backoff = float(budget["retry_backoff_seconds"])
    pending_days = tuple(d.isoformat() for d in pending_dir_sessions)
    received_rows: dict[str, Any] = {}
    publish_directory_progress()
    for attempt in range(retry_limit + 1):
        dir_res = query_session_directory_rows(
            session_dates=tuple(
                day for day in pending_days if day not in received_rows
            ),
            config=config,
            transport=transport,
            enforce_quota=True,
            timeout_seconds=float(budget["query_timeout_seconds"]),
            bypass_cache=(plan.get("operation") == "RECOMPUTE"),
            rows_valid=_directory_cache_rows_valid,
            on_session_received=on_directory_received,
        )
        received_rows.update(dir_res.get("rows_by_session", {}))
        status = dir_res.get("status")
        reason_text = str(dir_res.get("reason") or "")
        failed_day, _, reason = reason_text.partition(":")
        retryable_incomplete = (
            status == "RESPONSE_INCOMPLETE"
            and reason == "SDK_NEXT_PAGE_NOT_RECEIVED"
            and failed_day in pending_days
            and failed_day not in received_rows
        )
        retryable_network_query = (
            status == "QUERY_FAILED"
            and any(
                token in reason_text.lower()
                for token in (
                    "网络接收错误",
                    "网络",
                    "timeout",
                    "timed out",
                    "connection",
                    "reset",
                    "broken pipe",
                    "eof",
                )
            )
            and len(received_rows) < len(pending_days)
        )
        if attempt == retry_limit or not (
            retryable_incomplete or retryable_network_query
        ):
            break
        retry_day = (
            failed_day
            if retryable_incomplete
            else next((d for d in pending_days if d not in received_rows), None)
        )
        publish_directory_progress(
            retry_attempt=attempt + 1, retry_limit=retry_limit, retry_session=retry_day
        )
        if retry_backoff:
            sleep(retry_backoff)
    if not dir_res.get("complete") or dir_res.get("status") != "RESPONSE_RECEIVED":
        raise DataJobError(
            "BAOSTOCK_SESSION_DIRECTORY_FETCH_FAILED",
            f"BaoStock逐日名录采集未完成: {dir_res.get('status')} ({dir_res.get('reason')})；"
            f"已取得 {len(received_rows)}/{len(pending_days)} 日，已重连重试 {attempt} 次。",
            status=502,
        )
    expected_directory_members = _validate_session_directory_response(
        received_rows, requested_sessions=pending_dir_sessions
    )
    publish_directory_progress(step="VERIFY", last_session=None, retry_session=None)
    total_dir_rows = 0
    for verified_count, sess in enumerate(pending_dir_sessions, start=1):
        day_rows = received_rows[sess.isoformat()]
        expected_members = expected_directory_members[sess]
        from stock_a.storage.postgres.data_jobs_invalidation import (
            LargeInvalidationConfirmationRequiredError,
        )

        try:
            write_res = persist_baostock_session_directory(
                config,
                source_capture_id=capture_id,
                session_date=sess,
                rows=day_rows,
                complete_response=True,
                expected_members=expected_members,
                cutoff=cutoff,
                current_job_id=job_id,
                max_unconfirmed_invalidation_days=guard_days,
                confirmed_invalidation_fingerprint=confirmed_fp,
            )
        except LargeInvalidationConfirmationRequiredError as guard_err:
            raise DataJobError(
                "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                str(guard_err),
                status=409,
            ) from guard_err
        _merge_universe_invalidation(write_res.get("invalidation"))
        if write_res.get("invalidation"):
            data_job_pg.clear_watermark_caches()
        expected_symbols = {symbol for symbol, _ in expected_members}
        actual_members = read_baostock_session_directory_scope(
            config,
            source_capture_id=capture_id,
            session_date=sess,
            cutoff=cutoff,
        )
        actual_member_status = {
            (item["source_symbol"], item["trade_status"]) for item in actual_members
        }
        if actual_member_status != set(expected_members):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_READBACK_MISMATCH",
                f"{sess.isoformat()}名录PG成员/状态集合与规范化响应不一致",
                status=409,
            )
        if len(actual_members) != len(expected_symbols):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_READBACK_COUNT_MISMATCH",
                f"{sess.isoformat()}名录读回总数与独立预期不一致",
                status=409,
            )
        actual_day_cnt = data_job_pg.read_business_table_count(
            config,
            business_table="stock.source_baostock_session_directory",
            target_session=sess,
            source_capture_id=capture_id,
            calendar_revision=plan.get("calendar_revision") or "",
            producer_version="BAOSTOCK_SESSION_DIRECTORY_R1",
            research_cutoff=cutoff,
        )
        if actual_day_cnt != len(expected_members):
            raise DataJobError(
                "BAOSTOCK_SESSION_DIRECTORY_TOTAL_READBACK_MISMATCH",
                f"{sess.isoformat()}逐日名录PG读回总数与独立预期不一致",
                status=409,
            )
        total_dir_rows += len(expected_members)
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            target_session=sess,
            business_table="stock.source_baostock_session_directory",
            source_capture_id=capture_id,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=len(expected_members),
            inserted_rows=len(expected_members),
            quality_status="NON_PIT_OBSERVED",
            no_change=(write_res.get("status") == "NO_CHANGE"),
            producer_version="BAOSTOCK_SESSION_DIRECTORY_R1",
            calendar_revision=plan.get("calendar_revision") or "",
        )
        publish_directory_progress(
            verified_sessions=verified_count, last_session=sess.isoformat()
        )
    return {
        "status": "COMPLETED",
        "source_capture_id": capture_id,
        "basic_source_capture_id": basic_source_capture_id,
        "directory_source_capture_id": capture_id,
        "basic_row_count": basic_row_count,
        "directory_row_count": total_dir_rows,
        "directory_sessions": [d.isoformat() for d in pending_dir_sessions],
        "invalidation_recompute_sessions_by_table": {
            tbl: sorted(days)
            for tbl, days in sorted(universe_recompute_by_tbl.items())
            if days
        },
        "invalidation_deleted_by_table": dict(universe_deleted_by_tbl),
    }


def _execute_baostock_market_indices_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    official_sessions: Sequence[date],
    progress_callback: Any,
    begin_callback: Any,
) -> dict[str, Any] | None:
    """采集并持久化配置启用的通用参考指数日线（INDEX_POINT），独立完成。"""
    from pathlib import Path

    from stock_a.contracts.loader import load_market_reference_indices_contract
    from stock_a.sources.baostock.client import query_index_daily_range
    from stock_a.storage.postgres.market_indices import (
        persist_market_index_daily_bars,
        read_market_index_daily_scope,
    )

    selected_sources = _selected_source_modules(plan)
    if "BAOSTOCK_MARKET_INDICES" not in selected_sources:
        return None
    stage_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not stage_units:
        return None

    target_day = date.fromisoformat(plan["target_session"])
    cutoff = date.fromisoformat(plan["research_cutoff"])
    eligible_sessions = [d for d in official_sessions if d <= min(target_day, cutoff)]
    if not eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_INDEX_SESSION_EMPTY",
            "参考指数日线没有合法官方会话范围。",
            status=409,
        )
    if target_day not in eligible_sessions:
        raise DataJobError(
            "BAOSTOCK_INDEX_TARGET_NOT_OFFICIAL",
            "参考指数目标日必须是截止内官方交易会话",
            status=409,
        )
    # 只请求明确获准的官方窗口（精确缺口日或初始化窗口）；无需强制包含最新 target。
    mod_idx_map = plan.get("module_output_sessions")
    if isinstance(mod_idx_map, Mapping) and "BAOSTOCK_MARKET_INDICES" in mod_idx_map:
        raw_window = [
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in (mod_idx_map.get("BAOSTOCK_MARKET_INDICES") or ())
        ]
    else:
        raw_window = [
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in plan.get("raw_history_sessions", ())
        ]
    if raw_window:
        approved_end = min(target_day, cutoff)
        if tuple(sorted(set(raw_window))) != tuple(raw_window) or any(
            d not in official_sessions or d > approved_end for d in raw_window
        ):
            raise DataJobError(
                "BAOSTOCK_INDEX_WINDOW_OUTSIDE_AUTHORITY",
                "参考指数窗口必须是目标日及其之前、截止内的唯一官方会话范围",
                status=409,
            )
        idx_window = tuple(raw_window)
    else:
        # 来源任务没有显式历史窗口时只取目标会话；历史因子按现有合同保留未知。
        idx_window = (target_day,)
    idx_query_span = {
        session
        for session in eligible_sessions
        if idx_window[0] <= session <= idx_window[-1]
    }
    index_contract = load_market_reference_indices_contract(
        Path(config["paths"]["configuration_root"])
    )
    enabled_indices = [
        item for item in index_contract.get("indices", ()) if item.get("enabled")
    ]
    if not enabled_indices:
        raise DataJobError(
            "NO_ENABLED_MARKET_REFERENCE_INDICES",
            "参考指数目录合同中没有启用的指数。",
            status=409,
        )
    symbols = tuple(str(item["source_symbol"]) for item in enabled_indices)
    if len(set(symbols)) != len(symbols) or any(
        re.fullmatch(r"(SH|SZ)\.[0-9]{6}", symbol) is None for symbol in symbols
    ):
        raise DataJobError(
            "BAOSTOCK_INDEX_CONTRACT_SYMBOLS_INVALID",
            "启用参考指数清单含重复或非法证券代码",
            status=409,
        )
    official_code_by_sym = {
        str(item["source_symbol"]): str(
            item.get("official_code") or str(item["source_symbol"]).split(".")[-1]
        )
        for item in enabled_indices
    }
    capture_id = _allocate_baostock_aux_capture(
        config,
        job_id=job_id,
        stage_kind="BAOSTOCK_MARKET_INDICES",
        range_start_session=idx_window[0],
        range_end_session=idx_window[-1],
        requested_symbol_count=len(symbols),
        parser_contract="BAOSTOCK_MARKET_INDEX_DAILY_R1",
    )
    begin_callback(job_id=job_id, units=stage_units)
    transport = plan.get("_baostock_transport")
    idx_res = query_index_daily_range(
        symbols=symbols,
        start_date=idx_window[0].isoformat(),
        end_date=idx_window[-1].isoformat(),
        expected_sessions=tuple(
            session.isoformat() for session in sorted(idx_query_span)
        ),
        config=config,
        transport=transport,
        enforce_quota=True,
        bypass_cache=(plan.get("operation") == "RECOMPUTE"),
    )
    if not idx_res.get("complete") or idx_res.get("status") != "RESPONSE_RECEIVED":
        raise DataJobError(
            "BAOSTOCK_MARKET_INDEX_FETCH_FAILED",
            f"BaoStock通用参考指数日线采集未完成: {idx_res.get('status')} ({idx_res.get('reason')})",
            status=502,
        )
    rows_by_symbol = idx_res.get("rows_by_symbol")
    if not isinstance(rows_by_symbol, Mapping) or set(rows_by_symbol) != set(symbols):
        raise DataJobError(
            "BAOSTOCK_INDEX_RESPONSE_SYMBOL_SCOPE_MISMATCH",
            "指数响应的分组代码集合与配置启用的请求代码不一致",
            status=409,
        )
    normalized_rows: list[dict[str, Any]] = []
    requested_sessions = set(idx_window)
    expected_index_keys = {
        (symbol, session) for symbol in symbols for session in idx_window
    }
    actual_index_keys: set[tuple[str, date]] = set()
    from stock_a.storage.postgres.baostock_universe import normalize_baostock_symbol

    for sym in symbols:
        raw_rows = rows_by_symbol[sym]
        if not isinstance(raw_rows, (tuple, list)):
            raise DataJobError(
                "BAOSTOCK_INDEX_RESPONSE_ROWS_INVALID",
                f"{sym}指数响应不是行列表",
                status=409,
            )
        official_code = official_code_by_sym.get(sym, sym.split(".")[-1])
        for raw in raw_rows:
            required = ("date", "code", "open", "high", "low", "close", "preclose")
            if not isinstance(raw, Mapping) or any(
                name not in raw for name in required
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_FIELDS_INVALID",
                    f"{sym}指数响应行缺少必需字段",
                    status=409,
                )
            parsed_code = normalize_baostock_symbol(str(raw.get("code") or ""))
            if parsed_code is None or parsed_code[0] != sym:
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_CODE_MISMATCH",
                    f"指数响应行内code与请求代码{sym}不一致",
                    status=409,
                )
            sess_text = str(raw.get("date") or "").strip()
            try:
                sess_day = date.fromisoformat(sess_text)
            except ValueError as error:
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_DATE_INVALID",
                    f"{sym}指数响应日期格式无效",
                    status=409,
                ) from error
            if (
                sess_day.isoformat() != sess_text
                or sess_day not in idx_query_span
                or sess_day > cutoff
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_DATE_OUTSIDE_REQUEST",
                    f"{sym}指数响应日期不属于本次获准官方会话范围",
                    status=409,
                )
            if sess_day not in requested_sessions:
                continue
            key = (sym, sess_day)
            if key in actual_index_keys:
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_DUPLICATE_KEY",
                    f"{sym} {sess_text}指数响应含重复日线键",
                    status=409,
                )
            actual_index_keys.add(key)
            price_values = {
                name: _index_decimal(raw.get(name), field=name, required=True)
                for name in ("open", "high", "low", "close", "preclose")
            }
            if (
                any(value <= 0 for value in price_values.values())
                or price_values["high"] < price_values["low"]
                or price_values["high"]
                < max(price_values["open"], price_values["close"])
                or price_values["low"]
                > min(price_values["open"], price_values["close"])
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_PRICE_INVALID",
                    f"{sym} {sess_text}指数OHLC关系或正值约束无效",
                    status=409,
                )
            volume = _index_decimal(raw.get("volume"), field="volume", required=False)
            amount = _index_decimal(raw.get("amount"), field="amount", required=False)
            pct_chg = _index_decimal(raw.get("pctChg"), field="pctChg", required=False)
            if (volume is not None and volume < 0) or (
                amount is not None and amount < 0
            ):
                raise DataJobError(
                    "BAOSTOCK_INDEX_RESPONSE_QUANTITY_INVALID",
                    f"{sym} {sess_text}指数成交量额不能为负数",
                    status=409,
                )
            normalized_rows.append(
                {
                    "source_symbol": sym,
                    "official_code": official_code,
                    "session_date": sess_day,
                    "bar_status": "TARGET_PRESENT",
                    "open_points": price_values["open"],
                    "high_points": price_values["high"],
                    "low_points": price_values["low"],
                    "close_points": price_values["close"],
                    "preclose_points": price_values["preclose"],
                    "volume_raw": volume,
                    "amount_raw": amount,
                    "pct_chg_reported": pct_chg,
                    "price_quality": "OBSERVED",
                    "price_reason": None,
                }
            )
    if actual_index_keys != expected_index_keys:
        missing_keys = sorted(expected_index_keys - actual_index_keys)
        extra_keys = sorted(actual_index_keys - expected_index_keys)
        raise DataJobError(
            "BAOSTOCK_INDEX_RESPONSE_COVERAGE_INCOMPLETE",
            "参考指数响应代码×官方会话键覆盖不完整："
            f"缺失{len(missing_keys)}个（示例={missing_keys[:5]}），"
            f"超出{len(extra_keys)}个（示例={extra_keys[:5]}）",
            status=409,
        )
    from stock_a.storage.postgres.data_jobs_invalidation import (
        LargeInvalidationConfirmationRequiredError,
    )

    idx_guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
    idx_confirmed_fp = (
        plan.get("_large_invalidation_fingerprint")
        if isinstance(plan.get("_large_invalidation_fingerprint"), str)
        else None
    )
    try:
        write_res = persist_market_index_daily_bars(
            config,
            source_capture_id=capture_id,
            rows=normalized_rows,
            primary_market_symbol=next(
                item["source_symbol"]
                for item in index_contract["indices"]
                if item["enabled"] and item["role"] == "PRIMARY_MARKET"
            ),
            cutoff=cutoff,
            current_job_id=job_id,
            max_unconfirmed_invalidation_days=idx_guard_days,
            confirmed_invalidation_fingerprint=idx_confirmed_fp,
        )
    except LargeInvalidationConfirmationRequiredError as guard_err:
        raise DataJobError(
            "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
            str(guard_err),
            status=409,
        ) from guard_err
    expected_index_readback = {(sym, day) for sym, day in expected_index_keys}
    actual_index_readback = read_market_index_daily_scope(
        config,
        source_capture_id=capture_id,
        session_dates=idx_window,
        cutoff=cutoff,
    )
    actual_index_readback_keys = {
        (item["source_symbol"], item["session_date"]) for item in actual_index_readback
    }
    if actual_index_readback_keys != expected_index_readback:
        raise DataJobError(
            "BAOSTOCK_INDEX_READBACK_SCOPE_MISMATCH",
            "指数日线PG读回键集合与规范化请求预期不一致",
            status=409,
        )
    actual_rows = data_job_pg.read_business_table_count(
        config,
        business_table="stock.source_market_index_daily",
        target_session=target_day,
        source_capture_id=capture_id,
        calendar_revision=plan.get("calendar_revision") or "",
        producer_version="BAOSTOCK_MARKET_INDEX_DAILY_R1",
        research_cutoff=cutoff,
    )
    if actual_rows != len(expected_index_keys):
        raise DataJobError(
            "BAOSTOCK_INDEX_READBACK_COUNT_MISMATCH",
            "指数日线PG读回总数与请求代码×官方会话独立预期不一致",
            status=409,
        )
    for unit in stage_units:
        progress_callback(
            job_id=job_id,
            stage_code="SOURCE_BAOSTOCK_MARKET_INDICES",
            target_session=target_day,
            business_table="stock.source_market_index_daily",
            source_capture_id=capture_id,
            profile_history_session_count=None,
            d1_history_session_count=None,
            expected_rows=len(expected_index_keys),
            inserted_rows=int(write_res["row_count"]),
            quality_status="NON_PIT_OBSERVED",
            no_change=write_res.get("status") == "NO_CHANGE",
            producer_version="BAOSTOCK_MARKET_INDEX_DAILY_R1",
            calendar_revision=plan.get("calendar_revision") or "",
        )
    idx_inv = write_res.get("invalidation")
    idx_recompute_by_tbl = (
        dict(idx_inv.get("recompute_sessions_by_table") or {})
        if isinstance(idx_inv, Mapping)
        else {}
    )
    idx_deleted_by_tbl = (
        dict(idx_inv.get("deleted_by_table") or {})
        if isinstance(idx_inv, Mapping)
        else {}
    )
    return {
        "status": "COMPLETED",
        "source_capture_id": capture_id,
        "row_count": int(write_res["row_count"]),
        "symbols": list(symbols),
        "invalidation_recompute_sessions_by_table": idx_recompute_by_tbl,
        "invalidation_deleted_by_table": idx_deleted_by_tbl,
    }


def _execute_baostock_source_stage(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    official_sessions: Sequence[date],
    progress_callback: Any,
    begin_callback: Any,
) -> dict[str, Any] | None:
    """创建单一paired捕获并持久化全市场RAW/QFQ价格请求与事实。"""
    from datetime import datetime, timezone

    from stock_a.application.baostock_daily_jobs import (
        BaoStockPriceWindowRecord,
        _cacheable_daily_response,
        fetch_baostock_price_window,
    )
    from stock_a.sources import local_cache
    from stock_a.sources.baostock.client import query_identity_reference
    from stock_a.sources.baostock.daily import RETRYABLE_INVALID_RESPONSE_CODES
    from stock_a.sources.baostock.evidence import _UNITS as documented_units
    from stock_a.storage.postgres import baostock_price_facts
    from stock_a.storage.postgres.baostock_price_facts import (
        RAW_COORDINATE,
        QFQ_COORDINATE,
    )

    from stock_a.application.data_jobs_exdiv import (
        execute_pending_exdiv_rebase_on_complete_prices,
    )

    selected_sources = set(plan.get("source_modules", ()))
    if "BAOSTOCK_PRICES" not in selected_sources:
        return None
    raw_target_list = (
        plan.get("baostock_price_output_sessions")
        if plan.get("baostock_price_output_sessions") is not None
        else plan.get("raw_history_sessions", ())
    )
    sessions = tuple(date.fromisoformat(day) for day in raw_target_list)
    cutoff = date.fromisoformat(plan["research_cutoff"])
    if not sessions and plan.get("operation") == "FILL_MISSING":
        raw_needed = tuple(
            date.fromisoformat(day) for day in plan.get("raw_history_sessions", ())
        )
        px_check = (
            _check_baostock_prices_window_complete(
                config, sessions=raw_needed, cutoff=cutoff
            )
            if raw_needed
            else None
        )
        if px_check is not None and not px_check.get("complete"):
            raise DataJobError(
                "BAOSTOCK_PRICE_WINDOW_INCOMPLETE",
                f"BaoStock价格预热或必要会话窗口未完整（{px_check.get('incomplete_reasons', [])[:5]}）；不能判为已完成。",
                status=409,
            )
        return execute_pending_exdiv_rebase_on_complete_prices(
            config=config,
            job_id=job_id,
            plan=plan,
            scan_sessions=raw_needed,
            official_sessions=official_sessions,
            cutoff=cutoff,
            px_check=px_check,
            progress_callback=progress_callback,
            begin_callback=begin_callback,
        )
    if (
        not sessions
        or tuple(sorted(set(sessions))) != sessions
        or any(day not in official_sessions or day > cutoff for day in sessions)
    ):
        raise DataJobError(
            "BAOSTOCK_SOURCE_WINDOW_INVALID",
            "BaoStock来源范围不是截止内官方窗口。",
            status=409,
        )
    prepared = plan.get("_prepared_baostock_reset_inputs")
    pending_price_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
        and unit.get("status") == "NOT_STARTED"
    ]
    if not isinstance(prepared, Mapping) and (
        not pending_price_units or bool(plan.get("_pending_exdiv_rebase_only"))
    ):
        px_check = _check_baostock_prices_window_complete(
            config,
            sessions=sessions,
            cutoff=cutoff,
        )
        if px_check["complete"]:
            return execute_pending_exdiv_rebase_on_complete_prices(
                config=config,
                job_id=job_id,
                plan=plan,
                scan_sessions=sessions,
                official_sessions=official_sessions,
                cutoff=cutoff,
                px_check=px_check,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
    source_policy = config.get("source_policy", {})
    primary = (
        source_policy.get("baostock_primary")
        if isinstance(source_policy, Mapping)
        else None
    )
    budget = primary.get("request_budget") if isinstance(primary, Mapping) else None
    if not isinstance(budget, Mapping):
        raise DataJobError(
            "BAOSTOCK_PRIMARY_POLICY_INVALID", "BaoStock来源预算缺失。", status=409
        )
    max_api = int(budget["max_api_calls_per_batch"])
    max_login_batches = int(budget["max_login_batches"])
    query_timeout = float(budget["query_timeout_seconds"])
    history_limit = int(budget["max_history_session_count"])
    # 每个DataJob attempt对每个证券/价格坐标最多发起一次外部请求。
    retry_attempts = 0
    backoff = float(budget["retry_backoff_seconds"])
    if len(sessions) > history_limit:
        raise DataJobError(
            "BAOSTOCK_SOURCE_WINDOW_OVER_BUDGET",
            "BaoStock来源窗口超过runtime.defaults中明确登记的历史会话预算。",
            status=409,
        )
    identity_scope: Mapping[str, Any] = {}
    if isinstance(prepared, Mapping):
        universe = tuple(prepared.get("source_symbols", ()))
        eligible_sessions_by_symbol = prepared.get("eligible_sessions_by_symbol", {})
        basic_names = tuple(prepared.get("basic_names", ()))
        identity_scope = prepared.get("identity_scope", {})
        identity = prepared.get("identity_snapshot")
        preflight = prepared.get("price_preflight")
        preflight_logins = int(prepared.get("preflight_login_batches", 0))
        identity_preflight_valid = (
            isinstance(preflight, Mapping)
            and preflight.get("mode") == "IDENTITY_AND_PRICE_PROBE"
            and preflight.get("completion_status")
            == "IDENTITY_AND_PRICE_PROBE_COMPLETE"
            and preflight.get("source_network_called") is True
            and preflight.get("identity_requests_performed") is True
            and preflight.get("price_requests_performed") is True
            and preflight_logins > 0
        )
        persisted_resume_valid = (
            isinstance(preflight, Mapping)
            and preflight.get("mode") == "PERSISTED_CAPTURE_RESUME"
            and preflight.get("completion_status") == "PERSISTED_CAPTURE_COMPLETE"
            and preflight.get("source_network_called") is False
            and preflight.get("identity_requests_performed") is False
            and preflight.get("price_requests_performed") is False
            and preflight.get("capture_reused") is True
            and preflight_logins == 0
        )
        if (
            not isinstance(preflight, Mapping)
            or not (identity_preflight_valid or persisted_resume_valid)
            or preflight.get("full_capture_deferred_until_after_clear") is not True
            or preflight.get("target_sessions")
            != [session.isoformat() for session in sessions]
            or tuple(prepared.get("price_preflight_sessions", ())) != sessions
            or tuple(prepared.get("price_preflight_symbols", ())) != tuple(universe)
        ):
            raise DataJobError(
                "RESET_BAOSTOCK_IDENTITY_PREFLIGHT_INCOMPLETE",
                "清理前身份/预算预检与当前全量来源范围不一致，拒绝清理。",
                status=409,
            )
    else:
        target_text = sessions[-1].isoformat()
        identity = _query_identity_reference_with_retry(
            query_identity_reference,
            target_text,
            max_retry_attempts=int(budget["max_retry_attempts"]),
            retry_backoff_seconds=float(budget["retry_backoff_seconds"]),
            live_progress_callback=plan.get("_live_progress_callback"),
            stage_code="SOURCE_BAOSTOCK_UNIVERSE",
            stage_label="BaoStock 证券主资料与逐日名录",
            timeout_seconds=query_timeout,
            max_total_seconds=float(budget["max_identity_total_seconds"]),
            transport=plan.get("_baostock_transport"),
            config=config,
            enforce_quota=True,
            bypass_cache=(plan.get("operation") == "RECOMPUTE"),
            basic_rows_valid=_basic_cache_rows_valid,
            directory_rows_valid=_directory_cache_rows_valid,
        )
        resolved = _baostock_universe_from_identity(identity, sessions)
        universe = resolved["source_symbols"]
        eligible_sessions_by_symbol = resolved["eligible_sessions_by_symbol"]
        basic_names = resolved["basic_names"]
        identity_scope = resolved["identity_scope"]
        preflight = None
        preflight_logins = 0
    if (
        not universe
        or not isinstance(eligible_sessions_by_symbol, Mapping)
        or set(eligible_sessions_by_symbol) != set(universe)
    ):
        raise DataJobError(
            "BAOSTOCK_UNIVERSE_INVALID",
            "BaoStock动态证券池或逐代码窗口未闭合。",
            status=409,
        )
    identity_logins = (
        int(identity.get("login_attempted") is True)
        if isinstance(identity, Mapping)
        else 0
    )
    login_used = identity_logins + preflight_logins
    capture_uuid = baostock_price_facts.paired_baostock_capture_uuid(
        sessions[0], sessions[-1], universe
    )
    if isinstance(prepared, Mapping) and prepared.get("capture_uuid") != capture_uuid:
        raise DataJobError(
            "RESET_CAPTURE_UUID_MISMATCH",
            "清理前预算核验的paired capture身份与正式来源阶段不一致。",
            status=409,
        )
    captured_at = datetime.fromisoformat(identity["request_completed_at"])
    if captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise DataJobError(
            "BAOSTOCK_IDENTITY_CLOCK_INVALID", "BaoStock身份响应缺少时区。", status=503
        )
    source_capture_id = baostock_price_facts.begin_baostock_price_capture(
        dict(config),
        capture_uuid=capture_uuid,
        range_start_session=sessions[0],
        range_end_session=sessions[-1],
        price_coordinates=(RAW_COORDINATE, QFQ_COORDINATE),
        requested_symbol_count=len(universe),
        started_at=datetime.now(timezone.utc),
        parser_contract="STOCK_A_BAOSTOCK_DUAL_COORDINATE_DAILY_R2",
        unit_contract=documented_units,
    )
    roster = baostock_price_facts.read_baostock_capture_roster(
        dict(config), source_capture_id=source_capture_id, cutoff=cutoff
    )
    if roster.get("status") not in {"AVAILABLE", "EMPTY"} and not (
        roster.get("status") == "INCOMPLETE"
        and roster.get("registration_complete") is False
    ):
        raise DataJobError(
            "BAOSTOCK_CAPTURE_ROSTER_UNAVAILABLE",
            "无法读取paired capture证券×坐标断点，拒绝重取成功请求。",
            status=409,
        )
    if roster.get("status") in {"AVAILABLE", "INCOMPLETE"}:
        if (
            roster.get("range_start_session") != sessions[0].isoformat()
            or roster.get("range_end_session") != sessions[-1].isoformat()
            or roster.get("requested_symbol_count") != len(universe)
            or roster.get("source_capture_unit_contract_version")
            != documented_units.version
        ):
            raise DataJobError(
                "BAOSTOCK_CAPTURE_ROSTER_SCOPE_MISMATCH",
                "paired capture范围或单位合同与当前全市场总体不一致。",
                status=409,
            )
    roster_by_symbol = {
        str(item.get("source_symbol")): item
        for item in roster.get("symbols", ())
        if isinstance(item, Mapping) and isinstance(item.get("source_symbol"), str)
    }
    if set(roster_by_symbol) - set(universe):
        raise DataJobError(
            "BAOSTOCK_CAPTURE_ROSTER_UNIVERSE_MISMATCH",
            "paired capture已存请求代码不属于当前BaoStock动态总体。",
            status=409,
        )
    for symbol, roster_item in roster_by_symbol.items():
        eligible = tuple(eligible_sessions_by_symbol[symbol])
        if (
            roster_item.get("eligible_windows_match") is not True
            or roster_item.get("eligible_start_session") != eligible[0].isoformat()
            or roster_item.get("eligible_end_session") != eligible[-1].isoformat()
        ):
            raise DataJobError(
                "BAOSTOCK_CAPTURE_ROSTER_ELIGIBLE_WINDOW_MISMATCH",
                f"paired capture代码{symbol}上市有效窗口与当前BaoStock名单不同。",
                status=409,
            )
    data_job_pg.set_job_source_capture(
        config, job_id=job_id, source_capture_id=source_capture_id
    )
    names_result = baostock_price_facts.persist_baostock_basic_names(
        dict(config),
        source_capture_id=source_capture_id,
        names=basic_names,
        captured_at=captured_at,
    )
    source_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
    ]
    begin_callback(job_id=job_id, units=source_units)
    before_counts = {
        session: data_job_pg.read_business_table_count(
            config,
            business_table="stock.source_raw_daily",
            target_session=session,
            source_capture_id=source_capture_id,
            research_cutoff=cutoff,
        )
        for session in sessions
    }
    batch_results: list[dict[str, Any]] = []
    explicit_recompute = bool(
        plan.get("operation") == "RECOMPUTE"
        or (
            bool(plan.get("allow_revision", False))
            and plan.get("operation") != "FILL_MISSING"
        )
    )
    recompute_failed_symbols: dict[str, set[str]] = {
        "RAW_UNADJUSTED": set(),
        "FORWARD_ADJUSTED": set(),
    }
    if explicit_recompute:
        # 显式 RECOMPUTE 必须按授权范围重新请求来源，不得沿旧请求断点或 pre_coord_complete 跳过。
        request_complete_symbols: dict[str, set[str]] = {
            "RAW_UNADJUSTED": set(),
            "FORWARD_ADJUSTED": set(),
        }
    else:
        request_complete_symbols = {
            coordinate: {
                symbol
                for symbol, row in roster_by_symbol.items()
                if isinstance(row.get("coordinates", {}).get(coordinate), Mapping)
                and row["coordinates"][coordinate].get("request_status")
                in {"COMPLETED", "NO_DATA"}
            }
            for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
        }
        # 核实各坐标在当前窗口是否已完整，以及已存坐标行是否丢失或存在异捕获缺行冲突：
        # 1) 全窗口已完整且唯一捕获的坐标直接保留不动（零重复查询）；
        # 2) 旧 request_status='COMPLETED' 但事实行丢失不得阻止补缺；
        # 3) 若某日该坐标缺失且同日其他股位于不同捕获，则需重取该坐标窗口以闭合单一捕获。
        pre_px_check = _check_baostock_prices_window_complete(
            config,
            sessions=sessions,
            cutoff=cutoff,
        )
        pre_coord_complete = pre_px_check.get("coordinate_complete", {})
        for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"):
            if pre_coord_complete.get(coordinate) is True:
                request_complete_symbols[coordinate] = set(universe)

        incomplete_coords = [
            coord
            for coord in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
            if pre_coord_complete.get(coord) is not True
        ]
        if incomplete_coords and any(
            request_complete_symbols[c] for c in incomplete_coords
        ):
            from stock_a.storage.postgres import source_raw as _sr_verify

            with _sr_verify._transaction(
                config, write=False, statement_timeout_ms=10000
            ) as (_, _vcur, _):
                _vcur.execute(
                    """SELECT source_symbol, session_date,
                              raw_source_capture_id, price_quality,
                              qfq_source_capture_id, qfq_price_quality
                       FROM stock.source_raw_daily
                       WHERE session_date=ANY(%s::date[])
                         AND source_symbol=ANY(%s::text[])""",
                    (list(sessions), list(universe)),
                )
                present_days: dict[str, dict[str, set[date]]] = {
                    "RAW_UNADJUSTED": {},
                    "FORWARD_ADJUSTED": {},
                }
                caps_by_coord_day: dict[str, dict[date, set[int]]] = {
                    "RAW_UNADJUSTED": {},
                    "FORWARD_ADJUSTED": {},
                }
                for (
                    sym_v,
                    day_v,
                    raw_cap_v,
                    raw_qual_v,
                    qfq_cap_v,
                    qfq_qual_v,
                ) in _vcur.fetchall():
                    sym_str = str(sym_v)
                    if raw_cap_v is not None and raw_qual_v is not None:
                        present_days["RAW_UNADJUSTED"].setdefault(sym_str, set()).add(
                            day_v
                        )
                        caps_by_coord_day["RAW_UNADJUSTED"].setdefault(
                            day_v, set()
                        ).add(int(raw_cap_v))
                    if qfq_cap_v is not None and qfq_qual_v is not None:
                        present_days["FORWARD_ADJUSTED"].setdefault(sym_str, set()).add(
                            day_v
                        )
                        caps_by_coord_day["FORWARD_ADJUSTED"].setdefault(
                            day_v, set()
                        ).add(int(qfq_cap_v))
            for coordinate in incomplete_coords:
                missing_days_in_coord: set[date] = set()
                for symbol in list(request_complete_symbols[coordinate]):
                    req_row = (
                        roster_by_symbol.get(symbol, {})
                        .get("coordinates", {})
                        .get(coordinate, {})
                    )
                    if req_row.get("request_status") == "NO_DATA":
                        continue
                    needed_days = set(eligible_sessions_by_symbol.get(symbol, ()))
                    actual_days = present_days[coordinate].get(symbol, set())
                    missing = needed_days - actual_days
                    if missing:
                        request_complete_symbols[coordinate].discard(symbol)
                        missing_days_in_coord.update(missing)
                # 若缺行日（或同日已有不同捕获）包含不属于本次 source_capture_id 的旧捕获，
                # 仅补单股会导致同日同坐标出现多捕获冲突，须统一重取该坐标以保持唯一捕获闭合。
                conflict_days = {
                    d
                    for d in sessions
                    if (
                        d in missing_days_in_coord
                        and any(
                            cid != source_capture_id
                            for cid in caps_by_coord_day[coordinate].get(d, ())
                        )
                    )
                    or len(caps_by_coord_day[coordinate].get(d, ())) > 1
                }
                if conflict_days:
                    for symbol in list(request_complete_symbols[coordinate]):
                        if any(
                            d in conflict_days
                            for d in eligible_sessions_by_symbol.get(symbol, ())
                        ):
                            request_complete_symbols[coordinate].discard(symbol)
    persisted_attempts: dict[str, dict[str, Mapping[str, Any]]] = {
        "RAW_UNADJUSTED": {},
        "FORWARD_ADJUSTED": {},
    }
    for symbol, roster_item in roster_by_symbol.items():
        coordinates_for_symbol = roster_item.get("coordinates", {})
        for coordinate in persisted_attempts:
            prior_row = (
                coordinates_for_symbol.get(coordinate)
                if isinstance(coordinates_for_symbol, Mapping)
                else None
            )
            if isinstance(prior_row, Mapping):
                persisted_attempts[coordinate][symbol] = {
                    "request_started_at": prior_row.get("last_attempt_started_at"),
                    "request_completed_at": prior_row.get("last_attempt_completed_at"),
                    "status": prior_row.get("request_status", "NOT_ATTEMPTED"),
                    "response_row_count": int(
                        prior_row.get("response_row_count", 0) or 0
                    ),
                    "attempt_count": int(prior_row.get("attempt_count", 0) or 0),
                    "local_error": prior_row.get("last_error_code"),
                    "returned_fields": tuple(prior_row.get("returned_fields", ())),
                }

    def persist_outcome(
        symbols: Sequence[str],
        outcome: Mapping[str, Any],
        *,
        count_login_batches: bool = True,
        defer_invalidation_bucket: dict[str, set[Any]] | None = None,
    ) -> None:
        nonlocal login_used
        eligible = {
            symbol: tuple(eligible_sessions_by_symbol[symbol])
            for symbol in symbols
            if tuple(eligible_sessions_by_symbol[symbol])
        }
        records = tuple(
            record
            for record in outcome.get("records", ())
            if isinstance(record, BaoStockPriceWindowRecord)
            and record.source_symbol in eligible
            and record.session_date in eligible[record.source_symbol]
        )
        attempts_by_coordinate = outcome.get("request_attempts", {})
        request_attempts: dict[str, dict[str, Any]] = {}
        for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"):
            coordinate_outcome = (
                attempts_by_coordinate.get(coordinate, {})
                if isinstance(attempts_by_coordinate, Mapping)
                else {}
            )
            coordinate_attempts: dict[str, Any] = {}
            for symbol in symbols:
                attempt = (
                    coordinate_outcome.get(symbol)
                    if isinstance(coordinate_outcome, Mapping)
                    else None
                )
                if isinstance(attempt, Mapping):
                    persisted_attempts[coordinate][symbol] = attempt
                    coordinate_attempts[symbol] = attempt
                    if (
                        attempt.get("status") == "RESPONSE_RECEIVED"
                        and type(attempt.get("attempt_count")) is int
                        and attempt.get("attempt_count", 0) > 0
                    ):
                        request_complete_symbols[coordinate].add(symbol)
                        recompute_failed_symbols[coordinate].discard(symbol)
                    elif explicit_recompute:
                        recompute_failed_symbols[coordinate].add(symbol)
                    continue
                prior_attempt = persisted_attempts[coordinate].get(symbol)
                if prior_attempt is not None:
                    coordinate_attempts[symbol] = prior_attempt
                else:
                    coordinate_attempts[symbol] = {
                        "request_started_at": None,
                        "request_completed_at": None,
                        "status": "NOT_ATTEMPTED_BUDGET",
                        "response_row_count": 0,
                        "attempt_count": 0,
                        "local_error": "REQUEST_NOT_ATTEMPTED",
                        "returned_fields": None,
                    }
            request_attempts[coordinate] = coordinate_attempts
        clocks = [
            datetime.fromisoformat(value)
            for coordinate_rows in request_attempts.values()
            for attempt in coordinate_rows.values()
            for value in (
                attempt.get("request_started_at"),
                attempt.get("request_completed_at"),
            )
            if isinstance(value, str)
        ]
        batch_started = min(clocks) if clocks else datetime.now(timezone.utc)
        batch_completed = max(clocks) if clocks else batch_started
        if batch_started.tzinfo is None or batch_completed.tzinfo is None:
            raise DataJobError(
                "BAOSTOCK_REQUEST_CLOCK_INVALID",
                "BaoStock逐请求时钟缺少时区。",
                status=409,
            )

        def _invalidate_in_tx(cursor: Any, persisted_result: Mapping[str, Any]) -> None:
            changed_by_day = persisted_result.get(
                "price_rows_business_changed_by_session", {}
            )
            raw_changed_by_day = persisted_result.get(
                "raw_business_changed_by_session", {}
            )
            changed_syms = persisted_result.get("business_changed_symbols", ())
            limit_qfq_keys = persisted_result.get("_limit_revised_qfq_keys") or ()
            limit_raw_keys = persisted_result.get("_limit_revised_birth_raw_keys") or ()
            limit_act_keys = (
                persisted_result.get("_limit_revised_activity_raw_keys") or ()
            )
            has_core_changed = isinstance(changed_by_day, Mapping) and any(
                int(v) > 0 for v in changed_by_day.values()
            )
            if has_core_changed:
                changed_dates = [
                    date.fromisoformat(str(d))
                    for d, v in changed_by_day.items()
                    if int(v) > 0
                ]
                raw_changed_dates = [
                    date.fromisoformat(str(d))
                    for d, v in raw_changed_by_day.items()
                    if isinstance(raw_changed_by_day, Mapping) and int(v) > 0
                ]
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    LargeInvalidationConfirmationRequiredError,
                )

                guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
                confirmed_fp = (
                    plan.get("_large_invalidation_fingerprint")
                    if isinstance(plan.get("_large_invalidation_fingerprint"), str)
                    else None
                )
                try:
                    inv_res = (
                        data_job_pg.invalidate_derived_for_raw_price_changes_in_cursor(
                            cursor,
                            changed_sessions=changed_dates,
                            raw_changed_sessions=raw_changed_dates,
                            changed_symbols=changed_syms,
                            cutoff=cutoff,
                            current_job_id=job_id,
                            max_unconfirmed_invalidation_days=guard_days,
                            confirmed_invalidation_fingerprint=confirmed_fp,
                            limit_qfq_changed_keys=limit_qfq_keys or None,
                            limit_raw_changed_keys=limit_raw_keys or None,
                            limit_activity_changed_keys=limit_act_keys or None,
                        )
                    )
                    if isinstance(inv_res, Mapping) and isinstance(plan, dict):
                        rec_tbls = inv_res.get("recompute_sessions_by_table")
                        if isinstance(rec_tbls, Mapping):
                            acc_rec = plan.setdefault(
                                "_price_revision_invalidation_recompute", {}
                            )
                            for tbl_k, d_vals in rec_tbls.items():
                                if d_vals:
                                    acc_rec.setdefault(str(tbl_k), set()).update(
                                        str(d) for d in d_vals if d
                                    )
                    return inv_res
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
            elif limit_qfq_keys or limit_raw_keys or limit_act_keys:
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    LargeInvalidationConfirmationRequiredError,
                    finalize_limit_invalidation_in_cursor,
                )
                from stock_a.storage.postgres.limit_research import (
                    invalidate_limit_price_revisions,
                )

                guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
                confirmed_fp = (
                    plan.get("_large_invalidation_fingerprint")
                    if isinstance(plan.get("_large_invalidation_fingerprint"), str)
                    else None
                )
                try:
                    limit_rep = invalidate_limit_price_revisions(
                        cursor,
                        changed=limit_qfq_keys,
                        raw_changed=limit_raw_keys,
                        activity_changed=limit_act_keys,
                    )
                    inv_res = finalize_limit_invalidation_in_cursor(
                        cursor,
                        limit_reports=(limit_rep,),
                        cutoff=cutoff,
                        current_job_id=job_id,
                        changed_symbols=sorted(
                            {
                                sym
                                for sym, _ in (
                                    *limit_qfq_keys,
                                    *limit_raw_keys,
                                    *limit_act_keys,
                                )
                                if sym
                            }
                        ),
                        max_unconfirmed_invalidation_days=guard_days,
                        confirmed_invalidation_fingerprint=confirmed_fp,
                        reason_message="股票日线价格或活跃度发生业务变化，涨停专题派生结果已失效。",
                    )
                    if isinstance(inv_res, Mapping) and isinstance(plan, dict):
                        rec_tbls = inv_res.get("recompute_sessions_by_table")
                        if isinstance(rec_tbls, Mapping):
                            acc_rec = plan.setdefault(
                                "_price_revision_invalidation_recompute", {}
                            )
                            for tbl_k, d_vals in rec_tbls.items():
                                if d_vals:
                                    acc_rec.setdefault(str(tbl_k), set()).update(
                                        str(d) for d in d_vals if d
                                    )
                    return inv_res
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err

        persisted = baostock_price_facts.persist_baostock_price_batch(
            dict(config),
            source_capture_id=source_capture_id,
            records=records,
            request_attempts=request_attempts,
            eligible_sessions_by_symbol=eligible,
            unit_contract=documented_units,
            batch_started_at=batch_started,
            batch_completed_at=batch_completed,
            on_persisted_in_tx=_invalidate_in_tx,
            allow_revision=explicit_recompute,
        )
        if count_login_batches:
            login_used += int(
                outcome.get("login_budget_batches", outcome.get("login_batches", 0))
                or 0
            )
        batch_results.append(
            {
                "source_symbols": list(symbols),
                "api_calls": int(outcome.get("api_calls", 0) or 0),
                "login_batches": int(outcome.get("login_batches", 0) or 0),
                **persisted,
            }
        )

    def legacy_invalid_cache_recoverable(symbol: str, coordinate: str) -> bool:
        """旧的笼统合同错误只有存在可核验的缓存时才能安全恢复。"""
        rejected = False
        adjustflag = "3" if coordinate == RAW_COORDINATE else "2"

        def validate(response: Mapping[str, Any]) -> bool:
            nonlocal rejected
            valid = _cacheable_daily_response(
                symbol,
                response,
                sessions=sessions,
                cutoff=cutoff,
                units=documented_units,
                adjustflag=adjustflag,
            )
            rejected = rejected or not valid
            return valid

        # 这只是旧错误归因核验，不计入实际请求的缓存命中/缺失统计。
        with local_cache.bind_source_cache_tracker():
            usable = local_cache.read_baostock_daily_cache(
                config,
                symbol=symbol,
                start_date=sessions[0].isoformat(),
                end_date=sessions[-1].isoformat(),
                adjustflag=adjustflag,
                required_fields=("date", "code", "adjustflag"),
                response_valid=validate,
            )
        return rejected or usable is not None

    def _pending_symbols_for_coord(coord_name: str) -> list[str]:
        return [
            symbol
            for symbol in universe
            if symbol not in request_complete_symbols[coord_name]
            and (
                explicit_recompute
                or persisted_attempts[coord_name].get(symbol, {}).get("status")
                != "PERMANENT_FAILURE"
                or persisted_attempts[coord_name].get(symbol, {}).get("local_error")
                in RETRYABLE_INVALID_RESPONSE_CODES
                or (
                    persisted_attempts[coord_name].get(symbol, {}).get("local_error")
                    == "ROW_CONTRACT_INVALID"
                    and legacy_invalid_cache_recoverable(symbol, coord_name)
                )
            )
        ]

    # 按日全市场快路径：真实 BaoStock 在线采集且待拉股数明显高于按日全市场请求数时，
    # 优先使用 query_daily_history_k_AStock + query_daily_adjust_factor（每天 2 次请求覆盖全市场，
    # 发生除权除息的极少数股票自动交由下方既有循环走官方 query_history_k_data_plus(adjustflag=2) 换基）。
    pending_raw_initial = _pending_symbols_for_coord("RAW_UNADJUSTED")
    pending_qfq_initial = _pending_symbols_for_coord("FORWARD_ADJUSTED")
    if (
        plan.get("_baostock_transport") is None
        and sessions
        and (max_login_batches - login_used) >= 1
        and (len(pending_raw_initial) + len(pending_qfq_initial)) > len(sessions) * 2
    ):
        from stock_a.application.baostock_daily_jobs import (
            fetch_baostock_market_day_window,
        )

        market_day_offsets = {
            req_coord: {
                sym: int(
                    persisted_attempts[req_coord].get(sym, {}).get("attempt_count", 0)
                    or 0
                )
                for sym in (
                    pending_raw_initial
                    if req_coord == "RAW_UNADJUSTED"
                    else pending_qfq_initial
                )
            }
            for req_coord in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
        }
        live_cb_md = plan.get("_live_progress_callback")

        def _on_market_day_progress(event: Mapping[str, Any]) -> None:
            if callable(live_cb_md):
                live_cb_md(
                    {
                        "stage_code": "SOURCE_BAOSTOCK_PRICES",
                        "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                        "phase": event.get("phase", "FETCHING"),
                        "coordinate": event.get("coordinate", "RAW_UNADJUSTED"),
                        "processed_symbols": int(event.get("processed_symbols") or 0),
                        "total_symbols": int(
                            event.get("total_symbols") or len(universe)
                        ),
                        "universe_symbols": len(universe),
                        "batch_index": int(event.get("batch_index") or 1),
                        "total_batches": int(event.get("total_batches") or 1),
                        "succeeded_symbols": int(event.get("succeeded_symbols") or 0),
                        "failed_symbols": int(event.get("batch_failed") or 0),
                        "retry_count": int(event.get("retry_count") or 0),
                        "api_calls": int(event.get("api_calls") or 0),
                    }
                )

        md_result = fetch_baostock_market_day_window(
            sessions=sessions,
            pending_raw_symbols=pending_raw_initial,
            pending_qfq_symbols=pending_qfq_initial,
            eligible_sessions_by_symbol=eligible_sessions_by_symbol,
            cutoff=cutoff,
            units=documented_units,
            config=config,
            official_sessions=official_sessions,
            query_timeout_seconds=max(60.0, float(query_timeout)),
            enforce_quota=True,
            bypass_cache=explicit_recompute,
            request_attempt_offsets=market_day_offsets,
            progress_callback=_on_market_day_progress,
        )
        persist_chunk_size = 500
        if md_result.get("status") == "COMPLETED":
            budget_accounted = False
            # P0-A：严禁将分批价格写入与下游失效拆分为跨事务延后执行；
            # 每个 500 股 chunk 均在 persist_baostock_price_batch 的同事务 on_persisted_in_tx 内完成失效与熔断重验。
            md_raw_syms = tuple(md_result.get("raw_symbols") or ())
            md_raw_recs = md_result.get("raw_records_by_symbol") or {}
            md_raw_att = md_result.get("raw_attempts") or {}
            for chunk_off in range(0, len(md_raw_syms), persist_chunk_size):
                chunk_syms = md_raw_syms[chunk_off : chunk_off + persist_chunk_size]
                chunk_records = tuple(
                    rec for s in chunk_syms for rec in md_raw_recs.get(s, ())
                )
                count_now = not budget_accounted
                chunk_outcome = {
                    "status": "COMPLETED",
                    "completion_status": "COMPLETED",
                    "api_calls": int(md_result.get("api_calls") or 0)
                    if count_now
                    else 0,
                    "login_batches": int(md_result.get("login_batches") or 0)
                    if count_now
                    else 0,
                    "records": chunk_records,
                    "request_attempts": {
                        "RAW_UNADJUSTED": {s: md_raw_att[s] for s in chunk_syms}
                    },
                }
                if callable(live_cb_md):
                    live_cb_md(
                        {
                            "stage_code": "SOURCE_BAOSTOCK_PRICES",
                            "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                            "phase": "PERSISTING",
                            "coordinate": "RAW_UNADJUSTED",
                            "processed_symbols": min(
                                len(md_raw_syms), chunk_off + len(chunk_syms)
                            ),
                            "total_symbols": len(md_raw_syms),
                            "universe_symbols": len(universe),
                        }
                    )
                persist_outcome(
                    chunk_syms,
                    chunk_outcome,
                    count_login_batches=count_now,
                )
                budget_accounted = True

            md_qfq_syms = tuple(md_result.get("qfq_direct_symbols") or ())
            md_qfq_recs = md_result.get("qfq_direct_records_by_symbol") or {}
            md_qfq_att = md_result.get("qfq_direct_attempts") or {}
            for chunk_off in range(0, len(md_qfq_syms), persist_chunk_size):
                chunk_syms = md_qfq_syms[chunk_off : chunk_off + persist_chunk_size]
                chunk_records = tuple(
                    rec for s in chunk_syms for rec in md_qfq_recs.get(s, ())
                )
                count_now = not budget_accounted
                chunk_outcome = {
                    "status": "COMPLETED",
                    "completion_status": "COMPLETED",
                    "api_calls": int(md_result.get("api_calls") or 0)
                    if count_now
                    else 0,
                    "login_batches": int(md_result.get("login_batches") or 0)
                    if count_now
                    else 0,
                    "records": chunk_records,
                    "request_attempts": {
                        "FORWARD_ADJUSTED": {s: md_qfq_att[s] for s in chunk_syms}
                    },
                }
                if callable(live_cb_md):
                    live_cb_md(
                        {
                            "stage_code": "SOURCE_BAOSTOCK_PRICES",
                            "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                            "phase": "PERSISTING",
                            "coordinate": "FORWARD_ADJUSTED",
                            "processed_symbols": min(
                                len(md_qfq_syms), chunk_off + len(chunk_syms)
                            ),
                            "total_symbols": len(md_qfq_syms),
                            "universe_symbols": len(universe),
                        }
                    )
                persist_outcome(
                    chunk_syms,
                    chunk_outcome,
                    count_login_batches=count_now,
                )
                budget_accounted = True
            if not budget_accounted:
                login_used += int(md_result.get("login_batches") or 0)
        else:
            from stock_a.application.trading_day_resolver import (
                _is_baostock_risk_control_10001011,
                record_baostock_risk_control_block,
            )

            login_used += int(md_result.get("login_batches") or 0)
            md_errors = tuple(
                err
                for err in (md_result.get("errors") or ())
                if isinstance(err, Mapping)
            )
            md_risk_err = next(
                (
                    err
                    for err in md_errors
                    if bool(err.get("risk_control_blocked"))
                    or _is_baostock_risk_control_10001011(
                        err.get("error_code"), err.get("error_message")
                    )
                ),
                None,
            )
            if (
                md_result.get("status") == "RISK_CONTROL_BLOCKED"
                or md_risk_err is not None
            ):
                raw_err_code = (
                    str(md_risk_err.get("error_code") or "10001011")
                    if md_risk_err is not None
                    else "10001011"
                )
                raw_err_msg = (
                    str(md_risk_err.get("error_message") or "")
                    if md_risk_err is not None
                    else ""
                )
                block_msg = (
                    f"BaoStock 按日全市场采集命中风控黑名单（{raw_err_code}）：{raw_err_msg}"
                    if raw_err_msg
                    else f"BaoStock 按日全市场采集命中风控黑名单（{raw_err_code}），已立即长停保护。"
                )
                record_baostock_risk_control_block(error_message=block_msg)
                raise DataJobError(
                    "BAOSTOCK_IP_BLACKLIST_10001011",
                    block_msg,
                    status=503,
                )

    for coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"):
        pending_symbols = _pending_symbols_for_coord(coordinate)
        for offset in range(0, len(pending_symbols), max_api):
            symbols = tuple(pending_symbols[offset : offset + max_api])
            remaining_logins = max_login_batches - login_used
            if remaining_logins < 1:
                placeholder_records = []
                for symbol in symbols:
                    prior_fields = {
                        prior_coordinate: tuple(
                            persisted_attempts[prior_coordinate]
                            .get(symbol, {})
                            .get("returned_fields", ())
                        )
                        for prior_coordinate in ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
                        if persisted_attempts[prior_coordinate]
                        .get(symbol, {})
                        .get("returned_fields")
                    }
                    for session in eligible_sessions_by_symbol[symbol]:
                        placeholder_records.append(
                            BaoStockPriceWindowRecord(
                                source_symbol=symbol,
                                requested_source_code=symbol.lower(),
                                source_code=symbol.lower(),
                                session_date=session,
                                raw_observation=None,
                                qfq_ohlc=None,
                                qfq_observation=None,
                                response_fields_by_coordinate=prior_fields,
                                raw_captured_at=None,
                                qfq_captured_at=None,
                                coverage_status="NO_BAR_IN_EITHER_COORDINATE_UNKNOWN",
                            )
                        )
                outcome = {
                    "status": "INCOMPLETE",
                    "completion_status": "INCOMPLETE",
                    "login_batches": 0,
                    "records": tuple(placeholder_records),
                    "request_attempts": {
                        coordinate: {
                            symbol: {
                                "request_started_at": None,
                                "request_completed_at": None,
                                "status": "NOT_ATTEMPTED_BUDGET",
                                "response_row_count": 0,
                                "attempt_count": 0,
                                "local_error": "MAX_LOGIN_BATCHES_EXHAUSTED",
                                "returned_fields": None,
                            }
                            for symbol in symbols
                        }
                    },
                }
            else:
                request_attempt_offsets = {
                    request_coordinate: {
                        symbol: int(
                            persisted_attempts[request_coordinate]
                            .get(symbol, {})
                            .get("attempt_count", 0)
                            or 0
                        )
                        for symbol in symbols
                    }
                    for request_coordinate in (
                        "RAW_UNADJUSTED",
                        "FORWARD_ADJUSTED",
                    )
                }
                live_cb = plan.get("_live_progress_callback")

                def _on_fetch_progress(
                    event: Mapping[str, Any],
                    _coord: str = coordinate,
                    _offset: int = offset,
                    _total_pending: int = len(pending_symbols),
                    _universe_total: int = len(universe),
                ) -> None:
                    if callable(live_cb):
                        live_cb(
                            {
                                "stage_code": "SOURCE_BAOSTOCK_PRICES",
                                "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                                "phase": event.get("phase", "FETCHING"),
                                "coordinate": _coord,
                                "processed_symbols": _offset
                                + int(event.get("processed_symbols") or 0),
                                "total_symbols": _total_pending,
                                "universe_symbols": _universe_total,
                                "batch_index": (_offset // max_api) + 1,
                                "total_batches": max(
                                    1, (_total_pending + max_api - 1) // max_api
                                ),
                                "succeeded_symbols": len(
                                    request_complete_symbols[_coord]
                                )
                                + int(event.get("succeeded_symbols") or 0),
                                "failed_symbols": int(event.get("batch_failed") or 0),
                                "retry_count": int(event.get("retry_count") or 0),
                                "api_calls": int(event.get("api_calls") or 0),
                            }
                        )

                outcome = fetch_baostock_price_window(
                    symbols,
                    sessions,
                    cutoff=cutoff,
                    units=documented_units,
                    max_api_calls_per_batch=max_api,
                    max_login_batches=remaining_logins,
                    query_timeout_seconds=query_timeout,
                    max_history_session_count=history_limit,
                    max_retry_attempts=retry_attempts,
                    retry_backoff_seconds=backoff,
                    coordinates=(coordinate,),
                    transport=plan.get("_baostock_transport"),
                    request_attempt_offsets=request_attempt_offsets,
                    config=config,
                    progress_callback=_on_fetch_progress,
                    enforce_quota=True,
                    bypass_cache=explicit_recompute,
                )
            if callable(plan.get("_live_progress_callback")):
                plan["_live_progress_callback"](
                    {
                        "stage_code": "SOURCE_BAOSTOCK_PRICES",
                        "stage_label": _STAGE_LABELS["SOURCE_BAOSTOCK_PRICES"],
                        "phase": "PERSISTING",
                        "coordinate": coordinate,
                        "processed_symbols": min(
                            len(pending_symbols), offset + len(symbols)
                        ),
                        "total_symbols": len(pending_symbols),
                        "universe_symbols": len(universe),
                    }
                )
            persist_outcome(symbols, outcome)

    expected_by_session = {
        session: sum(
            session in tuple(eligible_sessions_by_symbol[symbol]) for symbol in universe
        )
        for session in sessions
    }
    # 复用统一现役价格目录完整性核验（按真实日期×双坐标覆盖与唯一捕获判断），
    # 不再以单一通用 d.source_capture_id 计数否定合法独立坐标，也不放行不完整或捕获冲突窗口。
    final_px_check = _check_baostock_prices_window_complete(
        config,
        sessions=sessions,
        cutoff=cutoff,
    )
    all_session_rows_complete = True
    business_inserted_by_session: dict[str, int] = {}
    business_updated_by_session: dict[str, int] = {}
    for batch_result in batch_results:
        inserted_by_day = batch_result.get("price_rows_inserted_by_session", {})
        updated_by_day = batch_result.get("price_rows_updated_business_by_session", {})
        if isinstance(inserted_by_day, Mapping):
            for day_text, count in inserted_by_day.items():
                business_inserted_by_session[str(day_text)] = (
                    business_inserted_by_session.get(str(day_text), 0) + int(count)
                )
        if isinstance(updated_by_day, Mapping):
            for day_text, count in updated_by_day.items():
                business_updated_by_session[str(day_text)] = (
                    business_updated_by_session.get(str(day_text), 0) + int(count)
                )
    ep_by_session = final_px_check.get("endpoint_capture_ids_by_session", {})
    ep_raw_by_session = final_px_check.get(
        "endpoint_capture_ids_by_session_coordinate", {}
    ).get("RAW_UNADJUSTED", {})
    day_complete_map = final_px_check.get("session_complete_by_day", {})
    day_row_count_map = final_px_check.get("session_row_count_by_day", {})
    has_recompute_failures = explicit_recompute and any(
        recompute_failed_symbols.values()
    )
    window_complete = (
        bool(final_px_check.get("complete")) and not has_recompute_failures
    )
    for unit in source_units:
        session = unit["target_session"]
        session_text = session.isoformat()
        expected_rows = expected_by_session[session]
        day_capture_id = (
            ep_by_session.get(session_text)
            or ep_raw_by_session.get(session_text)
            or source_capture_id
        )
        actual_rows = int(day_row_count_map.get(session_text, 0))
        complete = (
            window_complete
            and day_complete_map.get(session_text) is True
            and actual_rows == expected_rows
        )
        all_session_rows_complete = all_session_rows_complete and complete
        if complete:
            inserted_count_for_session = business_inserted_by_session.get(
                session_text, 0
            )
            updated_count_for_session = business_updated_by_session.get(session_text, 0)
            progress_callback(
                job_id=job_id,
                stage_code="SOURCE_BAOSTOCK_PRICES",
                target_session=session,
                business_table="stock.source_raw_daily",
                source_capture_id=int(day_capture_id),
                profile_history_session_count=None,
                d1_history_session_count=None,
                expected_rows=expected_rows,
                inserted_rows=inserted_count_for_session,
                updated_rows=updated_count_for_session,
                quality_status="COMPLETE_RAW_AND_QFQ_REQUESTS",
                no_change=(
                    inserted_count_for_session == 0 and updated_count_for_session == 0
                ),
                producer_version="STOCK_A_BAOSTOCK_SOURCE_CAPTURE_R2",
            )
        else:
            day_reasons = [
                r
                for r in final_px_check.get("incomplete_reasons", ())
                if str(r).startswith(f"{session_text}:")
            ]
            if has_recompute_failures:
                failed_desc = "; ".join(
                    f"{coord}:{','.join(sorted(syms))}"
                    for coord, syms in recompute_failed_symbols.items()
                    if syms
                )
                reason_code = "BAOSTOCK_RECOMPUTE_FETCH_FAILED"
                reason_detail = (
                    f"显式来源重取存在未成功响应（{failed_desc}）；既有合法价格已保留"
                )
            else:
                reason_code = "BAOSTOCK_CAPTURE_COVERAGE_INCOMPLETE"
                reason_detail = (
                    "; ".join(day_reasons)
                    if day_reasons
                    else (
                        "; ".join(
                            str(r) for r in final_px_check.get("incomplete_reasons", ())
                        )
                        or "全预热窗口双坐标覆盖不完整或存在捕获冲突"
                    )
                )
            data_job_pg.mark_progress_unavailable(
                config,
                job_id=job_id,
                stage_code="SOURCE_BAOSTOCK_PRICES",
                target_session=session,
                business_table="stock.source_raw_daily",
                status="INCOMPLETE",
                error_code=reason_code,
                error_message=(
                    f"会话 {session_text} 双坐标独立读回 {actual_rows}/{expected_rows} 行，"
                    f"完整性核验未通过：{reason_detail}。"
                ),
                source_capture_id=int(day_capture_id),
            )
    if not window_complete or not all_session_rows_complete:
        return {
            "status": "INCOMPLETE",
            "source_capture_id": final_px_check.get("target_capture_id")
            or source_capture_id,
            "capture_uuid": str(capture_uuid),
            "universe_count": len(universe),
            "identity_scope": identity_scope,
            "batch_results": batch_results,
            "names_result": names_result,
            "price_window_state": final_px_check,
            "reason_code": (
                "BAOSTOCK_RECOMPUTE_FETCH_FAILED"
                if has_recompute_failures
                else "BAOSTOCK_CAPTURE_COVERAGE_INCOMPLETE"
            ),
        }
    resolved_target_capture = (
        final_px_check.get("target_capture_id") or source_capture_id
    )
    from stock_a.application.data_jobs_exdiv import (
        run_ex_dividend_rebase_in_source_stage,
    )

    (
        ex_div_backfill,
        final_px_check,
        resolved_target_capture,
        ex_div_failure_code,
        ex_div_failure_detail,
    ) = run_ex_dividend_rebase_in_source_stage(
        config=config,
        job_id=job_id,
        plan=plan,
        sessions=sessions,
        official_sessions=official_sessions,
        cutoff=cutoff,
        batch_results=batch_results,
        final_px_check=final_px_check,
        resolved_target_capture=resolved_target_capture,
    )
    if isinstance(plan, dict):
        plan["_paired_source_capture_id"] = resolved_target_capture
        plan["_paired_capture_uuid"] = str(capture_uuid)
        plan["_source_symbols"] = tuple(universe)
        plan["_eligible_sessions_by_symbol"] = eligible_sessions_by_symbol
        if ex_div_backfill is not None:
            plan["_ex_dividend_qfq_backfill"] = ex_div_backfill

    if ex_div_failure_code is not None:
        return {
            "status": "INCOMPLETE",
            "source_capture_id": resolved_target_capture,
            "capture_uuid": str(capture_uuid),
            "universe_count": len(universe),
            "identity_scope": identity_scope,
            "batch_results": batch_results,
            "names_result": names_result,
            "price_window_state": final_px_check,
            "ex_dividend_qfq_backfill": ex_div_backfill,
            "reason_code": ex_div_failure_code,
            "reason_detail": ex_div_failure_detail,
        }

    return {
        "status": "COMPLETED",
        "source_capture_id": resolved_target_capture,
        "capture_uuid": str(capture_uuid),
        "universe_count": len(universe),
        "identity_scope": identity_scope,
        "batch_results": batch_results,
        "names_result": names_result,
        "price_window_state": final_px_check,
        "ex_dividend_qfq_backfill": ex_div_backfill,
    }


def _current_shanghai_datetime() -> datetime:
    """返回当前上海时区时间，用于区分收盘前与盘后以及当日TDX快照语义。"""
    from zoneinfo import ZoneInfo

    return datetime.now(ZoneInfo("Asia/Shanghai"))


def _current_shanghai_date() -> date:
    """返回当前上海时区自然日，用于区分历史日与当日TDX快照语义。"""
    return _current_shanghai_datetime().date()


def _execute_shared_production_chain(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    progress_callback: Any,
    begin_callback: Any,
) -> None:
    """运行唯一BaoStock paired capture、TDX成员和Core/Profile生产链（整任务共享BaoStock配额预算）。"""
    from stock_a.storage.postgres.baostock_quota import baostock_job_quota_scope

    with baostock_job_quota_scope():
        _execute_shared_production_chain_impl(
            config=config,
            job_id=job_id,
            plan=plan,
            progress_callback=progress_callback,
            begin_callback=begin_callback,
        )


def _execute_shared_production_chain_impl(
    *,
    config: Mapping[str, Any],
    job_id: UUID,
    plan: Mapping[str, Any],
    progress_callback: Any,
    begin_callback: Any,
) -> None:
    """实际执行BaoStock来源、TDX成员、基础画像与研究全链路。"""
    from stock_a.application.pg_price_profiles import (
        SOURCE_SYMBOL_PROFILE_SCOPE,
        run_source_symbol_price_profile,
    )
    from stock_a.application.runtime_config import _CONFIG_ROOT
    from stock_a.contracts import load_price_profile_contract

    selected_sources = set(plan.get("source_modules", ()))
    base_modules = set(plan.get("base_modules", ()))
    research_modules = set(plan.get("research_modules", ()))
    resolved_unit_keys: set[tuple[str, date, str]] = set()
    incomplete_stage_errors: list[tuple[str, str]] = []
    baostock_prices_error: tuple[str, str] | None = None
    source_capture_id: int | None = None
    failed_sources: set[str] = set()
    complete_progress_statuses = {
        "COMPLETED",
        "ALREADY_COMPLETE",
        "NO_CHANGE",
        "CLEARED",
        "NOT_DUE",
        "SKIPPED_BY_USER",
        "SKIPPED_NOT_IMPLEMENTED",
    }

    def unit_key(unit: Mapping[str, Any]) -> tuple[str, date, str]:
        return (
            str(unit["stage_code"]),
            unit["target_session"],
            str(unit["business_table"]),
        )

    def mark_units_incomplete(
        units: Sequence[Mapping[str, Any]],
        *,
        stage_code: str | None,
        error: Exception,
        message_prefix: str,
        unit_source_capture_id: int | None = None,
        profile_revision: str | None = None,
        producer_version: str | None = None,
        industry_snapshot_id: int | None = None,
        concept_snapshot_id: int | None = None,
    ) -> None:
        if not units:
            return
        error_code = str(getattr(error, "code", type(error).__name__))
        batch_units = [
            {
                "stage_code": stage_code or str(unit["stage_code"]),
                "target_session": unit["target_session"],
                "business_table": str(unit["business_table"]),
                "rule_ids": (
                    (str(unit["formal_cohort_rule_id"]),)
                    if unit.get("formal_cohort_rule_id")
                    else None
                ),
            }
            for unit in units
        ]
        data_job_pg.mark_progress_unavailable_batch(
            config,
            job_id=job_id,
            units=batch_units,
            status="INCOMPLETE",
            error_code=error_code,
            error_message=f"{message_prefix}：{str(error)[:500]}",
            source_capture_id=unit_source_capture_id
            if unit_source_capture_id is not None
            else source_capture_id,
            profile_revision=profile_revision,
            producer_version=producer_version,
            industry_snapshot_id=industry_snapshot_id,
            concept_snapshot_id=concept_snapshot_id,
        )
        for unit in units:
            resolved_unit_keys.add(unit_key(unit))

    def _invalidate_r03_for_upstream_recompute(
        from_session: date,
        *,
        upstream_module: str = "CORE_PROFILE",
        profile_revision_filter: str | None = None,
        universe_version_filter: str | None = None,
    ) -> None:
        """与清理路径共享同一 _resolve_r03_upstream_cascade_plan 与精确事务失效实现。"""
        from stock_a.application import data_jobs_exdiv as _exdiv_inv
        from stock_a.storage.postgres import source_raw as _sr_inv

        versions_arg = [{"target_session": from_session, "version_key": {}}]
        with _sr_inv._transaction(config, write=True, statement_timeout_ms=60000) as (
            _c,
            _cur,
            _,
        ):
            preserve_before_arg, preserve_evidence_arg = (
                _exdiv_inv.resolve_r03_upstream_cascade_preserve_bounds(
                    _cur, plan=plan, from_session=from_session, cutoff=cutoff
                )
            )
            r03_plan = data_job_pg._resolve_r03_upstream_cascade_plan(
                _cur,
                module_code=upstream_module,
                versions=versions_arg,
                cutoff=cutoff,
                preserve_frozen_t0_before=preserve_before_arg,
            )
            if not (
                r03_plan["sector_sessions"]
                or r03_plan["rotation_episode_cutoffs"]
                or r03_plan["market_sessions"]
            ):
                return
            _cnts, _sess, inv_rows = (
                data_job_pg.apply_r03_upstream_cascade_invalidation(
                    _cur,
                    r03_plan=r03_plan,
                    cutoff=cutoff,
                    current_job_id=job_id,
                    error_code="UPSTREAM_RECOMPUTED",
                    error_message="上游输入已修订重算，R03后继需按依赖重算。",
                    preserve_frozen_t0_before=preserve_before_arg,
                    preserve_frozen_evidence_before=preserve_evidence_arg,
                )
            )
            for inv_jid in {r[0] for r in inv_rows}:
                _cur.execute(
                    """
                    UPDATE stock.data_jobs j
                    SET status='INCOMPLETE',
                        completed_units=(
                            SELECT count(*) FROM stock.data_job_progress p
                            WHERE p.job_id=j.job_id
                              AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                               'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                        ),
                        last_error_code='UPSTREAM_RECOMPUTED',
                        last_error_message='上游输入已修订重算，R03板块后继需重算。',
                        updated_at=clock_timestamp(), completed_at=clock_timestamp()
                    WHERE job_id=%s AND status IN ('COMPLETED','NO_CHANGE')
                    """,
                    (inv_jid,),
                )

    prepared_sector_snapshots = plan.get("_prepared_sector_snapshots")
    if (
        prepared_sector_snapshots is None
        and plan.get("mode") == "INITIALIZE"
        and plan.get("initialization_mode") == "REUSE_RAW"
        and int(plan.get("history_session_count") or 0) == 0
    ):
        snapshot_pair = plan.get("sector_snapshot_pair")
        snapshot_ids = (
            snapshot_pair.get("snapshot_ids")
            if isinstance(snapshot_pair, Mapping)
            else None
        )
        if isinstance(snapshot_ids, Mapping):
            prepared_sector_snapshots = {
                "reuse_existing_snapshot_ids": dict(snapshot_ids)
            }
    if prepared_sector_snapshots is None and plan.get("mode") == "MANUAL_DAILY":
        cutoff_day = date.fromisoformat(plan["research_cutoff"])
        if cutoff_day < _current_shanghai_date():
            snapshot_pair = plan.get("sector_snapshot_pair")
            snapshot_ids = (
                snapshot_pair.get("snapshot_ids")
                if isinstance(snapshot_pair, Mapping)
                else None
            )
            if isinstance(snapshot_ids, Mapping):
                prepared_sector_snapshots = {
                    "reuse_existing_snapshot_ids": dict(snapshot_ids)
                }
    try:
        tdx_res = _persist_sector_membership_stage(
            config=config,
            job_id=job_id,
            plan=plan,
            progress_callback=progress_callback,
            begin_callback=begin_callback,
            prepared_snapshots=prepared_sector_snapshots,
        )
        if isinstance(tdx_res, Mapping) and isinstance(plan, dict):
            ws = tdx_res.get("write_summary")
            ws_map = ws if isinstance(ws, Mapping) else tdx_res
            if (
                int(ws_map.get("inserted_snapshot_rows", 0) or 0) > 0
                or int(ws_map.get("inserted_member_rows", 0) or 0) > 0
            ):
                plan["_tdx_sector_membership_changed"] = True
                tdx_target_day = date.fromisoformat(plan["target_session"])
                tdx_cutoff_day = date.fromisoformat(plan["research_cutoff"])
                tdx_inv = ws_map.get("invalidation_result")
                if tdx_inv is None:
                    tdx_inv = tdx_res.get("invalidation_result")
                plan["_tdx_revision_invalidation"] = tdx_inv
                # 若本任务内已选板块派生在计划阶段曾被标记为 NO_CHANGE，修订后需复位为 NOT_STARTED 重新生成。
                sector_derived_stages = {
                    "R03_SECTOR_NATIVE",
                    "R03_SECTOR_ROTATION",
                    "R03_SECTOR_OVERLAP",
                    "R03_SECTOR_LOO",
                    "SECTOR_PULSE",
                    "SECTOR_TRANSITION",
                    "SECTOR_FOLLOWUP",
                }
                for unit in plan.get("stage_units", ()):
                    u_sess = unit.get("target_session")
                    u_date = (
                        u_sess
                        if isinstance(u_sess, date)
                        else (
                            date.fromisoformat(u_sess)
                            if isinstance(u_sess, str) and u_sess
                            else None
                        )
                    )
                    if (
                        unit.get("stage_code") in sector_derived_stages
                        and unit.get("status") == "NO_CHANGE"
                        and u_date is not None
                        and tdx_target_day <= u_date <= tdx_cutoff_day
                    ):
                        unit["status"] = "NOT_STARTED"
    except Exception as error:  # noqa: BLE001 - 独立来源失败仅阻断依赖它的板块派生，不阻断不相关的BaoStock来源。
        failed_sources.add("TDX_SECTOR_MEMBERS")
        tdx_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
            and unit.get("status") == "NOT_STARTED"
        ]
        mark_units_incomplete(
            tdx_units,
            stage_code="SOURCE_SECTOR_MEMBERS",
            error=error,
            message_prefix="TDX行业/GN板块成员来源未完成",
        )
        sector_dependent_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("status") == "NOT_STARTED"
            and unit.get("stage_code")
            in {
                "R03_SECTOR_NATIVE",
                "R03_SECTOR_ROTATION",
                "R03_SECTOR_OVERLAP",
                "R03_SECTOR_LOO",
                "SECTOR_PULSE",
                "SECTOR_TRANSITION",
                "SECTOR_FOLLOWUP",
            }
        ]
        if sector_dependent_units:
            mark_units_incomplete(
                sector_dependent_units,
                stage_code=None,
                error=error,
                message_prefix="前置TDX行业/GN板块成员来源未完成，依赖板块派生保持未执行",
            )
        incomplete_stage_errors.append(
            (
                str(getattr(error, "code", type(error).__name__)),
                f"TDX行业/GN板块成员来源未完成：{str(error)[:300]}",
            )
        )

    official_sessions_for_sources: Sequence[date] | None = None
    if selected_sources & {
        "BAOSTOCK_PRICES",
        "BAOSTOCK_UNIVERSE",
        "BAOSTOCK_MARKET_INDICES",
    }:
        _calendar_id, _calendar_revision, official_sessions_for_sources = (
            _load_official_sessions(date.fromisoformat(plan["research_cutoff"]))
        )

    if "BAOSTOCK_UNIVERSE" in selected_sources:
        assert official_sessions_for_sources is not None
        try:
            universe_result = _execute_baostock_universe_stage(
                config=config,
                job_id=job_id,
                plan=plan,
                official_sessions=official_sessions_for_sources,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
            if isinstance(universe_result, Mapping) and isinstance(plan, dict):
                plan["_universe_source_capture_id"] = int(
                    universe_result["source_capture_id"]
                )
                plan["_universe_written_directory_sessions"] = {
                    str(item)
                    for item in (universe_result.get("directory_sessions") or ())
                    if item
                }
                basic_cap_val = universe_result.get("basic_source_capture_id")
                plan["_universe_basic_source_capture_id"] = (
                    int(basic_cap_val) if type(basic_cap_val) is int else None
                )
                univ_recompute = universe_result.get(
                    "invalidation_recompute_sessions_by_table"
                )
                if isinstance(univ_recompute, Mapping) and univ_recompute:
                    (
                        univ_dyn_units,
                        univ_dyn_days,
                        _univ_extra_stage_mod,
                    ) = _apply_dynamic_recompute_units_to_plan(
                        plan,
                        recompute_sessions_by_table=univ_recompute,
                        base_modules=base_modules,
                        research_modules=research_modules,
                    )
                    if univ_dyn_units:
                        data_job_pg.register_dynamic_progress_units(
                            config,
                            job_id=job_id,
                            units=univ_dyn_units,
                        )
                    if univ_dyn_days:
                        univ_cutoff_d = date.fromisoformat(plan["research_cutoff"])
                        univ_dyn_px = _check_baostock_prices_window_complete(
                            config,
                            sessions=univ_dyn_days,
                            cutoff=univ_cutoff_d,
                        )
                        for ck, smap in univ_dyn_px[
                            "endpoint_capture_ids_by_session_coordinate"
                        ].items():
                            plan.setdefault(
                                "endpoint_capture_ids_by_session_coordinate",
                                {},
                            ).setdefault(ck, {}).update(smap)
                        plan.setdefault("endpoint_capture_ids_by_session", {}).update(
                            univ_dyn_px["endpoint_capture_ids_by_session"]
                        )
                        base_prof_win = int(
                            plan.get("profile_history_session_count") or 1
                        )
                        prof_win_map = plan.setdefault(
                            "profile_history_session_counts_by_session", {}
                        )
                        off_idx_map = {
                            d: idx
                            for idx, d in enumerate(official_sessions_for_sources)
                        }
                        for d_obj in univ_dyn_days:
                            d_iso = d_obj.isoformat()
                            if d_iso not in prof_win_map and d_obj in off_idx_map:
                                prof_win_map[d_iso] = min(
                                    base_prof_win, off_idx_map[d_obj] + 1
                                )
        except Exception as error:  # noqa: BLE001 - 独立来源失败隔离，不阻断其他无依赖来源；熔断保护须完整保留确认指纹并立即中断。
            failed_sources.add("BAOSTOCK_UNIVERSE")
            universe_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
                and unit.get("status") == "NOT_STARTED"
            ]
            err_code = str(getattr(error, "code", type(error).__name__))
            is_guard_err = err_code == "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
            mark_units_incomplete(
                universe_units,
                stage_code="SOURCE_BAOSTOCK_UNIVERSE",
                error=error,
                message_prefix="BaoStock全A名录与交易状态来源未完成",
            )
            if is_guard_err:
                guard_msg = str(error)
                dep_units = [
                    unit
                    for unit in plan.get("stage_units", ())
                    if unit.get("status") == "NOT_STARTED"
                    and unit.get("stage_code") != "SOURCE_BAOSTOCK_UNIVERSE"
                ]
                if dep_units:
                    mark_units_incomplete(
                        dep_units,
                        stage_code=None,
                        error=DataJobError(
                            "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                            guard_msg,
                            status=409,
                        ),
                        message_prefix="前置BaoStock名录/基础资料触发大范围清空熔断保护",
                    )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    guard_msg,
                    status=409,
                ) from error
            incomplete_stage_errors.append(
                (
                    err_code,
                    f"BaoStock名录来源未完成：{str(error)[:300]}",
                )
            )

    if "BAOSTOCK_MARKET_INDICES" in selected_sources:
        assert official_sessions_for_sources is not None
        try:
            index_result = _execute_baostock_market_indices_stage(
                config=config,
                job_id=job_id,
                plan=plan,
                official_sessions=official_sessions_for_sources,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
            if isinstance(index_result, Mapping) and isinstance(plan, dict):
                plan["_index_source_capture_id"] = int(
                    index_result["source_capture_id"]
                )
                idx_recompute = index_result.get(
                    "invalidation_recompute_sessions_by_table"
                )
                if isinstance(idx_recompute, Mapping) and idx_recompute:
                    (
                        idx_dyn_units,
                        _idx_dyn_days,
                        _idx_extra_stage_mod,
                    ) = _apply_dynamic_recompute_units_to_plan(
                        plan,
                        recompute_sessions_by_table=idx_recompute,
                        base_modules=base_modules,
                        research_modules=research_modules,
                    )
                    if idx_dyn_units:
                        data_job_pg.register_dynamic_progress_units(
                            config,
                            job_id=job_id,
                            units=idx_dyn_units,
                        )
        except Exception as error:  # noqa: BLE001 - 指数来源失败不阻断独立股票价格来源；熔断保护须完整保留确认指纹并立即中断。
            failed_sources.add("BAOSTOCK_MARKET_INDICES")
            index_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
                and unit.get("status") == "NOT_STARTED"
            ]
            err_code = str(getattr(error, "code", type(error).__name__))
            is_guard_err = err_code == "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
            mark_units_incomplete(
                index_units,
                stage_code="SOURCE_BAOSTOCK_MARKET_INDICES",
                error=error,
                message_prefix="BaoStock大盘指数来源未完成",
            )
            if is_guard_err:
                guard_msg = str(error)
                dep_units = [
                    unit
                    for unit in plan.get("stage_units", ())
                    if unit.get("status") == "NOT_STARTED"
                    and unit.get("stage_code") != "SOURCE_BAOSTOCK_MARKET_INDICES"
                ]
                if dep_units:
                    mark_units_incomplete(
                        dep_units,
                        stage_code=None,
                        error=DataJobError(
                            "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                            guard_msg,
                            status=409,
                        ),
                        message_prefix="前置BaoStock大盘指数触发大范围清空熔断保护",
                    )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    guard_msg,
                    status=409,
                ) from error
            incomplete_stage_errors.append(
                (
                    str(getattr(error, "code", type(error).__name__)),
                    f"BaoStock大盘指数来源未完成：{str(error)[:300]}",
                )
            )

    if "BAOSTOCK_PRICES" in selected_sources:
        assert official_sessions_for_sources is not None
        try:
            source_result = _execute_baostock_source_stage(
                config=config,
                job_id=job_id,
                plan=plan,
                official_sessions=official_sessions_for_sources,
                progress_callback=progress_callback,
                begin_callback=begin_callback,
            )
            if not isinstance(source_result, Mapping) or source_result.get(
                "status"
            ) not in {
                "COMPLETED",
                "ALREADY_COMPLETE",
            }:
                raise DataJobError(
                    str(
                        (source_result or {}).get(
                            "reason_code", "BAOSTOCK_SOURCE_CAPTURE_INCOMPLETE"
                        )
                    ),
                    str(
                        (source_result or {}).get("reason_detail")
                        or "BaoStock paired capture未完成；依赖它的研究阶段保持未执行。"
                    ),
                    status=409,
                )
            source_sessions = tuple(plan.get("raw_history_sessions", ()))
            source_session_dates = tuple(
                date.fromisoformat(s) if isinstance(s, str) else s
                for s in source_sessions
            )
            px_state = (
                source_result.get("price_window_state")
                if isinstance(source_result.get("price_window_state"), Mapping)
                else _check_baostock_prices_window_complete(
                    config,
                    sessions=source_session_dates,
                    cutoff=date.fromisoformat(plan["research_cutoff"]),
                )
            )
            if not px_state.get("complete"):
                reasons = "; ".join(
                    str(r) for r in (px_state.get("incomplete_reasons") or ())
                )
                raise DataJobError(
                    "BAOSTOCK_PRICE_WINDOW_INCOMPLETE",
                    (
                        f"BaoStock双坐标价格窗口未通过独立完整性核验（{px_state.get('window_status')}）："
                        f"{reasons or '存在覆盖不完整或同日同坐标捕获冲突'}；依赖它的研究阶段保持未执行。"
                    ),
                    status=409,
                )
            resolved_target_cap = px_state.get("target_capture_id")
            source_capture_id = (
                int(resolved_target_cap)
                if type(resolved_target_cap) is int and resolved_target_cap > 0
                else (
                    int(source_result["source_capture_id"])
                    if type(source_result.get("source_capture_id")) is int
                    else None
                )
            )
            if isinstance(plan, dict):
                # 从当前PG真实目录事实逐日逐坐标合并捕获映射，保留既有历史日映射，严禁用单一capture覆盖全历史窗口。
                existing_ep_coord = plan.get(
                    "endpoint_capture_ids_by_session_coordinate"
                )
                merged_ep_coord: dict[str, dict[str, int]] = (
                    {
                        k: dict(v)
                        for k, v in existing_ep_coord.items()
                        if isinstance(v, Mapping)
                    }
                    if isinstance(existing_ep_coord, Mapping)
                    else {}
                )
                for coord_k, sess_map in px_state[
                    "endpoint_capture_ids_by_session_coordinate"
                ].items():
                    prev_map = merged_ep_coord.get(coord_k, {})
                    prev_map.update(sess_map)
                    merged_ep_coord[coord_k] = prev_map
                plan["endpoint_capture_ids_by_session_coordinate"] = merged_ep_coord

                existing_ep = plan.get("endpoint_capture_ids_by_session")
                merged_ep = (
                    dict(existing_ep) if isinstance(existing_ep, Mapping) else {}
                )
                merged_ep.update(px_state["endpoint_capture_ids_by_session"])
                plan["endpoint_capture_ids_by_session"] = merged_ep
                plan["price_capture_inputs"] = list(px_state["price_capture_inputs"])
                preview = plan.get("source_capture_preview")
                if isinstance(preview, dict):
                    preview["versions"] = plan["price_capture_inputs"]
                    preview["window_status"] = px_state["window_status"]
                    preview["source_capture_id"] = (
                        source_capture_id
                        if px_state["window_status"] == "PAIRED_CAPTURE_ID_AVAILABLE"
                        else None
                    )
        except Exception as error:  # noqa: BLE001 - 价格来源失败仅阻断依赖它的后继，不回滚已提交的独立来源。
            failed_sources.add("BAOSTOCK_PRICES")
            price_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
                and unit.get("status") == "NOT_STARTED"
            ]
            mark_units_incomplete(
                price_units,
                stage_code="SOURCE_BAOSTOCK_PRICES",
                error=error,
                message_prefix="BaoStock双坐标日线价格来源未完成",
            )
            err_code_px = str(getattr(error, "code", type(error).__name__))
            baostock_prices_error = (
                err_code_px,
                str(error)
                if err_code_px == "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
                else f"BaoStock双坐标日线价格来源未完成：{str(error)[:300]}",
            )
            incomplete_stage_errors.append(baostock_prices_error)
        # E05：来源本身独立提交成功后，在独立 try 中完成价格修订与除权换基动态单元登记，
        # 绝不将派生失效/动态登记异常误归类为 BAOSTOCK_SOURCE_CAPTURE_INCOMPLETE。
        if "BAOSTOCK_PRICES" not in failed_sources and isinstance(plan, dict):
            try:
                px_rev_recompute = plan.get("_price_revision_invalidation_recompute")
                if isinstance(px_rev_recompute, Mapping) and px_rev_recompute:
                    px_rev_map = {
                        str(k): sorted(v) for k, v in px_rev_recompute.items() if v
                    }
                    if px_rev_map:
                        (
                            px_dyn_units,
                            px_dyn_days,
                            _px_extra_stage_mod,
                        ) = _apply_dynamic_recompute_units_to_plan(
                            plan,
                            recompute_sessions_by_table=px_rev_map,
                            base_modules=base_modules,
                            research_modules=research_modules,
                        )
                        if px_dyn_units:
                            data_job_pg.register_dynamic_progress_units(
                                config,
                                job_id=job_id,
                                units=px_dyn_units,
                            )
                        if px_dyn_days:
                            px_cutoff_d = date.fromisoformat(plan["research_cutoff"])
                            px_dyn_cov = _check_baostock_prices_window_complete(
                                config,
                                sessions=px_dyn_days,
                                cutoff=px_cutoff_d,
                            )
                            for ck, smap in px_dyn_cov[
                                "endpoint_capture_ids_by_session_coordinate"
                            ].items():
                                plan.setdefault(
                                    "endpoint_capture_ids_by_session_coordinate",
                                    {},
                                ).setdefault(ck, {}).update(smap)
                            plan.setdefault(
                                "endpoint_capture_ids_by_session", {}
                            ).update(px_dyn_cov["endpoint_capture_ids_by_session"])
                from stock_a.application.data_jobs_exdiv import (
                    register_ex_dividend_dynamic_recompute_units,
                )

                register_ex_dividend_dynamic_recompute_units(
                    config=config,
                    job_id=job_id,
                    plan=plan,
                    base_modules=base_modules,
                    research_modules=research_modules,
                )
            except Exception as dyn_error:  # noqa: BLE001
                err_code = str(
                    getattr(dyn_error, "code", "EX_DIVIDEND_POST_REBASE_PLAN_FAILED")
                )
                raise DataJobError(
                    err_code,
                    f"除权换基来源已提交，但动态重算单元登记失败（{err_code}）：{str(dyn_error)[:300]}",
                    status=409,
                ) from dyn_error
    financial_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "FUND_QUARTER"
        and unit.get("status") == "NOT_STARTED"
    ]
    if financial_units:
        from stock_a.application.fundamental import refresh_configured_quarters

        try:
            for unit in financial_units:
                begin_callback(job_id=job_id, units=(unit,))
            basic_capture = plan.get("_universe_basic_source_capture_id")
            daily_scope = plan.get("daily_scope_summary")
            if basic_capture is None and isinstance(daily_scope, Mapping):
                basic_capture = daily_scope.get("fundamental_basic_capture_id")
            fundamental_result = refresh_configured_quarters(
                config,
                target_session=date.fromisoformat(plan["target_session"]),
                cutoff=date.fromisoformat(plan["research_cutoff"]),
                stock_basic_capture_id=basic_capture,
            )
            if isinstance(plan, dict):
                plan["_fundamental_source_result"] = fundamental_result
            financial_progress = plan.get("_live_progress_callback")
            if callable(financial_progress):
                financial_progress({"fundamental_source": fundamental_result})
            for unit in financial_units:
                status = fundamental_result["status"]
                if status in {"COMPLETED", "NO_CHANGE"}:
                    verified_rows = fundamental_result.get("verified_checks", 0)
                    data_job_pg.mark_progress_verified(
                        config,
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        verified_rows=verified_rows,
                        expected_rows=verified_rows,
                        inserted_rows=0,
                        updated_rows=0,
                        quality_status="COMPLETE_BUSINESS_KEY_READBACK",
                        no_change=status == "NO_CHANGE",
                    )
                else:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        status="INCOMPLETE" if status == "PARTIAL" else "NOT_COMPUTED",
                        error_code=fundamental_result.get(
                            "reason", "FUND_QUARTER_PENDING"
                        ),
                        error_message="季频财务检查仍有来源缺口、待检查键或请求失败。",
                    )
                resolved_unit_keys.add(unit_key(unit))
        except Exception as error:  # noqa: BLE001 - 财务失败不回滚独立来源。
            incomplete_stage_errors.append(
                (
                    str(getattr(error, "code", type(error).__name__)),
                    f"季频财务来源未闭合：{str(error)[:300]}",
                )
            )
    for unit in plan.get("stage_units", ()):
        if (
            unit.get("stage_code") != "FUND_CHANGE"
            or unit.get("status") != "NOT_STARTED"
        ):
            continue
        from stock_a.storage.postgres.fundamental import repair_missing_fund_changes

        begin_callback(job_id=job_id, units=(unit,))
        try:
            through = unit["target_session"]
            result = repair_missing_fund_changes(
                config,
                through=through,
                budget=config["source_policy"]["baostock_primary"]["request_budget"][
                    "max_api_calls_per_batch"
                ],
            )
            stage_key = {
                "job_id": job_id,
                "stage_code": "FUND_CHANGE",
                "target_session": through,
                "business_table": unit["business_table"],
            }
            if (
                result["budget_exhausted"]
                and repair_missing_fund_changes(
                    config, through=through, budget=1, inspect_only=True
                )["pending"]
            ):
                data_job_pg.mark_progress_unavailable(
                    config,
                    **stage_key,
                    status="INCOMPLETE",
                    error_code="FUND_CHANGE_PENDING",
                    error_message="本批恢复预算已用完，已存季报仍有派生键待补。",
                )
            else:
                count = result["verified_rows"]
                data_job_pg.mark_progress_verified(
                    config,
                    **stage_key,
                    verified_rows=count,
                    expected_rows=count,
                    inserted_rows=0,
                    updated_rows=0,
                    quality_status="COMPLETE_BUSINESS_KEY_READBACK",
                    no_change=count == 0,
                )
            resolved_unit_keys.add(unit_key(unit))
        except Exception as error:  # noqa: BLE001
            incomplete_stage_errors.append(
                (
                    str(getattr(error, "code", type(error).__name__)),
                    f"财务派生事实补缺未闭合：{str(error)[:300]}",
                )
            )
    valuation_units = [
        unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "FUND_VALUATION"
        and unit.get("status") == "NOT_STARTED"
    ]
    if valuation_units:
        from stock_a.application.fundamental import refresh_missing_valuations
        from stock_a.storage.postgres.fundamental import read_valuation_coverage

        daily_scope = plan.get("daily_scope_summary")
        repair_day = (
            daily_scope.get("valuation_pending_session")
            if isinstance(daily_scope, Mapping)
            else None
        )
        valuation_cutoff = date.fromisoformat(plan["research_cutoff"])
        for unit in valuation_units:
            day = unit["target_session"]
            try:
                begin_callback(job_id=job_id, units=(unit,))
                valuation_result = (
                    refresh_missing_valuations(
                        config, session=day, cutoff=valuation_cutoff
                    )
                    if day.isoformat() == repair_day
                    else None
                )
                coverage = read_valuation_coverage(
                    config, session=day, cutoff=valuation_cutoff
                )
                status = coverage["response_status"]
                if status == "COMPLETE":
                    verified = coverage["valuation_rows"]
                    data_job_pg.mark_progress_verified(
                        config,
                        job_id=job_id,
                        stage_code="FUND_VALUATION",
                        target_session=day,
                        business_table=unit["business_table"],
                        expected_rows=coverage["raw_keys"],
                        verified_rows=verified,
                        inserted_rows=valuation_result["verified_rows"]
                        if valuation_result
                        else 0,
                        updated_rows=0,
                        quality_status="COMPLETE_BUSINESS_KEY_READBACK",
                        no_change=valuation_result is not None
                        and valuation_result["status"] == "NO_CHANGE",
                    )
                else:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="FUND_VALUATION",
                        target_session=day,
                        business_table=unit["business_table"],
                        status="INCOMPLETE" if status == "PARTIAL" else "NOT_COMPUTED",
                        error_code=(valuation_result or {}).get(
                            "reason", "FUND_VALUATION_PENDING"
                        ),
                        error_message="估值补缺仍有未返回或尚未尝试的证券日。",
                    )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"估值补缺({day})未闭合：{str(error)[:300]}",
                    )
                )
    if "BAOSTOCK_PRICES" in failed_sources:
        dependent_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("status") == "NOT_STARTED"
            and unit.get("stage_code")
            not in {
                "SOURCE_SECTOR_MEMBERS",
                "SOURCE_BAOSTOCK_UNIVERSE",
                "SOURCE_BAOSTOCK_MARKET_INDICES",
                "SOURCE_BAOSTOCK_PRICES",
                "BUSINESS_RESET",
                "FUND_QUARTER",
                "FUND_CHANGE",
                "FUND_VALUATION",
            }
        ]
        if dependent_units:
            root_code, root_msg = (
                baostock_prices_error
                if baostock_prices_error is not None
                else incomplete_stage_errors[-1]
            )
            dep_err_code = (
                root_code
                if str(root_code).startswith("EX_DIVIDEND_")
                else "BAOSTOCK_SOURCE_CAPTURE_INCOMPLETE"
            )
            mark_units_incomplete(
                dependent_units,
                stage_code=None,
                error=DataJobError(
                    dep_err_code,
                    f"前置BaoStock价格阶段异常（{root_code}：{root_msg[:260]}）；依赖它的基础与研究阶段保持未执行。",
                    status=409,
                ),
                message_prefix="前置BaoStock价格来源未完成",
            )
        code, message = (
            baostock_prices_error
            if baostock_prices_error is not None
            else incomplete_stage_errors[0]
        )
        raise DataJobError(code, message, status=409)
    elif (
        source_capture_id is None
        and (base_modules or research_modules)
        and any(
            unit.get("stage_code")
            not in {
                "SOURCE_BAOSTOCK_PRICES",
                "SOURCE_BAOSTOCK_UNIVERSE",
                "SOURCE_BAOSTOCK_MARKET_INDICES",
                "SOURCE_SECTOR_MEMBERS",
                "BUSINESS_RESET",
                "FUND_QUARTER",
                "FUND_CHANGE",
                "FUND_VALUATION",
            }
            and unit.get("status") == "NOT_STARTED"
            for unit in plan.get("stage_units", ())
        )
    ):
        capture_inputs = plan.get("price_capture_inputs", ())
        capture_ids = {
            item.get("source_capture_id")
            for item in capture_inputs
            if isinstance(item, Mapping)
            and item.get("price_coordinate") in {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
            and type(item.get("source_capture_id")) is int
        }
        window_status = (
            plan.get("source_capture_preview", {}).get("window_status")
            if isinstance(plan.get("source_capture_preview"), Mapping)
            else None
        )
        ep_caps = plan.get("endpoint_capture_ids_by_session")
        target_cap = (
            ep_caps.get(plan.get("target_session"))
            if isinstance(ep_caps, Mapping)
            else None
        )
        if window_status == "PER_SESSION_COORDINATE_CAPTURES" and bool(capture_inputs):
            source_capture_id = int(target_cap) if type(target_cap) is int else None
        elif (
            len(capture_ids) != 1
            or type(next(iter(capture_ids), None)) is not int
            or not capture_inputs
        ):
            raise DataJobError(
                "BAOSTOCK_PAIRED_CAPTURE_REQUIRED",
                "派生任务必须解析到截止内实际坐标来源捕获。",
                status=409,
            )
        else:
            source_capture_id = int(next(iter(capture_ids)))
    if isinstance(plan, dict) and source_capture_id is not None:
        plan["_paired_source_capture_id"] = source_capture_id

    planned_limit_day_days = {
        unit["target_session"]
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "LIMIT_RESEARCH_DAY"
        and unit.get("status") == "NOT_STARTED"
    }
    planned_limit_outcome_days = {
        unit["target_session"]
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "LIMIT_RESEARCH_OUTCOME"
        and unit.get("status") == "NOT_STARTED"
    }
    planned_limit_days = planned_limit_day_days | planned_limit_outcome_days
    planned_limit_birth_days = {
        unit["target_session"]
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") == "LIMIT_RESEARCH_EVENTS"
        and unit.get("status") == "NOT_STARTED"
    }
    finish_limit_tracking = None
    daily_scope = plan.get("daily_scope_summary")
    limit_scope_error = (
        daily_scope.get("limit_scope_error")
        if isinstance(daily_scope, Mapping)
        else None
    )
    if limit_scope_error:
        incomplete_stage_errors.append(
            ("LIMIT_RESEARCH_SCOPE_UNAVAILABLE", limit_scope_error)
        )
    if isinstance(daily_scope, Mapping) and daily_scope.get("fundamental_plan_error"):
        incomplete_stage_errors.append(
            ("FUNDAMENTAL_SCOPE_UNAVAILABLE", daily_scope["fundamental_plan_error"])
        )
    if (
        not base_modules
        and not research_modules
        and not planned_limit_days
        and not planned_limit_birth_days
    ):
        if selected_sources - _ALL_SOURCE_MODULES:
            raise DataJobError(
                "DATA_JOB_SOURCE_MODULE_INVALID",
                "来源层只能选择BaoStock价格、主资料/名录、参考指数和TDX行业/GN成员关系。",
                status=409,
            )
        if incomplete_stage_errors:
            code, message = incomplete_stage_errors[0]
            raise DataJobError(code, message, status=409)
        return
    cutoff = date.fromisoformat(plan["research_cutoff"])
    _, _, cal_revision, calendar_sessions = _load_calendar(cutoff)
    session_set_cal = set(calendar_sessions)
    session_index_cal = {
        session: index for index, session in enumerate(calendar_sessions)
    }
    from stock_a.storage.postgres.data_jobs_invalidation import (
        LargeInvalidationConfirmationRequiredError,
    )

    derived_guard_days = 15 if plan.get("mode") == "MANUAL_DAILY" else None
    derived_confirmed_fp = (
        plan.get("_large_invalidation_fingerprint")
        if isinstance(plan.get("_large_invalidation_fingerprint"), str)
        else None
    )
    specialty_ready = has_applied_migration(config, 127)
    limit_units: dict[tuple[str, date], dict[str, Any]] = {
        (unit["stage_code"], unit["target_session"]): unit
        for unit in plan.get("stage_units", ())
        if unit.get("stage_code") in _LIMIT_RESEARCH_STAGE_TABLES
        and unit.get("status") == "NOT_STARTED"
    }
    started_limit_units: set[tuple[str, date]] = set()
    post_limit_births: set[date] = set()
    post_limit_tracking: set[date] = set()
    post_limit_outcomes: set[date] = set()
    post_limit_m5_due_check_days: set[date] = set()
    _LIMIT_BIRTH_TABLES = frozenset(
        {
            "stock.limit_research_event",
            "stock.limit_research_coverage_day",
            "stock.limit_research_coverage_board_day",
        }
    )
    _LIMIT_DAY_TABLES = frozenset(
        {
            "stock.limit_tracking_day",
            "stock.limit_event_observation",
            "stock.limit_stock_day",
            "stock.limit_stock_board_change",
        }
    )

    def _begin_limit_stage_shared(stage: str, day: date) -> None:
        key = (stage, day)
        unit = limit_units.get(key)
        if unit is None or (
            key not in started_limit_units and unit.get("status") != "NOT_STARTED"
        ):
            new_units: list[dict[str, Any]] = []
            _unit(
                new_units,
                stage=stage,
                target_session=day,
                business_table=_LIMIT_RESEARCH_STAGE_TABLES[stage],
            )
            (unit,) = new_units
            data_job_pg.register_dynamic_progress_units(
                config, job_id=job_id, units=new_units
            )
            plan["stage_units"] = [
                row
                for row in plan.get("stage_units", ())
                if unit_key(row) != unit_key(unit)
            ] + new_units
            plan["planned_unit_count"] = len(plan["stage_units"])
            limit_units[key] = unit
        if key not in started_limit_units:
            begin_callback(job_id=job_id, units=(unit,))
            unit["status"] = "RUNNING"
            started_limit_units.add(key)

    def _record_limit_stage_shared(
        stage: str,
        day: date,
        *,
        rows: int,
        quality: str,
        no_change: bool = False,
    ) -> None:
        _begin_limit_stage_shared(stage, day)
        unit = limit_units[stage, day]
        data_job_pg.mark_progress_verified(
            config,
            job_id=job_id,
            stage_code=stage,
            target_session=day,
            business_table=unit["business_table"],
            verified_rows=rows,
            expected_rows=rows,
            inserted_rows=0,
            updated_rows=0,
            quality_status=(
                "COMPLETE_BUSINESS_KEY_READBACK" if quality == "COMPLETE" else quality
            ),
            no_change=no_change,
            calendar_revision=cal_revision,
        )
        final_status = "NO_CHANGE" if no_change else "COMPLETED"
        unit["status"] = final_status
        uk = unit_key(unit)
        for row in plan.get("stage_units", ()):
            if unit_key(row) == uk:
                row["status"] = final_status
        started_limit_units.discard((stage, day))
        resolved_unit_keys.add(uk)

    def _mark_limit_stage_failed(
        stage: str,
        day: date,
        *,
        error: Exception,
        message_prefix: str,
    ) -> None:
        key = (stage, day)
        unit = limit_units.get(key)
        if unit is not None:
            mark_units_incomplete(
                (unit,),
                stage_code=stage,
                error=error,
                message_prefix=message_prefix,
            )
            unit["status"] = "INCOMPLETE"
            uk = unit_key(unit)
            for row in plan.get("stage_units", ()):
                if unit_key(row) == uk:
                    row["status"] = "INCOMPLETE"
            resolved_unit_keys.discard(uk)
        started_limit_units.discard(key)

    def _absorb_limit_invalidation(
        inv_report: Any,
        *,
        into_planned: bool = False,
        births_target: set[date] | None = None,
        tracking_target: set[date] | None = None,
        outcomes_target: set[date] | None = None,
        exclude_active_keys: set[tuple[str, date]] | None = None,
    ) -> None:
        """消费真实 Writer 返回的涨停专题失效报告，直接登记动态计划并撤销已失效单元的内存完成态。"""
        if not specialty_ready or not isinstance(inv_report, Mapping):
            return
        rec_raw = inv_report.get("recompute_sessions_by_table")
        if not isinstance(rec_raw, Mapping) or not rec_raw:
            return
        active_exclude = exclude_active_keys or set()
        filtered_rec: dict[str, list[str]] = {}
        for ltbl, d_list in rec_raw.items():
            valid_isos: list[str] = []
            for ds in d_list or ():
                try:
                    d_obj = ds if type(ds) is date else date.fromisoformat(str(ds))
                except ValueError:
                    continue
                if d_obj > cutoff or d_obj not in session_set_cal:
                    continue
                if ltbl in _LIMIT_BIRTH_TABLES:
                    if ("LIMIT_RESEARCH_EVENTS", d_obj) in active_exclude:
                        continue
                    valid_isos.append(d_obj.isoformat())
                    post_limit_births.add(d_obj)
                    if into_planned:
                        planned_limit_birth_days.add(d_obj)
                    if births_target is not None:
                        births_target.add(d_obj)
                    uk = ("LIMIT_RESEARCH_EVENTS", d_obj, "stock.limit_research_event")
                    resolved_unit_keys.discard(uk)
                    started_limit_units.discard(("LIMIT_RESEARCH_EVENTS", d_obj))
                elif ltbl in _LIMIT_DAY_TABLES:
                    if ("LIMIT_RESEARCH_DAY", d_obj) in active_exclude:
                        continue
                    valid_isos.append(d_obj.isoformat())
                    post_limit_tracking.add(d_obj)
                    if into_planned:
                        planned_limit_day_days.add(d_obj)
                        planned_limit_days.add(d_obj)
                    if tracking_target is not None:
                        tracking_target.add(d_obj)
                    uk = ("LIMIT_RESEARCH_DAY", d_obj, "stock.limit_tracking_day")
                    resolved_unit_keys.discard(uk)
                    started_limit_units.discard(("LIMIT_RESEARCH_DAY", d_obj))
                elif ltbl == "stock.limit_research_outcome":
                    if ("LIMIT_RESEARCH_OUTCOME", d_obj) in active_exclude:
                        continue
                    valid_isos.append(d_obj.isoformat())
                    post_limit_outcomes.add(d_obj)
                    if into_planned:
                        planned_limit_outcome_days.add(d_obj)
                        planned_limit_days.add(d_obj)
                    if outcomes_target is not None:
                        outcomes_target.add(d_obj)
                    uk = (
                        "LIMIT_RESEARCH_OUTCOME",
                        d_obj,
                        "stock.limit_research_outcome",
                    )
                    resolved_unit_keys.discard(uk)
                    started_limit_units.discard(("LIMIT_RESEARCH_OUTCOME", d_obj))
                else:
                    valid_isos.append(d_obj.isoformat())
            if valid_isos:
                filtered_rec[str(ltbl)] = sorted(set(valid_isos))
        if not filtered_rec or not isinstance(plan, dict):
            return
        dyn_units, _, _ = _apply_dynamic_recompute_units_to_plan(
            plan,
            recompute_sessions_by_table=filtered_rec,
            base_modules=base_modules,
            research_modules=research_modules,
        )
        if dyn_units:
            data_job_pg.register_dynamic_progress_units(
                config, job_id=job_id, units=dyn_units
            )
            for u in dyn_units:
                if u.get("stage_code") in _LIMIT_RESEARCH_STAGE_TABLES:
                    limit_units[(u["stage_code"], u["target_session"])] = u

    if specialty_ready and isinstance(
        plan.get("_cleanup_limit_recompute_by_table"), Mapping
    ):
        _absorb_limit_invalidation(
            {"recompute_sessions_by_table": plan["_cleanup_limit_recompute_by_table"]},
            into_planned=True,
        )

    ep_caps = plan.get("endpoint_capture_ids_by_session")
    coordinate_caps = plan.get("endpoint_capture_ids_by_session_coordinate", {})
    raw_ep_caps = (
        coordinate_caps.get("RAW_UNADJUSTED", {})
        if isinstance(coordinate_caps, Mapping)
        else {}
    )
    if "PRICE_LIMITS" in base_modules:
        from stock_a.research.price_limits import PRICE_LIMIT_CONTRACT_VERSION
        from stock_a.storage.postgres.price_limits import (
            persist_source_price_limits_for_session,
        )

        limit_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("PRICE_LIMITS", ())
        )
        for day in limit_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "PRICE_LIMITS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            day_capture_id = (
                int(raw_ep_caps[day.isoformat()])
                if isinstance(raw_ep_caps, Mapping)
                and type(raw_ep_caps.get(day.isoformat())) is int
                else source_capture_id
            )
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = persist_source_price_limits_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_capture_id,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _absorb_limit_invalidation(
                    report.get("limit_invalidation"), into_planned=True
                )
                if not report.get("universe_complete", True):
                    raise DataJobError(
                        "PRICE_LIMITS_RAW_UNIVERSE_INCOMPLETE",
                        f"涨跌停限价({day})权威RAW3总体未闭合（缺名录={not report.get('directory_available')}，缺股数={report.get('missing_directory_symbols_count', 0)}），已保旧行未清理。",
                        status=409,
                    )
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_capture_id,
                        calendar_revision=report["calendar_revision"],
                        producer_version=PRICE_LIMIT_CONTRACT_VERSION,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != report["row_count"]:
                        raise DataJobError(
                            "PRICE_LIMITS_READBACK_MISMATCH",
                            f"涨跌停限价({day})独立PG读回行数({actual_rows})与预期({report['row_count']})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="PRICE_LIMITS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=report["row_count"],
                        inserted_rows=report["row_count"],
                        quality_status="COMPLETE_RAW_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        producer_version=PRICE_LIMIT_CONTRACT_VERSION,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except LargeInvalidationConfirmationRequiredError as guard_err:
                mark_units_incomplete(
                    day_units,
                    stage_code="PRICE_LIMITS",
                    error=guard_err,
                    message_prefix="涨跌停限价触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="PRICE_LIMITS",
                    error=error,
                    message_prefix="涨跌停限价生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"涨跌停限价({day})未闭合：{str(error)[:300]}",
                    )
                )
    limit_candidate_day_set: set[date] = set()
    limit_refresh_tracking: set[date] = set()
    limit_refresh_outcomes: set[date] = set()
    limit_failed_birth_days: set[date] = set()
    limit_repair_scope: tuple[date, ...] | None = None
    limit_scope_basic_capture_id: int | None = None
    limit_explicit_recompute = specialty_ready and plan.get("operation") in {
        "RECOMPUTE",
        "CLEAR_AND_REGENERATE",
    }

    if (
        "LIMIT_UP_LADDER" in base_modules
        or planned_limit_days
        or planned_limit_birth_days
    ):
        from stock_a.research.limit_research import ACTIVE_SESSION_COUNT
        from stock_a.research.limit_up_ladder import LIMIT_UP_LADDER_CONTRACT_VERSION
        from stock_a.storage.postgres.limit_up_ladder import (
            persist_limit_up_streaks_for_session,
        )
        from stock_a.storage.postgres.price_limits import (
            persist_source_price_limits_for_session as persist_warmup_limits,
        )
        from stock_a.storage.postgres.limit_research import (
            persist_limit_birth_from_source,
            read_limit_birth_keys,
            read_limit_birth_warmup_days,
            read_limit_refresh_days,
        )

        refreshed_ladder_days = set()
        failed_ladder_days = set()
        ladder_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("LIMIT_UP_LADDER", ())
        )
        begin_limit_stage = _begin_limit_stage_shared
        record_limit_stage = _record_limit_stage_shared

        for day in ladder_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "LIMIT_UP_LADDER"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            day_capture_id = (
                int(raw_ep_caps[day.isoformat()])
                if isinstance(raw_ep_caps, Mapping)
                and type(raw_ep_caps.get(day.isoformat())) is int
                else source_capture_id
            )
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = persist_limit_up_streaks_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_capture_id,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _absorb_limit_invalidation(
                    report.get("limit_invalidation"), into_planned=True
                )
                if not report.get("universe_complete", True):
                    raise DataJobError(
                        "LIMIT_UP_LADDER_UNIVERSE_INCOMPLETE",
                        f"连板梯队({day})当日权威限价总体未闭合（缺名录={not report.get('directory_available')}，缺股数={report.get('missing_directory_symbols_count', 0)}），已保护旧行未清理，不假报完成。",
                        status=409,
                    )
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_capture_id,
                        calendar_revision=report["calendar_revision"],
                        producer_version=LIMIT_UP_LADDER_CONTRACT_VERSION,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != report["row_count"]:
                        raise DataJobError(
                            "LIMIT_UP_LADDER_READBACK_MISMATCH",
                            f"连板梯队({day})独立PG读回行数({actual_rows})与预期({report['row_count']})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="LIMIT_UP_LADDER",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=report["row_count"],
                        inserted_rows=report["row_count"],
                        quality_status="COMPLETE_RAW_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        producer_version=LIMIT_UP_LADDER_CONTRACT_VERSION,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
                refreshed_ladder_days.add(day)
            except LargeInvalidationConfirmationRequiredError as guard_err:
                failed_ladder_days.add(day)
                mark_units_incomplete(
                    day_units,
                    stage_code="LIMIT_UP_LADDER",
                    error=guard_err,
                    message_prefix="连板梯队触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                failed_ladder_days.add(day)
                mark_units_incomplete(
                    day_units,
                    stage_code="LIMIT_UP_LADDER",
                    error=error,
                    message_prefix="连板梯队生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"连板梯队({day})未闭合：{str(error)[:300]}",
                    )
                )
        explicit_limit_recompute = limit_explicit_recompute
        candidate_day_set = (
            set(ladder_days) | planned_limit_day_days if specialty_ready else set()
        )
        candidate_days = tuple(sorted(candidate_day_set | planned_limit_outcome_days))
        repair_scope = candidate_days if explicit_limit_recompute else None
        limit_candidate_day_set = set(candidate_day_set)
        limit_repair_scope = repair_scope
        refresh_births, refresh_tracking, refresh_outcomes = (
            read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=tuple(sorted(candidate_day_set)),
                sessions=calendar_sessions,
                repair_scope=repair_scope,
                split_outcomes=True,
                outcome_candidates=tuple(
                    sorted(planned_limit_outcome_days & session_set_cal)
                ),
            )
            if specialty_ready
            else (set(), set(), set())
        )
        if specialty_ready:
            refresh_births.update(
                d for d in post_limit_births if d <= cutoff and d in session_set_cal
            )
            refresh_tracking.update(
                d
                for d in (planned_limit_day_days | post_limit_tracking)
                if d <= cutoff and d in session_set_cal
            )
            refresh_outcomes.update(
                d
                for d in (planned_limit_outcome_days | post_limit_outcomes)
                if d <= cutoff and d in session_set_cal
            )
        forced_days = (
            set(ladder_days) - failed_ladder_days if explicit_limit_recompute else set()
        )
        refresh_tracking.update(forced_days)
        refresh_outcomes.update(forced_days)
        output_days = candidate_day_set | refresh_tracking
        session_index = session_index_cal
        warmup_candidates = {
            pre
            for day in output_days
            if day in session_index
            for pre in calendar_sessions[
                max(0, session_index[day] - ACTIVE_SESSION_COUNT) : session_index[day]
            ]
        } - output_days
        warmup_days = (
            read_limit_birth_warmup_days(
                config, candidates=tuple(sorted(warmup_candidates)), cutoff=cutoff
            )
            if specialty_ready
            else {}
        )
        birth_days = (
            candidate_day_set
            | (planned_limit_birth_days if specialty_ready else set())
            | refresh_births
            | warmup_days.keys()
        )
        research_days = birth_days | refresh_tracking | refresh_outcomes
        if research_days:
            scope = _check_baostock_universe_complete(
                config, sessions=tuple(sorted(research_days)), cutoff=cutoff
            )
            limit_scope_basic_capture_id = scope["basic_capture_id"]
            directory_by_day = scope["directory_capture_ids"]
            failed_birth_days = set(failed_ladder_days)
            produced_warmup_limits = set()
            for day, has_limits in sorted(warmup_days.items()):
                if has_limits:
                    continue
                try:
                    begin_limit_stage("LIMIT_RESEARCH_EVENTS", day)
                    warmup_pl_rep = persist_warmup_limits(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        stock_basic_capture_id=scope["basic_capture_id"],
                        current_job_id=job_id,
                        max_unconfirmed_invalidation_days=derived_guard_days,
                        confirmed_invalidation_fingerprint=derived_confirmed_fp,
                    )
                    _absorb_limit_invalidation(
                        warmup_pl_rep.get("limit_invalidation"),
                        births_target=refresh_births,
                        tracking_target=refresh_tracking,
                        outcomes_target=refresh_outcomes,
                        exclude_active_keys={("LIMIT_RESEARCH_EVENTS", day)},
                    )
                    produced_warmup_limits.add(day)
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=guard_err,
                        message_prefix=f"涨停专题前置限价({day})触发安全熔断保护",
                    )
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
                except Exception as error:  # noqa: BLE001
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=error,
                        message_prefix=f"涨停专题前置限价({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            str(getattr(error, "code", type(error).__name__)),
                            f"涨停专题前置限价({day})未闭合：{str(error)[:300]}",
                        )
                    )
            for day in sorted(birth_days - failed_birth_days):
                try:
                    if day in warmup_days or (
                        day in output_days
                        and day in session_index
                        and any(
                            0
                            < session_index[day] - session_index[pre]
                            <= ACTIVE_SESSION_COUNT
                            for pre in produced_warmup_limits
                        )
                    ):
                        begin_limit_stage("LIMIT_RESEARCH_EVENTS", day)
                        warmup_lad_rep = persist_limit_up_streaks_for_session(
                            config,
                            target_session=day,
                            research_cutoff=cutoff,
                            current_job_id=job_id,
                            max_unconfirmed_invalidation_days=derived_guard_days,
                            confirmed_invalidation_fingerprint=derived_confirmed_fp,
                        )
                        _absorb_limit_invalidation(
                            warmup_lad_rep.get("limit_invalidation"),
                            births_target=refresh_births,
                            tracking_target=refresh_tracking,
                            outcomes_target=refresh_outcomes,
                            exclude_active_keys={("LIMIT_RESEARCH_EVENTS", day)},
                        )
                        refreshed_ladder_days.add(day)
                    existing = read_limit_birth_keys(config, session=day, cutoff=cutoff)
                    if (
                        day not in refreshed_ladder_days
                        and day not in forced_days
                        and existing is not None
                    ):
                        record_limit_stage(
                            "LIMIT_RESEARCH_EVENTS",
                            day,
                            rows=len(existing[1]),
                            quality=existing[0],
                            no_change=True,
                        )
                        continue
                    directory_id = directory_by_day.get(day.isoformat())
                    begin_limit_stage("LIMIT_RESEARCH_EVENTS", day)
                    birth_inv_out: dict[str, Any] = {}
                    coverage = persist_limit_birth_from_source(
                        config,
                        session=day,
                        sessions=calendar_sessions,
                        cutoff=cutoff,
                        directory_capture_id=directory_id,
                        stock_basic_capture_id=scope["basic_capture_id"],
                        directory_reconciled=scope["directory_complete_by_day"].get(
                            day.isoformat(), False
                        ),
                        current_job_id=job_id,
                        invalidation_out=birth_inv_out,
                        max_unconfirmed_invalidation_days=derived_guard_days,
                        confirmed_invalidation_fingerprint=derived_confirmed_fp,
                    )
                    # N04/P05/Q02：出生纠错产生的真实物理删除日期立即纳入本次合法补算，同时排除当前正在生产的自身单元。
                    _absorb_limit_invalidation(
                        birth_inv_out,
                        births_target=refresh_births,
                        tracking_target=refresh_tracking,
                        outcomes_target=refresh_outcomes,
                        exclude_active_keys={("LIMIT_RESEARCH_EVENTS", day)},
                    )
                    if read_limit_birth_keys(config, session=day, cutoff=cutoff) != (
                        coverage.assessment_status,
                        coverage.confirmed,
                    ):
                        raise DataJobError(
                            "LIMIT_RESEARCH_BIRTH_READBACK_MISMATCH",
                            f"涨停专题({day})独立读回与确认样本键不一致。",
                            status=409,
                        )
                    record_limit_stage(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        rows=len(coverage.confirmed),
                        quality=coverage.assessment_status,
                    )
                    post_limit_births.discard(day)
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=guard_err,
                        message_prefix=f"涨停专题出生事实({day})触发安全熔断保护",
                    )
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
                except Exception as error:  # noqa: BLE001
                    failed_birth_days.add(day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        day,
                        error=error,
                        message_prefix=f"涨停专题出生事实({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            str(getattr(error, "code", type(error).__name__)),
                            f"涨停专题出生事实({day})未闭合：{str(error)[:300]}",
                        )
                    )
            _, dependent_tracking, dependent_outcomes = read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=tuple(sorted(candidate_day_set)),
                sessions=calendar_sessions,
                repair_scope=tuple(sorted(birth_days))
                if explicit_limit_recompute
                else None,
                split_outcomes=True,
            )
            refresh_tracking.update(dependent_tracking)
            refresh_outcomes.update(dependent_outcomes)
            limit_refresh_tracking.update(refresh_tracking)
            limit_refresh_outcomes.update(refresh_outcomes)
            limit_failed_birth_days.update(failed_birth_days)

    def _run_unified_limit_finish() -> None:
        """P02/P03 唯一统一后置刷新入口：先刷新真实待核出生，再精准刷新受影响 DAY 与 OUTCOME。"""
        if not specialty_ready:
            return
        if not (
            limit_candidate_day_set
            or planned_limit_outcome_days
            or limit_refresh_tracking
            or limit_refresh_outcomes
            or post_limit_births
            or post_limit_tracking
            or post_limit_outcomes
            or post_limit_m5_due_check_days
        ):
            return
        from stock_a.research.limit_research import ACTIVE_SESSION_COUNT
        from stock_a.storage.postgres.limit_research import (
            mark_limit_tracking_current,
            persist_limit_birth_from_source,
            persist_limit_outcomes,
            persist_limit_stock_day,
            read_limit_birth_keys,
            read_limit_refresh_days,
            read_limit_stage_coverage,
        )

        # P02/P03/Q03：严格分离正式输出候选（candidates）与纯期限到期检查日（outcome_candidates），
        # M5 期限检查日绝不进入 candidates，不触发无关 due 日出生生成或无关 DAY 重建。
        scan_candidates = tuple(sorted(limit_candidate_day_set & session_set_cal))
        scan_outcome_candidates = tuple(
            sorted(
                (planned_limit_outcome_days | post_limit_m5_due_check_days)
                & session_set_cal
            )
        )
        effective_post_scope = (
            tuple(
                sorted(
                    set(limit_repair_scope or ())
                    | post_limit_births
                    | post_limit_tracking
                    | post_limit_outcomes
                    | post_limit_m5_due_check_days
                )
            )
            if limit_repair_scope is not None
            else None
        )
        post_scan_births, post_scan_tracking, post_scan_outcomes = (
            read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=scan_candidates,
                sessions=calendar_sessions,
                repair_scope=effective_post_scope,
                split_outcomes=True,
                outcome_candidates=scan_outcome_candidates,
            )
        )
        effective_refresh_tracking = (
            limit_refresh_tracking | post_limit_tracking | post_scan_tracking
        ) - limit_failed_birth_days
        effective_refresh_outcomes = (
            limit_refresh_outcomes | post_limit_outcomes | post_scan_outcomes
        ) - limit_failed_birth_days
        # Q03：后置出生仅限明确失效/待核出生，绝不从历史到期日或 M5 检查日反推 1/3/5/10/20/30 扩大历史出生范围。
        post_births_to_run = (
            (post_limit_births | post_scan_births) & session_set_cal
        ) - limit_failed_birth_days

        # 阶段 A：先刷新真实待核出生（共享同一 persist_limit_birth_from_source 逻辑，绝不无条件重算全历史）
        basic_capture_id = limit_scope_basic_capture_id
        if post_births_to_run:
            post_scope = _check_baostock_universe_complete(
                config, sessions=tuple(sorted(post_births_to_run)), cutoff=cutoff
            )
            basic_capture_id = post_scope["basic_capture_id"]
            post_dir_by_day = post_scope["directory_capture_ids"]
            for b_day in sorted(post_births_to_run):
                try:
                    _begin_limit_stage_shared("LIMIT_RESEARCH_EVENTS", b_day)
                    b_inv_out: dict[str, Any] = {}
                    coverage = persist_limit_birth_from_source(
                        config,
                        session=b_day,
                        sessions=calendar_sessions,
                        cutoff=cutoff,
                        directory_capture_id=post_dir_by_day.get(b_day.isoformat()),
                        stock_basic_capture_id=basic_capture_id,
                        directory_reconciled=post_scope[
                            "directory_complete_by_day"
                        ].get(b_day.isoformat(), False),
                        current_job_id=job_id,
                        invalidation_out=b_inv_out,
                        max_unconfirmed_invalidation_days=derived_guard_days,
                        confirmed_invalidation_fingerprint=derived_confirmed_fp,
                    )
                    _absorb_limit_invalidation(
                        b_inv_out,
                        tracking_target=effective_refresh_tracking,
                        outcomes_target=effective_refresh_outcomes,
                        exclude_active_keys={("LIMIT_RESEARCH_EVENTS", b_day)},
                    )
                    if read_limit_birth_keys(config, session=b_day, cutoff=cutoff) != (
                        coverage.assessment_status,
                        coverage.confirmed,
                    ):
                        raise DataJobError(
                            "LIMIT_RESEARCH_BIRTH_READBACK_MISMATCH",
                            f"涨停专题后置出生({b_day})独立读回与确认样本键不一致。",
                            status=409,
                        )
                    _record_limit_stage_shared(
                        "LIMIT_RESEARCH_EVENTS",
                        b_day,
                        rows=len(coverage.confirmed),
                        quality=coverage.assessment_status,
                    )
                except LargeInvalidationConfirmationRequiredError as guard_err:
                    limit_failed_birth_days.add(b_day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        b_day,
                        error=guard_err,
                        message_prefix=f"涨停专题后置出生事实({b_day})触发安全熔断保护",
                    )
                    raise DataJobError(
                        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                        str(guard_err),
                        status=409,
                    ) from guard_err
                except Exception as error:  # noqa: BLE001
                    limit_failed_birth_days.add(b_day)
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_EVENTS",
                        b_day,
                        error=error,
                        message_prefix=f"涨停专题后置出生事实({b_day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            str(getattr(error, "code", type(error).__name__)),
                            f"涨停专题后置出生事实({b_day})未闭合：{str(error)[:300]}",
                        )
                    )
            # 后置出生刷新完毕后重查一次（单次，绝不循环），解锁原先因 coverage.needs_refresh 被跳过的后继
            _, post_track_after, post_out_after = read_limit_refresh_days(
                config,
                through=cutoff,
                cutoff=cutoff,
                candidates=scan_candidates,
                sessions=calendar_sessions,
                repair_scope=tuple(
                    sorted(set(effective_post_scope or ()) | post_births_to_run)
                )
                if effective_post_scope is not None
                else None,
                split_outcomes=True,
                outcome_candidates=scan_outcome_candidates,
            )
            effective_refresh_tracking.update(post_track_after)
            effective_refresh_outcomes.update(post_out_after)

        # 阶段 B：统一刷新受影响 DAY 与 OUTCOME 并独立读回核验
        affected_tracking_days: set[date] = set()
        if limit_failed_birth_days:
            affected_tracking_days = {
                observation
                for b_day in limit_failed_birth_days
                if b_day in session_index_cal
                for observation in calendar_sessions[
                    session_index_cal[b_day] : session_index_cal[b_day]
                    + ACTIVE_SESSION_COUNT
                    + 1
                ]
            }
            effective_refresh_tracking.difference_update(affected_tracking_days)
            effective_refresh_outcomes.difference_update(affected_tracking_days)

        day_stage_days = (
            limit_candidate_day_set | effective_refresh_tracking
        ) - limit_failed_birth_days
        outcome_stage_days = (
            limit_candidate_day_set
            | planned_limit_outcome_days
            | effective_refresh_outcomes
        ) - limit_failed_birth_days
        if limit_failed_birth_days:
            day_stage_days.difference_update(affected_tracking_days)
            outcome_stage_days.difference_update(affected_tracking_days)
        all_finish_days = sorted(
            (day_stage_days | outcome_stage_days) & session_set_cal
        )
        if not all_finish_days:
            return
        if basic_capture_id is None:
            fallback_scope = _check_baostock_universe_complete(
                config, sessions=tuple(all_finish_days), cutoff=cutoff
            )
            basic_capture_id = fallback_scope["basic_capture_id"]
        for day in all_finish_days:
            rebuild_day = day in effective_refresh_tracking
            rebuild_outcome = day in effective_refresh_outcomes
            failed_stages: set[str] = set()
            if rebuild_day:
                try:
                    _begin_limit_stage_shared("LIMIT_RESEARCH_DAY", day)
                    persist_limit_stock_day(
                        config,
                        sessions=calendar_sessions,
                        session=day,
                        cutoff=cutoff,
                        stock_basic_capture_id=basic_capture_id,
                    )
                    mark_limit_tracking_current(config, session=day)
                except Exception as error:  # noqa: BLE001
                    failed_stages.add("LIMIT_RESEARCH_DAY")
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_DAY",
                        day,
                        error=error,
                        message_prefix=f"涨停专题 LIMIT_RESEARCH_DAY({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            str(getattr(error, "code", type(error).__name__)),
                            f"涨停专题 LIMIT_RESEARCH_DAY({day})未闭合：{str(error)[:300]}",
                        )
                    )
            if rebuild_outcome:
                try:
                    _begin_limit_stage_shared("LIMIT_RESEARCH_OUTCOME", day)
                    persist_limit_outcomes(
                        config,
                        sessions=calendar_sessions,
                        due=day,
                        cutoff=cutoff,
                        stock_basic_capture_id=basic_capture_id,
                    )
                except Exception as error:  # noqa: BLE001
                    failed_stages.add("LIMIT_RESEARCH_OUTCOME")
                    _mark_limit_stage_failed(
                        "LIMIT_RESEARCH_OUTCOME",
                        day,
                        error=error,
                        message_prefix=f"涨停专题 LIMIT_RESEARCH_OUTCOME({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            str(getattr(error, "code", type(error).__name__)),
                            f"涨停专题 LIMIT_RESEARCH_OUTCOME({day})未闭合：{str(error)[:300]}",
                        )
                    )
            saved = read_limit_stage_coverage(
                config, session=day, sessions=calendar_sessions, cutoff=cutoff
            )
            stages_to_verify: list[tuple[str, bool, str, int, bool]] = []
            if day in day_stage_days:
                stages_to_verify.append(
                    (
                        "LIMIT_RESEARCH_DAY",
                        saved["tracking_status"] != "NOT_COMPUTED",
                        saved["tracking_status"],
                        1,
                        rebuild_day,
                    )
                )
            if day in outcome_stage_days:
                if day in day_stage_days:
                    outcome_ready_for_day = bool(saved["outcome_ready"])
                else:
                    # Q03：历史已登记 T0 到期补算日或单期限补算日仅要求已存在有效出生覆盖的期限全部闭合，
                    # 绝不为了凑齐正式输出窗外未计划的出生日而向前递归扩张，同时缺任何有效出生或存在脏出生时诚实判未闭合。
                    active_terms = [
                        term
                        for term in saved["outcomes"]
                        if term["confirmed_due"] is not None
                    ]
                    has_stale_birth = any(
                        term.get("birth_needs_refresh") for term in saved["outcomes"]
                    )
                    outcome_ready_for_day = (
                        bool(active_terms)
                        and not has_stale_birth
                        and all(
                            term["status"] != "NOT_COMPUTED"
                            and term["generated"] == term["confirmed_due"]
                            and term["pending_refresh"] == 0
                            for term in active_terms
                        )
                    )
                stages_to_verify.append(
                    (
                        "LIMIT_RESEARCH_OUTCOME",
                        outcome_ready_for_day,
                        saved["outcome_status"],
                        sum(term["generated"] or 0 for term in saved["outcomes"]),
                        rebuild_outcome,
                    )
                )
            for stage, ready, quality, rows, did_rebuild in stages_to_verify:
                if stage in failed_stages:
                    continue
                if not ready:
                    readback_err = DataJobError(
                        "LIMIT_RESEARCH_STAGE_READBACK_INCOMPLETE",
                        f"涨停专题 {stage}({day})仍有未生产或待补的业务键。",
                        status=409,
                    )
                    _mark_limit_stage_failed(
                        stage,
                        day,
                        error=readback_err,
                        message_prefix=f"涨停专题 {stage}({day})独立读回未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            "LIMIT_RESEARCH_STAGE_READBACK_INCOMPLETE",
                            f"涨停专题 {stage}({day})仍有未生产或待补的业务键。",
                        )
                    )
                    continue
                _record_limit_stage_shared(
                    stage,
                    day,
                    rows=rows,
                    quality=quality,
                    no_change=not did_rebuild,
                )

    finish_limit_tracking = _run_unified_limit_finish

    def _day_universe_capture_id(target_day: date) -> int | None:
        """仅对本次实际新写入目录的会话锁定新目录捕获；历史会话返回 None 按单日唯一有效名录解析。"""
        written_days = plan.get("_universe_written_directory_sessions")
        if (
            isinstance(written_days, (set, frozenset, list, tuple))
            and target_day.isoformat() in written_days
        ):
            cap_val = plan.get("_universe_source_capture_id")
            return int(cap_val) if type(cap_val) is int else None
        return None

    if "CROSS_SECTION" in base_modules:
        from stock_a.application.source_cross_section import (
            persist_source_cross_section_for_session,
        )
        from stock_a.research.cross_section import CROSS_SECTION_CONTRACT_VERSION

        cross_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("CROSS_SECTION", ())
        )
        cs_shared_cache: dict[str, Any] = {}
        for day in cross_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "CROSS_SECTION"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                day_dir_capture_id = _day_universe_capture_id(day)
                selected_basic_capture_id = plan.get(
                    "_universe_basic_source_capture_id"
                )
                report = persist_source_cross_section_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=source_capture_id,
                    directory_capture_id=day_dir_capture_id,
                    stock_basic_capture_id=selected_basic_capture_id,
                    shared_input_cache=cs_shared_cache,
                )
                expected_by_table = {
                    "stock.source_cross_section_day_facts": report["row_count"],
                    "stock.source_cross_section_endpoints": report["endpoint_count"],
                }
                for unit in day_units:
                    table = unit["business_table"]
                    expected_rows = expected_by_table[table]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=None,
                        calendar_revision=report["calendar_revision"],
                        producer_version=CROSS_SECTION_CONTRACT_VERSION,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "CROSS_SECTION_READBACK_MISMATCH",
                            f"全市场横截面({day}, {table})独立PG读回行数({actual_rows})与预期({expected_rows})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="CROSS_SECTION",
                        target_session=day,
                        business_table=table,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=expected_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        producer_version=CROSS_SECTION_CONTRACT_VERSION,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
                if report.get("status") not in {"NO_CHANGE", "IDEMPOTENT_READBACK"}:
                    _invalidate_r03_for_upstream_recompute(
                        day,
                        upstream_module="CROSS_SECTION",
                    )
            except Exception as error:  # noqa: BLE001
                cs_shared_cache.clear()
                mark_units_incomplete(
                    day_units,
                    stage_code="CROSS_SECTION",
                    error=error,
                    message_prefix="全市场横截面生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"全市场横截面({day})未闭合：{str(error)[:300]}",
                    )
                )
        cs_shared_cache.clear()
    if "MARKET_BREADTH" in base_modules:
        from stock_a.application.source_market_context import (
            compute_source_market_context,
            prepare_source_market_breadth_change,
            read_source_market_context,
        )
        from stock_a.research.source_market_breadth import (
            SOURCE_MARKET_BREADTH_CONTRACT,
        )
        from stock_a.storage.postgres.market_breadth import (
            persist_market_breadth,
            read_market_breadth_change,
        )

        target_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get("MARKET_BREADTH", ())
        )
        for day in target_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "MARKET_BREADTH"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            cap_mkt_t = source_capture_id
            cap_mkt_t3: int | None = source_capture_id
            cap_mkt_t4: int | None = None
            formal_prof_t: str | None = None
            formal_prof_t3: str | None = None
            mkt_u_ver_t: str | None = None
            mkt_u_ver_t3: str | None = None
            mkt_prev_t: date | None = None
            mkt_prev_t3: date | None = None
            try:
                ordered_mkt_days = [
                    date.fromisoformat(s) for s in plan.get("ordered_sessions", ())
                ]
                mkt_idx = ordered_mkt_days.index(day) if day in ordered_mkt_days else -1
                mkt_t3_day = ordered_mkt_days[mkt_idx - 3] if mkt_idx >= 3 else None
                mkt_prev_t = ordered_mkt_days[mkt_idx - 1] if mkt_idx >= 1 else None
                mkt_prev_t3 = ordered_mkt_days[mkt_idx - 4] if mkt_idx >= 4 else None
                cap_by_day_mkt = plan.get("endpoint_capture_ids_by_session")
                raw_capture_sessions_set = {
                    str(s) for s in (plan.get("raw_history_sessions") or ())
                }
                if (
                    isinstance(cap_by_day_mkt, Mapping)
                    and day.isoformat() in cap_by_day_mkt
                ):
                    cap_mkt_t = int(cap_by_day_mkt[day.isoformat()])
                elif (
                    source_capture_id is not None
                    and day.isoformat() in raw_capture_sessions_set
                ):
                    cap_mkt_t = source_capture_id
                else:
                    cap_mkt_t = None
                if cap_mkt_t is None:
                    from stock_a.storage.postgres.baostock_universe import (
                        resolve_date_effective_universe,
                    )

                    target_universe = resolve_date_effective_universe(
                        config,
                        session_date=day,
                        research_eligible_only=True,
                    )
                    target_symbols = tuple(
                        sorted(set(target_universe.get("members", ())))
                    )
                    if (
                        target_universe.get("status") == "AVAILABLE"
                        and target_symbols
                        and len(target_symbols) == target_universe.get("member_count")
                    ):
                        from stock_a.storage.postgres.source_raw import (
                            _transaction as _market_capture_tx,
                        )

                        with _market_capture_tx(
                            config, write=False, statement_timeout_ms=10000
                        ) as (_conn, capture_cursor, _):
                            capture_cursor.execute(
                                """SELECT count(DISTINCT qfq_source_capture_id),
                                          (SELECT qfq_source_capture_id
                                           FROM stock.source_raw_daily
                                           WHERE session_date=%s
                                             AND source_symbol=ANY(%s::text[])
                                             AND board IN ('MAIN_BOARD','GEM','STAR_BOARD')
                                             AND qfq_source_capture_id IS NOT NULL
                                           GROUP BY qfq_source_capture_id
                                           ORDER BY count(*) DESC, qfq_source_capture_id ASC
                                           LIMIT 1),
                                          count(DISTINCT source_symbol)
                                   FROM stock.source_raw_daily
                                   WHERE session_date=%s
                                     AND source_symbol=ANY(%s::text[])
                                     AND board IN ('MAIN_BOARD','GEM','STAR_BOARD')
                                     AND qfq_source_capture_id IS NOT NULL""",
                                (day, list(target_symbols), day, list(target_symbols)),
                            )
                            qfq_capture_count, candidate_capture, covered_symbols = (
                                capture_cursor.fetchone()
                            )
                        if (
                            qfq_capture_count >= 1
                            and type(candidate_capture) is int
                            and covered_symbols == len(target_symbols)
                        ):
                            from stock_a.application.pg_research import (
                                read_source_version_context,
                            )

                            candidate_context = read_source_version_context(
                                config,
                                target_session=day,
                                research_cutoff=cutoff,
                                source_capture_id=candidate_capture,
                                price_coordinate="FORWARD_ADJUSTED",
                            )
                            if (
                                candidate_context.get("status") == "AVAILABLE"
                                and candidate_context.get("version_status")
                                == "COMPLETE"
                                and candidate_context.get("source_capture_id")
                                == candidate_capture
                                and candidate_context.get("research_expected_row_count")
                                == len(target_symbols)
                            ):
                                cap_mkt_t = candidate_capture
                cap_mkt_t3 = (
                    int(cap_by_day_mkt[mkt_t3_day.isoformat()])
                    if isinstance(cap_by_day_mkt, Mapping)
                    and mkt_t3_day is not None
                    and mkt_t3_day.isoformat() in cap_by_day_mkt
                    else (
                        None
                        if mkt_t3_day is not None
                        and isinstance(cap_by_day_mkt, Mapping)
                        and cap_by_day_mkt
                        else (cap_mkt_t if mkt_t3_day is not None else None)
                    )
                )
                cap_mkt_t4 = (
                    int(cap_by_day_mkt[mkt_prev_t3.isoformat()])
                    if isinstance(cap_by_day_mkt, Mapping)
                    and mkt_prev_t3 is not None
                    and mkt_prev_t3.isoformat() in cap_by_day_mkt
                    else None
                )
                formal_prof_t = None
                formal_prof_t3 = None
                cs_t = (
                    plan.get("_cross_section_scope_by_day", {}).get(day.isoformat())
                    if isinstance(plan.get("_cross_section_scope_by_day"), Mapping)
                    else None
                )
                from stock_a.application.r03_formal_sector import (
                    R03_CONTRACT_VERSION,
                    produce_formal_market_breadth_for_session,
                )

                bound_day_units = []
                for u in day_units:
                    bu = dict(u)
                    if u["business_table"] == "stock.r03_formal_market_breadth_facts":
                        bu.update(
                            {
                                "source_capture_id": cap_mkt_t,
                                "profile_revision": formal_prof_t,
                                "producer_version": R03_CONTRACT_VERSION,
                                "calendar_revision": plan.get("calendar_revision"),
                                "overwrite_nulls": True,
                            }
                        )
                    else:
                        bu.update(
                            {
                                "source_capture_id": cap_mkt_t,
                                "calendar_revision": plan.get("calendar_revision"),
                                "producer_version": SOURCE_MARKET_BREADTH_CONTRACT,
                            }
                        )
                    bound_day_units.append(bu)
                begin_callback(job_id=job_id, units=bound_day_units)
                formal_breadth_res = None
                formal_unit = next(
                    (
                        unit
                        for unit in day_units
                        if unit.get("business_table")
                        == "stock.r03_formal_market_breadth_facts"
                    ),
                    None,
                )
                if cap_mkt_t is None and formal_unit is not None:
                    # R03 uses the date-effective market universe and coordinate
                    # facts; it remains independent when the source fixed-roster
                    # cohort has no unique capture identity.
                    formal_breadth_res = produce_formal_market_breadth_for_session(
                        config,
                        target_session=day,
                        t3_session=mkt_t3_day,
                        source_capture_id=None,
                        source_capture_id_t3=cap_mkt_t3,
                        prev_session_t=mkt_prev_t,
                        prev_session_t3=mkt_prev_t3,
                        allow_revision=bool(plan.get("allow_revision", False)),
                    )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.r03_formal_market_breadth_facts",
                        target_session=day,
                        research_cutoff=cutoff,
                        producer_version=R03_CONTRACT_VERSION,
                    )
                    if actual_rows != 1:
                        raise DataJobError(
                            "FORMAL_MARKET_BREADTH_READBACK_MISMATCH",
                            "正式市场宽度按日期键独立读回没有唯一事实。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_BREADTH",
                        target_session=day,
                        business_table="stock.r03_formal_market_breadth_facts",
                        source_capture_id=None,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=1,
                        inserted_rows=0,
                        quality_status=(
                            "COMPLETE_FORMAL_MARKET_"
                            f"{formal_breadth_res.get('status', 'UNKNOWN')}"
                        ),
                        no_change=False,
                        profile_revision=None,
                        calendar_revision=plan.get("calendar_revision"),
                        producer_version=R03_CONTRACT_VERSION,
                    )
                    resolved_unit_keys.add(unit_key(formal_unit))
                market = compute_source_market_context(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=cap_mkt_t,
                )
                breadth_change = prepare_source_market_breadth_change(config, market)
                persisted = persist_market_breadth(
                    config, market, breadth_change=breadth_change
                )
                if formal_breadth_res is None:
                    formal_breadth_res = produce_formal_market_breadth_for_session(
                        config,
                        target_session=day,
                        t3_session=mkt_t3_day,
                        source_capture_id=cap_mkt_t,
                        source_capture_id_t3=cap_mkt_t3,
                        prev_session_t=mkt_prev_t,
                        prev_session_t3=mkt_prev_t3,
                        allow_revision=bool(plan.get("allow_revision", False)),
                    )
                readback = read_source_market_context(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=cap_mkt_t,
                    include_symbols=True,
                )
                change_readback = read_market_breadth_change(
                    config,
                    target_session=day,
                    source_capture_id=cap_mkt_t,
                    calendar_revision=market.calendar["calendar_revision"],
                    contract_version=SOURCE_MARKET_BREADTH_CONTRACT,
                )
                stored_change = change_readback.get("change") or {}
                symbol_readback_mismatches = _market_breadth_symbol_readback_mismatches(
                    market.calculation, readback.calculation
                )
                change_readback_mismatches = _market_breadth_change_readback_mismatches(
                    breadth_change, stored_change
                )

                if (
                    readback.pg_result.get("storage_status") != "SAVED"
                    or readback.cohort.source_capture_id != cap_mkt_t
                    or readback.calculation.n_source != market.calculation.n_source
                    or readback.calculation.counts != market.calculation.counts
                    or readback.calculation.b_fixed_source
                    != market.calculation.b_fixed_source
                    or symbol_readback_mismatches
                    or change_readback.get("storage_status") != "SAVED"
                    or change_readback_mismatches
                ):
                    raise DataJobError(
                        "MARKET_BREADTH_CROSS_TRANSACTION_READBACK_MISMATCH",
                        "市场宽度或跨日变化事实独立读回与本次计算不一致："
                        f"逐股={symbol_readback_mismatches}，"
                        f"变化={change_readback_mismatches}。",
                        status=409,
                    )
                for unit in day_units:
                    table = unit["business_table"]
                    if table == "stock.r03_formal_market_breadth_facts":
                        from stock_a.application.r03_formal_sector import (
                            R03_CONTRACT_VERSION,
                        )

                        actual_rows = data_job_pg.read_business_table_count(
                            config,
                            business_table=table,
                            target_session=day,
                            research_cutoff=cutoff,
                            source_capture_id=cap_mkt_t,
                            producer_version=R03_CONTRACT_VERSION,
                        )
                        expected_rows = 1
                        f_pg = formal_breadth_res.get("pg_result", {})
                        inserted_rows = int(f_pg.get("inserted", 0)) + int(
                            f_pg.get("updated", 0)
                        )
                        if actual_rows != expected_rows:
                            raise DataJobError(
                                "MARKET_BREADTH_ROW_COUNT_MISMATCH",
                                "正式市场宽度日级事实行数与预期(1)不一致。",
                                status=409,
                            )
                        from stock_a.storage.postgres import source_raw as _sr_mkt

                        with _sr_mkt._transaction(
                            config, write=False, statement_timeout_ms=5000
                        ) as (_rc, _rcur, _):
                            _rcur.execute(
                                """
                                SELECT status, n_t, n_t3, n_common, n_eligible,
                                       exact_numerator, exact_denominator
                                FROM stock.r03_formal_market_breadth_facts
                                WHERE trade_date=%s
                                """,
                                (day,),
                            )
                            _rb_row = _rcur.fetchone()
                        _exp_ex = formal_breadth_res.get("exact") or {}
                        _exp_tup = (
                            str(formal_breadth_res["status"]),
                            int(formal_breadth_res["n_t"]),
                            int(formal_breadth_res["n_t3"]),
                            int(formal_breadth_res["n_common"]),
                            int(formal_breadth_res["n_eligible"]),
                            _exp_ex.get("numerator"),
                            _exp_ex.get("denominator"),
                        )
                        if _rb_row is None or tuple(_rb_row) != _exp_tup:
                            raise DataJobError(
                                "MARKET_BREADTH_CROSS_TRANSACTION_READBACK_MISMATCH",
                                f"正式市场宽度异连接读回与计算不一致：readback={_rb_row}, expected={_exp_tup}",
                                status=409,
                            )
                        progress_callback(
                            job_id=job_id,
                            stage_code="MARKET_BREADTH",
                            target_session=day,
                            business_table=table,
                            source_capture_id=cap_mkt_t,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=expected_rows,
                            inserted_rows=inserted_rows,
                            quality_status=f"COMPLETE_FORMAL_MARKET_{formal_breadth_res.get('status', 'UNKNOWN')}",
                            no_change=(
                                inserted_rows == 0 and int(f_pg.get("skipped", 0)) > 0
                            ),
                            profile_revision=formal_prof_t,
                            calendar_revision=market.calendar["calendar_revision"],
                            producer_version=R03_CONTRACT_VERSION,
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        source_capture_id=cap_mkt_t,
                        calendar_revision=market.calendar["calendar_revision"],
                        producer_version=SOURCE_MARKET_BREADTH_CONTRACT,
                        research_cutoff=cutoff,
                    )
                    expected_rows = (
                        1
                        if table
                        in {
                            "stock.source_market_breadth_days",
                            "stock.source_market_breadth_change_days",
                        }
                        else market.calculation.n_source
                    )
                    inserted_rows = (
                        int(persisted.get("status") == "WRITTEN")
                        if table == "stock.source_market_breadth_days"
                        else int(
                            persisted.get("breadth_change", {}).get("inserted_rows", 0)
                            or 0
                        )
                        if table == "stock.source_market_breadth_change_days"
                        else int(persisted.get("inserted_rows", 0) or 0)
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "MARKET_BREADTH_ROW_COUNT_MISMATCH",
                            "市场宽度事实行数与精确QFQ来源分母不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_BREADTH",
                        target_session=day,
                        business_table=table,
                        source_capture_id=cap_mkt_t,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=(
                            persisted.get("breadth_change", {}).get(
                                "comparison_status", "NOT_COMPUTED"
                            )
                            if table == "stock.source_market_breadth_change_days"
                            else "COMPLETE_QFQ_CAPTURE_READBACK"
                        ),
                        no_change=(
                            persisted.get("breadth_change", {}).get("status")
                            == "IDEMPOTENT_ALREADY_PRESENT"
                            if table == "stock.source_market_breadth_change_days"
                            else persisted.get("status") == "IDEMPOTENT_ALREADY_PRESENT"
                        ),
                        calendar_revision=market.calendar["calendar_revision"],
                        producer_version=SOURCE_MARKET_BREADTH_CONTRACT,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 派生域保留确切失败原因。
                from stock_a.application.r03_formal_sector import (
                    R03_CONTRACT_VERSION,
                )

                for failed_mkt_unit in day_units:
                    if unit_key(failed_mkt_unit) in resolved_unit_keys:
                        continue
                    if (
                        failed_mkt_unit.get("business_table")
                        == "stock.r03_formal_market_breadth_facts"
                    ):
                        mark_units_incomplete(
                            [failed_mkt_unit],
                            stage_code="MARKET_BREADTH",
                            error=error,
                            message_prefix="正式市场宽度QFQ生产或独立读回未闭合",
                            unit_source_capture_id=cap_mkt_t,
                            profile_revision=formal_prof_t,
                            producer_version=R03_CONTRACT_VERSION,
                        )
                    else:
                        mark_units_incomplete(
                            [failed_mkt_unit],
                            stage_code="MARKET_BREADTH",
                            error=error,
                            message_prefix="市场宽度QFQ生产或独立读回未闭合",
                        )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"市场宽度({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )

    profile_contract = load_price_profile_contract(_CONFIG_ROOT).document
    profile_revision_by_session: dict[str, str] = {}
    profile_blocked = set(plan.get("profile_insufficient_history_sessions", ()))
    profile_days = set(plan.get("profile_output_sessions", ())) - profile_blocked
    profile_windows = plan.get("profile_history_session_counts_by_session", {})
    pending_profile_days = [
        day_text
        for day_text in sorted(profile_days)
        if any(
            item.get("stage_code") == "CORE_PROFILE"
            and item.get("target_session") == date.fromisoformat(day_text)
            and item.get("status") == "NOT_STARTED"
            for item in plan.get("stage_units", ())
        )
    ]
    pending_profile_days_set = set(pending_profile_days)
    shared_profile_pool = None
    prefetched_profile_histories: dict[str, list[dict[str, Any]]] | None = None
    if len(pending_profile_days) >= 2:
        import os as _os_prof
        from concurrent.futures import (
            ProcessPoolExecutor as _ProfPoolExecutor,
            ThreadPoolExecutor as _ProfReadExecutor,
        )
        from stock_a.application.pg_price_profiles import (
            _profile_contract_worker_init,
            _slim_profile_history_row as _slim_prof_row,
            resolve_date_effective_universe as _resolve_prof_univ,
            resolve_pg_history_window as _resolve_prof_win,
        )
        from stock_a.storage.postgres.baostock_price_facts import (
            read_baostock_price_history_bulk as _read_prof_bulk,
        )

        # 多日 CORE_PROFILE 共用一次历史并集预读，消除逐日重复扫 PG（如 8 天 600 次会话缩至 82 次并集）。
        try:
            union_sessions_set: set[date] = set()
            union_symbols_set: set[str] = set()
            for _pday_text in pending_profile_days:
                _pday = date.fromisoformat(_pday_text)
                _pwin = int(
                    profile_windows.get(
                        _pday_text, plan.get("profile_history_session_count") or 1
                    )
                )
                _, _psessions, _ = _resolve_prof_win(_pday_text, _pwin)
                union_sessions_set.update(_psessions)
                _puniv = _resolve_prof_univ(
                    config,
                    session_date=_pday,
                    directory_capture_id=_day_universe_capture_id(_pday),
                    research_eligible_only=False,
                )
                if _puniv.get("status") != "AVAILABLE":
                    _puniv = _resolve_prof_univ(
                        config,
                        session_date=_pday,
                        directory_capture_id=None,
                        research_eligible_only=False,
                    )
                if _puniv.get("status") != "AVAILABLE":
                    union_symbols_set.clear()
                    break
                union_symbols_set.update(_puniv.get("members", ()))
            if union_sessions_set and union_symbols_set:
                _union_sessions = tuple(sorted(union_sessions_set))
                _union_symbols = tuple(sorted(union_symbols_set))
                _union_chunks = [
                    _union_symbols[i : i + 250]
                    for i in range(0, len(_union_symbols), 250)
                ]

                def _prefetch_prof_chunk(
                    _syms: tuple[str, ...],
                ) -> dict[str, list[dict[str, Any]]] | None:
                    _bulk = _read_prof_bulk(
                        config,
                        source_symbols=_syms,
                        sessions=_union_sessions,
                        price_coordinate="FORWARD_ADJUSTED",
                        cutoff=cutoff,
                        chunk_size=len(_syms),
                        slim_qfq=True,
                    )
                    if _bulk.get("status") != "AVAILABLE" or any(
                        item.get("coverage_status") != "COMPLETE"
                        or item.get("row_count") != item.get("expected_symbol_count")
                        or item.get("completed_request_count")
                        != item.get("expected_symbol_count")
                        for item in _bulk.get("coverage", ())
                    ):
                        return None
                    return {
                        sym: [_slim_prof_row(r) for r in rs]
                        for sym, rs in _bulk["rows_by_symbol"].items()
                    }

                _merged_histories: dict[str, list[dict[str, Any]]] = {}
                _prefetch_ok = True
                with _ProfReadExecutor(
                    max_workers=min(2, max(1, len(_union_chunks)))
                ) as _rpool:
                    for _part in _rpool.map(_prefetch_prof_chunk, _union_chunks):
                        if _part is None:
                            _prefetch_ok = False
                            break
                        _merged_histories.update(_part)
                if _prefetch_ok and len(_merged_histories) == len(_union_symbols):
                    prefetched_profile_histories = _merged_histories
                else:
                    _merged_histories.clear()
                del _merged_histories
        except Exception:  # noqa: BLE001 - 预读失败时安全回退逐日读取，不改变业务语义。
            prefetched_profile_histories = None

        _prof_workers = min(6, max(1, (_os_prof.cpu_count() or 1) - 2))
        if _prof_workers > 1:
            shared_profile_pool = _ProfPoolExecutor(
                max_workers=_prof_workers,
                initializer=_profile_contract_worker_init,
                initargs=(profile_contract,),
            )
    shared_profile_pool_faulted = False
    try:
        for day_text in sorted(profile_days):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "CORE_PROFILE"
                    and item.get("target_session") == day
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            history_count = int(
                profile_windows.get(
                    day_text, plan.get("profile_history_session_count") or 1
                )
            )
            begin_callback(job_id=job_id, units=[unit])
            day_cross_section_scope = (
                plan.get("_cross_section_scope_by_day", {}).get(day_text)
                if isinstance(plan.get("_cross_section_scope_by_day"), Mapping)
                else None
            )
            if not isinstance(day_cross_section_scope, Mapping):
                day_cross_section_scope = {}
            profile = run_source_symbol_price_profile(
                config,
                target_session=day,
                source_capture_id=source_capture_id,
                research_cutoff=cutoff,
                scope=SOURCE_SYMBOL_PROFILE_SCOPE,
                session_count=history_count,
                page_size=100,
                profile_contract=profile_contract,
                cross_section_universe_capture_id=_day_universe_capture_id(day),
                compute_pool=shared_profile_pool,
                prefetched_histories=prefetched_profile_histories,
            )
            profile_revision = profile.get("profile_revision")
            if isinstance(profile_revision, str) and profile_revision:
                profile_revision_by_session[day_text] = profile_revision
            progress_callback(
                job_id=job_id,
                stage_code="CORE_PROFILE",
                target_session=day,
                business_table="stock.source_symbol_price_profiles",
                source_capture_id=source_capture_id,
                profile_history_session_count=history_count,
                d1_history_session_count=None,
                expected_rows=int(profile.get("source_candidate_count", 0)),
                inserted_rows=int(profile.get("inserted_count", 0) or 0),
                quality_status=profile.get("status"),
                no_change=profile.get("status") == "IDEMPOTENT_READBACK",
                profile_revision=profile.get("profile_revision"),
                calendar_revision=profile.get("calendar_revision"),
                producer_version="STOCK_A_CORE_PROFILE_BAOSTOCK_QFQ_R2",
            )
            resolved_unit_keys.add(unit_key(unit))
            if profile.get("status") not in {"NO_CHANGE", "IDEMPOTENT_READBACK"}:
                _invalidate_r03_for_upstream_recompute(
                    day,
                    upstream_module="CORE_PROFILE",
                    profile_revision_filter=profile.get("profile_revision"),
                )
    except Exception:
        shared_profile_pool_faulted = True
        raise
    finally:
        if shared_profile_pool is not None:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_prof_pool,
            )

            _shutdown_prof_pool(
                shared_profile_pool, force_terminate=shared_profile_pool_faulted
            )
            shared_profile_pool = None
        if prefetched_profile_histories is not None:
            prefetched_profile_histories.clear()
            prefetched_profile_histories = None
        gc.collect()

    def _resolve_unique_complete_profile_snapshot(
        day: date,
        *,
        fallback_window: int | None = None,
        catalog: Mapping[str, Any] | None = None,
        error_code: str = "SECTOR_PROFILE_REVISION_AMBIGUOUS",
        error_message: str | None = None,
    ) -> tuple[list[Mapping[str, Any]], int]:
        from stock_a.application.pg_price_profiles import (
            source_symbol_price_profile_snapshots,
        )

        day_text = day.isoformat()
        snap_catalog = (
            catalog
            if isinstance(catalog, Mapping)
            else source_symbol_price_profile_snapshots(config, max_target_session=day)
        )
        is_recomputed = (
            day_text in pending_profile_days_set
            or day_text in profile_revision_by_session
            or plan.get("operation") == "RECOMPUTE"
        )
        expected_window = fallback_window if is_recomputed else None
        candidates = [
            item
            for item in snap_catalog.get("snapshots", ())
            if item.get("target_session") == day_text
            and item.get("price_coordinate") == "FORWARD_ADJUSTED"
            and item.get("complete") is True
            and (
                expected_window is None
                or item.get("history_session_count") == expected_window
            )
        ]
        candidate_scopes = {
            (
                item.get("history_session_count"),
                item.get("history_calendar_id"),
                item.get("history_calendar_revision"),
                item.get("price_coordinate"),
            )
            for item in candidates
        }
        if (
            not candidates
            or len(candidate_scopes) != 1
            or any(item.get("complete") is not True for item in candidates)
        ):
            raise DataJobError(
                error_code,
                error_message or f"{day_text}没有唯一完整的Core/Profile与窗口。",
                status=409,
            )
        resolved_window = int(next(iter(candidate_scopes))[0])
        return candidates, resolved_window

    # Core/Profile 重算会按实际后继窗口失效正式市场宽度。市场宽度首次生产
    # 在前面的 MARKET_BREADTH 段；在同一任务内完成画像后，重产本请求选择的
    # 正式宽度输出，避免任务被标为完成但 GET 已无对应日事实。
    if "MARKET_BREADTH" in base_modules:
        from stock_a.application.r03_formal_sector import (
            R03_CONTRACT_VERSION,
            produce_formal_market_breadth_for_session,
        )

        _, final_calendar_revision, official_sessions = _load_official_sessions(cutoff)
        official_session_index = {
            session: index for index, session in enumerate(official_sessions)
        }
        market_output_days = tuple(
            date.fromisoformat(value)
            for value in plan.get("module_output_sessions", {}).get(
                "MARKET_BREADTH", ()
            )
        )
        for day in market_output_days:
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "MARKET_BREADTH"
                    and item.get("business_table")
                    == "stock.r03_formal_market_breadth_facts"
                    and item.get("target_session") == day
                ),
                None,
            )
            if unit is None:
                continue
            idx = official_session_index.get(day)
            t3_session = (
                official_sessions[idx - 3] if idx is not None and idx >= 3 else None
            )
            prev_session_t = (
                official_sessions[idx - 1] if idx is not None and idx >= 1 else None
            )
            prev_session_t3 = (
                official_sessions[idx - 4] if idx is not None and idx >= 4 else None
            )
            prior_progress = data_job_pg.read_progress_unit(
                config,
                job_id=job_id,
                stage_code="MARKET_BREADTH",
                target_session=day,
                business_table="stock.r03_formal_market_breadth_facts",
            )
            begin_callback(job_id=job_id, units=[unit])
            try:
                formal = produce_formal_market_breadth_for_session(
                    config,
                    target_session=day,
                    t3_session=t3_session,
                    source_capture_id=None,
                    prev_session_t=prev_session_t,
                    prev_session_t3=prev_session_t3,
                    allow_revision=bool(plan.get("allow_revision", False)),
                )
                verified_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table="stock.r03_formal_market_breadth_facts",
                    target_session=day,
                    research_cutoff=cutoff,
                    producer_version=R03_CONTRACT_VERSION,
                )
                if verified_rows != 1:
                    raise DataJobError(
                        "FORMAL_MARKET_BREADTH_POST_PROFILE_READBACK_MISMATCH",
                        "画像失效级联后的正式市场宽度没有唯一有效日事实。",
                        status=409,
                    )
                from stock_a.storage.postgres import source_raw as _sr_post_profile

                with _sr_post_profile._transaction(
                    config, write=False, statement_timeout_ms=5000
                ) as (_read_conn, read_cursor, _scope):
                    read_cursor.execute(
                        """
                        SELECT status, n_t, n_t3, n_common, n_eligible,
                               exact_numerator, exact_denominator
                        FROM stock.r03_formal_market_breadth_facts
                        WHERE trade_date=%s
                        """,
                        (day,),
                    )
                    stored = read_cursor.fetchone()
                exact = formal.get("exact") or {}
                expected = (
                    str(formal["status"]),
                    int(formal["n_t"]),
                    int(formal["n_t3"]),
                    int(formal["n_common"]),
                    int(formal["n_eligible"]),
                    exact.get("numerator"),
                    exact.get("denominator"),
                )
                if stored is None or tuple(stored) != expected:
                    raise DataJobError(
                        "FORMAL_MARKET_BREADTH_POST_PROFILE_VALUE_MISMATCH",
                        f"画像失效级联后的正式市场宽度异连接读回不一致：stored={stored}, expected={expected}。",
                        status=409,
                    )
                pg = formal.get("pg_result", {})
                changed_rows = int(pg.get("inserted", 0)) + int(pg.get("updated", 0))
                progress_capture_id = (
                    prior_progress.get("source_capture_id")
                    if isinstance(prior_progress, Mapping)
                    and type(prior_progress.get("source_capture_id")) is int
                    else source_capture_id
                )
                progress_callback(
                    job_id=job_id,
                    stage_code="MARKET_BREADTH",
                    target_session=day,
                    business_table="stock.r03_formal_market_breadth_facts",
                    source_capture_id=progress_capture_id,
                    profile_history_session_count=None,
                    d1_history_session_count=None,
                    expected_rows=1,
                    inserted_rows=changed_rows,
                    quality_status=(
                        "COMPLETE_FORMAL_MARKET_POST_PROFILE_"
                        f"{formal.get('status', 'UNKNOWN')}"
                    ),
                    no_change=changed_rows == 0 and int(pg.get("skipped", 0)) > 0,
                    profile_revision=None,
                    calendar_revision=final_calendar_revision,
                    producer_version=R03_CONTRACT_VERSION,
                )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 逐输出日保留精确失败状态。
                mark_units_incomplete(
                    [unit],
                    stage_code="MARKET_BREADTH",
                    error=error,
                    message_prefix="Core/Profile级联后的正式市场宽度补产或读回未闭合",
                    producer_version=R03_CONTRACT_VERSION,
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"正式市场宽度({day.isoformat()})画像级联后未闭合：{str(error)[:300]}",
                    )
                )

    # 成交参与使用同捕获、同日完整宽度分母和已保存QFQ Profile中的CNY成交比值。
    if "MARKET_PARTICIPATION" in base_modules:
        from stock_a.application.source_market_context import (
            read_source_market_context,
        )
        from stock_a.application.source_market_participation import (
            produce_market_participation,
        )

        target_days = tuple(
            date.fromisoformat(day)
            for day in plan.get("module_output_sessions", {}).get(
                "MARKET_PARTICIPATION", ()
            )
        )
        shared_mp_profile_catalog: dict[str, Any] | None = None
        for day in target_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "MARKET_PARTICIPATION"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                from stock_a.application.pg_price_profiles import (
                    source_symbol_price_profile_snapshots,
                )

                expected_profile_window = int(
                    profile_windows.get(
                        day.isoformat(),
                        plan.get("profile_history_session_count") or 1,
                    )
                )
                if shared_mp_profile_catalog is None:
                    shared_mp_profile_catalog = source_symbol_price_profile_snapshots(
                        config, max_target_session=max(target_days)
                    )
                day_profile_all, _ = _resolve_unique_complete_profile_snapshot(
                    day,
                    fallback_window=expected_profile_window,
                    catalog=shared_mp_profile_catalog,
                    error_code="MARKET_PARTICIPATION_PROFILE_SCOPE_AMBIGUOUS",
                    error_message="成交参与没有唯一绑定同日、同捕获、同窗口的完整Core/Profile。",
                )
                if len(day_profile_all) > 1 and source_capture_id is not None:
                    matched_same_cap = [
                        item
                        for item in day_profile_all
                        if item.get("source_capture_id") == source_capture_id
                    ]
                    if len(matched_same_cap) == 1:
                        day_profile_all = matched_same_cap
                if len(day_profile_all) != 1:
                    raise DataJobError(
                        "MARKET_PARTICIPATION_PROFILE_SCOPE_AMBIGUOUS",
                        "成交参与没有唯一绑定同日、同捕获、同窗口的完整Core/Profile。",
                        status=409,
                    )
                day_mp_capture_id = int(day_profile_all[0]["source_capture_id"])
                market = read_source_market_context(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_mp_capture_id,
                    include_symbols=True,
                )
                if market.pg_result.get("storage_status") != "SAVED":
                    market = read_source_market_context(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=None,
                        include_symbols=True,
                    )
                if market.pg_result.get("storage_status") != "SAVED":
                    raise DataJobError(
                        "MARKET_PARTICIPATION_BREADTH_REQUIRED",
                        "成交参与依赖的精确市场宽度未保存。",
                        status=409,
                    )
                profile_revision = None
                outcome = produce_market_participation(
                    config,
                    market,
                    profile_revision=profile_revision,
                )
                readback = outcome.get("readback", {})
                profile_revision = outcome.get("profile_revision")
                producer_version = outcome.get("producer_version")
                unknown_count = len(
                    readback.get("denominator", {}).get("unknown_reason_counts", {})
                )
                mp_effective_capture_id = market.cohort.source_capture_id
                for unit in day_units:
                    table = unit["business_table"]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        source_capture_id=mp_effective_capture_id,
                        producer_version=producer_version,
                        calendar_revision=market.calendar["calendar_revision"],
                        research_cutoff=cutoff,
                    )
                    expected_rows = (
                        1
                        if table == "stock.source_market_participation_days"
                        else unknown_count
                    )
                    inserted_rows = (
                        int(outcome["persistence"].get("status") == "WRITTEN")
                        if table == "stock.source_market_participation_days"
                        else int(
                            outcome["persistence"].get("inserted_reason_rows", 0) or 0
                        )
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "MARKET_PARTICIPATION_ROW_COUNT_MISMATCH",
                            "成交参与保存行数与UNKNOWN原因分解读回不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_PARTICIPATION",
                        target_session=day,
                        business_table=table,
                        source_capture_id=mp_effective_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=str(readback.get("status") or "INCOMPLETE"),
                        no_change=outcome["persistence"].get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=profile_revision,
                        producer_version=producer_version,
                        calendar_revision=outcome.get("calendar_revision"),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 派生域保留确切失败原因。
                mark_units_incomplete(
                    day_units,
                    stage_code="MARKET_PARTICIPATION",
                    error=error,
                    message_prefix="成交参与QFQ画像归约或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"成交参与({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )

    # D0/Seed与D1共用同一日Capture键，算法窗口按各目标日显式选择。
    d0_days = (
        set(plan.get("d0_output_sessions", ())) if "D0" in research_modules else set()
    )
    d1_days = (
        set(plan.get("d1_output_sessions", ())) if "D1" in research_modules else set()
    )
    if d0_days or d1_days:
        from stock_a.application.source_research_day import run_source_research_day
        from stock_a.application.pg_price_profiles import (
            source_symbol_price_profile_snapshots,
        )

        d0_history_windows = plan.get(
            "d0_profile_history_session_counts_by_session", {}
        )
        d1_history_windows = plan.get("d1_history_session_counts_by_session", {})
        pending_d0_d1_days = [
            day_text
            for day_text in sorted(d0_days | d1_days)
            if any(
                unit.get("stage_code") in {"STATIC_RESEARCH", "D0_D1"}
                and unit.get("target_session") == date.fromisoformat(day_text)
                and unit.get("status") == "NOT_STARTED"
                for unit in plan.get("stage_units", ())
            )
        ]
        d0_d1_prefetched_histories: dict[str, list[dict[str, Any]]] | None = None
        d0_d1_prefetched_sessions: frozenset[date] = frozenset()
        if len(pending_d0_d1_days) >= 2:
            # 多日 D0/D1 + Seed 共享一次 QFQ 历史并集预读，消除 6 天 × (D1+Seed) 12 轮全池重复扫 PG。
            try:
                from concurrent.futures import ThreadPoolExecutor as _D0D1ReadExecutor
                from stock_a.application.pg_price_profiles import (
                    _PROFILE_SLIM_ROW_KEYS as _D0D1_BASE_SLIM_KEYS,
                    resolve_date_effective_universe as _resolve_d0d1_univ,
                    resolve_pg_history_window as _resolve_d0d1_win,
                )
                from stock_a.storage.postgres.baostock_price_facts import (
                    read_baostock_price_history_bulk as _read_d0d1_bulk,
                )

                _d0d1_slim_keys = _D0D1_BASE_SLIM_KEYS | {"source_available_at"}
                _union_d0d1_sessions: set[date] = set()
                _union_d0d1_symbols: set[str] = set()
                for _dt in pending_d0_d1_days:
                    _dd = date.fromisoformat(_dt)
                    if _dt in d0_days:
                        _pw = int(
                            d0_history_windows.get(
                                _dt,
                                profile_windows.get(
                                    _dt, plan.get("profile_history_session_count") or 1
                                ),
                            )
                        )
                        _, _ps, _ = _resolve_d0d1_win(_dt, _pw)
                        _union_d0d1_sessions.update(_ps)
                    if _dt in d1_days:
                        _dw = int(
                            d1_history_windows.get(
                                _dt, plan.get("d1_calculation_session_count") or 2
                            )
                        )
                        _, _ds, _ = _resolve_d0d1_win(_dt, _dw)
                        _union_d0d1_sessions.update(_ds)
                    _u = _resolve_d0d1_univ(
                        config,
                        session_date=_dd,
                        directory_capture_id=_day_universe_capture_id(_dd),
                        research_eligible_only=True,
                    )
                    if _u.get("status") != "AVAILABLE":
                        _u = _resolve_d0d1_univ(
                            config,
                            session_date=_dd,
                            directory_capture_id=None,
                            research_eligible_only=True,
                        )
                    if _u.get("status") != "AVAILABLE":
                        _union_d0d1_symbols.clear()
                        break
                    _union_d0d1_symbols.update(_u.get("members", ()))
                if _union_d0d1_sessions and _union_d0d1_symbols:
                    _u_sess = tuple(sorted(_union_d0d1_sessions))
                    _u_session_keys = [day.isoformat() for day in _u_sess]
                    _u_session_set = set(_u_session_keys)
                    _u_syms = tuple(sorted(_union_d0d1_symbols))
                    _u_chunks = [
                        _u_syms[i : i + 250] for i in range(0, len(_u_syms), 250)
                    ]

                    def _fetch_d0d1_chunk(
                        _syms: tuple[str, ...],
                    ) -> dict[str, list[dict[str, Any]]] | None:
                        _b = _read_d0d1_bulk(
                            config,
                            source_symbols=_syms,
                            sessions=_u_sess,
                            price_coordinate="FORWARD_ADJUSTED",
                            cutoff=cutoff,
                            chunk_size=len(_syms),
                            slim_qfq=True,
                        )
                        coverage = _b.get("coverage", ())
                        if (
                            _b.get("status") != "AVAILABLE"
                            or _b.get("price_coordinate") != "FORWARD_ADJUSTED"
                            or _b.get("target_sessions") != _u_session_keys
                            or len(coverage) != len(_u_session_keys)
                            or {it.get("session_date") for it in coverage}
                            != _u_session_set
                            or any(
                                it.get("coverage_status") != "COMPLETE"
                                for it in coverage
                            )
                            or _b["rows_by_symbol"].keys() != set(_syms)
                        ):
                            return None
                        return {
                            sym: [
                                {k: v for k, v in r.items() if k in _d0d1_slim_keys}
                                for r in rs
                            ]
                            for sym, rs in _b["rows_by_symbol"].items()
                        }

                    _merged_d0d1: dict[str, list[dict[str, Any]]] = {}
                    _ok_d0d1 = True
                    with _D0D1ReadExecutor(max_workers=2) as _rd_pool:
                        for _part in _rd_pool.map(_fetch_d0d1_chunk, _u_chunks):
                            if _part is None:
                                _ok_d0d1 = False
                                break
                            _merged_d0d1.update(_part)
                    if _ok_d0d1:
                        d0_d1_prefetched_histories = _merged_d0d1
                        d0_d1_prefetched_sessions = frozenset(_u_sess)
            except Exception as _prefetch_err:  # noqa: BLE001 - 预读失败时退回逐日读取，不影响正确性
                import logging as _logging

                d0_d1_prefetched_histories = None
                _logging.getLogger(__name__).warning(
                    "D0_D1 多日历史预读失败，退回逐日读取: %s", _prefetch_err
                )
        d0_d1_prefetched_rel_market_1: dict[date, dict[str, Any]] | None = None
        if pending_d0_d1_days and d1_days:
            try:
                from stock_a.application.pg_price_profiles import (
                    resolve_pg_history_window as _resolve_d1_cs_win,
                )
                from stock_a.storage.postgres.cross_section import (
                    read_cross_section_rel_market_1_bulk as _read_cs_rel1_bulk,
                )

                _union_cs_sessions: set[date] = set()
                for _dt in pending_d0_d1_days:
                    if _dt in d1_days:
                        _dw = int(
                            d1_history_windows.get(
                                _dt, plan.get("d1_calculation_session_count") or 2
                            )
                        )
                        _, _ds, _ = _resolve_d1_cs_win(_dt, _dw)
                        _union_cs_sessions.update(_ds)
                if _union_cs_sessions:
                    d0_d1_prefetched_rel_market_1 = _read_cs_rel1_bulk(
                        config,
                        sessions=tuple(sorted(_union_cs_sessions)),
                    )
            except Exception as _cs_err:  # noqa: BLE001 - 预读失败时退回单日批量读取
                import logging as _logging

                d0_d1_prefetched_rel_market_1 = None
                _logging.getLogger(__name__).warning(
                    "D0_D1 横截面 rel_market_1 批量预读失败，退回单日读取: %s",
                    _cs_err,
                )
        _d0_d1_worker_count = min(8, max(1, (os.cpu_count() or 1) - 2))
        _d0_d1_shared_pool = None
        if len(pending_d0_d1_days) >= 2 and _d0_d1_worker_count > 1:
            from concurrent.futures import ProcessPoolExecutor as _D0D1ProcPool
            import multiprocessing as _mp

            _d0_d1_shared_pool = _D0D1ProcPool(
                max_workers=_d0_d1_worker_count,
                mp_context=_mp.get_context("spawn"),
            )
        prev_day_launch_page: dict[str, Any] | None = None
        _d0_d1_pool_faulted = False
        for day_text in sorted(d0_days | d1_days):
            day = date.fromisoformat(day_text)
            include_d0 = day_text in d0_days
            include_d1 = day_text in d1_days
            ep_by_day_d0 = plan.get("endpoint_capture_ids_by_session")
            day_source_capture_id = (
                int(ep_by_day_d0[day_text])
                if isinstance(ep_by_day_d0, Mapping) and day_text in ep_by_day_d0
                else source_capture_id
            )
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") in {"STATIC_RESEARCH", "D0_D1"}
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
                and (unit.get("stage_code") != "STATIC_RESEARCH" or include_d0)
                and (
                    unit.get("stage_code") != "D0_D1"
                    or unit.get("business_table")
                    not in {
                        "stock.source_d0_launch_day_facts",
                        "stock.source_research_enrollments",
                    }
                    or include_d0
                )
                and (
                    unit.get("business_table")
                    not in {
                        "stock.source_d1_structure_day_facts",
                        "stock.source_d1_material_anchor_day_facts",
                    }
                    or include_d1
                )
            ]
            if not day_units:
                continue
            d1_history_count = int(
                d1_history_windows.get(
                    day_text, plan.get("d1_calculation_session_count") or 2
                )
            )
            begin_callback(job_id=job_id, units=day_units)
            early_resolved_d0_d1_keys: set[tuple[Any, ...]] = set()
            day_after_launch_holder: dict[str, Any] = {}
            try:
                day_profile_fallback_window = int(
                    d0_history_windows.get(
                        day_text,
                        profile_windows.get(
                            day_text, plan.get("profile_history_session_count") or 1
                        ),
                    )
                )
                resolved_d0_profile_window = day_profile_fallback_window
                if include_d0 and day_text not in pending_profile_days_set:
                    exact_profiles, resolved_d0_profile_window = (
                        _resolve_unique_complete_profile_snapshot(
                            day,
                            fallback_window=day_profile_fallback_window,
                            error_code="D0_PROFILE_REVISION_AMBIGUOUS",
                            error_message=f"{day_text}没有唯一完整的Core/Profile事实。",
                        )
                    )
                else:
                    exact_profiles = []
                if day_source_capture_id is None and include_d0:
                    if not exact_profiles:
                        profile_snapshots = source_symbol_price_profile_snapshots(
                            config, max_target_session=day
                        )
                        exact_profiles = [
                            item
                            for item in profile_snapshots.get("snapshots", ())
                            if item.get("target_session") == day_text
                            and item.get("history_session_count")
                            == resolved_d0_profile_window
                            and item.get("complete") is True
                            and type(item.get("source_capture_id")) is int
                        ]
                    profile_capture_ids = {
                        item["source_capture_id"]
                        for item in exact_profiles
                        if type(item.get("source_capture_id")) is int
                    }
                    if len(profile_capture_ids) == 1:
                        # Recover the real target-day provenance from the already
                        # produced, complete Profile scope; never use another date's
                        # capture or an arbitrary maximum ID.
                        day_source_capture_id = next(iter(profile_capture_ids))
                profile_history_count = int(resolved_d0_profile_window)
                day_cross_section_scope = (
                    plan.get("_cross_section_scope_by_day", {}).get(day_text)
                    if isinstance(plan.get("_cross_section_scope_by_day"), Mapping)
                    else None
                )
                if not isinstance(day_cross_section_scope, Mapping):
                    day_cross_section_scope = {}

                def _emit_d0_d1_progress(
                    _write_result: Mapping[str, Any],
                    _prep_report: Mapping[str, Any],
                ) -> None:
                    _cal_rev = _prep_report.get("calendar", {}).get("calendar_revision")
                    if not isinstance(_cal_rev, str) or not _cal_rev:
                        return
                    for _u in day_units:
                        if _u["stage_code"] != "D0_D1":
                            continue
                        _tbl = _u["business_table"]
                        _tname = _tbl.rsplit(".", 1)[-1]
                        if _tname == "source_research_enrollments":
                            _enr = _write_result.get("research_enrollments", {})
                            _exp = _enr.get("expected")
                            _ins = _enr.get("inserted", 0)
                        else:
                            _exp = _write_result.get("rows_expected", {}).get(_tname)
                            _ins = _write_result.get("rows_inserted", {}).get(_tname, 0)
                        _pver = _write_result.get("producer_versions", {}).get(_tname)
                        if type(_exp) is not int or type(_ins) is not int:
                            continue
                        _act = data_job_pg.read_business_table_count(
                            config,
                            business_table=_tbl,
                            target_session=day,
                            research_cutoff=cutoff,
                            source_capture_id=day_source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=(
                                d1_history_count
                                if _tname
                                in {
                                    "source_d1_structure_day_facts",
                                    "source_d1_material_anchor_day_facts",
                                }
                                else None
                            ),
                            producer_version=_pver,
                            calendar_revision=_cal_rev,
                        )
                        if _act != _exp:
                            return
                        progress_callback(
                            job_id=job_id,
                            stage_code=_u["stage_code"],
                            target_session=day,
                            business_table=_tbl,
                            source_capture_id=day_source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=(
                                d1_history_count
                                if _tname
                                in {
                                    "source_d1_structure_day_facts",
                                    "source_d1_material_anchor_day_facts",
                                }
                                else None
                            ),
                            expected_rows=_exp,
                            inserted_rows=_ins,
                            quality_status=str(_write_result.get("status")),
                            no_change=_ins == 0,
                            profile_revision=None,
                            producer_version=_pver,
                            calendar_revision=_cal_rev,
                        )
                        _uk = unit_key(_u)
                        resolved_unit_keys.add(_uk)
                        early_resolved_d0_d1_keys.add(_uk)

                before_day_capture_id: int | None = None
                if include_d0 and isinstance(ep_by_day_d0, Mapping):
                    from stock_a.application.source_d0_raw import (
                        _official_calendar as _d0_cal,
                    )

                    _cal_sessions = _d0_cal(day)["sessions"]
                    if day in _cal_sessions:
                        _d_idx = _cal_sessions.index(day)
                        if _d_idx > 0:
                            _prev_iso = _cal_sessions[_d_idx - 1].isoformat()
                            if _prev_iso in ep_by_day_d0:
                                before_day_capture_id = int(ep_by_day_d0[_prev_iso])

                report = run_source_research_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_source_capture_id,
                    before_source_capture_id=before_day_capture_id,
                    d1_history_session_count=d1_history_count,
                    persist=True,
                    history_session_count=(
                        profile_history_count if include_d0 else None
                    ),
                    include_d0=include_d0,
                    include_d1=include_d1,
                    include_static=include_d0,
                    worker_count=min(8, max(1, os.cpu_count() or 1)),
                    cross_section_universe_capture_id=_day_universe_capture_id(day),
                    _prefetched_before_launch_page=prev_day_launch_page,
                    _after_launch_page_out=day_after_launch_holder
                    if include_d0
                    else None,
                    on_d0_d1_persisted=_emit_d0_d1_progress,
                    prefetched_histories=d0_d1_prefetched_histories,
                    prefetched_history_sessions=d0_d1_prefetched_sessions,
                    prefetched_rel_market_1=d0_d1_prefetched_rel_market_1,
                    shared_compute_pool=_d0_d1_shared_pool,
                )
                if "page" in day_after_launch_holder:
                    prev_day_launch_page = day_after_launch_holder["page"]
                else:
                    prev_day_launch_page = None
                if report.get("status") != "PERSISTED":
                    raise DataJobError(
                        "SOURCE_RESEARCH_DAY_NOT_PERSISTED",
                        "D0/D1单日生产器没有确认PG提交状态。",
                        status=409,
                    )
                persistence = report.get("persistence", {})
                static_result = report.get("static_persistence", {})
                profile_revision = static_result.get("profile_revision")
                if isinstance(profile_revision, str) and profile_revision:
                    profile_revision_by_session[day_text] = profile_revision
                calendar_revision = report.get("calendar", {}).get("calendar_revision")
                if not isinstance(calendar_revision, str) or not calendar_revision:
                    raise DataJobError(
                        "SOURCE_RESEARCH_DAY_CALENDAR_MISSING",
                        "D0/D1持久化回执缺少官方日历修订。",
                        status=409,
                    )
                source_result = static_result if include_d0 else persistence
                for unit in day_units:
                    if unit_key(unit) in early_resolved_d0_d1_keys:
                        continue
                    table = unit["business_table"]
                    table_name = table.rsplit(".", 1)[-1]
                    if unit["stage_code"] == "STATIC_RESEARCH":
                        source_result = static_result
                        expected_rows = source_result.get("rows_expected", {}).get(
                            table_name
                        )
                        inserted_rows = source_result.get("rows_inserted", {}).get(
                            table_name, 0
                        )
                        producer_version = source_result.get(
                            "producer_versions", {}
                        ).get(table_name)
                        table_calendar_revisions = source_result.get(
                            "calendar_revisions", {}
                        ).get(table_name)
                        if isinstance(
                            table_calendar_revisions, Sequence
                        ) and not isinstance(table_calendar_revisions, (str, bytes)):
                            unique_calendar_revisions = tuple(
                                sorted(set(table_calendar_revisions))
                            )
                        elif isinstance(table_calendar_revisions, str):
                            unique_calendar_revisions = (table_calendar_revisions,)
                        else:
                            unique_calendar_revisions = ()
                        if len(unique_calendar_revisions) != 1:
                            raise DataJobError(
                                "SOURCE_RESEARCH_DAY_STATIC_CALENDAR_SCOPE_INVALID",
                                f"{table_name}静态事实没有唯一官方日历修订身份。",
                                status=409,
                            )
                        unit_calendar_revision = unique_calendar_revisions[0]
                    else:
                        source_result = persistence
                        if table_name == "source_research_enrollments":
                            enrollment = source_result.get("research_enrollments", {})
                            expected_rows = enrollment.get("expected")
                            inserted_rows = enrollment.get("inserted", 0)
                        else:
                            expected_rows = source_result.get("rows_expected", {}).get(
                                table_name
                            )
                            inserted_rows = source_result.get("rows_inserted", {}).get(
                                table_name, 0
                            )
                        producer_version = source_result.get(
                            "producer_versions", {}
                        ).get(table_name)
                        unit_calendar_revision = calendar_revision
                    if type(expected_rows) is not int or type(inserted_rows) is not int:
                        raise DataJobError(
                            "SOURCE_RESEARCH_DAY_TYPED_COUNT_MISSING",
                            f"单日生产回执缺少{table_name}的独立预期行数。",
                            status=409,
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_source_capture_id,
                        profile_history_session_count=(
                            profile_history_count
                            if table_name == "source_pool_seed_day_facts"
                            else None
                        ),
                        d1_history_session_count=(
                            d1_history_count
                            if table_name
                            in {
                                "source_d1_structure_day_facts",
                                "source_d1_material_anchor_day_facts",
                            }
                            else None
                        ),
                        producer_version=producer_version,
                        calendar_revision=unit_calendar_revision,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "SOURCE_RESEARCH_DAY_ROW_COUNT_MISMATCH",
                            f"{table_name}独立PG行数{actual_rows}不等于单日typed预期{expected_rows}。"
                            f" capture={day_source_capture_id}"
                            f" producer_version={producer_version!r}"
                            f" calendar_revision={unit_calendar_revision!r}",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=day,
                        business_table=table,
                        source_capture_id=day_source_capture_id,
                        profile_history_session_count=(
                            profile_history_count
                            if table_name
                            in {
                                "source_d0_scenario_day_facts",
                                "source_pool_seed_day_facts",
                            }
                            else None
                        ),
                        d1_history_session_count=(
                            d1_history_count
                            if table_name
                            in {
                                "source_d1_structure_day_facts",
                                "source_d1_material_anchor_day_facts",
                            }
                            else None
                        ),
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=str(source_result.get("status")),
                        no_change=inserted_rows == 0,
                        profile_revision=(
                            profile_revision
                            if table_name
                            in {
                                "source_d0_scenario_day_facts",
                                "source_pool_seed_day_facts",
                            }
                            else None
                        ),
                        producer_version=producer_version,
                        calendar_revision=unit_calendar_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
                if str(source_result.get("status")) not in {
                    "IDEMPOTENT_READBACK",
                    "NO_CHANGE",
                }:
                    _invalidate_r03_for_upstream_recompute(
                        day,
                        upstream_module="D0",
                        profile_revision_filter=profile_revision,
                    )
            except Exception as error:  # noqa: BLE001 - 故障按真实单日域披露。
                remaining_units = [
                    u for u in day_units if unit_key(u) not in early_resolved_d0_d1_keys
                ]
                mark_units_incomplete(
                    remaining_units or day_units,
                    stage_code=None,
                    error=error,
                    message_prefix="D0/D1计算、typed写入或读回未闭合",
                )
                if (
                    str(getattr(error, "code", ""))
                    in {
                        "D1_COMPUTE_WORKER_TIMEOUT",
                        "D1_COMPUTE_WORKER_BROKEN",
                        "SEED_COMPUTE_WORKER_TIMEOUT",
                        "SEED_COMPUTE_WORKER_BROKEN",
                    }
                    or getattr(_d0_d1_shared_pool, "_broken", False)
                    or getattr(_d0_d1_shared_pool, "_shutdown", False)
                ):
                    _d0_d1_pool_faulted = True
                    if _d0_d1_shared_pool is not None:
                        from stock_a.application.pg_price_profiles import (
                            shutdown_process_pool_safely as _shutdown_d0d1_pool,
                        )

                        _shutdown_d0d1_pool(_d0_d1_shared_pool, force_terminate=True)
                        _d0_d1_shared_pool = None
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"D0/D1({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )
            finally:
                report = None
                day_after_launch_holder = {}
                gc.collect()
        prev_day_launch_page = None
        if _d0_d1_shared_pool is not None:
            from stock_a.application.pg_price_profiles import (
                shutdown_process_pool_safely as _shutdown_d0d1_pool,
            )

            _shutdown_d0d1_pool(_d0_d1_shared_pool, force_terminate=_d0_d1_pool_faulted)
            _d0_d1_shared_pool = None
        if d0_d1_prefetched_rel_market_1 is not None:
            d0_d1_prefetched_rel_market_1.clear()
            d0_d1_prefetched_rel_market_1 = None
        if d0_d1_prefetched_histories is not None:
            d0_d1_prefetched_histories.clear()
            d0_d1_prefetched_histories = None
            gc.collect()

    if "MARKET_INDICES_ENV" in base_modules:
        from stock_a.research.market_indices import MARKET_INDEX_CONTRACT_VERSION
        from stock_a.storage.postgres.market_indices import (
            persist_market_indices_and_environment_for_session,
        )
        from stock_a.storage.postgres.source_raw import _transaction as _raw_tx

        env_days = tuple(
            sorted(
                date.fromisoformat(day)
                for day in plan.get("module_output_sessions", {}).get(
                    "MARKET_INDICES_ENV", ()
                )
            )
        )
        for day in env_days:
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "MARKET_INDICES_ENV"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                idx_capture_id = plan.get("_index_source_capture_id")
                if idx_capture_id is None:
                    with _raw_tx(config, write=False, statement_timeout_ms=10000) as (
                        _,
                        cur,
                        _,
                    ):
                        cur.execute(
                            """SELECT DISTINCT source_capture_id
                               FROM stock.source_market_index_daily
                               WHERE session_date = %s
                               ORDER BY source_capture_id""",
                            (day,),
                        )
                        idx_cap_rows = [
                            int(r[0]) for r in cur.fetchall() if r[0] is not None
                        ]
                        if len(idx_cap_rows) == 1:
                            idx_capture_id = idx_cap_rows[0]
                        elif len(idx_cap_rows) > 1:
                            raise DataJobError(
                                "MARKET_INDEX_CAPTURE_AMBIGUOUS",
                                f"参考指数与市场环境({day})存在多个指数捕获 {idx_cap_rows}，禁止盲取最大捕获ID。",
                                status=409,
                            )
                        else:
                            idx_capture_id = None
                env_prof_rev: str | None = None
                ordered_env_sessions = tuple(
                    date.fromisoformat(s) if isinstance(s, str) else s
                    for s in plan.get("ordered_sessions", ())
                )
                cap_by_day_env = plan.get("endpoint_capture_ids_by_session")
                day_iso_env = day.isoformat()
                day_stock_cap = (
                    int(cap_by_day_env[day_iso_env])
                    if isinstance(cap_by_day_env, Mapping)
                    and day_iso_env in cap_by_day_env
                    and cap_by_day_env[day_iso_env] is not None
                    else source_capture_id
                )
                report = persist_market_indices_and_environment_for_session(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    stock_capture_id=day_stock_cap,
                    index_capture_id=idx_capture_id,
                )
                expected_by_table = {
                    "stock.source_market_index_day_facts": (
                        report["index_factor_rows"],
                        idx_capture_id,
                        MARKET_INDEX_CONTRACT_VERSION,
                    ),
                    "stock.source_market_environment_day_facts": (
                        report["environment_rows"],
                        day_stock_cap,
                        "MARKET_PRESENTATION_R1",
                    ),
                }
                for unit in day_units:
                    table = unit["business_table"]
                    exp_rows, cap_val, prod_ver = expected_by_table[table]
                    if (
                        table == "stock.source_market_index_day_facts"
                        and cap_val is None
                    ):
                        mark_units_incomplete(
                            [unit],
                            stage_code="MARKET_INDICES_ENV",
                            error=DataJobError(
                                "MARKET_INDEX_DAILY_NOT_AVAILABLE",
                                f"参考指数({day})缺少指数日线捕获，保留趋势轴未知但独立完成环境轴持久化。",
                                status=409,
                            ),
                            message_prefix="缺少参考指数捕获",
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=table,
                        target_session=day,
                        source_capture_id=cap_val,
                        calendar_revision=report["calendar_revision"],
                        producer_version=prod_ver,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != exp_rows:
                        raise DataJobError(
                            "MARKET_INDICES_ENV_READBACK_MISMATCH",
                            f"市场指数与环境({day}, {table})独立PG读回行数({actual_rows})与预期({exp_rows})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="MARKET_INDICES_ENV",
                        target_session=day,
                        business_table=table,
                        source_capture_id=cap_val,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=exp_rows,
                        inserted_rows=exp_rows,
                        quality_status="COMPLETE_INDEX_ENV_CROSS_TRANSACTION_READBACK",
                        no_change=(report.get("status") == "NO_CHANGE"),
                        profile_revision=env_prof_rev
                        if table == "stock.source_market_environment_day_facts"
                        else None,
                        producer_version=prod_ver,
                        calendar_revision=report["calendar_revision"],
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="MARKET_INDICES_ENV",
                    error=error,
                    message_prefix="参考指数因子与市场复合环境未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"市场指数与环境({day})未闭合：{str(error)[:300]}",
                    )
                )
    # 市场宽度先绑定paired capture的QFQ历史坐标，保留既有B_fixed_source分类公式。
    if "FOCUS_FORMAL" in research_modules:
        from stock_a.application.batch_prefetch import (
            is_verified_prefetch_covering,
            prefetch_focus_formal_histories,
            slice_prefetched_history_rows,
        )
        from stock_a.application.source_formal_admission_production import (
            run_source_formal_admission_range_from_saved,
        )

        _focus_pending_days = [
            dt
            for dt in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ())
            if any(
                item.get("stage_code") == "FOCUS_FORMAL"
                and item.get("target_session") == date.fromisoformat(dt)
                and item.get("business_table")
                == "stock.source_d0_formal_admission_day_facts"
                and item.get("status") == "NOT_STARTED"
                for item in plan.get("stage_units", ())
            )
        ]
        _focus_prefetch = prefetch_focus_formal_histories(
            config,
            pending_days=_focus_pending_days,
            cutoff=cutoff,
            plan=plan,
            resolve_day_universe_capture_id=_day_universe_capture_id,
        )
        _focus_prefetched_rows = (
            _focus_prefetch["rows_by_symbol"] if _focus_prefetch else None
        )
        _focus_prefetched_sessions = (
            _focus_prefetch["sessions"] if _focus_prefetch else None
        )
        for day_text in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ()):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "FOCUS_FORMAL"
                    and item.get("target_session") == day
                    and item.get("business_table")
                    == "stock.source_d0_formal_admission_day_facts"
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            begin_callback(job_id=job_id, units=[unit])
            try:
                expected_profile_window = int(
                    profile_windows.get(
                        day_text,
                        plan.get("profile_history_session_count") or 1,
                    )
                )
                cap_by_day_ff = plan.get("endpoint_capture_ids_by_session")
                day_ff_cap = (
                    int(cap_by_day_ff[day_text])
                    if isinstance(cap_by_day_ff, Mapping) and day_text in cap_by_day_ff
                    else source_capture_id
                )
                _resolve_unique_complete_profile_snapshot(
                    day,
                    fallback_window=expected_profile_window,
                    error_code="FOCUS_PROFILE_REVISION_AMBIGUOUS",
                    error_message=f"{day_text}没有唯一完整的Core/Profile事实。",
                )
                report = run_source_formal_admission_range_from_saved(
                    config,
                    start_session=day,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_ff_cap,
                    profile_revisions_by_session=None,
                    scenarios=(
                        "LAUNCH_CONFIRM",
                        "RECOVERY_TURN",
                    ),
                    prefetched_histories=_focus_prefetched_rows,
                    prefetched_history_sessions=_focus_prefetched_sessions,
                )
                reports = report.get("reports", ())
                if report.get("status") != "PERSISTED" or not reports:
                    raise DataJobError(
                        str(report.get("reason_code") or "FOCUS_FORMAL_NOT_PERSISTED"),
                        "Focus正式准入未从精确D0来源事实生成并读回。",
                        status=409,
                    )
                day_report = reports[0]
                profile_revision = day_report.get("profile_revision")
                producer_version = day_report.get("raw_producer_version")
                calendar_revision = day_report.get("calendar_revision")
                expected_rows = sum(
                    int(r.get("expected_source_count") or 0) for r in reports
                )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=unit["business_table"],
                    target_session=day,
                    source_capture_id=day_ff_cap,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                    research_cutoff=cutoff,
                )
                if (
                    type(producer_version) is not str
                    or type(calendar_revision) is not str
                    or expected_rows <= 0
                    or actual_rows != expected_rows
                ):
                    raise DataJobError(
                        "FOCUS_FORMAL_READBACK_MISMATCH",
                        "Focus正式准入读取键或完整来源池行数未闭合。",
                        status=409,
                    )
                # 同日局部补齐动态MA5/MA20（含当日出生BIRTH_IDLE与历史动态MA锚今日T+1/T+2观察，并清理不再成立的幽灵锚）
                d1_win_for_ma = max(
                    25,
                    int(
                        plan.get("d1_history_session_counts_by_session", {}).get(
                            day_text
                        )
                        or plan.get("d1_calculation_session_count")
                        or 25
                    ),
                )
                from stock_a.application.source_research_day import (
                    load_ready_dynamic_ma_events,
                    prepare_dynamic_ma_backfill_facts,
                    resolve_pg_history_window,
                )
                from stock_a.storage.postgres.research_day_facts import (
                    persist_d1_active_anchors_and_observations,
                )
                from stock_a.storage.postgres import source_raw as _src_raw

                _t_ma, d1_ma_sessions, _cal_ma = resolve_pg_history_window(
                    day.isoformat(), d1_win_for_ma
                )
                ma_events_by_sym = load_ready_dynamic_ma_events(
                    config,
                    start_session=d1_ma_sessions[0],
                    end_session=day,
                )
                existing_ma_syms: set[str] = set()
                with _src_raw._transaction(config, write=False) as (
                    _ma_conn,
                    ma_cur,
                    _ma_scope,
                ):
                    ma_cur.execute(
                        """SELECT DISTINCT source_symbol
                           FROM stock.source_d1_anchors
                           WHERE created_session <= %s
                             AND structure_type IN ('DYNAMIC_MA5', 'DYNAMIC_MA20')""",
                        (day,),
                    )
                    existing_ma_syms = {str(r[0]) for r in ma_cur.fetchall()}
                scoped_ma_syms = sorted(set(ma_events_by_sym.keys()) | existing_ma_syms)
                if scoped_ma_syms:
                    _ma_prefetched_rows = (
                        slice_prefetched_history_rows(
                            _focus_prefetched_rows,
                            symbols=scoped_ma_syms,
                            sessions=d1_ma_sessions,
                        )
                        if is_verified_prefetch_covering(
                            _focus_prefetched_rows,
                            _focus_prefetched_sessions,
                            symbols=scoped_ma_syms,
                            sessions=d1_ma_sessions,
                            research_cutoff=cutoff,
                        )
                        else None
                    )
                    ma_backfill = prepare_dynamic_ma_backfill_facts(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_ff_cap,
                        d1_history_session_count=d1_win_for_ma,
                        events_by_symbol={
                            sym: ma_events_by_sym.get(sym, ()) for sym in scoped_ma_syms
                        },
                        history_rows_by_symbol=_ma_prefetched_rows,
                        include_prior_observations=True,
                        scoped_symbols=scoped_ma_syms,
                    )
                    persist_d1_active_anchors_and_observations(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        active_anchors=ma_backfill.get("active_anchors", ()),
                        active_observations=ma_backfill.get("active_observations", ()),
                        replace_scope="SCOPED",
                        scoped_symbols=scoped_ma_syms,
                        scoped_structure_types=("DYNAMIC_MA5", "DYNAMIC_MA20"),
                        structure_day_updates=ma_backfill.get(
                            "structure_day_updates", ()
                        ),
                    )
                progress_callback(
                    job_id=job_id,
                    stage_code="FOCUS_FORMAL",
                    target_session=day,
                    business_table=unit["business_table"],
                    source_capture_id=day_ff_cap,
                    profile_history_session_count=None,
                    d1_history_session_count=None,
                    expected_rows=expected_rows,
                    inserted_rows=int(day_report.get("inserted_rows", 0) or 0),
                    quality_status="COMPLETE_QFQ_NON_PIT_CAPTURE_READBACK",
                    no_change=bool(day_report.get("idempotent_rerun")),
                    profile_revision=profile_revision,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - Focus缺口准确留在对应研究域。
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_FORMAL",
                    error=error,
                    message_prefix="Focus正式准入事实未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"Focus正式准入({day.isoformat()})未闭合：{str(error)[:300]}",
                    )
                )
        if _focus_prefetched_rows is not None:
            _focus_prefetched_rows.clear()
        _focus_prefetched_rows = None
        _focus_prefetched_sessions = None
        _focus_prefetch = None
        gc.collect()

    def paired_sector_snapshots() -> dict[str, int]:
        snapshot_pair = plan.get("sector_snapshot_pair", {})
        snapshot_ids = plan.get("sector_snapshot_ids")
        if not isinstance(snapshot_ids, Mapping):
            snapshot_ids = (
                snapshot_pair.get("snapshot_ids")
                if isinstance(snapshot_pair, Mapping)
                else None
            )
        if (
            not isinstance(snapshot_ids, Mapping)
            or set(snapshot_ids) != {"INDUSTRY", "CONCEPT"}
            or any(
                type(value) is not int or value <= 0 for value in snapshot_ids.values()
            )
            or snapshot_ids["INDUSTRY"] == snapshot_ids["CONCEPT"]
        ):
            raise DataJobError(
                "SECTOR_SNAPSHOT_PAIR_UNAVAILABLE",
                "板块研究必须绑定精确、互异的行业与GN概念成员快照。",
                status=409,
            )
        return {kind: int(snapshot_ids[kind]) for kind in ("INDUSTRY", "CONCEPT")}

    def profile_revision_for_session(
        day: date, *, capture_id: int | None = None
    ) -> str:
        day_text = day.isoformat()
        ep_cap = capture_id if capture_id is not None else source_capture_id
        from stock_a.application.pg_research import read_source_version_context
        from stock_a.storage.postgres.static_research_facts import (
            read_source_pool_seed_forward_scope,
        )

        source_version = read_source_version_context(
            config,
            target_session=day,
            research_cutoff=cutoff,
            source_capture_id=ep_cap,
            price_coordinate="FORWARD_ADJUSTED",
        )
        if (
            source_version.get("status") != "AVAILABLE"
            or source_version.get("version_status") != "COMPLETE"
            or source_version.get("source_capture_id") != ep_cap
            or source_version.get("price_coordinate") != "FORWARD_ADJUSTED"
            or source_version.get("time_role") != "NON_PIT_RETROSPECTIVE"
            or type(source_version.get("capture_expected_row_count")) is not int
            or source_version.get("capture_expected_row_count", 0) <= 0
        ):
            raise DataJobError(
                "SECTOR_PROFILE_SOURCE_NOT_CLOSED",
                f"{day_text}(capture={ep_cap})没有截止内闭合的BaoStock QFQ paired capture。",
                status=409,
            )
        expected_revision = (
            profile_revision_by_session.get(day_text)
            if ep_cap == source_capture_id
            else None
        )
        if expected_revision is None:
            expected_window = profile_windows.get(day_text)
            if expected_window is None and day_text in set(
                plan.get("profile_output_sessions", ())
            ):
                expected_window = plan.get("profile_history_session_count") or 1
            _resolve_unique_complete_profile_snapshot(
                day,
                fallback_window=expected_window,
                error_code="SECTOR_PROFILE_REVISION_AMBIGUOUS",
                error_message=f"{day_text}(capture={ep_cap})没有唯一完整的Core/Profile与窗口。",
            )
            # 当前短键下capture只作溯源；多行捕获元数据可折叠为同一
            # 日期/窗口/日历Profile scope。Seed Reader按该唯一scope读回。
            expected_revision = None
        seed_scope = read_source_pool_seed_forward_scope(
            config,
            target_session=day,
            source_capture_id=ep_cap,
            expected_source_count=source_version["research_expected_row_count"],
            profile_revision=expected_revision,
        )
        expected_seed_count = source_version.get("research_expected_row_count")
        seed_source_count = seed_scope.get("source_count")
        if (
            type(seed_source_count) is not int
            or seed_source_count <= 0
            or expected_seed_count is not None
            and seed_source_count != expected_seed_count
            or seed_scope.get("price_coordinate") != "FORWARD_ADJUSTED"
            or seed_scope.get("research_mode") != "NON_PIT_RETROSPECTIVE"
        ):
            raise DataJobError(
                "SECTOR_SEED_SCOPE_NOT_CLOSED",
                f"{day_text}(capture={ep_cap})的QFQ Seed或完整分母未闭合。",
                status=409,
            )
        return None

    def inserted_count(value: Any) -> int:
        if type(value) is int:
            return value
        if isinstance(value, Mapping):
            return sum(item for item in value.values() if type(item) is int)
        return 0

    snapshot_ids = None
    if {
        "SECTOR_PULSE",
        "SECTOR_TRANSITION",
        "SECTOR_FOLLOWUP",
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    } & research_modules:
        snapshot_ids = paired_sector_snapshots()

    _qfq_cap_cache: dict[str, int] = {}

    def _day_qfq_capture(day_key: str | date) -> int:
        day_key_str = day_key.isoformat() if isinstance(day_key, date) else str(day_key)
        if day_key_str in _qfq_cap_cache:
            return _qfq_cap_cache[day_key_str]
        cap_by_day = plan.get("endpoint_capture_ids_by_session")
        if isinstance(cap_by_day, Mapping) and day_key_str in cap_by_day:
            val = int(cap_by_day[day_key_str])
            _qfq_cap_cache[day_key_str] = val
            return val
        from stock_a.storage.postgres import baostock_price_facts

        cat = baostock_price_facts.read_baostock_price_catalog(
            config, cutoff=cutoff, source_capture_id=None
        )
        for item in cat.get("price_coordinate_versions", ()):
            if (
                isinstance(item, Mapping)
                and item.get("price_coordinate") == "FORWARD_ADJUSTED"
                and type(item.get("source_capture_id")) is int
            ):
                _qfq_cap_cache[str(item.get("session_date"))] = int(
                    item["source_capture_id"]
                )
        if day_key_str in _qfq_cap_cache:
            return _qfq_cap_cache[day_key_str]
        if day_key_str == plan.get("target_session") and source_capture_id is not None:
            return source_capture_id
        raise DataJobError(
            "DAY_QFQ_CAPTURE_MAPPING_MISSING",
            f"会话 {day_key_str} 缺少已闭合的当日 QFQ 捕获映射，拒绝盲回退至其他交易日最新捕获。",
            status=409,
        )

    def _day_sector_snapshots(day_key: str) -> dict[str, int]:
        return _resolve_day_sector_snapshots_for_execution(
            plan,
            day_key=day_key,
            fallback_snapshot_ids=snapshot_ids,
            fallback_resolver=paired_sector_snapshots,
        )

    if "SECTOR_PULSE" in research_modules:
        from stock_a.application.source_sector_pulse import run_source_sector_pulse_day
        from stock_a.storage.postgres.sector_pulse_facts import (
            read_source_sector_pulse_day,
        )

        for day_text in plan.get("sector_pulse_sessions", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SECTOR_PULSE"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            try:
                day_cap = _day_qfq_capture(day_text)
                day_snapshots = _day_sector_snapshots(day_text)
            except Exception as error:  # noqa: BLE001 - 受保护历史日缺证等异常仅影响该日 SECTOR_PULSE 未闭合单元。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_PULSE",
                    error=error,
                    message_prefix="行业/GN PULSE QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"行业/GN PULSE({day_text})未闭合：{str(error)[:300]}",
                    )
                )
                continue
            previous_progress = data_job_pg.read_progress_unit(
                config,
                job_id=job_id,
                stage_code="SECTOR_PULSE",
                target_session=day,
                business_table=day_units[0]["business_table"],
            )
            if (
                isinstance(previous_progress, Mapping)
                and plan.get("operation") != "RECOMPUTE"
            ):
                try:
                    from stock_a.application.pg_research import (
                        read_source_version_context,
                    )

                    profile_revision = profile_revision_for_session(
                        day, capture_id=day_cap
                    )
                    day_source_ctx = read_source_version_context(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_cap,
                        price_coordinate="FORWARD_ADJUSTED",
                    )
                    pulse_readback = read_source_sector_pulse_day(
                        config,
                        target_session=day,
                        source_capture_id=day_cap,
                        source_pool_count=int(
                            day_source_ctx.get("coordinate_row_count")
                            or day_source_ctx["capture_expected_row_count"]
                        ),
                        snapshot_ids=day_snapshots,
                    )
                    expected_by_kind = {
                        kind: int(
                            pulse_readback.get("by_kind", {})
                            .get(kind, {})
                            .get("read_board_count", 0)
                        )
                        for kind in ("INDUSTRY", "CONCEPT")
                    }
                    expected_rows = sum(expected_by_kind.values())
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=day_units[0]["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        sector_snapshot_ids=day_snapshots,
                        research_cutoff=cutoff,
                    )
                    if (
                        pulse_readback.get("status") == "AVAILABLE"
                        and pulse_readback.get("source_capture_id") == day_cap
                        and all(value > 0 for value in expected_by_kind.values())
                        and actual_rows == expected_rows
                    ):
                        for unit in day_units:
                            progress_callback(
                                job_id=job_id,
                                stage_code="SECTOR_PULSE",
                                target_session=day,
                                business_table=unit["business_table"],
                                source_capture_id=day_cap,
                                profile_history_session_count=None,
                                d1_history_session_count=None,
                                expected_rows=expected_rows,
                                inserted_rows=0,
                                quality_status=(
                                    "COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK"
                                ),
                                no_change=True,
                                profile_revision=profile_revision,
                                producer_version="SOURCE_CROSS_PERIOD_PULSE_R1",
                                sector_snapshot_ids=day_snapshots,
                            )
                            resolved_unit_keys.add(unit_key(unit))
                        continue
                except Exception:  # noqa: BLE001 - 读回不满足时继续现役生产器重算。
                    pass
            begin_callback(job_id=job_id, units=day_units)
            try:
                profile_revision = profile_revision_for_session(day, capture_id=day_cap)
                report = run_source_sector_pulse_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    industry_snapshot_id=day_snapshots["INDUSTRY"],
                    concept_snapshot_id=day_snapshots["CONCEPT"],
                )
                if (
                    report.get("source_capture_id") != day_cap
                    or report.get("price_coordinate") != "FORWARD_ADJUSTED"
                    or report.get("time_role") != "NON_PIT_RETROSPECTIVE"
                    or report.get("status")
                    not in {
                        "WRITTEN_AND_TYPED_READBACK_VERIFIED",
                        "IDEMPOTENT_ALREADY_PRESENT",
                    }
                ):
                    raise DataJobError(
                        "SECTOR_PULSE_CAPTURE_IDENTITY_MISMATCH",
                        "PULSE结果没有绑定预期QFQ capture和坐标。",
                        status=409,
                    )
                readback = read_source_sector_pulse_day(
                    config,
                    target_session=day,
                    source_capture_id=day_cap,
                    source_pool_count=int(report["source_pool_count"]),
                    snapshot_ids=day_snapshots,
                )
                expected_by_kind = report.get("board_count_by_kind", {})
                if (
                    readback.get("status") != "AVAILABLE"
                    or set(readback.get("by_kind", {})) != {"INDUSTRY", "CONCEPT"}
                    or any(
                        readback["by_kind"][kind].get("status") != "AVAILABLE"
                        or readback["by_kind"][kind].get("read_board_count")
                        != expected_by_kind.get(kind)
                        or readback["by_kind"][kind].get("expected_board_count")
                        != expected_by_kind.get(kind)
                        for kind in ("INDUSTRY", "CONCEPT")
                    )
                ):
                    raise DataJobError(
                        "SECTOR_PULSE_CROSS_TRANSACTION_READBACK_MISMATCH",
                        "PULSE行业/GN两类事实在独立PG事务中未按快照、profile与分母闭合。",
                        status=409,
                    )
                readback_state_counts = {
                    state: 0 for state in ("TRUE", "FALSE", "UNKNOWN")
                }
                for group in readback["by_kind"].values():
                    for fact in group.get("facts", {}).values():
                        state = fact.get("state")
                        if state not in readback_state_counts:
                            raise DataJobError(
                                "SECTOR_PULSE_READBACK_STATE_INVALID",
                                "独立读回存在无效PULSE三态。",
                                status=409,
                            )
                        readback_state_counts[state] += 1
                if readback_state_counts != report.get("pulse_state_counts"):
                    raise DataJobError(
                        "SECTOR_PULSE_READBACK_VALUE_MISMATCH",
                        "PULSE独立读回三态数量与本次算法输出不一致。",
                        status=409,
                    )
                expected_rows = sum(
                    int(expected_by_kind[kind]) for kind in ("INDUSTRY", "CONCEPT")
                )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=day_units[0]["business_table"],
                    target_session=day,
                    source_capture_id=day_cap,
                    sector_snapshot_ids=day_snapshots,
                    research_cutoff=cutoff,
                )
                if actual_rows != expected_rows:
                    raise DataJobError(
                        "SECTOR_PULSE_TYPED_ROW_COUNT_MISMATCH",
                        "PULSE表独立PG行数与行业/GN完整板块分母不一致。",
                        status=409,
                    )
                persistence = report.get("persistence", {})
                inserted_rows = inserted_count(
                    persistence.get("rows_inserted", {}).get(
                        "source_sector_cross_period_pulse_facts", 0
                    )
                    if isinstance(persistence.get("rows_inserted"), Mapping)
                    else persistence.get("rows_inserted", 0)
                )
                for unit in day_units:
                    progress_callback(
                        job_id=job_id,
                        stage_code="SECTOR_PULSE",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=persistence.get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=profile_revision,
                        producer_version="SOURCE_CROSS_PERIOD_PULSE_R1",
                        sector_snapshot_ids=day_snapshots,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 该派生域保留精确失败原因。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_PULSE",
                    error=error,
                    message_prefix="行业/GN PULSE QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"行业/GN PULSE({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "SECTOR_TRANSITION" in research_modules:
        from stock_a.application.source_sector_pulse import (
            run_source_sector_pulse_transition_day,
        )
        from stock_a.storage.postgres.sector_pulse_facts import (
            read_stored_sector_pulse_snapshots_by_session,
        )

        for target_text, previous_text in sorted(
            plan.get("sector_transition_pairs", {}).items()
        ):
            if previous_text is None:
                continue
            target_day = date.fromisoformat(target_text)
            previous_day = date.fromisoformat(previous_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SECTOR_TRANSITION"
                and unit.get("target_session") == target_day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            try:
                prev_cap = _day_qfq_capture(previous_text)
                target_cap = _day_qfq_capture(target_text)
                stored_prev = read_stored_sector_pulse_snapshots_by_session(
                    config, sessions=(previous_day,)
                ).get(previous_day)
                target_snapshots, prev_snapshots = (
                    _resolve_sector_transition_snapshots_for_execution(
                        plan,
                        target_text=target_text,
                        previous_text=previous_text,
                        stored_prev_snapshots=stored_prev,
                        fallback_snapshot_ids=snapshot_ids,
                        fallback_resolver=paired_sector_snapshots,
                    )
                )
            except Exception as error:  # noqa: BLE001 - 受保护历史日缺证等异常仅影响该日 SECTOR_TRANSITION 未闭合单元。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_TRANSITION",
                    error=error,
                    message_prefix="行业/GN相邻变化QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"行业/GN相邻变化({target_text})未闭合：{str(error)[:300]}",
                    )
                )
                continue
            if prev_snapshots != target_snapshots:
                for unit in day_units:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="SECTOR_TRANSITION",
                        target_session=target_day,
                        business_table=str(unit["business_table"]),
                        status="NOT_COMPUTED",
                        error_code="SECTOR_TRANSITION_SNAPSHOT_INCOMPARABLE",
                        error_message="相邻两日行业/GN成员快照不同，依合同不可比较；相邻变化保留未计算。",
                        source_capture_id=target_cap,
                        producer_version="SOURCE_CROSS_PERIOD_PULSE_TRANSITION_R1",
                        industry_snapshot_id=target_snapshots.get("INDUSTRY"),
                        concept_snapshot_id=target_snapshots.get("CONCEPT"),
                    )
                    resolved_unit_keys.add(unit_key(unit))
                continue
            try:
                from stock_a.application.pg_research import (
                    read_source_version_context,
                )
                from stock_a.storage.postgres.sector_pulse_facts import (
                    read_source_sector_pulse_day,
                )
                from stock_a.storage.postgres.sector_pulse_transitions import (
                    read_source_sector_pulse_transitions,
                )

                previous_source = read_source_version_context(
                    config,
                    target_session=previous_day,
                    research_cutoff=cutoff,
                    source_capture_id=prev_cap,
                    price_coordinate="FORWARD_ADJUSTED",
                )
                target_source = read_source_version_context(
                    config,
                    target_session=target_day,
                    research_cutoff=cutoff,
                    source_capture_id=target_cap,
                    price_coordinate="FORWARD_ADJUSTED",
                )
                previous_pulse = read_source_sector_pulse_day(
                    config,
                    target_session=previous_day,
                    source_capture_id=prev_cap,
                    source_pool_count=int(
                        previous_source.get("coordinate_row_count")
                        or previous_source["capture_expected_row_count"]
                    ),
                    snapshot_ids=prev_snapshots,
                )
                target_pulse = read_source_sector_pulse_day(
                    config,
                    target_session=target_day,
                    source_capture_id=target_cap,
                    source_pool_count=int(
                        target_source.get("coordinate_row_count")
                        or target_source["capture_expected_row_count"]
                    ),
                    snapshot_ids=target_snapshots,
                )
                previous_result = {
                    **previous_pulse,
                    "target_session": previous_day.isoformat(),
                    "profile_revision": None,
                    "source_version": previous_source,
                }
                target_result = {
                    **target_pulse,
                    "target_session": target_day.isoformat(),
                    "profile_revision": None,
                    "source_version": target_source,
                }
                _calendar_id, prior_calendar_revision, _ = _load_official_sessions(
                    target_day
                )
                stored_transition = read_source_sector_pulse_transitions(
                    config,
                    previous_result=previous_result,
                    target_result=target_result,
                    calendar_identity={
                        "calendar_id": plan["calendar_id"],
                        "calendar_revision": prior_calendar_revision,
                    },
                )
                transition_rows = {
                    kind: int(
                        stored_transition.get("by_kind", {})
                        .get(kind, {})
                        .get("read_board_count", 0)
                    )
                    for kind in ("INDUSTRY", "CONCEPT")
                }
                expected_rows = sum(transition_rows.values())
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=day_units[0]["business_table"],
                    target_session=target_day,
                    source_capture_id=target_cap,
                    calendar_revision=prior_calendar_revision,
                    sector_snapshot_ids=target_snapshots,
                    followup_target_sessions=(previous_day,),
                    research_cutoff=cutoff,
                )
                if (
                    stored_transition.get("status") == "AVAILABLE"
                    and all(value > 0 for value in transition_rows.values())
                    and actual_rows == expected_rows
                ):
                    for unit in day_units:
                        progress_callback(
                            job_id=job_id,
                            stage_code="SECTOR_TRANSITION",
                            target_session=target_day,
                            business_table=unit["business_table"],
                            source_capture_id=target_cap,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=expected_rows,
                            inserted_rows=0,
                            quality_status=(
                                "COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK"
                            ),
                            no_change=True,
                            profile_revision=None,
                            producer_version=(
                                "SOURCE_CROSS_PERIOD_PULSE_TRANSITION_R1"
                            ),
                            calendar_revision=prior_calendar_revision,
                            sector_snapshot_ids=target_snapshots,
                            followup_target_sessions=(previous_day,),
                        )
                        resolved_unit_keys.add(unit_key(unit))
                    continue
            except Exception:  # noqa: BLE001 - 旧行读回不完整时走正式转折生产器。
                pass
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = run_source_sector_pulse_transition_day(
                    config,
                    previous_session=previous_day,
                    target_session=target_day,
                    research_cutoff=cutoff,
                    source_capture_id=target_cap,
                    industry_snapshot_id=target_snapshots["INDUSTRY"],
                    concept_snapshot_id=target_snapshots["CONCEPT"],
                    previous_source_capture_id=prev_cap,
                    previous_industry_snapshot_id=prev_snapshots["INDUSTRY"],
                    previous_concept_snapshot_id=prev_snapshots["CONCEPT"],
                )
                expected_by_kind = report.get("transition_rows_expected", {})
                expected_rows = sum(
                    int(expected_by_kind.get(kind, 0))
                    for kind in ("INDUSTRY", "CONCEPT")
                )
                readback = report.get("readback", {})
                if (
                    report.get("source_capture_id") != target_cap
                    or report.get("price_coordinate") != "FORWARD_ADJUSTED"
                    or report.get("time_role") != "NON_PIT_RETROSPECTIVE"
                    or report.get("readback_status") != "AVAILABLE"
                    or readback.get("status") != "AVAILABLE"
                    or expected_rows <= 0
                ):
                    raise DataJobError(
                        "SECTOR_TRANSITION_CAPTURE_READBACK_INVALID",
                        "相邻PULSE变化缺少QFQ独立读回。",
                        status=409,
                    )
                calendar_revision = report.get("calendar_identity", {}).get(
                    "calendar_revision"
                )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=day_units[0]["business_table"],
                    target_session=target_day,
                    source_capture_id=target_cap,
                    calendar_revision=calendar_revision,
                    sector_snapshot_ids=target_snapshots,
                    followup_target_sessions=(previous_day,),
                    research_cutoff=cutoff,
                )
                if actual_rows != expected_rows:
                    raise DataJobError(
                        "SECTOR_TRANSITION_TYPED_ROW_COUNT_MISMATCH",
                        "相邻变化typed表独立PG行数与两个板块快照分母不一致。",
                        status=409,
                    )
                persistence = report.get("persistence", {})
                for unit in day_units:
                    progress_callback(
                        job_id=job_id,
                        stage_code="SECTOR_TRANSITION",
                        target_session=target_day,
                        business_table=unit["business_table"],
                        source_capture_id=target_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_count(
                            persistence.get("rows_inserted", 0)
                        ),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=persistence.get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=None,
                        producer_version="SOURCE_CROSS_PERIOD_PULSE_TRANSITION_R1",
                        calendar_revision=calendar_revision,
                        sector_snapshot_ids=target_snapshots,
                        followup_target_sessions=(previous_day,),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 相邻变化保留独立状态。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_TRANSITION",
                    error=error,
                    message_prefix="行业/GN相邻变化QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"行业/GN相邻变化({target_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "SECTOR_FOLLOWUP" in research_modules:
        from stock_a.application.source_sector_pulse_followup import (
            run_source_sector_pulse_followup_day,
        )

        due_by_session = plan.get("sector_followup_due_targets", {})
        for day_text in plan.get("sector_followup_sessions", ()):
            due_targets = due_by_session.get(day_text, {})
            if not due_targets:
                continue
            day = date.fromisoformat(day_text)
            t0_cap = _day_qfq_capture(day_text)
            cap_by_day_fu = plan.get("endpoint_capture_ids_by_session")
            due_target_capture_ids = {
                int(horizon): int(cap_by_day_fu[endpoint])
                for horizon, endpoint in due_targets.items()
                if isinstance(cap_by_day_fu, Mapping) and endpoint in cap_by_day_fu
            }
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "SECTOR_FOLLOWUP"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                report = run_source_sector_pulse_followup_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=t0_cap,
                    target_capture_ids=due_target_capture_ids or None,
                )
                persistence = report.get("persistence", {})
                input_scope = report.get("input", {})
                calendar_revision = input_scope.get("calendar_revision")
                profile_revision = input_scope.get("profile_revision")
                readback_status = report.get("readback_status")
                expected_by_table = {
                    "source_sector_pulse_followup_facts": persistence.get(
                        "rows_expected"
                    ),
                    "source_sector_pulse_cohort_group_facts": persistence.get(
                        "cohort_group_rows_expected"
                    ),
                    "source_sector_pulse_cohort_reason_facts": persistence.get(
                        "cohort_reason_rows_expected"
                    ),
                }
                due_sessions = tuple(
                    date.fromisoformat(value)
                    for _horizon, value in sorted(
                        (
                            (int(horizon), endpoint)
                            for horizon, endpoint in due_targets.items()
                        )
                    )
                )
                followup_checks = {
                    "producer_persisted": report.get("status") == "PERSISTED",
                    "source_capture": report.get("source_capture_id") == t0_cap,
                    "qfq_coordinate": report.get("price_coordinate")
                    == "FORWARD_ADJUSTED",
                    "non_pit_time_role": report.get("time_role")
                    == "NON_PIT_RETROSPECTIVE",
                    "independent_readback": report.get(
                        "independent_transaction_readback"
                    )
                    == "PASS",
                    "readback_status": readback_status in {"AVAILABLE", "NOT_DUE"},
                    "calendar_revision": bool(calendar_revision),
                    "due_horizons": bool(due_sessions),
                    "horizons_complete": not report.get("incomplete_horizons"),
                    "snapshot_ids": isinstance(
                        input_scope.get("snapshot_ids"), Mapping
                    ),
                }
                if not all(followup_checks.values()):
                    failed_checks = [
                        check for check, passed in followup_checks.items() if not passed
                    ]
                    raise DataJobError(
                        "SECTOR_FOLLOWUP_CAPTURE_READBACK_INVALID",
                        "PULSE后继独立闭合核验失败："
                        + "、".join(failed_checks)
                        + f"；producer={report.get('status')!r}，"
                        + f"capture={report.get('source_capture_id')!r}/{t0_cap!r}，"
                        + f"readback={report.get('independent_transaction_readback')!r}/"
                        + f"{readback_status!r}，"
                        + f"incomplete_horizons={len(report.get('incomplete_horizons') or ())}。",
                        status=409,
                    )
                for unit in day_units:
                    table_name = unit["business_table"].rsplit(".", 1)[-1]
                    expected_rows = expected_by_table.get(table_name)
                    if type(expected_rows) is not int:
                        raise DataJobError(
                            "SECTOR_FOLLOWUP_TYPED_COUNT_MISSING",
                            f"后继生产回执缺少{table_name}的typed预期行数。",
                            status=409,
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=t0_cap,
                        calendar_revision=calendar_revision,
                        sector_snapshot_ids=input_scope["snapshot_ids"],
                        followup_target_sessions=due_sessions,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "SECTOR_FOLLOWUP_TYPED_ROW_COUNT_MISMATCH",
                            f"{table_name}独立PG行数与到期QFQ后继typed预期不一致。",
                            status=409,
                        )
                    inserted_field = {
                        "source_sector_pulse_followup_facts": "rows_inserted",
                        "source_sector_pulse_cohort_group_facts": "cohort_group_rows_inserted",
                        "source_sector_pulse_cohort_reason_facts": "cohort_reason_rows_inserted",
                    }[table_name]
                    progress_callback(
                        job_id=job_id,
                        stage_code="SECTOR_FOLLOWUP",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=t0_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_count(
                            persistence.get(inserted_field, 0)
                        ),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=persistence.get("status")
                        == "IDEMPOTENT_ALREADY_PRESENT",
                        profile_revision=profile_revision,
                        producer_version="SOURCE_SECTOR_PULSE_FOLLOWUP_CLOSE_R1",
                        calendar_revision=calendar_revision,
                        sector_snapshot_ids=input_scope["snapshot_ids"],
                        followup_target_sessions=due_sessions,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - 每张后继事实表各自标记未闭合。
                mark_units_incomplete(
                    day_units,
                    stage_code="SECTOR_FOLLOWUP",
                    error=error,
                    message_prefix="PULSE后继QFQ生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"PULSE后继({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    r03_selected = research_modules & {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }
    if r03_selected:
        from stock_a.application.r03_formal_sector import (
            R03_CONTRACT_VERSION,
            run_r03_formal_sector_for_session,
        )

        all_r03_days = sorted(
            {
                day_text
                for mod in r03_selected
                for day_text in plan.get("module_output_sessions", {}).get(mod, ())
            }
        )
        for day_text in all_r03_days:
            day = date.fromisoformat(day_text)
            day_modules = {
                mod
                for mod in r03_selected
                if day_text in plan.get("module_output_sessions", {}).get(mod, ())
            }
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") in day_modules
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            cap_t = source_capture_id
            cap_t1: int | None = None
            cap_t3: int | None = None
            profile_revision = None
            prof_rev_t1: str | None = None
            prof_rev_t3: str | None = None
            u_ver_t: str | None = None
            u_ver_t1: str | None = None
            u_ver_t3: str | None = None
            resolved_snapshots: dict[str, int] | None = None
            try:
                cap_by_day = plan.get("endpoint_capture_ids_by_session")
                cap_t = (
                    int(cap_by_day[day_text])
                    if isinstance(cap_by_day, Mapping) and day_text in cap_by_day
                    else source_capture_id
                )
                _cal_id_r03, _cal_rev_r03, _off_r03_all = _load_official_sessions(
                    cutoff
                )
                official_r03_days = [s for s in _off_r03_all if s <= cutoff]
                idx_day = (
                    official_r03_days.index(day) if day in official_r03_days else -1
                )
                t1_day = official_r03_days[idx_day - 1] if idx_day >= 1 else None
                t3_day = official_r03_days[idx_day - 3] if idx_day >= 3 else None
                resolved_snapshots, snaps_for_endpoints = (
                    _resolve_r03_session_snapshots_for_execution(
                        plan,
                        day_text=day_text,
                        t1_day=t1_day,
                        t3_day=t3_day,
                        fallback_snapshot_ids=snapshot_ids,
                        fallback_resolver=paired_sector_snapshots,
                    )
                )
                profile_revision = profile_revision_for_session(day, capture_id=cap_t)
                cap_t1 = (
                    int(cap_by_day[t1_day.isoformat()])
                    if isinstance(cap_by_day, Mapping)
                    and t1_day is not None
                    and t1_day.isoformat() in cap_by_day
                    else (
                        None
                        if (
                            t1_day is not None
                            and isinstance(cap_by_day, Mapping)
                            and cap_by_day
                        )
                        else cap_t
                    )
                )
                cap_t3 = (
                    int(cap_by_day[t3_day.isoformat()])
                    if isinstance(cap_by_day, Mapping)
                    and t3_day is not None
                    and t3_day.isoformat() in cap_by_day
                    else (
                        None
                        if (
                            t3_day is not None
                            and isinstance(cap_by_day, Mapping)
                            and cap_by_day
                        )
                        else cap_t
                    )
                )

                def _safe_endpoint_profile_rev(
                    ep_day: date | None, *, ep_cap: int | None
                ) -> str | None:
                    if ep_day is None or ep_cap is None:
                        return None
                    try:
                        return profile_revision_for_session(ep_day, capture_id=ep_cap)
                    except Exception as err:  # noqa: BLE001
                        err_code = str(getattr(err, "code", ""))
                        if err_code in {
                            "SECTOR_PROFILE_SOURCE_NOT_CLOSED",
                            "SECTOR_SEED_SCOPE_MISSING",
                            "STATIC_SEED_NOT_COMPUTED",
                            "STATIC_SEED_SCOPE_INCOMPLETE",
                        }:
                            return None
                        if err_code == "SECTOR_PROFILE_REVISION_AMBIGUOUS":
                            # 区分确实缺 Profile（0条）与多条完整 Profile 真歧义
                            from stock_a.application.pg_price_profiles import (
                                source_symbol_price_profile_snapshots,
                            )

                            cat = source_symbol_price_profile_snapshots(
                                config, max_target_session=ep_day
                            )
                            cands = {
                                (
                                    it.get("history_session_count"),
                                    it.get("history_calendar_id"),
                                    it.get("history_calendar_revision"),
                                    it.get("price_coordinate"),
                                )
                                for it in cat.get("snapshots", ())
                                if it.get("target_session") == ep_day.isoformat()
                                and it.get("price_coordinate") == "FORWARD_ADJUSTED"
                                and it.get("complete") is True
                            }
                            if not cands:
                                return None
                        raise

                prof_rev_t1 = _safe_endpoint_profile_rev(t1_day, ep_cap=cap_t1)
                prof_rev_t3 = _safe_endpoint_profile_rev(t3_day, ep_cap=cap_t3)
                bound_r03_units = []
                for unit in day_units:
                    bu = dict(unit)
                    bu.update(
                        {
                            "source_capture_id": cap_t,
                            "profile_revision": profile_revision,
                            "producer_version": R03_CONTRACT_VERSION,
                            "calendar_revision": plan.get("calendar_revision"),
                            "industry_snapshot_id": (
                                resolved_snapshots.get("INDUSTRY")
                                if isinstance(resolved_snapshots, Mapping)
                                else None
                            ),
                            "concept_snapshot_id": (
                                resolved_snapshots.get("CONCEPT")
                                if isinstance(resolved_snapshots, Mapping)
                                else None
                            ),
                            "overwrite_nulls": True,
                        }
                    )
                    bound_r03_units.append(bu)
                begin_callback(job_id=job_id, units=bound_r03_units)
                r03_res = run_r03_formal_sector_for_session(
                    config,
                    target_session=day,
                    t1_session=t1_day,
                    t3_session=t3_day,
                    source_capture_id=cap_t,
                    source_capture_id_t1=cap_t1,
                    source_capture_id_t3=cap_t3,
                    strict_endpoints=True,
                    snapshot_ids=resolved_snapshots,
                    snapshot_ids_by_session=snaps_for_endpoints,
                    modules=day_modules,
                    allow_revision=True,
                )
                expected_map = r03_res.get("expected_rows")
                if not isinstance(expected_map, Mapping):
                    raise DataJobError(
                        "R03_STAGE_EXPECTED_ROWS_MISSING",
                        f"R03生产({day_text})未返回独立expected_rows声明。",
                    )
                for unit in day_units:
                    mod = unit["stage_code"]
                    if mod not in expected_map:
                        raise DataJobError(
                            "R03_STAGE_EXPECTED_ROWS_MISSING",
                            f"{mod}({day_text})缺少独立expected_rows声明。",
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=cap_t,
                        sector_snapshot_ids=resolved_snapshots,
                    )
                    if mod == "R03_SECTOR_NATIVE":
                        ins = (
                            int(r03_res["native_pg"]["inserted"])
                            + int(r03_res["native_pg"]["updated"])
                            + int(r03_res["native_pg"].get("deleted", 0))
                        )
                        no_chg = ins == 0 and int(r03_res["native_pg"]["skipped"]) > 0
                    elif mod == "R03_SECTOR_ROTATION":
                        ins = int(
                            r03_res["rotation_pg"].get("board_days_inserted", 0)
                        ) + int(r03_res["rotation_pg"].get("board_days_updated", 0))
                        no_chg = (
                            ins == 0
                            and int(r03_res["rotation_pg"].get("board_days_skipped", 0))
                            > 0
                        )
                    elif mod == "R03_SECTOR_OVERLAP":
                        ins = int(r03_res["overlap_pg"]["clusters_inserted"]) + int(
                            r03_res["overlap_pg"]["clusters_updated"]
                        )
                        no_chg = (
                            ins == 0
                            and int(r03_res["overlap_pg"]["clusters_skipped"]) > 0
                        )
                    else:
                        ins = int(r03_res["loo_written"])
                        no_chg = ins == 0
                    expected_rows = int(expected_map[mod])
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "R03_STAGE_ROW_COUNT_MISMATCH",
                            f"{mod}({day_text})预期行数{expected_rows}，实际读回{actual_rows}。",
                        )
                    expected_keys_map = r03_res.get("expected_keys") or {}
                    expected_sub_keys_map = r03_res.get("expected_sub_keys") or {}
                    if mod in expected_keys_map:
                        from stock_a.storage.postgres.r03_formal_sector import (
                            verify_r03_partition_keys,
                        )

                        key_check = verify_r03_partition_keys(
                            config,
                            module_code=mod,
                            trade_date=day,
                            expected_keys=set(expected_keys_map[mod]),
                            expected_sub_keys=expected_sub_keys_map.get(mod),
                        )
                        if not key_check.get("matched"):
                            raise DataJobError(
                                "R03_STAGE_KEY_SET_MISMATCH",
                                f"{mod}({day_text})业务键集合与预期不匹配：missing={key_check.get('missing')}, extra={key_check.get('extra')}, sub_missing={key_check.get('sub_missing')}, sub_extra={key_check.get('sub_extra')}。",
                            )
                    progress_callback(
                        job_id=job_id,
                        stage_code=mod,
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=cap_t,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_count(ins),
                        quality_status="COMPLETE_R03_FORMAL_SECTOR",
                        no_change=no_chg,
                        profile_revision=profile_revision,
                        producer_version=R03_CONTRACT_VERSION,
                        calendar_revision=plan.get("calendar_revision"),
                        sector_snapshot_ids=resolved_snapshots,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                for failed_unit in day_units:
                    mark_units_incomplete(
                        [failed_unit],
                        stage_code=str(failed_unit["stage_code"]),
                        error=error,
                        message_prefix="R03正式板块生产或独立读回未闭合",
                        unit_source_capture_id=cap_t,
                        profile_revision=profile_revision,
                        producer_version=R03_CONTRACT_VERSION,
                        industry_snapshot_id=(
                            resolved_snapshots.get("INDUSTRY")
                            if isinstance(resolved_snapshots, Mapping)
                            else None
                        ),
                        concept_snapshot_id=(
                            resolved_snapshots.get("CONCEPT")
                            if isinstance(resolved_snapshots, Mapping)
                            else None
                        ),
                    )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"R03正式板块({day_text})未闭合：{str(error)[:300]}",
                    )
                )
            finally:
                r03_res = None
                gc.collect()

    if "FOCUS_FORMAL" in research_modules:
        from stock_a.application.source_frozen_rules import (
            SourceFrozenRulesError,
            persist_source_computable_rules_from_saved,
        )

        unavailable_rule_codes = {
            "SOURCE_RULE_D0_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_SOURCE_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_SEED_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_D1_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_CALENDAR_REVISION_MISMATCH",
            "SOURCE_RULE_D1_WINDOW_INVALID",
            "SOURCE_RULE_RPS_SCOPE_NOT_CLOSED",
            "SOURCE_RULE_DIAGNOSTIC_SCOPE_NOT_CLOSED",
        }
        for day_text in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ()):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "FOCUS_RESEARCH_CONTEXT"
                    and item.get("target_session") == day
                    and item.get("business_table") == "stock.source_rule_evaluations"
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            begin_callback(job_id=job_id, units=[unit])
            day_cap: int | None = None
            try:
                day_cap = _day_qfq_capture(day_text)
                try:
                    context_snapshot_ids = _day_sector_snapshots(day_text)
                except DataJobError as snap_error:
                    if snap_error.code == "SECTOR_SNAPSHOT_PAIR_UNAVAILABLE":
                        context_snapshot_ids = None
                    else:
                        raise
                profile_revision = profile_revision_for_session(day, capture_id=day_cap)
                _, history_count = _resolve_unique_complete_profile_snapshot(
                    day,
                    fallback_window=int(
                        profile_windows.get(
                            day_text, plan.get("profile_history_session_count") or 1
                        )
                    ),
                    error_code="SECTOR_PROFILE_REVISION_AMBIGUOUS",
                    error_message=f"{day_text}(capture={day_cap})没有唯一完整的Core/Profile与窗口。",
                )
                report = persist_source_computable_rules_from_saved(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    profile_revision=profile_revision,
                    history_session_count=history_count,
                    snapshot_ids=context_snapshot_ids,
                )
                producer_version = report.get("persistence", {}).get("rule_version")
                if report.get("status") not in {"PERSISTED", "IDEMPOTENT"}:
                    raise DataJobError(
                        "SOURCE_RULE_PRODUCER_NOT_PERSISTED",
                        "冻结规则唯一生产者没有确认PG提交。",
                        status=409,
                    )
                expected_rows = int(report["persistence"]["expected_rows"])
                d1_history_count = int(report["d1_history_session_count"])
                calendar_revision = report["calendar_revision"]
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=unit["business_table"],
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    profile_history_session_count=history_count,
                    d1_history_session_count=d1_history_count,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                )
                if (
                    type(producer_version) is not str
                    or actual_rows != expected_rows
                    or report.get("source_symbol_count") <= 0
                    or expected_rows != sum(report["rule_scope_counts"].values())
                ):
                    raise DataJobError(
                        "SOURCE_RULE_TYPED_READBACK_MISMATCH",
                        "冻结规则事实独立PG读回未闭合到精确规则子集分母。",
                        status=409,
                    )
                progress_callback(
                    job_id=job_id,
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    target_session=day,
                    business_table=unit["business_table"],
                    source_capture_id=day_cap,
                    profile_history_session_count=history_count,
                    d1_history_session_count=d1_history_count,
                    expected_rows=expected_rows,
                    inserted_rows=int(
                        report["persistence"].get("inserted_rows", 0) or 0
                    ),
                    quality_status=(
                        f"PARTIAL_RULE_SET_{len(report['supported_rule_ids'])}_OF_9"
                    ),
                    no_change=int(report["persistence"].get("inserted_rows", 0) or 0)
                    == 0,
                    profile_revision=profile_revision,
                    producer_version=producer_version,
                    calendar_revision=calendar_revision,
                    sector_snapshot_ids=context_snapshot_ids,
                    rule_ids=report["supported_rule_ids"],
                )
                resolved_unit_keys.add(unit_key(unit))
            except SourceFrozenRulesError as error:
                if error.code in unavailable_rule_codes:
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="FOCUS_RESEARCH_CONTEXT",
                        target_session=day,
                        business_table=unit["business_table"],
                        status="NOT_COMPUTED",
                        error_code=error.code,
                        error_message=str(error)[:500],
                        source_capture_id=day_cap,
                    )
                    resolved_unit_keys.add(unit_key(unit))
                    continue
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    error=error,
                    message_prefix="冻结规则计算或PG写入未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        error.code,
                        f"冻结规则({day_text})未闭合：{str(error)[:300]}",
                    )
                )
            except Exception as error:  # noqa: BLE001 - 冻结规则与其余Focus事实分开报告。
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    error=error,
                    message_prefix="冻结规则计算或PG独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"冻结规则({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FOCUS_FORMAL" in research_modules:
        from stock_a.application.source_t0_early_observation import (
            HYPOTHESIS_VERSION,
            SourceT0EarlyObservationError,
            persist_source_t0_early_observations_from_saved,
        )

        for day_text in plan.get("module_output_sessions", {}).get("FOCUS_FORMAL", ()):
            day = date.fromisoformat(day_text)
            unit = next(
                (
                    item
                    for item in plan.get("stage_units", ())
                    if item.get("stage_code") == "FOCUS_RESEARCH_CONTEXT"
                    and item.get("target_session") == day
                    and item.get("business_table")
                    == "stock.source_t0_early_observation_facts"
                    and item.get("status") == "NOT_STARTED"
                ),
                None,
            )
            if unit is None:
                continue
            begin_callback(job_id=job_id, units=[unit])
            try:
                day_cap = _day_qfq_capture(day_text)
                day_snapshots = _day_sector_snapshots(day_text)
                profile_revision = profile_revision_for_session(day, capture_id=day_cap)
                report = persist_source_t0_early_observations_from_saved(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    snapshot_ids=day_snapshots,
                    allow_restatement=(
                        bool(plan.get("allow_revision", False))
                        or plan.get("operation") == "RECOMPUTE"
                        or plan.get("job_type") == "RECOMPUTE"
                    ),
                )
                seed_scope = report.get("seed_scope", {})
                expected_rows = report.get("context_rows_expected")
                zero_verified = bool(report.get("zero_enrollment_verified"))
                if (
                    report.get("status") not in {"PERSISTED", "IDEMPOTENT"}
                    or report.get("target_session") != day_text
                    or report.get("source_capture_id") != day_cap
                    or seed_scope.get("price_coordinate") != "FORWARD_ADJUSTED"
                    or seed_scope.get("research_mode") != "NON_PIT_RETROSPECTIVE"
                    or type(expected_rows) is not int
                    or expected_rows < 0
                    or (expected_rows == 0 and not zero_verified)
                ):
                    raise DataJobError(
                        "T0_EARLY_PRODUCER_SCOPE_INVALID",
                        "T0板内观察没有闭合到精确捕获、QFQ Seed修订和已存登记。",
                        status=409,
                    )
                actual_rows = data_job_pg.read_business_table_count(
                    config,
                    business_table=unit["business_table"],
                    target_session=day,
                    source_capture_id=day_cap,
                    profile_history_session_count=int(
                        seed_scope["history_session_count"]
                    ),
                    producer_version=HYPOTHESIS_VERSION,
                    sector_snapshot_ids=day_snapshots,
                    research_cutoff=cutoff,
                )
                if actual_rows != expected_rows:
                    raise DataJobError(
                        "T0_EARLY_TYPED_READBACK_MISMATCH",
                        "T0板内观察独立PG行数与本次保存的精确快照上下文不一致。",
                        status=409,
                    )
                progress_callback(
                    job_id=job_id,
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    target_session=day,
                    business_table=unit["business_table"],
                    source_capture_id=day_cap,
                    profile_history_session_count=int(
                        seed_scope["history_session_count"]
                    ),
                    d1_history_session_count=None,
                    expected_rows=expected_rows,
                    inserted_rows=int(
                        report.get("persistence", {}).get("rows_inserted", 0) or 0
                    ),
                    quality_status=(
                        "COMPLETE_QFQ_NON_PIT_T0_CONTEXT_ZERO_ENROLLMENTS"
                        if expected_rows == 0 and zero_verified
                        else "COMPLETE_QFQ_NON_PIT_T0_CONTEXT_READBACK"
                    ),
                    no_change=(
                        int(report.get("persistence", {}).get("rows_inserted", 0) or 0)
                        == 0
                    ),
                    profile_revision=profile_revision,
                    producer_version=HYPOTHESIS_VERSION,
                    calendar_revision=seed_scope["calendar_revision"],
                    sector_snapshot_ids=day_snapshots,
                )
                resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001 - Focus中T0研究维度独立保留状态。
                if getattr(error, "code", None) == "T0_EARLY_NO_STORED_ENROLLMENTS":
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code="FOCUS_RESEARCH_CONTEXT",
                        target_session=day,
                        business_table=unit["business_table"],
                        status="NOT_COMPUTED",
                        error_code=str(
                            getattr(error, "code", "T0_EARLY_NO_STORED_ENROLLMENTS")
                        ),
                        error_message=(
                            "目标日没有已存T0登记；保留NOT_COMPUTED，不生成空范围观察。"
                        ),
                        source_capture_id=source_capture_id,
                    )
                    resolved_unit_keys.add(unit_key(unit))
                    continue
                mark_units_incomplete(
                    [unit],
                    stage_code="FOCUS_RESEARCH_CONTEXT",
                    error=error,
                    message_prefix="T0早期观察PG生产或异连接读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"T0早期观察({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "D2_LIFECYCLE" in research_modules:
        from stock_a.application.r04_formal_coordinator import (
            run_r04_d2_and_downstream_day,
        )

        d2_prior_failed_day: str | None = None
        for day_text in sorted(
            plan.get("module_output_sessions", {}).get("D2_LIFECYCLE", ())
        ):
            day = date.fromisoformat(day_text)
            day_units = [
                item
                for item in plan.get("stage_units", ())
                if item.get("stage_code") == "D2_LIFECYCLE"
                and item.get("target_session") == day
                and item.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            if d2_prior_failed_day is not None:
                prior_err = RuntimeError(
                    f"前序交易日({d2_prior_failed_day})D2生命周期未完成，阻断后续交易日({day_text})"
                )
                mark_units_incomplete(
                    day_units,
                    stage_code="D2_LIFECYCLE",
                    error=prior_err,
                    message_prefix="D2生命周期与风险排序未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        "D2_PRIOR_SESSION_FAILED",
                        f"D2生命周期与风险排序({day_text})因前序交易日({d2_prior_failed_day})未闭合而阻断",
                    )
                )
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                day_source_capture_id = _day_qfq_capture(day_text)
                d2_report = run_r04_d2_and_downstream_day(
                    config,
                    target_session=day,
                    source_capture_id=day_source_capture_id,
                    research_cutoff=cutoff,
                )
                expected_map = d2_report.get("expected_counts_by_table") or {}
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        research_cutoff=cutoff,
                    )
                    expected_rows = int(
                        expected_map.get(unit["business_table"], actual_rows)
                    )
                    progress_callback(
                        job_id=job_id,
                        stage_code="D2_LIFECYCLE",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=actual_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CAPTURE_READBACK",
                        no_change=False,
                        profile_revision=None,
                        producer_version=None,
                        calendar_revision=str(
                            d2_report.get("calendar_id") or "CN_A_SHARE_OFFICIAL"
                        ),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                d2_prior_failed_day = day_text
                mark_units_incomplete(
                    day_units,
                    stage_code="D2_LIFECYCLE",
                    error=error,
                    message_prefix="D2生命周期与风险排序未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"D2生命周期与风险排序({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORWARD_PATH" in research_modules:
        from stock_a.application.batch_prefetch import prefetch_forward_path_histories
        from stock_a.application.source_research_day import (
            persist_source_forward_horizons_from_saved,
        )
        from stock_a.storage.postgres.research_facts import PATH_VERSION

        calendar_data, _, cal_revision, cal_sessions = _load_calendar(cutoff)
        cal_id = str(calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
        _fp_pending_days = [
            dt
            for dt in plan.get("module_output_sessions", {}).get("FORWARD_PATH", ())
            if any(
                unit.get("stage_code") == "FORWARD_PATH"
                and unit.get("target_session") == date.fromisoformat(dt)
                and unit.get("status") == "NOT_STARTED"
                for unit in plan.get("stage_units", ())
            )
        ]
        _fp_prefetch = prefetch_forward_path_histories(
            config,
            pending_days=_fp_pending_days,
            cutoff=cutoff,
            cal_sessions=cal_sessions,
            resolve_day_universe_capture_id=_day_universe_capture_id,
        )
        _fp_prefetched_rows = _fp_prefetch["rows_by_symbol"] if _fp_prefetch else None
        _fp_prefetched_sessions = _fp_prefetch["sessions"] if _fp_prefetch else None
        for day_text in plan.get("module_output_sessions", {}).get("FORWARD_PATH", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORWARD_PATH"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                idx = cal_sessions.index(day)
                due_horizons = [
                    h
                    for h in (1, 3, 5, 10, 20)
                    if idx + h < len(cal_sessions) and cal_sessions[idx + h] <= cutoff
                ]
                day_cap = _day_qfq_capture(day_text)
                batch_res = persist_source_forward_horizons_from_saved(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    horizons=due_horizons,
                    prefetched_histories=_fp_prefetched_rows,
                    prefetched_history_sessions=_fp_prefetched_sessions,
                )
                total_inserted = int(batch_res.get("inserted_paths", 0) or 0)
                expected_fp_rows = int(batch_res.get("expected_paths", 0) or 0)
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    if expected_fp_rows <= 0 or actual_rows < expected_fp_rows:
                        raise DataJobError(
                            "FORWARD_PATH_READBACK_INCOMPLETE",
                            f"Forward路径({day_text})独立读回不完整（实际{actual_rows} < 预期{expected_fp_rows}）。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORWARD_PATH",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_fp_rows,
                        inserted_rows=total_inserted,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=total_inserted == 0,
                        producer_version=PATH_VERSION,
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORWARD_PATH",
                    error=error,
                    message_prefix="Forward路径生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"Forward路径({day_text})未闭合：{str(error)[:300]}",
                    )
                )
        if _fp_prefetched_rows is not None:
            _fp_prefetched_rows.clear()
        _fp_prefetched_rows = None
        _fp_prefetched_sessions = None
        _fp_prefetch = None
        gc.collect()

    if "COHORT_STATS" in research_modules:
        from stock_a.application.source_cohort_stats import persist_cohort_stats
        from stock_a.storage.postgres.research_facts import RULE_VERSION

        _, _, cal_revision, _ = _load_calendar(cutoff)
        for day_text in plan.get("module_output_sessions", {}).get("COHORT_STATS", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "COHORT_STATS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                from stock_a.application.source_cohort_stats import _COHORT_RULE_IDS

                day_cap = _day_qfq_capture(day_text)
                res = persist_cohort_stats(
                    config,
                    target=day,
                    research_cutoff=cutoff,
                    source_capture_id=day_cap,
                    expected_rules=_COHORT_RULE_IDS,
                )
                expected_cs_rows = len(_COHORT_RULE_IDS) * 5 * 6
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    if (
                        actual_rows < expected_cs_rows
                        or int(res.get("groups", 0)) < expected_cs_rows
                    ):
                        raise DataJobError(
                            "COHORT_STATS_READBACK_MISMATCH",
                            f"Cohort分组统计({day_text})独立读回行数不足（实际{actual_rows} < 预期{expected_cs_rows}）。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="COHORT_STATS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_cs_rows,
                        inserted_rows=int(res.get("groups", 0)),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version=RULE_VERSION,
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="COHORT_STATS",
                    error=error,
                    message_prefix="Cohort分组统计生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"Cohort分组统计({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORMAL_FOCUS" in research_modules:
        from stock_a.application.formal_focus import produce_formal_focus_day

        for day_text in plan.get("module_output_sessions", {}).get("FORMAL_FOCUS", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORMAL_FOCUS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                res = produce_formal_focus_day(config, target_session=day)
                if res.get("status") == "NOT_COMPUTED":
                    raise DataJobError(
                        str(res.get("reason_code") or "FORMAL_FOCUS_UPSTREAM_MISSING"),
                        f"正式Focus({day_text})缺少上游D2事实。",
                        status=409,
                    )
                from stock_a.research.state import CONTRACT as D2_CONTRACT
                from stock_a.research.state import Rules as D2Rules

                calendar_data, _, _, _ = _load_calendar(day)
                focus_keyset = data_job_pg.read_formal_focus_expected_keys(
                    config,
                    target_session=day,
                    calendar_id=str(
                        calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL"
                    ),
                    rule_identity=D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity,
                )
                if focus_keyset.get("status") != "AVAILABLE":
                    raise DataJobError(
                        str(
                            focus_keyset.get("reason_code")
                            or "FORMAL_FOCUS_KEYSET_UNAVAILABLE"
                        ),
                        f"正式Focus({day_text})独立D2队列键集合未闭合。",
                        status=409,
                    )
                for unit in day_units:
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    expected_cnt = int(focus_keyset["expected_rows"])
                    if (
                        actual_rows != expected_cnt
                        or int(focus_keyset["actual_rows"]) != expected_cnt
                    ):
                        raise DataJobError(
                            "FORMAL_FOCUS_READBACK_MISMATCH",
                            f"正式Focus({day_text})独立读回行数不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORMAL_FOCUS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_cnt,
                        inserted_rows=int(res.get("inserted_rows", 0) or 0),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="TRACKING_COHORT_R1",
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_FOCUS",
                    error=error,
                    message_prefix="正式Focus生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"正式Focus({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORMAL_COHORT" in research_modules:
        from stock_a.application.formal_cohort import produce_formal_cohort_day

        for day_text in plan.get("module_output_sessions", {}).get("FORMAL_COHORT", ()):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if str(unit.get("stage_code", "")).startswith("FORMAL_COHORT:")
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                selected_rules = tuple(
                    sorted({str(unit["formal_cohort_rule_id"]) for unit in day_units})
                )
                evaluations_before_by_rule = {
                    rule_id: data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.formal_cohort_evaluations",
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                    )
                    for rule_id in selected_rules
                }
                subrows_before_by_rule = {
                    rule_id: data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.formal_cohort_event_subrows",
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                    )
                    for rule_id in selected_rules
                }
                observations_before_by_rule = {
                    rule_id: data_job_pg.read_business_table_count(
                        config,
                        business_table="stock.formal_research_observations",
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                        time_lane="H",
                    )
                    for rule_id in selected_rules
                }
                res = produce_formal_cohort_day(
                    config,
                    target_session=day,
                    research_cutoff=cutoff,
                    selected_rules=selected_rules,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _absorb_limit_invalidation(res.get("limit_invalidation"))
                persisted_rules = tuple(
                    sorted(set(res.get("persisted_rule_ids") or ()))
                )
                incomplete_rules = tuple(
                    sorted(set(res.get("incomplete_rule_ids") or ()))
                )
                if (
                    set(persisted_rules) & set(incomplete_rules)
                    or set(persisted_rules) | set(incomplete_rules)
                    != set(selected_rules)
                    or res.get("status")
                    not in {"PERSISTED", "INCOMPLETE", "NOT_COMPUTED"}
                ):
                    raise DataJobError(
                        "FORMAL_COHORT_RULE_RESULT_SCOPE_INVALID",
                        f"正式Cohort({day_text})规则完成范围没有与请求切片精确闭合。",
                        status=409,
                    )
                for unit in day_units:
                    rule_id = str(unit["formal_cohort_rule_id"])
                    if rule_id in persisted_rules:
                        continue
                    reason = str(
                        res.get("reason_code") or "FORMAL_COHORT_RULE_INPUT_INCOMPLETE"
                    )
                    data_job_pg.mark_progress_unavailable(
                        config,
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=day,
                        business_table=unit["business_table"],
                        status="NOT_COMPUTED"
                        if res.get("status") == "NOT_COMPUTED"
                        else "INCOMPLETE",
                        error_code=reason,
                        error_message=f"正式Cohort({day_text})规则{rule_id}上游/规则切片不完整。",
                        source_capture_id=source_capture_id,
                        producer_version="TRACKING_COHORT_R1",
                        rule_ids=(rule_id,),
                    )
                    resolved_unit_keys.add(unit_key(unit))
                if incomplete_rules:
                    incomplete_stage_errors.append(
                        (
                            "FORMAL_COHORT_RULE_INPUT_INCOMPLETE",
                            f"正式Cohort({day_text})以下规则未完成：{', '.join(incomplete_rules)}。",
                        )
                    )
                evaluation_keys = (
                    data_job_pg.read_formal_cohort_evaluation_keys(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=persisted_rules,
                    )
                    if persisted_rules
                    else {
                        "status_by_rule": {},
                        "reason_by_rule": {},
                        "expected_rows_by_rule": {},
                    }
                )
                observation_oracle: dict[str, Any] = {
                    "status_by_rule": {},
                    "reason_codes_by_rule": {},
                    "expected_keys_by_rule": {},
                    "actual_keys_by_rule": {},
                    "expected_descriptors_by_rule": {},
                }
                if persisted_rules:
                    from stock_a.research.state import CONTRACT as D2_CONTRACT
                    from stock_a.research.state import Rules as D2Rules
                    from stock_a.storage.postgres.formal_cohort import (
                        read_formal_cohort_observation_manifest,
                    )

                    calendar_data, _, cohort_calendar_revision, official_sessions = (
                        _load_calendar(cutoff)
                    )
                    day_index = (
                        official_sessions.index(day) if day in official_sessions else -1
                    )
                    previous_session = (
                        official_sessions[day_index - 1] if day_index > 0 else None
                    )
                    cal_id = str(
                        calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL"
                    )
                    observation_eval_keys = {
                        rule_id: evaluation_keys.get("expected_keys_by_rule", {}).get(
                            rule_id
                        )
                        if evaluation_keys.get("status_by_rule", {}).get(rule_id)
                        == "AVAILABLE"
                        else None
                        for rule_id in persisted_rules
                    }
                    observation_oracle = read_formal_cohort_observation_manifest(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        rule_ids=persisted_rules,
                        expected_eval_keys_by_rule=observation_eval_keys,
                        calendar_id=cal_id,
                        calendar_revision=cohort_calendar_revision,
                        d2_rule_identity=D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity,
                        previous_session=previous_session,
                        time_lane="H",
                    )
                independent_child_keyset_missing = False
                for unit in day_units:
                    rule_id = str(unit["formal_cohort_rule_id"])
                    if rule_id not in persisted_rules:
                        continue
                    tbl = unit["business_table"]
                    rule_status = evaluation_keys.get("status_by_rule", {}).get(rule_id)
                    if rule_status != "AVAILABLE":
                        data_job_pg.mark_progress_unavailable(
                            config,
                            job_id=job_id,
                            stage_code=unit["stage_code"],
                            target_session=day,
                            business_table=tbl,
                            status="NOT_COMPUTED"
                            if rule_status == "NOT_COMPUTED"
                            else "INCOMPLETE",
                            error_code=str(
                                evaluation_keys.get("reason_by_rule", {}).get(rule_id)
                                or "FORMAL_COHORT_EVALUATION_KEYSET_UNAVAILABLE"
                            ),
                            error_message=(
                                f"正式Cohort({day_text})规则{rule_id}评价键无法由闭合名录/完整TDX目录独立核验。"
                            ),
                            source_capture_id=source_capture_id,
                            producer_version="TRACKING_COHORT_R1",
                            rule_ids=(rule_id,),
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        if tbl != "stock.formal_cohort_evaluations":
                            independent_child_keyset_missing = True
                        continue
                    if tbl == "stock.formal_cohort_event_subrows":
                        d0_subrow_rules = {
                            "STOCK_D0_LAUNCH_CONFIRM",
                            "STOCK_D0_RECOVERY_TURN",
                            "STOCK_D0_STRONG_PULLBACK",
                            "STOCK_D0_TREND_CONTINUE",
                        }
                        if rule_id in d0_subrow_rules:
                            subrow_keys = (
                                data_job_pg.read_formal_cohort_event_subrow_keys(
                                    config,
                                    target_session=day,
                                    research_cutoff=cutoff,
                                    rule_id=rule_id,
                                    calendar_id=cal_id,
                                    expected_evaluation_keys=evaluation_keys[
                                        "expected_keys_by_rule"
                                    ].get(rule_id, ()),
                                )
                            )
                            if subrow_keys.get("status") != "AVAILABLE":
                                data_job_pg.mark_progress_unavailable(
                                    config,
                                    job_id=job_id,
                                    stage_code=unit["stage_code"],
                                    target_session=day,
                                    business_table=tbl,
                                    status=(
                                        "NOT_COMPUTED"
                                        if subrow_keys.get("status") == "NOT_COMPUTED"
                                        else "INCOMPLETE"
                                    ),
                                    error_code=str(
                                        subrow_keys.get("reason_code")
                                        or "FORMAL_COHORT_SUBROW_KEYSET_UNAVAILABLE"
                                    ),
                                    error_message=(
                                        f"正式Cohort({day_text})规则{rule_id}子事件短键无法由D0上游明细独立重建。"
                                    ),
                                    source_capture_id=source_capture_id,
                                    producer_version="TRACKING_COHORT_R1",
                                    rule_ids=(rule_id,),
                                )
                                independent_child_keyset_missing = True
                                resolved_unit_keys.add(unit_key(unit))
                                continue
                            expected_rows = int(subrow_keys["expected_rows"])
                        else:
                            expected_rows = 0
                        actual_rows = data_job_pg.read_business_table_count(
                            config,
                            business_table=tbl,
                            target_session=day,
                            research_cutoff=cutoff,
                            rule_ids=(rule_id,),
                        )
                        if actual_rows != expected_rows:
                            data_job_pg.mark_progress_unavailable(
                                config,
                                job_id=job_id,
                                stage_code=unit["stage_code"],
                                target_session=day,
                                business_table=tbl,
                                status="INCOMPLETE",
                                error_code="FORMAL_COHORT_SUBROW_READBACK_MISMATCH",
                                error_message=(
                                    f"正式Cohort({day_text})规则{rule_id}子事件PG读回与独立上游键集不一致。"
                                ),
                                source_capture_id=source_capture_id,
                                producer_version="TRACKING_COHORT_R1",
                                rule_ids=(rule_id,),
                            )
                            independent_child_keyset_missing = True
                            resolved_unit_keys.add(unit_key(unit))
                            continue
                        progress_callback(
                            job_id=job_id,
                            stage_code=unit["stage_code"],
                            target_session=day,
                            business_table=tbl,
                            source_capture_id=source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=expected_rows,
                            inserted_rows=max(
                                0, actual_rows - subrows_before_by_rule[rule_id]
                            ),
                            quality_status="COMPLETE_D0_UPSTREAM_SUBROW_KEYSET_READBACK",
                            no_change=actual_rows == subrows_before_by_rule[rule_id],
                            producer_version="TRACKING_COHORT_R1",
                            calendar_revision=cal_revision,
                            rule_ids=(rule_id,),
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    if tbl == "stock.formal_research_observations":
                        observation_status = observation_oracle.get(
                            "status_by_rule", {}
                        ).get(rule_id)
                        if observation_status != "AVAILABLE":
                            reason_codes = observation_oracle.get(
                                "reason_codes_by_rule", {}
                            ).get(rule_id, ())
                            data_job_pg.mark_progress_unavailable(
                                config,
                                job_id=job_id,
                                stage_code=unit["stage_code"],
                                target_session=day,
                                business_table=tbl,
                                status=(
                                    "NOT_COMPUTED"
                                    if observation_status == "NOT_COMPUTED"
                                    else "INCOMPLETE"
                                ),
                                error_code=str(
                                    next(
                                        iter(reason_codes),
                                        "FORMAL_COHORT_OBSERVATION_KEYSET_NOT_CLOSED",
                                    )
                                ),
                                error_message=(
                                    f"正式Cohort({day_text})规则{rule_id}观察短键或parent关系无法由独立typed上游闭合。"
                                ),
                                source_capture_id=source_capture_id,
                                producer_version="TRACKING_COHORT_R1|LANE_H",
                                rule_ids=(rule_id,),
                            )
                            independent_child_keyset_missing = True
                            resolved_unit_keys.add(unit_key(unit))
                            continue
                        expected_keys = tuple(
                            observation_oracle.get("expected_keys_by_rule", {}).get(
                                rule_id, ()
                            )
                        )
                        actual_keys = tuple(
                            observation_oracle.get("actual_keys_by_rule", {}).get(
                                rule_id, ()
                            )
                        )
                        if set(expected_keys) != set(actual_keys):
                            data_job_pg.mark_progress_unavailable(
                                config,
                                job_id=job_id,
                                stage_code=unit["stage_code"],
                                target_session=day,
                                business_table=tbl,
                                status="INCOMPLETE",
                                error_code="FORMAL_COHORT_OBSERVATION_KEYSET_READBACK_MISMATCH",
                                error_message=(
                                    f"正式Cohort({day_text})规则{rule_id}观察键集合跨事务读回不一致。"
                                ),
                                source_capture_id=source_capture_id,
                                producer_version="TRACKING_COHORT_R1|LANE_H",
                                rule_ids=(rule_id,),
                            )
                            independent_child_keyset_missing = True
                            resolved_unit_keys.add(unit_key(unit))
                            continue
                        observation_rows = len(actual_keys)
                        progress_callback(
                            job_id=job_id,
                            stage_code=unit["stage_code"],
                            target_session=day,
                            business_table=tbl,
                            source_capture_id=source_capture_id,
                            profile_history_session_count=None,
                            d1_history_session_count=None,
                            expected_rows=len(expected_keys),
                            inserted_rows=max(
                                0,
                                observation_rows - observations_before_by_rule[rule_id],
                            ),
                            quality_status="COMPLETE_TYPED_OBSERVATION_KEY_PARENT_READBACK",
                            no_change=False,
                            producer_version="TRACKING_COHORT_R1|LANE_H",
                            calendar_revision=cohort_calendar_revision,
                            rule_ids=(rule_id,),
                            time_lane="H",
                        )
                        resolved_unit_keys.add(unit_key(unit))
                        continue
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=tbl,
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                        rule_ids=(rule_id,),
                    )
                    expected_rows = int(
                        evaluation_keys["expected_rows_by_rule"].get(rule_id, -1)
                    )
                    if expected_rows < 0 or actual_rows != expected_rows:
                        raise DataJobError(
                            "FORMAL_COHORT_EVALUATION_READBACK_MISMATCH",
                            f"正式Cohort({day_text})规则{rule_id}评价键集合未闭合。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code=unit["stage_code"],
                        target_session=day,
                        business_table=tbl,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=max(
                            0,
                            expected_rows - evaluations_before_by_rule[rule_id],
                        ),
                        quality_status="COMPLETE_UPSTREAM_KEYSET_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="TRACKING_COHORT_R1",
                        calendar_revision=cal_revision,
                        rule_ids=(rule_id,),
                    )
                    resolved_unit_keys.add(unit_key(unit))
                if independent_child_keyset_missing:
                    incomplete_stage_errors.append(
                        (
                            "FORMAL_COHORT_EXPECTED_KEYSET_UNAVAILABLE",
                            f"正式Cohort({day_text})子行与观察的独立短键预期不可用，进度保持NOT_COMPUTED。",
                        )
                    )
            except LargeInvalidationConfirmationRequiredError as guard_err:
                mark_units_incomplete(
                    day_units,
                    stage_code=None,
                    error=guard_err,
                    message_prefix="正式Cohort触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code=None,
                    error=error,
                    message_prefix="正式Cohort生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"正式Cohort({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FORMAL_BENCHMARK_M5" in research_modules:
        from stock_a.application.formal_benchmark_m5 import (
            produce_formal_benchmarks_and_m5_for_t0,
        )

        for day_text in plan.get("module_output_sessions", {}).get(
            "FORMAL_BENCHMARK_M5", ()
        ):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORMAL_BENCHMARK_M5"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                res = produce_formal_benchmarks_and_m5_for_t0(
                    config,
                    t0_session=day,
                    research_cutoff=cutoff,
                    current_job_id=job_id,
                    max_unconfirmed_invalidation_days=derived_guard_days,
                    confirmed_invalidation_fingerprint=derived_confirmed_fp,
                )
                _calendar_id, _calendar_revision, official_sessions = (
                    _load_official_sessions(cutoff)
                )
                maturity = data_job_pg.read_formal_maturation_work_scope(
                    config,
                    cutoff=cutoff,
                    official_sessions=tuple(
                        session for session in official_sessions if session <= cutoff
                    ),
                    target_sessions=(day,),
                    include_all_prior_t0=False,
                )
                maturity_day = maturity.get("by_session", {}).get(day_text, {})
                if (
                    maturity.get("status") != "AVAILABLE"
                    or maturity_day.get("formal_benchmark_m5_complete") is not True
                ):
                    raise DataJobError(
                        "FORMAL_BENCHMARK_M5_KEYSET_INCOMPLETE",
                        "正式基准与M5未通过独立T0观察、官方期限和短业务键集合核验。",
                        status=409,
                    )
                expected_by_tbl = maturity_day["formal_benchmark_m5_expected_rows"]
                inserted_by_tbl = {
                    "stock.formal_forward_benchmark_members": int(
                        res.get("members_frozen", 0) or 0
                    ),
                    "stock.formal_forward_target_outcomes": int(
                        res.get("target_outcomes_inserted", 0) or 0
                    ),
                    "stock.formal_forward_benchmarks": int(
                        res.get("benchmarks_inserted", 0) or 0
                    ),
                    "stock.formal_m5_matched_controls": int(
                        res.get("controls_inserted", 0) or 0
                    ),
                    "stock.formal_m5_control_outcomes": int(
                        res.get("outcomes_inserted", 0) or 0
                    ),
                }
                for unit in day_units:
                    tbl = unit["business_table"]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=tbl,
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    exp_cnt = int(expected_by_tbl.get(tbl, -1))
                    if exp_cnt < 0 or actual_rows != exp_cnt:
                        raise DataJobError(
                            "FORMAL_BENCHMARK_M5_READBACK_MISMATCH",
                            f"正式基准与M5({day_text})表{tbl}独立读回行数不足。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORMAL_BENCHMARK_M5",
                        target_session=day,
                        business_table=tbl,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=exp_cnt,
                        inserted_rows=inserted_by_tbl[tbl],
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="FORWARD_COMPARISON_R1",
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except LargeInvalidationConfirmationRequiredError as guard_err:
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_BENCHMARK_M5",
                    error=guard_err,
                    message_prefix="正式基准与M5触发大范围历史清空安全熔断保护",
                )
                raise DataJobError(
                    "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
                    str(guard_err),
                    status=409,
                ) from guard_err
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_BENCHMARK_M5",
                    error=error,
                    message_prefix="正式基准与M5生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"正式基准与M5({day_text})未闭合：{str(error)[:300]}",
                    )
                )

            else:
                # P03/P05：仅消费 M5 真实失效与本次实际写入行业基准的到期日，
                # 绝不向 DAY/refresh_tracking 塞入期限日，也不另起第二套直接写期限分支。
                _absorb_limit_invalidation(res.get("limit_invalidation"))
                for due_iso in res.get("industry_benchmark_due_sessions") or ():
                    try:
                        due_d = date.fromisoformat(str(due_iso))
                    except ValueError:
                        continue
                    if due_d <= cutoff and due_d in session_set_cal:
                        post_limit_m5_due_check_days.add(due_d)

    if "FORMAL_STRUCTURE_EVENTS" in research_modules:
        from stock_a.application.formal_structure_events import (
            produce_formal_structure_first_events_for_t0,
        )

        for day_text in plan.get("module_output_sessions", {}).get(
            "FORMAL_STRUCTURE_EVENTS", ()
        ):
            day = date.fromisoformat(day_text)
            day_units = [
                unit
                for unit in plan.get("stage_units", ())
                if unit.get("stage_code") == "FORMAL_STRUCTURE_EVENTS"
                and unit.get("target_session") == day
                and unit.get("status") == "NOT_STARTED"
            ]
            if not day_units:
                continue
            begin_callback(job_id=job_id, units=day_units)
            try:
                res = produce_formal_structure_first_events_for_t0(
                    config,
                    t0_session=day,
                    research_cutoff=cutoff,
                )
                if res.get("status") == "NOT_DUE":
                    for unit in day_units:
                        data_job_pg.mark_progress_unavailable(
                            config,
                            job_id=job_id,
                            stage_code="FORMAL_STRUCTURE_EVENTS",
                            target_session=day,
                            business_table=unit["business_table"],
                            status="NOT_DUE",
                            error_code="FORMAL_STRUCTURE_EVENTS_NOT_DUE",
                            error_message="截止日内没有到期的官方结构观察期限。",
                            source_capture_id=source_capture_id,
                            producer_version="FORWARD_COMPARISON_R1",
                        )
                        resolved_unit_keys.add(unit_key(unit))
                    continue
                _calendar_id, _calendar_revision, official_sessions = (
                    _load_official_sessions(cutoff)
                )
                maturity = data_job_pg.read_formal_maturation_work_scope(
                    config,
                    cutoff=cutoff,
                    official_sessions=tuple(
                        session for session in official_sessions if session <= cutoff
                    ),
                    target_sessions=(day,),
                    include_all_prior_t0=False,
                )
                maturity_day = maturity.get("by_session", {}).get(day_text, {})
                if (
                    maturity.get("status") != "AVAILABLE"
                    or maturity_day.get("formal_structure_events_complete") is not True
                ):
                    raise DataJobError(
                        "FORMAL_STRUCTURE_EVENTS_KEYSET_INCOMPLETE",
                        "原T0结构首事件未通过独立观察ID×官方到期期限键集合核验。",
                        status=409,
                    )
                exp_cnt = int(
                    maturity_day["formal_structure_events_expected_rows"][
                        "stock.formal_structure_first_events"
                    ]
                )
                for unit in day_units:
                    tbl = unit["business_table"]
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=tbl,
                        target_session=day,
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != exp_cnt:
                        raise DataJobError(
                            "FORMAL_STRUCTURE_EVENTS_READBACK_MISMATCH",
                            f"原T0结构首事件({day_text})独立读回行数不足。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FORMAL_STRUCTURE_EVENTS",
                        target_session=day,
                        business_table=tbl,
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=exp_cnt,
                        inserted_rows=int(res.get("inserted_rows", 0) or 0),
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=False,
                        producer_version="FORWARD_COMPARISON_R1",
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    day_units,
                    stage_code="FORMAL_STRUCTURE_EVENTS",
                    error=error,
                    message_prefix="原T0结构首事件生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"原T0结构首事件({day_text})未闭合：{str(error)[:300]}",
                    )
                )

    if "FEP_BASELINE" in research_modules:
        from stock_a.application.fep_baseline import produce_fep_baseline
        from stock_a.storage.postgres.research_facts import RULE_VERSION
        from stock_a.storage.postgres import source_raw as _sr_fep_exec

        _, _, cal_revision, _ = _load_calendar(cutoff)
        fep_days_cfg = plan.get("module_output_sessions", {}).get("FEP_BASELINE", ())
        fep_target_sessions = (
            tuple(date.fromisoformat(d) for d in fep_days_cfg) if fep_days_cfg else None
        )
        fep_rule_ids = (
            "LAUNCH_CONFIRM",
            "RECOVERY_TURN",
            "s1",
            "s2",
            "seed",
        )
        fep_horizons = (1, 3, 5)
        fep_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "FEP_BASELINE"
            and unit.get("status") == "NOT_STARTED"
        ]
        if fep_units:
            begin_callback(job_id=job_id, units=fep_units)
            try:
                res = produce_fep_baseline(
                    config,
                    research_cutoff=cutoff,
                    source_capture_id=None,
                    # 仅使用已闭合到完整来源总体的现役规则键；对象级诊断不混入Cohort/FEP分母。
                    rule_ids=fep_rule_ids,
                    horizons=fep_horizons,
                    target_sessions=fep_target_sessions,
                )
                if res.get("status") == "NOT_COMPUTED":
                    raise DataJobError(
                        "FEP_BASELINE_UPSTREAM_NOT_COMPUTED",
                        "选定输出日期范围内缺少已保存的来源规则事实，无法生产FEP条件基线。",
                        status=409,
                    )
                write_result = res.get("write", {})
                inserted_rows = (
                    int(write_result.get("inserted_row_count", 0) or 0)
                    if isinstance(write_result, Mapping)
                    else 0
                )
                restated_rows = (
                    int(write_result.get("restated_row_count", 0) or 0)
                    if isinstance(write_result, Mapping)
                    else 0
                )
                verified_rows = (
                    write_result.get("verified_row_count")
                    if isinstance(write_result, Mapping)
                    else None
                )
                # A2: 统一复用独立只读范围完整性核验，禁止仅以 actual_rows >= verified_rows 判定完成。
                from stock_a.storage.postgres.fep_baseline import (
                    inspect_fep_baseline_scope_completeness,
                )

                readback_sessions = (
                    fep_target_sessions
                    if fep_target_sessions
                    else tuple(
                        date.fromisoformat(d)
                        for d in res.get("requested_target_sessions", ())
                    )
                )
                scope_check = inspect_fep_baseline_scope_completeness(
                    config,
                    research_cutoff=cutoff,
                    target_sessions=readback_sessions,
                    rule_ids=fep_rule_ids,
                    horizons=fep_horizons,
                )
                actual_rows = int(scope_check.get("existing_row_count", 0) or 0)
                if not res.get("request_scope_complete", True) or not scope_check.get(
                    "is_complete", False
                ):
                    missing_ctx = res.get("missing_contexts") or scope_check.get(
                        "missing_upstream_contexts", []
                    )
                    missing_t0 = scope_check.get("missing_t0_scopes", [])
                    missing_eq = scope_check.get("missing_equal_date_scopes", [])
                    detail_parts = []
                    if missing_ctx:
                        detail_parts.append(f"缺失上游上下文{len(missing_ctx)}项")
                    if missing_t0:
                        detail_parts.append(f"缺失T0统计范围{len(missing_t0)}项")
                    if missing_eq:
                        detail_parts.append(f"缺失区间汇总{len(missing_eq)}项")
                    if scope_check.get("reason_codes"):
                        detail_parts.append(
                            "原因=" + ",".join(scope_check["reason_codes"])
                        )
                    raise DataJobError(
                        "FEP_BASELINE_SCOPE_INCOMPLETE",
                        "FEP条件基线已保存合法部分结果，但完整请求范围未闭合："
                        + ("；".join(detail_parts) if detail_parts else "存在缺失范围"),
                        status=409,
                    )
                for unit in fep_units:
                    if actual_rows <= 0:
                        raise DataJobError(
                            "FEP_BASELINE_READBACK_EMPTY",
                            "FEP条件基线独立读回为空。",
                            status=409,
                        )
                    if type(verified_rows) is int and actual_rows < verified_rows:
                        raise DataJobError(
                            "FEP_BASELINE_READBACK_MISMATCH",
                            f"FEP条件基线独立读回({actual_rows})少于事务内核验({verified_rows})。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="FEP_BASELINE",
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=actual_rows,
                        inserted_rows=inserted_rows + restated_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(inserted_rows == 0 and restated_rows == 0),
                        producer_version=RULE_VERSION,
                        calendar_revision=cal_revision,
                        followup_target_sessions=readback_sessions,
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    fep_units,
                    stage_code="FEP_BASELINE",
                    error=error,
                    message_prefix="FEP条件基线生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"FEP条件基线未闭合：{str(error)[:300]}",
                    )
                )

    if "OBSERVATION_SEGMENTS" in research_modules:
        from stock_a.application.source_observation_segments import (
            produce_source_observation_segments,
        )
        from stock_a.storage.postgres.research_facts import RULE_VERSION

        _, _, cal_revision, _ = _load_calendar(cutoff)
        seg_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "OBSERVATION_SEGMENTS"
            and unit.get("status") == "NOT_STARTED"
        ]
        if seg_units:
            begin_callback(job_id=job_id, units=seg_units)
            try:
                res = produce_source_observation_segments(
                    config,
                    research_cutoff=cutoff,
                    source_capture_id=source_capture_id,
                    rule_ids=plan.get("observation_rule_ids"),
                    target_sessions=tuple(
                        date.fromisoformat(day)
                        for day in plan.get("module_output_sessions", {}).get(
                            "OBSERVATION_SEGMENTS", ()
                        )
                    ),
                    replace_known_incomplete_successors=bool(
                        plan.get(
                            "replace_known_incomplete_observation_successors", False
                        )
                        or plan.get("operation")
                        in {"FILL_MISSING", "RECOMPUTE", "CLEAR_AND_REGENERATE"}
                    ),
                    cross_capture=True,
                    allow_revision=bool(plan.get("allow_revision", False)),
                )
                for unit in seg_units:
                    target_key = unit["target_session"].isoformat()
                    expected_rows = int(
                        res.get("target_session_counts", {}).get(target_key, 0)
                    )
                    inserted_rows = int(
                        res.get("target_session_inserted_counts", {}).get(target_key, 0)
                    )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=unit["target_session"],
                        source_capture_id=source_capture_id,
                        calendar_revision=cal_revision,
                        producer_version=RULE_VERSION,
                        research_cutoff=cutoff,
                        rule_ids=plan.get("observation_rule_ids"),
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "OBSERVATION_SEGMENTS_READBACK_MISMATCH",
                            "观察持续分段独立读回行数"
                            f"({actual_rows})与本次目标键预期({expected_rows})不一致。",
                            status=409,
                        )
                    progress_callback(
                        job_id=job_id,
                        stage_code="OBSERVATION_SEGMENTS",
                        target_session=unit["target_session"],
                        business_table=unit["business_table"],
                        source_capture_id=source_capture_id,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status="COMPLETE_QFQ_NON_PIT_CROSS_TRANSACTION_READBACK",
                        no_change=(
                            inserted_rows == 0
                            and int(res.get("repaired_incomplete_successor_count", 0))
                            == 0
                            and int(res.get("corrected_deleted_count", 0)) == 0
                        ),
                        producer_version=RULE_VERSION,
                        calendar_revision=cal_revision,
                        rule_ids=plan.get("observation_rule_ids"),
                    )
                    resolved_unit_keys.add(unit_key(unit))
            except Exception as error:  # noqa: BLE001
                mark_units_incomplete(
                    seg_units,
                    stage_code="OBSERVATION_SEGMENTS",
                    error=error,
                    message_prefix="观察持续分段生产或独立读回未闭合",
                )
                incomplete_stage_errors.append(
                    (
                        str(getattr(error, "code", type(error).__name__)),
                        f"观察持续分段未闭合：{str(error)[:300]}",
                    )
                )

    if "RPS_PULSE_GROUPS" in research_modules:
        from stock_a.application.source_rps_pulse_groups import (
            persist_source_rps_pulse_t0_groups_from_saved,
        )
        from stock_a.storage.postgres.source_rps_pulse_groups import (
            _CALCULATION_VERSION as RPS_PULSE_CALC_VERSION,
        )

        _, _, cal_revision, official_sessions = _load_calendar(cutoff)
        official_pos = {d: i for i, d in enumerate(official_sessions)}
        ep_caps_map = plan.get("endpoint_capture_ids_by_session")
        rps_units = [
            unit
            for unit in plan.get("stage_units", ())
            if unit.get("stage_code") == "RPS_PULSE_GROUPS"
            and unit.get("status") == "NOT_STARTED"
        ]
        if rps_units:
            for unit in rps_units:
                begin_callback(job_id=job_id, units=[unit])
                day = unit["target_session"]
                day_text = day.isoformat()
                day_cap = _day_qfq_capture(day_text)
                prev_day = (
                    official_sessions[official_pos[day] - 1]
                    if day in official_pos and official_pos[day] > 0
                    else None
                )
                prev_cap = (
                    int(ep_caps_map[prev_day.isoformat()])
                    if prev_day is not None
                    and isinstance(ep_caps_map, Mapping)
                    and prev_day.isoformat() in ep_caps_map
                    else None
                )
                try:
                    res = persist_source_rps_pulse_t0_groups_from_saved(
                        config,
                        target_session=day,
                        research_cutoff=cutoff,
                        source_capture_id=day_cap,
                        previous_source_capture_id=prev_cap,
                    )
                    res_status = str(res.get("status") or "")
                    if res_status not in {"PERSISTED", "LEGITIMATE_ZERO"}:
                        raise DataJobError(
                            str(
                                res.get("reason_code")
                                or "RPS_PULSE_GROUPS_UPSTREAM_INCOMPLETE"
                            ),
                            f"RPS×PULSE关系事实({day})上游输入未完成({res_status})，禁止按零行登记完成。",
                            status=409,
                        )
                    expected_rows = int(res.get("rows_expected", 0))
                    inserted_rows = int(res.get("rows_inserted_or_updated", 0))
                    deleted_stale = int(res.get("deleted_stale_rows", 0))
                    if res_status == "LEGITIMATE_ZERO" and expected_rows != 0:
                        raise DataJobError(
                            "RPS_PULSE_GROUPS_LEGITIMATE_ZERO_INVALID",
                            f"RPS×PULSE合法零结果({day})预期行数不为0。",
                            status=409,
                        )
                    actual_rows = data_job_pg.read_business_table_count(
                        config,
                        business_table=unit["business_table"],
                        target_session=day,
                        source_capture_id=day_cap,
                        calendar_revision=cal_revision,
                        producer_version=RPS_PULSE_CALC_VERSION,
                        research_cutoff=cutoff,
                    )
                    if actual_rows != expected_rows:
                        raise DataJobError(
                            "RPS_PULSE_GROUPS_READBACK_MISMATCH",
                            f"RPS×PULSE关系事实({day})独立读回行数({actual_rows})与预期({expected_rows})不一致。",
                            status=409,
                        )
                    quality_status = (
                        "COMPLETE_RPS_PULSE_LEGITIMATE_ZERO"
                        if res_status == "LEGITIMATE_ZERO"
                        else "COMPLETE_RPS_PULSE_CROSS_TRANSACTION_READBACK"
                    )
                    progress_callback(
                        job_id=job_id,
                        stage_code="RPS_PULSE_GROUPS",
                        target_session=day,
                        business_table=unit["business_table"],
                        source_capture_id=day_cap,
                        profile_history_session_count=None,
                        d1_history_session_count=None,
                        expected_rows=expected_rows,
                        inserted_rows=inserted_rows,
                        quality_status=quality_status,
                        no_change=(
                            res_status == "PERSISTED"
                            and inserted_rows == 0
                            and deleted_stale == 0
                        ),
                        producer_version=RPS_PULSE_CALC_VERSION,
                        calendar_revision=cal_revision,
                    )
                    resolved_unit_keys.add(unit_key(unit))
                except Exception as error:  # noqa: BLE001
                    mark_units_incomplete(
                        [unit],
                        stage_code="RPS_PULSE_GROUPS",
                        error=error,
                        message_prefix=f"RPS×PULSE关系事实({day})未闭合",
                    )
                    incomplete_stage_errors.append(
                        (
                            str(getattr(error, "code", type(error).__name__)),
                            f"RPS×PULSE关系事实({day})未闭合：{str(error)[:300]}",
                        )
                    )

    if finish_limit_tracking is not None:
        finish_limit_tracking()
    pending_units = []
    for unit in plan.get("stage_units", ()):
        if (
            unit.get("status") not in {"NOT_STARTED", "RUNNING"}
            or unit_key(unit) in resolved_unit_keys
            or unit.get("stage_code")
            in {
                "SOURCE_BAOSTOCK_PRICES",
                "SOURCE_BAOSTOCK_UNIVERSE",
                "SOURCE_BAOSTOCK_MARKET_INDICES",
                "SOURCE_SECTOR_MEMBERS",
                "CORE_PROFILE",
            }
        ):
            continue
        stored = data_job_pg.read_progress_unit(
            config,
            job_id=job_id,
            stage_code=unit["stage_code"],
            target_session=unit["target_session"],
            business_table=unit["business_table"],
        )
        if (
            isinstance(stored, Mapping)
            and stored.get("status") in complete_progress_statuses
        ):
            resolved_unit_keys.add(unit_key(unit))
            continue
        pending_units.append(unit)
    if pending_units:
        for unit in pending_units:
            data_job_pg.mark_progress_unavailable(
                config,
                job_id=job_id,
                stage_code=unit["stage_code"],
                target_session=unit["target_session"],
                business_table=unit["business_table"],
                status="INCOMPLETE",
                error_code="DATA_JOB_STAGE_NOT_RESOLVED",
                error_message="本任务的现役处理器未闭合该事实单元；保留INCOMPLETE状态。",
                source_capture_id=source_capture_id,
            )
        raise DataJobError(
            "DATA_JOB_STAGE_NOT_RESOLVED",
            "本任务结束时仍有派生事实单元未完成或未读回。",
            status=409,
        )
    if incomplete_stage_errors:
        code, message = incomplete_stage_errors[0]
        raise DataJobError(
            code,
            message,
            status=409,
        )


__all__ = [
    "DataJobCoordinator",
    "DataJobError",
    "build_data_job_plan",
    "recent_official_sessions",
    "select_session_windows",
]
