"""将PG Raw历史窗口接入来源代码价格画像批处理。"""

from __future__ import annotations

from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
import os
import re
from typing import Any, Callable, Mapping, Sequence

from stock_a.canonical.adjustment_periods import PERIOD_AGGREGATION_VERSION
from stock_a.application.pg_research import (
    PgResearchBindingError,
    read_source_version_context,
)
from stock_a.application.research_window import resolve_pg_history_window
from stock_a.research.entry import (
    ResearchEntryError,
    _load_calendar,
    research_universe_pg_history_preview,
)
from stock_a.storage.postgres.price_profiles import (
    PriceProfilePgError,
    _allowed_profile_enum_values,
    _resolve_config_root,
    insert_profile_records_in_transaction,
    list_profile_snapshots,
    persist_profile_records,
    read_source_profile_observability,
    read_profile_breadth,
    read_profile_breadth_members,
    read_profile_change_page,
    read_profile_page,
    read_profile_pair,
    read_profile_relation_screen,
)
from stock_a.storage.postgres.source_raw import (
    RawSourcePgError,
    _transaction as _raw_pg_transaction,
)
from stock_a.storage.postgres.baostock_price_facts import (
    BaoStockPriceFactsError,
    read_baostock_price_history_batch,
    read_baostock_price_history_bulk,
)
from stock_a.storage.postgres.baostock_universe import resolve_date_effective_universe


SOURCE_SYMBOL_PROFILE_SCOPE = "SOURCE_SYMBOL_NON_PIT_PRICE_PROFILE"
PG_PROFILE_MAX_HISTORY_SESSIONS = (
    32767  # smallint上限；实际窗口由官方日历与来源覆盖约束。
)
_PRODUCER_CONTRACT = "STOCK_A_PG_SOURCE_SYMBOL_CORE_PROFILE_PREVIEW_R1"
_PRODUCER_SEMANTICS_VERSION = "CORE43_PROFILE11_SOURCE_SYMBOL_R6_CONSUMED_CORE_WIRED"
_PROFILE_REVISION = "PROFILE_R08"
_CORE_FIELDS = {
    "core.ma5": "ma5",
    "core.ma10": "ma10",
    "core.ma20": "ma20",
    "core.ma60": "ma60",
    "core.atr20": "atr20",
    "core.clv": "clv",
    "core.prior_high20": "prior_high20",
    "core.ret20": "ret20",
    "core.ret1": "ret1",
    "core.ret5": "ret5",
    "core.liquidity_mean20": "liquidity_mean20",
    "core.pos60": "pos60",
    "core.bias20_atr": "bias20_atr",
    "core.ma_slope20_atr": "ma_slope20_atr",
    "core.amount_ratio5": "amount_ratio5",
    "core.amount_ratio20": "amount_ratio20",
    "core.volume_ratio5": "volume_ratio5",
    "core.volume_ratio20": "volume_ratio20",
}
_CORE_BOOLEAN_FIELDS = {"core.price_damage": "price_damage"}


class PgPriceProfileError(Exception):
    """来源代码级价格画像批处理未闭合。"""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


def _validate_profile_semantics(profile_contract: Mapping[str, Any]) -> None:
    """核验当前Core/Profile字段合同完整，并用显式修订号标识计算语义。"""
    registry = profile_contract.get("field_registry", ())
    rules = profile_contract.get("profile_expression_registry", {})
    if not isinstance(registry, (tuple, list)) or not isinstance(rules, Mapping):
        raise PgPriceProfileError(
            "PROFILE_SEMANTICS_UNBOUND", "Core/Profile字段合同缺失"
        )
    definitions = {
        item.get("field_id"): item
        for item in registry
        if isinstance(item, Mapping) and isinstance(item.get("field_id"), str)
    }
    if len(definitions) != len(registry) or len(rules) != 11:
        raise PgPriceProfileError(
            "PROFILE_SEMANTICS_UNBOUND", "Core字段或Profile规则登记重复、缺项"
        )
    rule_semantics: dict[str, Any] = {}
    pending: set[str] = set()
    for rule_id, rule in rules.items():
        if not isinstance(rule_id, str) or not isinstance(rule, Mapping):
            raise PgPriceProfileError(
                "PROFILE_SEMANTICS_UNBOUND", "Profile规则标识或表达式非法"
            )
        rule_semantics[rule_id] = rule
        input_fields = rule.get("input_fields", ())
        if not isinstance(input_fields, (tuple, list)) or any(
            not isinstance(item, str) for item in input_fields
        ):
            raise PgPriceProfileError(
                "PROFILE_SEMANTICS_UNBOUND", "Profile输入字段登记非法：" + rule_id
            )
        pending.update(input_fields)

    consumed_fields: set[str] = set()
    while pending:
        field_id = pending.pop()
        if field_id in consumed_fields:
            continue
        consumed_fields.add(field_id)
        definition = definitions.get(field_id)
        if definition is None:
            continue
        dependencies = definition.get("input_fields", ())
        if isinstance(dependencies, (tuple, list)):
            pending.update(item for item in dependencies if isinstance(item, str))

    missing_fields = sorted(consumed_fields - definitions.keys())
    if missing_fields:
        raise PgPriceProfileError(
            "PROFILE_SEMANTICS_UNBOUND",
            "画像计算使用了未登记字段：" + ", ".join(missing_fields),
        )
    if set(rule_semantics) != set(
        profile_contract.get("profile_expression_registry", {})
    ):
        raise PgPriceProfileError("PROFILE_SEMANTICS_UNBOUND", "Profile规则登记不完整")


def _resolve_suspension_status(target_row: Mapping[str, Any]) -> str:
    """根据同捕获同日 BaoStock raw_tradestatus 字段推导目标日停牌状态。"""
    if target_row.get("raw_tradestatus_quality") == "OBSERVED":
        value = target_row.get("raw_tradestatus_value")
        if value == "1":
            return "SUSPENSION_STATUS_TRADING"
        if value == "0":
            return "SUSPENSION_STATUS_SUSPENDED"
    return "SUSPENSION_STATUS_UNKNOWN"


def _records_for_page(
    *,
    page: Mapping[str, Any],
    preview: Mapping[str, Any],
    target_session: date,
    source_capture_id: int,
    source_context: Mapping[str, Any],
) -> list[dict[str, Any]]:
    candidates = {item["source_symbol"]: item for item in page.get("candidates", ())}
    records: list[dict[str, Any]] = []
    for result in preview.get("results", ()):
        symbol = result["symbol"]
        candidate = candidates.get(symbol)
        if candidate is None:
            raise PgPriceProfileError(
                "PROFILE_RESULT_SOURCE_MISMATCH", "Core/Profile结果无法绑定原始分页候选"
            )
        rows = candidate["history_rows"]
        target_row = next(
            (row for row in rows if row.get("session_date") == target_session), None
        )
        if target_row is None:
            raise PgPriceProfileError(
                "PROFILE_TARGET_RAW_MISSING", "来源分页没有精确目标日Raw行"
            )
        window = result.get("window") or {}
        core_fields = result.get("core_price_fields") or {}
        profile_components = sorted(
            result.get("profile_components") or (), key=lambda item: item["field_id"]
        )
        if len(profile_components) != 11:
            raise PgPriceProfileError(
                "PROFILE_COMPONENT_COUNT_INVALID",
                "现役Profile11分项没有完整返回："
                f"actual={len(profile_components)}，"
                f"preview_profile_rule_count={result.get('profile_rule_count')!r}，"
                f"window={window.get('requested_sessions')!r}，"
                f"fields={[item.get('field_id') for item in profile_components]!r}。",
            )
        source_time_quality = target_row.get("source_time_quality") or "UNKNOWN"
        source_available_at = target_row.get("capture_available_at")
        if isinstance(source_available_at, str):
            source_available_at = datetime.fromisoformat(source_available_at)
        record: dict[str, Any] = {
            "source_raw_id": int(target_row["id"]),
            "source_capture_id": int(target_row["source_capture_id"]),
            "source_symbol": symbol,
            "market": candidate["market"],
            "board": candidate["board"],
            "target_session": target_session,
            "calculation_scope": SOURCE_SYMBOL_PROFILE_SCOPE,
            "producer_contract": _PRODUCER_CONTRACT,
            "producer_version": _PRODUCER_SEMANTICS_VERSION,
            "price_coordinate": "FORWARD_ADJUSTED",
            "identity_status": "SOURCE_SYMBOL_ONLY",
            "stable_security_id_status": "STABLE_SECURITY_ID_UNVERIFIED",
            "listing_status": "LISTING_STATUS_UNKNOWN",
            "suspension_status": _resolve_suspension_status(target_row),
            "pit_status": "NON_PIT_RETROSPECTIVE",
            "source_time_quality": source_time_quality,
            "source_available_at": source_available_at,
            "history_calendar_id": window.get("calendar_id") or "",
            "history_calendar_revision": window.get("calendar_revision") or "",
            "history_window_start": date.fromisoformat(
                window.get("start_session") or page["session_start"]
            ),
            "history_window_end": date.fromisoformat(
                window.get("end_session") or page["session_end"]
            ),
            "history_requested_session_count": int(
                window.get("requested_sessions") or page["session_count"]
            ),
            "history_stored_session_count": int(
                window.get("stored_sessions", len(rows))
            ),
            "history_records_complete": bool(result["history_records_complete"]),
            "history_records_status": result["history_records_status"],
            "history_actual_price_bar_count": int(window.get("real_bar_count", 0)),
            "target_bar_status": result["target_bar_status"],
            "target_price_quality": target_row.get(
                "qfq_close_quality", target_row.get("qfq_price_quality", "UNKNOWN")
            ),
            "ma20_window_valid_bar_count": int(result["ma20_window_valid_bar_count"]),
            "ma20_window_expected_bar_count": int(
                result["ma20_window_expected_bar_count"]
            ),
            "atr20_window_valid_bar_count": int(result["price_window_valid_bar_count"]),
            "atr20_window_expected_bar_count": int(
                result["price_window_expected_bar_count"]
            ),
            "price_window_usable": bool(result["price_window_usable"]),
            "price_window_status": result["price_window_status"],
            "price_window_reason": result["price_window_reason"],
            "amount_unit_status": (
                "CNY_VERIFIED"
                if (
                    result["target_bar_status"]
                    in {
                        "BAOSTOCK_TARGET_BAR_MISSING",
                        "BAOSTOCK_READ_FAILED",
                        "HISTORY_ROW_NOT_STORED",
                    }
                    or target_row.get("bar_status") in {"TARGET_MISSING", "READ_FAILED"}
                )
                and target_row.get("amount_unit_status") == "UNIT_UNVERIFIED"
                else target_row["amount_unit_status"]
            ),
            "volume_unit_status": (
                "SHARES_VERIFIED"
                if (
                    result["target_bar_status"]
                    in {
                        "BAOSTOCK_TARGET_BAR_MISSING",
                        "BAOSTOCK_READ_FAILED",
                        "HISTORY_ROW_NOT_STORED",
                    }
                    or target_row.get("bar_status") in {"TARGET_MISSING", "READ_FAILED"}
                )
                and target_row.get("volume_unit_status") == "UNIT_UNVERIFIED"
                else target_row["volume_unit_status"]
            ),
        }
        for field_id, column in _CORE_FIELDS.items():
            field = core_fields.get(field_id)
            if not isinstance(field, Mapping):
                if result.get("consumer_status") != "CONSUMER_FAILED":
                    raise PgPriceProfileError(
                        "PROFILE_CORE_FIELD_OMITTED",
                        f"画像生产者未返回已登记字段{field_id}，拒绝伪造未知值",
                    )
                field = {
                    "value": None,
                    "quality": "UNKNOWN",
                    "reason": result.get("consumer_error_code") or "CORE_FIELD_OMITTED",
                }
            value = field.get("value")
            if isinstance(value, Mapping):
                decimal_value = value.get("decimal")
                exact_value = value.get("exact")
                if exact_value is not None:
                    try:
                        exact_fraction = Fraction(str(exact_value))
                    except (ValueError, ZeroDivisionError) as error:
                        raise PgPriceProfileError(
                            "PROFILE_CORE_VALUE_INVALID",
                            f"{field_id}的精确分数表示无效",
                        ) from error
                elif decimal_value is not None:
                    exact_fraction = Fraction(Decimal(str(decimal_value)))
                else:
                    exact_fraction = None
                value = decimal_value
            elif value is not None:
                exact_fraction = Fraction(Decimal(str(value)))
            else:
                exact_fraction = None
            if value is not None and not isinstance(value, (str, int, Decimal)):
                raise PgPriceProfileError(
                    "PROFILE_CORE_VALUE_INVALID",
                    f"{field_id}的Core数值表示不符合有界NUMERIC合同",
                )
            record[column] = Decimal(str(value)) if value is not None else None
            record[f"{column}_exact_numerator"] = (
                exact_fraction.numerator if exact_fraction is not None else None
            )
            record[f"{column}_exact_denominator"] = (
                exact_fraction.denominator if exact_fraction is not None else None
            )
            quality = field.get("quality") or "UNKNOWN"
            if quality == "UNKNOWN_DATA":
                quality = "UNKNOWN"
            record[f"{column}_quality"] = quality
            record[f"{column}_reason"] = field.get("reason")
        for field_id, column in _CORE_BOOLEAN_FIELDS.items():
            field = core_fields.get(field_id)
            if not isinstance(field, Mapping):
                if result.get("consumer_status") != "CONSUMER_FAILED":
                    raise PgPriceProfileError(
                        "PROFILE_CORE_FIELD_OMITTED",
                        f"画像生产者未返回已登记字段{field_id}，拒绝伪造未知值",
                    )
                field = {
                    "value": None,
                    "quality": "UNKNOWN",
                    "reason": result.get("consumer_error_code") or "CORE_FIELD_OMITTED",
                }
            value = field.get("value")
            quality = field.get("quality") or "UNKNOWN"
            if quality == "UNKNOWN_DATA":
                quality = "UNKNOWN"
            if quality == "OBSERVED":
                if type(value) is not bool or field.get("reason") is not None:
                    raise PgPriceProfileError(
                        "PROFILE_CORE_VALUE_INVALID",
                        f"{field_id}必须保存原生布尔值且不含未知原因",
                    )
                record[column] = value
                record[f"{column}_reason"] = None
            elif quality == "UNKNOWN":
                if value is not None:
                    raise PgPriceProfileError(
                        "PROFILE_CORE_VALUE_INVALID",
                        f"{field_id}未知时不得保存布尔值",
                    )
                record[column] = None
                record[f"{column}_reason"] = field.get("reason") or "CORE_FIELD_UNKNOWN"
            else:
                raise PgPriceProfileError(
                    "PROFILE_CORE_QUALITY_INVALID",
                    f"{field_id}质量必须为OBSERVED或UNKNOWN",
                )
            record[f"{column}_quality"] = quality
        record["profile_field_ids"] = [item["field_id"] for item in profile_components]
        record["profile_statuses"] = [
            item.get("status") or "UNKNOWN" for item in profile_components
        ]
        record["profile_qualities"] = [
            item.get("quality") or item.get("status") or "UNKNOWN"
            for item in profile_components
        ]
        record["profile_values"] = [
            ""
            if item.get("value") is None
            or (item.get("quality") or item.get("status")) != "OBSERVED"
            else str(item.get("value"))
            for item in profile_components
        ]
        record["profile_reasons"] = [
            item.get("reason") or "" for item in profile_components
        ]
        records.append(record)
    return records


_PROFILE_PAGE_WORKER_CTX: dict[str, Any] = {}


def _profile_page_worker_init(
    target_session: date,
    session_dates: tuple[date, ...],
    profile_contract: Mapping[str, Any],
    cross_section_bundle: Mapping[str, Any] | None,
    source_capture_id: int | None,
    source_context: Mapping[str, Any],
) -> None:
    """子进程初始化：仅接收只读合同与横截面上下文，不连 PG。"""
    _PROFILE_PAGE_WORKER_CTX["target_session"] = target_session
    _PROFILE_PAGE_WORKER_CTX["session_dates"] = session_dates
    _PROFILE_PAGE_WORKER_CTX["profile_contract"] = profile_contract
    _PROFILE_PAGE_WORKER_CTX["cross_section_bundle"] = cross_section_bundle
    _PROFILE_PAGE_WORKER_CTX["source_capture_id"] = source_capture_id
    _PROFILE_PAGE_WORKER_CTX["source_context"] = source_context


def _compute_profile_page_records(
    page: Mapping[str, Any],
    *,
    target_session: date,
    session_dates: Sequence[date],
    profile_contract: Mapping[str, Any],
    cross_section_bundle: Mapping[str, Any] | None,
    source_capture_id: int | None,
    source_context: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], int]:
    """纯 CPU 计算单页证券的 Core43/Profile11 记录，与单进程逐页完全等价。"""
    candidates_by_capture: dict[int | None, list[dict[str, Any]]] = {}
    for candidate in page.get("candidates", ()):
        target = next(
            (
                row
                for row in candidate.get("history_rows", ())
                if row.get("session_date") == target_session
            ),
            None,
        )
        capture_id = (
            target.get("source_capture_id")
            if isinstance(target, Mapping)
            and type(target.get("source_capture_id")) is int
            else None
        )
        candidates_by_capture.setdefault(capture_id, []).append(candidate)
    preview_results = []
    for capture_id, capture_candidates in candidates_by_capture.items():
        capture_page = {**page, "candidates": capture_candidates}
        capture_preview = research_universe_pg_history_preview(
            target_session=target_session.isoformat(),
            source_capture_id=capture_id,
            session_dates=session_dates,
            page=capture_page,
            profile_contract=profile_contract,
            cross_section_bundle=cross_section_bundle,
        )
        preview_results.extend(capture_preview.get("results", ()))
    preview = {"results": preview_results}
    page_records = _records_for_page(
        page=page,
        preview=preview,
        target_session=target_session,
        source_capture_id=source_capture_id,
        source_context=source_context,
    )
    page_failures = sum(
        item.get("consumer_status") == "CONSUMER_FAILED"
        for item in preview.get("results", ())
    )
    return page_records, page_failures


def _profile_contract_worker_init(profile_contract: Mapping[str, Any]) -> None:
    """多日共享进程池初始化：仅绑定不随交易日变化的只读合同。"""
    _PROFILE_PAGE_WORKER_CTX["profile_contract"] = profile_contract


def _profile_page_worker_compute(
    page: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], int]:
    return _compute_profile_page_records(
        page,
        target_session=_PROFILE_PAGE_WORKER_CTX["target_session"],
        session_dates=_PROFILE_PAGE_WORKER_CTX["session_dates"],
        profile_contract=_PROFILE_PAGE_WORKER_CTX["profile_contract"],
        cross_section_bundle=_PROFILE_PAGE_WORKER_CTX["cross_section_bundle"],
        source_capture_id=_PROFILE_PAGE_WORKER_CTX["source_capture_id"],
        source_context=_PROFILE_PAGE_WORKER_CTX["source_context"],
    )


def _profile_page_worker_compute_with_day(
    payload: tuple[
        Mapping[str, Any],
        date,
        tuple[date, ...],
        Mapping[str, Any] | None,
        int | None,
        Mapping[str, Any],
    ],
) -> tuple[list[dict[str, Any]], int]:
    """多日共享进程池单页计算入口：与单日进程池结果完全等价。"""
    (
        page,
        target_session,
        session_dates,
        cross_section_bundle,
        source_capture_id,
        source_context,
    ) = payload
    return _compute_profile_page_records(
        page,
        target_session=target_session,
        session_dates=session_dates,
        profile_contract=_PROFILE_PAGE_WORKER_CTX["profile_contract"],
        cross_section_bundle=cross_section_bundle,
        source_capture_id=source_capture_id,
        source_context=source_context,
    )


def _slice_cross_section_bundle(
    bundle: Mapping[str, Any] | None, page: Mapping[str, Any]
) -> dict[str, Any] | None:
    """按当前分页证券集合切片横截面因子，避免跨进程重复序列化全市场5000+股。"""
    if bundle is None:
        return None
    by_entity = bundle.get("by_entity")
    if not isinstance(by_entity, Mapping):
        return dict(bundle)
    page_symbols = {
        item["source_symbol"]
        for item in page.get("candidates", ())
        if isinstance(item, Mapping) and "source_symbol" in item
    }
    sliced = dict(bundle)
    sliced["by_entity"] = {
        sym: by_entity[sym] for sym in page_symbols if sym in by_entity
    }
    return sliced


_PROFILE_SLIM_ROW_KEYS: frozenset[str] = frozenset(
    {
        "id",
        "source_symbol",
        "session_date",
        "market",
        "board",
        "source_capture_id",
        "price_coordinate",
        "bar_status",
        "bar_reason",
        "price_quality",
        "price_reason",
        "amount_quality",
        "amount_reason",
        "amount_unit_status",
        "volume_quality",
        "volume_reason",
        "volume_unit_status",
        "capture_available_at",
        "observed_started_at",
        "observed_completed_at",
        "source_clock_role",
        "source_time_quality",
        "qfq_source_capture_id",
        "qfq_coordinate_id",
        "qfq_price_coordinate",
        "qfq_bar_status",
        "qfq_bar_reason",
        "qfq_price_quality",
        "qfq_price_reason",
        "qfq_open",
        "qfq_open_quality",
        "qfq_open_reason",
        "qfq_high",
        "qfq_high_quality",
        "qfq_high_reason",
        "qfq_low",
        "qfq_low_quality",
        "qfq_low_reason",
        "qfq_close",
        "qfq_close_quality",
        "qfq_close_reason",
        "qfq_preclose",
        "qfq_preclose_quality",
        "qfq_preclose_reason",
        "qfq_amount",
        "qfq_amount_quality",
        "qfq_amount_reason",
        "qfq_volume",
        "qfq_volume_quality",
        "qfq_volume_reason",
        "qfq_tradestatus_quality",
        "qfq_tradestatus_value",
        "qfq_tradestatus_reason",
        "qfq_turn_quality",
        "qfq_turn_value",
        "qfq_turn_reason",
        "qfq_is_st_quality",
        "qfq_is_st_value",
        "qfq_is_st_reason",
        "raw_source_capture_id",
        "raw_bar_status",
        "raw_bar_reason",
        "raw_price_quality",
        "raw_price_reason",
        "raw_open",
        "raw_open_quality",
        "raw_open_reason",
        "raw_high",
        "raw_high_quality",
        "raw_high_reason",
        "raw_low",
        "raw_low_quality",
        "raw_low_reason",
        "raw_close",
        "raw_close_quality",
        "raw_close_reason",
        "raw_preclose",
        "raw_preclose_quality",
        "raw_preclose_reason",
        "raw_amount",
        "raw_amount_quality",
        "raw_amount_reason",
        "raw_volume",
        "raw_volume_quality",
        "raw_volume_reason",
        "raw_tradestatus_quality",
        "raw_tradestatus_value",
        "raw_tradestatus_reason",
        "raw_turn_quality",
        "raw_turn_value",
        "raw_turn_reason",
        "raw_is_st_quality",
        "raw_is_st_value",
        "raw_is_st_reason",
        "selected_bar_status",
        "selected_bar_reason",
        "selected_price_quality",
        "selected_price_reason",
        "selected_open",
        "selected_open_quality",
        "selected_open_reason",
        "selected_high",
        "selected_high_quality",
        "selected_high_reason",
        "selected_low",
        "selected_low_quality",
        "selected_low_reason",
        "selected_close",
        "selected_close_quality",
        "selected_close_reason",
        "selected_preclose",
        "selected_preclose_quality",
        "selected_preclose_reason",
    }
)


def _slim_profile_history_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """裁剪 Core/Profile 未使用的冗余元字段，大幅降低预读内存与跨进程 pickle 体积。"""
    if len(row) <= len(_PROFILE_SLIM_ROW_KEYS):
        return dict(row) if not isinstance(row, dict) else row
    return {k: v for k, v in row.items() if k in _PROFILE_SLIM_ROW_KEYS}


def _build_profile_page_from_histories(
    *,
    source_symbols: tuple[str, ...],
    histories: Mapping[str, Sequence[dict[str, Any]]],
    sessions: tuple[date, ...],
) -> dict[str, Any]:
    """将批量读取的历史行字典切片为与 _read_baostock_profile_page 完全同构的单页结构。"""
    candidates = []
    target_session = sessions[-1]
    session_set = set(sessions)
    target_status_counts: Counter[str] = Counter()
    for symbol in source_symbols:
        raw_rows = histories.get(symbol, ())
        rows = sorted(
            (
                _slim_profile_history_row(item)
                for item in raw_rows
                if item["session_date"] in session_set
            ),
            key=lambda item: item["session_date"],
        )
        row_dates = {item["session_date"] for item in rows}
        target_row = next(
            (item for item in rows if item["session_date"] == target_session), None
        )
        if target_row is None:
            raise PgPriceProfileError(
                "PROFILE_TARGET_RAW_MISSING", f"BaoStock QFQ分页缺少目标日{symbol}"
            )
        target_status_counts[str(target_row.get("bar_status") or "READ_FAILED")] += 1
        candidates.append(
            {
                "source_symbol": symbol,
                "market": target_row["market"],
                "board": target_row["board"],
                "history_rows": rows,
                "missing_sessions": [
                    session.isoformat()
                    for session in sessions
                    if session not in row_dates
                ],
            }
        )
    if len(candidates) != len(source_symbols):
        raise PgPriceProfileError(
            "PROFILE_BATCH_DENOMINATOR_MISMATCH", "BaoStock QFQ来源代码分页没有闭合"
        )
    return {
        "status": "AVAILABLE",
        "total_count": len(candidates),
        "version_status": "CLOSED",
        "version_row_count": len(candidates),
        "version_expected_row_count": len(candidates),
        "partition_closed": True,
        "market_filter": "ALL",
        "board_filter": "ALL",
        "session_start": sessions[0].isoformat(),
        "session_end": sessions[-1].isoformat(),
        "session_count": len(sessions),
        "offset": 0,
        "limit": len(candidates),
        "page_count": len(candidates),
        "next_offset": None,
        "candidates": candidates,
        "bar_status_counts": dict(target_status_counts),
    }


def _read_baostock_profile_page(
    config: Mapping[str, Any],
    *,
    source_symbols: tuple[str, ...],
    source_capture_id: int,
    sessions: tuple[date, ...],
    cutoff: date,
) -> dict[str, Any]:
    histories: dict[str, list[dict[str, Any]]] = {
        symbol: [] for symbol in source_symbols
    }
    offset = 0
    expected_total: int | None = None
    while True:
        batch = read_baostock_price_history_batch(
            config,
            source_symbols=source_symbols,
            sessions=sessions,
            # 短业务键下历史行按证券/日期读取；source_capture_id仅作溯源，
            # 不能截断实际窗口。Reader逐行返回各自QFQ来源身份。
            source_capture_id=None,
            price_coordinate="FORWARD_ADJUSTED",
            cutoff=cutoff,
            offset=offset,
            limit=5000,
            include_coverage=(offset == 0),
        )
        page_info = batch.get("page", {})
        total = page_info.get("total")
        next_offset = page_info.get("next_offset")
        if batch.get("status") != "AVAILABLE" or type(total) is not int:
            raise PgPriceProfileError(
                "PROFILE_SOURCE_PAGE_UNAVAILABLE", "BaoStock QFQ分页未返回完整PG读结果"
            )
        if expected_total is None:
            expected_total = total
        elif total != expected_total:
            raise PgPriceProfileError(
                "PROFILE_SOURCE_PARTITION_CHANGED", "BaoStock QFQ分页期间分母发生变化"
            )
        if any(
            item.get("coverage_status") != "COMPLETE"
            or item.get("row_count") != item.get("expected_symbol_count")
            or item.get("completed_request_count") != item.get("expected_symbol_count")
            for item in batch.get("coverage", ())
        ):
            raise PgPriceProfileError(
                "PROFILE_SOURCE_PARTITION_OPEN",
                "BaoStock QFQ来源请求或逐会话读回不完整",
            )
        for row in batch.get("rows", ()):
            symbol = row.get("source_symbol")
            if symbol not in histories:
                raise PgPriceProfileError(
                    "PROFILE_SOURCE_SYMBOL_MISMATCH", "BaoStock QFQ分页包含范围外证券"
                )
            histories[symbol].append(row)
        if next_offset is None:
            break
        if type(next_offset) is not int or next_offset <= offset:
            raise PgPriceProfileError(
                "PROFILE_SOURCE_PAGE_INVALID", "BaoStock QFQ分页游标无效"
            )
        offset = next_offset

    actual_total = sum(len(rows) for rows in histories.values())
    if expected_total is None or actual_total != expected_total:
        raise PgPriceProfileError(
            "PROFILE_SOURCE_ROW_COUNT_MISMATCH", "BaoStock QFQ历史分页行数没有闭合"
        )
    candidates = []
    target_session = sessions[-1]
    target_status_counts: Counter[str] = Counter()
    for symbol in source_symbols:
        rows = sorted(histories[symbol], key=lambda item: item["session_date"])
        # 各行保留供应方返回状态和逐坐标来源。Core按实际公式窗口比较
        # QFQ坐标捕获；闭合在单一捕获内的短窗口仍可计算，跨捕获窗口由
        # Core的逐行坐标身份降为UNKNOWN，RAW量额不受影响。
        row_dates = {item["session_date"] for item in rows}
        target_row = next(
            (item for item in rows if item["session_date"] == target_session), None
        )
        if target_row is None:
            raise PgPriceProfileError(
                "PROFILE_TARGET_RAW_MISSING", f"BaoStock QFQ分页缺少目标日{symbol}"
            )
        target_status_counts[str(target_row.get("bar_status") or "READ_FAILED")] += 1
        candidates.append(
            {
                "source_symbol": symbol,
                "market": target_row["market"],
                "board": target_row["board"],
                "history_rows": rows,
                "missing_sessions": [
                    session.isoformat()
                    for session in sessions
                    if session not in row_dates
                ],
            }
        )
    if len(candidates) != len(source_symbols):
        raise PgPriceProfileError(
            "PROFILE_BATCH_DENOMINATOR_MISMATCH", "BaoStock QFQ来源代码分页没有闭合"
        )
    return {
        "status": "AVAILABLE",
        "total_count": len(candidates),
        "version_status": "CLOSED",
        "version_row_count": len(candidates),
        "version_expected_row_count": len(candidates),
        "partition_closed": True,
        "market_filter": "ALL",
        "board_filter": "ALL",
        "session_start": sessions[0].isoformat(),
        "session_end": sessions[-1].isoformat(),
        "session_count": len(sessions),
        "offset": 0,
        "limit": len(candidates),
        "page_count": len(candidates),
        "next_offset": None,
        "bar_status_counts": dict(sorted(target_status_counts.items())),
        "candidates": candidates,
    }


DEFAULT_COMPUTE_WORKER_TIMEOUT_SECONDS = 300.0


def shutdown_process_pool_safely(
    pool: Any,
    *,
    force_terminate: bool = False,
    terminate_grace_seconds: float = 2.0,
) -> None:
    """安全回收进程池：正常完成时优雅等待，异常或无响应时取消并强收卡死子进程。"""
    if pool is None:
        return
    if not force_terminate:
        pool.shutdown(wait=True, cancel_futures=True)
        return
    raw_processes = getattr(pool, "_processes", None)
    processes = list(raw_processes.values()) if isinstance(raw_processes, dict) else []
    try:
        pool.shutdown(wait=False, cancel_futures=True)
    except Exception:  # noqa: BLE001 - 异常回收阶段优先确保子进程终止。
        pass
    for proc in processes:
        try:
            if proc is not None and proc.is_alive():
                proc.terminate()
        except Exception:  # noqa: BLE001
            pass
    for proc in processes:
        try:
            if proc is not None and proc.is_alive():
                proc.join(timeout=terminate_grace_seconds)
                if proc.is_alive():
                    proc.kill()
                    proc.join(timeout=1.0)
        except Exception:  # noqa: BLE001
            pass


def await_compute_future(
    future: Any,
    *,
    timeout_seconds: float,
    timeout_error_factory: Callable[[TimeoutError], Exception],
    broken_error_factory: Callable[[Exception], Exception],
) -> Any:
    """带有限超时等待工作进程 Future，超时或进程池崩溃时显式抛业务异常。"""
    try:
        return future.result(timeout=timeout_seconds)
    except TimeoutError as error:
        raise timeout_error_factory(error) from error
    except BrokenProcessPool as error:
        raise broken_error_factory(error) from error


def run_source_symbol_price_profile(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    research_cutoff: date,
    scope: str,
    session_count: int,
    page_size: int,
    profile_contract: dict[str, Any],
    cross_section_universe_version: str | None = None,
    cross_section_universe_capture_id: int | None = None,
    compute_pool: ProcessPoolExecutor | None = None,
    prefetched_histories: Mapping[str, Sequence[dict[str, Any]]] | None = None,
    worker_timeout_seconds: float = DEFAULT_COMPUTE_WORKER_TIMEOUT_SECONDS,
    on_changed_in_tx: Any = None,
) -> dict[str, Any]:
    """按精确Raw包和捕获读取价格，复用Core43/Profile11并保存typed画像。"""
    if scope != SOURCE_SYMBOL_PROFILE_SCOPE:
        raise PgPriceProfileError(
            "PROFILE_SCOPE_INVALID",
            "画像计算范围必须显式为SOURCE_SYMBOL_NON_PIT_PRICE_PROFILE",
        )
    if (
        type(session_count) is not int
        or not 1 <= session_count <= PG_PROFILE_MAX_HISTORY_SESSIONS
    ):
        raise PgPriceProfileError(
            "PROFILE_WINDOW_COUNT_INVALID",
            "画像历史会话数必须为正整数且不超过存储字段范围",
        )
    if type(page_size) is not int or not 1 <= page_size <= 100:
        raise PgPriceProfileError(
            "PROFILE_PAGE_SIZE_INVALID", "来源分页批大小必须在1至100之间"
        )
    field_count = sum(
        isinstance(item, dict)
        and isinstance(item.get("field_id"), str)
        and item["field_id"].startswith("core.")
        for item in profile_contract.get("field_registry", ())
    )
    profile_count = sum(
        isinstance(item, dict) and isinstance(item.get("field_id"), str)
        for item in profile_contract.get("profile_expression_registry", {}).values()
    )
    if (field_count, profile_count) != (43, 11):
        raise PgPriceProfileError(
            "PROFILE_CONTRACT_INVALID", "现役画像字段合同不是Core43/Profile11"
        )
    _validate_profile_semantics(profile_contract)
    try:
        if type(research_cutoff) is not date or research_cutoff < target_session:
            raise PgPriceProfileError(
                "PROFILE_RESEARCH_CUTOFF_INVALID", "画像研究截止日必须不早于目标会话"
            )
        resolved_target, session_dates, calendar_revision = resolve_pg_history_window(
            target_session.isoformat(), session_count
        )
        if resolved_target != target_session:
            raise PgPriceProfileError(
                "PROFILE_TARGET_NOT_TRADING_SESSION", "输入日期不是已登记官方交易会话"
            )
        source_context = read_source_version_context(
            config,
            target_session=target_session,
            # 画像按QFQ字段真实来源读取；任务级capture仅作溯源，不能替代
            # 同一业务日期现存价格事实的逐坐标来源身份。
            source_capture_id=None,
            research_cutoff=research_cutoff,
            price_coordinate="FORWARD_ADJUSTED",
        )
        target_universe = resolve_date_effective_universe(
            config,
            session_date=target_session,
            directory_capture_id=cross_section_universe_capture_id,
            research_eligible_only=False,
        )
        effective_universe_capture_id = cross_section_universe_capture_id
        if (
            target_universe.get("status") != "AVAILABLE"
            and cross_section_universe_capture_id is not None
        ):
            # 跨日增量日更补算历史日时，该日名录可能由更早合法捕获写入，按单日唯一有效名录回退解析
            target_universe = resolve_date_effective_universe(
                config,
                session_date=target_session,
                directory_capture_id=None,
                research_eligible_only=False,
            )
            effective_universe_capture_id = (
                target_universe.get("directory_capture_id")
                if target_universe.get("status") == "AVAILABLE"
                else None
            )
        if target_universe.get("status") != "AVAILABLE":
            raise PgPriceProfileError(
                "PROFILE_TARGET_UNIVERSE_UNAVAILABLE",
                "目标日有效名录不可读，不能以来源捕获代码池代替研究总体",
            )
        source_symbols = tuple(sorted(target_universe.get("members", ())))
        raw_total = len(source_symbols)
        if raw_total <= 0:
            raise PgPriceProfileError(
                "PROFILE_TARGET_UNIVERSE_EMPTY",
                "目标日有效研究总体为空",
            )
        from stock_a.storage.postgres.cross_section import (
            read_cross_section_day_bundle,
        )

        cross_section_bundle = read_cross_section_day_bundle(
            config,
            target_session=target_session,
            price_capture_id=None,
            universe_capture_id=effective_universe_capture_id,
            calendar_revision=calendar_revision,
        )
        explicit_cross_section_scope = effective_universe_capture_id is not None
        if cross_section_bundle.get("status") == "INCOMPLETE":
            raise PgPriceProfileError(
                "PROFILE_CROSS_SECTION_SCOPE_AMBIGUOUS_OR_INCOMPLETE",
                "目标日横截面有多个候选或完整性不足；画像拒绝静默套用其他总体",
            )
        if (
            explicit_cross_section_scope
            and cross_section_bundle.get("status") != "AVAILABLE"
        ):
            raise PgPriceProfileError(
                "PROFILE_CROSS_SECTION_SCOPE_NOT_FOUND",
                "指定横截面没有唯一完整事实",
            )
        if cross_section_bundle.get("status") != "AVAILABLE":
            cross_section_bundle = None

        records: list[dict[str, Any]] = []
        consumer_failures = 0
        source_status_counts: Counter[str] = Counter()
        symbol_pages = [
            source_symbols[start : start + page_size]
            for start in range(0, len(source_symbols), page_size)
        ]
        sessions_tuple = tuple(session_dates)
        cpu_count = os.cpu_count() or 1
        compute_workers = min(6, max(1, cpu_count - 2))

        if len(symbol_pages) <= 2 or (compute_workers <= 1 and compute_pool is None):
            for symbols_page in symbol_pages:
                page = _read_baostock_profile_page(
                    config,
                    source_symbols=symbols_page,
                    source_capture_id=None,
                    sessions=sessions_tuple,
                    cutoff=research_cutoff,
                )
                if page["total_count"] != len(symbols_page):
                    raise PgPriceProfileError(
                        "PROFILE_SOURCE_PARTITION_CHANGED",
                        "BaoStock QFQ来源分母发生变化",
                    )
                source_status_counts.update(page["bar_status_counts"])
                page_records, page_failures = _compute_profile_page_records(
                    page,
                    target_session=target_session,
                    session_dates=sessions_tuple,
                    profile_contract=profile_contract,
                    cross_section_bundle=cross_section_bundle,
                    source_capture_id=source_capture_id,
                    source_context=source_context,
                )
                consumer_failures += page_failures
                records.extend(page_records)
        else:
            # 按 500 股大块（11 块替代原 53 页×2=106 次短事务）先以低并发完成 PG 只读拉取，
            # 再交给多进程池并行计算，避免 8 进程满载计算与 PG 批量查询争抢 CPU 触发只读超时。
            bulk_chunks = [
                source_symbols[start : start + 250]
                for start in range(0, len(source_symbols), 250)
            ]
            read_workers = min(2, max(1, len(bulk_chunks)))

            def _fetch_bulk_chunk(
                chunk_symbols: tuple[str, ...],
            ) -> list[dict[str, Any]]:
                bulk = read_baostock_price_history_bulk(
                    config,
                    source_symbols=chunk_symbols,
                    sessions=sessions_tuple,
                    price_coordinate="FORWARD_ADJUSTED",
                    cutoff=research_cutoff,
                    chunk_size=len(chunk_symbols),
                    slim_qfq=True,
                )
                if bulk.get("status") != "AVAILABLE" or any(
                    item.get("coverage_status") != "COMPLETE"
                    or item.get("row_count") != item.get("expected_symbol_count")
                    or item.get("completed_request_count")
                    != item.get("expected_symbol_count")
                    for item in bulk.get("coverage", ())
                ):
                    raise PgPriceProfileError(
                        "PROFILE_SOURCE_PARTITION_OPEN",
                        "BaoStock QFQ来源请求或逐会话读回不完整",
                    )
                bulk_histories = bulk["rows_by_symbol"]
                return [
                    _build_profile_page_from_histories(
                        source_symbols=chunk_symbols[pos : pos + page_size],
                        histories=bulk_histories,
                        sessions=sessions_tuple,
                    )
                    for pos in range(0, len(chunk_symbols), page_size)
                ]

            use_prefetched = prefetched_histories is not None and all(
                sym in prefetched_histories for sym in source_symbols
            )

            def _iter_profile_pages():
                if use_prefetched:
                    assert prefetched_histories is not None
                    for pos in range(0, len(source_symbols), page_size):
                        page = _build_profile_page_from_histories(
                            source_symbols=source_symbols[pos : pos + page_size],
                            histories=prefetched_histories,
                            sessions=sessions_tuple,
                        )
                        source_status_counts.update(page["bar_status_counts"])
                        yield page
                else:
                    with ThreadPoolExecutor(max_workers=read_workers) as read_pool:
                        for chunk_pages in read_pool.map(
                            _fetch_bulk_chunk, bulk_chunks
                        ):
                            for page in chunk_pages:
                                source_status_counts.update(page["bar_status_counts"])
                                yield page

            # 有界背压流式提交：限制同时在途页数，避免 53 页全量堆积撑爆主进程 IPC 与内存。
            max_in_flight = max(4, compute_workers * 2)
            timeout_s = max(0.05, float(worker_timeout_seconds))

            def _await_profile_page(fut: Any) -> tuple[list[dict[str, Any]], int]:
                return await_compute_future(
                    fut,
                    timeout_seconds=timeout_s,
                    timeout_error_factory=lambda err: PgPriceProfileError(
                        "PROFILE_COMPUTE_WORKER_TIMEOUT",
                        f"Core/Profile工作进程在{timeout_s:.1f}s内无响应（target={target_session.isoformat()}）",
                    ),
                    broken_error_factory=lambda err: PgPriceProfileError(
                        "PROFILE_COMPUTE_WORKER_BROKEN",
                        f"Core/Profile工作进程异常退出（target={target_session.isoformat()}）：{err}",
                    ),
                )

            if compute_pool is not None:
                in_flight: deque[Any] = deque()
                try:
                    for page in _iter_profile_pages():
                        in_flight.append(
                            compute_pool.submit(
                                _profile_page_worker_compute_with_day,
                                (
                                    page,
                                    target_session,
                                    sessions_tuple,
                                    _slice_cross_section_bundle(
                                        cross_section_bundle, page
                                    ),
                                    source_capture_id,
                                    source_context,
                                ),
                            )
                        )
                        while len(in_flight) >= max_in_flight:
                            page_records, page_failures = _await_profile_page(
                                in_flight.popleft()
                            )
                            consumer_failures += page_failures
                            records.extend(page_records)
                    while in_flight:
                        page_records, page_failures = _await_profile_page(
                            in_flight.popleft()
                        )
                        consumer_failures += page_failures
                        records.extend(page_records)
                except Exception:
                    for pending in in_flight:
                        pending.cancel()
                    shutdown_process_pool_safely(compute_pool, force_terminate=True)
                    raise
            else:
                local_pool = ProcessPoolExecutor(
                    max_workers=compute_workers,
                    initializer=_profile_page_worker_init,
                    initargs=(
                        target_session,
                        sessions_tuple,
                        profile_contract,
                        cross_section_bundle,
                        source_capture_id,
                        source_context,
                    ),
                )
                local_pool_faulted = False
                in_flight = deque()
                try:
                    for page in _iter_profile_pages():
                        in_flight.append(
                            local_pool.submit(_profile_page_worker_compute, page)
                        )
                        while len(in_flight) >= max_in_flight:
                            page_records, page_failures = _await_profile_page(
                                in_flight.popleft()
                            )
                            consumer_failures += page_failures
                            records.extend(page_records)
                    while in_flight:
                        page_records, page_failures = _await_profile_page(
                            in_flight.popleft()
                        )
                        consumer_failures += page_failures
                        records.extend(page_records)
                except Exception:
                    local_pool_faulted = True
                    for pending in in_flight:
                        pending.cancel()
                    raise
                finally:
                    shutdown_process_pool_safely(
                        local_pool, force_terminate=local_pool_faulted
                    )
        if (
            len(records) != raw_total
            or len({item["source_symbol"] for item in records}) != raw_total
        ):
            raise PgPriceProfileError(
                "PROFILE_BATCH_DENOMINATOR_MISMATCH", "全来源代码画像未一对一闭合"
            )
        calendar_id = records[0]["history_calendar_id"] if records else ""
        if not calendar_id:
            raise PgPriceProfileError(
                "PROFILE_CALENDAR_ID_MISSING", "现役Core窗口未返回正式日历身份"
            )
        result = persist_profile_records(
            config, records, on_changed_in_tx=on_changed_in_tx
        )
        result.update(
            {
                "status": "COMPLETE_WITH_SYMBOL_FAILURES"
                if consumer_failures
                else result["status"],
                "source_candidate_count": raw_total,
                "consumer_failure_count": consumer_failures,
                "source_status_counts": dict(sorted(source_status_counts.items())),
                "scope": scope,
                "session_count": session_count,
                "session_start": session_dates[0].isoformat(),
                "session_end": session_dates[-1].isoformat(),
                "calendar_revision": calendar_revision,
                "source_context": source_context,
                "source_zip_opened": False,
                "baostock_called": False,
                "formal_universe_status": "UNKNOWN_NOT_PROVED_BY_SOURCE_SYMBOLS",
                "pit_status": "NON_PIT_RETROSPECTIVE",
            }
        )
        return result
    except (
        RawSourcePgError,
        BaoStockPriceFactsError,
        PgResearchBindingError,
        PriceProfilePgError,
        ResearchEntryError,
    ) as error:
        code = getattr(error, "code", "PG_PRICE_PROFILE_FAILED")
        cause = getattr(error, "__cause__", None)
        column_name = getattr(getattr(cause, "diag", None), "column_name", None)
        detail = f"（数据库列{column_name}）" if column_name else ""
        raise PgPriceProfileError(code, f"{error}{detail}") from error


def _exact_rational_equal(
    old_num: Any,
    old_den: Any,
    new_num: Any,
    new_den: Any,
) -> bool:
    """精确比较两个有理数分数是否数学相等（禁止字符串、浮点近似或任意容差）。"""
    old_empty = old_num is None and old_den is None
    new_empty = new_num is None and new_den is None
    if old_empty and new_empty:
        return True
    if old_num is None or old_den is None or new_num is None or new_den is None:
        return False
    try:
        old_n = Fraction(old_num)
        old_d = Fraction(old_den)
        new_n = Fraction(new_num)
        new_d = Fraction(new_den)
    except (TypeError, ValueError):
        return False
    if old_d <= 0 or new_d <= 0:
        return False
    return (old_n / old_d) == (new_n / new_d)


_RECOVERY_TRIGGER_REASON_RE = re.compile(
    r"__R20_(TRUE|FALSE|UNKNOWN)__R5_(TRUE|FALSE|UNKNOWN)$"
)


def _refresh_static_research_abs_prices_in_cursor(
    cursor: Any,
    *,
    target_day: date,
    session_dates: Sequence[date],
    clean_records: Sequence[Mapping[str, Any]],
) -> tuple[int, int]:
    """精准原地刷新受影响证券×日期的 NON_PIT 静态研究绝对价格字段。

    仅针对已通过严格比例不变量复核的 clean_records（不恢复全市场历史重算，不修改
    source_capture_id、三态、质量、原因或任何冻结 T0 证据）：
    1) source_pool_seed_day_facts：对齐 core_ma20 与 target_close 至最新前复权坐标；
    2) source_d0_scenario_day_facts：对齐 LAUNCH_CONFIRM.close_above_phc20（C[t]-PHC20）
       与 RECOVERY_TURN.trigger（R20->MA20 / R5->MA5）至最新前复权坐标。
    """
    if not clean_records:
        return 0, 0
    rec_by_sym = {
        str(rec["source_symbol"]).strip().upper(): rec
        for rec in clean_records
        if rec.get("source_symbol")
    }
    clean_syms = sorted(rec_by_sym)
    if not clean_syms:
        return 0, 0

    cursor.execute(
        """SELECT id, source_symbol,
                  core_ma20_numerator, core_ma20_denominator, core_ma20_quality,
                  target_close_numerator, target_close_denominator, target_close_quality
           FROM stock.source_pool_seed_day_facts
           WHERE target_session = %s
             AND source_symbol = ANY(%s::text[])
             AND price_coordinate = 'FORWARD_ADJUSTED'""",
        (target_day, clean_syms),
    )
    seed_rows = cursor.fetchall()
    cursor.execute(
        """SELECT id, source_symbol, scenario, history_window_start,
                  predicate_ids, predicate_states, predicate_qualities,
                  predicate_reason_codes,
                  predicate_value_numerators, predicate_value_denominators
           FROM stock.source_d0_scenario_day_facts
           WHERE target_session = %s
             AND source_symbol = ANY(%s::text[])
             AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN')
             AND price_coordinate = 'FORWARD_ADJUSTED'""",
        (target_day, clean_syms),
    )
    d0_rows = cursor.fetchall()
    if not seed_rows and not d0_rows:
        return 0, 0

    recent_sessions = list(session_dates[-25:]) if session_dates else [target_day]
    if target_day not in recent_sessions:
        recent_sessions.append(target_day)
    cursor.execute(
        """SELECT source_symbol, session_date, qfq_close
           FROM stock.source_raw_daily
           WHERE source_symbol = ANY(%s::text[])
             AND session_date = ANY(%s::date[])
             AND qfq_bar_status = 'TARGET_PRESENT'
             AND qfq_tradestatus_value = '1'
             AND qfq_close_quality = 'OBSERVED'
             AND qfq_close IS NOT NULL""",
        (clean_syms, recent_sessions),
    )
    qfq_close_map: dict[tuple[str, date], Fraction] = {}
    for sym_r, sdate_r, close_r in cursor.fetchall():
        if sym_r and type(sdate_r) is date and close_r is not None:
            qfq_close_map[(str(sym_r).strip().upper(), sdate_r)] = Fraction(
                Decimal(str(close_r))
            )

    seed_updated = 0
    for (
        row_id,
        sym_r,
        old_ma20_num,
        old_ma20_den,
        ma20_qual,
        old_close_num,
        old_close_den,
        close_qual,
    ) in seed_rows:
        sym_u = str(sym_r).strip().upper()
        rec = rec_by_sym.get(sym_u)
        if rec is None:
            continue
        new_ma20_num, new_ma20_den = old_ma20_num, old_ma20_den
        if (
            ma20_qual == "OBSERVED"
            and rec.get("ma20_quality") == "OBSERVED"
            and rec.get("ma20_exact_numerator") is not None
            and rec.get("ma20_exact_denominator") is not None
            and int(rec["ma20_exact_denominator"]) > 0
        ):
            new_ma20_num = int(rec["ma20_exact_numerator"])
            new_ma20_den = int(rec["ma20_exact_denominator"])
        new_close_num, new_close_den = old_close_num, old_close_den
        new_close = qfq_close_map.get((sym_u, target_day))
        if close_qual == "OBSERVED" and new_close is not None and new_close > 0:
            new_close_num = new_close.numerator
            new_close_den = new_close.denominator
        ma20_changed = not _exact_rational_equal(
            old_ma20_num, old_ma20_den, new_ma20_num, new_ma20_den
        )
        close_changed = not _exact_rational_equal(
            old_close_num, old_close_den, new_close_num, new_close_den
        )
        if ma20_changed or close_changed:
            cursor.execute(
                """UPDATE stock.source_pool_seed_day_facts
                   SET core_ma20_numerator = %s,
                       core_ma20_denominator = %s,
                       target_close_numerator = %s,
                       target_close_denominator = %s
                   WHERE id = %s""",
                (new_ma20_num, new_ma20_den, new_close_num, new_close_den, row_id),
            )
            seed_updated += int(cursor.rowcount or 0)

    d0_updated = 0
    for (
        row_id,
        sym_r,
        scenario,
        hw_start,
        pred_ids,
        pred_states,
        pred_quals,
        pred_reasons,
        pred_nums,
        pred_dens,
    ) in d0_rows:
        sym_u = str(sym_r).strip().upper()
        ids_list = list(pred_ids or ())
        states_list = list(pred_states or ())
        quals_list = list(pred_quals or ())
        reasons_list = list(pred_reasons or ())
        nums_list = list(pred_nums or ())
        dens_list = list(pred_dens or ())
        if not (
            len(ids_list)
            == len(states_list)
            == len(quals_list)
            == len(reasons_list)
            == len(nums_list)
            == len(dens_list)
        ):
            continue
        changed = False
        if scenario == "LAUNCH_CONFIRM" and "close_above_phc20" in ids_list:
            idx = ids_list.index("close_above_phc20")
            if (
                quals_list[idx] == "OBSERVED"
                and nums_list[idx] is not None
                and dens_list[idx] is not None
                and len(session_dates) >= 21
                and session_dates[-1] == target_day
                and session_dates[-21] == hw_start
            ):
                win21 = session_dates[-21:]
                closes21 = [qfq_close_map.get((sym_u, s_d)) for s_d in win21]
                if all(v is not None for v in closes21):
                    phc20 = max(closes21[:20])  # type: ignore[type-var]
                    cur_c = closes21[20]
                    assert cur_c is not None and phc20 is not None
                    new_diff = cur_c - phc20
                    expected_st = "TRUE" if new_diff > 0 else "FALSE"
                    if expected_st == states_list[idx] and not _exact_rational_equal(
                        nums_list[idx],
                        dens_list[idx],
                        new_diff.numerator,
                        new_diff.denominator,
                    ):
                        nums_list[idx] = Decimal(new_diff.numerator)
                        dens_list[idx] = Decimal(new_diff.denominator)
                        changed = True
        elif scenario == "RECOVERY_TURN" and "trigger" in ids_list:
            idx = ids_list.index("trigger")
            if nums_list[idx] is not None and dens_list[idx] is not None:
                m_trig = _RECOVERY_TRIGGER_REASON_RE.search(
                    str(reasons_list[idx] or "")
                )
                if (
                    m_trig is not None
                    and session_dates
                    and session_dates[-1] == target_day
                ):
                    r20_st, r5_st = m_trig.group(1), m_trig.group(2)
                    ma_len = (
                        20
                        if r20_st == "TRUE"
                        else (5 if r20_st == "FALSE" and r5_st == "TRUE" else 0)
                    )
                    if ma_len > 0 and len(session_dates) >= ma_len:
                        win_ma = session_dates[-ma_len:]
                        closes_ma = [qfq_close_map.get((sym_u, s_d)) for s_d in win_ma]
                        if all(v is not None for v in closes_ma):
                            new_ma = sum(closes_ma, Fraction(0)) / ma_len  # type: ignore[arg-type]
                            if new_ma > 0 and not _exact_rational_equal(
                                nums_list[idx],
                                dens_list[idx],
                                new_ma.numerator,
                                new_ma.denominator,
                            ):
                                nums_list[idx] = Decimal(new_ma.numerator)
                                dens_list[idx] = Decimal(new_ma.denominator)
                                changed = True
        if changed:
            norm_nums = [None if v is None else Decimal(int(v)) for v in nums_list]
            norm_dens = [None if v is None else Decimal(int(v)) for v in dens_list]
            cursor.execute(
                """UPDATE stock.source_d0_scenario_day_facts
                   SET predicate_value_numerators = %s::numeric[],
                       predicate_value_denominators = %s::numeric[]
                   WHERE id = %s""",
                (norm_nums, norm_dens, row_id),
            )
            d0_updated += int(cursor.rowcount or 0)

    return seed_updated, d0_updated


def refresh_rebased_symbol_price_profiles(
    config: Mapping[str, Any],
    *,
    research_cutoff: date,
    source_symbols: Sequence[str] | None = None,
    target_sessions: Sequence[date] | None = None,
    before_session_by_symbol: Mapping[str, date] | None = None,
    profile_contract: Mapping[str, Any] | None = None,
    on_non_proportional_drift: str = "RAISE",
    current_job_id: Any = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
    prior_deleted_sessions: Sequence[date] | set[date] | None = None,
    on_drift_invalidation_in_tx: Any = None,
) -> dict[str, Any]:
    """对已落库历史日上因纯比例除权换基导致 qfq_source_capture_id 或窗口滞后的个股画像做原地精准刷新。

    覆盖 module_session_completeness 中 CORE_PROFILE/DEFAULT 为 COMPLETE 或
    STALE(invalidated_reason='EXDIV_PURE_PROFILE_REFRESH_PENDING') 的历史日：
    复用正式 Core43/Profile11 算法按新前复权坐标重算并按 (target_session, source_symbol)
    原子 UPSERT，不触碰无关股票与未完成/非纯比例失效日期；仅当整日独立核证分母闭合、
    无任何滞后行且无非纯比例漂移时，才在同一写事务内将 EXDIV_PURE_PROFILE_REFRESH_PENDING
    安全关闭为 COMPLETE。
    """
    if on_non_proportional_drift not in {"RAISE", "REPORT"}:
        raise PgPriceProfileError(
            "PROFILE_REBASE_DRIFT_POLICY_INVALID",
            f"不支持的画像换基漂移处置策略：{on_non_proportional_drift}",
        )
    if type(research_cutoff) is not date:
        raise PgPriceProfileError(
            "PROFILE_CUTOFF_INVALID", "画像精准刷新必须提供合法research_cutoff"
        )
    sym_filter = (
        sorted(
            {
                str(s).strip().upper()
                for s in source_symbols
                if isinstance(s, str) and str(s).strip()
            }
        )
        if source_symbols is not None
        else None
    )
    if source_symbols is not None and not sym_filter:
        return {
            "status": "NO_CHANGE",
            "refreshed_rows": 0,
            "refreshed_sessions": [],
            "refreshed_symbols": [],
            "closed_stale_sessions": [],
        }
    day_filter = (
        sorted({d for d in target_sessions if type(d) is date and d <= research_cutoff})
        if target_sessions is not None
        else None
    )
    if target_sessions is not None and not day_filter:
        return {
            "status": "NO_CHANGE",
            "refreshed_rows": 0,
            "refreshed_sessions": [],
            "refreshed_symbols": [],
            "closed_stale_sessions": [],
        }

    from stock_a.storage.postgres import completeness_ledger as _prof_ledger
    from stock_a.storage.postgres.price_profiles import (
        _effective_raw_denominator_predicate,
    )

    _raw_denom_sql = _effective_raw_denominator_predicate("r")

    def _try_close_pure_profile_stale_day_in_cursor(
        cursor: Any,
        *,
        day: date,
        cal_rev: str | None,
        hist_cnt: int | None,
    ) -> bool:
        """仅当目标日处于 EXDIV_PURE_PROFILE_REFRESH_PENDING 且整日全分母无滞后时关闭为 COMPLETE。"""
        cursor.execute(
            """SELECT completeness_status, invalidated_reason, calendar_revision,
                      profile_history_session_count
               FROM stock.module_session_completeness
               WHERE module_code = 'CORE_PROFILE'
                 AND scope_key = 'DEFAULT'
                 AND target_session = %s""",
            (day,),
        )
        m_row = cursor.fetchone()
        if (
            m_row is None
            or str(m_row[0] or "") != "STALE"
            or str(m_row[1] or "") != "EXDIV_PURE_PROFILE_REFRESH_PENDING"
        ):
            return False
        cursor.execute(
            f"""WITH denom AS (
                    SELECT r.id AS raw_id, r.source_symbol, r.market, r.board,
                           r.qfq_source_capture_id
                    FROM stock.source_raw_daily r
                    WHERE r.session_date = %s
                      AND {_raw_denom_sql}
                ), prof AS (
                    SELECT p.source_symbol, p.source_raw_id, p.market, p.board,
                           p.source_capture_id, p.price_coordinate,
                           p.history_calendar_revision,
                           p.history_requested_session_count,
                           p.history_window_start, p.history_window_end
                    FROM stock.source_symbol_price_profiles p
                    WHERE p.target_session = %s
                )
                SELECT
                    (SELECT count(*)::bigint FROM denom) AS total_denom_cnt,
                    (
                        SELECT count(*)::bigint
                        FROM denom
                        WHERE qfq_source_capture_id IS NOT NULL
                    ) AS qfq_denom_cnt,
                    (SELECT count(*)::bigint FROM prof) AS stored_cnt,
                    (
                        SELECT count(*)::bigint
                        FROM prof p
                        JOIN denom d
                          ON d.source_symbol = p.source_symbol
                         AND d.raw_id = p.source_raw_id
                         AND d.market = p.market
                         AND d.board = p.board
                         AND d.qfq_source_capture_id = p.source_capture_id
                        WHERE p.price_coordinate = 'FORWARD_ADJUSTED'
                    ) AS closed_cnt,
                    (SELECT count(DISTINCT history_calendar_revision)::bigint FROM prof) AS distinct_cal_cnt,
                    (SELECT count(DISTINCT history_requested_session_count)::bigint FROM prof) AS distinct_hist_cnt,
                    (SELECT count(DISTINCT (history_window_start, history_window_end))::bigint FROM prof) AS distinct_win_cnt,
                    (SELECT min(history_calendar_revision) FROM prof) AS prof_cal_rev,
                    (SELECT min(history_requested_session_count) FROM prof) AS prof_hist_cnt""",
            (day, day),
        )
        chk = cursor.fetchone()
        total_denom_cnt = int(chk[0] or 0)
        qfq_denom_cnt = int(chk[1] or 0)
        stored_cnt = int(chk[2] or 0)
        closed_cnt = int(chk[3] or 0)
        distinct_cal_cnt = int(chk[4] or 0)
        distinct_hist_cnt = int(chk[5] or 0)
        distinct_win_cnt = int(chk[6] or 0)
        if (
            total_denom_cnt <= 0
            or qfq_denom_cnt != total_denom_cnt
            or stored_cnt != total_denom_cnt
            or closed_cnt != total_denom_cnt
            or distinct_cal_cnt != 1
            or distinct_hist_cnt != 1
            or distinct_win_cnt != 1
        ):
            return False
        eff_cal_rev = (
            cal_rev
            or (str(chk[7]) if chk[7] else None)
            or (str(m_row[2]) if m_row[2] else None)
        )
        eff_hist_cnt = (
            int(hist_cnt)
            if hist_cnt is not None
            else (
                int(chk[8])
                if chk[8] is not None
                else (int(m_row[3]) if m_row[3] is not None else None)
            )
        )
        _prof_ledger.complete_module_write_in_cursor(
            cursor,
            module_code="CORE_PROFILE",
            target_session=day,
            row_count=stored_cnt,
            expected_row_count=total_denom_cnt,
            calendar_revision=eff_cal_rev,
            profile_history_session_count=eff_hist_cnt,
        )
        return True

    from stock_a.storage.postgres import (
        data_jobs_invalidation as _profile_invalidation_pg,
    )

    acc_prior_deleted: set[date] = {
        d for d in (prior_deleted_sessions or ()) if type(d) is date
    }
    drift_invalidation_reports: list[dict[str, Any]] = []

    def _invalidate_drift_day_in_cursor(
        cursor: Any,
        *,
        day: date,
        syms_for_day: Sequence[str],
    ) -> dict[str, Any]:
        clean_syms = sorted(
            {str(s).strip().upper() for s in syms_for_day if str(s).strip()}
        )
        limit_keys = [(sym_u, day) for sym_u in clean_syms]
        inv_rep = (
            _profile_invalidation_pg.invalidate_derived_for_raw_price_changes_in_cursor(
                cursor,
                changed_sessions=[day],
                raw_changed_sessions=(),
                changed_symbols=clean_syms,
                cutoff=research_cutoff,
                current_job_id=current_job_id,
                preserve_frozen_t0_before=None,
                preserve_frozen_evidence_before=day,
                pure_proportional_ex_div_events_by_symbol=None,
                non_proportional_symbols=clean_syms,
                true_non_proportional_symbols=clean_syms,
                non_proportional_changed_sessions=[day],
                max_unconfirmed_invalidation_days=max_unconfirmed_invalidation_days,
                confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                prior_deleted_sessions=acc_prior_deleted or None,
                limit_qfq_changed_keys=limit_keys or None,
            )
        )
        if callable(on_drift_invalidation_in_tx):
            on_drift_invalidation_in_tx(cursor, day, clean_syms)
        for s_item in inv_rep.get("actual_deleted_historical_sessions") or ():
            try:
                d_item = (
                    s_item if type(s_item) is date else date.fromisoformat(str(s_item))
                )
            except ValueError:
                continue
            if d_item != research_cutoff:
                acc_prior_deleted.add(d_item)
        return inv_rep

    with _raw_pg_transaction(config, write=False, statement_timeout_ms=45000) as (
        _conn,
        cursor,
        _scope,
    ):
        cursor.execute(
            f"""SELECT p.target_session, p.source_symbol, p.history_requested_session_count
               FROM stock.source_symbol_price_profiles p
               JOIN stock.source_raw_daily r
                 ON r.session_date = p.target_session
                AND r.source_symbol = p.source_symbol
               WHERE p.target_session <= %s
                 AND p.price_coordinate = 'FORWARD_ADJUSTED'
                 AND r.qfq_source_capture_id IS NOT NULL
                 AND {_raw_denom_sql}
                 AND (
                     p.source_capture_id IS DISTINCT FROM r.qfq_source_capture_id
                     OR p.source_raw_id IS DISTINCT FROM r.id
                     OR p.market IS DISTINCT FROM r.market
                     OR p.board IS DISTINCT FROM r.board
                 )
                 AND EXISTS (
                     SELECT 1 FROM stock.module_session_completeness m
                     WHERE m.module_code = 'CORE_PROFILE'
                       AND m.scope_key = 'DEFAULT'
                       AND m.target_session = p.target_session
                       AND (
                           m.completeness_status = 'COMPLETE'
                           OR (
                               m.completeness_status = 'STALE'
                               AND m.invalidated_reason IN (
                                   'EXDIV_PURE_PROFILE_REFRESH_PENDING',
                                   'EXDIV_PROFILE_DRIFT_DETECTED'
                               )
                           )
                       )
                 )
                 AND (%s::date[] IS NULL OR p.target_session = ANY(%s::date[]))
                 AND (%s::text[] IS NULL OR p.source_symbol = ANY(%s::text[]))
               ORDER BY p.target_session, p.source_symbol""",
            (research_cutoff, day_filter, day_filter, sym_filter, sym_filter),
        )
        mismatched = cursor.fetchall()
        pending_stale_days: list[date] = []
        legacy_drift_stale_days: list[date] = []
        if sym_filter is None:
            cursor.execute(
                """SELECT target_session, invalidated_reason
                   FROM stock.module_session_completeness
                   WHERE module_code = 'CORE_PROFILE'
                     AND scope_key = 'DEFAULT'
                     AND completeness_status = 'STALE'
                     AND invalidated_reason IN (
                         'EXDIV_PURE_PROFILE_REFRESH_PENDING',
                         'EXDIV_PROFILE_DRIFT_DETECTED'
                     )
                     AND target_session <= %s
                     AND (%s::date[] IS NULL OR target_session = ANY(%s::date[]))
                   ORDER BY target_session""",
                (research_cutoff, day_filter, day_filter),
            )
            for row in cursor.fetchall():
                if type(row[0]) is not date:
                    continue
                if str(row[1] or "") == "EXDIV_PROFILE_DRIFT_DETECTED":
                    legacy_drift_stale_days.append(row[0])
                else:
                    pending_stale_days.append(row[0])

    before_by_sym: dict[str, date] = {}
    if isinstance(before_session_by_symbol, Mapping):
        for raw_s, raw_d in before_session_by_symbol.items():
            if isinstance(raw_s, str) and raw_s.strip() and type(raw_d) is date:
                before_by_sym[raw_s.strip().upper()] = raw_d

    closed_stale_sessions: set[date] = set()
    if before_by_sym and mismatched:
        mismatched = [
            row
            for row in mismatched
            if str(row[1]).strip().upper() not in before_by_sym
            or row[0] < before_by_sym[str(row[1]).strip().upper()]
        ]

    if not mismatched:
        # 兜底恢复：
        # 1) 若上次刷新写完行但关闭 STALE 前中断，整日核证无滞后时直接安全关闭；
        # 2) 若 PG 中残留历史 EXDIV_PROFILE_DRIFT_DETECTED（旧跨事务中断），同事务按合法业务范围补齐下游失效。
        recovered_drift_entries: list[dict[str, Any]] = []
        if pending_stale_days or legacy_drift_stale_days:
            with _raw_pg_transaction(
                config, write=True, statement_timeout_ms=60000
            ) as (
                _conn,
                cursor,
                _scope,
            ):
                for p_day in pending_stale_days:
                    if _try_close_pure_profile_stale_day_in_cursor(
                        cursor, day=p_day, cal_rev=None, hist_cnt=None
                    ):
                        closed_stale_sessions.add(p_day)
                for l_day in legacy_drift_stale_days:
                    cursor.execute(
                        f"""SELECT r.source_symbol
                            FROM stock.source_raw_daily r
                            WHERE r.session_date = %s
                              AND r.qfq_source_capture_id IS NOT NULL
                              AND {_raw_denom_sql}
                            ORDER BY r.source_symbol""",
                        (l_day,),
                    )
                    l_syms = [
                        str(r[0]).strip().upper() for r in cursor.fetchall() if r[0]
                    ]
                    if l_syms:
                        inv_rep = _invalidate_drift_day_in_cursor(
                            cursor, day=l_day, syms_for_day=l_syms
                        )
                        drift_invalidation_reports.append(inv_rep)
                        for s_u in l_syms:
                            recovered_drift_entries.append(
                                {
                                    "target_session": l_day.isoformat(),
                                    "source_symbol": s_u,
                                    "drifted_cols": [
                                        "LEGACY_EXDIV_PROFILE_DRIFT_DETECTED"
                                    ],
                                }
                            )
            if closed_stale_sessions or drift_invalidation_reports:
                clear_profile_snapshots_cache()
        unclosed_pending = sorted(
            d.isoformat() for d in pending_stale_days if d not in closed_stale_sessions
        )
        drifted_sessions = sorted(
            {e["target_session"] for e in recovered_drift_entries}
        )
        drifted_symbols = sorted({e["source_symbol"] for e in recovered_drift_entries})
        if recovered_drift_entries:
            early_status = (
                "PARTIAL_DRIFT_DETECTED" if closed_stale_sessions else "DRIFT_DETECTED"
            )
        elif closed_stale_sessions:
            early_status = "REFRESHED"
        else:
            early_status = "NO_CHANGE"
        return {
            "status": early_status,
            "refreshed_rows": 0,
            "refreshed_sessions": [],
            "refreshed_symbols": [],
            "closed_stale_sessions": sorted(
                d.isoformat() for d in closed_stale_sessions
            ),
            "unclosed_pending_stale_sessions": unclosed_pending,
            "drifted_entries": recovered_drift_entries,
            "drifted_sessions": drifted_sessions,
            "drifted_symbols": drifted_symbols,
            "drift_invalidation_reports": drift_invalidation_reports,
        }

    if profile_contract is None:
        from stock_a.contracts import load_price_profile_contract

        contract_doc = load_price_profile_contract(
            _resolve_config_root(config)
        ).document
    else:
        contract_doc = dict(profile_contract)
    _validate_profile_semantics(contract_doc)
    allowed_enums = _allowed_profile_enum_values(str(_resolve_config_root(config)))

    from stock_a.storage.postgres.cross_section import read_cross_section_day_bundle

    grouped: dict[tuple[date, int], list[str]] = {}
    for target_day, sym, hist_cnt in mismatched:
        grouped.setdefault((target_day, int(hist_cnt)), []).append(str(sym))

    refreshed_rows = 0
    static_seed_refreshed_rows = 0
    static_d0_refreshed_rows = 0
    refreshed_sessions: set[date] = set()
    refreshed_symbols: set[str] = set()
    drifted_entries: list[dict[str, Any]] = []
    # 严格比例不变量护栏：
    # 1) 12 个无量纲价格比率 + 原始未复权量额指标：纯比例 k > 0 下质量与精确有理数值严格不变；
    # 2) 身份/停牌/窗口状态、6 个绝对价格型指标质量、布尔 price_damage 及 11 维 profile_* 标签严格不变。
    _exact_rational_fields = (
        "ret1",
        "ret5",
        "ret20",
        "clv",
        "pos60",
        "bias20_atr",
        "ma_slope20_atr",
        "liquidity_mean20",
        "amount_ratio5",
        "amount_ratio20",
        "volume_ratio5",
        "volume_ratio20",
    )
    _scalar_invariant_cols = (
        "listing_status",
        "suspension_status",
        "target_bar_status",
        "target_price_quality",
        "price_window_usable",
        "price_window_status",
        "history_actual_price_bar_count",
        "ma20_window_valid_bar_count",
        "atr20_window_valid_bar_count",
        "amount_unit_status",
        "volume_unit_status",
        "ma5_quality",
        "ma10_quality",
        "ma20_quality",
        "ma60_quality",
        "atr20_quality",
        "prior_high20_quality",
        "price_damage",
        "price_damage_quality",
        *(f"{f}_quality" for f in _exact_rational_fields),
    )
    _array_invariant_cols = (
        "profile_field_ids",
        "profile_statuses",
        "profile_qualities",
        "profile_values",
    )
    _rational_pair_cols = tuple(
        col
        for f in _exact_rational_fields
        for col in (f"{f}_exact_numerator", f"{f}_exact_denominator")
    )
    _select_cols = (
        *_scalar_invariant_cols,
        *_array_invariant_cols,
        *_rational_pair_cols,
    )
    _col_idx = {name: i for i, name in enumerate(_select_cols)}

    for (target_day, hist_count), syms in sorted(grouped.items()):
        resolved_target, session_dates, calendar_revision = resolve_pg_history_window(
            target_day.isoformat(), hist_count
        )
        if resolved_target != target_day:
            raise PgPriceProfileError(
                "PROFILE_TARGET_NOT_TRADING_SESSION",
                f"画像精准刷新目标日{target_day.isoformat()}不是已登记官方交易会话",
            )
        source_context = read_source_version_context(
            config,
            target_session=target_day,
            source_capture_id=None,
            research_cutoff=research_cutoff,
            price_coordinate="FORWARD_ADJUSTED",
        )
        target_universe = resolve_date_effective_universe(
            config,
            session_date=target_day,
            directory_capture_id=None,
            research_eligible_only=False,
        )
        effective_universe_capture_id = (
            target_universe.get("directory_capture_id")
            if target_universe.get("status") == "AVAILABLE"
            else None
        )
        cross_section_bundle = read_cross_section_day_bundle(
            config,
            target_session=target_day,
            price_capture_id=None,
            universe_capture_id=effective_universe_capture_id,
            calendar_revision=calendar_revision,
        )
        if cross_section_bundle.get("status") != "AVAILABLE":
            cross_section_bundle = None

        sessions_tuple = tuple(session_dates)
        day_records: list[dict[str, Any]] = []
        for offset in range(0, len(syms), 100):
            chunk_syms = tuple(syms[offset : offset + 100])
            page = _read_baostock_profile_page(
                config,
                source_symbols=chunk_syms,
                source_capture_id=None,
                sessions=sessions_tuple,
                cutoff=research_cutoff,
            )
            page_records, page_failures = _compute_profile_page_records(
                page,
                target_session=target_day,
                session_dates=session_dates,
                profile_contract=contract_doc,
                cross_section_bundle=cross_section_bundle,
                source_capture_id=None,
                source_context=source_context,
            )
            if page_failures > 0 or len(page_records) != len(chunk_syms):
                raise PgPriceProfileError(
                    "PROFILE_REBASE_REFRESH_INCOMPLETE",
                    f"除权换基历史画像刷新({target_day.isoformat()})存在未闭合记录："
                    f"expected={len(chunk_syms)}, actual={len(page_records)}, failures={page_failures}",
                )
            day_records.extend(page_records)

        with _raw_pg_transaction(config, write=True, statement_timeout_ms=60000) as (
            _conn,
            cursor,
            _scope,
        ):
            cursor.execute(
                f"SELECT source_symbol, {', '.join(_select_cols)} "
                "FROM stock.source_symbol_price_profiles "
                "WHERE target_session = %s AND source_symbol = ANY(%s::text[])",
                (target_day, syms),
            )
            existing_invariants = {str(r[0]): r[1:] for r in cursor.fetchall()}
            clean_records: list[dict[str, Any]] = []
            day_drifted = False
            day_drifted_syms: list[str] = []
            for rec in day_records:
                rec_sym = str(rec["source_symbol"])
                old_vals = existing_invariants.get(rec_sym)
                if old_vals is None:
                    raise PgPriceProfileError(
                        "PROFILE_REBASE_REFRESH_ROW_MISSING",
                        f"除权换基历史画像刷新({target_day.isoformat()},{rec_sym})目标原行不存在，拒绝静默补写。",
                    )
                drifted_cols: list[str] = []
                for col_name in _scalar_invariant_cols:
                    if old_vals[_col_idx[col_name]] != rec.get(col_name):
                        drifted_cols.append(col_name)
                for col_name in _array_invariant_cols:
                    old_arr = old_vals[_col_idx[col_name]]
                    new_arr = rec.get(col_name)
                    if tuple(old_arr or ()) != tuple(new_arr or ()):
                        drifted_cols.append(col_name)
                for field_name in _exact_rational_fields:
                    old_num = old_vals[_col_idx[f"{field_name}_exact_numerator"]]
                    old_den = old_vals[_col_idx[f"{field_name}_exact_denominator"]]
                    new_num = rec.get(f"{field_name}_exact_numerator")
                    new_den = rec.get(f"{field_name}_exact_denominator")
                    if not _exact_rational_equal(old_num, old_den, new_num, new_den):
                        drifted_cols.append(f"{field_name}_exact")
                if drifted_cols:
                    if on_non_proportional_drift == "RAISE":
                        raise PgPriceProfileError(
                            "PROFILE_REBASE_REFRESH_NON_PROPORTIONAL_DRIFT",
                            f"除权换基历史画像刷新({target_day.isoformat()},{rec_sym})检测到非纯比例实质变化"
                            f"（变更列={','.join(drifted_cols[:6])}），拒绝静默原地覆写。",
                        )
                    day_drifted = True
                    day_drifted_syms.append(rec_sym)
                    drifted_entries.append(
                        {
                            "target_session": target_day.isoformat(),
                            "source_symbol": rec_sym,
                            "drifted_cols": drifted_cols,
                        }
                    )
                    continue
                clean_records.append(rec)
            if clean_records:
                updated_syms = insert_profile_records_in_transaction(
                    cursor,
                    clean_records,
                    allowed_enums=allowed_enums,
                )
                if len(updated_syms) != len(clean_records):
                    raise PgPriceProfileError(
                        "PROFILE_REBASE_REFRESH_WRITE_MISMATCH",
                        f"除权换基历史画像写入行数不一致({target_day.isoformat()})："
                        f"expected={len(clean_records)}, updated={len(updated_syms)}",
                    )
                refreshed_rows += len(updated_syms)
                refreshed_sessions.add(target_day)
                refreshed_symbols.update(updated_syms)
                s_upd, d_upd = _refresh_static_research_abs_prices_in_cursor(
                    cursor,
                    target_day=target_day,
                    session_dates=session_dates,
                    clean_records=clean_records,
                )
                static_seed_refreshed_rows += s_upd
                static_d0_refreshed_rows += d_upd
            if day_drifted:
                # S04-P0：在同一写事务内直接调用现役非比例失效函数，将 CORE_PROFILE（无论原
                # COMPLETE 或 STALE）及全部必要下游原子标为 STALE(UPSTREAM_SOURCE_CHANGED)，
                # 彻底消除“漂移已落库、下游未失效”的跨事务中断窗口，重启后直接由 PG 状态恢复。
                inv_rep = _invalidate_drift_day_in_cursor(
                    cursor,
                    day=target_day,
                    syms_for_day=day_drifted_syms,
                )
                drift_invalidation_reports.append(inv_rep)
            elif clean_records:
                if _try_close_pure_profile_stale_day_in_cursor(
                    cursor,
                    day=target_day,
                    cal_rev=calendar_revision,
                    hist_cnt=hist_count,
                ):
                    closed_stale_sessions.add(target_day)

    handled_drift_days = {
        date.fromisoformat(e["target_session"]) for e in drifted_entries
    }
    remaining_legacy_drift = [
        d for d in legacy_drift_stale_days if d not in handled_drift_days
    ]
    if remaining_legacy_drift:
        with _raw_pg_transaction(config, write=True, statement_timeout_ms=60000) as (
            _conn,
            cursor,
            _scope,
        ):
            for l_day in remaining_legacy_drift:
                cursor.execute(
                    f"""SELECT r.source_symbol
                        FROM stock.source_raw_daily r
                        WHERE r.session_date = %s
                          AND r.qfq_source_capture_id IS NOT NULL
                          AND {_raw_denom_sql}
                        ORDER BY r.source_symbol""",
                    (l_day,),
                )
                l_syms = [str(r[0]).strip().upper() for r in cursor.fetchall() if r[0]]
                if l_syms:
                    inv_rep = _invalidate_drift_day_in_cursor(
                        cursor, day=l_day, syms_for_day=l_syms
                    )
                    drift_invalidation_reports.append(inv_rep)
                    for s_u in l_syms:
                        drifted_entries.append(
                            {
                                "target_session": l_day.isoformat(),
                                "source_symbol": s_u,
                                "drifted_cols": ["LEGACY_EXDIV_PROFILE_DRIFT_DETECTED"],
                            }
                        )

    if pending_stale_days:
        remaining_pending = [
            d
            for d in pending_stale_days
            if d not in closed_stale_sessions
            and d.isoformat() not in {e["target_session"] for e in drifted_entries}
        ]
        if remaining_pending:
            with _raw_pg_transaction(
                config, write=True, statement_timeout_ms=45000
            ) as (
                _conn,
                cursor,
                _scope,
            ):
                for p_day in remaining_pending:
                    if _try_close_pure_profile_stale_day_in_cursor(
                        cursor, day=p_day, cal_rev=None, hist_cnt=None
                    ):
                        closed_stale_sessions.add(p_day)

    unclosed_pending_stale_sessions = sorted(
        d.isoformat()
        for d in pending_stale_days
        if d not in closed_stale_sessions
        and d.isoformat() not in {e["target_session"] for e in drifted_entries}
    )

    if refreshed_rows > 0 or closed_stale_sessions or drift_invalidation_reports:
        clear_profile_snapshots_cache()
    drifted_sessions = sorted({e["target_session"] for e in drifted_entries})
    drifted_symbols = sorted({e["source_symbol"] for e in drifted_entries})
    if drifted_entries:
        status = (
            "PARTIAL_DRIFT_DETECTED"
            if (refreshed_rows > 0 or closed_stale_sessions)
            else "DRIFT_DETECTED"
        )
    elif refreshed_rows > 0 or closed_stale_sessions:
        status = "REFRESHED"
    else:
        status = "NO_CHANGE"
    return {
        "status": status,
        "refreshed_rows": refreshed_rows,
        "static_seed_refreshed_rows": static_seed_refreshed_rows,
        "static_d0_refreshed_rows": static_d0_refreshed_rows,
        "refreshed_sessions": sorted(d.isoformat() for d in refreshed_sessions),
        "refreshed_symbols": sorted(refreshed_symbols),
        "closed_stale_sessions": sorted(d.isoformat() for d in closed_stale_sessions),
        "unclosed_pending_stale_sessions": unclosed_pending_stale_sessions,
        "drifted_entries": drifted_entries,
        "drifted_sessions": drifted_sessions,
        "drifted_symbols": drifted_symbols,
        "drift_invalidation_reports": drift_invalidation_reports,
    }


def clear_profile_snapshots_cache() -> None:
    """进程级画像快照目录缓存已移除，保留无副作用兼容入口。"""
    return None


def source_symbol_price_profile_snapshots(
    config: Mapping[str, Any], *, max_target_session: date
) -> dict[str, Any]:
    if type(max_target_session) is not date:
        raise PgPriceProfileError(
            "PROFILE_CUTOFF_INVALID", "Profile快照目录必须提供合法max_target_session"
        )
    try:
        return list_profile_snapshots(config, max_target_session=max_target_session)
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_READ_FAILED"), str(error)
        ) from error


def query_source_symbol_price_profiles(
    config: Mapping[str, Any],
    **kwargs: Any,
) -> dict[str, Any]:
    try:
        return read_profile_page(config, **kwargs)
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_READ_FAILED"), str(error)
        ) from error


def read_source_symbol_price_profile_observation(
    config: Mapping[str, Any],
    profile_contract: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    research_cutoff: date | None = None,
    history_session_count: int | None = None,
    profile_revision: str | None = None,
) -> dict[str, Any]:
    """按Raw捕获、来源包和现存画像修订投影已保存Core/Profile画像及质量。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        return {
            "status": "NOT_COMPUTED",
            "reason_code": "RAW_SOURCE_VERSION_UNAVAILABLE",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "database_write": False,
            "ddl_executed": False,
        }
    try:
        _validate_profile_semantics(profile_contract)
        observation = read_source_profile_observability(
            config,
            target_session=target_session,
            source_capture_id=source_capture_id,
            research_cutoff=research_cutoff,
            current_profile_revision=_PROFILE_REVISION,
            current_producer_version=_PRODUCER_SEMANTICS_VERSION,
            history_session_count=history_session_count,
            requested_profile_revision=profile_revision,
        )
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_OBSERVATION_READ_FAILED"), str(error)
        ) from error

    core_registry = profile_contract.get("field_registry", ())
    profile_registry = profile_contract.get("profile_expression_registry", {})
    observation["contract_field_counts"] = {
        "core43_registered_fields": sum(
            1
            for item in core_registry
            if isinstance(item, Mapping)
            and isinstance(item.get("field_id"), str)
            and item["field_id"].startswith("core.")
        )
        if isinstance(core_registry, (list, tuple))
        else 0,
        "stored_core_quality_fields": len(_CORE_FIELDS) + len(_CORE_BOOLEAN_FIELDS),
        "profile11_registered_fields": len(profile_registry)
        if isinstance(profile_registry, Mapping)
        else 0,
    }
    observation["contract_field_counts"]["core43_all_fields_persisted"] = (
        observation["contract_field_counts"]["core43_registered_fields"]
        == observation["contract_field_counts"]["stored_core_quality_fields"]
    )
    selected = observation.get("selected_revision")
    selected_rows = (
        int(selected.get("stored_rows", 0)) if isinstance(selected, Mapping) else 0
    )
    core_totals: dict[str, int] = {}
    for row in observation.get("core_quality_rows", ()):
        field_id = str(row["field_id"])
        if row.get("quality") in {"OBSERVED", "UNKNOWN", "NOT_APPLICABLE"}:
            core_totals[field_id] = core_totals.get(field_id, 0) + int(row["row_count"])
    profile_totals: dict[str, int] = {}
    for row in observation.get("profile_quality_rows", ()):
        field_id = str(row["field_id"])
        profile_totals[field_id] = profile_totals.get(field_id, 0) + int(
            row["row_count"]
        )
    expected_profile_ids = (
        {
            item["field_id"]
            for item in profile_registry.values()
            if isinstance(item, Mapping) and isinstance(item.get("field_id"), str)
        }
        if isinstance(profile_registry, Mapping)
        else set()
    )
    observation["quality_field_denominators"] = {
        "core_field_rows": core_totals,
        "profile_field_rows": profile_totals,
        "all_stored_fields_closed": bool(
            selected_rows
            and all(
                core_totals.get(field_id) == selected_rows
                for field_id in (*_CORE_FIELDS, *_CORE_BOOLEAN_FIELDS)
            )
            and expected_profile_ids == set(profile_totals)
            and all(
                profile_totals.get(field_id) == selected_rows
                for field_id in expected_profile_ids
            )
        ),
    }
    if isinstance(selected, Mapping):
        observation["history_window"] = {
            "records_complete_rows": selected["history_records_complete_rows"],
            "eligible_24_session_rows": selected["history_24_session_eligible_rows"],
            "requested_24_plus_rows": selected["history_requested_24_plus_rows"],
            "requested_sessions_min": selected["min_history_requested_sessions"],
            "requested_sessions_max": selected["max_history_requested_sessions"],
            "stored_sessions_min": selected["min_history_stored_sessions"],
            "stored_sessions_max": selected["max_history_stored_sessions"],
            "price_window_usable_rows": selected["price_window_usable_rows"],
        }
    else:
        observation["history_window"] = {
            "records_complete_rows": 0,
            "eligible_24_session_rows": 0,
            "requested_24_plus_rows": 0,
            "requested_sessions_min": None,
            "requested_sessions_max": None,
            "stored_sessions_min": None,
            "stored_sessions_max": None,
            "price_window_usable_rows": 0,
        }
    return observation


def _profile_session_relation(
    before: Mapping[str, Any], after: Mapping[str, Any]
) -> dict[str, Any]:
    before_session = before["target_session"]
    after_session = after["target_session"]
    before_date = (
        before_session
        if isinstance(before_session, date)
        else date.fromisoformat(str(before_session))
    )
    after_date = (
        after_session
        if isinstance(after_session, date)
        else date.fromisoformat(str(after_session))
    )
    relation = {
        "status": "UNKNOWN",
        "before_session": before_session.isoformat()
        if isinstance(before_session, date)
        else str(before_session),
        "after_session": after_session.isoformat()
        if isinstance(after_session, date)
        else str(after_session),
        "calendar_id": None,
        "calendar_revision": None,
        "reason": "OFFICIAL_SESSION_ADJACENCY_NOT_PROVEN",
    }
    if not _profile_calendar_revisions_compatible(before, after):
        return relation
    try:
        payload, _metadata, revision, sessions = _load_calendar(after_date)
    except ResearchEntryError:
        return relation
    if (
        payload.get("calendar_id") != before.get("history_calendar_id")
        or not _snapshot_calendar_matches_revision_chain(before, revision)
        or not _snapshot_calendar_matches_revision_chain(after, revision)
        or not _profile_window_matches_sessions(before, sessions, before_date)
        or not _profile_window_matches_sessions(after, sessions, after_date)
    ):
        relation["reason"] = "PROFILE_CALENDAR_OR_WINDOW_MISMATCH"
        return relation
    relation.update(
        {
            "calendar_id": payload["calendar_id"],
            "calendar_revision": revision,
            "reason": None,
        }
    )
    before_index = next(
        (
            index
            for index, day in enumerate(sessions)
            if day == before_date or day.isoformat() == before_date.isoformat()
        ),
        None,
    )
    after_index = next(
        (
            index
            for index, day in enumerate(sessions)
            if day == after_date or day.isoformat() == after_date.isoformat()
        ),
        None,
    )
    if before_index is None or after_index is None:
        relation["reason"] = "SESSION_NOT_IN_PROFILE_CALENDAR"
    else:
        relation["status"] = (
            "CONSECUTIVE_OFFICIAL_SESSIONS"
            if after_index == before_index + 1
            else "NONCONSECUTIVE_OFFICIAL_SESSIONS"
        )
    return relation


def _calendar_revision_map(value: Any) -> dict[int, str] | None:
    if not isinstance(value, str) or not value:
        return None
    revisions: dict[int, str] = {}
    for component in value.split("+"):
        year, separator, revision = component.partition(":")
        if (
            not separator
            or re.fullmatch(r"[0-9]{4}", year) is None
            or not revision
            or int(year) in revisions
        ):
            return None
        revisions[int(year)] = revision
    return revisions


def _snapshot_calendar_window_years(
    snapshot: Mapping[str, Any],
) -> set[int] | None:
    start = snapshot.get("window_start") or snapshot.get("history_window_start")
    end = snapshot.get("window_end") or snapshot.get("history_window_end")
    try:
        start_date = (
            start.date()
            if isinstance(start, datetime)
            else start
            if isinstance(start, date)
            else date.fromisoformat(str(start))
        )
        end_date = (
            end.date()
            if isinstance(end, datetime)
            else end
            if isinstance(end, date)
            else date.fromisoformat(str(end))
        )
    except (TypeError, ValueError):
        return None
    if start_date > end_date:
        return None
    return set(range(start_date.year, end_date.year + 1))


def _snapshot_calendar_matches_revision_chain(
    snapshot: Mapping[str, Any], revision_chain: Any
) -> bool:
    snapshot_years = _snapshot_calendar_window_years(snapshot)
    snapshot_revisions = _calendar_revision_map(
        snapshot.get("history_calendar_revision")
    )
    expected_revisions = _calendar_revision_map(revision_chain)
    return bool(
        snapshot_years
        and snapshot_revisions
        and expected_revisions
        and all(
            year in snapshot_revisions
            and year in expected_revisions
            and snapshot_revisions[year] == expected_revisions[year]
            for year in snapshot_years
        )
    )


def _profile_calendar_revisions_compatible(
    before: Mapping[str, Any], after: Mapping[str, Any]
) -> bool:
    calendar_id = before.get("history_calendar_id")
    before_count = before.get("history_session_count")
    after_count = after.get("history_session_count")
    if (
        not isinstance(calendar_id, str)
        or not calendar_id
        or calendar_id != after.get("history_calendar_id")
        or type(before_count) is not int
        or before_count <= 0
        or before_count != after_count
    ):
        return False
    before_years = _snapshot_calendar_window_years(before)
    after_years = _snapshot_calendar_window_years(after)
    before_revisions = _calendar_revision_map(before.get("history_calendar_revision"))
    after_revisions = _calendar_revision_map(after.get("history_calendar_revision"))
    if (
        not before_years
        or not after_years
        or not before_revisions
        or not after_revisions
    ):
        return False
    if not before_years.issubset(before_revisions) or not after_years.issubset(
        after_revisions
    ):
        return False
    shared_years = before_years & after_years
    return bool(shared_years) and all(
        before_revisions[year] == after_revisions[year] for year in shared_years
    )


def _profile_window_matches_sessions(
    snapshot: Mapping[str, Any],
    sessions: Sequence[date],
    target_session: date,
) -> bool:
    try:
        start_value = snapshot.get("window_start")
        end_value = snapshot.get("window_end")
        start = (
            start_value.date()
            if isinstance(start_value, datetime)
            else start_value
            if isinstance(start_value, date)
            else date.fromisoformat(str(start_value))
        )
        end = (
            end_value.date()
            if isinstance(end_value, datetime)
            else end_value
            if isinstance(end_value, date)
            else date.fromisoformat(str(end_value))
        )
    except (TypeError, ValueError):
        return False
    if end != target_session:
        return False
    selected = tuple(day for day in sessions if start <= day <= end)
    return bool(
        selected
        and selected[0] == start
        and selected[-1] == end
        and len(selected) == snapshot.get("history_session_count")
    )


def query_source_symbol_price_profile_pair(
    config: Mapping[str, Any], **kwargs: Any
) -> dict[str, Any]:
    try:
        result = read_profile_pair(config, **kwargs)
        result["session_relation"] = _profile_session_relation(
            result["before_snapshot"], result["after_snapshot"]
        )
        return result
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_PAIR_READ_FAILED"), str(error)
        ) from error


def query_source_symbol_price_profile_breadth(
    config: Mapping[str, Any], **kwargs: Any
) -> dict[str, Any]:
    try:
        result = read_profile_breadth(config, **kwargs)
        result["session_relation"] = _profile_session_relation(
            result["before_snapshot"], result["after_snapshot"]
        )
        return result
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_BREADTH_READ_FAILED"), str(error)
        ) from error


def query_source_symbol_price_profile_breadth_members(
    config: Mapping[str, Any], **kwargs: Any
) -> dict[str, Any]:
    try:
        result = read_profile_breadth_members(config, **kwargs)
        result["session_relation"] = _profile_session_relation(
            result["before_snapshot"], result["after_snapshot"]
        )
        return result
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_BREADTH_MEMBERS_READ_FAILED"), str(error)
        ) from error


def query_source_symbol_price_profile_changes(
    config: Mapping[str, Any], **kwargs: Any
) -> dict[str, Any]:
    try:
        result = read_profile_change_page(config, **kwargs)
        before = result["before_snapshot"]
        after = result["after_snapshot"]
        result["session_relation"] = _profile_session_relation(before, after)
        return result
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_CHANGE_READ_FAILED"), str(error)
        ) from error


def query_source_symbol_price_profile_relation_screen(
    config: Mapping[str, Any], **kwargs: Any
) -> dict[str, Any]:
    try:
        result = read_profile_relation_screen(config, **kwargs)
        result["session_relation"] = _profile_session_relation(
            result["before_snapshot"], result["after_snapshot"]
        )
        result["research_mode"] = "SOURCE_SYMBOL_NON_PIT_QFQ_PRICE_RELATION_SCREEN"
        result["formal_listing_universe"] = "UNKNOWN_NOT_CONNECTED"
        return result
    except (RawSourcePgError, PriceProfilePgError) as error:
        raise PgPriceProfileError(
            getattr(error, "code", "PROFILE_RELATION_SCREEN_READ_FAILED"), str(error)
        ) from error
