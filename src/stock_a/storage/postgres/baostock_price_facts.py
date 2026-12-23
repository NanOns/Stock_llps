"""BaoStock双坐标日线、捕获请求及代码名称的唯一PostgreSQL读写边界。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
import json
from typing import Any
from uuid import UUID

from stock_a.domain import FieldValue
from stock_a.sources.baostock.daily import (
    RETRYABLE_INVALID_RESPONSE_CODES,
    BaoUnitContract,
)
from stock_a.sources.baostock.identity import (
    classify_baostock_board,
    normalize_baostock_symbol,
)

from . import completeness_ledger, source_raw
from .fundamental import persist_raw_valuations
from .typed import _finite_decimal


RAW_COORDINATE = "RAW_UNADJUSTED"
QFQ_COORDINATE = "FORWARD_ADJUSTED"
_COORDINATE_FLAGS = {RAW_COORDINATE: "3", QFQ_COORDINATE: "2"}
_NON_PIT_CLOCK_ROLE = "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
_NAME_PARSER_CONTRACT = "BAOSTOCK_QUERY_STOCK_BASIC/R1"
_NAME_SOURCE_FILE = "BAOSTOCK_QUERY_STOCK_BASIC"
_PRICE_FIELD_QUALITY_MIGRATION_ID = 66
_COORDINATE_CAPTURE_MIGRATION_ID = 89
_PRICE_COLUMNS = (
    "source_symbol",
    "market",
    "board",
    "session_date",
    "source_capture_id",
    "raw_source_capture_id",
    "qfq_source_capture_id",
    "raw_observed_started_at",
    "raw_observed_completed_at",
    "qfq_observed_started_at",
    "qfq_observed_completed_at",
    "bar_status",
    "bar_reason",
    "raw_open",
    "raw_high",
    "raw_low",
    "raw_close",
    "raw_open_quality",
    "raw_open_reason",
    "raw_high_quality",
    "raw_high_reason",
    "raw_low_quality",
    "raw_low_reason",
    "raw_close_quality",
    "raw_close_reason",
    "price_quality",
    "price_reason",
    "raw_amount",
    "raw_amount_quality",
    "raw_amount_reason",
    "amount_quality",
    "amount_reason",
    "amount_unit_status",
    "raw_volume",
    "raw_volume_quality",
    "raw_volume_reason",
    "volume_quality",
    "volume_reason",
    "volume_unit_status",
    "observed_started_at",
    "observed_completed_at",
    "source_clock_role",
    "source_available_at",
    "source_code",
    "returned_fields",
    "unit_contract_version",
    "raw_preclose",
    "raw_preclose_quality",
    "raw_preclose_reason",
    "raw_response_session_date",
    "raw_response_source_code",
    "raw_adjustflag",
    "raw_response_fields",
    "qfq_open",
    "qfq_high",
    "qfq_low",
    "qfq_close",
    "qfq_open_quality",
    "qfq_open_reason",
    "qfq_high_quality",
    "qfq_high_reason",
    "qfq_low_quality",
    "qfq_low_reason",
    "qfq_close_quality",
    "qfq_close_reason",
    "qfq_price_quality",
    "qfq_price_reason",
    "qfq_response_session_date",
    "qfq_response_source_code",
    "qfq_adjustflag",
    "qfq_response_fields",
    "qfq_bar_status",
    "qfq_bar_reason",
    "qfq_preclose",
    "qfq_preclose_quality",
    "qfq_preclose_reason",
    "qfq_volume",
    "qfq_volume_quality",
    "qfq_volume_reason",
    "qfq_volume_unit_status",
    "qfq_amount",
    "qfq_amount_quality",
    "qfq_amount_reason",
    "qfq_amount_unit_status",
    "qfq_turn_value",
    "qfq_turn_quality",
    "qfq_turn_reason",
    "qfq_tradestatus_value",
    "qfq_tradestatus_quality",
    "qfq_tradestatus_reason",
    "qfq_is_st_value",
    "qfq_is_st_quality",
    "qfq_is_st_reason",
    "raw_turn_value",
    "raw_turn_quality",
    "raw_turn_reason",
    "raw_tradestatus_value",
    "raw_tradestatus_quality",
    "raw_tradestatus_reason",
    "raw_is_st_value",
    "raw_is_st_quality",
    "raw_is_st_reason",
)
_PRICE_TEXT_ARRAY_COLUMNS = frozenset(
    {
        "returned_fields",
        "raw_response_fields",
        "qfq_response_fields",
    }
)
_PRICE_COLUMN_PG_TYPES: dict[str, str] = {
    "source_symbol": "text",
    "market": "text",
    "board": "text",
    "session_date": "date",
    "source_capture_id": "bigint",
    "raw_source_capture_id": "bigint",
    "qfq_source_capture_id": "bigint",
    "raw_observed_started_at": "timestamptz",
    "raw_observed_completed_at": "timestamptz",
    "qfq_observed_started_at": "timestamptz",
    "qfq_observed_completed_at": "timestamptz",
    "bar_status": "text",
    "bar_reason": "text",
    "raw_open": "numeric",
    "raw_high": "numeric",
    "raw_low": "numeric",
    "raw_close": "numeric",
    "raw_open_quality": "text",
    "raw_open_reason": "text",
    "raw_high_quality": "text",
    "raw_high_reason": "text",
    "raw_low_quality": "text",
    "raw_low_reason": "text",
    "raw_close_quality": "text",
    "raw_close_reason": "text",
    "price_quality": "text",
    "price_reason": "text",
    "raw_amount": "numeric",
    "raw_amount_quality": "text",
    "raw_amount_reason": "text",
    "amount_quality": "text",
    "amount_reason": "text",
    "amount_unit_status": "text",
    "raw_volume": "bigint",
    "raw_volume_quality": "text",
    "raw_volume_reason": "text",
    "volume_quality": "text",
    "volume_reason": "text",
    "volume_unit_status": "text",
    "observed_started_at": "timestamptz",
    "observed_completed_at": "timestamptz",
    "source_clock_role": "text",
    "source_available_at": "timestamptz",
    "source_code": "text",
    "returned_fields": "jsonb",
    "unit_contract_version": "text",
    "raw_preclose": "numeric",
    "raw_preclose_quality": "text",
    "raw_preclose_reason": "text",
    "raw_response_session_date": "date",
    "raw_response_source_code": "text",
    "raw_adjustflag": "smallint",
    "raw_response_fields": "jsonb",
    "qfq_open": "numeric",
    "qfq_high": "numeric",
    "qfq_low": "numeric",
    "qfq_close": "numeric",
    "qfq_open_quality": "text",
    "qfq_open_reason": "text",
    "qfq_high_quality": "text",
    "qfq_high_reason": "text",
    "qfq_low_quality": "text",
    "qfq_low_reason": "text",
    "qfq_close_quality": "text",
    "qfq_close_reason": "text",
    "qfq_price_quality": "text",
    "qfq_price_reason": "text",
    "qfq_response_session_date": "date",
    "qfq_response_source_code": "text",
    "qfq_adjustflag": "smallint",
    "qfq_response_fields": "jsonb",
    "qfq_bar_status": "text",
    "qfq_bar_reason": "text",
    "qfq_preclose": "numeric",
    "qfq_preclose_quality": "text",
    "qfq_preclose_reason": "text",
    "qfq_volume": "numeric",
    "qfq_volume_quality": "text",
    "qfq_volume_reason": "text",
    "qfq_volume_unit_status": "text",
    "qfq_amount": "numeric",
    "qfq_amount_quality": "text",
    "qfq_amount_reason": "text",
    "qfq_amount_unit_status": "text",
    "qfq_turn_value": "numeric",
    "qfq_turn_quality": "text",
    "qfq_turn_reason": "text",
    "qfq_tradestatus_value": "text",
    "qfq_tradestatus_quality": "text",
    "qfq_tradestatus_reason": "text",
    "qfq_is_st_value": "text",
    "qfq_is_st_quality": "text",
    "qfq_is_st_reason": "text",
    "raw_turn_value": "numeric",
    "raw_turn_quality": "text",
    "raw_turn_reason": "text",
    "raw_tradestatus_value": "text",
    "raw_tradestatus_quality": "text",
    "raw_tradestatus_reason": "text",
    "raw_is_st_value": "text",
    "raw_is_st_quality": "text",
    "raw_is_st_reason": "text",
}


def _unnest_value_expr(column: str) -> str:
    if column in _PRICE_TEXT_ARRAY_COLUMNS:
        return (
            f"CASE WHEN v.{column} IS NULL THEN NULL "
            f"ELSE ARRAY(SELECT jsonb_array_elements_text(v.{column})) END"
        )
    return f"v.{column}"


def _coerce_unnest_value(column: str, value: Any) -> Any:
    """将单列批量 unnest 参数归一化为单一 Python 类型，避免 psycopg3 拒绝混合类型数组。"""
    if value is None:
        return None
    if column in _PRICE_TEXT_ARRAY_COLUMNS:
        return json.dumps(list(value), ensure_ascii=False)
    pg_type = _PRICE_COLUMN_PG_TYPES[column]
    if pg_type == "text":
        return value if isinstance(value, str) else str(value)
    if pg_type == "numeric":
        if isinstance(value, bool):
            raise BaoStockPriceFactsError(
                "PRICE_NUMERIC_VALUE_INVALID",
                f"价格数值列{column}不能为布尔值",
            )
        if isinstance(value, Decimal):
            return value
        if isinstance(value, int):
            return Decimal(value)
        return Decimal(str(value))
    if pg_type in {"bigint", "smallint"}:
        if isinstance(value, bool):
            raise BaoStockPriceFactsError(
                "PRICE_INT_VALUE_INVALID",
                f"价格整数列{column}不能为布尔值",
            )
        return value if isinstance(value, int) else int(value)
    if pg_type == "date":
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            return date.fromisoformat(value)
        raise BaoStockPriceFactsError(
            "PRICE_DATE_VALUE_INVALID",
            f"价格日期列{column}类型非法",
        )
    if pg_type == "timestamptz":
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return datetime.fromisoformat(value)
        raise BaoStockPriceFactsError(
            "PRICE_TIMESTAMP_VALUE_INVALID",
            f"价格时间列{column}类型非法",
        )
    return value


def _build_unnest_column_arrays(
    rows: Sequence[Mapping[str, Any]], columns: Sequence[str]
) -> tuple[list[Any], ...]:
    return tuple(
        [_coerce_unnest_value(name, row.get(name)) for row in rows] for name in columns
    )


_PRICE_TRACE_ONLY_COLUMNS = frozenset(
    {
        "source_capture_id",
        "raw_source_capture_id",
        "observed_started_at",
        "observed_completed_at",
        "raw_observed_started_at",
        "raw_observed_completed_at",
        "qfq_observed_started_at",
        "qfq_observed_completed_at",
        "source_clock_role",
        "source_available_at",
        "returned_fields",
        "raw_response_fields",
        "qfq_response_fields",
    }
)
_PRICE_BUSINESS_COLUMNS = tuple(
    column for column in _PRICE_COLUMNS if column not in _PRICE_TRACE_ONLY_COLUMNS
)
_PRICE_RAW_BUSINESS_COLUMNS = tuple(
    column for column in _PRICE_BUSINESS_COLUMNS if not column.startswith("qfq_")
)
_LIMIT_QFQ_LINK_RAW_COLUMNS = (
    "raw_close",
    "raw_close_quality",
    "raw_preclose",
    "raw_preclose_quality",
)
_LIMIT_ACTIVITY_RAW_COLUMNS = (
    "raw_amount",
    "raw_amount_quality",
    "amount_quality",
    "bar_status",
    "raw_tradestatus_value",
    "raw_tradestatus_quality",
)
_LIMIT_BIRTH_RAW_COLUMNS = (
    "board",
    "raw_source_capture_id",
    "raw_close",
    "raw_close_quality",
    "raw_is_st_value",
    "raw_is_st_quality",
)
_RAW_PRICE_COLUMNS = (
    "raw_open",
    "raw_high",
    "raw_low",
    "raw_close",
    "raw_open_quality",
    "raw_open_reason",
    "raw_high_quality",
    "raw_high_reason",
    "raw_low_quality",
    "raw_low_reason",
    "raw_close_quality",
    "raw_close_reason",
    "price_quality",
    "price_reason",
    "raw_preclose",
    "raw_preclose_quality",
    "raw_preclose_reason",
)
_RAW_RESPONSE_COLUMNS = (
    "raw_response_session_date",
    "raw_response_source_code",
    "raw_adjustflag",
    "raw_response_fields",
)
_QFQ_PRICE_COLUMNS = (
    "qfq_open",
    "qfq_high",
    "qfq_low",
    "qfq_close",
    "qfq_open_quality",
    "qfq_open_reason",
    "qfq_high_quality",
    "qfq_high_reason",
    "qfq_low_quality",
    "qfq_low_reason",
    "qfq_close_quality",
    "qfq_close_reason",
    "qfq_price_quality",
    "qfq_price_reason",
)
_QFQ_RESPONSE_COLUMNS = (
    "qfq_response_session_date",
    "qfq_response_source_code",
    "qfq_adjustflag",
    "qfq_response_fields",
    "qfq_bar_status",
    "qfq_bar_reason",
    "qfq_preclose",
    "qfq_preclose_quality",
    "qfq_preclose_reason",
    "qfq_volume",
    "qfq_volume_quality",
    "qfq_volume_reason",
    "qfq_volume_unit_status",
    "qfq_amount",
    "qfq_amount_quality",
    "qfq_amount_reason",
    "qfq_amount_unit_status",
    "qfq_turn_value",
    "qfq_turn_quality",
    "qfq_turn_reason",
    "qfq_tradestatus_value",
    "qfq_tradestatus_quality",
    "qfq_tradestatus_reason",
    "qfq_is_st_value",
    "qfq_is_st_quality",
    "qfq_is_st_reason",
)
_RAW_ACTIVITY_COLUMNS = (
    "raw_amount",
    "raw_amount_quality",
    "raw_amount_reason",
    "amount_quality",
    "amount_reason",
    "amount_unit_status",
    "raw_volume",
    "raw_volume_quality",
    "raw_volume_reason",
    "volume_quality",
    "volume_reason",
    "volume_unit_status",
    "raw_turn_value",
    "raw_turn_quality",
    "raw_turn_reason",
    "raw_tradestatus_value",
    "raw_tradestatus_quality",
    "raw_tradestatus_reason",
    "raw_is_st_value",
    "raw_is_st_quality",
    "raw_is_st_reason",
)


_QUALITY_MAP = {
    "OBSERVED": "OBSERVED",
    "UNKNOWN": "UNKNOWN",
    "UNKNOWN_DATA": "UNKNOWN",
    "NOT_APPLICABLE": "NOT_APPLICABLE",
    "BAD_VALUE": "BAD_VALUE",
}


class BaoStockPriceFactsError(Exception):
    """BaoStock双坐标事实写入或读取合同错误。"""

    preserve_transaction_error = True

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


def _require_price_field_quality_migration(cursor: Any) -> None:
    cursor.execute(
        "SELECT EXISTS (SELECT 1 FROM migration_ledger "
        "WHERE migration_id=%s AND lineage='STOCK_A_INITIAL_R1')",
        (_PRICE_FIELD_QUALITY_MIGRATION_ID,),
    )
    if cursor.fetchone() != (True,):
        raise BaoStockPriceFactsError(
            "PRICE_FIELD_QUALITY_MIGRATION_REQUIRED",
            "0066字段级价格质量迁移未应用，拒绝读写新价格投影",
        )


def _require_coordinate_capture_migration(cursor: Any) -> None:
    cursor.execute(
        "SELECT EXISTS (SELECT 1 FROM migration_ledger "
        "WHERE migration_id=%s AND lineage='STOCK_A_INITIAL_R1')",
        (_COORDINATE_CAPTURE_MIGRATION_ID,),
    )
    if cursor.fetchone() != (True,):
        raise BaoStockPriceFactsError(
            "COORDINATE_CAPTURE_MIGRATION_REQUIRED",
            "0089坐标捕获来源迁移未应用，拒绝读写双坐标价格事实",
        )


def _aware(value: Any, label: str) -> datetime:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise BaoStockPriceFactsError(
            "CAPTURE_CLOCK_INVALID", f"{label}必须为带时区时刻"
        )
    return value


def _date_list(values: Sequence[date], *, label: str) -> tuple[date, ...]:
    if (
        isinstance(values, (str, bytes))
        or not isinstance(values, Sequence)
        or not values
        or any(type(value) is not date for value in values)
        or tuple(sorted(set(values))) != tuple(values)
    ):
        raise BaoStockPriceFactsError(
            "PRICE_READ_SESSION_SCOPE_INVALID",
            f"{label}必须为非空、递增且无重复的官方会话列表",
        )
    return tuple(values)


def _get(value: Any, name: str, default: Any = None) -> Any:
    if isinstance(value, Mapping):
        return value.get(name, default)
    return getattr(value, name, default)


def _unit_values(unit_contract: BaoUnitContract) -> tuple[Any, ...]:
    if not isinstance(unit_contract, BaoUnitContract):
        raise BaoStockPriceFactsError(
            "UNIT_CONTRACT_INVALID", "缺少BaoStock显式单位合同"
        )
    if (
        not unit_contract.version
        or unit_contract.version != unit_contract.version.strip()
        or len(unit_contract.version) > 128
        or unit_contract.turn_input_unit != "PERCENT"
    ):
        raise BaoStockPriceFactsError(
            "UNIT_CONTRACT_INVALID", "BaoStock单位合同字段无效"
        )
    try:
        close_to_cny = _finite_decimal(unit_contract.close_to_cny)
        amount_to_cny = _finite_decimal(unit_contract.amount_to_cny)
        volume_to_shares = _finite_decimal(unit_contract.volume_to_shares)
    except ValueError as error:
        raise BaoStockPriceFactsError(
            "UNIT_CONTRACT_NOT_DECIMAL",
            "BaoStock单位倍率必须可无损表示为PostgreSQL numeric",
        ) from error
    if min(close_to_cny, amount_to_cny, volume_to_shares) <= 0:
        raise BaoStockPriceFactsError(
            "UNIT_CONTRACT_INVALID", "BaoStock单位倍率必须为正数"
        )
    text_units = (
        unit_contract.close_input_unit,
        unit_contract.amount_input_unit,
        unit_contract.volume_input_unit,
    )
    if any(
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or value == "LEGACY_UNIT_NOT_RECORDED"
        or len(value) > 64
        for value in text_units
    ):
        raise BaoStockPriceFactsError(
            "UNIT_CONTRACT_INVALID", "BaoStock输入单位必须显式登记"
        )
    return (
        unit_contract.version,
        unit_contract.close_input_unit,
        close_to_cny,
        unit_contract.amount_input_unit,
        amount_to_cny,
        unit_contract.volume_input_unit,
        volume_to_shares,
        unit_contract.turn_input_unit,
    )


def _ensure_unit_contract(cursor: Any, unit_contract: BaoUnitContract) -> None:
    values = _unit_values(unit_contract)
    cursor.execute(
        """INSERT INTO stock.source_baostock_unit_contracts
             (unit_contract_version,close_input_unit,close_to_cny,
              amount_input_unit,amount_to_cny,volume_input_unit,
              volume_to_shares,turn_input_unit)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (unit_contract_version) DO NOTHING""",
        values,
    )
    cursor.execute(
        """SELECT unit_contract_version,close_input_unit,close_to_cny,
                  amount_input_unit,amount_to_cny,volume_input_unit,
                  volume_to_shares,turn_input_unit
           FROM stock.source_baostock_unit_contracts
           WHERE unit_contract_version=%s FOR SHARE""",
        (unit_contract.version,),
    )
    if cursor.fetchone() != values:
        raise BaoStockPriceFactsError(
            "UNIT_CONTRACT_CONFLICT", "同一BaoStock单位合同版本对应不同单位或倍率"
        )


def paired_baostock_capture_uuid(
    start: date, end: date, symbols: Sequence[str]
) -> UUID:
    """以已核验请求范围构造现役全范围双坐标捕获身份。"""
    import hashlib
    import json
    from uuid import NAMESPACE_URL, uuid5

    material = {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "symbols": list(symbols),
    }
    digest = hashlib.sha256(
        json.dumps(material, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return uuid5(NAMESPACE_URL, f"stock-a:baostock:paired-capture:{digest}")


def begin_baostock_price_capture(
    config: Mapping[str, Any],
    *,
    capture_uuid: UUID,
    range_start_session: date,
    range_end_session: date,
    price_coordinates: Sequence[str],
    requested_symbol_count: int,
    started_at: datetime,
    parser_contract: str,
    unit_contract: BaoUnitContract,
) -> int:
    """登记一个可由RAW与QFQ请求共同续跑的真实BaoStock捕获。"""
    if (
        not isinstance(capture_uuid, UUID)
        or type(range_start_session) is not date
        or type(range_end_session) is not date
        or range_start_session > range_end_session
        or type(requested_symbol_count) is not int
        or requested_symbol_count < 1
        or not isinstance(parser_contract, str)
        or not parser_contract.strip()
        or parser_contract != parser_contract.strip()
        or len(parser_contract) > 512
    ):
        raise BaoStockPriceFactsError(
            "CAPTURE_INPUT_INVALID", "BaoStock捕获身份字段无效"
        )
    started = _aware(started_at, "采集开始时间")
    if isinstance(price_coordinates, (str, bytes)) or not isinstance(
        price_coordinates, Sequence
    ):
        raise BaoStockPriceFactsError(
            "PRICE_COORDINATES_INVALID", "价格坐标必须是明确列表"
        )
    coordinates = tuple(price_coordinates)
    if set(coordinates) != {RAW_COORDINATE, QFQ_COORDINATE} or len(coordinates) != 2:
        raise BaoStockPriceFactsError(
            "PRICE_COORDINATES_INVALID",
            "价格捕获必须配对RAW_UNADJUSTED与FORWARD_ADJUSTED",
        )
    coordinates = (RAW_COORDINATE, QFQ_COORDINATE)

    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _connection,
        cursor,
        _scope,
    ):
        _ensure_unit_contract(cursor, unit_contract)
        cursor.execute(
            """SELECT capture_id,provider,capture_uuid,range_start_session,
                      range_end_session,price_coordinates,parser_contract,
                      requested_symbol_count,unit_contract_version
               FROM stock.source_captures WHERE capture_uuid=%s FOR UPDATE""",
            (capture_uuid,),
        )
        existing = cursor.fetchone()
        identity = (
            "BAOSTOCK",
            capture_uuid,
            range_start_session,
            range_end_session,
            list(coordinates),
            parser_contract,
            requested_symbol_count,
            unit_contract.version,
        )
        if existing is not None:
            existing_identity = (
                existing[1],
                existing[2],
                existing[3],
                existing[4],
                list(existing[5] or ()),
                existing[6],
                existing[7],
                existing[8],
            )
            if existing_identity != identity:
                raise BaoStockPriceFactsError(
                    "CAPTURE_UUID_CONFLICT",
                    "同一捕获UUID对应不同的提供方、会话范围、坐标、单位合同或证券总体",
                )
            return int(existing[0])

        cursor.execute(
            """INSERT INTO stock.source_captures
                 (provider,capture_uuid,range_start_session,range_end_session,
                  price_coordinates,parser_contract,read_started_at,validated_at,
                  source_available_at,source_time_quality,source_clock_role,
                  normalized_count,requested_symbol_count,unit_contract_version)
               VALUES ('BAOSTOCK',%s,%s,%s,%s,%s,%s,%s,NULL,
                       'NON_PIT_OBSERVED',%s,0,%s,%s)
               ON CONFLICT (capture_uuid) WHERE capture_uuid IS NOT NULL DO NOTHING
               RETURNING capture_id""",
            (
                capture_uuid,
                range_start_session,
                range_end_session,
                list(coordinates),
                parser_contract,
                started,
                started,
                _NON_PIT_CLOCK_ROLE,
                requested_symbol_count,
                unit_contract.version,
            ),
        )
        inserted = cursor.fetchone()
        if inserted is not None:
            return int(inserted[0])
        cursor.execute(
            """SELECT capture_id,provider,capture_uuid,range_start_session,
                      range_end_session,price_coordinates,parser_contract,
                      requested_symbol_count,unit_contract_version
               FROM stock.source_captures WHERE capture_uuid=%s FOR UPDATE""",
            (capture_uuid,),
        )
        existing = cursor.fetchone()
        if existing is None:
            raise BaoStockPriceFactsError(
                "CAPTURE_INSERT_READBACK_MISSING", "来源捕获写入冲突后无法读回捕获UUID"
            )
        existing_identity = (
            existing[1],
            existing[2],
            existing[3],
            existing[4],
            list(existing[5] or ()),
            existing[6],
            existing[7],
            existing[8],
        )
        if existing_identity != identity:
            raise BaoStockPriceFactsError(
                "CAPTURE_UUID_CONFLICT", "捕获UUID已绑定到不同的BaoStock输入范围或合同"
            )
        capture_id_out = int(existing[0])
    _clear_raw_price_process_caches()
    return capture_id_out


def read_baostock_capture_roster(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
    cutoff: date,
) -> dict[str, Any]:
    """读取可续跑的paired capture证券总体、双坐标请求和字段schema。"""
    if (
        type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(cutoff) is not date
    ):
        raise BaoStockPriceFactsError(
            "CAPTURE_ROSTER_SCOPE_INVALID", "捕获续跑目录必须绑定capture与截止日"
        )
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _scope,
    ):
        cursor.execute(
            """SELECT capture_id,capture_uuid,provider,range_start_session,
                      range_end_session,price_coordinates,parser_contract,
                      requested_symbol_count,unit_contract_version,normalized_count,
                      read_started_at,validated_at,source_time_quality,source_clock_role
               FROM stock.source_captures
               WHERE capture_id=%s AND provider='BAOSTOCK'
                 AND range_end_session<=%s""",
            (source_capture_id, cutoff),
        )
        capture = cursor.fetchone()
        if capture is None:
            return {
                "status": "NOT_FOUND",
                "source_capture_id": source_capture_id,
                "cutoff": cutoff.isoformat(),
                "symbols": [],
                "database_write_attempted": False,
                "source_io_attempted": False,
            }
        (
            capture_id,
            capture_uuid,
            provider,
            range_start,
            range_end,
            coordinates,
            parser_contract,
            requested_symbol_count,
            unit_contract_version,
            normalized_count,
            read_started_at,
            validated_at,
            source_time_quality,
            source_clock_role,
        ) = capture
        coord_tuple = tuple(coordinates or ())
        if (
            type(capture_uuid) is not UUID
            or type(range_start) is not date
            or type(range_end) is not date
            or range_start > range_end
            or not 1 <= len(coord_tuple) <= 2
            or len(set(coord_tuple)) != len(coord_tuple)
            or not set(coord_tuple).issubset({RAW_COORDINATE, QFQ_COORDINATE})
            or type(requested_symbol_count) is not int
            or requested_symbol_count <= 0
            or not isinstance(unit_contract_version, str)
            or source_time_quality != "NON_PIT_OBSERVED"
            or source_clock_role != _NON_PIT_CLOCK_ROLE
        ):
            raise BaoStockPriceFactsError(
                "CAPTURE_ROSTER_IDENTITY_INVALID",
                "BaoStock capture身份、价格坐标或NON_PIT时钟无效",
            )
        cursor.execute(
            """SELECT source_code,adjustment_flag,eligible_start_session,
                      eligible_end_session,request_status,attempt_count,
                      completed_through_session,response_row_count,
                      last_attempt_started_at,last_attempt_completed_at,retry_after,
                      last_error_code,last_error_message,returned_fields
               FROM stock.source_capture_requests
               WHERE capture_id=%s AND range_end_session<=%s
               ORDER BY source_code COLLATE "C",adjustment_flag""",
            (source_capture_id, cutoff),
        )
        names = [column.name for column in cursor.description]
        request_rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    by_symbol: dict[str, dict[str, dict[str, Any]]] = {}
    for row in request_rows:
        symbol = str(row["source_code"])
        flag = str(row["adjustment_flag"])
        coordinate = (
            RAW_COORDINATE if flag == "3" else QFQ_COORDINATE if flag == "2" else None
        )
        if coordinate is None or coordinate in by_symbol.setdefault(symbol, {}):
            raise BaoStockPriceFactsError(
                "CAPTURE_ROSTER_DUPLICATE_COORDINATE",
                f"捕获{symbol}的复权请求行重复或无效",
            )
        request = {
            "price_coordinate": coordinate,
            "adjustment_flag": flag,
            "eligible_start_session": row["eligible_start_session"].isoformat(),
            "eligible_end_session": row["eligible_end_session"].isoformat(),
            "request_status": row["request_status"],
            "attempt_count": int(row["attempt_count"]),
            "completed_through_session": (
                row["completed_through_session"].isoformat()
                if row["completed_through_session"]
                else None
            ),
            "response_row_count": int(row["response_row_count"]),
            "last_attempt_started_at": (
                row["last_attempt_started_at"].isoformat()
                if row["last_attempt_started_at"]
                else None
            ),
            "last_attempt_completed_at": (
                row["last_attempt_completed_at"].isoformat()
                if row["last_attempt_completed_at"]
                else None
            ),
            "retry_after": row["retry_after"].isoformat()
            if row["retry_after"]
            else None,
            "last_error_code": row["last_error_code"],
            "last_error_message": row["last_error_message"],
            "returned_fields": list(row["returned_fields"] or ()),
        }
        by_symbol[symbol][coordinate] = request
    symbols = []
    for source_code in sorted(by_symbol):
        coordinates_for_code = by_symbol[source_code]
        raw = coordinates_for_code.get(RAW_COORDINATE)
        qfq = coordinates_for_code.get(QFQ_COORDINATE)
        windows_match = bool(
            raw
            and qfq
            and raw["eligible_start_session"] == qfq["eligible_start_session"]
            and raw["eligible_end_session"] == qfq["eligible_end_session"]
        )
        primary_req = raw or qfq
        symbols.append(
            {
                "source_code": source_code,
                "source_symbol": normalize_baostock_symbol(source_code),
                "eligible_start_session": primary_req["eligible_start_session"]
                if primary_req
                else None,
                "eligible_end_session": primary_req["eligible_end_session"]
                if primary_req
                else None,
                "eligible_windows_match": windows_match,
                "request_complete": windows_match
                and all(
                    _attempts_complete(request["request_status"])
                    and (
                        request["request_status"] == "NO_DATA"
                        or (
                            request["completed_through_session"] is not None
                            and request["completed_through_session"]
                            >= request["eligible_end_session"]
                        )
                    )
                    for request in (raw, qfq)
                ),
                "coordinates": coordinates_for_code,
            }
        )
    if len(symbols) > requested_symbol_count:
        raise BaoStockPriceFactsError(
            "CAPTURE_ROSTER_COUNT_INVALID", "已存BaoStock请求证券数超过捕获总体"
        )
    registration_complete = len(symbols) == requested_symbol_count
    return {
        "status": "AVAILABLE" if registration_complete else "INCOMPLETE",
        "source_capture_id": int(capture_id),
        "capture_uuid": str(capture_uuid),
        "provider": provider,
        "range_start_session": range_start.isoformat(),
        "range_end_session": range_end.isoformat(),
        "price_coordinates": [RAW_COORDINATE, QFQ_COORDINATE],
        "parser_contract": parser_contract,
        "requested_symbol_count": requested_symbol_count,
        "registration_complete": registration_complete,
        "source_capture_unit_contract_version": unit_contract_version,
        "normalized_row_count": int(normalized_count),
        "captured_at_start": read_started_at.isoformat(),
        "captured_at_validated": validated_at.isoformat(),
        "source_time_quality": source_time_quality,
        "source_clock_role": source_clock_role,
        "symbols": symbols,
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def _normalized_code(value: Any) -> tuple[str, str]:
    symbol = normalize_baostock_symbol(value)
    if symbol is None:
        raise BaoStockPriceFactsError(
            "SOURCE_CODE_INVALID", "BaoStock来源代码无法规范化"
        )
    return symbol.lower(), symbol


def _eligible_windows(
    eligible_sessions_by_symbol: Mapping[str, Any],
    *,
    capture_start: date,
    capture_end: date,
) -> dict[str, tuple[str, tuple[date, ...]]]:
    if not isinstance(eligible_sessions_by_symbol, Mapping):
        raise BaoStockPriceFactsError(
            "ELIGIBLE_SESSIONS_INVALID", "缺少按证券登记的有效官方会话窗口"
        )
    result: dict[str, tuple[str, tuple[date, ...]]] = {}
    for symbol_key, value in eligible_sessions_by_symbol.items():
        source_code, source_symbol = _normalized_code(symbol_key)
        if isinstance(value, Mapping):
            value = value.get("eligible_sessions", value.get("sessions", ()))
        if value is None:
            value = ()
        if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
            raise BaoStockPriceFactsError(
                "ELIGIBLE_SESSIONS_INVALID", f"证券{source_symbol}的有效会话不是列表"
            )
        sessions = tuple(value)
        if (
            any(type(item) is not date for item in sessions)
            or tuple(sorted(set(sessions))) != sessions
            or any(item < capture_start or item > capture_end for item in sessions)
        ):
            raise BaoStockPriceFactsError(
                "ELIGIBLE_SESSIONS_INVALID",
                f"证券{source_symbol}的有效会话越出捕获范围",
            )
        if not sessions:
            continue
        if source_code in result:
            raise BaoStockPriceFactsError(
                "ELIGIBLE_SESSIONS_DUPLICATE",
                f"证券{source_symbol}重复登记有效会话窗口",
            )
        result[source_code] = (source_symbol, sessions)
    return result


def _coordinate_key(value: Any) -> str | None:
    if value in ("3", 3, RAW_COORDINATE):
        return RAW_COORDINATE
    if value in ("2", 2, QFQ_COORDINATE):
        return QFQ_COORDINATE
    return None


def _normalize_request_attempts(
    request_attempts: Any,
    *,
    eligible_codes: Mapping[str, tuple[str, tuple[date, ...]]],
) -> dict[tuple[str, str], dict[str, Any]]:
    """接受代码×adjustflag请求行或坐标×代码尝试映射。"""
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    pending: list[tuple[Any, Any]] = []
    if isinstance(request_attempts, Mapping):
        for outer_key, outer_value in request_attempts.items():
            outer_coordinate = _coordinate_key(outer_key)
            if outer_coordinate is not None and isinstance(outer_value, Mapping):
                for source_code, attempt in outer_value.items():
                    pending.append(
                        (
                            {
                                "source_code": source_code,
                                "adjustment_flag": _COORDINATE_FLAGS[outer_coordinate],
                            },
                            attempt,
                        )
                    )
            elif isinstance(outer_key, tuple) and len(outer_key) == 2:
                pending.append(
                    (
                        {"source_code": outer_key[0], "adjustment_flag": outer_key[1]},
                        outer_value,
                    )
                )
            elif (
                isinstance(outer_value, Mapping)
                and _get(outer_value, "source_code") is not None
            ):
                pending.append((outer_value, outer_value))
    elif isinstance(request_attempts, Sequence) and not isinstance(
        request_attempts, (str, bytes)
    ):
        pending.extend((row, row) for row in request_attempts)
    else:
        raise BaoStockPriceFactsError(
            "REQUEST_ATTEMPTS_INVALID", "来源请求尝试必须为代码与坐标行映射"
        )

    for identity, attempt in pending:
        raw_code = _get(
            identity,
            "source_code",
            _get(identity, "requested_code", _get(identity, "source_symbol")),
        )
        if raw_code is None:
            raw_code = _get(
                attempt,
                "source_code",
                _get(attempt, "requested_code", _get(attempt, "source_symbol")),
            )
        adjustment_flag = _get(identity, "adjustment_flag")
        if adjustment_flag is None:
            adjustment_flag = _get(attempt, "adjustment_flag")
        coordinate = _coordinate_key(adjustment_flag)
        if raw_code is None or coordinate is None:
            raise BaoStockPriceFactsError(
                "REQUEST_ATTEMPTS_INVALID", "请求尝试缺少来源代码或adjustflag 3/2"
            )
        source_code, source_symbol = _normalized_code(raw_code)
        if source_code not in eligible_codes:
            raise BaoStockPriceFactsError(
                "REQUEST_SYMBOL_NOT_ELIGIBLE", f"请求证券{source_symbol}未登记有效窗口"
            )
        key = (source_code, _COORDINATE_FLAGS[coordinate])
        if key in rows:
            raise BaoStockPriceFactsError(
                "REQUEST_ATTEMPTS_DUPLICATE", f"证券{source_symbol}的复权请求重复"
            )
        status = _get(
            attempt, "request_status", _get(attempt, "status", "NOT_ATTEMPTED")
        )
        attempt_count = _get(attempt, "attempt_count", 0)
        response_count = _get(
            attempt, "response_row_count", _get(attempt, "rows_received", 0)
        )
        if type(attempt_count) is not int or attempt_count < 0:
            raise BaoStockPriceFactsError(
                "REQUEST_ATTEMPTS_INVALID", "请求尝试次数无效"
            )
        if type(response_count) is not int or response_count < 0:
            raise BaoStockPriceFactsError(
                "REQUEST_ATTEMPTS_INVALID", "请求响应行数无效"
            )
        status_text = str(status)
        error_code = _get(attempt, "last_error_code", _get(attempt, "local_error"))
        missing_complete = object()
        complete = _get(attempt, "complete", missing_complete)
        if complete is not missing_complete and type(complete) is not bool:
            raise BaoStockPriceFactsError(
                "REQUEST_ATTEMPT_STATUS_INCONSISTENT",
                "请求完成标记必须为布尔值",
            )
        if status_text in {"COMPLETED", "NO_DATA", "RESPONSE_RECEIVED"}:
            if complete is False or attempt_count < 1:
                raise BaoStockPriceFactsError(
                    "REQUEST_ATTEMPT_STATUS_INCONSISTENT",
                    "已完成请求必须有成功完成标记且至少尝试一次",
                )
            if status_text == "COMPLETED" and response_count == 0:
                raise BaoStockPriceFactsError(
                    "REQUEST_ATTEMPT_STATUS_INCONSISTENT",
                    "COMPLETED请求必须至少收到一行响应",
                )
            if status_text == "NO_DATA" and response_count != 0:
                raise BaoStockPriceFactsError(
                    "REQUEST_ATTEMPT_STATUS_INCONSISTENT",
                    "NO_DATA请求的响应行数必须为零",
                )
            if status_text == "RESPONSE_RECEIVED":
                db_status = "NO_DATA" if response_count == 0 else "COMPLETED"
            else:
                db_status = status_text
        elif (
            status_text in {"NOT_ATTEMPTED", "NOT_ATTEMPTED_BUDGET"}
            or attempt_count == 0
        ):
            db_status = "PENDING"
        elif status_text in {"RETRYABLE_FAILURE", "PERMANENT_FAILURE"}:
            db_status = status_text
        elif status_text in {"RESPONSE_REJECTED", "INVALID_RESPONSE"}:
            db_status = (
                "RETRYABLE_FAILURE"
                if isinstance(error_code, str)
                and error_code in RETRYABLE_INVALID_RESPONSE_CODES
                else "PERMANENT_FAILURE"
            )
        else:
            db_status = "RETRYABLE_FAILURE"
        if db_status in {"RETRYABLE_FAILURE", "PERMANENT_FAILURE"} and not error_code:
            error_code = status_text or db_status
        rows[key] = {
            "source_code": source_code,
            "source_symbol": source_symbol,
            "adjustment_flag": key[1],
            "request_status": db_status,
            "attempt_count": attempt_count,
            "response_row_count": response_count,
            "last_attempt_started_at": _get(
                attempt, "last_attempt_started_at", _get(attempt, "request_started_at")
            ),
            "last_attempt_completed_at": _get(
                attempt,
                "last_attempt_completed_at",
                _get(attempt, "request_completed_at"),
            ),
            "retry_after": _get(attempt, "retry_after"),
            "last_error_code": str(error_code)[:256] if error_code else None,
            "last_error_message": str(
                _get(attempt, "last_error_message", _get(attempt, "local_error", ""))
            )[:1000]
            or None,
            "returned_fields": _coordinate_schema(identity, attempt, coordinate),
            "qfq_source_mode": _get(attempt, "qfq_source_mode")
            if key[1] == "2"
            else None,
        }

    for source_code, (source_symbol, _sessions) in eligible_codes.items():
        for adjustment_flag in ("3", "2"):
            rows.setdefault(
                (source_code, adjustment_flag),
                {
                    "source_code": source_code,
                    "source_symbol": source_symbol,
                    "adjustment_flag": adjustment_flag,
                    "request_status": "PENDING",
                    "attempt_count": 0,
                    "response_row_count": 0,
                    "last_attempt_started_at": None,
                    "last_attempt_completed_at": None,
                    "retry_after": None,
                    "last_error_code": None,
                    "last_error_message": None,
                    "returned_fields": None,
                },
            )
    return rows


def _parse_optional_clock(value: Any, *, label: str) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise BaoStockPriceFactsError(
                "REQUEST_CLOCK_INVALID", f"{label}格式无效"
            ) from error
    return _aware(value, label)


def _field_value(
    value: Any,
    *,
    label: str,
    numeric: bool,
    default_reason: str,
    integer: bool = False,
) -> tuple[Any, str, str | None]:
    if not isinstance(value, FieldValue):
        raise BaoStockPriceFactsError("FIELD_VALUE_INVALID", f"{label}必须为FieldValue")
    quality = getattr(value, "quality", None)
    if quality not in _QUALITY_MAP:
        raise BaoStockPriceFactsError(
            "FIELD_QUALITY_INVALID", "BaoStock字段质量不在合同枚举"
        )
    quality = _QUALITY_MAP[quality]
    if quality == "OBSERVED":
        if value.value is None or value.reason is not None:
            raise BaoStockPriceFactsError(
                "FIELD_VALUE_INVALID", f"{label}观察值缺失或含错误原因"
            )
        if numeric:
            try:
                value_out = _finite_decimal(value.value)
            except ValueError as error:
                raise BaoStockPriceFactsError(
                    "FIELD_VALUE_NOT_FINITE", f"{label}不能无损保存为PostgreSQL numeric"
                ) from error
            if integer and value_out != value_out.to_integral_value():
                raise BaoStockPriceFactsError(
                    "FIELD_VALUE_NOT_INTEGER", f"{label}必须为整数股数"
                )
            if integer:
                if value_out < 0 or value_out > 9223372036854775807:
                    raise BaoStockPriceFactsError(
                        "FIELD_VALUE_OUT_OF_RANGE", f"{label}超出PostgreSQL bigint范围"
                    )
                value_out = int(value_out)
        else:
            if isinstance(value.value, bool) or not isinstance(value.value, (str, int)):
                raise BaoStockPriceFactsError(
                    "FIELD_STATUS_INVALID", f"{label}状态值类型无效"
                )
            value_out = str(value.value)
        return value_out, quality, None
    if value.value is not None:
        raise BaoStockPriceFactsError(
            "FIELD_VALUE_INVALID", f"{label}未知或不适用时必须为空"
        )
    reason = (
        value.reason
        if isinstance(value.reason, str) and value.reason.strip()
        else default_reason
    )
    return None, quality, reason[:1000]


def _field_reason(fields: Sequence[tuple[str, str | None]]) -> str:
    values = [f"{name}:{reason}" for name, reason in fields if reason]
    return ";".join(values)[:1000] if values else "字段质量不完整"


def _price_group(
    observation: Any,
    *,
    prefix: str,
    unavailable_reason: str,
) -> dict[str, Any]:
    names = ("open", "high", "low", "close")
    values: dict[str, Any] = {}
    field_columns: dict[str, Any] = {}
    qualities: list[str] = []
    reasons: list[tuple[str, str | None]] = []
    for name in names:
        field = _get(observation, name) if observation is not None else None
        if field is None:
            values[name] = None
            qualities.append("UNKNOWN")
            reasons.append((name, unavailable_reason))
            field_columns[f"{prefix}_{name}"] = None
            field_columns[f"{prefix}_{name}_quality"] = "UNKNOWN"
            field_columns[f"{prefix}_{name}_reason"] = unavailable_reason
            continue
        value, quality, reason = _field_value(
            field,
            label=f"{prefix}_{name}",
            numeric=True,
            default_reason=unavailable_reason,
        )
        if quality == "OBSERVED" and value <= 0:
            raise BaoStockPriceFactsError(
                "PRICE_VALUE_INVALID", f"{prefix}_{name}必须为正数"
            )
        values[name] = value
        qualities.append(quality)
        reasons.append((name, reason))
        field_columns[f"{prefix}_{name}"] = value
        field_columns[f"{prefix}_{name}_quality"] = quality
        field_columns[f"{prefix}_{name}_reason"] = reason
    quality_column = "qfq_price_quality" if prefix == "qfq" else "price_quality"
    reason_column = "qfq_price_reason" if prefix == "qfq" else "price_reason"
    known_values = {
        name: values[name]
        for name, quality in zip(names, qualities, strict=True)
        if quality == "OBSERVED"
    }
    high_value = known_values.get("high")
    low_value = known_values.get("low")
    if (
        high_value is not None
        and any(value > high_value for value in known_values.values())
    ) or (
        low_value is not None
        and any(value < low_value for value in known_values.values())
    ):
        raise BaoStockPriceFactsError("PRICE_OHLC_INVALID", f"{prefix}OHLC区间关系非法")
    if all(quality == "OBSERVED" for quality in qualities):
        return {**field_columns, quality_column: "OBSERVED", reason_column: None}
    group_quality = (
        "BAD_VALUE"
        if "BAD_VALUE" in qualities
        else "NOT_APPLICABLE"
        if all(item == "NOT_APPLICABLE" for item in qualities)
        else "UNKNOWN"
    )
    return {
        **field_columns,
        quality_column: group_quality,
        reason_column: _field_reason(reasons),
    }


def _unknown_price_group(prefix: str, reason: str) -> dict[str, Any]:
    quality_column = "qfq_price_quality" if prefix == "qfq" else "price_quality"
    reason_column = "qfq_price_reason" if prefix == "qfq" else "price_reason"
    fields = {
        column: value
        for name in ("open", "high", "low", "close")
        for column, value in (
            (f"{prefix}_{name}", None),
            (f"{prefix}_{name}_quality", "UNKNOWN"),
            (f"{prefix}_{name}_reason", reason),
        )
    }
    return {**fields, quality_column: "UNKNOWN", reason_column: reason}


def _coordinate_schema(
    record: Any,
    attempt: Mapping[str, Any],
    coordinate: str,
) -> tuple[str, ...] | None:
    schemas = _get(record, "response_fields_by_coordinate")
    fields = schemas.get(coordinate) if isinstance(schemas, Mapping) else None
    if fields is None:
        short = "raw" if coordinate == RAW_COORDINATE else "qfq"
        for attribute in (
            f"{short}_returned_fields",
            f"{short}_response_fields",
            f"{coordinate.lower()}_response_fields",
        ):
            fields = _get(record, attribute)
            if fields is not None:
                break
    if fields is None:
        fields = attempt.get("returned_fields")
    if fields is None and coordinate == RAW_COORDINATE:
        observation = _get(record, "raw_observation")
        fields = (
            _get(observation, "returned_fields") if observation is not None else None
        )
    if fields is None and coordinate == QFQ_COORDINATE:
        observation = _get(record, "qfq_observation")
        fields = (
            _get(observation, "returned_fields") if observation is not None else None
        )
    if fields is None:
        return None
    if isinstance(fields, (str, bytes)) or not isinstance(fields, Sequence):
        if not _request_complete(attempt):
            return None
        raise BaoStockPriceFactsError(
            "RESPONSE_FIELDS_INVALID", "来源响应字段schema必须为字符串列表"
        )
    normalized = tuple(str(item) for item in fields)
    if (
        not normalized
        or len(normalized) != len(set(normalized))
        or any(not item or item != item.strip() for item in normalized)
    ):
        if not _request_complete(attempt):
            return None
        raise BaoStockPriceFactsError(
            "RESPONSE_FIELDS_INVALID", "来源响应字段schema为空、重复或含首尾空格"
        )
    return tuple(sorted(normalized))


def _market_board(source_symbol: str) -> tuple[str, str]:
    market, code = source_symbol.split(".", 1)
    if market == "BJ":
        return market, "BEIJING_BOARD"
    if market == "SH" and code.startswith(("688", "689")):
        return market, "STAR_BOARD"
    if market == "SZ" and code.startswith(("300", "301", "302")):
        return market, "GEM"
    return market, "MAIN_BOARD"


def _request_complete(row: Mapping[str, Any]) -> bool:
    return row.get("request_status") in {"COMPLETED", "NO_DATA"}


def _unknown_field(reason: str) -> FieldValue:
    return FieldValue(value=None, quality="UNKNOWN_DATA", reason=reason)


def _activity_field(
    observation: Any,
    name: str,
    *,
    request_complete: bool,
    integer: bool = False,
    coordinate_prefix: str = "raw",
) -> tuple[Any, str, str | None]:
    if observation is None:
        reason = (
            f"{coordinate_prefix.upper()}_BAR_NOT_RETURNED"
            if request_complete
            else f"{coordinate_prefix.upper()}_REQUEST_NOT_COMPLETED"
        )
        field = _unknown_field(reason)
    else:
        field = _get(observation, name)
        if field is None:
            field = _unknown_field(f"{coordinate_prefix.upper()}_FIELD_NOT_RETURNED")
    is_numeric = name in {"amount", "turn", "volume"}
    result, quality, reason = _field_value(
        field,
        label=f"{coordinate_prefix}_{name}",
        numeric=is_numeric,
        integer=integer,
        default_reason=f"{coordinate_prefix.upper()}_FIELD_UNKNOWN",
    )
    if name in {"tradestatus", "is_st"} and quality == "OBSERVED":
        if result not in {"0", "1"}:
            raise BaoStockPriceFactsError(
                "STATUS_VALUE_INVALID", f"{coordinate_prefix}_{name}必须为0或1"
            )
    if name in {"amount", "volume", "turn"} and quality == "OBSERVED" and result < 0:
        raise BaoStockPriceFactsError(
            "ACTIVITY_VALUE_INVALID", f"{coordinate_prefix}_{name}不能为负数"
        )
    return result, quality, reason


def _raw_payload(
    record: Any,
    *,
    request_complete: bool,
    response_fields: tuple[str, ...] | None,
) -> dict[str, Any]:
    observation = _get(record, "raw_observation")
    if observation is not None:
        if _get(observation, "adjustment_flag") != "3":
            raise BaoStockPriceFactsError(
                "RAW_ADJUSTMENT_FLAG_INVALID", "RAW观察必须来自adjustflag=3"
            )
        if _get(observation, "price_coordinate") != RAW_COORDINATE:
            raise BaoStockPriceFactsError(
                "RAW_COORDINATE_INVALID", "RAW观察坐标标识不匹配"
            )
        group = _price_group(
            observation,
            prefix="raw",
            unavailable_reason="RAW_OHLC_UNKNOWN",
        )
        preclose_field = _get(observation, "preclose")
        if preclose_field is None:
            preclose_field = _unknown_field("RAW_PRECLOSE_NOT_RETURNED")
        preclose, preclose_quality, preclose_reason = _field_value(
            preclose_field,
            label="raw_preclose",
            numeric=True,
            default_reason="RAW_PRECLOSE_UNKNOWN",
        )
        if preclose_quality == "OBSERVED" and preclose <= 0:
            raise BaoStockPriceFactsError("PRECLOSE_INVALID", "RAW前收盘价必须为正数")
    else:
        reason = (
            "RAW_BAR_NOT_RETURNED" if request_complete else "RAW_REQUEST_NOT_COMPLETED"
        )
        group = {
            **_unknown_price_group("raw", reason),
        }
        preclose = None
        preclose_quality = "UNKNOWN"
        preclose_reason = reason

    activity: dict[str, Any] = {}
    for field_name, storage_name, numeric, integer in (
        ("amount", "raw_amount", True, False),
        ("volume", "raw_volume", True, True),
        ("turn", "raw_turn_value", True, False),
        ("tradestatus", "raw_tradestatus_value", False, False),
        ("is_st", "raw_is_st_value", False, False),
    ):
        value, quality, reason = _activity_field(
            observation,
            field_name,
            request_complete=request_complete,
            integer=integer,
        )
        if field_name in {"amount", "volume", "turn"} and not numeric:
            raise BaoStockPriceFactsError(
                "FIELD_CONTRACT_INVALID", "活动值数值合同错误"
            )
        if field_name == "amount":
            activity.update(
                raw_amount=value,
                raw_amount_quality=(
                    "RAW_SOURCE_VALUE_OBSERVED" if quality == "OBSERVED" else quality
                ),
                raw_amount_reason=reason,
                amount_quality=quality,
                amount_reason=reason,
                amount_unit_status=(
                    "CNY_VERIFIED" if observation is not None else "UNIT_UNVERIFIED"
                ),
            )
        elif field_name == "volume":
            activity.update(
                raw_volume=value,
                raw_volume_quality=(
                    "RAW_SOURCE_VALUE_OBSERVED" if quality == "OBSERVED" else quality
                ),
                raw_volume_reason=reason,
                volume_quality=quality,
                volume_reason=reason,
                volume_unit_status=(
                    "SHARES_VERIFIED" if observation is not None else "UNIT_UNVERIFIED"
                ),
            )
        else:
            prefix = "raw_turn" if field_name == "turn" else f"raw_{field_name}"
            activity[f"{prefix}_value"] = value
            activity[f"{prefix}_quality"] = quality
            activity[f"{prefix}_reason"] = reason
    if observation is None:
        bar_status = "TARGET_MISSING" if request_complete else "READ_FAILED"
        bar_reason = (
            "RAW_BAR_NOT_RETURNED" if request_complete else "RAW_REQUEST_NOT_COMPLETED"
        )
    else:
        bar_status = "TARGET_PRESENT"
        bar_reason = None
    return {
        **group,
        "raw_preclose": preclose,
        "raw_preclose_quality": preclose_quality,
        "raw_preclose_reason": preclose_reason,
        "raw_response_session_date": (
            _get(observation, "session_date") if observation is not None else None
        ),
        "raw_response_source_code": (
            _get(observation, "source_code") if observation is not None else None
        ),
        "raw_adjustflag": 3 if observation is not None else None,
        "raw_response_fields": list(response_fields) if response_fields else None,
        **activity,
        "bar_status": bar_status,
        "bar_reason": bar_reason,
    }


def _qfq_payload(
    record: Any,
    *,
    request_complete: bool,
    response_fields: tuple[str, ...] | None,
) -> dict[str, Any]:
    observation = _get(record, "qfq_observation")
    legacy_ohlc = _get(record, "qfq_ohlc")
    if observation is None and legacy_ohlc is not None:
        raise BaoStockPriceFactsError(
            "QFQ_RESPONSE_IDENTITY_REQUIRED",
            "QFQ价格行必须绑定adjustflag=2响应身份；不能仅凭旧式OHLC对象创建观察值",
        )
    qfq = observation
    if qfq is None:
        reason = (
            "QFQ_BAR_NOT_RETURNED" if request_complete else "QFQ_REQUEST_NOT_COMPLETED"
        )
        price = {
            **_unknown_price_group("qfq", reason),
        }
        preclose = (None, "UNKNOWN", reason)
    else:
        if observation is not None and (
            _get(observation, "adjustment_flag") != "2"
            or _get(observation, "price_coordinate") != QFQ_COORDINATE
        ):
            raise BaoStockPriceFactsError(
                "QFQ_ADJUSTMENT_FLAG_INVALID",
                "QFQ 坐标行必须标记为 adjustflag=2 / FORWARD_ADJUSTED",
            )
        price = _price_group(qfq, prefix="qfq", unavailable_reason="QFQ_OHLC_UNKNOWN")
        preclose_field = _get(qfq, "preclose")
        if preclose_field is None:
            preclose_field = _unknown_field("QFQ_PRECLOSE_NOT_RETURNED")
        preclose_value, preclose_quality, preclose_reason = _field_value(
            preclose_field,
            label="qfq_preclose",
            numeric=True,
            default_reason="QFQ_PRECLOSE_UNKNOWN",
        )
        if preclose_quality == "OBSERVED" and preclose_value <= 0:
            raise BaoStockPriceFactsError("PRECLOSE_INVALID", "QFQ前收盘价必须为正数")
        preclose = (preclose_value, preclose_quality, preclose_reason)

    activity: dict[str, Any] = {}
    for field_name, value_column, quality_column, reason_column, integer in (
        ("amount", "qfq_amount", "qfq_amount_quality", "qfq_amount_reason", False),
        ("volume", "qfq_volume", "qfq_volume_quality", "qfq_volume_reason", True),
        ("turn", "qfq_turn_value", "qfq_turn_quality", "qfq_turn_reason", False),
        (
            "tradestatus",
            "qfq_tradestatus_value",
            "qfq_tradestatus_quality",
            "qfq_tradestatus_reason",
            False,
        ),
        ("is_st", "qfq_is_st_value", "qfq_is_st_quality", "qfq_is_st_reason", False),
    ):
        value, quality, reason = _activity_field(
            observation,
            field_name,
            request_complete=request_complete,
            integer=integer,
            coordinate_prefix="qfq",
        )
        activity[value_column] = value
        activity[quality_column] = quality
        activity[reason_column] = reason
        if field_name == "amount":
            activity["qfq_amount_unit_status"] = (
                "CNY_VERIFIED" if observation is not None else None
            )
        elif field_name == "volume":
            activity["qfq_volume_unit_status"] = (
                "SHARES_VERIFIED" if observation is not None else None
            )

    if observation is not None:
        bar_status = "TARGET_PRESENT"
        bar_reason = None
    else:
        bar_status = "TARGET_MISSING" if request_complete else "READ_FAILED"
        bar_reason = (
            "QFQ_BAR_NOT_RETURNED" if request_complete else "QFQ_REQUEST_NOT_COMPLETED"
        )
    return {
        **price,
        "qfq_response_session_date": (
            _get(observation, "session_date") if observation is not None else None
        ),
        "qfq_response_source_code": (
            _get(observation, "source_code") if observation is not None else None
        ),
        "qfq_adjustflag": 2 if observation is not None else None,
        "qfq_response_fields": list(response_fields) if response_fields else None,
        "qfq_bar_status": bar_status,
        "qfq_bar_reason": bar_reason,
        "qfq_preclose": preclose[0],
        "qfq_preclose_quality": preclose[1],
        "qfq_preclose_reason": preclose[2],
        **activity,
    }


def _board_for_symbol(source_symbol: str) -> tuple[str, str]:
    classification = classify_baostock_board(source_symbol)
    if classification is None or classification[1] not in {
        "MAIN_BOARD",
        "GEM",
        "STAR_BOARD",
        "BEIJING_BOARD",
    }:
        raise BaoStockPriceFactsError(
            "SOURCE_BOARD_UNSUPPORTED", "BaoStock来源代码不属于可持久化的A股板别"
        )
    return classification


def _source_code(record: Any, source_symbol: str) -> str:
    code = _get(record, "source_code", _get(record, "requested_code"))
    if code is None:
        observation = _get(record, "raw_observation")
        code = _get(observation, "source_code") if observation is not None else None
    if not isinstance(code, str) or normalize_baostock_symbol(code) != source_symbol:
        raise BaoStockPriceFactsError(
            "SOURCE_CODE_MISMATCH",
            "价格行必须保存请求响应中的真实lowercase BaoStock source_code",
        )
    return code


def _status_reason(row: Mapping[str, Any], *, fallback: str) -> str:
    value = row.get("last_error_code") or row.get("last_error_message") or fallback
    return str(value)[:1000]


def _raw_activity_payload(
    observation: Any,
    *,
    request_complete: bool,
    request_row: Mapping[str, Any],
) -> dict[str, Any]:
    reason = (
        "RAW_BAR_NOT_RETURNED"
        if request_complete
        else _status_reason(request_row, fallback="RAW_REQUEST_NOT_COMPLETED")
    )
    output: dict[str, Any] = {}
    for field_name, prefix, numeric, integer in (
        ("amount", "raw_amount", True, False),
        ("volume", "raw_volume", True, True),
        ("turn", "raw_turn", True, False),
        ("tradestatus", "raw_tradestatus", False, False),
        ("is_st", "raw_is_st", False, False),
    ):
        field = _get(observation, field_name) if observation is not None else None
        if field is None:
            field = _unknown_field(reason)
        value, quality, field_reason = _field_value(
            field,
            label=prefix,
            numeric=numeric,
            integer=integer,
            default_reason=reason,
        )
        if field_name in {"tradestatus", "is_st"} and quality == "OBSERVED":
            if value not in {"0", "1"}:
                raise BaoStockPriceFactsError(
                    "STATUS_VALUE_INVALID", f"{prefix}必须为0或1"
                )
        if (
            field_name in {"amount", "volume", "turn"}
            and quality == "OBSERVED"
            and value < 0
        ):
            raise BaoStockPriceFactsError(
                "ACTIVITY_VALUE_INVALID", f"{prefix}不能为负数"
            )
        if field_name == "amount":
            output.update(
                raw_amount=value,
                raw_amount_quality=(
                    "RAW_SOURCE_VALUE_OBSERVED" if quality == "OBSERVED" else quality
                ),
                raw_amount_reason=field_reason,
                amount_quality=quality,
                amount_reason=field_reason,
                amount_unit_status=(
                    "CNY_VERIFIED" if observation is not None else "UNIT_UNVERIFIED"
                ),
            )
        elif field_name == "volume":
            output.update(
                raw_volume=value,
                raw_volume_quality=(
                    "RAW_SOURCE_VALUE_OBSERVED" if quality == "OBSERVED" else quality
                ),
                raw_volume_reason=field_reason,
                volume_quality=quality,
                volume_reason=field_reason,
                volume_unit_status=(
                    "SHARES_VERIFIED" if observation is not None else "UNIT_UNVERIFIED"
                ),
            )
        else:
            output[f"{prefix}_value"] = value
            output[f"{prefix}_quality"] = quality
            output[f"{prefix}_reason"] = field_reason
    return output


def _raw_preclose_payload(
    observation: Any,
    *,
    request_complete: bool,
    request_row: Mapping[str, Any],
) -> dict[str, Any]:
    if observation is None:
        reason = (
            "RAW_BAR_NOT_RETURNED"
            if request_complete
            else _status_reason(request_row, fallback="RAW_REQUEST_NOT_COMPLETED")
        )
        return {
            "raw_preclose": None,
            "raw_preclose_quality": "UNKNOWN",
            "raw_preclose_reason": reason,
        }
    field = _get(observation, "preclose")
    if field is None:
        field = _unknown_field("RAW_PRECLOSE_NOT_RETURNED")
    value, quality, reason = _field_value(
        field,
        label="raw_preclose",
        numeric=True,
        default_reason="RAW_PRECLOSE_UNKNOWN",
    )
    if quality == "OBSERVED" and value <= 0:
        raise BaoStockPriceFactsError("PRECLOSE_INVALID", "RAW前收盘价必须为正数")
    return {
        "raw_preclose": value,
        "raw_preclose_quality": quality,
        "raw_preclose_reason": reason,
    }


def _attempts_complete(status: str) -> bool:
    return status in {"COMPLETED", "NO_DATA"}


_REQUIRED_COORDINATE_FIELDS = frozenset(
    {
        "adjustflag",
        "amount",
        "close",
        "code",
        "date",
        "high",
        "isST",
        "low",
        "open",
        "preclose",
        "tradestatus",
        "turn",
        "volume",
    }
)


def _compatible_coordinate_schemas(
    left: Sequence[str],
    right: Sequence[str],
) -> tuple[str, ...] | None:
    """校验 RAW/QFQ 响应表头兼容性：无重复字段且共同交集完整覆盖正式核心字段。"""
    if isinstance(left, (str, bytes)) or isinstance(right, (str, bytes)):
        return None
    if any(not isinstance(f, str) or not f.strip() for f in left) or any(
        not isinstance(f, str) or not f.strip() for f in right
    ):
        return None
    left_set, right_set = set(left), set(right)
    if len(left_set) != len(left) or len(right_set) != len(right):
        return None
    common = left_set & right_set
    return (
        tuple(sorted(common)) if _REQUIRED_COORDINATE_FIELDS.issubset(common) else None
    )


def _attempt_schema(
    record: Any,
    request_row: Mapping[str, Any],
    coordinate: str,
) -> tuple[str, ...] | None:
    schema = _coordinate_schema(record, request_row, coordinate)
    if schema is None and request_row.get("request_status") in {"COMPLETED", "NO_DATA"}:
        raise BaoStockPriceFactsError(
            "RESPONSE_FIELDS_MISSING", f"{coordinate}成功响应缺少真实returned_fields"
        )
    return schema


def _record_keys(
    records: Sequence[Any],
    eligible_codes: Mapping[str, tuple[str, tuple[date, ...]]],
    *,
    raw_requests: Mapping[str, Mapping[str, Any]],
    qfq_requests: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[tuple[str, date], Any], dict[tuple[str, str], tuple[str, ...]]]:
    by_key: dict[tuple[str, date], Any] = {}
    schemas: dict[tuple[str, str], tuple[str, ...]] = {}
    if isinstance(records, (str, bytes)) or not isinstance(records, Sequence):
        raise BaoStockPriceFactsError("PRICE_RECORDS_INVALID", "价格批次记录必须为序列")
    for record in records:
        raw_symbol = _get(record, "source_symbol")
        session = _get(record, "session_date")
        if type(session) is not date:
            raise BaoStockPriceFactsError(
                "PRICE_RECORDS_INVALID", "价格记录会话日期无效"
            )
        _, symbol = _normalized_code(raw_symbol)
        source_code = _source_code(record, symbol)
        eligible = eligible_codes.get(source_code)
        if eligible is None or session not in eligible[1]:
            raise BaoStockPriceFactsError(
                "PRICE_RECORD_OUTSIDE_ELIGIBLE_WINDOW",
                f"价格记录{symbol}/{session.isoformat()}不在query_stock_basic有效窗口",
            )
        key = (symbol, session)
        if key in by_key:
            raise BaoStockPriceFactsError(
                "PRICE_RECORD_DUPLICATE", "捕获批次重复证券会话行"
            )
        by_key[key] = record
        for coordinate, request_map in (
            (RAW_COORDINATE, raw_requests),
            (QFQ_COORDINATE, qfq_requests),
        ):
            request = request_map[source_code]
            fields = _attempt_schema(record, request, coordinate)
            if fields is not None:
                prior = schemas.get((source_code, coordinate))
                if prior is not None and prior != fields:
                    raise BaoStockPriceFactsError(
                        "RESPONSE_FIELDS_INCONSISTENT",
                        f"同一捕获中{source_code}的{coordinate}returned_fields发生变化",
                    )
                schemas[(source_code, coordinate)] = fields
    for source_code, (_symbol, sessions) in eligible_codes.items():
        raw_complete = _attempts_complete(raw_requests[source_code]["request_status"])
        qfq_complete = _attempts_complete(qfq_requests[source_code]["request_status"])
        if raw_complete or qfq_complete:
            missing = [
                session
                for session in sessions
                if (eligible_codes[source_code][0], session) not in by_key
            ]
            if missing:
                raise BaoStockPriceFactsError(
                    "PRICE_WINDOW_RECORDS_INCOMPLETE",
                    f"{source_code}有效窗口缺少{len(missing)}条NoBar/质量记录",
                )
        if raw_complete and qfq_complete:
            raw_fields = schemas.get((source_code, RAW_COORDINATE))
            qfq_fields = schemas.get((source_code, QFQ_COORDINATE))
            if (
                raw_fields is None
                or qfq_fields is None
                or _compatible_coordinate_schemas(raw_fields, qfq_fields) is None
            ):
                raise BaoStockPriceFactsError(
                    "RESPONSE_FIELDS_COORDINATE_MISMATCH",
                    f"{source_code}的RAW/QFQ实际响应字段schema不同",
                )
    return by_key, schemas


def _persist_capture_requests(
    cursor: Any,
    *,
    capture_id: int,
    range_start: date,
    range_end: date,
    eligible_codes: Mapping[str, tuple[str, tuple[date, ...]]],
    request_rows: Mapping[tuple[str, str], Mapping[str, Any]],
    batch_started_at: datetime,
    batch_completed_at: datetime,
    allow_revision: bool = False,
    verified_days_by_key: Mapping[tuple[str, str], set[date]] | None = None,
    blocked_regression_by_key: Mapping[tuple[str, str], Mapping[str, Any]]
    | None = None,
) -> tuple[
    dict[tuple[str, str], dict[str, Any]],
    dict[tuple[str, str], str | None],
    int,
]:
    codes = sorted(eligible_codes)
    cursor.execute(
        """SELECT source_code,adjustment_flag,range_start_session,range_end_session,
                  eligible_start_session,eligible_end_session,request_status,
                  attempt_count,completed_through_session,response_row_count,
                  last_attempt_started_at,last_attempt_completed_at,retry_after,
                  last_error_code,last_error_message,returned_fields
           FROM stock.source_capture_requests
           WHERE capture_id=%s AND source_code=ANY(%s::text[])
           FOR UPDATE""",
        (capture_id, codes),
    )
    existing = {(str(row[0]), str(row[1])): row for row in cursor.fetchall()}
    written: dict[tuple[str, str], dict[str, Any]] = {}
    previous_statuses = {key: str(row[6]) for key, row in existing.items()}
    insert_sql = """INSERT INTO stock.source_capture_requests
        (capture_id,source_code,adjustment_flag,range_start_session,range_end_session,
         eligible_start_session,eligible_end_session,request_status,attempt_count,
         completed_through_session,response_row_count,last_attempt_started_at,
         last_attempt_completed_at,retry_after,last_error_code,last_error_message,
         returned_fields,updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp())
        ON CONFLICT (capture_id,source_code,adjustment_flag) DO UPDATE SET
          request_status=EXCLUDED.request_status,
          attempt_count=EXCLUDED.attempt_count,
          completed_through_session=EXCLUDED.completed_through_session,
          response_row_count=EXCLUDED.response_row_count,
          last_attempt_started_at=EXCLUDED.last_attempt_started_at,
          last_attempt_completed_at=EXCLUDED.last_attempt_completed_at,
          retry_after=EXCLUDED.retry_after,
          last_error_code=EXCLUDED.last_error_code,
          last_error_message=EXCLUDED.last_error_message,
          returned_fields=EXCLUDED.returned_fields,
          updated_at=clock_timestamp()"""
    rows = []
    for key, incoming in request_rows.items():
        source_code, adjustment_flag = key
        _symbol, eligible_sessions = eligible_codes[source_code]
        if not eligible_sessions:
            continue
        eligible_start = eligible_sessions[0]
        eligible_end = eligible_sessions[-1]
        attempt_count = int(incoming["attempt_count"])
        response_row_count = int(incoming["response_row_count"])
        status = str(incoming["request_status"])
        old = existing.get(key)
        last_started = _parse_optional_clock(
            incoming.get("last_attempt_started_at"), label="来源请求开始时间"
        )
        last_completed = _parse_optional_clock(
            incoming.get("last_attempt_completed_at"), label="来源请求完成时间"
        )
        retry_after = _parse_optional_clock(
            incoming.get("retry_after"), label="请求重试时刻"
        )
        error_code = incoming.get("last_error_code")
        error_message = incoming.get("last_error_message")
        returned_fields = incoming.get("returned_fields")
        if attempt_count > 0:
            last_started = last_started or batch_started_at
            last_completed = last_completed or batch_completed_at
        if status in {"COMPLETED", "NO_DATA"}:
            completed_through = range_end
            error_code = None
            error_message = None
        else:
            completed_through = None
            if status in {"RETRYABLE_FAILURE", "PERMANENT_FAILURE"}:
                error_code = error_code or status
                error_message = error_message or str(error_code)
        if old is not None:
            if (
                old[2] != range_start
                or old[3] != range_end
                or old[4] != eligible_start
                or old[5] != eligible_end
            ):
                raise BaoStockPriceFactsError(
                    "CAPTURE_REQUEST_WINDOW_CONFLICT",
                    f"同一捕获证券{source_code}的请求会话/有效窗口发生变化",
                )
            old_status = str(old[6])
            old_attempts = int(old[7])
            old_response_count = int(old[9])
            old_returned_fields = tuple(old[15] or ()) or None
            old_resolved = old_status in {"COMPLETED", "NO_DATA"}
            new_resolved = status in {"COMPLETED", "NO_DATA"}
            reg_info = (
                blocked_regression_by_key.get(key)
                if isinstance(blocked_regression_by_key, Mapping)
                else None
            )
            if allow_revision and reg_info:
                written_valid_days = reg_info.get("written_valid_days") or ()
                if old_resolved and not written_valid_days:
                    # S17：显式重算整窗/全部命中降质拦截且无任何合法新日写入时，
                    # 100% 保持同 capture 旧合法请求的 status/count/clock/returned_fields 纹丝不动，跳过 UPSERT。
                    written[key] = {
                        "capture_id": capture_id,
                        "source_code": source_code,
                        "adjustment_flag": adjustment_flag,
                        "range_start_session": old[2],
                        "range_end_session": old[3],
                        "eligible_start_session": old[4],
                        "eligible_end_session": old[5],
                        "request_status": old_status,
                        "attempt_count": old_attempts,
                        "completed_through_session": old[8],
                        "response_row_count": old_response_count,
                        "last_attempt_started_at": old[10],
                        "last_attempt_completed_at": old[11],
                        "retry_after": old[12],
                        "last_error_code": old[13],
                        "last_error_message": old[14],
                        "returned_fields": list(old_returned_fields)
                        if old_returned_fields is not None
                        else None,
                    }
                    continue
                if old_resolved and written_valid_days:
                    # S17：混合窗口（部分日合法修订、部分日降质被拦截）：
                    # 同 capture 必须维持合法请求状态与不降级的响应行数/表头，防止旧保留行来源证据退化。
                    if old_status == "COMPLETED" and status == "NO_DATA":
                        status = old_status
                    response_row_count = max(old_response_count, response_row_count)
                    completed_through = old[8] or completed_through
                    if old_returned_fields is not None and (
                        returned_fields is None
                        or _compatible_coordinate_schemas(
                            old_returned_fields, returned_fields
                        )
                        is None
                    ):
                        returned_fields = old_returned_fields
            request_changed = (
                old_status != status
                or old_response_count != response_row_count
                or (
                    old_returned_fields is not None
                    and returned_fields is not None
                    and old_returned_fields != tuple(returned_fields)
                )
            )
            if not allow_revision and old_resolved and new_resolved and request_changed:
                # S16-2：请求成功（COMPLETED/NO_DATA）不等于业务事实已完整核验；
                # 仅当有效窗口内全部日期均已通过 completeness_ledger 唯一合法覆盖判据时，
                # 才严格锁定旧请求内容。若窗口存在未核验缺口（如未知缺 Bar 或坏来源证据），
                # 允许正常 FILL 恢复更新，同时严禁将已有合法日的 COMPLETED 退化为 NO_DATA 或减少行数。
                if verified_days_by_key is None:
                    window_verified_complete = True
                    has_any_verified_day = True
                else:
                    v_days = verified_days_by_key.get(key, set())
                    window_verified_complete = all(
                        d in v_days for d in eligible_sessions
                    )
                    has_any_verified_day = any(d in v_days for d in eligible_sessions)
                if window_verified_complete:
                    raise BaoStockPriceFactsError(
                        "CAPTURE_REQUEST_CONTENT_CONFLICT",
                        f"同一捕获证券{source_code}/{adjustment_flag}响应行数或完成状态发生变化",
                    )
                if has_any_verified_day and (
                    (old_status == "COMPLETED" and status == "NO_DATA")
                    or (
                        old_status == "COMPLETED"
                        and status == "COMPLETED"
                        and response_row_count < old_response_count
                    )
                    or (
                        old_returned_fields is not None
                        and returned_fields is not None
                        and _compatible_coordinate_schemas(
                            old_returned_fields, returned_fields
                        )
                        is None
                    )
                ):
                    raise BaoStockPriceFactsError(
                        "CAPTURE_REQUEST_CONTENT_CONFLICT",
                        f"同一捕获证券{source_code}/{adjustment_flag}响应行数或完成状态发生非法退化",
                    )
            attempt_count = max(old_attempts, attempt_count)
            if old_resolved and not new_resolved:
                status = old_status
                response_row_count = old_response_count
                completed_through = old[8]
                retry_after = old[12]
                error_code = None
                error_message = None
                returned_fields = old_returned_fields
            elif (
                not new_resolved
                and old_status
                in {
                    "RETRYABLE_FAILURE",
                    "PERMANENT_FAILURE",
                }
                and status == "PENDING"
            ):
                status = old_status
                response_row_count = old_response_count
                retry_after = old[12]
                error_code = old[13]
                error_message = old[14]
                returned_fields = old_returned_fields
            last_started = last_started or old[10]
            last_completed = last_completed or old[11]
            if returned_fields is None:
                returned_fields = old_returned_fields
        else:
            reg_info = (
                blocked_regression_by_key.get(key)
                if isinstance(blocked_regression_by_key, Mapping)
                else None
            )
            if allow_revision and reg_info:
                written_valid_days = reg_info.get("written_valid_days") or ()
                if not written_valid_days:
                    # S17：跨 capture 显式重算整窗无任何合法新日写入且命中旧合法值降质拦截时，
                    # 新 capture 不得标为 COMPLETED/NO_DATA 冒充成功，如实落盘 RETRYABLE_FAILURE。
                    status = "RETRYABLE_FAILURE"
                    completed_through = None
                    response_row_count = 0
                    error_code = "QUALITY_REGRESSION_BLOCKED"
                    error_message = (
                        "显式重算响应发生未核证空值或质量退化，已保护既有合法事实"
                    )
        if (
            last_started is not None
            and last_completed is not None
            and last_completed < last_started
        ):
            raise BaoStockPriceFactsError(
                "REQUEST_CLOCK_ORDER_INVALID", "来源请求完成时刻早于开始时刻"
            )
        row = {
            "capture_id": capture_id,
            "source_code": source_code,
            "adjustment_flag": adjustment_flag,
            "range_start_session": range_start,
            "range_end_session": range_end,
            "eligible_start_session": eligible_start,
            "eligible_end_session": eligible_end,
            "request_status": status,
            "attempt_count": attempt_count,
            "completed_through_session": completed_through,
            "response_row_count": response_row_count,
            "last_attempt_started_at": last_started,
            "last_attempt_completed_at": last_completed,
            "retry_after": retry_after,
            "last_error_code": error_code,
            "last_error_message": error_message,
            "returned_fields": list(returned_fields)
            if returned_fields is not None
            else None,
        }
        written[key] = row
        rows.append(
            tuple(
                row[name]
                for name in (
                    "capture_id",
                    "source_code",
                    "adjustment_flag",
                    "range_start_session",
                    "range_end_session",
                    "eligible_start_session",
                    "eligible_end_session",
                    "request_status",
                    "attempt_count",
                    "completed_through_session",
                    "response_row_count",
                    "last_attempt_started_at",
                    "last_attempt_completed_at",
                    "retry_after",
                    "last_error_code",
                    "last_error_message",
                    "returned_fields",
                )
            )
        )
    for row in rows:
        cursor.execute(insert_sql, row)
    return written, previous_statuses, len(rows)


def _coordinate_observed_clock(
    *,
    complete: bool,
    has_bar: bool,
    bar_captured_at: Any,
    request: Mapping[str, Any],
    fallback_started_at: datetime,
    fallback_completed_at: datetime,
    label: str,
) -> tuple[datetime | None, datetime | None]:
    if not complete:
        return None, None
    req_started = (
        _parse_optional_clock(
            request.get("last_attempt_started_at"), label=f"{label}请求开始时间"
        )
        or fallback_started_at
    )
    req_completed = (
        _parse_optional_clock(
            request.get("last_attempt_completed_at"), label=f"{label}请求完成时间"
        )
        or fallback_completed_at
    )
    if has_bar:
        row_captured = _parse_optional_clock(
            bar_captured_at, label=f"{label}逐日捕获时间"
        )
        completed_at = row_captured if row_captured is not None else req_completed
    else:
        completed_at = req_completed
    started_at = req_started if req_started <= completed_at else completed_at
    return started_at, completed_at


def _build_price_row(
    record: Any,
    *,
    source_code: str,
    source_symbol: str,
    session: date,
    capture_id: int,
    unit_contract_version: str,
    returned_fields: tuple[str, ...],
    raw_request: Mapping[str, Any],
    qfq_request: Mapping[str, Any],
    observed_started_at: datetime,
    observed_completed_at: datetime,
) -> dict[str, Any]:
    raw_complete = _attempts_complete(str(raw_request["request_status"]))
    qfq_complete = _attempts_complete(str(qfq_request["request_status"]))
    raw_observation = _get(record, "raw_observation")
    qfq_ohlc = _get(record, "qfq_ohlc", _get(record, "qfq_observation"))
    qfq_observation = _get(record, "qfq_observation")
    if raw_observation is not None:
        if not raw_complete:
            raise BaoStockPriceFactsError(
                "RAW_OBSERVATION_WITH_FAILED_REQUEST",
                "RAW请求未完整成功却收到价格行，拒绝持久化未绑定来源事实",
            )
        if (
            _get(raw_observation, "session_date") != session
            or _get(raw_observation, "adjustment_flag") != "3"
            or _get(raw_observation, "price_coordinate") != RAW_COORDINATE
            or normalize_baostock_symbol(_get(raw_observation, "source_code"))
            != source_symbol
            or _get(raw_observation, "unit_contract_version") != unit_contract_version
        ):
            raise BaoStockPriceFactsError(
                "RAW_OBSERVATION_IDENTITY_MISMATCH",
                "RAW观察与capture/证券/会话/单位合同不一致",
            )
    if qfq_observation is not None:
        if not qfq_complete:
            raise BaoStockPriceFactsError(
                "QFQ_OBSERVATION_WITH_FAILED_REQUEST",
                "QFQ请求未完整成功却收到响应行，拒绝持久化未绑定来源事实",
            )
        if (
            _get(qfq_observation, "session_date") != session
            or _get(qfq_observation, "adjustment_flag") != "2"
            or _get(qfq_observation, "price_coordinate") != QFQ_COORDINATE
            or normalize_baostock_symbol(_get(qfq_observation, "source_code"))
            != source_symbol
            or _get(qfq_observation, "unit_contract_version") != unit_contract_version
        ):
            raise BaoStockPriceFactsError(
                "QFQ_OBSERVATION_IDENTITY_MISMATCH",
                "QFQ响应与capture/证券/会话/单位合同不一致",
            )
    if qfq_ohlc is not None and not qfq_complete:
        raise BaoStockPriceFactsError(
            "QFQ_OBSERVATION_WITH_FAILED_REQUEST",
            "QFQ请求未完整成功却收到价格行，拒绝持久化未绑定来源事实",
        )

    raw_fields = _coordinate_schema(record, raw_request, RAW_COORDINATE)
    qfq_fields = _coordinate_schema(record, qfq_request, QFQ_COORDINATE)
    raw_payload = _raw_payload(
        record, request_complete=raw_complete, response_fields=raw_fields
    )
    qfq_payload = _qfq_payload(
        record, request_complete=qfq_complete, response_fields=qfq_fields
    )
    market, board = _board_for_symbol(source_symbol)
    source_code, normalized_symbol = _normalized_code(source_code)
    if normalized_symbol != source_symbol:
        raise BaoStockPriceFactsError(
            "SOURCE_CODE_SYMBOL_MISMATCH", "source_code与source_symbol不匹配"
        )
    if raw_observation is None:
        bar_status = "TARGET_MISSING" if raw_complete else "READ_FAILED"
        bar_reason = (
            "RAW_BAR_NOT_RETURNED"
            if raw_complete
            else _status_reason(raw_request, fallback="RAW_REQUEST_NOT_COMPLETED")
        )
    else:
        bar_status = "TARGET_PRESENT"
        bar_reason = None
    raw_observed_started_at, raw_observed_completed_at = _coordinate_observed_clock(
        complete=raw_complete,
        has_bar=raw_observation is not None,
        bar_captured_at=_get(record, "raw_captured_at"),
        request=raw_request,
        fallback_started_at=observed_started_at,
        fallback_completed_at=observed_completed_at,
        label="RAW",
    )
    qfq_observed_started_at, qfq_observed_completed_at = _coordinate_observed_clock(
        complete=qfq_complete,
        has_bar=(qfq_observation is not None or qfq_ohlc is not None),
        bar_captured_at=_get(record, "qfq_captured_at"),
        request=qfq_request,
        fallback_started_at=observed_started_at,
        fallback_completed_at=observed_completed_at,
        label="QFQ",
    )
    return {
        "source_symbol": source_symbol,
        "market": market,
        "board": board,
        "session_date": session,
        "source_capture_id": capture_id,
        "raw_source_capture_id": capture_id if raw_complete else None,
        "qfq_source_capture_id": capture_id if qfq_complete else None,
        "raw_observed_started_at": raw_observed_started_at,
        "raw_observed_completed_at": raw_observed_completed_at,
        "qfq_observed_started_at": qfq_observed_started_at,
        "qfq_observed_completed_at": qfq_observed_completed_at,
        "bar_status": bar_status,
        "bar_reason": bar_reason,
        **raw_payload,
        **qfq_payload,
        "observed_started_at": observed_started_at,
        "observed_completed_at": observed_completed_at,
        "source_clock_role": _NON_PIT_CLOCK_ROLE,
        "source_available_at": None,
        "source_code": source_code,
        "returned_fields": list(returned_fields),
        "unit_contract_version": unit_contract_version,
    }


def _same_row_value(left: Any, right: Any) -> bool:
    if isinstance(left, datetime) and isinstance(right, str):
        try:
            right = datetime.fromisoformat(right.replace("Z", "+00:00"))
        except ValueError:
            return False
    elif isinstance(right, datetime) and isinstance(left, str):
        try:
            left = datetime.fromisoformat(left.replace("Z", "+00:00"))
        except ValueError:
            return False
    if isinstance(left, list) and isinstance(right, tuple):
        return tuple(left) == right
    if isinstance(left, tuple) and isinstance(right, list):
        return left == tuple(right)
    return left == right


def _existing_raw_verified_valid(
    existing: Mapping[str, Any] | None,
    *,
    verified_suspended_nobar: bool = False,
) -> bool:
    """判断已有行是否包含已落库合法 RAW（观测价、确证停牌 Present 行或已核验合法停牌 NoBar 行），用于普通 FILL 防跨 capture 覆盖。"""
    if not isinstance(existing, Mapping):
        return False
    if existing.get("raw_source_capture_id") is None:
        return False
    bar_status = existing.get("bar_status")
    if bar_status == "TARGET_MISSING":
        return bool(
            verified_suspended_nobar and existing.get("price_quality") == "UNKNOWN"
        )
    if bar_status != "TARGET_PRESENT":
        return False
    if existing.get("price_quality") == "OBSERVED":
        return True
    return (
        existing.get("raw_tradestatus_quality") == "OBSERVED"
        and str(existing.get("raw_tradestatus_value") or "") == "0"
    )


def _incoming_raw_verified_valid(
    incoming: Mapping[str, Any],
    *,
    request_status: str,
    response_row_count: int,
    verified_suspended_day: bool,
) -> bool:
    """S17：严格复用 completeness_ledger._build_verified_price_join_and_where_sql 的 RAW 合法覆盖分支，
    判定新进 incoming RAW 行是否构成经过核证的合法坐标事实。
    """
    bar_status = incoming.get("bar_status")
    if (
        request_status == "COMPLETED"
        and response_row_count > 0
        and bar_status == "TARGET_PRESENT"
        and (
            incoming.get("price_quality") == "OBSERVED"
            or (
                incoming.get("raw_tradestatus_quality") == "OBSERVED"
                and str(incoming.get("raw_tradestatus_value") or "") == "0"
            )
        )
    ):
        return True
    if (
        bar_status == "TARGET_MISSING"
        and incoming.get("price_quality") == "UNKNOWN"
        and verified_suspended_day
        and (
            (request_status == "NO_DATA" and response_row_count == 0)
            or (request_status == "COMPLETED" and response_row_count > 0)
        )
    ):
        return True
    return False


def _incoming_qfq_verified_valid(
    incoming: Mapping[str, Any],
    *,
    request_status: str,
    response_row_count: int,
    verified_suspended_day: bool,
    verified_ipo_day: bool,
    effective_raw_bar_status: str | None,
) -> bool:
    """S17：严格复用 completeness_ledger._build_verified_price_join_and_where_sql 的 QFQ 三条合法覆盖分支，
    判定新进 incoming QFQ 行是否构成经过核证的合法坐标事实。
    """
    qfq_bar_status = incoming.get("qfq_bar_status")
    if (
        request_status == "COMPLETED"
        and response_row_count > 0
        and qfq_bar_status == "TARGET_PRESENT"
        and (
            incoming.get("qfq_price_quality") == "OBSERVED"
            or (
                incoming.get("qfq_tradestatus_quality") == "OBSERVED"
                and str(incoming.get("qfq_tradestatus_value") or "") == "0"
            )
        )
    ):
        return True
    if (
        qfq_bar_status == "TARGET_MISSING"
        and incoming.get("qfq_price_quality") == "UNKNOWN"
        and verified_suspended_day
        and (
            (request_status == "NO_DATA" and response_row_count == 0)
            or (request_status == "COMPLETED" and response_row_count > 0)
        )
    ):
        return True
    if (
        verified_ipo_day
        and effective_raw_bar_status == "TARGET_PRESENT"
        and qfq_bar_status == "TARGET_MISSING"
        and incoming.get("qfq_bar_reason") == "QFQ_BAR_NOT_RETURNED"
        and incoming.get("qfq_price_quality") == "UNKNOWN"
        and request_status == "COMPLETED"
        and response_row_count > 0
    ):
        return True
    return False


def _merge_price_row(
    existing: Mapping[str, Any] | None,
    incoming: Mapping[str, Any],
    *,
    raw_attempt_status: str,
    qfq_attempt_status: str,
    prior_statuses: Mapping[tuple[str, str], str | None],
    source_code: str,
    allow_revision: bool = False,
    existing_raw_verified_nobar: bool = False,
    existing_raw_verified_valid: bool | None = None,
    existing_qfq_verified_valid: bool | None = None,
    incoming_raw_verified_valid: bool | None = None,
    incoming_qfq_verified_valid: bool | None = None,
) -> tuple[dict[str, Any], bool]:
    """只补齐未核验或失败坐标；复用唯一合法覆盖判据，保护已核验合法 RAW/QFQ 及原捕获证据，允许未核验缺口正常恢复。"""
    if existing is None:
        return dict(incoming), True
    merged = dict(existing)
    if existing.get("source_code") not in (None, source_code):
        raise BaoStockPriceFactsError(
            "PRICE_CAPTURE_CONTENT_CONFLICT", "同一捕获证券的source_code发生变化"
        )
    old_fields = existing.get("returned_fields")
    new_fields = incoming.get("returned_fields")
    if old_fields is not None and new_fields is not None:
        compatible_fields = _compatible_coordinate_schemas(old_fields, new_fields)
        if compatible_fields is None:
            raise BaoStockPriceFactsError(
                "PRICE_CAPTURE_SCHEMA_CONFLICT",
                "同一捕获的RAW/QFQ实际响应字段schema发生变化",
            )
        if len(old_fields) == len(compatible_fields) and set(old_fields) == set(
            compatible_fields
        ):
            merged["returned_fields"] = list(old_fields)
        else:
            merged["returned_fields"] = list(compatible_fields)
    elif old_fields is None and new_fields is not None:
        merged["returned_fields"] = list(new_fields)
    if merged.get("source_code") is None:
        merged["source_code"] = source_code
    for column in (
        "unit_contract_version",
        "market",
        "board",
    ):
        if existing.get(column) not in (None, incoming.get(column)):
            raise BaoStockPriceFactsError(
                "PRICE_CAPTURE_CONTENT_CONFLICT", f"同一捕获证券的{column}发生变化"
            )
        if merged.get(column) is None:
            merged[column] = incoming.get(column)

    raw_key = (source_code, "3")
    qfq_key = (source_code, "2")
    raw_incoming_complete = _attempts_complete(raw_attempt_status)
    qfq_incoming_complete = _attempts_complete(qfq_attempt_status)
    incoming_capture_id = incoming.get("source_capture_id")
    raw_same_capture = existing.get("raw_source_capture_id") == incoming_capture_id
    qfq_same_capture = existing.get("qfq_source_capture_id") == incoming_capture_id
    eff_existing_raw_verified = (
        bool(existing_raw_verified_valid)
        if existing_raw_verified_valid is not None
        else _existing_raw_verified_valid(
            existing,
            verified_suspended_nobar=existing_raw_verified_nobar,
        )
    )
    eff_existing_qfq_verified = (
        bool(existing_qfq_verified_valid)
        if existing_qfq_verified_valid is not None
        else (existing.get("qfq_source_capture_id") is not None)
    )
    # S14-1 / S15-1 / S16-2 / S17：统一基于 completeness_ledger 合法覆盖判据保护已核验合法行（含跨 capture 与同 capture）：
    # - 普通 FILL（allow_revision=False）：严禁覆盖已核验合法原值与捕获证据，仅放行未核验缺口正常恢复；
    # - 显式重算/局部刷新（allow_revision=True）：允许经过核证的合法修订，但严禁将已核验合法坐标降质覆写为未核证空响应或坏质量。
    block_raw_regression = (
        allow_revision
        and raw_incoming_complete
        and eff_existing_raw_verified
        and incoming_raw_verified_valid is False
    )
    preserve_existing_raw = block_raw_regression or (
        not allow_revision
        and raw_incoming_complete
        and not raw_same_capture
        and existing.get("raw_source_capture_id") is not None
        and eff_existing_raw_verified
    )
    eff_raw_incoming_complete = raw_incoming_complete and not preserve_existing_raw
    block_qfq_regression = (
        allow_revision
        and qfq_incoming_complete
        and eff_existing_qfq_verified
        and incoming_qfq_verified_valid is False
    )
    preserve_existing_qfq = block_qfq_regression or (
        not allow_revision
        and qfq_incoming_complete
        and not qfq_same_capture
        and existing_qfq_verified_valid is True
        and existing.get("qfq_source_capture_id") is not None
        and not (eff_raw_incoming_complete and not eff_existing_raw_verified)
    )
    eff_qfq_incoming_complete = qfq_incoming_complete and not preserve_existing_qfq
    raw_was_complete = (
        not allow_revision
        and raw_same_capture
        and prior_statuses.get(raw_key) in {"COMPLETED", "NO_DATA"}
        and eff_existing_raw_verified
    )
    qfq_was_complete = (
        not allow_revision
        and qfq_same_capture
        and prior_statuses.get(qfq_key) in {"COMPLETED", "NO_DATA"}
        and eff_existing_qfq_verified
    )
    groups = (
        (_RAW_PRICE_COLUMNS, eff_raw_incoming_complete, raw_was_complete, True),
        (_RAW_ACTIVITY_COLUMNS, eff_raw_incoming_complete, raw_was_complete, True),
        (_RAW_RESPONSE_COLUMNS, eff_raw_incoming_complete, raw_was_complete, False),
        (_QFQ_PRICE_COLUMNS, eff_qfq_incoming_complete, qfq_was_complete, True),
        (_QFQ_RESPONSE_COLUMNS, eff_qfq_incoming_complete, qfq_was_complete, False),
    )
    for columns, incoming_complete, prior_complete, strict_existing in groups:
        if not incoming_complete:
            continue
        if prior_complete and strict_existing:
            if any(
                not _same_row_value(existing.get(name), incoming.get(name))
                for name in columns
            ):
                raise BaoStockPriceFactsError(
                    "PRICE_CAPTURE_CONTENT_CONFLICT",
                    "同一capture_id已成功保存的坐标事实内容变化",
                )
            continue
        for name in columns:
            previous_value = existing.get(name)
            incoming_value = incoming.get(name)
            if (
                prior_complete
                and previous_value is not None
                and not _same_row_value(previous_value, incoming_value)
            ):
                raise BaoStockPriceFactsError(
                    "PRICE_CAPTURE_CONTENT_CONFLICT",
                    f"同一capture_id已保存的响应字段{name}发生变化",
                )
            if not prior_complete or previous_value is None:
                merged[name] = incoming_value

    if eff_raw_incoming_complete:
        if raw_was_complete and (
            existing.get("bar_status") != incoming.get("bar_status")
            or existing.get("bar_reason") != incoming.get("bar_reason")
        ):
            raise BaoStockPriceFactsError(
                "PRICE_CAPTURE_CONTENT_CONFLICT", "同一捕获RAW Bar状态发生变化"
            )
        if not raw_was_complete:
            merged["bar_status"] = incoming.get("bar_status")
            merged["bar_reason"] = incoming.get("bar_reason")
    raw_written = eff_raw_incoming_complete and not raw_was_complete
    qfq_written = eff_qfq_incoming_complete and not qfq_was_complete
    if raw_written:
        merged["raw_source_capture_id"] = incoming_capture_id
        merged["raw_observed_started_at"] = incoming.get("raw_observed_started_at")
        merged["raw_observed_completed_at"] = incoming.get("raw_observed_completed_at")
    if qfq_written:
        merged["qfq_source_capture_id"] = incoming_capture_id
        merged["qfq_observed_started_at"] = incoming.get("qfq_observed_started_at")
        merged["qfq_observed_completed_at"] = incoming.get("qfq_observed_completed_at")
    if raw_written or qfq_written:
        merged["observed_started_at"] = incoming.get("observed_started_at")
        merged["observed_completed_at"] = incoming.get("observed_completed_at")
        merged["source_capture_id"] = incoming["source_capture_id"]
        merged["source_symbol"] = incoming["source_symbol"]
        merged["source_clock_role"] = incoming["source_clock_role"]
        merged["source_available_at"] = None
    return merged, False


def persist_baostock_price_batch(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
    records: Sequence[Any],
    request_attempts: Any,
    eligible_sessions_by_symbol: Mapping[str, Any],
    unit_contract: BaoUnitContract,
    batch_started_at: datetime,
    batch_completed_at: datetime,
    on_persisted_in_tx: Callable[[Any, Mapping[str, Any]], Mapping[str, Any] | None]
    | None = None,
    allow_revision: bool = False,
) -> dict[str, Any]:
    """在一笔Stock A事务内写请求状态、双坐标Raw行并逐字段读回。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise BaoStockPriceFactsError(
            "CAPTURE_ID_INVALID", "source_capture_id必须为正整数"
        )
    started = _aware(batch_started_at, "本批开始时间")
    completed = _aware(batch_completed_at, "本批完成时间")
    if completed < started:
        raise BaoStockPriceFactsError(
            "BATCH_CLOCK_ORDER_INVALID", "本批完成时刻早于开始时刻"
        )
    unit_values = _unit_values(unit_contract)
    if isinstance(records, (str, bytes)) or not isinstance(records, Sequence):
        raise BaoStockPriceFactsError("PRICE_RECORDS_INVALID", "价格批次必须为记录序列")

    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _connection,
        cursor,
        _scope,
    ):
        _require_price_field_quality_migration(cursor)
        _require_coordinate_capture_migration(cursor)
        cursor.execute(
            """SELECT provider,capture_uuid,range_start_session,range_end_session,
                      price_coordinates,parser_contract,requested_symbol_count,
                      unit_contract_version
               FROM stock.source_captures WHERE capture_id=%s FOR UPDATE""",
            (source_capture_id,),
        )
        capture = cursor.fetchone()
        if capture is None:
            raise BaoStockPriceFactsError("CAPTURE_NOT_FOUND", "BaoStock价格捕获不存在")
        (
            provider,
            capture_uuid,
            range_start,
            range_end,
            capture_coordinates,
            _parser_contract,
            requested_symbol_count,
            capture_unit_version,
        ) = capture
        if (
            provider != "BAOSTOCK"
            or not isinstance(capture_uuid, UUID)
            or type(range_start) is not date
            or type(range_end) is not date
            or range_start > range_end
            or tuple(capture_coordinates or ()) != (RAW_COORDINATE, QFQ_COORDINATE)
            or capture_unit_version != unit_contract.version
            or type(requested_symbol_count) is not int
            or requested_symbol_count < 1
        ):
            raise BaoStockPriceFactsError(
                "CAPTURE_IDENTITY_INVALID",
                "capture提供方、范围、双坐标或单位合同身份不一致",
            )
        _ensure_unit_contract(cursor, unit_contract)
        eligible_codes = _eligible_windows(
            eligible_sessions_by_symbol,
            capture_start=range_start,
            capture_end=range_end,
        )
        if len(eligible_codes) > requested_symbol_count:
            raise BaoStockPriceFactsError(
                "CAPTURE_SYMBOL_COUNT_EXCEEDED", "批次有效证券数超过捕获登记的请求总体"
            )
        attempts = _normalize_request_attempts(
            request_attempts, eligible_codes=eligible_codes
        )
        raw_attempts = {
            source_code: attempts[(source_code, "3")] for source_code in eligible_codes
        }
        qfq_attempts = {
            source_code: attempts[(source_code, "2")] for source_code in eligible_codes
        }
        record_by_key, schemas = _record_keys(
            records,
            eligible_codes,
            raw_requests=raw_attempts,
            qfq_requests=qfq_attempts,
        )
        # S16-2 / S17：无论普通 FILL 还是显式 RECOMPUTE，均在更新 source_capture_requests 之前，
        # 严格复用 completeness_ledger 唯一合法覆盖判据核验写入前各证券×日期的 RAW/QFQ 合法覆盖状态；
        # 显式重算同时加载目录确证停牌与 IPO 证据，用于在请求 UPSERT 前精确判定降质拦截，
        # 确保旧合法请求与旧合法事实均不被未核证空响应或低质量响应破坏。
        verified_raw_days_by_sym: dict[str, set[date]] = {}
        verified_qfq_days_by_sym: dict[str, set[date]] = {}
        verified_suspended_days_by_sym: dict[str, set[date]] = {}
        verified_ipo_days_by_sym: dict[str, set[date]] = {}
        verified_days_by_req_key: dict[tuple[str, str], set[date]] | None = None
        if eligible_codes:
            all_eligible_syms = sorted(
                {sym_v for sym_v, _days in eligible_codes.values()}
            )
            all_eligible_sessions = sorted(
                {d_v for _sym_v, days in eligible_codes.values() for d_v in days}
            )
            if all_eligible_syms and all_eligible_sessions:
                verified_raw_days_by_sym = (
                    completeness_ledger.read_verified_price_symbol_days_in_cursor(
                        cursor,
                        coordinate=RAW_COORDINATE,
                        sessions=all_eligible_sessions,
                        symbols=all_eligible_syms,
                    )
                )
                verified_qfq_days_by_sym = (
                    completeness_ledger.read_verified_price_symbol_days_in_cursor(
                        cursor,
                        coordinate=QFQ_COORDINATE,
                        sessions=all_eligible_sessions,
                        symbols=all_eligible_syms,
                    )
                )
                if allow_revision:
                    (
                        verified_suspended_days_by_sym,
                        verified_ipo_days_by_sym,
                    ) = completeness_ledger.read_verified_suspended_and_ipo_days_in_cursor(
                        cursor,
                        sessions=all_eligible_sessions,
                        symbols=all_eligible_syms,
                    )
            verified_days_by_req_key = {}
            for scode_v, (sym_v, _days) in eligible_codes.items():
                sym_u = sym_v.upper()
                verified_days_by_req_key[(scode_v, "3")] = verified_raw_days_by_sym.get(
                    sym_u, set()
                )
                verified_days_by_req_key[(scode_v, "2")] = verified_qfq_days_by_sym.get(
                    sym_u, set()
                )

        # S17：先在内存中构建本批 incoming 价格行并判定显式重算降质拦截，
        # 确保在调用 _persist_capture_requests 前已知晓每个 (source_code, flag) 是否命中降质保护。
        prepared_entries: list[dict[str, Any]] = []
        blocked_regression_by_req_key: dict[tuple[str, str], dict[str, set[date]]] = {}
        quality_regression_blocked_edges: list[tuple[str, date, str]] = []
        quality_regression_blocked_by_coord: dict[str, set[str]] = {
            RAW_COORDINATE: set(),
            QFQ_COORDINATE: set(),
        }
        existing_raw_bar_status_by_key: dict[tuple[str, date], str | None] = {}
        if allow_revision and record_by_key:
            pre_syms = sorted({symbol for symbol, _session in record_by_key})
            pre_sessions = sorted({session for _symbol, session in record_by_key})
            if pre_syms and pre_sessions:
                cursor.execute(
                    """SELECT source_symbol, session_date, bar_status
                       FROM stock.source_raw_daily
                       WHERE source_symbol=ANY(%s::text[])
                         AND session_date=ANY(%s::date[])""",
                    (pre_syms, pre_sessions),
                )
                for p_sym, p_day, p_bar in cursor.fetchall():
                    existing_raw_bar_status_by_key[(str(p_sym), p_day)] = p_bar

        for key, record in record_by_key.items():
            source_symbol, session = key
            source_code, normalized_symbol = _normalized_code(
                _get(record, "source_code")
            )
            if normalized_symbol != source_symbol:
                raise BaoStockPriceFactsError(
                    "SOURCE_CODE_SYMBOL_MISMATCH", "请求source_code与来源证券代码不一致"
                )
            raw_request = raw_attempts[source_code]
            qfq_request = qfq_attempts[source_code]
            response_schemas = _get(record, "response_fields_by_coordinate")
            raw_in_batch = (
                RAW_COORDINATE in response_schemas
                if isinstance(response_schemas, Mapping)
                else True
            )
            qfq_in_batch = (
                QFQ_COORDINATE in response_schemas
                if isinstance(response_schemas, Mapping)
                else True
            )
            raw_row_request = (
                raw_request
                if raw_in_batch
                else {**raw_request, "request_status": "PENDING"}
            )
            qfq_row_request = (
                qfq_request
                if qfq_in_batch
                else {**qfq_request, "request_status": "PENDING"}
            )
            raw_complete = _attempts_complete(str(raw_row_request["request_status"]))
            qfq_complete = _attempts_complete(str(qfq_row_request["request_status"]))
            if not raw_complete and not qfq_complete:
                continue
            if not raw_complete and _get(record, "raw_observation") is not None:
                raise BaoStockPriceFactsError(
                    "RAW_OBSERVATION_WITH_FAILED_REQUEST", "RAW成功Bar缺少完整请求状态"
                )
            if (
                not qfq_complete
                and _get(record, "qfq_ohlc", _get(record, "qfq_observation"))
                is not None
            ):
                raise BaoStockPriceFactsError(
                    "QFQ_OBSERVATION_WITH_FAILED_REQUEST", "QFQ成功Bar缺少完整请求状态"
                )
            raw_schema = schemas.get((source_code, RAW_COORDINATE))
            qfq_schema = schemas.get((source_code, QFQ_COORDINATE))
            if raw_schema is not None and qfq_schema is not None:
                returned_fields = _compatible_coordinate_schemas(raw_schema, qfq_schema)
            else:
                returned_fields = raw_schema or qfq_schema
            if returned_fields is None:
                raise BaoStockPriceFactsError(
                    "RESPONSE_FIELDS_MISSING", f"{source_code}缺少真实响应字段schema"
                )
            observation = _get(record, "raw_observation")
            if (
                observation is not None
                and _get(observation, "unit_contract_version") != unit_values[0]
            ):
                raise BaoStockPriceFactsError(
                    "RAW_UNIT_CONTRACT_MISMATCH", "RAW观察单位合同版本与本次捕获不一致"
                )
            incoming = _build_price_row(
                record,
                source_code=source_code,
                source_symbol=source_symbol,
                session=session,
                capture_id=source_capture_id,
                unit_contract_version=unit_values[0],
                returned_fields=returned_fields,
                raw_request=raw_row_request,
                qfq_request=qfq_row_request,
                observed_started_at=started,
                observed_completed_at=completed,
            )
            sym_u = source_symbol.upper()
            existing_raw_ok = session in verified_raw_days_by_sym.get(sym_u, set())
            existing_qfq_ok = session in verified_qfq_days_by_sym.get(sym_u, set())
            incoming_raw_ok: bool | None = None
            incoming_qfq_ok: bool | None = None
            if allow_revision:
                susp_day = session in verified_suspended_days_by_sym.get(sym_u, set())
                ipo_day = session in verified_ipo_days_by_sym.get(sym_u, set())
                if raw_complete:
                    incoming_raw_ok = _incoming_raw_verified_valid(
                        incoming,
                        request_status=str(raw_row_request["request_status"]),
                        response_row_count=int(
                            raw_row_request.get("response_row_count") or 0
                        ),
                        verified_suspended_day=susp_day,
                    )
                    if existing_raw_ok and not incoming_raw_ok:
                        quality_regression_blocked_edges.append(
                            (source_symbol, session, RAW_COORDINATE)
                        )
                        quality_regression_blocked_by_coord[RAW_COORDINATE].add(
                            source_symbol
                        )
                        bucket = blocked_regression_by_req_key.setdefault(
                            (source_code, "3"),
                            {"blocked_days": set(), "written_valid_days": set()},
                        )
                        bucket["blocked_days"].add(session)
                    elif incoming_raw_ok:
                        bucket = blocked_regression_by_req_key.get((source_code, "3"))
                        if bucket is not None:
                            bucket["written_valid_days"].add(session)
                eff_raw_bar_st = (
                    incoming.get("bar_status")
                    if (
                        raw_complete
                        and not (existing_raw_ok and incoming_raw_ok is False)
                    )
                    else existing_raw_bar_status_by_key.get(key)
                )
                if qfq_complete:
                    incoming_qfq_ok = _incoming_qfq_verified_valid(
                        incoming,
                        request_status=str(qfq_row_request["request_status"]),
                        response_row_count=int(
                            qfq_row_request.get("response_row_count") or 0
                        ),
                        verified_suspended_day=susp_day,
                        verified_ipo_day=ipo_day,
                        effective_raw_bar_status=eff_raw_bar_st,
                    )
                    if existing_qfq_ok and not incoming_qfq_ok:
                        quality_regression_blocked_edges.append(
                            (source_symbol, session, QFQ_COORDINATE)
                        )
                        quality_regression_blocked_by_coord[QFQ_COORDINATE].add(
                            source_symbol
                        )
                        bucket = blocked_regression_by_req_key.setdefault(
                            (source_code, "2"),
                            {"blocked_days": set(), "written_valid_days": set()},
                        )
                        bucket["blocked_days"].add(session)
                    elif incoming_qfq_ok:
                        bucket = blocked_regression_by_req_key.get((source_code, "2"))
                        if bucket is not None:
                            bucket["written_valid_days"].add(session)
            prepared_entries.append(
                {
                    "key": key,
                    "source_symbol": source_symbol,
                    "session": session,
                    "source_code": source_code,
                    "raw_row_request": raw_row_request,
                    "qfq_row_request": qfq_row_request,
                    "raw_complete": raw_complete,
                    "qfq_complete": qfq_complete,
                    "incoming": incoming,
                    "existing_raw_ok": existing_raw_ok,
                    "existing_qfq_ok": existing_qfq_ok,
                    "incoming_raw_ok": incoming_raw_ok,
                    "incoming_qfq_ok": incoming_qfq_ok,
                }
            )
        # 补齐混合窗口中排在 blocked_day 之前就已判定合法的 written_valid_days
        if allow_revision and blocked_regression_by_req_key:
            for item in prepared_entries:
                scode_i = item["source_code"]
                sess_i = item["session"]
                if item["raw_complete"] and item["incoming_raw_ok"] is True:
                    b_raw = blocked_regression_by_req_key.get((scode_i, "3"))
                    if b_raw is not None:
                        b_raw["written_valid_days"].add(sess_i)
                if item["qfq_complete"] and item["incoming_qfq_ok"] is True:
                    b_qfq = blocked_regression_by_req_key.get((scode_i, "2"))
                    if b_qfq is not None:
                        b_qfq["written_valid_days"].add(sess_i)

        written_requests, previous_request_statuses, request_count = (
            _persist_capture_requests(
                cursor,
                capture_id=source_capture_id,
                range_start=range_start,
                range_end=range_end,
                eligible_codes=eligible_codes,
                request_rows=attempts,
                batch_started_at=started,
                batch_completed_at=completed,
                allow_revision=allow_revision,
                verified_days_by_key=verified_days_by_req_key,
                blocked_regression_by_key=blocked_regression_by_req_key or None,
            )
        )

        symbols = sorted({symbol for symbol, _session in record_by_key})
        sessions = sorted({session for _symbol, session in record_by_key})
        existing_rows: dict[tuple[str, date], dict[str, Any]] = {}
        if symbols and sessions:
            cursor.execute(
                f"""SELECT {",".join(_PRICE_COLUMNS)} FROM stock.source_raw_daily
                    WHERE source_symbol=ANY(%s::text[])
                      AND session_date=ANY(%s::date[])
                    FOR UPDATE""",
                (symbols, sessions),
            )
            for row in cursor.fetchall():
                existing = dict(zip(_PRICE_COLUMNS, row, strict=True))
                existing_rows[
                    (str(existing["source_symbol"]), existing["session_date"])
                ] = existing

        desired_rows: dict[tuple[str, date], dict[str, Any]] = {}
        raw_rows_inserted = 0
        raw_rows_updated = 0
        raw_rows_unchanged = 0
        price_rows_business_changed = 0
        price_rows_business_changed_by_session: dict[date, int] = {}
        raw_business_changed_by_session: dict[date, int] = {}
        raw_business_changed_symbols: set[str] = set()
        raw_revised_qfq_pending_edges: set[tuple[str, date]] = set()
        raw_revised_qfq_pending_symbols: set[str] = set()
        business_changed_symbols: set[str] = set()
        qfq_exdiv_dirty_edges: set[tuple[str, date]] = set()
        revised_keys: list[tuple[str, date]] = []
        revised_activity_raw_keys: list[tuple[str, date]] = []
        revised_birth_raw_keys: list[tuple[str, date]] = []
        price_rows_inserted_by_session: dict[date, int] = {}
        price_rows_updated_business_by_session: dict[date, int] = {}
        for item in prepared_entries:
            key = item["key"]
            source_symbol = item["source_symbol"]
            session = item["session"]
            source_code = item["source_code"]
            raw_row_request = item["raw_row_request"]
            qfq_row_request = item["qfq_row_request"]
            qfq_complete = item["qfq_complete"]
            incoming = item["incoming"]
            existing = existing_rows.get(key)
            merged, _is_new = _merge_price_row(
                existing,
                incoming,
                raw_attempt_status=str(raw_row_request["request_status"]),
                qfq_attempt_status=str(qfq_row_request["request_status"]),
                prior_statuses=previous_request_statuses,
                source_code=source_code,
                allow_revision=allow_revision,
                existing_raw_verified_valid=item["existing_raw_ok"],
                existing_qfq_verified_valid=item["existing_qfq_ok"],
                incoming_raw_verified_valid=item["incoming_raw_ok"],
                incoming_qfq_verified_valid=item["incoming_qfq_ok"],
            )
            desired_rows[key] = merged
            if _exdiv_comparison_basis_changed(existing, merged):
                qfq_exdiv_dirty_edges.add((source_symbol, session))
            if _price_row_business_changed(existing, merged):
                price_rows_business_changed += 1
                price_rows_business_changed_by_session[session] = (
                    price_rows_business_changed_by_session.get(session, 0) + 1
                )
                business_changed_symbols.add(source_symbol)
                if any(
                    not _same_row_value((existing or {}).get(name), merged.get(name))
                    for name in _PRICE_BUSINESS_COLUMNS
                    if name.startswith("qfq_") or name in _LIMIT_QFQ_LINK_RAW_COLUMNS
                ):
                    revised_keys.append((source_symbol, session))
                if any(
                    not _same_row_value((existing or {}).get(name), merged.get(name))
                    for name in _LIMIT_ACTIVITY_RAW_COLUMNS
                ):
                    revised_activity_raw_keys.append((source_symbol, session))
                if existing is None or any(
                    not _same_row_value(existing.get(name), merged.get(name))
                    for name in _LIMIT_BIRTH_RAW_COLUMNS
                ):
                    revised_birth_raw_keys.append((source_symbol, session))
                if _price_row_raw_changed(existing, merged):
                    raw_business_changed_by_session[session] = (
                        raw_business_changed_by_session.get(session, 0) + 1
                    )
                    raw_business_changed_symbols.add(source_symbol)
                    if (
                        existing is not None
                        and not qfq_complete
                        and (
                            existing.get("qfq_source_capture_id") is not None
                            or existing.get("qfq_bar_status") == "TARGET_PRESENT"
                        )
                    ):
                        # S13-1：RAW 实际业务字段修订且未同批重写已有 QFQ 时，同事务记录精确待恢复边，
                        # 保留旧 QFQ 物理值不提前删除，但在 PG 同事务建立可恢复依赖（台账 PENDING + 因子 RECONCILE_REQUIRED）。
                        raw_revised_qfq_pending_edges.add((source_symbol, session))
                        raw_revised_qfq_pending_symbols.add(source_symbol)
                        qfq_exdiv_dirty_edges.add((source_symbol, session))
            if existing is None:
                raw_rows_inserted += 1
                price_rows_inserted_by_session[session] = (
                    price_rows_inserted_by_session.get(session, 0) + 1
                )
            elif any(
                not _same_row_value(existing.get(name), merged.get(name))
                for name in _PRICE_COLUMNS
            ):
                raw_rows_updated += 1
                if _price_row_business_changed(existing, merged):
                    price_rows_updated_business_by_session[session] = (
                        price_rows_updated_business_by_session.get(session, 0) + 1
                    )
            else:
                raw_rows_unchanged += 1

        if desired_rows:
            update_columns = tuple(
                name
                for name in _PRICE_COLUMNS
                if name not in {"source_symbol", "session_date"}
            )
            insert_rows: list[Mapping[str, Any]] = []
            update_rows: list[Mapping[str, Any]] = []
            for key, desired in desired_rows.items():
                existing = existing_rows.get(key)
                if existing is None:
                    insert_rows.append(desired)
                elif any(
                    not _same_row_value(existing.get(name), desired.get(name))
                    for name in update_columns
                ):
                    update_rows.append(desired)
            if insert_rows:
                unnest_placeholders = ",".join(
                    f"%s::{_PRICE_COLUMN_PG_TYPES[name]}[]" for name in _PRICE_COLUMNS
                )
                select_exprs = ",".join(
                    _unnest_value_expr(name) for name in _PRICE_COLUMNS
                )
                insert_sql = (
                    f"INSERT INTO stock.source_raw_daily ({','.join(_PRICE_COLUMNS)}) "
                    f"SELECT {select_exprs} "
                    f"FROM unnest({unnest_placeholders}) AS v({','.join(_PRICE_COLUMNS)}) "
                    "ON CONFLICT (source_symbol,session_date) DO UPDATE SET "
                    + ",".join(f"{name}=EXCLUDED.{name}" for name in update_columns)
                )
                cursor.execute(
                    insert_sql,
                    _build_unnest_column_arrays(insert_rows, _PRICE_COLUMNS),
                )
            if update_rows:
                update_all_columns = ("source_symbol", "session_date") + update_columns
                unnest_placeholders = ",".join(
                    f"%s::{_PRICE_COLUMN_PG_TYPES[name]}[]"
                    for name in update_all_columns
                )
                set_exprs = ",".join(
                    f"{name}={_unnest_value_expr(name)}" for name in update_columns
                )
                update_sql = (
                    f"UPDATE stock.source_raw_daily AS t SET {set_exprs} "
                    f"FROM unnest({unnest_placeholders}) AS v({','.join(update_all_columns)}) "
                    "WHERE t.source_symbol=v.source_symbol AND t.session_date=v.session_date"
                )
                cursor.execute(
                    update_sql,
                    _build_unnest_column_arrays(update_rows, update_all_columns),
                )

            cursor.execute(
                f"""SELECT {",".join(_PRICE_COLUMNS)} FROM stock.source_raw_daily
                    WHERE source_symbol=ANY(%s::text[])
                      AND session_date=ANY(%s::date[])""",
                (
                    sorted({key[0] for key in desired_rows}),
                    sorted({key[1] for key in desired_rows}),
                ),
            )
            readback_rows = {}
            for row in cursor.fetchall():
                actual = dict(zip(_PRICE_COLUMNS, row, strict=True))
                readback_rows[
                    (str(actual["source_symbol"]), actual["session_date"])
                ] = actual
            for key, expected in desired_rows.items():
                actual = readback_rows.get(key)
                if actual is None or any(
                    not _same_row_value(actual.get(name), expected.get(name))
                    for name in _PRICE_COLUMNS
                ):
                    raise BaoStockPriceFactsError(
                        "PRICE_FACT_READBACK_MISMATCH",
                        f"BaoStock双坐标事实写入后独立字段读回不一致：{key[0]}/{key[1].isoformat()}",
                    )

        cursor.execute(
            "SELECT count(*) FROM stock.source_raw_daily WHERE source_capture_id=%s",
            (source_capture_id,),
        )
        normalized_count = int(cursor.fetchone()[0])
        facts_changed = price_rows_business_changed > 0
        cursor.execute(
            """UPDATE stock.source_captures
               SET normalized_count=%s,
                   validated_at=CASE
                       WHEN normalized_count IS DISTINCT FROM %s OR %s
                       THEN GREATEST(read_started_at,clock_timestamp())
                       ELSE validated_at
                   END
               WHERE capture_id=%s AND provider='BAOSTOCK'""",
            (normalized_count, normalized_count, facts_changed, source_capture_id),
        )
        if cursor.rowcount != 1:
            raise BaoStockPriceFactsError(
                "CAPTURE_UPDATE_CONFLICT", "来源捕获读回或规范化行数更新失败"
            )
        cursor.execute(
            "SELECT normalized_count FROM stock.source_captures WHERE capture_id=%s",
            (source_capture_id,),
        )
        if cursor.fetchone() != (normalized_count,):
            raise BaoStockPriceFactsError(
                "CAPTURE_READBACK_MISMATCH", "捕获规范化行数没有独立读回"
            )
        cursor.execute(
            """SELECT source_code,adjustment_flag,range_start_session,range_end_session,
                      eligible_start_session,eligible_end_session,request_status,
                      attempt_count,completed_through_session,response_row_count,
                      last_attempt_started_at,last_attempt_completed_at,retry_after,
                      last_error_code,last_error_message,returned_fields
               FROM stock.source_capture_requests
               WHERE capture_id=%s AND source_code=ANY(%s::text[])
               ORDER BY source_code,adjustment_flag""",
            (source_capture_id, sorted(eligible_codes)),
        )
        request_columns = [column.name for column in cursor.description]
        request_readback = {
            (str(row[0]), str(row[1])): dict(zip(request_columns, row, strict=True))
            for row in cursor.fetchall()
        }
        request_readback_count = len(request_readback)
        request_expected = len(written_requests)
        if request_readback_count != request_expected or any(
            not _same_row_value(
                tuple(
                    request_readback[key].get(name)
                    for name in (
                        "source_code",
                        "adjustment_flag",
                        "range_start_session",
                        "range_end_session",
                        "eligible_start_session",
                        "eligible_end_session",
                        "request_status",
                        "attempt_count",
                        "completed_through_session",
                        "response_row_count",
                        "last_attempt_started_at",
                        "last_attempt_completed_at",
                        "retry_after",
                        "last_error_code",
                        "last_error_message",
                        "returned_fields",
                    )
                ),
                tuple(
                    written_requests[key].get(name)
                    for name in (
                        "source_code",
                        "adjustment_flag",
                        "range_start_session",
                        "range_end_session",
                        "eligible_start_session",
                        "eligible_end_session",
                        "request_status",
                        "attempt_count",
                        "completed_through_session",
                        "response_row_count",
                        "last_attempt_started_at",
                        "last_attempt_completed_at",
                        "retry_after",
                        "last_error_code",
                        "last_error_message",
                        "returned_fields",
                    )
                ),
            )
            for key in written_requests
        ):
            raise BaoStockPriceFactsError(
                "CAPTURE_REQUEST_READBACK_MISMATCH",
                "BaoStock请求状态或字段schema未完整读回",
            )
        qfq_exdiv_marked_pending_sessions: tuple[date, ...] = ()
        if qfq_exdiv_dirty_edges:
            qfq_exdiv_marked_pending_sessions = (
                completeness_ledger.mark_qfq_exdiv_dirty_edges_in_cursor(
                    cursor,
                    dirty_symbol_dates=sorted(qfq_exdiv_dirty_edges),
                    reason="BAOSTOCK_PRICE_BATCH_EDGE_CHANGED",
                )
            )
        raw_revised_factor_reconcile_marked = 0
        if raw_revised_qfq_pending_symbols:
            from stock_a.storage.postgres import (
                baostock_adjust_factors as _raw_rev_factor_pg,
            )

            raw_revised_factor_reconcile_marked = (
                _raw_rev_factor_pg.mark_adjust_factor_reconcile_required_in_cursor(
                    cursor,
                    symbols=sorted(raw_revised_qfq_pending_symbols),
                )
            )
        # 同事务按独立逐日名录与闭合请求刷新本批实际写入/覆盖日期的 RAW / QFQ 完整度状态；
        # 严禁仅凭某次 500 股分批成功就标整日 COMPLETE；
        # S18 P1-2：绝不能把 mark_qfq_exdiv_dirty_edges_in_cursor 标脏的外部后继有效 Bar 日混入
        # 带当前 source_capture_id 的 refresh_price_domain_completeness_in_cursor，否则会用只覆盖本批
        # 日期的 source_capture_id 覆盖外部后继历史日的 scope_capture_id，把合法 COMPLETE 后继日误刷为 INCOMPLETE。
        touched_price_sessions = sorted(
            {
                row_d
                for row_d in (
                    *(
                        r["session_date"]
                        for r in desired_rows.values()
                        if type(r.get("session_date")) is date
                    ),
                    *(day for _, days in eligible_codes.values() for day in days),
                )
                if type(row_d) is date
            }
        )
        dirty_qfq_in_touched = tuple(
            d for d in qfq_exdiv_marked_pending_sessions if d in touched_price_sessions
        )
        touched_price_domains: list[str] = []
        if any(
            str(req.get("adjustment_flag") or "") == "3"
            for req in written_requests.values()
        ):
            touched_price_domains.append("BAOSTOCK_RAW")
        if any(
            str(req.get("adjustment_flag") or "") == "2"
            for req in written_requests.values()
        ):
            touched_price_domains.append("BAOSTOCK_QFQ")
        if touched_price_sessions and touched_price_domains:
            completeness_ledger.refresh_price_domain_completeness_in_cursor(
                cursor,
                sessions=touched_price_sessions,
                domains=touched_price_domains,
                dirty_qfq_sessions=dirty_qfq_in_touched,
                scope_capture_id=source_capture_id
                if _parser_contract == "STOCK_A_BAOSTOCK_DUAL_COORDINATE_DAILY_R2"
                else None,
            )
        all_requests_complete = bool(written_requests) and all(
            row["request_status"] in {"COMPLETED", "NO_DATA"}
            for row in written_requests.values()
        )
        has_quality_regression = bool(quality_regression_blocked_edges)
        result = {
            "status": (
                "COMPLETED"
                if (all_requests_complete and not has_quality_regression)
                else "INCOMPLETE"
            ),
            "source_capture_id": source_capture_id,
            "request_rows": request_readback_count,
            "price_rows_inserted": raw_rows_inserted,
            "price_rows_updated": raw_rows_updated,
            "price_rows_unchanged": raw_rows_unchanged,
            "price_rows_business_changed": price_rows_business_changed,
            "quality_regression_blocked_symbols": sorted(
                {
                    sym
                    for syms_set in quality_regression_blocked_by_coord.values()
                    for sym in syms_set
                }
            ),
            "quality_regression_blocked_by_coordinate": {
                coord: sorted(syms_set)
                for coord, syms_set in quality_regression_blocked_by_coord.items()
                if syms_set
            },
            "quality_regression_blocked_edges": [
                (sym, d.isoformat(), coord)
                for sym, d, coord in sorted(quality_regression_blocked_edges)
            ],
            "price_rows_business_changed_by_session": {
                session.isoformat(): count
                for session, count in sorted(
                    price_rows_business_changed_by_session.items()
                )
            },
            "raw_business_changed_by_session": {
                session.isoformat(): count
                for session, count in sorted(raw_business_changed_by_session.items())
            },
            "raw_business_changed_symbols": sorted(raw_business_changed_symbols),
            "raw_revised_qfq_pending_symbols": sorted(raw_revised_qfq_pending_symbols),
            "raw_revised_qfq_pending_edges": [
                (sym, d.isoformat()) for sym, d in sorted(raw_revised_qfq_pending_edges)
            ],
            "raw_revised_factor_reconcile_marked": raw_revised_factor_reconcile_marked,
            "business_changed_symbols": sorted(business_changed_symbols),
            "qfq_exdiv_dirty_edges": [
                (sym, d.isoformat()) for sym, d in sorted(qfq_exdiv_dirty_edges)
            ],
            "qfq_exdiv_marked_pending_sessions": [
                d.isoformat() for d in qfq_exdiv_marked_pending_sessions
            ],
            "price_rows_inserted_by_session": {
                session.isoformat(): count
                for session, count in sorted(price_rows_inserted_by_session.items())
            },
            "price_rows_updated_business_by_session": {
                session.isoformat(): count
                for session, count in sorted(
                    price_rows_updated_business_by_session.items()
                )
            },
            "capture_normalized_row_count": normalized_count,
            "readback_rows": len(desired_rows),
            "database_write_attempted": True,
            "source_io_attempted": False,
        }
        if source_raw.has_applied_migration(config, 120):
            persist_raw_valuations(cursor, records)
        limit_inval_ready = source_raw.has_applied_migration(config, 126)
        if on_persisted_in_tx is not None:
            if limit_inval_ready:
                result["_limit_revised_qfq_keys"] = list(revised_keys)
                result["_limit_revised_birth_raw_keys"] = list(revised_birth_raw_keys)
                result["_limit_revised_activity_raw_keys"] = list(
                    revised_activity_raw_keys
                )
            extra = on_persisted_in_tx(cursor, result)
            result.pop("_limit_revised_qfq_keys", None)
            result.pop("_limit_revised_birth_raw_keys", None)
            result.pop("_limit_revised_activity_raw_keys", None)
            if isinstance(extra, Mapping):
                result["invalidation"] = dict(extra)
        elif (
            revised_keys or revised_birth_raw_keys or revised_activity_raw_keys
        ) and limit_inval_ready:
            from stock_a.storage.postgres.data_jobs_invalidation import (
                finalize_limit_invalidation_in_cursor,
            )
            from .limit_research import invalidate_limit_price_revisions

            limit_rep = invalidate_limit_price_revisions(
                cursor,
                changed=revised_keys,
                raw_changed=revised_birth_raw_keys,
                activity_changed=revised_activity_raw_keys,
            )
            if limit_rep.get("deleted_by_table") or limit_rep.get(
                "invalidated_days_by_table"
            ):
                eff_cutoff = max(
                    (
                        d
                        for _, d in (
                            *revised_keys,
                            *revised_birth_raw_keys,
                            *revised_activity_raw_keys,
                        )
                        if type(d) is date
                    ),
                    default=date.today(),
                )
                result["invalidation"] = finalize_limit_invalidation_in_cursor(
                    cursor,
                    limit_reports=(limit_rep,),
                    cutoff=eff_cutoff,
                    current_job_id=None,
                    changed_symbols=sorted(
                        {
                            sym
                            for sym, _ in (
                                *revised_keys,
                                *revised_birth_raw_keys,
                                *revised_activity_raw_keys,
                            )
                            if sym
                        }
                    ),
                    max_unconfirmed_invalidation_days=15,
                    reason_message="股票日线价格或活跃度发生业务变化，涨停专题派生结果已失效。",
                    require_source_anchor=True,
                )
    _clear_raw_price_process_caches()
    return result


_PRICE_READ_COLUMNS = (
    "source_capture_id",
    "capture_uuid",
    "provider",
    "range_start_session",
    "range_end_session",
    "price_coordinates",
    "capture_read_started_at",
    "capture_validated_at",
    "source_time_quality",
    "capture_clock_role",
    "capture_available_at",
    "source_symbol",
    "source_code",
    "market",
    "board",
    "session_date",
    "bar_status",
    "bar_reason",
    "raw_open",
    "raw_high",
    "raw_low",
    "raw_close",
    "raw_open_quality",
    "raw_open_reason",
    "raw_high_quality",
    "raw_high_reason",
    "raw_low_quality",
    "raw_low_reason",
    "raw_close_quality",
    "raw_close_reason",
    "price_quality",
    "price_reason",
    "raw_preclose",
    "raw_preclose_quality",
    "raw_preclose_reason",
    "raw_response_session_date",
    "raw_response_source_code",
    "raw_adjustflag",
    "raw_response_fields",
    "qfq_open",
    "qfq_high",
    "qfq_low",
    "qfq_close",
    "qfq_open_quality",
    "qfq_open_reason",
    "qfq_high_quality",
    "qfq_high_reason",
    "qfq_low_quality",
    "qfq_low_reason",
    "qfq_close_quality",
    "qfq_close_reason",
    "qfq_price_quality",
    "qfq_price_reason",
    "qfq_response_session_date",
    "qfq_response_source_code",
    "qfq_adjustflag",
    "qfq_response_fields",
    "qfq_bar_status",
    "qfq_bar_reason",
    "qfq_preclose",
    "qfq_preclose_quality",
    "qfq_preclose_reason",
    "qfq_volume",
    "qfq_volume_quality",
    "qfq_volume_reason",
    "qfq_volume_unit_status",
    "qfq_amount",
    "qfq_amount_quality",
    "qfq_amount_reason",
    "qfq_amount_unit_status",
    "qfq_turn_value",
    "qfq_turn_quality",
    "qfq_turn_reason",
    "qfq_tradestatus_value",
    "qfq_tradestatus_quality",
    "qfq_tradestatus_reason",
    "qfq_is_st_value",
    "qfq_is_st_quality",
    "qfq_is_st_reason",
    "raw_amount",
    "raw_amount_quality",
    "raw_amount_reason",
    "amount_quality",
    "amount_reason",
    "amount_unit_status",
    "raw_volume",
    "raw_volume_quality",
    "raw_volume_reason",
    "volume_quality",
    "volume_reason",
    "volume_unit_status",
    "raw_turn_value",
    "raw_turn_quality",
    "raw_turn_reason",
    "raw_tradestatus_value",
    "raw_tradestatus_quality",
    "raw_tradestatus_reason",
    "raw_is_st_value",
    "raw_is_st_quality",
    "raw_is_st_reason",
    "returned_fields",
    "unit_contract_version",
    "close_input_unit",
    "close_to_cny",
    "amount_input_unit",
    "amount_to_cny",
    "volume_input_unit",
    "volume_to_shares",
    "turn_input_unit",
    "raw_request_status",
    "raw_request_row_count",
    "raw_request_started_at",
    "raw_request_completed_at",
    "qfq_request_status",
    "qfq_request_row_count",
    "qfq_request_started_at",
    "qfq_request_completed_at",
    "observed_started_at",
    "observed_completed_at",
)
_PRICE_READ_SELECT = """SELECT
    d.id AS id,d.source_capture_id,c.capture_uuid,c.provider,c.range_start_session,
    c.range_end_session,c.price_coordinates,
    c.read_started_at AS capture_read_started_at,
    c.validated_at AS capture_validated_at,
    c.source_time_quality,c.source_clock_role AS capture_clock_role,
    c.source_available_at AS capture_available_at,
    d.raw_source_capture_id,d.qfq_source_capture_id,
    d.raw_observed_started_at,d.raw_observed_completed_at,
    d.qfq_observed_started_at,d.qfq_observed_completed_at,
    raw_capture.capture_uuid AS raw_capture_uuid,
    raw_capture.range_start_session AS raw_capture_range_start_session,
    raw_capture.range_end_session AS raw_capture_range_end_session,
    raw_capture.read_started_at AS raw_capture_read_started_at,
    raw_capture.validated_at AS raw_capture_validated_at,
    raw_capture.source_time_quality AS raw_capture_time_quality,
    raw_capture.source_clock_role AS raw_capture_clock_role,
    raw_capture.source_available_at AS raw_capture_available_at,
    qfq_capture.capture_uuid AS qfq_capture_uuid,
    qfq_capture.range_start_session AS qfq_capture_range_start_session,
    qfq_capture.range_end_session AS qfq_capture_range_end_session,
    qfq_capture.read_started_at AS qfq_capture_read_started_at,
    qfq_capture.validated_at AS qfq_capture_validated_at,
    qfq_capture.source_time_quality AS qfq_capture_time_quality,
    qfq_capture.source_clock_role AS qfq_capture_clock_role,
    qfq_capture.source_available_at AS qfq_capture_available_at,
    d.source_symbol,d.source_code,d.market,d.board,d.session_date,
    d.bar_status,d.bar_reason,d.raw_open,d.raw_high,d.raw_low,d.raw_close,
    d.raw_open_quality,d.raw_open_reason,d.raw_high_quality,d.raw_high_reason,
    d.raw_low_quality,d.raw_low_reason,d.raw_close_quality,d.raw_close_reason,
    d.price_quality,d.price_reason,d.raw_preclose,d.raw_preclose_quality,
    d.raw_preclose_reason,d.raw_response_session_date,d.raw_response_source_code,
    d.raw_adjustflag,d.raw_response_fields,d.qfq_open,d.qfq_high,d.qfq_low,d.qfq_close,
    d.qfq_open_quality,d.qfq_open_reason,d.qfq_high_quality,d.qfq_high_reason,
    d.qfq_low_quality,d.qfq_low_reason,d.qfq_close_quality,d.qfq_close_reason,
    d.qfq_price_quality,d.qfq_price_reason,d.qfq_response_session_date,
    d.qfq_response_source_code,d.qfq_adjustflag,d.qfq_response_fields,
    d.qfq_bar_status,d.qfq_bar_reason,d.qfq_preclose,d.qfq_preclose_quality,
    d.qfq_preclose_reason,d.qfq_volume,d.qfq_volume_quality,d.qfq_volume_reason,
    d.qfq_volume_unit_status,d.qfq_amount,d.qfq_amount_quality,d.qfq_amount_reason,
    d.qfq_amount_unit_status,d.qfq_turn_value,d.qfq_turn_quality,d.qfq_turn_reason,
    d.qfq_tradestatus_value,d.qfq_tradestatus_quality,d.qfq_tradestatus_reason,
    d.qfq_is_st_value,d.qfq_is_st_quality,d.qfq_is_st_reason,
    d.raw_amount,d.raw_amount_quality,
    d.raw_amount_reason,d.amount_quality,d.amount_reason,d.amount_unit_status,
    d.raw_volume,d.raw_volume_quality,d.raw_volume_reason,d.volume_quality,
    d.volume_reason,d.volume_unit_status,d.raw_turn_value,d.raw_turn_quality,
    d.raw_turn_reason,d.raw_tradestatus_value,d.raw_tradestatus_quality,
    d.raw_tradestatus_reason,d.raw_is_st_value,d.raw_is_st_quality,
    d.raw_is_st_reason,d.returned_fields,u.unit_contract_version,
    u.close_input_unit,u.close_to_cny,u.amount_input_unit,u.amount_to_cny,
    u.volume_input_unit,u.volume_to_shares,u.turn_input_unit,
    COALESCE(raw_request.request_status,'NOT_ATTEMPTED') AS raw_request_status,
    raw_request.response_row_count AS raw_request_row_count,
    raw_request.last_attempt_started_at AS raw_request_started_at,
    raw_request.last_attempt_completed_at AS raw_request_completed_at,
    COALESCE(qfq_request.request_status,'NOT_ATTEMPTED') AS qfq_request_status,
    qfq_request.response_row_count AS qfq_request_row_count,
    qfq_request.last_attempt_started_at AS qfq_request_started_at,
    qfq_request.last_attempt_completed_at AS qfq_request_completed_at,
    d.observed_started_at,d.observed_completed_at
FROM stock.source_raw_daily d
JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
LEFT JOIN stock.source_captures raw_capture
  ON raw_capture.capture_id=d.raw_source_capture_id
LEFT JOIN stock.source_captures qfq_capture
  ON qfq_capture.capture_id=d.qfq_source_capture_id
JOIN stock.source_baostock_unit_contracts u
  ON u.unit_contract_version=d.unit_contract_version
LEFT JOIN stock.source_capture_requests raw_request
  ON raw_request.capture_id=d.raw_source_capture_id
 AND raw_request.source_code=d.source_code AND raw_request.adjustment_flag='3'
LEFT JOIN stock.source_capture_requests qfq_request
  ON qfq_request.capture_id=d.qfq_source_capture_id
 AND qfq_request.source_code=d.source_code AND qfq_request.adjustment_flag='2'
WHERE c.provider='BAOSTOCK'
  AND d.session_date<=%s
"""


def _price_row_payload(row: Mapping[str, Any], price_coordinate: str) -> dict[str, Any]:
    if price_coordinate not in (RAW_COORDINATE, QFQ_COORDINATE):
        raise BaoStockPriceFactsError(
            "PRICE_COORDINATE_INVALID", "价格坐标必须为RAW或FORWARD_ADJUSTED"
        )
    raw_selected = price_coordinate == RAW_COORDINATE
    prefix = "raw" if raw_selected else "qfq"
    result = dict(row)
    coordinate_capture_id = row.get(f"{prefix}_source_capture_id")
    result.update(
        {
            "source_capture_id": coordinate_capture_id,
            "capture_uuid": row.get(f"{prefix}_capture_uuid"),
            "range_start_session": row.get(f"{prefix}_capture_range_start_session"),
            "range_end_session": row.get(f"{prefix}_capture_range_end_session"),
            "capture_read_started_at": row.get(f"{prefix}_capture_read_started_at"),
            "capture_validated_at": row.get(f"{prefix}_capture_validated_at"),
            "source_time_quality": row.get(f"{prefix}_capture_time_quality"),
            "capture_clock_role": row.get(f"{prefix}_capture_clock_role"),
            "capture_available_at": row.get(f"{prefix}_capture_available_at"),
            "observed_started_at": row.get(f"{prefix}_observed_started_at"),
            "observed_completed_at": row.get(f"{prefix}_observed_completed_at"),
        }
    )
    result.update(
        {
            "price_coordinate": price_coordinate,
            "qfq_price_coordinate": QFQ_COORDINATE
            if price_coordinate == QFQ_COORDINATE
            else None,
            "adjustment_flag": _COORDINATE_FLAGS[price_coordinate],
            "selected_open": row[f"{prefix}_open"],
            "selected_high": row[f"{prefix}_high"],
            "selected_low": row[f"{prefix}_low"],
            "selected_close": row[f"{prefix}_close"],
            "selected_open_quality": result[f"{prefix}_open_quality"],
            "selected_open_reason": result[f"{prefix}_open_reason"],
            "selected_high_quality": result[f"{prefix}_high_quality"],
            "selected_high_reason": result[f"{prefix}_high_reason"],
            "selected_low_quality": result[f"{prefix}_low_quality"],
            "selected_low_reason": result[f"{prefix}_low_reason"],
            "selected_close_quality": result[f"{prefix}_close_quality"],
            "selected_close_reason": result[f"{prefix}_close_reason"],
            "selected_bar_status": (
                row["bar_status"] if raw_selected else row["qfq_bar_status"]
            ),
            "selected_bar_reason": (
                row["bar_reason"] if raw_selected else row["qfq_bar_reason"]
            ),
            "selected_price_quality": (
                row["price_quality"] if raw_selected else row["qfq_price_quality"]
            ),
            "selected_price_reason": (
                row["price_reason"] if raw_selected else row["qfq_price_reason"]
            ),
            "selected_preclose": (
                row["raw_preclose"] if raw_selected else row["qfq_preclose"]
            ),
            "selected_preclose_quality": (
                row["raw_preclose_quality"]
                if raw_selected
                else row["qfq_preclose_quality"]
            ),
            "selected_preclose_reason": (
                row["raw_preclose_reason"]
                if raw_selected
                else row["qfq_preclose_reason"]
            ),
            "time_role": "NON_PIT_RETROSPECTIVE",
            "pit_status": "NON_PIT",
            "source_available_at": row.get(f"{prefix}_capture_available_at"),
            "capture_clock_role": row.get(f"{prefix}_capture_clock_role"),
        }
    )
    return result


def _coordinate_capture_column(price_coordinate: str) -> str:
    if price_coordinate == RAW_COORDINATE:
        return "raw_source_capture_id"
    if price_coordinate == QFQ_COORDINATE:
        return "qfq_source_capture_id"
    raise BaoStockPriceFactsError(
        "PRICE_COORDINATE_INVALID", "价格坐标必须为RAW或FORWARD_ADJUSTED"
    )


def _coordinate_capture_alias(price_coordinate: str) -> str:
    if price_coordinate == RAW_COORDINATE:
        return "raw_capture"
    if price_coordinate == QFQ_COORDINATE:
        return "qfq_capture"
    raise BaoStockPriceFactsError(
        "PRICE_COORDINATE_INVALID", "价格坐标必须为RAW或FORWARD_ADJUSTED"
    )


_EXDIV_COMPARISON_BASIS_COLUMNS = (
    "bar_status",
    "qfq_bar_status",
    "raw_close",
    "raw_close_quality",
    "raw_preclose",
    "raw_preclose_quality",
    "qfq_close",
    "qfq_close_quality",
    "qfq_preclose",
    "qfq_preclose_quality",
    "qfq_tradestatus_value",
    "qfq_source_capture_id",
)


def _exdiv_comparison_basis_changed(
    existing: Mapping[str, Any] | None, desired: Mapping[str, Any]
) -> bool:
    """判断单行写入是否改变了除权比较依据（含相邻 qfq_source_capture_id、质量、停复牌与插删变化）。"""
    return existing is None or any(
        not _same_row_value(existing.get(name), desired.get(name))
        for name in _EXDIV_COMPARISON_BASIS_COLUMNS
    )


def _price_row_business_changed(
    existing: Mapping[str, Any] | None, desired: Mapping[str, Any]
) -> bool:
    """判断单行价格/质量事实是否变化，排除捕获与观察时钟等纯溯源列。"""
    return existing is None or any(
        not _same_row_value(existing.get(name), desired.get(name))
        for name in _PRICE_BUSINESS_COLUMNS
    )


def _price_row_raw_changed(
    existing: Mapping[str, Any] | None, desired: Mapping[str, Any]
) -> bool:
    """判断单行RAW坐标价格/质量/制度字段是否变化，排除QFQ与纯溯源列。"""
    return existing is None or any(
        not _same_row_value(existing.get(name), desired.get(name))
        for name in _PRICE_RAW_BUSINESS_COLUMNS
    )


def _read_price_rows(
    config: Mapping[str, Any],
    *,
    source_symbol: str,
    source_capture_id: int | None,
    sessions: Sequence[date],
    cutoff: date,
    price_coordinate: str,
) -> list[dict[str, Any]]:
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _scope,
    ):
        return read_baostock_price_history_rows_cursor(
            cursor,
            source_symbols=(source_symbol,),
            source_capture_id=source_capture_id,
            sessions=sessions,
            cutoff=cutoff,
            price_coordinate=price_coordinate,
        )


def _find_reconcile_unsafe_symbols_in_cursor(
    cursor: Any,
    *,
    pending_symbols: Sequence[str],
    window_bounds_by_symbol: Mapping[str, tuple[date, date]],
    source_capture_id: int | None = None,
) -> set[str]:
    """S13-4：基于现役官方因子与 PG source_raw_daily 实证判定 RECONCILE_REQUIRED 证券在目标窗是否严格同基安全。

    核心数学不变量（零新表/零多版本）：
    对每行每个观测五价 k，定义精确有理数比率 r_k(t) = QFQ_k(t) / (RAW_k(t) * foreAdjustFactor(t))。
    - 仅当目标窗内所有观测行与五价共享唯一常数比率 c：
      1) 若 c == 1：与当前官方基准严格一致，安全放行；
      2) 若 c != 1：仅当窗内单 qfq_source_capture_id、win_end < latest_divid_operate_date 且
         win_end < observed_through_session、且 <= win_end 的历史观测行全部共享同一比率 c
         （排除两次除权中间日跨基、排除 RAW 五价修订如 raw_high 10->10.2）时，才作为独立旧同基历史放行；
    - 其余情形（缺失 QFQ、五价比率分裂、窗口内或更早历史跨基、缺因子覆盖/锚点）一律阻断。
    """
    from fractions import Fraction

    from stock_a.sources.baostock.adjust_factors import (
        BaoAdjustFactorError,
        compare_stored_raw_qfq_non_price_and_quality,
        resolve_applicable_fore_adjust_factor,
    )
    from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

    norm_syms = sorted(
        {
            str(s).strip().upper()
            for s in pending_symbols
            if isinstance(s, str) and s.strip()
        }
    )
    if not norm_syms:
        return set()
    series_by_sym = factor_pg.read_symbol_adjust_factor_series_in_cursor(
        cursor, symbols=norm_syms
    )
    max_end = max(
        bounds[1]
        for sym in norm_syms
        for bounds in (window_bounds_by_symbol.get(sym),)
        if bounds is not None
    )
    where_parts = [
        "d.source_symbol = ANY(%s::text[])",
        "d.session_date <= %s",
    ]
    params: list[Any] = [norm_syms, max_end]
    if source_capture_id is not None:
        where_parts.append("d.qfq_source_capture_id = %s")
        params.append(source_capture_id)
    cursor.execute(
        f"""
        SELECT d.source_symbol,
               d.session_date,
               d.bar_status,
               d.qfq_bar_status,
               d.qfq_bar_reason,
               d.qfq_source_capture_id,
               d.price_quality,
               d.qfq_price_quality,
               d.raw_open, d.raw_open_quality, d.qfq_open, d.qfq_open_quality,
               d.raw_high, d.raw_high_quality, d.qfq_high, d.qfq_high_quality,
               d.raw_low, d.raw_low_quality, d.qfq_low, d.qfq_low_quality,
               d.raw_close, d.raw_close_quality, d.qfq_close, d.qfq_close_quality,
               d.raw_preclose, d.raw_preclose_quality, d.qfq_preclose, d.qfq_preclose_quality,
               d.raw_volume, d.volume_quality, d.volume_unit_status,
               d.qfq_volume, d.qfq_volume_quality, d.qfq_volume_unit_status,
               d.raw_amount, d.amount_quality, d.amount_unit_status,
               d.qfq_amount, d.qfq_amount_quality, d.qfq_amount_unit_status,
               d.raw_turn_value, d.raw_turn_quality, d.qfq_turn_value, d.qfq_turn_quality,
               d.raw_tradestatus_value, d.raw_tradestatus_quality,
               d.qfq_tradestatus_value, d.qfq_tradestatus_quality,
               d.raw_is_st_value, d.raw_is_st_quality,
               d.qfq_is_st_value, d.qfq_is_st_quality,
               (ipo_b.source_symbol IS NOT NULL) AS is_ipo_day
        FROM stock.source_raw_daily d
        LEFT JOIN stock.source_baostock_stock_basic ipo_b
          ON ipo_b.source_symbol = d.source_symbol
         AND ipo_b.ipo_date = d.session_date
        WHERE {" AND ".join(where_parts)}
        ORDER BY d.source_symbol, d.session_date ASC
        """,
        tuple(params),
    )
    select_cols = (
        "source_symbol",
        "session_date",
        "bar_status",
        "qfq_bar_status",
        "qfq_bar_reason",
        "qfq_source_capture_id",
        "price_quality",
        "qfq_price_quality",
        "raw_open",
        "raw_open_quality",
        "qfq_open",
        "qfq_open_quality",
        "raw_high",
        "raw_high_quality",
        "qfq_high",
        "qfq_high_quality",
        "raw_low",
        "raw_low_quality",
        "qfq_low",
        "qfq_low_quality",
        "raw_close",
        "raw_close_quality",
        "qfq_close",
        "qfq_close_quality",
        "raw_preclose",
        "raw_preclose_quality",
        "qfq_preclose",
        "qfq_preclose_quality",
        "raw_volume",
        "volume_quality",
        "volume_unit_status",
        "qfq_volume",
        "qfq_volume_quality",
        "qfq_volume_unit_status",
        "raw_amount",
        "amount_quality",
        "amount_unit_status",
        "qfq_amount",
        "qfq_amount_quality",
        "qfq_amount_unit_status",
        "raw_turn_value",
        "raw_turn_quality",
        "qfq_turn_value",
        "qfq_turn_quality",
        "raw_tradestatus_value",
        "raw_tradestatus_quality",
        "qfq_tradestatus_value",
        "qfq_tradestatus_quality",
        "raw_is_st_value",
        "raw_is_st_quality",
        "qfq_is_st_value",
        "qfq_is_st_quality",
        "is_ipo_day",
    )
    rows_by_sym: dict[str, list[dict[str, Any]]] = {}
    for raw_r in cursor.fetchall():
        rd = dict(zip(select_cols, raw_r, strict=True))
        rows_by_sym.setdefault(str(rd["source_symbol"]).upper(), []).append(rd)

    blocked: set[str] = set()
    for sym in norm_syms:
        bounds = window_bounds_by_symbol.get(sym)
        series = series_by_sym.get(sym)
        if bounds is None or series is None:
            blocked.add(sym)
            continue
        win_start, win_end = bounds
        sym_rows = [
            rd
            for rd in rows_by_sym.get(sym, ())
            if type(rd["session_date"]) is date and rd["session_date"] <= win_end
        ]
        if not sym_rows:
            blocked.add(sym)
            continue

        window_ratios: set[Fraction] = set()
        window_caps: set[int] = set()
        earlier_ratios: set[Fraction] = set()
        sym_invalid = False
        has_window_price = False
        has_window_verified_row = False
        for rd in sym_rows:
            sdate = rd["session_date"]
            bar_st = str(rd["bar_status"] or "")
            qfq_st = str(rd["qfq_bar_status"] or "")
            qfq_reason = str(rd["qfq_bar_reason"] or "")
            qfq_cap = rd["qfq_source_capture_id"]
            is_ipo_day = bool(rd["is_ipo_day"])
            in_win = win_start <= sdate <= win_end

            if bar_st != "TARGET_PRESENT":
                # 合法无 Bar（如 TARGET_MISSING）时，若 QFQ 侧却残留 TARGET_PRESENT，判定异常阻断
                if qfq_st == "TARGET_PRESENT":
                    sym_invalid = True
                    break
                if in_win:
                    has_window_verified_row = True
                continue

            if qfq_st != "TARGET_PRESENT":
                # 合法旧 IPO 首日缺 QFQ 例外（与 completeness_ledger 同口径）
                if (
                    is_ipo_day
                    and qfq_st == "TARGET_MISSING"
                    and qfq_reason == "QFQ_BAR_NOT_RETURNED"
                    and rd["qfq_price_quality"] == "UNKNOWN"
                ):
                    if in_win:
                        has_window_verified_row = True
                    continue
                sym_invalid = True
                break

            # S14-2：无论是否有观测价（含确证停牌日），必须先核对五价质量、聚合价格质量与活动/制度字段一致！
            # 严禁仅凭五价比例 c==1 或旧同基 c!=1 放行尚未更新的量/额/换手/停复牌/ST/质量字段。
            non_price_ok, _mismatches = compare_stored_raw_qfq_non_price_and_quality(rd)
            if not non_price_ok:
                sym_invalid = True
                break

            pairs = (
                (rd["raw_open"], rd["raw_open_quality"], rd["qfq_open"]),
                (rd["raw_high"], rd["raw_high_quality"], rd["qfq_high"]),
                (rd["raw_low"], rd["raw_low_quality"], rd["qfq_low"]),
                (rd["raw_close"], rd["raw_close_quality"], rd["qfq_close"]),
                (rd["raw_preclose"], rd["raw_preclose_quality"], rd["qfq_preclose"]),
            )
            has_obs_price = any(
                rq == "OBSERVED" and rv is not None for rv, rq, _ in pairs
            )
            if (
                sdate < series.query_start_date
                or sdate > series.observed_through_session
            ):
                sym_invalid = True
                break
            try:
                factor = resolve_applicable_fore_adjust_factor(series, sdate)
            except BaoAdjustFactorError:
                sym_invalid = True
                break
            f_frac = Fraction(factor)
            if f_frac <= 0:
                sym_invalid = True
                break
            if in_win and isinstance(qfq_cap, int):
                window_caps.add(qfq_cap)
            if not has_obs_price:
                # 合法确证停牌/无观测价行且质量与活动/制度字段完全一致
                if in_win:
                    has_window_verified_row = True
                continue
            for rv, rq, qv in pairs:
                if rq != "OBSERVED" or rv is None:
                    continue
                r_dec = Decimal(str(rv))
                if qv is None or r_dec <= 0:
                    sym_invalid = True
                    break
                q_dec = Decimal(str(qv))
                if q_dec <= 0:
                    sym_invalid = True
                    break
                ratio = Fraction(q_dec) / (Fraction(r_dec) * f_frac)
                if in_win:
                    has_window_price = True
                    has_window_verified_row = True
                    window_ratios.add(ratio)
                else:
                    earlier_ratios.add(ratio)
            if sym_invalid:
                break

        if sym_invalid or (not has_window_price and not has_window_verified_row):
            blocked.add(sym)
            continue
        if not has_window_price:
            # 窗口内全部为合法一致的停牌/无Bar/IPO例外行
            continue
        if len(window_ratios) != 1:
            blocked.add(sym)
            continue
        only_ratio = next(iter(window_ratios))
        if only_ratio == Fraction(1, 1):
            # 窗口内五价与当前官方基准严格一致且活动/质量字段完全一致，安全放行
            continue
        # 旧基准放行必须同时满足：单 capture、早于最新除权日与观察日、且更早历史与窗口严格同基
        latest_op = series.rows[-1].divid_operate_date if series.rows else None
        if not (
            len(window_caps) == 1
            and latest_op is not None
            and win_end < latest_op
            and win_end < series.observed_through_session
            and (not earlier_ratios or earlier_ratios == {only_ratio})
        ):
            blocked.add(sym)
    return blocked


def _find_reconcile_blocked_qfq_symbols_in_cursor(
    cursor: Any,
    *,
    source_symbols: Sequence[str],
    sessions: Sequence[date],
    rows: Sequence[Mapping[str, Any]] | None = None,
    cutoff: date | None = None,
    source_capture_id: int | None = None,
) -> set[str]:
    """S09-4(a)/S10/S13-4：在当前只读事务内按完整请求窗口识别处于 RECONCILE_REQUIRED 且窗口未证同基的 QFQ 证券。

    保护规则：
    - 0131 因子表未迁移时返回空集；
    - 无关股票（RECONCILED 或未入表）返回空集；
    - 处于 RECONCILE_REQUIRED 时，统一委托 _find_reconcile_unsafe_symbols_in_cursor 按精确五价比率、
      更早历史同基一致性与单 capture 实证判定，严禁仅凭 max(sessions) < latest_divid_operate_date 误放行
      断档多事件中间日或 RAW 五价修订脏行。
    """
    del rows, cutoff
    if not source_symbols or not sessions:
        return set()
    from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

    if not factor_pg.adjust_factor_tables_available(cursor):
        return set()

    norm_syms = sorted({str(s).strip().upper() for s in source_symbols if s})
    if not norm_syms:
        return set()
    cursor.execute(
        """
        SELECT source_symbol
        FROM stock.source_baostock_adjust_factor_coverage
        WHERE source_symbol = ANY(%s::text[])
          AND history_reconcile_status = 'RECONCILE_REQUIRED'
        """,
        (norm_syms,),
    )
    pending_syms = [str(r[0]).upper() for r in cursor.fetchall() if r[0]]
    if not pending_syms:
        return set()
    min_sess = min(sessions)
    max_sess = max(sessions)
    return _find_reconcile_unsafe_symbols_in_cursor(
        cursor,
        pending_symbols=pending_syms,
        window_bounds_by_symbol={sym: (min_sess, max_sess) for sym in pending_syms},
        source_capture_id=source_capture_id,
    )


def read_baostock_price_history_rows_cursor(
    cursor: Any,
    *,
    source_symbols: Sequence[str],
    source_capture_id: int | None = None,
    sessions: Sequence[date],
    cutoff: date,
    price_coordinate: str,
    enforce_qfq_reconcile: bool = True,
) -> list[dict[str, Any]]:
    """在调用方同一只读快照内读取RAW或QFQ typed日线（可选兼容source_capture_id过滤）。"""
    _require_price_field_quality_migration(cursor)
    _require_coordinate_capture_migration(cursor)
    if (
        (
            source_capture_id is not None
            and (type(source_capture_id) is not int or source_capture_id <= 0)
        )
        or type(cutoff) is not date
        or price_coordinate not in (RAW_COORDINATE, QFQ_COORDINATE)
        or not isinstance(source_symbols, Sequence)
        or isinstance(source_symbols, (str, bytes))
        or not source_symbols
        or not isinstance(sessions, Sequence)
        or isinstance(sessions, (str, bytes))
        or not sessions
        or any(type(session) is not date or session > cutoff for session in sessions)
        or tuple(sorted(set(sessions))) != tuple(sessions)
    ):
        raise BaoStockPriceFactsError(
            "PRICE_READ_SCOPE_INVALID", "同事务历史价格读取捕获、会话或坐标无效"
        )
    normalized_symbols = tuple(
        sorted({_normalized_code(value)[1] for value in source_symbols})
    )
    if not normalized_symbols or len(normalized_symbols) != len(source_symbols):
        raise BaoStockPriceFactsError(
            "PRICE_SYMBOL_SCOPE_INVALID", "同事务历史价格读取证券为空或重复"
        )
    chunk_size = max(1, min(100, 1500 // len(sessions)))
    coordinate_capture_column = _coordinate_capture_column(price_coordinate)
    coordinate_capture_alias = _coordinate_capture_alias(price_coordinate)
    capture_filter = (
        "" if source_capture_id is None else f" AND d.{coordinate_capture_column}=%s"
    )
    coordinate_capture_scope = (
        f" AND {coordinate_capture_alias}.provider='BAOSTOCK'"
        f" AND {coordinate_capture_alias}.range_end_session<=%s"
        f" AND {coordinate_capture_alias}.price_coordinates @> ARRAY[%s]::text[]"
    )
    result = []
    for start in range(0, len(normalized_symbols), chunk_size):
        params: list[Any] = [cutoff]
        if source_capture_id is not None:
            params.append(source_capture_id)
        params.extend(
            [
                cutoff,
                RAW_COORDINATE
                if price_coordinate == RAW_COORDINATE
                else QFQ_COORDINATE,
            ]
        )
        params.extend(
            [list(normalized_symbols[start : start + chunk_size]), list(sessions)]
        )
        cursor.execute(
            _PRICE_READ_SELECT
            + capture_filter
            + coordinate_capture_scope
            + " AND d.source_symbol=ANY(%s::text[])"
            + " AND d.session_date=ANY(%s::date[])"
            + " ORDER BY d.session_date,d.source_symbol",
            tuple(params),
        )
        names = [column.name for column in cursor.description]
        result.extend(
            _price_row_payload(dict(zip(names, row, strict=True)), price_coordinate)
            for row in cursor.fetchall()
        )
    if price_coordinate == QFQ_COORDINATE and enforce_qfq_reconcile and result:
        blocked_syms = _find_reconcile_blocked_qfq_symbols_in_cursor(
            cursor,
            source_symbols=normalized_symbols,
            sessions=sessions,
            rows=result,
        )
        if blocked_syms:
            result = [
                r
                for r in result
                if str(r.get("source_symbol") or "").upper() not in blocked_syms
            ]
    if result:
        completeness_ledger.annotate_confirmed_suspended_nobar_rows_in_cursor(
            cursor, result
        )
    return result


def read_baostock_price_history(
    config: Mapping[str, Any],
    *,
    source_symbol: str,
    target_session: date,
    sessions: Sequence[date],
    source_capture_id: int | None = None,
    price_coordinate: str,
    cutoff: date,
    starts_at_target: bool = False,
) -> dict[str, Any]:
    """按坐标、证券、官方会话和截止日读取单一有效历史事实；捕获筛选可选。"""
    _source_code_value, normalized_symbol = _normalized_code(source_symbol)
    if (
        type(target_session) is not date
        or type(cutoff) is not date
        or target_session > cutoff
        or (
            source_capture_id is not None
            and (type(source_capture_id) is not int or source_capture_id <= 0)
        )
    ):
        raise BaoStockPriceFactsError(
            "PRICE_READ_SCOPE_INVALID", "历史读取键或截止日无效"
        )
    target_sessions = _date_list(sessions, label="历史读取会话")
    if type(starts_at_target) is not bool or any(
        item > cutoff for item in target_sessions
    ):
        raise BaoStockPriceFactsError(
            "PRICE_READ_CUTOFF_EXCEEDED", "历史读取会话超过目标日或研究截止日"
        )
    if target_session not in target_sessions:
        raise BaoStockPriceFactsError(
            "PRICE_READ_TARGET_MISSING", "显式历史会话列表必须包含目标会话"
        )
    if starts_at_target:
        if target_sessions[0] != target_session or any(
            item < target_session for item in target_sessions
        ):
            raise BaoStockPriceFactsError(
                "PRICE_READ_WINDOW_INVALID", "后续价格读取须从目标会话开始并保持递增"
            )
    elif target_sessions[-1] != target_session or any(
        item > target_session for item in target_sessions
    ):
        raise BaoStockPriceFactsError(
            "PRICE_READ_WINDOW_INVALID", "历史价格读取须以目标会话结束并保持递增"
        )
    qfq_reconcile_blocked = False
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn_h,
        cursor_h,
        _scope_h,
    ):
        rows = read_baostock_price_history_rows_cursor(
            cursor_h,
            source_symbols=(normalized_symbol,),
            source_capture_id=source_capture_id,
            sessions=target_sessions,
            cutoff=cutoff,
            price_coordinate=price_coordinate,
            enforce_qfq_reconcile=False,
        )
        if price_coordinate == QFQ_COORDINATE:
            blocked_syms = _find_reconcile_blocked_qfq_symbols_in_cursor(
                cursor_h,
                source_symbols=(normalized_symbol,),
                sessions=target_sessions,
                rows=rows,
            )
            if normalized_symbol in blocked_syms:
                qfq_reconcile_blocked = True
                rows = []
    rows_by_session = {row["session_date"].isoformat(): row for row in rows}
    missing_sessions = [
        session.isoformat()
        for session in target_sessions
        if session.isoformat() not in rows_by_session
    ]
    return {
        "status": "INCOMPLETE"
        if qfq_reconcile_blocked
        else "NOT_COMPUTED"
        if not rows
        else "INCOMPLETE"
        if missing_sessions
        else "AVAILABLE",
        "source_symbol": normalized_symbol,
        "source_capture_id": source_capture_id,
        "price_coordinate": price_coordinate,
        "target_session": target_session.isoformat(),
        "cutoff": cutoff.isoformat(),
        "rows": rows,
        "row_count": len(rows),
        "expected_session_count": len(target_sessions),
        "window_direction": "STARTS_AT_TARGET"
        if starts_at_target
        else "ENDS_AT_TARGET",
        "missing_sessions": missing_sessions,
        "qfq_reconcile_blocked": qfq_reconcile_blocked,
        "qfq_reconcile_reason": (
            "QFQ_FACTOR_RECONCILE_REQUIRED" if qfq_reconcile_blocked else None
        ),
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def read_baostock_price_history_batch(
    config: Mapping[str, Any],
    *,
    source_symbols: Sequence[str],
    sessions: Sequence[date],
    source_capture_id: int | None = None,
    price_coordinate: str,
    cutoff: date,
    offset: int = 0,
    limit: int = 1000,
    include_coverage: bool = True,
) -> dict[str, Any]:
    """有界分页读取BaoStock多证券双坐标历史（支持跨捕获读取）。"""
    if type(cutoff) is not date or (
        source_capture_id is not None
        and (type(source_capture_id) is not int or source_capture_id <= 0)
    ):
        raise BaoStockPriceFactsError(
            "PRICE_READ_SCOPE_INVALID", "批量历史缺少有效捕获或研究截止"
        )
    if price_coordinate not in (RAW_COORDINATE, QFQ_COORDINATE):
        raise BaoStockPriceFactsError(
            "PRICE_COORDINATE_INVALID", "批量历史价格坐标无效"
        )
    if type(offset) is not int or not 0 <= offset <= 2**31 - 1:
        raise BaoStockPriceFactsError("PRICE_PAGE_INVALID", "批量历史分页offset无效")
    if type(limit) is not int or not 1 <= limit <= 5000:
        raise BaoStockPriceFactsError(
            "PRICE_PAGE_INVALID", "批量历史分页limit须为1至5000"
        )
    if type(include_coverage) is not bool:
        raise BaoStockPriceFactsError(
            "PRICE_PAGE_INVALID", "批量历史include_coverage参数必须为布尔值"
        )
    if not include_coverage and offset == 0:
        raise BaoStockPriceFactsError(
            "PRICE_COVERAGE_REQUIRED", "批量历史首页(offset=0)必须执行覆盖完整性核验"
        )
    if isinstance(source_symbols, (str, bytes)) or not isinstance(
        source_symbols, Sequence
    ):
        raise BaoStockPriceFactsError(
            "PRICE_SYMBOL_SCOPE_INVALID", "证券范围必须为显式列表"
        )
    symbols = tuple(sorted({_normalized_code(value)[1] for value in source_symbols}))
    if not symbols or len(symbols) != len(source_symbols):
        raise BaoStockPriceFactsError(
            "PRICE_SYMBOL_SCOPE_INVALID", "证券范围为空或包含重复代码"
        )
    source_codes = tuple(symbol.lower() for symbol in symbols)
    coordinate_capture_column = _coordinate_capture_column(price_coordinate)
    coordinate_capture_alias = _coordinate_capture_alias(price_coordinate)
    coordinate_flag = _COORDINATE_FLAGS[price_coordinate]
    target_sessions = _date_list(sessions, label="批量历史官方会话")
    if any(session > cutoff for session in target_sessions):
        raise BaoStockPriceFactsError(
            "PRICE_READ_CUTOFF_EXCEEDED", "批量历史会话超过截止日"
        )
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        _require_price_field_quality_migration(cursor)
        _require_coordinate_capture_migration(cursor)
        cursor.execute("SET LOCAL work_mem = '32MB'")
        if source_capture_id is not None:
            cursor.execute(
                """SELECT requested_symbol_count
                   FROM stock.source_captures
                   WHERE capture_id=%s AND provider='BAOSTOCK'
                     AND range_end_session<=%s""",
                (source_capture_id, cutoff),
            )
            capture = cursor.fetchone()
            if capture is None:
                coverage = [
                    {
                        "session_date": session.isoformat(),
                        "source_capture_id": source_capture_id,
                        "price_coordinate": price_coordinate,
                        "expected_symbol_count": None,
                        "completed_request_count": 0,
                        "unregistered_symbol_count": len(symbols),
                        "row_count": 0,
                        "symbol_count": 0,
                        "quality_row_count": 0,
                        "observed_value_row_count": 0,
                        "coverage_status": "NOT_COMPUTED",
                    }
                    for session in target_sessions
                ]
                return {
                    "status": "NOT_COMPUTED",
                    "source_capture_id": source_capture_id,
                    "price_coordinate": price_coordinate,
                    "target_sessions": [item.isoformat() for item in target_sessions],
                    "cutoff": cutoff.isoformat(),
                    "rows": [],
                    "coverage": coverage,
                    "page": {
                        "offset": offset,
                        "limit": limit,
                        "count": 0,
                        "total": 0,
                        "next_offset": None,
                    },
                    "database_write_attempted": False,
                    "source_io_attempted": False,
                }
        unreconciled_qfq_syms: set[str] = set()
        if price_coordinate == QFQ_COORDINATE:
            unreconciled_qfq_syms = _find_reconcile_blocked_qfq_symbols_in_cursor(
                cursor,
                source_symbols=symbols,
                sessions=target_sessions,
                cutoff=cutoff,
                source_capture_id=source_capture_id,
            )
        readable_symbols = (
            tuple(s for s in symbols if s not in unreconciled_qfq_syms)
            if unreconciled_qfq_syms
            else symbols
        )
        capture_filter = (
            f"d.{coordinate_capture_column}=%s AND "
            if source_capture_id is not None
            else ""
        )
        capture_args = (source_capture_id,) if source_capture_id is not None else ()
        if not readable_symbols:
            total = 0
            rows = []
        else:
            cursor.execute(
                f"""SELECT count(*)::bigint
                   FROM stock.source_raw_daily d
                   JOIN stock.source_captures c ON c.capture_id=d.{coordinate_capture_column}
                   JOIN stock.source_baostock_unit_contracts u
                     ON u.unit_contract_version=d.unit_contract_version
                   JOIN stock.source_capture_requests request
                     ON request.capture_id=d.{coordinate_capture_column}
                    AND request.source_code=d.source_code
                    AND request.adjustment_flag=%s
                   WHERE {capture_filter}d.source_symbol=ANY(%s::text[])
                     AND d.session_date=ANY(%s::date[]) AND d.session_date<=%s
                     AND c.provider='BAOSTOCK' AND c.range_end_session<=%s
                     AND c.price_coordinates @> ARRAY[%s]::text[]""",
                (
                    coordinate_flag,
                    *capture_args,
                    list(readable_symbols),
                    list(target_sessions),
                    cutoff,
                    cutoff,
                    price_coordinate,
                ),
            )
            total = int(cursor.fetchone()[0])
            cursor.execute(
                _PRICE_READ_SELECT
                + (
                    f" AND d.{coordinate_capture_column}=%s"
                    if source_capture_id is not None
                    else ""
                )
                + f" AND {coordinate_capture_alias}.range_end_session<=%s"
                + f" AND {coordinate_capture_alias}.provider='BAOSTOCK'"
                + f" AND {coordinate_capture_alias}.price_coordinates @> ARRAY[%s]::text[]"
                + " AND d.source_symbol=ANY(%s::text[])"
                + " AND d.session_date=ANY(%s::date[])"
                + " ORDER BY d.session_date,d.source_symbol OFFSET %s LIMIT %s",
                (
                    cutoff,
                    *capture_args,
                    cutoff,
                    price_coordinate,
                    list(readable_symbols),
                    list(target_sessions),
                    offset,
                    limit,
                ),
            )
            names = [column.name for column in cursor.description]
            rows = [
                _price_row_payload(
                    dict(zip(names, values, strict=True)), price_coordinate
                )
                for values in cursor.fetchall()
            ]
            if rows:
                completeness_ledger.annotate_confirmed_suspended_nobar_rows_in_cursor(
                    cursor, rows
                )
        coverage = []
        if include_coverage and source_capture_id is not None:
            cursor.execute(
                f"""WITH request_codes AS (
                   SELECT requested.source_code,
                              count(request.capture_id)::bigint AS request_count,
                              count(DISTINCT request.adjustment_flag)::bigint
                                  AS coordinate_count,
                              count(DISTINCT request.eligible_start_session)::bigint
                                  AS start_count,
                              count(DISTINCT request.eligible_end_session)::bigint
                                  AS end_count,
                              bool_and(
                                  request.request_status IN ('COMPLETED','NO_DATA')
                                  AND (request.request_status='NO_DATA'
                                       OR request.completed_through_session>=request.range_end_session)
                              ) AS complete,
                              min(request.eligible_start_session) AS eligible_start,
                              max(request.eligible_end_session) AS eligible_end
                       FROM unnest(%s::text[]) AS requested(source_code)
                       LEFT JOIN stock.source_capture_requests request
                         ON request.capture_id=%s
                        AND request.source_code=requested.source_code
                        AND request.adjustment_flag=%s
                        AND request.range_end_session<=%s
                       GROUP BY requested.source_code
                   ), eligible AS (
                       SELECT d.session_date,
                              count(*) FILTER (
                                  WHERE r.request_count=1 AND r.coordinate_count=1
                                    AND r.start_count=1 AND r.end_count=1
                                    AND d.session_date BETWEEN r.eligible_start AND r.eligible_end
                              )::bigint AS expected_symbols,
                              count(*) FILTER (
                                  WHERE r.request_count=1 AND r.coordinate_count=1
                                    AND r.start_count=1 AND r.end_count=1
                                    AND d.session_date BETWEEN r.eligible_start AND r.eligible_end
                                    AND r.complete
                              )::bigint AS completed_requests,
                              count(*) FILTER (
                                  WHERE r.request_count<>1 OR r.coordinate_count<>1
                                    OR r.start_count<>1 OR r.end_count<>1
                              )::bigint AS unregistered_symbols
                       FROM (SELECT unnest(%s::date[]) AS session_date) d
                       CROSS JOIN request_codes r
                       GROUP BY d.session_date
                   ), stored AS (
                       SELECT session_date,count(*)::bigint AS row_count,
                              count(DISTINCT source_symbol)::bigint AS symbol_count,
                              count(*) FILTER (WHERE price_quality IS NOT NULL)::bigint AS raw_quality_rows,
                              count(*) FILTER (WHERE price_quality='OBSERVED')::bigint AS raw_observed_rows,
                              count(*) FILTER (WHERE qfq_price_quality IS NOT NULL)::bigint AS qfq_quality_rows,
                              count(*) FILTER (WHERE qfq_price_quality='OBSERVED')::bigint AS qfq_observed_rows
                       FROM stock.source_raw_daily
                       WHERE {coordinate_capture_column}=%s AND source_symbol=ANY(%s::text[])
                         AND session_date=ANY(%s::date[]) AND session_date<=%s
                       GROUP BY session_date
                   )
                    SELECT e.session_date,e.expected_symbols,e.completed_requests,
                           e.unregistered_symbols,
                          coalesce(s.row_count,0),coalesce(s.symbol_count,0),
                          coalesce(s.raw_quality_rows,0),coalesce(s.raw_observed_rows,0),
                          coalesce(s.qfq_quality_rows,0),coalesce(s.qfq_observed_rows,0)
                   FROM eligible e LEFT JOIN stored s USING (session_date)
                   ORDER BY e.session_date""",
                (
                    list(source_codes),
                    source_capture_id,
                    coordinate_flag,
                    cutoff,
                    list(target_sessions),
                    source_capture_id,
                    list(readable_symbols),
                    list(target_sessions),
                    cutoff,
                ),
            )
        elif include_coverage:
            cursor.execute(
                f"""WITH requested AS MATERIALIZED (
                       SELECT source_symbol, source_code
                       FROM unnest(%s::text[], %s::text[]) AS r(source_symbol, source_code)
                   ), basic_life AS MATERIALIZED (
                       SELECT DISTINCT ON (b.source_symbol)
                              b.source_symbol, b.ipo_date, b.out_date
                       FROM stock.source_baostock_stock_basic b
                       JOIN stock.source_captures bcap
                         ON bcap.capture_id=b.source_capture_id
                       WHERE b.source_symbol=ANY(%s::text[])
                         AND bcap.range_end_session<=%s
                       ORDER BY b.source_symbol, b.source_capture_id DESC
                   ), filtered_raw AS MATERIALIZED (
                       SELECT session_date,
                              source_symbol,
                              {coordinate_capture_column} AS raw_capture_id,
                              price_quality,
                              qfq_price_quality
                       FROM stock.source_raw_daily
                       WHERE source_symbol=ANY(%s::text[])
                         AND session_date=ANY(%s::date[])
                         AND session_date<=%s
                   ), raw_grid AS MATERIALIZED (
                       SELECT d.session_date,
                              req.source_symbol,
                              req.source_code,
                              rd.raw_capture_id
                       FROM (SELECT unnest(%s::date[]) AS session_date) d
                       CROSS JOIN requested req
                       LEFT JOIN filtered_raw rd
                         ON rd.source_symbol=req.source_symbol
                        AND rd.session_date=d.session_date
                   ), valid_caps AS MATERIALIZED (
                       SELECT capture_id
                       FROM stock.source_captures
                       WHERE provider='BAOSTOCK'
                         AND range_end_session<=%s
                         AND price_coordinates @> ARRAY[%s]::text[]
                   ), missing_fallback AS MATERIALIZED (
                       SELECT rg.session_date,
                              rg.source_code,
                              fallback_req.capture_id
                       FROM raw_grid rg
                       LEFT JOIN basic_life bl
                         ON bl.source_symbol=rg.source_symbol
                       LEFT JOIN LATERAL (
                           SELECT req.capture_id
                           FROM stock.source_capture_requests req
                           JOIN valid_caps cap
                             ON cap.capture_id=req.capture_id
                           WHERE req.source_code=rg.source_code
                             AND req.adjustment_flag=%s
                             AND req.range_end_session<=%s
                             AND (
                                 rg.session_date BETWEEN req.range_start_session
                                                     AND req.range_end_session
                                 OR (
                                     bl.ipo_date IS NOT NULL
                                     AND rg.session_date < bl.ipo_date
                                     AND rg.session_date < req.eligible_start_session
                                 )
                                 OR (
                                     bl.out_date IS NOT NULL
                                     AND rg.session_date >= bl.out_date
                                     AND rg.session_date > req.eligible_end_session
                                 )
                             )
                           ORDER BY CASE
                                        WHEN rg.session_date BETWEEN req.range_start_session
                                                                 AND req.range_end_session
                                        THEN 0
                                        ELSE 1
                                    END,
                                    req.capture_id DESC
                           LIMIT 1
                       ) fallback_req ON TRUE
                       WHERE rg.raw_capture_id IS NULL
                   ), session_codes AS (
                       SELECT rg.session_date,
                              rg.source_code,
                              coalesce(rg.raw_capture_id, mf.capture_id) AS source_capture_id
                       FROM raw_grid rg
                       LEFT JOIN missing_fallback mf
                         ON rg.raw_capture_id IS NULL
                        AND mf.session_date=rg.session_date
                        AND mf.source_code=rg.source_code
                   ), request_codes AS (
                       SELECT sc.session_date,
                              sc.source_code,
                              count(request.capture_id)::bigint AS request_count,
                              count(DISTINCT request.adjustment_flag)::bigint
                                  AS coordinate_count,
                              count(DISTINCT request.eligible_start_session)::bigint
                                  AS start_count,
                              count(DISTINCT request.eligible_end_session)::bigint
                                  AS end_count,
                              bool_and(
                                  request.request_status IN ('COMPLETED','NO_DATA')
                                  AND (request.request_status='NO_DATA'
                                       OR request.completed_through_session>=request.range_end_session)
                              ) AS complete,
                              min(request.eligible_start_session) AS eligible_start,
                              max(request.eligible_end_session) AS eligible_end
                       FROM session_codes sc
                       LEFT JOIN stock.source_capture_requests request
                         ON request.capture_id=sc.source_capture_id
                        AND request.source_code=sc.source_code
                        AND request.adjustment_flag=%s
                        AND request.range_end_session<=%s
                       GROUP BY sc.session_date, sc.source_code
                   ), eligible AS (
                       SELECT r.session_date,
                              count(*) FILTER (
                                  WHERE r.request_count=1 AND r.coordinate_count=1
                                    AND r.start_count=1 AND r.end_count=1
                                    AND r.session_date BETWEEN r.eligible_start AND r.eligible_end
                              )::bigint AS expected_symbols,
                              count(*) FILTER (
                                  WHERE r.request_count=1 AND r.coordinate_count=1
                                    AND r.start_count=1 AND r.end_count=1
                                    AND r.session_date BETWEEN r.eligible_start AND r.eligible_end
                                    AND r.complete
                              )::bigint AS completed_requests,
                              count(*) FILTER (
                                  WHERE r.request_count<>1 OR r.coordinate_count<>1
                                    OR r.start_count<>1 OR r.end_count<>1
                              )::bigint AS unregistered_symbols
                       FROM request_codes r
                       GROUP BY r.session_date
                   ), stored AS (
                       SELECT session_date,count(*)::bigint AS row_count,
                              count(DISTINCT source_symbol)::bigint AS symbol_count,
                              count(*) FILTER (WHERE price_quality IS NOT NULL)::bigint AS raw_quality_rows,
                              count(*) FILTER (WHERE price_quality='OBSERVED')::bigint AS raw_observed_rows,
                              count(*) FILTER (WHERE qfq_price_quality IS NOT NULL)::bigint AS qfq_quality_rows,
                              count(*) FILTER (WHERE qfq_price_quality='OBSERVED')::bigint AS qfq_observed_rows
                       FROM filtered_raw
                       WHERE raw_capture_id IS NOT NULL
                         AND source_symbol=ANY(%s::text[])
                       GROUP BY session_date
                   )
                    SELECT e.session_date,e.expected_symbols,e.completed_requests,
                           e.unregistered_symbols,
                          coalesce(s.row_count,0),coalesce(s.symbol_count,0),
                          coalesce(s.raw_quality_rows,0),coalesce(s.raw_observed_rows,0),
                          coalesce(s.qfq_quality_rows,0),coalesce(s.qfq_observed_rows,0)
                   FROM eligible e LEFT JOIN stored s USING (session_date)
                   ORDER BY e.session_date""",
                (
                    list(symbols),
                    list(source_codes),
                    list(symbols),
                    cutoff,
                    list(symbols),
                    list(target_sessions),
                    cutoff,
                    list(target_sessions),
                    cutoff,
                    price_coordinate,
                    coordinate_flag,
                    cutoff,
                    coordinate_flag,
                    cutoff,
                    list(readable_symbols),
                ),
            )
        if include_coverage:
            for row in cursor.fetchall():
                (
                    session,
                    expected,
                    completed,
                    unregistered,
                    row_count,
                    symbol_count,
                    raw_quality,
                    raw_observed,
                    qfq_quality,
                    qfq_observed,
                ) = row
                quality_count = int(
                    raw_quality if price_coordinate == RAW_COORDINATE else qfq_quality
                )
                complete_rows = (
                    int(unregistered) == 0
                    and int(expected) == int(completed)
                    and int(row_count) == int(expected)
                    and int(symbol_count) == int(row_count)
                    and quality_count == int(row_count)
                )
                coverage.append(
                    {
                        "session_date": session.isoformat(),
                        "source_capture_id": source_capture_id,
                        "price_coordinate": price_coordinate,
                        "expected_symbol_count": int(expected),
                        "completed_request_count": int(completed),
                        "unregistered_symbol_count": int(unregistered),
                        "row_count": int(row_count),
                        "symbol_count": int(symbol_count),
                        "quality_row_count": quality_count,
                        "observed_value_row_count": int(
                            raw_observed
                            if price_coordinate == RAW_COORDINATE
                            else qfq_observed
                        ),
                        "coverage_status": "COMPLETE"
                        if complete_rows
                        else "INCOMPLETE",
                    }
                )
    next_offset = offset + len(rows) if offset + len(rows) < total else None
    batch_status = (
        "INCOMPLETE"
        if unreconciled_qfq_syms
        else (
            "AVAILABLE"
            if all(item["coverage_status"] == "COMPLETE" for item in coverage)
            else "INCOMPLETE"
        )
    )
    return {
        "status": batch_status,
        "source_capture_id": source_capture_id,
        "price_coordinate": price_coordinate,
        "target_sessions": [item.isoformat() for item in target_sessions],
        "cutoff": cutoff.isoformat(),
        "rows": rows,
        "coverage": coverage,
        "unreconciled_qfq_symbols": sorted(unreconciled_qfq_syms),
        "qfq_reconcile_blocked": bool(unreconciled_qfq_syms),
        "page": {
            "offset": offset,
            "limit": limit,
            "count": len(rows),
            "total": total,
            "next_offset": next_offset,
        },
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


_PRICE_SLIM_QFQ_COLUMNS = (
    "id",
    "source_capture_id",
    "raw_source_capture_id",
    "qfq_source_capture_id",
    "qfq_observed_started_at",
    "qfq_observed_completed_at",
    "source_symbol",
    "source_code",
    "market",
    "board",
    "session_date",
    "bar_status",
    "bar_reason",
    "raw_open",
    "raw_high",
    "raw_low",
    "raw_close",
    "raw_open_quality",
    "raw_open_reason",
    "raw_high_quality",
    "raw_high_reason",
    "raw_low_quality",
    "raw_low_reason",
    "raw_close_quality",
    "raw_close_reason",
    "price_quality",
    "price_reason",
    "raw_preclose",
    "raw_preclose_quality",
    "raw_preclose_reason",
    "raw_response_session_date",
    "raw_response_source_code",
    "raw_adjustflag",
    "raw_response_fields",
    "qfq_open",
    "qfq_high",
    "qfq_low",
    "qfq_close",
    "qfq_open_quality",
    "qfq_open_reason",
    "qfq_high_quality",
    "qfq_high_reason",
    "qfq_low_quality",
    "qfq_low_reason",
    "qfq_close_quality",
    "qfq_close_reason",
    "qfq_price_quality",
    "qfq_price_reason",
    "qfq_response_session_date",
    "qfq_response_source_code",
    "qfq_adjustflag",
    "qfq_response_fields",
    "qfq_bar_status",
    "qfq_bar_reason",
    "qfq_preclose",
    "qfq_preclose_quality",
    "qfq_preclose_reason",
    "qfq_volume",
    "qfq_volume_quality",
    "qfq_volume_reason",
    "qfq_amount",
    "qfq_amount_quality",
    "qfq_amount_reason",
    "qfq_turn_value",
    "qfq_turn_quality",
    "qfq_turn_reason",
    "qfq_tradestatus_value",
    "qfq_tradestatus_quality",
    "qfq_tradestatus_reason",
    "qfq_is_st_value",
    "qfq_is_st_quality",
    "qfq_is_st_reason",
    "raw_amount",
    "raw_amount_quality",
    "raw_amount_reason",
    "amount_quality",
    "amount_reason",
    "amount_unit_status",
    "raw_volume",
    "raw_volume_quality",
    "raw_volume_reason",
    "volume_quality",
    "volume_reason",
    "volume_unit_status",
    "raw_turn_value",
    "raw_turn_quality",
    "raw_turn_reason",
    "raw_tradestatus_value",
    "raw_tradestatus_quality",
    "raw_tradestatus_reason",
    "raw_is_st_value",
    "raw_is_st_quality",
    "raw_is_st_reason",
    "unit_contract_version",
)
_PRICE_SLIM_QFQ_SELECT = (
    "SELECT "
    + ",".join(f"d.{col}" for col in _PRICE_SLIM_QFQ_COLUMNS)
    + " FROM stock.source_raw_daily d"
    " WHERE d.source_symbol=ANY(%s::text[])"
    " AND d.session_date=ANY(%s::date[])"
    " AND d.session_date<=%s"
    " AND d.qfq_source_capture_id=ANY(%s::bigint[])"
)


def read_baostock_price_history_bulk(
    config: Mapping[str, Any],
    *,
    source_symbols: Sequence[str],
    sessions: Sequence[date],
    price_coordinate: str,
    cutoff: date,
    chunk_size: int = 500,
    slim_qfq: bool = False,
) -> dict[str, Any]:
    """单只读事务一次性校验完整覆盖率并按块拉取全量多证券历史（零重复覆盖率聚合）。"""
    if type(cutoff) is not date:
        raise BaoStockPriceFactsError(
            "PRICE_READ_SCOPE_INVALID", "批量历史缺少有效研究截止"
        )
    if price_coordinate not in (RAW_COORDINATE, QFQ_COORDINATE):
        raise BaoStockPriceFactsError(
            "PRICE_COORDINATE_INVALID", "批量历史价格坐标无效"
        )
    if type(chunk_size) is not int or not 1 <= chunk_size <= 2000:
        raise BaoStockPriceFactsError("PRICE_PAGE_INVALID", "批量历史块大小须为1至2000")
    if isinstance(source_symbols, (str, bytes)) or not isinstance(
        source_symbols, Sequence
    ):
        raise BaoStockPriceFactsError(
            "PRICE_SYMBOL_SCOPE_INVALID", "证券范围必须为显式列表"
        )
    symbols = tuple(sorted({_normalized_code(value)[1] for value in source_symbols}))
    if not symbols or len(symbols) != len(source_symbols):
        raise BaoStockPriceFactsError(
            "PRICE_SYMBOL_SCOPE_INVALID", "证券范围为空或包含重复代码"
        )
    source_codes = tuple(symbol.lower() for symbol in symbols)
    coordinate_capture_column = _coordinate_capture_column(price_coordinate)
    coordinate_capture_alias = _coordinate_capture_alias(price_coordinate)
    coordinate_flag = _COORDINATE_FLAGS[price_coordinate]
    target_sessions = _date_list(sessions, label="批量历史官方会话")
    if any(session > cutoff for session in target_sessions):
        raise BaoStockPriceFactsError(
            "PRICE_READ_CUTOFF_EXCEEDED", "批量历史会话超过截止日"
        )
    coverage_totals: dict[date, list[int]] = {
        s: [0, 0, 0, 0, 0, 0, 0] for s in target_sessions
    }
    eligible_symbols_by_session: dict[date, set[str]] = {
        s: set() for s in target_sessions
    }
    completed_symbols_by_session: dict[date, set[str]] = {
        s: set() for s in target_sessions
    }
    fetched_rows_by_session: dict[str, int] = {
        s.isoformat(): 0 for s in target_sessions
    }
    rows_by_symbol: dict[str, list[dict[str, Any]]] = {sym: [] for sym in symbols}
    total_rows = 0
    coverage_sql = f"""WITH requested AS MATERIALIZED (
                   SELECT source_symbol, source_code
                   FROM unnest(%s::text[], %s::text[]) AS r(source_symbol, source_code)
               ), basic_life AS MATERIALIZED (
                   SELECT DISTINCT ON (b.source_symbol)
                          b.source_symbol, b.ipo_date, b.out_date
                   FROM stock.source_baostock_stock_basic b
                   JOIN stock.source_captures bcap
                     ON bcap.capture_id=b.source_capture_id
                   WHERE b.source_symbol=ANY(%s::text[])
                     AND bcap.range_end_session<=%s
                   ORDER BY b.source_symbol, b.source_capture_id DESC
               ), filtered_raw AS MATERIALIZED (
                   SELECT session_date, source_symbol, {coordinate_capture_column} AS raw_capture_id, price_quality, qfq_price_quality
                   FROM stock.source_raw_daily
                   WHERE source_symbol=ANY(%s::text[]) AND session_date=ANY(%s::date[]) AND session_date<=%s
               ), raw_grid AS MATERIALIZED (
                   SELECT d.session_date, req.source_symbol, req.source_code, rd.raw_capture_id
                   FROM (SELECT unnest(%s::date[]) AS session_date) d
                   CROSS JOIN requested req
                   LEFT JOIN filtered_raw rd ON rd.source_symbol=req.source_symbol AND rd.session_date=d.session_date
               ), valid_caps AS MATERIALIZED (
                   SELECT capture_id FROM stock.source_captures
                   WHERE provider='BAOSTOCK' AND range_end_session<=%s AND price_coordinates @> ARRAY[%s]::text[]
               ), missing_fallback AS MATERIALIZED (
                   SELECT rg.session_date, rg.source_code, fallback_req.capture_id
                   FROM raw_grid rg
                   LEFT JOIN basic_life bl ON bl.source_symbol=rg.source_symbol
                   LEFT JOIN LATERAL (
                       SELECT req.capture_id FROM stock.source_capture_requests req
                       JOIN valid_caps cap ON cap.capture_id=req.capture_id
                       WHERE req.source_code=rg.source_code AND req.adjustment_flag=%s AND req.range_end_session<=%s
                         AND (
                             rg.session_date BETWEEN req.range_start_session AND req.range_end_session
                             OR (bl.ipo_date IS NOT NULL AND rg.session_date < bl.ipo_date AND rg.session_date < req.eligible_start_session)
                             OR (bl.out_date IS NOT NULL AND rg.session_date >= bl.out_date AND rg.session_date > req.eligible_end_session)
                         )
                       ORDER BY CASE WHEN rg.session_date BETWEEN req.range_start_session AND req.range_end_session THEN 0 ELSE 1 END,
                                req.capture_id DESC
                       LIMIT 1
                   ) fallback_req ON TRUE
                   WHERE rg.raw_capture_id IS NULL
               ), session_codes AS (
                   SELECT rg.session_date, rg.source_symbol, rg.source_code,
                          coalesce(rg.raw_capture_id, mf.capture_id) AS source_capture_id
                   FROM raw_grid rg
                   LEFT JOIN missing_fallback mf
                     ON rg.raw_capture_id IS NULL
                    AND mf.session_date=rg.session_date AND mf.source_code=rg.source_code
               ), request_codes AS (
                   SELECT sc.session_date, sc.source_symbol, sc.source_code,
                          count(request.capture_id)::bigint AS request_count,
                          count(DISTINCT request.adjustment_flag)::bigint AS coordinate_count,
                          count(DISTINCT request.eligible_start_session)::bigint AS start_count,
                          count(DISTINCT request.eligible_end_session)::bigint AS end_count,
                          bool_and(
                              request.request_status IN ('COMPLETED','NO_DATA')
                              AND (request.request_status='NO_DATA'
                                   OR request.completed_through_session>=request.range_end_session)
                          ) AS complete,
                          min(request.eligible_start_session) AS eligible_start,
                          max(request.eligible_end_session) AS eligible_end
                   FROM session_codes sc
                   LEFT JOIN stock.source_capture_requests request
                     ON request.capture_id=sc.source_capture_id
                    AND request.source_code=sc.source_code
                    AND request.adjustment_flag=%s AND request.range_end_session<=%s
                   GROUP BY sc.session_date, sc.source_symbol, sc.source_code
               ), eligible AS (
                   SELECT r.session_date,
                          count(*) FILTER (
                              WHERE r.request_count=1 AND r.coordinate_count=1
                                AND r.start_count=1 AND r.end_count=1
                                AND r.session_date BETWEEN r.eligible_start AND r.eligible_end
                          )::bigint AS expected_symbols,
                          count(*) FILTER (
                              WHERE r.request_count=1 AND r.coordinate_count=1
                                AND r.start_count=1 AND r.end_count=1
                                AND r.session_date BETWEEN r.eligible_start AND r.eligible_end
                                AND r.complete
                          )::bigint AS completed_requests,
                          count(*) FILTER (
                              WHERE r.request_count<>1 OR r.coordinate_count<>1
                                OR r.start_count<>1 OR r.end_count<>1
                          )::bigint AS unregistered_symbols,
                          coalesce(array_agg(r.source_symbol) FILTER (
                              WHERE r.request_count=1 AND r.coordinate_count=1
                                AND r.start_count=1 AND r.end_count=1
                                AND r.session_date BETWEEN r.eligible_start AND r.eligible_end
                          ), ARRAY[]::text[]) AS eligible_symbol_list,
                          coalesce(array_agg(r.source_symbol) FILTER (
                              WHERE r.request_count=1 AND r.coordinate_count=1
                                AND r.start_count=1 AND r.end_count=1
                                AND r.session_date BETWEEN r.eligible_start AND r.eligible_end
                                AND r.complete
                          ), ARRAY[]::text[]) AS completed_symbol_list
                   FROM request_codes r
                   GROUP BY r.session_date
               ), stored AS (
                   SELECT session_date,count(*)::bigint AS row_count,
                          count(DISTINCT source_symbol)::bigint AS symbol_count,
                          count(*) FILTER (WHERE price_quality IS NOT NULL)::bigint AS raw_quality_rows,
                          count(*) FILTER (WHERE price_quality='OBSERVED')::bigint AS raw_observed_rows,
                          count(*) FILTER (WHERE qfq_price_quality IS NOT NULL)::bigint AS qfq_quality_rows,
                          count(*) FILTER (WHERE qfq_price_quality='OBSERVED')::bigint AS qfq_observed_rows
                   FROM filtered_raw
                   WHERE raw_capture_id IS NOT NULL
                     AND source_symbol=ANY(%s::text[])
                   GROUP BY session_date
               )
                SELECT e.session_date,e.expected_symbols,e.completed_requests,
                       e.unregistered_symbols,
                      coalesce(s.row_count,0),coalesce(s.symbol_count,0),
                      coalesce(s.raw_quality_rows,0),coalesce(s.raw_observed_rows,0),
                      coalesce(s.qfq_quality_rows,0),coalesce(s.qfq_observed_rows,0),
                      e.eligible_symbol_list,e.completed_symbol_list
               FROM eligible e LEFT JOIN stored s USING (session_date)
               ORDER BY e.session_date"""
    use_slim_qfq = bool(slim_qfq and price_coordinate == QFQ_COORDINATE)
    select_sql = (
        _PRICE_READ_SELECT
        + f" AND {coordinate_capture_alias}.range_end_session<=%s"
        + f" AND {coordinate_capture_alias}.provider='BAOSTOCK'"
        + f" AND {coordinate_capture_alias}.price_coordinates @> ARRAY[%s]::text[]"
        + " AND d.source_symbol=ANY(%s::text[])"
        + " AND d.session_date=ANY(%s::date[])"
    )
    all_chunks_complete = True
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        _require_price_field_quality_migration(cursor)
        _require_coordinate_capture_migration(cursor)
        cursor.execute("SET LOCAL work_mem = '32MB'")
        unreconciled_qfq_syms: set[str] = set()
        if price_coordinate == QFQ_COORDINATE:
            unreconciled_qfq_syms = _find_reconcile_blocked_qfq_symbols_in_cursor(
                cursor,
                source_symbols=symbols,
                sessions=target_sessions,
                cutoff=cutoff,
            )
            if unreconciled_qfq_syms:
                all_chunks_complete = False
        qfq_capture_meta: dict[int, tuple[Any, ...]] = {}
        valid_qfq_cap_ids: list[int] = []
        unit_contract_meta: dict[str, tuple[Any, ...]] = {}
        if use_slim_qfq and all_chunks_complete:
            cursor.execute(
                """SELECT capture_id,capture_uuid,provider,range_start_session,
                          range_end_session,read_started_at,validated_at,
                          source_time_quality,source_clock_role,source_available_at
                   FROM stock.source_captures
                   WHERE provider='BAOSTOCK'
                     AND range_end_session<=%s
                     AND price_coordinates @> ARRAY['FORWARD_ADJUSTED']::text[]""",
                (cutoff,),
            )
            for cap_row in cursor.fetchall():
                cid = int(cap_row[0])
                qfq_capture_meta[cid] = cap_row
                valid_qfq_cap_ids.append(cid)
            cursor.execute(
                """SELECT unit_contract_version,close_input_unit,close_to_cny,
                          amount_input_unit,amount_to_cny,volume_input_unit,
                          volume_to_shares,turn_input_unit
                   FROM stock.source_baostock_unit_contracts"""
            )
            for u_row in cursor.fetchall():
                unit_contract_meta[str(u_row[0])] = u_row
        for start in range(0, len(symbols), chunk_size):
            sym_chunk = list(symbols[start : start + chunk_size])
            code_chunk = list(source_codes[start : start + chunk_size])
            readable_chunk = (
                [s for s in sym_chunk if s not in unreconciled_qfq_syms]
                if unreconciled_qfq_syms
                else sym_chunk
            )
            cursor.execute(
                coverage_sql,
                (
                    sym_chunk,
                    code_chunk,
                    sym_chunk,
                    cutoff,
                    sym_chunk,
                    list(target_sessions),
                    cutoff,
                    list(target_sessions),
                    cutoff,
                    price_coordinate,
                    coordinate_flag,
                    cutoff,
                    coordinate_flag,
                    cutoff,
                    readable_chunk,
                ),
            )
            for row in cursor.fetchall():
                (
                    session,
                    expected,
                    completed,
                    unregistered,
                    row_count,
                    symbol_count,
                    raw_quality,
                    raw_observed,
                    qfq_quality,
                    qfq_observed,
                    elig_syms,
                    comp_syms,
                ) = row
                quality_count = int(
                    raw_quality if price_coordinate == RAW_COORDINATE else qfq_quality
                )
                observed_count = int(
                    raw_observed if price_coordinate == RAW_COORDINATE else qfq_observed
                )
                acc = coverage_totals[session]
                acc[0] += int(expected)
                acc[1] += int(completed)
                acc[2] += int(unregistered)
                acc[3] += int(row_count)
                acc[4] += int(symbol_count)
                acc[5] += quality_count
                acc[6] += observed_count
                if elig_syms:
                    eligible_symbols_by_session[session].update(elig_syms)
                if comp_syms:
                    completed_symbols_by_session[session].update(comp_syms)
                if not (
                    int(unregistered) == 0
                    and int(expected) == int(completed)
                    and int(row_count) == int(expected)
                    and int(symbol_count) == int(row_count)
                    and quality_count == int(row_count)
                ):
                    all_chunks_complete = False
            if all_chunks_complete:
                if use_slim_qfq:
                    cursor.execute(
                        _PRICE_SLIM_QFQ_SELECT,
                        (
                            sym_chunk,
                            list(target_sessions),
                            cutoff,
                            valid_qfq_cap_ids,
                        ),
                    )
                    col_names = _PRICE_SLIM_QFQ_COLUMNS
                    for values in cursor.fetchall():
                        qfq_cap_id = values[3]
                        cap_meta = qfq_capture_meta.get(int(qfq_cap_id))
                        if cap_meta is None:
                            continue
                        u_meta = unit_contract_meta.get(str(values[93]))
                        if u_meta is None:
                            continue
                        payload = dict(zip(col_names, values, strict=True))
                        payload["source_capture_id"] = qfq_cap_id
                        payload["capture_uuid"] = cap_meta[1]
                        payload["provider"] = cap_meta[2]
                        payload["range_start_session"] = cap_meta[3]
                        payload["range_end_session"] = cap_meta[4]
                        payload["capture_read_started_at"] = cap_meta[5]
                        payload["capture_validated_at"] = cap_meta[6]
                        payload["source_time_quality"] = cap_meta[7]
                        payload["capture_clock_role"] = cap_meta[8]
                        payload["source_clock_role"] = cap_meta[8]
                        payload["capture_available_at"] = cap_meta[9]
                        payload["source_available_at"] = cap_meta[9]
                        payload["observed_started_at"] = values[4]
                        payload["observed_completed_at"] = values[5]
                        payload["price_coordinate"] = QFQ_COORDINATE
                        payload["qfq_price_coordinate"] = QFQ_COORDINATE
                        payload["adjustment_flag"] = "2"
                        payload["selected_open"] = values[34]
                        payload["selected_high"] = values[35]
                        payload["selected_low"] = values[36]
                        payload["selected_close"] = values[37]
                        payload["selected_open_quality"] = values[38]
                        payload["selected_open_reason"] = values[39]
                        payload["selected_high_quality"] = values[40]
                        payload["selected_high_reason"] = values[41]
                        payload["selected_low_quality"] = values[42]
                        payload["selected_low_reason"] = values[43]
                        payload["selected_close_quality"] = values[44]
                        payload["selected_close_reason"] = values[45]
                        payload["selected_bar_status"] = values[52]
                        payload["selected_bar_reason"] = values[53]
                        payload["selected_price_quality"] = values[46]
                        payload["selected_price_reason"] = values[47]
                        payload["selected_preclose"] = values[54]
                        payload["selected_preclose_quality"] = values[55]
                        payload["selected_preclose_reason"] = values[56]
                        payload["close_input_unit"] = u_meta[1]
                        payload["close_to_cny"] = u_meta[2]
                        payload["amount_input_unit"] = u_meta[3]
                        payload["amount_to_cny"] = u_meta[4]
                        payload["volume_input_unit"] = u_meta[5]
                        payload["volume_to_shares"] = u_meta[6]
                        payload["turn_input_unit"] = u_meta[7]
                        payload["time_role"] = "NON_PIT_RETROSPECTIVE"
                        payload["pit_status"] = "NON_PIT"
                        rows_by_symbol[values[6]].append(payload)
                        session_key = values[10].isoformat()
                        if session_key in fetched_rows_by_session:
                            fetched_rows_by_session[session_key] += 1
                        else:
                            all_chunks_complete = False
                        total_rows += 1
                else:
                    cursor.execute(
                        select_sql,
                        (
                            cutoff,
                            cutoff,
                            price_coordinate,
                            sym_chunk,
                            list(target_sessions),
                        ),
                    )
                    names = [column.name for column in cursor.description]
                    for values in cursor.fetchall():
                        payload = _price_row_payload(
                            dict(zip(names, values, strict=True)), price_coordinate
                        )
                        rows_by_symbol[payload["source_symbol"]].append(payload)
                        session_value = payload.get("session_date")
                        session_key = (
                            session_value.isoformat()
                            if isinstance(session_value, date)
                            else str(session_value or "")
                        )
                        if session_key in fetched_rows_by_session:
                            fetched_rows_by_session[session_key] += 1
                        else:
                            all_chunks_complete = False
                        total_rows += 1
        if all_chunks_complete and total_rows > 0:
            all_bulk_rows = [
                item for sym_rows in rows_by_symbol.values() for item in sym_rows
            ]
            completeness_ledger.annotate_confirmed_suspended_nobar_rows_in_cursor(
                cursor, all_bulk_rows
            )
    if all_chunks_complete:
        for symbol_rows in rows_by_symbol.values():
            if len(symbol_rows) > 1:
                symbol_rows.sort(key=lambda item: item["session_date"])
    expected_total_rows = sum(acc[3] for acc in coverage_totals.values())
    rows_consistent = all_chunks_complete and total_rows == expected_total_rows
    coverage: list[dict[str, Any]] = []
    for session in target_sessions:
        (
            expected,
            completed,
            unregistered,
            row_count,
            symbol_count,
            quality_count,
            observed_count,
        ) = coverage_totals[session]
        fetched_session_rows = fetched_rows_by_session[session.isoformat()]
        session_rows_consistent = (not all_chunks_complete) or (
            fetched_session_rows == row_count
        )
        if not session_rows_consistent:
            rows_consistent = False
        expected_syms_sorted = sorted(eligible_symbols_by_session[session])
        completed_syms_sorted = sorted(completed_symbols_by_session[session])
        session_has_reconcile_blocked = bool(
            unreconciled_qfq_syms
            and (eligible_symbols_by_session[session] & unreconciled_qfq_syms)
        )
        complete_rows = (
            unregistered == 0
            and expected == completed
            and row_count == expected
            and symbol_count == row_count
            and quality_count == row_count
            and len(expected_syms_sorted) == expected
            and len(completed_syms_sorted) == completed
            and session_rows_consistent
            and not session_has_reconcile_blocked
        )
        coverage.append(
            {
                "session_date": session.isoformat(),
                "source_capture_id": None,
                "price_coordinate": price_coordinate,
                "expected_symbol_count": expected,
                "completed_request_count": completed,
                "unregistered_symbol_count": unregistered,
                "row_count": row_count,
                "symbol_count": symbol_count,
                "quality_row_count": quality_count,
                "observed_value_row_count": observed_count,
                "expected_symbols": expected_syms_sorted,
                "completed_symbols": completed_syms_sorted,
                "coverage_status": "COMPLETE" if complete_rows else "INCOMPLETE",
            }
        )
    bulk_complete = (
        all_chunks_complete
        and rows_consistent
        and not unreconciled_qfq_syms
        and all(item["coverage_status"] == "COMPLETE" for item in coverage)
    )
    return {
        "status": "AVAILABLE" if bulk_complete else "INCOMPLETE",
        "source_capture_id": None,
        "price_coordinate": price_coordinate,
        "target_sessions": [item.isoformat() for item in target_sessions],
        "cutoff": cutoff.isoformat(),
        "rows_by_symbol": rows_by_symbol if bulk_complete else {},
        "total_rows": total_rows if bulk_complete else 0,
        "coverage": coverage,
        "unreconciled_qfq_symbols": sorted(unreconciled_qfq_syms),
        "qfq_reconcile_blocked": bool(unreconciled_qfq_syms),
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def read_baostock_price_page(
    config: Mapping[str, Any],
    *,
    target_session: date,
    cutoff: date,
    source_capture_id: int | None,
    price_coordinate: str,
    offset: int,
    limit: int,
    market: str,
    board: str,
    allow_full_pool_page: bool = False,
) -> dict[str, Any]:
    """按真实BaoStock捕获和所选坐标读取一页价格候选。"""
    maximum_page_size = 5000 if allow_full_pool_page is True else 100
    if (
        type(target_session) is not date
        or type(cutoff) is not date
        or target_session > cutoff
        or type(offset) is not int
        or offset < 0
        or type(limit) is not int
        or not 1 <= limit <= maximum_page_size
        or type(allow_full_pool_page) is not bool
        or allow_full_pool_page
        and (market != "ALL" or board != "ALL")
        or market not in {"ALL", "SH", "SZ", "BJ"}
        or board not in {"ALL", "MAIN_BOARD", "GEM", "STAR_BOARD", "BEIJING_BOARD"}
        or price_coordinate not in (RAW_COORDINATE, QFQ_COORDINATE)
    ):
        raise BaoStockPriceFactsError(
            "PRICE_PAGE_SCOPE_INVALID",
            "价格候选分页参数无效；普通页最多100行，全池页须绑定捕获并读取全部市场与板别",
        )
    catalog = read_baostock_price_catalog(
        config,
        cutoff=cutoff,
        source_capture_id=source_capture_id,
        target_session=target_session,
    )
    versions = [
        item
        for item in catalog["price_coordinate_versions"]
        if item["session_date"] == target_session.isoformat()
        and item["price_coordinate"] == price_coordinate
        and (
            source_capture_id is None or item["source_capture_id"] == source_capture_id
        )
    ]
    if not versions:
        return {
            "status": "EMPTY",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "price_coordinate": price_coordinate,
            "version_status": "EMPTY",
            "version_row_count": 0,
            "version_expected_row_count": 0,
            "offset": offset,
            "limit": limit,
            "page_count": 0,
            "total_count": 0,
            "next_offset": None,
            "bar_status_counts": {},
            "partition_closed": False,
            "rows": [],
        }
    capture_ids = {item["source_capture_id"] for item in versions}
    capture_id = next(iter(capture_ids)) if len(capture_ids) == 1 else None
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        _require_price_field_quality_migration(cursor)
        _require_coordinate_capture_migration(cursor)
        cursor.execute("SET LOCAL work_mem = '32MB'")
        where_market = "(%s='ALL' OR d.market=%s)"
        where_board = "(%s='ALL' OR d.board=%s)"
        status_column = (
            "bar_status" if price_coordinate == RAW_COORDINATE else "qfq_bar_status"
        )
        capture_column = _coordinate_capture_column(price_coordinate)
        capture_alias = _coordinate_capture_alias(price_coordinate)
        unreconciled_qfq_syms: list[str] = []
        if price_coordinate == QFQ_COORDINATE:
            from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

            if factor_pg.adjust_factor_tables_available(cursor):
                # S12/S13-4：待对账门禁与当前请求的 (target_session, capture, market, board) 分区精确相交，
                # 并复用 _find_reconcile_unsafe_symbols_in_cursor 实证五价与历史同基一致性，
                # 严禁历史无关分区误阻断，亦严禁仅凭 target_session < latest_divid_operate_date 误放行跨基中间日或 RAW 修订行。
                cursor.execute(
                    f"""
                    SELECT DISTINCT c.source_symbol
                    FROM stock.source_baostock_adjust_factor_coverage c
                    JOIN stock.source_raw_daily d
                      ON d.source_symbol = c.source_symbol
                    WHERE c.history_reconcile_status = 'RECONCILE_REQUIRED'
                      AND d.{capture_column} IS NOT NULL
                      AND d.session_date = %s
                      AND (%s::bigint IS NULL OR d.{capture_column} = %s)
                      AND {where_market}
                      AND {where_board}
                    """,
                    (
                        target_session,
                        source_capture_id,
                        source_capture_id,
                        market,
                        market,
                        board,
                        board,
                    ),
                )
                cand_page_syms = [
                    str(row[0]).upper() for row in cursor.fetchall() if row[0]
                ]
                if cand_page_syms:
                    unsafe_page_syms = _find_reconcile_unsafe_symbols_in_cursor(
                        cursor,
                        pending_symbols=cand_page_syms,
                        window_bounds_by_symbol={
                            sym: (target_session, target_session)
                            for sym in cand_page_syms
                        },
                        source_capture_id=source_capture_id,
                    )
                    unreconciled_qfq_syms = sorted(unsafe_page_syms)
        exclude_reconcile_sql = (
            " AND NOT (d.source_symbol = ANY(%s::text[]))"
            if unreconciled_qfq_syms
            else ""
        )
        count_params: list[Any] = [
            target_session,
            source_capture_id,
            source_capture_id,
            market,
            market,
            board,
            board,
        ]
        if unreconciled_qfq_syms:
            count_params.append(unreconciled_qfq_syms)
        cursor.execute(
            f"""SELECT d.{status_column},count(*)::bigint
               FROM stock.source_raw_daily d
               WHERE d.{capture_column} IS NOT NULL AND d.session_date=%s
                 AND (%s::bigint IS NULL OR d.{capture_column}=%s)
                 AND (%s='ALL' OR d.market=%s)
                 AND (%s='ALL' OR d.board=%s){exclude_reconcile_sql}
                GROUP BY d.{status_column} ORDER BY d.{status_column}""",
            tuple(count_params),
        )
        status_counts = {status: int(count) for status, count in cursor.fetchall()}
        total = sum(status_counts.values())
        page_params: list[Any] = [
            cutoff,
            target_session,
            source_capture_id,
            source_capture_id,
            market,
            market,
            board,
            board,
            cutoff,
            price_coordinate,
        ]
        if unreconciled_qfq_syms:
            page_params.append(unreconciled_qfq_syms)
        page_params.extend([limit, offset])
        cursor.execute(
            _PRICE_READ_SELECT
            + f" AND d.session_date=%s AND d.{capture_column} IS NOT NULL"
            + f" AND (%s::bigint IS NULL OR d.{capture_column}=%s)"
            + f" AND {where_market} AND {where_board}"
            + f" AND {capture_alias}.range_end_session<=%s"
            + f" AND {capture_alias}.provider='BAOSTOCK'"
            + f" AND {capture_alias}.price_coordinates @> ARRAY[%s]::text[]"
            + exclude_reconcile_sql
            + " ORDER BY d.source_symbol LIMIT %s OFFSET %s",
            tuple(page_params),
        )
        names = [column.name for column in cursor.description]
        rows = [dict(zip(names, values, strict=True)) for values in cursor.fetchall()]
        if rows:
            completeness_ledger.annotate_confirmed_suspended_nobar_rows_in_cursor(
                cursor, rows
            )
    selected_rows = [_price_row_payload(row, price_coordinate) for row in rows]
    qfq_reconcile_blocked = bool(unreconciled_qfq_syms)
    return {
        "status": "AVAILABLE" if selected_rows else "EMPTY_PAGE",
        "target_session": target_session.isoformat(),
        "source_capture_id": capture_id,
        "price_coordinate": price_coordinate,
        "offset": offset,
        "limit": limit,
        "page_count": len(selected_rows),
        "total_count": total,
        "next_offset": offset + len(selected_rows)
        if offset + len(selected_rows) < total
        else None,
        "bar_status_counts": status_counts,
        "partition_closed": (
            bool(versions)
            and len(capture_ids) == 1
            and all(item["coverage_status"] == "COMPLETE" for item in versions)
            and not qfq_reconcile_blocked
        ),
        "version_status": "CLOSED"
        if (
            all(item["coverage_status"] == "COMPLETE" for item in versions)
            and not qfq_reconcile_blocked
        )
        else "INCOMPLETE",
        "qfq_reconcile_blocked": qfq_reconcile_blocked,
        "qfq_reconcile_blocked_count": len(unreconciled_qfq_syms),
        "version_row_count": sum(int(item["row_count"]) for item in versions),
        "version_expected_row_count": sum(
            int(item["expected_row_count"]) for item in versions
        ),
        "market_filter": market,
        "board_filter": board,
        "rows": selected_rows,
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def resolve_baostock_stock_code(
    config: Mapping[str, Any],
    *,
    stock_code: str,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int | None = None,
) -> dict[str, Any]:
    """按六位代码、带市场前缀代码或中文名称解析合法证券来源代码及独立坐标状态。"""
    if (
        not isinstance(stock_code, str)
        or not stock_code.strip()
        or len(stock_code.strip()) > 40
        or type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or (
            source_capture_id is not None
            and (type(source_capture_id) is not int or source_capture_id <= 0)
        )
    ):
        raise BaoStockPriceFactsError("STOCK_CODE_INVALID", "股票代码/名称或查询键无效")
    raw_query = stock_code.strip()
    upper_query = raw_query.upper()
    import re

    is_full_symbol = bool(re.fullmatch(r"(SH|SZ|BJ)\.\d{6}", upper_query))
    is_six_digit = raw_query.isdigit() and len(raw_query) == 6
    from stock_a.sources.baostock.identity import eligible_research_board

    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _scope,
    ):
        # 1. 先按目标日有效价格事实表匹配（代码或精确前缀）
        matches: list[tuple[str, int | None, int | None, int | None]] = []
        if is_full_symbol or is_six_digit:
            code_cond = (
                "upper(d.source_symbol)=%s"
                if is_full_symbol
                else "right(d.source_symbol,6)=%s"
            )
            code_param = upper_query if is_full_symbol else raw_query
            cursor.execute(
                f"""SELECT DISTINCT d.source_symbol,d.source_capture_id,
                                  d.raw_source_capture_id,d.qfq_source_capture_id
                   FROM stock.source_raw_daily d
                   JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
                   LEFT JOIN stock.source_captures raw_capture
                     ON raw_capture.capture_id=d.raw_source_capture_id
                   LEFT JOIN stock.source_captures qfq_capture
                     ON qfq_capture.capture_id=d.qfq_source_capture_id
                   WHERE d.session_date=%s AND d.session_date<=%s
                     AND c.provider='BAOSTOCK'
                     AND (d.raw_source_capture_id IS NULL OR (
                         raw_capture.range_end_session<=%s
                         AND raw_capture.price_coordinates @> ARRAY['RAW_UNADJUSTED']::text[]))
                     AND (d.qfq_source_capture_id IS NULL OR (
                         qfq_capture.range_end_session<=%s
                         AND qfq_capture.price_coordinates @> ARRAY['FORWARD_ADJUSTED']::text[]))
                     AND (d.raw_source_capture_id IS NOT NULL OR d.qfq_source_capture_id IS NOT NULL)
                     AND {code_cond}
                     AND (%s::bigint IS NULL OR d.source_capture_id=%s
                          OR d.raw_source_capture_id=%s OR d.qfq_source_capture_id=%s)
                   ORDER BY d.source_symbol,d.source_capture_id LIMIT 10""",
                (
                    target_session,
                    research_cutoff,
                    research_cutoff,
                    research_cutoff,
                    code_param,
                    source_capture_id,
                    source_capture_id,
                    source_capture_id,
                    source_capture_id,
                ),
            )
            matches = list(cursor.fetchall())

        resolution_scope = "SINGLE_EFFECTIVE_BAOSTOCK_FACT"
        target_bar_present = bool(matches)
        matched_display_names: dict[str, str | None] = {}

        # 2. 若按中文名称查询，或目标日缺Bar时，查已存显示名称表与历史BaoStock名录/行情
        if not matches:
            resolution_scope = "HISTORICAL_ROSTER_OR_DISPLAY_NAME"
            candidate_symbols: list[str] = []
            if is_full_symbol or is_six_digit:
                code_cond_h = (
                    "upper(d.source_symbol)=%s"
                    if is_full_symbol
                    else "right(d.source_symbol,6)=%s"
                )
                code_param_h = upper_query if is_full_symbol else raw_query
                cursor.execute(
                    f"""SELECT DISTINCT d.source_symbol
                       FROM stock.source_raw_daily d
                       JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
                       WHERE d.session_date<=%s AND c.provider='BAOSTOCK'
                         AND {code_cond_h}
                       ORDER BY d.source_symbol LIMIT 10""",
                    (research_cutoff, code_param_h),
                )
                candidate_symbols = [str(r[0]) for r in cursor.fetchall()]
                if not candidate_symbols:
                    code_cond_n = (
                        "upper(source_symbol)=%s"
                        if is_full_symbol
                        else "right(source_symbol,6)=%s"
                    )
                    cursor.execute(
                        f"""SELECT source_symbol, display_name
                           FROM stock.source_symbol_display_names
                           WHERE {code_cond_n}
                           ORDER BY source_symbol LIMIT 10""",
                        (code_param_h,),
                    )
                    for sym, dname in cursor.fetchall():
                        candidate_symbols.append(str(sym))
                        matched_display_names[str(sym)] = dname
            else:
                # 名称查询：优先精确匹配显示名，再匹配包含子串（不任选歧义项）
                cursor.execute(
                    """SELECT source_symbol, display_name
                       FROM stock.source_symbol_display_names
                       WHERE display_name=%s
                       ORDER BY source_symbol LIMIT 10""",
                    (raw_query,),
                )
                exact_rows = cursor.fetchall()
                if exact_rows:
                    for sym, dname in exact_rows:
                        candidate_symbols.append(str(sym))
                        matched_display_names[str(sym)] = dname
                else:
                    cursor.execute(
                        """SELECT source_symbol, display_name
                           FROM stock.source_symbol_display_names
                           WHERE display_name ILIKE %s
                           ORDER BY source_symbol LIMIT 10""",
                        (f"%{raw_query}%",),
                    )
                    for sym, dname in cursor.fetchall():
                        candidate_symbols.append(str(sym))
                        matched_display_names[str(sym)] = dname

            candidate_symbols = sorted(set(candidate_symbols))
            if not candidate_symbols:
                raise BaoStockPriceFactsError(
                    "STOCK_CODE_NOT_FOUND",
                    f"未在已存BaoStock价格事实或证券名录中找到“{raw_query}”",
                )
            if len(candidate_symbols) > 1:
                candidates_desc = "、".join(
                    f"{sym}({matched_display_names[sym]})"
                    if matched_display_names.get(sym)
                    else sym
                    for sym in candidate_symbols[:8]
                )
                raise BaoStockPriceFactsError(
                    "STOCK_CODE_AMBIGUOUS",
                    f"输入“{raw_query}”匹配多个候选证券，请明确指定：{candidates_desc}",
                )
            sym = candidate_symbols[0]
            # 查目标日是否有价格记录
            cursor.execute(
                """SELECT DISTINCT d.source_symbol,d.source_capture_id,
                                  d.raw_source_capture_id,d.qfq_source_capture_id
                   FROM stock.source_raw_daily d
                   JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
                   WHERE d.session_date=%s AND d.session_date<=%s
                     AND c.provider='BAOSTOCK' AND d.source_symbol=%s
                   ORDER BY d.source_capture_id LIMIT 3""",
                (target_session, research_cutoff, sym),
            )
            day_rows = list(cursor.fetchall())
            if day_rows:
                matches = day_rows
                target_bar_present = True
                resolution_scope = "SINGLE_EFFECTIVE_BAOSTOCK_FACT"
            else:
                matches = [(sym, None, None, None)]
                target_bar_present = False

        symbols = sorted({row[0] for row in matches})
        if len(symbols) != 1 or len(matches) != 1:
            raise BaoStockPriceFactsError(
                "STOCK_CODE_AMBIGUOUS",
                f"输入“{raw_query}”对应多个真实来源证券键：{'、'.join(symbols[:8])}",
            )
        symbol, row_capture_id, raw_capture_id, qfq_capture_id = matches[0]
        display_name = matched_display_names.get(symbol)
        if display_name is None:
            cursor.execute(
                "SELECT display_name FROM stock.source_symbol_display_names WHERE source_symbol=%s",
                (symbol,),
            )
            dn_row = cursor.fetchone()
            display_name = dn_row[0] if dn_row else None

    formal_board = eligible_research_board(symbol)
    return {
        "stock_code": symbol.split(".")[-1] if "." in symbol else raw_query,
        "query": raw_query,
        "source_symbol": symbol,
        "display_name": display_name,
        "target_bar_present": target_bar_present,
        "formal_research_eligible": formal_board is not None,
        "formal_research_board": formal_board,
        "source_capture_id": row_capture_id,
        "source_capture_ids_by_coordinate": {
            RAW_COORDINATE: raw_capture_id,
            QFQ_COORDINATE: qfq_capture_id,
        },
        "target_session": target_session.isoformat(),
        "resolution_scope": resolution_scope,
        "price_coordinates": [RAW_COORDINATE, QFQ_COORDINATE],
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def read_baostock_price_detail(
    config: Mapping[str, Any],
    *,
    source_symbol: str,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int | None = None,
) -> dict[str, Any]:
    """按单一证券日事实读取RAW/QFQ及各自来源，不要求两坐标同捕获。"""
    _source_code_value, normalized_symbol = _normalized_code(source_symbol)
    if type(target_session) is not date or type(research_cutoff) is not date:
        raise BaoStockPriceFactsError(
            "PRICE_READ_SCOPE_INVALID", "详情读取必须绑定目标日和截止日"
        )
    if target_session > research_cutoff:
        raise BaoStockPriceFactsError(
            "PRICE_READ_CUTOFF_EXCEEDED", "详情目标日超过研究截止日"
        )
    if source_capture_id is not None and (
        type(source_capture_id) is not int or source_capture_id <= 0
    ):
        raise BaoStockPriceFactsError("CAPTURE_ID_INVALID", "来源捕获数字键无效")
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        _require_price_field_quality_migration(cursor)
        _require_coordinate_capture_migration(cursor)
        cursor.execute("SET LOCAL work_mem = '32MB'")
        cursor.execute(
            _PRICE_READ_SELECT
            + " AND d.source_symbol=%s AND d.session_date=%s"
            + " AND (d.raw_source_capture_id IS NOT NULL OR d.qfq_source_capture_id IS NOT NULL)"
            + " AND (d.raw_source_capture_id IS NULL OR (raw_capture.provider='BAOSTOCK'"
            + " AND raw_capture.range_end_session<=%s"
            + " AND raw_capture.price_coordinates @> ARRAY['RAW_UNADJUSTED']::text[]))"
            + " AND (d.qfq_source_capture_id IS NULL OR (qfq_capture.provider='BAOSTOCK'"
            + " AND qfq_capture.range_end_session<=%s"
            + " AND qfq_capture.price_coordinates @> ARRAY['FORWARD_ADJUSTED']::text[]))"
            + " AND (%s::bigint IS NULL OR d.source_capture_id=%s"
            + " OR d.raw_source_capture_id=%s OR d.qfq_source_capture_id=%s)"
            + " ORDER BY d.source_symbol LIMIT 2",
            (
                research_cutoff,
                normalized_symbol,
                target_session,
                research_cutoff,
                research_cutoff,
                source_capture_id,
                source_capture_id,
                source_capture_id,
                source_capture_id,
            ),
        )
        names = [column.name for column in cursor.description]
        rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        if rows:
            completeness_ledger.annotate_confirmed_suspended_nobar_rows_in_cursor(
                cursor, rows
            )
        qfq_reconcile_blocked = False
        if len(rows) == 1 and rows[0].get("qfq_source_capture_id") is not None:
            blocked_syms = _find_reconcile_blocked_qfq_symbols_in_cursor(
                cursor,
                source_symbols=(normalized_symbol,),
                sessions=(target_session,),
                rows=rows,
                cutoff=research_cutoff,
                source_capture_id=source_capture_id,
            )
            qfq_reconcile_blocked = normalized_symbol in blocked_syms
    if not rows:
        return {
            "status": "NOT_COMPUTED",
            "source_symbol": normalized_symbol,
            "target_session": target_session.isoformat(),
            "research_cutoff": research_cutoff.isoformat(),
            "source_capture_id": source_capture_id,
            "row": None,
            "database_write_attempted": False,
            "source_io_attempted": False,
        }
    if len(rows) != 1:
        return {
            "status": "AMBIGUOUS_SOURCE_SYMBOL",
            "source_symbol": normalized_symbol,
            "target_session": target_session.isoformat(),
            "research_cutoff": research_cutoff.isoformat(),
            "candidate_source_symbols": [item["source_symbol"] for item in rows],
            "row": None,
            "database_write_attempted": False,
            "source_io_attempted": False,
        }
    row = _price_row_payload(rows[0], RAW_COORDINATE)
    if qfq_reconcile_blocked:
        for q_col in (
            "qfq_open",
            "qfq_high",
            "qfq_low",
            "qfq_close",
            "qfq_preclose",
            "qfq_source_capture_id",
        ):
            if q_col in row:
                row[q_col] = None
        for q_qual in (
            "qfq_open_quality",
            "qfq_high_quality",
            "qfq_low_quality",
            "qfq_close_quality",
            "qfq_preclose_quality",
            "qfq_price_quality",
        ):
            if q_qual in row:
                row[q_qual] = "UNKNOWN"
        row["qfq_bar_status"] = "QFQ_RECONCILE_REQUIRED"
        row["qfq_bar_reason"] = "QFQ_FACTOR_RECONCILE_REQUIRED"
        row["qfq_price_reason"] = "QFQ_FACTOR_RECONCILE_REQUIRED"
    capture_ids_by_coordinate = {
        RAW_COORDINATE: row.get("raw_source_capture_id"),
        QFQ_COORDINATE: None
        if qfq_reconcile_blocked
        else row.get("qfq_source_capture_id"),
    }
    return {
        "status": "AVAILABLE",
        "source_symbol": normalized_symbol,
        "target_session": target_session.isoformat(),
        "research_cutoff": research_cutoff.isoformat(),
        "source_capture_id": row.get("source_capture_id"),
        "source_capture_ids_by_coordinate": capture_ids_by_coordinate,
        "qfq_reconcile_blocked": qfq_reconcile_blocked,
        "qfq_reconcile_reason": (
            "QFQ_FACTOR_RECONCILE_REQUIRED" if qfq_reconcile_blocked else None
        ),
        "row": row,
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def _basic_name_content_matches(
    existing_row: Sequence[Any], expected_item: Mapping[str, Any]
) -> bool:
    return len(existing_row) > 2 and existing_row[2] == expected_item.get(
        "display_name"
    )


def sync_display_names_from_stored_basic(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
) -> dict[str, Any]:
    """仅从已存合法 stock.source_baostock_stock_basic 复用真实名称与捕获时钟同步显示名，不发起外部采集。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise BaoStockPriceFactsError("CAPTURE_ID_INVALID", "名称同步捕获数字键无效")
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT source_symbol, code_name, captured_at
               FROM stock.source_baostock_stock_basic
               WHERE source_capture_id=%s
                 AND security_type='STOCK'
                 AND board IN ('MAIN_BOARD','GEM','STAR_BOARD','BEIJING_BOARD')
                 AND code_name IS NOT NULL
                 AND btrim(code_name)<>''
               ORDER BY source_symbol""",
            (source_capture_id,),
        )
        rows = cursor.fetchall()
    if not rows:
        return {
            "status": "NO_STORED_BASIC_NAMES",
            "source_capture_id": source_capture_id,
            "stored_name_count": 0,
            "inserted_rows": 0,
            "database_write_attempted": False,
            "source_io_attempted": False,
        }
    names_payload = [
        {"code": str(sym).lower(), "code_name": str(name).strip()}
        for sym, name, _ in rows
    ]
    from datetime import timezone as _tz

    captured_times = [ts for _, _, ts in rows if isinstance(ts, datetime)]
    captured_at = max(captured_times) if captured_times else datetime.now(_tz.utc)
    return persist_baostock_basic_names(
        config,
        source_capture_id=source_capture_id,
        names=names_payload,
        captured_at=captured_at,
        allow_replace_same_capture=True,
    )


def persist_baostock_basic_names(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
    names: Sequence[Mapping[str, Any]],
    captured_at: datetime,
    allow_replace_same_capture: bool = False,
    preserve_covering_snapshot: bool = False,
) -> dict[str, Any]:
    """以同次BaoStock基本资料捕获替换当前code_name单一原子显示快照。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise BaoStockPriceFactsError("CAPTURE_ID_INVALID", "名称捕获数字键无效")
    captured = _aware(captured_at, "基本资料捕获时间")
    if isinstance(names, (str, bytes)) or not isinstance(names, Sequence) or not names:
        raise BaoStockPriceFactsError(
            "BASIC_NAMES_INVALID", "query_stock_basic名称必须为非空行列表"
        )
    from stock_a.storage.postgres.baostock_universe import (
        refresh_baostock_basic_names_completeness_in_cursor,
    )

    normalized_rows: dict[str, dict[str, Any]] = {}
    for row in names:
        if not isinstance(row, Mapping):
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_INVALID", "基本资料名称行必须为字段映射"
            )
        code = row.get("code", row.get("source_code"))
        symbol_value = normalize_baostock_symbol(code)
        code_name = row.get("code_name")
        if symbol_value is None or not isinstance(code_name, str):
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_INVALID", "基本资料缺少有效code或code_name"
            )
        display_name = code_name.strip()
        if not display_name or len(display_name) > 128:
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_INVALID", "code_name为空或超出保存长度"
            )
        if symbol_value in normalized_rows:
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_DUPLICATE", f"基本资料代码重复：{symbol_value}"
            )
        market, _board = _board_for_symbol(symbol_value)
        normalized_rows[symbol_value] = {
            "source_symbol": symbol_value,
            "market": market,
            "display_name": display_name,
            "source_file": _NAME_SOURCE_FILE,
            "parser_contract": _NAME_PARSER_CONTRACT,
            "source_authority": "BAOSTOCK_PUBLIC_API",
            "source_time_quality": "CAPTURED_NON_PIT",
            "source_clock_role": "BAOSTOCK_QUERY_STOCK_BASIC_CAPTURED_NON_PIT",
            "source_available_at": None,
            "captured_at": captured,
            "identity_status": "SOURCE_CODE_NAME_NOT_STABLE_ENTITY",
            "pit_status": "NON_PIT",
            "source_capture_id": source_capture_id,
        }

    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _connection,
        cursor,
        _scope,
    ):
        cursor.execute(
            """SELECT provider,capture_uuid FROM stock.source_captures
               WHERE capture_id=%s FOR SHARE""",
            (source_capture_id,),
        )
        capture = cursor.fetchone()
        if (
            capture is None
            or capture[0] != "BAOSTOCK"
            or not isinstance(capture[1], UUID)
        ):
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_CAPTURE_INVALID", "code_name必须绑定真实BaoStock来源捕获"
            )
        cursor.execute(
            """SELECT source_symbol,market,display_name,source_file,parser_contract,
                      source_authority,source_time_quality,source_clock_role,
                      source_available_at,captured_at,identity_status,pit_status,
                      source_capture_id
               FROM stock.source_symbol_display_names
               WHERE source_capture_id=%s ORDER BY source_symbol""",
            (source_capture_id,),
        )
        existing_rows = cursor.fetchall()
        expected_items = sorted(
            normalized_rows.values(), key=lambda item: item["source_symbol"]
        )
        if existing_rows:
            existing_by_symbol = {str(row[0]): row for row in existing_rows}
            expected_by_symbol = {
                item["source_symbol"]: item for item in expected_items
            }
            same_scope = (
                len(existing_by_symbol) == len(expected_by_symbol)
                and set(existing_by_symbol) == set(expected_by_symbol)
                and all(
                    _basic_name_content_matches(
                        existing_by_symbol[symbol], expected_by_symbol[symbol]
                    )
                    and existing_by_symbol[symbol][1]
                    == expected_by_symbol[symbol]["market"]
                    and existing_by_symbol[symbol][3]
                    == expected_by_symbol[symbol]["source_file"]
                    and existing_by_symbol[symbol][4]
                    == expected_by_symbol[symbol]["parser_contract"]
                    and existing_by_symbol[symbol][5]
                    == expected_by_symbol[symbol]["source_authority"]
                    and existing_by_symbol[symbol][6]
                    == expected_by_symbol[symbol]["source_time_quality"]
                    and existing_by_symbol[symbol][7]
                    == expected_by_symbol[symbol]["source_clock_role"]
                    and existing_by_symbol[symbol][8]
                    == expected_by_symbol[symbol]["source_available_at"]
                    and existing_by_symbol[symbol][10]
                    == expected_by_symbol[symbol]["identity_status"]
                    and existing_by_symbol[symbol][11]
                    == expected_by_symbol[symbol]["pit_status"]
                    and existing_by_symbol[symbol][12]
                    == expected_by_symbol[symbol]["source_capture_id"]
                    for symbol in expected_by_symbol
                )
            )
            if same_scope:
                refresh_baostock_basic_names_completeness_in_cursor(cursor)
                return {
                    "status": "ALREADY_COMPLETE",
                    "source_capture_id": source_capture_id,
                    "stored_name_count": len(existing_rows),
                    "inserted_rows": 0,
                    "content_reused": True,
                    "name_revision_status": "FIRST_CAPTURE_PRESERVED",
                    "database_write_attempted": True,
                    "source_io_attempted": False,
                }
            if not allow_replace_same_capture:
                raise BaoStockPriceFactsError(
                    "BASIC_NAMES_CAPTURE_CONFLICT",
                    "同一BaoStock基本资料捕获已保存不同code_name内容",
                )

        def _incremental_upsert_in_cursor(
            *, revision_status_updated: str, revision_status_preserved: str
        ) -> dict[str, Any]:
            cursor.execute(
                """SELECT count(*),
                          count(DISTINCT source_capture_id),
                          min(source_capture_id)
                   FROM stock.source_symbol_display_names"""
            )
            cur_total, cur_distinct_cap_id, cur_min_cap_id = cursor.fetchone()
            cur_total_int = int(cur_total or 0)
            expected_syms = [item["source_symbol"] for item in expected_items]
            cursor.execute(
                """SELECT source_symbol, display_name, captured_at,
                          source_authority, source_capture_id
                   FROM stock.source_symbol_display_names
                   WHERE source_symbol = ANY(%s::text[])""",
                (expected_syms,),
            )
            cur_subset = {
                str(r[0]): (str(r[1]), r[2], str(r[3]), r[4]) for r in cursor.fetchall()
            }
            upsert_items: list[dict[str, Any]] = []
            new_symbols: set[str] = set()
            skipped_older: dict[str, tuple[str, Any]] = {}
            for item in expected_items:
                sym = item["source_symbol"]
                existing = cur_subset.get(sym)
                if existing is None:
                    upsert_items.append(item)
                    new_symbols.add(sym)
                    continue
                ex_name, ex_captured_at, ex_auth, _ex_cap_id = existing
                if ex_auth != "BAOSTOCK_PUBLIC_API":
                    upsert_items.append(item)
                    continue
                if isinstance(ex_captured_at, datetime) and ex_captured_at > captured:
                    # 保护最新有效名称：禁止旧缓存或较早捕获倒退覆盖当前名称。
                    skipped_older[sym] = (ex_name, ex_captured_at)
                    continue
                if ex_name != item["display_name"]:
                    upsert_items.append(item)
            if not upsert_items:
                refresh_baostock_basic_names_completeness_in_cursor(cursor)
                return {
                    "status": "ALREADY_COMPLETE",
                    "source_capture_id": (
                        int(cur_min_cap_id)
                        if int(cur_distinct_cap_id or 0) == 1
                        and cur_min_cap_id is not None
                        else source_capture_id
                    ),
                    "requested_source_capture_id": source_capture_id,
                    "stored_name_count": cur_total_int,
                    "inserted_rows": 0,
                    "skipped_older_rows": len(skipped_older),
                    "content_reused": True,
                    "name_revision_status": revision_status_preserved,
                    "database_write_attempted": True,
                    "source_io_attempted": False,
                }
            upsert_sql = """INSERT INTO stock.source_symbol_display_names
                (source_symbol,market,display_name,source_file,parser_contract,
                 source_authority,source_time_quality,source_clock_role,source_available_at,
                 captured_at,identity_status,pit_status,source_capture_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (source_symbol) DO UPDATE SET
                 market=EXCLUDED.market,
                 display_name=EXCLUDED.display_name,
                 source_file=EXCLUDED.source_file,
                 parser_contract=EXCLUDED.parser_contract,
                 source_authority=EXCLUDED.source_authority,
                 source_time_quality=EXCLUDED.source_time_quality,
                 source_clock_role=EXCLUDED.source_clock_role,
                 source_available_at=EXCLUDED.source_available_at,
                 captured_at=EXCLUDED.captured_at,
                 identity_status=EXCLUDED.identity_status,
                 pit_status=EXCLUDED.pit_status,
                 source_capture_id=EXCLUDED.source_capture_id
                WHERE stock.source_symbol_display_names.source_authority
                        IS DISTINCT FROM 'BAOSTOCK_PUBLIC_API'
                   OR stock.source_symbol_display_names.captured_at <= EXCLUDED.captured_at"""
            upsert_values = [
                tuple(
                    item[name]
                    for name in (
                        "source_symbol",
                        "market",
                        "display_name",
                        "source_file",
                        "parser_contract",
                        "source_authority",
                        "source_time_quality",
                        "source_clock_role",
                        "source_available_at",
                        "captured_at",
                        "identity_status",
                        "pit_status",
                        "source_capture_id",
                    )
                )
                for item in upsert_items
            ]
            cursor.executemany(upsert_sql, upsert_values)
            cursor.execute(
                """SELECT source_symbol, display_name, captured_at, source_capture_id
                   FROM stock.source_symbol_display_names
                   WHERE source_symbol = ANY(%s::text[])""",
                (expected_syms,),
            )
            verify_subset = {
                str(r[0]): (str(r[1]), r[2], r[3]) for r in cursor.fetchall()
            }
            cursor.execute("SELECT count(*) FROM stock.source_symbol_display_names")
            after_total = int(cursor.fetchone()[0] or 0)
            upsert_ok = all(
                verify_subset.get(item["source_symbol"])
                == (item["display_name"], captured, source_capture_id)
                for item in upsert_items
            )
            older_ok = all(
                verify_subset.get(sym) is not None
                and verify_subset[sym][0] == ex_name
                and verify_subset[sym][1] == ex_cap
                for sym, (ex_name, ex_cap) in skipped_older.items()
            )
            if (
                len(verify_subset) != len(expected_items)
                or not upsert_ok
                or not older_ok
                or after_total != cur_total_int + len(new_symbols)
            ):
                raise BaoStockPriceFactsError(
                    "BASIC_NAMES_READBACK_MISMATCH",
                    "BaoStock code_name增量更新后读回不一致或存在意外行缺失",
                )
            refresh_baostock_basic_names_completeness_in_cursor(cursor)
            return {
                "status": "COMPLETED",
                "source_capture_id": source_capture_id,
                "stored_name_count": after_total,
                "inserted_rows": len(upsert_values),
                "new_symbol_rows": len(new_symbols),
                "skipped_older_rows": len(skipped_older),
                "content_reused": False,
                "name_revision_status": revision_status_updated,
                "database_write_attempted": True,
                "source_io_attempted": False,
            }

        if preserve_covering_snapshot:
            # 局部子集增量更新模式（如价格来源窗口内股票名称）：永不执行全表 DELETE，
            # 既不因新集合行数大于旧集合误删无关历史退市股，也禁止旧捕获倒退覆盖最新有效名称。
            return _incremental_upsert_in_cursor(
                revision_status_updated="COVERING_SNAPSHOT_INCREMENTALLY_UPDATED",
                revision_status_preserved="COVERING_SNAPSHOT_PRESERVED",
            )

        cursor.execute(
            """SELECT max(captured_at)
               FROM stock.source_symbol_display_names
               WHERE source_authority = 'BAOSTOCK_PUBLIC_API'"""
        )
        max_existing_captured = cursor.fetchone()[0]
        if (
            isinstance(max_existing_captured, datetime)
            and max_existing_captured > captured
        ):
            # 即便以完整模式调用，若本次捕获时间早于表内最新有效名称，严禁全表 DELETE 倒退当前名称。
            return _incremental_upsert_in_cursor(
                revision_status_updated="OLDER_CAPTURE_INCREMENTALLY_MERGED",
                revision_status_preserved="OLDER_CAPTURE_PROTECTED",
            )
        cursor.execute("DELETE FROM stock.source_symbol_display_names")
        insert_sql = """INSERT INTO stock.source_symbol_display_names
            (source_symbol,market,display_name,source_file,parser_contract,
             source_authority,source_time_quality,source_clock_role,source_available_at,
             captured_at,identity_status,pit_status,source_capture_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"""
        insert_values = [
            tuple(
                item[name]
                for name in (
                    "source_symbol",
                    "market",
                    "display_name",
                    "source_file",
                    "parser_contract",
                    "source_authority",
                    "source_time_quality",
                    "source_clock_role",
                    "source_available_at",
                    "captured_at",
                    "identity_status",
                    "pit_status",
                    "source_capture_id",
                )
            )
            for item in expected_items
        ]
        cursor.executemany(insert_sql, insert_values)
        cursor.execute(
            """SELECT source_symbol,market,display_name,source_file,parser_contract,
                      source_authority,source_time_quality,source_clock_role,
                      source_available_at,captured_at,identity_status,pit_status,
                      source_capture_id
               FROM stock.source_symbol_display_names
               WHERE source_capture_id=%s ORDER BY source_symbol""",
            (source_capture_id,),
        )
        readback = cursor.fetchall()
        if len(readback) != len(expected_items) or any(
            readback[index]
            != tuple(
                item[name]
                for name in (
                    "source_symbol",
                    "market",
                    "display_name",
                    "source_file",
                    "parser_contract",
                    "source_authority",
                    "source_time_quality",
                    "source_clock_role",
                    "source_available_at",
                    "captured_at",
                    "identity_status",
                    "pit_status",
                    "source_capture_id",
                )
            )
            for index, item in enumerate(expected_items)
        ):
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_READBACK_MISMATCH", "BaoStock code_name快照未完整读回"
            )
        refresh_baostock_basic_names_completeness_in_cursor(cursor)
    return {
        "status": "COMPLETED",
        "source_capture_id": source_capture_id,
        "stored_name_count": len(expected_items),
        "inserted_rows": len(expected_items),
        "database_write_attempted": True,
        "source_io_attempted": False,
    }


def read_baostock_basic_names_for_capture(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
    expected_symbols: Sequence[str] | None = None,
) -> dict[str, Any]:
    """读取已持久化且绑定BaoStock捕获的基本资料显示名快照（兼容增量更新多捕获并存）。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise BaoStockPriceFactsError(
            "BASIC_NAMES_CAPTURE_ID_INVALID", "基本资料读取必须绑定正捕获ID"
        )
    explicit_syms: tuple[str, ...] | None = None
    if expected_symbols is not None:
        norm_set: set[str] = set()
        for raw_sym in expected_symbols:
            norm = normalize_baostock_symbol(raw_sym)
            if norm is None:
                raise BaoStockPriceFactsError(
                    "BASIC_NAMES_INVALID", f"基本资料读取代码无效：{raw_sym}"
                )
            norm_set.add(norm)
        if not norm_set:
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_INVALID", "基本资料读取代码集合不能为空"
            )
        explicit_syms = tuple(sorted(norm_set))

    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _scope,
    ):
        cursor.execute(
            """SELECT requested_symbol_count FROM stock.source_captures
               WHERE capture_id=%s AND provider='BAOSTOCK'""",
            (source_capture_id,),
        )
        capture = cursor.fetchone()
        if capture is None or type(capture[0]) is not int or capture[0] <= 0:
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_CAPTURE_NOT_FOUND", "BaoStock名称捕获不存在或证券数无效"
            )
        target_syms = explicit_syms
        if target_syms is None:
            cursor.execute(
                """SELECT source_symbol,market,display_name,source_file,parser_contract,
                          source_authority,source_time_quality,source_clock_role,
                          source_available_at,captured_at,identity_status,pit_status,
                          source_capture_id
                   FROM stock.source_symbol_display_names
                   WHERE source_capture_id=%s ORDER BY source_symbol""",
                (source_capture_id,),
            )
            rows = cursor.fetchall()
            if len(rows) != capture[0]:
                cursor.execute(
                    """SELECT DISTINCT upper(source_code)
                       FROM stock.source_capture_requests
                       WHERE capture_id=%s
                       ORDER BY upper(source_code)""",
                    (source_capture_id,),
                )
                req_syms = tuple(
                    norm
                    for r in cursor.fetchall()
                    if (norm := normalize_baostock_symbol(r[0])) is not None
                )
                if len(req_syms) == capture[0]:
                    target_syms = req_syms
        if target_syms is not None:
            cursor.execute(
                """SELECT source_symbol,market,display_name,source_file,parser_contract,
                          source_authority,source_time_quality,source_clock_role,
                          source_available_at,captured_at,identity_status,pit_status,
                          source_capture_id
                   FROM stock.source_symbol_display_names
                   WHERE source_symbol = ANY(%s::text[])
                   ORDER BY source_symbol""",
                (list(target_syms),),
            )
            rows = cursor.fetchall()
            if len(rows) != len(target_syms):
                raise BaoStockPriceFactsError(
                    "BASIC_NAMES_CAPTURE_INCOMPLETE",
                    "已存BaoStock基本资料名称数与目标证券集合不一致",
                )
        elif len(rows) != capture[0]:
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_CAPTURE_INCOMPLETE",
                "已存BaoStock基本资料名称数与捕获证券数不一致",
            )
    expected_metadata = (
        _NAME_SOURCE_FILE,
        _NAME_PARSER_CONTRACT,
        "BAOSTOCK_PUBLIC_API",
        "CAPTURED_NON_PIT",
        "BAOSTOCK_QUERY_STOCK_BASIC_CAPTURED_NON_PIT",
        None,
        "SOURCE_CODE_NAME_NOT_STABLE_ENTITY",
        "NON_PIT",
    )
    names: list[dict[str, str]] = []
    symbols: list[str] = []
    captured_times: list[datetime] = []
    stored_capture_ids: set[int] = set()
    for row in rows:
        (
            source_symbol,
            market,
            display_name,
            source_file,
            parser_contract,
            source_authority,
            source_time_quality,
            source_clock_role,
            source_available_at,
            captured_at,
            identity_status,
            pit_status,
            stored_capture_id,
        ) = row
        parsed_symbol = normalize_baostock_symbol(source_symbol)
        board_identity = (
            _board_for_symbol(parsed_symbol) if parsed_symbol is not None else None
        )
        if (
            parsed_symbol is None
            or type(stored_capture_id) is not int
            or stored_capture_id <= 0
            or (target_syms is None and stored_capture_id != source_capture_id)
            or board_identity is None
            or market != board_identity[0]
            or not isinstance(display_name, str)
            or not display_name.strip()
            or (
                source_file,
                parser_contract,
                source_authority,
                source_time_quality,
                source_clock_role,
                source_available_at,
                identity_status,
                pit_status,
            )
            != expected_metadata
            or not isinstance(captured_at, datetime)
            or captured_at.tzinfo is None
            or captured_at.utcoffset() is None
        ):
            raise BaoStockPriceFactsError(
                "BASIC_NAMES_CAPTURE_ROW_INVALID",
                "已存BaoStock基本资料名称行身份、NON_PIT语义或捕获时钟无效",
            )
        symbols.append(parsed_symbol)
        names.append({"code": parsed_symbol.lower(), "code_name": display_name})
        captured_times.append(captured_at)
        stored_capture_ids.add(stored_capture_id)
    if len(symbols) != len(set(symbols)) or not captured_times:
        raise BaoStockPriceFactsError(
            "BASIC_NAMES_CAPTURE_PARTITION_INVALID",
            "已存BaoStock名称快照包含重复代码或缺少捕获时钟",
        )
    return {
        "status": "AVAILABLE",
        "source_capture_id": (
            next(iter(stored_capture_ids))
            if len(stored_capture_ids) == 1
            else source_capture_id
        ),
        "stored_capture_ids": tuple(sorted(stored_capture_ids)),
        "source_symbols": tuple(symbols),
        "names": tuple(names),
        "captured_at": max(captured_times),
        "stored_name_count": len(names),
        "source_network_called": False,
        "database_write_attempted": False,
    }


def clear_baostock_price_catalog_cache() -> None:
    """进程级行情目录缓存已移除，保留无副作用兼容入口。"""
    return None


def _clear_raw_price_process_caches() -> None:
    from stock_a.storage.postgres import data_jobs as data_job_pg

    data_job_pg.clear_raw_coverage_caches()


def read_baostock_price_catalog(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    source_capture_id: int | None = None,
    target_session: date | None = None,
) -> dict[str, Any]:
    """按日期与坐标返回单一有效价格事实覆盖；捕获ID仅作可选来源筛选。"""
    if type(cutoff) is not date:
        raise BaoStockPriceFactsError(
            "CUTOFF_REQUIRED", "价格目录读取必须绑定研究截止日"
        )
    if target_session is not None and type(target_session) is not date:
        raise BaoStockPriceFactsError("TARGET_SESSION_INVALID", "目标交易日无效")
    if source_capture_id is not None and (
        type(source_capture_id) is not int or source_capture_id <= 0
    ):
        raise BaoStockPriceFactsError("CAPTURE_ID_INVALID", "来源捕获数字键无效")
    return _read_baostock_price_catalog_uncached(
        config,
        cutoff=cutoff,
        source_capture_id=source_capture_id,
        target_session=target_session,
    )


def _read_baostock_price_catalog_uncached(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    source_capture_id: int | None = None,
    target_session: date | None = None,
) -> dict[str, Any]:
    """无缓存底层实现：按日期与坐标返回单一有效价格事实覆盖。"""
    raw_cond = (
        "d.raw_source_capture_id IS NOT NULL"
        if source_capture_id is None
        else "d.raw_source_capture_id=%s"
    )
    qfq_cond = (
        "d.qfq_source_capture_id IS NOT NULL"
        if source_capture_id is None
        else "d.qfq_source_capture_id=%s"
    )
    expected_capture_filter = (
        "" if source_capture_id is None else " AND r.capture_id=%s"
    )
    target_session_filter = "" if target_session is None else " AND d.session_date=%s"
    cap_param = (source_capture_id,) if source_capture_id is not None else ()
    target_session_param = (target_session,) if target_session is not None else ()
    daily_params: tuple[Any, ...] = (
        *cap_param,
        *cap_param,
        *cap_param,
        *cap_param,
        *cap_param,
        *cap_param,
        *cap_param,
        *cap_param,
        *cap_param,
        *cap_param,
        cutoff,
        *cap_param,
        cutoff,
        *cap_param,
        cutoff,
        *target_session_param,
        *cap_param,
        *cap_param,
    )
    req_params: tuple[Any, ...] = (cutoff, *cap_param)
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        _require_price_field_quality_migration(cursor)
        _require_coordinate_capture_migration(cursor)
        cursor.execute("SET LOCAL work_mem = '64MB'")
        cursor.execute("SET LOCAL enable_mergejoin = off")
        cursor.execute(
            f"""SELECT d.session_date,
                       d.raw_source_capture_id,
                       d.qfq_source_capture_id,
                       count(*) FILTER (WHERE {raw_cond})::bigint AS raw_rows,
                       count(*) FILTER (
                           WHERE {raw_cond} AND d.price_quality IS NOT NULL
                       )::bigint AS raw_qual,
                       count(*) FILTER (
                           WHERE {raw_cond} AND d.price_quality='OBSERVED'
                       )::bigint AS raw_obs,
                       bool_and(
                           rr.capture_id IS NOT NULL
                           AND rr.request_status IN ('COMPLETED','NO_DATA')
                           AND (
                               rr.request_status='NO_DATA'
                               OR rr.completed_through_session>=rr.range_end_session
                           )
                           AND rr.eligible_start_session IS NOT NULL
                           AND rr.eligible_end_session IS NOT NULL
                           AND d.session_date BETWEEN rr.eligible_start_session
                                                  AND rr.eligible_end_session
                       ) FILTER (WHERE {raw_cond}) AS raw_req_ok,
                       coalesce(
                           sum(
                               CASE WHEN rr.eligible_start_session IS NOT NULL
                                     AND rr.eligible_end_session IS NOT NULL
                                     AND d.session_date
                                         BETWEEN rr.eligible_start_session
                                             AND rr.eligible_end_session
                                    THEN rr.response_row_count
                                    ELSE 0 END
                           ) FILTER (WHERE {raw_cond}),
                           0
                       )::bigint AS raw_resp_rows,
                       count(*) FILTER (WHERE {qfq_cond})::bigint AS qfq_rows,
                       count(*) FILTER (
                           WHERE {qfq_cond} AND d.qfq_price_quality IS NOT NULL
                       )::bigint AS qfq_qual,
                       count(*) FILTER (
                           WHERE {qfq_cond} AND d.qfq_price_quality='OBSERVED'
                       )::bigint AS qfq_obs,
                       bool_and(
                           rq.capture_id IS NOT NULL
                           AND rq.request_status IN ('COMPLETED','NO_DATA')
                           AND (
                               rq.request_status='NO_DATA'
                               OR rq.completed_through_session>=rq.range_end_session
                           )
                           AND rq.eligible_start_session IS NOT NULL
                           AND rq.eligible_end_session IS NOT NULL
                           AND d.session_date BETWEEN rq.eligible_start_session
                                                  AND rq.eligible_end_session
                       ) FILTER (WHERE {qfq_cond}) AS qfq_req_ok,
                       coalesce(
                           sum(
                               CASE WHEN rq.eligible_start_session IS NOT NULL
                                     AND rq.eligible_end_session IS NOT NULL
                                     AND d.session_date
                                         BETWEEN rq.eligible_start_session
                                             AND rq.eligible_end_session
                                    THEN rq.response_row_count
                                    ELSE 0 END
                           ) FILTER (WHERE {qfq_cond}),
                           0
                       )::bigint AS qfq_resp_rows
                  FROM stock.source_raw_daily d
                  LEFT JOIN stock.source_capture_requests rr
                    ON rr.capture_id=d.raw_source_capture_id
                   AND rr.adjustment_flag='3'
                   AND rr.source_code=d.source_code
                   AND rr.range_end_session<=%s
                   {"" if source_capture_id is None else "AND rr.capture_id=%s"}
                  LEFT JOIN stock.source_capture_requests rq
                    ON rq.capture_id=d.qfq_source_capture_id
                   AND rq.adjustment_flag='2'
                   AND rq.source_code=d.source_code
                   AND rq.range_end_session<=%s
                   {"" if source_capture_id is None else "AND rq.capture_id=%s"}
                 WHERE d.session_date<=%s
                   {target_session_filter}
                   AND ({raw_cond} OR {qfq_cond})
                 GROUP BY 1,2,3""",
            daily_params,
        )
        daily_bucket_rows = cursor.fetchall()
        cursor.execute(
            f"""SELECT r.adjustment_flag,r.source_code,
                       r.eligible_start_session,r.eligible_end_session
                  FROM stock.source_capture_requests r
                 WHERE r.range_end_session<=%s
                   {expected_capture_filter}
                   AND r.adjustment_flag IN ('2','3')
                   AND r.eligible_start_session IS NOT NULL
                   AND r.eligible_end_session IS NOT NULL
                   AND r.eligible_start_session<=r.eligible_end_session""",
            req_params,
        )
        req_span_rows = cursor.fetchall()
        cursor.execute(
            "SELECT capture_id,requested_symbol_count FROM stock.source_captures"
        )
        cap_requested_map = {
            int(cid): (int(cnt) if cnt is not None else None)
            for cid, cnt in cursor.fetchall()
        }

    bucket_map: dict[tuple[date, str], dict[str, Any]] = {}
    for (
        sess,
        raw_cid,
        qfq_cid,
        raw_rows,
        raw_qual,
        raw_obs,
        raw_req_ok,
        raw_resp,
        qfq_rows,
        qfq_qual,
        qfq_obs,
        qfq_req_ok,
        qfq_resp,
    ) in daily_bucket_rows:
        for coord, cid, rc, qc, oc, ok, resp in (
            (
                RAW_COORDINATE,
                raw_cid,
                raw_rows,
                raw_qual,
                raw_obs,
                raw_req_ok,
                raw_resp,
            ),
            (
                QFQ_COORDINATE,
                qfq_cid,
                qfq_rows,
                qfq_qual,
                qfq_obs,
                qfq_req_ok,
                qfq_resp,
            ),
        ):
            if not rc or cid is None:
                continue
            entry = bucket_map.setdefault(
                (sess, coord),
                {
                    "cap_rows": {},
                    "row_count": 0,
                    "quality_row_count": 0,
                    "observed_row_count": 0,
                    "requests_complete": True,
                    "response_row_count": 0,
                },
            )
            cid_int = int(cid)
            entry["cap_rows"][cid_int] = entry["cap_rows"].get(cid_int, 0) + int(rc)
            entry["row_count"] += int(rc)
            entry["quality_row_count"] += int(qc)
            entry["observed_row_count"] += int(oc)
            entry["requests_complete"] = entry["requests_complete"] and bool(ok)
            entry["response_row_count"] += int(resp)

    raw_spans_by_flag_code: dict[tuple[str, str], list[tuple[date, date]]] = {}
    for flag, code, start_s, end_s in req_span_rows:
        raw_spans_by_flag_code.setdefault((str(flag), str(code)), []).append(
            (start_s, end_s)
        )
    interval_counts_by_flag: dict[str, dict[tuple[date, date], int]] = {}
    for (flag, _code), spans in raw_spans_by_flag_code.items():
        if len(spans) == 1:
            merged = spans
        else:
            spans.sort()
            merged = []
            cur_s, cur_e = spans[0]
            for s, e in spans[1:]:
                if s <= cur_e or (s - cur_e).days <= 1:
                    if e > cur_e:
                        cur_e = e
                else:
                    merged.append((cur_s, cur_e))
                    cur_s, cur_e = s, e
            merged.append((cur_s, cur_e))
        flag_map = interval_counts_by_flag.setdefault(flag, {})
        for iv in merged:
            flag_map[iv] = flag_map.get(iv, 0) + 1

    rows: list[tuple[Any, ...]] = []
    for (sess, coord), entry in sorted(bucket_map.items()):
        cap_rows = entry["cap_rows"]
        capture_ids = sorted(cap_rows)
        primary_cid = min(capture_ids, key=lambda c: (-cap_rows[c], c))
        req_counts = [
            cap_requested_map[c]
            for c in capture_ids
            if c in cap_requested_map and cap_requested_map[c] is not None
        ]
        capture_requested = max(req_counts) if req_counts else None
        flag = "3" if coord == RAW_COORDINATE else "2"
        expected_cnt = sum(
            cnt
            for (s_start, s_end), cnt in interval_counts_by_flag.get(flag, {}).items()
            if s_start <= sess <= s_end
        )
        rows.append(
            (
                sess,
                coord,
                primary_cid,
                capture_ids,
                len(capture_ids),
                bool(entry["requests_complete"]),
                capture_requested,
                int(expected_cnt),
                int(expected_cnt),
                int(entry["response_row_count"]),
                int(entry["row_count"]),
                int(entry["row_count"]),
                int(entry["quality_row_count"]),
                int(entry["observed_row_count"]),
            )
        )
    coordinate_versions: list[dict[str, Any]] = []
    versions_by_session_coordinate: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        (
            session,
            coordinate,
            primary_capture_id,
            source_capture_ids_raw,
            capture_count,
            requests_complete,
            capture_requested,
            registered_symbols,
            expected_symbols,
            request_response_rows,
            row_count,
            symbol_count,
            quality_count,
            observed_count,
        ) = row
        session_text = session.isoformat()
        source_capture_ids = sorted(
            {int(v) for v in (source_capture_ids_raw or ()) if v is not None}
        )
        capture_count = int(capture_count)
        expected_symbols = int(expected_symbols)
        row_count = int(row_count)
        capture_requested = (
            int(capture_requested) if capture_requested is not None else None
        )
        registered_symbols = int(registered_symbols)
        rows_closed = (
            bool(requests_complete)
            and expected_symbols > 0
            and row_count == expected_symbols
            and int(symbol_count) == row_count
        )
        coverage_complete = rows_closed and int(quality_count) == row_count
        capture_id = (
            int(primary_capture_id)
            if primary_capture_id is not None
            and (capture_count == 1 or coverage_complete)
            else None
        )
        version = {
            "session_date": session_text,
            "source_capture_id": capture_id,
            "source_capture_ids": source_capture_ids,
            "capture_count": capture_count,
            "price_coordinate": coordinate,
            "coverage_status": "COMPLETE" if coverage_complete else "INCOMPLETE",
            "requests_complete": bool(requests_complete),
            "capture_requested_symbol_count": capture_requested,
            "registered_symbol_count": registered_symbols,
            "row_count": row_count,
            "expected_row_count": expected_symbols,
            "symbol_count": int(symbol_count),
            "quality_row_count": int(quality_count),
            "observed_value_row_count": int(observed_count),
            "capture_request_response_row_count": int(request_response_rows),
        }
        coordinate_versions.append(version)
        versions_by_session_coordinate.setdefault(session_text, {}).setdefault(
            coordinate, []
        ).append(version)
    closed_sessions = sorted(
        session
        for session, by_coordinate in versions_by_session_coordinate.items()
        if set(by_coordinate) == {RAW_COORDINATE, QFQ_COORDINATE}
        and all(
            len(by_coordinate[coordinate]) == 1
            and by_coordinate[coordinate][0]["coverage_status"] == "COMPLETE"
            for coordinate in (RAW_COORDINATE, QFQ_COORDINATE)
        )
    )
    ambiguous_sessions = sorted(
        session
        for session, by_coordinate in versions_by_session_coordinate.items()
        if session not in closed_sessions
        or any(
            len(by_coordinate.get(coordinate, ())) != 1
            for coordinate in (RAW_COORDINATE, QFQ_COORDINATE)
        )
    )
    return {
        "status": "AVAILABLE",
        "cutoff": cutoff.isoformat(),
        "source_capture_id": source_capture_id,
        "stored_session_count": len(closed_sessions),
        "first_stored_session": closed_sessions[0] if closed_sessions else None,
        "last_stored_session": closed_sessions[-1] if closed_sessions else None,
        "closed_sessions": closed_sessions,
        "ambiguous_sessions": ambiguous_sessions,
        "price_coordinate_versions": coordinate_versions,
        "database_write_attempted": False,
        "source_io_attempted": False,
    }
