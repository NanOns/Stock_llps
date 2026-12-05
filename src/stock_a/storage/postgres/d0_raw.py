"""D0来源股票原始场景的有界PostgreSQL只读读取。"""

from __future__ import annotations

from datetime import date
import re
import time
from typing import Any, Mapping, Sequence
from uuid import UUID

from . import source_raw


MAX_SOURCE_SYMBOLS = 10000
_SYMBOL = re.compile(r"^(SH|SZ|BJ)\.[0-9]{6}$")
_MAX_HISTORY_CELLS = MAX_SOURCE_SYMBOLS * 25


class D0RawPgError(ValueError):
    """封存来源或D0原始会话读取失败。"""

    preserve_transaction_error = True

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


def _read_source_version(
    cursor: Any,
    *,
    target_session: date,
    source_capture_id: int,
    research_cutoff: date,
) -> dict[str, Any]:
    cursor.execute(
        """SELECT capture_id,provider,capture_uuid,range_start_session,
                  range_end_session,price_coordinates,parser_contract,
                  read_started_at,validated_at,
                  source_available_at,source_time_quality,source_clock_role,
                  normalized_count,requested_symbol_count,unit_contract_version
           FROM stock.source_captures WHERE capture_id=%s""",
        (source_capture_id,),
    )
    capture = cursor.fetchone()
    if capture is None:
        raise D0RawPgError(
            "D0_SOURCE_CAPTURE_NOT_FOUND", "指定的BaoStock来源捕获不存在。"
        )
    (
        capture_id,
        provider,
        capture_uuid,
        range_start,
        range_end,
        coordinates,
        parser_contract,
        capture_read_started_at,
        capture_validated_at,
        source_available_at,
        source_time_quality,
        source_clock_role,
        normalized_count,
        requested_symbol_count,
        unit_contract_version,
    ) = capture
    if (
        type(capture_id) is not int
        or capture_id != source_capture_id
        or provider != "BAOSTOCK"
        or not isinstance(capture_uuid, UUID)
        or type(range_start) is not date
        or type(range_end) is not date
        or not range_start <= target_session <= range_end <= research_cutoff
        or len(tuple(coordinates or ())) != 2
        or set(coordinates or ()) != {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
        or not isinstance(parser_contract, str)
        or not parser_contract.strip()
        or type(normalized_count) is not int
        or normalized_count < 0
        or type(requested_symbol_count) is not int
        or requested_symbol_count < 1
        or source_time_quality != "NON_PIT_OBSERVED"
        or source_clock_role != "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
        or source_available_at is not None
        or not isinstance(unit_contract_version, str)
        or not unit_contract_version
    ):
        raise D0RawPgError(
            "D0_SOURCE_CAPTURE_INVALID",
            "Raw来源捕获的数值身份、范围、坐标、单位或NON_PIT时钟不合法。",
        )
    cursor.execute(
        """WITH qfq_request_codes AS (
               SELECT source_code,
                      count(*)=1
                        AND bool_and(request_status IN ('COMPLETED','NO_DATA')
                          AND (request_status='NO_DATA'
                               OR completed_through_session>=range_end_session)) AS complete,
                      min(eligible_start_session) AS eligible_start,
                      max(eligible_end_session) AS eligible_end
               FROM stock.source_capture_requests
               WHERE capture_id=%s AND adjustment_flag='2' AND range_end_session<=%s
               GROUP BY source_code
           )
           SELECT count(*) FILTER (
                      WHERE %s BETWEEN eligible_start AND eligible_end
                  )::bigint,
                  count(*) FILTER (
                      WHERE %s BETWEEN eligible_start AND eligible_end AND complete
                  )::bigint
           FROM qfq_request_codes""",
        (source_capture_id, research_cutoff, target_session, target_session),
    )
    eligible_count, complete_count = (int(value) for value in cursor.fetchone())
    if eligible_count <= 0 or eligible_count != complete_count:
        raise D0RawPgError(
            "D0_SOURCE_CAPTURE_REQUESTS_INCOMPLETE",
            "目标会话的QFQ来源请求或证券有效窗口没有闭合。",
        )
    cursor.execute(
        """SELECT count(*)::bigint,count(DISTINCT source_symbol)::bigint,
                  count(*) FILTER (WHERE board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD'))::bigint,
                  count(DISTINCT qfq_source_capture_id)::bigint,
                  array_agg(DISTINCT qfq_source_capture_id ORDER BY qfq_source_capture_id),
                  count(DISTINCT raw_source_capture_id)::bigint,
                  array_agg(DISTINCT raw_source_capture_id ORDER BY raw_source_capture_id),
                  count(*) FILTER (WHERE price_quality IS NOT NULL)::bigint
           FROM stock.source_raw_daily
           WHERE session_date=%s
             AND qfq_source_capture_id IS NOT NULL
             AND qfq_price_quality IS NOT NULL""",
        (target_session,),
    )
    (
        stored_rows,
        stored_symbols,
        research_expected_rows,
        qfq_cap_count,
        qfq_cap_ids_raw,
        raw_cap_count,
        raw_cap_ids_raw,
        raw_quality_rows,
    ) = cursor.fetchone()
    stored_rows = int(stored_rows)
    stored_symbols = int(stored_symbols)
    research_expected_rows = int(research_expected_rows)
    qfq_cap_ids = sorted({int(v) for v in (qfq_cap_ids_raw or ()) if v is not None})
    raw_cap_ids = sorted({int(v) for v in (raw_cap_ids_raw or ()) if v is not None})
    if (
        int(qfq_cap_count or 0) < 1
        or source_capture_id not in qfq_cap_ids
        or stored_rows != stored_symbols
    ):
        raise D0RawPgError(
            "D0_SOURCE_CAPTURE_ROWS_INCOMPLETE",
            "目标会话QFQ来源行缺失或未包含目标来源捕获。",
        )
    # 核验当日所有参与的 QFQ 捕获（含常规批次及单股除权换基批次）各自请求闭合且并集覆盖一致
    cursor.execute(
        """WITH qfq_request_codes AS (
               SELECT upper(source_code) AS source_code,
                      bool_and(request_status IN ('COMPLETED','NO_DATA')
                        AND (request_status='NO_DATA'
                             OR completed_through_session>=range_end_session)) AS complete,
                      min(eligible_start_session) AS eligible_start,
                      max(eligible_end_session) AS eligible_end
               FROM stock.source_capture_requests
               WHERE capture_id=ANY(%s::bigint[]) AND adjustment_flag='2' AND range_end_session<=%s
               GROUP BY upper(source_code)
           )
           SELECT count(*) FILTER (
                      WHERE %s BETWEEN eligible_start AND eligible_end
                  )::bigint,
                  count(*) FILTER (
                      WHERE %s BETWEEN eligible_start AND eligible_end AND complete
                  )::bigint
           FROM qfq_request_codes""",
        (qfq_cap_ids, research_cutoff, target_session, target_session),
    )
    union_qfq_eligible, union_qfq_complete = (int(v or 0) for v in cursor.fetchone())
    raw_coord_closed = False
    if (
        int(raw_cap_count or 0) >= 1
        and raw_cap_ids
        and int(raw_quality_rows or 0) == stored_rows
    ):
        cursor.execute(
            """WITH raw_request_codes AS (
                   SELECT upper(source_code) AS source_code,
                          bool_and(request_status IN ('COMPLETED','NO_DATA')
                            AND (request_status='NO_DATA'
                                 OR completed_through_session>=range_end_session)) AS complete,
                          min(eligible_start_session) AS eligible_start,
                          max(eligible_end_session) AS eligible_end
                   FROM stock.source_capture_requests
                   WHERE capture_id=ANY(%s::bigint[]) AND adjustment_flag='3' AND range_end_session<=%s
                   GROUP BY upper(source_code)
               )
               SELECT count(*) FILTER (WHERE %s BETWEEN eligible_start AND eligible_end)::bigint,
                      count(*) FILTER (WHERE %s BETWEEN eligible_start AND eligible_end AND complete)::bigint
               FROM raw_request_codes""",
            (raw_cap_ids, research_cutoff, target_session, target_session),
        )
        raw_exp, raw_comp = (int(v or 0) for v in cursor.fetchone())
        raw_coord_closed = raw_exp == stored_rows and raw_comp == stored_rows
    if (
        stored_rows <= 0
        or stored_rows != union_qfq_eligible
        or union_qfq_complete != union_qfq_eligible
        or stored_symbols != union_qfq_eligible
        or not raw_coord_closed
    ):
        raise D0RawPgError(
            "D0_SOURCE_CAPTURE_ROWS_INCOMPLETE",
            "双坐标QFQ/RAW目标会话行数未闭合到当前有效证券总体。",
        )
    return {
        "target_session": target_session,
        "source_capture_id": source_capture_id,
        "qfq_source_capture_ids": tuple(qfq_cap_ids),
        "raw_source_capture_ids": tuple(raw_cap_ids),
        "capture_uuid": str(capture_uuid),
        "provider": provider,
        "range_start_session": range_start,
        "range_end_session": range_end,
        "price_coordinates": ("RAW_UNADJUSTED", "FORWARD_ADJUSTED"),
        "parser_contract": parser_contract,
        "unit_contract_version": unit_contract_version,
        "capture_expected_row_count": union_qfq_eligible,
        "research_expected_row_count": research_expected_rows,
        "capture_normalized_row_count": normalized_count,
        "requested_symbol_count": requested_symbol_count,
        "capture_read_started_at": capture_read_started_at,
        "capture_validated_at": capture_validated_at,
        "source_available_at": source_available_at,
        "source_time_quality": source_time_quality,
        "source_clock_role": source_clock_role,
    }


def _validate_source_version(
    source_version: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
    calendar: Mapping[str, str],
) -> None:
    if (
        source_version.get("target_session") != target_session
        or source_version.get("source_capture_id") != source_capture_id
        or source_version.get("provider") != "BAOSTOCK"
        or tuple(source_version.get("price_coordinates", ()))
        != ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
        or source_version.get("source_time_quality") != "NON_PIT_OBSERVED"
        or not 1
        <= source_version.get("capture_expected_row_count", 0)
        <= MAX_SOURCE_SYMBOLS
    ):
        raise D0RawPgError(
            "D0_SOURCE_VERSION_INVALID",
            "Raw捕获、价格坐标、NON_PIT时钟或目标日证券分母不合法。",
        )
    if set(calendar) != {"calendar_id", "calendar_revision"} or any(
        not isinstance(calendar[key], str) or not calendar[key] for key in calendar
    ):
        raise D0RawPgError("D0_SOURCE_CALENDAR_INVALID", "官方日历身份或修订不完整。")


def _validate_target_rows(
    target_rows: Sequence[Mapping[str, Any]],
    source_version: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int,
) -> tuple[str, ...]:
    symbols = tuple(row["source_symbol"] for row in target_rows)
    counts = {
        status: sum(row["bar_status"] == status for row in target_rows)
        for status in ("TARGET_PRESENT", "TARGET_MISSING", "READ_FAILED")
    }
    if (
        len(target_rows) != source_version["research_expected_row_count"]
        or len(symbols) != len(set(symbols))
        or tuple(sorted(symbols)) != symbols
        or any(_SYMBOL.fullmatch(symbol) is None for symbol in symbols)
        or sum(counts.values()) != len(target_rows)
    ):
        raise D0RawPgError(
            "D0_TARGET_RAW_PARTITION_MISMATCH",
            "目标日Raw来源池与有效证券分母或Bar质量分区不一致。",
        )
    valid_qfq_caps = set(
        source_version.get("qfq_source_capture_ids") or (source_capture_id,)
    )
    for row in target_rows:
        if (
            row["session_date"] != target_session
            or row.get("qfq_source_capture_id") not in valid_qfq_caps
            or row.get("price_quality") is None
            or row.get("qfq_price_quality") is None
        ):
            raise D0RawPgError(
                "D0_TARGET_RAW_REFERENCE_MISMATCH",
                "目标日双坐标Raw行与捕获身份或质量事实不一致。",
            )
    return symbols


def _read_target_rows(
    cursor: Any, *, target_session: date, source_capture_id: int
) -> list[dict[str, Any]]:
    cursor.execute(
        """SELECT source_symbol,market,board,session_date,source_capture_id,
                  raw_source_capture_id,qfq_source_capture_id,
                  bar_status,bar_reason,qfq_bar_status,qfq_bar_reason,
                  raw_open,raw_high,raw_low,raw_close,
                  raw_close_quality,raw_close_reason,
                  price_quality,price_reason,raw_preclose,raw_preclose_quality,
                  raw_preclose_reason,qfq_open,qfq_high,qfq_low,qfq_close,
                  qfq_close_quality,qfq_close_reason,
                  qfq_preclose,qfq_preclose_quality,qfq_preclose_reason,
                  qfq_price_quality,qfq_price_reason,raw_amount,raw_amount_quality,
                  raw_amount_reason,amount_quality,amount_reason,amount_unit_status,
                  raw_volume,raw_volume_quality,raw_volume_reason,volume_quality,
                  volume_reason,volume_unit_status,qfq_tradestatus_value,
                  qfq_tradestatus_quality,qfq_tradestatus_reason,
                  raw_turn_value,raw_turn_quality,
                  raw_turn_reason,raw_tradestatus_value,raw_tradestatus_quality,
                  raw_tradestatus_reason,raw_is_st_value,raw_is_st_quality,raw_is_st_reason,
                  source_code,returned_fields,unit_contract_version,observed_started_at,
                  observed_completed_at,source_clock_role,source_available_at
           FROM stock.source_raw_daily
           WHERE session_date=%s
             AND qfq_source_capture_id IS NOT NULL
             AND board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
             AND price_quality IS NOT NULL AND qfq_price_quality IS NOT NULL
           ORDER BY source_symbol""",
        (target_session,),
    )
    names = [column.name for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


_QFQ_CLOSE_FIELDS = frozenset({"date", "code", "close"})
_QFQ_VALID_PRICE_QUALITIES = frozenset(
    {"OBSERVED", "UNKNOWN", "NOT_APPLICABLE", "BAD_VALUE"}
)
_REQ_EMPTY = (None, None, None, None, None)
_CAP_EMPTY = (None, None, None, None, None, None, None, None, None)


def _read_history_grid(
    cursor: Any,
    *,
    source_symbols: Sequence[str],
    sessions: Sequence[date],
    source_capture_id: int,
    source_version: Mapping[str, Any],
) -> tuple[dict[str, dict[date, dict[str, Any] | None]], int, int]:
    cells = len(source_symbols) * len(sessions)
    if not 1 <= cells <= _MAX_HISTORY_CELLS:
        raise D0RawPgError(
            "D0_HISTORY_SCOPE_EXCEEDED", "双坐标RAW/QFQ历史读取超过有界上限。"
        )
    # 1. 预加载极小元数据表 source_captures（全表仅十余行）与 source_capture_requests(adjustment_flag='2')，
    # 避免按块循环时 88 次 LEFT JOIN + upper(source_code) 触发全表扫描与排序。
    cursor.execute(
        """SELECT capture_id,capture_uuid,provider,range_start_session,
                  range_end_session,price_coordinates,source_time_quality,
                  source_clock_role,source_available_at,normalized_count
           FROM stock.source_captures"""
    )
    captures_by_id: dict[int, tuple[Any, ...]] = {}
    cap_ref_ok_by_id: dict[int, bool] = {}
    sv_range_end = source_version["range_end_session"]
    sv_unit_contract = source_version["unit_contract_version"]
    for cap_row in cursor.fetchall():
        cid = int(cap_row[0])
        coords = tuple(cap_row[5] or ())
        cap_meta = (
            cap_row[1],
            cap_row[2],
            cap_row[3],
            cap_row[4],
            coords,
            cap_row[6],
            cap_row[7],
            cap_row[8],
            cap_row[9],
        )
        captures_by_id[cid] = cap_meta
        cap_ref_ok_by_id[cid] = (
            cap_row[1] is not None
            and cap_row[2] == "BAOSTOCK"
            and cap_row[4] is not None
            and cap_row[4] <= sv_range_end
            and "FORWARD_ADJUSTED" in coords
            and cap_row[7] == "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
        )

    if len(source_symbols) <= 50:
        cursor.execute(
            """SELECT capture_id,upper(source_code),adjustment_flag,
                      request_status,eligible_start_session,
                      eligible_end_session,completed_through_session
               FROM stock.source_capture_requests
               WHERE adjustment_flag='2'
                 AND upper(source_code)=ANY(%s::text[])""",
            (list(source_symbols),),
        )
    else:
        cursor.execute(
            """SELECT capture_id,upper(source_code),adjustment_flag,
                      request_status,eligible_start_session,
                      eligible_end_session,completed_through_session
               FROM stock.source_capture_requests
               WHERE adjustment_flag='2'"""
        )
    req_by_cap_sym: dict[tuple[int, str], tuple[Any, ...]] = {}
    duplicate_req_keys: set[tuple[int, str]] = set()
    for req_row in cursor.fetchall():
        rkey = (int(req_row[0]), str(req_row[1]))
        if rkey in req_by_cap_sym:
            duplicate_req_keys.add(rkey)
        else:
            req_by_cap_sym[rkey] = (
                req_row[2],
                req_row[3],
                req_row[4],
                req_row[5],
                req_row[6],
            )

    result: dict[str, dict[date, dict[str, Any] | None]] = {
        symbol: {session: None for session in sessions} for symbol in source_symbols
    }
    session_list = list(sessions)
    present_rows = 0
    fields_intern: dict[tuple[str, ...], tuple[str, ...]] = {}
    bar_statuses = source_raw._BAR_STATUSES
    qualities = source_raw._QUALITY
    chunk_size = 500
    for start in range(0, len(source_symbols), chunk_size):
        sym_chunk = list(source_symbols[start : start + chunk_size])
        cursor.execute(
            """SELECT r.source_symbol,r.session_date,r.source_capture_id,
                      r.raw_source_capture_id,r.qfq_source_capture_id,
                      r.bar_status,r.bar_reason,r.qfq_bar_status,r.qfq_bar_reason,
                      r.raw_open,r.raw_high,r.raw_low,r.raw_close,
                      r.raw_close_quality,r.raw_close_reason,
                      r.price_quality,r.price_reason,r.raw_preclose,r.raw_preclose_quality,
                      r.raw_preclose_reason,r.qfq_open,r.qfq_high,r.qfq_low,r.qfq_close,
                      r.qfq_preclose,r.qfq_preclose_quality,r.qfq_preclose_reason,
                      r.qfq_open_quality,r.qfq_open_reason,
                      r.qfq_high_quality,r.qfq_high_reason,
                      r.qfq_low_quality,r.qfq_low_reason,
                      r.qfq_close_quality,r.qfq_close_reason,
                      r.qfq_price_quality,r.qfq_price_reason,
                      r.qfq_response_session_date,r.qfq_response_source_code,
                      r.qfq_adjustflag,r.qfq_response_fields,
                      r.raw_amount,
                      r.raw_amount_quality,r.raw_amount_reason,r.amount_quality,
                      r.amount_reason,r.amount_unit_status,r.raw_volume,
                      r.raw_volume_quality,r.raw_volume_reason,r.volume_quality,
                      r.volume_reason,r.volume_unit_status,r.qfq_tradestatus_value,
                      r.qfq_tradestatus_quality,r.qfq_tradestatus_reason,
                      r.raw_turn_value,
                      r.raw_turn_quality,r.raw_turn_reason,r.raw_tradestatus_value,
                      r.raw_tradestatus_quality,r.raw_tradestatus_reason,r.raw_is_st_value,
                      r.raw_is_st_quality,r.raw_is_st_reason,r.source_code,r.returned_fields,
                      r.unit_contract_version,r.observed_started_at,r.observed_completed_at,
                      r.source_clock_role,r.source_available_at
               FROM stock.source_raw_daily r
               WHERE r.source_symbol=ANY(%s::text[])
                 AND r.session_date=ANY(%s::date[])
                 AND r.qfq_source_capture_id IS NOT NULL""",
            (sym_chunk, session_list),
        )
        column_names = tuple(column.name for column in cursor.description)
        for values in cursor.fetchall():
            if values[2] is None:
                continue
            symbol = values[0]
            session = values[1]
            sym_bucket = result.get(symbol)
            if sym_bucket is None or session not in sym_bucket:
                continue
            if sym_bucket[session] is not None:
                raise D0RawPgError(
                    "D0_HISTORY_GRID_INCOMPLETE",
                    "RAW/QFQ历史查询返回重复的来源代码×会话行。",
                )
            qfq_cap_id = values[4]
            src_code = values[65]
            req_meta = _REQ_EMPTY
            if qfq_cap_id is not None and isinstance(src_code, str):
                rkey = (int(qfq_cap_id), src_code.upper())
                if rkey in duplicate_req_keys:
                    raise D0RawPgError(
                        "D0_HISTORY_GRID_INCOMPLETE",
                        "RAW/QFQ历史查询命中重复来源请求键。",
                    )
                req_meta = req_by_cap_sym.get(rkey, _REQ_EMPTY)
            cap_meta = (
                captures_by_id.get(int(qfq_cap_id), _CAP_EMPTY)
                if qfq_cap_id is not None
                else _CAP_EMPTY
            )
            cap_ref_ok = (
                cap_ref_ok_by_id.get(int(qfq_cap_id), False)
                if qfq_cap_id is not None
                else False
            )
            qfq_resp_fields = values[40]
            if isinstance(qfq_resp_fields, list):
                fk = tuple(qfq_resp_fields)
                qfq_resp_fields = fields_intern.setdefault(fk, fk)
            ret_fields = values[66]
            if isinstance(ret_fields, list):
                rk = tuple(ret_fields)
                ret_fields = fields_intern.setdefault(rk, rk)

            row = dict(zip(column_names, values, strict=True))
            row["qfq_response_fields"] = qfq_resp_fields
            row["returned_fields"] = ret_fields
            (
                adj_flag,
                req_status,
                elig_start,
                elig_end,
                completed_through,
            ) = req_meta
            row["adjustment_flag"] = adj_flag
            row["qfq_request_status"] = req_status
            row["qfq_eligible_start_session"] = elig_start
            row["qfq_eligible_end_session"] = elig_end
            row["qfq_completed_through_session"] = completed_through
            row["capture_uuid"] = cap_meta[0]
            row["provider"] = cap_meta[1]
            row["range_start_session"] = cap_meta[2]
            row["range_end_session"] = cap_meta[3]
            row["price_coordinates"] = cap_meta[4]
            row["source_time_quality"] = cap_meta[5]
            row["registered_clock_role"] = cap_meta[6]
            row["capture_available_at"] = cap_meta[7]
            row["normalized_count"] = cap_meta[8]

            qfq_resp_code = values[38]
            row["reference_quality"] = (
                cap_ref_ok
                and values[67] == sv_unit_contract
                and values[71] is None
                and adj_flag in (2, "2")
                and values[39] in (2, "2")
                and values[37] == session
                and isinstance(qfq_resp_code, str)
                and qfq_resp_code.upper() == symbol
                and qfq_resp_fields is not None
                and _QFQ_CLOSE_FIELDS.issubset(qfq_resp_fields)
                and req_status in {"COMPLETED", "NO_DATA"}
                and elig_start is not None
                and elig_end is not None
                and elig_start <= session <= elig_end
                and values[5] in bar_statuses
                and values[15] in qualities
                and values[35] in _QFQ_VALID_PRICE_QUALITIES
            )
            row["raw_price_coordinate"] = "RAW_UNADJUSTED"
            row["qfq_price_coordinate"] = "FORWARD_ADJUSTED"
            row["price_coordinate"] = "FORWARD_ADJUSTED"
            row["time_role"] = "NON_PIT_RETROSPECTIVE"
            row["source_symbol"] = symbol
            row["session_date"] = session
            row["source_capture_id"] = int(values[2])
            sym_bucket[session] = row
            present_rows += 1
    return result, present_rows, cells - present_rows


def read_source_d0_raw_window(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int,
    sessions: Sequence[date],
    expected_calendar: Mapping[str, str],
    history_source_symbol: str | None = None,
) -> dict[str, Any]:
    """一次一致只读事务核验Raw捕获分母并读取来源池历史网格。"""
    selected_sessions = tuple(sessions)
    if (
        history_source_symbol is not None
        and _SYMBOL.fullmatch(history_source_symbol) is None
    ):
        raise D0RawPgError(
            "D0_SOURCE_SYMBOL_INVALID", "指定的单股历史来源代码格式无效。"
        )
    if (
        type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or not 1 <= len(selected_sessions) <= 25
        or any(type(session) is not date for session in selected_sessions)
        or tuple(sorted(set(selected_sessions))) != selected_sessions
        or selected_sessions[-1] != target_session
        or any(
            session > research_cutoff or session > target_session
            for session in selected_sessions
        )
    ):
        raise D0RawPgError(
            "D0_QUERY_SCOPE_INVALID",
            "D0读取必须绑定截止日内的显式目标、官方会话和正数来源捕获ID。",
        )
    started = time.perf_counter()
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _unused,
    ):
        source_version_started = time.perf_counter()
        source_version = _read_source_version(
            cursor,
            target_session=target_session,
            source_capture_id=source_capture_id,
            research_cutoff=research_cutoff,
        )
        _validate_source_version(
            source_version,
            target_session=target_session,
            source_capture_id=source_capture_id,
            calendar=expected_calendar,
        )
        source_version_seconds = time.perf_counter() - source_version_started

        target_scan_started = time.perf_counter()
        target_rows = _read_target_rows(
            cursor,
            target_session=target_session,
            source_capture_id=source_capture_id,
        )
        symbols = _validate_target_rows(
            target_rows,
            source_version,
            target_session=target_session,
            source_capture_id=source_capture_id,
        )
        target_status_counts = {
            status: sum(row["bar_status"] == status for row in target_rows)
            for status in ("TARGET_PRESENT", "TARGET_MISSING", "READ_FAILED")
        }
        source_version["bar_status_counts"] = target_status_counts
        source_version["target_present_count"] = target_status_counts["TARGET_PRESENT"]
        source_version["target_missing_count"] = target_status_counts["TARGET_MISSING"]
        source_version["read_failed_count"] = target_status_counts["READ_FAILED"]
        target_scan_seconds = time.perf_counter() - target_scan_started

        history_scan_started = time.perf_counter()
        history_symbols = (
            symbols
            if history_source_symbol is None
            else (history_source_symbol,)
            if history_source_symbol in symbols
            else ()
        )
        rows_by_symbol, present_rows, missing_cells = _read_history_grid(
            cursor,
            source_symbols=history_symbols,
            sessions=selected_sessions,
            source_capture_id=source_capture_id,
            source_version=source_version,
        )
        history_scan_seconds = time.perf_counter() - history_scan_started

    return {
        "source_version": source_version,
        "source_symbols": symbols,
        "target_rows": {row["source_symbol"]: row for row in target_rows},
        "history_rows_by_symbol": rows_by_symbol,
        "source_version_identity": {
            "source_capture_id": source_capture_id,
            "target_session": target_session.isoformat(),
        },
        "source_count": len(symbols),
        "history_sessions": [session.isoformat() for session in selected_sessions],
        "raw_history_rows_read": present_rows,
        "history_grid_cells": len(rows_by_symbol) * len(selected_sessions),
        "history_symbol_count": len(rows_by_symbol),
        "missing_history_cells": missing_cells,
        "raw_history_batch_reads": 1,
        "pg_source_version_read_seconds": source_version_seconds,
        "pg_target_scan_seconds": target_scan_seconds,
        "pg_history_scan_seconds": history_scan_seconds,
        "pg_read_total_seconds": time.perf_counter() - started,
        "transaction": "REPEATABLE READ READ ONLY",
        "database_write_attempted": False,
        "ddl_executed": False,
        "dml_executed": False,
        "source_zip_opened": False,
        "source_scan_performed": False,
    }


__all__ = ["D0RawPgError", "MAX_SOURCE_SYMBOLS", "read_source_d0_raw_window"]
