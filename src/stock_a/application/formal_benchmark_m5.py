"""R05 固定基准、M5_R1 对照与端点估值的正式生产和只读读取。"""

from __future__ import annotations

from datetime import date
from fractions import Fraction
from typing import Any, Mapping, Sequence
from uuid import UUID

from stock_a.domain.formal_forward_benchmarks import (
    M5Candidate,
    _pairwise_fraction_sum,
    compute_fixed_basket_path,
    evaluate_delisting_terminal_return,
    evaluate_market_benchmark_eligibility,
    evaluate_suspension_marked_estimate,
    frozen_benchmark_members_have_complete_p0,
    is_forward_output_complete,
    is_permanent_unknown_forward_reasons,
    is_valid_frozen_benchmark_members,
    is_valid_frozen_m5_controls,
    match_m5_controls_for_t0,
)
from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.storage.postgres.formal_cohort import FORMAL_STOCK_RULES
from stock_a.storage.postgres.source_raw import _transaction

_FORWARD_HORIZONS = (1, 3, 5, 10, 20)
_MATURE_ENROLLMENT_KINDS = frozenset(
    {
        "ENTRY",
        "DAILY_LANDMARK",
        "REENTRY",
        "FIRST_OBSERVED_LEFT_CENSORED",
    }
)
_M5_COMPLETION_TABLES = (
    "stock.formal_forward_benchmark_members",
    "stock.formal_forward_target_outcomes",
    "stock.formal_forward_benchmarks",
    "stock.formal_m5_matched_controls",
    "stock.formal_m5_control_outcomes",
)
_MARKET_REF = "MARKET_UNIVERSE"
_T0_FIXED_UNKNOWN = "T0_FIXED_MEMBER_SET_UNKNOWN"


def _to_fraction(num: Any, den: Any) -> Fraction | None:
    if num is None or den is None:
        return None
    try:
        denominator = Fraction(str(den))
        if denominator <= 0:
            return None
        return Fraction(str(num)) / denominator
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def _fraction_value(value: Any) -> Fraction | None:
    if value is None:
        return None
    try:
        return Fraction(str(value))
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def _formal_m5_empty_scope_is_available(
    *,
    observation_id: int | None,
    mature_observation_count: int,
    unknown_t0_observation_identity: bool,
    cohort_output_status: str,
    cohort_identity_scope_status: str,
    unmapped_identity_count: int,
    unknown_cohort_evaluation_count: int,
    progress_status: str,
    progress_expected_rows: Mapping[str, Any],
    has_output_facts: bool,
) -> bool:
    """仅在上游Cohort与评价总体完整且五张正式表均完成零行读回时将空范围标为可用。"""
    return (
        observation_id is None
        and type(mature_observation_count) is int
        and mature_observation_count == 0
        and unknown_t0_observation_identity is False
        and cohort_output_status == "AVAILABLE"
        and cohort_identity_scope_status == "AVAILABLE"
        and type(unmapped_identity_count) is int
        and unmapped_identity_count >= 0
        and type(unknown_cohort_evaluation_count) is int
        and unknown_cohort_evaluation_count >= 0
        and progress_status == "AVAILABLE"
        and set(progress_expected_rows) == set(_M5_COMPLETION_TABLES)
        and all(
            type(progress_expected_rows[table]) is int
            and progress_expected_rows[table] == 0
            for table in _M5_COMPLETION_TABLES
        )
        and has_output_facts is False
    )


def _pair(value: Fraction | None) -> tuple[int | None, int | None]:
    if value is None:
        return None, None
    return value.numerator, value.denominator


def _candidate_m5_state_is_unknown(
    target: M5Candidate,
    candidate: M5Candidate,
    *,
    industry_snapshot_present: bool = False,
) -> bool:
    """未知候选若仍可能通过硬门和卡尺，不能被当作不足匹配样本丢掉。

    按 §11.8/§11.9 唯一代码级描述性口径：当日存在有效 TDX 行业快照且目标股自身行业已知时，
    快照中确无行业归属的无关股票已证不在目标行业内，不因无关缺行业记录全局阻断 M5。
    """
    if candidate.entity_id == target.entity_id or candidate.rule_state == "TRUE":
        return False
    if candidate.safety_gate_passed is False:
        return False
    if candidate.board_type is not None and candidate.board_type != target.board_type:
        return False
    if candidate.is_st is not None and candidate.is_st != target.is_st:
        return False
    if (
        candidate.industry_id is not None
        and candidate.industry_id != target.industry_id
    ):
        return False
    if (
        industry_snapshot_present
        and target.industry_id is not None
        and candidate.industry_id is None
    ):
        return False
    if candidate.p0 is not None and candidate.p0 <= 0:
        return False
    if candidate.amt20 is not None and candidate.amt20 <= 0:
        return False
    if candidate.rps20 is not None and target.rps20 is not None:
        if abs(candidate.rps20 - target.rps20) > Fraction(10):
            return False
    if candidate.pos60 is not None and target.pos60 is not None:
        if abs(candidate.pos60 - target.pos60) > Fraction(1, 5):
            return False
    if (
        candidate.amt20 is not None
        and candidate.amt20 > 0
        and target.amt20 is not None
        and target.amt20 > 0
    ):
        ratio = candidate.amt20 / target.amt20
        if ratio < Fraction(1, 2) or ratio > Fraction(2):
            return False
    has_unknown_required_fact = (
        candidate.rule_state != "FALSE"
        or candidate.safety_gate_passed is not True
        or candidate.board_type is None
        or candidate.is_st is None
        or candidate.industry_id is None
        or candidate.p0 is None
        or candidate.rps20 is None
        or candidate.pos60 is None
        or candidate.amt20 is None
    )
    return has_unknown_required_fact


def _row_is_actual_qfq(
    row: Mapping[str, Any], *, directory_trade_status: str | None
) -> Fraction | None:
    """只接受明确为BaoStock adjustflag=2且字段质量合法的实际QFQ收盘。"""
    if (
        row.get("qfq_bar_status") != "TARGET_PRESENT"
        or row.get("qfq_price_quality") != "OBSERVED"
        or str(row.get("qfq_adjustflag")) != "2"
    ):
        return None
    has_trading_evidence = directory_trade_status == "TRADING"
    if directory_trade_status is not None and directory_trade_status != "TRADING":
        return None
    trade_quality = row.get("qfq_tradestatus_quality")
    trade_value = row.get("qfq_tradestatus_value")
    raw_trade_quality = row.get("raw_tradestatus_quality")
    raw_trade_value = row.get("raw_tradestatus_value")
    if trade_quality == "OBSERVED" and str(trade_value) != "1":
        return None
    if trade_quality == "OBSERVED" and str(trade_value) == "1":
        has_trading_evidence = True
    if raw_trade_quality == "OBSERVED" and str(raw_trade_value) != "1":
        return None
    if raw_trade_quality == "OBSERVED" and str(raw_trade_value) == "1":
        has_trading_evidence = True
    if not has_trading_evidence:
        return None
    close = _fraction_value(row.get("qfq_close"))
    return close if close is not None and close > 0 else None


def _capture_covers(
    capture: Mapping[str, Any] | None,
    *,
    start_session: date,
    end_session: date,
    require_qfq: bool = True,
) -> bool:
    if capture is None or capture.get("provider") != "BAOSTOCK":
        return False
    range_start = capture.get("range_start_session")
    range_end = capture.get("range_end_session")
    if (
        range_start is None
        or range_end is None
        or range_start > start_session
        or range_end < end_session
    ):
        return False
    if require_qfq and "FORWARD_ADJUSTED" not in set(
        capture.get("price_coordinates") or ()
    ):
        return False
    return bool(capture.get("unit_contract_version")) if require_qfq else True


def _t0_price_info(
    *,
    source_symbol: str,
    t0_session: date,
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
    trade_status_by_symbol_session: Mapping[tuple[str, date], set[str]],
) -> dict[str, Any]:
    directory_statuses = trade_status_by_symbol_session.get(
        (source_symbol, t0_session), set()
    )
    if len(directory_statuses) > 1:
        return {
            "p0": None,
            "p0_quality": "UNKNOWN",
            "coordinate_id": None,
            "coordinate_quality": "UNKNOWN",
            "price_source_capture_id": None,
            "reason_codes": ["T0_OFFICIAL_TRADE_STATUS_CONFLICT"],
        }
    directory_status = next(iter(directory_statuses)) if directory_statuses else None
    candidates: list[tuple[Fraction, int, str]] = []
    for row in qfq_rows_by_symbol_session.get((source_symbol, t0_session), ()):
        close = _row_is_actual_qfq(
            row,
            directory_trade_status=directory_status,
        )
        capture_id = row.get("qfq_source_capture_id")
        if close is None or type(capture_id) is not int or capture_id <= 0:
            continue
        capture = capture_by_id.get(capture_id)
        if not _capture_covers(
            capture,
            start_session=t0_session,
            end_session=t0_session,
        ):
            continue
        unit = str(capture["unit_contract_version"])
        candidates.append((close, capture_id, unit))
    values = {item[0] for item in candidates}
    units = {item[2] for item in candidates}
    if len(values) != 1:
        confirmed_suspended = False
        if not values:
            t0_rows = qfq_rows_by_symbol_session.get((source_symbol, t0_session), ())
            if directory_status == "SUSPENDED":
                confirmed_suspended = True
            elif t0_rows:
                has_susp = False
                has_trading = False
                for r in t0_rows:
                    q_ok = r.get("qfq_tradestatus_quality") == "OBSERVED"
                    q_val = str(r.get("qfq_tradestatus_value")) if q_ok else None
                    r_ok = r.get("raw_tradestatus_quality") == "OBSERVED"
                    r_val = str(r.get("raw_tradestatus_value")) if r_ok else None
                    if q_val == "1" or r_val == "1":
                        has_trading = True
                    elif q_val == "0" or r_val == "0":
                        has_susp = True
                confirmed_suspended = has_susp and not has_trading
        return {
            "p0": None,
            "p0_quality": "UNKNOWN",
            "coordinate_id": None,
            "coordinate_quality": "UNKNOWN",
            "price_source_capture_id": None,
            "reason_codes": [
                "T0_MEMBER_CONFIRMED_SUSPENDED"
                if confirmed_suspended
                else "T0_QFQ_PRICE_MISSING"
                if not values
                else "T0_QFQ_PRICE_CAPTURE_CONFLICT"
            ],
        }
    p0 = next(iter(values))
    if len(units) != 1:
        return {
            "p0": p0,
            "p0_quality": "OBSERVED",
            "coordinate_id": None,
            "coordinate_quality": "UNKNOWN",
            "price_source_capture_id": None,
            "reason_codes": ["T0_QFQ_UNIT_CONTRACT_AMBIGUOUS"],
        }
    # T0单日合法QFQ捕获绑定该日价格与真实坐标；跨日经济可比在后继端点按单捕获覆盖或跨捕获连续证明核验。
    capture_ids = {item[1] for item in candidates}
    sole_cap = next(iter(capture_ids)) if len(capture_ids) == 1 else None
    return {
        "p0": p0,
        "p0_quality": "OBSERVED",
        "coordinate_id": f"BAOSTOCK_QFQ_CAPTURE:{sole_cap}"
        if sole_cap is not None
        else None,
        "coordinate_quality": "OBSERVED" if sole_cap is not None else "UNKNOWN",
        "price_source_capture_id": sole_cap,
        "reason_codes": []
        if sole_cap is not None
        else ["T0_ECONOMIC_BASIS_REQUIRES_T0_TO_ENDPOINT_CAPTURE_PROOF"],
    }


def _batch_insert_values(
    cursor: Any,
    *,
    insert_head: str,
    conflict_tail: str,
    col_count: int,
    rows: Sequence[Sequence[Any]],
) -> None:
    """按 PG 参数上限分批拼多值 INSERT VALUES，保持原事务与冲突策略完全一致。"""
    if not rows:
        return
    placeholders = "(" + ",".join(["%s"] * col_count) + ")"
    batch_size = min(500, max(1, 60000 // col_count))
    for offset in range(0, len(rows), batch_size):
        batch = rows[offset : offset + batch_size]
        values_sql = ",".join(placeholders for _ in batch)
        cursor.execute(
            f"{insert_head} VALUES {values_sql} {conflict_tail}",
            tuple(v for row in batch for v in row),
        )


def _build_symbol_session_row_index(
    *,
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
) -> dict[str, dict[date, Mapping[str, Any]]]:
    """一次性 O(N) 按 symbol 预建研究截止内有效捕获的 QFQ 行映射，消除重复全表扫描。"""
    index: dict[str, dict[date, Mapping[str, Any]]] = {}
    for (sym, sess), rows in qfq_rows_by_symbol_session.items():
        valid_rows = [
            row
            for row in rows
            if type(row.get("qfq_source_capture_id")) is int
            and _capture_covers(
                capture_by_id.get(int(row["qfq_source_capture_id"])),
                start_session=sess,
                end_session=sess,
            )
        ]
        if len(valid_rows) == 1:
            index.setdefault(sym, {})[sess] = valid_rows[0]
    return index


def _symbol_session_row_map(
    *,
    source_symbol: str,
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
    preindexed_symbol_rows: Mapping[str, Mapping[date, Mapping[str, Any]]]
    | None = None,
) -> Mapping[date, Mapping[str, Any]]:
    """按唯一(symbol, session)提取研究截止内有效捕获的QFQ行映射，供跨捕获经济坐标连续核验。"""
    if preindexed_symbol_rows is not None:
        return preindexed_symbol_rows.get(source_symbol, {})
    by_session: dict[date, Mapping[str, Any]] = {}
    for (sym, sess), rows in qfq_rows_by_symbol_session.items():
        if sym != source_symbol:
            continue
        valid_rows = [
            row
            for row in rows
            if type(row.get("qfq_source_capture_id")) is int
            and _capture_covers(
                capture_by_id.get(int(row["qfq_source_capture_id"])),
                start_session=sess,
                end_session=sess,
            )
        ]
        if len(valid_rows) == 1:
            by_session[sess] = valid_rows[0]
    return by_session


def _parse_qfq_capture_from_coord(coord_id: Any) -> int | None:
    if not isinstance(coord_id, str):
        return None
    for prefix in ("BAOSTOCK_QFQ_CAPTURE:", "BAOSTOCK_QFQ:"):
        if coord_id.startswith(prefix):
            tail = coord_id[len(prefix) :].strip()
            if tail.isdigit():
                return int(tail)
    return None


def _is_supplier_rebase_capture(capture: Mapping[str, Any] | None) -> bool:
    return (
        isinstance(capture, Mapping)
        and capture.get("parser_contract") == "BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1"
        and bool(capture.get("unit_contract_version"))
    )


def _verified_qfq_close_with_basis(
    *,
    source_symbol: str,
    session: date,
    t0_session: date,
    frozen_p0: Fraction | None,
    frozen_capture_id: int | None = None,
    coordinate_end_session: date | None = None,
    all_sessions: Sequence[date] | None = None,
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
    trade_status_by_symbol_session: Mapping[tuple[str, date], set[str]],
    preindexed_symbol_rows: Mapping[str, Mapping[date, Mapping[str, Any]]]
    | None = None,
) -> tuple[Fraction | None, Fraction | None, str | None]:
    """核验 T0 至 endpoint 同经济坐标 QFQ 收盘价，返回 (effective_p0, endpoint_close, reason)。

    严格区分两类合法路径，绝不混坐标或用旧冻结 P0 除新换基价格：
    1) 未换基路径：PG 中 T0 收盘价与冻结 P0 在舍入容差内一致，且单捕获覆盖或跨捕获连续可比；
    2) 合法供应方除权换基路径：PG 中 T0 行已由 BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1 独立换基捕获刷新
       （且与原冻结捕获不同），且 [t0_session, session] 全程连续经济可比；返回供应方同新坐标的
       (t0_new_qfq_close, endpoint_qfq_close)，严禁修改原 T0 冻结表记录，也严禁自研复权比例。
    """
    if frozen_p0 is None:
        return None, None, "T0_PRICE_UNKNOWN"
    coordinate_end = coordinate_end_session or session
    endpoint_statuses = trade_status_by_symbol_session.get(
        (source_symbol, session), set()
    )
    if len(endpoint_statuses) > 1:
        return None, None, "OFFICIAL_SESSION_TRADE_STATUS_CONFLICT"
    directory_status = next(iter(endpoint_statuses)) if endpoint_statuses else None
    if directory_status is not None and directory_status != "TRADING":
        return None, None, "OFFICIAL_SESSION_NOT_TRADING"
    t0_statuses = trade_status_by_symbol_session.get((source_symbol, t0_session), set())
    if len(t0_statuses) > 1:
        return None, None, "T0_OFFICIAL_TRADE_STATUS_CONFLICT"
    t0_directory_status = next(iter(t0_statuses)) if t0_statuses else None

    t0_rows = qfq_rows_by_symbol_session.get((source_symbol, t0_session), ())
    t0_by_capture: dict[int, Fraction] = {}
    for row in t0_rows:
        close = _row_is_actual_qfq(
            row,
            directory_trade_status=t0_directory_status,
        )
        capture_id = row.get("qfq_source_capture_id")
        capture = capture_by_id.get(capture_id) if type(capture_id) is int else None
        if (
            close is not None
            and close == frozen_p0
            and capture is not None
            and bool(capture.get("unit_contract_version"))
            and _capture_covers(
                capture,
                start_session=t0_session,
                end_session=coordinate_end,
            )
        ):
            t0_by_capture[capture_id] = close

    if t0_by_capture:
        endpoint_values: set[Fraction] = set()
        for row in qfq_rows_by_symbol_session.get((source_symbol, session), ()):
            close = _row_is_actual_qfq(
                row,
                directory_trade_status=directory_status,
            )
            capture_id = row.get("qfq_source_capture_id")
            capture = capture_by_id.get(capture_id) if type(capture_id) is int else None
            if (
                close is not None
                and capture_id in t0_by_capture
                and capture is not None
                and _capture_covers(
                    capture,
                    start_session=t0_session,
                    end_session=coordinate_end,
                )
            ):
                endpoint_values.add(close)
        if len(endpoint_values) == 1:
            return (
                frozen_p0,
                next(iter(endpoint_values)),
                "QFQ2_CAPTURE_COVERS_T0_ENDPOINT_AND_MATCHES_FROZEN_T0_CLOSE",
            )
        if len(endpoint_values) > 1:
            return None, None, "QFQ_ENDPOINT_CAPTURE_CONFLICT"

    # 连续多捕获路径（§11.9）：经统一跨捕获经济坐标证明核验 [t0_session, session] 相邻实际交易日同基准
    from stock_a.research.d0_price_facts import (
        BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE,
        qfq_series_comparable_without_rebase,
        qfq_series_economically_comparable,
    )

    by_session = _symbol_session_row_map(
        source_symbol=source_symbol,
        qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
        capture_by_id=capture_by_id,
        preindexed_symbol_rows=preindexed_symbol_rows,
    )
    t0_row = by_session.get(t0_session)
    ep_row = by_session.get(session)
    if t0_row is None or ep_row is None:
        return None, None, "NO_QFQ_CAPTURE_COVERS_T0_AND_ENDPOINT_WITH_FROZEN_T0_ANCHOR"
    t0_close = _row_is_actual_qfq(t0_row, directory_trade_status=t0_directory_status)
    ep_close = _row_is_actual_qfq(ep_row, directory_trade_status=directory_status)
    if t0_close is None or ep_close is None:
        return None, None, "QFQ_ENDPOINT_MISSING_OR_COORDINATE_UNPROVEN"

    comparable_span = session == t0_session or qfq_series_economically_comparable(
        by_session,
        t0_session,
        session,
        official_sessions=all_sessions,
    )
    if not comparable_span:
        return None, None, "QFQ_ENDPOINT_MISSING_OR_COORDINATE_UNPROVEN"

    # 优先识别已证供应方除权换基，防止旧/新 P0 差 <= 0.005 时误接受旧冻结 P0 而混坐标
    t0_cap = t0_row.get("qfq_source_capture_id")
    t0_capture = capture_by_id.get(t0_cap) if type(t0_cap) is int else None
    if _is_supplier_rebase_capture(t0_capture) and (
        frozen_capture_id is None or t0_cap != frozen_capture_id
    ):
        return (
            t0_close,
            ep_close,
            "QFQ2_SUPPLIER_REBASED_T0_AND_ENDPOINT_COMPARABLE_NON_PIT",
        )

    # 若冻结 P0 本身即来自当前 t0_cap 且价格在容差内一致，且 [t0_session, session] 已通过
    # qfq_series_economically_comparable 证明全程同经济坐标（如换基后重算的 T0 观察），
    # 则 frozen_p0 与 ep_close 处于同一合法前复权坐标，不应被 without_rebase_span 误拒。
    if (
        frozen_capture_id is not None
        and type(t0_cap) is int
        and t0_cap == frozen_capture_id
        and abs(t0_close - frozen_p0) <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
    ):
        return (
            frozen_p0,
            ep_close,
            "QFQ2_CROSS_CAPTURE_ECONOMICALLY_COMPARABLE_AND_MATCHES_FROZEN_T0_CLOSE",
        )

    without_rebase_span = session == t0_session or qfq_series_comparable_without_rebase(
        by_session,
        t0_session,
        session,
        official_sessions=all_sessions,
    )
    if (
        without_rebase_span
        and abs(t0_close - frozen_p0) <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
    ):
        return (
            frozen_p0,
            ep_close,
            "QFQ2_CROSS_CAPTURE_ECONOMICALLY_COMPARABLE_AND_MATCHES_FROZEN_T0_CLOSE",
        )
    return None, None, "OBSERVATION_P0_DIFFERS_FROM_VERIFIED_T0_RAW"


def _verified_qfq_close(
    *,
    source_symbol: str,
    session: date,
    t0_session: date,
    frozen_p0: Fraction | None,
    coordinate_end_session: date | None = None,
    all_sessions: Sequence[date] | None = None,
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
    trade_status_by_symbol_session: Mapping[tuple[str, date], set[str]],
) -> tuple[Fraction | None, str | None]:
    _, ep_close, reason = _verified_qfq_close_with_basis(
        source_symbol=source_symbol,
        session=session,
        t0_session=t0_session,
        frozen_p0=frozen_p0,
        coordinate_end_session=coordinate_end_session,
        all_sessions=all_sessions,
        qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
        capture_by_id=capture_by_id,
        trade_status_by_symbol_session=trade_status_by_symbol_session,
    )
    return ep_close, reason


def _trade_status_for_session(
    source_symbol: str,
    session: date,
    rows: Mapping[tuple[str, date], set[str]],
) -> str | None:
    statuses = rows.get((source_symbol, session), set())
    return next(iter(statuses)) if len(statuses) == 1 else None


def _terminal_fact_for_endpoint(
    *,
    entity_id: str,
    endpoint_session: date,
    supplied_facts: Mapping[str, Mapping[str, Any]] | None,
    delisting_facts_by_entity: Mapping[str, Mapping[str, Any]],
) -> Mapping[str, Any] | None:
    supplied = (supplied_facts or {}).get(entity_id)
    if supplied is not None:
        return supplied if supplied.get("delisted_by_endpoint") is True else None
    derived = delisting_facts_by_entity.get(entity_id)
    out_date = derived.get("out_date") if derived else None
    if out_date is not None and out_date <= endpoint_session:
        reasons = [
            "DELISTING_TERMINAL_VALUE_MISSING",
            "COMPLETE_UNKNOWN_DELISTING_TERMINAL_VALUE_MISSING",
        ]
        if derived.get("pit_status") != "OBSERVED_AT_CAPTURE":
            reasons.append("DELISTING_DATE_NON_PIT_EVIDENCE")
        return {
            "delisted_by_endpoint": True,
            "terminal_value": None,
            "evidence_verified": False,
            "reason_codes": reasons,
        }
    return None


def _verified_full_qfq_path(
    *,
    source_symbol: str,
    t0_session: date,
    endpoint_session: date,
    path_sessions: Sequence[date],
    frozen_p0: Fraction | None,
    frozen_capture_id: int | None = None,
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
    trade_status_by_symbol_session: Mapping[tuple[str, date], set[str]],
    all_sessions: Sequence[date] | None = None,
    return_effective_p0: bool = False,
    out_failure_reason: list[str] | None = None,
    preindexed_symbol_rows: Mapping[str, Mapping[date, Mapping[str, Any]]]
    | None = None,
) -> dict[date, Fraction] | tuple[Fraction, dict[date, Fraction]] | None:
    """用单次覆盖响应或跨捕获连续经济坐标证明形成严格 T0..endpoint 路径。"""
    if frozen_p0 is None:
        return None
    t0_capture_ids: set[int] = set()
    t0_statuses = trade_status_by_symbol_session.get((source_symbol, t0_session), set())
    if len(t0_statuses) > 1:
        return None
    t0_directory_status = next(iter(t0_statuses)) if t0_statuses else None
    for row in qfq_rows_by_symbol_session.get((source_symbol, t0_session), ()):
        close = _row_is_actual_qfq(
            row,
            directory_trade_status=t0_directory_status,
        )
        capture_id = row.get("qfq_source_capture_id")
        capture = capture_by_id.get(capture_id) if type(capture_id) is int else None
        if (
            close == frozen_p0
            and type(capture_id) is int
            and _capture_covers(
                capture,
                start_session=t0_session,
                end_session=endpoint_session,
            )
        ):
            t0_capture_ids.add(capture_id)
    candidate_paths: list[dict[date, Fraction]] = []
    for capture_id in t0_capture_ids:
        candidate: dict[date, Fraction] = {}
        complete = True
        for session in path_sessions:
            session_statuses = trade_status_by_symbol_session.get(
                (source_symbol, session), set()
            )
            if len(session_statuses) > 1:
                complete = False
                break
            session_directory_status = (
                next(iter(session_statuses)) if session_statuses else None
            )
            values = {
                close
                for row in qfq_rows_by_symbol_session.get((source_symbol, session), ())
                if row.get("qfq_source_capture_id") == capture_id
                and (
                    close := _row_is_actual_qfq(
                        row,
                        directory_trade_status=session_directory_status,
                    )
                )
                is not None
            }
            if len(values) != 1:
                complete = False
                break
            candidate[session] = next(iter(values))
        if complete:
            candidate_paths.append(candidate)
    if candidate_paths:
        first = candidate_paths[0]
        if all(item == first for item in candidate_paths[1:]):
            return (frozen_p0, first) if return_effective_p0 else first
        return None

    # 连续多捕获路径回退：严格核验 [t0_session, endpoint_session] 全路径连续经济可比
    from stock_a.research.d0_price_facts import (
        BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE,
        qfq_series_comparable_without_rebase,
        qfq_series_economically_comparable,
        trade_status_state_from_pg_row,
    )

    by_session = _symbol_session_row_map(
        source_symbol=source_symbol,
        qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
        capture_by_id=capture_by_id,
        preindexed_symbol_rows=preindexed_symbol_rows,
    )
    t0_row = by_session.get(t0_session)
    if t0_row is None:
        return None
    t0_close = _row_is_actual_qfq(t0_row, directory_trade_status=t0_directory_status)
    if t0_close is None:
        return None
    ordered_span = (
        tuple(all_sessions) if all_sessions else tuple([t0_session, *path_sessions])
    )
    if not qfq_series_economically_comparable(
        by_session,
        t0_session,
        endpoint_session,
        official_sessions=ordered_span,
    ):
        return None
    # 优先识别已证供应方除权换基，防止旧/新 P0 差 <= 0.005 时误沿用旧冻结 P0
    t0_cap = t0_row.get("qfq_source_capture_id")
    t0_capture = capture_by_id.get(t0_cap) if type(t0_cap) is int else None
    if _is_supplier_rebase_capture(t0_capture) and (
        frozen_capture_id is None or t0_cap != frozen_capture_id
    ):
        effective_p0 = t0_close
    elif (
        frozen_capture_id is not None
        and type(t0_cap) is int
        and t0_cap == frozen_capture_id
        and abs(t0_close - frozen_p0) <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE
    ):
        effective_p0 = frozen_p0
    elif abs(t0_close - frozen_p0) <= BAOSTOCK_QFQ_PRICE_COMPARE_TOLERANCE and (
        t0_session == endpoint_session
        or qfq_series_comparable_without_rebase(
            by_session,
            t0_session,
            endpoint_session,
            official_sessions=ordered_span,
        )
    ):
        effective_p0 = frozen_p0
    else:
        return None
    cross_path: dict[date, Fraction] = {}
    saw_confirmed_mid_suspension = False
    for session in path_sessions:
        session_statuses = trade_status_by_symbol_session.get(
            (source_symbol, session), set()
        )
        if len(session_statuses) > 1:
            return None
        session_directory_status = (
            next(iter(session_statuses)) if session_statuses else None
        )
        row = by_session.get(session)
        if row is None:
            return None
        close = _row_is_actual_qfq(row, directory_trade_status=session_directory_status)
        if close is None:
            row_trade_state, _ = trade_status_state_from_pg_row(
                row, price_coordinate="FORWARD_ADJUSTED"
            )
            if (
                session_directory_status == "SUSPENDED"
                or row_trade_state == "CONFIRMED_SUSPENSION"
            ):
                saw_confirmed_mid_suspension = True
                continue
            return None
        cross_path[session] = close
    if saw_confirmed_mid_suspension:
        if out_failure_reason is not None:
            out_failure_reason.append("CONFIRMED_MID_PATH_SUSPENSION")
        return None
    return (effective_p0, cross_path) if return_effective_p0 else cross_path


def _resolve_member_endpoint(
    *,
    member: Mapping[str, Any],
    t0_session: date,
    endpoint_session: date,
    path_sessions: Sequence[date],
    all_sessions: Sequence[date],
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
    trade_status_by_symbol_session: Mapping[tuple[str, date], set[str]],
    terminal_value_fact: Mapping[str, Any] | None = None,
    delisting_facts_by_entity: Mapping[str, Mapping[str, Any]] | None = None,
    endpoint_entity_by_symbol_session: Mapping[tuple[str, date], set[str]]
    | None = None,
    preindexed_symbol_rows: Mapping[str, Mapping[date, Mapping[str, Any]]]
    | None = None,
) -> dict[str, Any]:
    symbol = str(member["source_symbol"])
    p0 = member.get("p0")
    if member.get("p0_quality") != "OBSERVED":
        return {
            "return_value": None,
            "quality": "UNKNOWN",
            "quote_age_sessions": None,
            "terminal_value": None,
            "terminal_quality": "NOT_APPLICABLE",
            "reason_codes": list(member.get("reason_codes") or ())
            or ["FROZEN_MEMBER_T0_PRICE_UNKNOWN"],
        }
    member_entity_id = str(member.get("entity_id") or "")
    if endpoint_entity_by_symbol_session and member_entity_id:
        observed_entities = endpoint_entity_by_symbol_session.get(
            (symbol, endpoint_session)
        )
        if observed_entities and observed_entities != {member_entity_id}:
            return {
                "return_value": None,
                "quality": "UNKNOWN",
                "quote_age_sessions": None,
                "terminal_value": None,
                "terminal_quality": "NOT_APPLICABLE",
                "reason_codes": ["ENDPOINT_SYMBOL_ENTITY_IDENTITY_CONFLICT"],
            }
    frozen_capture_id = member.get("price_source_capture_id")
    if type(frozen_capture_id) is not int or frozen_capture_id <= 0:
        frozen_capture_id = _parse_qfq_capture_from_coord(member.get("coordinate_id"))
    effective_p0, actual_endpoint, endpoint_reason = _verified_qfq_close_with_basis(
        source_symbol=symbol,
        session=endpoint_session,
        t0_session=t0_session,
        frozen_p0=p0,
        frozen_capture_id=frozen_capture_id,
        coordinate_end_session=endpoint_session,
        all_sessions=all_sessions,
        qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
        capture_by_id=capture_by_id,
        trade_status_by_symbol_session=trade_status_by_symbol_session,
        preindexed_symbol_rows=preindexed_symbol_rows,
    )
    if actual_endpoint is not None and effective_p0 is not None:
        return {
            "return_value": actual_endpoint / effective_p0 - 1,
            "quality": "OBSERVED",
            "quote_age_sessions": None,
            "terminal_value": None,
            "terminal_quality": "NOT_APPLICABLE",
            "reason_codes": [
                endpoint_reason
                or "QFQ2_CAPTURE_COVERS_T0_ENDPOINT_AND_MATCHES_FROZEN_T0_CLOSE"
            ],
        }

    resolved_terminal = terminal_value_fact
    if resolved_terminal is None:
        resolved_terminal = _terminal_fact_for_endpoint(
            entity_id=str(member["entity_id"]),
            endpoint_session=endpoint_session,
            supplied_facts=None,
            delisting_facts_by_entity=delisting_facts_by_entity or {},
        )
    if resolved_terminal and resolved_terminal.get("delisted_by_endpoint") is True:
        terminal_value = _fraction_value(resolved_terminal.get("terminal_value"))
        coordinate_verified = (
            terminal_value == 0 or resolved_terminal.get("coordinate_verified") is True
        )
        evaluated = evaluate_delisting_terminal_return(
            t0_close=p0,
            terminal_value=terminal_value,
            terminal_evidence_verified=(
                resolved_terminal.get("evidence_verified") is True
                and coordinate_verified
            ),
        )
        terminal_quality = (
            "OBSERVED" if evaluated.get("quality") == "OBSERVED" else "UNKNOWN"
        )
        return {
            "return_value": evaluated.get("return_value"),
            "quality": str(evaluated.get("quality") or "UNKNOWN"),
            "quote_age_sessions": None,
            "terminal_value": terminal_value
            if terminal_quality == "OBSERVED"
            else None,
            "terminal_quality": terminal_quality,
            "reason_codes": [
                *list(resolved_terminal.get("reason_codes") or ()),
                str(evaluated.get("reason") or "DELISTING_TERMINAL_VALUE_UNKNOWN"),
            ],
        }

    endpoint_status = _trade_status_for_session(
        symbol, endpoint_session, trade_status_by_symbol_session
    )
    if endpoint_status != "SUSPENDED":
        return {
            "return_value": None,
            "quality": "UNKNOWN",
            "quote_age_sessions": None,
            "terminal_value": None,
            "terminal_quality": "NOT_APPLICABLE",
            "reason_codes": [endpoint_reason or "ENDPOINT_PRICE_UNKNOWN"],
        }

    end_index = all_sessions.index(endpoint_session)
    t0_index = all_sessions.index(t0_session)
    last_actual: tuple[date, Fraction, Fraction, str | None] | None = None
    for session in reversed(all_sessions[t0_index:end_index]):
        est_p0, value, proof = _verified_qfq_close_with_basis(
            source_symbol=symbol,
            session=session,
            t0_session=t0_session,
            frozen_p0=p0,
            frozen_capture_id=frozen_capture_id,
            coordinate_end_session=endpoint_session,
            all_sessions=all_sessions,
            qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
            capture_by_id=capture_by_id,
            trade_status_by_symbol_session=trade_status_by_symbol_session,
            preindexed_symbol_rows=preindexed_symbol_rows,
        )
        if value is not None and est_p0 is not None:
            last_actual = (session, est_p0, value, proof)
            break
    if last_actual is None:
        return {
            "return_value": None,
            "quality": "UNKNOWN",
            "quote_age_sessions": None,
            "terminal_value": None,
            "terminal_quality": "NOT_APPLICABLE",
            "reason_codes": ["SUSPENSION_LAST_ACTUAL_QFQ_CLOSE_UNPROVEN"],
        }
    last_day, est_p0, last_close, coordinate_proof = last_actual
    last_index = all_sessions.index(last_day)
    if (
        _trade_status_for_session(symbol, last_day, trade_status_by_symbol_session)
        != "TRADING"
    ):
        return {
            "return_value": None,
            "quality": "UNKNOWN",
            "quote_age_sessions": None,
            "terminal_value": None,
            "terminal_quality": "NOT_APPLICABLE",
            "reason_codes": ["LAST_ACTUAL_QUOTE_TRADE_STATUS_NOT_PROVED"],
        }
    if any(
        _trade_status_for_session(symbol, day, trade_status_by_symbol_session)
        != "SUSPENDED"
        for day in all_sessions[last_index + 1 : end_index + 1]
    ):
        return {
            "return_value": None,
            "quality": "UNKNOWN",
            "quote_age_sessions": None,
            "terminal_value": None,
            "terminal_quality": "NOT_APPLICABLE",
            "reason_codes": ["SUSPENSION_INTERVAL_NOT_CONTINUOUSLY_PROVED"],
        }
    quote_age = end_index - last_index
    estimate = evaluate_suspension_marked_estimate(
        trade_status="CONFIRMED_SUSPENSION",
        t0_close=est_p0,
        last_actual_close=last_close,
        quote_age_sessions=quote_age,
        basis_verified=True,
        adjustment_factor=Fraction(1),
    )
    if estimate.get("quality") != "MARKED_ESTIMATE":
        return {
            "return_value": None,
            "quality": "UNKNOWN",
            "quote_age_sessions": None,
            "terminal_value": None,
            "terminal_quality": "NOT_APPLICABLE",
            "reason_codes": [
                str(estimate.get("reason") or "SUSPENSION_ESTIMATE_UNKNOWN")
            ],
        }
    return {
        "return_value": estimate["return_value"],
        "quality": "MARKED_ESTIMATE",
        "quote_age_sessions": int(estimate["quote_age_sessions"]),
        "terminal_value": None,
        "terminal_quality": "NOT_APPLICABLE",
        "reason_codes": [
            str(estimate["reason"]),
            coordinate_proof
            or "QFQ2_CAPTURE_COVERS_T0_LAST_QUOTE_AND_MATCHES_FROZEN_T0_CLOSE",
        ],
    }


def _is_permanent_unknown_reasons(
    reasons: Sequence[str] | None, *, benchmark_kind: str | None = None
) -> bool:
    """仅将已证永久不可知或合法不适用视作完成态，不把暂缺前置永久锁死。"""
    return is_permanent_unknown_forward_reasons(reasons, benchmark_kind=benchmark_kind)


def _is_valid_frozen_benchmark_members(
    kind: str,
    members: Sequence[Mapping[str, Any]],
    *,
    coverage_ratio: Fraction | None = None,
) -> bool:
    """校验已冻结基准成员集合的结构、等权与市场首次门槛合法性（委托 domain 纯函数）。"""
    return is_valid_frozen_benchmark_members(
        kind,
        entity_ids=[
            str(m["entity_id"]) if m.get("entity_id") else None for m in members
        ],
        weights=[m.get("weight") for m in members],
        coverage_ratio=coverage_ratio,
    )


def _basket_endpoint(
    *,
    members: Sequence[Mapping[str, Any]],
    endpoint_session: date,
    path_sessions: Sequence[date],
    t0_session: date,
    all_sessions: Sequence[date],
    qfq_rows_by_symbol_session: Mapping[tuple[str, date], Sequence[Mapping[str, Any]]],
    capture_by_id: Mapping[int, Mapping[str, Any]],
    trade_status_by_symbol_session: Mapping[tuple[str, date], set[str]],
    terminal_value_facts: Mapping[str, Mapping[str, Any]] | None = None,
    delisting_facts_by_entity: Mapping[str, Mapping[str, Any]] | None = None,
    freeze_reason_codes: Sequence[str] = (),
    benchmark_kind: str | None = None,
    coverage_ratio: Fraction | None = None,
    endpoint_entity_by_symbol_session: Mapping[tuple[str, date], set[str]]
    | None = None,
    compute_path_metrics: bool = True,
    preindexed_symbol_rows: Mapping[str, Mapping[date, Mapping[str, Any]]]
    | None = None,
    member_endpoint_cache: dict[tuple[Any, ...], dict[str, Any]] | None = None,
    full_path_cache: dict[tuple[Any, ...], tuple[Any, tuple[str, ...]]] | None = None,
) -> dict[str, Any]:
    if not members or freeze_reason_codes:
        return {
            "outcome_quality": "UNKNOWN",
            "basket_member_count": len(members),
            "evaluable_member_count": 0,
            "estimated_member_count": 0,
            "max_quote_age_sessions": None,
            "endpoint_return": None,
            "mfe_close": None,
            "mae_close": None,
            "mdd_close": None,
            "reason_codes": list(freeze_reason_codes)
            or ["FIXED_BASKET_HAS_NO_MEMBERS"],
        }
    if benchmark_kind == "MARKET" and not _is_valid_frozen_benchmark_members(
        "MARKET", members, coverage_ratio=coverage_ratio
    ):
        market_reasons: list[str] = []
        if len(members) < 2:
            market_reasons.append("MARKET_BENCHMARK_UNDER_MIN_MEMBERS_2")
        if coverage_ratio is not None and coverage_ratio < Fraction(4, 5):
            market_reasons.append("MARKET_BENCHMARK_COVERAGE_BELOW_0_8")
        if not market_reasons:
            market_reasons.append("FIXED_T0_WEIGHTS_DO_NOT_SUM_TO_ONE")
        return {
            "outcome_quality": "UNKNOWN",
            "basket_member_count": 0,
            "evaluable_member_count": 0,
            "estimated_member_count": 0,
            "max_quote_age_sessions": None,
            "endpoint_return": None,
            "mfe_close": None,
            "mae_close": None,
            "mdd_close": None,
            "reason_codes": market_reasons,
        }
    weight_total = sum((m["weight"] for m in members), Fraction(0))
    if weight_total != Fraction(1):
        return {
            "outcome_quality": "UNKNOWN",
            "basket_member_count": len(members),
            "evaluable_member_count": 0,
            "estimated_member_count": 0,
            "max_quote_age_sessions": None,
            "endpoint_return": None,
            "mfe_close": None,
            "mae_close": None,
            "mdd_close": None,
            "reason_codes": ["FIXED_T0_WEIGHTS_DO_NOT_SUM_TO_ONE"],
        }

    eff_preindexed = preindexed_symbol_rows
    if eff_preindexed is None and len(members) >= 2:
        eff_preindexed = _build_symbol_session_row_index(
            qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
            capture_by_id=capture_by_id,
        )

    member_results: list[tuple[Mapping[str, Any], dict[str, Any]]] = []
    endpoint_terms: list[Fraction] = []
    estimated_count = 0
    quote_ages: list[int] = []
    path_sessions_tuple = tuple(path_sessions)
    for member in members:
        m_entity_id = str(member["entity_id"])
        m_symbol = str(member["source_symbol"])
        m_p0 = member.get("p0")
        m_p0_q = member.get("p0_quality")
        m_coord_id = member.get("coordinate_id")
        m_cap = member.get("price_source_capture_id")
        m_term_fact = _terminal_fact_for_endpoint(
            entity_id=m_entity_id,
            endpoint_session=endpoint_session,
            supplied_facts=terminal_value_facts,
            delisting_facts_by_entity=delisting_facts_by_entity or {},
        )
        m_reasons_key = (
            tuple(member.get("reason_codes") or ()) if m_p0_q != "OBSERVED" else ()
        )
        m_cache_key = (
            (
                m_symbol,
                m_entity_id,
                t0_session,
                endpoint_session,
                path_sessions_tuple,
                m_p0,
                m_p0_q,
                m_coord_id,
                m_cap,
                m_reasons_key,
                (
                    (
                        m_term_fact.get("quality"),
                        m_term_fact.get("terminal_value"),
                        m_term_fact.get("reason"),
                    )
                    if isinstance(m_term_fact, Mapping)
                    else None
                ),
            )
            if member_endpoint_cache is not None
            else None
        )
        if m_cache_key is not None and m_cache_key in member_endpoint_cache:
            result = member_endpoint_cache[m_cache_key]
        else:
            result = _resolve_member_endpoint(
                member=member,
                t0_session=t0_session,
                endpoint_session=endpoint_session,
                path_sessions=path_sessions,
                all_sessions=all_sessions,
                qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
                capture_by_id=capture_by_id,
                trade_status_by_symbol_session=trade_status_by_symbol_session,
                terminal_value_fact=m_term_fact,
                endpoint_entity_by_symbol_session=endpoint_entity_by_symbol_session,
                preindexed_symbol_rows=eff_preindexed,
            )
            if m_cache_key is not None:
                member_endpoint_cache[m_cache_key] = result
        member_results.append((member, result))
        if result["return_value"] is not None:
            endpoint_terms.append(member["weight"] * result["return_value"])
            if result["quality"] == "MARKED_ESTIMATE":
                estimated_count += 1
                if result["quote_age_sessions"] is not None:
                    quote_ages.append(int(result["quote_age_sessions"]))

    evaluable_count = len(endpoint_terms)
    initial_p0_incomplete = any(
        m.get("p0_quality") != "OBSERVED" or m.get("p0") is None for m in members
    )
    if initial_p0_incomplete:
        # 合同§11.9：任一必要初始T0 P0未准备时，该基准必须为UNKNOWN，不得降为PARTIAL_UNVALUED。
        endpoint_return: Fraction | None = None
        quality = "UNKNOWN"
    elif evaluable_count == len(members):
        endpoint_return = _pairwise_fraction_sum(endpoint_terms)
        quality = "MARKED_ESTIMATE" if estimated_count else "OBSERVED"
    elif evaluable_count:
        endpoint_return = None
        quality = "PARTIAL_UNVALUED"
    else:
        endpoint_return = None
        quality = "UNKNOWN"
    reasons = sorted(
        {
            reason
            for member, result in member_results
            for reason in list(member.get("reason_codes") or ())
            + list(result.get("reason_codes", ()))
        }
    )
    if initial_p0_incomplete:
        reasons = sorted(set(reasons) | {"BASKET_INITIAL_T0_P0_INCOMPLETE"})
        missing_p0_members = [
            m
            for m in members
            if m.get("p0_quality") != "OBSERVED" or m.get("p0") is None
        ]
        if missing_p0_members and all(
            "T0_MEMBER_CONFIRMED_SUSPENDED" in set(m.get("reason_codes") or ())
            and not (
                set(m.get("reason_codes") or ())
                & {
                    "T0_QFQ_PRICE_MISSING",
                    "T0_QFQ_PRICE_CAPTURE_CONFLICT",
                    "T0_OFFICIAL_TRADE_STATUS_CONFLICT",
                }
            )
            for m in missing_p0_members
        ):
            reasons = sorted(
                set(reasons) | {"COMPLETE_UNKNOWN_BASKET_T0_CONFIRMED_SUSPENDED"}
            )

    # 严格路径指标只用每个会话均有同T0锚定坐标的实际收盘；估值不填造OHLC/close。
    closes: dict[str, dict[date, tuple[Fraction | None, str | None, str]]] = {}
    strict_path_complete = True
    strict_path_confirmed_mid_suspension = False
    strict_path_other_incomplete = False
    for member in members:
        sym = str(member["source_symbol"])
        member_frozen_cap = member.get("price_source_capture_id")
        if type(member_frozen_cap) is not int or member_frozen_cap <= 0:
            member_frozen_cap = _parse_qfq_capture_from_coord(
                member.get("coordinate_id")
            )
        p_cache_key = (
            (
                sym,
                t0_session,
                endpoint_session,
                path_sessions_tuple,
                member.get("p0"),
                member_frozen_cap,
            )
            if full_path_cache is not None
            else None
        )
        if p_cache_key is not None and p_cache_key in full_path_cache:
            full_path_res, cached_fail_reasons = full_path_cache[p_cache_key]
            path_fail_reason = list(cached_fail_reasons)
        else:
            path_fail_reason = []
            full_path_res = _verified_full_qfq_path(
                source_symbol=sym,
                t0_session=t0_session,
                endpoint_session=endpoint_session,
                path_sessions=path_sessions,
                frozen_p0=member.get("p0"),
                frozen_capture_id=member_frozen_cap,
                qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
                capture_by_id=capture_by_id,
                trade_status_by_symbol_session=trade_status_by_symbol_session,
                all_sessions=all_sessions,
                return_effective_p0=True,
                out_failure_reason=path_fail_reason,
                preindexed_symbol_rows=eff_preindexed,
            )
            if p_cache_key is not None:
                full_path_cache[p_cache_key] = (full_path_res, tuple(path_fail_reason))
        if full_path_res is None:
            strict_path_complete = False
            if "CONFIRMED_MID_PATH_SUSPENSION" in path_fail_reason:
                strict_path_confirmed_mid_suspension = True
            else:
                strict_path_other_incomplete = True
        elif compute_path_metrics and strict_path_complete:
            anchor_token = f"T0_ANCHORED:{t0_session.isoformat()}:{sym}"
            effective_p0_path, full_path = full_path_res
            close_map: dict[date, tuple[Fraction | None, str | None, str]] = {
                t0_session: (effective_p0_path, anchor_token, "OBSERVED")
            }
            for session, close_value in full_path.items():
                close_map[session] = (close_value, anchor_token, "OBSERVED")
            closes[sym] = close_map

    if not strict_path_complete or not compute_path_metrics:
        strict_mfe = strict_mae = strict_mdd = None
    else:
        path_metrics = compute_fixed_basket_path(
            member_weights={str(m["source_symbol"]): m["weight"] for m in members},
            closes_by_symbol_session=closes,
            t0_session=t0_session,
            path_sessions=path_sessions,
        )
        strict_mfe = path_metrics.get("mfe_close")
        strict_mae = path_metrics.get("mae_close")
        strict_mdd = path_metrics.get("mdd_close")
    if quality == "MARKED_ESTIMATE":
        reasons.append("ESTIMATED_ENDPOINT_EXCLUDED_FROM_STRICT_CLOSE_PATH")
    if strict_path_complete:
        reasons.append(
            "STRICT_PATH_QFQ2_RESPONSE_COVERS_T0_THROUGH_ENDPOINT_AND_MATCHES_FROZEN_T0_CLOSE"
        )
    elif quality != "MARKED_ESTIMATE":
        if strict_path_confirmed_mid_suspension and not strict_path_other_incomplete:
            reasons.append(
                "CONFIRMED_MID_PATH_SUSPENSION_EXCLUDED_FROM_STRICT_CLOSE_PATH"
            )
        else:
            reasons.append("STRICT_CLOSE_PATH_INCOMPLETE")
    return {
        "outcome_quality": quality,
        "basket_member_count": len(members),
        "evaluable_member_count": evaluable_count,
        "estimated_member_count": estimated_count,
        "max_quote_age_sessions": max(quote_ages) if quote_ages else None,
        "endpoint_return": endpoint_return,
        "mfe_close": strict_mfe,
        "mae_close": strict_mae,
        "mdd_close": strict_mdd,
        "reason_codes": sorted(set(reasons)),
    }


def _read_frozen_members(
    cursor: Any, *, t0_session: date
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    cursor.execute(
        """SELECT benchmark_kind, benchmark_ref_id, member_entity_id, source_symbol,
                  t0_p0_numerator, t0_p0_denominator, t0_p0_quality,
                  coordinate_id, coordinate_quality, price_source_capture_id,
                  weight_numerator, weight_denominator, reason_codes
           FROM stock.formal_forward_benchmark_members
           WHERE t0_session=%s
           ORDER BY benchmark_kind, benchmark_ref_id, member_entity_id""",
        (t0_session,),
    )
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in cursor.fetchall():
        grouped.setdefault((str(row[0]), str(row[1])), []).append(
            {
                "entity_id": str(row[2]),
                "source_symbol": str(row[3]),
                "p0": _to_fraction(row[4], row[5]),
                "p0_quality": str(row[6]),
                "coordinate_id": row[7],
                "coordinate_quality": str(row[8]),
                "price_source_capture_id": row[9],
                "weight": _to_fraction(row[10], row[11]),
                "reason_codes": list(row[12] or ()),
            }
        )
    return grouped


def _members_for_tdx_board(
    *,
    board_kind: str,
    board_id: str,
    members_by_snapshot_board: Mapping[tuple[int, str, str], set[str]],
    verified_snapshots_by_kind: Mapping[str, Sequence[int]],
    source_to_entity: Mapping[str, str],
    price_info_by_symbol: Mapping[str, Mapping[str, Any]],
    reason_prefix: str,
    unmapped_boards_by_snapshot: Mapping[tuple[int, str, str], int] | None = None,
    snapshot_meta_by_id: Mapping[int, Mapping[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    snapshots = tuple(verified_snapshots_by_kind.get(board_kind, ()))
    if not snapshots:
        return [], [f"{reason_prefix}_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT"]
    observed_sets: list[set[str]] = []
    extra_meta_reasons: list[str] = []
    for snapshot_id in snapshots:
        key = (snapshot_id, board_kind, board_id)
        if key not in members_by_snapshot_board:
            return [], [f"{reason_prefix}_BOARD_ABSENT_FROM_T0_SNAPSHOT"]
        if (unmapped_boards_by_snapshot or {}).get(key, 0) > 0:
            return [], [f"{reason_prefix}_T0_BOARD_HAS_UNMAPPED_MEMBER_SLOT"]
        observed_sets.append(members_by_snapshot_board[key])
        meta = (snapshot_meta_by_id or {}).get(snapshot_id)
        if meta and meta.get("is_descriptive_non_pit"):
            extra_meta_reasons.append("T0_TDX_SNAPSHOT_NON_PIT_DESCRIPTIVE")
            obs_iso = meta.get("observed_at_iso")
            if obs_iso:
                extra_meta_reasons.append(f"T0_TDX_OBSERVED_AT:{obs_iso}")
    if any(member_set != observed_sets[0] for member_set in observed_sets[1:]):
        return [], [f"{reason_prefix}_T0_MEMBERSHIP_SNAPSHOT_CONFLICT"]
    source_symbols = sorted(observed_sets[0])
    if not source_symbols:
        return [], [f"{reason_prefix}_T0_BOARD_HAS_NO_MEMBERS"]
    if any(symbol not in source_to_entity for symbol in source_symbols):
        return [], [f"{reason_prefix}_T0_MEMBER_IDENTITY_UNKNOWN"]
    weight = Fraction(1, len(source_symbols))
    result: list[dict[str, Any]] = []
    for symbol in source_symbols:
        pinfo = dict(price_info_by_symbol.get(symbol) or {})
        result.append(
            {
                "entity_id": source_to_entity[symbol],
                "source_symbol": symbol,
                "p0": pinfo.get("p0"),
                "p0_quality": pinfo.get("p0_quality", "UNKNOWN"),
                "coordinate_id": pinfo.get("coordinate_id"),
                "coordinate_quality": pinfo.get("coordinate_quality", "UNKNOWN"),
                "price_source_capture_id": pinfo.get("price_source_capture_id"),
                "weight": weight,
                "reason_codes": sorted(
                    set(
                        list(pinfo.get("reason_codes") or ())
                        + ["T0_MEMBER_SOURCE_VALID_ON_DATE_REQUIRES_NON_PIT_READING"]
                        + extra_meta_reasons
                    )
                ),
            }
        )
    return result, []


def _existing_confirmed_na_support_targets(
    cursor: Any, *, t0_session: date
) -> set[str]:
    """按观察自身精确识别已合法证明 T0 无支持概念的 target_key，不按组级 UNRESOLVED 锁死其他观察。"""
    cursor.execute(
        """SELECT target_key, benchmark_ref_id, reason_codes
           FROM stock.formal_forward_benchmarks
           WHERE t0_session=%s AND benchmark_kind='SUPPORT_CONCEPT'""",
        (t0_session,),
    )
    rows_by_target: dict[str, list[tuple[str, list[str]]]] = {}
    for target_key, ref_id, reasons in cursor.fetchall():
        rows_by_target.setdefault(str(target_key), []).append(
            (str(ref_id), list(reasons or ()))
        )
    confirmed_targets: set[str] = set()
    for target_key, items in rows_by_target.items():
        if items and all(
            ref_id == "UNRESOLVED"
            and is_permanent_unknown_forward_reasons(
                reasons, benchmark_kind="SUPPORT_CONCEPT"
            )
            for ref_id, reasons in items
        ):
            confirmed_targets.add(target_key)
    return confirmed_targets


def _read_existing_frozen_target_refs(
    cursor: Any,
    *,
    t0_session: date,
    frozen_members: Mapping[tuple[str, str], Sequence[Mapping[str, Any]]],
) -> dict[tuple[str, str], tuple[str, int | None, int | None]]:
    """读取已有有效且跨期限一致冻结成员的(target_key, benchmark_kind)原冻结引用与覆盖率。"""
    cursor.execute(
        """SELECT target_key, benchmark_kind, benchmark_ref_id,
                  coverage_ratio_num, coverage_ratio_den
           FROM stock.formal_forward_benchmarks
           WHERE t0_session=%s
           ORDER BY horizon ASC""",
        (t0_session,),
    )
    candidates_by_key: dict[
        tuple[str, str], dict[str, tuple[int | None, int | None]]
    ] = {}
    valid_cache: dict[tuple[str, str, int | None, int | None], bool] = {}
    for target_key, kind, ref_id, cov_num, cov_den in cursor.fetchall():
        kind_str = str(kind)
        ref_str = str(ref_id)
        cache_k = (kind_str, ref_str, cov_num, cov_den)
        is_valid = valid_cache.get(cache_k)
        if is_valid is None:
            members = frozen_members.get((kind_str, ref_str), ())
            cov_ratio = _to_fraction(cov_num, cov_den) if kind_str == "MARKET" else None
            is_valid = _is_valid_frozen_benchmark_members(
                kind_str, members, coverage_ratio=cov_ratio
            )
            valid_cache[cache_k] = is_valid
        if not is_valid:
            continue
        key = (str(target_key), kind_str)
        existing_cov = candidates_by_key.setdefault(key, {}).get(ref_str)
        if existing_cov is None or (
            existing_cov == (None, None) and cov_num is not None and cov_den is not None
        ):
            candidates_by_key[key][ref_str] = (cov_num, cov_den)
    frozen_refs: dict[tuple[str, str], tuple[str, int | None, int | None]] = {}
    for key, ref_map in candidates_by_key.items():
        # 跨期限存在多个不同有效冻结引用时不随意按最早horizon挑选，交由T0合法输入重新收敛。
        if len(ref_map) == 1:
            ref_str, (cov_num, cov_den) = next(iter(ref_map.items()))
            frozen_refs[key] = (ref_str, cov_num, cov_den)
    return frozen_refs


def _is_valid_frozen_control_rows(rows: Sequence[tuple[Any, ...]]) -> bool:
    """校验已存M5控制组行是否结构完整且逐成员等权（委托 domain 纯函数）。"""
    normalized = [
        (
            int(row[0]),
            str(row[1]) if row[1] is not None else None,
            str(row[2]) if row[2] is not None else None,
            str(row[3]),
            int(row[4]),
            _to_fraction(row[7], row[8]),
        )
        for row in rows
    ]
    return is_valid_frozen_m5_controls(normalized)


def _output_is_complete(
    quality: Any,
    reason_codes: Sequence[str] | None,
    *,
    benchmark_kind: str | None = None,
) -> bool:
    return is_forward_output_complete(
        quality, reason_codes, benchmark_kind=benchmark_kind
    )


def produce_formal_benchmarks_and_m5_for_t0(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    research_cutoff: date,
    terminal_value_facts: Mapping[str, Mapping[str, Any]] | None = None,
    current_job_id: UUID | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
) -> dict[str, Any]:
    """为真实T0观察冻结成员/权重，只结算已到期会话，并保存独立估值质量。

    `terminal_value_facts` 是供合法类型化事实验证使用的可选输入，键为稳定entity_id，
    每项需含 `delisted_by_endpoint=True`、`terminal_value` 与 `evidence_verified=True`；
    非零终值还须有 `coordinate_verified=True`。正常任务不传该参数；没有合法PG终值事实时不推断0，写UNKNOWN。
    """
    if t0_session > research_cutoff:
        raise ValueError("T0不得晚于研究截止日")
    effective_guard_days = (
        max_unconfirmed_invalidation_days
        if max_unconfirmed_invalidation_days is not None or current_job_id is not None
        else 15
    )
    _, _, revision, sessions = _load_calendar(research_cutoff)
    if t0_session not in sessions:
        raise ValueError("T0不在官方交易日历中")
    t0_idx = sessions.index(t0_session)
    due_horizons = {
        h: sessions[t0_idx + h]
        for h in _FORWARD_HORIZONS
        if t0_idx + h < len(sessions) and sessions[t0_idx + h] <= research_cutoff
    }
    max_due = max(due_horizons, default=0)
    window_sessions = tuple(sessions[t0_idx : t0_idx + max_due + 1])
    all_path_sessions = tuple(sessions[t0_idx + 1 : t0_idx + max_due + 1])

    with _transaction(config, write=False, statement_timeout_ms=90000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT id, rule_id, entity_type, entity_id, source_symbol,
                      enrollment_kind, t0_p0_numerator, t0_p0_denominator,
                      t0_qfq_coordinate_id, t0_rps20_num, t0_rps20_den,
                      t0_pos60_num, t0_pos60_den, t0_amt20_num, t0_amt20_den,
                      t0_industry_id, t0_board_type, t0_is_st, t0_safety_gate_passed,
                      episode_id, event_id, t0_p0_quality, t0_qfq_coordinate_quality,
                      t0_rps20_quality, t0_pos60_quality, t0_amt20_quality,
                      t0_industry_quality, t0_board_quality, t0_is_st_quality,
                      t0_safety_gate_quality, t0_identity_quality, time_lane
               FROM stock.formal_research_observations
               WHERE t0_session=%s
               ORDER BY id""",
            (t0_session,),
        )
        obs_rows = [r for r in cursor.fetchall() if r[5] in _MATURE_ENROLLMENT_KINDS]
        if not obs_rows:
            return {
                "status": "NO_OBSERVATIONS",
                "t0_session": t0_session.isoformat(),
                "benchmarks_inserted": 0,
                "controls_inserted": 0,
                "outcomes_inserted": 0,
                "target_outcomes_inserted": 0,
                "members_frozen": 0,
            }
        # 按每条观察自身的 time_lane 独立执行时间语义：H/NON_PIT 按业务交易日与来源可得性，
        # L/LATE 严格执行 recorded_at/observed_at < cutoff+1 防前视，绝不以全日 any() 混淆。
        cursor.execute(
            """SELECT e.rule_id, e.entity_id, e.source_symbol, e.board_kind, e.is_st,
                      e.universe_status, e.state, s.safety_state,
                      p.pos60_exact_numerator, p.pos60_exact_denominator,
                      p.pos60_quality,
                      p.liquidity_mean20_exact_numerator,
                      p.liquidity_mean20_exact_denominator,
                      p.liquidity_mean20_quality, c.rps20_exact, c.rps20_quality
               FROM stock.formal_cohort_evaluations e
               LEFT JOIN stock.source_pool_seed_day_facts s
                 ON s.target_session=e.target_session AND s.source_symbol=e.source_symbol
                AND s.producer_version='SOURCE_POOL_SEED_CORE_PROFILE_R2'
               LEFT JOIN stock.source_symbol_price_profiles p
                 ON p.target_session=e.target_session AND p.source_symbol=e.source_symbol
               LEFT JOIN stock.source_cross_section_day_facts c
                 ON c.target_session=e.target_session AND c.source_symbol=e.source_symbol
               WHERE e.target_session=%s AND e.entity_type='STOCK'
               ORDER BY e.rule_id, e.entity_id""",
            (t0_session,),
        )
        evaluation_rows = cursor.fetchall()
        cursor.execute(
            """SELECT target_entity_id, board_kind, primary_industry_id,
                      algorithm_support_board_id, support_status, reason_code,
                      candidate_count, qualified_candidate_count,
                      (recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
               FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s AND trade_date<=%s""",
            (research_cutoff, t0_session, research_cutoff),
        )
        loo_rows_all = cursor.fetchall()
        cursor.execute(
            """SELECT f.target_entity_id, f.board_kind, f.algorithm_support_board_id,
                      f.support_status, f.candidate_count,
                      count(c.id)::bigint,
                      count(*) FILTER (WHERE c.is_selected_support)::bigint,
                      max(c.board_id) FILTER (WHERE c.is_selected_support),
                      f.reason_code,
                      COALESCE(
                          array_agg(DISTINCT c.board_id) FILTER (WHERE c.board_id IS NOT NULL),
                          ARRAY[]::text[]
                      ),
                      (f.recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
               FROM stock.r03_sector_loo_support_facts f
               LEFT JOIN stock.r03_sector_loo_candidate_facts c ON c.loo_fact_id=f.id
               WHERE f.trade_date=%s AND f.trade_date<=%s AND f.board_kind='CONCEPT'
               GROUP BY f.id, f.target_entity_id, f.board_kind,
                        f.algorithm_support_board_id, f.support_status, f.candidate_count,
                        f.reason_code, f.recorded_at""",
            (research_cutoff, t0_session, research_cutoff),
        )
        loo_concept_quality_rows_all = cursor.fetchall()
        cursor.execute(
            """SELECT module_code, completeness_status
               FROM stock.module_session_completeness
               WHERE target_session=%s
                 AND scope_key='DEFAULT'
                 AND module_code IN ('R03_SECTOR_LOO', 'CORE_PROFILE', 'CROSS_SECTION')""",
            (t0_session,),
        )
        t0_upstream_ledger_status = {str(r[0]): str(r[1]) for r in cursor.fetchall()}
        obs_stock_symbols = sorted(
            {str(r[4]) for r in obs_rows if r[2] == "STOCK" and r[4]}
        )
        t0_profile_present_symbols: set[str] = set()
        t0_cs_present_symbols: set[str] = set()
        if obs_stock_symbols:
            cursor.execute(
                """SELECT DISTINCT source_symbol
                   FROM stock.source_symbol_price_profiles
                   WHERE target_session=%s AND source_symbol=ANY(%s::text[])""",
                (t0_session, obs_stock_symbols),
            )
            t0_profile_present_symbols = {str(r[0]) for r in cursor.fetchall()}
            cursor.execute(
                """SELECT DISTINCT source_symbol
                   FROM stock.source_cross_section_day_facts
                   WHERE target_session=%s AND source_symbol=ANY(%s::text[])""",
                (t0_session, obs_stock_symbols),
            )
            t0_cs_present_symbols = {str(r[0]) for r in cursor.fetchall()}
        cursor.execute(
            """SELECT e.id,e.episode_key,e.board_kind,e.board_id,
                      b.entity_id,b.weight,b.p_price,
                      (e.recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
               FROM stock.r03_sector_rotation_episodes e
               JOIN stock.r03_sector_rotation_basket_members b ON b.episode_id=e.id
               WHERE e.t0_session=%s AND e.t0_session<=%s
               ORDER BY e.board_kind,e.board_id,e.episode_key,b.entity_id""",
            (research_cutoff, t0_session, research_cutoff),
        )
        rotation_basket_rows_all = cursor.fetchall()

        cursor.execute(
            """SELECT source_symbol, session_date, qfq_close, qfq_price_quality,
                      qfq_bar_status, qfq_source_capture_id, qfq_adjustflag,
                      qfq_tradestatus_value, qfq_tradestatus_quality,
                      raw_tradestatus_value, raw_tradestatus_quality,
                      qfq_close_quality, qfq_preclose, qfq_preclose_quality,
                      raw_close, raw_close_quality, raw_preclose, raw_preclose_quality,
                      CASE WHEN qfq_adjustflag::text = '2' THEN 'FORWARD_ADJUSTED' ELSE NULL END AS qfq_price_coordinate
               FROM stock.source_raw_daily
               WHERE session_date=ANY(%s)
               ORDER BY source_symbol, session_date""",
            (list(window_sessions),),
        )
        qfq_rows = cursor.fetchall()
        qfq_rows_by_symbol_session: dict[tuple[str, date], list[dict[str, Any]]] = {}
        capture_ids: set[int] = set()
        for r in qfq_rows:
            row = {
                "source_symbol": str(r[0]),
                "session_date": r[1],
                "qfq_close": r[2],
                "qfq_price_quality": r[3],
                "qfq_bar_status": r[4],
                "qfq_source_capture_id": r[5],
                "qfq_adjustflag": r[6],
                "qfq_tradestatus_value": r[7],
                "qfq_tradestatus_quality": r[8],
                "raw_tradestatus_value": r[9],
                "raw_tradestatus_quality": r[10],
                "qfq_close_quality": r[11],
                "qfq_preclose": r[12],
                "qfq_preclose_quality": r[13],
                "raw_close": r[14],
                "raw_close_quality": r[15],
                "raw_preclose": r[16],
                "raw_preclose_quality": r[17],
                "qfq_price_coordinate": r[18],
            }
            qfq_rows_by_symbol_session.setdefault(
                (row["source_symbol"], r[1]), []
            ).append(row)
            if type(r[5]) is int and r[5] > 0:
                capture_ids.add(r[5])

        cursor.execute(
            """SELECT source_capture_id, session_date, source_symbol, board, trade_status
               FROM stock.source_baostock_session_directory
               WHERE session_date=ANY(%s)
               ORDER BY source_capture_id, source_symbol""",
            (list(window_sessions),),
        )
        directory_rows = cursor.fetchall()
        for r in directory_rows:
            if type(r[0]) is int and r[0] > 0:
                capture_ids.add(r[0])

        # 按 §11.9 唯一代码级描述性口径（复用统一 T0 合法快照原语，绝不把非 T0 采集的绑定快照倒签历史 T0）：
        # 1) 保留显式 PIT 快照（source_valid_on=t0_session & VERIFIED_SOURCE_TIME）；
        # 2) H 通道允许 T0 当日实际采集且在研究截止前可取得的 NON_PIT TDX 快照；
        # 3) 历史没有实际成员快照的日期绝不伪造 T0 成员。
        from stock_a.storage.postgres.tdx_sector_members import (
            read_legal_t0_tdx_snapshots_in_cursor,
        )

        legal_t0_snaps = read_legal_t0_tdx_snapshots_in_cursor(
            cursor,
            t0_session=t0_session,
            research_cutoff=research_cutoff,
        )
        verified_snapshot_ids_by_pit = legal_t0_snaps["snapshot_ids_by_pit"]
        snapshot_meta_by_id = legal_t0_snaps["snapshot_meta_by_id"]
        t0_tdx_non_pit_only_confirmed = False
        if (
            not verified_snapshot_ids_by_pit[False]["INDUSTRY"]
            or not verified_snapshot_ids_by_pit[True]["INDUSTRY"]
        ):
            from stock_a.storage.postgres.data_job_formal_completion import (
                confirm_t0_tdx_non_pit_only_in_cursor,
            )

            t0_tdx_non_pit_only_confirmed = confirm_t0_tdx_non_pit_only_in_cursor(
                cursor,
                target_session=t0_session,
                cutoff=research_cutoff,
            )

        all_snapshot_ids = sorted(
            set(
                verified_snapshot_ids_by_pit[False]["INDUSTRY"]
                + verified_snapshot_ids_by_pit[False]["CONCEPT"]
            )
        )
        members_by_snapshot_board: dict[tuple[int, str, str], set[str]] = {}
        unmapped_boards_by_snapshot: dict[tuple[int, str, str], int] = {}
        tdx_source_symbols: set[str] = set()
        if all_snapshot_ids:
            from stock_a.sources.tdx.sector_members import (
                EXCLUDED_NON_CONCEPT_GN_BOARD_IDS,
            )

            excluded_gn_ids = sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS)
            cursor.execute(
                """SELECT c.snapshot_id, m.board_kind, m.board_native_id,
                          m.source_symbol, m.membership_quality
                   FROM stock.tdx_sector_members m
                   JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                   WHERE c.snapshot_id=ANY(%s::bigint[])
                     AND NOT (c.board_kind='CONCEPT' AND c.board_native_id=ANY(%s::text[]))
                   ORDER BY c.snapshot_id, m.board_kind, m.board_native_id, m.source_symbol""",
                (all_snapshot_ids, excluded_gn_ids),
            )
            for snapshot_id, board_kind, board_id, symbol, quality in cursor.fetchall():
                key = (int(snapshot_id), str(board_kind), str(board_id))
                if symbol is not None and str(symbol).startswith("BJ."):
                    continue
                if quality != "OBSERVED_SOURCE_RELATION" or not symbol:
                    unmapped_boards_by_snapshot[key] = (
                        unmapped_boards_by_snapshot.get(key, 0) + 1
                    )
                    continue
                members_by_snapshot_board.setdefault(key, set()).add(str(symbol))
                tdx_source_symbols.add(str(symbol))
            cursor.execute(
                """SELECT snapshot_id, board_kind, board_native_id
                   FROM stock.tdx_sector_catalog
                   WHERE snapshot_id=ANY(%s::bigint[])
                     AND NOT (board_kind='CONCEPT' AND board_native_id=ANY(%s::text[]))""",
                (all_snapshot_ids, excluded_gn_ids),
            )
            for snapshot_id, board_kind, board_id in cursor.fetchall():
                members_by_snapshot_board.setdefault(
                    (int(snapshot_id), str(board_kind), str(board_id)), set()
                )

        all_source_symbols = set(tdx_source_symbols)
        all_source_symbols.update(str(r[2]) for r in directory_rows)
        all_source_symbols.update(str(r[2]) for r in evaluation_rows if r[2])
        all_source_symbols.update(
            symbol for symbol, _session in qfq_rows_by_symbol_session
        )
        # 当前PG没有可证明的稳定security_id签发关系表；不从source_symbol或UNMAPPED槽伪造实体。
        basic_rows: list[tuple[Any, ...]] = []
        if all_source_symbols:
            cursor.execute(
                """SELECT b.source_symbol, b.listing_status, b.out_date,
                          b.field_quality, b.pit_status
                   FROM stock.source_baostock_stock_basic b
                   LEFT JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
                   WHERE b.source_symbol=ANY(%s)
                     AND (
                         b.captured_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')
                         OR (
                             COALESCE(c.target_session, c.range_end_session) IS NOT NULL
                             AND COALESCE(c.target_session, c.range_end_session) <= %s
                             AND (b.out_date IS NULL OR b.out_date <= %s)
                         )
                     )
                   ORDER BY b.source_symbol, b.source_capture_id""",
                (
                    sorted(all_source_symbols),
                    research_cutoff,
                    research_cutoff,
                    research_cutoff,
                ),
            )
            basic_rows = cursor.fetchall()
        later_capture_ids: set[int] = set()
        if capture_ids:
            cursor.execute(
                """SELECT capture_id, provider, range_start_session, range_end_session,
                          price_coordinates, unit_contract_version, parser_contract
                   FROM stock.source_captures
                   WHERE capture_id=ANY(%s)""",
                (sorted(capture_ids),),
            )
            capture_by_id = {}
            for r in cursor.fetchall():
                cid = int(r[0])
                if r[3] is not None and r[3] <= research_cutoff:
                    capture_by_id[cid] = {
                        "provider": r[1],
                        "range_start_session": r[2],
                        "range_end_session": r[3],
                        "price_coordinates": list(r[4] or ()),
                        "unit_contract_version": r[5],
                        "parser_contract": r[6],
                    }
                elif r[3] is not None and r[3] > research_cutoff:
                    later_capture_ids.add(cid)
        else:
            capture_by_id = {}
        trade_status_by_symbol_session = {}
        for cap_id, session, symbol, _board, status in directory_rows:
            capture = capture_by_id.get(cap_id) if type(cap_id) is int else None
            if not _capture_covers(
                capture,
                start_session=session,
                end_session=session,
                require_qfq=False,
            ):
                continue
            trade_status_by_symbol_session.setdefault(
                (str(symbol), session), set()
            ).add(str(status))

        cursor.execute(
            """SELECT observation_id, control_rank, control_entity_id, control_symbol,
                      match_status, match_k, distance_num, distance_den, weight_num, weight_den,
                      t0_p0_numerator, t0_p0_denominator, t0_p0_quality,
                      coordinate_id, coordinate_quality, price_source_capture_id
               FROM stock.formal_m5_matched_controls
               WHERE t0_session=%s
               ORDER BY observation_id, control_rank""",
            (t0_session,),
        )
        existing_control_rows = cursor.fetchall()
        cursor.execute(
            """SELECT target_key, horizon, benchmark_kind, benchmark_ref_id,
                      endpoint_session, outcome_quality, reason_codes,
                      basket_member_count, coverage_ratio_num, coverage_ratio_den
               FROM stock.formal_forward_benchmarks
               WHERE t0_session=%s""",
            (t0_session,),
        )
        existing_benchmark_rows = cursor.fetchall()
        cursor.execute(
            """SELECT observation_id,horizon,endpoint_session,outcome_quality,reason_codes,
                      target_return_numerator,target_return_denominator,quote_age_sessions,
                      terminal_value_numerator,terminal_value_denominator,terminal_value_quality
               FROM stock.formal_forward_target_outcomes
               WHERE t0_session=%s""",
            (t0_session,),
        )
        existing_target_rows = cursor.fetchall()
        cursor.execute(
            """SELECT o.observation_id,o.horizon,o.variant,o.outcome_quality,o.reason_codes,
                      o.match_status,o.match_k,o.control_return_num,o.control_return_den,
                      o.excess_return_num,o.excess_return_den
               FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session=%s AND o.horizon=ANY(%s::smallint[])""",
            (t0_session, sorted(due_horizons)),
        )
        existing_m5_outcome_rows = cursor.fetchall()
        from stock_a.storage.postgres import completeness_ledger as _m5_ledger

        m5_ledger_state = _m5_ledger.get_module_session_read_state_in_cursor(
            cursor,
            module_code="FORMAL_BENCHMARK_M5",
            target_session=t0_session,
            scope_key="DEFAULT",
            legacy_readback=True,
        )
        m5_ledger_stale = bool(
            m5_ledger_state["recorded"]
            and m5_ledger_state["status"] in {"STALE", "INCOMPLETE"}
        )
        t0_stock_entity_ids = sorted(
            {str(row[1]) for row in evaluation_rows if row[1] is not None}
        )
        later_evaluation_rows: list[tuple[Any, ...]] = []
        endpoint_entity_by_symbol_session: dict[tuple[str, date], set[str]] = {}
        if all_path_sessions and t0_stock_entity_ids:
            cursor.execute(
                """SELECT rule_id,entity_id,target_session,state
                   FROM stock.formal_cohort_evaluations
                   WHERE target_session=ANY(%s::date[]) AND entity_type='STOCK'
                     AND rule_id=ANY(%s::text[]) AND entity_id=ANY(%s::text[])
                   ORDER BY rule_id,entity_id,target_session""",
                (
                    list(all_path_sessions),
                    sorted(FORMAL_STOCK_RULES),
                    t0_stock_entity_ids,
                ),
            )
            later_evaluation_rows = cursor.fetchall()
        if all_path_sessions:
            cursor.execute(
                """SELECT DISTINCT source_symbol, target_session, entity_id
                   FROM stock.formal_cohort_evaluations
                   WHERE target_session=ANY(%s::date[])
                     AND entity_type='STOCK'
                     AND universe_status='ELIGIBLE'
                     AND source_symbol IS NOT NULL
                     AND entity_id IS NOT NULL""",
                (list(all_path_sessions),),
            )
            for sym_v, sess_v, ent_v in cursor.fetchall():
                endpoint_entity_by_symbol_session.setdefault(
                    (str(sym_v), sess_v), set()
                ).add(str(ent_v))

    obs_entity_by_id: dict[int, str] = {int(o[0]): str(o[3]) for o in obs_rows}
    supplied_verified_terminal_entities: set[str] = {
        str(ent_id)
        for ent_id, fact in (terminal_value_facts or {}).items()
        if fact.get("delisted_by_endpoint") is True
        and fact.get("evidence_verified") is True
        and fact.get("terminal_value") is not None
    }
    existing_benchmark_by_key: dict[tuple[str, int, str], tuple[Any, ...]] = {
        (str(row[0]), int(row[1]), str(row[2])): row for row in existing_benchmark_rows
    }
    existing_m5_by_key: dict[tuple[int, int, str], tuple[Any, ...]] = {
        (int(row[0]), int(row[1]), str(row[2])): row for row in existing_m5_outcome_rows
    }
    terminal_recomputed_target_keys = {
        (int(row[0]), int(row[1]))
        for row in existing_target_rows
        if due_horizons.get(int(row[1])) == row[2]
        and str(row[3]) == "UNKNOWN"
        and "DELISTING_TERMINAL_VALUE_MISSING" in set(row[4] or ())
        and obs_entity_by_id.get(int(row[0])) in supplied_verified_terminal_entities
    }
    skip_target_keys = (
        set()
        if m5_ledger_stale
        else {
            (int(row[0]), int(row[1]))
            for row in existing_target_rows
            if due_horizons.get(int(row[1])) == row[2]
            and _output_is_complete(row[3], row[4])
            and (int(row[0]), int(row[1])) not in terminal_recomputed_target_keys
        }
    )
    skip_m5_keys = (
        set()
        if m5_ledger_stale
        else {
            (int(row[0]), int(row[1]), str(row[2]))
            for row in existing_m5_outcome_rows
            if _output_is_complete(row[3], row[4])
            and (int(row[0]), int(row[1])) not in terminal_recomputed_target_keys
        }
    )
    skip_target_not_due_keys = {
        (int(row[0]), int(row[1]))
        for row in existing_target_rows
        if due_horizons.get(int(row[1])) is None
        and (
            (row[2] is None and row[3] == "NOT_DUE")
            or (
                row[2] is not None
                and row[2] > research_cutoff
                and str(row[3]) != "NOT_DUE"
            )
        )
    }
    existing_target_by_key = {
        (int(row[0]), int(row[1])): row for row in existing_target_rows
    }

    later_state_by_key: dict[tuple[str, str], dict[date, str]] = {}
    for rule_id, entity_id, target_session, state in later_evaluation_rows:
        later_state_by_key.setdefault((str(rule_id), str(entity_id)), {})[
            target_session
        ] = str(state)

    # 把全体T0评价按证券聚合；只有所有正式股票规则均给出相同总体成员，才把分母视为闭合。
    eval_by_rule_entity: dict[tuple[str, str], dict[str, Any]] = {}
    eval_entities_by_symbol: dict[str, set[str]] = {}
    eval_universe_by_symbol: dict[str, set[str]] = {}
    rule_symbols: dict[str, set[str]] = {}
    for r in evaluation_rows:
        rule_id, entity_id, symbol, board, is_st, u_status, state, safety = r[:8]
        if not symbol:
            continue
        symbol = str(symbol)
        entity_id = str(entity_id)
        eval_entities_by_symbol.setdefault(symbol, set()).add(entity_id)
        eval_universe_by_symbol.setdefault(symbol, set()).add(str(u_status))
        if u_status == "ELIGIBLE":
            rule_symbols.setdefault(str(rule_id), set()).add(symbol)
        pos = _to_fraction(r[8], r[9]) if r[10] == "OBSERVED" else None
        amount = _to_fraction(r[11], r[12]) if r[13] == "OBSERVED" else None
        rps = _fraction_value(r[14]) if r[15] == "OBSERVED" else None
        key = (str(rule_id), entity_id)
        candidate = {
            "rule_id": str(rule_id),
            "entity_id": entity_id,
            "source_symbol": symbol,
            "board_type": str(board) if board is not None else None,
            "is_st": is_st,
            "universe_status": str(u_status),
            "state": str(state),
            "safety_state": str(safety) if safety is not None else None,
            "pos60": pos,
            "amt20": amount,
            "rps20": rps,
        }
        old = eval_by_rule_entity.get(key)
        if old is None:
            eval_by_rule_entity[key] = candidate
        elif old != candidate:
            # 同一业务键出现冲突时，保留总体记录，但清空有冲突的匹配输入。
            for field in (
                "board_type",
                "is_st",
                "safety_state",
                "pos60",
                "amt20",
                "rps20",
            ):
                if old.get(field) != candidate.get(field):
                    old[field] = None
            old["state"] = (
                "UNKNOWN"
                if old.get("state") != candidate.get("state")
                else old["state"]
            )

    entity_by_symbol: dict[str, str] = {}
    identity_conflicts: set[str] = set()
    for symbol, entities in eval_entities_by_symbol.items():
        if len(entities) != 1 or eval_universe_by_symbol.get(symbol) != {"ELIGIBLE"}:
            identity_conflicts.add(symbol)
            continue
        entity = next(iter(entities))
        if entity.startswith("UNMAPPED:"):
            identity_conflicts.add(symbol)
        else:
            # 只承接正式Cohort的稳定实体键；其现役缺证占位UNMAPPED不可用。
            entity_by_symbol[symbol] = entity
    verified_industry_by_symbol_by_pit: dict[bool, dict[str, str]] = {}
    for pit_flag in (False, True):
        industry_membership_maps: list[dict[str, set[str]]] = []
        for snapshot_id in verified_snapshot_ids_by_pit[pit_flag]["INDUSTRY"]:
            symbol_boards: dict[str, set[str]] = {}
            for (
                candidate_snapshot,
                kind,
                board_id,
            ), symbols in members_by_snapshot_board.items():
                if candidate_snapshot == snapshot_id and kind == "INDUSTRY":
                    for symbol in symbols:
                        symbol_boards.setdefault(symbol, set()).add(board_id)
            industry_membership_maps.append(symbol_boards)
        if industry_membership_maps and all(
            mapping == industry_membership_maps[0]
            for mapping in industry_membership_maps[1:]
        ):
            verified_industry_by_symbol_by_pit[pit_flag] = {
                symbol: next(iter(board_ids))
                for symbol, board_ids in industry_membership_maps[0].items()
                if len(board_ids) == 1
            }
        else:
            verified_industry_by_symbol_by_pit[pit_flag] = {}

    basic_facts_by_symbol: dict[str, set[tuple[Any, ...]]] = {}
    for symbol, listing_status, out_date, quality, pit_status in basic_rows:
        basic_facts_by_symbol.setdefault(str(symbol), set()).add(
            (str(listing_status), out_date, str(quality), str(pit_status))
        )
    delisting_facts_by_entity: dict[str, dict[str, Any]] = {}
    for symbol, fact_set in basic_facts_by_symbol.items():
        if len(fact_set) != 1 or symbol not in entity_by_symbol:
            continue
        listing_status, out_date, quality, pit_status = next(iter(fact_set))
        if (
            listing_status == "DELISTED"
            and out_date is not None
            and quality == "OBSERVED"
        ):
            delisting_facts_by_entity[entity_by_symbol[symbol]] = {
                "out_date": out_date,
                "pit_status": pit_status,
            }

    directory_by_capture: dict[int, dict[str, str]] = {}
    trade_status_by_symbol_session: dict[tuple[str, date], set[str]] = {}
    for cap_id, session, symbol, board, status in directory_rows:
        if type(cap_id) is not int or cap_id <= 0 or not symbol:
            continue
        if session == t0_session:
            directory_by_capture.setdefault(cap_id, {})[str(symbol)] = str(board)
        trade_status_by_symbol_session.setdefault((str(symbol), session), set()).add(
            str(status)
        )
    verified_directory_sets: list[dict[str, str]] = []
    for cap_id, board_map in directory_by_capture.items():
        cap = capture_by_id.get(cap_id)
        if not _capture_covers(
            cap,
            start_session=t0_session,
            end_session=t0_session,
            require_qfq=False,
        ):
            continue
        # 同一BaoStock捕获的目标日目录，作为该会话在市范围事实。
        verified_directory_sets.append(board_map)
    directory_consistent = bool(verified_directory_sets) and all(
        item == verified_directory_sets[0] for item in verified_directory_sets[1:]
    )
    directory_research_symbols = {
        symbol
        for symbol, board in (
            verified_directory_sets[0].items() if directory_consistent else ()
        )
        if board in {"MAIN_BOARD", "GEM", "STAR_BOARD"}
    }
    excluded_directory_symbols = {
        symbol
        for symbol in directory_research_symbols
        if eval_universe_by_symbol.get(symbol) == {"EXCLUDED"}
    }
    research_universe = directory_research_symbols - excluded_directory_symbols
    formal_universe_symbols = {
        symbol
        for symbol, statuses in eval_universe_by_symbol.items()
        if "ELIGIBLE" in statuses
    }
    all_stock_rules_complete = (
        bool(FORMAL_STOCK_RULES)
        and set(rule_symbols) >= set(FORMAL_STOCK_RULES)
        and all(
            rule_symbols.get(rule, set()) == research_universe
            for rule in FORMAL_STOCK_RULES
        )
    )
    universe_complete = (
        directory_consistent
        and bool(research_universe)
        and formal_universe_symbols == research_universe
        and all_stock_rules_complete
        and not identity_conflicts.intersection(research_universe)
        and all(symbol in entity_by_symbol for symbol in research_universe)
    )

    price_info_by_symbol: dict[str, dict[str, Any]] = {}
    all_price_symbols = {symbol for symbol, _session in qfq_rows_by_symbol_session}
    all_price_symbols.update(research_universe)
    for symbol in all_price_symbols:
        price_info_by_symbol[symbol] = _t0_price_info(
            source_symbol=symbol,
            t0_session=t0_session,
            qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
            capture_by_id=capture_by_id,
            trade_status_by_symbol_session=trade_status_by_symbol_session,
        )

    source_symbol_by_entity = {
        entity_id: symbol for symbol, entity_id in entity_by_symbol.items()
    }
    needed_pit_flags = {str(obs[31]) != "H" for obs in obs_rows}

    def _build_lane_inputs(pit_flag: bool) -> dict[str, Any]:
        lane_rot_rows = [
            row[:7]
            for row in rotation_basket_rows_all
            if (not pit_flag) or bool(row[7])
        ]
        lane_loo_rows = [
            row[:8] for row in loo_rows_all if (not pit_flag) or bool(row[8])
        ]
        lane_loo_concept_rows = [
            row[:10]
            for row in loo_concept_quality_rows_all
            if (not pit_flag) or bool(row[10])
        ]
        rot_rows_by_board: dict[tuple[str, str], dict[str, list[tuple[Any, ...]]]] = {}
        rot_numeric_id_by_key: dict[str, int] = {}
        for row in lane_rot_rows:
            episode_id, episode_key, board_kind, board_id = row[:4]
            key = str(episode_key)
            rot_rows_by_board.setdefault(
                (str(board_kind), str(board_id)), {}
            ).setdefault(key, []).append(row)
            rot_numeric_id_by_key[key] = int(episode_id)
        rot_members_by_key: dict[str, tuple[list[dict[str, Any]], list[str]]] = {}
        for episode_key in rot_numeric_id_by_key:
            rows = [
                row
                for board_episodes in rot_rows_by_board.values()
                for key, episode_rows in board_episodes.items()
                if key == episode_key
                for row in episode_rows
            ]
            members: list[dict[str, Any]] = []
            reasons: list[str] = []
            for row in rows:
                member_entity = str(row[4])
                symbol = source_symbol_by_entity.get(member_entity)
                price = _fraction_value(row[6])
                weight = _fraction_value(row[5])
                info = price_info_by_symbol.get(symbol, {}) if symbol else {}
                if (
                    not symbol
                    or price is None
                    or weight is None
                    or weight <= 0
                    or info.get("p0_quality") != "OBSERVED"
                    or info.get("p0") != price
                ):
                    reasons.append("R03_ROTATION_MEMBER_ID_OR_T0_PRICE_NOT_VERIFIED")
                    continue
                members.append(
                    {
                        "entity_id": member_entity,
                        "source_symbol": symbol,
                        **info,
                        "weight": weight,
                        "reason_codes": sorted(
                            set(
                                list(info.get("reason_codes") or ())
                                + [
                                    "R03_T0_ROTATION_BASKET_MEMBERSHIP_NON_PIT_UNLESS_SOURCE_PROVES_PIT"
                                ]
                            )
                        ),
                    }
                )
            if (
                not members
                or reasons
                or sum((member["weight"] for member in members), Fraction(0))
                != Fraction(1)
            ):
                rot_members_by_key[episode_key] = (
                    [],
                    reasons or ["R03_ROTATION_FIXED_WEIGHTS_OR_MEMBERS_INCOMPLETE"],
                )
            else:
                rot_members_by_key[episode_key] = (members, [])

        loo_ind_by_entity: dict[str, str | None] = {}
        loo_con_by_entity: dict[str, tuple[str | None, str, str | None]] = {}
        for row in lane_loo_rows:
            (
                target_entity,
                board_kind,
                primary_id,
                support_id,
                support_status,
                _reason,
                *_,
            ) = row
            if board_kind == "INDUSTRY":
                loo_ind_by_entity[str(target_entity)] = (
                    str(primary_id) if primary_id is not None else None
                )
            elif board_kind == "CONCEPT":
                loo_con_by_entity[str(target_entity)] = (
                    str(support_id) if support_id is not None else None,
                    str(support_status),
                    str(_reason) if _reason is not None else None,
                )
        ind_by_symbol = verified_industry_by_symbol_by_pit[pit_flag]
        verified_ind_by_entity = {
            entity_id: ind_by_symbol[symbol]
            for symbol, entity_id in entity_by_symbol.items()
            if symbol in ind_by_symbol
            and loo_ind_by_entity.get(entity_id) in {None, ind_by_symbol[symbol]}
        }
        from stock_a.sources.tdx.sector_members import (
            EXCLUDED_NON_CONCEPT_GN_BOARD_IDS,
        )

        concept_snapshot_ids = verified_snapshot_ids_by_pit[pit_flag]["CONCEPT"]
        concept_membership_maps: list[dict[str, set[str]]] = []
        for snapshot_id in concept_snapshot_ids:
            symbol_concepts: dict[str, set[str]] = {}
            for (
                candidate_snapshot,
                kind,
                board_id,
            ), symbols in members_by_snapshot_board.items():
                if (
                    candidate_snapshot == snapshot_id
                    and kind == "CONCEPT"
                    and str(board_id) not in EXCLUDED_NON_CONCEPT_GN_BOARD_IDS
                ):
                    for symbol in symbols:
                        symbol_concepts.setdefault(symbol, set()).add(str(board_id))
            concept_membership_maps.append(symbol_concepts)
        concept_snapshot_verified = bool(concept_membership_maps) and all(
            mapping == concept_membership_maps[0]
            for mapping in concept_membership_maps[1:]
        )
        verified_concepts_by_entity: dict[str, set[str]] = (
            {
                entity_id: set(concept_membership_maps[0].get(symbol, ()))
                for symbol, entity_id in entity_by_symbol.items()
            }
            if concept_snapshot_verified
            else {}
        )
        r03_loo_ledger_complete = (
            t0_upstream_ledger_status.get("R03_SECTOR_LOO") == "COMPLETE"
        )
        con_quality_by_entity: dict[str, tuple[str | None, str | None]] = {}
        for (
            target_entity,
            _board_kind,
            support_id,
            status,
            expected_count,
            actual_count,
            selected_count,
            selected_id,
            loo_reason_code,
            actual_board_ids,
        ) in lane_loo_concept_rows:
            target_eid = str(target_entity)
            actual_board_set = {
                str(bid) for bid in (actual_board_ids or ()) if bid is not None
            }
            expected_board_set = (
                verified_concepts_by_entity.get(target_eid)
                if concept_snapshot_verified
                and target_eid in verified_concepts_by_entity
                else None
            )
            keyset_mismatch = (
                expected_board_set is not None
                and actual_board_set != expected_board_set
            )
            if (
                expected_count is None
                or int(expected_count) != int(actual_count or 0)
                or len(actual_board_set) != int(actual_count or 0)
                or keyset_mismatch
                or (
                    status == "SELECTED"
                    and (
                        int(selected_count or 0) != 1
                        or str(selected_id) != str(support_id)
                    )
                )
            ):
                con_quality_by_entity[target_eid] = (
                    None,
                    "T0_LOO_CANDIDATE_SET_INCOMPLETE_OR_CONFLICTED",
                )
            elif status == "SELECTED" and support_id is not None:
                con_quality_by_entity[target_eid] = (str(support_id), None)
            elif status == "NA":
                con_quality_by_entity[target_eid] = (
                    None,
                    "T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT",
                )
            elif (
                status == "UNKNOWN"
                and str(loo_reason_code or "") == "LOO_QUALIFICATION_UNKNOWN"
                and universe_complete
                and r03_loo_ledger_complete
                and concept_snapshot_verified
                and expected_board_set is not None
                and actual_board_set == expected_board_set
            ):
                con_quality_by_entity[target_eid] = (
                    None,
                    "COMPLETE_UNKNOWN_T0_LOO_SUPPORT_CONCEPT_UNKNOWN",
                )
            else:
                con_quality_by_entity[target_eid] = (
                    None,
                    "T0_LOO_SUPPORT_CONCEPT_UNKNOWN",
                )
        return {
            "rotation_rows_by_board": rot_rows_by_board,
            "rotation_numeric_id_by_key": rot_numeric_id_by_key,
            "rotation_members_by_key": rot_members_by_key,
            "loo_industry_by_entity": loo_ind_by_entity,
            "loo_concept_by_entity": loo_con_by_entity,
            "verified_industry_by_entity": verified_ind_by_entity,
            "concept_quality_by_entity": con_quality_by_entity,
        }

    lane_inputs_by_pit: dict[bool, dict[str, Any]] = {
        pit_flag: _build_lane_inputs(pit_flag) for pit_flag in needed_pit_flags
    }

    rotation_ref_by_observation: dict[int, tuple[str, list[str]]] = {}
    for obs in obs_rows:
        obs_id, rule_id, entity_type, entity_id = (
            int(obs[0]),
            str(obs[1]),
            str(obs[2]),
            str(obs[3]),
        )
        if entity_type not in {"INDUSTRY", "CONCEPT"} or not rule_id.startswith(
            "ROTATION_"
        ):
            continue
        obs_pit = str(obs[31]) != "H"
        lane_inputs = lane_inputs_by_pit[obs_pit]
        board_id = entity_id.split(":", 1)[-1]
        board_episodes = lane_inputs["rotation_rows_by_board"].get(
            (entity_type, board_id), {}
        )
        try:
            source_episode_id = int(str(obs[19])) if obs[19] is not None else None
        except (TypeError, ValueError):
            source_episode_id = None
        source_episode_key = str(obs[20]) if obs[20] is not None else ""
        matching_keys = [
            key
            for key in board_episodes
            if key == source_episode_key
            and lane_inputs["rotation_numeric_id_by_key"].get(key) == source_episode_id
        ]
        if len(matching_keys) != 1:
            if str(obs[5]) == "DAILY_LANDMARK":
                # 后续DAILY_LANDMARK观察的T0为当日，按§11.9使用被观察板块当日T0完整M等权，不混用原episode出生日篮子。
                rotation_ref_by_observation[obs_id] = (
                    f"{entity_type}:{board_id}",
                    [],
                )
            else:
                rotation_ref_by_observation[obs_id] = (
                    "ROTATION_UNRESOLVED",
                    ["T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS"],
                )
        else:
            key = matching_keys[0]
            rotation_ref_by_observation[obs_id] = (
                f"ROTATION_EPISODE:{key}",
                list(
                    lane_inputs["rotation_members_by_key"].get(
                        key, ([], ["R03_ROTATION_BASKET_MISSING"])
                    )[1]
                ),
            )

    safety_by_symbol: dict[str, str | None] = {}
    for symbol in research_universe:
        facts = {
            row["safety_state"]
            for row in eval_by_rule_entity.values()
            if row["source_symbol"] == symbol and row["safety_state"] is not None
        }
        safety_by_symbol[symbol] = next(iter(facts)) if len(facts) == 1 else None

    eligible_market_symbols = sorted(
        symbol
        for symbol in research_universe
        if safety_by_symbol.get(symbol) == "TRUE"
        and price_info_by_symbol.get(symbol, {}).get("p0_quality") == "OBSERVED"
        and symbol in entity_by_symbol
    )
    market_ok, market_coverage, market_reason = evaluate_market_benchmark_eligibility(
        known_research_universe_count=len(research_universe)
        if universe_complete
        else None,
        eligible_basket_count=len(eligible_market_symbols),
    )
    market_member_rows = []
    if eligible_market_symbols:
        weight = Fraction(1, len(eligible_market_symbols))
        for symbol in eligible_market_symbols:
            info = price_info_by_symbol[symbol]
            market_member_rows.append(
                {
                    "entity_id": entity_by_symbol[symbol],
                    "source_symbol": symbol,
                    **info,
                    "weight": weight,
                }
            )

    tdx_member_cache: dict[
        tuple[bool, str, str], tuple[list[dict[str, Any]], list[str]]
    ] = {}
    groups_to_freeze: dict[tuple[str, str], tuple[list[dict[str, Any]], list[str]]] = {}
    if not universe_complete:
        market_freeze_reasons = ["T0_RESEARCH_UNIVERSE_INCOMPLETE"]
    elif not market_ok:
        market_freeze_reasons = [
            market_reason or "MARKET_BENCHMARK_COVERAGE_BELOW_0_8",
            "COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE",
        ]
    else:
        market_freeze_reasons = []
    if any(obs[2] == "STOCK" for obs in obs_rows):
        groups_to_freeze[("MARKET", _MARKET_REF)] = (
            market_member_rows if not market_freeze_reasons else [],
            market_freeze_reasons,
        )
    market_p0_by_entity = {
        str(member["entity_id"]): member for member in market_member_rows
    }

    def tdx_group(board_kind: str, board_id: str, prefix: str, *, pit_flag: bool):
        key = (pit_flag, board_kind, board_id, prefix)
        if key not in tdx_member_cache:
            tdx_member_cache[key] = _members_for_tdx_board(
                board_kind=board_kind,
                board_id=board_id,
                members_by_snapshot_board=members_by_snapshot_board,
                verified_snapshots_by_kind=verified_snapshot_ids_by_pit[pit_flag],
                source_to_entity=entity_by_symbol,
                price_info_by_symbol=price_info_by_symbol,
                reason_prefix=prefix,
                unmapped_boards_by_snapshot=unmapped_boards_by_snapshot,
                snapshot_meta_by_id=snapshot_meta_by_id,
            )
        return tdx_member_cache[key]

    # 仅在精确T0有效且来源可用时间已核验的TDX快照存在时，生成行业/概念固定篮子。
    for obs in obs_rows:
        (
            obs_id,
            rule_id,
            entity_type,
            entity_id,
            symbol,
            enrollment_kind,
            p0_n,
            p0_d,
            obs_coord,
            rps_n,
            rps_d,
            pos_n,
            pos_d,
            amt_n,
            amt_d,
            industry_id,
            board_type,
            is_st,
            safety_ok,
            episode_id,
            event_id,
        ) = obs[:21]
        obs_pit = str(obs[31]) != "H"
        lane_inputs = lane_inputs_by_pit[obs_pit]
        if entity_type == "STOCK":
            ref = str(industry_id) if industry_id else "UNRESOLVED"
            key = ("PRIMARY_INDUSTRY", ref)
            if key not in groups_to_freeze or not groups_to_freeze[key][0]:
                if not industry_id:
                    groups_to_freeze[key] = ([], ["T0_PRIMARY_INDUSTRY_UNKNOWN"])
                else:
                    members, reasons = tdx_group(
                        "INDUSTRY",
                        str(industry_id),
                        "PRIMARY_INDUSTRY",
                        pit_flag=obs_pit,
                    )
                    if members or key not in groups_to_freeze:
                        groups_to_freeze[key] = (members, reasons)
            support_id, support_status, support_reason = lane_inputs[
                "loo_concept_by_entity"
            ].get(
                str(entity_id), (None, "UNKNOWN", "T0_LOO_SUPPORT_CONCEPT_FACT_MISSING")
            )
            selected_id, quality_reason = lane_inputs["concept_quality_by_entity"].get(
                str(entity_id), (None, "T0_LOO_CANDIDATE_SET_MISSING")
            )
            if (
                support_status == "SELECTED"
                and support_id
                and selected_id == support_id
                and not quality_reason
            ):
                support_key = ("SUPPORT_CONCEPT", str(support_id))
                if (
                    support_key not in groups_to_freeze
                    or not groups_to_freeze[support_key][0]
                ):
                    members, reasons = tdx_group(
                        "CONCEPT",
                        str(support_id),
                        "SUPPORT_CONCEPT",
                        pit_flag=obs_pit,
                    )
                    if members or support_key not in groups_to_freeze:
                        groups_to_freeze[support_key] = (members, reasons)
            elif ("SUPPORT_CONCEPT", "UNRESOLVED") not in groups_to_freeze:
                groups_to_freeze[("SUPPORT_CONCEPT", "UNRESOLVED")] = (
                    [],
                    [
                        quality_reason
                        or support_reason
                        or "T0_SUPPORT_CONCEPT_NOT_SELECTED_OR_UNKNOWN"
                    ],
                )
        elif entity_type in {"INDUSTRY", "CONCEPT"}:
            if str(rule_id).startswith("ROTATION_"):
                rotation_ref, rotation_reasons = rotation_ref_by_observation.get(
                    int(obs_id),
                    (
                        "ROTATION_UNRESOLVED",
                        ["T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS"],
                    ),
                )
                key = ("SELF_BASKET", rotation_ref)
                if key not in groups_to_freeze or not groups_to_freeze[key][0]:
                    if rotation_ref.startswith("ROTATION_EPISODE:"):
                        episode_key = rotation_ref.split(":", 1)[1]
                        members, reasons = lane_inputs["rotation_members_by_key"].get(
                            episode_key, ([], ["R03_ROTATION_BASKET_MISSING"])
                        )
                        if members or key not in groups_to_freeze:
                            groups_to_freeze[key] = (members, reasons)
                    elif ":" in rotation_ref:
                        r_kind, r_board = rotation_ref.split(":", 1)
                        members, reasons = tdx_group(
                            r_kind, r_board, "SELF_BASKET", pit_flag=obs_pit
                        )
                        if members or key not in groups_to_freeze:
                            groups_to_freeze[key] = (members, reasons)
                    else:
                        groups_to_freeze[key] = ([], list(rotation_reasons))
            else:
                board_kind = str(entity_type)
                board_id = str(entity_id).split(":", 1)[-1]
                key = ("SELF_BASKET", f"{board_kind}:{board_id}")
                if key not in groups_to_freeze or not groups_to_freeze[key][0]:
                    members, reasons = tdx_group(
                        board_kind, board_id, "SELF_BASKET", pit_flag=obs_pit
                    )
                    if members or key not in groups_to_freeze:
                        groups_to_freeze[key] = (members, reasons)

    with _transaction(config, write=True, statement_timeout_ms=90000) as (
        _,
        cursor,
        _,
    ):
        existing_members = _read_frozen_members(cursor, t0_session=t0_session)
        # 若已存MARKET冻结篮子违反首次门槛（<2只、覆盖<4/5或权重非法），在目标T0内定向清理并重算；
        # 若已合法冻结（结构/等权合法且已有>=4/5覆盖证明），普通后继运行不得因当前重读资格/价格暂缺而删除。
        invalidated_market = False
        existing_market_members = existing_members.get(("MARKET", _MARKET_REF), [])
        stored_market_valid_covs: set[tuple[int, int]] = set()
        if existing_market_members:
            stored_market_cov_invalid = False
            for row in existing_benchmark_rows:
                if str(row[2]) != "MARKET":
                    continue
                cov_frac = _to_fraction(row[8], row[9])
                if cov_frac is None:
                    continue
                if cov_frac < Fraction(4, 5):
                    stored_market_cov_invalid = True
                else:
                    stored_market_valid_covs.add((int(row[8]), int(row[9])))
            market_existing_invalid = (
                not _is_valid_frozen_benchmark_members(
                    "MARKET", existing_market_members
                )
                or stored_market_cov_invalid
            )
            invalidated_market = market_existing_invalid
        confirmed_na_support_targets = _existing_confirmed_na_support_targets(
            cursor, t0_session=t0_session
        )
        pre_existing_frozen_refs = _read_existing_frozen_target_refs(
            cursor, t0_session=t0_session, frozen_members=existing_members
        )
        # 仅当存在未被原冻结或已证 NA 锁定的观察需要该 (kind, ref_id) 时，才允许首次冻结写入，
        # 避免已锁定观察在后继 LOO 变化时产生无消费者的孤儿成员行。
        unfrozen_needed_scopes: set[tuple[str, str]] = set()
        for obs in obs_rows:
            obs_id_i = int(obs[0])
            obs_tk = f"OBS:{obs_id_i}"
            obs_et = str(obs[2])
            obs_eid = str(obs[3])
            obs_rid = str(obs[1])
            obs_pit_flag = str(obs[31]) != "H"
            obs_lane = lane_inputs_by_pit[obs_pit_flag]
            if obs_et == "STOCK":
                if (
                    obs_tk,
                    "MARKET",
                ) not in pre_existing_frozen_refs or invalidated_market:
                    unfrozen_needed_scopes.add(("MARKET", _MARKET_REF))
                if (obs_tk, "PRIMARY_INDUSTRY") not in pre_existing_frozen_refs and obs[
                    15
                ]:
                    unfrozen_needed_scopes.add(("PRIMARY_INDUSTRY", str(obs[15])))
                if (
                    (obs_tk, "SUPPORT_CONCEPT") not in pre_existing_frozen_refs
                    and obs_tk not in confirmed_na_support_targets
                ):
                    sup_id, sup_st, _ = obs_lane["loo_concept_by_entity"].get(
                        obs_eid, (None, "UNKNOWN", None)
                    )
                    sel_id, q_reason = obs_lane["concept_quality_by_entity"].get(
                        obs_eid, (None, "MISSING")
                    )
                    if (
                        sup_st == "SELECTED"
                        and sup_id
                        and sel_id == sup_id
                        and not q_reason
                    ):
                        unfrozen_needed_scopes.add(("SUPPORT_CONCEPT", str(sup_id)))
            elif obs_et in {"INDUSTRY", "CONCEPT"}:
                if (obs_tk, "SELF_BASKET") not in pre_existing_frozen_refs:
                    if obs_rid.startswith("ROTATION_"):
                        r_ref, _ = rotation_ref_by_observation.get(
                            obs_id_i, ("ROTATION_UNRESOLVED", [])
                        )
                        unfrozen_needed_scopes.add(("SELF_BASKET", r_ref))
                    else:
                        unfrozen_needed_scopes.add(
                            ("SELF_BASKET", f"{obs_et}:{obs_eid.split(':', 1)[-1]}")
                        )
        members_frozen = 0
        members_p0_updated = 0
        p0_backfilled_scopes: set[tuple[str, str]] = set()
        # A1: 已确定成员身份与权重的冻结篮子若存在单个成员 T0 P0 暂缺，
        # 按原冻结短键定向补齐缺口字段，绝不增删成员、改权重或覆写已知合法 P0。
        for (kind, ref_id), existing_group in existing_members.items():
            if not _is_valid_frozen_benchmark_members(kind, existing_group):
                continue
            if frozen_benchmark_members_have_complete_p0(
                [m.get("p0_quality") for m in existing_group]
            ):
                continue
            for member in existing_group:
                if member.get("p0_quality") == "OBSERVED":
                    continue
                m_symbol = str(member["source_symbol"])
                m_entity = str(member["entity_id"])
                # B2: 补齐原冻结成员P0前必须验证该symbol在T0严格唯一归属原entity_id。
                if (
                    m_symbol in identity_conflicts
                    or entity_by_symbol.get(m_symbol) != m_entity
                ):
                    continue
                pinfo = price_info_by_symbol.get(m_symbol, {})
                if pinfo.get("p0_quality") != "OBSERVED" or pinfo.get("p0") is None:
                    pinfo_reasons = set(pinfo.get("reason_codes") or ())
                    old_reasons = list(member.get("reason_codes") or ())
                    if (
                        "T0_MEMBER_CONFIRMED_SUSPENDED" in pinfo_reasons
                        and "T0_MEMBER_CONFIRMED_SUSPENDED" not in old_reasons
                    ):
                        merged_susp_reasons = sorted(
                            (set(old_reasons) - {"T0_QFQ_PRICE_MISSING"})
                            | {"T0_MEMBER_CONFIRMED_SUSPENDED"}
                        )
                        cursor.execute(
                            """UPDATE stock.formal_forward_benchmark_members
                               SET reason_codes=%s,
                                   updated_at=now()
                               WHERE t0_session=%s
                                 AND benchmark_kind=%s
                                 AND benchmark_ref_id=%s
                                 AND member_entity_id=%s
                                 AND t0_p0_quality<>'OBSERVED'""",
                            (
                                merged_susp_reasons,
                                t0_session,
                                kind,
                                ref_id,
                                m_entity,
                            ),
                        )
                        member["reason_codes"] = merged_susp_reasons
                        p0_backfilled_scopes.add((kind, ref_id))
                    continue
                p0_num, p0_den = _pair(pinfo.get("p0"))
                merged_reasons = sorted(
                    set(
                        [
                            r
                            for r in list(member.get("reason_codes") or ())
                            if r
                            not in {
                                "T0_QFQ2_CLOSE_MISSING_OR_UNVERIFIED",
                                "FROZEN_MEMBER_T0_PRICE_UNKNOWN",
                            }
                        ]
                        + list(pinfo.get("reason_codes") or ())
                    )
                )
                cursor.execute(
                    """UPDATE stock.formal_forward_benchmark_members
                       SET t0_p0_numerator=%s,
                           t0_p0_denominator=%s,
                           t0_p0_quality='OBSERVED',
                           coordinate_id=%s,
                           coordinate_quality=%s,
                           price_source_capture_id=%s,
                           reason_codes=%s,
                           updated_at=now()
                       WHERE t0_session=%s
                         AND benchmark_kind=%s
                         AND benchmark_ref_id=%s
                         AND member_entity_id=%s
                         AND t0_p0_quality<>'OBSERVED'""",
                    (
                        p0_num,
                        p0_den,
                        pinfo.get("coordinate_id"),
                        str(pinfo.get("coordinate_quality") or "UNKNOWN"),
                        pinfo.get("price_source_capture_id"),
                        merged_reasons,
                        t0_session,
                        kind,
                        ref_id,
                        str(member["entity_id"]),
                    ),
                )
                if cursor.rowcount:
                    members_p0_updated += cursor.rowcount
                    p0_backfilled_scopes.add((kind, ref_id))

        for (kind, ref_id), (members, freeze_reasons) in groups_to_freeze.items():
            if existing_members.get((kind, ref_id)):
                continue
            if (kind, ref_id) not in unfrozen_needed_scopes:
                continue
            if not members or freeze_reasons:
                continue
            if not _is_valid_frozen_benchmark_members(
                kind,
                members,
                coverage_ratio=market_coverage if kind == "MARKET" else None,
            ):
                continue
            rows_to_insert = []
            for member in members:
                p0_num, p0_den = _pair(member.get("p0"))
                weight_num, weight_den = _pair(member["weight"])
                rows_to_insert.append(
                    (
                        t0_session,
                        kind,
                        ref_id,
                        str(member["entity_id"]),
                        str(member["source_symbol"]),
                        p0_num,
                        p0_den,
                        str(member.get("p0_quality") or "UNKNOWN"),
                        member.get("coordinate_id"),
                        str(member.get("coordinate_quality") or "UNKNOWN"),
                        member.get("price_source_capture_id"),
                        weight_num,
                        weight_den,
                        list(member.get("reason_codes") or ()),
                    )
                )
            if rows_to_insert:
                _batch_insert_values(
                    cursor,
                    insert_head="""INSERT INTO stock.formal_forward_benchmark_members (
                        t0_session, benchmark_kind, benchmark_ref_id, member_entity_id,
                        source_symbol, t0_p0_numerator, t0_p0_denominator,
                        t0_p0_quality, coordinate_id, coordinate_quality,
                        price_source_capture_id, weight_numerator, weight_denominator,
                        reason_codes
                    )""",
                    conflict_tail=(
                        "ON CONFLICT (t0_session,benchmark_kind,benchmark_ref_id,member_entity_id) "
                        "DO NOTHING"
                    ),
                    col_count=14,
                    rows=rows_to_insert,
                )
                members_frozen += len(rows_to_insert)
        frozen_members = _read_frozen_members(cursor, t0_session=t0_session)
        existing_frozen_refs = _read_existing_frozen_target_refs(
            cursor, t0_session=t0_session, frozen_members=frozen_members
        )
        frozen_market_members = frozen_members.get(("MARKET", _MARKET_REF), [])
        market_p0_by_entity = {
            str(member["entity_id"]): member for member in frozen_market_members
        }
        shared_frozen_market_cov = (
            next(iter(stored_market_valid_covs))
            if (
                not invalidated_market
                and len(stored_market_valid_covs) == 1
                and _is_valid_frozen_benchmark_members("MARKET", frozen_market_members)
            )
            else None
        )

        target_specs: dict[int, list[tuple[str, str, list[str]]]] = {}
        for obs in obs_rows:
            obs_id, _rule_id, entity_type, entity_id, _symbol = obs[:5]
            obs_pit = str(obs[31]) != "H"
            lane_inputs = lane_inputs_by_pit[obs_pit]
            obs_target_key = f"OBS:{int(obs_id)}"
            specs: list[tuple[str, str, list[str]]] = []
            if entity_type == "STOCK":
                frozen_market_ref = existing_frozen_refs.get((obs_target_key, "MARKET"))
                if frozen_market_ref is not None and not invalidated_market:
                    specs.append(("MARKET", frozen_market_ref[0], []))
                elif shared_frozen_market_cov is not None:
                    specs.append(("MARKET", _MARKET_REF, []))
                else:
                    specs.append(
                        (
                            "MARKET",
                            _MARKET_REF,
                            list(market_freeze_reasons),
                        )
                    )
                frozen_ind_ref = existing_frozen_refs.get(
                    (obs_target_key, "PRIMARY_INDUSTRY")
                )
                if frozen_ind_ref is not None:
                    specs.append(("PRIMARY_INDUSTRY", frozen_ind_ref[0], []))
                else:
                    industry = str(obs[15]) if obs[15] else "UNRESOLVED"
                    if industry == "UNRESOLVED":
                        industry_reasons = ["T0_PRIMARY_INDUSTRY_UNKNOWN"]
                    else:
                        _, industry_reasons = tdx_group(
                            "INDUSTRY",
                            industry,
                            "PRIMARY_INDUSTRY",
                            pit_flag=obs_pit,
                        )
                    if (
                        industry != "UNRESOLVED"
                        and lane_inputs["verified_industry_by_entity"].get(
                            str(entity_id)
                        )
                        != industry
                    ):
                        industry_reasons = list(industry_reasons) + [
                            "T0_PRIMARY_INDUSTRY_LOO_FACT_MISSING_OR_CONFLICTED"
                        ]
                    specs.append(("PRIMARY_INDUSTRY", industry, list(industry_reasons)))
                frozen_con_ref = existing_frozen_refs.get(
                    (obs_target_key, "SUPPORT_CONCEPT")
                )
                if frozen_con_ref is not None:
                    specs.append(("SUPPORT_CONCEPT", frozen_con_ref[0], []))
                elif obs_target_key in confirmed_na_support_targets:
                    # A3: 该观察自身已合法证明 T0 无支持概念，后继不再因当前 LOO 变化重选。
                    specs.append(
                        (
                            "SUPPORT_CONCEPT",
                            "UNRESOLVED",
                            ["T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT"],
                        )
                    )
                else:
                    support_id, support_status, support_reason = lane_inputs[
                        "loo_concept_by_entity"
                    ].get(
                        str(entity_id),
                        (None, "UNKNOWN", "T0_LOO_SUPPORT_CONCEPT_FACT_MISSING"),
                    )
                    selected_id, quality_reason = lane_inputs[
                        "concept_quality_by_entity"
                    ].get(str(entity_id), (None, "T0_LOO_CANDIDATE_SET_MISSING"))
                    if (
                        support_status == "SELECTED"
                        and support_id
                        and selected_id == support_id
                        and not quality_reason
                    ):
                        ref = str(support_id)
                        _, reasons = tdx_group(
                            "CONCEPT",
                            ref,
                            "SUPPORT_CONCEPT",
                            pit_flag=obs_pit,
                        )
                    else:
                        ref = "UNRESOLVED"
                        if (
                            quality_reason
                            == "COMPLETE_UNKNOWN_T0_LOO_SUPPORT_CONCEPT_UNKNOWN"
                        ):
                            reasons = [
                                "T0_LOO_SUPPORT_CONCEPT_UNKNOWN",
                                "COMPLETE_UNKNOWN_T0_LOO_SUPPORT_CONCEPT_UNKNOWN",
                            ]
                        else:
                            reasons = [
                                quality_reason
                                or support_reason
                                or "T0_SUPPORT_CONCEPT_NOT_SELECTED_OR_UNKNOWN"
                            ]
                    specs.append(("SUPPORT_CONCEPT", ref, list(reasons)))
            elif entity_type in {"INDUSTRY", "CONCEPT"}:
                frozen_self_ref = existing_frozen_refs.get(
                    (obs_target_key, "SELF_BASKET")
                )
                if frozen_self_ref is not None:
                    specs.append(("SELF_BASKET", frozen_self_ref[0], []))
                elif str(_rule_id).startswith("ROTATION_"):
                    ref, rotation_reasons = rotation_ref_by_observation.get(
                        int(obs_id),
                        (
                            "ROTATION_UNRESOLVED",
                            ["T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS"],
                        ),
                    )
                    if ref.startswith("ROTATION_EPISODE:"):
                        episode_key = ref.split(":", 1)[1]
                        reasons = list(
                            lane_inputs["rotation_members_by_key"].get(
                                episode_key, ([], ["R03_ROTATION_BASKET_MISSING"])
                            )[1]
                        )
                    elif ":" in ref:
                        r_kind, r_board = ref.split(":", 1)
                        _, reasons = tdx_group(
                            r_kind, r_board, "SELF_BASKET", pit_flag=obs_pit
                        )
                    else:
                        reasons = list(rotation_reasons)
                    specs.append(("SELF_BASKET", ref, list(reasons)))
                else:
                    ref = f"{entity_type}:{str(entity_id).split(':', 1)[-1]}"
                    _, reasons = tdx_group(
                        str(entity_type),
                        str(entity_id).split(":", 1)[-1],
                        "SELF_BASKET",
                        pit_flag=obs_pit,
                    )
                    specs.append(("SELF_BASKET", ref, list(reasons)))
            target_specs[int(obs_id)] = specs

        control_by_observation: dict[int, list[tuple[Any, ...]]] = {}
        for row in existing_control_rows:
            control_by_observation.setdefault(int(row[0]), []).append(row[1:])
        controls_inserted = 0
        controls_p0_updated = 0
        rebuilt_m5_obs_ids: set[int] = set()
        m5_match_reason_by_observation: dict[int, str] = {}
        eligible_candidates_by_rule: dict[str, list[dict[str, Any]]] = {}
        for candidate in eval_by_rule_entity.values():
            if candidate["universe_status"] != "ELIGIBLE":
                continue
            sym = candidate["source_symbol"]
            if entity_by_symbol.get(sym) != candidate["entity_id"]:
                continue
            eligible_candidates_by_rule.setdefault(
                str(candidate["rule_id"]), []
            ).append(candidate)
        pool_cache: dict[
            tuple[str, bool],
            tuple[
                list[M5Candidate],
                dict[tuple[Any, Any, Any], list[M5Candidate]],
            ],
        ] = {}
        for obs in obs_rows:
            obs_id = int(obs[0])
            if obs[2] != "STOCK":
                continue
            existing_obs_controls = control_by_observation.get(obs_id)
            if existing_obs_controls and _is_valid_frozen_control_rows(
                existing_obs_controls
            ):
                # B2: 已有合法冻结 M5 控制组若缺少原 T0 价格锚（如历史行升级前为空），
                # 仅按原冻结控制短键补齐未知 P0，绝不覆写已知合法原 T0 价格锚。
                for crow in existing_obs_controls:
                    c_rank = int(crow[0])
                    c_entity = crow[1]
                    c_symbol = crow[2]
                    c_status = str(crow[3])
                    c_p0_quality = str(crow[11]) if len(crow) > 11 else "UNKNOWN"
                    if (
                        c_status != "MATCHED"
                        or c_rank <= 0
                        or c_entity is None
                        or c_symbol is None
                        or c_p0_quality == "OBSERVED"
                    ):
                        continue
                    c_symbol_str = str(c_symbol)
                    c_entity_str = str(c_entity)
                    frozen_src = market_p0_by_entity.get(c_entity_str)
                    if frozen_src is not None and (
                        str(frozen_src.get("source_symbol") or "") != c_symbol_str
                        or frozen_src.get("p0_quality") != "OBSERVED"
                    ):
                        frozen_src = None
                    if frozen_src is None:
                        # B2: 回退price_info_by_symbol前必须验证symbol在T0唯一归属原控制实体。
                        if (
                            c_symbol_str not in identity_conflicts
                            and entity_by_symbol.get(c_symbol_str) == c_entity_str
                        ):
                            pinfo = price_info_by_symbol.get(c_symbol_str, {})
                            if (
                                pinfo.get("p0_quality") == "OBSERVED"
                                and pinfo.get("p0") is not None
                            ):
                                frozen_src = pinfo
                    if (
                        frozen_src is None
                        or frozen_src.get("p0_quality") != "OBSERVED"
                        or frozen_src.get("p0") is None
                    ):
                        continue
                    p0_num, p0_den = _pair(frozen_src.get("p0"))
                    cursor.execute(
                        """UPDATE stock.formal_m5_matched_controls
                           SET t0_p0_numerator=%s,
                               t0_p0_denominator=%s,
                               t0_p0_quality='OBSERVED',
                               coordinate_id=%s,
                               coordinate_quality=%s,
                               price_source_capture_id=%s
                           WHERE observation_id=%s
                             AND control_rank=%s
                             AND t0_p0_quality<>'OBSERVED'""",
                        (
                            p0_num,
                            p0_den,
                            frozen_src.get("coordinate_id"),
                            str(frozen_src.get("coordinate_quality") or "UNKNOWN"),
                            frozen_src.get("price_source_capture_id"),
                            obs_id,
                            c_rank,
                        ),
                    )
                    if cursor.rowcount:
                        controls_p0_updated += cursor.rowcount
                        rebuilt_m5_obs_ids.add(obs_id)
                continue
            is_unknown_placeholder = (
                bool(existing_obs_controls)
                and len(existing_obs_controls) == 1
                and int(existing_obs_controls[0][0]) == 0
                and existing_obs_controls[0][1] is None
                and existing_obs_controls[0][2] is None
                and str(existing_obs_controls[0][3]) == "UNKNOWN"
                and int(existing_obs_controls[0][4]) == 0
            )
            if (existing_obs_controls and not is_unknown_placeholder) or (
                not is_unknown_placeholder
                and any(key[0] == obs_id for key in existing_m5_by_key)
            ):
                # 原组不齐时冻结身份或原权重无法证明，待修结果输出 UNKNOWN。
                m5_match_reason_by_observation[obs_id] = (
                    "T0_FROZEN_M5_MEMBER_SET_OR_WEIGHT_CONFLICTED"
                )
                continue
            obs_pit = str(obs[31]) != "H"
            obs_verified_industry = lane_inputs_by_pit[obs_pit][
                "verified_industry_by_entity"
            ]
            rule_id = str(obs[1])
            entity_id = str(obs[3])
            symbol = str(obs[4] or "")
            obs_p0 = _to_fraction(obs[6], obs[7])
            t0_industry = str(obs[15]) if obs[15] is not None else None
            target = M5Candidate(
                entity_id=entity_id,
                source_symbol=symbol,
                rule_state="TRUE",
                safety_gate_passed=obs[18]
                if obs[29] == "OBSERVED" and obs[30] == "OBSERVED"
                else None,
                board_type=str(obs[16])
                if obs[27] == "OBSERVED" and obs[16] is not None
                else None,
                is_st=obs[17] if obs[28] == "OBSERVED" else None,
                industry_id=t0_industry
                if (
                    obs[26] in {"OBSERVED", "NON_PIT"}
                    and obs_verified_industry.get(entity_id) == t0_industry
                )
                else None,
                p0=obs_p0 if obs[21] == "OBSERVED" else None,
                rps20=_to_fraction(obs[9], obs[10]) if obs[23] == "OBSERVED" else None,
                pos60=_to_fraction(obs[11], obs[12]) if obs[24] == "OBSERVED" else None,
                amt20=_to_fraction(obs[13], obs[14]) if obs[25] == "OBSERVED" else None,
            )
            pool_key = (rule_id, obs_pit)
            cached_pool = pool_cache.get(pool_key)
            if cached_pool is None:
                pool = []
                buckets: dict[tuple[Any, Any, Any], list[M5Candidate]] = {}
                for candidate in eligible_candidates_by_rule.get(rule_id, ()):
                    sym = candidate["source_symbol"]
                    market_member = market_p0_by_entity.get(candidate["entity_id"])
                    pinfo = price_info_by_symbol.get(sym, {})
                    cand_obj = M5Candidate(
                        entity_id=candidate["entity_id"],
                        source_symbol=sym,
                        rule_state=candidate["state"],
                        safety_gate_passed=(
                            True
                            if candidate["safety_state"] == "TRUE"
                            else False
                            if candidate["safety_state"] == "FALSE"
                            else None
                        ),
                        board_type=candidate["board_type"],
                        is_st=candidate["is_st"],
                        industry_id=obs_verified_industry.get(candidate["entity_id"]),
                        p0=(market_member or pinfo).get("p0"),
                        rps20=candidate["rps20"],
                        pos60=candidate["pos60"],
                        amt20=candidate["amt20"],
                    )
                    pool.append(cand_obj)
                    buckets.setdefault(
                        (cand_obj.board_type, cand_obj.is_st, cand_obj.industry_id),
                        [],
                    ).append(cand_obj)
                cached_pool = (pool, buckets)
                pool_cache[pool_key] = cached_pool
            else:
                pool, buckets = cached_pool
            industry_snapshot_present = bool(
                verified_snapshot_ids_by_pit[obs_pit]["INDUSTRY"]
            )
            if not universe_complete:
                match = {
                    "match_status": "UNKNOWN",
                    "match_k": 0,
                    "controls": [],
                    "reason": "M5_RESEARCH_UNIVERSE_OR_RULE_KEYS_INCOMPLETE",
                }
            else:
                # 精确三态分桶：与全量扫描 pool 100% 数学等价（包含所有 None 维度通配桶）
                if (
                    target.board_type is not None
                    and target.is_st is not None
                    and target.industry_id is not None
                ):
                    unknown_scan_pool: list[M5Candidate] = []
                    for tb in (target.board_type, None):
                        for ts in (target.is_st, None):
                            for ti in (target.industry_id, None):
                                bucket_items = buckets.get((tb, ts, ti))
                                if bucket_items:
                                    unknown_scan_pool.extend(bucket_items)
                    exact_match_pool = buckets.get(
                        (target.board_type, target.is_st, target.industry_id), ()
                    )
                else:
                    unknown_scan_pool = pool
                    exact_match_pool = pool
                if any(
                    _candidate_m5_state_is_unknown(
                        target,
                        candidate,
                        industry_snapshot_present=industry_snapshot_present,
                    )
                    for candidate in unknown_scan_pool
                ):
                    match = {
                        "match_status": "UNKNOWN",
                        "match_k": 0,
                        "controls": [],
                        "reason": "M5_POTENTIAL_CONTROL_HAS_UNKNOWN_REQUIRED_FACT",
                    }
                else:
                    match = match_m5_controls_for_t0(target, exact_match_pool)
            if match.get("reason"):
                m5_match_reason_by_observation[obs_id] = str(match["reason"])
            member_controls = (
                match["controls"] if match["match_status"] == "MATCHED" else []
            )
            control_rows_to_insert = []
            for item in member_controls:
                weight = item["weight"]
                distance = item["distance"]
                c_entity = str(item["entity_id"])
                c_symbol = str(item["source_symbol"])
                frozen_src = market_p0_by_entity.get(c_entity)
                if frozen_src is None or frozen_src.get("p0_quality") != "OBSERVED":
                    pinfo = price_info_by_symbol.get(c_symbol, {})
                    if (
                        pinfo.get("p0_quality") == "OBSERVED"
                        and pinfo.get("p0") is not None
                    ):
                        frozen_src = pinfo
                if (
                    frozen_src is not None
                    and frozen_src.get("p0_quality") == "OBSERVED"
                    and frozen_src.get("p0") is not None
                ):
                    c_p0_num, c_p0_den = _pair(frozen_src.get("p0"))
                    c_p0_quality = "OBSERVED"
                    c_coord_id = frozen_src.get("coordinate_id")
                    c_coord_quality = str(
                        frozen_src.get("coordinate_quality") or "UNKNOWN"
                    )
                    c_capture_id = frozen_src.get("price_source_capture_id")
                else:
                    c_p0_num, c_p0_den = None, None
                    c_p0_quality = "UNKNOWN"
                    c_coord_id = None
                    c_coord_quality = "UNKNOWN"
                    c_capture_id = None
                control_rows_to_insert.append(
                    (
                        obs_id,
                        t0_session,
                        rule_id,
                        entity_id,
                        int(item["rank"]),
                        c_entity,
                        c_symbol,
                        str(match["match_status"]),
                        int(match["match_k"]),
                        distance.numerator,
                        distance.denominator,
                        weight.numerator,
                        weight.denominator,
                        c_p0_num,
                        c_p0_den,
                        c_p0_quality,
                        c_coord_id,
                        c_coord_quality,
                        c_capture_id,
                    )
                )
            if not control_rows_to_insert:
                control_rows_to_insert.append(
                    (
                        obs_id,
                        t0_session,
                        rule_id,
                        entity_id,
                        0,
                        None,
                        None,
                        str(match["match_status"]),
                        int(match["match_k"]),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        "NOT_APPLICABLE",
                        None,
                        "NOT_APPLICABLE",
                        None,
                    )
                )
            if is_unknown_placeholder:
                rebuilt_m5_obs_ids.add(obs_id)
                if str(match["match_status"]) != "UNKNOWN":
                    cursor.execute(
                        """DELETE FROM stock.formal_m5_matched_controls
                           WHERE observation_id=%s
                             AND control_rank=0
                             AND match_status='UNKNOWN'""",
                        (obs_id,),
                    )
            _batch_insert_values(
                cursor,
                insert_head="""INSERT INTO stock.formal_m5_matched_controls (
                    observation_id,t0_session,rule_id,target_entity_id,control_rank,
                    control_entity_id,control_symbol,match_status,match_k,
                    distance_num,distance_den,weight_num,weight_den,
                    t0_p0_numerator,t0_p0_denominator,t0_p0_quality,
                    coordinate_id,coordinate_quality,price_source_capture_id
                )""",
                conflict_tail="ON CONFLICT (observation_id,control_rank) DO NOTHING",
                col_count=19,
                rows=control_rows_to_insert,
            )
            controls_inserted += len(control_rows_to_insert)

        if rebuilt_m5_obs_ids:
            skip_m5_keys = {
                key for key in skip_m5_keys if key[0] not in rebuilt_m5_obs_ids
            }

        cursor.execute(
            """SELECT observation_id,control_rank,control_entity_id,control_symbol,
                      match_status,match_k,distance_num,distance_den,weight_num,weight_den,
                      t0_p0_numerator,t0_p0_denominator,t0_p0_quality,
                      coordinate_id,coordinate_quality,price_source_capture_id
               FROM stock.formal_m5_matched_controls
               WHERE t0_session=%s
               ORDER BY observation_id,control_rank""",
            (t0_session,),
        )
        frozen_controls: dict[int, dict[str, Any]] = {}
        for r in cursor.fetchall():
            oid = int(r[0])
            current = frozen_controls.setdefault(
                oid,
                {
                    "match_status": str(r[4]),
                    "match_k": int(r[5]),
                    "row_statuses": {str(r[4])},
                    "row_match_counts": {int(r[5])},
                    "members": [],
                },
            )
            current["row_statuses"].add(str(r[4]))
            current["row_match_counts"].add(int(r[5]))
            if int(r[1]) > 0 and r[2] is not None and r[3] is not None:
                weight = _to_fraction(r[8], r[9])
                current["members"].append(
                    {
                        "rank": int(r[1]),
                        "entity_id": str(r[2]),
                        "source_symbol": str(r[3]),
                        "weight": weight,
                        "p0": _to_fraction(r[10], r[11]),
                        "p0_quality": str(r[12]),
                        "coordinate_id": r[13],
                        "coordinate_quality": str(r[14]),
                        "price_source_capture_id": r[15],
                    }
                )
        for control_fact in frozen_controls.values():
            if control_fact["match_status"] != "MATCHED":
                continue
            members = control_fact["members"]
            member_ids = {member["entity_id"] for member in members}
            ranks = {member["rank"] for member in members}
            weights = [member["weight"] for member in members]
            expected_weight = (
                Fraction(1, control_fact["match_k"])
                if control_fact["match_k"] in (3, 4, 5)
                else None
            )
            if (
                control_fact["match_k"] not in (3, 4, 5)
                or len(members) != control_fact["match_k"]
                or len(member_ids) != len(members)
                or ranks != set(range(1, control_fact["match_k"] + 1))
                or len(control_fact["row_statuses"]) != 1
                or len(control_fact["row_match_counts"]) != 1
                or any(weight != expected_weight for weight in weights)
                or sum(weights, Fraction(0)) != Fraction(1)
            ):
                control_fact["match_status"] = "UNKNOWN"
                control_fact["reason_codes"] = [
                    "T0_FROZEN_M5_MEMBER_SET_OR_WEIGHT_CONFLICTED"
                ]
                control_fact["members"] = []

        benchmark_rows: list[tuple[Any, ...]] = []
        target_rows: list[tuple[Any, ...]] = []
        m5_outcome_rows: list[tuple[Any, ...]] = []
        basket_cache: dict[tuple[str, str, int], dict[str, Any]] = {}
        valid_members_cache: dict[tuple[str, str, int | None, int | None], bool] = {}
        preindexed_symbol_rows = _build_symbol_session_row_index(
            qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
            capture_by_id=capture_by_id,
        )
        member_endpoint_cache: dict[tuple[Any, ...], dict[str, Any]] = {}
        full_path_cache: dict[tuple[Any, ...], tuple[Any, tuple[str, ...]]] = {}

        for obs in obs_rows:
            obs_id = int(obs[0])
            entity_type = str(obs[2])
            entity_id = str(obs[3])
            symbol = str(obs[4] or "")
            obs_p0 = _to_fraction(obs[6], obs[7])
            raw_info = price_info_by_symbol.get(symbol, {})
            target_member = market_p0_by_entity.get(entity_id)
            if obs[21] != "OBSERVED" or (
                target_member and obs_p0 != target_member.get("p0")
            ):
                target_member = None
            if target_member is None:
                obs_frozen_coord = obs[8]
                obs_frozen_cap = _parse_qfq_capture_from_coord(obs_frozen_coord)
                raw_cap = raw_info.get("price_source_capture_id")
                raw_capture = (
                    capture_by_id.get(raw_cap) if type(raw_cap) is int else None
                )
                is_supplier_rebased_target = (
                    obs[21] == "OBSERVED"
                    and obs_p0 is not None
                    and raw_info.get("p0_quality") == "OBSERVED"
                    and raw_info.get("p0") is not None
                    and raw_info.get("p0") != obs_p0
                    and _is_supplier_rebase_capture(raw_capture)
                    and (obs_frozen_cap is None or raw_cap != obs_frozen_cap)
                )
                target_member = {
                    "entity_id": entity_id,
                    "source_symbol": symbol,
                    "p0": obs_p0,
                    "p0_quality": (
                        "OBSERVED"
                        if obs[21] == "OBSERVED" and obs_p0 is not None
                        else "UNKNOWN"
                    ),
                    "coordinate_id": (
                        obs_frozen_coord
                        if is_supplier_rebased_target
                        else raw_info.get("coordinate_id")
                    ),
                    "coordinate_quality": (
                        str(obs[22])
                        if is_supplier_rebased_target
                        else raw_info.get("coordinate_quality", "UNKNOWN")
                    ),
                    "price_source_capture_id": (
                        obs_frozen_cap
                        if is_supplier_rebased_target
                        else raw_info.get("price_source_capture_id")
                    ),
                    "weight": Fraction(1),
                    "reason_codes": list(raw_info.get("reason_codes") or ()),
                }
                if obs_p0 is None or (
                    raw_info.get("p0") != obs_p0 and not is_supplier_rebased_target
                ):
                    target_member["p0_quality"] = "UNKNOWN"
                    target_member["coordinate_id"] = None
                    target_member["coordinate_quality"] = "UNKNOWN"
                    target_member["reason_codes"] = [
                        "OBSERVATION_P0_DIFFERS_FROM_VERIFIED_T0_RAW"
                    ]

            control_fact = frozen_controls.get(
                obs_id, {"match_status": "UNKNOWN", "match_k": 0, "members": []}
            )
            for horizon in _FORWARD_HORIZONS:
                endpoint_session = due_horizons.get(horizon)
                target_key = (obs_id, horizon)
                stored_target = existing_target_by_key.get(target_key)
                path_sessions = (
                    tuple(sessions[t0_idx + 1 : t0_idx + horizon + 1])
                    if endpoint_session is not None
                    else ()
                )
                if target_key in skip_target_keys and stored_target is not None:
                    target_result = {
                        "endpoint_session": stored_target[2],
                        "return_value": _to_fraction(
                            stored_target[5], stored_target[6]
                        ),
                        "quality": str(stored_target[3]),
                        "quote_age_sessions": stored_target[7],
                        "terminal_value": _to_fraction(
                            stored_target[8], stored_target[9]
                        ),
                        "terminal_quality": str(stored_target[10]),
                        "reason_codes": list(stored_target[4] or ()),
                    }
                elif endpoint_session is None:
                    target_result = {
                        "endpoint_session": None,
                        "return_value": None,
                        "quality": "NOT_DUE",
                        "quote_age_sessions": None,
                        "terminal_value": None,
                        "terminal_quality": "NOT_APPLICABLE",
                        "reason_codes": ["OFFICIAL_HORIZON_NOT_DUE"],
                    }
                elif entity_type == "STOCK":
                    endpoint_result = _resolve_member_endpoint(
                        member=target_member,
                        t0_session=t0_session,
                        endpoint_session=endpoint_session,
                        path_sessions=path_sessions,
                        all_sessions=sessions,
                        qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
                        capture_by_id=capture_by_id,
                        trade_status_by_symbol_session=trade_status_by_symbol_session,
                        terminal_value_fact=_terminal_fact_for_endpoint(
                            entity_id=entity_id,
                            endpoint_session=endpoint_session,
                            supplied_facts=terminal_value_facts,
                            delisting_facts_by_entity=delisting_facts_by_entity,
                        ),
                        endpoint_entity_by_symbol_session=endpoint_entity_by_symbol_session,
                        preindexed_symbol_rows=preindexed_symbol_rows,
                    )
                    target_result = {
                        "endpoint_session": endpoint_session,
                        "return_value": endpoint_result.get("return_value"),
                        "quality": endpoint_result.get("quality", "UNKNOWN"),
                        "quote_age_sessions": endpoint_result.get("quote_age_sessions"),
                        "terminal_value": endpoint_result.get("terminal_value"),
                        "terminal_quality": endpoint_result.get(
                            "terminal_quality", "NOT_APPLICABLE"
                        ),
                        "reason_codes": list(endpoint_result.get("reason_codes") or ()),
                    }
                else:
                    target_result = {
                        "endpoint_session": endpoint_session,
                        "return_value": None,
                        "quality": "UNKNOWN",
                        "quote_age_sessions": None,
                        "terminal_value": None,
                        "terminal_quality": "NOT_APPLICABLE",
                        "reason_codes": ["SECTOR_TARGET_HAS_NO_INDEPENDENT_QFQ_PRICE"],
                    }
                target_num, target_den = _pair(target_result.get("return_value"))
                terminal_num, terminal_den = _pair(target_result.get("terminal_value"))
                if entity_type == "STOCK" and (
                    target_key not in skip_target_keys
                    and target_key not in skip_target_not_due_keys
                ):
                    target_rows.append(
                        (
                            obs_id,
                            t0_session,
                            horizon,
                            target_result.get("endpoint_session"),
                            target_num,
                            target_den,
                            str(target_result.get("quality") or "UNKNOWN"),
                            target_result.get("quote_age_sessions"),
                            terminal_num,
                            terminal_den,
                            str(target_result.get("terminal_quality") or "UNKNOWN"),
                            list(target_result.get("reason_codes") or ()),
                        )
                    )

                for kind, ref_id, spec_reasons in target_specs.get(obs_id, ()):
                    group_key = (kind, ref_id)
                    group_members = frozen_members.get(group_key, [])
                    frozen_ref_info = existing_frozen_refs.get((f"OBS:{obs_id}", kind))
                    if (
                        kind == "MARKET"
                        and not invalidated_market
                        and frozen_ref_info is not None
                        and frozen_ref_info[1] is not None
                        and frozen_ref_info[2] is not None
                    ):
                        coverage_num, coverage_den = (
                            frozen_ref_info[1],
                            frozen_ref_info[2],
                        )
                    elif kind == "MARKET" and shared_frozen_market_cov is not None:
                        coverage_num, coverage_den = shared_frozen_market_cov
                    else:
                        coverage_num, coverage_den = (
                            _pair(market_coverage) if kind == "MARKET" else (None, None)
                        )
                    effective_cov_ratio = (
                        _to_fraction(coverage_num, coverage_den)
                        if kind == "MARKET"
                        else None
                    )
                    if spec_reasons:
                        # 共享成员存在不得覆盖单观察自身资格失败或市场首次门槛拒绝。
                        freeze_reasons = list(spec_reasons)
                        effective_members: list[dict[str, Any]] = []
                    elif group_members:
                        vm_key = (kind, ref_id, coverage_num, coverage_den)
                        is_valid_members = valid_members_cache.get(vm_key)
                        if is_valid_members is None:
                            is_valid_members = _is_valid_frozen_benchmark_members(
                                kind, group_members, coverage_ratio=effective_cov_ratio
                            )
                            valid_members_cache[vm_key] = is_valid_members
                        if is_valid_members:
                            # 观察自身资格合法且已有合法冻结成员集：后继到期仅用冻结成员/P0/权重结算。
                            freeze_reasons = []
                            effective_members = group_members
                        else:
                            effective_members = []
                            freeze_reasons = list(spec_reasons)
                            if not freeze_reasons:
                                freeze_reasons.append(_T0_FIXED_UNKNOWN)
                            if kind == "MARKET" and not (
                                universe_complete
                                and market_ok
                                and market_reason is None
                            ):
                                freeze_reasons = list(freeze_reasons) + [
                                    market_reason or "T0_RESEARCH_UNIVERSE_INCOMPLETE"
                                ]
                                if universe_complete and market_reason in {
                                    "MARKET_BENCHMARK_UNDER_MIN_MEMBERS_2",
                                    "MARKET_BENCHMARK_COVERAGE_BELOW_0_8",
                                }:
                                    freeze_reasons.append(
                                        "COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE"
                                    )
                    else:
                        effective_members = []
                        freeze_reasons = list(spec_reasons)
                        if not freeze_reasons:
                            freeze_reasons.append(_T0_FIXED_UNKNOWN)
                        if kind == "MARKET" and not (
                            universe_complete and market_ok and market_reason is None
                        ):
                            freeze_reasons = list(freeze_reasons) + [
                                market_reason or "T0_RESEARCH_UNIVERSE_INCOMPLETE"
                            ]
                            if universe_complete and market_reason in {
                                "MARKET_BENCHMARK_UNDER_MIN_MEMBERS_2",
                                "MARKET_BENCHMARK_COVERAGE_BELOW_0_8",
                            }:
                                freeze_reasons.append(
                                    "COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE"
                                )
                    benchmark_key = (f"OBS:{obs_id}", horizon, kind)
                    stored_benchmark = existing_benchmark_by_key.get(benchmark_key)
                    if (
                        endpoint_session is None
                        and stored_benchmark is not None
                        and (
                            (
                                stored_benchmark[4] is not None
                                and stored_benchmark[4] > research_cutoff
                                and str(stored_benchmark[5]) != "NOT_DUE"
                            )
                            or (
                                stored_benchmark[4] is None
                                and str(stored_benchmark[5]) == "NOT_DUE"
                                and str(stored_benchmark[3]) == ref_id
                                and int(stored_benchmark[7]) == len(effective_members)
                            )
                        )
                    ):
                        # A包: 较早研究截止日不得覆盖已经合法成熟的较晚期限，也不得因缺晚捕获重复改写既有NOT_DUE。
                        continue
                    if (
                        not m5_ledger_stale
                        and not (kind == "MARKET" and invalidated_market)
                        and (kind, ref_id) not in p0_backfilled_scopes
                        and stored_benchmark is not None
                    ):
                        (
                            _st_tk,
                            _st_h,
                            _st_kind,
                            st_ref,
                            st_endpoint,
                            st_quality,
                            st_reasons,
                            st_member_count,
                            st_cov_num,
                            st_cov_den,
                        ) = stored_benchmark
                        ref_and_cov_match = (
                            str(st_ref) == ref_id
                            and int(st_member_count) == len(effective_members)
                            and (st_cov_num, st_cov_den) == (coverage_num, coverage_den)
                        )
                        if endpoint_session is None:
                            expected_not_due_reasons = sorted(
                                set(["OFFICIAL_HORIZON_NOT_DUE"] + freeze_reasons)
                            )
                            if (
                                ref_and_cov_match
                                and st_endpoint is None
                                and str(st_quality) == "NOT_DUE"
                                and sorted(set(st_reasons or ()))
                                == expected_not_due_reasons
                            ):
                                continue
                        else:
                            if (
                                (obs_id, horizon) not in terminal_recomputed_target_keys
                                and ref_and_cov_match
                                and st_endpoint == endpoint_session
                                and _output_is_complete(
                                    st_quality, st_reasons, benchmark_kind=kind
                                )
                            ):
                                continue
                    cache_key = (kind, ref_id, horizon)
                    if endpoint_session is None:
                        basket = {
                            "outcome_quality": "NOT_DUE",
                            "basket_member_count": len(effective_members),
                            "evaluable_member_count": 0,
                            "estimated_member_count": 0,
                            "max_quote_age_sessions": None,
                            "endpoint_return": None,
                            "mfe_close": None,
                            "mae_close": None,
                            "mdd_close": None,
                            "reason_codes": sorted(
                                set(["OFFICIAL_HORIZON_NOT_DUE"] + freeze_reasons)
                            ),
                        }
                    elif freeze_reasons:
                        basket = {
                            "outcome_quality": "UNKNOWN",
                            "basket_member_count": len(effective_members),
                            "evaluable_member_count": 0,
                            "estimated_member_count": 0,
                            "max_quote_age_sessions": None,
                            "endpoint_return": None,
                            "mfe_close": None,
                            "mae_close": None,
                            "mdd_close": None,
                            "reason_codes": sorted(set(freeze_reasons)),
                        }
                    else:
                        if cache_key not in basket_cache:
                            basket_cache[cache_key] = _basket_endpoint(
                                members=effective_members,
                                endpoint_session=endpoint_session,
                                path_sessions=path_sessions,
                                t0_session=t0_session,
                                all_sessions=sessions,
                                qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
                                capture_by_id=capture_by_id,
                                trade_status_by_symbol_session=trade_status_by_symbol_session,
                                terminal_value_facts=terminal_value_facts,
                                delisting_facts_by_entity=delisting_facts_by_entity,
                                benchmark_kind=kind,
                                coverage_ratio=effective_cov_ratio,
                                endpoint_entity_by_symbol_session=endpoint_entity_by_symbol_session,
                                preindexed_symbol_rows=preindexed_symbol_rows,
                                member_endpoint_cache=member_endpoint_cache,
                                full_path_cache=full_path_cache,
                            )
                        basket = basket_cache[cache_key]
                    target_return = target_result.get("return_value")
                    rel = None
                    rel_reason: list[str] = []
                    if (
                        target_result.get("quality") == "OBSERVED"
                        and basket.get("outcome_quality") == "OBSERVED"
                        and target_return is not None
                        and basket.get("endpoint_return") is not None
                    ):
                        rel = target_return - basket["endpoint_return"]
                    elif (
                        target_result.get("quality") == "MARKED_ESTIMATE"
                        or basket.get("outcome_quality") == "MARKED_ESTIMATE"
                    ):
                        rel_reason.append(
                            "RELATIVE_RETURN_KEPT_SEPARATE_FROM_MARKED_ESTIMATE"
                        )
                    elif kind == "SELF_BASKET" and entity_type != "STOCK":
                        rel_reason.append(
                            "RELATIVE_RETURN_NOT_APPLICABLE_TO_SECTOR_TARGET"
                        )
                    elif _is_permanent_unknown_reasons(
                        target_result.get("reason_codes")
                    ):
                        rel_reason.append(
                            "COMPLETE_UNKNOWN_RELATIVE_RETURN_TARGET_UNAVAILABLE"
                        )
                    else:
                        rel_reason.append("RELATIVE_RETURN_INPUT_UNKNOWN_OR_INCOMPLETE")
                    output_reasons = sorted(
                        set(
                            freeze_reasons
                            + list(basket.get("reason_codes") or ())
                            + rel_reason
                        )
                    )
                    if (
                        not output_reasons
                        and basket.get("outcome_quality") == "UNKNOWN"
                    ):
                        output_reasons = ["BENCHMARK_UNKNOWN"]
                    b_num, b_den = _pair(basket.get("endpoint_return"))
                    r_num, r_den = _pair(rel)
                    mfe_num, mfe_den = _pair(basket.get("mfe_close"))
                    mae_num, mae_den = _pair(basket.get("mae_close"))
                    mdd_num, mdd_den = _pair(basket.get("mdd_close"))
                    benchmark_rows.append(
                        (
                            t0_session,
                            f"OBS:{obs_id}",
                            horizon,
                            kind,
                            ref_id,
                            endpoint_session,
                            int(
                                basket.get(
                                    "basket_member_count", len(effective_members)
                                )
                            ),
                            int(basket.get("evaluable_member_count", 0)),
                            coverage_num,
                            coverage_den,
                            b_num,
                            b_den,
                            r_num,
                            r_den,
                            mfe_num,
                            mfe_den,
                            mae_num,
                            mae_den,
                            mdd_num,
                            mdd_den,
                            str(basket.get("outcome_quality") or "UNKNOWN"),
                            output_reasons,
                            int(basket.get("estimated_member_count", 0)),
                            basket.get("max_quote_age_sessions"),
                        )
                    )

                # M5的成员身份、精确距离与权重已在首次T0登记冻结；这里仅用原成员结算。
                if entity_type != "STOCK":
                    continue
                match_status = str(control_fact["match_status"])
                match_k = int(control_fact["match_k"])
                frozen_control_members = control_fact["members"]
                if endpoint_session is None:
                    # 未成熟期限由只读Reader按日历呈现NOT_DUE，不登记或反复覆盖结果行。
                    continue
                if match_status != "MATCHED" or len(frozen_control_members) < 3:
                    for variant in ("ITT", "CLEAN_SENSITIVITY"):
                        if (obs_id, horizon, variant) in skip_m5_keys:
                            continue
                        if match_status == "INSUFFICIENT_MATCH":
                            m5_reasons = [
                                "M5_T0_MATCH_INSUFFICIENT",
                                "COMPLETE_UNKNOWN_M5_INSUFFICIENT_MATCH",
                            ]
                        else:
                            m5_reasons = list(
                                control_fact.get("reason_codes")
                                or [
                                    m5_match_reason_by_observation.get(
                                        obs_id, "M5_T0_MATCH_INPUT_UNKNOWN"
                                    )
                                ]
                            )
                            if (
                                universe_complete
                                and "M5_POTENTIAL_CONTROL_HAS_UNKNOWN_REQUIRED_FACT"
                                in m5_reasons
                                and "COMPLETE_UNKNOWN_M5_POTENTIAL_CONTROL_UNKNOWN"
                                not in m5_reasons
                            ):
                                m5_reasons.append(
                                    "COMPLETE_UNKNOWN_M5_POTENTIAL_CONTROL_UNKNOWN"
                                )
                            obs_pit_flag = str(obs[31]) != "H"
                            obs_ind_snaps = set(
                                verified_snapshot_ids_by_pit[obs_pit_flag]["INDUSTRY"]
                            )
                            obs_ind_snapshot_clean = bool(obs_ind_snaps) and not any(
                                cnt > 0
                                for (
                                    sid,
                                    bkind,
                                    _bid,
                                ), cnt in unmapped_boards_by_snapshot.items()
                                if bkind == "INDUSTRY" and sid in obs_ind_snaps
                            )
                            obs_ind_map = verified_industry_by_symbol_by_pit[
                                obs_pit_flag
                            ]
                            obs_loo_ind_map = lane_inputs_by_pit[obs_pit_flag][
                                "loo_industry_by_entity"
                            ]
                            obs_tdx_ind = obs_ind_map.get(symbol)
                            obs_loo_ind = obs_loo_ind_map.get(entity_id)
                            obs_industry_no_conflict = (
                                obs_tdx_ind is None
                                or obs_loo_ind in {None, obs_tdx_ind}
                            )
                            obs_industry_snapshot_present = (
                                obs_ind_snapshot_clean
                                and bool(obs_ind_map)
                                and obs_industry_no_conflict
                                and symbol not in identity_conflicts
                            )
                            obs_industry_no_t0_snapshot_confirmed = (
                                not obs_ind_snaps
                                and t0_tdx_non_pit_only_confirmed
                                and symbol not in identity_conflicts
                            )
                            obs_is_suspended_t0 = trade_status_by_symbol_session.get(
                                (symbol, t0_session)
                            ) == {"SUSPENDED"}
                            obs_t0_price_confirmed = (
                                obs[21] == "OBSERVED" or obs_is_suspended_t0
                            )
                            obs_upstream_features_complete = (
                                t0_upstream_ledger_status.get("CORE_PROFILE")
                                == "COMPLETE"
                                and t0_upstream_ledger_status.get("CROSS_SECTION")
                                == "COMPLETE"
                                and obs[30] == "OBSERVED"
                                and (
                                    obs_is_suspended_t0
                                    or (
                                        symbol in t0_profile_present_symbols
                                        and symbol in t0_cs_present_symbols
                                    )
                                )
                            )
                            if (
                                universe_complete
                                and (
                                    obs_industry_snapshot_present
                                    or obs_industry_no_t0_snapshot_confirmed
                                )
                                and obs_t0_price_confirmed
                                and obs_upstream_features_complete
                                and "TARGET_M5_FEATURES_OR_INDUSTRY_UNKNOWN"
                                in m5_reasons
                                and "COMPLETE_UNKNOWN_M5_TARGET_FEATURES_UNKNOWN"
                                not in m5_reasons
                            ):
                                m5_reasons.append(
                                    "COMPLETE_UNKNOWN_M5_TARGET_FEATURES_UNKNOWN"
                                )
                        m5_outcome_rows.append(
                            (
                                obs_id,
                                horizon,
                                variant,
                                match_status,
                                match_k,
                                None,
                                None,
                                None,
                                None,
                                "UNKNOWN",
                                m5_reasons,
                                0,
                                None,
                            )
                        )
                    continue
                itt_sig_and_outcome: (
                    tuple[tuple[tuple[Any, ...], ...], dict[str, Any]] | None
                ) = None
                for variant in ("ITT", "CLEAN_SENSITIVITY"):
                    selected_controls = [
                        dict(control) for control in frozen_control_members
                    ]
                    clean_state_unknown = False
                    clean_state_missing = False
                    if variant == "CLEAN_SENSITIVITY":
                        clean_controls = []
                        for control in selected_controls:
                            daily_states = later_state_by_key.get(
                                (str(obs[1]), control["entity_id"]), {}
                            )
                            if any(
                                daily_states.get(session) == "TRUE"
                                for session in path_sessions
                            ):
                                continue
                            if any(
                                daily_states.get(session) != "FALSE"
                                for session in path_sessions
                            ):
                                clean_state_unknown = True
                                if any(
                                    daily_states.get(session)
                                    not in {"FALSE", "UNKNOWN"}
                                    for session in path_sessions
                                ):
                                    clean_state_missing = True
                                continue
                            clean_controls.append(control)
                        selected_controls = clean_controls
                    if (obs_id, horizon, variant) in skip_m5_keys and variant == "ITT":
                        continue
                    stored_m5 = existing_m5_by_key.get((obs_id, horizon, variant))
                    if variant == "CLEAN_SENSITIVITY" and clean_state_unknown:
                        clean_unk_reasons = ["CLEAN_CONTROL_CONVERSION_STATE_UNKNOWN"]
                        if not clean_state_missing:
                            clean_unk_reasons.append(
                                "COMPLETE_UNKNOWN_M5_CLEAN_CONVERSION_UNKNOWN"
                            )
                        m5_outcome_rows.append(
                            (
                                obs_id,
                                horizon,
                                variant,
                                match_status,
                                match_k,
                                None,
                                None,
                                None,
                                None,
                                "UNKNOWN",
                                clean_unk_reasons,
                                0,
                                None,
                            )
                        )
                        continue
                    if len(selected_controls) < 3:
                        if (
                            (obs_id, horizon, variant) in skip_m5_keys
                            and stored_m5 is not None
                            and str(stored_m5[3]) == "UNKNOWN"
                            and int(stored_m5[6]) == len(selected_controls)
                            and stored_m5[7] is None
                            and stored_m5[9] is None
                        ):
                            continue
                        m5_outcome_rows.append(
                            (
                                obs_id,
                                horizon,
                                variant,
                                match_status,
                                len(selected_controls),
                                None,
                                None,
                                None,
                                None,
                                "UNKNOWN",
                                [
                                    "CLEAN_CONTROL_SET_FEWER_THAN_3",
                                    "COMPLETE_UNKNOWN_M5_CLEAN_SET_UNDER_MINIMUM",
                                ]
                                if variant == "CLEAN_SENSITIVITY"
                                else ["FROZEN_ITT_CONTROL_SET_INCOMPLETE"],
                                0,
                                None,
                            )
                        )
                        continue
                    if variant == "CLEAN_SENSITIVITY":
                        clean_weight = Fraction(1, len(selected_controls))
                        for control in selected_controls:
                            control["weight"] = clean_weight
                    basket_control_members: list[dict[str, Any]] = []
                    input_missing = False
                    for control in selected_controls:
                        # B2: 始终严格消费 M5 控制成员自身在 T0 冻结的原价格锚与经济坐标；
                        # 不依赖市场基准是否合格，也不在后继期限从 price_info_by_symbol 任意换取新锚。
                        if (
                            control.get("p0_quality") != "OBSERVED"
                            or control.get("p0") is None
                        ):
                            input_missing = True
                            break
                        basket_control_members.append(
                            {
                                "entity_id": control["entity_id"],
                                "source_symbol": control["source_symbol"],
                                "p0": control["p0"],
                                "p0_quality": control["p0_quality"],
                                "coordinate_id": control.get("coordinate_id"),
                                "coordinate_quality": control.get(
                                    "coordinate_quality", "UNKNOWN"
                                ),
                                "price_source_capture_id": control.get(
                                    "price_source_capture_id"
                                ),
                                "weight": control["weight"],
                            }
                        )
                    if input_missing:
                        outcome = {
                            "outcome_quality": "UNKNOWN",
                            "endpoint_return": None,
                            "evaluable_member_count": 0,
                            "estimated_member_count": 0,
                            "max_quote_age_sessions": None,
                            "reason_codes": ["FROZEN_M5_MEMBER_T0_PRICE_MISSING"],
                        }
                    else:
                        ctrl_sig = tuple(
                            (
                                cm["entity_id"],
                                cm["source_symbol"],
                                cm["p0"],
                                cm["p0_quality"],
                                cm["coordinate_id"],
                                cm["coordinate_quality"],
                                cm["price_source_capture_id"],
                                cm["weight"],
                            )
                            for cm in basket_control_members
                        )
                        if (
                            variant == "CLEAN_SENSITIVITY"
                            and itt_sig_and_outcome is not None
                            and itt_sig_and_outcome[0] == ctrl_sig
                        ):
                            base_out = itt_sig_and_outcome[1]
                            outcome = {
                                **base_out,
                                "reason_codes": list(
                                    base_out.get("reason_codes") or ()
                                ),
                            }
                        else:
                            outcome = _basket_endpoint(
                                members=basket_control_members,
                                endpoint_session=endpoint_session,
                                path_sessions=path_sessions,
                                t0_session=t0_session,
                                all_sessions=sessions,
                                qfq_rows_by_symbol_session=qfq_rows_by_symbol_session,
                                capture_by_id=capture_by_id,
                                trade_status_by_symbol_session=trade_status_by_symbol_session,
                                terminal_value_facts=terminal_value_facts,
                                delisting_facts_by_entity=delisting_facts_by_entity,
                                endpoint_entity_by_symbol_session=endpoint_entity_by_symbol_session,
                                compute_path_metrics=False,
                                preindexed_symbol_rows=preindexed_symbol_rows,
                                member_endpoint_cache=member_endpoint_cache,
                                full_path_cache=full_path_cache,
                            )
                            if variant == "ITT":
                                itt_sig_and_outcome = (ctrl_sig, outcome)
                    control_return = outcome.get("endpoint_return")
                    target_return = target_result.get("return_value")
                    excess = None
                    reasons = list(outcome.get("reason_codes") or ())
                    if (
                        target_result.get("quality") == "OBSERVED"
                        and control_return is not None
                    ):
                        excess = target_return - control_return
                    elif target_result.get("quality") == "MARKED_ESTIMATE":
                        reasons.append(
                            "TARGET_ESTIMATE_STORED_SEPARATELY_FROM_M5_EXCESS"
                        )
                    elif target_result.get("quality") != "OBSERVED":
                        if _is_permanent_unknown_reasons(
                            target_result.get("reason_codes")
                        ):
                            reasons.append(
                                "COMPLETE_UNKNOWN_TARGET_ENDPOINT_EXCESS_NOT_COMPUTED"
                            )
                        else:
                            reasons.append(
                                "TARGET_ENDPOINT_UNKNOWN_EXCESS_NOT_COMPUTED"
                            )
                    quality = str(outcome.get("outcome_quality") or "UNKNOWN")
                    effective_k = (
                        match_k if variant == "ITT" else len(selected_controls)
                    )
                    if (
                        variant == "CLEAN_SENSITIVITY"
                        and (obs_id, horizon, variant) in skip_m5_keys
                        and stored_m5 is not None
                    ):
                        # B1: 不能仅凭 match_k 跳过 CLEAN_SENSITIVITY，须核对真实计算收益、超额与质量完全一致。
                        # E2: 仅当实证因传入较早 research_cutoff 截断了既有更新价格捕获导致 UNKNOWN 时，
                        # 才保护既有 OBSERVED 不被早截止降级；正常截止下的合法修订/缺价/实体冲突一律如实覆写。
                        stored_ctrl_ret = _to_fraction(stored_m5[7], stored_m5[8])
                        stored_excess = _to_fraction(stored_m5[9], stored_m5[10])
                        truncated_by_early_cutoff = bool(later_capture_ids) and any(
                            any(
                                int(item.get("qfq_source_capture_id") or 0)
                                in later_capture_ids
                                for item in qfq_rows_by_symbol_session.get(
                                    (control["source_symbol"], endpoint_session), ()
                                )
                            )
                            for control in selected_controls
                        )
                        if (
                            str(stored_m5[3]) == quality
                            and int(stored_m5[6]) == effective_k
                            and stored_ctrl_ret == control_return
                            and stored_excess == excess
                        ) or (
                            truncated_by_early_cutoff
                            and str(stored_m5[3]) == "OBSERVED"
                            and int(stored_m5[6]) == effective_k
                            and quality == "UNKNOWN"
                            and control_return is None
                        ):
                            continue
                    m5_outcome_rows.append(
                        (
                            obs_id,
                            horizon,
                            variant,
                            match_status,
                            effective_k,
                            *_pair(control_return),
                            *_pair(excess),
                            quality,
                            sorted(set(reasons)),
                            int(outcome.get("estimated_member_count", 0)),
                            outcome.get("max_quote_age_sessions"),
                        )
                    )

        if target_rows:
            _batch_insert_values(
                cursor,
                insert_head="""INSERT INTO stock.formal_forward_target_outcomes (
                    observation_id,t0_session,horizon,endpoint_session,
                    target_return_numerator,target_return_denominator,outcome_quality,
                    quote_age_sessions,terminal_value_numerator,terminal_value_denominator,
                    terminal_value_quality,reason_codes
                )""",
                conflict_tail="""ON CONFLICT (observation_id,horizon) DO UPDATE SET
                    endpoint_session=EXCLUDED.endpoint_session,
                    target_return_numerator=EXCLUDED.target_return_numerator,
                    target_return_denominator=EXCLUDED.target_return_denominator,
                    outcome_quality=EXCLUDED.outcome_quality,
                    quote_age_sessions=EXCLUDED.quote_age_sessions,
                    terminal_value_numerator=EXCLUDED.terminal_value_numerator,
                    terminal_value_denominator=EXCLUDED.terminal_value_denominator,
                    terminal_value_quality=EXCLUDED.terminal_value_quality,
                    reason_codes=EXCLUDED.reason_codes,updated_at=now()""",
                col_count=12,
                rows=target_rows,
            )
        valid_target_keys = sorted({f"OBS:{row[0]}" for row in obs_rows})
        cursor.execute(
            """DELETE FROM stock.formal_forward_benchmarks
               WHERE t0_session=%s
                 AND NOT (target_key = ANY(%s::text[]))""",
            (t0_session, valid_target_keys),
        )
        if benchmark_rows:
            _batch_insert_values(
                cursor,
                insert_head="""INSERT INTO stock.formal_forward_benchmarks (
                    t0_session,target_key,horizon,benchmark_kind,benchmark_ref_id,
                    endpoint_session,basket_member_count,evaluable_member_count,
                    coverage_ratio_num,coverage_ratio_den,benchmark_return_num,
                    benchmark_return_den,relative_return_num,relative_return_den,
                    mfe_close_num,mfe_close_den,mae_close_num,mae_close_den,
                    mdd_close_num,mdd_close_den,outcome_quality,reason_codes,
                    estimated_member_count,max_quote_age_sessions
                )""",
                conflict_tail="""ON CONFLICT (t0_session,target_key,horizon,benchmark_kind) DO UPDATE SET
                    benchmark_ref_id=EXCLUDED.benchmark_ref_id,
                    endpoint_session=EXCLUDED.endpoint_session,
                    basket_member_count=EXCLUDED.basket_member_count,
                    evaluable_member_count=EXCLUDED.evaluable_member_count,
                    coverage_ratio_num=EXCLUDED.coverage_ratio_num,
                    coverage_ratio_den=EXCLUDED.coverage_ratio_den,
                    benchmark_return_num=EXCLUDED.benchmark_return_num,
                    benchmark_return_den=EXCLUDED.benchmark_return_den,
                    relative_return_num=EXCLUDED.relative_return_num,
                    relative_return_den=EXCLUDED.relative_return_den,
                    mfe_close_num=EXCLUDED.mfe_close_num,mfe_close_den=EXCLUDED.mfe_close_den,
                    mae_close_num=EXCLUDED.mae_close_num,mae_close_den=EXCLUDED.mae_close_den,
                    mdd_close_num=EXCLUDED.mdd_close_num,mdd_close_den=EXCLUDED.mdd_close_den,
                    outcome_quality=EXCLUDED.outcome_quality,reason_codes=EXCLUDED.reason_codes,
                    estimated_member_count=EXCLUDED.estimated_member_count,
                    max_quote_age_sessions=EXCLUDED.max_quote_age_sessions,updated_at=now()""",
                col_count=24,
                rows=benchmark_rows,
            )
            industry_updates = [
                row
                for row in benchmark_rows
                if row[3] == "PRIMARY_INDUSTRY" and row[5] is not None
            ]
            m5_limit_invalidation: dict[str, Any] | None = None
            industry_benchmark_due_sessions: list[str] = []
            if industry_updates:
                from stock_a.storage.postgres.limit_research import (
                    OUTCOME_HORIZONS as _LIMIT_OUTCOME_HORIZONS,
                    invalidate_limit_industry,
                    limit_schema_ready_in_cursor,
                )

                if limit_schema_ready_in_cursor(cursor):
                    observed_symbols = {
                        f"OBS:{row[0]}": row[4]
                        for row in obs_rows
                        if row[4] and row[2] == "STOCK"
                    }
                    affected_industry: dict[int | None, set[str]] = {}
                    affected_due_days: set[date] = set()
                    for row in industry_updates:
                        _, target, horizon, kind, ref, _, count = row[:7]
                        symbol = observed_symbols.get(target)
                        if symbol is None:
                            continue
                        prior = existing_benchmark_by_key.get((target, horizon, kind))
                        # 引用、规模或原P0补缺也影响依赖同一冻结篮子的T+30。
                        scope = (
                            None
                            if prior is None
                            or (prior[3], prior[7]) != (ref, count)
                            or (kind, ref) in p0_backfilled_scopes
                            else horizon
                        )
                        affected_industry.setdefault(scope, set()).add(symbol)
                        if scope is None:
                            for lh in _LIMIT_OUTCOME_HORIZONS:
                                if (
                                    t0_idx + lh < len(sessions)
                                    and sessions[t0_idx + lh] <= research_cutoff
                                ):
                                    affected_due_days.add(sessions[t0_idx + lh])
                        elif (
                            scope in _LIMIT_OUTCOME_HORIZONS
                            and t0_idx + scope < len(sessions)
                            and sessions[t0_idx + scope] <= research_cutoff
                        ):
                            affected_due_days.add(sessions[t0_idx + scope])
                    industry_benchmark_due_sessions = sorted(
                        d.isoformat() for d in affected_due_days
                    )
                    m5_limit_reports: list[dict[str, Any]] = []
                    for horizon, symbols in affected_industry.items():
                        rep = invalidate_limit_industry(
                            cursor,
                            session=t0_session,
                            symbols=sorted(symbols),
                            horizon=horizon,
                        )
                        if rep.get("deleted_by_table") or rep.get(
                            "invalidated_days_by_table"
                        ):
                            m5_limit_reports.append(rep)
                    if m5_limit_reports:
                        from stock_a.storage.postgres.data_jobs_invalidation import (
                            finalize_limit_invalidation_in_cursor,
                        )

                        m5_changed_symbols = sorted(
                            {
                                str(sym).strip().upper()
                                for syms in affected_industry.values()
                                for sym in syms
                                if sym
                            }
                        )
                        m5_limit_invalidation = finalize_limit_invalidation_in_cursor(
                            cursor,
                            limit_reports=m5_limit_reports,
                            cutoff=research_cutoff,
                            current_job_id=current_job_id,
                            changed_symbols=m5_changed_symbols,
                            max_unconfirmed_invalidation_days=effective_guard_days,
                            confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                            reason_message="正式行业基准结果发生变化，涨停专题期限结果已失效。",
                        )
        else:
            m5_limit_invalidation = None
            industry_benchmark_due_sessions = []
        if m5_outcome_rows:
            _batch_insert_values(
                cursor,
                insert_head="""INSERT INTO stock.formal_m5_control_outcomes (
                    observation_id,horizon,variant,match_status,match_k,
                    control_return_num,control_return_den,excess_return_num,excess_return_den,
                    outcome_quality,reason_codes,estimated_control_count,max_quote_age_sessions
                )""",
                conflict_tail="""ON CONFLICT (observation_id,horizon,variant) DO UPDATE SET
                    match_status=EXCLUDED.match_status,match_k=EXCLUDED.match_k,
                    control_return_num=EXCLUDED.control_return_num,
                    control_return_den=EXCLUDED.control_return_den,
                    excess_return_num=EXCLUDED.excess_return_num,
                    excess_return_den=EXCLUDED.excess_return_den,
                    outcome_quality=EXCLUDED.outcome_quality,reason_codes=EXCLUDED.reason_codes,
                    estimated_control_count=EXCLUDED.estimated_control_count,
                    max_quote_age_sessions=EXCLUDED.max_quote_age_sessions,updated_at=now()""",
                col_count=13,
                rows=m5_outcome_rows,
            )
        from stock_a.storage.postgres.formal_due_completion import (
            record_m5_completion_in_cursor,
        )

        record_m5_completion_in_cursor(
            cursor,
            t0=t0_session,
            cutoff=research_cutoff,
            sessions=sessions,
            revision=revision,
            horizons=_FORWARD_HORIZONS,
            endpoints=due_horizons,
            observation_kinds=tuple(_MATURE_ENROLLMENT_KINDS),
            observations=obs_rows,
            target_specs=target_specs,
            frozen_controls=frozen_controls,
            frozen_members=frozen_members,
        )

    changed = bool(
        benchmark_rows
        or m5_outcome_rows
        or target_rows
        or members_frozen
        or members_p0_updated
        or controls_inserted
        or controls_p0_updated
    )
    return {
        "status": "PERSISTED" if changed else "NO_CHANGE",
        "t0_session": t0_session.isoformat(),
        "benchmarks_inserted": len(benchmark_rows),
        "controls_inserted": controls_inserted,
        "outcomes_inserted": len(m5_outcome_rows),
        "target_outcomes_inserted": len(target_rows),
        "members_frozen": members_frozen,
        "members_p0_updated": members_p0_updated,
        "controls_p0_updated": controls_p0_updated,
        "limit_invalidation": m5_limit_invalidation,
        "industry_benchmark_due_sessions": industry_benchmark_due_sessions,
    }


def read_formal_benchmarks_and_m5(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    research_cutoff: date,
    observation_id: int | None = None,
) -> dict[str, Any]:
    """只读读取不晚于截止日成熟的固定基准成员、绝对端点与M5结果。"""
    if t0_session > research_cutoff:
        raise ValueError("T0不得晚于研究截止日")
    _, _, revision, sessions = _load_calendar(research_cutoff)
    if t0_session not in sessions:
        raise ValueError("T0不在官方交易日历中")
    t0_idx = sessions.index(t0_session)
    due_endpoints = {
        horizon: sessions[t0_idx + horizon]
        for horizon in _FORWARD_HORIZONS
        if t0_idx + horizon < len(sessions)
        and sessions[t0_idx + horizon] <= research_cutoff
    }
    due_horizons = sorted(due_endpoints)
    due_session_values = sorted(set(due_endpoints.values()))
    target_key = f"OBS:{observation_id}" if observation_id else None
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        ledger = get_module_session_read_state_in_cursor(
            cursor,
            module_code="FORMAL_BENCHMARK_M5",
            target_session=t0_session,
            legacy_readback=True,
        )
        record = ledger["record"]
        if due_endpoints and record is not None:
            input_cutoff = record["verified_research_cutoff"]
            due = record["due_cutoff_session"]
            if (
                ledger["blocked"]
                or type(input_cutoff) is not date
                or type(due) is not date
                or not max(due_endpoints.values())
                <= due
                <= input_cutoff
                <= research_cutoff
                or record["calendar_revision"] != revision
            ):
                return {
                    "status": "INCOMPLETE"
                    if ledger["status"] in {"COMPLETE", "NOT_DUE"}
                    else ledger["status"],
                    "reason_code": "M5_LEDGER_SCOPE_UNAVAILABLE",
                    "t0_session": t0_session.isoformat(),
                    "result_count": None,
                    "benchmarks": [],
                    "benchmark_members": [],
                    "target_outcomes": [],
                    "m5_controls": [],
                    "m5_outcomes": [],
                }
        cursor.execute(
            """SELECT target_key,horizon,benchmark_kind,benchmark_ref_id,
                      basket_member_count,
                      coverage_ratio_num,coverage_ratio_den
               FROM stock.formal_forward_benchmarks
               WHERE t0_session=%s AND (%s::text IS NULL OR target_key=%s)
               ORDER BY target_key,horizon,benchmark_kind""",
            (t0_session, target_key, target_key),
        )
        benchmark_key_rows = cursor.fetchall()
        benchmark_keys = [
            {
                "target_key": r[0],
                "horizon": int(r[1]),
                "benchmark_kind": r[2],
                "benchmark_ref_id": r[3],
                "basket_member_count": int(r[4]),
                "coverage_ratio_num": r[5],
                "coverage_ratio_den": r[6],
            }
            for r in benchmark_key_rows
        ]
        cursor.execute(
            """SELECT id,rule_id,entity_type,entity_id,enrollment_kind,
                      t0_industry_id,episode_id,event_id,t0_identity_quality
               FROM stock.formal_research_observations
               WHERE t0_session=%s AND (%s::bigint IS NULL OR id=%s)
               ORDER BY id""",
            (t0_session, observation_id, observation_id),
        )
        all_t0_observation_rows = cursor.fetchall()
        observation_rows = [
            row for row in all_t0_observation_rows if row[4] in _MATURE_ENROLLMENT_KINDS
        ]
        unknown_t0_observation_identity = any(
            row[8] == "UNKNOWN" for row in all_t0_observation_rows
        )
        empty_scope_cohort_status = "NOT_COMPUTED"
        empty_scope_cohort_reason: str | None = None
        empty_scope_unmapped_identity_count: int | None = None
        empty_scope_unknown_evaluation_count: int | None = None
        if not observation_rows and observation_id is None:
            from stock_a.storage.postgres.formal_cohort import (
                ALL_FORMAL_COHORT_RULES,
                _formal_cohort_output_status_in_cursor,
            )

            empty_scope_cohort_status, empty_scope_cohort_reason = (
                _formal_cohort_output_status_in_cursor(
                    cursor,
                    target_session=t0_session,
                )
            )
            cursor.execute(
                """SELECT
                       count(*) FILTER (
                           WHERE entity_type='STOCK'
                             AND universe_status='UNMAPPED_UNKNOWN'
                       )::bigint,
                       count(*) FILTER (WHERE state='UNKNOWN')::bigint
                   FROM stock.formal_cohort_evaluations
                   WHERE target_session=%s
                     AND rule_id=ANY(%s::text[])""",
                (t0_session, list(ALL_FORMAL_COHORT_RULES)),
            )
            (
                empty_scope_unmapped_identity_count,
                empty_scope_unknown_evaluation_count,
            ) = (int(value or 0) for value in cursor.fetchone())
        due_benchmarks: dict[tuple[str, int, str], tuple[Any, ...]] = {}
        if due_session_values:
            cursor.execute(
                """SELECT target_key,horizon,benchmark_kind,benchmark_ref_id,
                          endpoint_session,evaluable_member_count,coverage_ratio_num,
                          coverage_ratio_den,benchmark_return_num,benchmark_return_den,
                          relative_return_num,relative_return_den,mfe_close_num,mfe_close_den,
                          mae_close_num,mae_close_den,mdd_close_num,mdd_close_den,
                          outcome_quality,reason_codes,estimated_member_count,
                          max_quote_age_sessions
                   FROM stock.formal_forward_benchmarks
                   WHERE t0_session=%s AND horizon=ANY(%s::smallint[])
                     AND endpoint_session=ANY(%s::date[])
                     AND (%s::text IS NULL OR target_key=%s)
                   ORDER BY target_key,horizon,benchmark_kind""",
                (
                    t0_session,
                    due_horizons,
                    due_session_values,
                    target_key,
                    target_key,
                ),
            )
            for r in cursor.fetchall():
                due_benchmarks[(str(r[0]), int(r[1]), str(r[2]))] = r
        benchmarks: list[dict[str, Any]] = []
        for key in benchmark_keys:
            horizon = key["horizon"]
            endpoint = due_endpoints.get(horizon)
            row = due_benchmarks.get(
                (key["target_key"], horizon, key["benchmark_kind"])
            )
            if endpoint is None:
                benchmarks.append(
                    {
                        **key,
                        "endpoint_session": None,
                        "evaluable_member_count": 0,
                        "coverage_ratio": str(
                            _to_fraction(
                                key["coverage_ratio_num"],
                                key["coverage_ratio_den"],
                            )
                        )
                        if key["coverage_ratio_num"] is not None
                        and key["coverage_ratio_den"]
                        else None,
                        "benchmark_return": None,
                        "relative_return": None,
                        "mfe_close": None,
                        "mae_close": None,
                        "mdd_close": None,
                        "outcome_quality": "NOT_DUE",
                        "read_status": "NOT_DUE",
                        "reason_codes": ["OFFICIAL_HORIZON_NOT_DUE"],
                        "estimated_member_count": 0,
                        "max_quote_age_sessions": None,
                    }
                )
            elif row is None or row[4] != endpoint or row[18] == "NOT_DUE":
                benchmarks.append(
                    {
                        **key,
                        "endpoint_session": endpoint.isoformat(),
                        "evaluable_member_count": 0,
                        "coverage_ratio": str(
                            _to_fraction(
                                key["coverage_ratio_num"],
                                key["coverage_ratio_den"],
                            )
                        )
                        if key["coverage_ratio_num"] is not None
                        and key["coverage_ratio_den"]
                        else None,
                        "benchmark_return": None,
                        "relative_return": None,
                        "mfe_close": None,
                        "mae_close": None,
                        "mdd_close": None,
                        "outcome_quality": None,
                        "read_status": "NOT_COMPUTED",
                        "reason_codes": ["DUE_BENCHMARK_RESULT_NOT_STORED"],
                        "estimated_member_count": 0,
                        "max_quote_age_sessions": None,
                    }
                )
            else:
                row_reasons = list(row[19] or ())
                benchmarks.append(
                    {
                        **key,
                        "endpoint_session": endpoint.isoformat(),
                        "evaluable_member_count": int(row[5]),
                        "coverage_ratio": str(_to_fraction(row[6], row[7]))
                        if row[6] is not None and row[7]
                        else None,
                        "benchmark_return": str(_to_fraction(row[8], row[9]))
                        if row[8] is not None and row[9]
                        else None,
                        "relative_return": str(_to_fraction(row[10], row[11]))
                        if row[10] is not None and row[11]
                        else None,
                        "mfe_close": str(_to_fraction(row[12], row[13]))
                        if row[12] is not None and row[13]
                        else None,
                        "mae_close": str(_to_fraction(row[14], row[15]))
                        if row[14] is not None and row[15]
                        else None,
                        "mdd_close": str(_to_fraction(row[16], row[17]))
                        if row[16] is not None and row[17]
                        else None,
                        "outcome_quality": row[18],
                        "read_status": (
                            "AVAILABLE"
                            if _output_is_complete(
                                row[18],
                                row_reasons,
                                benchmark_kind=key["benchmark_kind"],
                            )
                            else "INCOMPLETE"
                        ),
                        "reason_codes": row_reasons,
                        "estimated_member_count": int(row[20]),
                        "max_quote_age_sessions": int(row[21])
                        if row[21] is not None
                        else None,
                    }
                )
        stored_benchmark_rows = {
            (key["target_key"], key["horizon"], key["benchmark_kind"])
            for key in benchmark_keys
        }
        t0_benchmark_bases: dict[tuple[str, str], dict[str, Any]] = {}
        for key in benchmark_keys:
            t0_benchmark_bases.setdefault(
                (key["target_key"], key["benchmark_kind"]), key
            )
        for (target_name, kind), base in t0_benchmark_bases.items():
            for horizon in _FORWARD_HORIZONS:
                if (target_name, horizon, kind) in stored_benchmark_rows:
                    continue
                due_endpoint = due_endpoints.get(horizon)
                not_due = due_endpoint is None
                benchmarks.append(
                    {
                        "target_key": target_name,
                        "horizon": horizon,
                        "benchmark_kind": kind,
                        "benchmark_ref_id": base["benchmark_ref_id"],
                        "endpoint_session": due_endpoint.isoformat()
                        if due_endpoint is not None
                        else None,
                        "basket_member_count": base["basket_member_count"],
                        "evaluable_member_count": 0,
                        "coverage_ratio": str(
                            _to_fraction(
                                base["coverage_ratio_num"],
                                base["coverage_ratio_den"],
                            )
                        )
                        if base["coverage_ratio_num"] is not None
                        and base["coverage_ratio_den"]
                        else None,
                        "benchmark_return": None,
                        "relative_return": None,
                        "mfe_close": None,
                        "mae_close": None,
                        "mdd_close": None,
                        "outcome_quality": "NOT_DUE" if not_due else None,
                        "read_status": "NOT_DUE" if not_due else "NOT_COMPUTED",
                        "reason_codes": [
                            "OFFICIAL_HORIZON_NOT_DUE"
                            if not_due
                            else "DUE_BENCHMARK_HORIZON_NOT_STORED"
                        ],
                        "estimated_member_count": 0,
                        "max_quote_age_sessions": None,
                    }
                )
        known_benchmark_keys = {
            (key["target_key"], key["benchmark_kind"]) for key in benchmark_keys
        }
        for observation in observation_rows:
            obs_id = int(observation[0])
            obs_target_key = f"OBS:{obs_id}"
            entity_type = str(observation[2])
            entity_id = str(observation[3])
            rule_id = str(observation[1])
            if entity_type == "STOCK":
                expected_specs = [
                    ("MARKET", _MARKET_REF),
                    (
                        "PRIMARY_INDUSTRY",
                        str(observation[5]) if observation[5] else "UNRESOLVED",
                    ),
                    ("SUPPORT_CONCEPT", "UNRESOLVED"),
                ]
            elif entity_type in {"INDUSTRY", "CONCEPT"}:
                if rule_id.startswith("ROTATION_"):
                    rotation_identity = str(observation[6] or observation[7] or "")
                    self_ref = (
                        f"ROTATION_EPISODE:{rotation_identity}"
                        if rotation_identity
                        else "ROTATION_UNRESOLVED"
                    )
                else:
                    self_ref = f"{entity_type}:{entity_id.split(':', 1)[-1]}"
                expected_specs = [("SELF_BASKET", self_ref)]
            else:
                expected_specs = []
            for kind, ref_id in expected_specs:
                if (obs_target_key, kind) in known_benchmark_keys:
                    continue
                for horizon in _FORWARD_HORIZONS:
                    benchmarks.append(
                        {
                            "target_key": obs_target_key,
                            "horizon": horizon,
                            "benchmark_kind": kind,
                            "benchmark_ref_id": ref_id,
                            "endpoint_session": due_endpoints[horizon].isoformat()
                            if horizon in due_endpoints
                            else None,
                            "basket_member_count": 0,
                            "evaluable_member_count": 0,
                            "coverage_ratio": None,
                            "benchmark_return": None,
                            "relative_return": None,
                            "mfe_close": None,
                            "mae_close": None,
                            "mdd_close": None,
                            "outcome_quality": None,
                            "read_status": "NOT_COMPUTED",
                            "reason_codes": ["T0_BENCHMARK_BASELINE_NOT_COMPUTED"],
                            "estimated_member_count": 0,
                            "max_quote_age_sessions": None,
                        }
                    )
        cursor.execute(
            """SELECT b.benchmark_kind,b.benchmark_ref_id,b.member_entity_id,b.source_symbol,
                      b.t0_p0_numerator,b.t0_p0_denominator,b.t0_p0_quality,b.coordinate_id,
                      b.coordinate_quality,b.weight_numerator,b.weight_denominator,b.reason_codes
               FROM stock.formal_forward_benchmark_members b
               WHERE b.t0_session=%s AND (%s::text IS NULL OR
                     EXISTS (SELECT 1 FROM stock.formal_forward_benchmarks f
                             WHERE f.t0_session=b.t0_session
                               AND f.benchmark_kind=b.benchmark_kind
                               AND f.benchmark_ref_id=b.benchmark_ref_id
                               AND f.target_key=%s))
               ORDER BY b.benchmark_kind,b.benchmark_ref_id,b.member_entity_id""",
            (t0_session, target_key, target_key),
        )
        member_rows = cursor.fetchall()
        members = [
            {
                "benchmark_kind": r[0],
                "benchmark_ref_id": r[1],
                "member_entity_id": r[2],
                "source_symbol": r[3],
                "t0_p0": str(_to_fraction(r[4], r[5]))
                if r[4] is not None and r[5]
                else None,
                "t0_p0_quality": r[6],
                "coordinate_id": r[7],
                "coordinate_quality": r[8],
                "weight": str(_to_fraction(r[9], r[10]))
                if r[9] is not None and r[10]
                else None,
                "reason_codes": list(r[11] or ()),
            }
            for r in member_rows
        ]
        observation_ids = [int(row[0]) for row in observation_rows]
        cursor.execute(
            """SELECT o.id,o.rule_id,o.entity_type,o.entity_id,o.enrollment_kind,
                      t.horizon,t.endpoint_session,t.target_return_numerator,
                      t.target_return_denominator,t.outcome_quality,t.quote_age_sessions,
                      t.terminal_value_numerator,t.terminal_value_denominator,
                      t.terminal_value_quality,t.reason_codes
               FROM stock.formal_research_observations o
               JOIN stock.formal_forward_target_outcomes t ON t.observation_id=o.id
               WHERE o.t0_session=%s AND o.entity_type='STOCK'
                 AND o.enrollment_kind=ANY(%s::text[])
                 AND t.horizon=ANY(%s::smallint[])
                 AND t.endpoint_session=ANY(%s::date[])
                 AND (%s::bigint IS NULL OR o.id=%s)
               ORDER BY o.id,t.horizon""",
            (
                t0_session,
                sorted(_MATURE_ENROLLMENT_KINDS),
                due_horizons,
                due_session_values,
                observation_id,
                observation_id,
            ),
        )
        target_rows = cursor.fetchall()
        targets: list[dict[str, Any]] = []
        cursor.execute(
            """SELECT observation_id,control_rank,control_entity_id,control_symbol,
                      match_status,match_k,distance_num,distance_den,weight_num,weight_den,
                      t0_p0_numerator,t0_p0_denominator,t0_p0_quality,
                      coordinate_id,coordinate_quality,price_source_capture_id
               FROM stock.formal_m5_matched_controls
               WHERE t0_session=%s AND (%s::bigint IS NULL OR observation_id=%s)
               ORDER BY observation_id,control_rank""",
            (t0_session, observation_id, observation_id),
        )
        control_rows = cursor.fetchall()
        controls = [
            {
                "observation_id": int(r[0]),
                "control_rank": int(r[1]),
                "control_entity_id": r[2],
                "control_symbol": r[3],
                "match_status": r[4],
                "match_k": int(r[5]),
                "distance": str(_to_fraction(r[6], r[7]))
                if r[6] is not None and r[7]
                else None,
                "weight": str(_to_fraction(r[8], r[9]))
                if r[8] is not None and r[9]
                else None,
                "t0_p0": str(_to_fraction(r[10], r[11]))
                if r[10] is not None and r[11]
                else None,
                "t0_p0_quality": r[12],
                "coordinate_id": r[13],
                "coordinate_quality": r[14],
                "price_source_capture_id": r[15],
            }
            for r in control_rows
        ]
        cursor.execute(
            """SELECT o.observation_id,o.horizon,o.variant,o.match_status,o.match_k,
                      o.control_return_num,o.control_return_den,o.excess_return_num,
                      o.excess_return_den,o.outcome_quality,o.reason_codes,
                      o.estimated_control_count,o.max_quote_age_sessions
               FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session=%s AND o.horizon=ANY(%s::smallint[])
                 AND (%s::bigint IS NULL OR o.observation_id=%s)
               ORDER BY o.observation_id,o.horizon,o.variant""",
            (t0_session, due_horizons, observation_id, observation_id),
        )
        outcome_rows = cursor.fetchall()
        cursor.execute(
            """SELECT DISTINCT ON (p.business_table)
                      p.business_table,p.status,p.expected_rows,p.verified_rows,p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=%s
                 AND p.stage_code='FORMAL_BENCHMARK_M5'
                 AND p.business_table=ANY(%s::text[])
                 AND NOT (p.status IN ('NOT_STARTED','NO_CHANGE') AND p.completed_at IS NULL
                          AND p.expected_rows IS NULL)
               ORDER BY p.business_table,COALESCE(p.updated_at,j.updated_at) DESC,
                        p.job_id DESC""",
            (t0_session, list(_M5_COMPLETION_TABLES)),
        )
        progress_by_table = {str(row[0]): row[1:] for row in cursor.fetchall()}
        progress_expected_rows = {
            table: row[1] for table, row in progress_by_table.items()
        }
        progress_status = "AVAILABLE"
        progress_reason = None
        if record is not None and due_endpoints:
            pass
        elif not progress_by_table:
            progress_status = "NOT_COMPUTED"
            progress_reason = "FORMAL_BENCHMARK_M5_PROGRESS_NOT_COMPUTED"
        elif set(progress_by_table) != set(_M5_COMPLETION_TABLES):
            progress_status = "INCOMPLETE"
            progress_reason = "FORMAL_BENCHMARK_M5_PROGRESS_MISSING"
        else:
            actual_queries = {
                "stock.formal_forward_benchmark_members": (
                    "SELECT count(*) FROM stock.formal_forward_benchmark_members WHERE t0_session=%s"
                ),
                "stock.formal_forward_target_outcomes": (
                    "SELECT count(*) FROM stock.formal_forward_target_outcomes WHERE t0_session=%s"
                ),
                "stock.formal_forward_benchmarks": (
                    "SELECT count(*) FROM stock.formal_forward_benchmarks WHERE t0_session=%s"
                ),
                "stock.formal_m5_matched_controls": (
                    "SELECT count(*) FROM stock.formal_m5_matched_controls WHERE t0_session=%s"
                ),
                "stock.formal_m5_control_outcomes": (
                    """SELECT count(*) FROM stock.formal_m5_control_outcomes o
                       JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
                       WHERE ob.t0_session=%s"""
                ),
            }
            for table in _M5_COMPLETION_TABLES:
                status, expected_rows, verified_rows, completed_at = progress_by_table[
                    table
                ]
                if (
                    status not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                    or expected_rows is None
                    or verified_rows is None
                    or completed_at is None
                    or int(expected_rows) != int(verified_rows)
                ):
                    progress_status = "INCOMPLETE"
                    progress_reason = "FORMAL_BENCHMARK_M5_PROGRESS_NOT_COMPLETE"
                    break
                cursor.execute(actual_queries[table], (t0_session,))
                if int(cursor.fetchone()[0] or 0) != int(expected_rows):
                    progress_status = "INCOMPLETE"
                    progress_reason = "FORMAL_BENCHMARK_M5_PROGRESS_COUNT_MISMATCH"
                    break
    empty_scope_identity_scope: Mapping[str, Any] = {
        "status": "NOT_COMPUTED",
        "reason_code": "FORMAL_COHORT_IDENTITY_SCOPE_NOT_COMPUTED",
    }
    if not observation_rows and observation_id is None:
        from stock_a.storage.postgres.data_jobs import (
            read_formal_cohort_evaluation_keys,
        )
        from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

        empty_scope_identity_scope = read_formal_cohort_evaluation_keys(
            config,
            target_session=t0_session,
            research_cutoff=research_cutoff,
            rule_ids=tuple(sorted(ALL_FORMAL_COHORT_RULES)),
        )
    target_rows_by_key = {
        (int(row[0]), int(row[5])): row
        for row in target_rows
        if due_endpoints.get(int(row[5])) == row[6]
    }
    targets: list[dict[str, Any]] = []
    for observation in observation_rows:
        obs_id, rule_id, entity_type, entity_id, enrollment_kind = observation[:5]
        if entity_type != "STOCK":
            continue
        for horizon in _FORWARD_HORIZONS:
            endpoint = due_endpoints.get(horizon)
            row = target_rows_by_key.get((int(obs_id), horizon))
            if endpoint is None:
                targets.append(
                    {
                        "observation_id": int(obs_id),
                        "rule_id": rule_id,
                        "entity_type": entity_type,
                        "entity_id": entity_id,
                        "enrollment_kind": enrollment_kind,
                        "horizon": horizon,
                        "endpoint_session": None,
                        "target_return": None,
                        "outcome_quality": "NOT_DUE",
                        "read_status": "NOT_DUE",
                        "quote_age_sessions": None,
                        "terminal_value": None,
                        "terminal_value_quality": "NOT_APPLICABLE",
                        "reason_codes": ["OFFICIAL_HORIZON_NOT_DUE"],
                    }
                )
            elif row is None or row[9] == "NOT_DUE":
                targets.append(
                    {
                        "observation_id": int(obs_id),
                        "rule_id": rule_id,
                        "entity_type": entity_type,
                        "entity_id": entity_id,
                        "enrollment_kind": enrollment_kind,
                        "horizon": horizon,
                        "endpoint_session": endpoint.isoformat(),
                        "target_return": None,
                        "outcome_quality": None,
                        "read_status": "NOT_COMPUTED",
                        "quote_age_sessions": None,
                        "terminal_value": None,
                        "terminal_value_quality": None,
                        "reason_codes": ["DUE_TARGET_OUTCOME_NOT_STORED"],
                    }
                )
            else:
                row_reasons = list(row[14] or ())
                targets.append(
                    {
                        "observation_id": int(row[0]),
                        "rule_id": row[1],
                        "entity_type": row[2],
                        "entity_id": row[3],
                        "enrollment_kind": row[4],
                        "horizon": int(row[5]),
                        "endpoint_session": row[6].isoformat() if row[6] else None,
                        "target_return": str(_to_fraction(row[7], row[8]))
                        if row[7] is not None and row[8]
                        else None,
                        "outcome_quality": row[9],
                        "read_status": (
                            "AVAILABLE"
                            if _output_is_complete(row[9], row_reasons)
                            else "INCOMPLETE"
                        ),
                        "quote_age_sessions": int(row[10])
                        if row[10] is not None
                        else None,
                        "terminal_value": str(_to_fraction(row[11], row[12]))
                        if row[11] is not None and row[12]
                        else None,
                        "terminal_value_quality": row[13],
                        "reason_codes": row_reasons,
                    }
                )

    control_match_by_observation: dict[int, tuple[str, int]] = {}
    for row in control_rows:
        control_match_by_observation.setdefault(int(row[0]), (str(row[4]), int(row[5])))
    due_outcomes_by_key = {
        (int(row[0]), int(row[1]), str(row[2])): row for row in outcome_rows
    }
    outcomes: list[dict[str, Any]] = []
    for observation in observation_rows:
        if observation[2] != "STOCK":
            continue
        obs_id = int(observation[0])
        match_status, match_k = control_match_by_observation.get(obs_id, ("UNKNOWN", 0))
        has_frozen_match = obs_id in control_match_by_observation
        for horizon in _FORWARD_HORIZONS:
            for variant in ("ITT", "CLEAN_SENSITIVITY"):
                endpoint = due_endpoints.get(horizon)
                row = due_outcomes_by_key.get((obs_id, horizon, variant))
                if endpoint is None and has_frozen_match:
                    outcomes.append(
                        {
                            "observation_id": obs_id,
                            "horizon": horizon,
                            "variant": variant,
                            "match_status": match_status,
                            "match_k": match_k,
                            "control_return": None,
                            "excess_return": None,
                            "outcome_quality": "NOT_DUE",
                            "read_status": "NOT_DUE",
                            "reason_codes": ["OFFICIAL_HORIZON_NOT_DUE"],
                            "estimated_control_count": 0,
                            "max_quote_age_sessions": None,
                        }
                    )
                elif row is None or row[9] == "NOT_DUE":
                    outcomes.append(
                        {
                            "observation_id": obs_id,
                            "horizon": horizon,
                            "variant": variant,
                            "match_status": match_status,
                            "match_k": match_k,
                            "control_return": None,
                            "excess_return": None,
                            "outcome_quality": None,
                            "read_status": "NOT_COMPUTED",
                            "reason_codes": [
                                "T0_FROZEN_MATCH_SET_NOT_STORED"
                                if not has_frozen_match
                                else "DUE_M5_OUTCOME_NOT_STORED"
                            ],
                            "estimated_control_count": 0,
                            "max_quote_age_sessions": None,
                        }
                    )
                else:
                    row_reasons = list(row[10] or ())
                    outcomes.append(
                        {
                            "observation_id": int(row[0]),
                            "horizon": int(row[1]),
                            "variant": row[2],
                            "match_status": row[3],
                            "match_k": int(row[4]),
                            "control_return": str(_to_fraction(row[5], row[6]))
                            if row[5] is not None and row[6]
                            else None,
                            "excess_return": str(_to_fraction(row[7], row[8]))
                            if row[7] is not None and row[8]
                            else None,
                            "outcome_quality": row[9],
                            "read_status": (
                                "AVAILABLE"
                                if _output_is_complete(row[9], row_reasons)
                                else "INCOMPLETE"
                            ),
                            "reason_codes": row_reasons,
                            "estimated_control_count": int(row[11]),
                            "max_quote_age_sessions": int(row[12])
                            if row[12] is not None
                            else None,
                        }
                    )
    row_statuses = {
        str(row.get("read_status"))
        for row in benchmarks + targets + outcomes
        if row.get("read_status")
    }
    if "INCOMPLETE" in row_statuses:
        overall_status = "INCOMPLETE"
    elif "NOT_COMPUTED" in row_statuses:
        overall_status = "INCOMPLETE" if "AVAILABLE" in row_statuses else "NOT_COMPUTED"
    elif "AVAILABLE" in row_statuses:
        overall_status = "AVAILABLE"
    elif "NOT_DUE" in row_statuses:
        overall_status = "NOT_DUE"
    elif members or controls:
        overall_status = "T0_FROZEN"
    else:
        overall_status = "NO_STORED_FACT"
    if progress_status != "AVAILABLE":
        if progress_status == "NOT_COMPUTED":
            overall_status = "NOT_COMPUTED"
        elif overall_status not in {"NOT_DUE", "NOT_COMPUTED"}:
            overall_status = "INCOMPLETE"
        unavailable_status = (
            "NOT_COMPUTED" if progress_status == "NOT_COMPUTED" else "INCOMPLETE"
        )
        for rows in (benchmarks, targets, outcomes):
            for item in rows:
                if item.get("read_status") == "AVAILABLE":
                    item["read_status"] = unavailable_status
                    item["reason_codes"] = list(
                        dict.fromkeys(
                            [
                                *item.get("reason_codes", ()),
                                progress_reason
                                or "FORMAL_BENCHMARK_M5_PROGRESS_INCOMPLETE",
                            ]
                        )
                    )
    result_reason_code = progress_reason
    if not observation_rows and observation_id is None:
        output_facts_present = bool(
            benchmark_key_rows
            or member_rows
            or target_rows
            or control_rows
            or outcome_rows
        )
        empty_scope_available = _formal_m5_empty_scope_is_available(
            observation_id=observation_id,
            mature_observation_count=len(observation_rows),
            unknown_t0_observation_identity=unknown_t0_observation_identity,
            cohort_output_status=empty_scope_cohort_status,
            cohort_identity_scope_status=str(empty_scope_identity_scope.get("status")),
            unmapped_identity_count=(
                empty_scope_unmapped_identity_count
                if empty_scope_unmapped_identity_count is not None
                else -1
            ),
            unknown_cohort_evaluation_count=(
                empty_scope_unknown_evaluation_count
                if empty_scope_unknown_evaluation_count is not None
                else -1
            ),
            progress_status=progress_status,
            progress_expected_rows=progress_expected_rows,
            has_output_facts=output_facts_present,
        )
        if empty_scope_available:
            overall_status = "AVAILABLE"
            result_reason_code = None
        elif progress_status == "NOT_COMPUTED":
            overall_status = "NOT_COMPUTED"
            result_reason_code = progress_reason
        elif progress_status == "INCOMPLETE":
            overall_status = "INCOMPLETE"
            result_reason_code = progress_reason
        elif unknown_t0_observation_identity:
            overall_status = "INCOMPLETE"
            result_reason_code = "FORMAL_M5_EMPTY_SCOPE_IDENTITY_UNKNOWN"
        elif empty_scope_unmapped_identity_count is None:
            overall_status = "NOT_COMPUTED"
            result_reason_code = "FORMAL_M5_EMPTY_SCOPE_IDENTITY_COUNT_NOT_COMPUTED"
        elif empty_scope_unknown_evaluation_count is None:
            overall_status = "NOT_COMPUTED"
            result_reason_code = "FORMAL_M5_EMPTY_SCOPE_EVALUATION_COUNT_NOT_COMPUTED"
        elif empty_scope_cohort_status == "NOT_COMPUTED":
            overall_status = "NOT_COMPUTED"
            result_reason_code = (
                empty_scope_cohort_reason or "FORMAL_COHORT_NOT_COMPUTED"
            )
        elif empty_scope_cohort_status != "AVAILABLE":
            overall_status = "INCOMPLETE"
            result_reason_code = (
                empty_scope_cohort_reason or "FORMAL_COHORT_OUTPUT_INCOMPLETE"
            )
        elif empty_scope_identity_scope.get("status") == "NOT_COMPUTED":
            overall_status = "NOT_COMPUTED"
            result_reason_code = str(
                empty_scope_identity_scope.get("reason_code")
                or "FORMAL_COHORT_IDENTITY_SCOPE_NOT_COMPUTED"
            )
        elif empty_scope_identity_scope.get("status") != "AVAILABLE":
            overall_status = "INCOMPLETE"
            result_reason_code = str(
                empty_scope_identity_scope.get("reason_code")
                or "FORMAL_COHORT_IDENTITY_SCOPE_INCOMPLETE"
            )
        elif output_facts_present or any(
            type(progress_expected_rows.get(table)) is int
            and progress_expected_rows[table] != 0
            for table in _M5_COMPLETION_TABLES
        ):
            overall_status = "INCOMPLETE"
            result_reason_code = (
                "FORMAL_BENCHMARK_M5_STALE_FACTS_WITH_EMPTY_OBSERVATION_SCOPE"
            )
        else:
            overall_status = "INCOMPLETE"
            result_reason_code = "FORMAL_M5_EMPTY_SCOPE_NOT_PROVEN"
    return {
        "status": overall_status,
        "reason_code": result_reason_code,
        "t0_session": t0_session.isoformat(),
        "result_count": sum(
            len(rows) for rows in (benchmarks, members, targets, controls, outcomes)
        ),
        "benchmarks": benchmarks,
        "benchmark_members": members,
        "target_outcomes": targets,
        "m5_controls": controls,
        "m5_outcomes": outcomes,
    }
