"""日线涨跌停限价事实PG持久化与市场压力/个股读取。"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from typing import Any
from uuid import UUID

from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.research.price_limits import (
    PRICE_LIMIT_CONTRACT_VERSION,
    evaluate_daily_price_limit,
)
from stock_a.storage.postgres.source_raw import _transaction, has_applied_migration


def fraction_payload(value: Fraction | None) -> dict[str, Any] | None:
    """把精确Fraction序列化为市场压力字段。"""
    if value is None:
        return None
    with localcontext() as context:
        context.prec = 40
        decimal_value = Decimal(value.numerator) / Decimal(value.denominator)
        display = f"{decimal_value:.12f}"
    return {
        "numerator": value.numerator,
        "denominator": value.denominator,
        "fraction": str(value),
        "display_decimal_12dp": display,
        "unit": "fraction",
    }


def _compute_listing_session_ordinal(
    calendar_sessions: tuple[date, ...] | list[date],
    *,
    ipo_date: date | None,
    target_session: date,
) -> int | None:
    """按官方交易日历精确计算上市后交易会话序号（ipo_date早于日历起点或晚于目标日时返回None）。"""
    if ipo_date is None or not calendar_sessions:
        return None
    if target_session < ipo_date or ipo_date < calendar_sessions[0]:
        return None
    start_idx = bisect_left(calendar_sessions, ipo_date)
    end_idx = bisect_right(calendar_sessions, target_session)
    if end_idx <= start_idx:
        return None
    return end_idx - start_idx


_COMPLETE_PROGRESS_STATUSES = ("COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE")


def verify_authoritative_raw3_universe_in_cursor(
    cursor: Any,
    *,
    target_sessions: Sequence[date],
    research_cutoff: date,
) -> dict[date, dict[str, Any]]:
    """F03：同游标批量独立核验逐日权威名录闭合与 RAW3 请求覆盖，绝不以 max(capture_id) 或非空自证。

    权威名录闭合口径与 data_jobs.py::_check_baostock_universe_complete 完全一致：
    1. 当日 source_baostock_session_directory 须恰有唯一合法 BAOSTOCK 捕获（range 覆日且 <= cutoff）；
    2. 须在 data_job_progress 中具备该捕获的逐日或整窗完成证据（COMPLETED/ALREADY_COMPLETE/NO_CHANGE，
       completed_at 非空，expected_rows > 0 且 verified_rows == expected_rows == 实际行数）；
    3. 联合 source_baostock_stock_basic 排除 CONFLICT_QUARANTINED 与已确认上市前/退市后证券，
       并与 source_raw_daily + source_captures + source_capture_requests(adjustment_flag='3') 核对覆盖。
    """
    ordered_dates = sorted({d for d in target_sessions if type(d) is date})
    result: dict[date, dict[str, Any]] = {
        d: {
            "directory_verified": False,
            "directory_capture_id": None,
            "expected_dir_symbols": set(),
            "verified_raw_symbols": set(),
            "stored_raw_symbols": set(),
            "raw_universe_complete": False,
        }
        for d in ordered_dates
    }
    if not ordered_dates:
        return result

    # 1) 查各日合法 BAOSTOCK 名录捕获与实际行数（单日须唯一捕获）
    cursor.execute(
        """SELECT d.session_date, d.source_capture_id, count(*)::bigint
           FROM stock.source_baostock_session_directory d
           JOIN stock.source_captures c ON c.capture_id = d.source_capture_id
           WHERE d.session_date = ANY(%s::date[])
             AND c.provider = 'BAOSTOCK'
             AND c.range_start_session <= d.session_date
             AND c.range_end_session >= d.session_date
             AND c.range_end_session <= %s
           GROUP BY d.session_date, d.source_capture_id""",
        (ordered_dates, research_cutoff),
    )
    by_day_caps: dict[date, list[tuple[int, int]]] = {}
    involved_caps: set[int] = set()
    for sess_d, cap_id_val, cnt_val in cursor.fetchall():
        if sess_d is None or cap_id_val is None or int(cnt_val or 0) <= 0:
            continue
        cap_int = int(cap_id_val)
        by_day_caps.setdefault(sess_d, []).append((cap_int, int(cnt_val)))
        involved_caps.add(cap_int)

    verified_dir_caps_by_day: dict[date, int] = {}
    if involved_caps:
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session, p.source_capture_id)
                      p.target_session, p.status, p.completed_at,
                      p.expected_rows, p.verified_rows, p.source_capture_id
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id = p.job_id
               WHERE p.stage_code = 'SOURCE_BAOSTOCK_UNIVERSE'
                 AND p.business_table = 'stock.source_baostock_session_directory'
                 AND p.source_capture_id = ANY(%s::bigint[])
                 AND p.target_session <= %s
                 AND NOT (
                     p.status = 'NO_CHANGE'
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
               ORDER BY p.target_session, p.source_capture_id,
                        COALESCE(p.updated_at, j.updated_at) DESC,
                        p.job_id DESC""",
            (sorted(involved_caps), research_cutoff),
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
        ) in cursor.fetchall():
            if (
                prog_status in _COMPLETE_PROGRESS_STATUSES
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
        for sess_d in ordered_dates:
            entries = by_day_caps.get(sess_d, ())
            if len(entries) != 1:
                continue
            cap_int, day_actual_cnt = entries[0]
            day_ok = False
            day_expected = valid_per_day_prog.get((sess_d, cap_int))
            if day_expected is not None and day_expected == day_actual_cnt:
                day_ok = True
            else:
                win_info = valid_window_prog_by_cap.get(cap_int)
                if win_info is not None and win_info[0] >= sess_d:
                    if cap_int not in cap_window_verified_cache:
                        prog_session, expected_total = win_info
                        cursor.execute(
                            """SELECT count(*)::bigint
                               FROM stock.source_baostock_session_directory d
                               JOIN stock.source_captures c
                                 ON c.capture_id = d.source_capture_id
                               WHERE d.source_capture_id = %s
                                 AND d.session_date <= %s
                                 AND c.provider = 'BAOSTOCK'
                                 AND c.range_end_session <= %s""",
                            (cap_int, prog_session, research_cutoff),
                        )
                        actual_total = int(cursor.fetchone()[0])
                        cap_window_verified_cache[cap_int] = (
                            actual_total == expected_total
                        )
                    day_ok = cap_window_verified_cache[cap_int]
            if day_ok:
                verified_dir_caps_by_day[sess_d] = cap_int
                result[sess_d]["directory_verified"] = True
                result[sess_d]["directory_capture_id"] = cap_int

    # 2) 对已核验名录的日期批量读取日期有效权威成员
    if verified_dir_caps_by_day:
        ver_dates = sorted(verified_dir_caps_by_day)
        ver_caps = [verified_dir_caps_by_day[d] for d in ver_dates]
        cursor.execute(
            """WITH verified_days AS (
                   SELECT session_date, cap_id
                   FROM unnest(%s::date[], %s::bigint[]) AS v(session_date, cap_id)
               ),
               basic_life AS (
                   SELECT DISTINCT ON (b.source_symbol)
                          b.source_symbol, b.ipo_date, b.out_date
                   FROM stock.source_baostock_stock_basic b
                   JOIN stock.source_captures bc ON bc.capture_id = b.source_capture_id
                   WHERE bc.range_end_session <= %s
                     AND b.field_quality <> 'CONFLICT_QUARANTINED'
                   ORDER BY b.source_symbol, b.source_capture_id DESC
               )
               SELECT d.session_date, d.source_symbol
               FROM stock.source_baostock_session_directory d
               JOIN verified_days vd
                 ON vd.session_date = d.session_date
                AND vd.cap_id = d.source_capture_id
               LEFT JOIN basic_life bl ON bl.source_symbol = d.source_symbol
               WHERE d.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD', 'BEIJING_BOARD')
                 AND (bl.ipo_date IS NULL OR d.session_date >= bl.ipo_date)
                 AND (bl.out_date IS NULL OR d.session_date < bl.out_date)""",
            (ver_dates, ver_caps, research_cutoff),
        )
        for sess_d, sym in cursor.fetchall():
            if sess_d in result and sym:
                result[sess_d]["expected_dir_symbols"].add(str(sym))

    # 3) 批量核验各日 RAW3 事实与 source_captures / source_capture_requests(adjustment_flag='3') 覆盖
    cursor.execute(
        """SELECT d.session_date,
                  d.source_symbol,
                  (
                      c.capture_id IS NOT NULL
                      AND req.capture_id IS NOT NULL
                  ) AS raw_req_verified
           FROM stock.source_raw_daily d
           LEFT JOIN stock.source_captures c
             ON c.capture_id = d.raw_source_capture_id
            AND c.provider = 'BAOSTOCK'
            AND c.range_end_session <= %s
           LEFT JOIN stock.source_capture_requests req
             ON req.capture_id = d.raw_source_capture_id
            AND req.source_code = d.source_code
            AND req.adjustment_flag = '3'
            AND req.request_status IN ('COMPLETED', 'NO_DATA')
            AND (
                req.request_status = 'NO_DATA'
                OR req.completed_through_session >= req.range_end_session
            )
           WHERE d.session_date = ANY(%s::date[])
             AND d.raw_source_capture_id IS NOT NULL""",
        (research_cutoff, ordered_dates),
    )
    for sess_d, sym, raw_ok in cursor.fetchall():
        if sess_d in result and sym:
            sym_s = str(sym)
            result[sess_d]["stored_raw_symbols"].add(sym_s)
            if raw_ok:
                result[sess_d]["verified_raw_symbols"].add(sym_s)

    for sess_d, entry in result.items():
        exp_syms = entry["expected_dir_symbols"]
        ver_raw = entry["verified_raw_symbols"]
        entry["raw_universe_complete"] = (
            bool(entry["directory_verified"])
            and bool(exp_syms)
            and exp_syms.issubset(ver_raw)
        )
    return result


def persist_source_price_limits_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int | None = None,
    stock_basic_capture_id: int | None = None,
    current_job_id: UUID | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
) -> dict[str, Any]:
    """在单事务内计算并幂等写入目标交易日的日线涨跌停限价事实。"""
    if target_session > research_cutoff:
        raise ValueError("限价目标会话不得晚于研究截止日")
    effective_guard_days = (
        max_unconfirmed_invalidation_days
        if max_unconfirmed_invalidation_days is not None or current_job_id is not None
        else 15
    )
    calendar_data, _, calendar_revision, calendar_sessions = _load_calendar(
        research_cutoff
    )
    if target_session not in calendar_sessions:
        raise ValueError("限价目标会话不在官方日历中")
    calendar_id = str(calendar_data["calendar_id"])

    with _transaction(config, write=True, statement_timeout_ms=30000) as (_, cursor, _):
        cursor.execute(
            """WITH target_symbols AS (
                   SELECT d.source_symbol
                   FROM stock.source_raw_daily d
                   JOIN stock.source_captures c
                     ON c.capture_id = d.raw_source_capture_id
                   JOIN stock.source_capture_requests raw_request
                     ON raw_request.capture_id = d.raw_source_capture_id
                    AND raw_request.source_code = d.source_code
                    AND raw_request.adjustment_flag = '3'
                   WHERE d.session_date = %s
                     AND d.raw_source_capture_id IS NOT NULL
                     AND c.provider = 'BAOSTOCK'
                     AND c.range_end_session <= %s
                     AND raw_request.request_status IN ('COMPLETED','NO_DATA')
                     AND (raw_request.request_status = 'NO_DATA'
                          OR raw_request.completed_through_session >= raw_request.range_end_session)
               ),
               hist AS (
                   SELECT d.source_symbol, d.session_date, d.market, d.board,
                          d.raw_source_capture_id AS row_source_capture_id,
                          d.bar_status, d.raw_tradestatus_value, d.raw_is_st_value,
                          d.raw_preclose, d.raw_open, d.raw_high, d.raw_low, d.raw_close,
                          d.raw_preclose_quality, d.raw_open_quality, d.raw_high_quality,
                          d.raw_low_quality, d.raw_close_quality,
                          d.raw_tradestatus_quality, d.raw_is_st_quality,
                          LAG(d.raw_close) OVER (
                              PARTITION BY d.source_symbol ORDER BY d.session_date
                          ) AS prev_raw_close,
                          COUNT(*) FILTER (
                              WHERE d.bar_status = 'TARGET_PRESENT'
                          ) OVER (
                              PARTITION BY d.source_symbol
                              ORDER BY d.session_date
                              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                          ) AS hist_present_cnt
                   FROM stock.source_raw_daily d
                   JOIN stock.source_captures c
                     ON c.capture_id = d.raw_source_capture_id
                   JOIN stock.source_capture_requests raw_request
                     ON raw_request.capture_id = d.raw_source_capture_id
                    AND raw_request.source_code = d.source_code
                    AND raw_request.adjustment_flag = '3'
                   JOIN target_symbols ts ON ts.source_symbol = d.source_symbol
                   WHERE d.session_date <= %s
                     AND d.raw_source_capture_id IS NOT NULL
                     AND c.provider = 'BAOSTOCK'
                     AND c.range_end_session <= %s
                     AND raw_request.request_status IN ('COMPLETED','NO_DATA')
                     AND (raw_request.request_status = 'NO_DATA'
                          OR raw_request.completed_through_session >= raw_request.range_end_session)
               )
               SELECT source_symbol, market, board, row_source_capture_id, bar_status,
                      raw_tradestatus_value, raw_is_st_value,
                      raw_preclose, prev_raw_close, hist_present_cnt,
                      raw_open, raw_high, raw_low, raw_close,
                      raw_preclose_quality, raw_open_quality, raw_high_quality,
                      raw_low_quality, raw_close_quality,
                      raw_tradestatus_quality, raw_is_st_quality
               FROM hist
               WHERE session_date = %s
               ORDER BY source_symbol""",
            (
                target_session,
                research_cutoff,
                target_session,
                research_cutoff,
                target_session,
            ),
        )
        raw_rows = cursor.fetchall()
        if not raw_rows:
            raise ValueError("目标会话没有可用的BaoStock RAW来源行")

        ipo_date_by_symbol: dict[str, date] = {}
        if stock_basic_capture_id is not None:
            cursor.execute(
                """SELECT source_symbol, ipo_date
                   FROM stock.source_baostock_stock_basic
                   WHERE source_capture_id = %s
                     AND field_quality <> 'CONFLICT_QUARANTINED'
                     AND ipo_date IS NOT NULL""",
                (stock_basic_capture_id,),
            )
        else:
            cursor.execute(
                """SELECT source_symbol, ipo_date
                   FROM stock.source_baostock_stock_basic
                   WHERE field_quality <> 'CONFLICT_QUARANTINED'
                     AND ipo_date IS NOT NULL"""
            )
        ipo_date_by_symbol = {str(sym): ipo for sym, ipo in cursor.fetchall()}

        cursor.execute(
            """
            SELECT source_symbol, close_limit_up, limit_status, close_limit_down,
                   touched_limit_up, one_word_limit_up, upper_limit, quality
            FROM stock.source_price_limit_day_facts WHERE target_session = %s
            """,
            (target_session,),
        )
        prior_specialty_inputs = {row[0]: tuple(row[1:]) for row in cursor.fetchall()}
        specialty_changed = False
        specialty_changed_symbols: list[str] = []
        relimit_symbols = []
        records = []
        status_counts: dict[str, int] = {
            "ASSESSABLE": 0,
            "NA_SUSPENDED": 0,
            "NA_NO_PRICE_LIMIT": 0,
            "UNKNOWN": 0,
        }
        for (
            symbol,
            market,
            board,
            row_source_capture_id,
            bar_status,
            tradestatus,
            is_st,
            raw_preclose,
            prev_raw_close,
            hist_cnt,
            raw_open,
            raw_high,
            raw_low,
            raw_close,
            raw_preclose_quality,
            raw_open_quality,
            raw_high_quality,
            raw_low_quality,
            raw_close_quality,
            raw_tradestatus_quality,
            raw_is_st_quality,
        ) in raw_rows:
            symbol_ipo_date = ipo_date_by_symbol.get(symbol)
            listing_ordinal = _compute_listing_session_ordinal(
                calendar_sessions,
                ipo_date=symbol_ipo_date,
                target_session=target_session,
            )
            fact = evaluate_daily_price_limit(
                source_symbol=symbol,
                market=market,
                board=board,
                target_session=target_session,
                price_coordinate="RAW_UNADJUSTED",
                bar_status=bar_status,
                raw_tradestatus_value=tradestatus,
                raw_is_st_value=is_st,
                raw_preclose=raw_preclose,
                prev_raw_close=prev_raw_close,
                history_present_count=int(hist_cnt or 0),
                raw_open=raw_open,
                raw_high=raw_high,
                raw_low=raw_low,
                raw_close=raw_close,
                ipo_date=symbol_ipo_date,
                listing_session_ordinal=listing_ordinal,
                raw_preclose_quality=raw_preclose_quality,
                raw_open_quality=raw_open_quality,
                raw_high_quality=raw_high_quality,
                raw_low_quality=raw_low_quality,
                raw_close_quality=raw_close_quality,
                raw_tradestatus_quality=raw_tradestatus_quality,
                raw_is_st_quality=raw_is_st_quality,
            )
            status_counts[fact["limit_status"]] = (
                status_counts.get(fact["limit_status"], 0) + 1
            )
            prior = prior_specialty_inputs.get(fact["source_symbol"])
            current = (
                fact["close_limit_up"],
                fact["limit_status"],
                fact["close_limit_down"],
                fact["touched_limit_up"],
                fact["one_word_limit_up"],
                fact["upper_limit"],
                fact["quality"],
            )
            if prior != current:
                specialty_changed = True
                specialty_changed_symbols.append(fact["source_symbol"])
                if (prior[0] if prior is not None else "UNKNOWN") != current[0]:
                    relimit_symbols.append(fact["source_symbol"])
            records.append(
                (
                    target_session,
                    fact["source_symbol"],
                    fact["market"],
                    fact["board"],
                    fact["research_eligible"],
                    int(row_source_capture_id),
                    fact["price_coordinate"],
                    calendar_id,
                    calendar_revision,
                    fact["contract_version"],
                    fact["rule_id"],
                    fact["limit_status"],
                    fact["limit_pct"],
                    fact["reference_price"],
                    fact["upper_limit"],
                    fact["lower_limit"],
                    fact["close_limit_up"],
                    fact["close_limit_down"],
                    fact["touched_limit_up"],
                    fact["touched_limit_down"],
                    fact["one_word_limit_up"],
                    fact["one_word_limit_down"],
                    fact["quality"],
                    fact["reason"],
                )
            )

        target_symbols = [rec[1] for rec in records]
        if not target_symbols:
            raise ValueError("目标会话未生成任何合法限价记录，拒绝清理或覆盖现有合法行")
        target_symbol_set = set(target_symbols)

        # C04/F03：严禁以 max(capture_id) 或部分名录自证总体；同事务复用权威名录进度闭合
        # 与 RAW3 请求覆盖核验，仅在完整权威总体已证闭合时才允许清理残留证券行。
        univ_state = verify_authoritative_raw3_universe_in_cursor(
            cursor,
            target_sessions=(target_session,),
            research_cutoff=research_cutoff,
        )[target_session]
        directory_verified = bool(univ_state["directory_verified"])
        expected_dir_symbols = univ_state["expected_dir_symbols"]
        verified_raw_symbols = univ_state["verified_raw_symbols"]
        stored_raw_symbols = univ_state["stored_raw_symbols"]

        missing_from_dir = sorted(expected_dir_symbols - target_symbol_set)
        missing_from_raw = sorted(stored_raw_symbols - target_symbol_set)
        unverified_raw_from_dir = sorted(expected_dir_symbols - verified_raw_symbols)
        universe_complete = (
            bool(univ_state["raw_universe_complete"])
            and not missing_from_dir
            and not missing_from_raw
            and not unverified_raw_from_dir
        )
        if universe_complete:
            cursor.execute(
                """DELETE FROM stock.source_price_limit_day_facts
                   WHERE target_session = %s
                     AND NOT (source_symbol = ANY(%s::text[]))""",
                (target_session, target_symbols),
            )

        cursor.executemany(
            """INSERT INTO stock.source_price_limit_day_facts (
                   target_session, source_symbol, market, board, research_eligible,
                   source_capture_id, price_coordinate, calendar_id, calendar_revision,
                   contract_version, rule_id, limit_status, limit_pct, reference_price,
                   upper_limit, lower_limit, close_limit_up, close_limit_down,
                   touched_limit_up, touched_limit_down, one_word_limit_up,
                   one_word_limit_down, quality, reason
               ) VALUES (
                   %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                   %s, %s, %s, %s, %s, %s, %s, %s
               )
               ON CONFLICT (
                   target_session, source_symbol
               ) DO UPDATE SET
                   market = EXCLUDED.market,
                   board = EXCLUDED.board,
                   research_eligible = EXCLUDED.research_eligible,
                   source_capture_id = EXCLUDED.source_capture_id,
                   calendar_id = EXCLUDED.calendar_id,
                   calendar_revision = EXCLUDED.calendar_revision,
                   contract_version = EXCLUDED.contract_version,
                   rule_id = EXCLUDED.rule_id,
                   limit_status = EXCLUDED.limit_status,
                   limit_pct = EXCLUDED.limit_pct,
                   reference_price = EXCLUDED.reference_price,
                   upper_limit = EXCLUDED.upper_limit,
                   lower_limit = EXCLUDED.lower_limit,
                   close_limit_up = EXCLUDED.close_limit_up,
                   close_limit_down = EXCLUDED.close_limit_down,
                   touched_limit_up = EXCLUDED.touched_limit_up,
                   touched_limit_down = EXCLUDED.touched_limit_down,
                   one_word_limit_up = EXCLUDED.one_word_limit_up,
                   one_word_limit_down = EXCLUDED.one_word_limit_down,
                   quality = EXCLUDED.quality,
                   reason = EXCLUDED.reason
               WHERE (
                   source_price_limit_day_facts.board,
                   source_price_limit_day_facts.research_eligible,
                   source_price_limit_day_facts.source_capture_id,
                   source_price_limit_day_facts.calendar_revision,
                   source_price_limit_day_facts.contract_version,
                   source_price_limit_day_facts.rule_id,
                   source_price_limit_day_facts.limit_status,
                   source_price_limit_day_facts.limit_pct,
                   source_price_limit_day_facts.reference_price,
                   source_price_limit_day_facts.upper_limit,
                   source_price_limit_day_facts.lower_limit,
                   source_price_limit_day_facts.close_limit_up,
                   source_price_limit_day_facts.close_limit_down,
                   source_price_limit_day_facts.touched_limit_up,
                   source_price_limit_day_facts.touched_limit_down,
                   source_price_limit_day_facts.one_word_limit_up,
                   source_price_limit_day_facts.one_word_limit_down,
                   source_price_limit_day_facts.quality,
                   source_price_limit_day_facts.reason
               ) IS DISTINCT FROM (
                   EXCLUDED.board,
                   EXCLUDED.research_eligible,
                   EXCLUDED.source_capture_id,
                   EXCLUDED.calendar_revision,
                   EXCLUDED.contract_version,
                   EXCLUDED.rule_id,
                   EXCLUDED.limit_status,
                   EXCLUDED.limit_pct,
                   EXCLUDED.reference_price,
                   EXCLUDED.upper_limit,
                   EXCLUDED.lower_limit,
                   EXCLUDED.close_limit_up,
                   EXCLUDED.close_limit_down,
                   EXCLUDED.touched_limit_up,
                   EXCLUDED.touched_limit_down,
                   EXCLUDED.one_word_limit_up,
                   EXCLUDED.one_word_limit_down,
                   EXCLUDED.quality,
                   EXCLUDED.reason
               )""",
            records,
        )
        cursor.execute(
            """
            DELETE FROM stock.source_price_limit_day_facts l
            WHERE l.target_session = %s AND NOT EXISTS (
                SELECT 1 FROM stock.source_raw_daily r
                WHERE r.session_date = l.target_session AND r.source_symbol = l.source_symbol
                  AND r.raw_source_capture_id IS NOT NULL
            )
            RETURNING source_symbol
            """,
            (target_session,),
        )
        removed_symbols = [row[0] for row in cursor.fetchall()]
        from stock_a.storage.postgres import completeness_ledger

        completeness_ledger.complete_module_write_in_cursor(
            cursor,
            module_code="PRICE_LIMITS",
            target_session=target_session,
            row_count=len(records),
            expected_row_count=(
                len(expected_dir_symbols) if expected_dir_symbols else None
            ),
            completeness_status="COMPLETE" if universe_complete else "INCOMPLETE",
            calendar_revision=calendar_revision,
            invalidated_reason=(
                None if universe_complete else "PRICE_LIMITS_UNIVERSE_INCOMPLETE"
            ),
        )
        limit_invalidation: dict[str, Any] | None = None
        if (specialty_changed or removed_symbols) and has_applied_migration(
            config, 126
        ):
            from stock_a.storage.postgres.data_jobs_invalidation import (
                finalize_limit_invalidation_in_cursor,
            )
            from .limit_research import invalidate_limit_day_dependencies

            limit_rep = invalidate_limit_day_dependencies(
                cursor,
                session=target_session,
                cutoff=research_cutoff,
                relimit_symbols=[*relimit_symbols, *removed_symbols],
            )
            if limit_rep.get("deleted_by_table") or limit_rep.get(
                "invalidated_days_by_table"
            ):
                changed_syms = sorted(
                    {
                        str(sym).strip().upper()
                        for sym in (
                            *specialty_changed_symbols,
                            *relimit_symbols,
                            *removed_symbols,
                        )
                        if sym
                    }
                )
                limit_invalidation = finalize_limit_invalidation_in_cursor(
                    cursor,
                    limit_reports=(limit_rep,),
                    cutoff=research_cutoff or target_session,
                    current_job_id=current_job_id,
                    changed_symbols=changed_syms,
                    max_unconfirmed_invalidation_days=effective_guard_days,
                    confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                    reason_message="当日涨跌停限价事实发生变化，涨停专题派生结果已失效。",
                )
    raw_capture_ids = sorted({int(row[3]) for row in raw_rows})
    return {
        "status": "PERSISTED" if universe_complete else "PARTIAL_PERSISTED",
        "universe_complete": universe_complete,
        "missing_directory_symbols_count": len(missing_from_dir),
        "missing_raw_symbols_count": len(missing_from_raw),
        "unverified_raw_symbols_count": len(unverified_raw_from_dir),
        "directory_available": directory_verified and bool(expected_dir_symbols),
        "target_session": target_session.isoformat(),
        "source_capture_id": raw_capture_ids[0] if len(raw_capture_ids) == 1 else None,
        "raw_source_capture_ids": raw_capture_ids,
        "requested_source_capture_id": source_capture_id,
        "calendar_revision": calendar_revision,
        "contract_version": PRICE_LIMIT_CONTRACT_VERSION,
        "row_count": len(records),
        "status_counts": status_counts,
        "limit_invalidation": limit_invalidation,
    }


def read_market_pressure_summary(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int | None = None,
    calendar_revision: str | None = None,
) -> dict[str, Any]:
    """读取正式研究范围（主板+创业板）的日线涨跌停市场压力轴汇总。"""
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres import completeness_ledger

        _pl_state = completeness_ledger.get_module_session_read_state_in_cursor(
            cursor,
            module_code="PRICE_LIMITS",
            target_session=target_session,
            legacy_readback=True,
        )
        if _pl_state["blocked"]:
            return {
                "status": _pl_state["status"],
                "target_session": target_session.isoformat(),
                "total_count": 0,
                "assessable_count": 0,
                "invalidated_reason": (
                    _pl_state["record"].get("invalidated_reason")
                    if _pl_state["record"]
                    else None
                ),
            }
        cursor.execute(
            """SELECT
                   count(*)::bigint AS total_count,
                   count(*) FILTER (WHERE limit_status = 'ASSESSABLE')::bigint AS assessable_count,
                   count(*) FILTER (WHERE limit_status = 'NA_SUSPENDED')::bigint AS suspended_count,
                   count(*) FILTER (WHERE limit_status = 'UNKNOWN')::bigint AS unknown_count,
                   count(*) FILTER (WHERE limit_status = 'ASSESSABLE' AND close_limit_up = 'TRUE')::bigint AS limit_up_count,
                   count(*) FILTER (WHERE limit_status = 'ASSESSABLE' AND close_limit_down = 'TRUE')::bigint AS limit_down_count,
                   count(*) FILTER (WHERE limit_status = 'ASSESSABLE' AND touched_limit_up = 'TRUE')::bigint AS touched_up_count,
                   count(*) FILTER (WHERE limit_status = 'ASSESSABLE' AND touched_limit_down = 'TRUE')::bigint AS touched_down_count,
                   count(*) FILTER (WHERE limit_status = 'ASSESSABLE' AND one_word_limit_up = 'TRUE')::bigint AS one_word_up_count,
                   count(*) FILTER (WHERE limit_status = 'ASSESSABLE' AND one_word_limit_down = 'TRUE')::bigint AS one_word_down_count
               FROM stock.source_price_limit_day_facts
               WHERE target_session = %s
                 AND research_eligible = TRUE""",
            (target_session,),
        )
        row = cursor.fetchone()
        (
            total_count,
            assessable_count,
            suspended_count,
            unknown_count,
            limit_up_count,
            limit_down_count,
            touched_up_count,
            touched_down_count,
            one_word_up_count,
            one_word_down_count,
        ) = (int(v or 0) for v in row)
        if total_count == 0:
            return {
                "status": "NOT_COMPUTED",
                "classification": "UNKNOWN",
                "reason": "目标会话尚未生成已保存的涨跌停限价事实。",
            }
        cursor.execute(
            """SELECT reason, count(*)::bigint
               FROM stock.source_price_limit_day_facts
               WHERE target_session = %s
                 AND research_eligible = TRUE
                 AND limit_status = 'UNKNOWN'
               GROUP BY reason
               ORDER BY count(*) DESC, reason ASC""",
            (target_session,),
        )
        unknown_reason_counts = {str(r): int(c) for r, c in cursor.fetchall()}

    active_count = total_count - suspended_count
    if active_count <= 0 or assessable_count <= 0:
        return {
            "status": "UNKNOWN",
            "classification": "UNKNOWN",
            "reason": "有效可判定涨跌停样本数为0，压力轴保持UNKNOWN。",
            "research_pool_count": total_count,
            "assessable_count": assessable_count,
            "suspended_count": suspended_count,
            "unknown_count": unknown_count,
            "unknown_reason_counts": unknown_reason_counts,
        }
    coverage = Fraction(assessable_count, active_count)
    if coverage < Fraction(4, 5):
        return {
            "status": "UNKNOWN",
            "classification": "UNKNOWN",
            "reason": "涨跌停可判定覆盖率低于80%，压力轴保持UNKNOWN。",
            "research_pool_count": total_count,
            "assessable_count": assessable_count,
            "suspended_count": suspended_count,
            "unknown_count": unknown_count,
            "coverage": fraction_payload(coverage),
            "unknown_reason_counts": unknown_reason_counts,
        }
    pressure_ratio = Fraction(limit_down_count, assessable_count)
    if pressure_ratio >= Fraction(5, 100):
        classification = "HIGH"
    elif pressure_ratio >= Fraction(1, 100):
        classification = "ELEVATED"
    else:
        classification = "LOW"
    return {
        "status": "OBSERVED",
        "classification": classification,
        "metric_name": "limit_down_ratio_raw_assessable",
        "exact": fraction_payload(pressure_ratio),
        "coverage": fraction_payload(coverage),
        "price_coordinate": "RAW_UNADJUSTED",
        "contract_version": PRICE_LIMIT_CONTRACT_VERSION,
        "research_pool_count": total_count,
        "active_non_suspended_count": active_count,
        "assessable_count": assessable_count,
        "suspended_count": suspended_count,
        "unknown_count": unknown_count,
        "limit_up_count": limit_up_count,
        "limit_down_count": limit_down_count,
        "touched_limit_up_count": touched_up_count,
        "touched_limit_down_count": touched_down_count,
        "one_word_limit_up_count": one_word_up_count,
        "one_word_limit_down_count": one_word_down_count,
        "unknown_reason_counts": unknown_reason_counts,
        "reason": "仅对非ST且非除权/非上市特殊期的已证实制度子域判定，ST与缺参考价证券保留UNKNOWN。",
    }


def read_stock_price_limit_fact(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_symbol: str,
    source_capture_id: int | None = None,
    calendar_revision: str,
) -> dict[str, Any]:
    """读取单只股票在目标交易日的已保存涨跌停限价事实。"""
    with _transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        state = get_module_session_read_state_in_cursor(
            cursor,
            module_code="PRICE_LIMITS",
            target_session=target_session,
            legacy_readback=True,
        )
        if state["blocked"]:
            return {
                "status": state["status"],
                "target_session": target_session.isoformat(),
                "source_symbol": source_symbol,
                "source_capture_id": source_capture_id,
                "price_coordinate": "RAW_UNADJUSTED",
                "reason": "当日价格制度范围未核验。",
            }
        cursor.execute(
            """SELECT target_session, source_symbol, market, board, research_eligible,
                      source_capture_id, price_coordinate, calendar_id, calendar_revision,
                      contract_version, rule_id, limit_status, limit_pct, reference_price,
                      upper_limit, lower_limit, close_limit_up, close_limit_down,
                      touched_limit_up, touched_limit_down, one_word_limit_up,
                      one_word_limit_down, quality, reason
               FROM stock.source_price_limit_day_facts
               WHERE target_session = %s
                 AND source_symbol = %s
                 AND contract_version = %s
                 AND calendar_revision = %s""",
            (
                target_session,
                source_symbol,
                PRICE_LIMIT_CONTRACT_VERSION,
                calendar_revision,
            ),
        )
        row = cursor.fetchone()
        if row is None:
            return {
                "status": "NOT_COMPUTED",
                "target_session": target_session.isoformat(),
                "source_symbol": source_symbol,
                "source_capture_id": source_capture_id,
                "price_coordinate": "RAW_UNADJUSTED",
                "reason": "目标会话尚未生成该证券的涨跌停限价事实。",
            }
        names = [column.name for column in cursor.description]
        data = dict(zip(names, row, strict=True))
        for key in ("limit_pct", "reference_price", "upper_limit", "lower_limit"):
            if data[key] is not None:
                data[key] = str(data[key])
        data["target_session"] = data["target_session"].isoformat()
        data["status"] = "AVAILABLE"
        return data
