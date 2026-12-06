"""涨停专题覆盖与独立样本的 PostgreSQL 写入。"""

from bisect import bisect_left
from collections.abc import Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from json import dumps, loads
from pathlib import Path
from typing import Any

from stock_a.contracts.loader import (
    PriceProfileContractError,
    load_market_reference_indices_contract,
)

from stock_a.domain.formal_cohort_registration import classify_code_level_stock_identity
from stock_a.domain.formal_forward_benchmarks import (
    evaluate_delisting_terminal_return,
    is_valid_frozen_benchmark_members,
)
from stock_a.research.core import CoreObservation, _prior_activity_ratio
from stock_a.research.entry_history.support import (
    _field_from_pg_raw,
    trade_status_state_from_pg_row,
)
from stock_a.research.limit_research import (
    ACTIVE_SESSION_COUNT,
    ActiveBirth,
    IdentityAtObservation,
    LimitDayCoverage,
    LimitDayEvidence,
    OUTCOME_HORIZONS,
    active_limit_memberships,
    calculate_limit_outcome,
    classify_limit_day,
    pre_limit_profile,
)
from stock_a.research.d0_price_facts import (
    qfq_pair_economically_comparable,
    qfq_series_economically_comparable,
)
from stock_a.research.source_forward_path import (
    _qfq_row_metric_field,
    _row_qfq_coordinate_id,
)

from .source_raw import _transaction


def limit_cleanup_observation_days(
    cursor: Any, *, sessions: Sequence[date], cutoff: date
) -> tuple[date, ...]:
    """定位实际使用待清理出生会话的已生产观察日。"""
    cursor.execute(
        """
        SELECT d.trade_date
        FROM stock.limit_tracking_day d
        WHERE d.trade_date <= %s AND EXISTS (
            SELECT 1 FROM unnest(%s::date[]) AS days(day)
            WHERE days.day BETWEEN d.window_start AND d.trade_date
        )
        ORDER BY d.trade_date
        """,
        (cutoff, list(sessions)),
    )
    return tuple(row[0] for row in cursor.fetchall())


def invalidate_limit_day_dependencies(
    cursor: Any,
    *,
    session: date,
    cutoff: date,
    relimit_symbols: Sequence[str] | None = (),
) -> None:
    """在上游事务撤下专题覆盖；None 表示整日限价被清理。"""
    cursor.execute(
        "UPDATE stock.limit_research_coverage_day SET needs_refresh = TRUE WHERE trade_date = %s",
        (session,),
    )
    affected = limit_cleanup_observation_days(
        cursor, sessions=(session,), cutoff=cutoff
    )
    cursor.execute(
        "UPDATE stock.limit_tracking_day SET needs_refresh = TRUE WHERE trade_date = ANY(%s::date[])",
        (list(affected),),
    )
    if relimit_symbols is None or relimit_symbols:
        symbols = list(relimit_symbols) if relimit_symbols is not None else None
        cursor.execute(
            """
            UPDATE stock.limit_research_outcome o
               SET invalidated_at = CURRENT_TIMESTAMP,
                   relimit_count = NULL, relimit_count_lower_bound = 0,
                   ever_relimit = 'UNKNOWN', relimit_quality = 'NOT_COMPUTED'
            FROM stock.limit_research_event e
            WHERE e.limit_event_id = o.limit_event_id AND e.t0_session < %s
              AND o.due_session BETWEEN %s AND %s
              AND (%s::text[] IS NULL OR e.source_symbol = ANY(%s::text[]))
            """,
            (session, session, cutoff, symbols, symbols),
        )


def invalidate_limit_discovery(cursor: Any, *, changes: Set[tuple[date, str]]) -> None:
    """按股票和官方前序会话标记需要重新核对的发现证据。"""
    if not changes:
        return
    from stock_a.research.entry_context.sessions import _load_calendar

    days, symbols = map(list, zip(*sorted(changes), strict=True))
    cursor.execute(
        """
        SELECT DISTINCT e.t0_session, k.day
        FROM unnest(%s::date[], %s::text[]) AS k(day, symbol)
        JOIN stock.limit_research_event e ON e.source_symbol = k.symbol
          AND e.currently_confirmed AND k.day >= e.listing_start AND k.day < e.t0_session
          AND k.day BETWEEN e.profile_window_start AND e.profile_window_end
        """,
        (days, symbols),
    )
    by_birth: dict[date, set[date]] = {}
    for t0, changed_day in cursor.fetchall():
        by_birth.setdefault(t0, set()).add(changed_day)
    pending = []
    for t0, changed_days in by_birth.items():
        _, _, _, sessions = _load_calendar(t0)
        index = sessions.index(t0)
        if changed_days.intersection(
            sessions[max(0, index - ACTIVE_SESSION_COUNT) : index]
        ):
            pending.append(t0)
    if pending:
        cursor.execute(
            """
            UPDATE stock.limit_research_coverage_day SET needs_refresh = TRUE
            WHERE trade_date = ANY(%s::date[]) AND NOT needs_refresh
            """,
            (pending,),
        )


def invalidate_limit_industry(
    cursor: Any,
    *,
    session: date,
    symbols: Sequence[str] | None = None,
    horizon: int | None = None,
) -> None:
    """正式行业引用或冻结篮子变更时只撤下行业比较。"""
    if symbols is not None and not symbols:
        return
    cursor.execute(
        """
        WITH revised AS (
            UPDATE stock.limit_research_outcome o
               SET sector_return = NULL, sector_excess = NULL, sector_quality = 'NOT_COMPUTED',
                   invalidated_at = CURRENT_TIMESTAMP
              FROM stock.limit_research_event e
             WHERE o.limit_event_id = e.limit_event_id AND e.t0_session = %s
               AND (%s::text[] IS NULL OR e.source_symbol = ANY(%s::text[]))
               AND (%s::smallint IS NULL OR o.horizon = %s)
               AND o.sector_quality <> 'NOT_COMPUTED'
            RETURNING o.due_session
        )
        UPDATE stock.limit_tracking_day d SET needs_refresh = TRUE
        WHERE d.trade_date IN (SELECT due_session FROM revised)
        """,
        (session, symbols, symbols, horizon, horizon),
    )


def invalidate_limit_identity_revisions(
    cursor: Any, *, periods: Sequence[tuple[str, date | None]]
) -> None:
    """撤下实际使用发生变化的证券身份事实的专题结果。"""
    symbols, starts = map(list, zip(*periods, strict=True))
    cursor.execute(
        """
        WITH revised AS (
            UPDATE stock.limit_research_outcome o
               SET sector_return = NULL, sector_excess = NULL, sector_quality = 'NOT_COMPUTED',
                   invalidated_at = CURRENT_TIMESTAMP
              FROM stock.limit_research_event e
             WHERE o.limit_event_id = e.limit_event_id
               AND EXISTS (
                   SELECT 1 FROM stock.formal_forward_benchmark_members m
                   JOIN unnest(%s::text[], %s::date[]) AS k(symbol, changed_from)
                     ON k.symbol = m.source_symbol
                   WHERE m.t0_session = e.t0_session AND m.benchmark_kind = 'PRIMARY_INDUSTRY'
                     AND m.benchmark_ref_id = o.sector_benchmark_ref
                     AND (k.changed_from IS NULL OR k.changed_from <= o.due_session)
               )
            RETURNING o.due_session
        )
        UPDATE stock.limit_tracking_day d SET needs_refresh = TRUE
        WHERE d.trade_date IN (SELECT due_session FROM revised)
        """,
        (symbols, starts),
    )
    cursor.execute(
        """
        WITH changes AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS p(symbol, changed_from)
        )
        UPDATE stock.limit_research_coverage_day d SET needs_refresh = TRUE
        WHERE EXISTS (
            SELECT 1 FROM stock.source_baostock_session_directory r
            JOIN changes p ON p.symbol = r.source_symbol
            WHERE r.session_date = d.trade_date
              AND (p.changed_from IS NULL OR d.trade_date >= p.changed_from)
        ) OR EXISTS (
            SELECT 1 FROM stock.limit_research_event e
            JOIN changes p ON p.symbol = e.source_symbol
            WHERE e.t0_session = d.trade_date
              AND (p.changed_from IS NULL OR d.trade_date >= p.changed_from)
        )
        """,
        (symbols, starts),
    )
    cursor.execute(
        """
        WITH changes AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS p(symbol, changed_from)
        ), affected_outcomes AS (
            DELETE FROM stock.limit_research_outcome o USING stock.limit_research_event e, changes p
            WHERE e.limit_event_id = o.limit_event_id AND e.source_symbol = p.symbol
              AND (p.changed_from IS NULL OR o.due_session >= p.changed_from)
            RETURNING o.due_session
        ), affected_observations AS (
            SELECT m.trade_date FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN changes p ON p.symbol = e.source_symbol
            WHERE p.changed_from IS NULL OR m.trade_date >= p.changed_from
            UNION SELECT due_session FROM affected_outcomes
        )
        UPDATE stock.limit_tracking_day d SET needs_refresh = TRUE
        WHERE d.trade_date IN (SELECT trade_date FROM affected_observations)
        """,
        (symbols, starts),
    )


def invalidate_limit_price_revisions(
    cursor: Any,
    *,
    changed: Sequence[tuple[str, date]],
    raw_changed: Sequence[tuple[str, date]],
    activity_changed: Sequence[tuple[str, date]],
) -> None:
    """在来源事务内撤下受影响的价格指标，保留独立基准和续板证据。"""
    if activity_changed:
        symbols, days = map(list, zip(*activity_changed, strict=True))
        # 原20笔的最早日以内才会改变原分母。窗口因减员向前扩展时由出生生产者重取。
        cursor.execute(
            """
            UPDATE stock.limit_research_coverage_day d SET needs_refresh = TRUE
            WHERE EXISTS (
                SELECT 1 FROM stock.limit_research_event e
                JOIN unnest(%s::text[], %s::date[]) AS k(symbol, day)
                  ON k.symbol = e.source_symbol AND k.day >= e.listing_start
                 AND (k.day = e.t0_session OR k.day BETWEEN e.profile_window_start AND e.profile_window_end)
                WHERE e.t0_session = d.trade_date AND e.currently_confirmed
            )
            """,
            (symbols, days),
        )
    if raw_changed:
        raw_days = sorted({day for _, day in raw_changed})
        cursor.execute(
            """
            WITH affected AS (
                UPDATE stock.limit_research_coverage_day SET needs_refresh = TRUE
                WHERE trade_date = ANY(%s::date[])
                RETURNING trade_date
            )
            UPDATE stock.limit_tracking_day t SET needs_refresh = TRUE
            WHERE EXISTS (
                SELECT 1 FROM affected d WHERE d.trade_date BETWEEN t.window_start AND t.trade_date
            )
            """,
            (raw_days,),
        )

    if not changed:
        return
    symbols, days = zip(*changed, strict=True)
    params = (list(symbols), list(days))
    cursor.execute(
        """
        UPDATE stock.limit_research_coverage_day d SET needs_refresh = TRUE
        WHERE EXISTS (
            SELECT 1 FROM stock.limit_research_event e
            JOIN unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
              ON k.source_symbol = e.source_symbol
             AND k.trade_date BETWEEN e.profile_window_start AND e.profile_window_end
             AND e.currently_confirmed
            WHERE e.t0_session = d.trade_date
        )
        """,
        params,
    )
    cursor.execute(
        """
        WITH changed_baskets AS (
            SELECT member.t0_session, member.benchmark_ref_id, k.trade_date
            FROM stock.formal_forward_benchmark_members member
            JOIN unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
              ON k.source_symbol = member.source_symbol AND k.trade_date >= member.t0_session
            WHERE member.benchmark_kind = 'PRIMARY_INDUSTRY'
        ), revised AS (
            UPDATE stock.limit_research_outcome o
               SET sector_return = NULL, sector_excess = NULL, sector_quality = 'NOT_COMPUTED',
                   invalidated_at = CURRENT_TIMESTAMP
              FROM stock.limit_research_event e, changed_baskets b
             WHERE o.limit_event_id = e.limit_event_id
               AND e.t0_session = b.t0_session AND o.sector_benchmark_ref = b.benchmark_ref_id
               AND b.trade_date <= o.due_session
            RETURNING o.due_session
        )
        UPDATE stock.limit_tracking_day d SET needs_refresh = TRUE
        WHERE d.trade_date IN (SELECT due_session FROM revised)
        """,
        params,
    )
    cursor.execute(
        """
        WITH changed AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
        ), affected AS (
            SELECT s.trade_date
            FROM stock.limit_stock_day s
            JOIN stock.limit_research_event birth ON birth.limit_event_id = s.latest_t0_event_id
            LEFT JOIN stock.source_raw_daily base_price
              ON base_price.source_symbol = birth.source_symbol AND base_price.session_date = birth.t0_session
            LEFT JOIN stock.source_raw_daily day_price
              ON day_price.source_symbol = s.source_symbol AND day_price.session_date = s.trade_date
            JOIN changed k ON (k.source_symbol = s.source_symbol
                               AND k.trade_date IN (s.trade_date, s.previous_session))
               OR (k.source_symbol = birth.source_symbol AND k.trade_date = birth.t0_session)
               OR (k.source_symbol = s.source_symbol AND s.source_symbol = birth.source_symbol
                   AND k.trade_date > birth.t0_session AND k.trade_date < s.trade_date
                   AND base_price.qfq_source_capture_id IS NOT NULL
                   AND day_price.qfq_source_capture_id IS NOT NULL
                   AND base_price.qfq_source_capture_id <> day_price.qfq_source_capture_id)
            UNION
            SELECT o.due_session
            FROM stock.limit_research_outcome o
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN changed k ON k.source_symbol = e.source_symbol
                          AND k.trade_date BETWEEN e.t0_session AND o.due_session
        )
        UPDATE stock.limit_tracking_day d SET needs_refresh = TRUE
        WHERE d.trade_date IN (SELECT trade_date FROM affected)
        """,
        params,
    )
    cursor.execute(
        """
        UPDATE stock.limit_research_outcome o SET
            invalidated_at = CURRENT_TIMESTAMP,
            end_return = NULL, endpoint_kind = 'UNKNOWN', endpoint_quality = 'NOT_COMPUTED',
            quote_age_sessions = NULL, mfe = NULL, mae = NULL, mdd = NULL, peak_age = NULL,
            mfe_quality = 'NOT_COMPUTED', mae_quality = 'NOT_COMPUTED',
            mdd_quality = 'NOT_COMPUTED', peak_age_quality = 'NOT_COMPUTED',
            market_excess = NULL, sector_excess = NULL,
            metric_issues = COALESCE(o.metric_issues, '{}'::jsonb) ||
                jsonb_build_object('endpoint', 'QFQ_INPUT_REVISION_PENDING')
        FROM stock.limit_research_event e,
            unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
        WHERE o.limit_event_id = e.limit_event_id AND e.source_symbol = k.source_symbol
          AND k.trade_date BETWEEN e.t0_session AND o.due_session
        """,
        params,
    )


_BIRTH_COVERAGE_KEYS_COMPLETE = """
    d.assessment_status <> 'NOT_COMPUTED'
    AND d.confirmed_total = (
        SELECT COUNT(*) FROM stock.limit_research_event e
        WHERE e.t0_session = d.trade_date AND e.currently_confirmed
    )
    AND d.confirmed_outside_roster IS NOT DISTINCT FROM CASE WHEN d.roster_total IS NOT NULL THEN (
        SELECT COUNT(*) FROM stock.limit_research_event e
        WHERE e.t0_session = d.trade_date AND e.currently_confirmed AND e.outside_roster
    ) END
    AND EXISTS (
        WITH legal_cutoff AS (SELECT %s::date AS day), eligible AS (
        SELECT l.source_symbol, l.source_capture_id, l.upper_limit, raw.raw_close,
               basic.ipo_date, COALESCE(member.board, basic.board) AS board,
               CASE WHEN d.roster_total IS NOT NULL THEN member.source_symbol IS NULL END AS outside_roster
        FROM stock.source_price_limit_day_facts l
        CROSS JOIN legal_cutoff cutoff
        JOIN stock.source_raw_daily raw ON raw.session_date = l.target_session
          AND raw.source_symbol = l.source_symbol AND raw.raw_source_capture_id = l.source_capture_id
        JOIN stock.source_baostock_stock_basic basic ON basic.source_symbol = l.source_symbol
          AND basic.source_capture_id = d.stock_basic_capture_id
        JOIN stock.source_captures basic_capture ON basic_capture.capture_id = basic.source_capture_id
          AND basic_capture.provider = 'BAOSTOCK'
          AND basic_capture.range_end_session <= cutoff.day
        JOIN stock.source_captures raw_capture ON raw_capture.capture_id = raw.raw_source_capture_id
          AND raw_capture.provider = 'BAOSTOCK'
          AND raw_capture.range_end_session <= cutoff.day
        LEFT JOIN stock.source_baostock_session_directory member
          ON member.session_date = d.trade_date AND member.source_symbol = l.source_symbol
         AND member.source_capture_id = d.directory_capture_id
        WHERE l.target_session = d.trade_date AND l.limit_status = 'ASSESSABLE'
          AND l.close_limit_up = 'TRUE' AND l.upper_limit > 0
          AND raw.raw_close_quality = 'OBSERVED' AND raw.raw_close > 0
          AND raw.raw_is_st_quality = 'OBSERVED' AND raw.raw_is_st_value = '0'
          AND basic.field_quality = 'OBSERVED' AND basic.security_type = 'STOCK'
          AND basic.market IN ('SH', 'SZ') AND LEFT(l.source_symbol, 3) <> 'BJ.'
          AND COALESCE(member.board, basic.board) IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
          AND basic.ipo_date <= d.trade_date AND (basic.out_date IS NULL OR basic.out_date > d.trade_date)
          AND (basic.board IS NULL OR basic.board = COALESCE(member.board, basic.board))
          AND (raw.board IS NULL OR raw.board = COALESCE(member.board, basic.board))
        ), stored AS (
            SELECT e.* FROM stock.limit_research_event e
            WHERE e.t0_session = d.trade_date AND e.currently_confirmed
        )
        SELECT 1 FROM legal_cutoff cutoff
        WHERE d.trade_date <= cutoff.day
          AND NOT EXISTS (
              SELECT 1 FROM stock.source_captures c
              WHERE c.capture_id IN (d.directory_capture_id, d.stock_basic_capture_id)
                AND (c.provider = 'BAOSTOCK' AND c.range_end_session <= cutoff.day) IS NOT TRUE
          )
          AND NOT EXISTS (
              SELECT 1 FROM eligible l FULL JOIN stored e USING (source_symbol)
              WHERE l.source_symbol IS NULL OR e.source_symbol IS NULL
                 OR ROW(l.outside_roster, l.board, l.ipo_date, l.source_capture_id, l.upper_limit, l.raw_close)
                    IS DISTINCT FROM ROW(e.outside_roster, e.board_at_t0, e.listing_start,
                                        e.raw_source_capture_id, e.raw_limit_price, e.raw_t0_close)
          )
    )
    AND (
        SELECT ROW(SUM(b.target_board), SUM(b.excluded_st), SUM(b.unknown_st), SUM(b.non_st_candidates), SUM(b.not_applicable), SUM(b.missing_raw_or_limit), SUM(b.unknown_limit), SUM(b.assessable), SUM(b.close_limit_up), SUM(b.close_not_limit_up), SUM(b.touched_not_closed))
        IS NOT DISTINCT FROM ROW(d.target_board, d.excluded_st, d.unknown_st, d.non_st_candidates, d.not_applicable, d.missing_raw_or_limit, d.unknown_limit, d.assessable, d.close_limit_up, d.close_not_limit_up, d.touched_not_closed)
        FROM stock.limit_research_coverage_board_day b WHERE b.trade_date = d.trade_date
    )
    AND NOT EXISTS (
        SELECT 1
        FROM unnest(CASE WHEN d.roster_total IS NULL THEN ARRAY[]::text[]
                    ELSE ARRAY['MAIN_BOARD', 'GEM', 'STAR_BOARD']::text[] END) AS wanted(board)
        FULL JOIN (
            SELECT b.board, b.close_limit_up
            FROM stock.limit_research_coverage_board_day b WHERE b.trade_date = d.trade_date
        ) AS stored USING (board)
        WHERE wanted.board IS NULL OR stored.board IS NULL
           OR stored.close_limit_up <> (
                SELECT COUNT(*) FROM stock.limit_research_event e
                WHERE e.t0_session = d.trade_date AND e.currently_confirmed
                  AND NOT e.outside_roster AND e.board_at_t0 = stored.board
           )
    )
"""

_TRACKING_KEYS_COMPLETE = """
    NOT t.needs_refresh
    AND t.observed_sessions = (
        SELECT COUNT(*) FROM stock.limit_research_coverage_day c
        WHERE c.trade_date BETWEEN t.window_start AND t.trade_date
          AND c.assessment_status = 'COMPLETE'
    )
    AND NOT EXISTS (
        WITH members AS (
            SELECT m.* FROM stock.limit_event_observation m WHERE m.trade_date = t.trade_date
        ), births AS (
            SELECT e.limit_event_id FROM stock.limit_research_event e
            WHERE e.currently_confirmed AND e.t0_session BETWEEN t.window_start AND t.trade_date
        ), expected_stocks AS (
            SELECT current_symbol,
                   (ARRAY_AGG(limit_event_id ORDER BY age, limit_event_id DESC))[1] AS latest_id,
                   COUNT(*) AS member_count
            FROM members WHERE current_symbol IS NOT NULL GROUP BY current_symbol
        ), stored_stocks AS (
            SELECT source_symbol, latest_t0_event_id, active_event_count
            FROM stock.limit_stock_day WHERE trade_date = t.trade_date
        )
        SELECT 1 FROM births b FULL JOIN members m USING (limit_event_id)
        WHERE b.limit_event_id IS NULL OR m.limit_event_id IS NULL
        UNION ALL
        SELECT 1 FROM expected_stocks e FULL JOIN stored_stocks s ON e.current_symbol = s.source_symbol
        WHERE e.latest_id IS DISTINCT FROM s.latest_t0_event_id
           OR e.member_count IS DISTINCT FROM s.active_event_count
        UNION ALL
        SELECT 1 WHERE t.active_stock_count <> (SELECT COUNT(*) FROM expected_stocks)
           OR t.unresolved_event_count <> (SELECT COUNT(*) FROM members WHERE current_symbol IS NULL)
    )
"""

_TRACKING_BIRTHS_CURRENT = """
    NOT EXISTS (
        SELECT 1 FROM stock.limit_research_coverage_day c
        WHERE c.trade_date BETWEEN t.window_start AND t.trade_date AND c.needs_refresh
    )
"""

_OUTCOME_PENDING = """
    o.invalidated_at IS NOT NULL OR 'NOT_COMPUTED' IN (
        o.endpoint_quality, o.mfe_quality, o.mae_quality, o.mdd_quality,
        o.peak_age_quality, o.relimit_quality, o.market_quality, o.sector_quality
    )
"""


def read_board_limit_feedback_in_cursor(
    cursor: Any,
    *,
    session: date,
    cutoff: date,
    snapshot_id: int,
    board_kind: str,
    board_native_id: str,
    page_symbols: Sequence[str],
) -> tuple[str, int, list[str] | None] | None:
    """使用正式出生覆盖读取同一板块成员快照的涨停反馈。"""
    cursor.execute(
        f"""
        SELECT d.assessment_status, COUNT(DISTINCT e.source_symbol),
               ARRAY_AGG(DISTINCT e.source_symbol) FILTER (WHERE e.source_symbol = ANY(%s::text[]))
        FROM stock.limit_research_coverage_day d
        LEFT JOIN stock.limit_research_event e ON e.t0_session = d.trade_date AND e.currently_confirmed
         AND EXISTS (
             SELECT 1 FROM stock.tdx_sector_members m JOIN stock.tdx_sector_catalog c ON c.id = m.catalog_id
             WHERE c.snapshot_id = %s AND c.board_kind = %s AND c.board_native_id = %s
               AND m.source_symbol = e.source_symbol
         )
        WHERE d.trade_date = %s AND NOT d.needs_refresh AND ({_BIRTH_COVERAGE_KEYS_COMPLETE})
        GROUP BY d.assessment_status
        """,
        (list(page_symbols), snapshot_id, board_kind, board_native_id, session, cutoff),
    )
    return cursor.fetchone()


def read_limit_refresh_days(
    config: Mapping[str, Any],
    *,
    through: date,
    cutoff: date,
    candidates: Sequence[date],
    sessions: Sequence[date],
    repair_scope: Sequence[date] | None = None,
) -> tuple[set[date], set[date]]:
    """读取已失效日期和本批尚未完成的候选观察。"""
    restricted = list(repair_scope) if repair_scope is not None else None
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT coverage.trade_date FROM stock.limit_research_coverage_day coverage
            WHERE coverage.needs_refresh AND coverage.trade_date <= %s
              AND (%s::date[] IS NULL OR coverage.trade_date = ANY(%s::date[])
                   OR EXISTS (
                       SELECT 1 FROM stock.limit_research_event e
                       JOIN unnest(%s::date[]) AS changed(day)
                         ON changed.day BETWEEN e.profile_window_start AND e.profile_window_end
                       WHERE e.t0_session = coverage.trade_date AND e.currently_confirmed
                   ))
            UNION
            SELECT wanted.day
            FROM unnest(%s::date[]) AS wanted(day)
            LEFT JOIN stock.limit_research_coverage_day d ON d.trade_date = wanted.day
            WHERE d.trade_date IS NULL OR d.needs_refresh OR NOT ({_BIRTH_COVERAGE_KEYS_COMPLETE})
            """,
            (through, restricted, restricted, restricted, list(candidates), cutoff),
        )
        births = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            f"""
            SELECT t.trade_date FROM stock.limit_tracking_day t
            WHERE t.needs_refresh AND t.trade_date <= %s
              AND (%s::date[] IS NULL OR EXISTS (
                    SELECT 1 FROM unnest(%s::date[]) AS changed(day)
                    WHERE changed.day BETWEEN t.window_start AND t.trade_date
              ))
            UNION
            SELECT wanted.day
            FROM unnest(%s::date[]) AS wanted(day)
            LEFT JOIN stock.limit_tracking_day t ON t.trade_date = wanted.day
            WHERE t.trade_date IS NULL OR NOT ({_TRACKING_KEYS_COMPLETE})
            """,
            (through, restricted, restricted, list(candidates)),
        )
        tracking = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            """
            SELECT DISTINCT o.due_session
            FROM stock.limit_research_outcome o
            JOIN stock.limit_research_event e USING (limit_event_id)
            WHERE e.currently_confirmed AND o.due_session <= %s
              AND o.invalidated_at IS NOT NULL
              AND (%s::date[] IS NULL OR EXISTS (
                  SELECT 1 FROM unnest(%s::date[]) AS changed(day)
                  WHERE changed.day BETWEEN e.t0_session AND o.due_session
              ))
            """,
            (through, restricted, restricted),
        )
        tracking.update(row[0] for row in cursor.fetchall())
        tracking.intersection_update(sessions)
        expected = [
            (birth, horizon, due)
            for due, horizons in _limit_birth_horizons(
                sessions, sorted(set(candidates) | tracking)
            ).items()
            for birth, horizon in horizons.items()
        ]
        if expected:
            birth_days, horizons, due_days = map(list, zip(*expected, strict=True))
            cursor.execute(
                f"""
                SELECT DISTINCT k.due
                FROM unnest(%s::date[], %s::smallint[], %s::date[]) AS k(birth, horizon, due)
                JOIN stock.limit_research_event e
                  ON e.t0_session = k.birth AND e.currently_confirmed
                JOIN stock.limit_research_coverage_day d
                  ON d.trade_date = k.birth AND NOT d.needs_refresh
                LEFT JOIN stock.limit_research_outcome o
                  ON o.limit_event_id = e.limit_event_id AND o.horizon = k.horizon
                 AND o.due_session = k.due
                WHERE (o.limit_event_id IS NULL OR ({_OUTCOME_PENDING}))
                  AND ({_BIRTH_COVERAGE_KEYS_COMPLETE})
                """,
                (birth_days, horizons, due_days, cutoff),
            )
            tracking.update(row[0] for row in cursor.fetchall())
    return births, tracking


def read_limit_birth_warmup_days(
    config: Mapping[str, Any], *, candidates: Sequence[date], cutoff: date
) -> dict[date, bool]:
    """列出有合法已存输入的前置日，值表示已有现役限价可直接消费。"""
    if not candidates:
        return {}
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            WITH raw_keys AS (
                  SELECT r.session_date, r.source_symbol, r.raw_source_capture_id
                  FROM stock.source_raw_daily r
                  JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
                  JOIN stock.source_capture_requests q ON q.capture_id = r.raw_source_capture_id
                    AND q.source_code = r.source_code AND q.adjustment_flag = '3'
                  WHERE r.session_date = ANY(%s::date[]) AND c.provider = 'BAOSTOCK'
                    AND c.range_end_session <= %s
                    AND (q.request_status = 'NO_DATA' OR (
                        q.request_status = 'COMPLETED'
                        AND q.completed_through_session >= q.range_end_session
                    ))
            )
            SELECT wanted.day, NOT EXISTS (
                SELECT 1 FROM raw_keys r WHERE r.session_date = wanted.day AND NOT EXISTS (
                    SELECT 1 FROM stock.source_price_limit_day_facts l
                    WHERE l.target_session = r.session_date AND l.source_symbol = r.source_symbol
                      AND l.source_capture_id = r.raw_source_capture_id
                )
            ) AS has_limits
            FROM (SELECT DISTINCT session_date AS day FROM raw_keys) wanted
            LEFT JOIN stock.limit_research_coverage_day d ON d.trade_date = wanted.day
            WHERE d.trade_date IS NULL OR d.needs_refresh OR NOT ({_BIRTH_COVERAGE_KEYS_COMPLETE})
            """,
            (list(candidates), cutoff, cutoff),
        )
        return dict(cursor.fetchall())


def mark_limit_tracking_current(config: Mapping[str, Any], *, session: date) -> None:
    """两步生产完成后开放当日观察读回。"""
    with _transaction(config, write=True) as (_, cursor, _):
        cursor.execute(
            """
            UPDATE stock.limit_tracking_day SET needs_refresh = FALSE
            WHERE trade_date = %s AND needs_refresh
            RETURNING trade_date
            """,
            (session,),
        )
        if cursor.fetchone() != (session,):
            raise RuntimeError("涨停观察日缺少待开放的生产摘要")


def _decimal_fraction(value: Fraction | None) -> Decimal | None:
    return Decimal(value.numerator) / value.denominator if value is not None else None


def _limit_birth_horizons(
    sessions: Sequence[date], due_days: Sequence[date]
) -> dict[date, dict[date, int]]:
    indexes = {session: index for index, session in enumerate(sessions)}
    return {
        due: {
            sessions[indexes[due] - horizon]: horizon
            for horizon in OUTCOME_HORIZONS
            if horizon <= indexes[due]
        }
        for due in due_days
    }


def read_limit_stage_coverage(
    config: Mapping[str, Any], *, session: date, sessions: Sequence[date], cutoff: date
) -> dict[str, Any]:
    """按同一快照报告出生、观察及已到期短键的实际覆盖。"""
    birth_horizons = _limit_birth_horizons(sessions, (session,))[session]
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT d.assessment_status,
                   d.needs_refresh OR NOT ({_BIRTH_COVERAGE_KEYS_COMPLETE}),
                   d.confirmed_total,
                   NOT (({_TRACKING_KEYS_COMPLETE}) AND ({_TRACKING_BIRTHS_CURRENT})),
                   t.active_stock_count, t.unresolved_event_count,
                   t.observed_sessions
            FROM (SELECT %s::date AS trade_date) wanted
            LEFT JOIN stock.limit_research_coverage_day d USING (trade_date)
            LEFT JOIN stock.limit_tracking_day t USING (trade_date)
            """,
            (cutoff, session),
        )
        (
            birth_status,
            birth_stale,
            confirmed,
            tracking_stale,
            active,
            unresolved,
            observed,
        ) = cursor.fetchone()
        cursor.execute(
            f"""
            SELECT k.birth, k.horizon, c.assessment_status, c.needs_refresh,
                   COUNT(e.limit_event_id), COUNT(o.limit_event_id),
                   COUNT(o.limit_event_id) FILTER (WHERE {_OUTCOME_PENDING}),
                   COUNT(o.limit_event_id) FILTER (WHERE o.metric_issues IS NOT NULL)
            FROM unnest(%s::date[], %s::smallint[]) AS k(birth, horizon)
            LEFT JOIN LATERAL (
                SELECT d.assessment_status, d.needs_refresh OR NOT ({_BIRTH_COVERAGE_KEYS_COMPLETE}) AS needs_refresh
                FROM stock.limit_research_coverage_day d WHERE d.trade_date = k.birth
            ) c ON TRUE
            LEFT JOIN stock.limit_research_event e ON e.t0_session = k.birth AND e.currently_confirmed
            LEFT JOIN stock.limit_research_outcome o
              ON o.limit_event_id = e.limit_event_id AND o.horizon = k.horizon AND o.due_session = %s
            GROUP BY k.birth, k.horizon, c.assessment_status, c.needs_refresh
            ORDER BY k.horizon
            """,
            (list(birth_horizons), list(birth_horizons.values()), cutoff, session),
        )
        outcomes = [
            {
                "birth_session": birth,
                "horizon": horizon,
                "status": (
                    "NOT_COMPUTED"
                    if status is None or stale or (expected and not generated)
                    else "COMPLETE"
                    if status == "COMPLETE"
                    and generated == expected
                    and not pending
                    and not with_issues
                    else "PARTIAL"
                ),
                "confirmed_due": expected if status is not None and not stale else None,
                "generated": generated if status is not None and not stale else None,
                "pending_refresh": pending
                if status is not None and not stale
                else None,
            }
            for birth, horizon, status, stale, expected, generated, pending, with_issues in cursor.fetchall()
        ]
    outcome_ready = all(
        term["status"] != "NOT_COMPUTED"
        and term["generated"] == term["confirmed_due"]
        and term["pending_refresh"] == 0
        for term in outcomes
    )
    return {
        "birth_status": birth_status
        if birth_status is not None and not birth_stale
        else "NOT_COMPUTED",
        "confirmed_t0": confirmed if birth_stale is False else None,
        "tracking_status": (
            "NOT_COMPUTED"
            if tracking_stale is not False
            else "COMPLETE"
            if observed == ACTIVE_SESSION_COUNT + 1 and not unresolved
            else "PARTIAL"
        ),
        "observed_sessions": observed if tracking_stale is False else None,
        "active_stocks": active if tracking_stale is False else None,
        "unresolved_events": unresolved if tracking_stale is False else None,
        "outcome_ready": outcome_ready,
        "outcome_status": (
            "NOT_DUE"
            if not outcomes
            else "NOT_COMPUTED"
            if all(term["status"] == "NOT_COMPUTED" for term in outcomes)
            else "COMPLETE"
            if all(term["status"] == "COMPLETE" for term in outcomes)
            else "PARTIAL"
        ),
        "outcomes": outcomes,
    }


def read_limit_outcome_dates_for_birth(
    config: Mapping[str, Any], *, birth: date, cutoff: date
) -> tuple[date, ...]:
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT DISTINCT o.due_session
            FROM stock.limit_research_outcome o JOIN stock.limit_research_event e USING (limit_event_id)
            WHERE e.t0_session = %s AND o.due_session <= %s AND e.currently_confirmed
            ORDER BY o.due_session
            """,
            (birth, cutoff),
        )
        return tuple(row[0] for row in cursor.fetchall())


def _read_fixed_industry_returns(
    cursor: Any,
    *,
    symbols: Sequence[str],
    birth_days: Sequence[date],
    sessions: Sequence[date],
    due: date,
    cutoff: date,
    stock_basic_capture_id: int,
    saved_industry: Sequence[tuple[str, date, str, Decimal, Decimal]],
) -> dict[tuple[str, date], tuple[str, Decimal | None]]:
    """冻结篮子及权重只读，当前同经济坐标的合法端点独立计算。"""
    cursor.execute(
        """
        WITH assignment AS (
            SELECT o.source_symbol, b.t0_session, MIN(b.benchmark_ref_id) AS benchmark_ref_id,
                   MIN(b.basket_member_count) AS member_count
            FROM stock.formal_forward_benchmarks b
            JOIN stock.formal_research_observations o
              ON b.target_key = 'OBS:' || o.id::text AND b.t0_session = o.t0_session
            JOIN stock.limit_research_event e
              ON e.source_symbol = o.source_symbol AND e.t0_session = o.t0_session
             AND e.currently_confirmed AND e.listing_start <= o.t0_session
            WHERE b.benchmark_kind = 'PRIMARY_INDUSTRY' AND o.entity_type = 'STOCK'
              AND o.entity_id = e.source_symbol
              AND o.source_symbol = ANY(%s::text[]) AND b.t0_session = ANY(%s::date[])
            GROUP BY o.source_symbol, b.t0_session
            HAVING COUNT(DISTINCT ROW(b.benchmark_ref_id, b.basket_member_count)) = 1
               AND MIN(b.basket_member_count) > 0
        )
        SELECT a.source_symbol, a.t0_session, a.benchmark_ref_id, a.member_count,
               m.source_symbol, m.member_entity_id, m.weight_numerator, m.weight_denominator,
               (m.t0_p0_quality = 'OBSERVED' AND m.t0_p0_numerator > 0
                 AND m.coordinate_quality = 'OBSERVED'
                 AND frozen.capture_id IS NOT NULL AND proof.source_symbol IS NOT NULL) AS qualified
        FROM assignment a
        LEFT JOIN stock.formal_forward_benchmark_members m
          ON m.t0_session = a.t0_session AND m.benchmark_ref_id = a.benchmark_ref_id
         AND m.benchmark_kind = 'PRIMARY_INDUSTRY'
        LEFT JOIN stock.source_captures frozen ON frozen.capture_id = m.price_source_capture_id
         AND frozen.provider = 'BAOSTOCK' AND frozen.range_end_session <= %s
        LEFT JOIN stock.source_baostock_stock_basic proof
          ON proof.source_capture_id = %s AND proof.source_symbol = m.source_symbol
         AND proof.field_quality = 'OBSERVED' AND proof.security_type = 'STOCK'
         AND proof.ipo_date <= m.t0_session AND (proof.out_date IS NULL OR proof.out_date > %s)
         AND m.member_entity_id = proof.source_symbol
         AND EXISTS (
             SELECT 1 FROM stock.source_captures c
             WHERE c.capture_id = proof.source_capture_id AND c.provider = 'BAOSTOCK'
               AND c.range_end_session <= %s
         )
        """,
        (list(symbols), list(birth_days), cutoff, stock_basic_capture_id, due, cutoff),
    )
    baskets: dict[tuple[date, str], dict[str, tuple[str, Fraction | None, bool]]] = {}
    counts: dict[tuple[date, str], set[int]] = {}
    duplicate_baskets: set[tuple[date, str]] = set()
    assignments = {}
    for (
        symbol,
        t0,
        ref,
        count,
        member,
        entity,
        num,
        den,
        qualified,
    ) in cursor.fetchall():
        key = (t0, ref)
        assignments[symbol, t0] = ref
        counts.setdefault(key, set()).add(count)
        members = baskets.setdefault(key, {})
        if member is None:
            continue
        weight = (
            Fraction(num) / Fraction(den)
            if num is not None and den and den > 0
            else None
        )
        entry = (entity, weight, qualified)
        if member in members and members[member] != entry:
            duplicate_baskets.add(key)
        members[member] = entry
    if not assignments:
        return {}
    earliest = min(birth_days)
    prices = _read_observation_prices(
        cursor,
        symbols=sorted(
            {
                member
                for basket in baskets.values()
                for member in basket
                if member is not None
            }
        ),
        sessions=tuple(day for day in sessions if earliest <= day <= due),
        cutoff=cutoff,
    )
    saved_by_basket: dict[tuple[date, str], set[Decimal]] = {}
    for symbol, t0, ref, numerator, denominator in saved_industry:
        if assignments.get((symbol, t0)) == ref:
            saved_by_basket.setdefault((t0, ref), set()).add(numerator / denominator)
    results = {}
    for key, members in baskets.items():
        t0, _ = key
        if key in duplicate_baskets or counts[key] != {len(members)}:
            continue
        if not is_valid_frozen_benchmark_members(
            "PRIMARY_INDUSTRY",
            entity_ids=[entity for entity, _, _ in members.values()],
            weights=[weight for _, weight, _ in members.values()],
        ):
            continue
        weighted = []
        for member, (_, weight, qualified) in members.items():
            if not qualified or weight is None:
                break
            value, _ = _observed_return(
                prices.get(member, {}), member, t0, due, sessions=sessions
            )
            if value is None:
                break
            weighted.append(Fraction(value) * weight)
        if len(weighted) == len(members):
            saved_values = saved_by_basket.get(key, set())
            if len(saved_values) == 1:
                results[key] = next(iter(saved_values))
            elif not saved_values:
                results[key] = _decimal_fraction(sum(weighted, Fraction(0)))
    return {
        (symbol, t0): (ref, results.get((t0, ref)))
        for (symbol, t0), ref in assignments.items()
    }


def persist_limit_outcomes(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    due: date,
    cutoff: date,
    stock_basic_capture_id: int | None,
) -> int:
    """批量结算恰在本观察日到期的样本，缺指标仍写入已评价状态。"""
    index = sessions.index(due)
    birth_days = _limit_birth_horizons(sessions, (due,))[due]
    if not birth_days:
        return 0
    try:
        index_contract = load_market_reference_indices_contract(
            Path(config["paths"]["configuration_root"]), require_primary=False
        )
    except PriceProfileContractError as error:
        if error.code != "INDEX_CONTRACT_MISSING":
            raise
        index_contract = {"indices": ()}
    benchmark = next(
        (
            item
            for item in index_contract["indices"]
            if item["enabled"] and item["role"] == "PRIMARY_MARKET"
        ),
        {},
    )
    with _transaction(config, write=True) as (_, cursor, _):
        cursor.execute(
            """
            SELECT e.limit_event_id, e.source_symbol, e.t0_session, birth.qfq_source_capture_id,
                   CASE WHEN b.ipo_date = e.listing_start
                             AND (b.out_date IS NULL OR b.out_date > %s)
                        THEN e.source_symbol END,
                   CASE WHEN b.ipo_date = e.listing_start
                             AND (b.out_date IS NULL OR b.out_date > %s)
                        THEN 'CONTINUOUS' ELSE 'UNKNOWN' END
            FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day coverage ON coverage.trade_date = e.t0_session
              AND NOT coverage.needs_refresh
            LEFT JOIN stock.source_raw_daily birth
              ON birth.source_symbol = e.source_symbol AND birth.session_date = e.t0_session
            LEFT JOIN stock.source_baostock_stock_basic b
              ON b.source_symbol = e.source_symbol AND b.source_capture_id = %s
             AND b.security_type = 'STOCK' AND b.field_quality = 'OBSERVED'
             AND EXISTS (
                 SELECT 1 FROM stock.source_captures c WHERE c.capture_id = b.source_capture_id
                   AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
             )
            WHERE e.t0_session = ANY(%s::date[]) AND e.currently_confirmed
            ORDER BY e.t0_session, e.limit_event_id
            """,
            (due, due, stock_basic_capture_id, cutoff, sorted(birth_days)),
        )
        events = cursor.fetchall()
        if not events:
            return 0
        scope = sorted(
            {
                symbol
                for _, symbol, _, _, current, state in events
                if current == symbol and state == "CONTINUOUS"
            }
        )
        start = min(birth_days)
        cursor.execute(
            """
            SELECT r.* FROM stock.source_raw_daily r
            JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
            WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date BETWEEN %s AND %s
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
            ORDER BY r.source_symbol, r.session_date
            """,
            (scope, start, due, cutoff),
        )
        columns = [col.name for col in cursor.description]
        prices: dict[str, list[dict[str, Any]]] = {}
        for row in cursor.fetchall():
            price = dict(zip(columns, row, strict=True))
            prices.setdefault(price["source_symbol"], []).append(price)
        cursor.execute(
            """
            SELECT e.limit_event_id, limits.target_session, limits.close_limit_up
            FROM stock.limit_research_event e
            JOIN stock.source_baostock_stock_basic b
              ON b.source_symbol = e.source_symbol AND b.source_capture_id = %s
             AND b.ipo_date = e.listing_start
             AND b.security_type = 'STOCK' AND b.field_quality = 'OBSERVED'
            JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
             AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
            JOIN stock.source_price_limit_day_facts limits
              ON limits.source_symbol = e.source_symbol
             AND limits.target_session > e.t0_session AND limits.target_session <= %s
             AND (b.out_date IS NULL OR limits.target_session < b.out_date)
            JOIN stock.source_raw_daily raw
              ON raw.source_symbol = limits.source_symbol AND raw.session_date = limits.target_session
             AND raw.raw_source_capture_id = limits.source_capture_id
            JOIN stock.source_captures raw_capture
              ON raw_capture.capture_id = raw.raw_source_capture_id
             AND raw_capture.provider = 'BAOSTOCK' AND raw_capture.range_end_session <= %s
            WHERE e.limit_event_id = ANY(%s::bigint[])
            """,
            (stock_basic_capture_id, cutoff, due, cutoff, [row[0] for row in events]),
        )
        relimit: dict[int, dict[date, str]] = {}
        for event_id, day, flag in cursor.fetchall():
            relimit.setdefault(event_id, {})[day] = flag
        cursor.execute(
            """
            SELECT i.session_date, MIN(i.close_points)
            FROM stock.source_market_index_daily i
            JOIN stock.source_captures c ON c.capture_id = i.source_capture_id
            WHERE i.source_symbol = %s AND i.official_code = %s
              AND i.session_date = ANY(%s::date[]) AND c.provider = 'BAOSTOCK'
              AND c.range_end_session <= %s
              AND i.price_quality = 'OBSERVED' AND i.bar_status = 'TARGET_PRESENT'
              AND i.price_coordinate = 'RAW_UNADJUSTED' AND i.price_unit = 'INDEX_POINT'
              AND i.close_points > 0
            GROUP BY i.session_date HAVING COUNT(DISTINCT i.close_points) = 1
            """,
            (
                benchmark.get("source_symbol"),
                benchmark.get("official_code"),
                sorted({due, *birth_days}),
                cutoff,
            ),
        )
        index_points = dict(cursor.fetchall())
        cursor.execute(
            """
            SELECT DISTINCT o.source_symbol, b.t0_session, b.benchmark_ref_id,
                   b.benchmark_return_num, b.benchmark_return_den
            FROM stock.formal_forward_benchmarks b
            JOIN stock.formal_research_observations o
              ON b.target_key = 'OBS:' || o.id::text AND o.t0_session = b.t0_session
            JOIN unnest(%s::date[], %s::smallint[]) AS matching(birth, horizon)
              ON matching.birth = b.t0_session
            WHERE o.entity_type = 'STOCK' AND o.source_symbol = ANY(%s::text[])
              AND b.t0_session = ANY(%s::date[]) AND b.endpoint_session = %s
              AND b.benchmark_kind = 'PRIMARY_INDUSTRY' AND b.outcome_quality = 'OBSERVED'
              AND b.estimated_member_count = 0 AND b.horizon = matching.horizon
              AND o.entity_id = o.source_symbol
              AND b.basket_member_count > 0 AND b.evaluable_member_count = b.basket_member_count
              AND b.benchmark_return_num IS NOT NULL AND b.benchmark_return_den > 0
              AND NOT EXISTS (
                  SELECT 1 FROM stock.formal_forward_benchmark_members member
                  JOIN stock.source_raw_daily quote ON quote.source_symbol = member.source_symbol
                   AND quote.session_date BETWEEN member.t0_session AND b.endpoint_session
                  JOIN stock.source_captures capture ON capture.capture_id = quote.qfq_source_capture_id
                   AND capture.provider = 'BAOSTOCK' AND capture.range_end_session <= %s
                  WHERE member.t0_session = b.t0_session
                    AND member.benchmark_kind = b.benchmark_kind
                    AND member.benchmark_ref_id = b.benchmark_ref_id
                    AND GREATEST(member.updated_at, quote.qfq_observed_completed_at,
                                 quote.raw_observed_completed_at) > b.updated_at
              )
            """,
            (
                list(birth_days),
                list(birth_days.values()),
                sorted({row[1] for row in events}),
                sorted(birth_days),
                due,
                cutoff,
            ),
        )
        saved_industry = cursor.fetchall()
        cursor.execute(
            """
            SELECT o.source_symbol, o.t0_session, f.terminal_value_numerator, f.terminal_value_denominator,
                   r.qfq_close, r.qfq_source_capture_id, o.t0_qfq_coordinate_id,
                   o.t0_p0_numerator, o.t0_p0_denominator
            FROM stock.formal_forward_target_outcomes f
            JOIN stock.formal_research_observations o ON o.id = f.observation_id
            JOIN stock.limit_research_event e ON e.source_symbol = o.source_symbol
              AND e.t0_session = o.t0_session AND e.currently_confirmed
            JOIN stock.source_baostock_stock_basic b
              ON b.source_symbol = e.source_symbol AND b.ipo_date = e.listing_start
             AND b.source_capture_id = %s AND b.field_quality = 'OBSERVED'
             AND b.security_type = 'STOCK' AND b.out_date <= f.endpoint_session
            JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
            JOIN stock.source_raw_daily r ON r.source_symbol = e.source_symbol AND r.session_date = e.t0_session
             AND r.qfq_close_quality = 'OBSERVED' AND r.qfq_close > 0 AND r.qfq_bar_status = 'TARGET_PRESENT'
             AND r.qfq_tradestatus_quality = 'OBSERVED' AND r.qfq_tradestatus_value = '1'
            JOIN stock.source_captures quote ON quote.capture_id = r.qfq_source_capture_id
             AND quote.provider = 'BAOSTOCK' AND quote.range_end_session <= %s
            WHERE e.limit_event_id = ANY(%s::bigint[]) AND f.endpoint_session <= %s
              AND o.entity_type = 'STOCK' AND f.terminal_value_quality = 'OBSERVED'
              AND f.outcome_quality = 'OBSERVED' AND f.target_return_denominator > 0
              AND f.terminal_value_numerator >= 0 AND f.terminal_value_denominator > 0
            """,
            (stock_basic_capture_id, cutoff, cutoff, [row[0] for row in events], due),
        )
        terminal_candidates: dict[tuple[str, date], set[Fraction]] = {}
        for (
            symbol,
            t0,
            numerator,
            denominator,
            close,
            price_capture,
            frozen_coordinate,
            p0_num,
            p0_den,
        ) in cursor.fetchall():
            terminal_value = Fraction(numerator) / Fraction(denominator)
            p0 = Fraction(close)
            same_basis = (
                frozen_coordinate
                in {
                    f"BAOSTOCK_QFQ_CAPTURE:{price_capture}",
                    f"BAOSTOCK_QFQ:{price_capture}",
                }
                and p0_num is not None
                and p0_den is not None
                and p0_den > 0
                and p0 == Fraction(p0_num) / Fraction(p0_den)
            )
            outcome = evaluate_delisting_terminal_return(
                t0_close=p0,
                terminal_value=terminal_value,
                terminal_evidence_verified=terminal_value == 0 or same_basis,
            )
            if outcome["quality"] == "OBSERVED":
                terminal_candidates.setdefault((symbol, t0), set()).add(
                    outcome["return_value"]
                )
        terminal_returns = {
            key: _decimal_fraction(next(iter(values)))
            for key, values in terminal_candidates.items()
            if len(values) == 1
        }
        sector_comparisons = (
            _read_fixed_industry_returns(
                cursor,
                symbols=sorted({row[1] for row in events}),
                birth_days=sorted(birth_days),
                sessions=sessions,
                due=due,
                cutoff=cutoff,
                stock_basic_capture_id=stock_basic_capture_id,
                saved_industry=saved_industry,
            )
            if stock_basic_capture_id is not None
            else {}
        )

        inserts = []
        for event_id, symbol, t0, capture, current, state in events:
            horizon = birth_days[t0]
            continuous = current == symbol and state == "CONTINUOUS"
            result = calculate_limit_outcome(
                sessions=sessions[index - horizon : index + 1],
                rows=[
                    row for row in prices.get(symbol, ()) if row["session_date"] >= t0
                ]
                if continuous
                else [],
                relimit_by_session=relimit.get(event_id, {}),
                horizon=horizon,
                due_session=due,
                source_capture_id=capture,
            )
            quality = result["metric_qualities"]
            issues = {
                key: value for key, value in result["metric_reasons"].items() if value
            }
            if result["endpoint_reason"]:
                issues["endpoint"] = result["endpoint_reason"]
            if not continuous:
                issues["identity"] = state or "UNKNOWN"
            exact_count = result["relimit_count"]
            end_return = _decimal_fraction(result["end_return"])
            endpoint_kind = result["endpoint_kind"]
            endpoint_quality = result["endpoint_quality"]
            terminal_return = terminal_returns.get((symbol, t0))
            if endpoint_kind != "ACTUAL_CLOSE" and terminal_return is not None:
                end_return = terminal_return
                endpoint_kind = "VERIFIED_TERMINAL_VALUE"
                endpoint_quality = "OBSERVED"
                issues.pop("endpoint", None)
            actual_return = end_return if endpoint_kind == "ACTUAL_CLOSE" else None
            market_return = (
                index_points[due] / index_points[t0] - 1
                if due in index_points and t0 in index_points
                else None
            )
            market_excess = (
                actual_return - market_return
                if actual_return is not None and market_return is not None
                else None
            )
            if market_return is None:
                issues["market"] = (
                    "MARKET_ENDPOINT_UNAVAILABLE"
                    if benchmark
                    else "MARKET_BENCHMARK_UNCONFIGURED"
                )
            sector_ref, sector_return = sector_comparisons.get(
                (symbol, t0), (None, None)
            )
            sector_excess = (
                actual_return - sector_return
                if actual_return is not None and sector_return is not None
                else None
            )
            if sector_return is None:
                issues["sector"] = "FROZEN_PRIMARY_INDUSTRY_OUTCOME_UNAVAILABLE"
            inserts.append(
                (
                    event_id,
                    horizon,
                    due,
                    end_return,
                    endpoint_kind,
                    endpoint_quality,
                    result["quote_age_sessions"]
                    if endpoint_kind == "SUSPENSION_ESTIMATE"
                    else None,
                    state or "UNKNOWN",
                    _decimal_fraction(result["mfe"]),
                    _decimal_fraction(result["mae"]),
                    _decimal_fraction(result["mdd"]),
                    result["peak_age"],
                    quality["mfe"],
                    quality["mae"],
                    quality["mdd"],
                    quality["peak_age"],
                    exact_count,
                    result["relimit_count_lower_bound"],
                    result["ever_relimit"],
                    "OBSERVED"
                    if exact_count is not None
                    else "PARTIAL"
                    if result["relimit_count_lower_bound"]
                    else "UNKNOWN",
                    dumps(issues) if issues else None,
                    market_return,
                    market_excess,
                    benchmark.get("source_symbol"),
                    "NON_PIT" if market_return is not None else "UNKNOWN",
                    sector_ref,
                    sector_return,
                    sector_excess,
                    "NON_PIT" if sector_return is not None else "UNKNOWN",
                )
            )
        cursor.executemany(
            """
            INSERT INTO stock.limit_research_outcome AS prior
                (limit_event_id, horizon, due_session, end_return, endpoint_kind,
                 endpoint_quality, quote_age_sessions, identity_quality, mfe, mae, mdd, peak_age,
                 mfe_quality, mae_quality, mdd_quality, peak_age_quality,
                 relimit_count, relimit_count_lower_bound, ever_relimit, relimit_quality,
                 metric_issues, market_return, market_excess, market_benchmark_symbol,
                 market_quality, sector_benchmark_ref, sector_return, sector_excess,
                 sector_quality, computed_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (limit_event_id, horizon) DO UPDATE SET
                due_session = EXCLUDED.due_session, end_return = EXCLUDED.end_return,
                endpoint_kind = EXCLUDED.endpoint_kind, endpoint_quality = EXCLUDED.endpoint_quality,
                quote_age_sessions = EXCLUDED.quote_age_sessions,
                identity_quality = EXCLUDED.identity_quality, mfe = EXCLUDED.mfe, mae = EXCLUDED.mae,
                mdd = EXCLUDED.mdd, peak_age = EXCLUDED.peak_age, mfe_quality = EXCLUDED.mfe_quality,
                mae_quality = EXCLUDED.mae_quality, mdd_quality = EXCLUDED.mdd_quality,
                peak_age_quality = EXCLUDED.peak_age_quality, relimit_count = EXCLUDED.relimit_count,
                relimit_count_lower_bound = EXCLUDED.relimit_count_lower_bound,
                ever_relimit = EXCLUDED.ever_relimit, relimit_quality = EXCLUDED.relimit_quality,
                market_return = EXCLUDED.market_return, market_excess = EXCLUDED.market_excess,
                market_benchmark_symbol = EXCLUDED.market_benchmark_symbol, market_quality = EXCLUDED.market_quality,
                sector_benchmark_ref = EXCLUDED.sector_benchmark_ref, sector_return = EXCLUDED.sector_return,
                sector_excess = EXCLUDED.sector_excess, sector_quality = EXCLUDED.sector_quality,
                metric_issues = EXCLUDED.metric_issues, computed_at = EXCLUDED.computed_at,
                invalidated_at = NULL
            WHERE prior.invalidated_at IS NOT NULL OR ROW(
                prior.due_session, prior.end_return, prior.endpoint_kind, prior.endpoint_quality,
                prior.quote_age_sessions, prior.identity_quality, prior.mfe, prior.mae,
                prior.mdd, prior.peak_age, prior.mfe_quality, prior.mae_quality,
                prior.mdd_quality, prior.peak_age_quality, prior.relimit_count, prior.relimit_count_lower_bound,
                prior.ever_relimit, prior.relimit_quality, prior.metric_issues, prior.market_return,
                prior.market_excess, prior.market_benchmark_symbol, prior.market_quality, prior.sector_benchmark_ref,
                prior.sector_return, prior.sector_excess, prior.sector_quality
            ) IS DISTINCT FROM ROW(
                EXCLUDED.due_session, EXCLUDED.end_return, EXCLUDED.endpoint_kind, EXCLUDED.endpoint_quality,
                EXCLUDED.quote_age_sessions, EXCLUDED.identity_quality, EXCLUDED.mfe, EXCLUDED.mae,
                EXCLUDED.mdd, EXCLUDED.peak_age, EXCLUDED.mfe_quality, EXCLUDED.mae_quality,
                EXCLUDED.mdd_quality, EXCLUDED.peak_age_quality, EXCLUDED.relimit_count, EXCLUDED.relimit_count_lower_bound,
                EXCLUDED.ever_relimit, EXCLUDED.relimit_quality, EXCLUDED.metric_issues, EXCLUDED.market_return,
                EXCLUDED.market_excess, EXCLUDED.market_benchmark_symbol, EXCLUDED.market_quality, EXCLUDED.sector_benchmark_ref,
                EXCLUDED.sector_return, EXCLUDED.sector_excess, EXCLUDED.sector_quality
            )
            """,
            inserts,
        )

    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT outcome.limit_event_id, outcome.horizon, outcome.due_session,
                   outcome.end_return, outcome.endpoint_kind, outcome.endpoint_quality,
                   outcome.quote_age_sessions, outcome.identity_quality, outcome.mfe,
                   outcome.mae, outcome.mdd, outcome.peak_age, outcome.mfe_quality,
                   outcome.mae_quality, outcome.mdd_quality, outcome.peak_age_quality,
                   outcome.relimit_count, outcome.relimit_count_lower_bound,
                   outcome.ever_relimit, outcome.relimit_quality, outcome.metric_issues,
                   outcome.market_return, outcome.market_excess, outcome.market_benchmark_symbol,
                   outcome.market_quality, outcome.sector_benchmark_ref, outcome.sector_return,
                   outcome.sector_excess, outcome.sector_quality, outcome.invalidated_at
            FROM stock.limit_research_outcome outcome
            JOIN stock.limit_research_event event USING (limit_event_id)
            JOIN stock.limit_research_coverage_day coverage ON coverage.trade_date = event.t0_session
              AND NOT coverage.needs_refresh
            WHERE event.currently_confirmed AND event.t0_session = ANY(%s::date[])
              AND outcome.due_session = %s
            """,
            (sorted(birth_days), due),
        )
        readback = {row[:3]: row[3:] for row in cursor.fetchall()}
    expected = {
        row[:3]: (
            *row[3:20],
            loads(row[20]) if row[20] is not None else None,
            *row[21:],
            None,
        )
        for row in inserts
    }
    if readback != expected:
        raise RuntimeError("涨停期限结果独立读回与应到期业务键或实际指标不一致")
    return len(readback)


def _observed_return(
    prices: Mapping[date, Mapping[str, Any]],
    symbol: str,
    start: date | None,
    end: date,
    *,
    sessions: Sequence[date],
) -> tuple[Decimal | None, str]:
    if start is None:
        return None, "UNKNOWN"
    base = prices.get(start)
    current = prices.get(end)
    base_close, _, _ = _qfq_row_metric_field(base, "close")
    current_close, _, _ = _qfq_row_metric_field(current, "close")
    base_coordinate = _row_qfq_coordinate_id(base, symbol=symbol)
    current_coordinate = _row_qfq_coordinate_id(current, symbol=symbol)
    if base_close is None or current_close is None:
        return None, "UNKNOWN"
    if not (
        (base_coordinate is not None and base_coordinate == current_coordinate)
        or qfq_series_economically_comparable(
            prices, start, end, official_sessions=sessions
        )
    ):
        return None, "UNKNOWN"
    return _decimal_fraction(current_close / base_close - 1), "NON_PIT"


def _read_observation_prices(
    cursor: Any, *, symbols: Sequence[str], sessions: Sequence[date], cutoff: date
) -> dict[str, dict[date, dict[str, Any]]]:
    cursor.execute(
        """
        SELECT r.* FROM stock.source_raw_daily r
        JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
        WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date = ANY(%s::date[])
          AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
        """,
        (list(symbols), list(sessions), cutoff),
    )
    columns = [column.name for column in cursor.description]
    prices: dict[str, dict[date, dict[str, Any]]] = {}
    for row in cursor.fetchall():
        record = dict(zip(columns, row, strict=True))
        prices.setdefault(record["source_symbol"], {})[record["session_date"]] = record
    return prices


def refresh_limit_radar_changes(cursor: Any, *, session: date) -> None:
    """读取现役 Radar 的真实风险变化及主跟踪段失效，替换本日对应标签。"""
    cursor.execute(
        """
        WITH changes AS (
            SELECT r.source_symbol,
                   CASE WHEN r.event_type = 'INVALIDATED'
                        THEN 'PRIMARY_EPISODE_INVALIDATED' ELSE r.event_type END AS kind
            FROM stock.stock_radar_day_events r
            JOIN stock.stock_risk_day_facts f USING (source_symbol, target_session)
            WHERE r.target_session = %s AND (
                r.event_type IN ('RISK_WORSENED', 'RISK_IMPROVED')
                OR (r.event_type = 'INVALIDATED' AND r.episode_id = f.selected_episode_id
                    AND f.invalidated_value IS TRUE AND f.invalidated_quality = 'OBSERVED')
            )
        ), replacement AS (
            SELECT s.source_symbol, ARRAY(
                SELECT item FROM unnest(s.change_kinds) AS current(item)
                WHERE item NOT IN ('RISK_WORSENED', 'RISK_IMPROVED', 'PRIMARY_EPISODE_INVALIDATED')
            ) || ARRAY(
                SELECT DISTINCT kind FROM changes WHERE changes.source_symbol = s.source_symbol
                ORDER BY kind
            ) AS change_kinds
            FROM stock.limit_stock_day s WHERE s.trade_date = %s
        )
        UPDATE stock.limit_stock_day s
        SET change_kinds = replacement.change_kinds, computed_at = CURRENT_TIMESTAMP
        FROM replacement WHERE s.trade_date = %s AND s.source_symbol = replacement.source_symbol
          AND s.change_kinds IS DISTINCT FROM replacement.change_kinds
        """,
        (session, session, session),
    )


def refresh_limit_rps_changes(cursor: Any, *, session: date) -> None:
    """复用现役相对排名变化，同股跨板重复关系只记一次。"""
    cursor.execute(
        """
        WITH changes AS (
            SELECT DISTINCT f.source_symbol,
                   CASE metric.state WHEN 'IMPROVED' THEN 'RPS_IMPROVE'
                                     WHEN 'WORSENED' THEN 'RPS_WEAKEN' END AS kind
            FROM stock.source_rps_pulse_t0_change_facts f
            JOIN stock.limit_stock_day s ON s.trade_date = f.target_session
                 AND s.source_symbol = f.source_symbol AND s.previous_session = f.previous_session
            CROSS JOIN LATERAL (VALUES (f.rps5_change_state), (f.rps20_change_state)) metric(state)
            WHERE f.target_session = %s AND metric.state IN ('IMPROVED', 'WORSENED')
        ), replacement AS (
            SELECT s.source_symbol, ARRAY(
                SELECT DISTINCT kind
                FROM unnest(s.change_kinds || ARRAY(
                    SELECT c.kind FROM changes c WHERE c.source_symbol = s.source_symbol
                )) AS detail(kind)
                WHERE kind NOT IN ('RPS_IMPROVE', 'RPS_WEAKEN')
                   OR EXISTS (
                       SELECT 1 FROM changes c
                       WHERE c.source_symbol = s.source_symbol AND c.kind = detail.kind
                   )
                ORDER BY kind
            ) AS change_kinds
            FROM stock.limit_stock_day s WHERE s.trade_date = %s
        )
        UPDATE stock.limit_stock_day s
        SET change_kinds = r.change_kinds, computed_at = CURRENT_TIMESTAMP
        FROM replacement r WHERE s.trade_date = %s AND s.source_symbol = r.source_symbol
          AND NOT (s.change_kinds <@ r.change_kinds AND r.change_kinds <@ s.change_kinds)
        """,
        (session, session, session),
    )


def refresh_limit_structure_changes(
    cursor: Any, *, session: date, symbols: Sequence[str] | None = None
) -> None:
    """从相邻可比D1同锚观察提取已证变化，替换当日结构标签。"""
    cursor.execute(
        """
        WITH scope AS (SELECT %s::date AS day, %s::text[] AS symbols),
        transitions AS (
            SELECT s.source_symbol, cur.anchor_id,
                   cur.is_active,
                   CASE cur.state WHEN 'BROKEN' THEN 'STRUCTURE_BREAK'
                       WHEN 'RECLAIMED' THEN 'RECOVERY'
                       WHEN 'HELD_CONFIRMED' THEN 'RECOVERY'
                       WHEN 'RETESTING' THEN 'PULLBACK' END AS kind
            FROM stock.limit_stock_day s
            CROSS JOIN scope
            JOIN stock.source_d1_anchor_day_observations cur
              ON cur.source_symbol = s.source_symbol AND cur.target_session = s.trade_date
            JOIN stock.source_d1_anchor_day_observations prior
              ON prior.anchor_id = cur.anchor_id AND prior.target_session = s.previous_session
            WHERE s.trade_date = scope.day AND cur.state <> prior.state
              AND (scope.symbols IS NULL OR s.source_symbol = ANY(scope.symbols))
              AND (
                  cur.state IN ('BROKEN', 'RECLAIMED', 'RETESTING')
                  OR (cur.state = 'HELD_CONFIRMED' AND prior.state = 'RETESTING')
              )
              AND cur.comparability_status = 'COMPARABLE'
              AND prior.comparability_status = 'COMPARABLE'
              AND cur.quality = 'OBSERVED' AND prior.quality = 'OBSERVED'
        ), member_proofs AS (
            SELECT m.limit_event_id, m.current_symbol, proof.anchor_id, proof.pullback_session
            FROM stock.limit_event_observation m
            CROSS JOIN scope
            JOIN stock.limit_research_event e USING (limit_event_id)
            LEFT JOIN LATERAL (
                SELECT t.anchor_id, pull.target_session AS pullback_session
                FROM transitions t
                JOIN stock.source_d1_anchor_day_observations pull
                  ON pull.anchor_id = t.anchor_id AND pull.state = 'RETESTING'
                JOIN stock.limit_event_observation at_pull
                  ON at_pull.limit_event_id = m.limit_event_id AND at_pull.trade_date = pull.target_session
                 AND at_pull.current_symbol = m.current_symbol AND at_pull.identity_state = 'CONTINUOUS'
                WHERE t.source_symbol = m.current_symbol AND t.kind = 'RECOVERY' AND t.is_active
                  AND m.identity_state = 'CONTINUOUS'
                  AND pull.quality = 'OBSERVED' AND pull.comparability_status = 'COMPARABLE'
                  AND pull.target_session > e.t0_session AND pull.target_session < m.trade_date
                  AND (
                      SELECT COUNT(DISTINCT path_member.age)
                      FROM stock.limit_event_observation path_member
                      JOIN stock.limit_tracking_day tracking ON tracking.trade_date = path_member.trade_date
                      JOIN stock.source_d1_anchor_day_observations path
                        ON path.anchor_id = t.anchor_id AND path.target_session = path_member.trade_date
                      WHERE path_member.limit_event_id = m.limit_event_id
                        AND path_member.trade_date BETWEEN pull.target_session AND m.trade_date
                        AND path_member.age BETWEEN at_pull.age AND m.age
                        AND path_member.current_symbol = m.current_symbol
                        AND path_member.identity_state = 'CONTINUOUS'
                        AND (NOT tracking.needs_refresh OR tracking.trade_date = m.trade_date)
                        AND path.quality = 'OBSERVED' AND path.comparability_status = 'COMPARABLE'
                        AND path.state <> 'BROKEN' AND path.is_active
                  ) = m.age - at_pull.age + 1
                ORDER BY pull.target_session DESC, t.anchor_id LIMIT 1
            ) proof ON TRUE
            WHERE m.trade_date = scope.day
              AND (scope.symbols IS NULL OR m.current_symbol = ANY(scope.symbols))
        ), saved_proofs AS (
            UPDATE stock.limit_event_observation m
               SET restart_anchor_id = p.anchor_id, restart_pullback_session = p.pullback_session
              FROM member_proofs p
             WHERE m.limit_event_id = p.limit_event_id AND m.trade_date = (SELECT day FROM scope)
               AND ROW(m.restart_anchor_id, m.restart_pullback_session)
                   IS DISTINCT FROM ROW(p.anchor_id, p.pullback_session)
            RETURNING m.current_symbol
        ), changes AS (
            SELECT source_symbol, kind FROM transitions
            UNION
            SELECT current_symbol, 'RESTART_CANDIDATE'
            FROM member_proofs WHERE anchor_id IS NOT NULL
            UNION
            SELECT s.source_symbol, 'PLATFORM_BREAKOUT'
            FROM stock.limit_stock_day s CROSS JOIN scope
            WHERE s.trade_date = scope.day
              AND (scope.symbols IS NULL OR s.source_symbol = ANY(scope.symbols))
              AND EXISTS (
                  SELECT 1 FROM stock.source_d1_structure_day_facts d
                  WHERE d.source_symbol = s.source_symbol AND d.target_session = s.trade_date
                    AND d.structure_type = 'BREAKOUT_PLATFORM'
                    AND d.generation_state = 'GENERATED' AND d.anchor_created_session = s.trade_date
              )
        ), replacement AS (
        SELECT s.source_symbol, ARRAY(
            SELECT unnest(s.change_kinds) EXCEPT
            SELECT unnest(ARRAY[
                'STRUCTURE_BREAK', 'RECOVERY', 'PULLBACK', 'RESTART_CANDIDATE', 'PLATFORM_BREAKOUT'
            ])
        ) || ARRAY(SELECT kind FROM changes WHERE source_symbol = s.source_symbol ORDER BY kind) AS change_kinds
        FROM scope
        JOIN stock.limit_stock_day s ON s.trade_date = scope.day
        WHERE s.trade_date = scope.day
          AND (scope.symbols IS NULL OR s.source_symbol = ANY(scope.symbols))
        )
        UPDATE stock.limit_stock_day s
        SET change_kinds = r.change_kinds, computed_at = CURRENT_TIMESTAMP
        FROM scope, replacement r
        WHERE s.trade_date = scope.day AND s.source_symbol = r.source_symbol
          AND (
              NOT (s.change_kinds <@ r.change_kinds AND r.change_kinds <@ s.change_kinds)
              OR EXISTS (SELECT 1 FROM saved_proofs p WHERE p.current_symbol = s.source_symbol)
          )
        """,
        (session, list(symbols) if symbols is not None else None),
    )


def refresh_limit_structure_dependencies(
    cursor: Any, *, changes: Sequence[tuple[date, str, int]], cutoff: date
) -> None:
    """按实际改动锚及会话更新同日、相邻日和依赖经过该日的恢复证明。"""
    if not changes:
        return
    days, symbols, anchors = map(list, zip(*changes, strict=True))
    cursor.execute(
        """
        WITH changed AS (
            SELECT * FROM unnest(%s::date[], %s::text[], %s::bigint[])
                AS k(day, source_symbol, anchor_id)
        ), affected AS (
            SELECT s.trade_date, s.source_symbol
            FROM changed k
            JOIN stock.limit_stock_day s ON s.source_symbol = k.source_symbol
              AND k.day IN (s.trade_date, s.previous_session)
            UNION
            SELECT m.trade_date, m.current_symbol
            FROM changed k
            JOIN stock.limit_event_observation m ON m.current_symbol = k.source_symbol
              AND m.trade_date > k.day AND m.identity_state = 'CONTINUOUS'
            JOIN stock.limit_research_event e USING (limit_event_id)
            WHERE e.t0_session < k.day
              AND (
                  (m.restart_anchor_id = k.anchor_id AND m.restart_pullback_session <= k.day)
                  OR EXISTS (
                      SELECT 1 FROM stock.source_d1_anchor_day_observations cur
                      WHERE cur.anchor_id = k.anchor_id AND cur.target_session = m.trade_date
                        AND cur.state IN ('RECLAIMED', 'HELD_CONFIRMED')
                  )
              )
        )
        SELECT a.trade_date, ARRAY_AGG(a.source_symbol ORDER BY a.source_symbol)
        FROM affected a JOIN stock.limit_tracking_day d USING (trade_date)
        WHERE a.trade_date <= %s AND NOT d.needs_refresh
        GROUP BY a.trade_date ORDER BY a.trade_date
        """,
        (days, symbols, anchors, cutoff),
    )
    for day, changed_symbols in cursor.fetchall():
        refresh_limit_structure_changes(cursor, session=day, symbols=changed_symbols)


def persist_limit_stock_day(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    session: date,
    cutoff: date,
    stock_basic_capture_id: int | None,
) -> None:
    """生成一个观察日的活动关系和共享个股日事实。"""
    expected_members, expected_stocks = _write_limit_stock_day(
        config,
        sessions=sessions,
        session=session,
        cutoff=cutoff,
        stock_basic_capture_id=stock_basic_capture_id,
    )
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT limit_event_id, current_symbol, age, identity_state
            FROM stock.limit_event_observation WHERE trade_date = %s
            """,
            (session,),
        )
        actual_members = set(cursor.fetchall())
        cursor.execute(
            """
            SELECT source_symbol, latest_t0_event_id, active_event_count
            FROM stock.limit_stock_day WHERE trade_date = %s
            """,
            (session,),
        )
        actual_stocks = set(cursor.fetchall())
    if actual_members != expected_members or actual_stocks != expected_stocks:
        raise RuntimeError("涨停活动成员或共享个股观察的独立读回不一致")


def _write_limit_stock_day(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    session: date,
    cutoff: date,
    stock_basic_capture_id: int | None,
) -> tuple[set[tuple[int, str | None, int, str]], set[tuple[str, int, int]]]:
    index = sessions.index(session)
    window = sessions[max(0, index - ACTIVE_SESSION_COUNT) : index + 1]
    previous = sessions[index - 1] if index else None
    with _transaction(config, write=True) as (_, cursor, _):
        cursor.execute(
            """
            SELECT e.limit_event_id, e.source_symbol, e.t0_session, e.listing_start,
                   b.market, b.board, b.security_type, b.ipo_date, b.out_date, b.field_quality
            FROM stock.limit_research_event e
            LEFT JOIN (
                SELECT b.* FROM stock.source_baostock_stock_basic b
                JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
                WHERE c.capture_id = %s AND c.provider = 'BAOSTOCK'
                  AND c.range_end_session <= %s
            ) b ON b.source_symbol = e.source_symbol
            JOIN stock.limit_research_coverage_day coverage ON coverage.trade_date = e.t0_session
              AND NOT coverage.needs_refresh
            WHERE e.t0_session = ANY(%s::date[]) AND e.currently_confirmed
            ORDER BY e.t0_session, e.limit_event_id
            """,
            (stock_basic_capture_id, cutoff, list(window)),
        )
        births = []
        identity = {}
        listing_starts = {}
        for row in cursor.fetchall():
            (
                event_id,
                symbol,
                t0,
                listing_start,
                market,
                board,
                kind,
                ipo,
                out,
                quality,
            ) = row
            births.append(ActiveBirth(event_id, symbol, t0))
            status, _, _ = classify_code_level_stock_identity(
                symbol=symbol,
                market=market,
                board=board,
                basic=(kind, ipo, out, quality),
                target_session=session,
            )
            if (
                status == "ELIGIBLE"
                and listing_start is not None
                and ipo == listing_start
            ):
                identity[event_id] = IdentityAtObservation(symbol, "CONTINUOUS")
                listing_starts[symbol] = listing_start
            elif quality == "OBSERVED" and (
                (ipo is not None and ipo > t0)
                or (out is not None and t0 < out <= session)
            ):
                identity[event_id] = IdentityAtObservation(None, "DISCONTINUOUS")
        active, unresolved = active_limit_memberships(
            sessions=window, as_of=session, births=births, identity=identity
        )
        cursor.execute(
            """
            INSERT INTO stock.limit_tracking_day
                (trade_date, window_start, observed_sessions, active_stock_count,
                 unresolved_event_count, computed_at, needs_refresh)
            SELECT %s, %s, COUNT(*), %s, %s, CURRENT_TIMESTAMP, TRUE
            FROM stock.limit_research_coverage_day
            WHERE trade_date = ANY(%s::date[]) AND assessment_status = 'COMPLETE'
              AND NOT needs_refresh
            ON CONFLICT (trade_date) DO UPDATE SET
                window_start = EXCLUDED.window_start, observed_sessions = EXCLUDED.observed_sessions,
                active_stock_count = EXCLUDED.active_stock_count,
                unresolved_event_count = EXCLUDED.unresolved_event_count,
                computed_at = EXCLUDED.computed_at,
                needs_refresh = TRUE
            """,
            (session, window[0], len(active), len(unresolved), list(window)),
        )
        cursor.execute(
            "DELETE FROM stock.limit_stock_day WHERE trade_date = %s", (session,)
        )
        cursor.execute(
            "DELETE FROM stock.limit_event_observation WHERE trade_date = %s",
            (session,),
        )
        memberships = {
            (item.birth.event_id, item.current_symbol, item.age, item.identity_state)
            for item in [
                *unresolved,
                *(item for group in active.values() for item in group),
            ]
        }
        if memberships:
            cursor.executemany(
                """
                INSERT INTO stock.limit_event_observation
                    (limit_event_id, trade_date, current_symbol, age, identity_state)
                VALUES (%s, %s, %s, %s, %s)
                """,
                [
                    (event_id, session, symbol, age, identity_state)
                    for event_id, symbol, age, identity_state in memberships
                ],
            )
        if not active:
            return memberships, set()
        needed_days = (
            (previous, *window) if previous and previous not in window else window
        )
        prices = _read_observation_prices(
            cursor, symbols=sorted(active), sessions=needed_days, cutoff=cutoff
        )
        cursor.execute(
            """
            SELECT limits.source_symbol, limits.close_limit_up, limits.close_limit_down,
                   limits.touched_limit_up
            FROM stock.source_price_limit_day_facts limits
            JOIN stock.source_raw_daily raw ON raw.source_symbol = limits.source_symbol
                AND raw.session_date = limits.target_session
                AND raw.raw_source_capture_id = limits.source_capture_id
            JOIN stock.source_captures capture ON capture.capture_id = raw.raw_source_capture_id
                AND capture.provider = 'BAOSTOCK' AND capture.range_end_session <= %s
            WHERE limits.target_session = %s AND limits.source_symbol = ANY(%s::text[])
            """,
            (cutoff, session, sorted(active)),
        )
        limits = {
            symbol: (up, down, touch) for symbol, up, down, touch in cursor.fetchall()
        }
        rows = []
        for symbol, events in active.items():
            first, latest = events[0], events[-1]
            # 昨日必须在已证上市段内，不能跨上市边界计算。
            listing_start = listing_starts.get(symbol)
            prior = (
                previous
                if previous and listing_start and listing_start <= previous
                else None
            )
            symbol_prices = prices.get(symbol, {})
            day_return = _observed_return(
                symbol_prices, symbol, prior, session, sessions=needed_days
            )
            latest_return = _observed_return(
                symbol_prices, symbol, latest.birth.t0, session, sessions=needed_days
            )
            up, down, touched = limits.get(symbol, ("UNKNOWN", "UNKNOWN", "UNKNOWN"))
            changes = []
            if latest.age == 0:
                changes.append("RE_LIMIT" if first.age > 0 else "NEW_LIMIT")
            elif up == "TRUE":
                changes.append("RE_LIMIT")
            if up == "FALSE" and touched == "TRUE":
                changes.append("TOUCH_NOT_CLOSE")
            if down == "TRUE":
                changes.append("LIMIT_DOWN")
            rows.append(
                (
                    symbol,
                    session,
                    prior,
                    latest.birth.event_id,
                    first.birth.t0,
                    latest.birth.t0,
                    len(events),
                    latest.age,
                    first.age,
                    *day_return,
                    *latest_return,
                    up,
                    down,
                    touched,
                    changes,
                )
            )
        cursor.executemany(
            """
            INSERT INTO stock.limit_stock_day
                (source_symbol, trade_date, previous_session, latest_t0_event_id, earliest_active_t0_session,
                 latest_t0_session, active_event_count, age_latest, age_oldest, day_return,
                 day_return_quality, latest_t0_return, latest_t0_return_quality,
                 close_limit_up, close_limit_down, touched_limit_up, change_kinds, computed_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
            """,
            rows,
        )

        refresh_limit_structure_changes(cursor, session=session)
        refresh_limit_rps_changes(cursor, session=session)
        refresh_limit_radar_changes(cursor, session=session)
        return memberships, {
            (symbol, events[-1].birth.event_id, len(events))
            for symbol, events in active.items()
        }


_ROSTER_COUNTS = (
    "roster_total",
    "target_board",
    "excluded_bj",
    "outside_scope",
    "unknown_eligibility",
    "excluded_st",
    "unknown_st",
    "non_st_candidates",
    "not_applicable",
    "missing_raw_or_limit",
    "unknown_limit",
    "assessable",
    "close_limit_up",
    "close_not_limit_up",
    "touched_not_closed",
)
_BOARD_COUNTS = tuple(
    key
    for key in _ROSTER_COUNTS
    if key
    not in {"roster_total", "excluded_bj", "outside_scope", "unknown_eligibility"}
)
_BIRTH_ACTIVITY = """
    CASE WHEN raw.volume_quality = 'OBSERVED' AND raw.volume_unit_status = 'SHARES_VERIFIED'
         THEN raw.raw_volume END AS raw_volume,
    CASE WHEN raw.amount_quality = 'OBSERVED' AND raw.amount_unit_status = 'CNY_VERIFIED'
         THEN raw.raw_amount END AS raw_amount,
    CASE WHEN raw.raw_turn_quality = 'OBSERVED' THEN raw.raw_turn_value END AS raw_turn
"""
_BIRTH_ACTIVITY_JOIN = """
    LEFT JOIN stock.source_raw_daily raw
      ON raw.source_symbol = e.source_symbol AND raw.session_date = e.t0_session
     AND raw.raw_source_capture_id = e.raw_source_capture_id
"""


@dataclass(frozen=True)
class LimitBirth:
    board: str
    raw_source_capture_id: int
    raw_limit_price: Decimal
    raw_close: Decimal
    evidence_quality: str
    identity_quality: str
    identity_reason: str | None
    listing_start: date | None
    streak_lower_bound: int | None
    streak_exact: int | None
    one_word: str


def persist_limit_birth_from_source(
    config: Mapping[str, Any],
    *,
    session: date,
    sessions: Sequence[date],
    cutoff: date,
    directory_capture_id: int | None,
    stock_basic_capture_id: int | None,
    directory_reconciled: bool,
) -> LimitDayCoverage:
    """用已选名录与同日现役限价事实生产出生样本。"""
    if session > cutoff:
        raise ValueError("涨停专题目标日超过研究截止")
    with _transaction(config, write=True) as (_, cursor, _):
        cursor.execute(
            """
            SELECT d.source_symbol, d.board
            FROM stock.source_baostock_session_directory d
            JOIN stock.source_captures c ON c.capture_id = d.source_capture_id
            WHERE d.session_date = %s AND d.source_capture_id = %s
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
            ORDER BY d.source_symbol
            """,
            (session, directory_capture_id, cutoff),
        )
        directory_rows = cursor.fetchall()
        directory = dict(directory_rows)
        roster = set(directory) if directory or directory_reconciled else None
        directory_reconciled = (
            directory_reconciled
            and roster is not None
            and len(directory_rows) == len(directory)
        )
        expected_symbols: set[str] = set()
        if directory_reconciled:
            cursor.execute(
                """
                SELECT b.source_symbol FROM stock.source_baostock_stock_basic b
                JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
                WHERE b.source_capture_id = %s
                  AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
                  AND b.field_quality = 'OBSERVED' AND b.security_type = 'STOCK'
                  AND b.market IN ('SH', 'SZ') AND b.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
                  AND b.ipo_date <= %s AND (b.out_date IS NULL OR b.out_date > %s)
                """,
                (stock_basic_capture_id, cutoff, session, session),
            )
            expected_symbols = {row[0] for row in cursor.fetchall()}
            directory_reconciled = stock_basic_capture_id is not None

        cursor.execute(
            """
            WITH requested_symbols AS (
                SELECT unnest(%s::text[]) AS source_symbol
                UNION
                SELECT source_symbol FROM stock.source_price_limit_day_facts
                WHERE target_session = %s AND close_limit_up = 'TRUE'
                UNION
                SELECT source_symbol FROM stock.limit_research_event
                WHERE t0_session = %s
            ), basics AS (
                SELECT b.source_symbol, b.market, b.board, b.security_type, b.ipo_date,
                       b.out_date, b.field_quality
                FROM stock.source_baostock_stock_basic b
                JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
                WHERE c.capture_id = %s AND c.provider = 'BAOSTOCK'
                  AND c.range_end_session <= %s
            ), prices AS (
                SELECT r.* FROM stock.source_raw_daily r
                JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
                WHERE r.session_date = %s AND c.provider = 'BAOSTOCK'
                  AND c.range_end_session <= %s
            )
            SELECT wanted.source_symbol, b.market, b.board, b.security_type, b.ipo_date,
                   b.out_date, b.field_quality, r.board, r.raw_is_st_value,
                   r.raw_is_st_quality, r.raw_close, r.raw_close_quality,
                   r.raw_source_capture_id, l.limit_status, l.close_limit_up,
                   l.touched_limit_up, l.one_word_limit_up, l.upper_limit, l.quality,
                   s.lower_bound_streak, s.exact_streak
            FROM requested_symbols wanted
            LEFT JOIN basics b USING (source_symbol)
            LEFT JOIN prices r USING (source_symbol)
            LEFT JOIN stock.source_price_limit_day_facts l
              ON l.target_session = r.session_date AND l.source_symbol = r.source_symbol
             AND l.source_capture_id = r.raw_source_capture_id
            LEFT JOIN stock.source_limit_up_streak_day_facts s
              ON s.target_session = l.target_session AND s.source_symbol = l.source_symbol
             AND s.source_capture_id = l.source_capture_id
            ORDER BY wanted.source_symbol
            """,
            (
                sorted(directory),
                session,
                session,
                stock_basic_capture_id,
                cutoff,
                session,
                cutoff,
            ),
        )
        evidence_by_symbol = {}
        birth_candidates = {}
        disproven = set()
        for row in cursor.fetchall():
            (
                symbol,
                market,
                basic_board,
                security_type,
                ipo_date,
                out_date,
                basic_quality,
                raw_board,
                st,
                st_quality,
                close,
                close_quality,
                raw_capture_id,
                status,
                close_up,
                touched_up,
                one_word,
                upper,
                quality,
                lower,
                exact,
            ) = row
            board = directory.get(symbol) or basic_board
            board_conflict = any(
                value is not None and value != board
                for value in (basic_board, raw_board)
            )
            identity_status, _, _ = classify_code_level_stock_identity(
                symbol=symbol,
                market=market,
                board=board,
                basic=(security_type, ipo_date, out_date, basic_quality),
                target_session=session,
            )
            listing_proven = not board_conflict and identity_status == "ELIGIBLE"
            is_st = (
                (st == "1") if st_quality == "OBSERVED" and st in {"0", "1"} else None
            )
            if close_up == "TRUE" and (
                close_quality != "OBSERVED" or close is None or close <= 0 or not upper
            ):
                close_up = "UNKNOWN"
            evidence_by_symbol[symbol] = LimitDayEvidence(
                None if board_conflict else board,
                security_type if basic_quality == "OBSERVED" else None,
                listing_proven,
                is_st,
                status,
                close_up,
                touched_up,
            )
            if listing_proven and status == "ASSESSABLE" and close_up == "TRUE":
                birth_candidates[symbol] = LimitBirth(
                    board,
                    raw_capture_id,
                    upper,
                    close,
                    quality,
                    "UNKNOWN",
                    "当日资格已证，跨期身份需独立核对",
                    ipo_date,
                    lower,
                    exact,
                    one_word if one_word in {"TRUE", "FALSE"} else "UNKNOWN",
                )
            if (
                not board_conflict
                and listing_proven
                and security_type == "STOCK"
                and (
                    is_st is True
                    or status in {"NA_SUSPENDED", "NA_NO_PRICE_LIMIT"}
                    or (status == "ASSESSABLE" and close_up == "FALSE")
                )
            ):
                disproven.add(symbol)
        directory_reconciled = directory_reconciled and expected_symbols == {
            symbol for symbol in directory if evidence_by_symbol[symbol].listing_proven
        }
        coverage = classify_limit_day(
            roster=roster,
            roster_reconciled=directory_reconciled,
            evidence_by_symbol=evidence_by_symbol,
        )
        births = {symbol: birth_candidates[symbol] for symbol in coverage.confirmed}
        cursor.execute("SELECT CURRENT_TIMESTAMP")
        (computed_at,) = cursor.fetchone()
        replace_limit_birth_day(
            cursor,
            session=session,
            coverage=coverage,
            births=births,
            disproven=disproven,
            directory_capture_id=directory_capture_id if roster is not None else None,
            stock_basic_capture_id=stock_basic_capture_id,
            source_scope_quality="NON_PIT" if roster is not None else "UNKNOWN",
            computed_at=computed_at,
        )
        index = sessions.index(session)
        pre_window = sessions[max(0, index - 31) : index]
        discovery_window = pre_window[-ACTIVE_SESSION_COUNT:]
        if births and discovery_window:
            from .formal_cohort import FORMAL_STOCK_RULES

            cursor.execute(
                """
                SELECT DISTINCT ON (e.source_symbol) e.source_symbol, o.t0_session,
                       CASE WHEN o.time_lane = 'L' AND o.source_available_at IS NOT NULL
                              AND o.first_captured_at IS NOT NULL
                              AND GREATEST(o.source_available_at, o.first_captured_at,
                                           o.created_at, o.updated_at)
                                  < (e.t0_session::timestamp AT TIME ZONE 'Asia/Shanghai')
                            THEN 'OBSERVED' ELSE 'RETROSPECTIVE_MATCH' END AS quality
                FROM stock.limit_research_event e
                JOIN stock.formal_research_observations o ON o.source_symbol = e.source_symbol
                WHERE e.t0_session = %s AND e.currently_confirmed
                  AND o.entity_type = 'STOCK' AND o.entity_id = e.source_symbol
                  AND o.t0_session = ANY(%s::date[])
                  AND o.t0_session >= e.listing_start
                  AND o.enrollment_kind IN ('ENTRY', 'REENTRY')
                  AND o.rule_id = ANY(%s::text[])
                ORDER BY e.source_symbol, quality, o.t0_session, o.id
                """,
                (session, list(discovery_window), list(FORMAL_STOCK_RULES)),
            )
            found = {
                symbol: (day, quality) for symbol, day, quality in cursor.fetchall()
            }
            cursor.execute(
                """
                SELECT e.source_symbol FROM stock.limit_research_event e
                WHERE e.t0_session = %s AND e.currently_confirmed
                  AND e.listing_start < e.t0_session
                  AND (%s OR e.listing_start >= %s)
                  AND e.listing_start <= %s
                  AND NOT EXISTS (
                      SELECT 1 FROM unnest(%s::date[]) AS day(session)
                      CROSS JOIN unnest(%s::text[]) AS wanted(rule_id)
                      WHERE day.session >= e.listing_start AND NOT EXISTS (
                          SELECT 1 FROM stock.formal_cohort_evaluations f
                          WHERE f.source_symbol = e.source_symbol AND f.target_session = day.session
                            AND f.rule_id = wanted.rule_id AND f.entity_type = 'STOCK'
                            AND f.entity_id = e.source_symbol
                            AND f.universe_status = 'ELIGIBLE' AND f.state = 'FALSE'
                            AND GREATEST(f.created_at, f.updated_at)
                                < (e.t0_session::timestamp AT TIME ZONE 'Asia/Shanghai')
                      )
                  )
                """,
                (
                    session,
                    len(discovery_window) == ACTIVE_SESSION_COUNT,
                    discovery_window[0],
                    discovery_window[-1],
                    list(discovery_window),
                    list(FORMAL_STOCK_RULES),
                ),
            )
            covered_without_hits = {row[0] for row in cursor.fetchall()}
            ages = {
                day: len(discovery_window) - offset
                for offset, day in enumerate(discovery_window)
            }
            discovery_rows = []
            for symbol in births:
                day, quality = found.get(
                    symbol,
                    (
                        None,
                        "NO_HIT" if symbol in covered_without_hits else "NOT_COMPUTED",
                    ),
                )
                discovery_rows.append((day, ages.get(day), quality, session, symbol))
            cursor.executemany(
                """
                UPDATE stock.limit_research_event e
                SET early_discovery_session = v.day, early_discovery_age = v.age, early_discovery_quality = v.quality
                FROM (VALUES (%s::date, %s::smallint, %s::text, %s::date, %s::text))
                    AS v(day, age, quality, t0, symbol)
                WHERE e.t0_session = v.t0 AND e.source_symbol = v.symbol
                  AND ROW(e.early_discovery_session, e.early_discovery_age, e.early_discovery_quality)
                      IS DISTINCT FROM ROW(v.day, v.age, v.quality)
                """,
                discovery_rows,
            )
            if cursor.rowcount:
                cursor.execute(
                    "UPDATE stock.limit_research_coverage_day SET computed_at = %s WHERE trade_date = %s",
                    (computed_at, session),
                )
        if births and pre_window:
            cursor.execute(
                """
                SELECT r.* FROM stock.source_raw_daily r
                JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
                WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date = ANY(%s::date[])
                  AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
                ORDER BY r.source_symbol, r.session_date
                """,
                (sorted(births), list(pre_window), cutoff),
            )
            columns = [column.name for column in cursor.description]
            history: dict[str, dict[date, dict[str, Any]]] = {}
            for raw in cursor.fetchall():
                row = dict(zip(columns, raw, strict=True))
                symbol = row["source_symbol"]
                listing_start = births[symbol].listing_start
                if listing_start is not None and listing_start <= row["session_date"]:
                    history.setdefault(symbol, {})[row["session_date"]] = row
            cursor.execute(
                """
                SELECT w.symbol, COALESCE(earliest.session_date, GREATEST(w.listing_start, %s))
                FROM unnest(%s::text[], %s::date[]) AS w(symbol, listing_start)
                LEFT JOIN LATERAL (
                    SELECT r.session_date FROM stock.source_raw_daily r
                    JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
                    WHERE r.source_symbol = w.symbol
                      AND r.session_date >= GREATEST(w.listing_start, %s)
                      AND r.session_date < %s
                      AND r.bar_status = 'TARGET_PRESENT'
                      AND r.raw_tradestatus_quality = 'OBSERVED' AND r.raw_tradestatus_value = '1'
                      AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
                    ORDER BY r.session_date DESC OFFSET 19 LIMIT 1
                ) earliest ON TRUE
                """,
                (
                    sessions[0],
                    list(births),
                    [birth.listing_start for birth in births.values()],
                    sessions[0],
                    session,
                    cutoff,
                ),
            )
            amount_starts = dict(cursor.fetchall())
            cursor.execute(
                """
                SELECT r.source_symbol, r.session_date, r.bar_status,
                       r.raw_tradestatus_value, r.raw_tradestatus_quality,
                       r.raw_amount, r.raw_amount_quality, r.raw_amount_reason,
                       r.amount_quality, r.amount_reason
                FROM stock.source_raw_daily r
                JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
                JOIN unnest(%s::text[], %s::date[]) AS bounds(symbol, start)
                  ON bounds.symbol = r.source_symbol AND r.session_date BETWEEN bounds.start AND %s
                  AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
                """,
                (list(amount_starts), list(amount_starts.values()), session, cutoff),
            )
            columns = [col.name for col in cursor.description]
            raw_history = {}
            for raw in cursor.fetchall():
                row = dict(zip(columns, raw, strict=True))
                raw_history[row["source_symbol"], row["session_date"]] = row
            profiles = []
            for symbol in births:
                returns, position, quality, highest_close = pre_limit_profile(
                    pre_window, history.get(symbol, {})
                )
                listing_start = births[symbol].listing_start
                amount_start = amount_starts[symbol]
                amount_sessions = sessions[
                    bisect_left(sessions, amount_start) : index + 1
                ]
                activity = []
                for day in amount_sessions:
                    raw_day = (
                        raw_history.get((symbol, day), {})
                        if listing_start is not None and day >= listing_start
                        else {}
                    )
                    state, _ = trade_status_state_from_pg_row(
                        raw_day, price_coordinate="RAW_UNADJUSTED"
                    )
                    activity.append(
                        CoreObservation(
                            day,
                            state,
                            amount=_field_from_pg_raw(
                                raw_day, "raw_amount", "amount_quality", "amount_reason"
                            ),
                            native_amount=_field_from_pg_raw(
                                raw_day,
                                "raw_amount",
                                "raw_amount_quality",
                                "raw_amount_reason",
                                raw_quality=True,
                            ),
                        )
                    )
                ratio_field = (
                    "native_amount"
                    if any(row.native_amount.value is not None for row in activity)
                    else "amount"
                )
                ratio = (
                    _prior_activity_ratio(
                        activity,
                        20,
                        field=ratio_field,
                        invalid_reason="DATA_INVALID_AMOUNT",
                    )
                    if activity[-1].state == "ACTUAL"
                    else None
                )
                profiles.append(
                    (
                        *(_decimal_fraction(value) for value in returns),
                        _decimal_fraction(position),
                        quality,
                        _decimal_fraction(highest_close),
                        _decimal_fraction(ratio.value) if ratio else None,
                        "OBSERVED" if ratio and ratio.value is not None else "UNKNOWN",
                        min(pre_window[0], amount_start),
                        pre_window[-1],
                        session,
                        symbol,
                    )
                )
            cursor.executemany(
                """
                UPDATE stock.limit_research_event e
                SET pre_ret5 = v.ret5, pre_ret10 = v.ret10, pre_ret20 = v.ret20, pre_ret30 = v.ret30,
                    pre_position20 = v.position, pre_position20_quality = v.position_quality,
                    pre_highest_close20 = v.highest_close, t0_amount_ratio20 = v.amount_ratio,
                    t0_amount_ratio20_quality = v.amount_quality,
                    profile_window_start = v.window_start, profile_window_end = v.window_end
                FROM (VALUES (%s::numeric, %s::numeric, %s::numeric, %s::numeric,
                              %s::numeric, %s::text, %s::numeric, %s::numeric, %s::text,
                              %s::date, %s::date, %s::date, %s::text))
                    AS v(ret5, ret10, ret20, ret30, position, position_quality, highest_close,
                         amount_ratio, amount_quality, window_start, window_end, t0, symbol)
                WHERE e.t0_session = v.t0 AND e.source_symbol = v.symbol
                  AND ROW(e.pre_ret5, e.pre_ret10, e.pre_ret20, e.pre_ret30,
                          e.pre_position20, e.pre_position20_quality, e.pre_highest_close20,
                          e.t0_amount_ratio20, e.t0_amount_ratio20_quality,
                          e.profile_window_start, e.profile_window_end)
                      IS DISTINCT FROM ROW(v.ret5, v.ret10, v.ret20, v.ret30,
                                           v.position, v.position_quality, v.highest_close,
                                           v.amount_ratio, v.amount_quality, v.window_start, v.window_end)
                """,
                profiles,
            )
            if cursor.rowcount:
                cursor.execute(
                    "UPDATE stock.limit_research_coverage_day SET computed_at = %s WHERE trade_date = %s",
                    (computed_at, session),
                )
    return coverage


def read_limit_birth_day(
    config: Mapping[str, Any],
    *,
    session: date,
    cutoff: date,
    board: str | None,
    offset: int,
    limit: int,
    symbol: str | None = None,
    research_date: date | None = None,
) -> dict[str, Any]:
    """读取已物化日覆盖和同一个事务快照中的独立样本。"""
    from .catalysts import _T0_REVIEW_PENDING, _day_bounds

    research_date = research_date or datetime.now(timezone(timedelta(hours=8))).date()
    _, review_deadline = _day_bounds(research_date)
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT d.* FROM stock.limit_research_coverage_day d
            WHERE d.trade_date = %s AND NOT d.needs_refresh
              AND ({_BIRTH_COVERAGE_KEYS_COMPLETE})
            """,
            (session, cutoff),
        )
        row = cursor.fetchone()
        if row is None:
            return {
                "target_session": session,
                "status": "NOT_COMPUTED",
                "coverage": None,
                "boards": [],
                "total": None,
                "items": [],
            }
        coverage = dict(zip((col.name for col in cursor.description), row, strict=True))

        cursor.execute(
            """
            SELECT * FROM stock.limit_research_coverage_board_day
            WHERE trade_date = %s ORDER BY board
            """,
            (session,),
        )
        columns = [col.name for col in cursor.description]
        boards = [dict(zip(columns, item, strict=True)) for item in cursor.fetchall()]

        predicate = """
            WHERE e.t0_session = %s AND e.currently_confirmed
              AND (%s::text IS NULL OR e.board_at_t0 = %s)
              AND (%s::text IS NULL OR e.source_symbol = %s)
        """
        params = (session, board, board, symbol, symbol)
        cursor.execute(
            f"SELECT COUNT(*) FROM stock.limit_research_event e {predicate}", params
        )
        (total,) = cursor.fetchone()
        cursor.execute(
            f"""
            SELECT e.*, {_BIRTH_ACTIVITY}, d.session_code_name AS display_name,
                   CASE WHEN a.review_status IS NULL THEN 'PENDING'
                        WHEN a.review_status IN ('REVIEWED', 'SHARED_REVIEW', 'NO_FINDING')
                           AND ({_T0_REVIEW_PENDING}) THEN 'PENDING'
                        ELSE a.review_status END AS review_status,
                   CASE WHEN a.review_status IS NULL THEN NULL ELSE a.summary END AS review_summary,
                   a.research_date AS review_date
            FROM stock.limit_research_event e {_BIRTH_ACTIVITY_JOIN}
            JOIN stock.limit_research_coverage_day coverage ON coverage.trade_date = e.t0_session
            LEFT JOIN stock.source_baostock_session_directory d
              ON d.session_date = e.t0_session AND d.source_symbol = e.source_symbol
             AND d.source_capture_id = coverage.directory_capture_id
            LEFT JOIN LATERAL (
                SELECT a.review_status, a.summary, a.research_date
                FROM stock.limit_catalyst_assessment a
                WHERE a.limit_event_id = e.limit_event_id AND a.accepted_at < %s
                  AND a.analysis_cutoff >= e.evidence_changed_at
                ORDER BY a.research_date DESC LIMIT 1
            ) a ON TRUE
            {predicate}
            ORDER BY e.source_symbol, e.limit_event_id
            OFFSET %s LIMIT %s
            """,
            (review_deadline, review_deadline, *params, offset, limit),
        )
        columns = [col.name for col in cursor.description]
        items = [dict(zip(columns, item, strict=True)) for item in cursor.fetchall()]
    return {
        "target_session": session,
        "research_date": research_date,
        "status": coverage["assessment_status"],
        "coverage": coverage,
        "boards": boards,
        "total": total,
        "items": items,
    }


def read_limit_stock_inputs(
    cursor: Any, *, symbol: str, session: date, cutoff: date
) -> dict[str, Any]:
    """有界读取同日已有 Core/Profile、排名、风险及主跟踪事实。"""
    cursor.execute(
        """
        SELECT p.target_session AS profile_session,
               p.ma20, p.ma20_quality, p.atr20, p.atr20_quality,
               p.prior_high20, p.prior_high20_quality, p.pos60, p.pos60_quality,
               p.profile_statuses[array_position(p.profile_field_ids, 'profile.trend')] AS trend,
               p.profile_qualities[array_position(p.profile_field_ids, 'profile.trend')] AS trend_quality,
               p.profile_statuses[array_position(p.profile_field_ids, 'profile.extension')] AS extension,
               p.profile_qualities[array_position(p.profile_field_ids, 'profile.extension')] AS extension_quality,
               x.rps5, x.rps5_quality, x.rps20, x.rps20_quality, x.target_session AS xsec_session,
               risk.risk_level, risk.risk_quality, risk.confirmed_reasons, risk.possible_reasons,
               risk.selected_episode_id, risk.invalidated_value, risk.invalidated_quality
        FROM stock.source_raw_daily raw
        JOIN stock.source_captures c ON c.capture_id = raw.qfq_source_capture_id
            AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
        LEFT JOIN stock.source_symbol_price_profiles p
          ON p.source_raw_id = raw.id AND p.source_symbol = raw.source_symbol
         AND p.target_session = raw.session_date AND p.source_capture_id = raw.qfq_source_capture_id
         AND p.price_coordinate = 'FORWARD_ADJUSTED'
        LEFT JOIN stock.source_cross_section_day_facts x
           ON x.source_symbol = raw.source_symbol AND x.target_session = raw.session_date
           AND x.price_capture_id = raw.qfq_source_capture_id
        LEFT JOIN stock.stock_risk_day_facts risk
          ON risk.source_symbol = raw.source_symbol AND risk.target_session = raw.session_date
        WHERE raw.source_symbol = %s AND raw.session_date = %s
        """,
        (cutoff, symbol, session),
    )
    raw_rows = cursor.fetchall()
    fields = [column.name for column in cursor.description]
    facts = dict(zip(fields, raw_rows[0], strict=True)) if len(raw_rows) == 1 else None
    cursor.execute(
        """
        SELECT episode_id, scenario, display_maturity, tracking_status, risk_tier,
               last_verified_event_date, last_verified_event_type
        FROM stock.formal_focus_episode_day_facts
        WHERE source_symbol = %s AND target_session = %s
        ORDER BY last_verified_event_date DESC, episode_id
        LIMIT 20
        """,
        (symbol, session),
    )
    fields = [column.name for column in cursor.description]
    focus = [dict(zip(fields, row, strict=True)) for row in cursor.fetchall()]
    return {
        "trade_date": session,
        "quality": "NON_PIT" if facts is not None or focus else "NOT_COMPUTED",
        "facts": facts,
        "focus": focus,
    }


def read_limit_event(
    config: Mapping[str, Any],
    *,
    event_id: int,
    as_of: date,
    research_date: date,
    sessions: Sequence[date],
    view: str = "RETROSPECTIVE",
    cutoff: date | None = None,
) -> dict[str, Any]:
    """读取一个T0的有界观察、期限结局及实际时间可见的归因证据。"""
    from .catalysts import _T0_NEW_DISPUTE, read_stock_review, visible_evidence_access
    from .fundamental import read_stock_fundamental
    from .r03_formal_sector import read_r03_loo_support_fact

    clock = datetime.combine(
        research_date + timedelta(days=1), time.min, tzinfo=timezone(timedelta(hours=8))
    )
    saved_before = (
        min(
            clock,
            datetime.combine(as_of + timedelta(days=1), time.min, tzinfo=clock.tzinfo),
        )
        if view == "AS_SAVED"
        else None
    )
    if saved_before is not None:
        clock = saved_before
    with _transaction(config, write=False) as (_, cursor, _):

        def rows() -> list[dict[str, Any]]:
            columns = [column.name for column in cursor.description]
            return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

        cursor.execute(
            f"""
            SELECT e.*, {_BIRTH_ACTIVITY} FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            {_BIRTH_ACTIVITY_JOIN}
            WHERE e.limit_event_id = %s AND e.t0_session <= %s
              AND (%s::timestamptz IS NULL OR GREATEST(c.computed_at, e.evidence_changed_at) < %s)
            """,
            (event_id, as_of, saved_before, saved_before),
        )
        events = rows()
        if not events:
            cursor.execute(
                """
                SELECT 1 FROM stock.limit_research_event
                WHERE limit_event_id = %s AND t0_session <= %s AND first_recorded_at < %s
                """,
                (event_id, as_of, saved_before),
            )
            status = "HISTORY_UNAVAILABLE" if cursor.fetchone() else "NOT_COMPUTED"
            return {"status": status, "event": None}
        event = events[0]
        if event["t0_session"] not in sessions:
            return {
                "status": "NOT_COMPUTED",
                "event": None,
                "reason": "BIRTH_SESSION_NOT_IN_CALENDAR",
            }
        if event["withdrawn"]:
            return {
                "status": "WITHDRAWN",
                "event": event,
                "as_of": as_of,
                "research_date": research_date,
                "view": view,
                "observations": [],
                "outcomes": [],
                "evidence": [],
                "candles": [],
            }
        t0_index = sessions.index(event["t0_session"])
        as_of_index = sessions.index(as_of)
        visible = sessions[
            max(0, t0_index - ACTIVE_SESSION_COUNT) : min(
                as_of_index, t0_index + ACTIVE_SESSION_COUNT
            )
            + 1
        ]
        previous = sessions[t0_index - 1] if t0_index else None
        pre_t0_inputs = (
            read_limit_stock_inputs(
                cursor,
                symbol=event["source_symbol"],
                session=previous,
                cutoff=cutoff or as_of,
            )
            if previous is not None
            and event["listing_start"] is not None
            and previous >= event["listing_start"]
            and saved_before is None
            else None
        )
        cursor.execute(
            """
            SELECT m.*, s.day_return, s.day_return_quality, s.close_limit_up,
                   s.close_limit_down, s.change_kinds
            FROM stock.limit_event_observation m
            JOIN stock.limit_tracking_day d USING (trade_date)
            LEFT JOIN stock.limit_stock_day s
              ON s.trade_date = m.trade_date AND s.source_symbol = m.current_symbol
             AND (%s::timestamptz IS NULL OR s.computed_at < %s)
            WHERE m.limit_event_id = %s AND m.trade_date <= %s AND NOT d.needs_refresh
              AND (%s::timestamptz IS NULL OR d.computed_at < %s)
            ORDER BY m.trade_date
            """,
            (saved_before, saved_before, event_id, as_of, saved_before, saved_before),
        )
        observations = rows()
        expected_due = {
            horizon: sessions[t0_index + horizon]
            for horizon in OUTCOME_HORIZONS
            if t0_index + horizon < len(sessions)
        }
        cursor.execute(
            """
            SELECT o.* FROM stock.limit_research_outcome o
            JOIN unnest(%s::smallint[], %s::date[]) AS k(horizon, due)
              ON o.horizon = k.horizon AND o.due_session = k.due
            WHERE o.limit_event_id = %s AND k.due <= %s
            ORDER BY o.horizon
            """,
            (list(expected_due), list(expected_due.values()), event_id, as_of),
        )
        outcomes = {}
        unavailable_horizons: set[int] = set()
        for row in rows():
            last_changed = max(
                row["computed_at"], row["invalidated_at"] or row["computed_at"]
            )
            if saved_before is not None and last_changed >= saved_before:
                unavailable_horizons.add(row["horizon"])
            else:
                outcomes[row["horizon"]] = row
        cursor.execute(
            f"""
            SELECT a.*, ({_T0_NEW_DISPUTE}) AS reopened_by_dispute
            FROM stock.limit_catalyst_assessment a
            CROSS JOIN (SELECT %s::timestamptz AS review_before) bounds
            WHERE a.limit_event_id = %s AND a.research_date <= %s AND a.accepted_at < %s
              AND a.analysis_cutoff >= %s
            ORDER BY a.research_date DESC LIMIT 1
            """,
            (clock, event_id, research_date, clock, event["evidence_changed_at"]),
        )
        assessments = rows()
        assessment = assessments[0] if assessments else None
        if assessment and assessment["reopened_by_dispute"]:
            assessment["review_status"] = "PENDING"
            assessment["attribution_grade"] = "UNVERIFIED"
        company_review = read_stock_review(
            cursor,
            symbol=event["source_symbol"],
            listing_start=event["listing_start"],
            research_date=research_date,
            before=clock,
        )
        evidence = []
        if assessment:
            cursor.execute(
                """
                SELECT l.role, e.title AS event_title, e.fact_summary, v.*
                FROM stock.limit_catalyst_link l
                JOIN stock.catalyst_event e USING (catalyst_event_id)
                JOIN stock.catalyst_evidence v USING (catalyst_event_id, evidence_id)
                WHERE l.limit_event_id = %s AND l.research_date = %s
                  AND e.accepted_at < %s AND v.accepted_at < %s
                ORDER BY e.catalyst_event_id, v.evidence_id, l.role
                """,
                (event_id, assessment["research_date"], clock, clock),
            )
            evidence = [visible_evidence_access(row, before=clock) for row in rows()]
        # 前置价格只读取与T0同一可证上市段的代码，后置价格要求已生成同一主体观察。
        allowed = [
            day
            for day in visible
            if day == event["t0_session"]
            or (
                day < event["t0_session"]
                and event["listing_start"] is not None
                and event["listing_start"] <= day
            )
        ]
        allowed.extend(
            obs["trade_date"]
            for obs in observations
            if obs["trade_date"] in visible
            and obs["current_symbol"] == event["source_symbol"]
            and obs["identity_state"] == "CONTINUOUS"
        )
        symbol = event["source_symbol"]
        price_rows = _read_observation_prices(
            cursor, symbols=[symbol], sessions=allowed, cutoff=cutoff or as_of
        ).get(symbol, {})
        if saved_before is not None:
            price_rows = {
                day: row
                for day, row in price_rows.items()
                if row["qfq_observed_completed_at"] is not None
                and row["qfq_observed_completed_at"] < saved_before
            }
    candles = []
    for day in visible:
        price = price_rows.get(day)
        comparable, _ = _observed_return(
            price_rows, symbol, event["t0_session"], day, sessions=visible
        )
        candle_fields = ("open", "high", "low", "close")
        if (
            price is not None
            and comparable is not None
            and all(
                _qfq_row_metric_field(price, field)[0] is not None
                for field in candle_fields
            )
        ):
            candles.append(
                {
                    "session_date": day,
                    **{
                        f"qfq_{field}": price[f"qfq_{field}"] for field in candle_fields
                    },
                }
            )
        else:
            candles.append({"session_date": day, "status": "UNKNOWN"})
    for term in OUTCOME_HORIZONS:
        if term not in outcomes:
            index = t0_index + term
            outcomes[term] = {
                "horizon": term,
                "due_session": expected_due.get(term),
                "status": "NOT_DUE"
                if index > as_of_index
                else "HISTORY_UNAVAILABLE"
                if term in unavailable_horizons
                else "NOT_COMPUTED",
            }
    if pre_t0_inputs is not None:
        loo = read_r03_loo_support_fact(
            config,
            trade_date=pre_t0_inputs["trade_date"],
            target_entity_id=event["source_symbol"],
            board_kind="INDUSTRY",
        )
        pre_t0_inputs["industry_support"] = {
            key: loo.get(key)
            for key in (
                "status",
                "primary_industry_id",
                "algorithm_support_board_id",
                "support_status",
                "reason",
            )
        }
    birth_financial = None
    if event["listing_start"] is not None:
        saved_financial = read_stock_fundamental(
            config,
            symbol=event["source_symbol"],
            as_of=event["t0_session"],
            quarters=1,
            valuation_from=event["t0_session"],
            view="AS_KNOWN",
        )
        if saved_financial["listing_start"] == event["listing_start"]:
            birth_financial = saved_financial
    return {
        "status": "AVAILABLE" if event["currently_confirmed"] else "PARTIAL",
        "event": event,
        "pre_t0_inputs": pre_t0_inputs,
        "as_of": as_of,
        "research_date": research_date,
        "view": view,
        "observations": observations,
        "outcomes": [outcomes[term] for term in OUTCOME_HORIZONS],
        "assessment": assessment,
        "company_review": company_review,
        "t0_fundamental": birth_financial,
        "evidence": evidence,
        "candles": candles,
        "price_coordinate": "FORWARD_ADJUSTED",
    }


def read_limit_history(
    config: Mapping[str, Any],
    *,
    start: date,
    end: date,
    as_of: date,
    sessions: Sequence[date],
    horizon: int,
    group_by: str,
    view: str = "RETROSPECTIVE",
    sample_group: str | None = None,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """仅聚合现存期限行，同时独立统计已到期却缺行的样本。"""
    window = tuple(day for day in sessions if start <= day <= end)
    due_by_birth = {
        birth: due
        for index, birth in enumerate(sessions)
        if start <= birth <= end
        and index + horizon < len(sessions)
        and (due := sessions[index + horizon]) <= as_of
    }
    group_column = {
        "board": "e.board_at_t0",
        "all": "'ALL'::text",
        "streak": """
            CASE WHEN e.t0_streak_exact IS NOT NULL THEN e.t0_streak_exact::text || '板'
                 WHEN e.t0_streak_lower_bound IS NOT NULL THEN '至少' || e.t0_streak_lower_bound::text || '板'
                 ELSE 'UNKNOWN' END
        """,
        "one_word": "e.t0_one_word",
        "early": "e.early_discovery_quality",
        "catalyst": "COALESCE(assessment.attribution_grade, 'UNKNOWN')",
        "financial": "COALESCE(financial.change_kind, 'UNKNOWN')",
        "market": "COALESCE(environment.raw_label, 'UNKNOWN')",
        "risk": "COALESCE(prior_risk.risk_level, 'UNKNOWN')",
        "industry": "COALESCE(o.sector_benchmark_ref, 'UNKNOWN')",
    }[group_by]
    group_join = {
        "risk": """
            LEFT JOIN stock.stock_risk_day_facts prior_risk
              ON prior_risk.source_symbol = e.source_symbol
             AND prior_risk.target_session = bounds.sessions[array_position(bounds.sessions, e.t0_session) - 1]
             AND prior_risk.target_session >= e.listing_start
             AND prior_risk.risk_quality = 'OBSERVED'
             AND bounds.saved_before IS NULL
        """,
        "market": """
            LEFT JOIN stock.source_market_environment_day_facts environment
              ON environment.target_session = e.t0_session
             AND environment.raw_status = 'KNOWN' AND environment.breadth_source_kind = 'FORMAL_UNIVERSE'
             AND bounds.saved_before IS NULL
        """,
        "catalyst": """
            LEFT JOIN LATERAL (
                SELECT a.attribution_grade
                FROM stock.limit_catalyst_assessment a
                WHERE a.limit_event_id = e.limit_event_id AND a.research_date <= bounds.as_of
                  AND a.analysis_cutoff >= e.evidence_changed_at
                  AND a.accepted_at < (bounds.as_of + 1)::timestamp AT TIME ZONE 'Asia/Shanghai'
                  AND (
                      bounds.saved_before IS NULL OR
                      a.accepted_at <= (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai'
                  )
                ORDER BY a.research_date DESC LIMIT 1
            ) assessment ON TRUE
        """,
        "financial": """
            LEFT JOIN LATERAL (
                SELECT CASE WHEN f.change_kind IN ('TURN_PROFIT', 'TURN_LOSS', 'BREAK_EVEN')
                            THEN f.change_kind ELSE 'NO_SIGN_TRANSITION' END AS change_kind
                FROM stock.fund_change_fact f
                WHERE f.source_symbol = e.source_symbol AND f.listing_start = e.listing_start
                  AND f.family = 'PROFIT' AND f.metric_code = 'net_profit'
                  AND f.comparison_kind = 'YOY' AND f.report_end <= e.t0_session
                  AND f.quality <> 'NATIVE_UNIT_UNVERIFIED'
                  AND f.available_at <= (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai'
                  AND (bounds.saved_before IS NULL OR f.available_at < bounds.saved_before)
                  AND EXISTS (
                      SELECT 1 FROM stock.fund_profit_quarter p
                      WHERE p.source_symbol = f.source_symbol AND p.listing_start = f.listing_start
                        AND p.report_end = f.report_end
                        AND NOT EXISTS (
                            SELECT 1 FROM stock.fund_profit_quarter newer
                            WHERE newer.source_symbol = p.source_symbol AND newer.listing_start = p.listing_start
                              AND newer.report_end > p.report_end AND newer.report_end <= e.t0_session
                              AND newer.value_available_at <= (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai'
                        )
                  )
                ORDER BY f.report_end DESC LIMIT 1
            ) financial ON TRUE
        """,
    }.get(group_by, "")
    metric_columns = (
        "end_return",
        "mfe",
        "mae",
        "mdd",
        "market_excess",
        "sector_excess",
    )
    aggregations = ", ".join(
        f"""COUNT({metric}) AS {metric}_n,
            AVG({metric}) AS {metric}_mean,
            percentile_cont(0.5) WITHIN GROUP (ORDER BY {metric}) AS {metric}_median,
            percentile_cont(0.25) WITHIN GROUP (ORDER BY {metric}) AS {metric}_p25,
            percentile_cont(0.75) WITHIN GROUP (ORDER BY {metric}) AS {metric}_p75,
            COUNT(*) FILTER (WHERE {"endpoint" if metric == "end_return" else metric}_quality = 'NOT_COMPUTED')
                AS {metric}_pending_refresh"""
        for metric in metric_columns
    )
    saved_before = (
        datetime.combine(
            as_of + timedelta(days=1), time.min, tzinfo=timezone(timedelta(hours=8))
        )
        if view == "AS_SAVED"
        else None
    )
    base_sql = f"""
            WITH bounds AS (
                SELECT %s::date AS as_of, %s::timestamptz AS saved_before, %s::date[] AS sessions
            ),
            expected AS (SELECT * FROM unnest(%s::date[], %s::date[]) AS k(birth, due)),
            base AS (
                SELECT {group_column} AS group_key,
                       e.limit_event_id, e.source_symbol, e.listing_start, e.t0_session,
                       e.pre_position20, e.pre_position20_quality,
                       k.due IS NOT NULL AS due,
                       o.limit_event_id AS generated_id, o.endpoint_kind, e.early_discovery_quality,
                       o.endpoint_quality, o.mfe_quality, o.mae_quality, o.mdd_quality,
                       CASE WHEN 'NOT_COMPUTED' IN (o.endpoint_quality, o.market_quality)
                            THEN 'NOT_COMPUTED' ELSE o.market_quality END AS market_excess_quality,
                       CASE WHEN 'NOT_COMPUTED' IN (o.endpoint_quality, o.sector_quality)
                            THEN 'NOT_COMPUTED' ELSE o.sector_quality END AS sector_excess_quality,
                       CASE WHEN o.endpoint_kind = 'ACTUAL_CLOSE'
                            THEN o.end_return END AS end_return,
                       o.mfe, o.mae, o.mdd, o.market_excess, o.sector_excess,
                       o.ever_relimit, o.relimit_count, o.relimit_count_lower_bound, o.relimit_quality, o.peak_age,
                       CASE WHEN o.endpoint_kind = 'VERIFIED_TERMINAL_VALUE' THEN o.end_return END AS terminal_return,
                       CASE WHEN o.endpoint_kind = 'SUSPENSION_ESTIMATE' THEN o.end_return END AS estimated_return
                FROM stock.limit_research_event e
                CROSS JOIN bounds
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                LEFT JOIN expected k ON k.birth = e.t0_session
                LEFT JOIN stock.limit_research_outcome o
                  ON o.limit_event_id = e.limit_event_id AND o.horizon = %s
                 AND o.due_session = k.due
                 AND (%s::timestamptz IS NULL OR GREATEST(o.computed_at, o.invalidated_at) < %s)
                {group_join}
                WHERE e.currently_confirmed AND e.t0_session = ANY(%s::date[])
                  AND (%s::timestamptz IS NULL OR e.evidence_changed_at < %s)
                  AND (%s::timestamptz IS NULL OR c.computed_at < %s)
            )
    """
    params = (
        as_of,
        saved_before,
        list(sessions),
        list(due_by_birth),
        list(due_by_birth.values()),
        horizon,
        saved_before,
        saved_before,
        list(window),
        saved_before,
        saved_before,
        saved_before,
        saved_before,
    )
    with _transaction(config, write=False) as (_, cursor, _):
        if sample_group is not None:
            cursor.execute(
                f"{base_sql} SELECT COUNT(*) FROM base WHERE group_key = %s",
                (*params, sample_group),
            )
            (total,) = cursor.fetchone()
            cursor.execute(
                f"""
                {base_sql}
                SELECT * FROM base WHERE group_key = %s
                ORDER BY t0_session DESC, limit_event_id DESC OFFSET %s LIMIT %s
                """,
                (*params, sample_group, offset, limit),
            )
            columns = [column.name for column in cursor.description]
            return {
                "total": total,
                "items": [
                    dict(zip(columns, row, strict=True)) for row in cursor.fetchall()
                ],
            }
        cursor.execute(
            f"""
            {base_sql}, per_day AS (
                SELECT group_key, t0_session, AVG(end_return) AS return_mean
                FROM base GROUP BY group_key, t0_session
            ), daily AS (
                SELECT group_key, AVG(return_mean) AS equal_day_return_mean
                FROM per_day GROUP BY group_key
            )
            SELECT b.group_key, COUNT(*) AS samples,
                   COUNT(DISTINCT (source_symbol, listing_start)) AS stocks,
                   COUNT(DISTINCT t0_session) AS sessions,
                   COUNT(pre_position20) AS pre_position20_n,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY pre_position20) AS pre_position20_median,
                   COUNT(*) FILTER (WHERE early_discovery_quality = 'OBSERVED') AS early_observed,
                   COUNT(*) FILTER (WHERE early_discovery_quality IN ('OBSERVED', 'NO_HIT')) AS early_evaluable,
                   COUNT(*) FILTER (WHERE early_discovery_quality = 'RETROSPECTIVE_MATCH') AS early_retrospective,
                   COUNT(*) FILTER (WHERE early_discovery_quality = 'NOT_COMPUTED') AS early_uncomputed,
                   COUNT(*) FILTER (WHERE due) AS mature,
                   COUNT(generated_id) AS generated,
                   COUNT(*) FILTER (WHERE due AND generated_id IS NULL) AS uncomputed,
                   COUNT(*) FILTER (WHERE due IS NOT TRUE) AS not_due,
                   COUNT(*) FILTER (WHERE endpoint_kind = 'SUSPENSION_ESTIMATE') AS estimated,
                   COUNT(*) FILTER (WHERE endpoint_kind = 'VERIFIED_TERMINAL_VALUE') AS terminal,
                   COUNT(terminal_return) AS terminal_return_n, AVG(terminal_return) AS terminal_return_mean,
                   COUNT(estimated_return) AS estimated_return_n, AVG(estimated_return) AS estimated_return_mean,
                   COUNT(*) FILTER (WHERE end_return > 0) AS positive_end_return_n,
                   COUNT(*) FILTER (WHERE ever_relimit = 'TRUE') AS ever_relimit_true,
                   COUNT(*) FILTER (WHERE ever_relimit = 'FALSE') AS ever_relimit_false,
                   COUNT(*) FILTER (WHERE ever_relimit = 'UNKNOWN'
                                     AND relimit_quality <> 'NOT_COMPUTED') AS ever_relimit_unknown,
                   COUNT(*) FILTER (WHERE relimit_quality = 'NOT_COMPUTED') AS relimit_needs_refresh,
                   COUNT(relimit_count) AS relimit_count_n, AVG(relimit_count) AS relimit_count_mean,
                   COUNT(relimit_count_lower_bound) FILTER (WHERE relimit_quality IN ('OBSERVED', 'PARTIAL')) AS relimit_lower_bound_n,
                   AVG(relimit_count_lower_bound) FILTER (WHERE relimit_quality IN ('OBSERVED', 'PARTIAL')) AS relimit_lower_bound_mean,
                   COUNT(peak_age) AS peak_age_n, AVG(peak_age) AS peak_age_mean,
                   d.equal_day_return_mean,
                   {aggregations}
            FROM base b JOIN daily d USING (group_key)
            GROUP BY b.group_key, d.equal_day_return_mean ORDER BY b.group_key
            """,
            params,
        )
        columns = [column.name for column in cursor.description]
        items = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        cursor.execute(
            """
            WITH cutoff AS (SELECT %s::timestamptz AS saved_before),
            scope AS (
                SELECT d.*, (
                    d.trade_date IS NOT NULL AND NOT d.needs_refresh
                    AND (cutoff.saved_before IS NULL OR d.computed_at < cutoff.saved_before)
                ) AS visible,
                cutoff.saved_before IS NOT NULL AND d.computed_at >= cutoff.saved_before AS replaced
                FROM unnest(%s::date[]) AS wanted(day)
                CROSS JOIN cutoff
                LEFT JOIN stock.limit_research_coverage_day d ON d.trade_date = wanted.day
            )
            SELECT COUNT(*) AS expected_sessions,
                   COUNT(*) FILTER (WHERE visible) AS evaluated_sessions,
                   COUNT(*) FILTER (WHERE visible AND assessment_status = 'COMPLETE') AS complete_sessions,
                   COUNT(*) FILTER (WHERE replaced) AS history_unavailable_sessions,
                   COUNT(close_not_limit_up) FILTER (WHERE visible) AS sessions_with_roster_counts,
                   SUM(close_not_limit_up) FILTER (WHERE visible) AS confirmed_non_limit_stock_days,
                   SUM(assessable) FILTER (WHERE visible) AS assessable_stock_days
            FROM scope
            """,
            (saved_before, list(window)),
        )
        columns = [column.name for column in cursor.description]
        comparison = dict(zip(columns, cursor.fetchone(), strict=True))
        cursor.execute(
            """
            SELECT COUNT(DISTINCT (o.t0_session, o.source_symbol)),
                   COUNT(DISTINCT o.source_symbol), COUNT(DISTINCT o.t0_session)
            FROM stock.formal_research_observations o
            WHERE o.t0_session BETWEEN %s AND %s
              AND o.entity_type = 'STOCK' AND o.source_symbol IS NOT NULL
              AND o.enrollment_kind IN ('ENTRY', 'REENTRY')
              AND (%s::timestamptz IS NULL OR (
                    o.time_lane = 'L' AND o.source_available_at IS NOT NULL
                    AND o.first_captured_at IS NOT NULL
                    AND GREATEST(o.created_at, o.updated_at, o.source_available_at, o.first_captured_at) < %s
              ))
            """,
            (start, end, saved_before, saved_before),
        )
        cohort_days, cohort_stocks, cohort_sessions = cursor.fetchone()
        comparison.update(
            cohort_stock_days=cohort_days or None,
            cohort_stocks=cohort_stocks or None,
            cohort_sessions=cohort_sessions or None,
        )
        cursor.execute(
            """
            WITH bounds AS (SELECT %s::timestamptz AS saved_before),
            expected AS (SELECT * FROM unnest(%s::date[], %s::date[]) AS k(birth, due)),
            candidates AS (
                SELECT DISTINCT o.id, o.t0_session, o.source_symbol
                FROM stock.formal_research_observations o
                CROSS JOIN bounds
                JOIN stock.limit_research_coverage_day d ON d.trade_date = o.t0_session AND NOT d.needs_refresh
                JOIN stock.source_price_limit_day_facts l
                  ON l.target_session = o.t0_session AND l.source_symbol = o.source_symbol
                 AND l.limit_status = 'ASSESSABLE' AND l.close_limit_up = 'FALSE'
                 AND l.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
                JOIN stock.source_raw_daily raw
                  ON raw.session_date = l.target_session AND raw.source_symbol = l.source_symbol
                 AND raw.raw_source_capture_id = l.source_capture_id
                 AND raw.raw_is_st_quality = 'OBSERVED' AND raw.raw_is_st_value = '0'
                JOIN stock.source_baostock_session_directory dir
                  ON dir.session_date = l.target_session AND dir.source_symbol = l.source_symbol
                 AND dir.source_capture_id = d.directory_capture_id
                WHERE o.t0_session = ANY(%s::date[]) AND o.entity_type = 'STOCK'
                  AND o.enrollment_kind IN ('ENTRY', 'REENTRY')
                  AND (bounds.saved_before IS NULL OR (
                      d.computed_at < bounds.saved_before
                      AND raw.raw_observed_completed_at < bounds.saved_before
                      AND o.time_lane = 'L' AND o.source_available_at IS NOT NULL
                      AND o.first_captured_at IS NOT NULL
                      AND GREATEST(o.created_at, o.updated_at, o.source_available_at, o.first_captured_at)
                            < bounds.saved_before
                  ))
            ), security_days AS (
                SELECT c.t0_session, c.source_symbol,
                       CASE WHEN COUNT(DISTINCT f.target_return_numerator / f.target_return_denominator) = 1
                            THEN MIN(f.target_return_numerator / f.target_return_denominator) END AS actual_return
                FROM candidates c CROSS JOIN bounds
                LEFT JOIN expected k ON k.birth = c.t0_session
                LEFT JOIN stock.formal_forward_target_outcomes f
                  ON f.observation_id = c.id AND f.horizon = %s AND f.endpoint_session = k.due
                 AND f.outcome_quality = 'OBSERVED' AND f.target_return_denominator > 0
                 AND f.quote_age_sessions IS NULL AND f.terminal_value_quality = 'NOT_APPLICABLE'
                 AND (bounds.saved_before IS NULL OR GREATEST(f.created_at, f.updated_at) < bounds.saved_before)
                GROUP BY c.t0_session, c.source_symbol
            )
            SELECT COUNT(*), COUNT(actual_return), AVG(actual_return)
            FROM security_days
            """,
            (
                saved_before,
                list(due_by_birth),
                list(due_by_birth.values()),
                list(window),
                horizon,
            ),
        )
        control_total, control_n, control_mean = cursor.fetchone()
        comparison.update(
            non_limit_cohort_candidates=control_total,
            non_limit_cohort_return_n=control_n,
            non_limit_cohort_return_mean=control_mean,
            non_limit_cohort_status=(
                "NOT_APPLICABLE"
                if horizon == 30
                else "AVAILABLE"
                if control_n
                else "UNKNOWN"
                if control_total
                else "NOT_COMPUTED"
            ),
        )
    for item in items:
        for metric in metric_columns:
            item[f"{metric}_unknown"] = (
                item["generated"]
                - item[f"{metric}_n"]
                - item[f"{metric}_pending_refresh"]
            )
        item["end_return_unknown"] -= (
            item["estimated_return_n"] + item["terminal_return_n"]
        )
        for name, numerator, denominator in (
            ("early_discovery_rate", item["early_observed"], item["early_evaluable"]),
            ("early_coverage_rate", item["early_evaluable"], item["samples"]),
            (
                "positive_end_return_rate",
                item["positive_end_return_n"],
                item["end_return_n"],
            ),
            (
                "ever_relimit_rate",
                item["ever_relimit_true"],
                item["ever_relimit_true"] + item["ever_relimit_false"],
            ),
        ):
            item[name] = Decimal(numerator) / denominator if denominator else None
    return {
        "status": (
            ("AVAILABLE" if items else "EMPTY")
            if window and comparison["complete_sessions"] == len(window)
            else "PARTIAL"
            if items or comparison["evaluated_sessions"]
            else "HISTORY_UNAVAILABLE"
            if comparison["history_unavailable_sessions"]
            else "NOT_COMPUTED"
        ),
        "as_of": as_of,
        "horizon": horizon,
        "group_by": group_by,
        "group_quality": (
            "HISTORY_UNAVAILABLE" if saved_before is not None else "NON_PIT"
        )
        if group_by in {"market", "risk"}
        else None,
        "view": view,
        "saved_before": saved_before,
        "scope_comparison": comparison,
        "items": items,
    }


LIMIT_TRACKING_SORTS = {
    "LATEST": "latest_t0_session DESC",
    "DAILY_RETURN": "day_return DESC NULLS LAST",
    "T0_RETURN": "latest_t0_return DESC NULLS LAST",
    "AGE": "age_latest DESC",
}


def read_limit_tracking(
    config: Mapping[str, Any],
    *,
    session: date,
    sessions: Sequence[date],
    cutoff: date,
    offset: int,
    limit: int,
    changes_only: bool = False,
    change_kind: str | None = None,
    symbol: str | None = None,
    unresolved_only: bool = False,
    sort: str = "LATEST",
) -> dict[str, Any]:
    """在同一只读事务内读取追踪总数、页和每只股票的独立样本。"""
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT observed_sessions, active_stock_count, unresolved_event_count, window_start
            FROM stock.limit_tracking_day t WHERE t.trade_date = %s
              AND ({_TRACKING_KEYS_COMPLETE}) AND ({_TRACKING_BIRTHS_CURRENT})
            """,
            (session,),
        )
        summary = cursor.fetchone()
        if summary is None:
            return {
                "target_session": session,
                "status": "NOT_COMPUTED",
                "total": None,
                "items": [],
            }
        observed, count, unresolved, window_start = summary
        if unresolved_only:
            predicate = """
                FROM stock.limit_event_observation m
                JOIN stock.limit_research_event e USING (limit_event_id)
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                WHERE m.trade_date = %s AND m.identity_state IN ('DISCONTINUOUS', 'UNKNOWN')
                  AND (%s::text IS NULL OR e.source_symbol = %s)
            """
            params = (session, symbol, symbol)
            cursor.execute(f"SELECT COUNT(*) {predicate}", params)
            (count,) = cursor.fetchone()
            cursor.execute(
                f"""
                SELECT m.limit_event_id, e.source_symbol, e.t0_session, m.age, m.identity_state
                {predicate} ORDER BY e.t0_session DESC, m.limit_event_id
                OFFSET %s LIMIT %s
                """,
                (*params, offset, limit),
            )
            columns = [col.name for col in cursor.description]
            return {
                "target_session": session,
                "status": "PARTIAL"
                if unresolved or observed < ACTIVE_SESSION_COUNT + 1
                else "COMPLETE",
                "observed_sessions": observed,
                "unresolved_event_count": unresolved,
                "total": count,
                "items": [
                    dict(zip(columns, row, strict=True)) for row in cursor.fetchall()
                ],
            }
        predicate = """
            FROM stock.limit_stock_day WHERE trade_date = %s
              AND (NOT %s OR cardinality(change_kinds) > 0)
              AND (%s::text IS NULL OR %s = ANY(change_kinds))
              AND (%s::text IS NULL OR source_symbol = %s)
        """
        params = (session, changes_only, change_kind, change_kind, symbol, symbol)
        if changes_only or change_kind is not None or symbol is not None:
            cursor.execute(f"SELECT COUNT(*) {predicate}", params)
            (count,) = cursor.fetchone()
        cursor.execute(
            f"""
            SELECT * {predicate}
            ORDER BY {LIMIT_TRACKING_SORTS[sort]}, source_symbol OFFSET %s LIMIT %s
            """,
            (*params, offset, limit),
        )
        columns = [col.name for col in cursor.description]
        items = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        cursor.execute(
            """
            SELECT m.current_symbol, m.limit_event_id, e.source_symbol AS birth_symbol,
                   e.t0_session, m.age, m.identity_state, e.raw_limit_price,
                   m.restart_anchor_id, m.restart_pullback_session
            FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            WHERE m.trade_date = %s AND m.current_symbol = ANY(%s::text[])
            ORDER BY m.current_symbol, e.t0_session DESC, m.limit_event_id DESC
            """,
            (session, [item["source_symbol"] for item in items]),
        )
        columns = [col.name for col in cursor.description]
        member_rows = cursor.fetchall()
        window = tuple(day for day in sessions if window_start <= day <= session)
        prices = _read_observation_prices(
            cursor,
            symbols=[item["source_symbol"] for item in items],
            sessions=window,
            cutoff=cutoff,
        )
        members: dict[str, list[dict[str, Any]]] = {}
        for row in member_rows:
            member = dict(zip(columns, row, strict=True))
            member_symbol = member["current_symbol"]
            member["return_since_t0"], member["return_since_t0_quality"] = (
                _observed_return(
                    prices.get(member_symbol, {}),
                    member_symbol,
                    member["t0_session"],
                    session,
                    sessions=window,
                )
            )
            members.setdefault(member_symbol, []).append(member)
        for item in items:
            item["events"] = members.get(item["source_symbol"], [])
    return {
        "target_session": session,
        "status": "COMPLETE"
        if observed == ACTIVE_SESSION_COUNT + 1 and not unresolved
        else "PARTIAL",
        "observed_sessions": observed,
        "unresolved_event_count": unresolved,
        "total": count,
        "items": items,
    }


def read_limit_birth_keys(
    config: Mapping[str, Any], *, session: date, cutoff: date
) -> tuple[str, frozenset[str]] | None:
    """独立读回事实名录的确认键，区分未生产与合法空集。"""
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            f"""
            SELECT d.assessment_status, d.confirmed_total, e.source_symbol
            FROM stock.limit_research_coverage_day d
            LEFT JOIN stock.limit_research_event e
              ON e.t0_session = d.trade_date AND e.currently_confirmed
            WHERE d.trade_date = %s AND NOT d.needs_refresh
              AND ({_BIRTH_COVERAGE_KEYS_COMPLETE})
            """,
            (session, cutoff),
        )
        rows = cursor.fetchall()
    if not rows:
        return None
    keys = frozenset(symbol for _, _, symbol in rows if symbol is not None)
    if len(keys) != rows[0][1]:
        raise ValueError("已确认涨停样本与日级覆盖不一致")
    return rows[0][0], keys


def replace_limit_birth_day(
    cursor: Any,
    *,
    session: date,
    coverage: LimitDayCoverage,
    births: Mapping[str, LimitBirth],
    disproven: Set[str],
    directory_capture_id: int | None,
    stock_basic_capture_id: int | None,
    source_scope_quality: str,
    computed_at: datetime,
) -> None:
    """原子替换本日分类，保住重复样本ID和暂时缺证的历史。"""
    confirmed = coverage.confirmed
    if confirmed != births.keys() or confirmed & disproven:
        raise ValueError("涨停确认、出生证据和纠错业务键不一致")
    cursor.execute(
        """
        SELECT source_symbol, listing_start FROM stock.limit_research_event
        WHERE t0_session = %s AND currently_confirmed
        """,
        (session,),
    )
    previous_births = dict(cursor.fetchall())
    membership_changed = previous_births != {
        symbol: birth.listing_start for symbol, birth in births.items()
    }
    cursor.execute(
        """
        SELECT assessment_status = 'COMPLETE' FROM stock.limit_research_coverage_day
        WHERE trade_date = %s
        """,
        (session,),
    )
    was_complete = cursor.fetchone() == (True,)
    if membership_changed or was_complete != (coverage.assessment_status == "COMPLETE"):
        cursor.execute(
            """
            UPDATE stock.limit_tracking_day SET needs_refresh = TRUE
            WHERE %s BETWEEN window_start AND trade_date
            """,
            (session,),
        )
    columns = (
        "directory_capture_id",
        "stock_basic_capture_id",
        "directory_status",
        "assessment_status",
        "source_scope_quality",
        *_ROSTER_COUNTS,
        "confirmed_outside_roster",
        "confirmed_total",
        "computed_at",
    )
    assignments = ", ".join(f"{key} = EXCLUDED.{key}" for key in columns[:-1])
    comparable_columns = columns[2:-1]
    previous_values = ", ".join(f"prior.{key}" for key in comparable_columns)
    incoming_values = ", ".join(f"EXCLUDED.{key}" for key in comparable_columns)
    placeholders = ", ".join("%s" for _ in range(len(columns) + 1))
    cursor.execute(
        f"""
        INSERT INTO stock.limit_research_coverage_day AS prior (trade_date, {", ".join(columns)})
        VALUES ({placeholders})
        ON CONFLICT (trade_date) DO UPDATE SET {assignments}, needs_refresh = FALSE,
            computed_at = CASE WHEN prior.needs_refresh OR %s
                                  OR ROW({previous_values}) IS DISTINCT FROM ROW({incoming_values})
                               THEN EXCLUDED.computed_at ELSE prior.computed_at END
        """,
        (
            session,
            directory_capture_id,
            stock_basic_capture_id,
            coverage.directory_status,
            coverage.assessment_status,
            source_scope_quality,
            *((coverage.roster_counts or {}).get(key) for key in _ROSTER_COUNTS),
            len(coverage.extra_confirmed)
            if coverage.extra_confirmed is not None
            else None,
            len(confirmed),
            computed_at,
            membership_changed,
        ),
    )
    cursor.execute(
        "DELETE FROM stock.limit_research_coverage_board_day WHERE trade_date = %s",
        (session,),
    )
    if coverage.board_counts:
        placeholders = ", ".join("%s" for _ in range(len(_BOARD_COUNTS) + 2))
        cursor.executemany(
            f"""
            INSERT INTO stock.limit_research_coverage_board_day
                (trade_date, board, {", ".join(_BOARD_COUNTS)})
            VALUES ({placeholders})
            """,
            [
                (session, board, *(counts[key] for key in _BOARD_COUNTS))
                for board, counts in coverage.board_counts.items()
            ],
        )
    if disproven:
        cursor.execute(
            """
            UPDATE stock.limit_research_event
            SET currently_confirmed = FALSE, withdrawn = TRUE, evidence_changed_at = %s
            WHERE t0_session = %s AND source_symbol = ANY(%s::text[]) AND NOT withdrawn
            RETURNING limit_event_id
            """,
            (computed_at, session, sorted(disproven)),
        )
        withdrawn_ids = [row[0] for row in cursor.fetchall()]
        for table, key in (
            ("limit_catalyst_assessment", "limit_event_id"),
            ("limit_research_outcome", "limit_event_id"),
            ("limit_event_observation", "limit_event_id"),
            ("limit_stock_day", "latest_t0_event_id"),
        ):
            cursor.execute(
                f"DELETE FROM stock.{table} WHERE {key} = ANY(%s::bigint[])",
                (withdrawn_ids,),
            )
    cursor.execute(
        """
        UPDATE stock.limit_research_event
        SET currently_confirmed = FALSE, evidence_changed_at = %s
        WHERE t0_session = %s AND currently_confirmed
          AND NOT (source_symbol = ANY(%s::text[]))
        """,
        (computed_at, session, sorted(confirmed)),
    )
    if not births:
        return
    cursor.executemany(
        """
        INSERT INTO stock.limit_research_event AS prior
            (source_symbol, t0_session, board_at_t0, outside_roster,
             currently_confirmed, raw_source_capture_id, raw_limit_price, raw_t0_close,
             first_recorded_at, evidence_changed_at, t0_evidence_quality, identity_quality, identity_reason,
             listing_start, t0_streak_lower_bound, t0_streak_exact, t0_one_word)
        VALUES (%s, %s, %s, %s, TRUE, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_symbol, t0_session) DO UPDATE SET
            board_at_t0 = EXCLUDED.board_at_t0,
            outside_roster = EXCLUDED.outside_roster,
            currently_confirmed = TRUE,
            withdrawn = FALSE,
            raw_source_capture_id = EXCLUDED.raw_source_capture_id,
            raw_limit_price = EXCLUDED.raw_limit_price,
            raw_t0_close = EXCLUDED.raw_t0_close,
            evidence_changed_at = CASE WHEN ROW(
                prior.board_at_t0, prior.outside_roster, prior.currently_confirmed,
                prior.raw_limit_price, prior.raw_t0_close, prior.t0_evidence_quality,
                prior.identity_quality, prior.listing_start, prior.t0_streak_lower_bound,
                prior.t0_streak_exact, prior.t0_one_word
            ) IS DISTINCT FROM ROW(
                EXCLUDED.board_at_t0, EXCLUDED.outside_roster, EXCLUDED.currently_confirmed,
                EXCLUDED.raw_limit_price, EXCLUDED.raw_t0_close, EXCLUDED.t0_evidence_quality,
                EXCLUDED.identity_quality, EXCLUDED.listing_start, EXCLUDED.t0_streak_lower_bound,
                EXCLUDED.t0_streak_exact, EXCLUDED.t0_one_word
            ) THEN EXCLUDED.evidence_changed_at ELSE prior.evidence_changed_at END,
            t0_evidence_quality = EXCLUDED.t0_evidence_quality,
            identity_quality = EXCLUDED.identity_quality,
            identity_reason = EXCLUDED.identity_reason,
            listing_start = EXCLUDED.listing_start,
            t0_streak_lower_bound = EXCLUDED.t0_streak_lower_bound,
            t0_streak_exact = EXCLUDED.t0_streak_exact,
            t0_one_word = EXCLUDED.t0_one_word
        """,
        [
            (
                symbol,
                session,
                birth.board,
                symbol in coverage.extra_confirmed
                if coverage.extra_confirmed is not None
                else None,
                birth.raw_source_capture_id,
                birth.raw_limit_price,
                birth.raw_close,
                computed_at,
                computed_at,
                birth.evidence_quality,
                birth.identity_quality,
                birth.identity_reason,
                birth.listing_start,
                birth.streak_lower_bound,
                birth.streak_exact,
                birth.one_word,
            )
            for symbol, birth in sorted(births.items())
        ],
    )
