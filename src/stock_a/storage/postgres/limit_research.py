"""涨停专题覆盖与独立样本的 PostgreSQL 写入。"""

from collections.abc import Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from json import dumps
from pathlib import Path
from typing import Any

from stock_a.contracts.loader import load_market_reference_indices_contract

from stock_a.domain.formal_cohort_registration import classify_code_level_stock_identity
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
from stock_a.research.d0_price_facts import qfq_pair_economically_comparable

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
               SET relimit_count = NULL, relimit_count_lower_bound = 0,
                   ever_relimit = 'UNKNOWN', relimit_quality = 'NOT_COMPUTED'
            FROM stock.limit_event_observation m
            WHERE m.limit_event_id = o.limit_event_id AND m.trade_date = %s
              AND o.due_session <= %s
              AND m.age > 0 AND m.age <= o.horizon AND m.identity_state = 'CONTINUOUS'
              AND (%s::text[] IS NULL OR m.current_symbol = ANY(%s::text[]))
            """,
            (session, cutoff, symbols, symbols),
        )


def invalidate_limit_identity_revisions(cursor: Any, *, symbols: Sequence[str]) -> None:
    """撤下实际使用发生变化的证券身份事实的专题结果。"""
    cursor.execute(
        """
        UPDATE stock.limit_research_coverage_day d SET needs_refresh = TRUE
        WHERE EXISTS (
            SELECT 1 FROM stock.source_baostock_session_directory r
            WHERE r.session_date = d.trade_date AND r.source_capture_id = d.directory_capture_id
              AND r.source_symbol = ANY(%s::text[])
        ) OR EXISTS (
            SELECT 1 FROM stock.limit_research_event e
            WHERE e.t0_session = d.trade_date AND e.source_symbol = ANY(%s::text[])
        )
        """,
        (list(symbols), list(symbols)),
    )
    cursor.execute(
        """
        WITH affected_outcomes AS (
            DELETE FROM stock.limit_research_outcome o USING stock.limit_research_event e
            WHERE e.limit_event_id = o.limit_event_id AND e.source_symbol = ANY(%s::text[])
            RETURNING o.due_session
        ), affected_observations AS (
            SELECT m.trade_date FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            WHERE e.source_symbol = ANY(%s::text[])
            UNION SELECT due_session FROM affected_outcomes
        )
        UPDATE stock.limit_tracking_day d SET needs_refresh = TRUE
        WHERE d.trade_date IN (SELECT trade_date FROM affected_observations)
        """,
        (list(symbols), list(symbols)),
    )


def invalidate_limit_price_revisions(
    cursor: Any,
    *,
    changed: Sequence[tuple[str, date]],
    raw_changed: Sequence[tuple[str, date]],
) -> None:
    """在来源修订事务内撤下依赖变更键的观察与历史期限结果。"""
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
               SET sector_return = NULL, sector_excess = NULL, sector_quality = 'NOT_COMPUTED'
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
            JOIN changed k ON (k.source_symbol = s.source_symbol
                               AND k.trade_date IN (s.trade_date, s.previous_session))
               OR (k.source_symbol = birth.source_symbol AND k.trade_date = birth.t0_session)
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
        DELETE FROM stock.limit_research_outcome o USING stock.limit_research_event e,
            unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
        WHERE o.limit_event_id = e.limit_event_id AND e.source_symbol = k.source_symbol
          AND k.trade_date BETWEEN e.t0_session AND o.due_session
        """,
        params,
    )
    if raw_changed:
        cursor.execute(
            "UPDATE stock.limit_research_coverage_day SET needs_refresh = TRUE WHERE trade_date = ANY(%s::date[])",
            (sorted({day for _, day in raw_changed}),),
        )


def read_limit_refresh_days(
    config: Mapping[str, Any],
    *,
    through: date,
    candidates: Sequence[date],
    sessions: Sequence[date],
    repair_scope: Sequence[date] | None = None,
) -> tuple[set[date], set[date]]:
    """读取已失效日期和本批尚未完成的候选观察。"""
    restricted = list(repair_scope) if repair_scope is not None else None
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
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
            WHERE d.trade_date IS NULL
            """,
            (through, restricted, restricted, restricted, list(candidates)),
        )
        births = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            """
            SELECT d.trade_date FROM stock.limit_tracking_day d
            WHERE d.needs_refresh AND d.trade_date <= %s
              AND (%s::date[] IS NULL OR EXISTS (
                    SELECT 1 FROM unnest(%s::date[]) AS changed(day)
                    WHERE changed.day BETWEEN d.window_start AND d.trade_date
              ))
            UNION
            SELECT wanted.day
            FROM unnest(%s::date[]) AS wanted(day)
            LEFT JOIN stock.limit_tracking_day d ON d.trade_date = wanted.day
            WHERE d.trade_date IS NULL
              OR EXISTS (
                  SELECT 1
                  FROM stock.limit_research_event e
                  WHERE e.currently_confirmed AND e.t0_session BETWEEN d.window_start AND d.trade_date
                    AND NOT EXISTS (
                        SELECT 1 FROM stock.limit_event_observation m
                        WHERE m.trade_date = d.trade_date AND m.limit_event_id = e.limit_event_id
                    )
              )
              OR EXISTS (
                  SELECT 1
                  FROM (
                      SELECT m.current_symbol,
                             (ARRAY_AGG(m.limit_event_id ORDER BY m.age, m.limit_event_id DESC))[1] AS latest_id,
                             COUNT(*) AS member_count
                      FROM stock.limit_event_observation m
                      WHERE m.trade_date = d.trade_date AND m.current_symbol IS NOT NULL
                      GROUP BY m.current_symbol
                  ) expected
                  FULL JOIN (
                      SELECT source_symbol, latest_t0_event_id, active_event_count
                      FROM stock.limit_stock_day WHERE trade_date = d.trade_date
                  ) actual ON actual.source_symbol = expected.current_symbol
                  WHERE expected.latest_id IS DISTINCT FROM actual.latest_t0_event_id
                     OR expected.member_count IS DISTINCT FROM actual.active_event_count
              )
              OR EXISTS (
                  SELECT 1
                  FROM stock.limit_event_observation m
                  JOIN stock.limit_research_event e USING (limit_event_id)
                  WHERE m.trade_date = d.trade_date
                    AND (NOT e.currently_confirmed OR e.t0_session NOT BETWEEN d.window_start AND d.trade_date)
              )
            """,
            (through, restricted, restricted, list(candidates)),
        )
        tracking = {row[0] for row in cursor.fetchall()}
        expected = [
            (birth, horizon, due)
            for due, horizons in _limit_birth_horizons(sessions, candidates).items()
            for birth, horizon in horizons.items()
        ]
        if expected:
            birth_days, horizons, due_days = map(list, zip(*expected, strict=True))
            cursor.execute(
                """
                SELECT DISTINCT k.due
                FROM unnest(%s::date[], %s::smallint[], %s::date[]) AS k(birth, horizon, due)
                JOIN stock.limit_research_event e
                  ON e.t0_session = k.birth AND e.currently_confirmed
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = k.birth AND NOT c.needs_refresh
                WHERE NOT EXISTS (
                    SELECT 1 FROM stock.limit_research_outcome o
                    WHERE o.limit_event_id = e.limit_event_id AND o.horizon = k.horizon
                      AND o.due_session = k.due
                )
                """,
                (birth_days, horizons, due_days),
            )
            tracking.update(row[0] for row in cursor.fetchall())
    return births, tracking


def read_limit_birth_warmup_days(
    config: Mapping[str, Any], *, candidates: Sequence[date]
) -> set[date]:
    """仅复用候选前置会话中已存在的现役限价结果。"""
    if not candidates:
        return set()
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT DISTINCT l.target_session
            FROM stock.source_price_limit_day_facts l
            LEFT JOIN stock.limit_research_coverage_day d ON d.trade_date = l.target_session
            WHERE l.target_session = ANY(%s::date[])
              AND (d.trade_date IS NULL OR d.needs_refresh)
            """,
            (list(candidates),),
        )
        return {row[0] for row in cursor.fetchall()}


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
    config: Mapping[str, Any], *, session: date, sessions: Sequence[date]
) -> dict[str, Any]:
    """按同一快照报告出生、观察及已到期短键的实际覆盖。"""
    birth_horizons = _limit_birth_horizons(sessions, (session,))[session]
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT c.assessment_status, c.needs_refresh, c.confirmed_total,
                   d.needs_refresh, d.active_stock_count, d.unresolved_event_count,
                   d.observed_sessions
            FROM (SELECT %s::date AS trade_date) wanted
            LEFT JOIN stock.limit_research_coverage_day c USING (trade_date)
            LEFT JOIN stock.limit_tracking_day d USING (trade_date)
            """,
            (session,),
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
            """
            SELECT k.birth, k.horizon, c.assessment_status, c.needs_refresh,
                   COUNT(e.limit_event_id), COUNT(o.limit_event_id)
            FROM unnest(%s::date[], %s::smallint[]) AS k(birth, horizon)
            LEFT JOIN stock.limit_research_coverage_day c ON c.trade_date = k.birth
            LEFT JOIN stock.limit_research_event e ON e.t0_session = k.birth AND e.currently_confirmed
            LEFT JOIN stock.limit_research_outcome o
              ON o.limit_event_id = e.limit_event_id AND o.horizon = k.horizon AND o.due_session = %s
            GROUP BY k.birth, k.horizon, c.assessment_status, c.needs_refresh
            ORDER BY k.horizon
            """,
            (list(birth_horizons), list(birth_horizons.values()), session),
        )
        outcomes = [
            {
                "birth_session": birth,
                "horizon": horizon,
                "status": (
                    "NOT_COMPUTED"
                    if status is None or stale
                    else "COMPLETE"
                    if status == "COMPLETE" and generated == expected
                    else "PARTIAL"
                ),
                "confirmed_due": expected if status is not None and not stale else None,
                "generated": generated if status is not None and not stale else None,
            }
            for birth, horizon, status, stale, expected, generated in cursor.fetchall()
        ]
    return {
        "birth_status": birth_status
        if birth_status is not None and not birth_stale
        else "NOT_COMPUTED",
        "confirmed_t0": confirmed if not birth_stale else None,
        "tracking_status": (
            "NOT_COMPUTED"
            if tracking_stale is None or tracking_stale
            else "COMPLETE"
            if observed == ACTIVE_SESSION_COUNT + 1 and not unresolved
            else "PARTIAL"
        ),
        "active_stocks": active if tracking_stale is False else None,
        "unresolved_events": unresolved if tracking_stale is False else None,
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
    due: date,
    cutoff: date,
    stock_basic_capture_id: int,
) -> dict[tuple[str, date], tuple[str, Decimal | None]]:
    """读取 T0 已冻结的唯一主行业。任一成分缺合法端点便保留缺口。"""
    cursor.execute(
        """
        WITH assignment AS (
            SELECT o.source_symbol, b.t0_session, MIN(b.benchmark_ref_id) AS benchmark_ref_id
            FROM stock.formal_forward_benchmarks b
            JOIN stock.formal_research_observations o
              ON b.target_key = 'OBS:' || o.id::text AND b.t0_session = o.t0_session
            WHERE b.benchmark_kind = 'PRIMARY_INDUSTRY' AND o.entity_type = 'STOCK'
              AND o.source_symbol = ANY(%s::text[]) AND b.t0_session = ANY(%s::date[])
            GROUP BY o.source_symbol, b.t0_session
            HAVING COUNT(DISTINCT b.benchmark_ref_id) = 1
        ), basket AS (
            SELECT m.t0_session, m.benchmark_ref_id,
                   CASE WHEN COUNT(DISTINCT m.source_symbol) = COUNT(*)
                          AND COUNT(CASE WHEN c.capture_id IS NOT NULL
                                             AND proof.source_symbol IS NOT NULL
                                             AND m.t0_p0_quality = 'OBSERVED'
                                             AND m.coordinate_quality = 'OBSERVED'
                                             AND m.weight_numerator > 0
                                             AND m.weight_denominator > 0
                                          THEN 1 END) = COUNT(*)
                          AND MIN(m.weight_numerator::numeric / NULLIF(m.weight_denominator, 0))
                              = MAX(m.weight_numerator::numeric / NULLIF(m.weight_denominator, 0))
                        THEN AVG(p1.qfq_close / NULLIF(p0.qfq_close, 0) - 1)
                   END AS basket_return
            FROM stock.formal_forward_benchmark_members m
            JOIN (SELECT DISTINCT t0_session, benchmark_ref_id FROM assignment) a
              USING (t0_session, benchmark_ref_id)
            LEFT JOIN stock.source_raw_daily p0
              ON p0.source_symbol = m.source_symbol AND p0.session_date = m.t0_session
             AND p0.qfq_close > 0 AND p0.qfq_close_quality = 'OBSERVED'
            LEFT JOIN stock.source_raw_daily p1
              ON p1.source_symbol = m.source_symbol AND p1.session_date = %s
             AND p1.qfq_source_capture_id = p0.qfq_source_capture_id
             AND p1.qfq_close > 0 AND p1.qfq_close_quality = 'OBSERVED'
            LEFT JOIN stock.source_captures c
              ON c.capture_id = p1.qfq_source_capture_id AND c.provider = 'BAOSTOCK'
             AND c.range_end_session <= %s
            LEFT JOIN stock.source_baostock_stock_basic proof
              ON proof.source_capture_id = %s AND proof.source_symbol = m.source_symbol
             AND proof.field_quality = 'OBSERVED' AND proof.ipo_date <= m.t0_session
             AND (proof.out_date IS NULL OR proof.out_date > %s)
            WHERE m.benchmark_kind = 'PRIMARY_INDUSTRY'
            GROUP BY m.t0_session, m.benchmark_ref_id
        )
        SELECT a.source_symbol, a.t0_session, a.benchmark_ref_id, b.basket_return
        FROM assignment a JOIN basket b USING (t0_session, benchmark_ref_id)
        """,
        (list(symbols), list(birth_days), due, cutoff, stock_basic_capture_id, due),
    )
    return {
        (symbol, t0): (ref, result) for symbol, t0, ref, result in cursor.fetchall()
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
    index_contract = load_market_reference_indices_contract(
        Path(config["paths"]["configuration_root"])
    )
    benchmark = next(
        item
        for item in index_contract["indices"]
        if item["enabled"] and item["role"] == "PRIMARY_MARKET"
    )
    with _transaction(config, write=True) as (_, cursor, _):
        cursor.execute(
            """
            SELECT e.limit_event_id, e.source_symbol, e.t0_session, e.raw_source_capture_id,
                   m.current_symbol, m.identity_state
            FROM stock.limit_research_event e
            LEFT JOIN stock.limit_event_observation m
              ON m.limit_event_id = e.limit_event_id AND m.trade_date = %s
            WHERE e.t0_session = ANY(%s::date[]) AND e.currently_confirmed
            ORDER BY e.t0_session, e.limit_event_id
            """,
            (due, sorted(birth_days)),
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
            SELECT m.limit_event_id, m.trade_date, limits.close_limit_up
            FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_tracking_day d ON d.trade_date = m.trade_date
            JOIN stock.source_price_limit_day_facts limits
              ON limits.source_symbol = m.current_symbol AND limits.target_session = m.trade_date
            JOIN stock.source_raw_daily raw
              ON raw.source_symbol = limits.source_symbol AND raw.session_date = limits.target_session
             AND raw.raw_source_capture_id = limits.source_capture_id
            WHERE m.limit_event_id = ANY(%s::bigint[]) AND m.trade_date > e.t0_session
              AND m.trade_date <= %s AND m.identity_state = 'CONTINUOUS'
              AND (NOT d.needs_refresh OR m.trade_date = %s)
            """,
            ([row[0] for row in events], due, due),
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
                benchmark["source_symbol"],
                benchmark["official_code"],
                sorted({due, *birth_days}),
                cutoff,
            ),
        )
        index_points = dict(cursor.fetchall())
        cursor.execute(
            """
            SELECT o.source_symbol, b.t0_session, MIN(b.benchmark_ref_id),
                   MIN(b.benchmark_return_num), MIN(b.benchmark_return_den)
            FROM stock.formal_forward_benchmarks b
            JOIN stock.formal_research_observations o
              ON b.target_key = 'OBS:' || o.id::text AND o.t0_session = b.t0_session
            WHERE o.entity_type = 'STOCK' AND o.source_symbol = ANY(%s::text[])
              AND b.t0_session = ANY(%s::date[]) AND b.endpoint_session = %s
              AND b.benchmark_kind = 'PRIMARY_INDUSTRY' AND b.outcome_quality = 'OBSERVED'
              AND b.basket_member_count > 0 AND b.evaluable_member_count = b.basket_member_count
              AND b.benchmark_return_num IS NOT NULL AND b.benchmark_return_den > 0
            GROUP BY o.source_symbol, b.t0_session
            HAVING COUNT(DISTINCT ROW(b.benchmark_ref_id, b.benchmark_return_num, b.benchmark_return_den)) = 1
            """,
            (sorted({row[1] for row in events}), sorted(birth_days), due),
        )
        sector_comparisons = {
            (symbol, t0): (ref, numerator / denominator)
            for symbol, t0, ref, numerator, denominator in cursor.fetchall()
        }
        if stock_basic_capture_id is not None:
            for key, comparison in _read_fixed_industry_returns(
                cursor,
                symbols=sorted({row[1] for row in events}),
                birth_days=sorted(birth_days),
                due=due,
                cutoff=cutoff,
                stock_basic_capture_id=stock_basic_capture_id,
            ).items():
                if key not in sector_comparisons or comparison[1] is not None:
                    sector_comparisons[key] = comparison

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
            actual_return = (
                end_return if result["endpoint_kind"] == "ACTUAL_CLOSE" else None
            )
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
                issues["market"] = "MARKET_ENDPOINT_UNAVAILABLE"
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
                    result["endpoint_kind"],
                    result["endpoint_quality"],
                    result["quote_age_sessions"],
                    state or "UNKNOWN",
                    _decimal_fraction(result["mfe"]),
                    _decimal_fraction(result["mae"]),
                    _decimal_fraction(result["mdd"]),
                    result["peak_age"],
                    quality["mfe"],
                    quality["mae"],
                    quality["mdd"],
                    quality["mdd"],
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
                    benchmark["source_symbol"],
                    "NON_PIT" if market_return is not None else "UNKNOWN",
                    sector_ref,
                    sector_return,
                    sector_excess,
                    "NON_PIT" if sector_return is not None else "UNKNOWN",
                )
            )
        cursor.executemany(
            """
            INSERT INTO stock.limit_research_outcome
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
                metric_issues = EXCLUDED.metric_issues, computed_at = EXCLUDED.computed_at
            """,
            inserts,
        )

    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT outcome.limit_event_id, outcome.horizon, outcome.due_session
            FROM stock.limit_research_outcome outcome
            JOIN stock.limit_research_event event USING (limit_event_id)
            WHERE event.currently_confirmed AND event.t0_session = ANY(%s::date[])
              AND outcome.due_session = %s
            """,
            (sorted(birth_days), due),
        )
        actual_keys = set(cursor.fetchall())
    expected_keys = {(event_id, birth_days[t0], due) for event_id, _, t0, *_ in events}
    if actual_keys != expected_keys:
        raise RuntimeError("涨停期限结果独立读回与应到期业务键不一致")
    return len(actual_keys)


def _observed_return(
    prices: Mapping[tuple[str, date], Mapping[str, Any]],
    symbol: str,
    start: date | None,
    end: date,
    *,
    adjacent: bool = False,
) -> tuple[Decimal | None, str]:
    if start == end:
        return (
            (Decimal(0), "OBSERVED") if (symbol, end) in prices else (None, "UNKNOWN")
        )
    base = prices.get((symbol, start))
    current = prices.get((symbol, end))
    if not base or not current:
        return None, "UNKNOWN"
    comparable = (
        qfq_pair_economically_comparable(base, current)
        if adjacent
        else base["qfq_source_capture_id"] == current["qfq_source_capture_id"]
    )
    if not comparable:
        return None, "UNKNOWN"
    return current["qfq_close"] / base["qfq_close"] - 1, "NON_PIT"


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
        )
        UPDATE stock.limit_stock_day s
        SET change_kinds = array_remove(array_remove(s.change_kinds, 'RPS_IMPROVE'), 'RPS_WEAKEN')
            || ARRAY(SELECT kind FROM changes WHERE source_symbol = s.source_symbol ORDER BY kind)
        WHERE s.trade_date = %s
        """,
        (session, session),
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
            SELECT m.limit_event_id, proof.anchor_id, proof.pullback_session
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
            RETURNING m.current_symbol, m.restart_anchor_id
        ), changes AS (
            SELECT source_symbol, kind FROM transitions
            UNION
            SELECT current_symbol, 'RESTART_CANDIDATE'
            FROM saved_proofs WHERE restart_anchor_id IS NOT NULL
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
        )
        UPDATE stock.limit_stock_day s
        SET change_kinds = ARRAY(
            SELECT unnest(s.change_kinds) EXCEPT
            SELECT unnest(ARRAY[
                'STRUCTURE_BREAK', 'RECOVERY', 'PULLBACK', 'RESTART_CANDIDATE', 'PLATFORM_BREAKOUT'
            ])
        ) || ARRAY(SELECT kind FROM changes WHERE source_symbol = s.source_symbol ORDER BY kind)
        FROM scope
        WHERE s.trade_date = scope.day
          AND (scope.symbols IS NULL OR s.source_symbol = ANY(scope.symbols))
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
        needed_days = {session, *(items[-1].birth.t0 for items in active.values())}
        if previous is not None:
            needed_days.add(previous)
        cursor.execute(
            """
            SELECT r.*
            FROM stock.source_raw_daily r
            JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
            WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date = ANY(%s::date[])
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
              AND r.qfq_close > 0 AND r.qfq_close_quality = 'OBSERVED'
            """,
            (sorted(active), sorted(needed_days), cutoff),
        )
        columns = [col.name for col in cursor.description]
        prices = {}
        for row in cursor.fetchall():
            record = dict(zip(columns, row, strict=True))
            prices[record["source_symbol"], record["session_date"]] = record
        cursor.execute(
            """
            SELECT source_symbol, close_limit_up, close_limit_down, touched_limit_up
            FROM stock.source_price_limit_day_facts
            WHERE target_session = %s AND source_symbol = ANY(%s::text[])
            """,
            (session, sorted(active)),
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
            day_return = _observed_return(prices, symbol, prior, session, adjacent=True)
            latest_return = _observed_return(prices, symbol, latest.birth.t0, session)
            up, down, touched = limits.get(symbol, ("UNKNOWN", "UNKNOWN", "UNKNOWN"))
            changes = []
            if latest.age == 0:
                changes.append("RE_LIMIT" if first.age > 0 else "NEW_LIMIT")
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
        roster = set(directory) if directory else None
        directory_reconciled = (
            directory_reconciled
            and roster is not None
            and len(directory_rows) == len(directory)
        )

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
                SELECT b.source_symbol, b.board, b.security_type, b.ipo_date,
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
            SELECT wanted.source_symbol, b.board, b.security_type, b.ipo_date,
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
            listing_proven = (
                basic_quality != "CONFLICT_QUARANTINED"
                and ipo_date is not None
                and ipo_date <= session
                and (out_date is None or session < out_date)
            )
            is_st = (
                (st == "1") if st_quality == "OBSERVED" and st in {"0", "1"} else None
            )
            if close_up == "TRUE" and (
                close_quality != "OBSERVED" or close is None or close <= 0 or not upper
            ):
                close_up = "UNKNOWN"
            evidence_by_symbol[symbol] = LimitDayEvidence(
                None if board_conflict else board,
                security_type if basic_quality != "CONFLICT_QUARANTINED" else None,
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
        coverage = classify_limit_day(
            roster=roster,
            roster_reconciled=directory_reconciled,
            evidence_by_symbol=evidence_by_symbol,
        )
        births = {
            symbol: birth_candidates[symbol]
            for symbol in coverage.roster_confirmed | coverage.extra_confirmed
        }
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
                  AND o.entity_type = 'STOCK' AND o.t0_session = ANY(%s::date[])
                  AND o.t0_session >= e.listing_start
                  AND o.enrollment_kind IN ('ENTRY', 'REENTRY')
                ORDER BY e.source_symbol, quality, o.t0_session, o.id
                """,
                (session, list(discovery_window)),
            )
            found = {
                symbol: (day, quality) for symbol, day, quality in cursor.fetchall()
            }
            ages = {
                day: len(discovery_window) - offset
                for offset, day in enumerate(discovery_window)
            }
            discovery_rows = []
            for symbol in births:
                day, quality = found.get(symbol, (None, "NOT_COMPUTED"))
                discovery_rows.append((day, ages.get(day), quality, session, symbol))
            cursor.executemany(
                """
                UPDATE stock.limit_research_event
                SET early_discovery_session = %s, early_discovery_age = %s, early_discovery_quality = %s
                WHERE t0_session = %s AND source_symbol = %s
                """,
                discovery_rows,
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
            amount_sessions = (*pre_window, session)
            cursor.execute(
                """
                SELECT r.source_symbol, r.session_date, r.bar_status,
                       r.raw_tradestatus_value, r.raw_tradestatus_quality,
                       r.raw_amount, r.raw_amount_quality, r.raw_amount_reason,
                       r.amount_quality, r.amount_reason
                FROM stock.source_raw_daily r
                JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
                WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date = ANY(%s::date[])
                  AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
                """,
                (sorted(births), list(amount_sessions), cutoff),
            )
            columns = [col.name for col in cursor.description]
            raw_history = {}
            for raw in cursor.fetchall():
                row = dict(zip(columns, raw, strict=True))
                raw_history[row["source_symbol"], row["session_date"]] = row
            profiles = []
            for symbol in births:
                returns, position, quality = pre_limit_profile(
                    pre_window, history.get(symbol, {})
                )
                listing_start = births[symbol].listing_start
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
                        _decimal_fraction(ratio.value) if ratio else None,
                        "OBSERVED" if ratio and ratio.value is not None else "UNKNOWN",
                        pre_window[0],
                        pre_window[-1],
                        session,
                        symbol,
                    )
                )
            cursor.executemany(
                """
                UPDATE stock.limit_research_event
                SET pre_ret5 = %s, pre_ret10 = %s, pre_ret20 = %s, pre_ret30 = %s,
                    pre_position20 = %s, pre_position20_quality = %s,
                    t0_amount_ratio20 = %s, t0_amount_ratio20_quality = %s,
                    profile_window_start = %s, profile_window_end = %s
                WHERE t0_session = %s AND source_symbol = %s
                """,
                profiles,
            )
    return coverage


def read_limit_birth_day(
    config: Mapping[str, Any],
    *,
    session: date,
    board: str | None,
    offset: int,
    limit: int,
    symbol: str | None = None,
) -> dict[str, Any]:
    """读取已物化日覆盖和同一个事务快照中的独立样本。"""
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            "SELECT * FROM stock.limit_research_coverage_day WHERE trade_date = %s AND NOT needs_refresh",
            (session,),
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
            SELECT e.*, {_BIRTH_ACTIVITY}
            FROM stock.limit_research_event e {_BIRTH_ACTIVITY_JOIN} {predicate}
            ORDER BY e.source_symbol, e.limit_event_id
            OFFSET %s LIMIT %s
            """,
            (*params, offset, limit),
        )
        columns = [col.name for col in cursor.description]
        items = [dict(zip(columns, item, strict=True)) for item in cursor.fetchall()]
    return {
        "target_session": session,
        "status": coverage["assessment_status"],
        "coverage": coverage,
        "boards": boards,
        "total": total,
        "items": items,
    }


def read_limit_event(
    config: Mapping[str, Any],
    *,
    event_id: int,
    as_of: date,
    research_date: date,
    sessions: Sequence[date],
) -> dict[str, Any]:
    """读取一个T0的有界观察、期限结局及实际时间可见的归因证据。"""
    clock = datetime.combine(
        research_date + timedelta(days=1), time.min, tzinfo=timezone(timedelta(hours=8))
    )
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
            """,
            (event_id, as_of),
        )
        events = rows()
        if not events:
            return {"status": "NOT_COMPUTED", "event": None}
        event = events[0]
        t0_index = sessions.index(event["t0_session"])
        as_of_index = sessions.index(as_of)
        visible = sessions[
            max(0, t0_index - ACTIVE_SESSION_COUNT) : min(
                as_of_index, t0_index + ACTIVE_SESSION_COUNT
            )
            + 1
        ]
        cursor.execute(
            """
            SELECT m.*
            FROM stock.limit_event_observation m
            JOIN stock.limit_tracking_day d USING (trade_date)
            WHERE m.limit_event_id = %s AND m.trade_date <= %s AND NOT d.needs_refresh
            ORDER BY m.trade_date
            """,
            (event_id, as_of),
        )
        observations = rows()
        cursor.execute(
            """
            SELECT * FROM stock.limit_research_outcome
            WHERE limit_event_id = %s AND due_session <= %s ORDER BY horizon
            """,
            (event_id, as_of),
        )
        outcomes = {row["horizon"]: row for row in rows()}
        cursor.execute(
            """
            SELECT a.* FROM stock.limit_catalyst_assessment a
            WHERE a.limit_event_id = %s AND a.research_date <= %s AND a.accepted_at < %s
            ORDER BY a.research_date DESC LIMIT 1
            """,
            (event_id, research_date, clock),
        )
        assessments = rows()
        assessment = assessments[0] if assessments else None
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
            evidence = rows()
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
        cursor.execute(
            """
            SELECT r.session_date, r.qfq_open, r.qfq_high, r.qfq_low, r.qfq_close,
                   r.qfq_source_capture_id
            FROM stock.source_raw_daily r
            JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
            WHERE r.source_symbol = %s AND r.session_date = ANY(%s::date[])
              AND c.provider = 'BAOSTOCK'
              AND r.qfq_open_quality = 'OBSERVED' AND r.qfq_high_quality = 'OBSERVED'
              AND r.qfq_low_quality = 'OBSERVED' AND r.qfq_close_quality = 'OBSERVED'
            ORDER BY r.session_date
            """,
            (event["source_symbol"], allowed),
        )
        price_rows = {row["session_date"]: row for row in rows()}
    birth_price = price_rows.get(event["t0_session"])
    birth_capture = birth_price["qfq_source_capture_id"] if birth_price else None
    candles = [
        price_rows[day]
        if day in price_rows
        and price_rows[day]["qfq_source_capture_id"] == birth_capture
        else {"session_date": day, "status": "UNKNOWN"}
        for day in visible
    ]
    for term in OUTCOME_HORIZONS:
        if term not in outcomes:
            index = t0_index + term
            outcomes[term] = {
                "horizon": term,
                "due_session": sessions[index] if index < len(sessions) else None,
                "status": "NOT_DUE" if index > as_of_index else "NOT_COMPUTED",
            }
    return {
        "status": "AVAILABLE" if event["currently_confirmed"] else "PARTIAL",
        "event": event,
        "as_of": as_of,
        "research_date": research_date,
        "observations": observations,
        "outcomes": [outcomes[term] for term in OUTCOME_HORIZONS],
        "assessment": assessment,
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
    mature_birth_through: date | None,
    horizon: int,
    group_by: str,
    view: str = "RETROSPECTIVE",
    sample_group: str | None = None,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """仅聚合现存期限行，同时独立统计已到期却缺行的样本。"""
    group_column = {
        "board": "e.board_at_t0",
        "all": "'ALL'::text",
        "streak": """
            CASE WHEN e.t0_streak_exact IS NOT NULL THEN 'EXACT'
                 WHEN e.t0_streak_lower_bound IS NOT NULL THEN 'LOWER_BOUND_ONLY'
                 ELSE 'UNKNOWN' END
        """,
        "one_word": "e.t0_one_word",
        "early": "e.early_discovery_quality",
        "catalyst": "COALESCE(assessment.attribution_grade, 'UNKNOWN')",
        "financial": "COALESCE(financial.change_kind, 'UNKNOWN')",
        "market": "COALESCE(environment.raw_label, 'UNKNOWN')",
    }[group_by]
    group_join = {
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
                  AND a.accepted_at < (bounds.as_of + 1)::timestamp AT TIME ZONE 'Asia/Shanghai'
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
            percentile_cont(0.75) WITHIN GROUP (ORDER BY {metric}) AS {metric}_p75"""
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
            WITH bounds AS (SELECT %s::date AS as_of, %s::timestamptz AS saved_before),
            base AS (
                SELECT {group_column} AS group_key,
                       e.limit_event_id, e.source_symbol, e.t0_session,
                       COALESCE(e.t0_session <= %s, FALSE) AS due,
                       o.limit_event_id AS generated_id, o.endpoint_kind, e.early_discovery_quality,
                       CASE WHEN o.endpoint_kind = 'ACTUAL_CLOSE'
                            THEN o.end_return END AS end_return,
                       o.mfe, o.mae, o.mdd, o.market_excess, o.sector_excess,
                       o.ever_relimit, o.relimit_count, o.relimit_quality, o.peak_age,
                       CASE WHEN o.endpoint_kind = 'VERIFIED_TERMINAL_VALUE' THEN o.end_return END AS terminal_return,
                       CASE WHEN o.endpoint_kind = 'SUSPENSION_ESTIMATE' THEN o.end_return END AS estimated_return
                FROM stock.limit_research_event e
                CROSS JOIN bounds
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                LEFT JOIN stock.limit_research_outcome o
                  ON o.limit_event_id = e.limit_event_id AND o.horizon = %s
                 AND o.due_session <= %s
                 AND (%s::timestamptz IS NULL OR o.computed_at < %s)
                {group_join}
                WHERE e.currently_confirmed AND e.t0_session BETWEEN %s AND %s
                  AND (%s::timestamptz IS NULL OR e.first_recorded_at < %s)
                  AND (%s::timestamptz IS NULL OR c.computed_at < %s)
            )
    """
    params = (
        as_of,
        saved_before,
        mature_birth_through,
        horizon,
        as_of,
        saved_before,
        saved_before,
        start,
        end,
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
                   COUNT(DISTINCT source_symbol) AS stocks,
                   COUNT(DISTINCT t0_session) AS sessions,
                   COUNT(*) FILTER (WHERE early_discovery_quality = 'OBSERVED') AS early_observed,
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
            SELECT COUNT(*) AS evaluated_sessions,
                   COUNT(*) FILTER (WHERE assessment_status = 'COMPLETE') AS complete_sessions,
                   COUNT(close_not_limit_up) AS sessions_with_roster_counts,
                   SUM(close_not_limit_up) AS confirmed_non_limit_stock_days,
                   SUM(assessable) AS assessable_stock_days
            FROM stock.limit_research_coverage_day
            WHERE trade_date BETWEEN %s AND %s AND NOT needs_refresh
              AND (%s::timestamptz IS NULL OR computed_at < %s)
            """,
            (start, end, saved_before, saved_before),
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
    for item in items:
        for metric in metric_columns:
            item[f"{metric}_unknown"] = item["generated"] - item[f"{metric}_n"]
        item["end_return_unknown"] -= (
            item["estimated_return_n"] + item["terminal_return_n"]
        )
        for name, numerator, denominator in (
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
        "status": "AVAILABLE" if items else "NOT_COMPUTED",
        "as_of": as_of,
        "horizon": horizon,
        "group_by": group_by,
        "group_quality": (
            "HISTORY_UNAVAILABLE" if saved_before is not None else "NON_PIT"
        )
        if group_by == "market"
        else None,
        "view": view,
        "saved_before": saved_before,
        "scope_comparison": comparison,
        "items": items,
    }


def read_limit_tracking(
    config: Mapping[str, Any],
    *,
    session: date,
    offset: int,
    limit: int,
    changes_only: bool = False,
    change_kind: str | None = None,
    symbol: str | None = None,
) -> dict[str, Any]:
    """在同一只读事务内读取追踪总数、页和每只股票的独立样本。"""
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT observed_sessions, active_stock_count, unresolved_event_count
            FROM stock.limit_tracking_day WHERE trade_date = %s AND NOT needs_refresh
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
        observed, count, unresolved = summary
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
            ORDER BY latest_t0_session DESC, source_symbol OFFSET %s LIMIT %s
            """,
            (*params, offset, limit),
        )
        columns = [col.name for col in cursor.description]
        items = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        cursor.execute(
            """
            SELECT m.current_symbol, m.limit_event_id, e.source_symbol AS birth_symbol,
                   e.t0_session, m.age, m.identity_state, e.raw_limit_price,
                   m.restart_anchor_id, m.restart_pullback_session,
                   CASE WHEN p0.qfq_close > 0 AND pd.qfq_close > 0
                             AND p0.qfq_source_capture_id = pd.qfq_source_capture_id
                        THEN pd.qfq_close / p0.qfq_close - 1 END AS return_since_t0
            FROM stock.limit_event_observation m
            JOIN stock.limit_research_event e USING (limit_event_id)
            JOIN stock.limit_research_coverage_day c ON c.trade_date = e.t0_session AND NOT c.needs_refresh
            LEFT JOIN stock.source_raw_daily p0 ON p0.session_date = e.t0_session
              AND p0.source_symbol = e.source_symbol AND p0.qfq_close_quality = 'OBSERVED'
            LEFT JOIN stock.source_raw_daily pd ON pd.session_date = m.trade_date
              AND pd.source_symbol = m.current_symbol AND pd.qfq_close_quality = 'OBSERVED'
            WHERE m.trade_date = %s AND m.current_symbol = ANY(%s::text[])
            ORDER BY m.current_symbol, e.t0_session DESC, m.limit_event_id DESC
            """,
            (session, [item["source_symbol"] for item in items]),
        )
        columns = [col.name for col in cursor.description]
        members: dict[str, list[dict[str, Any]]] = {}
        for row in cursor.fetchall():
            member = dict(zip(columns, row, strict=True))
            member["return_since_t0_quality"] = (
                "NON_PIT" if member["return_since_t0"] is not None else "UNKNOWN"
            )
            members.setdefault(member["current_symbol"], []).append(member)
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
    config: Mapping[str, Any], *, session: date
) -> frozenset[str] | None:
    """独立读回事实名录的确认键，区分未生产与合法空集。"""
    with _transaction(config, write=False) as (_, cursor, _):
        cursor.execute(
            """
            SELECT c.confirmed_total, e.source_symbol
            FROM stock.limit_research_coverage_day c
            LEFT JOIN stock.limit_research_event e
              ON e.t0_session = c.trade_date AND e.currently_confirmed
            WHERE c.trade_date = %s AND NOT c.needs_refresh
            """,
            (session,),
        )
        rows = cursor.fetchall()
    if not rows:
        return None
    keys = frozenset(symbol for _, symbol in rows if symbol is not None)
    if len(keys) != rows[0][0]:
        raise ValueError("已确认涨停样本与日级覆盖不一致")
    return keys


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
    confirmed = coverage.roster_confirmed | coverage.extra_confirmed
    if confirmed != births.keys() or confirmed & disproven:
        raise ValueError("涨停确认、出生证据和纠错业务键不一致")
    cursor.execute(
        """
        SELECT source_symbol FROM stock.limit_research_event
        WHERE t0_session = %s AND currently_confirmed
        """,
        (session,),
    )
    previous_confirmed = {row[0] for row in cursor.fetchall()}
    if previous_confirmed != confirmed:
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
    assignments = ", ".join(f"{key} = EXCLUDED.{key}" for key in columns)
    placeholders = ", ".join("%s" for _ in range(len(columns) + 1))
    cursor.execute(
        f"""
        INSERT INTO stock.limit_research_coverage_day (trade_date, {", ".join(columns)})
        VALUES ({placeholders})
        ON CONFLICT (trade_date) DO UPDATE SET {assignments}, needs_refresh = FALSE
        """,
        (
            session,
            directory_capture_id,
            stock_basic_capture_id,
            coverage.directory_status,
            coverage.assessment_status,
            source_scope_quality,
            *((coverage.roster_counts or {}).get(key) for key in _ROSTER_COUNTS),
            len(coverage.extra_confirmed),
            len(confirmed),
            computed_at,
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
            DELETE FROM stock.limit_research_event
            WHERE t0_session = %s AND source_symbol = ANY(%s::text[])
            """,
            (session, sorted(disproven)),
        )
    cursor.execute(
        """
        UPDATE stock.limit_research_event SET currently_confirmed = FALSE
        WHERE t0_session = %s AND currently_confirmed
          AND NOT (source_symbol = ANY(%s::text[]))
        """,
        (session, sorted(confirmed)),
    )
    if not births:
        return
    cursor.executemany(
        """
        INSERT INTO stock.limit_research_event
            (source_symbol, t0_session, board_at_t0, outside_roster,
             currently_confirmed, raw_source_capture_id, raw_limit_price, raw_t0_close,
             first_recorded_at, t0_evidence_quality, identity_quality, identity_reason,
             listing_start, t0_streak_lower_bound, t0_streak_exact, t0_one_word)
        VALUES (%s, %s, %s, %s, TRUE, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_symbol, t0_session) DO UPDATE SET
            board_at_t0 = EXCLUDED.board_at_t0,
            outside_roster = EXCLUDED.outside_roster,
            currently_confirmed = TRUE,
            raw_source_capture_id = EXCLUDED.raw_source_capture_id,
            raw_limit_price = EXCLUDED.raw_limit_price,
            raw_t0_close = EXCLUDED.raw_t0_close,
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
                symbol in coverage.extra_confirmed,
                birth.raw_source_capture_id,
                birth.raw_limit_price,
                birth.raw_close,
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
