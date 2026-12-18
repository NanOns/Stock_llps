"""涨停专题覆盖与独立样本的 PostgreSQL 写入。"""

from bisect import bisect_left
from collections import Counter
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


def _merge_limit_inval(
    target: dict[str, Any],
    *,
    table: str,
    row_count: int = 0,
    deleted_days: Sequence[date] | Set[date] = (),
    invalidated_days: Sequence[date] | Set[date] = (),
    deleted_counts_by_day: Mapping[date, int] | None = None,
) -> None:
    if row_count > 0:
        target["deleted_by_table"][table] = target["deleted_by_table"].get(
            table, 0
        ) + int(row_count)
    if deleted_counts_by_day:
        day_counts_map = target.setdefault(
            "deleted_counts_by_table_session", {}
        ).setdefault(table, {})
        valid_days: set[date] = set()
        for d, cnt in deleted_counts_by_day.items():
            c_int = int(cnt or 0)
            if type(d) is date and c_int > 0:
                day_counts_map[d] = day_counts_map.get(d, 0) + c_int
                valid_days.add(d)
        if valid_days:
            target["deleted_days_by_table"].setdefault(table, set()).update(valid_days)
            target["invalidated_days_by_table"].setdefault(table, set()).update(
                valid_days
            )
    elif deleted_days:
        valid_list = [d for d in deleted_days if type(d) is date]
        valid = set(valid_list)
        if valid:
            target["deleted_days_by_table"].setdefault(table, set()).update(valid)
            target["invalidated_days_by_table"].setdefault(table, set()).update(valid)
            if row_count > 0:
                day_counts_map = target.setdefault(
                    "deleted_counts_by_table_session", {}
                ).setdefault(table, {})
                if isinstance(deleted_days, Sequence) and len(valid_list) == int(
                    row_count
                ):
                    for d, c_int in Counter(valid_list).items():
                        day_counts_map[d] = day_counts_map.get(d, 0) + c_int
                elif len(valid) == 1:
                    only_day = next(iter(valid))
                    day_counts_map[only_day] = day_counts_map.get(only_day, 0) + int(
                        row_count
                    )
    if invalidated_days:
        valid = {d for d in invalidated_days if type(d) is date}
        if valid:
            target["invalidated_days_by_table"].setdefault(table, set()).update(valid)


def _new_limit_inval_report() -> dict[str, Any]:
    return {
        "deleted_by_table": {},
        "deleted_days_by_table": {},
        "deleted_counts_by_table_session": {},
        "invalidated_days_by_table": {},
        "changed_symbols": set(),
    }


def _merge_limit_inval_reports(
    reports: Sequence[Mapping[str, Any] | None],
) -> dict[str, Any]:
    """合并多个涨停专题失效报告，保留每张表的真实删行数、逐日删行数、物理删除日与受影响业务日。"""
    merged = _new_limit_inval_report()
    for rep in reports:
        if not isinstance(rep, Mapping):
            continue
        del_counts = rep.get("deleted_by_table") or {}
        del_days_map = rep.get("deleted_days_by_table") or {}
        del_counts_by_day_map = rep.get("deleted_counts_by_table_session") or {}
        inv_days_map = rep.get("invalidated_days_by_table") or {}
        changed_syms = rep.get("changed_symbols") or ()
        if changed_syms:
            merged["changed_symbols"].update(
                str(s).strip().upper() for s in changed_syms if s
            )
        for tbl in (
            set(del_counts)
            | set(del_days_map)
            | set(del_counts_by_day_map)
            | set(inv_days_map)
        ):
            _merge_limit_inval(
                merged,
                table=str(tbl),
                row_count=int(del_counts.get(tbl, 0) or 0),
                deleted_days=del_days_map.get(tbl) or (),
                invalidated_days=inv_days_map.get(tbl) or (),
                deleted_counts_by_day=del_counts_by_day_map.get(tbl) or None,
            )
    return merged


def limit_schema_ready_in_cursor(cursor: Any) -> bool:
    """检查涨停专题全部核心物理表（0121—0126）是否已齐备；合法旧 0118/0119/0120 返回 False。"""
    cursor.execute(
        """
        SELECT to_regclass('stock.limit_research_outcome') IS NOT NULL
           AND to_regclass('stock.limit_stock_board_change') IS NOT NULL
        """
    )
    row = cursor.fetchone()
    return bool(row and row[0])


def locate_limit_basket_outcome_keys_in_cursor(
    cursor: Any,
    *,
    changed: Sequence[tuple[str, date]] = (),
    identity_periods: Sequence[tuple[str, date | None]] = (),
) -> tuple[tuple[int, int], ...]:
    """在上游清理 formal_forward_benchmark_members 前，精确定位受共享固定行业篮子影响的 (limit_event_id, horizon)。"""
    keys: set[tuple[int, int]] = set()
    if changed:
        unique_changed = sorted(
            {
                (str(sym).strip().upper(), day)
                for sym, day in changed
                if sym and type(day) is date
            }
        )
        if unique_changed:
            symbols, days = map(list, zip(*unique_changed, strict=True))
            cursor.execute(
                """
                WITH changed AS (
                    SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
                ), changed_baskets AS (
                    SELECT DISTINCT member.t0_session, member.benchmark_ref_id, k.trade_date
                    FROM stock.formal_forward_benchmark_members member
                    JOIN changed k
                      ON k.source_symbol = member.source_symbol
                     AND k.trade_date >= member.t0_session
                    WHERE member.benchmark_kind = 'PRIMARY_INDUSTRY'
                )
                SELECT DISTINCT o.limit_event_id, o.horizon
                FROM stock.limit_research_outcome o
                JOIN stock.limit_research_event e
                  ON e.limit_event_id = o.limit_event_id
                WHERE EXISTS (
                    SELECT 1 FROM changed_baskets b
                    WHERE b.t0_session = e.t0_session
                      AND b.benchmark_ref_id = o.sector_benchmark_ref
                      AND b.trade_date <= o.due_session
                )
                """,
                (symbols, days),
            )
            keys.update((int(r[0]), int(r[1])) for r in cursor.fetchall())
    if identity_periods:
        valid_periods = [
            (str(sym).strip().upper(), start)
            for sym, start in identity_periods
            if sym and (start is None or type(start) is date)
        ]
        if valid_periods:
            symbols, starts = map(list, zip(*valid_periods, strict=True))
            cursor.execute(
                """
                WITH changes AS (
                    SELECT * FROM unnest(%s::text[], %s::date[]) AS p(symbol, changed_from)
                )
                SELECT DISTINCT o.limit_event_id, o.horizon
                FROM stock.limit_research_outcome o
                JOIN stock.limit_research_event e
                  ON e.limit_event_id = o.limit_event_id
                WHERE EXISTS (
                    SELECT 1 FROM stock.formal_forward_benchmark_members m
                    JOIN changes p ON p.symbol = m.source_symbol
                    WHERE m.t0_session = e.t0_session
                      AND m.benchmark_kind = 'PRIMARY_INDUSTRY'
                      AND m.benchmark_ref_id = o.sector_benchmark_ref
                      AND (p.changed_from IS NULL OR p.changed_from <= o.due_session)
                )
                """,
                (symbols, starts),
            )
            keys.update((int(r[0]), int(r[1])) for r in cursor.fetchall())
    return tuple(sorted(keys))


def _mark_limit_coverage_needs_refresh_in_cursor(
    cursor: Any,
    days: Sequence[date] | Set[date],
    report: dict[str, Any],
    *,
    physical_delete: bool = False,
) -> list[date]:
    """保护真实 T0 事件父行与催化证据，标记覆盖待重核；仅显式物理清理时删除可再生板块汇总行。"""
    ordered = sorted({d for d in days if type(d) is date})
    if not ordered:
        return []
    cursor.execute(
        """
        UPDATE stock.limit_research_coverage_day
           SET needs_refresh = TRUE
         WHERE trade_date = ANY(%s::date[])
        RETURNING trade_date
        """,
        (ordered,),
    )
    marked = sorted({row[0] for row in cursor.fetchall() if type(row[0]) is date})
    if marked:
        _merge_limit_inval(
            report,
            table="stock.limit_research_coverage_day",
            invalidated_days=marked,
        )
        from .limit_commonality import (
            invalidate_limit_commonality_days_in_cursor,
            mark_limit_commonality_stale_in_cursor,
        )

        # 非破坏性标 STALE（阻断脏读）；显式物理清理时再删派生窄表行
        mark_limit_commonality_stale_in_cursor(cursor, sessions=marked)
        if physical_delete:
            invalidate_limit_commonality_days_in_cursor(cursor, sessions=marked)
            cursor.execute(
                """
                DELETE FROM stock.limit_research_coverage_board_day
                 WHERE trade_date = ANY(%s::date[])
                RETURNING trade_date
                """,
                (marked,),
            )
            board_rows = cursor.fetchall()
            if board_rows:
                _merge_limit_inval(
                    report,
                    table="stock.limit_research_coverage_board_day",
                    row_count=len(board_rows),
                    deleted_days=[row[0] for row in board_rows if type(row[0]) is date],
                )
    return marked


def _mark_limit_tracking_needs_refresh_in_cursor(
    cursor: Any, days: Sequence[date] | Set[date], report: dict[str, Any]
) -> list[date]:
    """非破坏性标记受影响观察日待刷新，不提前物理删除观察子行；所有正式 Reader 均受 NOT needs_refresh 门禁保护。"""
    ordered = sorted({d for d in days if type(d) is date})
    if not ordered:
        return []
    cursor.execute(
        """
        UPDATE stock.limit_tracking_day
           SET needs_refresh = TRUE
         WHERE trade_date = ANY(%s::date[])
        RETURNING trade_date
        """,
        (ordered,),
    )
    marked = sorted({row[0] for row in cursor.fetchall() if type(row[0]) is date})
    if marked:
        _merge_limit_inval(
            report,
            table="stock.limit_tracking_day",
            invalidated_days=marked,
        )
    return marked


def _delete_limit_tracking_days_in_cursor(
    cursor: Any, days: Sequence[date] | Set[date], report: dict[str, Any]
) -> list[date]:
    """按严格子表优先顺序物理删除受影响观察日的可再生派生行，不触碰真实事件与催化证据。"""
    ordered = sorted({d for d in days if type(d) is date})
    if not ordered:
        return []
    cursor.execute("SELECT to_regclass('stock.limit_stock_board_change') IS NOT NULL")
    has_board_change = bool(cursor.fetchone()[0])
    if has_board_change:
        cursor.execute(
            """
            DELETE FROM stock.limit_stock_board_change
             WHERE trade_date = ANY(%s::date[])
            RETURNING trade_date
            """,
            (ordered,),
        )
        bc_rows = cursor.fetchall()
        if bc_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_stock_board_change",
                row_count=len(bc_rows),
                deleted_days=[row[0] for row in bc_rows if type(row[0]) is date],
            )
    cursor.execute(
        """
        DELETE FROM stock.limit_stock_day
         WHERE trade_date = ANY(%s::date[])
        RETURNING trade_date
        """,
        (ordered,),
    )
    sd_rows = cursor.fetchall()
    if sd_rows:
        _merge_limit_inval(
            report,
            table="stock.limit_stock_day",
            row_count=len(sd_rows),
            deleted_days=[row[0] for row in sd_rows if type(row[0]) is date],
        )
    cursor.execute(
        """
        DELETE FROM stock.limit_event_observation
         WHERE trade_date = ANY(%s::date[])
        RETURNING trade_date
        """,
        (ordered,),
    )
    obs_rows = cursor.fetchall()
    if obs_rows:
        _merge_limit_inval(
            report,
            table="stock.limit_event_observation",
            row_count=len(obs_rows),
            deleted_days=[row[0] for row in obs_rows if type(row[0]) is date],
        )
    cursor.execute(
        """
        DELETE FROM stock.limit_tracking_day
         WHERE trade_date = ANY(%s::date[])
        RETURNING trade_date
        """,
        (ordered,),
    )
    td_rows = cursor.fetchall()
    td_raw_days = [row[0] for row in td_rows if type(row[0]) is date]
    td_days = sorted(set(td_raw_days))
    if td_rows:
        _merge_limit_inval(
            report,
            table="stock.limit_tracking_day",
            row_count=len(td_rows),
            deleted_days=td_raw_days,
        )
    return td_days


def limit_cleanup_observation_days(
    cursor: Any, *, sessions: Sequence[date], cutoff: date | None = None
) -> tuple[date, ...]:
    """定位实际使用待清理出生会话的已生产观察日（cutoff=None 时不截断晚存日）。"""
    ordered = sorted({d for d in sessions if type(d) is date})
    if not ordered:
        return ()
    cursor.execute(
        """
        SELECT d.trade_date
        FROM stock.limit_tracking_day d
        WHERE (%s::date IS NULL OR d.trade_date <= %s) AND EXISTS (
            SELECT 1 FROM unnest(%s::date[]) AS days(day)
            WHERE days.day BETWEEN d.window_start AND d.trade_date
        )
        ORDER BY d.trade_date
        """,
        (cutoff, cutoff, ordered),
    )
    return tuple(row[0] for row in cursor.fetchall())


def preview_limit_day_dependencies_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
    include_outcomes: bool = True,
) -> dict[str, Any]:
    """只读精确预览清理指定会话（PRICE_LIMITS/LIMIT_UP_LADDER）实际影响的涨停专题表、行数与业务日（不截断晚存日）。"""
    ordered = sorted({d for d in sessions if type(d) is date})
    counts_by_table: dict[str, int] = {}
    counts_by_table_session: dict[str, dict[str, int]] = {}
    affected_sessions_by_table: dict[str, set[date]] = {}
    affected_sessions: set[date] = set()
    if not ordered or not limit_schema_ready_in_cursor(cursor):
        return {
            "counts_by_table": counts_by_table,
            "counts_by_table_session": counts_by_table_session,
            "affected_sessions_by_table": affected_sessions_by_table,
            "affected_sessions": (),
        }

    cursor.execute(
        """
        SELECT trade_date
        FROM stock.limit_research_coverage_day
        WHERE trade_date = ANY(%s::date[])
        """,
        (ordered,),
    )
    cov_days = sorted({row[0] for row in cursor.fetchall() if type(row[0]) is date})
    if cov_days:
        affected_sessions_by_table.setdefault(
            "stock.limit_research_coverage_day", set()
        ).update(cov_days)
        affected_sessions.update(cov_days)
        cursor.execute(
            """
            SELECT trade_date, COUNT(*)
            FROM stock.limit_research_coverage_board_day
            WHERE trade_date = ANY(%s::date[])
            GROUP BY trade_date
            """,
            (cov_days,),
        )
        for day, cnt in cursor.fetchall():
            c_int = int(cnt or 0)
            if type(day) is date and c_int > 0:
                tbl_b = "stock.limit_research_coverage_board_day"
                counts_by_table[tbl_b] = counts_by_table.get(tbl_b, 0) + c_int
                day_map = counts_by_table_session.setdefault(tbl_b, {})
                day_map[day.isoformat()] = day_map.get(day.isoformat(), 0) + c_int
                affected_sessions_by_table.setdefault(tbl_b, set()).add(day)
                affected_sessions.add(day)

    obs_days = limit_cleanup_observation_days(cursor, sessions=ordered, cutoff=None)
    if obs_days:
        obs_list = list(obs_days)
        for tbl in (
            "stock.limit_stock_board_change",
            "stock.limit_stock_day",
            "stock.limit_event_observation",
            "stock.limit_tracking_day",
        ):
            cursor.execute(
                f"""
                SELECT trade_date, COUNT(*)
                FROM {tbl}
                WHERE trade_date = ANY(%s::date[])
                GROUP BY trade_date
                """,
                (obs_list,),
            )
            for day, cnt in cursor.fetchall():
                c_int = int(cnt or 0)
                if type(day) is date and c_int > 0:
                    counts_by_table[tbl] = counts_by_table.get(tbl, 0) + c_int
                    day_map = counts_by_table_session.setdefault(tbl, {})
                    day_map[day.isoformat()] = day_map.get(day.isoformat(), 0) + c_int
                    affected_sessions_by_table.setdefault(tbl, set()).add(day)
                    affected_sessions.add(day)

    if include_outcomes:
        cursor.execute(
            """
            SELECT o.due_session, COUNT(*)
            FROM stock.limit_research_outcome o
            JOIN stock.limit_research_event e
              ON e.limit_event_id = o.limit_event_id
            WHERE EXISTS (
                SELECT 1 FROM unnest(%s::date[]) AS s(day)
                WHERE e.t0_session <= s.day AND o.due_session >= s.day
            )
            GROUP BY o.due_session
            """,
            (ordered,),
        )
        for day, cnt in cursor.fetchall():
            c_int = int(cnt or 0)
            if type(day) is date and c_int > 0:
                tbl_o = "stock.limit_research_outcome"
                counts_by_table[tbl_o] = counts_by_table.get(tbl_o, 0) + c_int
                day_map = counts_by_table_session.setdefault(tbl_o, {})
                day_map[day.isoformat()] = day_map.get(day.isoformat(), 0) + c_int
                affected_sessions_by_table.setdefault(tbl_o, set()).add(day)
                affected_sessions.add(day)

    return {
        "counts_by_table": counts_by_table,
        "counts_by_table_session": counts_by_table_session,
        "affected_sessions_by_table": affected_sessions_by_table,
        "affected_sessions": tuple(sorted(affected_sessions)),
    }


def preview_limit_formal_dependencies_in_cursor(
    cursor: Any,
    *,
    discovery_rows: Sequence[tuple[date, str, str]],
    industry_session: date | None = None,
    industry_symbols: Sequence[str] | None = None,
    industry_scopes: Sequence[tuple[date, Sequence[str] | None]] = (),
) -> dict[str, Any]:
    """只读精确预览正式 Cohort/基准清理实际影响的涨停专题表、行数与业务日（多日按物理行键去重，不截断晚存日）。"""
    from .formal_cohort import FORMAL_STOCK_RULES
    from stock_a.research.entry_context.sessions import _load_calendar

    counts_by_table: dict[str, int] = {}
    counts_by_table_session: dict[str, dict[str, int]] = {}
    affected_sessions_by_table: dict[str, set[date]] = {}
    affected_sessions: set[date] = set()
    if not limit_schema_ready_in_cursor(cursor):
        return {
            "counts_by_table": counts_by_table,
            "counts_by_table_session": counts_by_table_session,
            "affected_sessions_by_table": affected_sessions_by_table,
            "affected_sessions": (),
        }

    changes = {
        (day, symbol)
        for day, symbol, rule in discovery_rows
        if rule in FORMAL_STOCK_RULES and type(day) is date and symbol
    }
    if changes:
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
        pending: set[date] = set()
        for t0, changed_days in by_birth.items():
            _, _, _, cal_sessions = _load_calendar(t0)
            index = cal_sessions.index(t0)
            if changed_days.intersection(
                cal_sessions[max(0, index - ACTIVE_SESSION_COUNT) : index]
            ):
                pending.add(t0)
        if pending:
            cursor.execute(
                """
                SELECT trade_date
                FROM stock.limit_research_coverage_day
                WHERE trade_date = ANY(%s::date[])
                """,
                (sorted(pending),),
            )
            cov_days = sorted(
                {row[0] for row in cursor.fetchall() if type(row[0]) is date}
            )
            if cov_days:
                affected_sessions_by_table.setdefault(
                    "stock.limit_research_coverage_day", set()
                ).update(cov_days)
                affected_sessions.update(cov_days)
                cursor.execute(
                    """
                    SELECT trade_date, COUNT(*)
                    FROM stock.limit_research_coverage_board_day
                    WHERE trade_date = ANY(%s::date[])
                    GROUP BY trade_date
                    """,
                    (cov_days,),
                )
                for day, cnt in cursor.fetchall():
                    c_int = int(cnt or 0)
                    if type(day) is date and c_int > 0:
                        tbl_b = "stock.limit_research_coverage_board_day"
                        counts_by_table[tbl_b] = counts_by_table.get(tbl_b, 0) + c_int
                        day_map = counts_by_table_session.setdefault(tbl_b, {})
                        day_map[day.isoformat()] = (
                            day_map.get(day.isoformat(), 0) + c_int
                        )
                        affected_sessions_by_table.setdefault(tbl_b, set()).add(day)
                        affected_sessions.add(day)

    all_scopes: list[tuple[date, Sequence[str] | None]] = list(industry_scopes)
    if industry_session is not None:
        all_scopes.append((industry_session, industry_symbols))
    all_day_sessions: set[date] = set()
    scoped_pairs: set[tuple[date, str]] = set()
    for sc_session, sc_symbols in all_scopes:
        if type(sc_session) is not date:
            continue
        if sc_symbols is None:
            all_day_sessions.add(sc_session)
        else:
            for sym in sc_symbols:
                if sym:
                    scoped_pairs.add((sc_session, str(sym)))
    scoped_pairs = {
        (sc_day, sc_sym)
        for sc_day, sc_sym in scoped_pairs
        if sc_day not in all_day_sessions
    }
    if all_day_sessions or scoped_pairs:
        pair_days = [p[0] for p in sorted(scoped_pairs)]
        pair_syms = [p[1] for p in sorted(scoped_pairs)]
        cursor.execute(
            """
            SELECT matched.due_session, COUNT(*)
            FROM (
                SELECT DISTINCT o.limit_event_id, o.horizon, o.due_session
                FROM stock.limit_research_outcome o
                JOIN stock.limit_research_event e
                  ON e.limit_event_id = o.limit_event_id
                WHERE e.t0_session = ANY(%s::date[])
                   OR EXISTS (
                       SELECT 1
                       FROM unnest(%s::date[], %s::text[]) AS p(t0_day, sym)
                       WHERE e.t0_session = p.t0_day
                         AND e.source_symbol = p.sym
                   )
            ) AS matched
            GROUP BY matched.due_session
            """,
            (sorted(all_day_sessions), pair_days, pair_syms),
        )
        for day, cnt in cursor.fetchall():
            c_int = int(cnt or 0)
            if type(day) is date and c_int > 0:
                tbl_o = "stock.limit_research_outcome"
                counts_by_table[tbl_o] = counts_by_table.get(tbl_o, 0) + c_int
                day_map = counts_by_table_session.setdefault(tbl_o, {})
                day_map[day.isoformat()] = day_map.get(day.isoformat(), 0) + c_int
                affected_sessions_by_table.setdefault(tbl_o, set()).add(day)
                affected_sessions.add(day)

    return {
        "counts_by_table": counts_by_table,
        "counts_by_table_session": counts_by_table_session,
        "affected_sessions_by_table": affected_sessions_by_table,
        "affected_sessions": tuple(sorted(affected_sessions)),
    }


def invalidate_limit_day_dependencies(
    cursor: Any,
    *,
    session: date,
    cutoff: date | None = None,
    relimit_symbols: Sequence[str] | None = (),
    physical_delete: bool = False,
) -> dict[str, Any]:
    """在上游事务内失效受影响的专题可再生派生结果（默认非破坏性标待刷新/失效；显式主动清理传 physical_delete=True）。"""
    del cutoff  # 真实失效绝不以本次 cutoff 截断晚存已生效派生行
    report = _new_limit_inval_report()
    _mark_limit_coverage_needs_refresh_in_cursor(
        cursor, (session,), report, physical_delete=physical_delete
    )
    affected = limit_cleanup_observation_days(cursor, sessions=(session,), cutoff=None)
    if physical_delete:
        _delete_limit_tracking_days_in_cursor(cursor, affected, report)
    else:
        _mark_limit_tracking_needs_refresh_in_cursor(cursor, affected, report)
    if relimit_symbols is None or relimit_symbols:
        symbols = list(relimit_symbols) if relimit_symbols is not None else None
        if physical_delete:
            cursor.execute(
                """
                DELETE FROM stock.limit_research_outcome o
                USING stock.limit_research_event e
                WHERE e.limit_event_id = o.limit_event_id
                  AND e.t0_session <= %s
                  AND o.due_session >= %s
                  AND (%s::text[] IS NULL OR e.source_symbol = ANY(%s::text[]))
                RETURNING o.due_session
                """,
                (session, session, symbols, symbols),
            )
            out_rows = cursor.fetchall()
            if out_rows:
                _merge_limit_inval(
                    report,
                    table="stock.limit_research_outcome",
                    row_count=len(out_rows),
                    deleted_days=[row[0] for row in out_rows if type(row[0]) is date],
                )
        else:
            cursor.execute(
                """
                UPDATE stock.limit_research_outcome o
                   SET invalidated_at = CURRENT_TIMESTAMP
                  FROM stock.limit_research_event e
                 WHERE e.limit_event_id = o.limit_event_id
                   AND e.t0_session <= %s
                   AND o.due_session >= %s
                   AND (%s::text[] IS NULL OR e.source_symbol = ANY(%s::text[]))
                RETURNING o.due_session
                """,
                (session, session, symbols, symbols),
            )
            out_rows = cursor.fetchall()
            if out_rows:
                _merge_limit_inval(
                    report,
                    table="stock.limit_research_outcome",
                    invalidated_days=[
                        row[0] for row in out_rows if type(row[0]) is date
                    ],
                )
    return report


def invalidate_limit_directory_session(
    cursor: Any, *, session: date, physical_delete: bool = False
) -> dict[str, Any]:
    """逐日名录修订时标记当日覆盖待重核并失效受影响观察日派生行（默认非破坏性）。"""
    report = _new_limit_inval_report()
    _mark_limit_coverage_needs_refresh_in_cursor(
        cursor, (session,), report, physical_delete=physical_delete
    )
    affected = limit_cleanup_observation_days(cursor, sessions=(session,), cutoff=None)
    if physical_delete:
        _delete_limit_tracking_days_in_cursor(cursor, affected, report)
    else:
        _mark_limit_tracking_needs_refresh_in_cursor(cursor, affected, report)
    return report


def invalidate_limit_market_benchmark(
    cursor: Any,
    *,
    symbol: str,
    is_primary_market: bool,
    session: date,
    physical_delete: bool = False,
) -> dict[str, Any]:
    """市场基准指数修订时失效实际引用该基准端点日的期限结局行（默认非破坏性）。"""
    report = _new_limit_inval_report()
    if physical_delete:
        cursor.execute(
            """
            DELETE FROM stock.limit_research_outcome o
            USING stock.limit_research_event e
            WHERE o.limit_event_id = e.limit_event_id
              AND (o.market_benchmark_symbol = %s OR %s)
              AND (e.t0_session = %s OR o.due_session = %s)
            RETURNING o.due_session
            """,
            (symbol, bool(is_primary_market), session, session),
        )
        out_rows = cursor.fetchall()
        if out_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_research_outcome",
                row_count=len(out_rows),
                deleted_days=[row[0] for row in out_rows if type(row[0]) is date],
            )
    else:
        cursor.execute(
            """
            UPDATE stock.limit_research_outcome o
               SET invalidated_at = CURRENT_TIMESTAMP
              FROM stock.limit_research_event e
             WHERE o.limit_event_id = e.limit_event_id
               AND (o.market_benchmark_symbol = %s OR %s)
               AND (e.t0_session = %s OR o.due_session = %s)
            RETURNING o.due_session
            """,
            (symbol, bool(is_primary_market), session, session),
        )
        out_rows = cursor.fetchall()
        if out_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_research_outcome",
                invalidated_days=[row[0] for row in out_rows if type(row[0]) is date],
            )
    return report


def invalidate_limit_discovery(
    cursor: Any, *, changes: Set[tuple[date, str]], physical_delete: bool = False
) -> dict[str, Any]:
    """按股票和官方前序会话标记需要重新核对的发现证据。"""
    report = _new_limit_inval_report()
    if not changes:
        return report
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
        _mark_limit_coverage_needs_refresh_in_cursor(
            cursor, pending, report, physical_delete=physical_delete
        )
    return report


def invalidate_limit_industry(
    cursor: Any,
    *,
    session: date,
    symbols: Sequence[str] | None = None,
    horizon: int | None = None,
    physical_delete: bool = False,
) -> dict[str, Any]:
    """正式行业引用或冻结篮子变更时失效受影响的期限结局行（默认非破坏性，保留真实事件与催化证据）。"""
    report = _new_limit_inval_report()
    if symbols is not None and not symbols:
        return report
    if physical_delete:
        cursor.execute(
            """
            DELETE FROM stock.limit_research_outcome o
            USING stock.limit_research_event e
            WHERE o.limit_event_id = e.limit_event_id
              AND e.t0_session = %s
              AND (%s::text[] IS NULL OR e.source_symbol = ANY(%s::text[]))
              AND (%s::smallint IS NULL OR o.horizon = %s)
            RETURNING o.due_session
            """,
            (session, symbols, symbols, horizon, horizon),
        )
        out_rows = cursor.fetchall()
        if out_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_research_outcome",
                row_count=len(out_rows),
                deleted_days=[row[0] for row in out_rows if type(row[0]) is date],
            )
    else:
        cursor.execute(
            """
            UPDATE stock.limit_research_outcome o
               SET invalidated_at = CURRENT_TIMESTAMP
              FROM stock.limit_research_event e
             WHERE o.limit_event_id = e.limit_event_id
               AND e.t0_session = %s
               AND (%s::text[] IS NULL OR e.source_symbol = ANY(%s::text[]))
               AND (%s::smallint IS NULL OR o.horizon = %s)
            RETURNING o.due_session
            """,
            (session, symbols, symbols, horizon, horizon),
        )
        out_rows = cursor.fetchall()
        if out_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_research_outcome",
                invalidated_days=[row[0] for row in out_rows if type(row[0]) is date],
            )
    return report


def invalidate_limit_identity_revisions(
    cursor: Any,
    *,
    periods: Sequence[tuple[str, date | None]],
    prelocated_outcome_keys: Sequence[tuple[int, int]] = (),
    physical_delete: bool = False,
) -> dict[str, Any]:
    """失效实际使用发生变化的证券身份事实的专题可再生派生结果（默认非破坏性）。"""
    report = _new_limit_inval_report()
    if not periods and not prelocated_outcome_keys:
        return report
    pre_event_ids = [int(eid) for eid, _ in prelocated_outcome_keys]
    pre_horizons = [int(h) for _, h in prelocated_outcome_keys]
    if periods:
        symbols, starts = map(list, zip(*periods, strict=True))
    else:
        symbols, starts = [], []
    outcome_where = """
        WITH changes AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS p(symbol, changed_from)
        ), prelocated AS (
            SELECT * FROM unnest(%s::bigint[], %s::smallint[]) AS pr(limit_event_id, horizon)
        )
    """
    outcome_pred = """
        WHERE o.limit_event_id = e.limit_event_id
          AND (
              EXISTS (
                  SELECT 1 FROM changes p
                  WHERE p.symbol = e.source_symbol
                    AND (p.changed_from IS NULL OR o.due_session >= p.changed_from)
              )
              OR EXISTS (
                  SELECT 1 FROM stock.formal_forward_benchmark_members m
                  JOIN changes p ON p.symbol = m.source_symbol
                  WHERE m.t0_session = e.t0_session
                    AND m.benchmark_kind = 'PRIMARY_INDUSTRY'
                    AND m.benchmark_ref_id = o.sector_benchmark_ref
                    AND (p.changed_from IS NULL OR p.changed_from <= o.due_session)
              )
              OR EXISTS (
                  SELECT 1 FROM prelocated pr
                  WHERE pr.limit_event_id = o.limit_event_id
                    AND pr.horizon = o.horizon
              )
          )
        RETURNING o.due_session
    """
    if physical_delete:
        cursor.execute(
            f"""
            {outcome_where}
            DELETE FROM stock.limit_research_outcome o
            USING stock.limit_research_event e
            {outcome_pred}
            """,
            (symbols, starts, pre_event_ids, pre_horizons),
        )
        out_rows = cursor.fetchall()
        if out_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_research_outcome",
                row_count=len(out_rows),
                deleted_days=[row[0] for row in out_rows if type(row[0]) is date],
            )
    else:
        cursor.execute(
            f"""
            {outcome_where}
            UPDATE stock.limit_research_outcome o
               SET invalidated_at = CURRENT_TIMESTAMP
              FROM stock.limit_research_event e
            {outcome_pred}
            """,
            (symbols, starts, pre_event_ids, pre_horizons),
        )
        out_rows = cursor.fetchall()
        if out_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_research_outcome",
                invalidated_days=[row[0] for row in out_rows if type(row[0]) is date],
            )
    if not periods:
        return report
    cursor.execute(
        """
        WITH changes AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS p(symbol, changed_from)
        )
        SELECT DISTINCT d.trade_date
        FROM stock.limit_research_coverage_day d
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
    cov_days = [row[0] for row in cursor.fetchall() if type(row[0]) is date]
    _mark_limit_coverage_needs_refresh_in_cursor(
        cursor, cov_days, report, physical_delete=physical_delete
    )
    cursor.execute(
        """
        WITH changes AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS p(symbol, changed_from)
        )
        SELECT DISTINCT m.trade_date
        FROM stock.limit_event_observation m
        JOIN stock.limit_research_event e USING (limit_event_id)
        JOIN changes p ON p.symbol = e.source_symbol
        WHERE p.changed_from IS NULL OR m.trade_date >= p.changed_from
        """,
        (symbols, starts),
    )
    obs_days = [row[0] for row in cursor.fetchall() if type(row[0]) is date]
    if physical_delete:
        _delete_limit_tracking_days_in_cursor(cursor, obs_days, report)
    else:
        _mark_limit_tracking_needs_refresh_in_cursor(cursor, obs_days, report)
    return report


def invalidate_limit_price_revisions(
    cursor: Any,
    *,
    changed: Sequence[tuple[str, date]] = (),
    raw_changed: Sequence[tuple[str, date]] = (),
    activity_changed: Sequence[tuple[str, date]] = (),
    profile_changed: Sequence[tuple[str, date]] = (),
    prelocated_outcome_keys: Sequence[tuple[int, int]] = (),
    physical_delete: bool = False,
) -> dict[str, Any]:
    """在来源事务内失效受影响的价格派生行（默认非破坏性，保护真实冻结 T0 事件、固定篮子与催化证据）。

    - changed: 触发收益/追踪/期限结局与前置画像刷新的精确 (symbol, trade_date)；
    - profile_changed: 严格纯比例除权同侧绝对价格坐标变更键，仅刷新受影响 T0 出生前置画像（如 pre_highest_close20），
      绝不误删纯比例不变的收益/追踪/期限结局或固定篮子；
    - prelocated_outcome_keys: 上游删除 formal_forward_benchmark_members 前预定位的受影响 (limit_event_id, horizon)。
    """
    report = _new_limit_inval_report()
    cov_days: set[date] = set()
    tracking_days: set[date] = set()

    if activity_changed:
        symbols, days = map(list, zip(*activity_changed, strict=True))
        # 原20笔的最早日以内才会改变原分母。窗口因减员向前扩展时由出生生产者重取。
        cursor.execute(
            """
            SELECT DISTINCT d.trade_date
            FROM stock.limit_research_coverage_day d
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
        cov_days.update(row[0] for row in cursor.fetchall() if type(row[0]) is date)

    if profile_changed:
        unique_profile = sorted(
            {
                (str(sym).strip().upper(), day)
                for sym, day in profile_changed
                if sym and type(day) is date
            }
        )
        if unique_profile:
            p_symbols, p_days = map(list, zip(*unique_profile, strict=True))
            cursor.execute(
                """
                SELECT DISTINCT d.trade_date
                FROM stock.limit_research_coverage_day d
                WHERE EXISTS (
                    SELECT 1 FROM stock.limit_research_event e
                    JOIN unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
                      ON k.source_symbol = e.source_symbol
                     AND k.trade_date BETWEEN e.profile_window_start AND e.profile_window_end
                     AND e.currently_confirmed
                     AND e.pre_highest_close20 IS NOT NULL
                    WHERE e.t0_session = d.trade_date
                )
                """,
                (p_symbols, p_days),
            )
            cov_days.update(row[0] for row in cursor.fetchall() if type(row[0]) is date)

    if raw_changed:
        raw_days = sorted({day for _, day in raw_changed if type(day) is date})
        if raw_days:
            cov_days.update(raw_days)
            tracking_days.update(
                limit_cleanup_observation_days(cursor, sessions=raw_days, cutoff=None)
            )

    unique_changed = sorted(
        {
            (str(sym).strip().upper(), day)
            for sym, day in changed
            if sym and type(day) is date
        }
    )
    pre_event_ids = [int(eid) for eid, _ in prelocated_outcome_keys]
    pre_horizons = [int(h) for _, h in prelocated_outcome_keys]
    if unique_changed or pre_event_ids:
        if unique_changed:
            symbols, days = map(list, zip(*unique_changed, strict=True))
            params = (symbols, days)
            cursor.execute(
                """
                SELECT DISTINCT d.trade_date
                FROM stock.limit_research_coverage_day d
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
            cov_days.update(row[0] for row in cursor.fetchall() if type(row[0]) is date)
        else:
            symbols, days = [], []
            params = (symbols, days)

        outcome_cte = """
            WITH changed AS (
                SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
            ), changed_baskets AS (
                SELECT DISTINCT member.t0_session, member.benchmark_ref_id, k.trade_date
                FROM stock.formal_forward_benchmark_members member
                JOIN changed k
                  ON k.source_symbol = member.source_symbol
                 AND k.trade_date >= member.t0_session
                WHERE member.benchmark_kind = 'PRIMARY_INDUSTRY'
            ), prelocated AS (
                SELECT * FROM unnest(%s::bigint[], %s::smallint[]) AS pr(limit_event_id, horizon)
            )
        """
        outcome_cond = """
            WHERE o.limit_event_id = e.limit_event_id
              AND (
                  EXISTS (
                      SELECT 1 FROM changed k
                      WHERE k.source_symbol = e.source_symbol
                        AND k.trade_date BETWEEN e.t0_session AND o.due_session
                  )
                  OR EXISTS (
                      SELECT 1 FROM changed_baskets b
                      WHERE b.t0_session = e.t0_session
                        AND b.benchmark_ref_id = o.sector_benchmark_ref
                        AND b.trade_date <= o.due_session
                  )
                  OR EXISTS (
                      SELECT 1 FROM prelocated pr
                      WHERE pr.limit_event_id = o.limit_event_id
                        AND pr.horizon = o.horizon
                  )
              )
            RETURNING o.due_session
        """
        if physical_delete:
            cursor.execute(
                f"""
                {outcome_cte}
                DELETE FROM stock.limit_research_outcome o
                USING stock.limit_research_event e
                {outcome_cond}
                """,
                (symbols, days, pre_event_ids, pre_horizons),
            )
            out_rows = cursor.fetchall()
            if out_rows:
                _merge_limit_inval(
                    report,
                    table="stock.limit_research_outcome",
                    row_count=len(out_rows),
                    deleted_days=[row[0] for row in out_rows if type(row[0]) is date],
                )
        else:
            cursor.execute(
                f"""
                {outcome_cte}
                UPDATE stock.limit_research_outcome o
                   SET invalidated_at = CURRENT_TIMESTAMP
                  FROM stock.limit_research_event e
                {outcome_cond}
                """,
                (symbols, days, pre_event_ids, pre_horizons),
            )
            out_rows = cursor.fetchall()
            if out_rows:
                _merge_limit_inval(
                    report,
                    table="stock.limit_research_outcome",
                    invalidated_days=[
                        row[0] for row in out_rows if type(row[0]) is date
                    ],
                )

        if unique_changed:
            cursor.execute(
                """
                WITH changed AS (
                    SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, trade_date)
                )
                SELECT DISTINCT s.trade_date
                FROM stock.limit_stock_day s
                JOIN stock.limit_research_event birth
                  ON birth.limit_event_id = s.latest_t0_event_id
                JOIN changed k
                  ON (k.source_symbol = s.source_symbol
                      AND k.trade_date IN (s.trade_date, s.previous_session))
                  OR (k.source_symbol = birth.source_symbol
                      AND k.trade_date BETWEEN birth.t0_session AND s.trade_date)
                """,
                params,
            )
            tracking_days.update(
                row[0] for row in cursor.fetchall() if type(row[0]) is date
            )

    if cov_days:
        _mark_limit_coverage_needs_refresh_in_cursor(
            cursor, cov_days, report, physical_delete=physical_delete
        )
    if tracking_days:
        if physical_delete:
            _delete_limit_tracking_days_in_cursor(cursor, tracking_days, report)
        else:
            _mark_limit_tracking_needs_refresh_in_cursor(cursor, tracking_days, report)
    return report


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
    key = (snapshot_id, board_kind, board_native_id)
    return read_board_limit_feedbacks_in_cursor(
        cursor, session=session, cutoff=cutoff, boards=[key], page_symbols=page_symbols
    ).get(key)


def read_board_limit_feedbacks_in_cursor(
    cursor: Any,
    *,
    session: date,
    cutoff: date,
    boards: Sequence[tuple[int, str, str]],
    page_symbols: Sequence[str] = (),
    before: datetime | None = None,
) -> dict[tuple[int, str, str], tuple[str, int, list[str] | None]]:
    """同日校验一次出生覆盖，按请求的板块实际成员快照分组。"""
    if not boards:
        return {}
    snapshots, kinds, ids = map(list, zip(*boards, strict=True))
    cursor.execute(
        f"""
        WITH coverage AS MATERIALIZED (
            SELECT d.trade_date, d.assessment_status
            FROM stock.limit_research_coverage_day d
            WHERE d.trade_date = %s AND NOT d.needs_refresh
              AND d.computed_at < COALESCE(%s::timestamptz, 'infinity') AND ({_BIRTH_COVERAGE_KEYS_COMPLETE})
        ), wanted AS (
            SELECT DISTINCT * FROM unnest(%s::bigint[], %s::text[], %s::text[]) AS w(snapshot_id, board_kind, board_native_id)
        )
        SELECT w.snapshot_id, w.board_kind, w.board_native_id, d.assessment_status,
               COUNT(DISTINCT e.source_symbol),
               ARRAY_AGG(DISTINCT e.source_symbol) FILTER (WHERE e.source_symbol = ANY(%s::text[]))
        FROM wanted w CROSS JOIN coverage d
        LEFT JOIN stock.tdx_sector_catalog c USING (snapshot_id, board_kind, board_native_id)
        LEFT JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
        LEFT JOIN stock.limit_research_event e ON e.t0_session = d.trade_date AND e.currently_confirmed
          AND e.source_symbol = m.source_symbol
          AND e.evidence_changed_at < COALESCE(%s::timestamptz, 'infinity')
        GROUP BY w.snapshot_id, w.board_kind, w.board_native_id, d.assessment_status
        """,
        (session, before, cutoff, snapshots, kinds, ids, list(page_symbols), before),
    )
    return {
        (snapshot_id, kind, board_id): (status, count, symbols)
        for snapshot_id, kind, board_id, status, count, symbols in cursor.fetchall()
    }


def read_limit_refresh_days(
    config: Mapping[str, Any],
    *,
    through: date,
    cutoff: date,
    candidates: Sequence[date],
    sessions: Sequence[date],
    repair_scope: Sequence[date] | None = None,
    split_outcomes: bool = False,
    outcome_candidates: Sequence[date] = (),
) -> tuple[set[date], set[date]] | tuple[set[date], set[date], set[date]]:
    """读取已失效日期和本批尚未完成的候选观察与期限结果。

    N02 契约：历史 data_job_progress 中 NOT_COMPUTED/UPSTREAM_SOURCE_CHANGED 记录仅作待核候选日，
    绝不绕过当前真实业务键与完整度核验直接触发重复补算；历史任务记录原样保留。
    Q03 契约：outcome_candidates 仅参与到期期限缺键检查（due_check_days），绝不混入出生或 DAY 候选。
    """
    restricted = list(repair_scope) if repair_scope is not None else None
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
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
            WHERE t.trade_date IS NULL OR NOT ({_TRACKING_KEYS_COMPLETE}) OR NOT ({_TRACKING_BIRTHS_CURRENT})
            UNION
            SELECT DISTINCT p.target_session
            FROM stock.data_job_progress p
            LEFT JOIN stock.limit_tracking_day t ON t.trade_date = p.target_session
            WHERE p.business_table = 'stock.limit_tracking_day'
              AND p.status = 'NOT_COMPUTED'
              AND p.error_code = 'UPSTREAM_SOURCE_CHANGED'
              AND p.target_session <= %s
              AND (t.trade_date IS NULL OR NOT ({_TRACKING_KEYS_COMPLETE}) OR NOT ({_TRACKING_BIRTHS_CURRENT}))
              AND (%s::date[] IS NULL OR p.target_session = ANY(%s::date[]))
            """,
            (
                through,
                restricted,
                restricted,
                list(candidates),
                through,
                restricted,
                restricted,
            ),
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
        outcomes = {row[0] for row in cursor.fetchall()}
        # 历史任务 progress 失效记录仅提供待核候选日，是否补算严格依据当前真实到期事件×期限键核验。
        cursor.execute(
            """
            SELECT DISTINCT p.target_session
            FROM stock.data_job_progress p
            WHERE p.business_table = 'stock.limit_research_outcome'
              AND p.status = 'NOT_COMPUTED'
              AND p.error_code = 'UPSTREAM_SOURCE_CHANGED'
              AND p.target_session <= %s
              AND (%s::date[] IS NULL OR p.target_session = ANY(%s::date[]))
            """,
            (through, restricted, restricted),
        )
        outcome_progress_candidates = {row[0] for row in cursor.fetchall()}
        cursor.execute(
            """
            SELECT trade_date FROM stock.limit_tracking_day
            WHERE trade_date <= %s
              AND (%s::date[] IS NULL OR trade_date = ANY(%s::date[]))
            """,
            (through, restricted, restricted),
        )
        existing_tracking_days = {row[0] for row in cursor.fetchall()}
        # P05：物理删除后的缺失期限不依赖旧 progress 或已存 tracking_day；
        # 直接按已确认出生覆盖与官方期限推导 <= through 的到期候选日，仅在真实缺键时补算。
        cursor.execute(
            """
            SELECT DISTINCT e.t0_session
            FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day d
              ON d.trade_date = e.t0_session AND NOT d.needs_refresh
            WHERE e.currently_confirmed
              AND e.t0_session < %s
              AND (%s::date[] IS NULL OR e.t0_session = ANY(%s::date[]))
            """,
            (through, restricted, restricted),
        )
        confirmed_birth_days = [
            row[0] for row in cursor.fetchall() if type(row[0]) is date
        ]
        birth_due_candidates: set[date] = set()
        if confirmed_birth_days:
            session_idx_map = {s: i for i, s in enumerate(sessions)}
            for b_day in confirmed_birth_days:
                b_idx = session_idx_map.get(b_day)
                if b_idx is None:
                    continue
                for h in OUTCOME_HORIZONS:
                    if b_idx + h < len(sessions) and sessions[b_idx + h] <= through:
                        birth_due_candidates.add(sessions[b_idx + h])
        session_set = set(sessions)
        tracking.intersection_update(session_set)
        outcomes.intersection_update(session_set)
        due_check_days = sorted(
            (
                set(candidates)
                | set(outcome_candidates)
                | tracking
                | outcomes
                | existing_tracking_days
                | outcome_progress_candidates
                | birth_due_candidates
            )
            & session_set
        )
        expected = [
            (birth, horizon, due)
            for due, horizons in _limit_birth_horizons(sessions, due_check_days).items()
            for birth, horizon in horizons.items()
        ]
        if expected:
            birth_days, horizons, due_days = map(list, zip(*expected, strict=True))
            cursor.execute(
                f"""
                WITH pending_pairs AS (
                    SELECT DISTINCT k.birth, k.due
                    FROM unnest(%s::date[], %s::smallint[], %s::date[]) AS k(birth, horizon, due)
                    JOIN stock.limit_research_event e
                      ON e.t0_session = k.birth AND e.currently_confirmed
                    JOIN stock.limit_research_coverage_day d
                      ON d.trade_date = k.birth AND NOT d.needs_refresh
                    LEFT JOIN stock.limit_research_outcome o
                      ON o.limit_event_id = e.limit_event_id AND o.horizon = k.horizon
                     AND o.due_session = k.due
                    WHERE o.limit_event_id IS NULL OR ({_OUTCOME_PENDING})
                ),
                valid_births AS (
                    SELECT d.trade_date
                    FROM (SELECT DISTINCT birth FROM pending_pairs) pb
                    JOIN stock.limit_research_coverage_day d
                      ON d.trade_date = pb.birth AND NOT d.needs_refresh
                    WHERE ({_BIRTH_COVERAGE_KEYS_COMPLETE})
                )
                SELECT DISTINCT pp.due
                FROM pending_pairs pp
                JOIN valid_births vb ON vb.trade_date = pp.birth
                """,
                (birth_days, horizons, due_days, cutoff),
            )
            outcomes.update(row[0] for row in cursor.fetchall())
    if split_outcomes:
        return births, tracking, outcomes
    return births, tracking | outcomes


def read_limit_birth_warmup_days(
    config: Mapping[str, Any], *, candidates: Sequence[date], cutoff: date
) -> dict[date, bool]:
    """列出有合法已存输入的前置日，值表示已有现役限价可直接消费。"""
    if not candidates:
        return {}
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            f"""
            WITH missing_days AS (
                SELECT wanted.day
                FROM unnest(%s::date[]) AS wanted(day)
                LEFT JOIN stock.limit_research_coverage_day d ON d.trade_date = wanted.day
                WHERE d.trade_date IS NULL OR d.needs_refresh OR NOT ({_BIRTH_COVERAGE_KEYS_COMPLETE})
            ),
            raw_keys AS (
                SELECT r.session_date, r.source_symbol, r.raw_source_capture_id
                FROM missing_days m
                JOIN stock.source_raw_daily r ON r.session_date = m.day
                JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
                JOIN stock.source_capture_requests q ON q.capture_id = r.raw_source_capture_id
                  AND q.source_code = r.source_code AND q.adjustment_flag = '3'
                WHERE c.provider = 'BAOSTOCK'
                  AND c.range_end_session <= %s
                  AND (q.request_status = 'NO_DATA' OR (
                      q.request_status = 'COMPLETED'
                      AND q.completed_through_session >= q.range_end_session
                  ))
            )
            SELECT r.session_date AS day,
                   bool_and(l.target_session IS NOT NULL) AS has_limits
            FROM raw_keys r
            LEFT JOIN stock.source_price_limit_day_facts l
              ON l.target_session = r.session_date
             AND l.source_symbol = r.source_symbol
             AND l.source_capture_id = r.raw_source_capture_id
            GROUP BY r.session_date
            """,
            (list(candidates), cutoff, cutoff),
        )
        return dict(cursor.fetchall())


def mark_limit_tracking_current(config: Mapping[str, Any], *, session: date) -> None:
    """两步生产完成后开放当日观察读回。"""
    with _transaction(config, write=True, statement_timeout_ms=60000) as (_, cursor, _):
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
    if len(due_days) == 1:
        due = due_days[0]
        index = bisect_left(sessions, due)
        if index == len(sessions) or sessions[index] != due:
            raise KeyError(due)
        indexes = {due: index}
    else:
        indexes = {session: index for index, session in enumerate(sessions)}
    return {
        due: {
            sessions[index - horizon]: horizon
            for horizon in OUTCOME_HORIZONS
            if horizon <= index
        }
        for due in due_days
        for index in (indexes[due],)
    }


def read_limit_stage_coverage(
    config: Mapping[str, Any], *, session: date, sessions: Sequence[date], cutoff: date
) -> dict[str, Any]:
    """按同一快照报告出生、观察及已到期短键的实际覆盖。"""
    birth_horizons = _limit_birth_horizons(sessions, (session,))[session]
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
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
                "birth_needs_refresh": bool(status is not None and stale),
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
    config: Mapping[str, Any],
    *,
    birth: date,
    cutoff: date,
    sessions: Sequence[date] | None = None,
) -> tuple[date, ...]:
    """按真实保留的出生事件与官方交易日历推导已到期期限日（不依赖已被物理删除的 outcome 行）。"""
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """
            SELECT 1 FROM stock.limit_research_event
            WHERE t0_session = %s AND currently_confirmed
            LIMIT 1
            """,
            (birth,),
        )
        if cursor.fetchone() is None:
            return ()
    if sessions is None:
        from stock_a.research.entry_context.sessions import _load_calendar

        _, _, _, sessions = _load_calendar(cutoff)
    idx = bisect_left(sessions, birth)
    if idx == len(sessions) or sessions[idx] != birth:
        return ()
    due_days = [
        sessions[idx + horizon]
        for horizon in OUTCOME_HORIZONS
        if idx + horizon < len(sessions) and sessions[idx + horizon] <= cutoff
    ]
    return tuple(sorted(set(due_days)))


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
        SELECT source_symbol, t0_session, benchmark_ref_id, member_count FROM assignment
        """,
        (list(symbols), list(birth_days)),
    )
    assignments = {}
    counts: dict[tuple[date, str], set[int]] = {}
    for symbol, t0, ref, count in cursor.fetchall():
        assignments[symbol, t0] = ref
        counts.setdefault((t0, ref), set()).add(count)
    if not assignments:
        return {}
    dates, refs = map(list, zip(*counts, strict=True))
    cursor.execute(
        """
        SELECT m.t0_session, m.benchmark_ref_id, m.source_symbol, m.member_entity_id,
               m.weight_numerator, m.weight_denominator,
               (m.t0_p0_quality = 'OBSERVED' AND m.t0_p0_numerator > 0
                 AND m.coordinate_quality = 'OBSERVED'
                 AND frozen.capture_id IS NOT NULL AND proof.source_symbol IS NOT NULL) AS qualified
        FROM unnest(%s::date[], %s::text[]) AS k(t0_session, benchmark_ref_id)
        JOIN stock.formal_forward_benchmark_members m
          ON m.t0_session = k.t0_session AND m.benchmark_ref_id = k.benchmark_ref_id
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
        (dates, refs, cutoff, stock_basic_capture_id, due, cutoff),
    )
    baskets: dict[tuple[date, str], dict[str, tuple[str, Fraction | None, bool]]] = {}
    duplicate_baskets: set[tuple[date, str]] = set()
    for t0, ref, member, entity, num, den, qualified in cursor.fetchall():
        key = (t0, ref)
        members = baskets.setdefault(key, {})
        weight = (
            Fraction(num) / Fraction(den)
            if num is not None and den and den > 0
            else None
        )
        entry = (entity, weight, qualified)
        if member in members and members[member] != entry:
            duplicate_baskets.add(key)
        members[member] = entry
    earliest = min(birth_days)
    path_sessions = sessions[
        bisect_left(sessions, earliest) : bisect_left(sessions, due) + 1
    ]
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
        sessions=path_sessions,
        cutoff=cutoff,
    )
    saved_by_basket: dict[tuple[date, str], set[Decimal]] = {}
    for symbol, t0, ref, numerator, denominator in saved_industry:
        if assignments.get((symbol, t0)) == ref:
            saved_by_basket.setdefault((t0, ref), set()).add(numerator / denominator)
    results = {}
    returns: dict[tuple[str, date], Decimal | None] = {}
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
        weighted = Fraction(0)
        for member, (_, weight, qualified) in members.items():
            if not qualified or weight is None:
                break
            return_key = (member, t0)
            if return_key not in returns:
                returns[return_key], _ = _observed_return(
                    prices.get(member, {}), member, t0, due, sessions=path_sessions
                )
            value = returns[return_key]
            if value is None:
                break
            weighted += Fraction(value) * weight
        else:
            saved_values = saved_by_basket.get(key, set())
            if len(saved_values) == 1:
                results[key] = next(iter(saved_values))
            elif not saved_values:
                results[key] = _decimal_fraction(weighted)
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
    with _transaction(config, write=True, statement_timeout_ms=60000) as (_, cursor, _):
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
            f"""
            SELECT {_OBSERVATION_QUOTE_COLUMNS} FROM stock.source_raw_daily r
            JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
            WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date BETWEEN %s AND %s
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
            """,
            (scope, start, due, cutoff),
        )
        columns = [col.name for col in cursor.description]
        prices: dict[str, list[dict[str, Any]]] = {}
        for row in cursor:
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
            WITH candidates AS (
                SELECT o.source_symbol, b.t0_session, b.benchmark_ref_id,
                       b.benchmark_return_num, b.benchmark_return_den, b.updated_at
                FROM stock.formal_forward_benchmarks b
                JOIN stock.formal_research_observations o
                  ON b.target_key = 'OBS:' || o.id::text AND o.t0_session = b.t0_session
                JOIN unnest(%s::date[], %s::smallint[]) AS matching(birth, horizon)
                  ON matching.birth = b.t0_session AND b.horizon = matching.horizon
                WHERE o.entity_type = 'STOCK' AND o.source_symbol = ANY(%s::text[])
                  AND b.endpoint_session = %s
                  AND b.benchmark_kind = 'PRIMARY_INDUSTRY' AND b.outcome_quality = 'OBSERVED'
                  AND b.estimated_member_count = 0 AND o.entity_id = o.source_symbol
                  AND b.basket_member_count > 0 AND b.evaluable_member_count = b.basket_member_count
                  AND b.benchmark_return_num IS NOT NULL AND b.benchmark_return_den > 0
            ), basket_keys AS (
                SELECT DISTINCT t0_session, benchmark_ref_id FROM candidates
            ), latest_inputs AS (
                SELECT k.t0_session, k.benchmark_ref_id,
                       MAX(GREATEST(member.updated_at, quote.qfq_observed_completed_at,
                                    quote.raw_observed_completed_at)) AS changed_at
                FROM basket_keys k
                JOIN stock.formal_forward_benchmark_members member
                  ON member.t0_session = k.t0_session AND member.benchmark_ref_id = k.benchmark_ref_id
                 AND member.benchmark_kind = 'PRIMARY_INDUSTRY'
                JOIN stock.source_raw_daily quote ON quote.source_symbol = member.source_symbol
                 AND quote.session_date BETWEEN k.t0_session AND %s
                JOIN stock.source_captures capture ON capture.capture_id = quote.qfq_source_capture_id
                 AND capture.provider = 'BAOSTOCK' AND capture.range_end_session <= %s
                GROUP BY k.t0_session, k.benchmark_ref_id
            )
            SELECT DISTINCT c.source_symbol, c.t0_session, c.benchmark_ref_id,
                   c.benchmark_return_num, c.benchmark_return_den
            FROM candidates c LEFT JOIN latest_inputs i USING (t0_session, benchmark_ref_id)
            WHERE (i.changed_at > c.updated_at) IS NOT TRUE
            """,
            (
                list(birth_days),
                list(birth_days.values()),
                sorted({row[1] for row in events}),
                due,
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
        cursor.execute(
            """
            INSERT INTO stock.limit_research_outcome AS prior
                (limit_event_id, horizon, due_session, end_return, endpoint_kind,
                 endpoint_quality, quote_age_sessions, identity_quality, mfe, mae, mdd, peak_age,
                 mfe_quality, mae_quality, mdd_quality, peak_age_quality,
                 relimit_count, relimit_count_lower_bound, ever_relimit, relimit_quality,
                 metric_issues, market_return, market_excess, market_benchmark_symbol,
                 market_quality, sector_benchmark_ref, sector_return, sector_excess,
                 sector_quality, computed_at)
            SELECT fields.*, CURRENT_TIMESTAMP
            FROM unnest(%s::bigint[], %s::smallint[], %s::date[], %s::numeric[], %s::text[],
                        %s::text[], %s::smallint[], %s::text[], %s::numeric[], %s::numeric[],
                        %s::numeric[], %s::smallint[], %s::text[], %s::text[], %s::text[], %s::text[],
                        %s::integer[], %s::integer[], %s::text[], %s::text[], %s::jsonb[],
                        %s::numeric[], %s::numeric[], %s::text[], %s::text[], %s::text[],
                        %s::numeric[], %s::numeric[], %s::text[]) AS fields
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
            tuple(map(list, zip(*inserts, strict=True))),
        )

    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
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
    if start == end:
        return Decimal(0), "NON_PIT"
    if not (
        (base_coordinate is not None and base_coordinate == current_coordinate)
        or qfq_series_economically_comparable(
            prices, start, end, official_sessions=sessions
        )
    ):
        return None, "UNKNOWN"
    return _decimal_fraction(current_close / base_close - 1), "NON_PIT"


_OBSERVATION_QUOTE_COLUMNS = """
    r.source_symbol, r.source_code, r.session_date, r.source_capture_id, r.qfq_source_capture_id,
    r.qfq_observed_completed_at, r.qfq_response_session_date, r.qfq_response_source_code,
    r.qfq_adjustflag, r.qfq_bar_status, r.qfq_bar_reason,
    r.qfq_tradestatus_value, r.qfq_tradestatus_quality, r.qfq_tradestatus_reason,
    r.qfq_price_quality, r.qfq_price_reason,
    r.qfq_open, r.qfq_open_quality, r.qfq_open_reason,
    r.qfq_high, r.qfq_high_quality, r.qfq_high_reason,
    r.qfq_low, r.qfq_low_quality, r.qfq_low_reason,
    r.qfq_close, r.qfq_close_quality, r.qfq_close_reason,
    r.qfq_preclose, r.qfq_preclose_quality, r.raw_close, r.raw_close_quality,
    r.raw_preclose, r.raw_preclose_quality, r.price_quality
"""


def _read_observation_prices(
    cursor: Any, *, symbols: Sequence[str], sessions: Sequence[date], cutoff: date
) -> dict[str, dict[date, dict[str, Any]]]:
    if not symbols or not sessions:
        return {}
    cursor.execute(
        f"""
        SELECT {_OBSERVATION_QUOTE_COLUMNS} FROM stock.source_raw_daily r
        JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
        WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date = ANY(%s::date[])
          AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
        """,
        (list(symbols), list(sessions), cutoff),
    )
    columns = [column.name for column in cursor.description]
    prices: dict[str, dict[date, dict[str, Any]]] = {}
    for row in cursor:
        record = dict(zip(columns, row, strict=True))
        prices.setdefault(record["source_symbol"], {})[record["session_date"]] = record
    return prices


def refresh_limit_birth_labels(
    cursor: Any, *, session: date, previous: date | None
) -> None:
    """按T0与前一会话的当前有效原事实批量补出生标签（以 module_session_completeness 为权威，阻断 STALE）。"""
    cursor.execute(
        """
        WITH bounds AS (SELECT %s::date AS day, %s::date AS previous),
        targets(business_table, module_code) AS (
            VALUES
                ('stock.source_d1_structure_day_facts', 'D1'),
                ('stock.source_symbol_price_profiles', 'CORE_PROFILE'),
                ('stock.d2_primary_episode_day_facts', 'D2_LIFECYCLE')
        ),
        wanted_sessions AS (
            SELECT b.day AS target_session FROM bounds b
            UNION
            SELECT b.previous AS target_session FROM bounds b WHERE b.previous IS NOT NULL
        ),
        progress AS (
            SELECT DISTINCT ON (p.target_session, p.business_table)
                   p.target_session, p.business_table, p.status, p.source_capture_id
            FROM stock.data_job_progress p
            JOIN wanted_sessions ws ON ws.target_session = p.target_session
            JOIN targets t ON t.business_table = p.business_table
            ORDER BY p.target_session, p.business_table, p.updated_at DESC, p.job_id DESC
        ),
        completed AS (
            SELECT ws.target_session, t.business_table, p.source_capture_id
            FROM wanted_sessions ws
            CROSS JOIN targets t
            LEFT JOIN stock.module_session_completeness mc
              ON mc.module_code = t.module_code
             AND mc.scope_key = 'DEFAULT'
             AND mc.target_session = ws.target_session
            LEFT JOIN progress p
              ON p.target_session = ws.target_session
             AND p.business_table = t.business_table
            WHERE (mc.completeness_status = 'COMPLETE')
               OR (mc.target_session IS NULL
                   AND p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE'))
        ), labels AS (
            SELECT e.limit_event_id,
                   CASE WHEN d.generation_state = 'GENERATED' THEN d.anchor_created_session = b.day
                        WHEN d.generation_state = 'NOT_GENERATED' THEN FALSE END AS platform,
                   CASE WHEN p.profile_qualities[array_position(p.profile_field_ids, 'profile.trend')] = 'OBSERVED'
                        THEN p.profile_statuses[array_position(p.profile_field_ids, 'profile.trend')]
                             IN ('UPTREND', 'UPTREND_STRONG') END AS acceleration,
                   episode.scenario, d2.primary_status
            FROM bounds b
            JOIN stock.limit_research_event e ON e.t0_session = b.day AND e.currently_confirmed
            LEFT JOIN completed dp ON dp.target_session = b.day
              AND dp.business_table = 'stock.source_d1_structure_day_facts'
            LEFT JOIN stock.source_d1_structure_day_facts d ON d.target_session = dp.target_session
              AND d.source_symbol = e.source_symbol AND d.structure_type = 'BREAKOUT_PLATFORM'
              AND (dp.source_capture_id IS NULL OR d.target_capture_id = dp.source_capture_id)
              AND e.listing_start <= d.history_window_start
            LEFT JOIN completed pp ON pp.target_session = b.previous
              AND pp.business_table = 'stock.source_symbol_price_profiles'
            LEFT JOIN stock.source_raw_daily raw ON raw.session_date = pp.target_session
              AND raw.source_symbol = e.source_symbol AND raw.session_date >= e.listing_start
            LEFT JOIN stock.source_symbol_price_profiles p ON p.source_raw_id = raw.id
              AND p.source_symbol = raw.source_symbol AND p.target_session = raw.session_date
              AND p.source_capture_id = raw.qfq_source_capture_id
              AND p.price_coordinate = 'FORWARD_ADJUSTED'
            LEFT JOIN completed d2p ON d2p.target_session = b.day
              AND d2p.business_table = 'stock.d2_primary_episode_day_facts'
            LEFT JOIN stock.d2_primary_episode_day_facts d2 ON d2.session_date = d2p.target_session
              AND d2.entity_type = 'STOCK' AND d2.entity_id = e.source_symbol AND e.listing_start IS NOT NULL
            LEFT JOIN stock.d2_episodes episode ON episode.episode_id = d2.primary_episode_id
              AND episode.birth_session >= e.listing_start
        )
        UPDATE stock.limit_research_event e
           SET birth_platform_breakout = l.platform, birth_trend_acceleration = l.acceleration,
               birth_d2_scenario = l.scenario,
               birth_d2_status = CASE WHEN l.primary_status = 'SELECTED' AND l.scenario IS NULL
                                      THEN 'UNKNOWN' ELSE l.primary_status END,
               birth_labels_recorded_at = CURRENT_TIMESTAMP
        FROM labels l WHERE e.limit_event_id = l.limit_event_id
          AND ROW(e.birth_platform_breakout, e.birth_trend_acceleration, e.birth_d2_scenario, e.birth_d2_status)
              IS DISTINCT FROM ROW(l.platform, l.acceleration, l.scenario,
                  CASE WHEN l.primary_status = 'SELECTED' AND l.scenario IS NULL
                       THEN 'UNKNOWN' ELSE l.primary_status END)
        """,
        (session, previous),
    )


def refresh_limit_birth_label_dependencies(cursor: Any, *, session: date) -> None:
    """模块补缺影响当日出生和下一会话使用的前态。"""
    from stock_a.research.entry_context.sessions import _load_calendar

    _, _, _, sessions = _load_calendar(session)
    index = sessions.index(session)
    refresh_limit_birth_labels(
        cursor, session=session, previous=sessions[index - 1] if index else None
    )
    if index + 1 < len(sessions):
        refresh_limit_birth_labels(
            cursor, session=sessions[index + 1], previous=session
        )


def refresh_limit_board_changes(
    cursor: Any, *, session: date, previous: date | None
) -> None:
    """按当前有效台账和同快照成员批量替换证券日的板块变化（以 module_session_completeness 为权威，阻断 STALE）。"""
    cursor.execute(
        """
        WITH bounds AS (SELECT %s::date AS day, %s::date AS previous),
        targets(business_table, module_code) AS (
            VALUES
                ('stock.r03_sector_native_day_facts', 'R03_SECTOR_NATIVE'),
                ('stock.r03_sector_rotation_board_day_facts', 'R03_SECTOR_ROTATION')
        ),
        wanted_sessions AS (
            SELECT b.day AS target_session FROM bounds b
            UNION
            SELECT b.previous AS target_session FROM bounds b WHERE b.previous IS NOT NULL
        ),
        progress AS (
            SELECT DISTINCT ON (p.target_session, p.business_table)
                   p.target_session, p.business_table, p.status,
                   p.industry_snapshot_id, p.concept_snapshot_id
            FROM stock.data_job_progress p
            JOIN wanted_sessions ws ON ws.target_session = p.target_session
            JOIN targets t ON t.business_table = p.business_table
            ORDER BY p.target_session, p.business_table, p.updated_at DESC, p.job_id DESC
        ), completed AS (
            SELECT ws.target_session,
                   t.business_table,
                   COALESCE(mc.industry_snapshot_id, p.industry_snapshot_id) AS industry_snapshot_id,
                   COALESCE(mc.concept_snapshot_id, p.concept_snapshot_id) AS concept_snapshot_id
            FROM wanted_sessions ws
            CROSS JOIN targets t
            LEFT JOIN stock.module_session_completeness mc
              ON mc.module_code = t.module_code
             AND mc.scope_key = 'DEFAULT'
             AND mc.target_session = ws.target_session
            LEFT JOIN progress p
              ON p.target_session = ws.target_session
             AND p.business_table = t.business_table
            WHERE (mc.completeness_status = 'COMPLETE')
               OR (mc.target_session IS NULL
                   AND p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE'))
        ), symbols AS (
            SELECT s.source_symbol FROM bounds b JOIN stock.limit_stock_day s ON s.trade_date = b.day
            UNION
            SELECT e.source_symbol FROM bounds b
            JOIN stock.limit_research_event e ON e.t0_session = b.day AND e.currently_confirmed
        ), members AS (
            SELECT m.source_symbol, c.id, c.snapshot_id, c.board_kind, c.board_native_id AS board_id
            FROM bounds b
            JOIN completed p ON p.target_session = b.day
              AND p.business_table = 'stock.r03_sector_native_day_facts'
            JOIN stock.tdx_sector_catalog c ON (
                (c.board_kind = 'INDUSTRY' AND c.snapshot_id = p.industry_snapshot_id)
                OR (c.board_kind = 'CONCEPT' AND c.snapshot_id = p.concept_snapshot_id)
            )
            JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
            JOIN symbols s ON s.source_symbol = m.source_symbol
        ), relevant_boards AS (
            SELECT DISTINCT id, snapshot_id, board_kind, board_id FROM members
        ), board_states AS (
            SELECT c.id, b.previous,
                   CASE WHEN n.display_quality = 'OBSERVED'
                        AND prior.display_quality IN ('OBSERVED', 'FIRST_OBSERVED')
                        AND n.prev_trade_date = b.previous AND n.session_gap = 1
                        AND n.membership_complete AND prior.membership_complete
                        THEN SIGN(levels.current_level - levels.previous_level) END AS native_step,
                   CASE WHEN r.prev_trade_date = b.previous AND r.session_gap = 1
                         AND previous_r.rotation_state <> 'UNKNOWN' AND r.rotation_state <> 'UNKNOWN'
                        THEN r.rotation_state END AS rotation_current,
                   previous_r.rotation_state AS rotation_previous
            FROM bounds b
            JOIN completed q ON q.target_session = b.previous
              AND q.business_table = 'stock.r03_sector_native_day_facts'
            CROSS JOIN relevant_boards c
            JOIN stock.tdx_sector_catalog old_c ON old_c.board_kind = c.board_kind
              AND old_c.board_native_id = c.board_id
              AND old_c.snapshot_id = CASE c.board_kind
                    WHEN 'INDUSTRY' THEN q.industry_snapshot_id ELSE q.concept_snapshot_id END
            LEFT JOIN stock.r03_sector_native_day_facts n ON n.trade_date = b.day
              AND n.board_kind = c.board_kind AND n.board_id = c.board_id
            LEFT JOIN stock.r03_sector_native_day_facts prior ON prior.trade_date = b.previous
              AND prior.board_kind = c.board_kind AND prior.board_id = c.board_id
            CROSS JOIN LATERAL (
                SELECT array_position(ARRAY['NONE', 'PREWATCH', 'WARM', 'CONFIRMED'], n.display_maturity) AS current_level,
                       array_position(ARRAY['NONE', 'PREWATCH', 'WARM', 'CONFIRMED'], prior.display_maturity) AS previous_level
            ) levels
            LEFT JOIN completed rp ON rp.target_session = b.day
              AND rp.business_table = 'stock.r03_sector_rotation_board_day_facts'
              AND c.snapshot_id = CASE c.board_kind WHEN 'INDUSTRY' THEN rp.industry_snapshot_id ELSE rp.concept_snapshot_id END
            LEFT JOIN completed rq ON rq.target_session = b.previous AND rq.business_table = rp.business_table
              AND old_c.snapshot_id = CASE c.board_kind WHEN 'INDUSTRY' THEN rq.industry_snapshot_id ELSE rq.concept_snapshot_id END
            LEFT JOIN stock.r03_sector_rotation_board_day_facts r ON r.trade_date = rp.target_session
              AND r.board_kind = c.board_kind AND r.board_id = c.board_id
            LEFT JOIN stock.r03_sector_rotation_board_day_facts previous_r ON previous_r.trade_date = rq.target_session
              AND previous_r.board_kind = c.board_kind AND previous_r.board_id = c.board_id
            WHERE c.id = old_c.id OR NOT EXISTS (
                SELECT 1
                FROM (SELECT source_symbol FROM stock.tdx_sector_members WHERE catalog_id = c.id) current_members
                FULL JOIN (SELECT source_symbol FROM stock.tdx_sector_members WHERE catalog_id = old_c.id) prior_members
                  USING (source_symbol)
                WHERE current_members.source_symbol IS NULL OR prior_members.source_symbol IS NULL
            )
        ), observations AS (
            SELECT m.*, s.previous,
                   CASE s.native_step WHEN 1 THEN 'UP' WHEN -1 THEN 'DOWN' END AS native_direction,
                   CASE WHEN s.rotation_current <> s.rotation_previous
                        AND s.rotation_current IN ('PULSE', 'IN', 'ACCEPTED', 'EXPANDING',
                                                   'REACCELERATING', 'OUT', 'FAILED', 'REJECTED')
                        THEN s.rotation_current END AS rotation_state,
                   s.native_step IS NOT NULL AND s.rotation_current IS NOT NULL AS comparable
            FROM members m LEFT JOIN board_states s USING (id)
        ), summary AS (
            SELECT source_symbol,
                   CASE WHEN BOOL_OR(native_direction IS NOT NULL OR rotation_state IS NOT NULL)
                                  FILTER (WHERE board_kind = 'INDUSTRY') THEN TRUE
                        WHEN BOOL_AND(comparable) FILTER (WHERE board_kind = 'INDUSTRY') THEN FALSE END AS industry_changed,
                   CASE WHEN BOOL_OR(native_direction IS NOT NULL OR rotation_state IS NOT NULL)
                                  FILTER (WHERE board_kind = 'CONCEPT') THEN TRUE
                        WHEN BOOL_AND(comparable) FILTER (WHERE board_kind = 'CONCEPT') THEN FALSE END AS concept_changed,
                   CASE WHEN BOOL_OR(native_direction = 'UP' OR rotation_state IN
                                  ('PULSE', 'IN', 'ACCEPTED', 'EXPANDING', 'REACCELERATING')) THEN TRUE
                        WHEN COUNT(DISTINCT board_kind) = 2 AND BOOL_AND(comparable) THEN FALSE END AS resonance
            FROM observations GROUP BY source_symbol
        ), saved_birth AS (
            UPDATE stock.limit_research_event e
               SET birth_board_resonance = s.resonance, birth_labels_recorded_at = CURRENT_TIMESTAMP
            FROM bounds b CROSS JOIN symbols sym
            LEFT JOIN summary s ON s.source_symbol = sym.source_symbol
            WHERE e.t0_session = b.day AND e.source_symbol = sym.source_symbol AND e.currently_confirmed
              AND e.birth_board_resonance IS DISTINCT FROM s.resonance
        ), wanted AS (
            SELECT s.trade_date, o.source_symbol, o.board_kind, o.board_id, o.snapshot_id,
                   o.previous, o.native_direction, o.rotation_state
            FROM bounds b JOIN stock.limit_stock_day s ON s.trade_date = b.day
            JOIN observations o ON o.source_symbol = s.source_symbol
            WHERE o.native_direction IS NOT NULL OR o.rotation_state IS NOT NULL
        ), removed AS (
            DELETE FROM stock.limit_stock_board_change old USING bounds
            WHERE old.trade_date = bounds.day AND NOT EXISTS (
                SELECT 1 FROM wanted w WHERE w.source_symbol = old.source_symbol
                  AND w.board_kind = old.board_kind AND w.board_id = old.board_id
            )
            RETURNING old.source_symbol
        ), saved AS (
            INSERT INTO stock.limit_stock_board_change AS old
              (trade_date, source_symbol, board_kind, board_id, snapshot_id,
               previous_session, native_direction, rotation_state)
            SELECT * FROM wanted
            ON CONFLICT (trade_date, source_symbol, board_kind, board_id) DO UPDATE
              SET snapshot_id = EXCLUDED.snapshot_id, previous_session = EXCLUDED.previous_session,
                  native_direction = EXCLUDED.native_direction, rotation_state = EXCLUDED.rotation_state
            WHERE ROW(old.snapshot_id, old.previous_session, old.native_direction, old.rotation_state)
                  IS DISTINCT FROM ROW(EXCLUDED.snapshot_id, EXCLUDED.previous_session,
                                       EXCLUDED.native_direction, EXCLUDED.rotation_state)
            RETURNING old.source_symbol
        ), flags AS (
            SELECT s.source_symbol, q.industry_changed, q.concept_changed,
                   CASE WHEN q.industry_changed IS TRUE OR q.concept_changed IS TRUE
                        THEN array_append(array_remove(s.change_kinds, 'BOARD_CHANGE'), 'BOARD_CHANGE')
                        ELSE array_remove(s.change_kinds, 'BOARD_CHANGE') END AS kinds
            FROM bounds b JOIN stock.limit_stock_day s ON s.trade_date = b.day
            LEFT JOIN summary q ON q.source_symbol = s.source_symbol
        )
        UPDATE stock.limit_stock_day s
           SET change_kinds = f.kinds, industry_changed = f.industry_changed,
               concept_changed = f.concept_changed, computed_at = CURRENT_TIMESTAMP
        FROM bounds b, flags f WHERE s.trade_date = b.day AND s.source_symbol = f.source_symbol
          AND (ROW(s.industry_changed, s.concept_changed)
                   IS DISTINCT FROM ROW(f.industry_changed, f.concept_changed)
               OR NOT (s.change_kinds <@ f.kinds AND f.kinds <@ s.change_kinds)
               OR EXISTS (SELECT 1 FROM removed d WHERE d.source_symbol = s.source_symbol)
               OR EXISTS (SELECT 1 FROM saved i WHERE i.source_symbol = s.source_symbol))
        """,
        (session, previous),
    )


def refresh_limit_board_dependencies(cursor: Any, *, session: date) -> None:
    """只更新本日和以前态引用本日的下一官方会话。"""
    from stock_a.research.entry_context.sessions import _load_calendar

    _, _, _, sessions = _load_calendar(session)
    index = sessions.index(session)
    refresh_limit_board_changes(
        cursor, session=session, previous=sessions[index - 1] if index else None
    )
    if index + 1 < len(sessions):
        refresh_limit_board_changes(
            cursor, session=sessions[index + 1], previous=session
        )


def read_limit_board_context(
    cursor: Any, *, symbols: Sequence[str], sessions: Sequence[date]
) -> dict[tuple[date, str], dict[str, Any]]:
    """批量读取所需观察键的板块变化与独立LOO，缺事实按类别保留未知。"""
    if not symbols or not sessions:
        return {}
    cursor.execute(
        """
        WITH wanted_sessions AS (
            SELECT DISTINCT d AS target_session FROM unnest(%s::date[]) AS d
        ), progress AS (
            SELECT DISTINCT ON (target_session) target_session, status
            FROM stock.data_job_progress
            WHERE business_table = 'stock.r03_sector_loo_support_facts'
              AND target_session IN (SELECT target_session FROM wanted_sessions)
            ORDER BY target_session, updated_at DESC, job_id DESC
        ), completed AS (
            SELECT ws.target_session
            FROM wanted_sessions ws
            LEFT JOIN stock.module_session_completeness mc
              ON mc.module_code = 'R03_SECTOR_LOO'
             AND mc.scope_key = 'DEFAULT'
             AND mc.target_session = ws.target_session
            LEFT JOIN progress p ON p.target_session = ws.target_session
            WHERE (mc.completeness_status = 'COMPLETE')
               OR (mc.target_session IS NULL
                   AND p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE'))
        )
        SELECT l.trade_date, l.target_entity_id, l.board_kind,
               l.support_status, l.reason_code, l.algorithm_support_board_id
        FROM completed p
        JOIN stock.r03_sector_loo_support_facts l ON l.trade_date = p.target_session
        WHERE l.target_entity_id = ANY(%s::text[])
          AND l.candidate_count = (
              SELECT COUNT(*) FROM stock.r03_sector_loo_candidate_facts c WHERE c.loo_fact_id = l.id
          )
          AND (l.support_status <> 'SELECTED' OR EXISTS (
              SELECT 1 FROM stock.r03_sector_loo_candidate_facts c
              WHERE c.loo_fact_id = l.id AND c.is_selected_support
                AND c.board_id = l.algorithm_support_board_id
          ))
        """,
        (list(sessions), list(symbols)),
    )
    result = {}
    for day, symbol, kind, status, reason, board_id in cursor.fetchall():
        context = result.setdefault((day, symbol), {"changes": [], "loo": {}})
        context["loo"][kind] = {
            "status": status,
            "reason": reason,
            "board_id": board_id,
        }
    cursor.execute(
        """
        SELECT bc.* FROM stock.limit_stock_board_change bc
        JOIN stock.limit_tracking_day d
          ON d.trade_date = bc.trade_date AND NOT d.needs_refresh
        WHERE bc.trade_date = ANY(%s::date[]) AND bc.source_symbol = ANY(%s::text[])
        ORDER BY bc.trade_date, bc.source_symbol, bc.board_kind, bc.board_id
        """,
        (list(sessions), list(symbols)),
    )
    columns = [column.name for column in cursor.description]
    for row in cursor.fetchall():
        change = dict(zip(columns, row, strict=True))
        key = (change["trade_date"], change["source_symbol"])
        result.setdefault(key, {"changes": [], "loo": {}})["changes"].append(change)
    return result


def refresh_limit_radar_changes(cursor: Any, *, session: date) -> None:
    """读取现役 Radar 的真实风险变化及主跟踪段失效，替换本日对应标签（以 module_session_completeness 为权威，阻断 STALE）。"""
    cursor.execute(
        """
        WITH needed AS (
            SELECT DISTINCT previous_session AS day FROM stock.limit_stock_day WHERE trade_date = %s
            UNION SELECT %s::date
        ), targets(business_table) AS (
            VALUES ('stock.stock_risk_day_facts'), ('stock.stock_radar_day_events')
        ), progress AS (
            SELECT DISTINCT ON (p.target_session, p.business_table) p.target_session, p.business_table,
                   p.status, p.expected_rows, p.verified_rows
            FROM stock.data_job_progress p JOIN needed n ON n.day = p.target_session
            JOIN targets t ON t.business_table = p.business_table
            ORDER BY p.target_session, p.business_table, p.updated_at DESC, p.job_id DESC
        ), completed AS (
            SELECT n.day AS target_session, t.business_table
            FROM needed n
            CROSS JOIN targets t
            LEFT JOIN stock.module_session_completeness mc
              ON mc.module_code = 'D2_LIFECYCLE'
             AND mc.scope_key = 'DEFAULT'
             AND mc.target_session = n.day
            LEFT JOIN progress p
              ON p.target_session = n.day AND p.business_table = t.business_table
            WHERE (mc.completeness_status = 'COMPLETE')
               OR (mc.target_session IS NULL
                   AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                   AND p.expected_rows = p.verified_rows)
        ), changes AS (
            SELECT r.source_symbol,
                   CASE WHEN r.event_type = 'INVALIDATED'
                        THEN 'PRIMARY_EPISODE_INVALIDATED' ELSE r.event_type END AS kind
            FROM stock.stock_radar_day_events r
            JOIN stock.stock_risk_day_facts f USING (source_symbol, target_session)
            JOIN completed radar ON radar.target_session = r.target_session
              AND radar.business_table = 'stock.stock_radar_day_events'
            JOIN completed risk ON risk.target_session = r.target_session
              AND risk.business_table = 'stock.stock_risk_day_facts'
            JOIN stock.limit_stock_day s ON s.trade_date = r.target_session AND s.source_symbol = r.source_symbol
            LEFT JOIN completed before ON before.target_session = s.previous_session
              AND before.business_table = 'stock.stock_risk_day_facts'
            LEFT JOIN stock.stock_risk_day_facts prior ON prior.source_symbol = r.source_symbol
              AND prior.target_session = before.target_session
            WHERE r.target_session = %s AND (
                (r.event_type IN ('RISK_WORSENED', 'RISK_IMPROVED')
                 AND f.risk_quality = 'OBSERVED' AND prior.risk_quality = 'OBSERVED')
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
        (session, session, session, session, session),
    )


def refresh_limit_radar_dependencies(cursor: Any, *, session: date) -> None:
    """更新同日及已有结果中实际引用该风险前态的观察日。"""
    cursor.execute(
        """
        SELECT trade_date FROM stock.limit_stock_day
        WHERE trade_date = (
            SELECT trade_date FROM stock.limit_stock_day WHERE trade_date > %s
            ORDER BY trade_date LIMIT 1
        ) AND previous_session = %s
        LIMIT 1
        """,
        (session, session),
    )
    affected = {session, *(row[0] for row in cursor.fetchall())}
    for day in sorted(affected):
        refresh_limit_radar_changes(cursor, session=day)


def refresh_limit_rps_changes(cursor: Any, *, session: date) -> None:
    """复用现役相对排名变化，同股跨板重复关系只记一次（遵循 RPS_PULSE_GROUPS 台账门禁）。"""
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
              AND NOT EXISTS (
                  SELECT 1 FROM stock.module_session_completeness mc
                  WHERE mc.module_code = 'RPS_PULSE_GROUPS'
                    AND mc.scope_key = 'DEFAULT'
                    AND mc.target_session = f.target_session
                    AND mc.completeness_status <> 'COMPLETE'
              )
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
    from stock_a.research.entry_context.sessions import _load_calendar

    _, _, _, sessions = _load_calendar(session)
    index = sessions.index(session)
    window = sessions[max(0, index - ACTIVE_SESSION_COUNT) : index + 1]
    cursor.execute(
        """
        WITH scope AS (SELECT %s::date AS day, %s::text[] AS symbols, %s::date[] AS sessions),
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
              AND NOT EXISTS (
                  SELECT 1 FROM stock.module_session_completeness mc
                  WHERE mc.module_code = 'D1'
                    AND mc.scope_key = 'DEFAULT'
                    AND mc.target_session IN (s.trade_date, s.previous_session)
                    AND mc.completeness_status <> 'COMPLETE'
              )
              AND (scope.symbols IS NULL OR s.source_symbol = ANY(scope.symbols))
              AND (
                  cur.state IN ('BROKEN', 'RECLAIMED', 'RETESTING')
                  OR (cur.state = 'HELD_CONFIRMED' AND prior.state = 'RETESTING')
              )
              AND cur.comparability_status = 'COMPARABLE'
              AND prior.comparability_status = 'COMPARABLE'
              AND cur.quality = 'OBSERVED' AND prior.quality = 'OBSERVED'
        ), recovery_paths AS (
            -- 每个恢复锚只检查一遍官方会话，最近断点以前的回踩全部失效。
            SELECT t.source_symbol, t.anchor_id, anchor.created_session, path.pullback_session
            FROM transitions t
            JOIN stock.source_d1_anchors anchor ON anchor.id = t.anchor_id
              AND anchor.source_symbol = t.source_symbol
            CROSS JOIN scope
            CROSS JOIN LATERAL (
                SELECT MAX(calendar.day) FILTER (
                           WHERE observation.state = 'RETESTING' AND calendar.day < scope.day
                       ) AS pullback_session,
                       MAX(calendar.day) FILTER (WHERE observation.anchor_id IS NULL) AS last_gap
                FROM unnest(scope.sessions) AS calendar(day)
                LEFT JOIN stock.source_d1_anchor_day_observations observation
                  ON observation.anchor_id = t.anchor_id
                 AND observation.target_session = calendar.day
                 AND observation.source_symbol = t.source_symbol
                 AND observation.quality = 'OBSERVED'
                 AND observation.comparability_status = 'COMPARABLE'
                 AND observation.state <> 'BROKEN' AND observation.is_active
            ) path
            WHERE t.kind = 'RECOVERY' AND t.is_active AND path.pullback_session IS NOT NULL
              AND (path.last_gap IS NULL OR path.last_gap < path.pullback_session)
        ), member_proofs AS (
            SELECT DISTINCT ON (m.limit_event_id)
                   m.limit_event_id, m.current_symbol, p.anchor_id, p.pullback_session
            FROM scope
            JOIN stock.limit_research_event e ON e.t0_session = ANY(scope.sessions)
            JOIN stock.limit_event_observation m ON m.limit_event_id = e.limit_event_id
              AND m.trade_date = scope.day
            LEFT JOIN recovery_paths p ON p.source_symbol = m.current_symbol
              AND m.identity_state = 'CONTINUOUS' AND e.source_symbol = m.current_symbol
              AND e.listing_start <= e.t0_session AND p.created_session >= e.listing_start
              AND e.t0_session < p.pullback_session
            WHERE scope.symbols IS NULL OR m.current_symbol = ANY(scope.symbols)
            ORDER BY m.limit_event_id, p.pullback_session DESC NULLS LAST, p.anchor_id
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
                    AND NOT EXISTS (
                        SELECT 1 FROM stock.module_session_completeness mc
                        WHERE mc.module_code = 'D1'
                          AND mc.scope_key = 'DEFAULT'
                          AND mc.target_session = s.trade_date
                          AND mc.completeness_status <> 'COMPLETE'
                    )
              )
        ), grouped_changes AS (
            SELECT source_symbol, ARRAY_AGG(kind ORDER BY kind) AS kinds
            FROM changes GROUP BY source_symbol
        ), changed_proof_symbols AS (
            SELECT DISTINCT current_symbol FROM saved_proofs
        ), replacement AS (
            SELECT s.source_symbol, ARRAY(
                SELECT kind FROM unnest(s.change_kinds) AS current(kind)
                WHERE kind NOT IN (
                    'STRUCTURE_BREAK', 'RECOVERY', 'PULLBACK', 'RESTART_CANDIDATE', 'PLATFORM_BREAKOUT'
                )
            ) || COALESCE(c.kinds, ARRAY[]::text[]) AS change_kinds,
                proof.current_symbol IS NOT NULL AS proof_changed
            FROM scope
            JOIN stock.limit_stock_day s ON s.trade_date = scope.day
            LEFT JOIN grouped_changes c USING (source_symbol)
            LEFT JOIN changed_proof_symbols proof ON proof.current_symbol = s.source_symbol
            WHERE scope.symbols IS NULL OR s.source_symbol = ANY(scope.symbols)
        )
        UPDATE stock.limit_stock_day s
        SET change_kinds = r.change_kinds, computed_at = CURRENT_TIMESTAMP
        FROM scope, replacement r
        WHERE s.trade_date = scope.day AND s.source_symbol = r.source_symbol
          AND (
              NOT (s.change_kinds <@ r.change_kinds AND r.change_kinds <@ s.change_kinds)
              OR r.proof_changed
          )
        """,
        (session, list(symbols) if symbols is not None else None, list(window)),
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
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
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
    with _transaction(config, write=True, statement_timeout_ms=60000) as (_, cursor, _):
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
        active_symbols = sorted(active)
        cursor.execute(
            """
            DELETE FROM stock.limit_stock_day
            WHERE trade_date = %s AND NOT (source_symbol = ANY(%s::text[]))
            """,
            (session, active_symbols),
        )
        memberships = {
            (item.birth.event_id, item.current_symbol, item.age, item.identity_state)
            for group in (unresolved, *active.values())
            for item in group
        }
        event_ids, current_symbols, ages, states = (
            tuple(map(list, zip(*memberships, strict=True)))
            if memberships
            else ([], [], [], [])
        )
        cursor.execute(
            """
            WITH incoming AS (
                SELECT * FROM unnest(%s::bigint[], %s::text[], %s::smallint[], %s::text[])
                    AS k(event_id, symbol, age, state)
            ), obsolete AS (
                DELETE FROM stock.limit_event_observation o
                WHERE o.trade_date = %s AND NOT EXISTS (
                    SELECT 1 FROM incoming k WHERE k.event_id = o.limit_event_id
                )
            )
            INSERT INTO stock.limit_event_observation AS prior
                (limit_event_id, trade_date, current_symbol, age, identity_state)
            SELECT event_id, %s, symbol, age, state FROM incoming
            ON CONFLICT (limit_event_id, trade_date) DO UPDATE
               SET current_symbol = EXCLUDED.current_symbol, age = EXCLUDED.age,
                   identity_state = EXCLUDED.identity_state,
                   restart_anchor_id = NULL, restart_pullback_session = NULL
            WHERE ROW(prior.current_symbol, prior.age, prior.identity_state)
               IS DISTINCT FROM ROW(EXCLUDED.current_symbol, EXCLUDED.age, EXCLUDED.identity_state)
            """,
            (event_ids, current_symbols, ages, states, session, session),
        )
        if not active:
            cursor.execute(
                "DELETE FROM stock.limit_stock_board_change WHERE trade_date = %s",
                (session,),
            )
            return memberships, set()
        needed_days = (
            (previous, *window) if previous and previous not in window else window
        )
        prices = _read_observation_prices(
            cursor, symbols=active_symbols, sessions=needed_days, cutoff=cutoff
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
            (cutoff, session, active_symbols),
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
                changes.append("NEW_LIMIT")
            if first.age > 0 and (latest.age == 0 or up == "TRUE"):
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
                    ",".join(changes),
                )
            )
        cursor.execute(
            """
            INSERT INTO stock.limit_stock_day AS prior
                (source_symbol, trade_date, previous_session, latest_t0_event_id, earliest_active_t0_session,
                 latest_t0_session, active_event_count, age_latest, age_oldest, day_return,
                 day_return_quality, latest_t0_return, latest_t0_return_quality,
                 close_limit_up, close_limit_down, touched_limit_up, change_kinds, computed_at)
            SELECT symbol, day, previous, latest_id, first_t0, latest_t0, total, latest_age, oldest_age,
                   daily, daily_quality, cumulative, cumulative_quality, up, down, touch,
                   string_to_array(changes, ','), CURRENT_TIMESTAMP
            FROM unnest(%s::text[], %s::date[], %s::date[], %s::bigint[], %s::date[],
                        %s::date[], %s::integer[], %s::smallint[], %s::smallint[], %s::numeric[],
                        %s::text[], %s::numeric[], %s::text[], %s::text[], %s::text[], %s::text[], %s::text[])
                AS k(symbol, day, previous, latest_id, first_t0, latest_t0, total, latest_age, oldest_age,
                     daily, daily_quality, cumulative, cumulative_quality, up, down, touch, changes)
            ON CONFLICT (source_symbol, trade_date) DO UPDATE
               SET previous_session = EXCLUDED.previous_session, latest_t0_event_id = EXCLUDED.latest_t0_event_id,
                   earliest_active_t0_session = EXCLUDED.earliest_active_t0_session,
                   latest_t0_session = EXCLUDED.latest_t0_session, active_event_count = EXCLUDED.active_event_count,
                   age_latest = EXCLUDED.age_latest, age_oldest = EXCLUDED.age_oldest,
                   day_return = EXCLUDED.day_return, day_return_quality = EXCLUDED.day_return_quality,
                   latest_t0_return = EXCLUDED.latest_t0_return,
                   latest_t0_return_quality = EXCLUDED.latest_t0_return_quality,
                   close_limit_up = EXCLUDED.close_limit_up, close_limit_down = EXCLUDED.close_limit_down,
                   touched_limit_up = EXCLUDED.touched_limit_up,
                   change_kinds = EXCLUDED.change_kinds || ARRAY(
                       SELECT kind FROM unnest(prior.change_kinds) AS old(kind)
                       WHERE kind NOT IN ('NEW_LIMIT', 'RE_LIMIT', 'TOUCH_NOT_CLOSE', 'LIMIT_DOWN')
                   ), computed_at = CURRENT_TIMESTAMP
            WHERE ROW(prior.previous_session, prior.latest_t0_event_id, prior.earliest_active_t0_session,
                      prior.latest_t0_session, prior.active_event_count, prior.age_latest, prior.age_oldest,
                      prior.day_return, prior.day_return_quality, prior.latest_t0_return,
                      prior.latest_t0_return_quality, prior.close_limit_up, prior.close_limit_down,
                      prior.touched_limit_up) IS DISTINCT FROM
                  ROW(EXCLUDED.previous_session, EXCLUDED.latest_t0_event_id, EXCLUDED.earliest_active_t0_session,
                      EXCLUDED.latest_t0_session, EXCLUDED.active_event_count, EXCLUDED.age_latest, EXCLUDED.age_oldest,
                      EXCLUDED.day_return, EXCLUDED.day_return_quality, EXCLUDED.latest_t0_return,
                      EXCLUDED.latest_t0_return_quality, EXCLUDED.close_limit_up, EXCLUDED.close_limit_down,
                      EXCLUDED.touched_limit_up)
               OR NOT (EXCLUDED.change_kinds <@ prior.change_kinds
                   AND ARRAY(SELECT kind FROM unnest(prior.change_kinds) AS old(kind)
                             WHERE kind IN ('NEW_LIMIT', 'RE_LIMIT', 'TOUCH_NOT_CLOSE', 'LIMIT_DOWN'))
                        <@ EXCLUDED.change_kinds)
            """,
            tuple(map(list, zip(*rows, strict=True))),
        )

        refresh_limit_structure_changes(cursor, session=session)
        refresh_limit_rps_changes(cursor, session=session)
        refresh_limit_radar_changes(cursor, session=session)
        refresh_limit_board_changes(cursor, session=session, previous=previous)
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


from .limit_eligibility import (
    LimitBirth,
    LimitDayClassificationBundle,
    load_limit_day_classification_in_cursor,
)


def persist_limit_birth_from_source(
    config: Mapping[str, Any],
    *,
    session: date,
    sessions: Sequence[date],
    cutoff: date,
    directory_capture_id: int | None,
    stock_basic_capture_id: int | None,
    directory_reconciled: bool,
    current_job_id: Any = None,
    invalidation_out: dict[str, Any] | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
    classification_out: dict[str, LimitDayClassificationBundle] | None = None,
) -> LimitDayCoverage:
    """用已选名录与同日现役限价事实生产出生样本；可选通过 classification_out 同任务内存共享分类。"""
    if session > cutoff:
        raise ValueError("涨停专题目标日超过研究截止")
    with _transaction(config, write=True, statement_timeout_ms=60000) as (_, cursor, _):
        bundle = load_limit_day_classification_in_cursor(
            cursor,
            session=session,
            cutoff=cutoff,
            directory_capture_id=directory_capture_id,
            stock_basic_capture_id=stock_basic_capture_id,
            directory_reconciled=directory_reconciled,
        )
        if classification_out is not None:
            classification_out[session.isoformat()] = bundle
        roster = bundle.roster
        coverage = bundle.coverage
        births = {
            symbol: bundle.birth_candidates[symbol] for symbol in coverage.confirmed
        }
        disproven = bundle.disproven
        cursor.execute("SELECT CURRENT_TIMESTAMP")
        (computed_at,) = cursor.fetchone()
        birth_inval_report = replace_limit_birth_day(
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
        if birth_inval_report.get("deleted_by_table") or birth_inval_report.get(
            "invalidated_days_by_table"
        ):
            from stock_a.storage.postgres.data_jobs_invalidation import (
                finalize_limit_invalidation_in_cursor,
            )

            birth_changed_symbols = sorted(
                {
                    str(sym).strip().upper()
                    for sym in (birth_inval_report.get("changed_symbols") or ())
                    if sym
                }
            )
            if not birth_changed_symbols:
                birth_changed_symbols = [f"LIMIT_BIRTH:{session.isoformat()}"]
            finalized = finalize_limit_invalidation_in_cursor(
                cursor,
                limit_reports=(birth_inval_report,),
                cutoff=cutoff,
                current_job_id=current_job_id,
                changed_symbols=birth_changed_symbols,
                max_unconfirmed_invalidation_days=None,
                confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                reason_message="涨停专题出生分类或成员纠错，受影响观察与期限结果已失效。",
            )
            if invalidation_out is not None:
                invalidation_out.update(finalized)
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
            cursor.execute(
                """
                UPDATE stock.limit_research_event e
                SET early_discovery_session = v.day, early_discovery_age = v.age, early_discovery_quality = v.quality
                FROM unnest(%s::date[], %s::smallint[], %s::text[], %s::date[], %s::text[])
                    AS v(day, age, quality, t0, symbol)
                WHERE e.t0_session = v.t0 AND e.source_symbol = v.symbol
                  AND ROW(e.early_discovery_session, e.early_discovery_age, e.early_discovery_quality)
                      IS DISTINCT FROM ROW(v.day, v.age, v.quality)
                """,
                tuple(map(list, zip(*discovery_rows, strict=True))),
            )
            if cursor.rowcount:
                cursor.execute(
                    "UPDATE stock.limit_research_coverage_day SET computed_at = %s WHERE trade_date = %s",
                    (computed_at, session),
                )
        if births and pre_window:
            cursor.execute(
                f"""
                SELECT {_OBSERVATION_QUOTE_COLUMNS} FROM stock.source_raw_daily r
                JOIN stock.source_captures c ON c.capture_id = r.qfq_source_capture_id
                WHERE r.source_symbol = ANY(%s::text[]) AND r.session_date = ANY(%s::date[])
                  AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
                """,
                (sorted(births), list(pre_window), cutoff),
            )
            columns = [column.name for column in cursor.description]
            history: dict[str, dict[date, dict[str, Any]]] = {}
            for raw in cursor:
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
            cursor.execute(
                """
                UPDATE stock.limit_research_event e
                SET pre_ret5 = v.ret5, pre_ret10 = v.ret10, pre_ret20 = v.ret20, pre_ret30 = v.ret30,
                    pre_position20 = v.position, pre_position20_quality = v.position_quality,
                    pre_highest_close20 = v.highest_close, t0_amount_ratio20 = v.amount_ratio,
                    t0_amount_ratio20_quality = v.amount_quality,
                    profile_window_start = v.window_start, profile_window_end = v.window_end
                FROM unnest(%s::numeric[], %s::numeric[], %s::numeric[], %s::numeric[],
                            %s::numeric[], %s::text[], %s::numeric[], %s::numeric[], %s::text[],
                            %s::date[], %s::date[], %s::date[], %s::text[])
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
                tuple(map(list, zip(*profiles, strict=True))),
            )
            if cursor.rowcount:
                cursor.execute(
                    "UPDATE stock.limit_research_coverage_day SET computed_at = %s WHERE trade_date = %s",
                    (computed_at, session),
                )
        previous = sessions[index - 1] if index else None
        refresh_limit_birth_labels(cursor, session=session, previous=previous)
        refresh_limit_board_changes(cursor, session=session, previous=previous)
    return coverage


from .limit_research_views import read_limit_birth_day, read_limit_tracking


def read_limit_daily_context(
    cursor: Any, *, keys: Sequence[tuple[date, str]], cutoff: date
) -> dict[tuple[date, str], dict[str, Any]]:
    """读取页内或单T0的同日正式事实，以 module_session_completeness 为权威有效性判断并分别显示各模块质量。"""
    if not keys:
        return {}
    days, symbols = map(list, zip(*keys, strict=True))
    cursor.execute(
        """
        WITH keys AS (
            SELECT DISTINCT * FROM unnest(%s::date[], %s::text[]) AS k(day, symbol)
        ), previous AS (
            SELECT k.day, k.symbol, s.previous_session
            FROM keys k JOIN stock.limit_stock_day s ON s.trade_date = k.day AND s.source_symbol = k.symbol
            WHERE s.previous_session IS NOT NULL
        ), targets(business_table, module_code) AS (
            VALUES
                ('stock.source_symbol_price_profiles', 'CORE_PROFILE'),
                ('stock.source_cross_section_day_facts', 'CROSS_SECTION'),
                ('stock.stock_risk_day_facts', 'D2_LIFECYCLE'),
                ('stock.source_d1_structure_day_facts', 'D1'),
                ('stock.source_rps_pulse_t0_change_facts', 'RPS_PULSE_GROUPS')
        ), wanted_pairs AS (
            SELECT DISTINCT k.day AS target_session, t.business_table, t.module_code
            FROM keys k CROSS JOIN targets t
            UNION
            SELECT DISTINCT prev.previous_session AS target_session,
                   'stock.stock_risk_day_facts'::text AS business_table,
                   'D2_LIFECYCLE'::text AS module_code
            FROM previous prev
        ), progress AS (
            SELECT DISTINCT ON (p.target_session, p.business_table)
                   p.target_session, p.business_table, p.status, p.expected_rows, p.verified_rows
            FROM stock.data_job_progress p
            JOIN wanted_pairs wp
              ON wp.target_session = p.target_session
             AND wp.business_table = p.business_table
            ORDER BY p.target_session, p.business_table, p.updated_at DESC, p.job_id DESC
        ), completed AS (
            SELECT wp.target_session, wp.business_table
            FROM wanted_pairs wp
            LEFT JOIN stock.module_session_completeness mc
              ON mc.module_code = wp.module_code
             AND mc.scope_key = 'DEFAULT'
             AND mc.target_session = wp.target_session
            LEFT JOIN progress p
              ON p.target_session = wp.target_session
             AND p.business_table = wp.business_table
            WHERE (mc.completeness_status = 'COMPLETE')
               OR (mc.target_session IS NULL
                   AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                   AND p.expected_rows = p.verified_rows)
        )
        SELECT k.day AS trade_date, k.symbol AS source_symbol,
               p.ma20, p.ma20_quality, p.atr20, p.atr20_quality,
               p.profile_statuses[array_position(p.profile_field_ids, 'profile.trend')] AS trend,
               p.profile_qualities[array_position(p.profile_field_ids, 'profile.trend')] AS trend_quality,
               p.profile_statuses[array_position(p.profile_field_ids, 'profile.extension')] AS extension,
               p.profile_qualities[array_position(p.profile_field_ids, 'profile.extension')] AS extension_quality,
               CASE WHEN rc.provider = 'BAOSTOCK' AND raw.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                     AND raw.amount_quality = 'OBSERVED' AND raw.amount_unit_status = 'CNY_VERIFIED'
                    THEN raw.raw_amount END AS raw_amount,
               CASE WHEN rc.provider = 'BAOSTOCK' AND raw.raw_volume_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                    THEN raw.raw_volume END AS raw_volume,
               CASE WHEN rc.provider = 'BAOSTOCK' AND raw.raw_turn_quality = 'OBSERVED'
                    THEN raw.raw_turn_value END AS raw_turnover,
               x.rps5, x.rps5_quality, x.rps20, x.rps20_quality,
               pulse.rps5_change_state, pulse.rps20_change_state,
               r.risk_level, CASE WHEN risk.target_session IS NULL THEN 'NOT_COMPUTED'
                                  ELSE COALESCE(r.risk_quality, 'UNKNOWN') END AS risk_quality,
               CASE WHEN before.target_session IS NULL THEN 'NOT_COMPUTED'
                    ELSE COALESCE(prior_risk.risk_quality, 'UNKNOWN') END AS previous_risk_quality,
               r.confirmed_reasons, r.possible_reasons,
               r.selected_episode_id,
               CASE WHEN d1.target_session IS NULL THEN 'NOT_COMPUTED'
                    WHEN anchors.states IS NULL THEN 'UNKNOWN' ELSE 'OBSERVED' END AS anchor_quality,
               anchors.states AS anchor_states
        FROM keys k
        LEFT JOIN stock.source_raw_daily raw ON raw.session_date = k.day AND raw.source_symbol = k.symbol
        LEFT JOIN stock.source_captures rc ON rc.capture_id = raw.raw_source_capture_id AND rc.range_end_session <= %s
        LEFT JOIN stock.source_captures qc ON qc.capture_id = raw.qfq_source_capture_id
          AND qc.range_end_session <= %s AND qc.provider = 'BAOSTOCK'
        LEFT JOIN completed cp ON cp.target_session = k.day
          AND cp.business_table = 'stock.source_symbol_price_profiles'
        LEFT JOIN stock.source_symbol_price_profiles p ON p.source_raw_id = raw.id
          AND p.target_session = cp.target_session AND p.source_symbol = k.symbol
          AND p.source_capture_id = qc.capture_id AND p.price_coordinate = 'FORWARD_ADJUSTED'
        LEFT JOIN completed cx ON cx.target_session = k.day
          AND cx.business_table = 'stock.source_cross_section_day_facts'
        LEFT JOIN stock.source_cross_section_day_facts x ON x.target_session = cx.target_session
          AND x.source_symbol = k.symbol AND x.price_capture_id = qc.capture_id
        LEFT JOIN completed xp ON xp.target_session = k.day
          AND xp.business_table = 'stock.source_rps_pulse_t0_change_facts'
        LEFT JOIN previous prev ON prev.day = k.day AND prev.symbol = k.symbol
        LEFT JOIN stock.source_rps_pulse_t0_change_facts pulse ON pulse.target_session = xp.target_session
          AND pulse.source_symbol = k.symbol AND pulse.previous_session = prev.previous_session
        LEFT JOIN completed risk ON risk.target_session = k.day
          AND risk.business_table = 'stock.stock_risk_day_facts'
        LEFT JOIN stock.stock_risk_day_facts r ON r.target_session = risk.target_session
          AND r.source_symbol = k.symbol AND r.coordinate_id IN (
              'BAOSTOCK_QFQ:' || qc.capture_id::text,
              'FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:' || qc.capture_id::text || ':' || k.symbol
          )
        LEFT JOIN completed before ON before.target_session = prev.previous_session
          AND before.business_table = 'stock.stock_risk_day_facts'
        LEFT JOIN stock.stock_risk_day_facts prior_risk ON prior_risk.target_session = before.target_session
          AND prior_risk.source_symbol = k.symbol
        LEFT JOIN completed d1 ON d1.target_session = k.day
          AND d1.business_table = 'stock.source_d1_structure_day_facts'
        LEFT JOIN LATERAL (
            SELECT ARRAY_AGG(DISTINCT a.state ORDER BY a.state) AS states
            FROM stock.source_d1_anchor_day_observations a
            WHERE a.target_session = d1.target_session AND a.source_symbol = k.symbol
              AND a.comparability_status = 'COMPARABLE' AND a.quality = 'OBSERVED' AND a.is_active
        ) anchors ON TRUE
        """,
        (days, symbols, cutoff, cutoff),
    )
    columns = [column.name for column in cursor.description]
    return {
        (row[0], row[1]): dict(zip(columns, row, strict=True))
        for row in cursor.fetchall()
    }


def read_limit_stock_inputs(
    cursor: Any, *, symbol: str, session: date, cutoff: date
) -> dict[str, Any]:
    """有界读取同日当前有效 Core/Profile、排名、风险及主跟踪事实（遵循 module_session_completeness 门禁）。"""
    from . import completeness_ledger

    profile_blocked = completeness_ledger.get_module_session_read_state_in_cursor(
        cursor,
        module_code="CORE_PROFILE",
        target_session=session,
        legacy_readback=True,
    )["blocked"]
    xsec_blocked = completeness_ledger.get_module_session_read_state_in_cursor(
        cursor,
        module_code="CROSS_SECTION",
        target_session=session,
        legacy_readback=True,
    )["blocked"]
    risk_blocked = completeness_ledger.get_module_session_read_state_in_cursor(
        cursor,
        module_code="D2_LIFECYCLE",
        target_session=session,
        legacy_readback=True,
    )["blocked"]
    focus_blocked = completeness_ledger.get_module_session_read_state_in_cursor(
        cursor,
        module_code="FORMAL_FOCUS",
        target_session=session,
        legacy_readback=True,
    )["blocked"]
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
          ON NOT %s AND p.source_raw_id = raw.id AND p.source_symbol = raw.source_symbol
         AND p.target_session = raw.session_date AND p.source_capture_id = raw.qfq_source_capture_id
         AND p.price_coordinate = 'FORWARD_ADJUSTED'
        LEFT JOIN stock.source_cross_section_day_facts x
           ON NOT %s AND x.source_symbol = raw.source_symbol AND x.target_session = raw.session_date
           AND x.price_capture_id = raw.qfq_source_capture_id
        LEFT JOIN stock.stock_risk_day_facts risk
          ON NOT %s AND risk.source_symbol = raw.source_symbol AND risk.target_session = raw.session_date
        WHERE raw.source_symbol = %s AND raw.session_date = %s
        """,
        (cutoff, profile_blocked, xsec_blocked, risk_blocked, symbol, session),
    )
    raw_rows = cursor.fetchall()
    fields = [column.name for column in cursor.description]
    facts = dict(zip(fields, raw_rows[0], strict=True)) if len(raw_rows) == 1 else None
    if focus_blocked:
        focus: list[dict[str, Any]] = []
    else:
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
    saved_cutoff: datetime | None = None,
) -> dict[str, Any]:
    """读取一个T0的有界观察、期限结局及实际时间可见的归因证据。"""
    from .catalysts import (
        _T0_DISPOSITION_VALID,
        _T0_EFFECTIVE_GRADE,
        _T0_NEW_DISPUTE,
        read_stock_review,
        visible_evidence_access,
    )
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
        saved_before = min(saved_before, saved_cutoff) if saved_cutoff else saved_before
        clock = saved_before
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):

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
            status = (
                "HISTORY_UNAVAILABLE"
                if cursor.fetchone() or saved_cutoff is not None
                else "NOT_COMPUTED"
            )
            return {"status": status, "event": None}
        event = events[0]
        if saved_before is not None:
            for field in tuple(event):
                if field.startswith("birth_"):
                    event[field] = None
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
            SELECT m.limit_event_id, m.trade_date, m.current_symbol, m.age, m.identity_state,
                   CASE WHEN s.trade_date IS NOT NULL THEN m.restart_anchor_id END AS restart_anchor_id,
                   CASE WHEN s.trade_date IS NOT NULL THEN m.restart_pullback_session END AS restart_pullback_session,
                   s.day_return, s.day_return_quality, s.close_limit_up,
                   s.close_limit_down, s.change_kinds, s.industry_changed, s.concept_changed,
                   EXISTS (
                       SELECT 1 FROM stock.limit_research_event birth
                       JOIN stock.limit_research_coverage_day coverage
                         ON coverage.trade_date = birth.t0_session AND NOT coverage.needs_refresh
                       WHERE birth.t0_session = m.trade_date AND birth.source_symbol = m.current_symbol
                         AND birth.currently_confirmed
                         AND (%s::timestamptz IS NULL OR
                             GREATEST(birth.evidence_changed_at, coverage.computed_at) < %s)
                   ) AS confirmed_new_t0
            FROM stock.limit_event_observation m
            JOIN stock.limit_tracking_day d USING (trade_date)
            LEFT JOIN stock.limit_stock_day s
              ON s.trade_date = m.trade_date AND s.source_symbol = m.current_symbol
             AND (%s::timestamptz IS NULL OR s.computed_at < %s)
            WHERE m.limit_event_id = %s AND m.trade_date <= %s AND NOT d.needs_refresh
              AND (%s::timestamptz IS NULL OR d.computed_at < %s)
            ORDER BY m.trade_date
            """,
            (
                saved_before,
                saved_before,
                saved_before,
                saved_before,
                event_id,
                as_of,
                saved_before,
                saved_before,
            ),
        )
        observations = rows()
        expected_due = {
            horizon: sessions[t0_index + horizon]
            for horizon in OUTCOME_HORIZONS
            if t0_index + horizon < len(sessions)
        }
        cursor.execute(
            f"""
            SELECT o.* FROM stock.limit_research_outcome o
            JOIN unnest(%s::smallint[], %s::date[]) AS k(horizon, due)
              ON o.horizon = k.horizon AND o.due_session = k.due
            WHERE o.limit_event_id = %s AND k.due <= %s
              AND o.invalidated_at IS NULL
              AND NOT ({_OUTCOME_PENDING})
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
            SELECT a.*, ({_T0_NEW_DISPUTE}) AS reopened_by_dispute,
                   ({_T0_DISPOSITION_VALID}) AS disposition_valid,
                   ({_T0_EFFECTIVE_GRADE}) AS effective_grade
            FROM stock.limit_catalyst_assessment a
            JOIN stock.limit_research_event e USING (limit_event_id)
            CROSS JOIN (SELECT %s::timestamptz AS review_before) review_clock
            WHERE a.limit_event_id = %s AND a.research_date <= %s AND a.accepted_at < %s
            ORDER BY a.research_date DESC LIMIT 1
            """,
            (clock, event_id, research_date, clock),
        )
        assessments = rows()
        assessment = assessments[0] if assessments else None
        if assessment:
            assessment["attribution_grade"] = assessment.pop("effective_grade")
        if (
            assessment
            and not assessment["disposition_valid"]
            and assessment["review_status"]
            in ("REVIEWED", "SHARED_REVIEW", "NO_FINDING")
        ):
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
                SELECT l.role, e.title AS event_title, e.fact_summary,
                       e.published_at AS event_published_at, e.published_date AS event_published_date,
                       e.first_seen_at AS event_first_seen_at, v.*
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
            and obs["identity_state"] in {"AT_BIRTH", "CONTINUOUS"}
        )
        symbol = event["source_symbol"]
        price_rows = (
            _read_observation_prices(
                cursor, symbols=[symbol], sessions=allowed, cutoff=cutoff or as_of
            ).get(symbol, {})
            if saved_cutoff is None
            else {}
        )
        if saved_before is not None:
            price_rows = {
                day: row
                for day, row in price_rows.items()
                if row["qfq_observed_completed_at"] is not None
                and row["qfq_observed_completed_at"] < saved_before
            }
        observed_keys = [
            (obs["trade_date"], symbol)
            for obs in observations
            if obs["trade_date"] in visible
            and obs["identity_state"] in {"AT_BIRTH", "CONTINUOUS"}
            and obs["current_symbol"] == symbol
        ]
        daily_context = (
            read_limit_daily_context(cursor, keys=observed_keys, cutoff=cutoff or as_of)
            if saved_before is None
            else {}
        )
        board_context = (
            read_limit_board_context(
                cursor, symbols=[symbol], sessions=[day for day, _ in observed_keys]
            )
            if saved_before is None
            else {}
        )
    for obs in observations:
        day = obs["trade_date"]
        value, quality = (None, "UNKNOWN")
        if (
            day in visible
            and obs["identity_state"] in {"AT_BIRTH", "CONTINUOUS"}
            and obs["current_symbol"] == symbol
        ):
            value, quality = _observed_return(
                price_rows, symbol, event["t0_session"], day, sessions=visible
            )
            if value is None and saved_before is not None:
                quality = "HISTORY_UNAVAILABLE"
        key = (day, obs["current_symbol"])
        obs["daily_context"] = daily_context.get(key)
        obs["board_context"] = board_context.get(key)
        obs["return_since_t0"] = value
        obs["return_since_t0_quality"] = quality
        obs["shared_change_kinds"] = [
            kind
            for kind in (obs.pop("change_kinds") or [])
            if kind not in {"RESTART_CANDIDATE", "NEW_LIMIT", "RE_LIMIT"}
        ]
        obs["event_change_kinds"] = []
        if obs["restart_anchor_id"] is not None:
            obs["event_change_kinds"].append("RESTART_CANDIDATE")
        if obs["identity_state"] in {"AT_BIRTH", "CONTINUOUS"}:
            if obs["confirmed_new_t0"]:
                obs["event_change_kinds"].append("NEW_LIMIT")
            if day > event["t0_session"] and obs["close_limit_up"] == "TRUE":
                obs["event_change_kinds"].append("RE_LIMIT")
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
    board_kind: str | None = None,
    board_native_id: str | None = None,
    theme_id: int | None = None,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """仅聚合现存期限行，同时独立统计已到期却缺行的样本（支持同组/同主题筛选及前置双分母对照）。"""
    window = tuple(day for day in sessions if start <= day <= end)
    due_by_birth = {
        birth: due
        for index, birth in enumerate(sessions)
        if start <= birth <= end
        and index + horizon < len(sessions)
        and (due := sessions[index + horizon]) <= as_of
    }
    from .catalysts import _T0_DISPOSITION_VALID, _T0_EFFECTIVE_GRADE
    from .formal_cohort import FORMAL_STOCK_RULES
    from .limit_commonality import (
        commonality_schema_ready_in_cursor,
        read_limit_history_prior_signal_comparison_in_cursor,
    )

    commonality_ready = False
    if group_by == "commonality_intensity":
        with _transaction(config, write=False) as (_, check_cur, _):
            commonality_ready = commonality_schema_ready_in_cursor(check_cur)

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
        "structure": "COALESCE(labels.kind, 'UNKNOWN')",
        "board_resonance": """CASE WHEN bounds.saved_before IS NOT NULL THEN 'UNKNOWN'
                                  WHEN e.birth_board_resonance THEN 'BOARD_RESONANCE'
                                  WHEN e.birth_board_resonance IS FALSE THEN 'NO_BOARD_RESONANCE'
                                  ELSE 'UNKNOWN' END""",
        "commonality_intensity": (
            """CASE WHEN bounds.saved_before IS NOT NULL THEN 'UNKNOWN'
                    WHEN comm_max.max_confirmed >= 2 THEN 'MULTI_STOCK_CLUSTER'
                    WHEN comm_max.max_confirmed = 1 THEN 'SINGLE_STOCK_IN_BOARD'
                    ELSE 'UNKNOWN' END"""
            if commonality_ready
            else "'UNKNOWN'::text"
        ),
        "participation_kind": """
            CASE WHEN prev_part.prev_session IS NULL
                      OR e.listing_start IS NULL
                      OR prev_part.prev_session < e.listing_start
                 THEN 'UNKNOWN'
                 WHEN prev_part.prev_confirmed THEN 'CONTINUED_PARTICIPATION'
                 WHEN prev_part.prev_cov_complete OR prev_part.prev_assessed_not_up
                 THEN 'NEW_PARTICIPATION'
                 ELSE 'UNKNOWN' END
        """,
    }[group_by]
    group_join = {
        "structure": """
            LEFT JOIN LATERAL (
                SELECT DISTINCT kind
                FROM (VALUES
                    ('PLATFORM_BREAKOUT', e.birth_platform_breakout),
                    ('TREND_ACCELERATION', e.birth_trend_acceleration),
                    (e.birth_d2_scenario, e.birth_d2_status = 'SELECTED'),
                    ('NO_BIRTH_STRUCTURE', e.birth_platform_breakout IS FALSE
                        AND e.birth_trend_acceleration IS FALSE AND e.birth_d2_status = 'NOT_APPLICABLE')
                ) AS label(kind, present)
                WHERE bounds.saved_before IS NULL AND present AND kind IS NOT NULL
            ) labels ON TRUE
        """,
        "risk": """
            LEFT JOIN stock.stock_risk_day_facts prior_risk
              ON prior_risk.source_symbol = e.source_symbol
             AND prior_risk.target_session = bounds.sessions[array_position(bounds.sessions, e.t0_session) - 1]
             AND prior_risk.target_session >= e.listing_start
             AND prior_risk.risk_quality = 'OBSERVED'
             AND bounds.saved_before IS NULL
             AND NOT EXISTS (
                 SELECT 1 FROM stock.module_session_completeness mc
                 WHERE mc.module_code = 'D2_LIFECYCLE'
                   AND mc.scope_key = 'DEFAULT'
                   AND mc.target_session = prior_risk.target_session
                   AND mc.completeness_status <> 'COMPLETE'
             )
        """,
        "market": """
            LEFT JOIN stock.source_market_environment_day_facts environment
              ON environment.target_session = e.t0_session
             AND environment.raw_status = 'KNOWN' AND environment.breadth_source_kind = 'FORMAL_UNIVERSE'
             AND bounds.saved_before IS NULL
             AND NOT EXISTS (
                 SELECT 1 FROM stock.module_session_completeness mc
                 WHERE mc.module_code = 'MARKET_INDICES_ENV'
                   AND mc.scope_key = 'DEFAULT'
                   AND mc.target_session = environment.target_session
                   AND mc.completeness_status <> 'COMPLETE'
             )
        """,
        "catalyst": f"""
            LEFT JOIN LATERAL (
                SELECT CASE WHEN ({_T0_DISPOSITION_VALID}) AND NOT EXISTS (
                      SELECT 1
                      FROM stock.limit_catalyst_link link
                      JOIN stock.catalyst_event event USING (catalyst_event_id)
                      JOIN stock.catalyst_evidence evidence USING (catalyst_event_id, evidence_id)
                      WHERE link.limit_event_id = a.limit_event_id
                        AND link.research_date = a.research_date
                        AND (
                            GREATEST(event.accepted_at, evidence.accepted_at, event.verification_at)
                              > review_clock.review_before
                            OR (bounds.saved_before IS NOT NULL AND link.role = 'SUPPORT' AND (
                                evidence.access_status <> 'ACCESSED'
                                OR evidence.access_attested_at IS NULL
                                OR evidence.access_attested_at > review_clock.review_before
                                OR evidence.published_at IS NULL
                                OR evidence.published_at > review_clock.review_before
                            ))
                        )
                  ) THEN ({_T0_EFFECTIVE_GRADE}) END AS attribution_grade
                FROM stock.limit_catalyst_assessment a
                CROSS JOIN LATERAL (
                    SELECT CASE WHEN bounds.saved_before IS NULL
                                THEN (bounds.as_of + 1)::timestamp AT TIME ZONE 'Asia/Shanghai'
                                ELSE (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai'
                           END AS review_before
                ) review_clock
                WHERE a.limit_event_id = e.limit_event_id AND a.research_date <= bounds.as_of
                  AND a.accepted_at < review_clock.review_before
                ORDER BY a.research_date DESC LIMIT 1
            ) assessment ON TRUE
        """,
        "financial": """
            LEFT JOIN LATERAL (
                SELECT CASE WHEN f.change_kind = 'COMPARABLE_DELTA' THEN 'NO_SIGN_TRANSITION'
                            ELSE f.change_kind END AS change_kind
                FROM stock.fund_change_fact f
                WHERE f.source_symbol = e.source_symbol AND f.listing_start = e.listing_start
                  AND f.family = 'PROFIT' AND f.metric_code = 'net_profit'
                  AND f.comparison_kind = 'YOY' AND f.report_end <= e.t0_session
                  AND f.quality = 'OBSERVED'
                  AND f.current_value IS NOT NULL AND f.prior_value IS NOT NULL
                  AND f.prior_report_end IS NOT NULL AND f.delta_unit = 'CNY'
                  AND bounds.saved_before IS NULL
                  AND f.available_at <= (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai'
                  AND EXISTS (
                      SELECT 1 FROM stock.fund_profit_quarter p
                      WHERE p.source_symbol = f.source_symbol AND p.listing_start = f.listing_start
                        AND p.report_end = f.report_end
                        AND COALESCE(p.first_observed_at, p.value_available_at)
                              <= (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai'
                        AND NOT EXISTS (
                            SELECT 1 FROM stock.fund_profit_quarter newer
                            WHERE newer.source_symbol = p.source_symbol AND newer.listing_start = p.listing_start
                              AND newer.report_end > p.report_end AND newer.report_end <= e.t0_session
                              AND COALESCE(newer.first_observed_at, newer.value_available_at)
                                  <= (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai'
                        )
                  )
                ORDER BY f.report_end DESC LIMIT 1
            ) financial ON TRUE
        """,
        "commonality_intensity": (
            """
            LEFT JOIN LATERAL (
                SELECT MAX(grp.board_confirmed) AS max_confirmed
                FROM (
                    SELECT lbc.board_kind, lbc.board_native_id, SUM(lbc.confirmed_total_count) AS board_confirmed
                    FROM stock.limit_board_commonality_day lbc
                    JOIN stock.module_session_completeness r03_mc
                      ON r03_mc.module_code = 'R03_SECTOR_NATIVE' AND r03_mc.scope_key = 'DEFAULT'
                     AND r03_mc.target_session = lbc.trade_date AND r03_mc.completeness_status = 'COMPLETE'
                     AND lbc.snapshot_id = CASE lbc.board_kind WHEN 'INDUSTRY' THEN r03_mc.industry_snapshot_id ELSE r03_mc.concept_snapshot_id END
                    JOIN stock.module_session_completeness cmc
                      ON cmc.module_code = 'LIMIT_COMMONALITY' AND cmc.scope_key = 'DEFAULT'
                     AND cmc.target_session = lbc.trade_date AND cmc.completeness_status = 'COMPLETE'
                     AND cmc.last_verified_at >= c.computed_at
                     AND cmc.industry_snapshot_id IS NOT DISTINCT FROM r03_mc.industry_snapshot_id
                     AND cmc.concept_snapshot_id IS NOT DISTINCT FROM r03_mc.concept_snapshot_id
                    JOIN stock.tdx_sector_catalog tc
                      ON tc.snapshot_id = lbc.snapshot_id AND tc.board_kind = lbc.board_kind AND tc.board_native_id = lbc.board_native_id
                    JOIN stock.tdx_sector_members tm ON tm.catalog_id = tc.id AND tm.source_symbol = e.source_symbol
                    WHERE lbc.trade_date = e.t0_session AND bounds.saved_before IS NULL
                    GROUP BY lbc.board_kind, lbc.board_native_id
                    HAVING COUNT(*) = 4 AND COUNT(lbc.confirmed_total_count) = 4
                ) grp
            ) comm_max ON TRUE
            """
            if commonality_ready
            else ""
        ),
        "participation_kind": """
            LEFT JOIN LATERAL (
                SELECT ps.prev_session,
                       EXISTS (
                           SELECT 1 FROM stock.limit_research_coverage_day pc
                           WHERE pc.trade_date = ps.prev_session AND NOT pc.needs_refresh
                             AND pc.assessment_status = 'COMPLETE'
                             AND (bounds.saved_before IS NULL OR pc.computed_at < bounds.saved_before)
                       ) AS prev_cov_complete,
                       EXISTS (
                           SELECT 1 FROM stock.limit_research_coverage_day pc
                           JOIN stock.source_baostock_session_directory pd
                             ON pd.session_date = pc.trade_date AND pd.source_capture_id = pc.directory_capture_id AND pd.source_symbol = e.source_symbol
                           JOIN stock.source_raw_daily pr
                             ON pr.session_date = pc.trade_date AND pr.source_symbol = e.source_symbol AND pr.board = pd.board
                            AND pr.raw_is_st_quality = 'OBSERVED' AND pr.raw_is_st_value = '0'
                           JOIN stock.source_price_limit_day_facts pl
                             ON pl.target_session = pc.trade_date AND pl.source_symbol = e.source_symbol AND pl.source_capture_id = pr.raw_source_capture_id
                            AND pl.limit_status = 'ASSESSABLE' AND pl.close_limit_up = 'FALSE'
                           WHERE pc.trade_date = ps.prev_session AND NOT pc.needs_refresh AND bounds.saved_before IS NULL
                             AND e.listing_start IS NOT NULL AND e.listing_start <= ps.prev_session
                       ) AS prev_assessed_not_up,
                       EXISTS (
                           SELECT 1 FROM stock.limit_research_event pe
                           JOIN stock.limit_research_coverage_day pc
                             ON pc.trade_date = pe.t0_session AND NOT pc.needs_refresh
                            AND (bounds.saved_before IS NULL OR pc.computed_at < bounds.saved_before)
                           WHERE pe.t0_session = ps.prev_session AND pe.source_symbol = e.source_symbol
                             AND e.listing_start IS NOT NULL AND pe.listing_start = e.listing_start
                             AND pe.currently_confirmed
                             AND (bounds.saved_before IS NULL OR pe.evidence_changed_at < bounds.saved_before)
                       ) AS prev_confirmed
                FROM (SELECT bounds.sessions[array_position(bounds.sessions, e.t0_session) - 1] AS prev_session) ps
            ) prev_part ON TRUE
        """,
    }.get(group_by, "")
    metric_qualities = {
        "end_return": "endpoint_quality",
        "mfe": "mfe_quality",
        "mae": "mae_quality",
        "mdd": "mdd_quality",
        "market_excess": "market_excess_quality",
        "sector_excess": "sector_excess_quality",
        "peak_age": "peak_age_quality",
        "relimit_count": "relimit_quality",
        "ever_relimit_value": "relimit_quality",
    }
    distribution_metrics = (
        "end_return",
        "mfe",
        "mae",
        "mdd",
        "market_excess",
        "sector_excess",
    )
    aggregations = ", ".join(
        [
            f"""COUNT({metric}) AS {metric}_n,
                COUNT(*) FILTER (WHERE {metric} IS NULL AND {quality} = 'NOT_COMPUTED')
                    AS {metric}_pending_refresh"""
            for metric, quality in metric_qualities.items()
        ]
        + [
            f"""AVG({metric}) AS {metric}_mean,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY {metric}) AS {metric}_median,
                percentile_cont(0.25) WITHIN GROUP (ORDER BY {metric}) AS {metric}_p25,
                percentile_cont(0.75) WITHIN GROUP (ORDER BY {metric}) AS {metric}_p75"""
            for metric in distribution_metrics
        ]
        + ["AVG(peak_age) AS peak_age_mean", "AVG(relimit_count) AS relimit_count_mean"]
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
                SELECT %s::date AS as_of, %s::timestamptz AS saved_before, %s::date[] AS sessions,
                       %s::smallint AS horizon
            ),
            expected AS (SELECT * FROM unnest(%s::date[], %s::date[]) AS k(birth, due)),
            base AS (
                SELECT {group_column} AS group_key,
                       e.limit_event_id, e.source_symbol, e.listing_start, e.t0_session,
                       e.pre_position20, e.pre_position20_quality,
                       k.due IS NOT NULL AS due,
                       o.limit_event_id AS generated_id, o.endpoint_kind, e.early_discovery_quality,
                       (bounds.saved_before IS NOT NULL AND k.due IS NOT NULL AND o.limit_event_id IS NULL
                        AND EXISTS (
                            SELECT 1 FROM stock.limit_research_outcome hidden
                            WHERE hidden.limit_event_id = e.limit_event_id AND hidden.horizon = bounds.horizon
                              AND hidden.due_session = k.due
                              AND GREATEST(hidden.computed_at, hidden.invalidated_at) >= bounds.saved_before
                        )) AS history_unavailable,
                       o.endpoint_quality, o.mfe_quality, o.mae_quality, o.mdd_quality,
                       CASE WHEN 'NOT_COMPUTED' IN (o.endpoint_quality, o.market_quality)
                            THEN 'NOT_COMPUTED' ELSE o.market_quality END AS market_excess_quality,
                       CASE WHEN 'NOT_COMPUTED' IN (o.endpoint_quality, o.sector_quality)
                            THEN 'NOT_COMPUTED' ELSE o.sector_quality END AS sector_excess_quality,
                       CASE WHEN o.endpoint_kind = 'ACTUAL_CLOSE'
                            THEN o.end_return END AS end_return,
                       o.mfe, o.mae, o.mdd, o.market_excess, o.sector_excess,
                       o.ever_relimit, o.relimit_count, o.relimit_count_lower_bound, o.relimit_quality, o.peak_age, o.peak_age_quality,
                       CASE o.ever_relimit WHEN 'TRUE' THEN 1 WHEN 'FALSE' THEN 0 END AS ever_relimit_value,
                       CASE WHEN o.endpoint_kind = 'VERIFIED_TERMINAL_VALUE' THEN o.end_return END AS terminal_return,
                       CASE WHEN o.endpoint_kind = 'SUSPENSION_ESTIMATE' THEN o.end_return END AS estimated_return
                FROM stock.limit_research_event e
                CROSS JOIN bounds
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                LEFT JOIN expected k ON k.birth = e.t0_session
                LEFT JOIN stock.limit_research_outcome o
                  ON o.limit_event_id = e.limit_event_id AND o.horizon = bounds.horizon
                 AND o.due_session = k.due
                 AND o.invalidated_at IS NULL
                 AND (%s::timestamptz IS NULL OR GREATEST(o.computed_at, o.invalidated_at) < %s)
                {group_join}
                WHERE e.currently_confirmed AND e.t0_session = ANY(%s::date[])
                  AND (%s::timestamptz IS NULL OR e.evidence_changed_at < %s)
                  AND (%s::timestamptz IS NULL OR c.computed_at < %s)
                  AND (
                      %s::text IS NULL OR %s::text IS NULL OR EXISTS (
                          SELECT 1
                          FROM stock.module_session_completeness f_mc
                          JOIN stock.tdx_sector_catalog f_tc ON f_tc.board_kind = %s AND f_tc.board_native_id = %s
                           AND f_tc.snapshot_id = CASE %s WHEN 'INDUSTRY' THEN f_mc.industry_snapshot_id ELSE f_mc.concept_snapshot_id END
                          JOIN stock.tdx_sector_members f_tm ON f_tm.catalog_id = f_tc.id AND f_tm.source_symbol = e.source_symbol
                          WHERE f_mc.module_code = 'R03_SECTOR_NATIVE' AND f_mc.scope_key = 'DEFAULT'
                            AND f_mc.target_session = e.t0_session AND f_mc.completeness_status = 'COMPLETE'
                      )
                  )
                  AND (
                      %s::bigint IS NULL OR EXISTS (
                          SELECT 1 FROM stock.catalyst_theme_event f_te
                          JOIN stock.catalyst_event f_ev ON f_ev.catalyst_event_id = f_te.catalyst_event_id
                           AND f_ev.verification_status = 'VERIFIED'
                           AND f_ev.verification_at IS NOT NULL
                           AND (bounds.saved_before IS NULL OR (f_ev.accepted_at < bounds.saved_before AND f_ev.verification_at < bounds.saved_before))
                          JOIN stock.catalyst_stock_relation f_sr ON f_sr.catalyst_event_id = f_te.catalyst_event_id
                           AND f_sr.source_symbol = e.source_symbol AND e.listing_start IS NOT NULL AND f_sr.listing_start = e.listing_start
                           AND f_sr.confidence = 'VERIFIED' AND f_sr.relation_kind IN ('DIRECT', 'INDIRECT')
                           AND (bounds.saved_before IS NULL OR f_sr.updated_at < bounds.saved_before)
                          JOIN stock.catalyst_evidence f_ce ON f_ce.catalyst_event_id = f_sr.catalyst_event_id AND f_ce.evidence_id = f_sr.evidence_id
                           AND f_ce.stance = 'SUPPORT' AND f_ce.access_status = 'ACCESSED'
                           AND f_ce.retrieved_at IS NOT NULL AND f_ce.access_attested_at IS NOT NULL
                           AND (bounds.saved_before IS NULL OR (f_ce.accepted_at < bounds.saved_before AND f_ce.retrieved_at < bounds.saved_before AND f_ce.access_attested_at < bounds.saved_before))
                          WHERE f_te.theme_id = %s AND f_te.role <> 'COUNTER'
                            AND (bounds.saved_before IS NULL OR f_te.linked_at < bounds.saved_before)
                            AND NOT EXISTS (
                                SELECT 1 FROM stock.catalyst_event f_cev
                                JOIN stock.catalyst_evidence f_cce ON f_cce.catalyst_event_id = f_cev.catalyst_event_id
                                WHERE f_cev.related_event_id = f_ev.catalyst_event_id AND f_cev.relation_type = 'COUNTER'
                                  AND f_cev.verification_status = 'VERIFIED' AND f_cev.verification_at IS NOT NULL
                                  AND f_cce.access_status = 'ACCESSED' AND f_cce.stance = 'SUPPORT'
                                  AND f_cce.retrieved_at IS NOT NULL AND f_cce.access_attested_at IS NOT NULL
                                  AND (bounds.saved_before IS NULL OR (f_cev.verification_at < bounds.saved_before AND f_cev.accepted_at < bounds.saved_before AND f_cce.retrieved_at < bounds.saved_before AND f_cce.access_attested_at < bounds.saved_before))
                            )
                      )
                  )
            )
    """
    params = (
        as_of,
        saved_before,
        list(sessions),
        horizon,
        list(due_by_birth),
        list(due_by_birth.values()),
        saved_before,
        saved_before,
        list(window),
        saved_before,
        saved_before,
        saved_before,
        saved_before,
        board_kind,
        board_native_id,
        board_kind,
        board_native_id,
        board_kind,
        theme_id,
        theme_id,
    )
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        if sample_group is not None:
            cursor.execute(
                f"""
                {base_sql}, matching AS (
                    SELECT * FROM base WHERE group_key = %s
                ), page AS (
                    SELECT * FROM matching ORDER BY t0_session DESC, limit_event_id DESC
                    OFFSET %s LIMIT %s
                ), result_count AS (
                    SELECT COUNT(*) AS total FROM matching
                )
                SELECT result_count.total, page.* FROM result_count LEFT JOIN page ON TRUE
                ORDER BY page.t0_session DESC, page.limit_event_id DESC
                """,
                (*params, sample_group, offset, limit),
            )
            columns = [column.name for column in cursor.description]
            records = [dict(zip(columns, row, strict=True)) for row in cursor]
            total = records[0]["total"]
            items = [
                record for record in records if record["limit_event_id"] is not None
            ]
            for item in items:
                item.pop("total")
            return {"total": total, "items": items}
        cursor.execute(
            f"""
            {base_sql}, per_day AS (
                SELECT group_key, t0_session, AVG(end_return) AS return_mean
                FROM base GROUP BY group_key, t0_session
            ), daily AS (
                SELECT group_key, AVG(return_mean) AS equal_day_return_mean, COUNT(return_mean) AS equal_day_return_n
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
                   COUNT(*) FILTER (WHERE due AND generated_id IS NULL AND NOT history_unavailable) AS uncomputed,
                   COUNT(*) FILTER (WHERE history_unavailable) AS history_unavailable,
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
                   COUNT(relimit_count_lower_bound) FILTER (WHERE relimit_quality IN ('OBSERVED', 'PARTIAL')) AS relimit_lower_bound_n,
                   AVG(relimit_count_lower_bound) FILTER (WHERE relimit_quality IN ('OBSERVED', 'PARTIAL')) AS relimit_lower_bound_mean,
                   d.equal_day_return_mean, d.equal_day_return_n,
                   {aggregations}
            FROM base b JOIN daily d USING (group_key)
            GROUP BY b.group_key, d.equal_day_return_mean, d.equal_day_return_n ORDER BY b.group_key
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
            WITH bounds AS (
                SELECT %s::timestamptz AS saved_before, %s::date[] AS sessions,
                       %s::text[] AS cohort_stages, %s::smallint AS horizon
            ),
            expected AS (SELECT * FROM unnest(%s::date[], %s::date[]) AS k(birth, due)),
            progress AS (
                SELECT DISTINCT ON (p.target_session, p.stage_code, p.business_table)
                       p.target_session, p.stage_code, p.business_table, p.status,
                       p.expected_rows, p.verified_rows, p.completed_at
                FROM stock.data_job_progress p CROSS JOIN bounds
                WHERE p.target_session = ANY(bounds.sessions)
                  AND (p.stage_code = ANY(bounds.cohort_stages) OR p.stage_code = 'FORMAL_BENCHMARK_M5')
                  AND p.business_table IN ('stock.formal_research_observations',
                                           'stock.formal_cohort_evaluations',
                                           'stock.formal_cohort_event_subrows',
                                           'stock.formal_forward_target_outcomes')
                  AND NOT (p.status IN ('NOT_STARTED', 'NO_CHANGE')
                           AND p.completed_at IS NULL AND p.expected_rows IS NULL)
                ORDER BY p.target_session, p.stage_code, p.business_table, p.updated_at DESC, p.job_id DESC
            ), completed AS (
                SELECT p.* FROM progress p CROSS JOIN bounds
                WHERE p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                  AND p.expected_rows = p.verified_rows AND p.completed_at IS NOT NULL
                  AND (bounds.saved_before IS NULL OR p.completed_at < bounds.saved_before)
                  AND NOT (
                      p.stage_code = 'FORMAL_BENCHMARK_M5'
                      AND EXISTS (
                          SELECT 1 FROM stock.module_session_completeness mc
                          WHERE mc.module_code = 'FORMAL_BENCHMARK_M5'
                            AND mc.scope_key = 'DEFAULT'
                            AND mc.target_session = p.target_session
                            AND mc.completeness_status <> 'COMPLETE'
                      )
                  )
                  AND NOT (
                      p.stage_code LIKE 'FORMAL_COHORT:%%'
                      AND EXISTS (
                          SELECT 1 FROM stock.module_session_completeness mc
                          WHERE mc.module_code = 'FORMAL_COHORT'
                            AND mc.target_session = p.target_session
                            AND (mc.scope_key = 'DEFAULT'
                                 OR mc.scope_key = substring(p.stage_code FROM 15)
                                 OR mc.scope_key LIKE substring(p.stage_code FROM 15) || ':%%')
                            AND mc.completeness_status <> 'COMPLETE'
                      )
                  )
            ), cohort_rules AS (
                SELECT p.target_session, p.stage_code FROM completed p CROSS JOIN bounds
                WHERE p.stage_code = ANY(bounds.cohort_stages)
                  AND p.business_table IN ('stock.formal_research_observations',
                                           'stock.formal_cohort_evaluations',
                                           'stock.formal_cohort_event_subrows')
                GROUP BY p.target_session, p.stage_code HAVING COUNT(*) = 3
            ), covered AS (
                SELECT d.trade_date FROM stock.limit_research_coverage_day d CROSS JOIN bounds
                JOIN (
                    SELECT target_session, COUNT(*) AS rules FROM cohort_rules GROUP BY target_session
                ) p ON p.target_session = d.trade_date AND p.rules = cardinality(bounds.cohort_stages)
                WHERE d.trade_date = ANY(bounds.sessions) AND NOT d.needs_refresh
                  AND d.assessment_status = 'COMPLETE'
                  AND (bounds.saved_before IS NULL OR d.computed_at < bounds.saved_before)
            ), cohort_observations AS (
                SELECT o.id, o.t0_session, o.source_symbol
                FROM stock.formal_research_observations o
                CROSS JOIN bounds
                JOIN cohort_rules rule ON rule.target_session = o.t0_session
                  AND rule.stage_code = 'FORMAL_COHORT:' || o.rule_id
                WHERE o.t0_session = ANY(bounds.sessions) AND o.entity_type = 'STOCK'
                  AND o.enrollment_kind IN ('ENTRY', 'REENTRY') AND o.source_symbol IS NOT NULL
                  AND (bounds.saved_before IS NULL OR (
                      o.time_lane = 'L' AND o.source_available_at IS NOT NULL
                      AND o.first_captured_at IS NOT NULL
                      AND GREATEST(o.created_at, o.updated_at, o.source_available_at, o.first_captured_at)
                            < bounds.saved_before
                  ))
            ), candidates AS (
                SELECT o.id, o.t0_session, o.source_symbol
                FROM cohort_observations o CROSS JOIN bounds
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
                WHERE bounds.horizon <> 30 AND (bounds.saved_before IS NULL OR (
                    d.computed_at < bounds.saved_before AND raw.raw_observed_completed_at < bounds.saved_before
                ))
            ), security_days AS (
                SELECT c.t0_session, c.source_symbol, k.due IS NOT NULL AS due,
                       CASE WHEN COUNT(DISTINCT f.target_return_numerator / f.target_return_denominator) = 1
                            THEN MIN(f.target_return_numerator / f.target_return_denominator) END AS actual_return
                FROM candidates c CROSS JOIN bounds
                LEFT JOIN expected k ON k.birth = c.t0_session
                LEFT JOIN completed p ON p.target_session = c.t0_session
                  AND p.stage_code = 'FORMAL_BENCHMARK_M5' AND p.business_table = 'stock.formal_forward_target_outcomes'
                LEFT JOIN stock.formal_forward_target_outcomes f
                  ON p.target_session IS NOT NULL AND f.observation_id = c.id AND f.horizon = bounds.horizon AND f.endpoint_session = k.due
                 AND f.outcome_quality = 'OBSERVED' AND f.target_return_denominator > 0
                 AND f.quote_age_sessions IS NULL AND f.terminal_value_quality = 'NOT_APPLICABLE'
                 AND (bounds.saved_before IS NULL OR GREATEST(f.created_at, f.updated_at) < bounds.saved_before)
                GROUP BY c.t0_session, c.source_symbol, k.due
            )
            SELECT COUNT(*) FILTER (WHERE due), COUNT(*) FILTER (WHERE NOT due),
                   COUNT(actual_return), COUNT(DISTINCT t0_session) FILTER (WHERE actual_return IS NOT NULL),
                   AVG(actual_return), (SELECT COUNT(*) FROM covered),
                   (SELECT COUNT(DISTINCT (t0_session, source_symbol)) FROM cohort_observations),
                   (SELECT COUNT(DISTINCT source_symbol) FROM cohort_observations),
                   (SELECT COUNT(DISTINCT t0_session) FROM cohort_observations)
            FROM security_days
            """,
            (
                saved_before,
                list(window),
                [f"FORMAL_COHORT:{rule}" for rule in FORMAL_STOCK_RULES],
                horizon,
                list(due_by_birth),
                list(due_by_birth.values()),
            ),
        )
        (
            control_due,
            control_not_due,
            control_n,
            control_days,
            control_mean,
            control_covered,
            cohort_days,
            cohort_stocks,
            cohort_sessions,
        ) = cursor.fetchone()
        comparison.update(
            cohort_stock_days=cohort_days if cohort_days or control_covered else None,
            cohort_stocks=cohort_stocks if cohort_stocks or control_covered else None,
            cohort_sessions=cohort_sessions
            if cohort_sessions or control_covered
            else None,
            non_limit_cohort_candidates=control_due + control_not_due,
            non_limit_cohort_mature=control_due,
            non_limit_cohort_not_due=control_not_due,
            non_limit_cohort_mature_missing=control_due - control_n,
            non_limit_cohort_return_sessions=control_days,
            non_limit_cohort_covered_sessions=control_covered,
            non_limit_cohort_return_n=control_n,
            non_limit_cohort_return_mean=control_mean,
            non_limit_cohort_status=(
                "NOT_APPLICABLE"
                if horizon == 30
                else (
                    "AVAILABLE"
                    if control_n == control_due and control_covered == len(window)
                    else "PARTIAL"
                )
                if control_n
                else "NOT_COMPUTED"
                if control_due
                else "NOT_DUE"
                if control_not_due
                else "EMPTY"
                if window and control_covered == len(window)
                else "UNKNOWN"
            ),
        )
        comparison["prior_signal_comparison"] = (
            read_limit_history_prior_signal_comparison_in_cursor(
                cursor,
                window_sessions=window,
                all_sessions=sessions,
                as_of=as_of,
                saved_before=saved_before,
                board_kind=board_kind,
                board_native_id=board_native_id,
                theme_id=theme_id,
            )
            if group_by == "early"
            else None
        )
        comparison["scope_filter"] = {
            "board_kind": board_kind,
            "board_native_id": board_native_id,
            "theme_id": theme_id,
            "theme_filter_pit_note": (
                (
                    "AS_SAVED_VISIBLE_BEFORE_CUTOFF"
                    if saved_before
                    else "RETROSPECTIVE_NON_PIT"
                )
                if theme_id is not None
                else None
            ),
        }
    for item in items:
        for metric in metric_qualities:
            item[f"{metric}_unknown"] = (
                item["generated"]
                - item[f"{metric}_n"]
                - item[f"{metric}_pending_refresh"]
            )
        item["end_return_unknown"] -= (
            item["estimated_return_n"] + item["terminal_return_n"]
        )
        item["metric_coverage"] = {
            metric: {
                "mature": item["mature"],
                "generated": item["generated"],
                "n": item[f"{metric}_n"],
                "unknown": item[f"{metric}_unknown"],
                "pending_refresh": item[f"{metric}_pending_refresh"],
                "missing": item["uncomputed"],
                "history_unavailable": item["history_unavailable"],
                "not_due": item["not_due"],
                "estimated": item["estimated_return_n"]
                if metric == "end_return"
                else 0,
                "terminal": item["terminal_return_n"] if metric == "end_return" else 0,
            }
            for metric in metric_qualities
        }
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
        if group_by in {"market", "risk", "financial", "structure", "board_resonance"}
        else ("T0_SAVED" if saved_before is not None else "NON_PIT")
        if group_by == "catalyst"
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


def read_limit_birth_keys(
    config: Mapping[str, Any], *, session: date, cutoff: date
) -> tuple[str, frozenset[str]] | None:
    """独立读回事实名录的确认键，区分未生产与合法空集。"""
    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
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
) -> dict[str, Any]:
    """原子替换本日分类，保住重复样本ID和暂时缺证的历史，并返回真实物理删除报告。"""
    report = _new_limit_inval_report()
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
    report["changed_symbols"].update(
        str(sym).strip().upper()
        for sym in (set(previous_births) ^ set(confirmed) | set(disproven))
        if sym
    )
    cursor.execute(
        """
        SELECT assessment_status = 'COMPLETE' FROM stock.limit_research_coverage_day
        WHERE trade_date = %s
        """,
        (session,),
    )
    was_complete = cursor.fetchone() == (True,)
    if membership_changed or was_complete != (coverage.assessment_status == "COMPLETE"):
        affected_obs_days = limit_cleanup_observation_days(
            cursor, sessions=(session,), cutoff=None
        )
        if affected_obs_days:
            _mark_limit_tracking_needs_refresh_in_cursor(
                cursor, affected_obs_days, report
            )
    if disproven:
        cursor.execute(
            """
            DELETE FROM stock.limit_research_outcome o
            USING stock.limit_research_event e
            WHERE o.limit_event_id = e.limit_event_id
              AND e.t0_session = %s
              AND e.source_symbol = ANY(%s::text[])
            RETURNING o.due_session
            """,
            (session, sorted(disproven)),
        )
        out_rows = cursor.fetchall()
        if out_rows:
            _merge_limit_inval(
                report,
                table="stock.limit_research_outcome",
                row_count=len(out_rows),
                deleted_days=[row[0] for row in out_rows if type(row[0]) is date],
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
        if withdrawn_ids:
            # 仅对确实证伪撤销的父事件按严格子表优先顺序清理其关联派生子行，不以 CASCADE 隐去子行影响，
            # 绝不触碰独立催化事实表 catalyst_event/catalyst_evidence。
            cursor.execute(
                "SELECT to_regclass('stock.limit_catalyst_link') IS NOT NULL"
            )
            if bool(cursor.fetchone()[0]):
                cursor.execute(
                    """
                    DELETE FROM stock.limit_catalyst_link
                    WHERE limit_event_id = ANY(%s::bigint[])
                    RETURNING research_date
                    """,
                    (withdrawn_ids,),
                )
                link_rows = cursor.fetchall()
                if link_rows:
                    _merge_limit_inval(
                        report,
                        table="stock.limit_catalyst_link",
                        row_count=len(link_rows),
                        deleted_days=[
                            row[0] for row in link_rows if type(row[0]) is date
                        ],
                    )
            cursor.execute(
                "SELECT to_regclass('stock.limit_stock_board_change') IS NOT NULL"
            )
            if bool(cursor.fetchone()[0]):
                cursor.execute(
                    """
                    DELETE FROM stock.limit_stock_board_change bc
                    USING stock.limit_stock_day s
                    WHERE bc.source_symbol = s.source_symbol
                      AND bc.trade_date = s.trade_date
                      AND s.latest_t0_event_id = ANY(%s::bigint[])
                    RETURNING bc.trade_date
                    """,
                    (withdrawn_ids,),
                )
                bc_rows = cursor.fetchall()
                if bc_rows:
                    _merge_limit_inval(
                        report,
                        table="stock.limit_stock_board_change",
                        row_count=len(bc_rows),
                        deleted_days=[
                            row[0] for row in bc_rows if type(row[0]) is date
                        ],
                    )
            for table, key, date_col in (
                ("limit_catalyst_assessment", "limit_event_id", "research_date"),
                ("limit_research_outcome", "limit_event_id", "due_session"),
                ("limit_event_observation", "limit_event_id", "trade_date"),
                ("limit_stock_day", "latest_t0_event_id", "trade_date"),
            ):
                cursor.execute(
                    f"DELETE FROM stock.{table} WHERE {key} = ANY(%s::bigint[]) RETURNING {date_col}",
                    (withdrawn_ids,),
                )
                w_rows = cursor.fetchall()
                if w_rows:
                    _merge_limit_inval(
                        report,
                        table=f"stock.{table}",
                        row_count=len(w_rows),
                        deleted_days=[row[0] for row in w_rows if type(row[0]) is date],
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
        return report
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
    return report
