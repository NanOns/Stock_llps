"""除权分段精确零误差收敛的真实依赖窗口与下游失效范围解析辅助模块。

从 storage/postgres/data_jobs_invalidation.py 拆出，保持单文件行数约束（AGENTS.md A04）并消除重复 SQL。
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any


_FORMAL_PROGRESS_TABLES: tuple[str, ...] = (
    "stock.formal_cohort_evaluations",
    "stock.formal_cohort_event_subrows",
    "stock.formal_research_observations",
    "stock.formal_forward_benchmark_members",
    "stock.formal_forward_target_outcomes",
    "stock.formal_forward_benchmarks",
    "stock.formal_m5_matched_controls",
    "stock.formal_m5_control_outcomes",
    "stock.formal_structure_first_events",
)


def compute_profile_true_dep_start_map(
    cursor: Any,
    *,
    profile_rows: Sequence[tuple[date, str, date, date]],
    official_sessions: Sequence[date],
) -> dict[tuple[date, str], date]:
    """按现役 Core43 + Profile11 算法合同推导每条 (target_session, source_symbol) 的真实依赖起点。

    覆盖三类真实窗口（绝不机械写死 60 天）：
    1) 日线有效交易 Bar：CORE_MAX_ACTUAL_LOOKBACK(=70，覆盖 ma60/ma_slope60_atr/pos60/atr20 等)，
       遇停牌自动向前延伸，若有效 ACTUAL Bar 不足 70 条保守回退至 history_window_start；
    2) 闭合自然周（profile.closed_week_trend: count=5, offset=-1 -> 最近 6 个已闭合 ISO 周首日）；
    3) 闭合自然月（profile.closed_month_trend: count=3, offset=-1 -> 最近 4 个已闭合自然月首日）。
    """
    if not profile_rows:
        return {}
    from stock_a.research.core import CORE_MAX_ACTUAL_LOOKBACK

    month_spans: list[tuple[date, date]] = []
    cur_m: tuple[int, int] | None = None
    m_first: date | None = None
    m_last: date | None = None
    week_spans: list[tuple[date, date]] = []
    cur_w: tuple[int, int] | None = None
    w_first: date | None = None
    w_last: date | None = None
    for s in official_sessions:
        mk = (s.year, s.month)
        if mk != cur_m:
            if m_first is not None and m_last is not None:
                month_spans.append((m_first, m_last))
            cur_m, m_first, m_last = mk, s, s
        else:
            m_last = s
        wk = s.isocalendar()[:2]
        if wk != cur_w:
            if w_first is not None and w_last is not None:
                week_spans.append((w_first, w_last))
            cur_w, w_first, w_last = wk, s, s
        else:
            w_last = s
    if m_first is not None and m_last is not None:
        month_spans.append((m_first, m_last))
    if w_first is not None and w_last is not None:
        week_spans.append((w_first, w_last))
    month_ends = [end for _, end in month_spans]
    week_ends = [end for _, end in week_spans]

    target_period_start: dict[date, date | None] = {}
    for t_day in {r[0] for r in profile_rows}:
        m_cnt = bisect_right(month_ends, t_day)
        w_cnt = bisect_right(week_ends, t_day)
        if m_cnt >= 4 and w_cnt >= 6:
            target_period_start[t_day] = min(
                month_spans[m_cnt - 4][0], week_spans[w_cnt - 6][0]
            )
        else:
            target_period_start[t_day] = None

    syms = sorted({r[1] for r in profile_rows})
    min_hw = min(r[2] for r in profile_rows)
    max_t = max(r[0] for r in profile_rows)
    cursor.execute(
        """SELECT source_symbol, session_date
           FROM stock.source_raw_daily
           WHERE source_symbol = ANY(%s::text[])
             AND session_date >= %s
             AND session_date <= %s
             AND qfq_bar_status = 'TARGET_PRESENT'
             AND qfq_tradestatus_value = '1'
             AND qfq_close_quality = 'OBSERVED'
           ORDER BY source_symbol, session_date""",
        (syms, min_hw, max_t),
    )
    actual_by_sym: dict[str, list[date]] = {}
    for sym_r, sdate_r in cursor.fetchall():
        if sym_r and type(sdate_r) is date:
            actual_by_sym.setdefault(str(sym_r).strip().upper(), []).append(sdate_r)

    dep_map: dict[tuple[date, str], date] = {}
    for t_day, sym_u, hw_start, _hw_end in profile_rows:
        period_start = target_period_start.get(t_day)
        if period_start is None:
            dep_map[(t_day, sym_u)] = hw_start
            continue
        act_days = actual_by_sym.get(sym_u, ())
        pos = bisect_right(act_days, t_day)
        if pos < CORE_MAX_ACTUAL_LOOKBACK:
            dep_map[(t_day, sym_u)] = hw_start
            continue
        core_start = act_days[pos - CORE_MAX_ACTUAL_LOOKBACK]
        dep_map[(t_day, sym_u)] = max(hw_start, min(core_start, period_start))
    return dep_map


def resolve_segmented_profile_sessions_in_cursor(
    cursor: Any,
    *,
    symbol_list: Sequence[str],
    changed_set: set[date],
    changed_sorted: Sequence[date],
    min_changed: date,
    max_changed: date,
    official_sessions: Sequence[date],
    pure_events_by_sym: Mapping[str, Sequence[date]],
    seg_strict_scaled_by_sym: Mapping[str, Sequence[date]],
    seg_strict_bp_by_sym: Mapping[str, Sequence[date]],
    non_strict_by_sym: Mapping[str, Sequence[date]],
) -> set[date]:
    """按真实算法依赖窗口判定分段除权收敛下真正需要全市场重算的 CORE_PROFILE 目标日。"""
    cursor.execute(
        """SELECT target_session, source_symbol, history_window_start, history_window_end
           FROM stock.source_symbol_price_profiles
           WHERE source_symbol = ANY(%s::text[])
             AND target_session >= %s
             AND history_window_start <= %s
             AND history_window_end >= %s
             AND EXISTS (
                 SELECT 1 FROM unnest(%s::date[]) AS ch(d)
                 WHERE history_window_start <= ch.d AND ch.d <= history_window_end
             )""",
        (
            list(symbol_list),
            min_changed,
            max_changed,
            min_changed,
            list(changed_sorted),
        ),
    )
    cand_prof_rows = [
        (r[0], str(r[1]).strip().upper(), r[2], r[3])
        for r in cursor.fetchall()
        if type(r[0]) is date and r[1] and type(r[2]) is date and type(r[3]) is date
    ]
    dep_start_map = compute_profile_true_dep_start_map(
        cursor,
        profile_rows=cand_prof_rows,
        official_sessions=official_sessions,
    )
    profile_sessions = set(changed_set)
    for t_day, sym_u, hw_start, _hw_end in cand_prof_rows:
        if sym_u not in seg_strict_scaled_by_sym:
            if sym_u not in pure_events_by_sym:
                profile_sessions.add(t_day)
            continue
        dep_start = dep_start_map.get((t_day, sym_u), hw_start)
        sym_ns = non_strict_by_sym.get(sym_u, ())
        sym_bps = seg_strict_bp_by_sym.get(sym_u, ())
        if any(dep_start <= d <= t_day for d in sym_ns) or any(
            dep_start < bp <= t_day for bp in sym_bps
        ):
            profile_sessions.add(t_day)
    return profile_sessions


def resolve_d2_existing_days_in_cursor(
    cursor: Any,
    *,
    r04_affected: Sequence[date],
    all_syms_strict_or_segmented: bool,
) -> set[date]:
    """查询受 D0/D1 上游影响的 D2 状态机已存日期；分段收敛下不因早于库内最早 D2 的早段日放大。"""
    if not r04_affected:
        return set()
    if all_syms_strict_or_segmented:
        cursor.execute("SELECT MIN(session_date) FROM stock.d2_episode_day_states")
        min_d2_row = cursor.fetchone()
        min_existing_d2 = (
            min_d2_row[0]
            if min_d2_row is not None and type(min_d2_row[0]) is date
            else None
        )
        r04_in_d2 = (
            [d for d in r04_affected if d >= min_existing_d2]
            if min_existing_d2 is not None
            else []
        )
        if not r04_in_d2:
            return set()
        r04_min_day = min(r04_in_d2)
    else:
        r04_min_day = min(r04_affected)
    cursor.execute(
        """SELECT DISTINCT session_date FROM stock.d2_episode_day_states
           WHERE session_date >= %s""",
        (r04_min_day,),
    )
    return {row[0] for row in cursor.fetchall() if type(row[0]) is date}


def query_formal_t0_changed_sessions_in_cursor(
    cursor: Any,
    *,
    exact_days: Sequence[date] | None = None,
    min_session: date | None = None,
    seed_days: set[date] | None = None,
) -> list[date]:
    """按精确日期集合（分段收敛）或起始日期（保守路径）查询受影响的 Formal T0 / Cohort 日期。"""
    if exact_days is not None:
        days_list = sorted({d for d in exact_days if type(d) is date})
        if not days_list:
            return []
        cursor.execute(
            """SELECT target_session FROM stock.formal_cohort_evaluations
               WHERE target_session = ANY(%s::date[])
               UNION SELECT target_session FROM stock.formal_cohort_event_subrows
               WHERE target_session = ANY(%s::date[])
               UNION SELECT t0_session FROM stock.formal_research_observations
               WHERE t0_session = ANY(%s::date[])
               UNION SELECT t0_session FROM stock.formal_forward_benchmark_members
               WHERE t0_session = ANY(%s::date[])
               UNION SELECT t0_session FROM stock.formal_forward_target_outcomes
               WHERE t0_session = ANY(%s::date[])
               UNION SELECT t0_session FROM stock.formal_forward_benchmarks
               WHERE t0_session = ANY(%s::date[])
               UNION SELECT t0_session FROM stock.formal_m5_matched_controls
               WHERE t0_session = ANY(%s::date[])
               UNION SELECT t0_session FROM stock.formal_structure_first_events
               WHERE t0_session = ANY(%s::date[])
               UNION SELECT ob.t0_session FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session = ANY(%s::date[])
               ORDER BY 1""",
            (days_list,) * 9,
        )
        found = {row[0] for row in cursor.fetchall() if type(row[0]) is date}
        cursor.execute(
            """SELECT DISTINCT target_session
               FROM stock.data_job_progress
               WHERE target_session = ANY(%s::date[])
                 AND business_table=ANY(%s::text[])
                 AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
               ORDER BY target_session""",
            (days_list, list(_FORMAL_PROGRESS_TABLES)),
        )
        found.update(row[0] for row in cursor.fetchall() if type(row[0]) is date)
        return sorted(found)

    assert min_session is not None
    cursor.execute(
        """SELECT target_session FROM stock.formal_cohort_evaluations
           WHERE target_session >= %s
           UNION SELECT target_session FROM stock.formal_cohort_event_subrows
           WHERE target_session >= %s
           UNION SELECT t0_session FROM stock.formal_research_observations
           WHERE t0_session >= %s
           UNION SELECT t0_session FROM stock.formal_forward_benchmark_members
           WHERE t0_session >= %s
           UNION SELECT t0_session FROM stock.formal_forward_target_outcomes
           WHERE t0_session >= %s
           UNION SELECT t0_session FROM stock.formal_forward_benchmarks
           WHERE t0_session >= %s
           UNION SELECT t0_session FROM stock.formal_m5_matched_controls
           WHERE t0_session >= %s
           UNION SELECT t0_session FROM stock.formal_structure_first_events
           WHERE t0_session >= %s
           UNION SELECT ob.t0_session FROM stock.formal_m5_control_outcomes o
           JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
           WHERE ob.t0_session >= %s
           ORDER BY 1""",
        (min_session,) * 9,
    )
    found = set(seed_days or ()) | {
        row[0] for row in cursor.fetchall() if type(row[0]) is date
    }
    cursor.execute(
        """SELECT DISTINCT target_session
           FROM stock.data_job_progress
           WHERE target_session >= %s
             AND business_table=ANY(%s::text[])
             AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
           ORDER BY target_session""",
        (min_session, list(_FORMAL_PROGRESS_TABLES)),
    )
    found.update(row[0] for row in cursor.fetchall() if type(row[0]) is date)
    return sorted(found)


def resolve_forward_and_sector_followup_in_cursor(
    cursor: Any,
    *,
    ex_dividend_targeted: bool,
    is_mixed_rebase_batch: bool,
    all_syms_strict_or_segmented: bool,
    symbol_list: Sequence[str],
    pure_events_by_sym: Mapping[str, Sequence[date]],
    seg_strict_bp_by_sym: Mapping[str, Sequence[date]],
    non_strict_by_sym: Mapping[str, Sequence[date]],
    non_pure_sym_set: set[str],
    all_non_strict_days: Sequence[date],
    non_pure_changed_set: set[date],
    changed_sorted: Sequence[date],
    official_sessions: Sequence[date],
    sess_index: Mapping[date, int],
) -> tuple[set[tuple[date, int]], set[tuple[date, str, int]]]:
    """探测受影响的 source_forward_path_facts 与 source_sector_pulse_followup_facts 跨期记录。"""
    fwd_rows: list[Any] = []
    fwd_existing_pairs: set[tuple[date, int]] = set()
    ev_pair_syms: list[str] = []
    ev_pair_days: list[date] = []
    if ex_dividend_targeted or is_mixed_rebase_batch or seg_strict_bp_by_sym:
        ev_map: dict[str, set[date]] = {}
        for sym_u, evs in pure_events_by_sym.items():
            ev_map.setdefault(sym_u, set()).update(evs)
        for sym_u, bps in seg_strict_bp_by_sym.items():
            ev_map.setdefault(sym_u, set()).update(bps)
        for sym_u, evs in sorted(ev_map.items()):
            for ev_d in sorted(evs):
                ev_pair_syms.append(sym_u)
                ev_pair_days.append(ev_d)
        if ev_pair_syms:
            cursor.execute(
                """WITH ev_pairs(sym, ev_day) AS (
                       SELECT * FROM unnest(%s::text[], %s::date[])
                   )
                   SELECT DISTINCT f.target_session, f.horizon
                   FROM stock.source_forward_path_facts f
                   JOIN ev_pairs ep
                     ON f.source_symbol = ep.sym
                   WHERE f.target_session <= ep.ev_day
                     AND ep.ev_day <= f.endpoint_session""",
                (ev_pair_syms, ev_pair_days),
            )
            fwd_rows.extend(cursor.fetchall())

    non_pure_syms = (
        sorted(non_strict_by_sym)
        if all_syms_strict_or_segmented
        else (sorted(non_pure_sym_set) if is_mixed_rebase_batch else list(symbol_list))
    )
    non_pure_days = (
        list(all_non_strict_days)
        if all_syms_strict_or_segmented
        else (
            sorted(non_pure_changed_set)
            if is_mixed_rebase_batch
            else list(changed_sorted)
        )
    )
    if not ex_dividend_targeted and non_pure_syms and non_pure_days:
        cursor.execute(
            """SELECT DISTINCT f.target_session, f.horizon
               FROM stock.source_forward_path_facts f
               WHERE f.source_symbol = ANY(%s::text[])
                 AND EXISTS (
                     SELECT 1
                     FROM unnest(%s::date[]) AS ch(d)
                     WHERE f.target_session <= ch.d
                       AND ch.d <= f.endpoint_session
                 )""",
            (non_pure_syms, non_pure_days),
        )
        fwd_rows.extend(cursor.fetchall())
        fwd_candidate_t0s: set[date] = set(non_pure_days)
        for ch_d in non_pure_days:
            ch_idx = sess_index.get(ch_d)
            if ch_idx is None:
                continue
            for off in range(1, 21):
                if ch_idx - off >= 0:
                    fwd_candidate_t0s.add(official_sessions[ch_idx - off])
        if fwd_candidate_t0s:
            cursor.execute(
                """SELECT DISTINCT f.target_session, f.horizon
                   FROM stock.source_forward_path_facts f
                   WHERE f.target_session = ANY(%s::date[])
                     AND EXISTS (
                         SELECT 1
                         FROM unnest(%s::date[]) AS ch(d)
                         WHERE f.target_session <= ch.d
                           AND ch.d <= f.endpoint_session
                     )""",
                (sorted(fwd_candidate_t0s), non_pure_days),
            )
            fwd_existing_pairs = {
                (row[0], int(row[1]))
                for row in cursor.fetchall()
                if type(row[0]) is date
            }
    all_fwd_pairs = {
        (r[0], int(r[1])) for r in fwd_rows if type(r[0]) is date
    } | fwd_existing_pairs

    sf_affected_triples: set[tuple[date, str, int]] = set()
    if ev_pair_syms:
        cursor.execute(
            """WITH ev_pairs(sym, ev_day) AS (
                   SELECT * FROM unnest(%s::text[], %s::date[])
               )
               SELECT DISTINCT p.target_session, p.board_kind, f.horizon_sessions
               FROM stock.source_sector_pulse_followup_facts f
               JOIN stock.source_sector_cross_period_pulse_facts p
                 ON f.pulse_fact_id = p.id
               JOIN stock.tdx_sector_members m
                 ON m.catalog_id = p.catalog_id
               JOIN ev_pairs ep
                 ON m.source_symbol = ep.sym
               WHERE p.target_session <= ep.ev_day
                 AND ep.ev_day <= f.target_session""",
            (ev_pair_syms, ev_pair_days),
        )
        sf_affected_triples.update(
            (r[0], str(r[1]), int(r[2]))
            for r in cursor.fetchall()
            if type(r[0]) is date
        )
    if not ex_dividend_targeted and non_pure_days:
        if non_pure_syms:
            cursor.execute(
                """SELECT DISTINCT p.target_session, p.board_kind, f.horizon_sessions
                   FROM stock.source_sector_pulse_followup_facts f
                   JOIN stock.source_sector_cross_period_pulse_facts p
                     ON f.pulse_fact_id = p.id
                   WHERE EXISTS (
                       SELECT 1
                       FROM stock.tdx_sector_members m
                       WHERE m.catalog_id = p.catalog_id
                         AND m.source_symbol = ANY(%s::text[])
                   )
                   AND EXISTS (
                       SELECT 1
                       FROM unnest(%s::date[]) AS ch(d)
                       WHERE p.target_session <= ch.d
                         AND ch.d <= f.target_session
                   )""",
                (non_pure_syms, non_pure_days),
            )
        else:
            cursor.execute(
                """SELECT DISTINCT p.target_session, p.board_kind, f.horizon_sessions
                   FROM stock.source_sector_pulse_followup_facts f
                   JOIN stock.source_sector_cross_period_pulse_facts p
                     ON f.pulse_fact_id = p.id
                   WHERE EXISTS (
                       SELECT 1
                       FROM unnest(%s::date[]) AS ch(d)
                       WHERE p.target_session <= ch.d
                         AND ch.d <= f.target_session
                   )""",
                (non_pure_days,),
            )
        sf_affected_triples.update(
            (r[0], str(r[1]), int(r[2]))
            for r in cursor.fetchall()
            if type(r[0]) is date
        )
    return all_fwd_pairs, sf_affected_triples
