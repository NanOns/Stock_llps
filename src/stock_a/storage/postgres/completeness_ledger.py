"""双层数据完整度记录表（Data Completeness Ledger）唯一读写实现。

提供 `stock.source_session_completeness` 与 `stock.module_session_completeness` 的
同事务写入、精准 `(source_symbol, session_date)` 除权脏边标记、同事务失效标 `STALE`
及统一完成谓词读取，严禁在其它模块复制平行读写层。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

from . import source_raw

SOURCE_DOMAINS = frozenset(
    {
        "BAOSTOCK_RAW",
        "BAOSTOCK_QFQ",
        "BAOSTOCK_UNIVERSE",
        "BAOSTOCK_STOCK_BASIC",
        "BAOSTOCK_MARKET_INDICES",
        "TDX_SECTOR_MEMBERS",
    }
)
SOURCE_STATUSES = frozenset({"COMPLETE", "INCOMPLETE", "STALE"})
EXDIV_CHECK_STATUSES = frozenset(
    {"NOT_APPLICABLE", "PENDING", "CLEAN", "REBASE_REQUIRED"}
)
MODULE_STATUSES = frozenset({"COMPLETE", "INCOMPLETE", "NOT_DUE", "STALE"})
DUE_CUTOFF_MODULES = frozenset(
    {
        "FORWARD_PATH",
        "SECTOR_FOLLOWUP",
        "FORMAL_STRUCTURE_EVENTS",
        "FORMAL_BENCHMARK_M5",
        "FORMAL_COHORT",
        "FEP_BASELINE",
    }
)

# 现役全部派生模块及必要子表权威契约（与 storage/postgres/data_jobs._MODULE_PROGRESS_TABLES 对齐）
DERIVED_MODULE_REQUIRED_TABLES: dict[str, tuple[str, ...]] = {
    "COHORT_STATS": ("stock.source_cohort_group_stats",),
    "CORE_PROFILE": ("stock.source_symbol_price_profiles",),
    "CROSS_SECTION": (
        "stock.source_cross_section_day_facts",
        "stock.source_cross_section_endpoints",
    ),
    "D0": (
        "stock.source_d0_launch_day_facts",
        "stock.source_d0_scenario_day_facts",
        "stock.source_pool_seed_day_facts",
        "stock.source_research_enrollments",
    ),
    "D1": (
        "stock.source_d1_material_anchor_day_facts",
        "stock.source_d1_structure_day_facts",
    ),
    "D2_LIFECYCLE": (
        "stock.d0_parent_scenario_detail_facts",
        "stock.d2_episode_day_states",
        "stock.d2_primary_episode_day_facts",
        "stock.stock_near_miss_day_facts",
        "stock.stock_priority_day_facts",
        "stock.stock_radar_day_events",
        "stock.stock_risk_day_facts",
    ),
    "FEP_BASELINE": ("stock.source_fep_baseline_facts",),
    "FOCUS_FORMAL": ("stock.source_d0_formal_admission_day_facts",),
    "FOCUS_RESEARCH_CONTEXT": (
        "stock.source_rule_evaluations",
        "stock.source_t0_early_observation_facts",
    ),
    "FORMAL_BENCHMARK_M5": (
        "stock.formal_forward_benchmark_members",
        "stock.formal_forward_benchmarks",
        "stock.formal_forward_target_outcomes",
        "stock.formal_m5_control_outcomes",
        "stock.formal_m5_matched_controls",
    ),
    "FORMAL_COHORT": (
        "stock.formal_cohort_evaluations",
        "stock.formal_cohort_event_subrows",
        "stock.formal_research_observations",
    ),
    "FORMAL_FOCUS": ("stock.formal_focus_episode_day_facts",),
    "FORMAL_STRUCTURE_EVENTS": ("stock.formal_structure_first_events",),
    "FORWARD_PATH": ("stock.source_forward_path_facts",),
    "LIMIT_UP_LADDER": ("stock.source_limit_up_streak_day_facts",),
    "MARKET_BREADTH": (
        "stock.r03_formal_market_breadth_facts",
        "stock.source_market_breadth_change_days",
        "stock.source_market_breadth_days",
        "stock.source_market_breadth_symbols",
    ),
    "MARKET_INDICES_ENV": (
        "stock.source_market_environment_day_facts",
        "stock.source_market_index_day_facts",
    ),
    "MARKET_PARTICIPATION": (
        "stock.source_market_participation_days",
        "stock.source_market_participation_unknown_reasons",
    ),
    "OBSERVATION_SEGMENTS": ("stock.source_research_observation_segment_days",),
    "PRICE_LIMITS": ("stock.source_price_limit_day_facts",),
    "R03_SECTOR_LOO": ("stock.r03_sector_loo_support_facts",),
    "R03_SECTOR_NATIVE": ("stock.r03_sector_native_day_facts",),
    "R03_SECTOR_OVERLAP": ("stock.r03_sector_overlap_clusters",),
    "R03_SECTOR_ROTATION": ("stock.r03_sector_rotation_board_day_facts",),
    "RPS_PULSE_GROUPS": ("stock.source_rps_pulse_t0_change_facts",),
    "SECTOR_FOLLOWUP": (
        "stock.source_sector_pulse_cohort_group_facts",
        "stock.source_sector_pulse_cohort_reason_facts",
        "stock.source_sector_pulse_followup_facts",
    ),
    "SECTOR_PULSE": ("stock.source_sector_cross_period_pulse_facts",),
    "SECTOR_TRANSITION": ("stock.source_sector_pulse_adjacent_transitions",),
    "SEED": ("stock.source_pool_seed_day_facts",),
}


def begin_module_write_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_sessions: Sequence[date],
    scope_key: str = "DEFAULT",
    reason: str = "WRITER_RECOMPUTE_IN_PROGRESS",
) -> None:
    """在派生模块第一笔影响旧事实的写事务内同步失效原 COMPLETE 状态，防止多事务生产期间读到半成品。"""
    norm_mod = str(module_code).strip().upper()
    norm_scope = str(scope_key or "DEFAULT").strip()
    ordered = sorted({d for d in target_sessions if type(d) is date})
    if not ordered:
        return
    for d in ordered:
        upsert_module_session_completeness_in_cursor(
            cursor,
            module_code=norm_mod,
            target_session=d,
            completeness_status="INCOMPLETE",
            scope_key=norm_scope,
            row_count=0,
            expected_row_count=None,
            due_cutoff_session=None,
            invalidated_reason=reason,
        )


def complete_module_write_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_session: date,
    scope_key: str = "DEFAULT",
    row_count: int = 0,
    expected_row_count: int | None = None,
    completeness_status: str = "COMPLETE",
    verified_tables: Sequence[str] | None = None,
    calendar_revision: str | None = None,
    profile_history_session_count: int | None = None,
    d1_history_session_count: int | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    due_cutoff_session: date | None = None,
    verified_research_cutoff: date | None = None,
    has_due_holes: bool = False,
    invalidated_reason: str | None = None,
) -> str:
    """登记调用方在真实写事务内已经独立核验的模块状态。"""
    norm_mod = str(module_code).strip().upper()
    norm_scope = str(scope_key or "DEFAULT").strip()

    eff_status = str(completeness_status).strip().upper()
    eff_reason = invalidated_reason
    eff_due = due_cutoff_session if norm_mod in DUE_CUTOFF_MODULES else None

    if eff_status == "COMPLETE":
        # 独立预期行数校验（允许合法零结果 expected_row_count == 0 and row_count == 0）
        if (
            eff_status == "COMPLETE"
            and expected_row_count is not None
            and int(row_count) != int(expected_row_count)
        ):
            eff_status = "INCOMPLETE"
            eff_reason = "EXPECTED_ROW_COUNT_MISMATCH"
            eff_due = None
        # 到期水位模块存在任何空洞时严禁推进水位或标 COMPLETE
        if (
            eff_status == "COMPLETE"
            and norm_mod in DUE_CUTOFF_MODULES
            and has_due_holes
        ):
            eff_status = "INCOMPLETE"
            eff_reason = "DUE_WATERMARK_HOLE_DETECTED"
            eff_due = None

    upsert_module_session_completeness_in_cursor(
        cursor,
        module_code=norm_mod,
        target_session=target_session,
        completeness_status=eff_status,
        scope_key=norm_scope,
        row_count=row_count,
        expected_row_count=expected_row_count,
        calendar_revision=calendar_revision,
        profile_history_session_count=profile_history_session_count,
        d1_history_session_count=d1_history_session_count,
        industry_snapshot_id=industry_snapshot_id,
        concept_snapshot_id=concept_snapshot_id,
        due_cutoff_session=eff_due,
        verified_research_cutoff=verified_research_cutoff,
        invalidated_reason=eff_reason,
    )
    return eff_status


def compute_verified_due_cutoff_for_horizons(
    *,
    t0_session: date,
    research_cutoff: date,
    official_sessions: Sequence[date],
    applicable_horizons: Sequence[int],
    completed_horizons: Sequence[int],
) -> tuple[date | None, bool, bool]:
    """按官方交易日历与真实适用期限严格核验到期水位，严禁越过空洞或用 T+3 完成冒充 T+20 闭合。

    返回 (verified_due_cutoff_session, has_due_holes, is_finally_closed)：
    - 若 research_cutoff 之前存在任意已到期但未完成的期限，has_due_holes=True，返回 (None, True, False)；
    - 若全部已到期期限均闭合，以截止日和最大适用端点的较早者为水位；
    - 仅当最大适用期限也已到期且全部闭合时 is_finally_closed=True。
    """
    ordered_cal = sorted({d for d in official_sessions if type(d) is date})
    horizons = sorted({int(h) for h in applicable_horizons if int(h) > 0})
    done_set = {int(h) for h in completed_horizons if int(h) > 0}
    if (
        not horizons
        or t0_session not in ordered_cal
        or research_cutoff not in ordered_cal
        or research_cutoff < t0_session
    ):
        return None, True, False
    t0_idx = ordered_cal.index(t0_session)
    due_horizons: list[int] = []
    for h in horizons:
        end_idx = t0_idx + h
        if end_idx < len(ordered_cal) and ordered_cal[end_idx] <= research_cutoff:
            due_horizons.append(h)
    if not due_horizons:
        # 尚无任何期限到期 -> NOT_DUE（无空洞，未最终闭合）
        return None, False, False
    missing_due = [h for h in due_horizons if h not in done_set]
    if missing_due:
        return None, True, False
    is_finally_closed = max(horizons) in done_set and max(horizons) in due_horizons
    return (
        ordered_cal[t0_idx + max(horizons)] if is_finally_closed else research_cutoff,
        False,
        is_finally_closed,
    )


def upsert_source_session_completeness_in_cursor(
    cursor: Any,
    *,
    source_domain: str,
    session_date: date,
    completeness_status: str,
    expected_entity_count: int | None = None,
    actual_entity_count: int = 0,
    exdiv_check_status: str | None = None,
    exdiv_pending_symbol_count: int = 0,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    industry_completeness_status: str | None = None,
    concept_completeness_status: str | None = None,
    calendar_revision: str | None = None,
    invalidated_reason: str | None = None,
    preserve_clean_exdiv: bool = False,
    scope_capture_id: int | None = None,
    input_through_session: date | None = None,
) -> None:
    """在既有 PG 写事务内 UPSERT 第一层来源域完整度状态。"""
    if source_domain not in SOURCE_DOMAINS:
        raise ValueError(f"非法 source_domain: {source_domain}")
    if completeness_status not in SOURCE_STATUSES:
        raise ValueError(f"非法 completeness_status: {completeness_status}")
    if type(session_date) is not date:
        raise ValueError("session_date 必须为 datetime.date")

    if source_domain == "BAOSTOCK_QFQ":
        eff_exdiv = exdiv_check_status or "PENDING"
        if eff_exdiv == "NOT_APPLICABLE" or eff_exdiv not in EXDIV_CHECK_STATUSES:
            raise ValueError(f"BAOSTOCK_QFQ 非法 exdiv_check_status: {eff_exdiv}")
        eff_exdiv_cnt = max(0, int(exdiv_pending_symbol_count or 0))
    else:
        eff_exdiv = "NOT_APPLICABLE"
        eff_exdiv_cnt = 0

    if source_domain != "TDX_SECTOR_MEMBERS":
        ind_sid = None
        con_sid = None
        ind_st = None
        con_st = None
    else:
        ind_sid = (
            int(industry_snapshot_id) if industry_snapshot_id is not None else None
        )
        con_sid = int(concept_snapshot_id) if concept_snapshot_id is not None else None
        ind_st = industry_completeness_status
        con_st = concept_completeness_status

    eff_reason = None if completeness_status == "COMPLETE" else invalidated_reason

    exdiv_update_sql = (
        """exdiv_check_status = CASE
               WHEN stock.source_session_completeness.exdiv_check_status = 'CLEAN'
                AND EXCLUDED.exdiv_check_status = 'PENDING'
               THEN 'CLEAN'
               ELSE EXCLUDED.exdiv_check_status
           END"""
        if preserve_clean_exdiv and source_domain == "BAOSTOCK_QFQ"
        else "exdiv_check_status = EXCLUDED.exdiv_check_status"
    )

    cursor.execute(
        f"""INSERT INTO stock.source_session_completeness (
                source_domain,
                session_date,
                completeness_status,
                expected_entity_count,
                actual_entity_count,
                exdiv_check_status,
                exdiv_pending_symbol_count,
                industry_snapshot_id,
                concept_snapshot_id,
                industry_completeness_status,
                concept_completeness_status,
                scope_capture_id,
                input_through_session,
                calendar_revision,
                invalidated_reason,
                last_verified_at,
                updated_at
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                clock_timestamp(), clock_timestamp()
            )
            ON CONFLICT (source_domain, session_date) DO UPDATE SET
                completeness_status = EXCLUDED.completeness_status,
                expected_entity_count = EXCLUDED.expected_entity_count,
                actual_entity_count = EXCLUDED.actual_entity_count,
                {exdiv_update_sql},
                exdiv_pending_symbol_count = EXCLUDED.exdiv_pending_symbol_count,
                industry_snapshot_id = EXCLUDED.industry_snapshot_id,
                concept_snapshot_id = EXCLUDED.concept_snapshot_id,
                industry_completeness_status = EXCLUDED.industry_completeness_status,
                concept_completeness_status = EXCLUDED.concept_completeness_status,
                scope_capture_id = EXCLUDED.scope_capture_id,
                input_through_session = EXCLUDED.input_through_session,
                calendar_revision = COALESCE(
                    EXCLUDED.calendar_revision,
                    stock.source_session_completeness.calendar_revision
                ),
                invalidated_reason = EXCLUDED.invalidated_reason,
                last_verified_at = CASE
                    WHEN EXCLUDED.completeness_status = 'COMPLETE'
                    THEN clock_timestamp()
                    ELSE stock.source_session_completeness.last_verified_at
                END,
                updated_at = clock_timestamp()""",
        (
            source_domain,
            session_date,
            completeness_status,
            (int(expected_entity_count) if expected_entity_count is not None else None),
            max(0, int(actual_entity_count or 0)),
            eff_exdiv,
            eff_exdiv_cnt,
            ind_sid,
            con_sid,
            ind_st,
            con_st,
            scope_capture_id,
            input_through_session,
            calendar_revision,
            eff_reason,
        ),
    )


def mark_qfq_exdiv_dirty_edges_in_cursor(
    cursor: Any,
    *,
    dirty_symbol_dates: Sequence[tuple[str, date]],
    reason: str = "QFQ_EDGE_CHANGED",
) -> tuple[date, ...]:
    """根据精确 `(source_symbol, session_date)` 变更边同事务标记受影响日 `exdiv_check_status='PENDING'`。

    闭合跨多日停牌反例：对每个改变除权比较依据的 `(symbol, d)`，同时标记：
    1. `d` 本日（若为合格有效 Bar 或处于当前批次变动边）；
    2. 该股在 `d` 之后的紧邻下一个合格有效交易 Bar 所在日期（利用索引 `ORDER BY session_date ASC LIMIT 1`）。
    """
    normalized: list[tuple[str, date]] = sorted(
        {
            (str(sym).strip().upper(), d)
            for sym, d in dirty_symbol_dates
            if sym and type(d) is date
        }
    )
    if not normalized:
        return ()

    syms = [pair[0] for pair in normalized]
    dates = [pair[1] for pair in normalized]

    # 1. 标记：
    #    (a) 本日确实为合格有效交易 Bar 的日期；
    #    (b) 原本已在 BAOSTOCK_QFQ 台账登记的本日（覆盖合法删除/停复牌/质量退化导致本日不再合格的场景）；
    #    (c) 所有受影响 (sym, d) 之后的紧邻下一个合格有效交易 Bar 所在日期（跨多日停牌自动穿透）。
    cursor.execute(
        """
        WITH dirty_edges(source_symbol, session_date) AS (
            SELECT * FROM unnest(%s::text[], %s::date[])
        ),
        present_self AS (
            SELECT DISTINCT d.session_date
            FROM dirty_edges e
            JOIN stock.source_raw_daily d
              ON d.source_symbol = e.source_symbol
             AND d.session_date = e.session_date
            WHERE d.bar_status = 'TARGET_PRESENT'
              AND d.qfq_bar_status = 'TARGET_PRESENT'
              AND d.raw_close_quality = 'OBSERVED'
              AND d.qfq_close_quality = 'OBSERVED'
              AND d.raw_close > 0
              AND d.qfq_close > 0
              AND (d.qfq_tradestatus_value IS NULL OR d.qfq_tradestatus_value::text <> '0')
        ),
        existing_ledger_self AS (
            SELECT DISTINCT s.session_date
            FROM dirty_edges e
            JOIN stock.source_session_completeness s
              ON s.source_domain = 'BAOSTOCK_QFQ'
             AND s.session_date = e.session_date
        ),
        next_valid AS (
            SELECT DISTINCT nxt.session_date
            FROM dirty_edges e
            CROSS JOIN LATERAL (
                SELECT d.session_date
                FROM stock.source_raw_daily d
                WHERE d.source_symbol = e.source_symbol
                  AND d.session_date > e.session_date
                  AND d.bar_status = 'TARGET_PRESENT'
                  AND d.qfq_bar_status = 'TARGET_PRESENT'
                  AND d.raw_close_quality = 'OBSERVED'
                  AND d.qfq_close_quality = 'OBSERVED'
                  AND d.raw_close > 0
                  AND d.qfq_close > 0
                  AND (d.qfq_tradestatus_value IS NULL OR d.qfq_tradestatus_value::text <> '0')
                ORDER BY d.session_date ASC
                LIMIT 1
            ) nxt
        )
        SELECT session_date FROM present_self
        UNION SELECT session_date FROM dirty_edges
        UNION
        SELECT session_date FROM existing_ledger_self
        UNION
        SELECT session_date FROM next_valid
        ORDER BY session_date
        """,
        (syms, dates),
    )
    affected_dates = tuple(row[0] for row in cursor.fetchall() if type(row[0]) is date)
    if not affected_dates:
        return ()

    cursor.execute(
        """INSERT INTO stock.source_session_completeness (
               source_domain,
               session_date,
               completeness_status,
               actual_entity_count,
               exdiv_check_status,
               exdiv_pending_symbol_count,
               invalidated_reason,
               last_verified_at,
               updated_at
           )
           SELECT 'BAOSTOCK_QFQ',
                  d,
                  'INCOMPLETE',
                  0,
                  'PENDING',
                  0,
                  %s,
                  clock_timestamp(),
                  clock_timestamp()
           FROM unnest(%s::date[]) AS d
           ON CONFLICT (source_domain, session_date) DO UPDATE SET
               exdiv_check_status = 'PENDING',
               exdiv_pending_symbol_count = 0,
               updated_at = clock_timestamp()""",
        (reason, list(affected_dates)),
    )
    return affected_dates


def update_qfq_exdiv_check_status_in_cursor(
    cursor: Any,
    *,
    session_dates: Sequence[date],
    exdiv_check_status: str,
    exdiv_pending_symbol_count_by_session: Mapping[date, int] | None = None,
) -> None:
    """更新 BAOSTOCK_QFQ 日级除权检测状态（仅当日全股检测闭合后才可置 CLEAN）。"""
    if exdiv_check_status not in {"PENDING", "CLEAN", "REBASE_REQUIRED"}:
        raise ValueError(f"非法 BAOSTOCK_QFQ exdiv_check_status: {exdiv_check_status}")
    ordered = sorted({d for d in session_dates if type(d) is date})
    if not ordered:
        return
    cnt_map = exdiv_pending_symbol_count_by_session or {}
    counts = [
        0 if exdiv_check_status == "CLEAN" else max(0, int(cnt_map.get(d, 0) or 0))
        for d in ordered
    ]
    cursor.execute(
        """UPDATE stock.source_session_completeness AS s
           SET exdiv_check_status = %s,
               exdiv_pending_symbol_count = v.cnt,
               updated_at = clock_timestamp()
           FROM unnest(%s::date[], %s::integer[]) AS v(session_date, cnt)
           WHERE s.source_domain = 'BAOSTOCK_QFQ'
             AND s.session_date = v.session_date""",
        (exdiv_check_status, ordered, counts),
    )


def read_source_session_completeness_in_cursor(
    cursor: Any,
    *,
    source_domain: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
) -> dict[date, dict[str, Any]]:
    """在既有事务内读取指定第一层来源域的完成状态记录。"""
    if source_domain not in SOURCE_DOMAINS:
        raise ValueError(f"非法 source_domain: {source_domain}")
    conds = ["source_domain = %s"]
    params: list[Any] = [source_domain]
    if sessions is not None:
        ordered = sorted({d for d in sessions if type(d) is date})
        if not ordered:
            return {}
        conds.append("session_date = ANY(%s::date[])")
        params.append(ordered)
    if cutoff is not None:
        conds.append("session_date <= %s")
        params.append(cutoff)
    cursor.execute(
        f"""SELECT session_date,
                   completeness_status,
                   expected_entity_count,
                   actual_entity_count,
                   exdiv_check_status,
                   exdiv_pending_symbol_count,
                   industry_snapshot_id,
                   concept_snapshot_id,
                   industry_completeness_status,
                   concept_completeness_status,
                   calendar_revision,
                   invalidated_reason,
                   last_verified_at,
                   updated_at,
                   scope_capture_id,
                   input_through_session
            FROM stock.source_session_completeness
            WHERE {" AND ".join(conds)}
            ORDER BY session_date""",
        tuple(params),
    )
    out: dict[date, dict[str, Any]] = {}
    for row in cursor.fetchall():
        out[row[0]] = {
            "session_date": row[0],
            "completeness_status": str(row[1]),
            "expected_entity_count": row[2],
            "actual_entity_count": int(row[3] or 0),
            "exdiv_check_status": str(row[4]),
            "exdiv_pending_symbol_count": int(row[5] or 0),
            "industry_snapshot_id": row[6],
            "concept_snapshot_id": row[7],
            "industry_completeness_status": row[8],
            "concept_completeness_status": row[9],
            "calendar_revision": row[10],
            "invalidated_reason": row[11],
            "last_verified_at": row[12],
            "updated_at": row[13],
            "scope_capture_id": row[14],
            "input_through_session": row[15],
        }
    return out


def read_source_session_completeness(
    config: Mapping[str, Any],
    *,
    source_domain: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
) -> dict[date, dict[str, Any]]:
    """只读事务读取指定第一层来源域完成状态记录。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        return read_source_session_completeness_in_cursor(
            cursor,
            source_domain=source_domain,
            sessions=sessions,
            cutoff=cutoff,
        )


def upsert_module_session_completeness_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_session: date,
    completeness_status: str,
    scope_key: str = "DEFAULT",
    row_count: int = 0,
    expected_row_count: int | None = None,
    calendar_revision: str | None = None,
    profile_history_session_count: int | None = None,
    d1_history_session_count: int | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    due_cutoff_session: date | None = None,
    verified_research_cutoff: date | None = None,
    invalidated_reason: str | None = None,
) -> None:
    """在既有 PG 写事务内 UPSERT 第二/三层派生模块完整度状态。"""
    if completeness_status not in MODULE_STATUSES:
        raise ValueError(f"非法 completeness_status: {completeness_status}")
    if type(target_session) is not date:
        raise ValueError("target_session 必须为 datetime.date")
    norm_mod = str(module_code).strip().upper()
    norm_scope = str(scope_key or "DEFAULT").strip()
    if norm_mod in {"FORMAL_COHORT", "FEP_BASELINE"} and (
        not norm_scope or norm_scope == "DEFAULT"
    ):
        raise ValueError(f"{norm_mod} 严禁使用空或 DEFAULT scope_key")
    eff_due = due_cutoff_session if norm_mod in DUE_CUTOFF_MODULES else None
    if completeness_status in {"STALE", "INCOMPLETE"}:
        eff_due = None
    eff_reason = None if completeness_status == "COMPLETE" else invalidated_reason
    cursor.execute(
        """INSERT INTO stock.module_session_completeness (
               module_code,
               scope_key,
               target_session,
               completeness_status,
               row_count,
               expected_row_count,
               calendar_revision,
               profile_history_session_count,
               d1_history_session_count,
               industry_snapshot_id,
               concept_snapshot_id,
               due_cutoff_session,
               verified_research_cutoff,
               invalidated_reason,
               last_verified_at,
               updated_at
           )
           VALUES (
               %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
               clock_timestamp(), clock_timestamp()
           )
           ON CONFLICT (module_code, scope_key, target_session) DO UPDATE SET
               completeness_status = EXCLUDED.completeness_status,
               row_count = EXCLUDED.row_count,
               expected_row_count = EXCLUDED.expected_row_count,
               calendar_revision = COALESCE(
                   EXCLUDED.calendar_revision,
                   stock.module_session_completeness.calendar_revision
               ),
               profile_history_session_count = COALESCE(
                   EXCLUDED.profile_history_session_count,
                   stock.module_session_completeness.profile_history_session_count
               ),
               d1_history_session_count = COALESCE(
                   EXCLUDED.d1_history_session_count,
                   stock.module_session_completeness.d1_history_session_count
               ),
               industry_snapshot_id = COALESCE(
                   EXCLUDED.industry_snapshot_id,
                   stock.module_session_completeness.industry_snapshot_id
               ),
               concept_snapshot_id = COALESCE(
                   EXCLUDED.concept_snapshot_id,
                   stock.module_session_completeness.concept_snapshot_id
               ),
               due_cutoff_session = EXCLUDED.due_cutoff_session,
               verified_research_cutoff = EXCLUDED.verified_research_cutoff,
               invalidated_reason = EXCLUDED.invalidated_reason,
               last_verified_at = CASE
                   WHEN EXCLUDED.completeness_status = 'COMPLETE'
                   THEN clock_timestamp()
                   ELSE stock.module_session_completeness.last_verified_at
               END,
               updated_at = clock_timestamp()""",
        (
            norm_mod,
            norm_scope,
            target_session,
            completeness_status,
            max(0, int(row_count or 0)),
            int(expected_row_count) if expected_row_count is not None else None,
            calendar_revision,
            profile_history_session_count,
            d1_history_session_count,
            industry_snapshot_id,
            concept_snapshot_id,
            eff_due,
            verified_research_cutoff if eff_due is not None else None,
            eff_reason,
        ),
    )


def invalidate_module_session_completeness_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_sessions: Sequence[date],
    status: str = "STALE",
    scope_key: str | None = None,
    invalidated_reason: str = "UPSTREAM_SOURCE_CHANGED",
) -> list[date]:
    """同事务将指定模块及目标日的状态标为 STALE/INCOMPLETE，并清空旧到期水位。"""
    if status not in {"STALE", "INCOMPLETE"}:
        raise ValueError(f"失效状态仅允许 STALE 或 INCOMPLETE，实际: {status}")
    ordered = sorted({d for d in target_sessions if type(d) is date})
    if not ordered:
        return []
    norm_mod = str(module_code).strip().upper()
    if scope_key is not None:
        cursor.execute(
            """UPDATE stock.module_session_completeness
               SET completeness_status = %s,
                   due_cutoff_session = NULL,
                   verified_research_cutoff = NULL,
                   invalidated_reason = %s,
                   updated_at = clock_timestamp()
               WHERE module_code = %s
                 AND scope_key = %s
                 AND target_session = ANY(%s::date[])
               RETURNING target_session""",
            (status, invalidated_reason, norm_mod, str(scope_key).strip(), ordered),
        )
    else:
        cursor.execute(
            """UPDATE stock.module_session_completeness
               SET completeness_status = %s,
                   due_cutoff_session = NULL,
                   verified_research_cutoff = NULL,
                   invalidated_reason = %s,
                   updated_at = clock_timestamp()
               WHERE module_code = %s
                 AND target_session = ANY(%s::date[])
               RETURNING target_session""",
            (status, invalidated_reason, norm_mod, ordered),
        )
    return sorted({r[0] for r in cursor.fetchall() if type(r[0]) is date})


def read_module_session_completeness_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
    scope_key: str | None = None,
) -> dict[tuple[str, date], dict[str, Any]]:
    """在既有事务内读取指定派生模块的完成状态记录，键为 (scope_key, target_session)。"""
    norm_mod = str(module_code).strip().upper()
    conds = ["module_code = %s"]
    params: list[Any] = [norm_mod]
    if scope_key is not None:
        conds.append("scope_key = %s")
        params.append(str(scope_key).strip())
    if sessions is not None:
        ordered = sorted({d for d in sessions if type(d) is date})
        if not ordered:
            return {}
        conds.append("target_session = ANY(%s::date[])")
        params.append(ordered)
    if cutoff is not None:
        conds.append("target_session <= %s")
        params.append(cutoff)
    cursor.execute(
        f"""SELECT scope_key,
                   target_session,
                   completeness_status,
                   row_count,
                   expected_row_count,
                   calendar_revision,
                   profile_history_session_count,
                   d1_history_session_count,
                   industry_snapshot_id,
                   concept_snapshot_id,
                   due_cutoff_session,
                   invalidated_reason,
                   last_verified_at,
                   updated_at, verified_research_cutoff
            FROM stock.module_session_completeness
            WHERE {" AND ".join(conds)}
            ORDER BY target_session, scope_key""",
        tuple(params),
    )
    out: dict[tuple[str, date], dict[str, Any]] = {}
    for row in cursor.fetchall():
        out[(str(row[0]), row[1])] = {
            "scope_key": str(row[0]),
            "target_session": row[1],
            "completeness_status": str(row[2]),
            "row_count": int(row[3] or 0),
            "expected_row_count": row[4],
            "calendar_revision": row[5],
            "profile_history_session_count": row[6],
            "d1_history_session_count": row[7],
            "industry_snapshot_id": row[8],
            "concept_snapshot_id": row[9],
            "due_cutoff_session": row[10],
            "invalidated_reason": row[11],
            "last_verified_at": row[12],
            "updated_at": row[13],
            "verified_research_cutoff": row[14],
        }
    return out


def read_module_session_completeness(
    config: Mapping[str, Any],
    *,
    module_code: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
    scope_key: str | None = None,
) -> dict[tuple[str, date], dict[str, Any]]:
    """只读事务读取指定派生模块完成状态记录。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        return read_module_session_completeness_in_cursor(
            cursor,
            module_code=module_code,
            sessions=sessions,
            cutoff=cutoff,
            scope_key=scope_key,
        )


def read_due_completion_batch(
    config: Mapping[str, Any],
    *,
    module_code: str,
    endpoints: Mapping[date, Sequence[date]],
    research_cutoff: date,
    calendar_revision: str,
) -> dict[date, bool]:
    records = read_module_session_completeness(
        config, module_code=module_code, sessions=tuple(endpoints), scope_key="DEFAULT"
    )
    result = {}
    for day, required in endpoints.items():
        if not required:
            result[day] = True
            continue
        row = records.get(("DEFAULT", day), {})
        verified = row.get("due_cutoff_session")
        input_cutoff = row.get("verified_research_cutoff")
        result[day] = bool(
            row.get("completeness_status") == "COMPLETE"
            and row.get("calendar_revision") == calendar_revision
            and type(verified) is date
            and type(input_cutoff) is date
            and max(required) <= verified <= input_cutoff <= research_cutoff
        )
    return result


def is_module_session_complete_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_session: date,
    scope_key: str = "DEFAULT",
) -> bool:
    """单一权威完成谓词：仅当台账明确记录 COMPLETE 时返回 True。"""
    rows = read_module_session_completeness_in_cursor(
        cursor,
        module_code=module_code,
        sessions=(target_session,),
        scope_key=scope_key,
    )
    rec = rows.get((str(scope_key or "DEFAULT").strip(), target_session))
    return rec is not None and rec["completeness_status"] == "COMPLETE"


def get_module_session_read_state_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_session: date,
    scope_key: str = "DEFAULT",
    legacy_readback: bool = False,
) -> dict[str, Any]:
    """同快照核验业务切片，只有现役独立读回可以接手续核未校准历史。"""
    records = read_module_session_completeness_in_cursor(
        cursor,
        module_code=module_code,
        sessions=(target_session,),
        scope_key=scope_key,
    )
    rec = records.get((scope_key, target_session))
    status = rec["completeness_status"] if rec is not None else "NOT_COMPUTED"
    return {
        "recorded": rec is not None,
        "status": status,
        "record": rec,
        "blocked": status != "COMPLETE" and not (rec is None and legacy_readback),
    }


def blocked_module_sessions_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    sessions: Sequence[date],
    scope_key: str = "DEFAULT",
    legacy_readback: bool = False,
) -> dict[date, str]:
    records = read_module_session_completeness_in_cursor(
        cursor,
        module_code=module_code,
        sessions=sessions,
        scope_key=scope_key,
    )
    blocked = {}
    for day in sessions:
        record = records.get((scope_key, day))
        if record is None:
            if not legacy_readback:
                blocked[day] = "NOT_COMPUTED"
        elif record["completeness_status"] != "COMPLETE":
            blocked[day] = record["completeness_status"]
    return blocked


def read_all_module_completeness_by_cutoff_in_cursor(
    cursor: Any, *, cutoff: date
) -> dict[str, dict[tuple[str, date], dict[str, Any]]]:
    """保留每条实际规则/期间/日期键及其完成状态。"""
    cursor.execute(
        """SELECT module_code,scope_key,target_session,completeness_status,
                  row_count,expected_row_count,due_cutoff_session,invalidated_reason,
                  calendar_revision,profile_history_session_count,d1_history_session_count,
                  industry_snapshot_id,concept_snapshot_id,verified_research_cutoff
           FROM stock.module_session_completeness WHERE target_session<=%s""",
        (cutoff,),
    )
    grouped: dict[str, dict[tuple[str, date], dict[str, Any]]] = {}
    for module, scope, day, *record in cursor.fetchall():
        grouped.setdefault(module, {})[(scope, day)] = dict(
            zip(
                (
                    "completeness_status",
                    "row_count",
                    "expected_row_count",
                    "due_cutoff_session",
                    "invalidated_reason",
                    "calendar_revision",
                    "profile_history_session_count",
                    "d1_history_session_count",
                    "industry_snapshot_id",
                    "concept_snapshot_id",
                    "verified_research_cutoff",
                ),
                record,
                strict=True,
            )
        )
    return grouped


_LEDGER_CALIBRATION_LOCK_KEY = "STOCK_A_COMPLETENESS_LEDGER_WRITER"


def acquire_ledger_writer_lock_in_cursor(
    cursor: Any,
    *,
    allow_within_running_job_id: Any | None = None,
    check_active_data_job: bool = False,
) -> None:
    """获取完整度台账唯一写者事务级锁，沿既有 data_jobs 唯一写者入口协调离线校准与任务内复核。"""
    if check_active_data_job:
        cursor.execute("LOCK TABLE stock.data_jobs IN SHARE ROW EXCLUSIVE MODE")
        owner = (
            str(allow_within_running_job_id)
            if allow_within_running_job_id is not None
            else None
        )
        cursor.execute(
            """SELECT job_id FROM stock.data_jobs
               WHERE status='RUNNING' AND job_id IS DISTINCT FROM %s::uuid LIMIT 1""",
            (owner,),
        )
        if cursor.fetchone() is not None:
            raise RuntimeError(
                "ACTIVE_DATA_JOB_RUNNING：存在其他活跃数据任务，完整度核验未执行。"
            )
    cursor.execute(
        "SELECT pg_advisory_xact_lock(hashtext(%s))",
        (_LEDGER_CALIBRATION_LOCK_KEY,),
    )


def refresh_price_domain_completeness_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
    domains: Sequence[str] = ("BAOSTOCK_RAW", "BAOSTOCK_QFQ"),
    dirty_qfq_sessions: Sequence[date] = (),
    scope_capture_id: int | None = None,
) -> dict[str, dict[date, str]]:
    """按正常全范围捕获的独立请求名册核对当前实际坐标与请求键。"""
    days = sorted(set(sessions))
    result: dict[str, dict[date, str]] = {}
    if not days:
        return {domain: {} for domain in domains}
    from stock_a.storage.postgres.baostock_price_facts import (
        paired_baostock_capture_uuid,
    )

    for domain in domains:
        raw = domain == "BAOSTOCK_RAW"
        if not raw and domain != "BAOSTOCK_QFQ":
            raise ValueError("非法价格来源域")
        cap = "raw_source_capture_id" if raw else "qfq_source_capture_id"
        bar = "bar_status" if raw else "qfq_bar_status"
        quality = "price_quality" if raw else "qfq_price_quality"
        prefix = "raw" if raw else "qfq"
        coord, flag = ("RAW_UNADJUSTED", "3") if raw else ("FORWARD_ADJUSTED", "2")
        cursor.execute(
            """SELECT c.capture_id,c.capture_uuid,c.range_start_session,c.range_end_session,
                      array_agg(upper(r.source_code) ORDER BY upper(r.source_code) COLLATE "C")
               FROM stock.source_captures c JOIN stock.source_capture_requests r ON r.capture_id=c.capture_id
               WHERE c.capture_id IN (
                   SELECT %s::bigint UNION
                   SELECT scope_capture_id FROM stock.source_session_completeness
                   WHERE %s::bigint IS NULL AND source_domain=%s AND session_date=ANY(%s::date[])
               ) AND r.adjustment_flag=%s
               GROUP BY c.capture_id
               HAVING count(*)=c.requested_symbol_count""",
            (scope_capture_id, scope_capture_id, domain, days, flag),
        )
        trusted = [
            capture
            for capture, identity, start, end, symbols in cursor.fetchall()
            if identity is not None
            and start is not None
            and end is not None
            and identity == paired_baostock_capture_uuid(start, end, symbols)
        ]
        cursor.execute(
            f"""WITH scope AS (
                   SELECT d.day, COALESCE(%s::bigint, l.scope_capture_id) AS capture_id
                   FROM unnest(%s::date[]) d(day)
                   LEFT JOIN stock.source_session_completeness l
                     ON l.source_domain=%s AND l.session_date=d.day
               ), roster AS (
                   SELECT s.day,c.capture_id,c.range_end_session,
                          count(r.source_code) FILTER (
                              WHERE s.day BETWEEN r.eligible_start_session AND r.eligible_end_session
                          ) AS expected
                   FROM scope s
                   JOIN stock.source_captures c ON c.capture_id=s.capture_id
                     AND c.capture_id=ANY(%s::bigint[])
                     AND c.provider='BAOSTOCK'
                     AND c.parser_contract='STOCK_A_BAOSTOCK_DUAL_COORDINATE_DAILY_R2'
                     AND c.price_coordinates @> ARRAY['RAW_UNADJUSTED','FORWARD_ADJUSTED']::text[]
                     AND c.capture_uuid IS NOT NULL AND c.validated_at IS NOT NULL
                     AND c.source_time_quality='NON_PIT_OBSERVED'
                     AND c.source_clock_role='BAOSTOCK_QUERY_CAPTURED_NON_PIT'
                     AND c.source_available_at IS NULL AND c.unit_contract_version IS NOT NULL
                     AND s.day BETWEEN c.range_start_session AND c.range_end_session
                   JOIN stock.source_capture_requests r
                     ON r.capture_id=c.capture_id AND r.adjustment_flag=%s
                   GROUP BY s.day,c.capture_id,c.range_end_session,c.requested_symbol_count
                   HAVING count(*)=c.requested_symbol_count AND bool_and(
                       (r.range_start_session=c.range_start_session
                        AND r.range_end_session=c.range_end_session
                        AND r.eligible_start_session BETWEEN c.range_start_session AND c.range_end_session
                        AND r.eligible_end_session BETWEEN r.eligible_start_session AND c.range_end_session) IS TRUE
                   )
               ), eligible AS (
                   SELECT s.day,r.source_code
                   FROM roster s
                   JOIN stock.source_capture_requests r ON r.capture_id=s.capture_id
                     AND r.adjustment_flag=%s
                     AND s.day BETWEEN r.eligible_start_session AND r.eligible_end_session
               ), verified AS (
                   SELECT e.day,count(*) AS actual,max(c.range_end_session) AS input_through
                   FROM eligible e
                   JOIN stock.source_raw_daily p
                     ON p.session_date=e.day AND p.source_symbol=upper(e.source_code)
                    AND lower(p.source_code)=lower(e.source_code)
                   JOIN stock.source_captures c ON c.capture_id=p.{cap}
                     AND c.provider='BAOSTOCK' AND c.capture_uuid IS NOT NULL
                     AND c.source_time_quality='NON_PIT_OBSERVED'
                     AND c.source_clock_role='BAOSTOCK_QUERY_CAPTURED_NON_PIT'
                     AND c.source_available_at IS NULL AND c.unit_contract_version IS NOT NULL
                     AND c.validated_at IS NOT NULL AND c.price_coordinates @> ARRAY[%s]::text[]
                     AND e.day BETWEEN c.range_start_session AND c.range_end_session
                   JOIN stock.source_capture_requests r
                     ON r.capture_id=c.capture_id AND r.source_code=p.source_code
                    AND r.adjustment_flag=%s AND r.attempt_count>0
                    AND r.last_attempt_started_at IS NOT NULL
                    AND r.last_attempt_completed_at>=r.last_attempt_started_at
                    AND r.range_start_session=c.range_start_session
                    AND r.range_end_session=c.range_end_session
                    AND e.day BETWEEN r.eligible_start_session AND r.eligible_end_session
                   LEFT JOIN stock.source_baostock_session_directory d
                     ON d.session_date=e.day AND d.source_symbol=p.source_symbol
                   LEFT JOIN stock.source_session_completeness u
                     ON u.source_domain='BAOSTOCK_UNIVERSE' AND u.session_date=e.day
                    AND u.completeness_status='COMPLETE' AND u.scope_capture_id=d.source_capture_id
                   WHERE (
                       r.request_status='COMPLETED' AND r.response_row_count>0
                       AND r.completed_through_session>=r.eligible_end_session
                       AND p.{bar}='TARGET_PRESENT'
                       AND (p.{quality}='OBSERVED'
                            OR (p.{prefix}_tradestatus_quality='OBSERVED' AND p.{prefix}_tradestatus_value::text='0'))
                   ) OR (
                       p.{bar}='TARGET_MISSING' AND p.{quality}='UNKNOWN'
                       AND u.id IS NOT NULL AND d.trade_status='SUSPENDED'
                       AND ((r.request_status='NO_DATA' AND r.response_row_count=0)
                            OR (r.request_status='COMPLETED' AND r.response_row_count>0
                                AND r.completed_through_session>=r.eligible_end_session))
                   )
                   GROUP BY e.day
               )
               SELECT s.day,s.capture_id,r.expected,coalesce(v.actual,0),
                      greatest(r.range_end_session,v.input_through),
                      EXISTS (
                          SELECT 1 FROM stock.source_raw_daily extra
                          WHERE extra.session_date=s.day AND extra.{cap} IS NOT NULL
                            AND NOT EXISTS (SELECT 1 FROM eligible e
                                            WHERE e.day=s.day AND upper(e.source_code)=extra.source_symbol)
                      ) AS extra
               FROM scope s LEFT JOIN roster r ON r.day=s.day LEFT JOIN verified v ON v.day=s.day""",
            (scope_capture_id, days, domain, trusted, flag, flag, coord, flag),
        )
        records = cursor.fetchall()
        result[domain] = {}
        for day, capture_id, expected, actual, through, extra in records:
            complete = expected is not None and expected == actual and not extra
            reason = (
                None
                if complete
                else "PRICE_SCOPE_UNCALIBRATED"
                if expected is None
                else "PRICE_REQUEST_OR_KEY_INCOMPLETE"
            )
            state = "COMPLETE" if complete else "INCOMPLETE"
            upsert_source_session_completeness_in_cursor(
                cursor,
                source_domain=domain,
                session_date=day,
                completeness_status=state,
                expected_entity_count=expected,
                actual_entity_count=actual,
                preserve_clean_exdiv=complete and day not in dirty_qfq_sessions,
                invalidated_reason=reason,
                scope_capture_id=capture_id,
                input_through_session=through if complete else None,
            )
            result[domain][day] = state
    return result


def calibrate_source_session_completeness(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    sessions: Sequence[date] | None = None,
    domains: Sequence[str] | None = None,
    allow_within_running_job_id: Any | None = None,
    derived_modules: Sequence[str] | None = None,
) -> dict[str, Any]:
    """在唯一写者协调保护下按真实独立业务键校准第一层 6 个来源域的完整度台账。

    严格遵守 TASK-03 要求：
    - 全部读取与认证均在取得有效唯一写者锁之后、同一写事务内完成（严禁锁外读旧快照）；
    - BAOSTOCK_RAW / BAOSTOCK_QFQ：复用独立逐日名录与闭合请求核验（绝不以部分分批冒充完整）；
    - BAOSTOCK_UNIVERSE：核验独立预期证据（data_job_progress 已核验 expected_rows + 已验证 capture + 无越界行情股），
      严禁以 count > 0 作为完整证明或将实际行数直接当预期行数；
    - BAOSTOCK_STOCK_BASIC：仅按真实最新刷新业务日核对 basic 与 display_names 覆盖，绝不逐日复制；
    - BAOSTOCK_MARKET_INDICES：核对官方启用指数全齐；
    - TDX_SECTOR_MEMBERS：复用现役来源枚举、分号质量解析与同观察时点配对。
    """
    from pathlib import Path
    from stock_a.contracts.loader import load_market_reference_indices_contract

    target_domains = (
        frozenset(domains) & SOURCE_DOMAINS if domains is not None else SOURCE_DOMAINS
    )
    session_filter = (
        sorted({d for d in sessions if type(d) is date and d <= cutoff})
        if sessions is not None
        else None
    )
    session_filter_set = set(session_filter) if session_filter is not None else None
    unknown_modules = set(derived_modules or ()) - DERIVED_MODULE_REQUIRED_TABLES.keys()
    if unknown_modules:
        raise ValueError("存在未登记的派生能力")

    idx_contract = load_market_reference_indices_contract(
        Path(config["paths"]["configuration_root"])
    )
    official_index_codes = sorted(
        str(item["source_symbol"]).strip().upper()
        for item in idx_contract.get("indices", ())
        if item.get("enabled") and item.get("source_symbol")
    )

    calibrated_counts: dict[str, int] = {d: 0 for d in sorted(target_domains)}

    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _conn,
        cursor,
        _scope,
    ):
        acquire_ledger_writer_lock_in_cursor(
            cursor,
            allow_within_running_job_id=allow_within_running_job_id,
            check_active_data_job=True,
        )

        # 1. BAOSTOCK_RAW / BAOSTOCK_QFQ（在持锁写事务内直接核验，严禁锁外读取旧快照）
        price_domains = [
            d for d in ("BAOSTOCK_RAW", "BAOSTOCK_QFQ") if d in target_domains
        ]
        if price_domains:
            if session_filter is not None:
                price_sessions = list(session_filter)
            else:
                cursor.execute(
                    """SELECT DISTINCT session_date
                       FROM stock.source_raw_daily
                       WHERE session_date <= %s
                       ORDER BY session_date""",
                    (cutoff,),
                )
                price_sessions = [r[0] for r in cursor.fetchall() if type(r[0]) is date]
            for domain in price_domains:
                cap = (
                    "raw_source_capture_id"
                    if domain == "BAOSTOCK_RAW"
                    else "qfq_source_capture_id"
                )
                cursor.execute(
                    f"""SELECT p.session_date,min(c.capture_id)
                        FROM stock.source_raw_daily p JOIN stock.source_captures c ON c.capture_id=p.{cap}
                        WHERE p.session_date=ANY(%s::date[]) AND c.range_end_session<=%s
                          AND c.parser_contract='STOCK_A_BAOSTOCK_DUAL_COORDINATE_DAILY_R2'
                        GROUP BY p.session_date HAVING count(DISTINCT c.capture_id)=1""",
                    (price_sessions, cutoff),
                )
                candidates = dict(cursor.fetchall())
                by_capture: dict[int | None, list[date]] = {}
                for day in price_sessions:
                    by_capture.setdefault(candidates.get(day), []).append(day)
                for capture, days in by_capture.items():
                    refresh_price_domain_completeness_in_cursor(
                        cursor,
                        sessions=days,
                        domains=(domain,),
                        scope_capture_id=capture,
                    )
                    calibrated_counts[domain] += len(days)

        # 数量或刷新时间无法替代已验证的原始名录/主资料响应。
        # Writer 已绑定捕获的状态直接保留，旧行缺独立响应时留待核验。
        for domain, table, day_column in (
            ("BAOSTOCK_UNIVERSE", "source_baostock_session_directory", "session_date"),
            (
                "BAOSTOCK_STOCK_BASIC",
                "source_baostock_stock_basic",
                "(captured_at AT TIME ZONE 'Asia/Shanghai')::date",
            ),
        ):
            if domain not in target_domains:
                continue
            cursor.execute(
                f"""SELECT {day_column} AS day,count(*)
                    FROM stock.{table}
                    WHERE {day_column}<=%s
                      AND (%s::date[] IS NULL OR {day_column}=ANY(%s::date[]))
                    GROUP BY 1""",
                (cutoff, session_filter, session_filter),
            )
            observed = cursor.fetchall()
            known = read_source_session_completeness_in_cursor(
                cursor,
                source_domain=domain,
                cutoff=cutoff,
                sessions=session_filter,
            )
            for day, actual in observed:
                if known.get(day, {}).get("scope_capture_id") is None:
                    upsert_source_session_completeness_in_cursor(
                        cursor,
                        source_domain=domain,
                        session_date=day,
                        completeness_status="INCOMPLETE",
                        actual_entity_count=actual,
                        invalidated_reason="SOURCE_RESPONSE_EVIDENCE_MISSING",
                    )
                calibrated_counts[domain] += 1

        if "BAOSTOCK_MARKET_INDICES" in target_domains and official_index_codes:
            from stock_a.storage.postgres.market_indices import (
                verify_market_index_source_in_cursor,
            )

            cursor.execute(
                """SELECT DISTINCT session_date FROM stock.source_market_index_daily
                   WHERE session_date<=%s AND (%s::date[] IS NULL OR session_date=ANY(%s::date[]))""",
                (cutoff, session_filter, session_filter),
            )
            index_sessions = tuple(row[0] for row in cursor.fetchall())
            for day, proof in verify_market_index_source_in_cursor(
                cursor,
                sessions=index_sessions,
                enabled_symbols=official_index_codes,
                cutoff=cutoff,
            ).items():
                complete = proof["complete"]
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain="BAOSTOCK_MARKET_INDICES",
                    session_date=day,
                    completeness_status="COMPLETE" if complete else "INCOMPLETE",
                    expected_entity_count=proof["expected"],
                    actual_entity_count=proof["actual"],
                    invalidated_reason=None
                    if complete
                    else "MARKET_INDICES_INCOMPLETE",
                    scope_capture_id=proof["scope_capture_id"],
                    input_through_session=proof["input_through_session"]
                    if complete
                    else None,
                )
                calibrated_counts["BAOSTOCK_MARKET_INDICES"] += 1

        # 5. TDX_SECTOR_MEMBERS（复用现役真实来源枚举、分号质量解析、source_valid_on/observed_at 时钟与同次观察配对）
        if "TDX_SECTOR_MEMBERS" in target_domains:
            from stock_a.storage.postgres.tdx_sector_members import (
                TDX_CONCEPT_SOURCE_KIND,
                TDX_INDUSTRY_SOURCE_KIND,
                is_tdx_snapshot_side_complete,
                resolve_tdx_snapshot_session_date,
            )

            cursor.execute(
                """SELECT s.snapshot_id,
                          s.source_kind,
                          s.source_valid_on,
                          s.source_available_at,
                          s.clock_quality,
                          s.observed_at,
                          s.source_quality,
                          COALESCE(c.catalog_rows, 0)::bigint AS catalog_rows,
                          COALESCE(m.member_rows, 0)::bigint AS member_rows,
                          COALESCE(m.invalid_membership_quality_rows, 0)::bigint AS invalid_rows
                   FROM stock.tdx_sector_source_snapshots s
                   LEFT JOIN LATERAL (
                       SELECT count(*)::bigint AS catalog_rows
                       FROM stock.tdx_sector_catalog c
                       WHERE c.snapshot_id = s.snapshot_id
                   ) c ON TRUE
                   LEFT JOIN LATERAL (
                       SELECT count(*)::bigint AS member_rows,
                              count(*) FILTER (
                                  WHERE mem.membership_quality IS DISTINCT FROM 'OBSERVED_SOURCE_RELATION'
                                     OR mem.board_kind IS DISTINCT FROM cat.board_kind
                              )::bigint AS invalid_membership_quality_rows
                       FROM stock.tdx_sector_members mem
                       JOIN stock.tdx_sector_catalog cat ON cat.id = mem.catalog_id
                       WHERE cat.snapshot_id = s.snapshot_id
                   ) m ON TRUE
                   WHERE s.source_kind IN (%s, %s)
                     AND (
                         (s.source_valid_on IS NOT NULL AND s.source_valid_on <= %s)
                         OR (
                             s.observed_at IS NOT NULL
                             AND (s.observed_at AT TIME ZONE 'Asia/Shanghai')::date <= %s
                         )
                     )
                   ORDER BY s.observed_at DESC, s.snapshot_id DESC""",
                (TDX_INDUSTRY_SOURCE_KIND, TDX_CONCEPT_SOURCE_KIND, cutoff, cutoff),
            )
            tdx_candidates_by_day: dict[date, list[dict[str, Any]]] = {}
            for (
                sid,
                s_kind,
                valid_on,
                avail_at,
                clk_q,
                obs_at,
                s_qual,
                cat_cnt,
                mem_cnt,
                inv_cnt,
            ) in cursor.fetchall():
                s_day = resolve_tdx_snapshot_session_date(
                    source_valid_on=valid_on,
                    observed_at=obs_at,
                    clock_quality=clk_q,
                    source_available_at=avail_at,
                )
                if type(s_day) is not date or s_day > cutoff:
                    continue
                if session_filter_set is not None and s_day not in session_filter_set:
                    continue
                side_ok = is_tdx_snapshot_side_complete(
                    s_qual,
                    clock_quality=clk_q,
                    catalog_rows=int(cat_cnt or 0),
                    member_rows=int(mem_cnt or 0),
                    invalid_membership_quality_rows=int(inv_cnt or 0),
                )
                tdx_candidates_by_day.setdefault(s_day, []).append(
                    {
                        "snapshot_id": int(sid),
                        "source_kind": str(s_kind),
                        "observed_at": obs_at,
                        "side_status": "COMPLETE" if side_ok else "INCOMPLETE",
                        "member_rows": int(mem_cnt or 0),
                    }
                )

            for s_day, rows_day in sorted(tdx_candidates_by_day.items()):
                # 严禁将不同观察时点的快照拼装成合法配对：先按 observed_at 分组寻找最新同观察时点双侧配对
                by_obs: dict[Any, dict[str, dict[str, Any]]] = {}
                obs_order: list[Any] = []
                for rec in rows_day:
                    obs_key = rec["observed_at"]
                    if obs_key not in by_obs:
                        by_obs[obs_key] = {}
                        obs_order.append(obs_key)
                    sk = rec["source_kind"]
                    if sk not in by_obs[obs_key]:
                        by_obs[obs_key][sk] = rec

                chosen_ind: dict[str, Any] | None = None
                chosen_con: dict[str, Any] | None = None
                pair_obs_matched = False
                for obs_key in obs_order:
                    grp = by_obs[obs_key]
                    if (
                        obs_key is not None
                        and TDX_INDUSTRY_SOURCE_KIND in grp
                        and TDX_CONCEPT_SOURCE_KIND in grp
                        and all(
                            rec["side_status"] == "COMPLETE" for rec in grp.values()
                        )
                    ):
                        chosen_ind = grp[TDX_INDUSTRY_SOURCE_KIND]
                        chosen_con = grp[TDX_CONCEPT_SOURCE_KIND]
                        pair_obs_matched = True
                        break
                if not pair_obs_matched:
                    # 当日无同观察时点双侧配对：仅记录最新单侧，绝不跨时点拼装为 COMPLETE
                    for rec in rows_day:
                        if (
                            rec["source_kind"] == TDX_INDUSTRY_SOURCE_KIND
                            and chosen_ind is None
                        ):
                            chosen_ind = rec
                        elif (
                            rec["source_kind"] == TDX_CONCEPT_SOURCE_KIND
                            and chosen_con is None
                        ):
                            chosen_con = rec

                ind_id = chosen_ind["snapshot_id"] if chosen_ind else None
                con_id = chosen_con["snapshot_id"] if chosen_con else None
                ind_st = chosen_ind["side_status"] if chosen_ind else None
                con_st = chosen_con["side_status"] if chosen_con else None
                both_sides_ok = (
                    ind_id is not None
                    and con_id is not None
                    and ind_st == "COMPLETE"
                    and con_st == "COMPLETE"
                )
                both_ok = both_sides_ok and pair_obs_matched
                inv_reason = None
                if not both_ok:
                    inv_reason = (
                        "TDX_PAIR_OBSERVED_AT_MISMATCH"
                        if (both_sides_ok and not pair_obs_matched)
                        else "TDX_PAIR_SIDE_INCOMPLETE"
                    )
                total_members = (chosen_ind["member_rows"] if chosen_ind else 0) + (
                    chosen_con["member_rows"] if chosen_con else 0
                )
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain="TDX_SECTOR_MEMBERS",
                    session_date=s_day,
                    completeness_status="COMPLETE" if both_ok else "INCOMPLETE",
                    expected_entity_count=None,
                    actual_entity_count=int(total_members),
                    industry_snapshot_id=ind_id,
                    concept_snapshot_id=con_id,
                    industry_completeness_status=ind_st,
                    concept_completeness_status=con_st,
                    invalidated_reason=inv_reason,
                )
                calibrated_counts["TDX_SECTOR_MEMBERS"] = (
                    calibrated_counts.get("TDX_SECTOR_MEMBERS", 0) + 1
                )

        derived = read_all_module_completeness_by_cutoff_in_cursor(
            cursor, cutoff=cutoff
        )
        derived_status = {}
        # 当前算法与输入证据必须来自实际Writer。旧任务数量凭据只用于定位待校准日。
        for module in derived_modules or ():
            cursor.execute(
                """SELECT DISTINCT target_session FROM stock.data_job_progress
                   WHERE target_session<=%s AND business_table=ANY(%s::text[])
                     AND (%s::date[] IS NULL OR target_session=ANY(%s::date[]))""",
                (
                    cutoff,
                    list(DERIVED_MODULE_REQUIRED_TABLES[module]),
                    session_filter,
                    session_filter,
                ),
            )
            known_days = {
                day
                for scope, day in derived.get(module, {})
                if session_filter_set is None or day in session_filter_set
            }
            existing_days = {row[0] for row in cursor.fetchall()}
            derived_status[module] = {
                "verified_scopes": sum(
                    row["completeness_status"] == "COMPLETE"
                    for (_, day), row in derived.get(module, {}).items()
                    if day in known_days
                ),
                "uncalibrated_sessions": sorted(
                    day.isoformat() for day in existing_days - known_days
                ),
            }

    return {
        "status": "CALIBRATION_EVIDENCE_RECORDED",
        "cutoff": cutoff.isoformat(),
        "calibrated_counts": calibrated_counts,
        "derived_status": derived_status,
    }


def verify_and_mark_qfq_exdiv_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
    job_id: Any | None = None,
) -> dict[str, Any]:
    """基于已证的双坐标预期范围与紧邻有效交易Bar核验除权边。"""
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_events_in_cursor,
    )

    ordered = sorted({d for d in target_sessions if type(d) is date})
    if not ordered:
        return {
            "clean_sessions": [],
            "rebase_required_sessions": [],
            "pending_sessions": [],
            "missing_preclose_sessions": [],
            "missing_prev_sessions": [],
            "unknown_ipo_sessions": [],
            "incomplete_coverage_sessions": [],
            "events_by_symbol": {},
        }

    clean_days: list[date] = []
    rebase_days: list[date] = []
    pending_days: list[date] = []
    missing_preclose_days: set[date] = set()
    missing_prev_days: set[date] = set()
    unknown_ipo_days: set[date] = set()
    incomplete_coverage_days: set[date] = set()
    events_by_sym: dict[str, tuple[date, ...]] = {}

    with source_raw._transaction(config, write=True, statement_timeout_ms=60000) as (
        _conn,
        cursor,
        _scope,
    ):
        acquire_ledger_writer_lock_in_cursor(cursor, allow_within_running_job_id=job_id)

        # 在同一持锁事务内执行有界 LATERAL 除权检测（保留原 0.0001 阈值）
        events_by_sym = detect_ex_dividend_events_in_cursor(
            cursor, target_sessions=ordered
        )
        rebase_syms_by_day: dict[date, set[str]] = {}
        for sym, ev_days in events_by_sym.items():
            for d in ev_days:
                rebase_syms_by_day.setdefault(d, set()).add(sym)

        existing_map = read_source_session_completeness_in_cursor(
            cursor, source_domain="BAOSTOCK_QFQ", sessions=ordered
        )
        # 查全库最早存储有效交易日作为初始化窗口左边界：左边界仅豁免窗口外前序Bar缺失，绝不豁免缺前收或未知IPO。
        cursor.execute(
            """SELECT min(session_date)
               FROM stock.source_raw_daily
               WHERE bar_status = 'TARGET_PRESENT'
                 AND qfq_bar_status = 'TARGET_PRESENT'
                 AND raw_close_quality = 'OBSERVED'
                 AND qfq_close_quality = 'OBSERVED'
                 AND raw_close > 0
                 AND qfq_close > 0
                 AND (qfq_tradestatus_value IS NULL OR qfq_tradestatus_value::text <> '0')"""
        )
        min_stored_day = cursor.fetchone()[0]
        cursor.execute(
            """WITH expected AS (
                   SELECT q.session_date, upper(r.source_code) AS source_symbol
                   FROM stock.source_session_completeness q
                   JOIN stock.source_session_completeness raw
                     ON raw.source_domain='BAOSTOCK_RAW'
                    AND raw.session_date=q.session_date
                    AND raw.completeness_status='COMPLETE'
                    AND raw.input_through_session IS NOT NULL
                    AND raw.scope_capture_id=q.scope_capture_id
                   JOIN stock.source_capture_requests r ON r.capture_id=q.scope_capture_id
                     AND r.adjustment_flag='2'
                     AND q.session_date BETWEEN r.eligible_start_session AND r.eligible_end_session
                   WHERE q.source_domain='BAOSTOCK_QFQ'
                     AND q.completeness_status='COMPLETE'
                     AND q.input_through_session IS NOT NULL
                     AND q.session_date=ANY(%s::date[])
               ), checks AS (
                   SELECT e.session_date,
                       (b.ipo_date=e.session_date AND prev.session_date IS NULL) IS TRUE AS first_bar,
                       (%s::date IS NOT NULL AND e.session_date = %s::date) IS TRUE AS init_left_boundary,
                       b.ipo_date IS NULL OR b.ipo_date > e.session_date AS unknown_ipo,
                       prev.session_date IS NULL AS missing_prev,
                       (p.bar_status='TARGET_PRESENT' AND p.qfq_bar_status='TARGET_PRESENT'
                        AND p.raw_close_quality='OBSERVED' AND p.qfq_close_quality='OBSERVED'
                        AND p.raw_close>0 AND p.qfq_close>0
                        AND p.raw_preclose_quality='OBSERVED' AND p.qfq_preclose_quality='OBSERVED'
                        AND p.raw_preclose>0 AND p.qfq_preclose>0) IS NOT TRUE AS missing_values,
                       ((p.raw_tradestatus_quality='OBSERVED' AND p.raw_tradestatus_value::text='0'
                         AND p.qfq_tradestatus_quality='OBSERVED' AND p.qfq_tradestatus_value::text='0')
                        OR (u.id IS NOT NULL AND d.trade_status='SUSPENDED'
                            AND p.raw_tradestatus_value::text IS DISTINCT FROM '1'
                            AND p.qfq_tradestatus_value::text IS DISTINCT FROM '1')) IS TRUE AS suspended
                   FROM expected e
                   LEFT JOIN stock.source_raw_daily p
                     ON p.session_date=e.session_date AND p.source_symbol=e.source_symbol
                   LEFT JOIN stock.source_baostock_stock_basic b
                     ON b.source_symbol=e.source_symbol AND b.field_quality<>'CONFLICT_QUARANTINED'
                   LEFT JOIN stock.source_baostock_session_directory d
                     ON d.session_date=e.session_date AND d.source_symbol=e.source_symbol
                   LEFT JOIN stock.source_session_completeness u
                     ON u.source_domain='BAOSTOCK_UNIVERSE' AND u.session_date=e.session_date
                    AND u.scope_capture_id=d.source_capture_id AND u.completeness_status='COMPLETE'
                   LEFT JOIN LATERAL (
                       SELECT v.session_date
                       FROM stock.source_raw_daily v
                       WHERE v.source_symbol=e.source_symbol AND v.session_date<e.session_date
                         AND v.bar_status='TARGET_PRESENT' AND v.qfq_bar_status='TARGET_PRESENT'
                         AND v.raw_close_quality='OBSERVED' AND v.qfq_close_quality='OBSERVED'
                         AND v.raw_close>0 AND v.qfq_close>0
                         AND v.qfq_tradestatus_value::text IS DISTINCT FROM '0'
                       ORDER BY v.session_date DESC LIMIT 1
                   ) prev ON TRUE
               )
               SELECT session_date,count(*),
                      bool_or(NOT suspended AND missing_values AND NOT first_bar),
                      bool_or(NOT suspended AND missing_prev AND NOT first_bar AND NOT init_left_boundary),
                      bool_or(NOT suspended AND unknown_ipo),
                      count(*) FILTER (
                          WHERE NOT suspended AND (
                              unknown_ipo
                              OR (missing_values AND NOT first_bar)
                              OR (missing_prev AND NOT first_bar AND NOT init_left_boundary)
                          )
                      )
               FROM checks GROUP BY session_date""",
            (ordered, min_stored_day, min_stored_day),
        )
        counts_by_day = {}
        unverified_cnt_by_day = {}
        for (
            day,
            expected,
            missing_values,
            missing_prev,
            unknown_ipo,
            unverified,
        ) in cursor.fetchall():
            counts_by_day[day] = expected
            unverified_cnt_by_day[day] = unverified
            if missing_values:
                missing_preclose_days.add(day)
            if missing_prev:
                missing_prev_days.add(day)
            if unknown_ipo:
                unknown_ipo_days.add(day)

        raw_map = read_source_session_completeness_in_cursor(
            cursor, source_domain="BAOSTOCK_RAW", sessions=ordered
        )
        for d in ordered:
            rec = existing_map.get(d)
            raw = raw_map.get(d, {})
            if (
                rec is None
                or rec["completeness_status"] != "COMPLETE"
                or raw.get("completeness_status") != "COMPLETE"
                or rec["input_through_session"] is None
                or raw.get("input_through_session") is None
                or rec["scope_capture_id"] != raw.get("scope_capture_id")
                or rec["expected_entity_count"] != counts_by_day.get(d, 0)
                or rec["expected_entity_count"] != raw.get("expected_entity_count")
            ):
                incomplete_coverage_days.add(d)
                pending_days.append(d)
            elif d in rebase_syms_by_day:
                rebase_days.append(d)
            elif (
                d in missing_preclose_days
                or d in missing_prev_days
                or d in unknown_ipo_days
            ):
                pending_days.append(d)
            else:
                clean_days.append(d)

        if clean_days:
            update_qfq_exdiv_check_status_in_cursor(
                cursor,
                session_dates=clean_days,
                exdiv_check_status="CLEAN",
            )
        if rebase_days:
            existing_rebase = [d for d in rebase_days if d in existing_map]
            if existing_rebase:
                update_qfq_exdiv_check_status_in_cursor(
                    cursor,
                    session_dates=existing_rebase,
                    exdiv_check_status="REBASE_REQUIRED",
                    exdiv_pending_symbol_count_by_session={
                        d: len(rebase_syms_by_day[d]) for d in existing_rebase
                    },
                )
        if pending_days:
            existing_pending = [d for d in pending_days if d in existing_map]
            if existing_pending:
                update_qfq_exdiv_check_status_in_cursor(
                    cursor,
                    session_dates=existing_pending,
                    exdiv_check_status="PENDING",
                    exdiv_pending_symbol_count_by_session={
                        d: unverified_cnt_by_day.get(d, 0) for d in existing_pending
                    },
                )

    return {
        "clean_sessions": [d.isoformat() for d in clean_days],
        "rebase_required_sessions": [d.isoformat() for d in rebase_days],
        "pending_sessions": [d.isoformat() for d in pending_days],
        "missing_preclose_sessions": [
            d.isoformat() for d in sorted(missing_preclose_days)
        ],
        "missing_prev_sessions": [d.isoformat() for d in sorted(missing_prev_days)],
        "unknown_ipo_sessions": [d.isoformat() for d in sorted(unknown_ipo_days)],
        "incomplete_coverage_sessions": [
            d.isoformat() for d in sorted(incomplete_coverage_days)
        ],
        "events_by_symbol": {
            sym: [d.isoformat() for d in days]
            for sym, days in sorted(events_by_sym.items())
        },
    }
