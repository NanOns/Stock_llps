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
# 各到期水位模块唯一权威适用期限（允许 NOT_DUE 台账态的模块；FORMAL_COHORT 无 NOT_DUE 台账态）
DUE_CUTOFF_APPLICABLE_HORIZONS: dict[str, tuple[int, ...]] = {
    "FORWARD_PATH": (1, 3, 5, 10, 20),
    "SECTOR_FOLLOWUP": (1, 3, 5, 10, 20),
    "FORMAL_STRUCTURE_EVENTS": (1, 3, 5, 10, 20),
    "FORMAL_BENCHMARK_M5": (1, 3, 5, 10, 20),
    "FEP_BASELINE": (1, 3, 5),
}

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


def _build_verified_price_join_and_where_sql(
    *,
    raw: bool,
    day_expr: str,
) -> tuple[str, str]:
    """S07/F05：构造逐键覆盖 Reader 与聚合台账共用的核心合法价格覆盖 JOIN/WHERE 谓词。

    保证两处共享同一套：
    1. p.source_code 与 p.source_symbol 规范化一致（lower(p.source_code)=lower(p.source_symbol)）；
    2. source_captures 捕获质量/时钟/坐标/日期范围约束；
    3. source_capture_requests 请求代码/坐标/尝试时钟/range与eligible有效窗自洽约束；
    4. 三条合法覆盖分支（正常 PRESENT+质量/停牌、确证停牌 TARGET_MISSING、IPO 首日合法 QFQ 缺失）。
    调用方须按顺序提供两个占位参数：(coord, flag)。
    """
    cap = "raw_source_capture_id" if raw else "qfq_source_capture_id"
    bar = "bar_status" if raw else "qfq_bar_status"
    quality = "price_quality" if raw else "qfq_price_quality"
    prefix = "raw" if raw else "qfq"
    join_sql = f"""
                JOIN stock.source_captures c ON c.capture_id = p.{cap}
                  AND c.provider = 'BAOSTOCK' AND c.capture_uuid IS NOT NULL
                  AND c.source_time_quality = 'NON_PIT_OBSERVED'
                  AND c.source_clock_role = 'BAOSTOCK_QUERY_CAPTURED_NON_PIT'
                  AND c.source_available_at IS NULL AND c.unit_contract_version IS NOT NULL
                  AND c.validated_at IS NOT NULL AND c.price_coordinates @> ARRAY[%s]::text[]
                  AND {day_expr} BETWEEN c.range_start_session AND c.range_end_session
                JOIN stock.source_capture_requests r
                  ON r.capture_id = c.capture_id AND r.source_code = p.source_code
                 AND lower(p.source_code) = lower(p.source_symbol)
                 AND r.adjustment_flag = %s AND r.attempt_count > 0
                 AND r.last_attempt_started_at IS NOT NULL
                 AND r.last_attempt_completed_at >= r.last_attempt_started_at
                 AND r.range_start_session = c.range_start_session
                 AND r.range_end_session = c.range_end_session
                 AND r.eligible_start_session BETWEEN c.range_start_session AND c.range_end_session
                 AND r.eligible_end_session BETWEEN r.eligible_start_session AND c.range_end_session
                 AND {day_expr} BETWEEN r.eligible_start_session AND r.eligible_end_session
                LEFT JOIN stock.source_baostock_session_directory d
                  ON d.session_date = {day_expr} AND d.source_symbol = p.source_symbol
                LEFT JOIN stock.source_session_completeness u
                  ON u.source_domain = 'BAOSTOCK_UNIVERSE' AND u.session_date = {day_expr}
                 AND u.completeness_status = 'COMPLETE' AND u.scope_capture_id = d.source_capture_id
                LEFT JOIN stock.source_baostock_stock_basic ipo_b
                  ON ipo_b.source_symbol = p.source_symbol
                 AND ipo_b.ipo_date = {day_expr}"""
    where_sql = f"""(
                      (
                          r.request_status = 'COMPLETED' AND r.response_row_count > 0
                          AND r.completed_through_session >= r.eligible_end_session
                          AND p.{bar} = 'TARGET_PRESENT'
                          AND (p.{quality} = 'OBSERVED'
                               OR (p.{prefix}_tradestatus_quality = 'OBSERVED'
                                   AND p.{prefix}_tradestatus_value::text = '0'))
                      ) OR (
                          p.{bar} = 'TARGET_MISSING' AND p.{quality} = 'UNKNOWN'
                          AND u.id IS NOT NULL AND d.trade_status = 'SUSPENDED'
                          AND ((r.request_status = 'NO_DATA' AND r.response_row_count = 0)
                               OR (r.request_status = 'COMPLETED' AND r.response_row_count > 0
                                   AND r.completed_through_session >= r.eligible_end_session))
                      ) OR (
                          {"TRUE" if not raw else "FALSE"}
                          AND ipo_b.source_symbol IS NOT NULL
                          AND p.bar_status = 'TARGET_PRESENT'
                          AND p.qfq_bar_status = 'TARGET_MISSING'
                          AND p.qfq_bar_reason = 'QFQ_BAR_NOT_RETURNED'
                          AND p.qfq_price_quality = 'UNKNOWN'
                          AND r.request_status = 'COMPLETED' AND r.response_row_count > 0
                          AND r.completed_through_session >= r.eligible_end_session
                      )
                  )"""
    return join_sql, where_sql


def read_verified_price_symbol_days_in_cursor(
    cursor: Any,
    *,
    coordinate: str,
    sessions: Sequence[date],
    symbols: Sequence[str],
) -> dict[str, set[date]]:
    """S07/F05：按与 completeness_ledger 聚合台账共用同一核心谓词的合法性判据，批量读取各证券已核验合法覆盖的交易日集合。

    严格核验：
    1. stock.source_captures（provider/capture_uuid/source_time_quality/source_clock_role/
       source_available_at/unit_contract_version/validated_at/price_coordinates/日期范围）；
    2. stock.source_capture_requests（capture_id/source_code/lower(source_code)=lower(source_symbol)/
       adjustment_flag/attempt_count/时钟顺序/range与eligible有效窗自洽）；
    3. 三条合法覆盖分支之一：
       (a) COMPLETED + response_row_count>0 + completed_through>=eligible_end + TARGET_PRESENT + (OBSERVED 或确认停牌 tradestatus=0)；
       (b) TARGET_MISSING + UNKNOWN + 完整 BAOSTOCK_UNIVERSE 确证停牌（SUSPENDED）+ 合法 NO_DATA/COMPLETED 请求；
       (c) 仅 FORWARD_ADJUSTED：已证 IPO 当日 RAW TARGET_PRESENT 且 QFQ TARGET_MISSING(QFQ_BAR_NOT_RETURNED) 合法例外。
    无证缺 Bar、坏质量、错源代码/错坐标、失败/过期请求占位均不计入合法覆盖。
    """
    ordered_days = sorted({d for d in sessions if type(d) is date})
    ordered_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    if not ordered_days or not ordered_syms:
        return {}
    coord_u = str(coordinate or "").strip().upper()
    if coord_u not in {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}:
        raise ValueError(f"非法价格坐标: {coordinate}")
    raw = coord_u == "RAW_UNADJUSTED"
    flag = "3" if raw else "2"
    verified_join_sql, verified_where_sql = _build_verified_price_join_and_where_sql(
        raw=raw, day_expr="p.session_date"
    )
    narrow_cols = (
        "source_symbol, source_code, session_date, "
        "raw_source_capture_id, qfq_source_capture_id, "
        "bar_status, bar_reason, qfq_bar_status, qfq_bar_reason, "
        "price_quality, qfq_price_quality, "
        "raw_tradestatus_quality, raw_tradestatus_value, "
        "qfq_tradestatus_quality, qfq_tradestatus_value"
    )
    sym_set = set(ordered_syms)
    filter_sym_in_sql = len(ordered_syms) <= 500
    is_real_pg = getattr(cursor, "connection", None) is not None
    prev_nestloop: str | None = None
    if is_real_pg:
        cursor.execute("SHOW enable_nestloop")
        nl_row = cursor.fetchone()
        prev_nestloop = (
            str(nl_row[0]).lower() if nl_row and nl_row[0] is not None else "on"
        )
        cursor.execute("SET LOCAL enable_nestloop = off")
        cursor.execute("SET LOCAL work_mem = '64MB'")

    verified_by_symbol: dict[str, set[date]] = {}
    try:
        for start in range(0, len(ordered_days), 60):
            day_chunk = ordered_days[start : start + 60]
            if filter_sym_in_sql:
                cursor.execute(
                    f"""WITH p AS MATERIALIZED (
                            SELECT {narrow_cols}
                            FROM stock.source_raw_daily
                            WHERE session_date = ANY(%s::date[])
                              AND source_symbol = ANY(%s::text[])
                        )
                        SELECT p.source_symbol, p.session_date
                        FROM p
                        {verified_join_sql}
                        WHERE {verified_where_sql}""",
                    (day_chunk, ordered_syms, coord_u, flag),
                )
            else:
                cursor.execute(
                    f"""WITH p AS MATERIALIZED (
                            SELECT {narrow_cols}
                            FROM stock.source_raw_daily
                            WHERE session_date = ANY(%s::date[])
                        )
                        SELECT p.source_symbol, p.session_date
                        FROM p
                        {verified_join_sql}
                        WHERE {verified_where_sql}""",
                    (day_chunk, coord_u, flag),
                )
            for sym_v, day_v in cursor.fetchall():
                if sym_v and type(day_v) is date:
                    sym_u = str(sym_v).upper()
                    if filter_sym_in_sql or sym_u in sym_set:
                        verified_by_symbol.setdefault(sym_u, set()).add(day_v)
    finally:
        if prev_nestloop is not None:
            cursor.execute(
                "SET LOCAL enable_nestloop = on"
                if prev_nestloop == "on"
                else "SET LOCAL enable_nestloop = off"
            )
    return verified_by_symbol


def read_verified_suspended_nobar_pairs_in_cursor(
    cursor: Any,
    *,
    coordinate: str,
    sessions: Sequence[date],
    symbols: Sequence[str],
) -> set[tuple[str, date]]:
    """S19：严格复用 _build_verified_price_join_and_where_sql，返回经完整 BAOSTOCK_UNIVERSE 目录确证停牌的合法 NoBar 键集合。

    仅返回同时满足：
    1) source_captures / source_capture_requests 全部合法覆盖约束；
    2) 完整 BAOSTOCK_UNIVERSE 会话目录确证 d.trade_status = 'SUSPENDED'；
    3) 对应坐标 bar_status = 'TARGET_MISSING'、price_quality = 'UNKNOWN' 且无活跃 tradestatus='1' 冲突。
    未知缺 Bar、READ_FAILED、缺目录或非 COMPLETE 目录均绝不返回。
    """
    ordered_days = sorted({d for d in sessions if type(d) is date})
    ordered_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    if not ordered_days or not ordered_syms:
        return set()
    coord_u = str(coordinate or "").strip().upper()
    if coord_u not in {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}:
        raise ValueError(f"非法价格坐标: {coordinate}")
    raw = coord_u == "RAW_UNADJUSTED"
    flag = "3" if raw else "2"
    bar_col = "bar_status" if raw else "qfq_bar_status"
    qual_col = "price_quality" if raw else "qfq_price_quality"
    ts_col = "raw_tradestatus_value" if raw else "qfq_tradestatus_value"
    verified_join_sql, verified_where_sql = _build_verified_price_join_and_where_sql(
        raw=raw, day_expr="p.session_date"
    )
    narrow_cols = (
        "source_symbol, source_code, session_date, "
        "raw_source_capture_id, qfq_source_capture_id, "
        "bar_status, bar_reason, qfq_bar_status, qfq_bar_reason, "
        "price_quality, qfq_price_quality, "
        "raw_tradestatus_quality, raw_tradestatus_value, "
        "qfq_tradestatus_quality, qfq_tradestatus_value"
    )
    verified_pairs: set[tuple[str, date]] = set()
    for start in range(0, len(ordered_days), 60):
        day_chunk = ordered_days[start : start + 60]
        cursor.execute(
            f"""WITH p AS MATERIALIZED (
                    SELECT {narrow_cols}
                    FROM stock.source_raw_daily
                    WHERE source_symbol = ANY(%s::text[])
                      AND session_date = ANY(%s::date[])
                      AND {bar_col} = 'TARGET_MISSING'
                      AND {qual_col} = 'UNKNOWN'
                      AND {ts_col}::text IS DISTINCT FROM '1'
                )
                SELECT p.source_symbol, p.session_date
                FROM p
                {verified_join_sql}
                WHERE u.id IS NOT NULL
                  AND d.trade_status = 'SUSPENDED'
                  AND {verified_where_sql}""",
            (ordered_syms, day_chunk, coord_u, flag),
        )
        for row in cursor.fetchall():
            if row[0] and type(row[1]) is date:
                verified_pairs.add((str(row[0]).upper(), row[1]))
    return verified_pairs


def annotate_confirmed_suspended_nobar_rows_in_cursor(
    cursor: Any,
    rows: Sequence[dict[str, Any]],
) -> None:
    """S19：对包含 TARGET_MISSING 的价格行批量标注经权威目录与合法覆盖核验的停牌 NoBar 证据。

    无 TARGET_MISSING 行时零 SQL 开销直接返回；绝不修改原始价格、状态、质量或捕获字段。
    """
    raw_missing_syms: set[str] = set()
    raw_missing_days: set[date] = set()
    qfq_missing_syms: set[str] = set()
    qfq_missing_days: set[date] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        sym_v = row.get("source_symbol")
        sdate_v = row.get("session_date")
        if not sym_v or type(sdate_v) is not date:
            continue
        sym_u = str(sym_v).strip().upper()
        if row.get("bar_status") == "TARGET_MISSING":
            raw_missing_syms.add(sym_u)
            raw_missing_days.add(sdate_v)
        if row.get("qfq_bar_status") == "TARGET_MISSING":
            qfq_missing_syms.add(sym_u)
            qfq_missing_days.add(sdate_v)
    if not raw_missing_syms and not qfq_missing_syms:
        return
    raw_pairs = (
        read_verified_suspended_nobar_pairs_in_cursor(
            cursor,
            coordinate="RAW_UNADJUSTED",
            sessions=sorted(raw_missing_days),
            symbols=sorted(raw_missing_syms),
        )
        if raw_missing_syms
        else set()
    )
    qfq_pairs = (
        read_verified_suspended_nobar_pairs_in_cursor(
            cursor,
            coordinate="FORWARD_ADJUSTED",
            sessions=sorted(qfq_missing_days),
            symbols=sorted(qfq_missing_syms),
        )
        if qfq_missing_syms
        else set()
    )
    for row in rows:
        if not isinstance(row, dict):
            continue
        sym_v = row.get("source_symbol")
        sdate_v = row.get("session_date")
        if not sym_v or type(sdate_v) is not date:
            continue
        pair = (str(sym_v).strip().upper(), sdate_v)
        if pair in raw_pairs:
            row["raw_confirmed_suspended_nobar"] = True
        if pair in qfq_pairs:
            row["qfq_confirmed_suspended_nobar"] = True


def read_verified_suspended_and_ipo_days_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
    symbols: Sequence[str],
) -> tuple[dict[str, set[date]], dict[str, set[date]]]:
    """S17：复用与 _build_verified_price_join_and_where_sql 完全一致的目录停牌与 IPO 证据谓词，
    在当前事务内批量查询确证停牌日与已证 IPO 首日集合，供显式 RECOMPUTE/局部刷新防降质核验。
    """
    ordered_days = sorted({d for d in sessions if type(d) is date})
    ordered_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    if not ordered_days or not ordered_syms:
        return {}, {}
    suspended_by_sym: dict[str, set[date]] = {}
    for start in range(0, len(ordered_days), 60):
        day_chunk = ordered_days[start : start + 60]
        cursor.execute(
            """SELECT d.source_symbol, d.session_date
               FROM stock.source_baostock_session_directory d
               JOIN stock.source_session_completeness u
                 ON u.source_domain = 'BAOSTOCK_UNIVERSE'
                AND u.session_date = d.session_date
                AND u.completeness_status = 'COMPLETE'
                AND u.scope_capture_id = d.source_capture_id
               WHERE d.session_date = ANY(%s::date[])
                 AND d.source_symbol = ANY(%s::text[])
                 AND d.trade_status = 'SUSPENDED'""",
            (day_chunk, ordered_syms),
        )
        for sym_v, day_v in cursor.fetchall():
            if sym_v and type(day_v) is date:
                suspended_by_sym.setdefault(str(sym_v).upper(), set()).add(day_v)
    ipo_by_sym: dict[str, set[date]] = {}
    cursor.execute(
        """SELECT b.source_symbol, b.ipo_date
           FROM stock.source_baostock_stock_basic b
           WHERE b.source_symbol = ANY(%s::text[])
             AND b.ipo_date = ANY(%s::date[])""",
        (ordered_syms, ordered_days),
    )
    for sym_v, day_v in cursor.fetchall():
        if sym_v and type(day_v) is date:
            ipo_by_sym.setdefault(str(sym_v).upper(), set()).add(day_v)
    return suspended_by_sym, ipo_by_sym


def read_verified_price_symbol_days(
    config: Mapping[str, Any],
    *,
    coordinate: str,
    sessions: Sequence[date],
    symbols: Sequence[str],
) -> dict[str, set[date]]:
    """S07：只读事务批量读取各证券在指定价格坐标下已核验合法覆盖的交易日集合。"""
    if not sessions or not symbols:
        return {}
    with source_raw._transaction(config, write=False, statement_timeout_ms=60000) as (
        _conn,
        cursor,
        _scope,
    ):
        return read_verified_price_symbol_days_in_cursor(
            cursor,
            coordinate=coordinate,
            sessions=sessions,
            symbols=symbols,
        )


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
    exclude_scope_keys: Sequence[str] | None = None,
    invalidated_reason: str = "UPSTREAM_SOURCE_CHANGED",
    upsert_missing: bool = True,
) -> list[date]:
    """同事务将指定模块及目标日的状态标为 STALE/INCOMPLETE，并清空旧到期水位。

    当 upsert_missing=True（默认）时，即使目标切片原无台账记录也会 UPSERT 写入明确失效状态，
    防止保留旧物理行时被 legacy_readback=True 误判为有效。
    """
    if status not in {"STALE", "INCOMPLETE"}:
        raise ValueError(f"失效状态仅允许 STALE 或 INCOMPLETE，实际: {status}")
    ordered = sorted({d for d in target_sessions if type(d) is date})
    if not ordered:
        return []
    norm_mod = str(module_code).strip().upper()
    if scope_key is not None:
        norm_scope = str(scope_key).strip()
        if upsert_missing:
            cursor.execute(
                """INSERT INTO stock.module_session_completeness (
                       module_code,
                       scope_key,
                       target_session,
                       completeness_status,
                       row_count,
                       expected_row_count,
                       due_cutoff_session,
                       verified_research_cutoff,
                       invalidated_reason,
                       last_verified_at,
                       updated_at
                   )
                   SELECT %s, %s, d, %s, 0, NULL, NULL, NULL, %s,
                          clock_timestamp(), clock_timestamp()
                   FROM unnest(%s::date[]) AS d
                   ON CONFLICT (module_code, scope_key, target_session) DO UPDATE SET
                       completeness_status = EXCLUDED.completeness_status,
                       due_cutoff_session = NULL,
                       verified_research_cutoff = NULL,
                       invalidated_reason = EXCLUDED.invalidated_reason,
                       updated_at = clock_timestamp()
                   RETURNING target_session""",
                (norm_mod, norm_scope, status, invalidated_reason, ordered),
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
                     AND scope_key = %s
                     AND target_session = ANY(%s::date[])
                   RETURNING target_session""",
                (status, invalidated_reason, norm_mod, norm_scope, ordered),
            )
        return sorted({r[0] for r in cursor.fetchall() if type(r[0]) is date})

    excluded_scopes = sorted(
        {str(k).strip() for k in (exclude_scope_keys or ()) if str(k or "").strip()}
    )
    if excluded_scopes:
        cursor.execute(
            """UPDATE stock.module_session_completeness
               SET completeness_status = %s,
                   due_cutoff_session = NULL,
                   verified_research_cutoff = NULL,
                   invalidated_reason = %s,
                   updated_at = clock_timestamp()
               WHERE module_code = %s
                 AND target_session = ANY(%s::date[])
                 AND NOT (scope_key = ANY(%s::text[]))
               RETURNING target_session""",
            (status, invalidated_reason, norm_mod, ordered, excluded_scopes),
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
    affected = {r[0] for r in cursor.fetchall() if type(r[0]) is date}
    if upsert_missing:
        missing_days = [d for d in ordered if d not in affected]
        if missing_days:
            if norm_mod == "FORMAL_COHORT":
                # PG 约束 module_session_completeness_scope_key_chk 禁止 FORMAL_COHORT 使用 'DEFAULT'；
                # 仅当目标日存在无台账旧物理行时，按 13 个权威规则子键写入 STALE/INCOMPLETE 封堵旧读。
                cursor.execute(
                    """SELECT DISTINCT target_session
                       FROM stock.formal_cohort_evaluations
                       WHERE target_session = ANY(%s::date[])""",
                    (missing_days,),
                )
                legacy_cohort_days = sorted(
                    {r[0] for r in cursor.fetchall() if type(r[0]) is date}
                )
                if legacy_cohort_days:
                    from stock_a.research.formal.cohort_engine import (
                        ALL_FORMAL_COHORT_RULES,
                    )

                    cursor.execute(
                        """INSERT INTO stock.module_session_completeness (
                               module_code,
                               scope_key,
                               target_session,
                               completeness_status,
                               row_count,
                               expected_row_count,
                               due_cutoff_session,
                               verified_research_cutoff,
                               invalidated_reason,
                               last_verified_at,
                               updated_at
                           )
                           SELECT 'FORMAL_COHORT', sk, d, %s, 0, NULL, NULL, NULL, %s,
                                  clock_timestamp(), clock_timestamp()
                           FROM unnest(%s::text[]) AS sk
                           CROSS JOIN unnest(%s::date[]) AS d
                           ON CONFLICT (module_code, scope_key, target_session) DO UPDATE SET
                               completeness_status = EXCLUDED.completeness_status,
                               due_cutoff_session = NULL,
                               verified_research_cutoff = NULL,
                               invalidated_reason = EXCLUDED.invalidated_reason,
                               updated_at = clock_timestamp()
                           RETURNING target_session""",
                        (
                            status,
                            invalidated_reason,
                            list(ALL_FORMAL_COHORT_RULES),
                            legacy_cohort_days,
                        ),
                    )
                    affected.update(
                        r[0] for r in cursor.fetchall() if type(r[0]) is date
                    )
            elif norm_mod == "FEP_BASELINE":
                # PG 约束禁止 FEP_BASELINE 使用 'DEFAULT'，其精确子键由
                # invalidate_fep_covering_sessions_in_cursor 覆盖，此处不写非法 DEFAULT。
                pass
            elif "DEFAULT" not in excluded_scopes:
                cursor.execute(
                    """INSERT INTO stock.module_session_completeness (
                           module_code,
                           scope_key,
                           target_session,
                           completeness_status,
                           row_count,
                           expected_row_count,
                           due_cutoff_session,
                           verified_research_cutoff,
                           invalidated_reason,
                           last_verified_at,
                           updated_at
                       )
                       SELECT %s, 'DEFAULT', d, %s, 0, NULL, NULL, NULL, %s,
                              clock_timestamp(), clock_timestamp()
                       FROM unnest(%s::date[]) AS d
                       ON CONFLICT (module_code, scope_key, target_session) DO UPDATE SET
                           completeness_status = EXCLUDED.completeness_status,
                           due_cutoff_session = NULL,
                           verified_research_cutoff = NULL,
                           invalidated_reason = EXCLUDED.invalidated_reason,
                           updated_at = clock_timestamp()
                       RETURNING target_session""",
                    (norm_mod, status, invalidated_reason, missing_days),
                )
                affected.update(r[0] for r in cursor.fetchall() if type(r[0]) is date)
    return sorted(affected)


def invalidate_module_scope_prefixes_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_sessions: Sequence[date],
    scope_prefixes: Sequence[str],
    status: str = "STALE",
    invalidated_reason: str = "DERIVED_RESULT_CLEARED",
) -> list[tuple[str, date]]:
    """按精确 scope_key 或 `<prefix>:%` 前缀同事务失效子范围台账记录，不误伤无关规则。"""
    if status not in {"STALE", "INCOMPLETE"}:
        raise ValueError(f"失效状态仅允许 STALE 或 INCOMPLETE，实际: {status}")
    ordered = sorted({d for d in target_sessions if type(d) is date})
    prefixes = sorted({str(p).strip() for p in scope_prefixes if str(p or "").strip()})
    if not ordered or not prefixes:
        return []
    norm_mod = str(module_code).strip().upper()
    like_patterns = [f"{p}:%" for p in prefixes]
    cursor.execute(
        """UPDATE stock.module_session_completeness
           SET completeness_status = %s,
               due_cutoff_session = NULL,
               verified_research_cutoff = NULL,
               invalidated_reason = %s,
               updated_at = clock_timestamp()
           WHERE module_code = %s
             AND target_session = ANY(%s::date[])
             AND (scope_key = ANY(%s::text[]) OR scope_key LIKE ANY(%s::text[]))
           RETURNING scope_key, target_session""",
        (status, invalidated_reason, norm_mod, ordered, prefixes, like_patterns),
    )
    return sorted({(str(r[0]), r[1]) for r in cursor.fetchall() if type(r[1]) is date})


def invalidate_fep_covering_sessions_in_cursor(
    cursor: Any,
    *,
    target_sessions: Sequence[date],
    rule_ids: Sequence[str] | None = None,
    horizon: int | None = None,
    status: str = "STALE",
    invalidated_reason: str = "UPSTREAM_SOURCE_CHANGED",
) -> list[tuple[str, date]]:
    """同事务失效覆盖指定 T0 会话的全部 FEP_BASELINE 台账键（含 T0 与 EQUAL_DATE 区间及合法零）。"""
    if status not in {"STALE", "INCOMPLETE"}:
        raise ValueError(f"失效状态仅允许 STALE 或 INCOMPLETE，实际: {status}")
    ordered = sorted({d for d in target_sessions if type(d) is date})
    if not ordered:
        return []
    min_day = ordered[0]
    day_set = set(ordered)
    rule_filter = (
        {str(r).strip() for r in rule_ids if str(r or "").strip()}
        if rule_ids is not None
        else None
    )
    cursor.execute(
        """SELECT scope_key, target_session
           FROM stock.module_session_completeness
           WHERE module_code = 'FEP_BASELINE'
             AND target_session >= %s
             AND completeness_status <> %s""",
        (min_day, status),
    )
    matched: list[tuple[str, date]] = []
    for raw_scope, t_day in cursor.fetchall():
        if type(t_day) is not date:
            continue
        scope_text = str(raw_scope)
        parts = scope_text.split(":")
        if len(parts) < 5:
            if t_day in day_set:
                matched.append((scope_text, t_day))
            continue
        kind, span_part, r_id, _lane, h_str = (
            parts[0],
            parts[1],
            parts[2],
            parts[3],
            parts[4],
        )
        if rule_filter is not None and r_id not in rule_filter:
            continue
        if horizon is not None:
            try:
                if int(h_str) != int(horizon):
                    continue
            except ValueError:
                continue
        if kind == "T0":
            if t_day in day_set:
                matched.append((scope_text, t_day))
        elif kind == "EQUAL_DATE" and ".." in span_part:
            start_s, end_s = span_part.split("..", 1)
            try:
                s_d = date.fromisoformat(start_s)
                e_d = date.fromisoformat(end_s)
            except ValueError:
                continue
            if any(s_d <= d <= e_d for d in ordered):
                matched.append((scope_text, t_day))
    if not matched:
        return []
    scopes_col, days_col = zip(*matched)
    cursor.execute(
        """UPDATE stock.module_session_completeness m
           SET completeness_status = %s,
               due_cutoff_session = NULL,
               verified_research_cutoff = NULL,
               invalidated_reason = %s,
               updated_at = clock_timestamp()
           FROM unnest(%s::text[], %s::date[]) AS k(sk, td)
           WHERE m.module_code = 'FEP_BASELINE'
             AND m.scope_key = k.sk
             AND m.target_session = k.td
           RETURNING m.scope_key, m.target_session""",
        (status, invalidated_reason, list(scopes_col), list(days_col)),
    )
    return sorted({(str(r[0]), r[1]) for r in cursor.fetchall() if type(r[1]) is date})


def invalidate_derived_tables_completeness_in_cursor(
    cursor: Any,
    *,
    sessions_by_table: Mapping[str, Sequence[date] | set[date]],
    table_to_modules: Mapping[str, Sequence[str] | set[str]],
    status: str = "STALE",
    invalidated_reason: str = "DERIVED_RESULT_CLEARED",
    skip_modules: Sequence[str] | set[str] = (),
) -> dict[str, list[date]]:
    """按实际受影响业务表与日期同事务失效对应派生模块台账，自动处理 MARKET_BREADTH 与 FEP_BASELINE 精确子键。"""
    skip_set = {str(m).strip().upper() for m in skip_modules}
    days_by_mod_scope: dict[tuple[str, str | None], set[date]] = {}
    fep_sessions: set[date] = set()
    for tbl, raw_days in sessions_by_table.items():
        valid_days = {d for d in raw_days if type(d) is date}
        if not valid_days:
            continue
        if tbl == "stock.source_fep_baseline_facts":
            fep_sessions.update(valid_days)
            continue
        for mod in table_to_modules.get(tbl, ()):
            norm_mod = str(mod).strip().upper()
            if norm_mod in skip_set:
                continue
            if norm_mod == "MARKET_BREADTH":
                if tbl == "stock.r03_formal_market_breadth_facts":
                    days_by_mod_scope.setdefault(
                        ("MARKET_BREADTH", "FORMAL_R03"), set()
                    ).update(valid_days)
                else:
                    days_by_mod_scope.setdefault(
                        ("MARKET_BREADTH", "SOURCE"), set()
                    ).update(valid_days)
            elif norm_mod == "FOCUS_RESEARCH_CONTEXT":
                if tbl == "stock.source_t0_early_observation_facts":
                    days_by_mod_scope.setdefault(
                        ("FOCUS_RESEARCH_CONTEXT", "EARLY"), set()
                    ).update(valid_days)
                else:
                    days_by_mod_scope.setdefault(
                        ("FOCUS_RESEARCH_CONTEXT", None), set()
                    ).update(valid_days)
            else:
                days_by_mod_scope.setdefault((norm_mod, None), set()).update(valid_days)
    out: dict[str, list[date]] = {}
    for (mod, sk), day_set in sorted(
        days_by_mod_scope.items(), key=lambda item: (item[0][0], item[0][1] or "")
    ):
        inv_days = invalidate_module_session_completeness_in_cursor(
            cursor,
            module_code=mod,
            target_sessions=sorted(day_set),
            status=status,
            scope_key=sk,
            invalidated_reason=invalidated_reason,
        )
        if inv_days:
            out.setdefault(mod, []).extend(inv_days)
    if fep_sessions and "FEP_BASELINE" not in skip_set:
        inv_fep = invalidate_fep_covering_sessions_in_cursor(
            cursor,
            target_sessions=sorted(fep_sessions),
            status=status,
            invalidated_reason=invalidated_reason,
        )
        if inv_fep:
            out.setdefault("FEP_BASELINE", []).extend(sorted({d for _, d in inv_fep}))
    return {mod: sorted(set(days)) for mod, days in out.items()}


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
    """同快照核验业务切片，只有现役独立读回可以接手续核未校准历史。

    若非 DEFAULT 子 scope 尚未建台账行，但当日 DEFAULT 已被标为非 COMPLETE（如 STALE），
    同样视为受阻，防止保留旧物理行时被 legacy_readback=True 漏读。
    """
    norm_scope = str(scope_key or "DEFAULT").strip()
    if norm_scope == "DEFAULT":
        records = read_module_session_completeness_in_cursor(
            cursor,
            module_code=module_code,
            sessions=(target_session,),
            scope_key="DEFAULT",
        )
        rec = records.get(("DEFAULT", target_session))
    else:
        records = read_module_session_completeness_in_cursor(
            cursor,
            module_code=module_code,
            sessions=(target_session,),
            scope_key=None,
        )
        rec = records.get((norm_scope, target_session))
        if rec is None:
            default_rec = records.get(("DEFAULT", target_session))
            if (
                default_rec is not None
                and default_rec["completeness_status"] != "COMPLETE"
            ):
                rec = default_rec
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
    norm_scope = str(scope_key or "DEFAULT").strip()
    records = read_module_session_completeness_in_cursor(
        cursor,
        module_code=module_code,
        sessions=sessions,
        scope_key="DEFAULT" if norm_scope == "DEFAULT" else None,
    )
    blocked = {}
    for day in sessions:
        record = records.get((norm_scope, day))
        if record is None and norm_scope != "DEFAULT":
            default_rec = records.get(("DEFAULT", day))
            if (
                default_rec is not None
                and default_rec["completeness_status"] != "COMPLETE"
            ):
                record = default_rec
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
        coord, flag = ("RAW_UNADJUSTED", "3") if raw else ("FORWARD_ADJUSTED", "2")
        agg_verified_join_sql, agg_verified_where_sql = (
            _build_verified_price_join_and_where_sql(raw=raw, day_expr="e.day")
        )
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
        dirty_qfq_set = set(dirty_qfq_sessions)
        result[domain] = {}
        day_chunk_size = 15
        for chunk_start in range(0, len(days), day_chunk_size):
            day_chunk = days[chunk_start : chunk_start + day_chunk_size]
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
                       SELECT s.day, r.source_code, upper(r.source_code) AS symbol_upper
                       FROM roster s
                       JOIN stock.source_capture_requests r ON r.capture_id=s.capture_id
                         AND r.adjustment_flag=%s
                         AND s.day BETWEEN r.eligible_start_session AND r.eligible_end_session
                   ), basic_pick AS (
                       SELECT COALESCE(
                           (
                               SELECT bsc.scope_capture_id
                               FROM stock.source_session_completeness bsc
                               WHERE bsc.source_domain = 'BAOSTOCK_STOCK_BASIC'
                                 AND bsc.completeness_status = 'COMPLETE'
                                 AND bsc.scope_capture_id IS NOT NULL
                                 AND bsc.session_date <= %s
                               ORDER BY bsc.session_date DESC
                               LIMIT 1
                           ),
                           (
                               SELECT bsc.scope_capture_id
                               FROM stock.source_session_completeness bsc
                               WHERE bsc.source_domain = 'BAOSTOCK_STOCK_BASIC'
                                 AND bsc.completeness_status = 'COMPLETE'
                                 AND bsc.scope_capture_id IS NOT NULL
                               ORDER BY bsc.session_date DESC
                               LIMIT 1
                           )
                       ) AS basic_capture_id
                   ), basic_evidence AS (
                       SELECT (
                           bp.basic_capture_id IS NOT NULL
                           AND EXISTS (
                               SELECT 1 FROM stock.source_baostock_stock_basic b
                               WHERE b.source_capture_id = bp.basic_capture_id
                           )
                       ) AS has_basic,
                       bp.basic_capture_id
                       FROM basic_pick bp
                   ), dir_evidence AS (
                       SELECT d.day,
                              (
                                  u.scope_capture_id IS NOT NULL
                                  AND EXISTS (
                                      SELECT 1 FROM stock.source_baostock_session_directory dir
                                      WHERE dir.session_date = d.day
                                        AND dir.source_capture_id = u.scope_capture_id
                                  )
                              ) AS has_dir,
                              u.scope_capture_id AS dir_capture_id
                       FROM unnest(%s::date[]) d(day)
                       LEFT JOIN stock.source_session_completeness u
                         ON u.source_domain = 'BAOSTOCK_UNIVERSE'
                        AND u.session_date = d.day
                        AND u.completeness_status = 'COMPLETE'
                        AND u.scope_capture_id IS NOT NULL
                   ), basic_expected AS (
                       SELECT s.day, b.source_symbol
                       FROM roster s
                       CROSS JOIN basic_evidence be
                       JOIN stock.source_baostock_stock_basic b
                         ON be.has_basic
                        AND b.source_capture_id = be.basic_capture_id
                        AND b.security_type = 'STOCK'
                        AND b.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD', 'BEIJING_BOARD')
                        AND b.field_quality <> 'CONFLICT_QUARANTINED'
                        AND b.ipo_date IS NOT NULL
                        AND s.day >= b.ipo_date
                        AND (b.out_date IS NULL OR s.day < b.out_date)
                   ), dir_expected AS (
                       SELECT s.day, dir.source_symbol
                       FROM roster s
                       JOIN dir_evidence de ON de.day = s.day AND de.has_dir
                       JOIN stock.source_baostock_session_directory dir
                         ON dir.session_date = s.day
                        AND dir.source_capture_id = de.dir_capture_id
                        AND dir.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD', 'BEIJING_BOARD')
                       LEFT JOIN basic_evidence be ON TRUE
                       LEFT JOIN stock.source_baostock_stock_basic b
                         ON be.has_basic
                        AND b.source_capture_id = be.basic_capture_id
                        AND b.source_symbol = dir.source_symbol
                       WHERE b.source_symbol IS NULL
                          OR b.security_type = 'STOCK'
                   ), dir_minus_basic AS (
                       SELECT DISTINCT dx.day
                       FROM dir_expected dx
                       LEFT JOIN basic_expected bx
                         ON bx.day = dx.day AND bx.source_symbol = dx.source_symbol
                       WHERE bx.source_symbol IS NULL
                   ), basic_minus_dir AS (
                       SELECT DISTINCT bx.day
                       FROM basic_expected bx
                       LEFT JOIN dir_expected dx
                         ON dx.day = bx.day AND dx.source_symbol = bx.source_symbol
                       WHERE dx.source_symbol IS NULL
                   ), quarantined_symbols AS (
                       SELECT bq.source_symbol
                       FROM basic_evidence be
                       JOIN stock.source_baostock_stock_basic bq
                         ON be.has_basic
                        AND bq.source_capture_id = be.basic_capture_id
                        AND bq.field_quality = 'CONFLICT_QUARANTINED'
                   ), quarantined_days AS (
                       SELECT DISTINCT e.day
                       FROM eligible e
                       JOIN quarantined_symbols qs ON qs.source_symbol = e.symbol_upper
                       UNION
                       SELECT DISTINCT dir.session_date AS day
                       FROM roster r
                       JOIN dir_evidence de ON de.day = r.day AND de.has_dir
                       JOIN stock.source_baostock_session_directory dir
                         ON dir.session_date = r.day
                        AND dir.source_capture_id = de.dir_capture_id
                       JOIN quarantined_symbols qs ON qs.source_symbol = dir.source_symbol
                   ), universe_conflict AS (
                       SELECT r.day,
                              (
                                  (be.has_basic AND de.has_dir AND (dmb.day IS NOT NULL OR bmd.day IS NOT NULL))
                                  OR (be.has_basic AND qd.day IS NOT NULL)
                              ) AS has_conflict
                       FROM roster r
                       CROSS JOIN basic_evidence be
                       JOIN dir_evidence de ON de.day = r.day
                       LEFT JOIN dir_minus_basic dmb ON dmb.day = r.day
                       LEFT JOIN basic_minus_dir bmd ON bmd.day = r.day
                       LEFT JOIN quarantined_days qd ON qd.day = r.day
                   ), authoritative_expected AS (
                       SELECT dx.day, dx.source_symbol
                       FROM dir_expected dx
                       JOIN universe_conflict uc ON uc.day = dx.day AND NOT uc.has_conflict
                       UNION ALL
                       SELECT bx.day, bx.source_symbol
                       FROM basic_expected bx
                       JOIN dir_evidence de ON de.day = bx.day AND NOT de.has_dir
                       JOIN universe_conflict uc ON uc.day = bx.day AND NOT uc.has_conflict
                   ), auth_minus_eligible AS (
                       SELECT DISTINCT ae.day
                       FROM authoritative_expected ae
                       LEFT JOIN eligible e
                         ON e.day = ae.day AND e.symbol_upper = ae.source_symbol
                       WHERE e.symbol_upper IS NULL
                   ), eligible_minus_auth AS (
                       SELECT DISTINCT e.day
                       FROM eligible e
                       LEFT JOIN authoritative_expected ae
                         ON ae.day = e.day AND ae.source_symbol = e.symbol_upper
                       WHERE ae.source_symbol IS NULL
                   ), universe_check AS (
                       SELECT r.day,
                              (be.has_basic OR de.has_dir) AS has_evidence,
                              uc.has_conflict AS source_conflict,
                              (
                                  (be.has_basic OR de.has_dir)
                                  AND NOT uc.has_conflict
                                  AND (ame.day IS NOT NULL OR ema.day IS NOT NULL)
                              ) AS scope_mismatch
                       FROM roster r
                       CROSS JOIN basic_evidence be
                       JOIN dir_evidence de ON de.day = r.day
                       JOIN universe_conflict uc ON uc.day = r.day
                       LEFT JOIN auth_minus_eligible ame ON ame.day = r.day
                       LEFT JOIN eligible_minus_auth ema ON ema.day = r.day
                   ), verified AS (
                       SELECT e.day,count(*) AS actual,max(c.range_end_session) AS input_through
                       FROM eligible e
                       JOIN stock.source_raw_daily p
                         ON p.session_date=e.day AND p.source_symbol=e.symbol_upper
                        AND lower(p.source_code)=lower(e.source_code)
                       {agg_verified_join_sql}
                       WHERE {agg_verified_where_sql}
                       GROUP BY e.day
                   ), extra_days AS (
                       SELECT DISTINCT extra.session_date AS day
                       FROM scope s
                       JOIN stock.source_raw_daily extra
                         ON extra.session_date = s.day
                        AND extra.{cap} IS NOT NULL
                       LEFT JOIN eligible e
                         ON e.day = s.day AND e.symbol_upper = extra.source_symbol
                       WHERE e.symbol_upper IS NULL
                   )
                   SELECT s.day,s.capture_id,r.expected,coalesce(v.actual,0),
                          greatest(r.range_end_session,v.input_through),
                          (ex.day IS NOT NULL) AS extra,
                          COALESCE(uc.has_evidence, FALSE) AS has_evidence,
                          COALESCE(uc.source_conflict, FALSE) AS source_conflict,
                          COALESCE(uc.scope_mismatch, FALSE) AS scope_mismatch
                   FROM scope s
                   LEFT JOIN roster r ON r.day=s.day
                   LEFT JOIN verified v ON v.day=s.day
                   LEFT JOIN universe_check uc ON uc.day=s.day
                   LEFT JOIN extra_days ex ON ex.day=s.day""",
                (
                    scope_capture_id,
                    day_chunk,
                    domain,
                    trusted,
                    flag,
                    flag,
                    max(day_chunk),
                    day_chunk,
                    coord,
                    flag,
                ),
            )
            records = cursor.fetchall()
            for (
                day,
                capture_id,
                expected,
                actual,
                through,
                extra,
                has_evidence,
                source_conflict,
                scope_mismatch,
            ) in records:
                complete = (
                    expected is not None
                    and expected == actual
                    and not extra
                    and bool(has_evidence)
                    and not bool(source_conflict)
                    and not bool(scope_mismatch)
                )
                if scope_mismatch:
                    state = "STALE"
                    reason = "PRICE_SCOPE_UNIVERSE_MISMATCH"
                elif source_conflict:
                    state = "INCOMPLETE"
                    reason = "PRICE_UNIVERSE_SOURCE_CONFLICT"
                elif not has_evidence and expected is not None:
                    state = "INCOMPLETE"
                    reason = "PRICE_UNIVERSE_EVIDENCE_MISSING"
                elif complete:
                    state = "COMPLETE"
                    reason = None
                else:
                    state = "INCOMPLETE"
                    reason = (
                        "PRICE_SCOPE_UNCALIBRATED"
                        if expected is None
                        else "PRICE_REQUEST_OR_KEY_INCOMPLETE"
                    )
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain=domain,
                    session_date=day,
                    completeness_status=state,
                    expected_entity_count=expected,
                    actual_entity_count=actual,
                    preserve_clean_exdiv=complete and day not in dirty_qfq_set,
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
            from stock_a.storage.postgres.baostock_price_facts import (
                paired_baostock_capture_uuid,
            )

            for domain in price_domains:
                cap = (
                    "raw_source_capture_id"
                    if domain == "BAOSTOCK_RAW"
                    else "qfq_source_capture_id"
                )
                flag = "3" if domain == "BAOSTOCK_RAW" else "2"
                # D04：支持合法单捕获及单股除权换基后的混合多捕获；
                # 校准候选捕获按当日 eligible 覆盖股票数优先（确保选出全范围主捕获而非单股/子集捕获），
                # 其次按当日引用行数与 capture_id 降序筛选。
                cursor.execute(
                    f"""WITH day_caps AS (
                            SELECT p.session_date, c.capture_id, count(*) AS used_rows
                            FROM stock.source_raw_daily p
                            JOIN stock.source_captures c ON c.capture_id = p.{cap}
                            WHERE p.session_date = ANY(%s::date[])
                              AND c.range_start_session <= p.session_date
                              AND p.session_date <= c.range_end_session
                              AND c.range_end_session <= %s
                              AND c.parser_contract = 'STOCK_A_BAOSTOCK_DUAL_COORDINATE_DAILY_R2'
                              AND c.capture_uuid IS NOT NULL
                              AND c.validated_at IS NOT NULL
                            GROUP BY p.session_date, c.capture_id
                        ), full_caps AS (
                            SELECT c.capture_id,
                                   c.capture_uuid,
                                   c.range_start_session,
                                   c.range_end_session,
                                   array_agg(upper(r.source_code) ORDER BY upper(r.source_code) COLLATE "C") AS syms
                            FROM stock.source_captures c
                            JOIN stock.source_capture_requests r
                              ON r.capture_id = c.capture_id AND r.adjustment_flag = %s
                            WHERE c.capture_id IN (SELECT DISTINCT capture_id FROM day_caps)
                            GROUP BY c.capture_id
                            HAVING count(*) = c.requested_symbol_count
                        ), cap_day_coverage AS (
                            SELECT dc.session_date,
                                   dc.capture_id,
                                   count(r.source_code) FILTER (
                                       WHERE dc.session_date BETWEEN r.eligible_start_session AND r.eligible_end_session
                                   ) AS eligible_sym_count
                            FROM day_caps dc
                            JOIN stock.source_capture_requests r
                              ON r.capture_id = dc.capture_id AND r.adjustment_flag = %s
                            GROUP BY dc.session_date, dc.capture_id
                        )
                        SELECT dc.session_date, dc.capture_id, dc.used_rows,
                               fc.capture_uuid, fc.range_start_session, fc.range_end_session, fc.syms
                        FROM day_caps dc
                        JOIN full_caps fc ON fc.capture_id = dc.capture_id
                        JOIN cap_day_coverage cov
                          ON cov.session_date = dc.session_date
                         AND cov.capture_id = dc.capture_id
                        ORDER BY dc.session_date, cov.eligible_sym_count DESC, dc.used_rows DESC, dc.capture_id DESC""",
                    (price_sessions, cutoff, flag, flag),
                )
                candidates: dict[date, int] = {}
                uuid_cache: dict[int, bool] = {}
                for (
                    day_v,
                    cap_id,
                    _used,
                    cap_uuid,
                    r_start,
                    r_end,
                    syms,
                ) in cursor.fetchall():
                    if day_v in candidates:
                        continue
                    ok = uuid_cache.get(cap_id)
                    if ok is None:
                        ok = (
                            cap_uuid is not None
                            and r_start is not None
                            and r_end is not None
                            and cap_uuid
                            == paired_baostock_capture_uuid(r_start, r_end, syms)
                        )
                        uuid_cache[cap_id] = ok
                    if ok:
                        candidates[day_v] = int(cap_id)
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
        derived_status: dict[str, dict[str, Any]] = {}
        target_derived = tuple(derived_modules or ())
        if target_derived:
            from stock_a.application.data_jobs import _load_official_sessions
            from stock_a.application.pg_price_profiles import (
                SOURCE_SYMBOL_PROFILE_SCOPE,
                _PRODUCER_CONTRACT as CORE_PROFILE_PRODUCER_CONTRACT,
                _PRODUCER_SEMANTICS_VERSION as CORE_PROFILE_PRODUCER_VERSION,
            )
            from stock_a.research.cross_section import CROSS_SECTION_CONTRACT_VERSION
            from stock_a.research.entry import _load_calendar
            from stock_a.research.limit_up_ladder import (
                LIMIT_UP_LADDER_CONTRACT_VERSION,
            )
            from stock_a.research.price_limits import PRICE_LIMIT_CONTRACT_VERSION
            from stock_a.storage.postgres.cross_section import _ENDPOINT_SPECS
            from stock_a.storage.postgres.data_jobs import (
                _compute_module_completion_watermarks_in_cursor,
            )
            from stock_a.storage.postgres.formal_cohort import (
                ALL_FORMAL_COHORT_RULES,
            )
            from stock_a.storage.postgres.price_profiles import (
                _effective_raw_denominator_predicate,
            )

            # E04 严格存量认证：同事务持锁下先读取已认证的第一层来源台账，作为派生独立预期的前置证据；
            # 绝不以旧进度 COMPLETED、数量相等、自有集合或旧 AVAILABLE 单独冒充正式 COMPLETE；
            # 绝不覆盖既有 COMPLETE / STALE / INCOMPLETE 记录及其原因；证据不足诚实留作待证。
            raw_ledger = read_source_session_completeness_in_cursor(
                cursor,
                source_domain="BAOSTOCK_RAW",
                cutoff=cutoff,
                sessions=session_filter,
            )
            qfq_ledger = read_source_session_completeness_in_cursor(
                cursor,
                source_domain="BAOSTOCK_QFQ",
                cutoff=cutoff,
                sessions=None,
            )
            raw_complete_expected: dict[date, int] = {
                d: int(r["expected_entity_count"])
                for d, r in raw_ledger.items()
                if r.get("completeness_status") == "COMPLETE"
                and r.get("expected_entity_count") is not None
                and int(r["expected_entity_count"]) > 0
            }
            qfq_complete_days: set[date] = {
                d
                for d, r in qfq_ledger.items()
                if r.get("completeness_status") == "COMPLETE"
                and r.get("expected_entity_count") is not None
                and int(r["expected_entity_count"]) > 0
            }
            both_price_complete_days = set(raw_complete_expected) & qfq_complete_days

            _cal_id, _cal_rev, official_sessions = _load_official_sessions(cutoff)
            official_sess_index = {d: idx for idx, d in enumerate(official_sessions)}
            # 读取全部已存行情日期集合，供 LIMIT_UP_LADDER 递推前态核验判定前一官方会话是否存在行情
            cursor.execute(
                """SELECT DISTINCT session_date
                   FROM stock.source_raw_daily
                   WHERE session_date <= %s""",
                (cutoff,),
            )
            stored_raw_sessions: set[date] = {
                r[0] for r in cursor.fetchall() if type(r[0]) is date
            }
            limit_up_certified_days: set[date] = {
                day_k
                for (sk_k, day_k), rec_k in derived.get("LIMIT_UP_LADDER", {}).items()
                if sk_k == "DEFAULT" and rec_k.get("completeness_status") == "COMPLETE"
            }

            strict_wm = _compute_module_completion_watermarks_in_cursor(
                cursor,
                config=None,
                cutoff=cutoff,
                fast_plan_mode=False,
                single_cursor_only=True,
            )
            strict_units_by_mod = strict_wm.get("completed_units_by_module", {})
            # E04：仅以下 4 个模块可从现役合同、已认证来源输入与独立业务键双向差直接核验；
            # MARKET_PARTICIPATION（依赖动态 unknown_reasons 分布）、MARKET_INDICES_ENV（依赖四轴与相邻会话滞后前态）、
            # MARKET_BREADTH（双 scope 跨日窗口与共同研究总体）、FORMAL_COHORT（13 规则与多事件子行）
            # 及其他到期/区间/状态机模块缺单游标独立证据，取消自动认证分支，诚实保持待证并由正常 Writer 日后认证。
            directly_certifiable_plain = frozenset(
                {
                    "CORE_PROFILE",
                    "PRICE_LIMITS",
                    "LIMIT_UP_LADDER",
                    "CROSS_SECTION",
                }
            )
            due_or_scoped_only = frozenset(
                {
                    "FORWARD_PATH",
                    "SECTOR_FOLLOWUP",
                    "FORMAL_BENCHMARK_M5",
                    "FORMAL_STRUCTURE_EVENTS",
                    "FEP_BASELINE",
                    "COHORT_STATS",
                    "FOCUS_RESEARCH_CONTEXT",
                    "OBSERVATION_SEGMENTS",
                    "FORMAL_COHORT",
                }
            )
            expected_cs_endpoint_specs: dict[str, tuple[str, int, int]] = {
                ep_key: (ep_kind, period, offset)
                for ep_key, ep_kind, period, offset in _ENDPOINT_SPECS
            }
            profile_denom_pred = _effective_raw_denominator_predicate("r")
            profile_cal_by_year: dict[int, tuple[str, str] | None] = {}

            def _resolve_profile_calendar_identity(
                day_v: date,
            ) -> tuple[str, str] | None:
                if day_v.year not in profile_cal_by_year:
                    try:
                        cal_payload, _cal_meta, cal_rev_chain, _cal_sessions = (
                            _load_calendar(day_v)
                        )
                    except Exception:
                        profile_cal_by_year[day_v.year] = None
                    else:
                        cal_id_val = cal_payload.get("calendar_id")
                        if (
                            isinstance(cal_id_val, str)
                            and cal_id_val.strip()
                            and isinstance(cal_rev_chain, str)
                            and cal_rev_chain.strip()
                        ):
                            profile_cal_by_year[day_v.year] = (
                                cal_id_val,
                                cal_rev_chain,
                            )
                        else:
                            profile_cal_by_year[day_v.year] = None
                return profile_cal_by_year[day_v.year]

            def _unique_bt_meta(bts_seq: Sequence[Mapping[str, Any]], key: str) -> Any:
                vals = {bt.get(key) for bt in bts_seq if bt.get(key) is not None}
                return next(iter(vals)) if len(vals) == 1 else None

            def _verify_plain_module_independent_keys_in_cursor(
                mod_name: str, day_v: date, bts_seq: Sequence[Mapping[str, Any]]
            ) -> tuple[bool, int | None, int | None]:
                req_tables = DERIVED_MODULE_REQUIRED_TABLES[mod_name]
                bt_by_name = {
                    str(bt.get("business_table")): bt
                    for bt in bts_seq
                    if isinstance(bt, Mapping)
                }
                if set(bt_by_name) != set(req_tables):
                    return False, None, None
                if any(
                    bt.get("expected_rows") is None
                    or bt.get("verified_rows") is None
                    or int(bt["verified_rows"]) != int(bt["expected_rows"])
                    or int(bt["expected_rows"]) < 0
                    for bt in bt_by_name.values()
                ):
                    return False, None, None
                if mod_name == "CORE_PROFILE":
                    if day_v not in both_price_complete_days:
                        return False, None, None
                    day_idx = official_sess_index.get(day_v)
                    if day_idx is None:
                        return False, None, None
                    prof_cal_identity = _resolve_profile_calendar_identity(day_v)
                    if prof_cal_identity is None:
                        return False, None, None
                    expected_cal_id, expected_cal_rev = prof_cal_identity
                    exp_syms = raw_complete_expected[day_v]
                    cursor.execute(
                        f"""WITH exp AS (
                                SELECT r.id AS source_raw_id,
                                       r.source_symbol,
                                       r.qfq_source_capture_id
                                FROM stock.source_raw_daily r
                                WHERE r.session_date = %s
                                  AND r.qfq_source_capture_id IS NOT NULL
                                  AND r.qfq_price_quality IS NOT NULL
                                  AND {profile_denom_pred}
                            ), act AS (
                                SELECT source_raw_id,
                                       source_capture_id,
                                       source_symbol,
                                       calculation_scope,
                                       producer_contract,
                                       producer_version,
                                       price_coordinate,
                                       history_calendar_id,
                                       history_calendar_revision,
                                       history_window_start,
                                       history_window_end,
                                       history_requested_session_count,
                                       target_session
                                FROM stock.source_symbol_price_profiles
                                WHERE target_session = %s
                            )
                            SELECT (SELECT count(*)::int FROM exp) AS exp_cnt,
                                   (SELECT count(DISTINCT source_symbol)::int FROM exp) AS exp_dist,
                                   (SELECT count(*)::int FROM act) AS act_cnt,
                                   (SELECT count(DISTINCT source_symbol)::int FROM act) AS act_dist,
                                   (SELECT count(*)::int FROM exp e
                                    WHERE NOT EXISTS (
                                        SELECT 1 FROM act a
                                        WHERE a.source_symbol = e.source_symbol
                                          AND a.source_raw_id = e.source_raw_id
                                          AND a.source_capture_id = e.qfq_source_capture_id
                                    )) AS missing_cnt,
                                   (SELECT count(*)::int FROM act a
                                    WHERE NOT EXISTS (
                                        SELECT 1 FROM exp e
                                        WHERE e.source_symbol = a.source_symbol
                                          AND e.source_raw_id = a.source_raw_id
                                          AND e.qfq_source_capture_id = a.source_capture_id
                                    )) AS extra_cnt,
                                   (SELECT COALESCE(bool_and(
                                       source_capture_id IS NOT NULL
                                       AND price_coordinate = 'FORWARD_ADJUSTED'
                                       AND calculation_scope = %s
                                       AND producer_contract = %s
                                       AND producer_version = %s
                                       AND history_calendar_id = %s
                                       AND history_calendar_revision = %s
                                       AND history_window_end = target_session
                                   ), FALSE) FROM act) AS contract_and_cal_ok,
                                   (SELECT count(DISTINCT history_requested_session_count)::int FROM act) AS dist_win,
                                   (SELECT min(history_requested_session_count)::int FROM act) AS min_win,
                                   (SELECT count(DISTINCT history_window_start)::int FROM act) AS dist_start,
                                   (SELECT min(history_window_start) FROM act) AS min_start""",
                        (
                            day_v,
                            day_v,
                            SOURCE_SYMBOL_PROFILE_SCOPE,
                            CORE_PROFILE_PRODUCER_CONTRACT,
                            CORE_PROFILE_PRODUCER_VERSION,
                            expected_cal_id,
                            expected_cal_rev,
                        ),
                    )
                    (
                        exp_cnt,
                        exp_dist,
                        act_cnt,
                        act_dist,
                        missing_cnt,
                        extra_cnt,
                        contract_and_cal_ok,
                        dist_win,
                        min_win,
                        dist_start,
                        min_start,
                    ) = cursor.fetchone()
                    prof_bt = bt_by_name["stock.source_symbol_price_profiles"]
                    bt_prof_win = prof_bt.get("profile_history_session_count")
                    req_win = int(min_win or 0)
                    win_matches_bt = bt_prof_win is None or int(bt_prof_win) == req_win
                    win_start_idx = day_idx - req_win + 1
                    expected_win_start = (
                        official_sessions[win_start_idx]
                        if req_win > 0 and win_start_idx >= 0
                        else None
                    )
                    if (
                        int(exp_cnt or 0) == exp_syms
                        and int(exp_dist or 0) == exp_syms
                        and int(act_cnt or 0) == exp_syms
                        and int(act_dist or 0) == exp_syms
                        and int(missing_cnt or 0) == 0
                        and int(extra_cnt or 0) == 0
                        and bool(contract_and_cal_ok)
                        and int(dist_win or 0) == 1
                        and req_win > 0
                        and win_matches_bt
                        and expected_win_start is not None
                        and int(dist_start or 0) == 1
                        and min_start == expected_win_start
                        and int(prof_bt["verified_rows"]) == exp_syms
                    ):
                        return True, exp_syms, exp_syms
                    return False, None, None
                if mod_name == "PRICE_LIMITS":
                    if day_v not in raw_complete_expected:
                        return False, None, None
                    exp_syms = raw_complete_expected[day_v]
                    cursor.execute(
                        """WITH exp AS (
                               SELECT source_symbol
                               FROM stock.source_raw_daily
                               WHERE session_date = %s
                                 AND raw_source_capture_id IS NOT NULL
                           ), act AS (
                               SELECT source_symbol,
                                      price_coordinate,
                                      contract_version,
                                      calendar_revision
                               FROM stock.source_price_limit_day_facts
                               WHERE target_session = %s
                           )
                           SELECT (SELECT count(*)::int FROM exp) AS exp_cnt,
                                  (SELECT count(*)::int FROM act) AS act_cnt,
                                  (SELECT count(DISTINCT source_symbol)::int FROM act) AS act_dist,
                                  (SELECT count(*)::int FROM exp e
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM act a WHERE a.source_symbol = e.source_symbol
                                   )) AS missing_cnt,
                                  (SELECT count(*)::int FROM act a
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM exp e WHERE e.source_symbol = a.source_symbol
                                   )) AS extra_cnt,
                                  (SELECT COALESCE(bool_and(
                                      price_coordinate = 'RAW_UNADJUSTED'
                                      AND contract_version = %s
                                  ), FALSE) FROM act) AS contract_ok,
                                  (SELECT count(DISTINCT calendar_revision)::int FROM act) AS cal_cnt""",
                        (day_v, day_v, PRICE_LIMIT_CONTRACT_VERSION),
                    )
                    (
                        exp_cnt,
                        act_cnt,
                        act_dist,
                        missing_cnt,
                        extra_cnt,
                        contract_ok,
                        cal_cnt,
                    ) = cursor.fetchone()
                    if (
                        int(exp_cnt or 0) == exp_syms
                        and int(act_cnt or 0) == exp_syms
                        and int(act_dist or 0) == exp_syms
                        and int(missing_cnt or 0) == 0
                        and int(extra_cnt or 0) == 0
                        and bool(contract_ok)
                        and int(cal_cnt or 0) == 1
                        and int(
                            bt_by_name["stock.source_price_limit_day_facts"][
                                "verified_rows"
                            ]
                        )
                        == exp_syms
                    ):
                        return True, exp_syms, exp_syms
                    return False, None, None
                if mod_name == "LIMIT_UP_LADDER":
                    if day_v not in raw_complete_expected:
                        return False, None, None
                    day_idx = official_sess_index.get(day_v)
                    if day_idx is None:
                        return False, None, None
                    has_prior_stored = False
                    if day_idx > 0:
                        prev_day = official_sessions[day_idx - 1]
                        if prev_day in stored_raw_sessions:
                            has_prior_stored = True
                            if prev_day not in limit_up_certified_days:
                                return False, None, None
                    exp_syms = raw_complete_expected[day_v]
                    cursor.execute(
                        """WITH exp AS (
                               SELECT source_symbol
                               FROM stock.source_raw_daily
                               WHERE session_date = %s
                                 AND raw_source_capture_id IS NOT NULL
                           ), pl AS (
                               SELECT source_symbol, price_coordinate, contract_version
                               FROM stock.source_price_limit_day_facts
                               WHERE target_session = %s
                           ), act AS (
                               SELECT source_symbol,
                                      price_coordinate,
                                      contract_version,
                                      calendar_revision,
                                      prior_session_status
                               FROM stock.source_limit_up_streak_day_facts
                               WHERE target_session = %s
                           )
                           SELECT (SELECT count(*)::int FROM exp) AS exp_cnt,
                                  (SELECT count(*)::int FROM pl) AS pl_cnt,
                                  (SELECT count(*)::int FROM exp e
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM pl p
                                       WHERE p.source_symbol = e.source_symbol
                                         AND p.price_coordinate = 'RAW_UNADJUSTED'
                                         AND p.contract_version = %s
                                   )) AS pl_missing_cnt,
                                  (SELECT count(*)::int FROM act) AS act_cnt,
                                  (SELECT count(DISTINCT source_symbol)::int FROM act) AS act_dist,
                                  (SELECT count(*)::int FROM exp e
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM act a WHERE a.source_symbol = e.source_symbol
                                   )) AS missing_cnt,
                                  (SELECT count(*)::int FROM act a
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM exp e WHERE e.source_symbol = a.source_symbol
                                   )) AS extra_cnt,
                                  (SELECT COALESCE(bool_and(
                                      price_coordinate = 'RAW_UNADJUSTED'
                                      AND contract_version = %s
                                  ), FALSE) FROM act) AS contract_ok,
                                  (SELECT count(DISTINCT calendar_revision)::int FROM act) AS cal_cnt,
                                  (SELECT count(*) FILTER (
                                      WHERE prior_session_status = 'LEFT_CENSORED'
                                  )::int FROM act) AS left_censored_cnt""",
                        (
                            day_v,
                            day_v,
                            day_v,
                            PRICE_LIMIT_CONTRACT_VERSION,
                            LIMIT_UP_LADDER_CONTRACT_VERSION,
                        ),
                    )
                    (
                        exp_cnt,
                        pl_cnt,
                        pl_missing_cnt,
                        act_cnt,
                        act_dist,
                        missing_cnt,
                        extra_cnt,
                        contract_ok,
                        cal_cnt,
                        left_censored_cnt,
                    ) = cursor.fetchone()
                    if (
                        int(exp_cnt or 0) == exp_syms
                        and int(pl_cnt or 0) == exp_syms
                        and int(pl_missing_cnt or 0) == 0
                        and int(act_cnt or 0) == exp_syms
                        and int(act_dist or 0) == exp_syms
                        and int(missing_cnt or 0) == 0
                        and int(extra_cnt or 0) == 0
                        and bool(contract_ok)
                        and int(cal_cnt or 0) == 1
                        and (not has_prior_stored or int(left_censored_cnt or 0) == 0)
                        and int(
                            bt_by_name["stock.source_limit_up_streak_day_facts"][
                                "verified_rows"
                            ]
                        )
                        == exp_syms
                    ):
                        return True, exp_syms, exp_syms
                    return False, None, None
                if mod_name == "CROSS_SECTION":
                    if day_v not in both_price_complete_days:
                        return False, None, None
                    day_idx = official_sess_index.get(day_v)
                    if day_idx is None:
                        return False, None, None
                    # 1. 核对每股一行主表与当日已认证正式研究池（沪深主板/创业板/科创板，不含北交所）双向差
                    cursor.execute(
                        """WITH exp AS (
                               SELECT source_symbol
                               FROM stock.source_raw_daily
                               WHERE session_date = %s
                                 AND qfq_source_capture_id IS NOT NULL
                                 AND board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
                           ), act AS (
                               SELECT source_symbol,
                                      price_coordinate,
                                      contract_version,
                                      calendar_revision,
                                      target_universe_count
                               FROM stock.source_cross_section_day_facts
                               WHERE target_session = %s
                           )
                           SELECT (SELECT count(*)::int FROM exp) AS exp_cnt,
                                  (SELECT count(*)::int FROM act) AS act_cnt,
                                  (SELECT count(DISTINCT source_symbol)::int FROM act) AS act_dist,
                                  (SELECT count(*)::int FROM exp e
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM act a WHERE a.source_symbol = e.source_symbol
                                   )) AS missing_cnt,
                                  (SELECT count(*)::int FROM act a
                                   WHERE NOT EXISTS (
                                       SELECT 1 FROM exp e WHERE e.source_symbol = a.source_symbol
                                   )) AS extra_cnt,
                                  (SELECT COALESCE(bool_and(
                                      price_coordinate = 'FORWARD_ADJUSTED'
                                      AND contract_version = %s
                                      AND target_universe_count = (SELECT count(*)::int FROM exp)
                                  ), FALSE) FROM act) AS contract_ok,
                                  (SELECT count(DISTINCT calendar_revision)::int FROM act) AS cal_cnt,
                                  (SELECT min(calendar_revision) FROM act) AS cal_rev""",
                        (day_v, day_v, CROSS_SECTION_CONTRACT_VERSION),
                    )
                    (
                        exp_cnt,
                        act_cnt,
                        act_dist,
                        missing_cnt,
                        extra_cnt,
                        contract_ok,
                        cal_cnt,
                        fact_cal_rev,
                    ) = cursor.fetchone()
                    exp_research = int(exp_cnt or 0)
                    if not (
                        exp_research > 0
                        and int(act_cnt or 0) == exp_research
                        and int(act_dist or 0) == exp_research
                        and int(missing_cnt or 0) == 0
                        and int(extra_cnt or 0) == 0
                        and bool(contract_ok)
                        and int(cal_cnt or 0) == 1
                        and int(
                            bt_by_name["stock.source_cross_section_day_facts"][
                                "verified_rows"
                            ]
                        )
                        == exp_research
                    ):
                        return False, None, None
                    # 2. 核对全部 10 个共享端点键、官方日历偏移与上游 QFQ 完整性
                    cursor.execute(
                        """SELECT endpoint_key,
                                  endpoint_kind,
                                  return_period,
                                  offset_sessions,
                                  endpoint_status,
                                  endpoint_date,
                                  return_start_date,
                                  denominator_count,
                                  calendar_revision,
                                  contract_version
                           FROM stock.source_cross_section_endpoints
                           WHERE target_session = %s""",
                        (day_v,),
                    )
                    ep_rows = cursor.fetchall()
                    if len(ep_rows) != len(expected_cs_endpoint_specs):
                        return False, None, None
                    seen_ep_keys: set[str] = set()
                    for (
                        ep_key,
                        ep_kind,
                        ret_period,
                        off_sess,
                        ep_status,
                        ep_date,
                        start_date,
                        denom_cnt,
                        ep_cal_rev,
                        ep_contract,
                    ) in ep_rows:
                        ep_k = str(ep_key)
                        if (
                            ep_k in seen_ep_keys
                            or ep_k not in expected_cs_endpoint_specs
                        ):
                            return False, None, None
                        seen_ep_keys.add(ep_k)
                        exp_kind, exp_period, exp_offset = expected_cs_endpoint_specs[
                            ep_k
                        ]
                        if (
                            str(ep_kind) != exp_kind
                            or int(ret_period) != exp_period
                            or int(off_sess) != exp_offset
                            or str(ep_contract) != CROSS_SECTION_CONTRACT_VERSION
                            or str(ep_cal_rev) != str(fact_cal_rev)
                        ):
                            return False, None, None
                        ep_idx = day_idx - exp_offset
                        start_idx = ep_idx - exp_period
                        if ep_idx < 0 or start_idx < 0:
                            if str(ep_status) != "UNAVAILABLE":
                                return False, None, None
                        else:
                            exp_ep_day = official_sessions[ep_idx]
                            exp_start_day = official_sessions[start_idx]
                            if (
                                exp_ep_day not in qfq_complete_days
                                or exp_start_day not in qfq_complete_days
                            ):
                                return False, None, None
                            if (
                                str(ep_status) != "AVAILABLE"
                                or ep_date != exp_ep_day
                                or start_date != exp_start_day
                                or int(denom_cnt or 0) <= 0
                            ):
                                return False, None, None
                    if seen_ep_keys != set(expected_cs_endpoint_specs):
                        return False, None, None
                    if int(
                        bt_by_name["stock.source_cross_section_endpoints"][
                            "verified_rows"
                        ]
                    ) != len(expected_cs_endpoint_specs):
                        return False, None, None
                    total = exp_research + len(expected_cs_endpoint_specs)
                    return True, total, total
                return False, None, None

            for module in target_derived:
                mod_existing = derived.get(module, {})
                newly_calibrated = 0
                if module in directly_certifiable_plain:
                    ordered_units = sorted(
                        strict_units_by_mod.get(module, ()),
                        key=lambda u: str(u.get("target_session") or ""),
                    )
                    for unit in ordered_units:
                        day = date.fromisoformat(unit["target_session"])
                        if (
                            session_filter_set is not None
                            and day not in session_filter_set
                        ):
                            continue
                        if ("DEFAULT", day) in mod_existing:
                            continue
                        bts = unit.get("business_tables", ())
                        ok_cert, actual_rc, expected_rc = (
                            _verify_plain_module_independent_keys_in_cursor(
                                module, day, bts
                            )
                        )
                        if not ok_cert or actual_rc is None or expected_rc is None:
                            continue
                        cal_rev = _unique_bt_meta(bts, "calendar_revision")
                        prof_win = _unique_bt_meta(bts, "profile_history_session_count")
                        d1_win = _unique_bt_meta(bts, "d1_history_session_count")
                        upsert_module_session_completeness_in_cursor(
                            cursor,
                            module_code=module,
                            target_session=day,
                            scope_key="DEFAULT",
                            completeness_status="COMPLETE",
                            row_count=actual_rc,
                            expected_row_count=expected_rc,
                            calendar_revision=cal_rev,
                            profile_history_session_count=prof_win,
                            d1_history_session_count=d1_win,
                            industry_snapshot_id=unit.get("industry_snapshot_id"),
                            concept_snapshot_id=unit.get("concept_snapshot_id"),
                        )
                        if module == "LIMIT_UP_LADDER":
                            limit_up_certified_days.add(day)
                        newly_calibrated += 1

                # 重新读取该模块当前台账，按真实必需 scope 汇报分层状态（不把任意单一 scope 当成全日已校准）
                refreshed_mod = read_module_session_completeness_in_cursor(
                    cursor,
                    module_code=module,
                    cutoff=cutoff,
                    sessions=session_filter,
                )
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
                existing_days = {
                    row[0] for row in cursor.fetchall() if type(row[0]) is date
                }
                scopes_by_day: dict[date, set[str]] = {}
                for sk_k, day_k in refreshed_mod:
                    scopes_by_day.setdefault(day_k, set()).add(sk_k)
                if module == "MARKET_BREADTH":
                    required_day_scopes = {"SOURCE", "FORMAL_R03"}
                    known_days = {
                        d
                        for d, sks in scopes_by_day.items()
                        if required_day_scopes.issubset(sks)
                    }
                elif module == "FORMAL_COHORT":
                    required_cohort_scopes = set(ALL_FORMAL_COHORT_RULES)
                    known_days = {
                        d
                        for d, sks in scopes_by_day.items()
                        if required_cohort_scopes.issubset(sks)
                    }
                else:
                    known_days = {
                        d for d, sks in scopes_by_day.items() if "DEFAULT" in sks
                    }
                uncalibrated = sorted(
                    day.isoformat() for day in existing_days - known_days
                )
                if uncalibrated:
                    if module in due_or_scoped_only:
                        uncal_reason: str | None = (
                            "LEGACY_DUE_OR_RULE_EVIDENCE_INSUFFICIENT"
                        )
                    elif module not in directly_certifiable_plain:
                        uncal_reason = (
                            "LEGACY_DERIVED_INDEPENDENT_EVIDENCE_INSUFFICIENT"
                        )
                    else:
                        uncal_reason = "STRICT_READBACK_OR_UPSTREAM_UNVERIFIED"
                else:
                    uncal_reason = None
                derived_status[module] = {
                    "calibrated_complete_scopes": newly_calibrated,
                    "verified_scopes": sum(
                        row["completeness_status"] == "COMPLETE"
                        for row in refreshed_mod.values()
                    ),
                    "stale_scopes": sum(
                        row["completeness_status"] == "STALE"
                        for row in refreshed_mod.values()
                    ),
                    "incomplete_scopes": sum(
                        row["completeness_status"] == "INCOMPLETE"
                        for row in refreshed_mod.values()
                    ),
                    "not_due_scopes": sum(
                        row["completeness_status"] == "NOT_DUE"
                        for row in refreshed_mod.values()
                    ),
                    "uncalibrated_sessions": uncalibrated,
                    "uncalibrated_reason": uncal_reason,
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
    cutoff: date | None = None,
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
        # S08：同时核验 PG 中尚未完成历史对账/换基（RECONCILE_REQUIRED）的官方因子，
        # 防止小额除权（<=0.005 / <=0.0001）或同日因子修订在换基前中断时被旧断口阈值误标 CLEAN。
        from stock_a.application.baostock_local_qfq import (
            detect_factor_driven_rebase_candidates_in_cursor,
            resolve_valid_init_left_boundary_pairs_in_cursor,
        )
        from stock_a.storage.postgres import baostock_adjust_factors as factor_pg

        unreconciled_series = (
            factor_pg.read_unreconciled_adjust_factor_series_in_cursor(cursor)
        )
        unverified_factor_syms: dict[str, list[str]] = {}
        if unreconciled_series:
            factor_reconcile_report: dict[str, dict[str, Any]] = {}
            reconcile_through = (
                max(ordered[-1], cutoff)
                if (type(cutoff) is date and cutoff >= ordered[-1])
                else ordered[-1]
            )
            factor_diff_events = detect_factor_driven_rebase_candidates_in_cursor(
                cursor,
                factor_series_by_symbol=unreconciled_series,
                through_session=reconcile_through,
                reconcile_report_out=factor_reconcile_report,
            )
            ordered_set = set(ordered)
            for f_sym, f_days in factor_diff_events.items():
                matched_days = {d for d in f_days if d in ordered_set}
                if not matched_days:
                    matched_days = {ordered[-1]}
                merged_ev = set(events_by_sym.get(f_sym, ())) | matched_days
                events_by_sym[f_sym] = tuple(sorted(merged_ev))
            for f_sym, rep in factor_reconcile_report.items():
                if (
                    f_sym not in factor_diff_events
                    and rep.get("status") == "UNVERIFIED"
                ):
                    unverified_factor_syms[f_sym] = list(rep.get("reasons") or ())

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
            """WITH qfq_expected AS (
                   SELECT q.session_date, upper(r.source_code) AS source_symbol
                   FROM stock.source_session_completeness q
                   JOIN stock.source_session_completeness raw
                     ON raw.source_domain='BAOSTOCK_RAW'
                    AND raw.session_date=q.session_date
                    AND raw.completeness_status='COMPLETE'
                    AND raw.input_through_session IS NOT NULL
                    AND raw.scope_capture_id IS NOT NULL
                   JOIN stock.source_capture_requests r ON r.capture_id=q.scope_capture_id
                     AND r.adjustment_flag='2'
                     AND q.session_date BETWEEN r.eligible_start_session AND r.eligible_end_session
                   WHERE q.source_domain='BAOSTOCK_QFQ'
                     AND q.completeness_status='COMPLETE'
                     AND q.input_through_session IS NOT NULL
                     AND q.scope_capture_id IS NOT NULL
                     AND q.session_date=ANY(%s::date[])
               ), raw_expected AS (
                   SELECT raw.session_date, upper(r.source_code) AS source_symbol
                   FROM stock.source_session_completeness raw
                   JOIN stock.source_session_completeness q
                     ON q.source_domain='BAOSTOCK_QFQ'
                    AND q.session_date=raw.session_date
                    AND q.completeness_status='COMPLETE'
                    AND q.input_through_session IS NOT NULL
                    AND q.scope_capture_id IS NOT NULL
                   JOIN stock.source_capture_requests r ON r.capture_id=raw.scope_capture_id
                     AND r.adjustment_flag='3'
                     AND raw.session_date BETWEEN r.eligible_start_session AND r.eligible_end_session
                   WHERE raw.source_domain='BAOSTOCK_RAW'
                     AND raw.completeness_status='COMPLETE'
                     AND raw.input_through_session IS NOT NULL
                     AND raw.scope_capture_id IS NOT NULL
                     AND raw.session_date=ANY(%s::date[])
               ), scope_set_mismatch AS (
                   SELECT session_date
                   FROM (
                       SELECT session_date, source_symbol FROM qfq_expected
                       EXCEPT
                       SELECT session_date, source_symbol FROM raw_expected
                       UNION
                       SELECT session_date, source_symbol FROM raw_expected
                       EXCEPT
                       SELECT session_date, source_symbol FROM qfq_expected
                   ) diff
                   GROUP BY session_date
               ), expected AS (
                   SELECT qe.session_date, qe.source_symbol
                   FROM qfq_expected qe
                   WHERE NOT EXISTS (
                       SELECT 1 FROM scope_set_mismatch sm
                       WHERE sm.session_date = qe.session_date
                   )
               ), checks AS (
                   SELECT e.session_date,
                       e.source_symbol,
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
                          )
                      ),
                      array_agg(source_symbol) FILTER (
                          WHERE NOT suspended
                            AND missing_prev
                            AND NOT first_bar
                            AND NOT init_left_boundary
                      ),
                      array_agg(source_symbol) FILTER (
                          WHERE NOT suspended
                            AND missing_prev
                            AND NOT first_bar
                            AND NOT init_left_boundary
                            AND NOT unknown_ipo
                            AND NOT (missing_values AND NOT first_bar)
                      )
               FROM checks GROUP BY session_date""",
            (ordered, ordered, min_stored_day, min_stored_day),
        )
        check_rows = cursor.fetchall()
        left_boundary_candidates: list[tuple[date, str]] = []
        if min_stored_day is not None:
            for row in check_rows:
                day = row[0]
                mp_syms = row[6] or ()
                if type(day) is date and day > min_stored_day and mp_syms:
                    for sym in mp_syms:
                        if sym:
                            left_boundary_candidates.append((day, str(sym).upper()))
        valid_left_boundary_pairs = (
            resolve_valid_init_left_boundary_pairs_in_cursor(
                cursor,
                min_stored_day=min_stored_day,
                candidates=left_boundary_candidates,
            )
            if left_boundary_candidates
            else set()
        )
        counts_by_day = {}
        unverified_cnt_by_day = {}
        for (
            day,
            expected,
            missing_values,
            _missing_prev_raw,
            unknown_ipo,
            other_unverified,
            mp_syms_raw,
            mp_only_syms_raw,
        ) in check_rows:
            counts_by_day[day] = expected
            mp_syms = [str(s).upper() for s in (mp_syms_raw or ()) if s]
            mp_only_syms = [str(s).upper() for s in (mp_only_syms_raw or ()) if s]
            unresolved_mp = [
                s for s in mp_syms if (day, s) not in valid_left_boundary_pairs
            ]
            unresolved_mp_only = [
                s for s in mp_only_syms if (day, s) not in valid_left_boundary_pairs
            ]
            unverified_cnt_by_day[day] = int(other_unverified or 0) + len(
                unresolved_mp_only
            )
            if missing_values:
                missing_preclose_days.add(day)
            if unresolved_mp:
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
                or (d == ordered[-1] and bool(unverified_factor_syms))
            ):
                if d == ordered[-1] and unverified_factor_syms:
                    unverified_cnt_by_day[d] = int(
                        unverified_cnt_by_day.get(d, 0)
                    ) + len(unverified_factor_syms)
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
        "unverified_factor_symbols": unverified_factor_syms,
    }
