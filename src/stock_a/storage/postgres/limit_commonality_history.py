"""涨停历史研究前置 D0/D1 信号双分母对照子模块（R2 §16.3，独立职责拆离自 limit_commonality.py）。

职责边界：
1. 统计「前日正式前置信号总体 → 当日同域可评估涨停发生率 / 非涨停对照」；
2. 严格复用 limit_eligibility.py 同域可评估资格（选定名录、合法上市段、非BJ/三板别、RAW 非ST、同 RAW capture 唯一限价行）；
3. 严格按现役生产合同核验前日完整规则覆盖与同坐标 QFQ capture：
   - D0 四场景：LAUNCH_CONFIRM / RECOVERY_TURN 归属 FOCUS_FORMAL，STRONG_PULLBACK / TREND_CONTINUE 归属 D2_LIFECYCLE；
     缺任一必需场景或缺前日合法 QFQ capture 时绝不判全负；
   - D1 结构：按 producer_version 动态对齐现役合同类型集合（R5=10 / R4=7 / R3=5），绝不硬写死常数或以单条负记录冒充全负；
4. 全市场未涨停对照路径结局缺同域事实保持 NOT_COMPUTED，主题筛选保持 NOT_COMPUTED。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from typing import Any

from stock_a.research.limit_commonality import (
    COMMONALITY_BOARD_KINDS,
    compute_board_commonality_metrics,
    fraction_to_float,
)

_CHINA_TIME = timezone(timedelta(hours=8))

LIMIT_HISTORY_GROUP_BYS = frozenset(
    {
        "all",
        "board",
        "streak",
        "structure",
        "board_resonance",
        "one_word",
        "early",
        "catalyst",
        "industry_evidence",
        "post_event_behavior",
        "financial",
        "market",
        "risk",
        "industry",
        "commonality_intensity",
        "participation_kind",
    }
)


def read_limit_history_prior_signal_comparison_in_cursor(
    cursor: Any,
    *,
    window_sessions: Sequence[date],
    all_sessions: Sequence[date],
    as_of: date | None = None,
    saved_before: datetime | None = None,
    board_kind: str | None = None,
    board_native_id: str | None = None,
    theme_id: int | None = None,
) -> dict[str, Any]:
    """落实 R2 §16.3 前置 D0/D1 信号双分母对照：统计「前置信号总体 → 次日可评估涨停发生率 / 非涨停对照」。"""
    from .limit_commonality import resolve_r03_board_snapshots_batch_in_cursor

    signal_definition = (
        "PRIOR_D0_4SCENARIO_READY_OR_D1_NEW_STRUCTURE"
        "（前日 D0 四场景正式准入 READY[FOCUS_FORMAL+D2_LIFECYCLE] 或 D1 当日新生结构锚；"
        "仅前日同坐标 QFQ capture 存在、全部所选模块 COMPLETE 且全部必需场景/版本结构类型完整覆盖并可证未命中时计入无信号对照，"
        "缺任一必需规则或前日 capture 均单列 UNKNOWN）"
    )
    empty_payload: dict[str, Any] = {
        "status": "NOT_COMPUTED",
        "reason": None,
        "signal_definition": signal_definition,
        "denominator_note": "分母1=前日前置信号总体中当日同域可评估样本（排除ST/BJ/停牌/无制度/名录外）；与分母2（已涨停样本内前置占比）严格分离；后验非严格PIT。",
        "non_limit_up_path_status": "NOT_COMPUTED",
        "non_limit_up_path_reason": "NO_SAME_DOMAIN_NON_LIMIT_OUTCOME_FACT",
        "board_filter_pit_note": None,
        "evaluated_sessions": 0,
        "both_modules_complete_sessions": 0,
        "window_sessions": len(window_sessions),
        "prior_signal_assessable_total": None,
        "prior_signal_limit_up_count": None,
        "prior_signal_non_limit_up_count": None,
        "prior_signal_limit_up_rate": None,
        "non_signal_assessable_total": None,
        "non_signal_limit_up_count": None,
        "non_signal_limit_up_rate": None,
        "unknown_signal_assessable_total": None,
        "unknown_signal_limit_up_count": None,
        "limit_fact_conflict_count": 0,
    }
    if saved_before is not None:
        return {
            **empty_payload,
            "reason": "AS_SAVED_PRIOR_SIGNAL_CONTROL_UNAVAILABLE",
            "denominator_note": "前置信号总体→次日涨停发生率需完整历史对照，AS_SAVED 视角缺可靠可见证据保持 NOT_COMPUTED。",
        }
    if theme_id is not None:
        return {
            **empty_payload,
            "reason": "THEME_FILTER_CONTROL_UNIVERSE_UNAVAILABLE",
            "denominator_note": "已指定产业主题筛选：主题关系无法构造可证的当日历史完整总体与负样本，对照保持 NOT_COMPUTED，不用全市场或当前主题成员冒充同域。",
        }
    session_idx = {d: i for i, d in enumerate(all_sessions)}
    pairs: list[tuple[date, date]] = []
    for d in window_sessions:
        idx = session_idx.get(d)
        if idx is not None and idx > 0:
            pairs.append((d, all_sessions[idx - 1]))
    if not pairs:
        return {
            **empty_payload,
            "reason": "NO_ADJACENT_PRIOR_SESSION_IN_WINDOW",
        }

    cutoff_day = as_of or max(window_sessions)
    board_filter_active = bool(
        board_kind in COMMONALITY_BOARD_KINDS and board_native_id
    )
    day_list = [p[0] for p in pairs]
    prev_list = [p[1] for p in pairs]
    snap_by_day: dict[date, int] = {}
    board_pit_note: str | None = None
    if board_filter_active:
        snaps_map = resolve_r03_board_snapshots_batch_in_cursor(
            cursor, sessions=day_list
        )
        for d in day_list:
            sid = snaps_map.get(d, {}).get(str(board_kind))
            if sid is not None:
                snap_by_day[d] = sid
        if not snap_by_day:
            return {
                **empty_payload,
                "reason": "BOARD_BINDING_MISSING_IN_WINDOW",
                "denominator_note": "选中板块在历史窗口内缺少合法 R03 目标日绑定快照，无法构造同域前置信号对照。",
            }
        board_pit_note = f"NON_PIT_TDX_TARGET_DAY_BINDING（窗口内已绑定 {len(snap_by_day)}/{len(window_sessions)} 官方会话）"
        pairs = [(d, p) for d, p in pairs if d in snap_by_day]
        day_list = [p[0] for p in pairs]
        prev_list = [p[1] for p in pairs]

    board_join_sql = (
        """
        JOIN stock.tdx_sector_catalog tc
          ON tc.snapshot_id = vd.snap_id
         AND tc.board_kind = %s
         AND tc.board_native_id = %s
        JOIN stock.tdx_sector_members tm
          ON tm.catalog_id = tc.id
         AND tm.source_symbol = dir.source_symbol
        """
        if board_filter_active
        else ""
    )
    snap_array = [snap_by_day.get(d) for d in day_list]
    sql_params: list[Any] = [day_list, prev_list, snap_array, cutoff_day]
    if board_filter_active:
        sql_params.extend([board_kind, board_native_id])

    cursor.execute(
        f"""
        WITH pairs AS (
            SELECT * FROM unnest(%s::date[], %s::date[], %s::bigint[])
                AS p(trade_date, prev_session, snap_id)
        ), bounds AS (
            SELECT %s::date AS cutoff_day
        ), valid_days AS (
            SELECT p.trade_date, p.prev_session, p.snap_id,
                   cov.directory_capture_id, cov.stock_basic_capture_id,
                   EXISTS (
                       SELECT 1 FROM stock.module_session_completeness mc
                       WHERE mc.module_code = 'FOCUS_FORMAL'
                         AND mc.scope_key = 'DEFAULT'
                         AND mc.target_session = p.prev_session
                         AND mc.completeness_status = 'COMPLETE'
                   ) AS d0_launch_rec_complete,
                   EXISTS (
                       SELECT 1 FROM stock.module_session_completeness mc
                       WHERE mc.module_code = 'D2_LIFECYCLE'
                         AND mc.scope_key = 'DEFAULT'
                         AND mc.target_session = p.prev_session
                         AND mc.completeness_status = 'COMPLETE'
                   ) AS d0_pb_cont_complete,
                   EXISTS (
                       SELECT 1 FROM stock.module_session_completeness mc
                       WHERE mc.module_code = 'D1'
                         AND mc.scope_key = 'DEFAULT'
                         AND mc.target_session = p.prev_session
                         AND mc.completeness_status = 'COMPLETE'
                   ) AS d1_mod_complete
            FROM pairs p
            JOIN stock.limit_research_coverage_day cov
              ON cov.trade_date = p.trade_date
             AND NOT cov.needs_refresh
             AND cov.assessment_status = 'COMPLETE'
             AND cov.directory_capture_id IS NOT NULL
             AND cov.stock_basic_capture_id IS NOT NULL
            WHERE EXISTS (
                SELECT 1 FROM stock.module_session_completeness mc
                WHERE mc.module_code IN ('FOCUS_FORMAL', 'D2_LIFECYCLE', 'D1')
                  AND mc.scope_key = 'DEFAULT'
                  AND mc.target_session = p.prev_session
                  AND mc.completeness_status = 'COMPLETE'
            )
        ), raw_assessable_candidates AS (
            -- 严格复刻 limit_eligibility.py 同域资格门禁；先聚合检测同一 (trade_date, source_symbol) 冲突限价行，绝不静默 DISTINCT 掩盖
            SELECT vd.trade_date, vd.prev_session,
                   vd.d0_launch_rec_complete, vd.d0_pb_cont_complete, vd.d1_mod_complete,
                   dir.source_symbol, b.ipo_date AS listing_start,
                   COUNT(*) AS fact_row_cnt,
                   COUNT(DISTINCT l.close_limit_up) AS distinct_flag_cnt,
                   MIN(l.close_limit_up) AS close_limit_up
            FROM valid_days vd
            CROSS JOIN bounds bd
            JOIN stock.source_baostock_session_directory dir
              ON dir.session_date = vd.trade_date
             AND dir.source_capture_id = vd.directory_capture_id
            JOIN stock.source_captures dir_cap
              ON dir_cap.capture_id = dir.source_capture_id
             AND dir_cap.provider = 'BAOSTOCK'
             AND dir_cap.range_end_session <= bd.cutoff_day
            {board_join_sql}
            JOIN stock.source_baostock_stock_basic b
              ON b.source_capture_id = vd.stock_basic_capture_id
             AND b.source_symbol = dir.source_symbol
             AND b.field_quality = 'OBSERVED'
             AND b.security_type = 'STOCK'
             AND b.market IN ('SH', 'SZ')
             AND LEFT(dir.source_symbol, 3) <> 'BJ.'
             AND b.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
             AND b.board = dir.board
             AND b.ipo_date IS NOT NULL
             AND b.ipo_date <= vd.trade_date
             AND (b.out_date IS NULL OR b.out_date > vd.trade_date)
            JOIN stock.source_captures basic_cap
              ON basic_cap.capture_id = b.source_capture_id
             AND basic_cap.provider = 'BAOSTOCK'
             AND basic_cap.range_end_session <= bd.cutoff_day
            JOIN stock.source_raw_daily raw
              ON raw.session_date = vd.trade_date
             AND raw.source_symbol = dir.source_symbol
             AND raw.board = dir.board
             AND raw.raw_is_st_quality = 'OBSERVED'
             AND raw.raw_is_st_value = '0'
            JOIN stock.source_captures raw_cap
              ON raw_cap.capture_id = raw.raw_source_capture_id
             AND raw_cap.provider = 'BAOSTOCK'
             AND raw_cap.range_end_session <= bd.cutoff_day
            JOIN stock.source_price_limit_day_facts l
              ON l.target_session = vd.trade_date
             AND l.source_symbol = raw.source_symbol
             AND l.source_capture_id = raw.raw_source_capture_id
             AND l.limit_status = 'ASSESSABLE'
             AND l.close_limit_up IN ('TRUE', 'FALSE')
             AND (
                 l.close_limit_up = 'FALSE'
                 OR (
                     raw.raw_close_quality = 'OBSERVED'
                     AND raw.raw_close IS NOT NULL
                     AND raw.raw_close > 0
                     AND l.upper_limit IS NOT NULL
                     AND l.upper_limit > 0
                 )
             )
            GROUP BY vd.trade_date, vd.prev_session,
                     vd.d0_launch_rec_complete, vd.d0_pb_cont_complete, vd.d1_mod_complete,
                     dir.source_symbol, b.ipo_date
        ), assessable_next AS (
            SELECT trade_date, prev_session,
                   d0_launch_rec_complete, d0_pb_cont_complete, d1_mod_complete,
                   source_symbol, listing_start, close_limit_up
            FROM raw_assessable_candidates
            WHERE fact_row_cnt = 1 AND distinct_flag_cnt = 1
        ), evaluated AS (
            SELECT a.trade_date, a.source_symbol, a.close_limit_up,
                   (a.d0_launch_rec_complete AND a.d0_pb_cont_complete) AS d0_all_complete,
                   a.d1_mod_complete,
                   CASE
                       WHEN prev_qfq_cap.capture_id IS NULL
                         OR a.prev_session < a.listing_start THEN 'UNKNOWN'
                       WHEN d0_agg.pos_cnt > 0 THEN 'POSITIVE'
                       WHEN a.d0_launch_rec_complete
                        AND a.d0_pb_cont_complete
                        AND d0_agg.distinct_scenarios = 4
                        AND d0_agg.unk_cnt = 0 THEN 'NEGATIVE'
                       ELSE 'UNKNOWN'
                   END AS d0_state,
                   CASE
                       WHEN NOT a.d1_mod_complete
                         OR prev_qfq_cap.capture_id IS NULL
                         OR a.prev_session < a.listing_start THEN 'UNKNOWN'
                       WHEN d1_agg.pos_cnt > 0 THEN 'POSITIVE'
                       WHEN d1_agg.version_cnt = 1
                        AND d1_agg.expected_type_cnt > 0
                        AND d1_agg.distinct_types = d1_agg.expected_type_cnt
                        AND d1_agg.unk_cnt = 0 THEN 'NEGATIVE'
                       ELSE 'UNKNOWN'
                   END AS d1_state
            FROM assessable_next a
            CROSS JOIN bounds bd
            LEFT JOIN stock.source_raw_daily prev_raw
              ON prev_raw.session_date = a.prev_session
             AND prev_raw.source_symbol = a.source_symbol
            LEFT JOIN stock.source_captures prev_qfq_cap
              ON prev_qfq_cap.capture_id = prev_raw.qfq_source_capture_id
             AND prev_qfq_cap.provider = 'BAOSTOCK'
             AND prev_qfq_cap.range_end_session <= bd.cutoff_day
            LEFT JOIN LATERAL (
                SELECT COUNT(DISTINCT d0.scenario) FILTER (
                           WHERE d0.scenario IN (
                               'LAUNCH_CONFIRM', 'RECOVERY_TURN',
                               'STRONG_PULLBACK', 'TREND_CONTINUE'
                           )
                       ) AS distinct_scenarios,
                       COUNT(*) FILTER (
                           WHERE d0.raw_state = 'TRUE'
                             AND d0.admission_status = 'READY'
                             AND (
                                 (d0.scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN') AND a.d0_launch_rec_complete)
                                 OR (d0.scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE') AND a.d0_pb_cont_complete)
                             )
                       ) AS pos_cnt,
                       COUNT(*) FILTER (
                           WHERE d0.raw_state = 'UNKNOWN'
                              OR d0.admission_status = 'NOT_READY'
                       ) AS unk_cnt
                FROM stock.source_d0_formal_admission_day_facts d0
                WHERE prev_qfq_cap.capture_id IS NOT NULL
                  AND a.prev_session >= a.listing_start
                  AND d0.target_session = a.prev_session
                  AND d0.source_symbol = a.source_symbol
                  AND d0.price_coordinate = 'FORWARD_ADJUSTED'
                  AND d0.source_capture_id = prev_qfq_cap.capture_id
                  AND d0.history_window_start >= a.listing_start
                  AND d0.scenario IN (
                      'LAUNCH_CONFIRM', 'RECOVERY_TURN',
                      'STRONG_PULLBACK', 'TREND_CONTINUE'
                  )
            ) d0_agg ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(DISTINCT d1.producer_version) AS version_cnt,
                       CASE MAX(d1.producer_version)
                           WHEN 'STOCK_A_D1_BAOSTOCK_QFQ_R5' THEN 10
                           WHEN 'STOCK_A_D1_BAOSTOCK_QFQ_R4' THEN 7
                           WHEN 'STOCK_A_D1_BAOSTOCK_QFQ_R3' THEN 5
                           ELSE 0
                       END AS expected_type_cnt,
                       COUNT(DISTINCT d1.structure_type) FILTER (
                           WHERE (
                               d1.producer_version = 'STOCK_A_D1_BAOSTOCK_QFQ_R5'
                               AND d1.structure_type IN (
                                   'PIVOT_LOW', 'PIVOT_HIGH', 'RANGE_FLOOR', 'RANGE_CEILING', 'GAP_ZONE',
                                   'IMPULSE_BODY', 'IMPULSE_LOW', 'BREAKOUT_PLATFORM', 'DYNAMIC_MA5', 'DYNAMIC_MA20'
                               )
                           ) OR (
                               d1.producer_version = 'STOCK_A_D1_BAOSTOCK_QFQ_R4'
                               AND d1.structure_type IN (
                                   'PIVOT_LOW', 'PIVOT_HIGH', 'RANGE_FLOOR', 'RANGE_CEILING', 'GAP_ZONE',
                                   'IMPULSE_BODY', 'IMPULSE_LOW'
                               )
                           ) OR (
                               d1.producer_version = 'STOCK_A_D1_BAOSTOCK_QFQ_R3'
                               AND d1.structure_type IN (
                                   'PIVOT_LOW', 'PIVOT_HIGH', 'RANGE_FLOOR', 'RANGE_CEILING', 'GAP_ZONE'
                               )
                           )
                       ) AS distinct_types,
                       COUNT(*) FILTER (
                           WHERE d1.generation_state = 'GENERATED'
                             AND d1.anchor_created_session = a.prev_session
                       ) AS pos_cnt,
                       COUNT(*) FILTER (
                           WHERE d1.generation_state = 'UNKNOWN'
                       ) AS unk_cnt
                FROM stock.source_d1_structure_day_facts d1
                WHERE a.d1_mod_complete
                  AND prev_qfq_cap.capture_id IS NOT NULL
                  AND a.prev_session >= a.listing_start
                  AND d1.target_session = a.prev_session
                  AND d1.source_symbol = a.source_symbol
                  AND d1.price_coordinate = 'FORWARD_ADJUSTED'
                  AND d1.target_capture_id = prev_qfq_cap.capture_id
                  AND d1.history_window_start >= a.listing_start
            ) d1_agg ON TRUE
        ), classified AS (
            SELECT trade_date, close_limit_up, d0_all_complete, d1_mod_complete,
                   CASE
                       WHEN d0_state = 'POSITIVE' OR d1_state = 'POSITIVE' THEN 'POSITIVE'
                       WHEN d0_state = 'NEGATIVE' AND d1_state = 'NEGATIVE' THEN 'NEGATIVE'
                       ELSE 'UNKNOWN'
                   END AS prior_signal_state
            FROM evaluated
        )
        SELECT (SELECT COUNT(*) FROM valid_days) AS valid_day_cnt,
               (SELECT COUNT(*) FROM valid_days WHERE d0_launch_rec_complete AND d0_pb_cont_complete AND d1_mod_complete) AS valid_both_mod_cnt,
               (SELECT COUNT(*) FROM raw_assessable_candidates WHERE fact_row_cnt > 1 OR distinct_flag_cnt > 1) AS conflict_cnt,
               COUNT(DISTINCT trade_date) AS evaluated_sessions,
               COUNT(DISTINCT trade_date) FILTER (WHERE d0_all_complete AND d1_mod_complete) AS both_mod_sessions,
               COUNT(*) FILTER (WHERE prior_signal_state = 'POSITIVE') AS sig_total,
               COUNT(*) FILTER (WHERE prior_signal_state = 'POSITIVE' AND close_limit_up = 'TRUE') AS sig_up,
               COUNT(*) FILTER (WHERE prior_signal_state = 'POSITIVE' AND close_limit_up = 'FALSE') AS sig_non_up,
               COUNT(*) FILTER (WHERE prior_signal_state = 'NEGATIVE') AS nonsig_total,
               COUNT(*) FILTER (WHERE prior_signal_state = 'NEGATIVE' AND close_limit_up = 'TRUE') AS nonsig_up,
               COUNT(*) FILTER (WHERE prior_signal_state = 'UNKNOWN') AS unk_total,
               COUNT(*) FILTER (WHERE prior_signal_state = 'UNKNOWN' AND close_limit_up = 'TRUE') AS unk_up
        FROM classified
        """,
        tuple(sql_params),
    )
    row = cursor.fetchone()
    valid_day_cnt = int(row[0] or 0) if row else 0
    valid_both_mod_cnt = int(row[1] or 0) if row else 0
    conflict_cnt = int(row[2] or 0) if row else 0
    eval_days = int(row[3] or 0) if row else 0
    if valid_day_cnt == 0:
        return {
            **empty_payload,
            "reason": "NO_VALID_ASSESSABLE_SESSIONS_WITH_PRIOR_MODULES",
            "board_filter_pit_note": board_pit_note,
            "limit_fact_conflict_count": conflict_cnt,
            "denominator_note": "窗口内缺少同时具备合法覆盖与前日已完成 FOCUS_FORMAL/D2_LIFECYCLE/D1 信号的交易日。",
        }
    if eval_days == 0 and conflict_cnt == 0:
        return {
            **empty_payload,
            "status": "EMPTY",
            "reason": "ZERO_ASSESSABLE_MEMBERS_IN_VALID_SESSIONS",
            "board_filter_pit_note": board_pit_note,
            "evaluated_sessions": valid_day_cnt,
            "both_modules_complete_sessions": valid_both_mod_cnt,
            "prior_signal_assessable_total": 0,
            "prior_signal_limit_up_count": 0,
            "prior_signal_non_limit_up_count": 0,
            "non_signal_assessable_total": 0,
            "non_signal_limit_up_count": 0,
            "unknown_signal_assessable_total": 0,
            "unknown_signal_limit_up_count": 0,
            "limit_fact_conflict_count": 0,
            "denominator_note": "窗口内具备合法完成日与绑定，但所选范围内无符合资格的可评估成员（合法零成员，与未评估日区分）。",
        }
    sig_total = int(row[5] or 0)
    sig_up = int(row[6] or 0)
    sig_non_up = int(row[7] or 0)
    nonsig_total = int(row[8] or 0)
    nonsig_up = int(row[9] or 0)
    unk_total = int(row[10] or 0)
    unk_up = int(row[11] or 0)
    full_coverage = (
        valid_day_cnt == len(window_sessions)
        and valid_both_mod_cnt == len(window_sessions)
        and unk_total == 0
        and conflict_cnt == 0
    )
    return {
        "status": "AVAILABLE" if full_coverage else "PARTIAL",
        "reason": "LIMIT_FACT_CONFLICT_EXCLUDED" if conflict_cnt > 0 else None,
        "signal_definition": signal_definition,
        "denominator_note": (
            "分母1=前日 D0 四场景(FOCUS_FORMAL+D2_LIFECYCLE)与 D1 前置信号总体中当日同域可评估样本数（排除ST/BJ/停牌/无制度/名录外/冲突限价行）；"
            "仅前日合法 QFQ capture 存在、全部模块 COMPLETE 且四场景与版本约定全部 D1 类型均完整覆盖并可证未命中时进入无信号对照，"
            "其余单列 UNKNOWN；与分母2（已涨停样本内前置占比）严格分离；后验非严格PIT，仅市场路径观察非策略收益。"
        ),
        "non_limit_up_path_status": "NOT_COMPUTED",
        "non_limit_up_path_reason": "NO_SAME_DOMAIN_NON_LIMIT_OUTCOME_FACT",
        "board_filter_pit_note": board_pit_note,
        "evaluated_sessions": valid_day_cnt,
        "both_modules_complete_sessions": valid_both_mod_cnt,
        "window_sessions": len(window_sessions),
        "prior_signal_assessable_total": sig_total,
        "prior_signal_limit_up_count": sig_up,
        "prior_signal_non_limit_up_count": sig_non_up,
        "prior_signal_limit_up_rate": fraction_to_float(Fraction(sig_up, sig_total))
        if sig_total > 0
        else None,
        "non_signal_assessable_total": nonsig_total,
        "non_signal_limit_up_count": nonsig_up,
        "non_signal_limit_up_rate": fraction_to_float(Fraction(nonsig_up, nonsig_total))
        if nonsig_total > 0
        else None,
        "unknown_signal_assessable_total": unk_total,
        "unknown_signal_limit_up_count": unk_up,
        "limit_fact_conflict_count": conflict_cnt,
    }


def _load_selected_board_intensity_groups_in_cursor(
    cursor: Any,
    *,
    window_sessions: Sequence[date],
    board_kind: str,
    board_native_id: str,
    saved_before: datetime | None,
) -> tuple[dict[date, str], dict[str, Any]]:
    """批量复用现役窄表与精确纯核计算选定板块逐日制度超额分组（零 N+1，绝不借用其他板块计数）。"""
    from .limit_commonality import (
        _fetch_commonality_rows_by_day_board,
        commonality_schema_ready_in_cursor,
    )

    meta: dict[str, Any] = {
        "mode": "SELECTED_BOARD_EXACT",
        "board_kind": board_kind,
        "board_native_id": board_native_id,
        "window_sessions": len(window_sessions),
        "available_sessions": 0,
        "excess_min": None,
        "excess_max": None,
        "schema_ready": False,
    }
    if not window_sessions:
        return {}, meta
    if not commonality_schema_ready_in_cursor(cursor):
        return {}, meta
    meta["schema_ready"] = True

    rows_by_day_board, _, _, _ = _fetch_commonality_rows_by_day_board(
        cursor,
        sessions=window_sessions,
        board_kind=board_kind,
        board_native_id=board_native_id,
        clock=saved_before,
    )
    if not rows_by_day_board:
        return {}, meta

    cursor.execute(
        """
        SELECT d.trade_date, d.assessment_status, b.board, b.assessable, b.close_limit_up
        FROM stock.limit_research_coverage_day d
        LEFT JOIN stock.limit_research_coverage_board_day b
          ON b.trade_date = d.trade_date
        WHERE d.trade_date = ANY(%s::date[])
          AND NOT d.needs_refresh
          AND (%s::timestamptz IS NULL OR d.computed_at < %s)
        """,
        (list(window_sessions), saved_before, saved_before),
    )
    day_status_map: dict[date, str] = {}
    market_cov_by_day: dict[date, dict[str, dict[str, Any]]] = {}
    for trade_day, day_status, board, assessable, close_up in cursor.fetchall():
        day_status_map[trade_day] = str(day_status or "")
        if board is not None:
            market_cov_by_day.setdefault(trade_day, {})[str(board)] = {
                "assessable": assessable,
                "close_limit_up": close_up,
            }

    labels: dict[date, str] = {}
    excess_vals: list[float] = []
    for day in window_sessions:
        buckets = rows_by_day_board.get((day, board_kind, board_native_id))
        if not buckets:
            continue
        metrics = compute_board_commonality_metrics(
            bucket_rows=buckets,
            market_board_coverage=market_cov_by_day.get(day),
            market_day_status=day_status_map.get(day),
        )
        excess = metrics.get("excess")
        if (
            metrics.get("denominator_complete")
            and metrics.get("reconciliation_ok")
            and excess is not None
        ):
            if excess > 0:
                labels[day] = "GROUP_EXCESS_POSITIVE"
            elif excess == 0:
                labels[day] = "GROUP_EXCESS_ZERO"
            else:
                labels[day] = "GROUP_EXCESS_NEGATIVE"
            ev_float = fraction_to_float(excess)
            if ev_float is not None:
                excess_vals.append(ev_float)
    meta["available_sessions"] = len(labels)
    if excess_vals:
        meta["excess_min"] = min(excess_vals)
        meta["excess_max"] = max(excess_vals)
    return labels, meta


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
    research_date: date | None = None,
    sample_group: str | None = None,
    board_kind: str | None = None,
    board_native_id: str | None = None,
    theme_id: int | None = None,
    offset: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """历史联合研究只读入口（M08-01/02/03：同组聚集/参与、同域对照、事件与去重公司双口径、统一研究时钟）。"""
    from .catalysts import _T0_DISPOSITION_VALID, _T0_EFFECTIVE_GRADE
    from .formal_cohort import FORMAL_STOCK_RULES
    from .limit_commonality import (
        commonality_schema_ready_in_cursor,
        resolve_r03_board_snapshots_batch_in_cursor,
    )
    from .limit_commonality_theme import VERIFIED_RELATION_STRICT_COND
    from .source_raw import _transaction

    if group_by not in LIMIT_HISTORY_GROUP_BYS:
        raise ValueError(f"不支持的历史研究分组视角: {group_by}")
    if (board_kind is None) != (board_native_id is None):
        raise ValueError(
            "按板块筛选历史研究时须同时指定 board_kind 与 board_native_id。"
        )
    if board_kind is not None and board_kind not in COMMONALITY_BOARD_KINDS:
        raise ValueError("历史研究板块筛选类型仅支持 INDUSTRY / CONCEPT。")

    window = tuple(day for day in sessions if start <= day <= end)
    due_by_birth = {
        birth: due
        for index, birth in enumerate(sessions)
        if start <= birth <= end
        and index + horizon < len(sessions)
        and (due := sessions[index + horizon]) <= as_of
    }
    board_filter_active = bool(board_kind and board_native_id)
    theme_filter_active = theme_id is not None

    # M08-03：明确市场结果截止 as_of 与研究证据截止 research_date 两个维度，消除 RETROSPECTIVE 下暗用未来核证的错位
    effective_research_date = (
        as_of
        if view == "AS_SAVED"
        else (research_date if research_date is not None else as_of)
    )
    if effective_research_date < as_of and view == "RETROSPECTIVE":
        effective_research_date = as_of
    saved_before = (
        datetime.combine(as_of + timedelta(days=1), time.min, tzinfo=_CHINA_TIME)
        if view == "AS_SAVED"
        else None
    )
    evidence_clock_deadline = (
        saved_before
        if saved_before is not None
        else datetime.combine(
            effective_research_date + timedelta(days=1), time.min, tzinfo=_CHINA_TIME
        )
    )
    evidence_clock_end = (
        datetime.combine(as_of, time(23, 59, 59, 999999), tzinfo=_CHINA_TIME)
        if saved_before is not None
        else datetime.combine(
            effective_research_date, time(23, 59, 59, 999999), tzinfo=_CHINA_TIME
        )
    )
    evidence_clock_mode = (
        "AS_SAVED_VISIBLE_BEFORE_CUTOFF"
        if saved_before is not None
        else (
            "RETROSPECTIVE_CURRENT_NON_PIT"
            if effective_research_date > as_of
            else "RETROSPECTIVE_AS_OF_CLOCK_NON_PIT"
        )
    )

    verified_rel_filter_sql = VERIFIED_RELATION_STRICT_COND.replace(
        "%(clock)s", "bounds.evidence_clock_end"
    )
    verified_rel_t0_sql = VERIFIED_RELATION_STRICT_COND.replace(
        "%(clock)s", "ind_clock.t0_clock"
    )
    verified_rel_retro_sql = VERIFIED_RELATION_STRICT_COND.replace(
        "%(clock)s", "bounds.evidence_clock_end"
    )

    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        board_clock = (
            saved_before - timedelta(microseconds=1)
            if saved_before is not None
            else None
        )
        commonality_ready = False
        selected_board_intensity_map: dict[date, str] = {}
        market_comm_days: list[date] = []
        market_comm_ind_sids: list[int | None] = []
        market_comm_con_sids: list[int | None] = []
        intensity_meta: dict[str, Any] | None = None
        if group_by == "commonality_intensity":
            if board_filter_active:
                selected_board_intensity_map, intensity_meta = (
                    _load_selected_board_intensity_groups_in_cursor(
                        cursor,
                        window_sessions=window,
                        board_kind=str(board_kind),
                        board_native_id=str(board_native_id),
                        saved_before=saved_before,
                    )
                )
                commonality_ready = bool(intensity_meta.get("schema_ready"))
            else:
                commonality_ready = commonality_schema_ready_in_cursor(cursor)
                if commonality_ready and window:
                    market_comm_snaps = resolve_r03_board_snapshots_batch_in_cursor(
                        cursor, sessions=window, clock=board_clock
                    )
                    market_comm_days = sorted(market_comm_snaps.keys())
                    market_comm_ind_sids = [
                        market_comm_snaps[d].get("INDUSTRY") for d in market_comm_days
                    ]
                    market_comm_con_sids = [
                        market_comm_snaps[d].get("CONCEPT") for d in market_comm_days
                    ]
                intensity_meta = {
                    "mode": "UNSELECTED_MULTI_BOARD_OVERVIEW",
                    "schema_ready": commonality_ready,
                    "window_sessions": len(window),
                    "bound_sessions": len(market_comm_days),
                    "note": "未选定单一板块组；多板块重叠仅作市场层描述，不代表单一客观组制度超额强度，请先选择板块组。",
                }
        board_bound_sessions_count: int | None = None
        board_catalog_sessions_count: int | None = None
        board_replaced_sessions = 0
        board_binding_status: str | None = None
        board_name: str | None = None
        board_binding_days: list[date] = []
        board_binding_sids: list[int] = []
        window_catalog_days: list[date] = []
        if board_filter_active:
            session_idx_map = {d: i for i, d in enumerate(sessions)}
            prev_sessions_needed = {
                sessions[idx - 1]
                for d in window
                if (idx := session_idx_map.get(d)) is not None and idx > 0
            }
            all_board_query_days = sorted(set(window) | prev_sessions_needed)
            snaps_map = resolve_r03_board_snapshots_batch_in_cursor(
                cursor, sessions=all_board_query_days, clock=board_clock
            )
            all_bound_snaps = {
                day: snaps_map[day][str(board_kind)]
                for day in all_board_query_days
                if snaps_map.get(day, {}).get(str(board_kind)) is not None
            }
            window_bound_snaps = {
                day: all_bound_snaps[day] for day in window if day in all_bound_snaps
            }
            if saved_before is not None and len(window_bound_snaps) < len(window):
                missing_days = [d for d in window if d not in window_bound_snaps]
                current_snaps_map = resolve_r03_board_snapshots_batch_in_cursor(
                    cursor, sessions=missing_days, clock=None
                )
                board_replaced_sessions = sum(
                    1
                    for d in missing_days
                    if current_snaps_map.get(d, {}).get(str(board_kind)) is not None
                )
            unique_sids = sorted(set(all_bound_snaps.values()))
            catalog_sids: set[int] = set()
            if unique_sids:
                cursor.execute(
                    """
                    SELECT snapshot_id, board_name
                    FROM stock.tdx_sector_catalog
                    WHERE snapshot_id = ANY(%s::bigint[])
                      AND board_kind = %s
                      AND board_native_id = %s
                    ORDER BY snapshot_id DESC
                    """,
                    (unique_sids, board_kind, board_native_id),
                )
                for sid, bname in cursor.fetchall():
                    catalog_sids.add(int(sid))
                    if board_name is None and bname:
                        board_name = str(bname)
            window_catalog_days = [
                day for day in window if window_bound_snaps.get(day) in catalog_sids
            ]
            board_bound_sessions_count = len(window_bound_snaps)
            board_catalog_sessions_count = len(window_catalog_days)
            board_binding_days = sorted(all_bound_snaps.keys())
            board_binding_sids = [all_bound_snaps[d] for d in board_binding_days]
            if not window:
                board_binding_status = "NO_WINDOW_SESSIONS"
            elif board_bound_sessions_count == 0:
                board_binding_status = (
                    "HISTORY_UNAVAILABLE"
                    if saved_before is not None and board_replaced_sessions > 0
                    else "UNKNOWN_BINDING_MISSING"
                )
            elif board_catalog_sessions_count == 0:
                board_binding_status = "UNKNOWN_CATALOG_MISSING"
            elif board_bound_sessions_count < len(
                window
            ) or board_catalog_sessions_count < len(window):
                board_binding_status = "PARTIAL_BINDING"
            else:
                board_binding_status = "COMPLETE_BINDING"

        theme_name: str | None = None
        if theme_filter_active:
            cursor.execute(
                "SELECT name FROM stock.catalyst_theme WHERE theme_id = %s",
                (theme_id,),
            )
            trow = cursor.fetchone()
            theme_name = str(trow[0]) if trow and trow[0] else None

        # M08-01：commonality_intensity 与 participation_kind 严格区分选定客观组与市场层
        if group_by == "commonality_intensity":
            if board_filter_active:
                intensity_col_sql = """
                    COALESCE(sel_comm.intensity_group, 'GROUP_METRICS_UNKNOWN')
                """
                intensity_join_sql = """
                    LEFT JOIN sel_comm ON sel_comm.trade_date = e.t0_session
                """
            else:
                intensity_col_sql = (
                    """
                    CASE WHEN comm_max.max_confirmed >= 2 THEN 'MARKET_MULTI_STOCK_CLUSTER'
                         WHEN comm_max.max_confirmed = 1 AND comm_max.all_boards_complete THEN 'MARKET_SINGLE_STOCK_IN_BOARD'
                         ELSE 'UNKNOWN' END
                    """
                    if commonality_ready
                    else "'UNKNOWN'::text"
                )
                intensity_join_sql = (
                    """
                    LEFT JOIN market_comm_sym_max comm_max
                      ON comm_max.trade_date = e.t0_session
                     AND comm_max.source_symbol = e.source_symbol
                    """
                    if commonality_ready
                    else ""
                )
        else:
            intensity_col_sql = "'UNKNOWN'::text"
            intensity_join_sql = ""

        if group_by == "participation_kind":
            if board_filter_active:
                participation_col_sql = """
                    CASE WHEN prev_part.prev_session IS NULL
                              OR e.listing_start IS NULL
                              OR prev_part.prev_session < e.listing_start
                              OR NOT prev_part.prev_board_catalog_ready
                         THEN 'UNKNOWN'
                         WHEN NOT prev_part.prev_in_selected_board
                         THEN 'GROUP_MEMBER_ADDED'
                         WHEN prev_part.prev_confirmed
                         THEN 'GROUP_CONTINUED_PARTICIPATION'
                         WHEN prev_part.prev_assessed_not_up
                         THEN 'GROUP_NEW_PARTICIPATION'
                         WHEN prev_part.prev_ineligible
                         THEN 'GROUP_PRIOR_INELIGIBLE'
                         ELSE 'UNKNOWN' END
                """
                participation_join_sql = """
                    LEFT JOIN LATERAL (
                        SELECT ps.prev_session,
                               EXISTS (
                                   SELECT 1
                                   FROM board_bindings pbb
                                   JOIN stock.tdx_sector_catalog ptc
                                     ON ptc.snapshot_id = pbb.snapshot_id
                                    AND ptc.board_kind = bounds.board_kind
                                    AND ptc.board_native_id = bounds.board_native_id
                                   WHERE pbb.trade_date = ps.prev_session
                               ) AS prev_board_catalog_ready,
                               EXISTS (
                                   SELECT 1
                                   FROM board_bindings pbb
                                   JOIN stock.tdx_sector_catalog ptc
                                     ON ptc.snapshot_id = pbb.snapshot_id
                                    AND ptc.board_kind = bounds.board_kind
                                    AND ptc.board_native_id = bounds.board_native_id
                                   JOIN stock.tdx_sector_members ptm
                                     ON ptm.catalog_id = ptc.id
                                    AND ptm.source_symbol = e.source_symbol
                                   WHERE pbb.trade_date = ps.prev_session
                               ) AS prev_in_selected_board,
                               EXISTS (
                                   SELECT 1 FROM stock.limit_research_event pe
                                   JOIN stock.limit_research_coverage_day pc
                                     ON pc.trade_date = pe.t0_session AND NOT pc.needs_refresh
                                    AND (bounds.saved_before IS NULL OR pc.computed_at < bounds.saved_before)
                                   WHERE pe.t0_session = ps.prev_session
                                     AND pe.source_symbol = e.source_symbol
                                     AND e.listing_start IS NOT NULL
                                     AND pe.listing_start = e.listing_start
                                     AND pe.currently_confirmed
                                     AND (bounds.saved_before IS NULL OR pe.evidence_changed_at < bounds.saved_before)
                               ) AS prev_confirmed,
                               EXISTS (
                                   SELECT 1 FROM stock.limit_research_coverage_day pc
                                   JOIN stock.source_baostock_session_directory pd
                                     ON pd.session_date = pc.trade_date
                                    AND pd.source_capture_id = pc.directory_capture_id
                                    AND pd.source_symbol = e.source_symbol
                                   JOIN stock.source_baostock_stock_basic pb
                                     ON pb.source_capture_id = pc.stock_basic_capture_id
                                    AND pb.source_symbol = e.source_symbol
                                    AND pb.field_quality = 'OBSERVED'
                                    AND pb.security_type = 'STOCK'
                                    AND pb.ipo_date = e.listing_start
                                    AND (pb.out_date IS NULL OR pb.out_date > ps.prev_session)
                                   JOIN stock.source_raw_daily pr
                                     ON pr.session_date = pc.trade_date
                                    AND pr.source_symbol = e.source_symbol
                                    AND pr.board = pd.board
                                    AND pr.raw_is_st_quality = 'OBSERVED'
                                    AND pr.raw_is_st_value = '0'
                                   JOIN stock.source_price_limit_day_facts pl
                                     ON pl.target_session = pc.trade_date
                                    AND pl.source_symbol = e.source_symbol
                                    AND pl.source_capture_id = pr.raw_source_capture_id
                                    AND pl.limit_status = 'ASSESSABLE'
                                    AND pl.close_limit_up = 'FALSE'
                                   WHERE pc.trade_date = ps.prev_session
                                     AND NOT pc.needs_refresh
                                     AND e.listing_start IS NOT NULL
                                     AND e.listing_start <= ps.prev_session
                                     AND (bounds.saved_before IS NULL OR (
                                         pc.computed_at < bounds.saved_before
                                         AND pr.raw_observed_completed_at < bounds.saved_before
                                     ))
                               ) AS prev_assessed_not_up,
                               EXISTS (
                                   SELECT 1 FROM stock.limit_research_coverage_day pc
                                   JOIN stock.source_baostock_stock_basic pb
                                     ON pb.source_capture_id = pc.stock_basic_capture_id
                                    AND pb.source_symbol = e.source_symbol
                                    AND pb.field_quality = 'OBSERVED'
                                    AND pb.ipo_date = e.listing_start
                                   LEFT JOIN stock.source_raw_daily pr
                                     ON pr.session_date = pc.trade_date
                                    AND pr.source_symbol = e.source_symbol
                                   LEFT JOIN stock.source_price_limit_day_facts pl
                                     ON pl.target_session = pc.trade_date
                                    AND pl.source_symbol = e.source_symbol
                                    AND pl.source_capture_id = pr.raw_source_capture_id
                                   WHERE pc.trade_date = ps.prev_session
                                     AND NOT pc.needs_refresh
                                     AND e.listing_start IS NOT NULL
                                     AND e.listing_start <= ps.prev_session
                                     AND (bounds.saved_before IS NULL OR pc.computed_at < bounds.saved_before)
                                     AND (
                                         (pr.raw_is_st_quality = 'OBSERVED' AND pr.raw_is_st_value = '1')
                                         OR pl.limit_status = 'NOT_APPLICABLE'
                                     )
                               ) AS prev_ineligible
                        FROM (SELECT bounds.sessions[array_position(bounds.sessions, e.t0_session) - 1] AS prev_session) ps
                    ) prev_part ON TRUE
                """
            else:
                participation_col_sql = """
                    CASE WHEN prev_part.prev_session IS NULL
                              OR e.listing_start IS NULL
                              OR prev_part.prev_session < e.listing_start
                         THEN 'UNKNOWN'
                         WHEN prev_part.prev_confirmed THEN 'MARKET_CONTINUED_PARTICIPATION'
                         WHEN prev_part.prev_assessed_not_up THEN 'MARKET_NEW_PARTICIPATION'
                         WHEN prev_part.prev_ineligible THEN 'MARKET_PRIOR_INELIGIBLE'
                         ELSE 'UNKNOWN' END
                """
                participation_join_sql = """
                    LEFT JOIN LATERAL (
                        SELECT ps.prev_session,
                               EXISTS (
                                   SELECT 1 FROM stock.limit_research_event pe
                                   JOIN stock.limit_research_coverage_day pc
                                     ON pc.trade_date = pe.t0_session AND NOT pc.needs_refresh
                                    AND (bounds.saved_before IS NULL OR pc.computed_at < bounds.saved_before)
                                   WHERE pe.t0_session = ps.prev_session
                                     AND pe.source_symbol = e.source_symbol
                                     AND e.listing_start IS NOT NULL
                                     AND pe.listing_start = e.listing_start
                                     AND pe.currently_confirmed
                                     AND (bounds.saved_before IS NULL OR pe.evidence_changed_at < bounds.saved_before)
                               ) AS prev_confirmed,
                               EXISTS (
                                   SELECT 1 FROM stock.limit_research_coverage_day pc
                                   JOIN stock.source_baostock_session_directory pd
                                     ON pd.session_date = pc.trade_date
                                    AND pd.source_capture_id = pc.directory_capture_id
                                    AND pd.source_symbol = e.source_symbol
                                   JOIN stock.source_baostock_stock_basic pb
                                     ON pb.source_capture_id = pc.stock_basic_capture_id
                                    AND pb.source_symbol = e.source_symbol
                                    AND pb.field_quality = 'OBSERVED'
                                    AND pb.security_type = 'STOCK'
                                    AND pb.ipo_date = e.listing_start
                                    AND (pb.out_date IS NULL OR pb.out_date > ps.prev_session)
                                   JOIN stock.source_raw_daily pr
                                     ON pr.session_date = pc.trade_date
                                    AND pr.source_symbol = e.source_symbol
                                    AND pr.board = pd.board
                                    AND pr.raw_is_st_quality = 'OBSERVED'
                                    AND pr.raw_is_st_value = '0'
                                   JOIN stock.source_price_limit_day_facts pl
                                     ON pl.target_session = pc.trade_date
                                    AND pl.source_symbol = e.source_symbol
                                    AND pl.source_capture_id = pr.raw_source_capture_id
                                    AND pl.limit_status = 'ASSESSABLE'
                                    AND pl.close_limit_up = 'FALSE'
                                   WHERE pc.trade_date = ps.prev_session
                                     AND NOT pc.needs_refresh
                                     AND e.listing_start IS NOT NULL
                                     AND e.listing_start <= ps.prev_session
                                     AND (bounds.saved_before IS NULL OR (
                                         pc.computed_at < bounds.saved_before
                                         AND pr.raw_observed_completed_at < bounds.saved_before
                                     ))
                               ) AS prev_assessed_not_up,
                               EXISTS (
                                   SELECT 1 FROM stock.limit_research_coverage_day pc
                                   JOIN stock.source_baostock_stock_basic pb
                                     ON pb.source_capture_id = pc.stock_basic_capture_id
                                    AND pb.source_symbol = e.source_symbol
                                    AND pb.field_quality = 'OBSERVED'
                                    AND pb.ipo_date = e.listing_start
                                   LEFT JOIN stock.source_raw_daily pr
                                     ON pr.session_date = pc.trade_date
                                    AND pr.source_symbol = e.source_symbol
                                   LEFT JOIN stock.source_price_limit_day_facts pl
                                     ON pl.target_session = pc.trade_date
                                    AND pl.source_symbol = e.source_symbol
                                    AND pl.source_capture_id = pr.raw_source_capture_id
                                   WHERE pc.trade_date = ps.prev_session
                                     AND NOT pc.needs_refresh
                                     AND e.listing_start IS NOT NULL
                                     AND e.listing_start <= ps.prev_session
                                     AND (bounds.saved_before IS NULL OR pc.computed_at < bounds.saved_before)
                                     AND (
                                         (pr.raw_is_st_quality = 'OBSERVED' AND pr.raw_is_st_value = '1')
                                         OR pl.limit_status = 'NOT_APPLICABLE'
                                     )
                               ) AS prev_ineligible
                        FROM (SELECT bounds.sessions[array_position(bounds.sessions, e.t0_session) - 1] AS prev_session) ps
                    ) prev_part ON TRUE
                """
        else:
            participation_col_sql = "'UNKNOWN'::text"
            participation_join_sql = ""

        # 所有 group_column 外层统一 COALESCE(..., 'UNKNOWN')，彻底杜绝 USING(group_key) 遇到 NULL 丢行
        raw_group_column = {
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
            "industry_evidence": "COALESCE(ind_ev.evidence_group, 'UNKNOWN')",
            "post_event_behavior": "COALESCE(post_beh.behavior_group, 'UNKNOWN')",
            "financial": "COALESCE(financial.change_kind, 'UNKNOWN')",
            "market": "COALESCE(environment.raw_label, 'UNKNOWN')",
            "risk": "COALESCE(prior_risk.risk_level, 'UNKNOWN')",
            "industry": "COALESCE(o.sector_benchmark_ref, 'UNKNOWN')",
            "structure": "COALESCE(labels.kind, 'UNKNOWN')",
            "board_resonance": """CASE WHEN bounds.saved_before IS NOT NULL THEN 'UNKNOWN'
                                      WHEN e.birth_board_resonance THEN 'BOARD_RESONANCE'
                                      WHEN e.birth_board_resonance IS FALSE THEN 'NO_BOARD_RESONANCE'
                                      ELSE 'UNKNOWN' END""",
            "commonality_intensity": intensity_col_sql,
            "participation_kind": participation_col_sql,
        }[group_by]
        group_column = f"COALESCE(({raw_group_column})::text, 'UNKNOWN')"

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
                                    THEN bounds.evidence_clock_deadline
                                    ELSE LEAST(bounds.saved_before, (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai')
                               END AS review_before
                    ) review_clock
                    WHERE a.limit_event_id = e.limit_event_id
                      AND a.research_date <= bounds.effective_research_date
                      AND a.accepted_at < review_clock.review_before
                    ORDER BY a.research_date DESC LIMIT 1
                ) assessment ON TRUE
            """,
            "industry_evidence": f"""
                LEFT JOIN LATERAL (
                    SELECT
                        CASE
                            WHEN e.listing_start IS NULL THEN 'UNKNOWN_IDENTITY'
                            WHEN bounds.saved_before IS NOT NULL THEN
                                CASE
                                    WHEN EXISTS (
                                        SELECT 1
                                        FROM (SELECT LEAST(bounds.saved_before, (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai') AS t0_clock) ind_clock
                                        JOIN stock.catalyst_stock_relation sr
                                          ON sr.source_symbol = e.source_symbol
                                         AND sr.listing_start = e.listing_start
                                         AND sr.direction = 'POSITIVE'
                                        JOIN stock.catalyst_event ev ON ev.catalyst_event_id = sr.catalyst_event_id
                                        JOIN stock.catalyst_evidence ce
                                          ON ce.catalyst_event_id = sr.catalyst_event_id
                                         AND ce.evidence_id = sr.evidence_id
                                        WHERE ({verified_rel_t0_sql})
                                          AND ev.published_at IS NOT NULL
                                          AND ev.published_at <= ind_clock.t0_clock
                                    ) THEN 'T0_VERIFIED_POSITIVE'
                                    WHEN EXISTS (
                                        SELECT 1
                                        FROM (SELECT LEAST(bounds.saved_before, (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai') AS t0_clock) ind_clock
                                        JOIN stock.catalyst_stock_relation sr
                                          ON sr.source_symbol = e.source_symbol
                                         AND sr.listing_start = e.listing_start
                                         AND sr.direction = 'NEGATIVE'
                                        JOIN stock.catalyst_event ev ON ev.catalyst_event_id = sr.catalyst_event_id
                                        JOIN stock.catalyst_evidence ce
                                          ON ce.catalyst_event_id = sr.catalyst_event_id
                                         AND ce.evidence_id = sr.evidence_id
                                        WHERE ({verified_rel_t0_sql})
                                          AND ev.published_at IS NOT NULL
                                          AND ev.published_at <= ind_clock.t0_clock
                                    ) THEN 'T0_VERIFIED_NEGATIVE'
                                    ELSE 'T0_UNVERIFIED_OR_NONE'
                                END
                            ELSE
                                CASE
                                    WHEN EXISTS (
                                        SELECT 1
                                        FROM (SELECT (e.t0_session + TIME '15:00') AT TIME ZONE 'Asia/Shanghai' AS t0_clock) ind_clock
                                        JOIN stock.catalyst_stock_relation sr
                                          ON sr.source_symbol = e.source_symbol
                                         AND sr.listing_start = e.listing_start
                                         AND sr.direction = 'POSITIVE'
                                        JOIN stock.catalyst_event ev ON ev.catalyst_event_id = sr.catalyst_event_id
                                        JOIN stock.catalyst_evidence ce
                                          ON ce.catalyst_event_id = sr.catalyst_event_id
                                         AND ce.evidence_id = sr.evidence_id
                                        WHERE ({verified_rel_t0_sql})
                                          AND ev.published_at IS NOT NULL
                                          AND ev.published_at <= ind_clock.t0_clock
                                    ) THEN 'T0_VERIFIED_POSITIVE'
                                    WHEN EXISTS (
                                        SELECT 1
                                        FROM stock.catalyst_stock_relation sr
                                        JOIN stock.catalyst_event ev ON ev.catalyst_event_id = sr.catalyst_event_id
                                        JOIN stock.catalyst_evidence ce
                                          ON ce.catalyst_event_id = sr.catalyst_event_id
                                         AND ce.evidence_id = sr.evidence_id
                                        WHERE sr.source_symbol = e.source_symbol
                                          AND sr.listing_start = e.listing_start
                                          AND sr.direction = 'POSITIVE'
                                          AND ({verified_rel_retro_sql})
                                    ) THEN 'POST_T0_RETRO_VERIFIED_POSITIVE'
                                    WHEN EXISTS (
                                        SELECT 1
                                        FROM stock.catalyst_stock_relation sr
                                        JOIN stock.catalyst_event ev ON ev.catalyst_event_id = sr.catalyst_event_id
                                        JOIN stock.catalyst_evidence ce
                                          ON ce.catalyst_event_id = sr.catalyst_event_id
                                         AND ce.evidence_id = sr.evidence_id
                                        WHERE sr.source_symbol = e.source_symbol
                                          AND sr.listing_start = e.listing_start
                                          AND sr.direction = 'NEGATIVE'
                                          AND ({verified_rel_retro_sql})
                                    ) THEN 'RETRO_VERIFIED_NEGATIVE'
                                    ELSE 'UNVERIFIED_OR_NONE'
                                END
                        END AS evidence_group
                ) ind_ev ON TRUE
            """,
            "post_event_behavior": """
                LEFT JOIN LATERAL (
                    SELECT
                        CASE
                            WHEN COUNT(m.trade_date) = 0 THEN 'NO_POST_OBSERVATION'
                            WHEN MIN(m.age) FILTER (
                                WHERE m.identity_state = 'CONTINUOUS'
                                  AND s.trade_date IS NOT NULL
                                  AND m.restart_anchor_id IS NOT NULL
                            ) IS NOT NULL THEN
                                'POST_RESTART_AT_T_PLUS_' || (
                                    MIN(m.age) FILTER (
                                        WHERE m.identity_state = 'CONTINUOUS'
                                          AND s.trade_date IS NOT NULL
                                          AND m.restart_anchor_id IS NOT NULL
                                    )
                                )::text
                            WHEN BOOL_OR(
                                m.identity_state = 'CONTINUOUS'
                                AND s.trade_date IS NOT NULL
                                AND (
                                    s.change_kinds && ARRAY['RISK_WORSENED', 'LIMIT_DOWN']::text[]
                                    OR s.close_limit_down = 'TRUE'
                                )
                            ) THEN 'POST_RISK_WORSENED_OR_LIMIT_DOWN_NO_RESTART'
                            WHEN k.due IS NULL THEN 'POST_WINDOW_NOT_DUE_NO_EVENT_YET'
                            WHEN bounds.saved_before IS NULL
                             AND COUNT(DISTINCT m.trade_date) = bounds.horizon
                             AND BOOL_AND(
                                 m.identity_state = 'CONTINUOUS'
                                 AND s.trade_date IS NOT NULL
                                 AND s.previous_session IS NOT NULL
                                 AND s.close_limit_down IN ('FALSE', 'NA')
                                 AND rf_cur.source_symbol IS NOT NULL
                                 AND rf_prev.source_symbol IS NOT NULL
                                 AND EXISTS (
                                     SELECT 1 FROM stock.module_session_completeness mc
                                     WHERE mc.module_code = 'D1'
                                       AND mc.scope_key = 'DEFAULT'
                                       AND mc.target_session = s.trade_date
                                       AND mc.completeness_status = 'COMPLETE'
                                 )
                                 AND EXISTS (
                                     SELECT 1 FROM stock.module_session_completeness mc
                                     WHERE mc.module_code = 'D1'
                                       AND mc.scope_key = 'DEFAULT'
                                       AND mc.target_session = s.previous_session
                                       AND mc.completeness_status = 'COMPLETE'
                                 )
                                 AND EXISTS (
                                     SELECT 1 FROM stock.module_session_completeness mc
                                     WHERE mc.module_code = 'D2_LIFECYCLE'
                                       AND mc.scope_key = 'DEFAULT'
                                       AND mc.target_session = s.trade_date
                                       AND mc.completeness_status = 'COMPLETE'
                                 )
                                 AND EXISTS (
                                     SELECT 1 FROM stock.module_session_completeness mc
                                     WHERE mc.module_code = 'D2_LIFECYCLE'
                                       AND mc.scope_key = 'DEFAULT'
                                       AND mc.target_session = s.previous_session
                                       AND mc.completeness_status = 'COMPLETE'
                                 )
                             ) THEN 'POST_OBSERVED_NO_RESTART_OR_RISK_WORSENED'
                            ELSE 'POST_OBSERVATION_INCOMPLETE_OR_UNKNOWN'
                        END AS behavior_group
                    FROM stock.limit_event_observation m
                    JOIN stock.limit_tracking_day td
                      ON td.trade_date = m.trade_date AND NOT td.needs_refresh
                     AND (bounds.saved_before IS NULL OR td.computed_at < bounds.saved_before)
                    LEFT JOIN stock.limit_stock_day s
                      ON s.trade_date = m.trade_date
                     AND s.source_symbol = m.current_symbol
                     AND m.identity_state = 'CONTINUOUS'
                     AND (bounds.saved_before IS NULL OR s.computed_at < bounds.saved_before)
                    LEFT JOIN stock.stock_risk_day_facts rf_cur
                      ON bounds.saved_before IS NULL
                     AND s.trade_date IS NOT NULL
                     AND rf_cur.source_symbol = s.source_symbol
                     AND rf_cur.target_session = s.trade_date
                     AND rf_cur.risk_quality = 'OBSERVED'
                    LEFT JOIN stock.stock_risk_day_facts rf_prev
                      ON bounds.saved_before IS NULL
                     AND s.trade_date IS NOT NULL
                     AND s.previous_session IS NOT NULL
                     AND rf_prev.source_symbol = s.source_symbol
                     AND rf_prev.target_session = s.previous_session
                     AND rf_prev.risk_quality = 'OBSERVED'
                    WHERE m.limit_event_id = e.limit_event_id
                      AND m.age > 0
                      AND m.age <= bounds.horizon
                      AND m.trade_date <= bounds.as_of
                      AND (k.due IS NULL OR m.trade_date <= k.due)
                ) post_beh ON TRUE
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
            "commonality_intensity": intensity_join_sql,
            "participation_kind": participation_join_sql,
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
            + [
                "AVG(peak_age) AS peak_age_mean",
                "AVG(relimit_count) AS relimit_count_mean",
            ]
        )
        company_aggregations = ", ".join(
            [
                f"""COUNT(company_{metric}) AS company_{metric}_n,
                    AVG(company_{metric}) AS company_{metric}_mean,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY company_{metric}) AS company_{metric}_median,
                    percentile_cont(0.25) WITHIN GROUP (ORDER BY company_{metric}) AS company_{metric}_p25,
                    percentile_cont(0.75) WITHIN GROUP (ORDER BY company_{metric}) AS company_{metric}_p75"""
                for metric in distribution_metrics
            ]
            + [
                "COUNT(company_ever_relimit) AS company_ever_relimit_n",
                "AVG(company_ever_relimit) AS company_ever_relimit_mean",
            ]
        )
        company_select_cols = ", ".join(
            [
                f"cs.company_{metric}_n, cs.company_{metric}_mean, cs.company_{metric}_median, cs.company_{metric}_p25, cs.company_{metric}_p75"
                for metric in distribution_metrics
            ]
            + ["cs.company_ever_relimit_n, cs.company_ever_relimit_mean"]
        )

        sel_comm_days = list(selected_board_intensity_map.keys())
        sel_comm_labels = [selected_board_intensity_map[d] for d in sel_comm_days]

        base_sql = f"""
            WITH bounds AS (
                SELECT %s::date AS as_of,
                       %s::date AS effective_research_date,
                       %s::timestamptz AS saved_before,
                       %s::timestamptz AS evidence_clock_deadline,
                       %s::timestamptz AS evidence_clock_end,
                       %s::date[] AS sessions,
                       %s::smallint AS horizon,
                       %s::text AS board_kind,
                       %s::text AS board_native_id
            ),
            expected AS (SELECT * FROM unnest(%s::date[], %s::date[]) AS k(birth, due)),
            sel_comm AS (SELECT * FROM unnest(%s::date[], %s::text[]) AS sc(trade_date, intensity_group)),
            board_bindings AS (SELECT * FROM unnest(%s::date[], %s::bigint[]) AS bb(trade_date, snapshot_id)),
            market_comm_bindings AS (SELECT * FROM unnest(%s::date[], %s::bigint[], %s::bigint[]) AS mcb(trade_date, expected_ind_snap, expected_con_snap)),
            market_comm_sym_max AS (
                SELECT grp.trade_date,
                       tm.source_symbol,
                       MAX(grp.board_confirmed) AS max_confirmed,
                       BOOL_AND(grp.board_complete) AS all_boards_complete
                FROM (
                    SELECT lbc.trade_date,
                           lbc.snapshot_id,
                           lbc.board_kind,
                           lbc.board_native_id,
                           SUM(lbc.confirmed_total_count) AS board_confirmed,
                           BOOL_AND(lbc.assessment_status = 'COMPLETE') AS board_complete
                    FROM market_comm_bindings mcb
                    CROSS JOIN bounds
                    JOIN stock.limit_research_coverage_day cov
                      ON cov.trade_date = mcb.trade_date
                     AND NOT cov.needs_refresh
                     AND (bounds.saved_before IS NULL OR cov.computed_at < bounds.saved_before)
                    JOIN stock.module_session_completeness cmc
                      ON cmc.module_code = 'LIMIT_COMMONALITY'
                     AND cmc.scope_key = 'DEFAULT'
                     AND cmc.target_session = mcb.trade_date
                     AND cmc.completeness_status = 'COMPLETE'
                     AND cmc.last_verified_at >= cov.computed_at
                     AND (bounds.saved_before IS NULL OR cmc.last_verified_at < bounds.saved_before)
                     AND cmc.industry_snapshot_id IS NOT DISTINCT FROM mcb.expected_ind_snap
                     AND cmc.concept_snapshot_id IS NOT DISTINCT FROM mcb.expected_con_snap
                    JOIN stock.limit_board_commonality_day lbc
                      ON lbc.trade_date = mcb.trade_date
                     AND lbc.snapshot_id = CASE lbc.board_kind
                         WHEN 'INDUSTRY' THEN mcb.expected_ind_snap
                         ELSE mcb.expected_con_snap
                     END
                     AND (bounds.saved_before IS NULL OR lbc.computed_at < bounds.saved_before)
                    GROUP BY lbc.trade_date, lbc.snapshot_id, lbc.board_kind, lbc.board_native_id
                    HAVING COUNT(*) = 4 AND COUNT(lbc.confirmed_total_count) = 4
                ) grp
                JOIN stock.tdx_sector_catalog tc
                  ON tc.snapshot_id = grp.snapshot_id
                 AND tc.board_kind = grp.board_kind
                 AND tc.board_native_id = grp.board_native_id
                JOIN stock.tdx_sector_members tm
                  ON tm.catalog_id = tc.id
                GROUP BY grp.trade_date, tm.source_symbol
            ),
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
                       CASE WHEN o.endpoint_kind = 'ACTUAL_CLOSE' AND o.endpoint_quality <> 'NOT_COMPUTED'
                            THEN o.end_return END AS end_return,
                       CASE WHEN o.mfe_quality <> 'NOT_COMPUTED' THEN o.mfe END AS mfe,
                       CASE WHEN o.mae_quality <> 'NOT_COMPUTED' THEN o.mae END AS mae,
                       CASE WHEN o.mdd_quality <> 'NOT_COMPUTED' THEN o.mdd END AS mdd,
                       CASE WHEN 'NOT_COMPUTED' NOT IN (o.endpoint_quality, o.market_quality)
                            THEN o.market_excess END AS market_excess,
                       CASE WHEN 'NOT_COMPUTED' NOT IN (o.endpoint_quality, o.sector_quality)
                            THEN o.sector_excess END AS sector_excess,
                       CASE WHEN o.relimit_quality <> 'NOT_COMPUTED' THEN o.ever_relimit END AS ever_relimit,
                       CASE WHEN o.relimit_quality <> 'NOT_COMPUTED' THEN o.relimit_count END AS relimit_count,
                       CASE WHEN o.relimit_quality IN ('OBSERVED', 'PARTIAL') THEN o.relimit_count_lower_bound END AS relimit_count_lower_bound,
                       o.relimit_quality,
                       CASE WHEN o.peak_age_quality <> 'NOT_COMPUTED' THEN o.peak_age END AS peak_age,
                       o.peak_age_quality,
                       CASE WHEN o.relimit_quality <> 'NOT_COMPUTED' AND o.ever_relimit = 'TRUE' THEN 1
                            WHEN o.relimit_quality <> 'NOT_COMPUTED' AND o.ever_relimit = 'FALSE' THEN 0
                       END AS ever_relimit_value,
                       CASE WHEN o.endpoint_kind = 'VERIFIED_TERMINAL_VALUE' AND o.endpoint_quality <> 'NOT_COMPUTED'
                            THEN o.end_return END AS terminal_return,
                       CASE WHEN o.endpoint_kind = 'SUSPENSION_ESTIMATE' AND o.endpoint_quality <> 'NOT_COMPUTED'
                            THEN o.end_return END AS estimated_return
                FROM stock.limit_research_event e
                CROSS JOIN bounds
                JOIN stock.limit_research_coverage_day c
                  ON c.trade_date = e.t0_session AND NOT c.needs_refresh
                LEFT JOIN expected k ON k.birth = e.t0_session
                LEFT JOIN stock.limit_research_outcome o
                  ON o.limit_event_id = e.limit_event_id AND o.horizon = bounds.horizon
                 AND o.due_session = k.due
                 AND o.invalidated_at IS NULL
                 AND (bounds.saved_before IS NULL OR o.computed_at < bounds.saved_before)
                {group_join}
                WHERE e.currently_confirmed AND e.t0_session = ANY(%s::date[])
                  AND (bounds.saved_before IS NULL OR e.evidence_changed_at < bounds.saved_before)
                  AND (bounds.saved_before IS NULL OR c.computed_at < bounds.saved_before)
                  AND (
                      bounds.board_kind IS NULL OR bounds.board_native_id IS NULL OR EXISTS (
                          SELECT 1
                          FROM board_bindings f_bb
                          JOIN stock.tdx_sector_catalog f_tc
                            ON f_tc.snapshot_id = f_bb.snapshot_id
                           AND f_tc.board_kind = bounds.board_kind
                           AND f_tc.board_native_id = bounds.board_native_id
                          JOIN stock.tdx_sector_members f_tm
                            ON f_tm.catalog_id = f_tc.id AND f_tm.source_symbol = e.source_symbol
                          WHERE f_bb.trade_date = e.t0_session
                      )
                  )
                  AND (
                      %s::bigint IS NULL OR EXISTS (
                          SELECT 1 FROM stock.catalyst_theme_event f_te
                          JOIN stock.catalyst_event ev ON ev.catalyst_event_id = f_te.catalyst_event_id
                          JOIN stock.catalyst_stock_relation sr
                            ON sr.catalyst_event_id = f_te.catalyst_event_id
                           AND sr.source_symbol = e.source_symbol
                           AND e.listing_start IS NOT NULL
                           AND sr.listing_start = e.listing_start
                           AND sr.direction = 'POSITIVE'
                          JOIN stock.catalyst_evidence ce
                            ON ce.catalyst_event_id = sr.catalyst_event_id
                           AND ce.evidence_id = sr.evidence_id
                          WHERE f_te.theme_id = %s
                            AND f_te.role <> 'COUNTER'
                            AND f_te.linked_at <= bounds.evidence_clock_end
                            AND ({verified_rel_filter_sql})
                      )
                  )
            )
        """
        params = (
            as_of,
            effective_research_date,
            saved_before,
            evidence_clock_deadline,
            evidence_clock_end,
            list(sessions),
            horizon,
            board_kind,
            board_native_id,
            list(due_by_birth),
            list(due_by_birth.values()),
            sel_comm_days,
            sel_comm_labels,
            board_binding_days,
            board_binding_sids,
            market_comm_days,
            market_comm_ind_sids,
            market_comm_con_sids,
            list(window),
            theme_id,
            theme_id,
        )

        if sample_group is not None:
            if board_filter_active and board_binding_status in {
                "HISTORY_UNAVAILABLE",
                "UNKNOWN_BINDING_MISSING",
                "UNKNOWN_CATALOG_MISSING",
            }:
                return {
                    "status": "HISTORY_UNAVAILABLE"
                    if board_binding_status == "HISTORY_UNAVAILABLE"
                    else "UNKNOWN",
                    "total": None,
                    "items": [],
                    "as_of": as_of,
                    "effective_research_date": effective_research_date,
                    "evidence_clock_mode": evidence_clock_mode,
                    "view": view,
                    "group_by": group_by,
                    "sample_group": sample_group,
                    "scope_coverage": {
                        "requested_window_sessions": len(window),
                        "board_filter": {
                            "board_kind": board_kind,
                            "board_native_id": board_native_id,
                            "board_name": board_name,
                            "bound_sessions": board_bound_sessions_count,
                            "catalog_found_sessions": board_catalog_sessions_count,
                            "history_unavailable_sessions": board_replaced_sessions,
                            "binding_status": board_binding_status,
                        },
                    },
                }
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
            return {
                "total": total,
                "items": items,
                "as_of": as_of,
                "effective_research_date": effective_research_date,
                "evidence_clock_mode": evidence_clock_mode,
                "view": view,
                "group_by": group_by,
                "sample_group": sample_group,
                "scope_coverage": {
                    "requested_window_sessions": len(window),
                    "board_filter": (
                        {
                            "board_kind": board_kind,
                            "board_native_id": board_native_id,
                            "board_name": board_name,
                            "bound_sessions": board_bound_sessions_count,
                            "catalog_found_sessions": board_catalog_sessions_count,
                            "history_unavailable_sessions": board_replaced_sessions,
                            "binding_status": board_binding_status,
                        }
                        if board_filter_active
                        else None
                    ),
                },
            }

        cursor.execute(
            f"""
            {base_sql}, per_day AS (
                SELECT group_key, t0_session, AVG(end_return) AS return_mean
                FROM base GROUP BY group_key, t0_session
            ), daily AS (
                SELECT group_key, AVG(return_mean) AS equal_day_return_mean, COUNT(return_mean) AS equal_day_return_n
                FROM per_day GROUP BY group_key
            ), per_company AS (
                SELECT group_key, source_symbol, listing_start,
                       AVG(end_return) AS company_end_return,
                       AVG(mfe) AS company_mfe,
                       AVG(mae) AS company_mae,
                       AVG(mdd) AS company_mdd,
                       AVG(market_excess) AS company_market_excess,
                       AVG(sector_excess) AS company_sector_excess,
                       AVG(ever_relimit_value) AS company_ever_relimit
                FROM base
                WHERE listing_start IS NOT NULL
                GROUP BY group_key, source_symbol, listing_start
            ), company_stats AS (
                SELECT group_key,
                       COUNT(*) AS verified_company_count,
                       {company_aggregations}
                FROM per_company
                GROUP BY group_key
            )
            SELECT b.group_key, COUNT(*) AS samples,
                   COUNT(DISTINCT (b.source_symbol, b.listing_start)) FILTER (WHERE b.listing_start IS NOT NULL) AS stocks,
                   COUNT(*) FILTER (WHERE b.listing_start IS NULL) AS unknown_identity_samples,
                   COUNT(DISTINCT b.t0_session) AS sessions,
                   COUNT(b.pre_position20) AS pre_position20_n,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY b.pre_position20) AS pre_position20_median,
                   COUNT(*) FILTER (WHERE b.early_discovery_quality = 'OBSERVED') AS early_observed,
                   COUNT(*) FILTER (WHERE b.early_discovery_quality IN ('OBSERVED', 'NO_HIT')) AS early_evaluable,
                   COUNT(*) FILTER (WHERE b.early_discovery_quality = 'RETROSPECTIVE_MATCH') AS early_retrospective,
                   COUNT(*) FILTER (WHERE b.early_discovery_quality = 'NOT_COMPUTED') AS early_uncomputed,
                   COUNT(*) FILTER (WHERE b.due) AS mature,
                   COUNT(b.generated_id) AS generated,
                   COUNT(*) FILTER (WHERE b.due AND b.generated_id IS NULL AND NOT b.history_unavailable) AS uncomputed,
                   COUNT(*) FILTER (WHERE b.history_unavailable) AS history_unavailable,
                   COUNT(*) FILTER (WHERE b.due IS NOT TRUE) AS not_due,
                   COUNT(*) FILTER (WHERE b.endpoint_kind = 'SUSPENSION_ESTIMATE'
                                     AND b.endpoint_quality <> 'NOT_COMPUTED') AS estimated,
                   COUNT(*) FILTER (WHERE b.endpoint_kind = 'VERIFIED_TERMINAL_VALUE'
                                     AND b.endpoint_quality <> 'NOT_COMPUTED') AS terminal,
                   COUNT(b.terminal_return) AS terminal_return_n, AVG(b.terminal_return) AS terminal_return_mean,
                   COUNT(b.estimated_return) AS estimated_return_n, AVG(b.estimated_return) AS estimated_return_mean,
                   COUNT(*) FILTER (WHERE b.end_return > 0) AS positive_end_return_n,
                   COUNT(*) FILTER (WHERE b.ever_relimit = 'TRUE'
                                     AND b.relimit_quality <> 'NOT_COMPUTED') AS ever_relimit_true,
                   COUNT(*) FILTER (WHERE b.ever_relimit = 'FALSE'
                                     AND b.relimit_quality <> 'NOT_COMPUTED') AS ever_relimit_false,
                   COUNT(*) FILTER (WHERE b.ever_relimit = 'UNKNOWN'
                                     AND b.relimit_quality <> 'NOT_COMPUTED') AS ever_relimit_unknown,
                   COUNT(*) FILTER (WHERE b.relimit_quality = 'NOT_COMPUTED') AS relimit_needs_refresh,
                   COUNT(b.relimit_count_lower_bound) FILTER (WHERE b.relimit_quality IN ('OBSERVED', 'PARTIAL')) AS relimit_lower_bound_n,
                   AVG(b.relimit_count_lower_bound) FILTER (WHERE b.relimit_quality IN ('OBSERVED', 'PARTIAL')) AS relimit_lower_bound_mean,
                   d.equal_day_return_mean, d.equal_day_return_n,
                   COALESCE(cs.verified_company_count, 0) AS verified_company_count,
                   {company_select_cols},
                   {aggregations}
            FROM base b
            JOIN daily d USING (group_key)
            LEFT JOIN company_stats cs USING (group_key)
            GROUP BY b.group_key, d.equal_day_return_mean, d.equal_day_return_n,
                     cs.verified_company_count, {company_select_cols}
            ORDER BY b.group_key
            """,
            params,
        )
        columns = [column.name for column in cursor.description]
        items = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

        cursor.execute(
            """
            WITH cutoff AS (SELECT %s::timestamptz AS saved_before),
            scope AS (
                SELECT wanted.day, d.*, (
                    d.trade_date IS NOT NULL AND NOT d.needs_refresh
                    AND (cutoff.saved_before IS NULL OR d.computed_at < cutoff.saved_before)
                ) AS visible,
                cutoff.saved_before IS NOT NULL AND d.computed_at >= cutoff.saved_before AS replaced,
                (NOT %s::boolean OR wanted.day = ANY(%s::date[])) AS in_board_scope
                FROM unnest(%s::date[]) AS wanted(day)
                CROSS JOIN cutoff
                LEFT JOIN stock.limit_research_coverage_day d ON d.trade_date = wanted.day
            )
            SELECT COUNT(*) AS expected_sessions,
                   COUNT(*) FILTER (WHERE visible) AS evaluated_sessions,
                   COUNT(*) FILTER (WHERE visible AND assessment_status = 'COMPLETE') AS complete_sessions,
                   COUNT(*) FILTER (WHERE replaced) AS history_unavailable_sessions,
                   COUNT(*) FILTER (WHERE visible AND in_board_scope) AS scope_evaluated_sessions,
                   COUNT(*) FILTER (WHERE visible AND assessment_status = 'COMPLETE' AND in_board_scope) AS scope_complete_sessions,
                   COUNT(close_not_limit_up) FILTER (WHERE visible) AS sessions_with_roster_counts,
                   SUM(close_not_limit_up) FILTER (WHERE visible) AS confirmed_non_limit_stock_days,
                   SUM(assessable) FILTER (WHERE visible) AS assessable_stock_days
            FROM scope
            """,
            (saved_before, board_filter_active, window_catalog_days, list(window)),
        )
        columns = [column.name for column in cursor.description]
        comparison = dict(zip(columns, cursor.fetchone(), strict=True))

        # M08-02：严格同域对照 —— 主题无完整分母直接 NOT_COMPUTED；板块筛选仅读同板块合法成员对照；全市场明确标全市场背景
        if theme_filter_active:
            comparison.update(
                control_scope="THEME_UNIVERSE_UNAVAILABLE",
                control_scope_note="已指定产业主题筛选：主题关系无法构造完整历史市场总体，同域非涨停对照保持 NOT_COMPUTED，绝不以全市场 M5 对照均值冒充主题对照。",
                board_bound_sessions=board_bound_sessions_count,
                cohort_stock_days=None,
                cohort_stocks=None,
                cohort_sessions=None,
                non_limit_cohort_candidates=0,
                non_limit_cohort_mature=0,
                non_limit_cohort_not_due=0,
                non_limit_cohort_mature_missing=0,
                non_limit_cohort_return_sessions=0,
                non_limit_cohort_covered_sessions=0,
                non_limit_cohort_return_n=0,
                non_limit_cohort_return_mean=None,
                non_limit_cohort_status="NOT_APPLICABLE"
                if horizon == 30
                else "NOT_COMPUTED",
            )
        elif board_filter_active and (board_catalog_sessions_count or 0) == 0:
            comparison.update(
                control_scope=(
                    "SELECTED_BOARD_HISTORY_UNAVAILABLE"
                    if board_binding_status == "HISTORY_UNAVAILABLE"
                    else "SELECTED_BOARD_CATALOG_MISSING"
                    if board_binding_status == "UNKNOWN_CATALOG_MISSING"
                    else "SELECTED_BOARD_BINDING_MISSING"
                ),
                control_scope_note=(
                    "AS_SAVED 视角下选中板块的历史 R03 绑定已被后续快照替换不可还原，同域非涨停对照保持 HISTORY_UNAVAILABLE。"
                    if board_binding_status == "HISTORY_UNAVAILABLE"
                    else "选中板块在窗口内已绑定 R03 快照中未找到对应板块目录，无法构造同域非涨停对照（不回退全市场均值）。"
                    if board_binding_status == "UNKNOWN_CATALOG_MISSING"
                    else "选中板块在窗口内缺少合法 R03 目标日绑定快照，无法构造同域非涨停对照（不回退全市场均值）。"
                ),
                board_bound_sessions=board_bound_sessions_count,
                cohort_stock_days=None,
                cohort_stocks=None,
                cohort_sessions=None,
                non_limit_cohort_candidates=0,
                non_limit_cohort_mature=0,
                non_limit_cohort_not_due=0,
                non_limit_cohort_mature_missing=0,
                non_limit_cohort_return_sessions=0,
                non_limit_cohort_covered_sessions=0,
                non_limit_cohort_return_n=0,
                non_limit_cohort_return_mean=None,
                non_limit_cohort_status="NOT_APPLICABLE"
                if horizon == 30
                else "HISTORY_UNAVAILABLE"
                if board_binding_status == "HISTORY_UNAVAILABLE"
                else "UNKNOWN",
            )
        else:
            cohort_board_filter_sql = (
                """
                AND EXISTS (
                    SELECT 1
                    FROM board_bindings cb_bb
                    JOIN stock.tdx_sector_catalog cb_tc
                      ON cb_tc.snapshot_id = cb_bb.snapshot_id
                     AND cb_tc.board_kind = bounds.board_kind
                     AND cb_tc.board_native_id = bounds.board_native_id
                    JOIN stock.tdx_sector_members cb_tm
                      ON cb_tm.catalog_id = cb_tc.id
                     AND cb_tm.source_symbol = o.source_symbol
                    WHERE cb_bb.trade_date = o.t0_session
                )
                """
                if board_filter_active
                else ""
            )
            cursor.execute(
                f"""
                WITH bounds AS (
                    SELECT %s::timestamptz AS saved_before, %s::date[] AS sessions,
                           %s::text[] AS cohort_stages, %s::smallint AS horizon,
                           %s::text AS board_kind, %s::text AS board_native_id
                ),
                expected AS (SELECT * FROM unnest(%s::date[], %s::date[]) AS k(birth, due)),
                board_bindings AS (SELECT * FROM unnest(%s::date[], %s::bigint[]) AS bb(trade_date, snapshot_id)),
                board_catalog_days AS (SELECT unnest(%s::date[]) AS trade_date),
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
                      AND (
                          bounds.board_kind IS NULL OR bounds.board_native_id IS NULL
                          OR EXISTS (
                              SELECT 1 FROM board_catalog_days bcd WHERE bcd.trade_date = d.trade_date
                          )
                      )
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
                      {cohort_board_filter_sql}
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
                    board_kind,
                    board_native_id,
                    list(due_by_birth),
                    list(due_by_birth.values()),
                    board_binding_days,
                    board_binding_sids,
                    window_catalog_days,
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
            board_partial_binding = board_filter_active and (
                board_binding_status != "COMPLETE_BINDING"
            )
            comparison.update(
                control_scope="SELECTED_BOARD_SAME_DOMAIN"
                if board_filter_active
                else "ALL_MARKET_BACKGROUND",
                control_scope_note=(
                    f"同板块合法 R03 历史成员内已入组正式信号（Formal Cohort/M5）非涨停对照（非全市场无信号总体；绑定 {board_bound_sessions_count}/{len(window)}、目录命中 {board_catalog_sessions_count}/{len(window)} 会话）。"
                    if board_filter_active
                    else "全市场已入组正式信号（Formal Cohort/M5）非涨停对照（全市场背景，非全市场无信号总体；horizon=30 为 NOT_APPLICABLE）。"
                ),
                board_bound_sessions=board_bound_sessions_count,
                cohort_stock_days=cohort_days
                if cohort_days or control_covered
                else None,
                cohort_stocks=cohort_stocks
                if cohort_stocks or control_covered
                else None,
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
                        if control_n == control_due
                        and control_covered == len(window)
                        and not board_partial_binding
                        else "PARTIAL"
                    )
                    if control_n
                    else "NOT_COMPUTED"
                    if control_due
                    else "NOT_DUE"
                    if control_not_due
                    else "EMPTY"
                    if window
                    and control_covered == len(window)
                    and not board_partial_binding
                    else "UNKNOWN"
                ),
            )

        comparison["scope_coverage"] = {
            "requested_window_sessions": len(window),
            "market_evaluated_sessions": comparison["evaluated_sessions"],
            "market_complete_sessions": comparison["complete_sessions"],
            "market_history_unavailable_sessions": comparison[
                "history_unavailable_sessions"
            ],
            "scope_kind": (
                "BOARD_AND_THEME"
                if board_filter_active and theme_filter_active
                else "BOARD"
                if board_filter_active
                else "THEME"
                if theme_filter_active
                else "ALL_MARKET"
            ),
            "board_filter": (
                {
                    "board_kind": board_kind,
                    "board_native_id": board_native_id,
                    "board_name": board_name,
                    "bound_sessions": board_bound_sessions_count,
                    "catalog_found_sessions": board_catalog_sessions_count,
                    "evaluable_sessions": comparison["scope_evaluated_sessions"],
                    "evaluable_complete_sessions": comparison[
                        "scope_complete_sessions"
                    ],
                    "history_unavailable_sessions": board_replaced_sessions,
                    "binding_status": board_binding_status,
                    "pit_note": "按窗口内各官方会话合法 R03 目标日绑定快照与目录筛选（NON_PIT），缺绑定或无目录日不视作有效零样本。",
                }
                if board_filter_active
                else None
            ),
            "theme_filter": (
                {
                    "theme_id": theme_id,
                    "theme_name": theme_name,
                    "universe_status": "THEME_UNIVERSE_UNAVAILABLE",
                    "note": "产业主题无完整历史总体，同域非涨停对照保持 NOT_COMPUTED；当前数据库未证产业关系可能为零，不混同已核无关联。",
                }
                if theme_filter_active
                else None
            ),
        }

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
            "board_bound_sessions": board_bound_sessions_count,
            "theme_id": theme_id,
            "evidence_clock_mode": evidence_clock_mode,
            "effective_research_date": effective_research_date,
            "theme_filter_pit_note": (
                evidence_clock_mode if theme_id is not None else None
            ),
        }
        if intensity_meta is not None:
            comparison["commonality_intensity_meta"] = intensity_meta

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
        item["company_stats"] = {
            "verified_company_count": int(item.get("verified_company_count") or 0),
            "unknown_identity_samples": int(item.get("unknown_identity_samples") or 0),
            "methodology": "先按已证公司 (source_symbol, listing_start) 求组内成熟有效事件均值，再对公司等权汇总；未到期/未知/未知上市段不入公司分母。",
            "metrics": {
                metric: {
                    "n": int(item.get(f"company_{metric}_n") or 0),
                    "mean": item.get(f"company_{metric}_mean"),
                    "median": item.get(f"company_{metric}_median"),
                    "p25": item.get(f"company_{metric}_p25"),
                    "p75": item.get(f"company_{metric}_p75"),
                }
                for metric in distribution_metrics
            },
            "ever_relimit_n": int(item.get("company_ever_relimit_n") or 0),
            "ever_relimit_mean": item.get("company_ever_relimit_mean"),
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

    if group_by in {"market", "risk", "financial", "structure", "board_resonance"}:
        group_quality = "HISTORY_UNAVAILABLE" if saved_before is not None else "NON_PIT"
    elif group_by in {"catalyst", "industry_evidence"}:
        group_quality = (
            "T0_SAVED"
            if saved_before is not None
            else (
                "RETROSPECTIVE_CURRENT_NON_PIT"
                if effective_research_date > as_of
                else "RETROSPECTIVE_AS_OF_NON_PIT"
            )
        )
    elif group_by == "post_event_behavior":
        group_quality = "POST_T0_OBSERVED_DESCRIPTIVE_ONLY"
    elif group_by == "commonality_intensity":
        group_quality = (
            "SELECTED_BOARD_EXACT_NON_PIT"
            if board_filter_active
            else "UNSELECTED_MULTI_BOARD_NON_PIT"
        )
    elif group_by == "participation_kind":
        group_quality = (
            "SELECTED_BOARD_ADJACENT_NON_PIT"
            if board_filter_active
            else "MARKET_LEVEL_ADJACENT"
        )
    elif board_filter_active or theme_filter_active:
        group_quality = (
            "AS_SAVED_FILTERED" if saved_before is not None else "FILTERED_NON_PIT"
        )
    else:
        group_quality = "AS_SAVED" if saved_before is not None else "NON_PIT"

    if not window:
        final_status = "NOT_COMPUTED"
    elif board_filter_active and board_binding_status == "HISTORY_UNAVAILABLE":
        final_status = "HISTORY_UNAVAILABLE"
    elif board_filter_active and board_binding_status in {
        "UNKNOWN_BINDING_MISSING",
        "UNKNOWN_CATALOG_MISSING",
    }:
        final_status = "UNKNOWN"
    elif board_filter_active:
        final_status = (
            ("AVAILABLE" if items else "EMPTY")
            if board_binding_status == "COMPLETE_BINDING"
            and comparison["scope_complete_sessions"] == len(window)
            else "PARTIAL"
            if items or comparison["scope_evaluated_sessions"]
            else "HISTORY_UNAVAILABLE"
            if comparison["history_unavailable_sessions"] or board_replaced_sessions
            else "NOT_COMPUTED"
        )
    else:
        final_status = (
            ("AVAILABLE" if items else "EMPTY")
            if comparison["complete_sessions"] == len(window)
            else "PARTIAL"
            if items or comparison["evaluated_sessions"]
            else "HISTORY_UNAVAILABLE"
            if comparison["history_unavailable_sessions"]
            else "NOT_COMPUTED"
        )

    return {
        "status": final_status,
        "as_of": as_of,
        "effective_research_date": effective_research_date,
        "evidence_clock_mode": evidence_clock_mode,
        "horizon": horizon,
        "group_by": group_by,
        "group_quality": group_quality,
        "path_note": "涨停收盘市场路径观察，不是可成交策略收益；历史统计受实际覆盖与 NON_PIT 限制。",
        "view": view,
        "saved_before": saved_before,
        "scope_comparison": comparison,
        "items": items,
    }
