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

from collections.abc import Sequence
from datetime import date, datetime
from fractions import Fraction
from typing import Any

from stock_a.research.limit_commonality import (
    COMMONALITY_BOARD_KINDS,
    fraction_to_float,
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
        ), assessable_next AS (
            -- 严格复刻 limit_eligibility.py 同域资格门禁，并按 (trade_date, source_symbol) 去重杜绝重复限价行扩分母
            SELECT DISTINCT ON (vd.trade_date, dir.source_symbol)
                   vd.trade_date, vd.prev_session,
                   vd.d0_launch_rec_complete, vd.d0_pb_cont_complete, vd.d1_mod_complete,
                   dir.source_symbol, b.ipo_date AS listing_start, l.close_limit_up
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
            ORDER BY vd.trade_date, dir.source_symbol, l.id DESC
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
        SELECT COUNT(DISTINCT trade_date) AS evaluated_sessions,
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
    eval_days = int(row[0] or 0) if row else 0
    both_mod_days = int(row[1] or 0) if row else 0
    if eval_days == 0:
        return {
            **empty_payload,
            "reason": "NO_VALID_ASSESSABLE_SESSIONS_WITH_PRIOR_MODULES",
            "board_filter_pit_note": board_pit_note,
            "denominator_note": "窗口内缺少同时具备合法同域可评估样本与前日已完成 FOCUS_FORMAL/D2_LIFECYCLE/D1 信号的交易日。",
        }
    sig_total = int(row[2] or 0)
    sig_up = int(row[3] or 0)
    sig_non_up = int(row[4] or 0)
    nonsig_total = int(row[5] or 0)
    nonsig_up = int(row[6] or 0)
    unk_total = int(row[7] or 0)
    unk_up = int(row[8] or 0)
    full_coverage = (
        eval_days == len(window_sessions)
        and both_mod_days == len(window_sessions)
        and unk_total == 0
    )
    return {
        "status": "AVAILABLE" if full_coverage else "PARTIAL",
        "reason": None,
        "signal_definition": signal_definition,
        "denominator_note": (
            "分母1=前日 D0 四场景(FOCUS_FORMAL+D2_LIFECYCLE)与 D1 前置信号总体中当日同域可评估样本数（排除ST/BJ/停牌/无制度/名录外）；"
            "仅前日合法 QFQ capture 存在、全部模块 COMPLETE 且四场景与版本约定全部 D1 类型均完整覆盖并可证未命中时进入无信号对照，"
            "其余单列 UNKNOWN；与分母2（已涨停样本内前置占比）严格分离；后验非严格PIT，仅市场路径观察非策略收益。"
        ),
        "non_limit_up_path_status": "NOT_COMPUTED",
        "non_limit_up_path_reason": "NO_SAME_DOMAIN_NON_LIMIT_OUTCOME_FACT",
        "board_filter_pit_note": board_pit_note,
        "evaluated_sessions": eval_days,
        "both_modules_complete_sessions": both_mod_days,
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
    }
