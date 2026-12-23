"""涨停专题群体属性画像、板块 LOO 联动与未涨停同类三态观察子模块（M03｜R2 LU-04/07/08、§9.2/11.3/12.3）。

职责边界：
1. 选定板块当日涨停成员（LIMIT_UP）：
   - 按当前板块**全部确证 T0**（绝不按分页）统计群体共同属性分布：
     出生前收益（pre_ret5/10/20/30）、价格位置（pre_position20）、量能活动基准（t0_amount_ratio20）、
     RAW 成交额/换手、精确/下界/未知连板、一字板、出生标签，以及同日当前有效 D0/D1/D2/RPS/风险/Priority/LOO 分布；
   - 严格区分冻结 T0 特征与同日当前有效事实，全部指标分列已知数/未知数，缺值绝不默认 0；
   - 换页绝不改变全组统计；
   - R2 §12.3 同域成交活动比例：仅在名录可枚举且同域可评估成员与名录内 T0 成交额全部合法已知时计算，
     分子严限名录内 T0（绝不混入名录外 extra），明确声明配对交易金额非资金净流入；
2. 板块联动与 LOO：
   - 展示现役 Native / 宽度 / 行情覆盖 / Rotation 与证券日级 R03_SECTOR_LOO 支持汇总（严格声明 LOO 为证券日事实）；
3. 专题内未涨停同类观察（NON_LIMIT_UP）：
   - 严格使用现役已完成 D0（四场景）/ D1（按版本全类型）/ D2（主 episode 活跃）正式结构信号与三态判定：
     任一正式信号为 POSITIVE → PEER_WITH_STRUCTURE_SIGNAL；
     三项正式信号全部已证 NEGATIVE → PEER_WITHOUT_STRUCTURE_SIGNAL；
     其余任一缺证/未知 → PEER_STRUCTURE_INPUT_UNKNOWN；
   - 独立单列 RPS（按官方相邻日支持普通非追踪池个股，严格使用 0037 合法枚举）、风险、Priority、LOO 与关联来源
     （区分 TDX 板块成员与已证产业关联，绝不以 TDX 成员冒充产业关系）；
   - 仅限涨停专题内部只读浏览与筛选，绝不向正式选股、Priority、Focus 或 Cohort 写入候选。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from fractions import Fraction
from typing import Any

from stock_a.research.limit_commonality import (
    COMMONALITY_SECURITY_BOARDS,
    fraction_to_float,
    summarize_categorical_distribution,
    summarize_numeric_distribution,
)
from stock_a.research.limit_research import _classify

from .limit_eligibility import load_limit_symbol_evidence_in_cursor
from .source_raw import _transaction

# 0037 迁移现役合法 RPS 变化枚举（绝不自造 EMERGING/NEW_HIGH/BREAKOUT）
_VALID_RPS_CHANGE_STATES = frozenset(
    {
        "IMPROVED",
        "WORSENED",
        "UNCHANGED",
        "UNKNOWN",
        "NOT_COMPARABLE",
        "NOT_COMPUTED",
    }
)
_PEER_CATEGORIES = frozenset(
    {
        "PEER_WITH_STRUCTURE_SIGNAL",
        "PEER_WITHOUT_STRUCTURE_SIGNAL",
        "PEER_STRUCTURE_INPUT_UNKNOWN",
    }
)


def _load_ready_modules_for_session_in_cursor(
    cursor: Any,
    *,
    session: date,
    module_specs: Sequence[tuple[str, str]],
) -> set[str]:
    """按 module_session_completeness 权威门禁（无台账时回退 data_job_progress）返回当日已完成模块集合。"""
    if not module_specs:
        return set()
    tables = [t for t, _ in module_specs]
    codes = [c for _, c in module_specs]
    cursor.execute(
        """
        WITH targets AS (
            SELECT * FROM unnest(%s::text[], %s::text[]) AS t(business_table, module_code)
        ), progress AS (
            SELECT DISTINCT ON (p.business_table)
                   p.business_table, p.status, p.expected_rows, p.verified_rows
            FROM stock.data_job_progress p
            JOIN targets t ON t.business_table = p.business_table
            WHERE p.target_session = %s
            ORDER BY p.business_table, p.updated_at DESC, p.job_id DESC
        )
        SELECT t.module_code
        FROM targets t
        LEFT JOIN stock.module_session_completeness mc
          ON mc.module_code = t.module_code
         AND mc.scope_key = 'DEFAULT'
         AND mc.target_session = %s
        LEFT JOIN progress p ON p.business_table = t.business_table
        WHERE mc.completeness_status = 'COMPLETE'
           OR (
               mc.target_session IS NULL
               AND p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
               AND p.expected_rows = p.verified_rows
           )
        """,
        (tables, codes, session, session),
    )
    return {str(r[0]) for r in cursor.fetchall()}


def _load_formal_signals_and_context_batch_in_cursor(
    cursor: Any,
    *,
    session: date,
    prev_session: date | None,
    cutoff: date,
    symbols: Sequence[str],
    listing_start_by_symbol: Mapping[str, date | None],
    board_kind: str,
    board_native_id: str,
) -> tuple[dict[str, dict[str, Any]], dict[str, bool]]:
    """有界批量加载选中板块成员的当日正式 D0/D1/D2、Core/Profile、RPS（含官方相邻日变化）、风险、Priority 与 LOO。

    完全不依赖 limit_stock_day，确保从未进入涨停追踪池的普通未涨停股也能读取合法 RPS 与正式结构信号。
    """
    clean_symbols = sorted({str(s).strip() for s in symbols if str(s).strip()})
    if not clean_symbols:
        return {}, {}

    module_specs = (
        ("stock.source_symbol_price_profiles", "CORE_PROFILE"),
        ("stock.source_cross_section_day_facts", "CROSS_SECTION"),
        ("stock.source_rps_pulse_t0_change_facts", "RPS_PULSE_GROUPS"),
        ("stock.source_d0_formal_admission_day_facts", "FOCUS_FORMAL"),
        ("stock.source_d1_structure_day_facts", "D1"),
        ("stock.stock_risk_day_facts", "D2_LIFECYCLE"),
        ("stock.r03_sector_loo_support_facts", "R03_SECTOR_LOO"),
    )
    ready = _load_ready_modules_for_session_in_cursor(
        cursor, session=session, module_specs=module_specs
    )
    prev_xsec_ready = False
    if prev_session is not None:
        prev_ready = _load_ready_modules_for_session_in_cursor(
            cursor,
            session=prev_session,
            module_specs=(("stock.source_cross_section_day_facts", "CROSS_SECTION"),),
        )
        prev_xsec_ready = "CROSS_SECTION" in prev_ready

    d0_launch_rec_ready = "FOCUS_FORMAL" in ready
    d0_pb_cont_ready = "D2_LIFECYCLE" in ready
    d1_ready = "D1" in ready
    d2_ready = "D2_LIFECYCLE" in ready
    core_ready = "CORE_PROFILE" in ready
    xsec_ready = "CROSS_SECTION" in ready
    rps_pulse_ready = "RPS_PULSE_GROUPS" in ready
    loo_ready = "R03_SECTOR_LOO" in ready

    module_readiness = {
        "CORE_PROFILE": core_ready,
        "CROSS_SECTION": xsec_ready,
        "RPS_PULSE_GROUPS": rps_pulse_ready,
        "FOCUS_FORMAL": d0_launch_rec_ready,
        "D1": d1_ready,
        "D2_LIFECYCLE": d2_ready,
        "R03_SECTOR_LOO": loo_ready,
    }

    # 1. 批量读取当日 RAW / QFQ capture、Core/Profile、Cross-Section、官方相邻日 RPS、风险、Priority
    cursor.execute(
        """
        WITH syms AS (
            SELECT unnest(%s::text[]) AS source_symbol
        ), curr_raw AS (
            SELECT r.id, r.source_symbol, r.raw_source_capture_id, r.qfq_source_capture_id
            FROM stock.source_raw_daily r
            WHERE r.session_date = %s AND r.source_symbol = ANY(%s::text[])
        ), prev_raw AS (
            SELECT r.source_symbol, r.qfq_source_capture_id
            FROM stock.source_raw_daily r
            JOIN stock.source_captures pqc
              ON pqc.capture_id = r.qfq_source_capture_id
             AND pqc.provider = 'BAOSTOCK'
             AND pqc.range_end_session <= %s
            WHERE %s::date IS NOT NULL
              AND r.session_date = %s
              AND r.source_symbol = ANY(%s::text[])
        ), pulse_latest AS (
            SELECT DISTINCT ON (pt.source_symbol)
                   pt.source_symbol,
                   pt.rps5_change_state,
                   pt.rps20_change_state
            FROM stock.source_rps_pulse_t0_change_facts pt
            WHERE %s
              AND %s::date IS NOT NULL
              AND pt.target_session = %s
              AND pt.previous_session = %s
              AND pt.source_symbol = ANY(%s::text[])
            ORDER BY pt.source_symbol, pt.recorded_at DESC
        )
        SELECT s.source_symbol,
               qc.capture_id AS qfq_capture_id,
               p.profile_statuses[array_position(p.profile_field_ids, 'profile.trend')] AS trend,
               p.profile_qualities[array_position(p.profile_field_ids, 'profile.trend')] AS trend_quality,
               p.profile_statuses[array_position(p.profile_field_ids, 'profile.extension')] AS extension,
               p.profile_qualities[array_position(p.profile_field_ids, 'profile.extension')] AS extension_quality,
               x.rps5, x.rps5_quality, x.rps20, x.rps20_quality,
               px.rps5 AS prev_rps5, px.rps5_quality AS prev_rps5_quality,
               px.rps20 AS prev_rps20, px.rps20_quality AS prev_rps20_quality,
               pulse.rps5_change_state, pulse.rps20_change_state,
               r.risk_level, r.risk_quality, r.confirmed_reasons, r.possible_reasons,
               r.selected_episode_id,
               pri.priority_status, pri.priority_rank, pri.bucket AS priority_bucket
        FROM syms s
        LEFT JOIN curr_raw cr ON cr.source_symbol = s.source_symbol
        LEFT JOIN stock.source_captures qc
          ON qc.capture_id = cr.qfq_source_capture_id
         AND qc.provider = 'BAOSTOCK'
         AND qc.range_end_session <= %s
        LEFT JOIN stock.source_symbol_price_profiles p
          ON %s
         AND p.source_raw_id = cr.id
         AND p.target_session = %s
         AND p.source_symbol = s.source_symbol
         AND p.source_capture_id = qc.capture_id
         AND p.price_coordinate = 'FORWARD_ADJUSTED'
        LEFT JOIN stock.source_cross_section_day_facts x
          ON %s
         AND x.target_session = %s
         AND x.source_symbol = s.source_symbol
         AND x.price_capture_id = qc.capture_id
        LEFT JOIN prev_raw pr ON pr.source_symbol = s.source_symbol
        LEFT JOIN stock.source_cross_section_day_facts px
          ON %s
         AND %s::date IS NOT NULL
         AND px.target_session = %s
         AND px.source_symbol = s.source_symbol
         AND px.price_capture_id = pr.qfq_source_capture_id
        LEFT JOIN pulse_latest pulse ON pulse.source_symbol = s.source_symbol
        LEFT JOIN stock.stock_risk_day_facts r
          ON %s
         AND r.target_session = %s
         AND r.source_symbol = s.source_symbol
         AND r.coordinate_id IN (
             'BAOSTOCK_QFQ:' || qc.capture_id::text,
             'FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:' || qc.capture_id::text || ':' || s.source_symbol
         )
        LEFT JOIN stock.stock_priority_day_facts pri
          ON %s
         AND pri.target_session = %s
         AND pri.source_symbol = s.source_symbol
        """,
        (
            clean_symbols,
            session,
            clean_symbols,
            cutoff,
            prev_session,
            prev_session,
            clean_symbols,
            rps_pulse_ready,
            prev_session,
            session,
            prev_session,
            clean_symbols,
            cutoff,
            core_ready,
            session,
            xsec_ready,
            session,
            prev_xsec_ready,
            prev_session,
            prev_session,
            d2_ready,
            session,
            d2_ready,
            session,
        ),
    )
    cols = [c.name for c in cursor.description]
    base_by_sym: dict[str, dict[str, Any]] = {}
    qfq_cap_by_sym: dict[str, int | None] = {}
    for raw in cursor.fetchall():
        row = dict(zip(cols, raw, strict=True))
        sym = str(row["source_symbol"])
        qfq_cap = (
            int(row["qfq_capture_id"])
            if row.get("qfq_capture_id") is not None
            else None
        )
        qfq_cap_by_sym[sym] = qfq_cap
        # 严格校验 RPS 变化枚举（仅 0037 合法值）；若不在 T0 追踪池但前日跨截面合法可用，则附加相邻日数值差
        p_rps5_st = str(row.get("rps5_change_state") or "").upper()
        p_rps20_st = str(row.get("rps20_change_state") or "").upper()
        rps5_state = p_rps5_st if p_rps5_st in _VALID_RPS_CHANGE_STATES else None
        rps20_state = p_rps20_st if p_rps20_st in _VALID_RPS_CHANGE_STATES else None
        rps_change_source = (
            "RPS_PULSE_T0"
            if (rps5_state is not None or rps20_state is not None)
            else "NOT_AVAILABLE"
        )
        rps5_delta_1d: float | None = None
        rps20_delta_1d: float | None = None
        if (
            row.get("rps5_quality") == "OBSERVED"
            and row.get("prev_rps5_quality") == "OBSERVED"
            and row.get("rps5") is not None
            and row.get("prev_rps5") is not None
        ):
            rps5_delta_1d = round(float(row["rps5"]) - float(row["prev_rps5"]), 4)
            if rps5_state is None:
                rps5_state = (
                    "IMPROVED"
                    if rps5_delta_1d > 0
                    else "WORSENED"
                    if rps5_delta_1d < 0
                    else "UNCHANGED"
                )
                rps_change_source = "CROSS_SECTION_ADJACENT_DIFF"
        if (
            row.get("rps20_quality") == "OBSERVED"
            and row.get("prev_rps20_quality") == "OBSERVED"
            and row.get("rps20") is not None
            and row.get("prev_rps20") is not None
        ):
            rps20_delta_1d = round(float(row["rps20"]) - float(row["prev_rps20"]), 4)
            if rps20_state is None:
                rps20_state = (
                    "IMPROVED"
                    if rps20_delta_1d > 0
                    else "WORSENED"
                    if rps20_delta_1d < 0
                    else "UNCHANGED"
                )
                if rps_change_source == "NOT_AVAILABLE":
                    rps_change_source = "CROSS_SECTION_ADJACENT_DIFF"

        base_by_sym[sym] = {
            "qfq_capture_id": qfq_cap,
            "trend": row.get("trend") if core_ready else None,
            "trend_quality": (
                str(row.get("trend_quality") or "UNKNOWN")
                if core_ready
                else "NOT_COMPUTED"
            ),
            "extension": row.get("extension") if core_ready else None,
            "extension_quality": (
                str(row.get("extension_quality") or "UNKNOWN")
                if core_ready
                else "NOT_COMPUTED"
            ),
            "rps5": float(row["rps5"])
            if xsec_ready
            and row.get("rps5_quality") == "OBSERVED"
            and row.get("rps5") is not None
            else None,
            "rps5_quality": (
                str(row.get("rps5_quality") or "UNKNOWN")
                if xsec_ready
                else "NOT_COMPUTED"
            ),
            "rps20": float(row["rps20"])
            if xsec_ready
            and row.get("rps20_quality") == "OBSERVED"
            and row.get("rps20") is not None
            else None,
            "rps20_quality": (
                str(row.get("rps20_quality") or "UNKNOWN")
                if xsec_ready
                else "NOT_COMPUTED"
            ),
            "rps5_change_state": rps5_state
            or (
                "NOT_COMPUTED"
                if not (rps_pulse_ready or (xsec_ready and prev_xsec_ready))
                else "UNKNOWN"
            ),
            "rps20_change_state": rps20_state
            or (
                "NOT_COMPUTED"
                if not (rps_pulse_ready or (xsec_ready and prev_xsec_ready))
                else "UNKNOWN"
            ),
            "rps5_delta_1d": rps5_delta_1d,
            "rps20_delta_1d": rps20_delta_1d,
            "rps_change_source": rps_change_source,
            "risk_level": row.get("risk_level") if d2_ready else None,
            "risk_quality": (
                str(row.get("risk_quality") or "UNKNOWN")
                if d2_ready
                else "NOT_COMPUTED"
            ),
            "confirmed_reasons": list(row.get("confirmed_reasons") or ()),
            "possible_reasons": list(row.get("possible_reasons") or ()),
            "selected_episode_id": row.get("selected_episode_id"),
            "priority_status": (
                str(row.get("priority_status") or "UNKNOWN")
                if d2_ready
                else "NOT_COMPUTED"
            ),
            "priority_rank": int(row["priority_rank"])
            if d2_ready and row.get("priority_rank") is not None
            else None,
            "priority_bucket": int(row["priority_bucket"])
            if d2_ready and row.get("priority_bucket") is not None
            else None,
            "d0_state": "NOT_COMPUTED"
            if not (d0_launch_rec_ready or d0_pb_cont_ready)
            else "UNKNOWN",
            "d0_ready_scenarios": [],
            "d1_state": "NOT_COMPUTED" if not d1_ready else "UNKNOWN",
            "d1_new_structure_types": [],
            "anchor_quality": "NOT_COMPUTED" if not d1_ready else "UNKNOWN",
            "anchor_states": [],
            "d2_state": "NOT_COMPUTED" if not d2_ready else "UNKNOWN",
            "d2_primary_status": "NOT_COMPUTED" if not d2_ready else "UNKNOWN",
            "d2_scenario": None,
            "d2_display_maturity": None,
            "d2_tracking": None,
            "d2_health": None,
            "loo": {
                "status": "NOT_COMPUTED" if not loo_ready else "UNKNOWN",
                "reason": None,
                "support_board_id": None,
                "supports_current_board": None,
            },
        }

    # 2. 批量加载 D0 四场景正式准入（严格区分 FOCUS_FORMAL 与 D2_LIFECYCLE、同 QFQ capture 与上市段）
    if d0_launch_rec_ready or d0_pb_cont_ready:
        cursor.execute(
            """
            SELECT source_symbol, source_capture_id, history_window_start,
                   scenario, raw_state, admission_status
            FROM stock.source_d0_formal_admission_day_facts
            WHERE target_session = %s
              AND source_symbol = ANY(%s::text[])
              AND price_coordinate = 'FORWARD_ADJUSTED'
              AND scenario IN (
                  'LAUNCH_CONFIRM', 'RECOVERY_TURN',
                  'STRONG_PULLBACK', 'TREND_CONTINUE'
              )
            """,
            (session, clean_symbols),
        )
        d0_rows_by_sym: dict[str, list[tuple[str, str, str]]] = {}
        for sym, cap_id, hw_start, scen, rstate, astat in cursor.fetchall():
            sym_str = str(sym)
            qfq_cap = qfq_cap_by_sym.get(sym_str)
            ls_date = listing_start_by_symbol.get(sym_str)
            if qfq_cap is None or int(cap_id) != qfq_cap:
                continue
            if ls_date is None or hw_start is None or hw_start < ls_date:
                continue
            d0_rows_by_sym.setdefault(sym_str, []).append(
                (str(scen), str(rstate), str(astat))
            )
        for sym in clean_symbols:
            entry = base_by_sym[sym]
            rows_d0 = d0_rows_by_sym.get(sym, [])
            ready_scens: list[str] = []
            seen_scens: set[str] = set()
            has_unk = False
            for scen, rstate, astat in rows_d0:
                mod_ok = (
                    d0_launch_rec_ready
                    if scen in {"LAUNCH_CONFIRM", "RECOVERY_TURN"}
                    else d0_pb_cont_ready
                )
                if not mod_ok:
                    continue
                seen_scens.add(scen)
                if rstate == "TRUE" and astat == "READY":
                    ready_scens.append(scen)
                elif rstate == "UNKNOWN" or astat == "NOT_READY":
                    has_unk = True
            entry["d0_ready_scenarios"] = sorted(set(ready_scens))
            if ready_scens:
                entry["d0_state"] = "POSITIVE"
            elif (
                d0_launch_rec_ready
                and d0_pb_cont_ready
                and len(seen_scens) == 4
                and not has_unk
            ):
                entry["d0_state"] = "NEGATIVE"
            else:
                entry["d0_state"] = "UNKNOWN"

    # 3. 批量加载 D1 结构（按版本动态期望类型集合）与当日活跃观察锚
    if d1_ready:
        cursor.execute(
            """
            SELECT source_symbol, target_capture_id, history_window_start,
                   producer_version, structure_type, generation_state,
                   anchor_created_session
            FROM stock.source_d1_structure_day_facts
            WHERE target_session = %s
              AND source_symbol = ANY(%s::text[])
              AND price_coordinate = 'FORWARD_ADJUSTED'
            """,
            (session, clean_symbols),
        )
        d1_rows_by_sym: dict[str, list[tuple[str, str, str, date | None]]] = {}
        for sym, cap_id, hw_start, pver, stype, gstate, created_s in cursor.fetchall():
            sym_str = str(sym)
            qfq_cap = qfq_cap_by_sym.get(sym_str)
            ls_date = listing_start_by_symbol.get(sym_str)
            if qfq_cap is None or int(cap_id) != qfq_cap:
                continue
            if ls_date is None or hw_start is None or hw_start < ls_date:
                continue
            d1_rows_by_sym.setdefault(sym_str, []).append(
                (str(pver), str(stype), str(gstate), created_s)
            )

        cursor.execute(
            """
            SELECT source_symbol,
                   ARRAY_AGG(DISTINCT state ORDER BY state) AS states
            FROM stock.source_d1_anchor_day_observations
            WHERE target_session = %s
              AND source_symbol = ANY(%s::text[])
              AND comparability_status = 'COMPARABLE'
              AND quality = 'OBSERVED'
              AND is_active
            GROUP BY source_symbol
            """,
            (session, clean_symbols),
        )
        active_anchors_by_sym = {
            str(sym): [str(s) for s in (states or ()) if s]
            for sym, states in cursor.fetchall()
        }

        _expected_by_ver = {
            "STOCK_A_D1_BAOSTOCK_QFQ_R5": 10,
            "STOCK_A_D1_BAOSTOCK_QFQ_R4": 7,
            "STOCK_A_D1_BAOSTOCK_QFQ_R3": 5,
        }
        for sym in clean_symbols:
            entry = base_by_sym[sym]
            anchors = active_anchors_by_sym.get(sym, [])
            entry["anchor_states"] = anchors
            rows_d1 = d1_rows_by_sym.get(sym, [])
            if anchors:
                entry["anchor_quality"] = "OBSERVED"
            elif rows_d1:
                entry["anchor_quality"] = "OBSERVED"
            else:
                entry["anchor_quality"] = "UNKNOWN"

            new_types: list[str] = []
            versions: set[str] = set()
            seen_types: set[str] = set()
            has_unk = False
            for pver, stype, gstate, created_s in rows_d1:
                versions.add(pver)
                seen_types.add(stype)
                if gstate == "GENERATED" and created_s == session:
                    new_types.append(stype)
                elif gstate == "UNKNOWN":
                    has_unk = True
            entry["d1_new_structure_types"] = sorted(set(new_types))
            if new_types or anchors:
                entry["d1_state"] = "POSITIVE"
            elif (
                len(versions) == 1
                and next(iter(versions)) in _expected_by_ver
                and len(seen_types) == _expected_by_ver[next(iter(versions))]
                and not has_unk
            ):
                entry["d1_state"] = "NEGATIVE"
            else:
                entry["d1_state"] = "UNKNOWN"

    # 4. 批量加载 D2 正式生命周期主 episode
    if d2_ready:
        cursor.execute(
            """
            SELECT p.entity_id, p.primary_status, p.primary_episode_id,
                   s.scenario, s.display_maturity, s.tracking, s.health_value
            FROM stock.d2_primary_episode_day_facts p
            LEFT JOIN stock.d2_episode_day_states s
              ON s.entity_type = p.entity_type
             AND s.entity_id = p.entity_id
             AND s.session_date = p.session_date
             AND s.episode_id = p.primary_episode_id
            WHERE p.entity_type = 'STOCK'
              AND p.session_date = %s
              AND p.entity_id = ANY(%s::text[])
            """,
            (session, clean_symbols),
        )
        for (
            sym,
            pstatus,
            _peid,
            scen,
            dmat,
            tracking,
            health_val,
        ) in cursor.fetchall():
            sym_str = str(sym)
            entry = base_by_sym.get(sym_str)
            if entry is None:
                continue
            pstatus_str = str(pstatus or "UNKNOWN")
            entry["d2_primary_status"] = pstatus_str
            entry["d2_scenario"] = scen
            entry["d2_display_maturity"] = dmat
            entry["d2_tracking"] = tracking
            entry["d2_health"] = health_val
            if pstatus_str == "SELECTED" and str(tracking or "") == "ACTIVE":
                entry["d2_state"] = "POSITIVE"
            elif pstatus_str == "NOT_APPLICABLE" or (
                pstatus_str == "SELECTED"
                and tracking is not None
                and str(tracking) != "ACTIVE"
            ):
                entry["d2_state"] = "NEGATIVE"
            else:
                entry["d2_state"] = "UNKNOWN"

    # 5. 批量加载证券日级 R03_SECTOR_LOO（严格复用 limit_research.py::read_limit_board_context 同口径）
    if loo_ready:
        cursor.execute(
            """
            SELECT l.target_entity_id, l.support_status, l.reason_code,
                   l.algorithm_support_board_id
            FROM stock.r03_sector_loo_support_facts l
            WHERE l.trade_date = %s
              AND l.board_kind = %s
              AND l.target_entity_id = ANY(%s::text[])
              AND l.candidate_count = (
                  SELECT COUNT(*) FROM stock.r03_sector_loo_candidate_facts c
                  WHERE c.loo_fact_id = l.id
              )
              AND (l.support_status <> 'SELECTED' OR EXISTS (
                  SELECT 1 FROM stock.r03_sector_loo_candidate_facts c
                  WHERE c.loo_fact_id = l.id AND c.is_selected_support
                    AND c.board_id = l.algorithm_support_board_id
              ))
            """,
            (session, board_kind, clean_symbols),
        )
        for sym, sup_status, reason_code, sup_board_id in cursor.fetchall():
            sym_str = str(sym)
            entry = base_by_sym.get(sym_str)
            if entry is None:
                continue
            sup_str = str(sup_status or "UNKNOWN")
            sup_bid = str(sup_board_id) if sup_board_id is not None else None
            supports_curr = (
                sup_bid == board_native_id
                if sup_str == "SELECTED"
                else False
                if sup_str
                in {"NOT_SELECTED", "NOT_APPLICABLE", "NO_QUALIFIED_CANDIDATE"}
                else None
            )
            entry["loo"] = {
                "status": sup_str,
                "reason": reason_code,
                "support_board_id": sup_bid,
                "supports_current_board": supports_curr,
            }

    return base_by_sym, module_readiness


def _summarize_loo_context(
    *,
    symbols: Sequence[str],
    ctx_by_sym: Mapping[str, Mapping[str, Any]],
    loo_ready: bool,
) -> dict[str, Any]:
    """汇总选中板块内成员的证券日级 LOO 支持分布（明确声明 LOO 为证券日事实，不冒充板块级独立指标）。"""
    total = len(symbols)
    if not loo_ready:
        return {
            "status": "NOT_COMPUTED",
            "note": "LOO 为证券日独立事实（R03_SECTOR_LOO 当日未完成），不冒充板块级指标。",
            "evaluated_member_count": total,
            "supports_current_board_count": None,
            "supports_other_board_count": None,
            "not_selected_count": None,
            "unknown_count": total,
            "supports_current_board_ratio": None,
        }
    sup_curr = 0
    sup_other = 0
    not_sel = 0
    unk = 0
    for sym in symbols:
        loo = (ctx_by_sym.get(sym) or {}).get("loo") or {}
        st = str(loo.get("status") or "UNKNOWN")
        if st == "SELECTED":
            if loo.get("supports_current_board") is True:
                sup_curr += 1
            else:
                sup_other += 1
        elif st in {"NOT_SELECTED", "NOT_APPLICABLE", "NO_QUALIFIED_CANDIDATE"}:
            not_sel += 1
        else:
            unk += 1
    known = sup_curr + sup_other + not_sel
    return {
        "status": "COMPLETE"
        if unk == 0 and total > 0
        else "PARTIAL"
        if known > 0
        else "UNKNOWN",
        "note": "LOO 为证券日独立支持事实汇总，表示该组涨停/同类成员中被算法 LOO 选为本板块支持的占比，非板块级独立指标。",
        "evaluated_member_count": total,
        "supports_current_board_count": sup_curr,
        "supports_other_board_count": sup_other,
        "not_selected_count": not_sel,
        "unknown_count": unk,
        "supports_current_board_ratio": fraction_to_float(Fraction(sup_curr, known))
        if known > 0
        else None,
    }


def _classify_peer_structure_state(ctx: Mapping[str, Any]) -> str:
    """严格按 R2 §11.3 对未涨停同类执行三态结构判定（绝不把单维度趋势/缺证误判为无信号）。

    规则：
    - 任一正式结构维度（D0 正式准入 / D1 正式结构 / D2 活跃主 episode）为 POSITIVE → PEER_WITH_STRUCTURE_SIGNAL；
    - 全部三个正式结构维度均明确已证为 NEGATIVE → PEER_WITHOUT_STRUCTURE_SIGNAL；
    - 其余（任一维度 UNKNOWN 或 NOT_COMPUTED，即使趋势或 RPS 已观测）→ PEER_STRUCTURE_INPUT_UNKNOWN。
    """
    states = (
        str(ctx.get("d0_state") or "UNKNOWN"),
        str(ctx.get("d1_state") or "UNKNOWN"),
        str(ctx.get("d2_state") or "UNKNOWN"),
    )
    if any(s == "POSITIVE" for s in states):
        return "PEER_WITH_STRUCTURE_SIGNAL"
    if all(s == "NEGATIVE" for s in states):
        return "PEER_WITHOUT_STRUCTURE_SIGNAL"
    return "PEER_STRUCTURE_INPUT_UNKNOWN"


def _load_verified_industry_relations_in_cursor(
    cursor: Any,
    *,
    symbols: Sequence[str],
    listing_start_by_symbol: Mapping[str, date | None],
    clock: datetime,
) -> dict[str, list[dict[str, Any]]]:
    """只读查询成员在现役 catalyst_stock_relation 中严格核证的产业关联（需 VERIFIED 关系、ACCESSED 原文时钟与无已核反证）。"""
    from .limit_commonality_theme import classify_relation_evidence_tier

    clean_symbols = sorted({str(s) for s in symbols if s})
    if not clean_symbols:
        return {}
    cursor.execute(
        """
        SELECT DISTINCT sr.source_symbol, sr.listing_start, sr.relation_kind,
               sr.direction, sr.confidence,
               t.theme_id, t.name, te.role AS theme_event_role,
               ev.verification_status, ev.verification_at,
               ce.evidence_id, ce.url, ce.stance, ce.access_status,
               ce.retrieved_at, ce.access_attested_at,
               EXISTS (
                   SELECT 1
                   FROM stock.catalyst_event cev
                   JOIN stock.catalyst_evidence cce
                     ON cce.catalyst_event_id = cev.catalyst_event_id
                   WHERE cev.related_event_id = ev.catalyst_event_id
                     AND cev.relation_type = 'COUNTER'
                     AND cev.verification_status = 'VERIFIED'
                     AND cev.verification_at IS NOT NULL
                     AND cev.verification_at <= %s
                     AND cev.accepted_at <= %s
                     AND cce.access_status = 'ACCESSED'
                     AND cce.stance = 'SUPPORT'
                     AND cce.retrieved_at IS NOT NULL
                     AND cce.retrieved_at <= %s
                     AND cce.access_attested_at IS NOT NULL
                     AND cce.access_attested_at <= %s
               ) AS has_verified_counter
        FROM stock.catalyst_stock_relation sr
        JOIN stock.catalyst_evidence ce
          ON ce.catalyst_event_id = sr.catalyst_event_id
         AND ce.evidence_id = sr.evidence_id
         AND ce.accepted_at <= %s
        JOIN stock.catalyst_event ev
          ON ev.catalyst_event_id = sr.catalyst_event_id
         AND ev.accepted_at <= %s
        JOIN stock.catalyst_theme_event te
          ON te.catalyst_event_id = sr.catalyst_event_id
         AND te.linked_at <= %s
        JOIN stock.catalyst_theme t ON t.theme_id = te.theme_id
        WHERE sr.source_symbol = ANY(%s::text[])
          AND sr.updated_at <= %s
        ORDER BY sr.source_symbol, t.theme_id DESC
        """,
        (clock, clock, clock, clock, clock, clock, clock, clean_symbols, clock),
    )
    disputed_pairs: set[tuple[str, int]] = set()
    verified_rows: list[tuple[str, int, dict[str, Any]]] = []
    for (
        sym,
        ls_date,
        rel_kind,
        direction,
        confidence,
        tid,
        tname,
        te_role,
        ev_verdict,
        ev_ver_at,
        evi_id,
        evi_url,
        evi_stance,
        evi_access,
        evi_ret,
        evi_att,
        has_counter,
    ) in cursor.fetchall():
        sym_str = str(sym)
        expected_ls = listing_start_by_symbol.get(sym_str)
        if expected_ls is None or ls_date != expected_ls:
            continue
        tier, _reasons = classify_relation_evidence_tier(
            confidence=confidence,
            relation_kind=rel_kind,
            evidence_stance=evi_stance,
            access_status=evi_access,
            retrieved_at=evi_ret,
            access_attested_at=evi_att,
            event_verification_status=ev_verdict,
            event_verification_at=ev_ver_at,
            theme_event_role=te_role,
            has_verified_counter_event=bool(has_counter),
            clock=clock,
        )
        tid_int = int(tid)
        if tier == "DISPUTED_OR_COUNTER":
            disputed_pairs.add((sym_str, tid_int))
        elif tier == "VERIFIED":
            verified_rows.append(
                (
                    sym_str,
                    tid_int,
                    {
                        "theme_id": tid_int,
                        "theme_name": str(tname),
                        "relation_kind": str(rel_kind),
                        "direction": str(direction or "UNKNOWN"),
                        "evidence_id": int(evi_id),
                        "url": str(evi_url),
                        "relation_tier": "VERIFIED",
                        "access_attested_at": evi_att.isoformat()
                        if evi_att is not None
                        else None,
                        "verification_at": ev_ver_at.isoformat()
                        if ev_ver_at is not None
                        else None,
                    },
                )
            )
    out: dict[str, list[dict[str, Any]]] = {}
    seen_sym_theme: set[tuple[str, int]] = set()
    for sym_str, tid_int, payload in verified_rows:
        if (sym_str, tid_int) in disputed_pairs or (sym_str, tid_int) in seen_sym_theme:
            continue
        seen_sym_theme.add((sym_str, tid_int))
        out.setdefault(sym_str, []).append(payload)
    return out


def read_limit_commonality_members(
    config: Mapping[str, Any],
    *,
    session: date,
    cutoff: date,
    board_kind: str,
    board_native_id: str,
    member_scope: str = "LIMIT_UP",
    offset: int = 0,
    limit: int = 50,
    research_date: date | None = None,
    sessions: Sequence[date] | None = None,
    peer_category: str | None = None,
) -> dict[str, Any]:
    """有界读取选中板块当日涨停 T0 全组画像与成员明细，或专题内未涨停可评估同类成员（绝不写入正式选股/Focus/Cohort）。"""
    from .limit_commonality import (
        _fetch_commonality_rows_by_day_board,
        _load_sector_context_for_day_in_cursor,
        _research_day_cutoff_clock,
        commonality_schema_ready_in_cursor,
        resolve_r03_board_snapshots_in_cursor,
    )

    if session > cutoff:
        raise ValueError("查询日期超过研究截止")
    scope = str(member_scope or "LIMIT_UP").upper()
    if scope not in {"LIMIT_UP", "NON_LIMIT_UP"}:
        raise ValueError("member_scope 仅支持 LIMIT_UP / NON_LIMIT_UP")
    peer_cat_filter = str(peer_category).upper() if peer_category else None
    if peer_cat_filter is not None and peer_cat_filter not in _PEER_CATEGORIES:
        raise ValueError(
            "peer_category 仅支持 PEER_WITH_STRUCTURE_SIGNAL / PEER_WITHOUT_STRUCTURE_SIGNAL / PEER_STRUCTURE_INPUT_UNKNOWN"
        )

    prev_session: date | None = None
    if sessions:
        valid_sessions = [d for d in sessions if type(d) is date and d <= session]
        if len(valid_sessions) >= 2 and valid_sessions[-1] == session:
            prev_session = valid_sessions[-2]

    with _transaction(config, write=False) as (_, cursor, _):
        if not commonality_schema_ready_in_cursor(cursor):
            return {
                "view": "members",
                "member_scope": scope,
                "status": "NOT_DEPLOYED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
                "sector_context": {},
                "loo_summary": None,
            }

        snaps = resolve_r03_board_snapshots_in_cursor(cursor, session=session)
        snap_id = snaps.get(board_kind)
        if snap_id is None:
            return {
                "view": "members",
                "member_scope": scope,
                "status": "NOT_COMPUTED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
                "sector_context": {},
                "loo_summary": None,
            }

        cursor.execute(
            """
            SELECT c.board_name, m.source_symbol
            FROM stock.tdx_sector_catalog c
            LEFT JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
            WHERE c.snapshot_id = %s AND c.board_kind = %s AND c.board_native_id = %s
            ORDER BY m.source_symbol
            """,
            (snap_id, board_kind, board_native_id),
        )
        rows = cursor.fetchall()
        if not rows:
            return {
                "view": "members",
                "member_scope": scope,
                "status": "NOT_COMPUTED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
                "sector_context": {},
                "loo_summary": None,
            }
        board_name = str(rows[0][0] or board_native_id)
        member_symbols = [str(r[1]) for r in rows if r[1]]
        cutoff_clock = _research_day_cutoff_clock(research_date)

        # 统一有效性门禁：校选中组共性窄表是否当前有效（四桶齐全 + COMPLETE 台账 + 水位与快照一致）
        valid_by_key, _v_names, _v_snaps, _v_qual = (
            _fetch_commonality_rows_by_day_board(
                cursor,
                sessions=(session,),
                board_kind=board_kind,
                board_native_id=board_native_id,
                clock=cutoff_clock,
            )
        )
        valid_buckets = valid_by_key.get((session, board_kind, board_native_id), {})
        group_commonality_valid = all(
            b in valid_buckets for b in COMMONALITY_SECURITY_BOARDS
        )
        commonality_status = "VALID" if group_commonality_valid else "NOT_COMPUTED"
        member_view_status = (
            "AVAILABLE" if group_commonality_valid else "COMMONALITY_NOT_COMPUTED"
        )
        sector_ctx = _load_sector_context_for_day_in_cursor(
            cursor, session=session
        ).get((board_kind, board_native_id), {})

        # 读取当日覆盖元信息（供同域成交活动比例与名录枚举状态使用）
        cursor.execute(
            """
            SELECT directory_capture_id, stock_basic_capture_id, directory_status
            FROM stock.limit_research_coverage_day
            WHERE trade_date = %s AND NOT needs_refresh
            """,
            (session,),
        )
        cov_row = cursor.fetchone()
        dir_cap_id = cov_row[0] if cov_row else None
        basic_cap_id = cov_row[1] if cov_row else None
        dir_status = str(cov_row[2]) if cov_row and cov_row[2] else "NOT_COMPUTED"

        if scope == "LIMIT_UP":
            # 一次批量读取当前板块当日**全部确证 T0**（全组属性画像绝不按分页截断！）
            cursor.execute(
                """
                SELECT e.limit_event_id, e.source_symbol, e.listing_start, e.board_at_t0,
                       e.outside_roster, e.raw_limit_price, e.raw_t0_close,
                       e.t0_streak_exact, e.t0_streak_lower_bound, e.t0_one_word,
                       e.pre_ret5, e.pre_ret10, e.pre_ret20, e.pre_ret30,
                       e.pre_position20, e.pre_position20_quality,
                       e.t0_amount_ratio20, e.t0_amount_ratio20_quality,
                       e.birth_platform_breakout, e.birth_trend_acceleration,
                       e.birth_d2_scenario, e.birth_d2_status, e.birth_board_resonance,
                       e.t0_evidence_quality,
                       CASE WHEN rc.provider = 'BAOSTOCK'
                             AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                             AND r.amount_quality = 'OBSERVED'
                             AND r.amount_unit_status = 'CNY_VERIFIED'
                            THEN r.raw_amount END AS raw_amount,
                       CASE WHEN rc.provider = 'BAOSTOCK'
                             AND r.raw_turn_quality = 'OBSERVED'
                            THEN r.raw_turn_value END AS raw_turn,
                       COALESCE(b.code_name, sd.session_code_name) AS display_name,
                       latest_a.review_status, latest_a.summary AS review_summary
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day d
                  ON d.trade_date = e.t0_session AND NOT d.needs_refresh
                LEFT JOIN stock.source_raw_daily r
                  ON r.session_date = e.t0_session AND r.source_symbol = e.source_symbol
                 AND r.raw_source_capture_id = e.raw_source_capture_id
                LEFT JOIN stock.source_captures rc
                  ON rc.capture_id = r.raw_source_capture_id
                 AND rc.range_end_session <= %s
                LEFT JOIN LATERAL (
                    SELECT sb.code_name
                    FROM stock.source_baostock_stock_basic sb
                    WHERE sb.source_symbol = e.source_symbol
                      AND sb.source_capture_id = d.stock_basic_capture_id
                    LIMIT 1
                ) b ON TRUE
                LEFT JOIN LATERAL (
                    SELECT dir.session_code_name
                    FROM stock.source_baostock_session_directory dir
                    WHERE dir.session_date = e.t0_session
                      AND dir.source_symbol = e.source_symbol
                      AND dir.source_capture_id = d.directory_capture_id
                    LIMIT 1
                ) sd ON TRUE
                LEFT JOIN LATERAL (
                    SELECT a.review_status, a.summary
                    FROM stock.limit_catalyst_assessment a
                    WHERE a.limit_event_id = e.limit_event_id
                      AND (%s::date IS NULL OR a.research_date <= %s)
                      AND a.accepted_at <= %s
                    ORDER BY a.research_date DESC, a.accepted_at DESC
                    LIMIT 1
                ) latest_a ON TRUE
                WHERE e.t0_session = %s AND e.currently_confirmed
                  AND e.source_symbol = ANY(%s::text[])
                ORDER BY COALESCE(e.t0_streak_exact, e.t0_streak_lower_bound, 0) DESC,
                         e.limit_event_id ASC
                """,
                (
                    cutoff,
                    research_date,
                    research_date,
                    cutoff_clock,
                    session,
                    member_symbols,
                ),
            )
            cols = [c.name for c in cursor.description]
            all_t0_rows = [
                dict(zip(cols, raw, strict=True)) for raw in cursor.fetchall()
            ]
            total_int = len(all_t0_rows)
            all_t0_symbols = [str(r["source_symbol"]) for r in all_t0_rows]
            ls_by_sym_t0 = {
                str(r["source_symbol"]): (
                    r["listing_start"]
                    if isinstance(r.get("listing_start"), date)
                    else None
                )
                for r in all_t0_rows
            }

            # 一次批量加载该组全部确证 T0 的同日正式结构、RPS、风险、Priority 与 LOO
            signal_ctx_by_sym, module_readiness = (
                _load_formal_signals_and_context_batch_in_cursor(
                    cursor,
                    session=session,
                    prev_session=prev_session,
                    cutoff=cutoff,
                    symbols=all_t0_symbols,
                    listing_start_by_symbol=ls_by_sym_t0,
                    board_kind=board_kind,
                    board_native_id=board_native_id,
                )
            )
            loo_summary = _summarize_loo_context(
                symbols=all_t0_symbols,
                ctx_by_sym=signal_ctx_by_sym,
                loo_ready=bool(module_readiness.get("R03_SECTOR_LOO")),
            )

            # 计算全组冻结 T0 与同日当前有效属性分布（换页不变！）
            grp_exact_first = 0
            grp_exact_multi = 0
            grp_lb_multi = 0
            grp_unknown_streak = 0
            grp_raw_amount_sum = 0.0
            grp_raw_amount_known = 0
            roster_t0_amount_sum = 0.0
            roster_t0_amount_known = 0
            roster_t0_total = 0

            for r in all_t0_rows:
                ex = r.get("t0_streak_exact")
                lb = r.get("t0_streak_lower_bound")
                if ex == 1:
                    grp_exact_first += 1
                elif ex is not None and ex >= 2:
                    grp_exact_multi += 1
                elif ex is None and lb is not None and lb >= 2:
                    grp_lb_multi += 1
                else:
                    grp_unknown_streak += 1
                if r.get("raw_amount") is not None:
                    grp_raw_amount_sum += float(r["raw_amount"])
                    grp_raw_amount_known += 1
                if r.get("outside_roster") is False:
                    roster_t0_total += 1
                    if r.get("raw_amount") is not None:
                        roster_t0_amount_sum += float(r["raw_amount"])
                        roster_t0_amount_known += 1

            # R2 §12.3 同域成交活动比例（分子严限名录内 T0，分母严限同组名录内可评估成员）
            activity_ratio_summary: dict[str, Any]
            if dir_cap_id is None or not member_symbols:
                activity_ratio_summary = {
                    "status": "NOT_COMPUTED",
                    "reason": "ROSTER_NOT_ENUMERABLE",
                    "note": "成交额为配对交易金额，非资金净流入；当日名录不可枚举，无法计算同域可评估总体成交占比。",
                    "roster_t0_count": roster_t0_total,
                    "roster_t0_amount_sum": round(roster_t0_amount_sum, 2)
                    if roster_t0_amount_known > 0
                    else None,
                    "roster_t0_amount_known": roster_t0_amount_known,
                    "roster_t0_amount_unknown": roster_t0_total
                    - roster_t0_amount_known,
                    "assessable_member_count": None,
                    "assessable_amount_sum": None,
                    "assessable_amount_known": None,
                    "assessable_amount_unknown": None,
                    "t0_to_assessable_amount_ratio": None,
                }
            else:
                ev_all, _ls_all, in_dir_all = load_limit_symbol_evidence_in_cursor(
                    cursor,
                    session=session,
                    cutoff=cutoff,
                    symbols=member_symbols,
                    directory_capture_id=dir_cap_id,
                    stock_basic_capture_id=basic_cap_id,
                )
                assessable_roster_syms = sorted(
                    sym
                    for sym in member_symbols
                    if sym in in_dir_all
                    and _classify(ev_all.get(sym))
                    in {"close_limit_up", "close_not_limit_up"}
                )
                assess_amt_sum = 0.0
                assess_amt_known = 0
                if assessable_roster_syms:
                    cursor.execute(
                        """
                        SELECT COUNT(*) FILTER (
                                   WHERE rc.provider = 'BAOSTOCK'
                                     AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                                     AND r.amount_quality = 'OBSERVED'
                                     AND r.amount_unit_status = 'CNY_VERIFIED'
                                     AND r.raw_amount IS NOT NULL
                               ) AS known_cnt,
                               SUM(
                                   CASE WHEN rc.provider = 'BAOSTOCK'
                                         AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                                         AND r.amount_quality = 'OBSERVED'
                                         AND r.amount_unit_status = 'CNY_VERIFIED'
                                        THEN r.raw_amount END
                               ) AS amt_sum
                        FROM stock.source_raw_daily r
                        JOIN stock.source_captures rc
                          ON rc.capture_id = r.raw_source_capture_id
                         AND rc.range_end_session <= %s
                        WHERE r.session_date = %s
                          AND r.source_symbol = ANY(%s::text[])
                        """,
                        (cutoff, session, assessable_roster_syms),
                    )
                    arow = cursor.fetchone()
                    assess_amt_known = int(arow[0] or 0) if arow else 0
                    assess_amt_sum = (
                        float(arow[1]) if arow and arow[1] is not None else 0.0
                    )
                assess_cnt = len(assessable_roster_syms)
                assess_unk = assess_cnt - assess_amt_known
                t0_unk = roster_t0_total - roster_t0_amount_known
                ratio_computable = bool(
                    assess_cnt > 0
                    and assess_unk == 0
                    and t0_unk == 0
                    and assess_amt_sum > 0
                )
                activity_ratio_summary = {
                    "status": "AVAILABLE" if ratio_computable else "PARTIAL",
                    "reason": (
                        None
                        if ratio_computable
                        else "NO_ASSESSABLE_MEMBERS"
                        if assess_cnt == 0
                        else "ASSESSABLE_OR_T0_AMOUNT_INCOMPLETE"
                    ),
                    "note": "成交额为配对交易金额，非资金净流入；分子严限同域有效名录内确证T0（不含名录外extra），分母为同板块名录内可评估成员。",
                    "roster_t0_count": roster_t0_total,
                    "roster_t0_amount_sum": round(roster_t0_amount_sum, 2)
                    if roster_t0_amount_known > 0
                    else None,
                    "roster_t0_amount_known": roster_t0_amount_known,
                    "roster_t0_amount_unknown": t0_unk,
                    "assessable_member_count": assess_cnt,
                    "assessable_amount_sum": round(assess_amt_sum, 2)
                    if assess_amt_known > 0
                    else None,
                    "assessable_amount_known": assess_amt_known,
                    "assessable_amount_unknown": assess_unk,
                    "t0_to_assessable_amount_ratio": round(
                        roster_t0_amount_sum / assess_amt_sum, 6
                    )
                    if ratio_computable
                    else None,
                }

            group_profile = {
                "frozen_t0_distributions": {
                    "pre_ret5": summarize_numeric_distribution(
                        [r.get("pre_ret5") for r in all_t0_rows]
                    ),
                    "pre_ret10": summarize_numeric_distribution(
                        [r.get("pre_ret10") for r in all_t0_rows]
                    ),
                    "pre_ret20": summarize_numeric_distribution(
                        [r.get("pre_ret20") for r in all_t0_rows]
                    ),
                    "pre_ret30": summarize_numeric_distribution(
                        [r.get("pre_ret30") for r in all_t0_rows]
                    ),
                    "pre_position20": summarize_numeric_distribution(
                        [
                            r.get("pre_position20")
                            if r.get("pre_position20_quality")
                            in {"NON_PIT", "OBSERVED"}
                            else None
                            for r in all_t0_rows
                        ]
                    ),
                    "t0_amount_ratio20": summarize_numeric_distribution(
                        [
                            r.get("t0_amount_ratio20")
                            if r.get("t0_amount_ratio20_quality") == "OBSERVED"
                            else None
                            for r in all_t0_rows
                        ]
                    ),
                    "raw_amount": summarize_numeric_distribution(
                        [r.get("raw_amount") for r in all_t0_rows], digits=2
                    ),
                    "raw_turn": summarize_numeric_distribution(
                        [r.get("raw_turn") for r in all_t0_rows]
                    ),
                    "streak": {
                        "total_count": total_int,
                        "exact_first_count": grp_exact_first,
                        "exact_multi_count": grp_exact_multi,
                        "lower_bound_multi_count": grp_lb_multi,
                        "unknown_count": grp_unknown_streak,
                    },
                    "one_word": summarize_categorical_distribution(
                        [r.get("t0_one_word") for r in all_t0_rows]
                    ),
                    "board_at_t0": summarize_categorical_distribution(
                        [r.get("board_at_t0") for r in all_t0_rows]
                    ),
                    "birth_platform_breakout": summarize_categorical_distribution(
                        [
                            "TRUE"
                            if r.get("birth_platform_breakout") is True
                            else "FALSE"
                            if r.get("birth_platform_breakout") is False
                            else None
                            for r in all_t0_rows
                        ]
                    ),
                    "birth_trend_acceleration": summarize_categorical_distribution(
                        [
                            "TRUE"
                            if r.get("birth_trend_acceleration") is True
                            else "FALSE"
                            if r.get("birth_trend_acceleration") is False
                            else None
                            for r in all_t0_rows
                        ]
                    ),
                    "birth_d2_scenario": summarize_categorical_distribution(
                        [r.get("birth_d2_scenario") for r in all_t0_rows]
                    ),
                    "birth_board_resonance": summarize_categorical_distribution(
                        [
                            "TRUE"
                            if r.get("birth_board_resonance") is True
                            else "FALSE"
                            if r.get("birth_board_resonance") is False
                            else None
                            for r in all_t0_rows
                        ]
                    ),
                },
                "current_signal_distributions": {
                    "module_readiness": module_readiness,
                    "d0_state": summarize_categorical_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "d0_state"
                            )
                            for r in all_t0_rows
                        ]
                    ),
                    "d1_state": summarize_categorical_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "d1_state"
                            )
                            for r in all_t0_rows
                        ]
                    ),
                    "d2_state": summarize_categorical_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "d2_state"
                            )
                            for r in all_t0_rows
                        ]
                    ),
                    "rps5": summarize_numeric_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "rps5"
                            )
                            for r in all_t0_rows
                        ],
                        digits=2,
                    ),
                    "rps20": summarize_numeric_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "rps20"
                            )
                            for r in all_t0_rows
                        ],
                        digits=2,
                    ),
                    "trend": summarize_categorical_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "trend"
                            )
                            if signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "trend_quality"
                            )
                            == "OBSERVED"
                            else None
                            for r in all_t0_rows
                        ]
                    ),
                    "risk_level": summarize_categorical_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "risk_level"
                            )
                            if signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "risk_quality"
                            )
                            == "OBSERVED"
                            else None
                            for r in all_t0_rows
                        ]
                    ),
                    "priority_status": summarize_categorical_distribution(
                        [
                            signal_ctx_by_sym.get(str(r["source_symbol"]), {}).get(
                                "priority_status"
                            )
                            for r in all_t0_rows
                        ]
                    ),
                },
                "activity_ratio": activity_ratio_summary,
            }

            # 分页切取当前页成员，同时独立统计当前页摘要
            page_rows = all_t0_rows[offset : offset + limit]
            items = []
            exact_first = 0
            multi_streak = 0
            unknown_streak = 0
            raw_amount_sum = 0.0
            raw_amount_known = 0
            for r in page_rows:
                sym = str(r["source_symbol"])
                ctx = signal_ctx_by_sym.get(sym, {})
                if r.get("t0_streak_exact") == 1:
                    exact_first += 1
                elif (r.get("t0_streak_exact") or 0) >= 2 or (
                    r.get("t0_streak_lower_bound") or 0
                ) >= 2:
                    multi_streak += 1
                else:
                    unknown_streak += 1
                if r.get("raw_amount") is not None:
                    raw_amount_sum += float(r["raw_amount"])
                    raw_amount_known += 1
                items.append(
                    {
                        **r,
                        "listing_start": r["listing_start"].isoformat()
                        if isinstance(r.get("listing_start"), date)
                        else None,
                        "raw_limit_price": float(r["raw_limit_price"])
                        if r.get("raw_limit_price") is not None
                        else None,
                        "raw_t0_close": float(r["raw_t0_close"])
                        if r.get("raw_t0_close") is not None
                        else None,
                        "pre_ret5": float(r["pre_ret5"])
                        if r.get("pre_ret5") is not None
                        else None,
                        "pre_ret10": float(r["pre_ret10"])
                        if r.get("pre_ret10") is not None
                        else None,
                        "pre_ret20": float(r["pre_ret20"])
                        if r.get("pre_ret20") is not None
                        else None,
                        "pre_ret30": float(r["pre_ret30"])
                        if r.get("pre_ret30") is not None
                        else None,
                        "pre_position20": float(r["pre_position20"])
                        if r.get("pre_position20") is not None
                        else None,
                        "t0_amount_ratio20": float(r["t0_amount_ratio20"])
                        if r.get("t0_amount_ratio20") is not None
                        else None,
                        "raw_amount": float(r["raw_amount"])
                        if r.get("raw_amount") is not None
                        else None,
                        "raw_turn": float(r["raw_turn"])
                        if r.get("raw_turn") is not None
                        else None,
                        "daily_context": ctx,
                        "review_status": r.get("review_status") or "PENDING",
                    }
                )
            return {
                "view": "members",
                "member_scope": "LIMIT_UP",
                "status": member_view_status,
                "commonality_status": commonality_status,
                "commonality_note": (
                    None
                    if group_commonality_valid
                    else "该板块共性聚合未完成或上游已更新待刷新，当前仅展示独立现役 T0 事实，不代表组共性已完成。"
                ),
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "snapshot_id": snap_id,
                "source_time_quality": "NON_PIT",
                "directory_status": dir_status,
                "roster_enumerable": dir_cap_id is not None,
                "sector_context": sector_ctx,
                "loo_summary": loo_summary,
                "total": total_int,
                "offset": offset,
                "limit": limit,
                "profile_summary": {
                    "group_total_count": total_int,
                    "group_exact_first_count": grp_exact_first,
                    "group_multi_streak_count": grp_exact_multi + grp_lb_multi,
                    "group_exact_multi_streak_count": grp_exact_multi,
                    "group_lower_bound_multi_streak_count": grp_lb_multi,
                    "group_unknown_streak_count": grp_unknown_streak,
                    "group_raw_amount_sum": round(grp_raw_amount_sum, 2)
                    if grp_raw_amount_known > 0
                    else None,
                    "group_raw_amount_known": grp_raw_amount_known,
                    "group_raw_amount_unknown": total_int - grp_raw_amount_known,
                    "page_exact_first_count": exact_first,
                    "page_multi_streak_count": multi_streak,
                    "page_unknown_streak_count": unknown_streak,
                    "page_raw_amount_sum": round(raw_amount_sum, 2)
                    if raw_amount_known
                    else None,
                    "page_raw_amount_known": raw_amount_known,
                    "page_raw_amount_unknown": len(page_rows) - raw_amount_known,
                    "group_profile": group_profile,
                },
                "items": items,
            }

        # NON_LIMIT_UP：专题内未涨停同类观察（有界读取选中板块成员，绝不触发全市场扫描，绝不写正式选股）
        if cov_row is None:
            return {
                "view": "members",
                "member_scope": "NON_LIMIT_UP",
                "status": "NOT_COMPUTED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
                "sector_context": sector_ctx,
                "loo_summary": None,
            }

        cursor.execute(
            """
            SELECT source_symbol
            FROM stock.limit_research_event
            WHERE t0_session = %s AND currently_confirmed
              AND source_symbol = ANY(%s::text[])
            """,
            (session, member_symbols),
        )
        confirmed_in_board = {str(r[0]) for r in cursor.fetchall()}
        ev_by_sym, ls_by_sym, in_dir_syms = load_limit_symbol_evidence_in_cursor(
            cursor,
            session=session,
            cutoff=cutoff,
            symbols=member_symbols,
            directory_capture_id=dir_cap_id,
            stock_basic_capture_id=basic_cap_id,
        )

        # 名录可枚举时严限名录内已证 close_not_limit_up；名录不可枚举时保独立已证非涨停观察子集并显式标明
        has_dir = dir_cap_id is not None
        non_limit_symbols = sorted(
            sym
            for sym in member_symbols
            if sym not in confirmed_in_board
            and (not has_dir or sym in in_dir_syms)
            and _classify(ev_by_sym.get(sym)) == "close_not_limit_up"
        )
        scope_note = (
            "专题内未涨停同类观察（名录内已证可评估非涨停板块成员；不以板块成员冒充已证产业关联，不写入原正式选股/Focus/Cohort）"
            if has_dir
            else "专题内未涨停同类观察（当日名录不可枚举，当前为独立已证非涨停观察子集，不代表完整名录内分母；不写入原正式选股/Focus/Cohort）"
        )
        if not non_limit_symbols:
            return {
                "view": "members",
                "member_scope": "NON_LIMIT_UP",
                "status": member_view_status,
                "commonality_status": commonality_status,
                "commonality_note": (
                    None
                    if group_commonality_valid
                    else "该板块共性聚合未完成或上游已更新待刷新，当前仅展示独立现役可评估非涨停成员。"
                ),
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "snapshot_id": snap_id,
                "source_time_quality": "NON_PIT",
                "directory_status": dir_status,
                "roster_enumerable": has_dir,
                "scope_note": scope_note,
                "sector_context": sector_ctx,
                "loo_summary": None,
                "total": 0,
                "filtered_total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": {
                    "group_non_limit_total": 0,
                    "group_with_signal": 0,
                    "group_without_signal": 0,
                    "group_structure_unknown": 0,
                    "page_with_signal": 0,
                    "page_without_signal": 0,
                    "page_structure_unknown": 0,
                },
            }

        # 一次有界批量读取该板块全部未涨停可评估成员的正式信号（用于全组三态统计与精确筛选）
        all_peer_ctx, module_readiness = (
            _load_formal_signals_and_context_batch_in_cursor(
                cursor,
                session=session,
                prev_session=prev_session,
                cutoff=cutoff,
                symbols=non_limit_symbols,
                listing_start_by_symbol=ls_by_sym,
                board_kind=board_kind,
                board_native_id=board_native_id,
            )
        )
        loo_summary = _summarize_loo_context(
            symbols=non_limit_symbols,
            ctx_by_sym=all_peer_ctx,
            loo_ready=bool(module_readiness.get("R03_SECTOR_LOO")),
        )
        peer_cat_by_sym = {
            sym: _classify_peer_structure_state(all_peer_ctx.get(sym, {}))
            for sym in non_limit_symbols
        }
        grp_with_sig = sum(
            1 for c in peer_cat_by_sym.values() if c == "PEER_WITH_STRUCTURE_SIGNAL"
        )
        grp_without_sig = sum(
            1 for c in peer_cat_by_sym.values() if c == "PEER_WITHOUT_STRUCTURE_SIGNAL"
        )
        grp_unk = sum(
            1 for c in peer_cat_by_sym.values() if c == "PEER_STRUCTURE_INPUT_UNKNOWN"
        )

        # 确定性排序：有正式结构信号优先，其次无信号，其次未知，最后按代码稳定排序
        _cat_rank = {
            "PEER_WITH_STRUCTURE_SIGNAL": 0,
            "PEER_WITHOUT_STRUCTURE_SIGNAL": 1,
            "PEER_STRUCTURE_INPUT_UNKNOWN": 2,
        }
        filtered_syms = [
            sym
            for sym in non_limit_symbols
            if peer_cat_filter is None or peer_cat_by_sym[sym] == peer_cat_filter
        ]
        filtered_syms.sort(key=lambda s: (_cat_rank[peer_cat_by_sym[s]], s))
        filtered_total = len(filtered_syms)
        page_syms = filtered_syms[offset : offset + limit]

        raw_map: dict[str, dict[str, Any]] = {}
        verified_rels_by_sym: dict[str, list[dict[str, Any]]] = {}
        if page_syms:
            cursor.execute(
                """
                SELECT r.source_symbol,
                       CASE WHEN r.raw_close_quality = 'OBSERVED' THEN r.raw_close END AS raw_close,
                       CASE WHEN rc.provider = 'BAOSTOCK'
                             AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                             AND r.amount_quality = 'OBSERVED'
                             AND r.amount_unit_status = 'CNY_VERIFIED'
                            THEN r.raw_amount END AS raw_amount,
                       CASE WHEN rc.provider = 'BAOSTOCK'
                             AND r.raw_turn_quality = 'OBSERVED'
                            THEN r.raw_turn_value END AS raw_turn,
                       l.touched_limit_up,
                       COALESCE(b.code_name, sd.session_code_name) AS display_name
                FROM stock.source_raw_daily r
                JOIN stock.source_captures rc
                  ON rc.capture_id = r.raw_source_capture_id
                 AND rc.provider = 'BAOSTOCK'
                 AND rc.range_end_session <= %s
                LEFT JOIN stock.source_price_limit_day_facts l
                  ON l.target_session = r.session_date
                 AND l.source_symbol = r.source_symbol
                 AND l.source_capture_id = r.raw_source_capture_id
                LEFT JOIN stock.source_baostock_stock_basic b
                  ON b.source_symbol = r.source_symbol
                 AND b.source_capture_id = %s
                LEFT JOIN stock.source_baostock_session_directory sd
                  ON sd.session_date = r.session_date
                 AND sd.source_symbol = r.source_symbol
                 AND sd.source_capture_id = %s
                WHERE r.session_date = %s AND r.source_symbol = ANY(%s::text[])
                """,
                (cutoff, basic_cap_id, dir_cap_id, session, page_syms),
            )
            raw_map = {
                str(sym): {
                    "raw_close": float(cl) if cl is not None else None,
                    "raw_amount": float(amt) if amt is not None else None,
                    "raw_turn": float(turn) if turn is not None else None,
                    "touched_limit_up": touched,
                    "display_name": dname,
                }
                for sym, cl, amt, turn, touched, dname in cursor.fetchall()
            }
            verified_rels_by_sym = _load_verified_industry_relations_in_cursor(
                cursor,
                symbols=page_syms,
                listing_start_by_symbol=ls_by_sym,
                clock=cutoff_clock,
            )

        items = []
        for sym in page_syms:
            ctx = all_peer_ctx.get(sym, {})
            rm = raw_map.get(sym, {})
            ls_val = ls_by_sym.get(sym)
            vrels = verified_rels_by_sym.get(sym, [])
            items.append(
                {
                    "source_symbol": sym,
                    "listing_start": ls_val.isoformat()
                    if isinstance(ls_val, date)
                    else None,
                    "display_name": rm.get("display_name"),
                    "board": ev_by_sym[sym].board if sym in ev_by_sym else None,
                    "raw_close": rm.get("raw_close"),
                    "raw_amount": rm.get("raw_amount"),
                    "raw_turn": rm.get("raw_turn"),
                    "touched_limit_up": rm.get("touched_limit_up"),
                    "peer_category": peer_cat_by_sym[sym],
                    "relation_origin": (
                        "BOARD_MEMBER_AND_VERIFIED_INDUSTRY"
                        if vrels
                        else "BOARD_MEMBER_ONLY"
                    ),
                    "verified_industry_relations": vrels,
                    "daily_context": ctx,
                }
            )
        return {
            "view": "members",
            "member_scope": "NON_LIMIT_UP",
            "status": member_view_status,
            "commonality_status": commonality_status,
            "commonality_note": (
                None
                if group_commonality_valid
                else "该板块共性聚合未完成或上游已更新待刷新，当前仅展示独立现役可评估非涨停成员。"
            ),
            "target_session": session.isoformat(),
            "board_kind": board_kind,
            "board_native_id": board_native_id,
            "board_name": board_name,
            "snapshot_id": snap_id,
            "source_time_quality": "NON_PIT",
            "directory_status": dir_status,
            "roster_enumerable": has_dir,
            "scope_note": scope_note,
            "sector_context": sector_ctx,
            "loo_summary": loo_summary,
            "total": filtered_total,
            "group_total_unfiltered": len(non_limit_symbols),
            "peer_category_filter": peer_cat_filter,
            "offset": offset,
            "limit": limit,
            "items": items,
            "profile_summary": {
                "group_non_limit_total": len(non_limit_symbols),
                "group_with_signal": grp_with_sig,
                "group_without_signal": grp_without_sig,
                "group_structure_unknown": grp_unk,
                "page_with_signal": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_WITH_STRUCTURE_SIGNAL"
                ),
                "page_without_signal": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_WITHOUT_STRUCTURE_SIGNAL"
                ),
                "page_structure_unknown": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_STRUCTURE_INPUT_UNKNOWN"
                ),
                "module_readiness": module_readiness,
            },
        }
