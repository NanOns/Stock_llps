"""首页市场总览（温度计/机构Top10/高增长/Radar）、涨停复盘与申万板块查询模块。"""

from __future__ import annotations

from datetime import date
from typing import Any

from stock_a.pro_v2.api.common import (
    _clean_num,
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
    _pure_code,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope, sanitize_json_value
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.compute.thresholds import (
    HIGH_GROWTH_YOY_THRESHOLD,
    OVERVIEW_MAX_HIGH_GROWTH,
    OVERVIEW_MAX_INST_TOP,
    OVERVIEW_MAX_RADAR_SECTORS,
    OVERVIEW_MAX_RADAR_STOCKS,
)


def get_market_overview(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """首页总览：Radar（板块<=15、个股<=30）、Priority V1 Top 与 Near-Miss 摘要。"""
    as_of = _parse_date_param(query.get("trade_date"), "trade_date")
    with ctx.reader.leased_cursor() as leased:
        eff_date = as_of or leased.latest_trade_date
        if eff_date is None:
            raise LakeUninitializedError("当前快照暂无交易日数据")

        radar_stocks: list[dict[str, Any]] = []
        radar_sectors: list[dict[str, Any]] = []
        near_miss_top: list[dict[str, Any]] = []
        priority_top: list[dict[str, Any]] = []

        if leased.has_table("stock_radar_events") and leased.has_table(
            "dims/stock_basic"
        ):
            rd_src = leased.read_parquet_sql("stock_radar_events")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            for r in leased.cursor.execute(
                f"""
                SELECT r.entity_id, sb.name, r.event_type, r.scenario, r.priority_rank,
                       r.why_now, r.waiting_for, r.invalid_if, r.risk_level,
                       r.risk_lower_bound, r.risk_upper_bound, r.exposure_flags
                FROM {rd_src} r
                LEFT JOIN {sb_src} sb ON sb.ts_code = r.entity_id
                WHERE r.trade_date = ? AND r.entity_type = 'STOCK' AND r.is_primary_event = TRUE
                ORDER BY
                    CASE r.event_type
                        WHEN 'INVALIDATED' THEN 0
                        WHEN 'EXPIRED' THEN 1
                        WHEN 'EXITED' THEN 2
                        WHEN 'WEAKENED' THEN 3
                        WHEN 'UPGRADED' THEN 4
                        WHEN 'REENTERED' THEN 5
                        WHEN 'FIRST_ENROLLED' THEN 6
                        WHEN 'RISK_WORSENED' THEN 7
                        WHEN 'RISK_IMPROVED' THEN 8
                        ELSE 9
                    END ASC,
                    r.priority_group ASC,
                    COALESCE(r.priority_rank, 999999) ASC,
                    r.entity_id ASC
                LIMIT ?
                """,
                [eff_date, OVERVIEW_MAX_RADAR_STOCKS],
            ).fetchall():
                radar_stocks.append(
                    {
                        "ts_code": str(r[0]),
                        "name": str(r[1] or r[0]),
                        "event_type": r[2],
                        "scenario": r[3],
                        "priority_rank": int(r[4]) if r[4] is not None else None,
                        "why_now": r[5],
                        "waiting_for": r[6],
                        "invalid_if": r[7],
                        "risk_level": r[8],
                        "risk_lower_bound": r[9],
                        "risk_upper_bound": r[10],
                        "exposure_flags": [x for x in str(r[11] or "").split(",") if x],
                    }
                )

        if leased.has_table("sector_daily_metrics"):
            sec_src = leased.read_parquet_sql("sector_daily_metrics")
            for s in leased.cursor.execute(
                f"""
                SELECT sector_code, sector_name, qual_tier, rotation_state,
                       rs5_pct, rs20_pct, wilson_lower, limit_up_count, excess_limit_up
                FROM {sec_src}
                WHERE trade_date = ? AND sector_level = 'L2'
                ORDER BY
                    CASE qual_tier
                        WHEN 'CONFIRMED' THEN 0
                        WHEN 'WARM' THEN 1
                        WHEN 'PREWATCH' THEN 2
                        ELSE 3
                    END ASC,
                    COALESCE(rs20_pct, -1) DESC,
                    sector_code ASC
                LIMIT ?
                """,
                [eff_date, OVERVIEW_MAX_RADAR_SECTORS],
            ).fetchall():
                radar_sectors.append(
                    {
                        "sector_code": str(s[0]),
                        "sector_name": str(s[1] or s[0]),
                        "qual_tier": s[2],
                        "rotation_state": s[3],
                        "rs5_pct": _clean_num(s[4]),
                        "rs20_pct": _clean_num(s[5]),
                        "wilson_lower": _clean_num(s[6]),
                        "limit_up_count": int(s[7] or 0),
                        "excess_limit_up": _clean_num(s[8]),
                    }
                )

        if leased.has_table("stock_near_miss") and leased.has_table("dims/stock_basic"):
            nm_src = leased.read_parquet_sql("stock_near_miss")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            for n in leased.cursor.execute(
                f"""
                SELECT nm.ts_code, sb.name, nm.scenario, nm.failed_predicate_id,
                       nm.soft_kind, nm.actual_value, nm.threshold_value,
                       nm.distance, nm.tolerance, nm.normalized_distance
                FROM {nm_src} nm
                LEFT JOIN {sb_src} sb ON sb.ts_code = nm.ts_code
                WHERE nm.trade_date = ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY nm.ts_code
                    ORDER BY nm.normalized_distance ASC, nm.scenario ASC
                ) = 1
                ORDER BY nm.normalized_distance ASC, nm.ts_code ASC
                LIMIT ?
                """,
                [eff_date, OVERVIEW_MAX_RADAR_STOCKS],
            ).fetchall():
                near_miss_top.append(
                    {
                        "ts_code": str(n[0]),
                        "name": str(n[1] or n[0]),
                        "scenario": n[2],
                        "failed_predicate_id": n[3],
                        "soft_kind": n[4],
                        "actual_value": _clean_num(n[5]),
                        "threshold_value": _clean_num(n[6]),
                        "distance": _clean_num(n[7]),
                        "tolerance": _clean_num(n[8]),
                        "normalized_distance": _clean_num(n[9]),
                    }
                )

        if leased.has_table("daily_cross_section") and leased.has_table(
            "dims/stock_basic"
        ):
            cs_src = leased.read_parquet_sql("daily_cross_section")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            for p in leased.cursor.execute(
                f"""
                SELECT cs.ts_code, sb.name, cs.priority_v1_rank, cs.d0_signal,
                       cs.d1_structure, cs.d2_state, cs.rps20, cs.rps5_chg3,
                       cs.risk_lower_bound, cs.risk_upper_bound
                FROM {cs_src} cs
                LEFT JOIN {sb_src} sb ON sb.ts_code = cs.ts_code
                WHERE cs.trade_date = ? AND cs.priority_v1_rank IS NOT NULL
                ORDER BY cs.priority_v1_rank ASC
                LIMIT ?
                """,
                [eff_date, OVERVIEW_MAX_RADAR_STOCKS],
            ).fetchall():
                priority_top.append(
                    {
                        "ts_code": str(p[0]),
                        "name": str(p[1] or p[0]),
                        "priority_v1_rank": int(p[2]),
                        "d0_signal": p[3],
                        "d1_structure": p[4],
                        "d2_state": p[5],
                        "rps20": _clean_num(p[6]),
                        "rps5_chg3": _clean_num(p[7]),
                        "risk_lower_bound_rank": _clean_num(p[8]),
                        "risk_upper_bound_rank": _clean_num(p[9]),
                    }
                )

        thermometer: dict[str, Any] | None = None
        if leased.has_table("market_thermometer"):
            th_src = leased.read_parquet_sql("market_thermometer")
            th_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {th_src}"
                ).fetchall()
            }
            pct_cnt_expr = (
                "pct_sample_count" if "pct_sample_count" in th_cols else "NULL::INTEGER"
            )
            warmup_expr = (
                "warmup_status" if "warmup_status" in th_cols else "NULL::VARCHAR"
            )
            th_row = leased.cursor.execute(
                f"""
                SELECT regime_period, thermometer_eod, thermometer_full,
                       eod_dim_coverage, full_dim_coverage, mkt02_breadth_delta3,
                       market_env_label, raw_env_label, env_display_status,
                       trend_axis, breadth_axis, participation_axis, pressure_axis,
                       hsgt_channel_closed, hsgt_status, eod_ready, full_ready,
                       raw_hs300_trend, raw_style_scissor, raw_amount_ma20_yuan,
                       raw_advance_ratio, raw_seal_rate, raw_max_streak,
                       max_streak_is_lower_bound, raw_hsgt_net_m, raw_margin_delta_rzye,
                       pct_trend_scissor, pct_amount_ma20, pct_advance_ratio,
                       pct_limit_heat, pct_hsgt_net, pct_margin_delta, change_summary,
                       {pct_cnt_expr} AS pct_sample_count,
                       {warmup_expr} AS warmup_status
                FROM {th_src}
                WHERE trade_date = ?
                LIMIT 1
                """,
                [eff_date],
            ).fetchone()
            if th_row is not None:
                thermometer = {
                    "regime_period": th_row[0],
                    "thermometer_eod": _clean_num(th_row[1]),
                    "thermometer_full": _clean_num(th_row[2]),
                    "eod_dim_coverage": th_row[3],
                    "full_dim_coverage": th_row[4],
                    "mkt02_breadth_delta3": _clean_num(th_row[5]),
                    "market_env_label": th_row[6],
                    "raw_env_label": th_row[7],
                    "env_display_status": th_row[8],
                    "axes": {
                        "trend": th_row[9],
                        "breadth": th_row[10],
                        "participation": th_row[11],
                        "pressure": th_row[12],
                    },
                    "hsgt_channel_closed": bool(th_row[13]),
                    "hsgt_status": th_row[14],
                    "eod_ready": bool(th_row[15]),
                    "full_ready": bool(th_row[16]),
                    "pct_sample_count": int(th_row[33])
                    if th_row[33] is not None
                    else None,
                    "warmup_status": str(th_row[34])
                    if th_row[34] is not None
                    else None,
                    "dimensions": {
                        "trend_scissor": {
                            "pct250": _clean_num(th_row[26]),
                            "raw_hs300_trend": _clean_num(th_row[17]),
                            "raw_style_scissor": _clean_num(th_row[18]),
                        },
                        "amount_ma20": {
                            "pct250": _clean_num(th_row[27]),
                            "raw_amount_ma20_yuan": _clean_num(th_row[19]),
                        },
                        "advance_ratio": {
                            "pct250": _clean_num(th_row[28]),
                            "raw_advance_ratio": _clean_num(th_row[20]),
                        },
                        "limit_heat": {
                            "pct250": _clean_num(th_row[29]),
                            "raw_seal_rate": _clean_num(th_row[21]),
                            "raw_max_streak": _clean_num(th_row[22]),
                            "max_streak_is_lower_bound": bool(th_row[23]),
                        },
                        "hsgt_net": {
                            "pct250": _clean_num(th_row[30]),
                            "raw_hsgt_net_m": _clean_num(th_row[24]),
                        },
                        "margin_delta": {
                            "pct250": _clean_num(th_row[31]),
                            "raw_margin_delta_rzye": _clean_num(th_row[25]),
                        },
                    },
                    "change_summary": th_row[32],
                }

        inst_net_buy_top10: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/top_list_inst") and leased.has_table(
            "dims/stock_basic"
        ):
            ti_src = leased.read_parquet_sql("symbol_details/top_list_inst")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            for ir in leased.cursor.execute(
                f"""
                WITH dedup_1d AS (
                    SELECT DISTINCT ts_code, trade_date,
                           TRIM(CAST(exalter AS VARCHAR)) AS exalter_norm,
                           ROUND(COALESCE(buy, 0), 4) AS buy_r,
                           ROUND(COALESCE(sell, 0), 4) AS sell_r
                    FROM {ti_src}
                    WHERE trade_date = ?
                      AND board_span = '1D'
                      AND TRIM(CAST(exalter AS VARCHAR)) = '机构专用'
                )
                SELECT d.ts_code, sb.name,
                       SUM(d.buy_r) AS inst_buy_1d,
                       SUM(d.sell_r) AS inst_sell_1d,
                       SUM(d.buy_r - d.sell_r) AS inst_net_buy_1d,
                       COUNT(*) AS seat_count
                FROM dedup_1d d
                JOIN {sb_src} sb ON sb.ts_code = d.ts_code
                WHERE COALESCE(sb.is_bj, FALSE) = FALSE
                GROUP BY d.ts_code, sb.name
                HAVING SUM(d.buy_r - d.sell_r) > 0
                ORDER BY inst_net_buy_1d DESC, d.ts_code ASC
                LIMIT ?
                """,
                [eff_date, OVERVIEW_MAX_INST_TOP],
            ).fetchall():
                inst_net_buy_top10.append(
                    {
                        "ts_code": str(ir[0]),
                        "name": str(ir[1] or ir[0]),
                        "inst_buy_1d": _clean_num(ir[2]),
                        "inst_sell_1d": _clean_num(ir[3]),
                        "inst_net_buy_1d": _clean_num(ir[4]),
                        "dedup_seat_count": int(ir[5] or 0),
                    }
                )

        high_growth_turnaround: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/forecast_express") and leased.has_table(
            "dims/stock_basic"
        ):
            fe_src = leased.read_parquet_sql("symbol_details/forecast_express")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            # P0-20：首页高增长/扭亏清单覆盖 (prev_open_date, eff_date]，完整涵盖周末与节假日休市公告
            prev_open_date: date | None = None
            if leased.has_table("dims/trade_cal"):
                cal_src = leased.read_parquet_sql("dims/trade_cal")
                cal_cols = {
                    str(c[0])
                    for c in leased.cursor.execute(
                        f"DESCRIBE SELECT * FROM {cal_src}"
                    ).fetchall()
                }
                exch_filter = (
                    "AND UPPER(COALESCE(CAST(exchange AS VARCHAR), 'SSE')) = 'SSE'"
                    if "exchange" in cal_cols
                    else ""
                )
                prev_row = leased.cursor.execute(
                    f"""
                    SELECT MAX(CAST(trade_date AS DATE))
                    FROM {cal_src}
                    WHERE is_open = 1 {exch_filter}
                      AND CAST(trade_date AS DATE) < ?
                    """,
                    [eff_date],
                ).fetchone()
                if prev_row and isinstance(prev_row[0], date):
                    prev_open_date = prev_row[0]

            if prev_open_date is not None:
                ann_window_sql = "p.pit_ann_date > ? AND p.pit_ann_date <= ?"
                ann_window_params: list[Any] = [prev_open_date, eff_date]
            else:
                ann_window_sql = "p.pit_ann_date = ?"
                ann_window_params = [eff_date]

            fe_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {fe_src}"
                ).fetchall()
            }
            ihg_expr = (
                "is_high_growth" if "is_high_growth" in fe_cols else "NULL::BOOLEAN"
            )
            bs_expr = "basis_status" if "basis_status" in fe_cols else "NULL::VARCHAR"

            for gr in leased.cursor.execute(
                f"""
                WITH latest_by_kind AS (
                    SELECT ts_code, source_kind, end_date, pit_ann_date,
                           forecast_type, recomputed_yoy, is_turnaround,
                           {ihg_expr} AS is_high_growth,
                           {bs_expr} AS basis_status,
                           ROW_NUMBER() OVER (
                               PARTITION BY ts_code, source_kind, end_date
                               ORDER BY pit_ann_date DESC
                           ) AS kind_rn
                    FROM {fe_src}
                    WHERE pit_ann_date <= ?
                ),
                pref AS (
                    SELECT ts_code, source_kind, end_date, pit_ann_date,
                           forecast_type, recomputed_yoy, is_turnaround,
                           is_high_growth, basis_status,
                           ROW_NUMBER() OVER (
                               PARTITION BY ts_code, end_date
                               ORDER BY CASE WHEN source_kind = 'EXPRESS' THEN 0 ELSE 1 END ASC,
                                        pit_ann_date DESC
                           ) AS rn
                    FROM latest_by_kind
                    WHERE kind_rn = 1
                )
                SELECT p.ts_code, sb.name, p.source_kind, p.end_date, p.pit_ann_date,
                       p.forecast_type, p.recomputed_yoy, p.is_turnaround
                FROM pref p
                JOIN {sb_src} sb ON sb.ts_code = p.ts_code
                WHERE p.rn = 1
                  AND {ann_window_sql}
                  AND COALESCE(sb.is_bj, FALSE) = FALSE
                  AND COALESCE(CAST(p.basis_status AS VARCHAR), '') <> 'SAME_DAY_CONFLICT'
                  AND (
                      COALESCE(p.is_turnaround, FALSE) = TRUE
                      OR COALESCE(p.is_high_growth, FALSE) = TRUE
                      OR (p.is_high_growth IS NULL AND COALESCE(p.recomputed_yoy, -999) >= ?)
                  )
                ORDER BY COALESCE(p.is_turnaround, FALSE) DESC,
                         COALESCE(p.recomputed_yoy, -999) DESC,
                         p.ts_code ASC
                LIMIT ?
                """,
                [
                    eff_date,
                    *ann_window_params,
                    HIGH_GROWTH_YOY_THRESHOLD,
                    OVERVIEW_MAX_HIGH_GROWTH,
                ],
            ).fetchall():
                high_growth_turnaround.append(
                    {
                        "ts_code": str(gr[0]),
                        "name": str(gr[1] or gr[0]),
                        "source_kind": gr[2],
                        "end_date": gr[3].isoformat() if gr[3] else None,
                        "pit_ann_date": gr[4].isoformat() if gr[4] else None,
                        "forecast_type": gr[5],
                        "recomputed_yoy": _clean_num(gr[6]),
                        "is_turnaround": bool(gr[7]),
                    }
                )

        return build_v2_envelope(
            {
                "limits": {
                    "max_sectors": OVERVIEW_MAX_RADAR_SECTORS,
                    "max_stocks": OVERVIEW_MAX_RADAR_STOCKS,
                    "max_inst_top": OVERVIEW_MAX_INST_TOP,
                },
                "thermometer": thermometer,
                "inst_net_buy_top10": inst_net_buy_top10,
                "high_growth_turnaround": high_growth_turnaround,
                "radar_sectors": radar_sectors,
                "radar_stocks": radar_stocks,
                "priority_top": priority_top,
                "near_miss_top": near_miss_top,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
        )


def get_limit_up_board(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """涨停板汇总、双 ST 覆盖、事件下钻（1..30 期限截断防穿越）与分制度行业共性。"""
    td = _parse_date_param(query.get("trade_date"), "trade_date")
    as_of_param = _parse_date_param(query.get("as_of_date"), "as_of_date")
    horizon = _parse_int_param(query.get("horizon"), 5, min_value=1, max_value=30)
    exclude_st = _parse_bool_param(query.get("exclude_st"), default=False)
    board_group = (query.get("board_group") or "").strip().upper() or None
    raw_sym = (query.get("ts_code") or "").strip()
    ts_code = normalize_ts_code(raw_sym) if raw_sym else None

    with ctx.reader.leased_cursor() as leased:
        eff_date = td or leased.latest_trade_date
        # 防穿越截断日：显式传 as_of_date 则按该观察日截断；未传则默认取 latest_trade_date（查历史出生日可见已成熟收益）
        eff_as_of = as_of_param or leased.latest_trade_date or eff_date
        if eff_date is None:
            return build_v2_envelope(
                {
                    "state": "LEGALLY_EMPTY",
                    "coverage": [],
                    "events": [],
                    "commonality": [],
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=None,
            )

        if not (
            leased.has_table("limit_board_coverage_day")
            and leased.has_table("limit_events")
            and leased.has_table("dims/stock_basic")
            and leased.has_table("dims/trade_cal")
        ):
            return build_v2_envelope(
                {
                    "state": "NOT_COMPUTED",
                    "horizon": horizon,
                    "exclude_st": exclude_st,
                    "as_of_date": eff_as_of.isoformat() if eff_as_of else None,
                    "coverage": [],
                    "events": [],
                    "commonality": [],
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

        cov_src = leased.read_parquet_sql("limit_board_coverage_day")
        ev_src = leased.read_parquet_sql("limit_events")
        sec_src = (
            leased.read_parquet_sql("sector_daily_metrics")
            if leased.has_table("sector_daily_metrics")
            else None
        )
        sb_src = leased.read_parquet_sql("dims/stock_basic")
        cal_src = leased.read_parquet_sql("dims/trade_cal")

        cov_rows = leased.cursor.execute(
            f"""
            SELECT board_group, n_total, k_limit_up, n_total_ex_st, k_limit_up_ex_st,
                   st_limit_up_count, excluded_st, touched_not_closed,
                   limit_data_missing, unknown_outside_roster
            FROM {cov_src}
            WHERE trade_date = ?
            ORDER BY board_group ASC
            """,
            [eff_date],
        ).fetchall()
        coverage = [
            {
                "board_group": str(r[0]),
                "n_total": int(r[1] or 0),
                "k_limit_up": int(r[2] or 0),
                "n_total_ex_st": int(r[3] or 0),
                "k_limit_up_ex_st": int(r[4] or 0),
                "st_limit_up_count": int(r[5] or 0),
                "excluded_st": int(r[6] or 0),
                "touched_not_closed": int(r[7] or 0),
                "limit_data_missing": int(r[8] or 0),
                "unknown_outside_roster": int(r[9] or 0),
            }
            for r in cov_rows
        ]

        # 按 eff_as_of 截断计算有效已过交易日数，严格隐藏 > eff_as_of 才成熟的未来收益
        cal_rows = leased.cursor.execute(
            f"""
            SELECT DISTINCT trade_date
            FROM {cal_src}
            WHERE is_open = 1 AND trade_date <= ?
            ORDER BY trade_date ASC
            """,
            [eff_as_of],
        ).fetchall()
        open_dates = [r[0] for r in cal_rows]
        # P1-02：严禁 eff_as_of < eff_date 返回未来出生事件，亦严禁超出快照最新交易日虚构未来到期
        if (
            leased.latest_trade_date is not None
            and eff_as_of > leased.latest_trade_date
        ):
            eff_as_of = leased.latest_trade_date
        if eff_as_of < eff_date:
            raise ValueError(
                f"观察截止日 as_of({eff_as_of.isoformat()}) 不得早于事件出生日 trade_date({eff_date.isoformat()})"
            )
        sess_idx = {d: i for i, d in enumerate(open_dates)}
        as_of_idx = sess_idx.get(eff_as_of)
        if as_of_idx is None and open_dates:
            eligible_idx = [i for i, d in enumerate(open_dates) if d <= eff_as_of]
            as_of_idx = eligible_idx[-1] if eligible_idx else None

        where_parts = ["CAST(e.trade_date AS DATE) = ?"]
        params: list[Any] = [eff_date]
        if exclude_st:
            where_parts.append("(e.is_st IS NULL OR e.is_st = FALSE)")
        if board_group:
            where_parts.append("CAST(e.board_group AS VARCHAR) = ?")
            params.append(board_group)
        if ts_code:
            where_parts.append("CAST(e.ts_code AS VARCHAR) = ?")
            params.append(ts_code)

        # P1-C：动态探测 limit_events 与 sector_daily_metrics 实际列头，兼容旧快照并消费 Batch 2 新增列
        ev_actual_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"SELECT column_name FROM (DESCRIBE SELECT * FROM {ev_src})"
            ).fetchall()
        }
        ev_extra_exprs = [
            f"e.{col}" if col in ev_actual_cols else f"NULL AS {col}"
            for col in (
                "fwd_estimated_mask",
                "fwd_mfe_30d",
                "fwd_mae_30d",
                "fwd_mdd_30d",
                "fwd_ever_relimit",
            )
        ]

        ev_rows = leased.cursor.execute(
            f"""
            SELECT e.trade_date, e.ts_code, sb.name, e.board_group, e.is_st,
                   e.limit_regime_status, e.limit_reason, e.up_limit, e.down_limit,
                   e.raw_close, e.is_limit_up, e.is_limit_down,
                   e.is_broken_limit_up, e.is_one_word_up,
                   e.streak_days, e.streak_status, e.sw_l2_code,
                   e.prior_pattern, e.pre_ret5, e.pre_pos20,
                   e.fwd_ret_1d, e.fwd_ret_3d, e.fwd_ret_5d,
                   e.fwd_ret_10d, e.fwd_ret_20d, e.fwd_ret_30d,
                   e.fwd_maturity_mask, e.fwd_maturity_status, e.fwd_last_matured_date,
                   {", ".join(ev_extra_exprs)}
            FROM {ev_src} e
            LEFT JOIN {sb_src} sb ON CAST(e.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
            WHERE {" AND ".join(where_parts)}
            ORDER BY e.is_limit_up DESC NULLS LAST, e.streak_days DESC NULLS LAST, e.ts_code ASC
            LIMIT 500
            """,
            params,
        ).fetchall()

        # P1-02：按需读取 price_features_by_sym 计算所选任意 horizon（1..30）的真实逐日观察收益与状态
        pf_by_sym_date: dict[tuple[str, date], tuple[str, float | None]] = {}
        ev_codes = sorted({str(r[1]) for r in ev_rows if r[10] is True})
        if ev_codes and leased.has_table("price_features_by_sym"):
            pf_src = leased.read_parquet_sql("price_features_by_sym")
            placeholders = ",".join("?" for _ in ev_codes)
            pf_rows = leased.cursor.execute(
                f"""
                SELECT ts_code, trade_date, bar_state, hfq_close
                FROM {pf_src}
                WHERE ts_code IN ({placeholders})
                  AND trade_date >= ? AND trade_date <= ?
                """,
                [*ev_codes, eff_date, eff_as_of],
            ).fetchall()
            for p_code, p_td, p_st, p_cl in pf_rows:
                pf_by_sym_date[(str(p_code), p_td)] = (
                    str(p_st or "DATA_MISSING"),
                    _clean_num(p_cl),
                )

        events = []
        for r in ev_rows:
            ev_dt = r[0]
            ev_idx = sess_idx.get(ev_dt)
            avail_sessions = (
                max(0, as_of_idx - ev_idx)
                if (as_of_idx is not None and ev_idx is not None)
                else 0
            )
            is_lu = r[10] is True
            persisted_mask = int(r[26]) if r[26] is not None else 0
            fwd_map = {
                1: _clean_num(r[20])
                if (is_lu and avail_sessions >= 1 and (persisted_mask & 1))
                else None,
                3: _clean_num(r[21])
                if (is_lu and avail_sessions >= 3 and (persisted_mask & 2))
                else None,
                5: _clean_num(r[22])
                if (is_lu and avail_sessions >= 5 and (persisted_mask & 4))
                else None,
                10: _clean_num(r[23])
                if (is_lu and avail_sessions >= 10 and (persisted_mask & 8))
                else None,
                20: _clean_num(r[24])
                if (is_lu and avail_sessions >= 20 and (persisted_mask & 16))
                else None,
                30: _clean_num(r[25])
                if (is_lu and avail_sessions >= 30 and (persisted_mask & 32))
                else None,
            }
            cal_mask = 0
            if is_lu:
                for bit_i, h_val in enumerate((1, 3, 5, 10, 20, 30)):
                    if avail_sessions >= h_val:
                        cal_mask |= 1 << bit_i
            # 必须与持久化 fwd_maturity_mask 相交，非涨停事件强制归 0
            vis_mask = (cal_mask & persisted_mask) if is_lu else 0
            vis_status = (
                "NOT_APPLICABLE"
                if not is_lu
                else "NOT_DUE"
                if vis_mask == 0
                else "ALL_MATURED"
                if vis_mask == 63
                else "PARTIAL_MATURED"
            )
            # 任意 1..30 交易日独立逐日观察（第 2/7/29 日等均真实可读，严守 eff_as_of 截断）
            sel_ret: float | None = None
            sel_state = "NOT_APPLICABLE"
            if is_lu and ev_idx is not None:
                due_i = ev_idx + horizon
                if as_of_idx is None or due_i > as_of_idx or due_i >= len(open_dates):
                    sel_state = "NOT_DUE"
                else:
                    t0_info = pf_by_sym_date.get((str(r[1]), ev_dt))
                    due_dt = open_dates[due_i]
                    due_info = pf_by_sym_date.get((str(r[1]), due_dt))
                    t0_c = (
                        t0_info[1]
                        if (
                            t0_info
                            and t0_info[0] == "ACTUAL"
                            and t0_info[1]
                            and t0_info[1] > 0
                        )
                        else None
                    )
                    if t0_c is None or due_info is None:
                        sel_state = "DATA_MISSING"
                    elif due_info[0] == "ACTUAL" and due_info[1] and due_info[1] > 0:
                        sel_ret = float(due_info[1] / t0_c - 1.0)
                        sel_state = "ACTUAL"
                    elif due_info[0] == "SUSPENDED":
                        sel_state = "SUSPENDED"
                        # 停牌 <= 20 会话回溯最近 ACTUAL 价估价
                        for age in range(1, 21):
                            bi = due_i - age
                            if bi < ev_idx:
                                break
                            b_info = pf_by_sym_date.get((str(r[1]), open_dates[bi]))
                            if b_info is None:
                                break
                            if b_info[0] == "SUSPENDED":
                                continue
                            if b_info[0] == "ACTUAL" and b_info[1] and b_info[1] > 0:
                                sel_ret = float(b_info[1] / t0_c - 1.0)
                                sel_state = "SUSPENDED_ESTIMATED"
                            break
                    else:
                        sel_state = due_info[0]
            # 严守 eff_as_of 零前视：仅透出已到期期限的估价掩码；30 日完整路径摘要仅在 avail_sessions >= 30 时可见
            persisted_est_mask = int(r[29]) if r[29] is not None else 0
            vis_est_mask = (persisted_est_mask & vis_mask) if is_lu else 0
            path30_visible = is_lu and avail_sessions >= 30
            events.append(
                {
                    "trade_date": ev_dt.isoformat() if ev_dt else None,
                    "ts_code": str(r[1]),
                    "code": _pure_code(str(r[1])),
                    "name": str(r[2]) if r[2] else str(r[1]),
                    "board_group": str(r[3]) if r[3] else None,
                    "is_st": bool(r[4]) if r[4] is not None else None,
                    "limit_regime_status": str(r[5]) if r[5] else None,
                    "limit_reason": str(r[6]) if r[6] else None,
                    "up_limit": _clean_num(r[7]),
                    "down_limit": _clean_num(r[8]),
                    "raw_close": _clean_num(r[9]),
                    "is_limit_up": bool(r[10]) if r[10] is not None else None,
                    "is_limit_down": bool(r[11]) if r[11] is not None else None,
                    "is_broken_limit_up": bool(r[12]) if r[12] is not None else None,
                    "is_one_word_up": bool(r[13]) if r[13] is not None else None,
                    "streak_days": int(r[14]) if r[14] is not None else None,
                    "streak_status": str(r[15]) if r[15] else None,
                    "sw_l2_code": str(r[16]) if r[16] else None,
                    "prior_pattern": str(r[17]) if r[17] else None,
                    "pre_ret5": _clean_num(r[18]),
                    "pre_pos20": _clean_num(r[19]),
                    "fwd_ret_1d": fwd_map[1],
                    "fwd_ret_3d": fwd_map[3],
                    "fwd_ret_5d": fwd_map[5],
                    "fwd_ret_10d": fwd_map[10],
                    "fwd_ret_20d": fwd_map[20],
                    "fwd_ret_30d": fwd_map[30],
                    "fwd_maturity_mask": vis_mask,
                    "fwd_maturity_status": vis_status,
                    "fwd_estimated_mask": vis_est_mask,
                    "fwd_mfe_30d": _clean_num(r[30]) if path30_visible else None,
                    "fwd_mae_30d": _clean_num(r[31]) if path30_visible else None,
                    "fwd_mdd_30d": _clean_num(r[32]) if path30_visible else None,
                    "fwd_ever_relimit": (
                        bool(r[33]) if (path30_visible and r[33] is not None) else None
                    ),
                    "selected_horizon": horizon,
                    "selected_horizon_ret": sel_ret,
                    "selected_horizon_state": sel_state,
                }
            )

        lift_col = "commonality_lift_ex_st" if exclude_st else "commonality_lift"
        count_col = "limit_up_count_ex_st" if exclude_st else "limit_up_count"
        sec_actual_cols: set[str] = set()
        if sec_src is not None:
            sec_actual_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"SELECT column_name FROM (DESCRIBE SELECT * FROM {sec_src})"
                ).fetchall()
            }
        evo_suffix = "_ex_st" if exclude_st else ""
        evo_select_exprs = [
            f"{base}{evo_suffix}"
            if f"{base}{evo_suffix}" in sec_actual_cols
            else (
                base
                if (not exclude_st and base in sec_actual_cols)
                else f"NULL AS {base}{evo_suffix}"
            )
            for base in (
                "evolution_continued",
                "evolution_added",
                "evolution_left",
                "evolution_migrated_in",
                "evolution_migrated_out",
                "evolution_streak_days",
            )
        ]
        evo_status_expr = (
            "evolution_status"
            if "evolution_status" in sec_actual_cols
            else "NULL AS evolution_status"
        )
        comm_rows = (
            leased.cursor.execute(
                f"""
                SELECT sector_code, sector_name, member_count,
                       limit_up_count, limit_up_count_ex_st,
                       expected_limit_up, excess_limit_up,
                       expected_limit_up_ex_st, excess_limit_up_ex_st,
                       commonality_lift, commonality_lift_ex_st,
                       {", ".join(evo_select_exprs)},
                       {evo_status_expr}
                FROM {sec_src}
                WHERE trade_date = ? AND CAST(sector_level AS VARCHAR) = 'L2'
                  AND COALESCE({count_col}, 0) > 0
                ORDER BY {lift_col} DESC NULLS LAST, {count_col} DESC NULLS LAST, sector_code ASC
                LIMIT 100
                """,
                [eff_date],
            ).fetchall()
            if sec_src is not None
            else []
        )
        commonality = [
            {
                "sector_code": str(r[0]),
                "sector_name": str(r[1]) if r[1] else str(r[0]),
                "member_count": int(r[2] or 0),
                "limit_up_count": int(r[3] or 0),
                "limit_up_count_ex_st": int(r[4] or 0),
                "expected_limit_up": _clean_num(r[5]),
                "excess_limit_up": _clean_num(r[6]),
                "expected_limit_up_ex_st": _clean_num(r[7]),
                "excess_limit_up_ex_st": _clean_num(r[8]),
                "commonality_lift": _clean_num(r[9]),
                "commonality_lift_ex_st": _clean_num(r[10]),
                "evolution_continued": int(r[11]) if r[11] is not None else None,
                "evolution_added": int(r[12]) if r[12] is not None else None,
                "evolution_left": int(r[13]) if r[13] is not None else None,
                "evolution_migrated_in": int(r[14]) if r[14] is not None else None,
                "evolution_migrated_out": int(r[15]) if r[15] is not None else None,
                "evolution_streak_days": int(r[16]) if r[16] is not None else None,
                "evolution_status": str(r[17]) if r[17] is not None else None,
            }
            for r in comm_rows
        ]

        return build_v2_envelope(
            {
                "state": "READY"
                if (coverage or events or commonality)
                else "LEGALLY_EMPTY",
                "as_of_date": eff_as_of.isoformat() if eff_as_of else None,
                "exclude_st": exclude_st,
                "horizon": horizon,
                "coverage": coverage,
                "events": events,
                "commonality": commonality,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
        )


def get_sectors_board(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """申万 L1/L2/L3 行业强度、Wilson/三档资格、轮动状态、冻结篮子下钻与指定股 LOO 下钻。"""
    td = _parse_date_param(query.get("trade_date"), "trade_date")
    level = (query.get("sector_level") or "L2").strip().upper()
    if level not in {"L1", "L2", "L3"}:
        raise ValueError("sector_level 必须为 L1 / L2 / L3")
    sector_code = (query.get("sector_code") or "").strip() or None
    raw_sym = (query.get("ts_code") or "").strip()
    ts_code = normalize_ts_code(raw_sym) if raw_sym else None

    with ctx.reader.leased_cursor() as leased:
        eff_date = td or leased.latest_trade_date
        if eff_date is None:
            return build_v2_envelope(
                {
                    "state": "LEGALLY_EMPTY",
                    "sector_level": level,
                    "sectors": [],
                    "frozen_basket": [],
                    "stock_loo": None,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=None,
            )

        if not leased.has_table("sector_daily_metrics"):
            return build_v2_envelope(
                {
                    "state": "NOT_COMPUTED",
                    "sector_level": level,
                    "sectors": [],
                    "frozen_basket": [],
                    "stock_loo": None,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
            )

        sec_src = leased.read_parquet_sql("sector_daily_metrics")
        bk_src = (
            leased.read_parquet_sql("r03_frozen_baskets")
            if leased.has_table("r03_frozen_baskets")
            else None
        )
        cs_src = (
            leased.read_parquet_sql("daily_cross_section")
            if leased.has_table("daily_cross_section")
            else None
        )
        sb_src = (
            leased.read_parquet_sql("dims/stock_basic")
            if leased.has_table("dims/stock_basic")
            else None
        )

        sec_where = ["trade_date = ?", "CAST(sector_level AS VARCHAR) = ?"]
        sec_params: list[Any] = [eff_date, level]
        if sector_code:
            sec_where.append("CAST(sector_code AS VARCHAR) = ?")
            sec_params.append(sector_code)

        sec_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"DESCRIBE SELECT * FROM {sec_src}"
            ).fetchall()
        }
        mf_col_expr = (
            "moneyflow_net_yuan" if "moneyflow_net_yuan" in sec_cols else "NULL::DOUBLE"
        )
        sec_rows = leased.cursor.execute(
            f"""
            SELECT sector_code, sector_name, member_count, active_count,
                   rs5_pct, rs20_pct, breadth, ma20_width, top1_concentration,
                   wilson_lower, qual_tier, rotation_state,
                   has_suspended_birth_member, overlap_score, overlap_conflict_count,
                   limit_up_count, limit_up_count_ex_st,
                   expected_limit_up, excess_limit_up, commonality_lift, commonality_lift_ex_st,
                   evolution_continued, evolution_added, evolution_left,
                   evolution_migrated_in, evolution_migrated_out, evolution_streak_days,
                   median_pe_ttm_pct5y, {mf_col_expr} AS moneyflow_net_yuan
            FROM {sec_src}
            WHERE {" AND ".join(sec_where)}
            ORDER BY
                CASE CAST(qual_tier AS VARCHAR)
                    WHEN 'CONFIRMED' THEN 1
                    WHEN 'WARM' THEN 2
                    WHEN 'PREWATCH' THEN 3
                    WHEN 'NONE' THEN 4
                    ELSE 5
                END ASC,
                rs20_pct DESC NULLS LAST,
                wilson_lower DESC NULLS LAST,
                sector_code ASC
            """,
            sec_params,
        ).fetchall()
        sectors = [
            {
                "sector_code": str(r[0]),
                "sector_name": str(r[1]) if r[1] else str(r[0]),
                "member_count": int(r[2] or 0),
                "active_count": int(r[3] or 0),
                "rs5_pct": _clean_num(r[4]),
                "rs20_pct": _clean_num(r[5]),
                "breadth": _clean_num(r[6]),
                "ma20_width": _clean_num(r[7]),
                "top1_concentration": _clean_num(r[8]),
                "wilson_lower": _clean_num(r[9]),
                "qual_tier": str(r[10]) if r[10] else "UNKNOWN",
                "rotation_state": str(r[11]) if r[11] else "NONE",
                "has_suspended_birth_member": bool(r[12])
                if r[12] is not None
                else False,
                "overlap_score": _clean_num(r[13]),
                "overlap_conflict_count": int(r[14] or 0),
                "limit_up_count": int(r[15]) if r[15] is not None else None,
                "limit_up_count_ex_st": int(r[16]) if r[16] is not None else None,
                "expected_limit_up": _clean_num(r[17]),
                "excess_limit_up": _clean_num(r[18]),
                "commonality_lift": _clean_num(r[19]),
                "commonality_lift_ex_st": _clean_num(r[20]),
                "evolution_continued": int(r[21]) if r[21] is not None else None,
                "evolution_added": int(r[22]) if r[22] is not None else None,
                "evolution_left": int(r[23]) if r[23] is not None else None,
                "evolution_migrated_in": int(r[24]) if r[24] is not None else None,
                "evolution_migrated_out": int(r[25]) if r[25] is not None else None,
                "evolution_streak_days": int(r[26]) if r[26] is not None else None,
                "median_pe_ttm_pct5y": _clean_num(r[27]),
                "moneyflow_net_yuan": _clean_num(r[28]),
            }
            for r in sec_rows
        ]

        frozen_basket = []
        if sector_code and bk_src is not None and sb_src is not None:
            bk_rows = leased.cursor.execute(
                f"""
                SELECT b.event_id, b.ts_code, sb.name, b.birth_date, b.birth_price_source,
                       b.suspend_quote_age, b.weight, b.b_price, b.p_price,
                       b.in_s0_seed, b.in_u0_up, b.in_h0_strong,
                       b.seed_benchmark_ret, b.basket_benchmark_ret,
                       b.is_event_active, b.rotation_state, b.eval_age, b.accepted_once
                FROM {bk_src} b
                LEFT JOIN {sb_src} sb ON CAST(b.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
                WHERE b.trade_date = ? AND CAST(b.sector_level AS VARCHAR) = ?
                  AND CAST(b.sector_code AS VARCHAR) = ?
                ORDER BY b.ts_code ASC
                """,
                [eff_date, level, sector_code],
            ).fetchall()
            frozen_basket = [
                {
                    "event_id": str(r[0]),
                    "ts_code": str(r[1]),
                    "code": _pure_code(str(r[1])),
                    "name": str(r[2]) if r[2] else str(r[1]),
                    "birth_date": r[3].isoformat() if r[3] else None,
                    "birth_price_source": str(r[4]) if r[4] else None,
                    "suspend_quote_age": int(r[5] or 0),
                    "weight": _clean_num(r[6]),
                    "b_price": _clean_num(r[7]),
                    "p_price": _clean_num(r[8]),
                    "in_s0_seed": bool(r[9]) if r[9] is not None else None,
                    "in_u0_up": bool(r[10]) if r[10] is not None else None,
                    "in_h0_strong": bool(r[11]) if r[11] is not None else None,
                    "formation_r": _clean_num(r[12]),
                    "post_r": _clean_num(r[13]),
                    "is_event_active": bool(r[14]) if r[14] is not None else False,
                    "rotation_state": str(r[15]) if r[15] else None,
                    "eval_age": int(r[16]) if r[16] is not None else None,
                    "accepted_once": bool(r[17]) if r[17] is not None else False,
                }
                for r in bk_rows
            ]

        stock_loo = None
        if ts_code and cs_src is not None and sb_src is not None:
            loo_row = leased.cursor.execute(
                f"""
                SELECT cs.ts_code, sb.name, cs.sw_l1_code, cs.sw_l2_code, cs.sw_l3_code,
                       cs.sw_l2_loo_confirmed_raw, cs.r03_support_sector_code,
                       cs.r03_support_level, cs.r03_loo_qual_tier
                FROM {cs_src} cs
                LEFT JOIN {sb_src} sb ON CAST(cs.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
                WHERE cs.trade_date = ? AND CAST(cs.ts_code AS VARCHAR) = ?
                LIMIT 1
                """,
                [eff_date, ts_code],
            ).fetchone()
            if loo_row is not None:
                stock_loo = {
                    "ts_code": str(loo_row[0]),
                    "code": _pure_code(str(loo_row[0])),
                    "name": str(loo_row[1]) if loo_row[1] else str(loo_row[0]),
                    "sw_l1_code": str(loo_row[2]) if loo_row[2] else None,
                    "sw_l2_code": str(loo_row[3]) if loo_row[3] else None,
                    "sw_l3_code": str(loo_row[4]) if loo_row[4] else None,
                    "sw_l2_loo_confirmed_raw": _clean_num(loo_row[5]),
                    "r03_support_sector_code": str(loo_row[6]) if loo_row[6] else None,
                    "r03_support_level": str(loo_row[7]) if loo_row[7] else None,
                    "r03_loo_qual_tier": str(loo_row[8]) if loo_row[8] else None,
                }

        return build_v2_envelope(
            {
                "state": "READY" if sectors else "LEGALLY_EMPTY",
                "sector_level": level,
                "sectors": sectors,
                "frozen_basket": frozen_basket,
                "stock_loo": stock_loo,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
        )
