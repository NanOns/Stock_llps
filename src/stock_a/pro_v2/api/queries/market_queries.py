"""首页市场总览（温度计/RRG有效切换/综合强榜/涨停速览/机构Top10/高增长/观察池预警）、涨停复盘与申万板块查询模块（V3.2）。"""

from __future__ import annotations

from datetime import date
from typing import Any

from stock_a.pro_v2.api.common import (
    _clean_num,
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
    _pure_code,
    build_pit_name_cte,
    is_pit_latest_date,
    pit_display_name_sql,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.compute._common import sector_member_universe_duckdb_sql
from stock_a.pro_v2.compute.limit_commonality_engine import (
    _evaluate_birth_forward_path,
)
from stock_a.pro_v2.compute.thresholds import (
    HIGH_GROWTH_YOY_THRESHOLD,
    LIMIT_ACTIVE_OBSERVATION_SESSIONS,
    LIMIT_MAX_SUSPENSION_ESTIMATE_AGE,
    OVERVIEW_BREAKOUT_20D_MIN_AMR20,
    OVERVIEW_BREAKOUT_20D_MIN_DIST_HIGH20,
    OVERVIEW_FALLBACK_MIN_RPS20,
    OVERVIEW_MAX_HIGH_GROWTH,
    OVERVIEW_MAX_INST_TOP,
    OVERVIEW_MAX_RADAR_SECTORS,
    OVERVIEW_MAX_RADAR_STOCKS,
    OVERVIEW_SECTOR_FALLBACK_MIN_RS20,
    OVERVIEW_SECTOR_MAINLINE_MIN_SCORE,
    OVERVIEW_SECTOR_SURGE_MIN_LIFT,
    OVERVIEW_SECTOR_SURGE_MIN_LU_COUNT,
    SECTOR_TOP1_CONC_PENALTY_START,
)
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError
from stock_a.pro_v2.lake.schemas import (
    SAFETY_EVAL_ALL_VERIFIED,
    SCORE_TIER_FULL_4D,
    STREAK_STATUS_LOWER_BOUND,
)
from stock_a.pro_v2.scheduler.pg_state import connect_v2


def _opt_bool(val: Any) -> bool | None:
    return None if val is None else bool(val)


def _opt_int(val: Any) -> int | None:
    return None if val is None else int(val)


def _opt_str(val: Any) -> str | None:
    return None if val is None else str(val)


def _sse_filter_sql(cursor: Any, cal_src: str) -> str:
    cal_cols = {
        str(c[0])
        for c in cursor.execute(f"DESCRIBE SELECT * FROM {cal_src}").fetchall()
    }
    if "exchange" in cal_cols:
        return "AND UPPER(COALESCE(CAST(exchange AS VARCHAR), 'SSE')) = 'SSE'"
    return ""


def _build_pit_namechange_cte(leased: Any, eff_date: date) -> tuple[str, list[Any]]:
    """构造单日 PIT namechange CTE SQL 片段与绑定参数（委托 api.common.build_pit_name_cte 单一真相，闭合 P1-03）。"""
    cte_sql, params, _ = build_pit_name_cte(leased, eff_date)
    return cte_sql, params


def _pit_name_expr(leased: Any, eff_date: date, ts_code_col: str) -> str:
    """按日 PIT 证券简称展示表达式：历史日缺证回退证券代码，绝不泄露 stock_basic 最新名录（P1-03）。"""
    return pit_display_name_sql(
        ts_code_col,
        "sb.name",
        is_latest_date=is_pit_latest_date(
            eff_date, getattr(leased, "latest_trade_date", None)
        ),
    )


def _query_watch_pool_alerts_for_date(
    ctx: Any, eff_date: date
) -> tuple[list[dict[str, Any]], str]:
    """严格按 trade_date = eff_date（且 entry_date <= eff_date）从 PG 只读查询当日观察池预警，绝不泄露未来态。"""
    if getattr(ctx, "config", None) is None and getattr(ctx, "dsn", None) is None:
        return [], "PG_CONTEXT_UNAVAILABLE"
    alerts: list[dict[str, Any]] = []
    with connect_v2(
        config=getattr(ctx, "config", None),
        dsn=getattr(ctx, "dsn", None),
        read_only=True,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT wp.watch_id, wp.ts_code, wp.strategy_track, wp.entry_source,
                       wp.strategy_id, wp.entry_date, wp.watch_status, wp.exit_date,
                       wp.exit_reason,
                       wt.trade_date, wt.holding_sessions, wt.cum_return_hfq,
                       wt.current_drawdown_hfq, wt.alert_flags, wt.alert_valid_mask,
                       wt.track_signal_status
                FROM stock.watch_daily_track wt
                JOIN stock.watch_pool wp ON wp.watch_id = wt.watch_id
                WHERE wt.trade_date = %s
                  AND wp.entry_date <= %s
                  AND wp.watch_status <> 'UNDONE'
                  AND (wp.exit_date IS NULL OR wp.exit_date >= %s)
                  AND wt.track_signal_status IN ('ALERT_TRIGGERED', 'STOP_TRIGGERED')
                ORDER BY
                    CASE wt.track_signal_status WHEN 'STOP_TRIGGERED' THEN 0 ELSE 1 END ASC,
                    wp.ts_code ASC,
                    wp.watch_id ASC
                """,
                (eff_date, eff_date, eff_date),
            )
            for r in cur.fetchall():
                raw_st = str(r[6])
                ex_d = r[7]
                eff_st = (
                    "ACTIVE"
                    if (raw_st == "EXITED" and ex_d is not None and ex_d > eff_date)
                    else raw_st
                )
                alerts.append(
                    {
                        "watch_id": int(r[0]),
                        "ts_code": str(r[1]),
                        "strategy_track": str(r[2]),
                        "entry_source": str(r[3]),
                        "strategy_id": str(r[4] or ""),
                        "entry_date": r[5].isoformat()
                        if isinstance(r[5], date)
                        else str(r[5]),
                        "watch_status": eff_st,
                        "exit_date": (
                            ex_d.isoformat()
                            if (eff_st == "EXITED" and isinstance(ex_d, date))
                            else None
                        ),
                        "exit_reason": r[8] if eff_st == "EXITED" else None,
                        "trade_date": r[9].isoformat()
                        if isinstance(r[9], date)
                        else str(r[9]),
                        "holding_sessions": int(r[10] or 0),
                        "cum_return_hfq": _clean_num(r[11]),
                        "current_drawdown_hfq": _clean_num(r[12]),
                        "alert_flags": int(r[13] or 0),
                        "alert_valid_mask": int(r[14] or 0),
                        "track_signal_status": str(r[15]),
                    }
                )
    return alerts, "READY"


def get_market_overview(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/market/overview（V3.2）：温度计 + L2 RRG 有效切换/共性 Top 15 + 综合强榜/突破/预警 Top 30 + 涨停速览 + 机构 Top 10 + 高增长 Top 30。"""
    as_of = _parse_date_param(query.get("trade_date"), "trade_date")
    with ctx.reader.leased_cursor() as leased:
        eff_date = as_of or leased.latest_trade_date
        if eff_date is None:
            raise LakeUninitializedError("当前快照暂无交易日数据")

        # 1. 温度计（透出 warmup_status 与 pct_sample_count，闭合 P1-31b）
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
                    "pct_sample_count": _opt_int(th_row[33]),
                    "warmup_status": _opt_str(th_row[34]),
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

        # 2. L2 板块 RRG 有效旧象限切换 / 共性跃升 / 主线强势 Top 15（按 (sector_level, sector_code) 唯一去重）
        sector_signals: list[dict[str, Any]] = []
        sector_signals_total_count = 0
        if leased.has_table("sector_daily_metrics"):
            sec_src = leased.read_parquet_sql("sector_daily_metrics")
            sec_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {sec_src}"
                ).fetchall()
            }

            def _sc(col: str, cast_t: str = "DOUBLE") -> str:
                return col if col in sec_cols else f"NULL::{cast_t} AS {col}"

            sec_rows = leased.cursor.execute(
                f"""
                SELECT sector_level, sector_code, sector_name,
                       member_count, active_count,
                       rs5_pct, rs20_pct, breadth, ma20_width,
                       limit_up_count, excess_limit_up, commonality_lift,
                       {_sc("rrg_quadrant", "VARCHAR")},
                       {_sc("rrg_prev_quadrant", "VARCHAR")},
                       {_sc("rrg_quadrant_streak", "INTEGER")},
                       {_sc("rs_ratio")},
                       {_sc("rs_momentum")},
                       {_sc("sector_price_strength")},
                       {_sc("sector_strength_score")},
                       {_sc("moneyflow_net_ratio")},
                       {_sc("top1_amount_concentration")}
                FROM {sec_src}
                WHERE trade_date = ? AND CAST(sector_level AS VARCHAR) = 'L2'
                """,
                [eff_date],
            ).fetchall()

            sec_dedup: dict[tuple[str, str], dict[str, Any]] = {}
            for s in sec_rows:
                lv = str(s[0])
                code = str(s[1])
                q_cur = _opt_str(s[12])
                q_prev = _opt_str(s[13])
                lu_cnt = int(s[9] or 0)
                lift = _clean_num(s[11])
                p_str = _clean_num(s[17])
                f_str = _clean_num(s[18])
                rs20 = _clean_num(s[6])
                top1_conc = _clean_num(s[20])

                reasons: list[str] = []
                # 严格要求有效旧象限切换（排除首亮 UNKNOWN 误报，TDD §4.2）
                if q_prev in ("WEAKENING", "LAGGING") and q_cur in (
                    "LEADING",
                    "IMPROVING",
                ):
                    reasons.append(f"RRG_TURN:{q_prev}->{q_cur}")
                # R3-P1-18 & R3-P2-10：补齐 top1_amount_concentration <= 0.50 防独狼硬过滤，阈值收口至 thresholds.py
                if (
                    lift is not None
                    and lift >= OVERVIEW_SECTOR_SURGE_MIN_LIFT
                    and lu_cnt >= OVERVIEW_SECTOR_SURGE_MIN_LU_COUNT
                    and top1_conc is not None
                    and top1_conc <= SECTOR_TOP1_CONC_PENALTY_START
                ):
                    reasons.append("COMMONALITY_SURGE")
                main_score = f_str if f_str is not None else p_str
                if (
                    main_score is not None
                    and main_score >= OVERVIEW_SECTOR_MAINLINE_MIN_SCORE
                ) or (
                    main_score is None
                    and rs20 is not None
                    and rs20 >= OVERVIEW_SECTOR_FALLBACK_MIN_RS20
                ):
                    reasons.append("MAINLINE_STRONG")
                if not reasons:
                    continue

                key = (lv, code)
                if key not in sec_dedup:
                    sec_dedup[key] = {
                        "sector_level": lv,
                        "sector_code": code,
                        "sector_name": str(s[2] or code),
                        "member_count": int(s[3] or 0),
                        "active_count": int(s[4] or 0),
                        "rs5_pct": _clean_num(s[5]),
                        "rs20_pct": rs20,
                        "breadth": _clean_num(s[7]),
                        "ma20_width": _clean_num(s[8]),
                        "limit_up_count": lu_cnt,
                        "excess_limit_up": _clean_num(s[10]),
                        "commonality_lift": lift,
                        "rrg_quadrant": q_cur,
                        "rrg_prev_quadrant": q_prev,
                        "rrg_quadrant_streak": _opt_int(s[14]),
                        "rs_ratio": _clean_num(s[15]),
                        "rs_momentum": _clean_num(s[16]),
                        "sector_price_strength": p_str,
                        "sector_strength_score": f_str,
                        "moneyflow_net_ratio": _clean_num(s[19]),
                        "hit_reasons": reasons,
                    }
                else:
                    for rsn in reasons:
                        if rsn not in sec_dedup[key]["hit_reasons"]:
                            sec_dedup[key]["hit_reasons"].append(rsn)

            ordered_secs = sorted(
                sec_dedup.values(),
                key=lambda x: (
                    0
                    if any(r.startswith("RRG_TURN:") for r in x["hit_reasons"])
                    else 1,
                    0 if "COMMONALITY_SURGE" in x["hit_reasons"] else 1,
                    -(
                        x["sector_strength_score"]
                        if x["sector_strength_score"] is not None
                        else -1.0
                    ),
                    -(
                        x["sector_price_strength"]
                        if x["sector_price_strength"] is not None
                        else -1.0
                    ),
                    -(
                        x["commonality_lift"]
                        if x["commonality_lift"] is not None
                        else -1.0
                    ),
                    -(x["rs20_pct"] if x["rs20_pct"] is not None else -1.0),
                    x["sector_code"],
                ),
            )
            sector_signals_total_count = len(ordered_secs)
            sector_signals = ordered_secs[:OVERVIEW_MAX_RADAR_SECTORS]

        # 3. 观察池当日预警（PG 严格按 trade_date = eff_date 防未来泄漏）
        watch_pool_alerts, watch_alerts_status = _query_watch_pool_alerts_for_date(
            ctx, eff_date
        )
        # 补齐观察池预警证券名称（严格 PIT namechange 优先，防未来简称穿越）
        if watch_pool_alerts and leased.has_table("dims/stock_basic"):
            w_codes = sorted({w["ts_code"] for w in watch_pool_alerts})
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            nc_sql_w, nc_params_w = _build_pit_namechange_cte(leased, eff_date)
            ph = ",".join("?" for _ in w_codes)
            nm_rows = leased.cursor.execute(
                f"""
                WITH {nc_sql_w}
                SELECT sb.ts_code, {_pit_name_expr(leased, eff_date, "sb.ts_code")}
                FROM {sb_src} sb
                LEFT JOIN nc ON nc.ts_code = sb.ts_code
                WHERE sb.ts_code IN ({ph})
                """,
                [*nc_params_w, *w_codes],
            ).fetchall()
            nm_map = {str(r[0]): str(r[1] or r[0]) for r in nm_rows}
            for w in watch_pool_alerts:
                w["name"] = nm_map.get(w["ts_code"], w["ts_code"])

        # 4. 个股高价值信号聚合（综合强榜 / 突破 / 观察池预警，按 ts_code 唯一去重 + 完整 hit_reasons[] + 总数透明）
        stock_signals: list[dict[str, Any]] = []
        stock_signals_total_count = 0
        if leased.has_table("daily_cross_section") and leased.has_table(
            "dims/stock_basic"
        ):
            cs_src = leased.read_parquet_sql("daily_cross_section")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            cs_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {cs_src}"
                ).fetchall()
            }
            has_v3 = "score_tier" in cs_cols and "composite_score" in cs_cols

            def _csc(col: str, cast_t: str = "DOUBLE") -> str:
                return f"cs.{col}" if col in cs_cols else f"NULL::{cast_t} AS {col}"

            nc_sql_sig, nc_p = _build_pit_namechange_cte(leased, eff_date)
            nc_cte = f"WITH {nc_sql_sig}"

            full_4d_cnt = (
                int(
                    leased.cursor.execute(
                        f"SELECT COUNT(*) FROM {cs_src} WHERE trade_date = ? AND CAST(score_tier AS VARCHAR) = 'FULL_4D'",
                        [eff_date],
                    ).fetchone()[0]
                )
                if has_v3
                else 0
            )
            use_full = has_v3 and full_4d_cnt > 0

            watch_by_sym: dict[str, list[dict[str, Any]]] = {}
            for wa in watch_pool_alerts:
                watch_by_sym.setdefault(wa["ts_code"], []).append(wa)

            # 筛选全部命中任一高价值信号的股票（确定性 SQL，绝不丢漏）
            stock_dedup: dict[str, dict[str, Any]] = {}

            app_mask_sql = (
                "CASE WHEN CAST(cs.fundamental_applicable_group AS VARCHAR) = 'FINANCIAL' THEN 15 ELSE 31 END"
                if "fundamental_applicable_group" in cs_cols
                else "31"
            )
            # R3-P0-08：首页风控三态严格收口——is_st IS FALSE、适用基本面灯全已核零命中、五维量价灯全已核零命中
            fund_zero_sql = (
                f"(((COALESCE(CAST(cs.risk_valid_mask AS INTEGER), 0) & ({app_mask_sql})) = ({app_mask_sql})) "
                f"AND ((COALESCE(CAST(cs.risk_flags AS INTEGER), 0) "
                f"& COALESCE(CAST(cs.risk_valid_mask AS INTEGER), 0) & ({app_mask_sql})) = 0))"
            )
            not_st_sql = "(cs.is_st = FALSE)"
            tech_zero_sql = (
                "(((COALESCE(CAST(cs.tech_risk_valid_mask AS INTEGER), 0) & 31) = 31) "
                "AND ((COALESCE(CAST(cs.tech_risk_flags AS INTEGER), 0) "
                "& COALESCE(CAST(cs.tech_risk_valid_mask AS INTEGER), 0) & 31) = 0))"
                if "tech_risk_flags" in cs_cols and "tech_risk_valid_mask" in cs_cols
                else "FALSE"
            )
            verified_sql = (
                f"(CAST(cs.safety_eval_status AS VARCHAR) = '{SAFETY_EVAL_ALL_VERIFIED}' "
                f"AND COALESCE(CAST(cs.unknown_risk_count AS INTEGER), 99) = 0)"
                if ("safety_eval_status" in cs_cols and "unknown_risk_count" in cs_cols)
                else "FALSE"
            )

            cond_parts: list[str] = []
            if use_full:
                cond_parts.append(
                    f"(CAST(cs.score_tier AS VARCHAR) = '{SCORE_TIER_FULL_4D}' "
                    f"AND {verified_sql} AND {tech_zero_sql} "
                    f"AND {fund_zero_sql} AND {not_st_sql} AND cs.composite_rank IS NOT NULL)"
                )
            elif has_v3:
                cond_parts.append(
                    f"(cs.score_price_base IS NOT NULL AND {tech_zero_sql} "
                    f"AND {fund_zero_sql} AND {not_st_sql})"
                )
            if "dist_to_high20" in cs_cols and "amount_ratio20" in cs_cols:
                breakout_guard = (
                    f"{verified_sql} AND {tech_zero_sql} AND {fund_zero_sql} AND {not_st_sql}"
                    if use_full
                    else f"{tech_zero_sql} AND {fund_zero_sql} AND {not_st_sql}"
                )
                cond_parts.append(
                    f"(cs.ma_bull = TRUE AND cs.dist_to_high20 >= {OVERVIEW_BREAKOUT_20D_MIN_DIST_HIGH20} "
                    f"AND cs.amount_ratio20 >= {OVERVIEW_BREAKOUT_20D_MIN_AMR20} AND {breakout_guard})"
                )
            elif not cond_parts:
                cond_parts.append(
                    f"(cs.ma_bull = TRUE AND cs.rps20 >= {OVERVIEW_FALLBACK_MIN_RPS20})"
                )

            watch_codes = sorted(watch_by_sym.keys())
            q_params: list[Any] = [*nc_p, eff_date]
            watch_cond_sql = ""
            if watch_codes:
                ph_w = ",".join("?" for _ in watch_codes)
                watch_cond_sql = f" OR cs.ts_code IN ({ph_w})"
                q_params.extend(watch_codes)

            cand_rows = leased.cursor.execute(
                f"""
                {nc_cte}
                SELECT
                    cs.ts_code, {_pit_name_expr(leased, eff_date, "cs.ts_code")} AS name,
                    cs.raw_close, cs.pct_chg, cs.rps20, cs.ma_bull, cs.sw_l2_code,
                    {_csc("score_tier", "VARCHAR")},
                    {_csc("composite_score")},
                    {_csc("composite_rank", "INTEGER")},
                    {_csc("score_price_base")},
                    {_csc("score_price_base_rank", "INTEGER")},
                    {_csc("unknown_risk_count", "INTEGER")},
                    {_csc("safety_eval_status", "VARCHAR")},
                    {_csc("dist_to_high20")},
                    {_csc("amount_ratio20")},
                    {_csc("sw_l2_rrg_quadrant", "VARCHAR")},
                    cs.risk_flags, cs.risk_valid_mask,
                    {_csc("tech_risk_flags", "INTEGER")},
                    {_csc("tech_risk_valid_mask", "INTEGER")},
                    {_csc("fundamental_applicable_group", "VARCHAR")},
                    cs.is_st
                FROM {cs_src} cs
                LEFT JOIN {sb_src} sb ON sb.ts_code = cs.ts_code
                LEFT JOIN nc ON nc.ts_code = cs.ts_code
                WHERE cs.trade_date = ?
                  AND (
                      (cs.is_research_universe = TRUE AND CAST(cs.bar_state AS VARCHAR) = 'ACTUAL'
                       AND ({" OR ".join(cond_parts)}))
                      {watch_cond_sql}
                  )
                """,
                q_params,
            ).fetchall()

            for r in cand_rows:
                sym = str(r[0])
                tier = _opt_str(r[7])
                comp_score = _clean_num(r[8])
                comp_rank = _opt_int(r[9])
                pb_score = _clean_num(r[10])
                pb_rank = _opt_int(r[11])
                unk_cnt = _opt_int(r[12])
                dist_h20 = _clean_num(r[14])
                amr20 = _clean_num(r[15])
                rf = int(r[17] or 0)
                rv = int(r[18] or 0)
                tf = int(r[19] or 0)
                tv = int(r[20] or 0)
                app_m = 0x0F if _opt_str(r[21]) == "FINANCIAL" else 0x1F
                is_st_val = _opt_bool(r[22])
                eval_st_val = _opt_str(r[13])
                fund_risk_evaluated = (rv & app_m) == app_m
                fund_clear = (
                    fund_risk_evaluated
                    and ((rf & rv & app_m) == 0)
                    and (is_st_val is False)
                )
                tech_clear = ((tv & 0x1F) == 0x1F) and ((tf & tv & 0x1F) == 0)
                full_verified = eval_st_val == SAFETY_EVAL_ALL_VERIFIED and unk_cnt == 0

                reasons: list[str] = []
                w_prio = 2
                if sym in watch_by_sym:
                    sts = {w["track_signal_status"] for w in watch_by_sym[sym]}
                    if "STOP_TRIGGERED" in sts:
                        reasons.append("WATCH_STOP")
                        w_prio = 0
                    if "ALERT_TRIGGERED" in sts:
                        reasons.append("WATCH_ALERT")
                        w_prio = min(w_prio, 1)

                if (
                    use_full
                    and tier == SCORE_TIER_FULL_4D
                    and full_verified
                    and tech_clear
                    and fund_clear
                    and comp_rank is not None
                ):
                    reasons.append("COMPOSITE_TOP")
                elif (
                    (not use_full)
                    and has_v3
                    and pb_score is not None
                    and tech_clear
                    and fund_clear
                ):
                    reasons.append("PRICE_BASE_TOP")

                if (
                    r[5] is True
                    and dist_h20 is not None
                    and dist_h20 >= OVERVIEW_BREAKOUT_20D_MIN_DIST_HIGH20
                    and amr20 is not None
                    and amr20 >= OVERVIEW_BREAKOUT_20D_MIN_AMR20
                    and tech_clear
                    and fund_clear
                    and ((not use_full) or full_verified)
                ):
                    reasons.append("BREAKOUT_20D")

                if not reasons:
                    continue

                stock_dedup[sym] = {
                    "ts_code": sym,
                    "code": _pure_code(sym),
                    "name": str(r[1] or sym),
                    "raw_close": _clean_num(r[2]),
                    "pct_chg": _clean_num(r[3]),
                    "rps20": _clean_num(r[4]),
                    "ma_bull": _opt_bool(r[5]),
                    "sw_l2_code": _opt_str(r[6]),
                    "sw_l2_rrg_quadrant": _opt_str(r[16]),
                    "score_tier": tier,
                    "composite_score": comp_score,
                    "composite_rank": comp_rank,
                    "score_price_base": pb_score,
                    "score_price_base_rank": pb_rank,
                    "unknown_risk_count": unk_cnt,
                    "safety_eval_status": _opt_str(r[13]),
                    "fundamental_risk_evaluated": fund_risk_evaluated,
                    "dist_to_high20": dist_h20,
                    "amount_ratio20": amr20,
                    "hit_reasons": reasons,
                    "_watch_prio": w_prio,
                }

            # 兜底：若观察池预警股当日不在截面中（例如停牌或未落截面），仍保留进聚合列表不丢失
            for sym, w_list in watch_by_sym.items():
                if sym not in stock_dedup:
                    sts = {w["track_signal_status"] for w in w_list}
                    rsns = []
                    w_prio = 1
                    if "STOP_TRIGGERED" in sts:
                        rsns.append("WATCH_STOP")
                        w_prio = 0
                    if "ALERT_TRIGGERED" in sts:
                        rsns.append("WATCH_ALERT")
                    stock_dedup[sym] = {
                        "ts_code": sym,
                        "code": _pure_code(sym),
                        "name": w_list[0].get("name", sym),
                        "raw_close": None,
                        "pct_chg": None,
                        "rps20": None,
                        "ma_bull": None,
                        "sw_l2_code": None,
                        "sw_l2_rrg_quadrant": None,
                        "score_tier": None,
                        "composite_score": None,
                        "composite_rank": None,
                        "score_price_base": None,
                        "score_price_base_rank": None,
                        "unknown_risk_count": None,
                        "safety_eval_status": None,
                        "fundamental_risk_evaluated": False,
                        "dist_to_high20": None,
                        "amount_ratio20": None,
                        "hit_reasons": rsns,
                        "_watch_prio": w_prio,
                    }

            ordered_stocks = sorted(
                stock_dedup.values(),
                key=lambda x: (
                    x["_watch_prio"],
                    x["composite_rank"] if x["composite_rank"] is not None else 999_999,
                    x["score_price_base_rank"]
                    if x["score_price_base_rank"] is not None
                    else 999_999,
                    -(x["rps20"] if x["rps20"] is not None else -1.0),
                    x["ts_code"],
                ),
            )
            stock_signals_total_count = len(ordered_stocks)
            for item in ordered_stocks[:OVERVIEW_MAX_RADAR_STOCKS]:
                item.pop("_watch_prio", None)
                stock_signals.append(item)

        # 5. 涨停速览
        limit_up_summary: dict[str, Any] = {
            "limit_up_total": 0,
            "limit_up_ex_st": 0,
            "broken_limit_up_total": 0,
            "limit_down_total": 0,
            "max_streak_days": None,
            "max_streak_is_lower_bound": False,
            "top_streak_stocks": [],
        }
        if leased.has_table("limit_board_coverage_day"):
            cov_src = leased.read_parquet_sql("limit_board_coverage_day")
            cov_agg = leased.cursor.execute(
                f"""
                SELECT COALESCE(SUM(k_limit_up), 0),
                       COALESCE(SUM(k_limit_up_ex_st), 0),
                       COALESCE(SUM(touched_not_closed), 0)
                FROM {cov_src}
                WHERE trade_date = ?
                """,
                [eff_date],
            ).fetchone()
            if cov_agg is not None:
                limit_up_summary["limit_up_total"] = int(cov_agg[0] or 0)
                limit_up_summary["limit_up_ex_st"] = int(cov_agg[1] or 0)
                limit_up_summary["broken_limit_up_total"] = int(cov_agg[2] or 0)
        if leased.has_table("limit_events") and leased.has_table("dims/stock_basic"):
            ev_src = leased.read_parquet_sql("limit_events")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            ld_cnt = int(
                leased.cursor.execute(
                    f"SELECT COUNT(*) FROM {ev_src} WHERE trade_date = ? AND is_limit_down = TRUE",
                    [eff_date],
                ).fetchone()[0]
            )
            limit_up_summary["limit_down_total"] = ld_cnt
            nc_sql_sub, nc_params_sub = _build_pit_namechange_cte(leased, eff_date)
            top_st_rows = leased.cursor.execute(
                f"""
                WITH {nc_sql_sub}
                SELECT e.ts_code, {_pit_name_expr(leased, eff_date, "e.ts_code")} AS name,
                       e.streak_days, e.streak_status, e.board_group
                FROM {ev_src} e
                LEFT JOIN {sb_src} sb ON sb.ts_code = e.ts_code
                LEFT JOIN nc ON nc.ts_code = e.ts_code
                WHERE e.trade_date = ? AND e.is_limit_up = TRUE AND e.streak_days IS NOT NULL
                ORDER BY e.streak_days DESC, e.ts_code ASC
                LIMIT 5
                """,
                [*nc_params_sub, eff_date],
            ).fetchall()
            if top_st_rows:
                max_sd = int(top_st_rows[0][2])
                limit_up_summary["max_streak_days"] = max_sd
                limit_up_summary["max_streak_is_lower_bound"] = any(
                    int(x[2]) == max_sd and str(x[3] or "") == STREAK_STATUS_LOWER_BOUND
                    for x in top_st_rows
                )
                limit_up_summary["top_streak_stocks"] = [
                    {
                        "ts_code": str(x[0]),
                        "name": str(x[1] or x[0]),
                        "streak_days": int(x[2]),
                        "streak_status": _opt_str(x[3]),
                        "board_group": _opt_str(x[4]),
                    }
                    for x in top_st_rows
                ]

        # 6. 1D 机构净买 Top 10（5 键去重剔 side，Batch 3 黄金逻辑完整保留）
        inst_net_buy_top10: list[dict[str, Any]] = []
        inst_net_buy_total_count = 0
        if leased.has_table("symbol_details/top_list_inst") and leased.has_table(
            "dims/stock_basic"
        ):
            ti_src = leased.read_parquet_sql("symbol_details/top_list_inst")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            nc_sql_inst, nc_params_inst = _build_pit_namechange_cte(leased, eff_date)
            inst_rows_all = leased.cursor.execute(
                f"""
                WITH {nc_sql_inst},
                dedup_1d AS (
                    SELECT DISTINCT ts_code, trade_date,
                           TRIM(CAST(exalter AS VARCHAR)) AS exalter_norm,
                           ROUND(COALESCE(buy, 0), 4) AS buy_r,
                           ROUND(COALESCE(sell, 0), 4) AS sell_r
                    FROM {ti_src}
                    WHERE trade_date = ?
                      AND board_span = '1D'
                      AND TRIM(CAST(exalter AS VARCHAR)) = '机构专用'
                )
                SELECT d.ts_code, {_pit_name_expr(leased, eff_date, "d.ts_code")} AS name,
                       SUM(d.buy_r) AS inst_buy_1d,
                       SUM(d.sell_r) AS inst_sell_1d,
                       SUM(d.buy_r - d.sell_r) AS inst_net_buy_1d,
                       COUNT(*) AS seat_count
                FROM dedup_1d d
                JOIN {sb_src} sb ON sb.ts_code = d.ts_code
                LEFT JOIN nc ON nc.ts_code = d.ts_code
                WHERE COALESCE(sb.is_bj, FALSE) = FALSE
                GROUP BY d.ts_code, {_pit_name_expr(leased, eff_date, "d.ts_code")}
                HAVING SUM(d.buy_r - d.sell_r) > 0
                ORDER BY inst_net_buy_1d DESC, d.ts_code ASC
                """,
                [*nc_params_inst, eff_date],
            ).fetchall()
            inst_net_buy_total_count = len(inst_rows_all)
            for ir in inst_rows_all[:OVERVIEW_MAX_INST_TOP]:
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

        # 7. 业绩高增长/扭亏 Top 30（(prev_open_date, eff_date] 涵盖周末与快报优先，Batch 3 逻辑完整保留）
        high_growth_turnaround: list[dict[str, Any]] = []
        high_growth_total_count = 0
        if leased.has_table("symbol_details/forecast_express") and leased.has_table(
            "dims/stock_basic"
        ):
            fe_src = leased.read_parquet_sql("symbol_details/forecast_express")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            prev_open_date: date | None = None
            if leased.has_table("dims/trade_cal"):
                cal_src = leased.read_parquet_sql("dims/trade_cal")
                exch_filter = _sse_filter_sql(leased.cursor, cal_src)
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

            nc_sql_hg, nc_params_hg = _build_pit_namechange_cte(leased, eff_date)
            hg_all = leased.cursor.execute(
                f"""
                WITH {nc_sql_hg},
                latest_by_kind AS (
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
                SELECT p.ts_code, {_pit_name_expr(leased, eff_date, "p.ts_code")} AS name,
                       p.source_kind, p.end_date, p.pit_ann_date,
                       p.forecast_type, p.recomputed_yoy, p.is_turnaround
                FROM pref p
                JOIN {sb_src} sb ON sb.ts_code = p.ts_code
                LEFT JOIN nc ON nc.ts_code = p.ts_code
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
                """,
                [
                    *nc_params_hg,
                    eff_date,
                    *ann_window_params,
                    HIGH_GROWTH_YOY_THRESHOLD,
                ],
            ).fetchall()
            high_growth_total_count = len(hg_all)
            for gr in hg_all[:OVERVIEW_MAX_HIGH_GROWTH]:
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
                    "max_high_growth": OVERVIEW_MAX_HIGH_GROWTH,
                },
                "counts": {
                    "sector_signals_total_count": sector_signals_total_count,
                    "sector_signals_truncated": sector_signals_total_count
                    > len(sector_signals),
                    "stock_signals_total_count": stock_signals_total_count,
                    "stock_signals_truncated": stock_signals_total_count
                    > len(stock_signals),
                    "watch_pool_alerts_count": len(watch_pool_alerts),
                    "inst_net_buy_total_count": inst_net_buy_total_count,
                    "high_growth_total_count": high_growth_total_count,
                },
                "thermometer": thermometer,
                "limit_up_summary": limit_up_summary,
                "sector_signals": sector_signals,
                "stock_signals": stock_signals,
                "watch_pool_alerts": watch_pool_alerts,
                "watch_alerts_status": watch_alerts_status,
                "inst_net_buy_top10": inst_net_buy_top10,
                "high_growth_turnaround": high_growth_turnaround,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=getattr(leased, "schema_contract_version", None),
        )


def get_limit_up_board(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/limit-up/board（V3.2 重构）：默认 as_of=trade_date 防泄漏、有界按需路径、真实分页、全退潮行业保留与 sector_level 支持。"""
    td = _parse_date_param(query.get("trade_date"), "trade_date")
    as_of_param = _parse_date_param(query.get("as_of_date"), "as_of_date")
    horizon = _parse_int_param(query.get("horizon"), 5, min_value=1, max_value=30)
    exclude_st = _parse_bool_param(query.get("exclude_st"), default=False)
    board_group = (query.get("board_group") or "").strip().upper() or None
    sector_level = (query.get("sector_level") or "L2").strip().upper()
    if sector_level not in {"L1", "L2", "L3"}:
        raise ValueError("sector_level 必须为 L1 / L2 / L3")
    raw_sym = (query.get("ts_code") or "").strip()
    ts_code = normalize_ts_code(raw_sym) if raw_sym else None
    page = _parse_int_param(query.get("page"), 1, min_value=1, max_value=1000)
    page_size = _parse_int_param(query.get("page_size"), 50, min_value=1, max_value=200)

    with ctx.reader.leased_cursor() as leased:
        eff_date = td or leased.latest_trade_date
        if eff_date is None:
            return build_v2_envelope(
                {
                    "state": "LEGALLY_EMPTY",
                    "as_of_date": None,
                    "is_post_event_review": False,
                    "sector_level": sector_level,
                    "horizon": horizon,
                    "exclude_st": exclude_st,
                    "page": page,
                    "page_size": page_size,
                    "total_count": 0,
                    "events_total_count": 0,
                    "commonality_total_count": 0,
                    "coverage": [],
                    "events": [],
                    "commonality": [],
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=None,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )

        # TDD §6 族 9 + G5 硬红线：默认 as_of_date = trade_date（零未来泄漏）；显式传未来复盘日再进入事后复盘态
        eff_as_of = as_of_param or eff_date
        if (
            leased.latest_trade_date is not None
            and eff_as_of > leased.latest_trade_date
        ):
            eff_as_of = leased.latest_trade_date
        if eff_as_of < eff_date:
            raise ValueError(
                f"观察截止日 as_of_date({eff_as_of.isoformat()}) 不得早于事件出生日 trade_date({eff_date.isoformat()})"
            )
        is_post_event_review = eff_as_of > eff_date

        if not (
            leased.has_table("limit_board_coverage_day")
            and leased.has_table("limit_events")
            and leased.has_table("dims/stock_basic")
            and leased.has_table("dims/trade_cal")
        ):
            return build_v2_envelope(
                {
                    "state": "NOT_COMPUTED",
                    "as_of_date": eff_as_of.isoformat(),
                    "is_post_event_review": is_post_event_review,
                    "sector_level": sector_level,
                    "horizon": horizon,
                    "exclude_st": exclude_st,
                    "page": page,
                    "page_size": page_size,
                    "total_count": 0,
                    "events_total_count": 0,
                    "commonality_total_count": 0,
                    "coverage": [],
                    "events": [],
                    "commonality": [],
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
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

        # 1. 板别覆盖统计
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

        # 2. SSE 官方交易日历（闭合 P1-18：显式过滤 exchange='SSE'）
        exch_sql = _sse_filter_sql(leased.cursor, cal_src)
        cal_rows = leased.cursor.execute(
            f"""
            SELECT DISTINCT CAST(trade_date AS DATE) AS td
            FROM {cal_src}
            WHERE is_open = 1 {exch_sql}
              AND CAST(trade_date AS DATE) >= ?
              AND CAST(trade_date AS DATE) <= ?
            ORDER BY td ASC
            """,
            [eff_date, eff_as_of],
        ).fetchall()
        open_dates = [r[0] for r in cal_rows if isinstance(r[0], date)]
        sess_idx = {d: i for i, d in enumerate(open_dates)}
        ev_idx_global = sess_idx.get(eff_date)
        as_of_idx = (len(open_dates) - 1) if open_dates else None

        # 3. 出生事件分页查询（废除 LIMIT 500；exclude_st 严格仅放行 is_st = FALSE，排除 NULL）
        where_parts = ["CAST(e.trade_date AS DATE) = ?"]
        params: list[Any] = [eff_date]
        if exclude_st:
            where_parts.append("e.is_st = FALSE")
        if board_group:
            where_parts.append("CAST(e.board_group AS VARCHAR) = ?")
            params.append(board_group)
        if ts_code:
            where_parts.append("CAST(e.ts_code AS VARCHAR) = ?")
            params.append(ts_code)
        where_sql = " AND ".join(where_parts)

        events_total_count = int(
            leased.cursor.execute(
                f"SELECT COUNT(*) FROM {ev_src} e WHERE {where_sql}",
                params,
            ).fetchone()[0]
        )
        offset = (page - 1) * page_size
        nc_sql_ev, nc_p = _build_pit_namechange_cte(leased, eff_date)
        nc_cte = f"WITH {nc_sql_ev}"

        ev_rows = leased.cursor.execute(
            f"""
            {nc_cte}
            SELECT e.trade_date, e.ts_code, {_pit_name_expr(leased, eff_date, "e.ts_code")} AS name,
                   e.board_group, e.is_st, e.limit_regime_status, e.limit_reason,
                   e.up_limit, e.down_limit, e.raw_close,
                   e.is_limit_up, e.is_limit_down, e.is_broken_limit_up, e.is_one_word_up,
                   e.streak_days, e.streak_status, e.sw_l2_code,
                   e.prior_pattern, e.pre_ret5, e.pre_pos20
            FROM {ev_src} e
            LEFT JOIN {sb_src} sb ON CAST(e.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
            LEFT JOIN nc ON CAST(e.ts_code AS VARCHAR) = CAST(nc.ts_code AS VARCHAR)
            WHERE {where_sql}
            ORDER BY e.is_limit_up DESC NULLS LAST, e.streak_days DESC NULLS LAST, e.ts_code ASC
            LIMIT ? OFFSET ?
            """,
            [*nc_p, *params, page_size, offset],
        ).fetchall()

        # 4. 按需有界窗口 [eff_date, min(eff_as_of, T0+30会话)] 联查 price_features_by_sym + limit_daily_status
        ev_lu_codes = sorted({str(r[1]) for r in ev_rows if r[10] is True})
        pf_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
        lds_by_sym: dict[str, dict[date, tuple[str | None, bool | None]]] = {}
        has_lds = leased.has_table("limit_daily_status")

        bound_end = eff_as_of
        if ev_idx_global is not None and open_dates:
            max_end_idx = min(
                len(open_dates) - 1,
                ev_idx_global + LIMIT_ACTIVE_OBSERVATION_SESSIONS,
            )
            bound_end = min(eff_as_of, open_dates[max_end_idx])

        if (
            ev_lu_codes
            and bound_end >= eff_date
            and leased.has_table("price_features_by_sym")
        ):
            pf_src = leased.read_parquet_sql("price_features_by_sym")
            ph = ",".join("?" for _ in ev_lu_codes)
            pf_rows = leased.cursor.execute(
                f"""
                SELECT CAST(ts_code AS VARCHAR), CAST(trade_date AS DATE),
                       CAST(bar_state AS VARCHAR), hfq_close, hfq_high, hfq_low
                FROM {pf_src}
                WHERE CAST(ts_code AS VARCHAR) IN ({ph})
                  AND CAST(trade_date AS DATE) >= ?
                  AND CAST(trade_date AS DATE) <= ?
                """,
                [*ev_lu_codes, eff_date, bound_end],
            ).fetchall()
            for p_code, p_td, p_st, p_cl, p_hi, p_lo in pf_rows:
                pf_by_sym.setdefault(str(p_code), {})[p_td] = {
                    "bar_state": str(p_st or "DATA_MISSING"),
                    "hfq_close": _clean_num(p_cl),
                    "hfq_high": _clean_num(p_hi),
                    "hfq_low": _clean_num(p_lo),
                }

            if has_lds and bound_end > eff_date:
                lds_src = leased.read_parquet_sql("limit_daily_status")
                lds_rows = leased.cursor.execute(
                    f"""
                    SELECT CAST(ts_code AS VARCHAR), CAST(trade_date AS DATE),
                           CAST(limit_regime_status AS VARCHAR), is_limit_up
                    FROM {lds_src}
                    WHERE CAST(ts_code AS VARCHAR) IN ({ph})
                      AND CAST(trade_date AS DATE) > ?
                      AND CAST(trade_date AS DATE) <= ?
                    """,
                    [*ev_lu_codes, eff_date, bound_end],
                ).fetchall()
                for l_code, l_td, l_reg, l_lu in lds_rows:
                    lds_by_sym.setdefault(str(l_code), {})[l_td] = (
                        _opt_str(l_reg),
                        _opt_bool(l_lu),
                    )

        events: list[dict[str, Any]] = []
        for r in ev_rows:
            ev_dt = r[0]
            sym = str(r[1])
            is_lu = r[10] is True
            ev_idx = sess_idx.get(ev_dt)
            avail_sessions = (
                max(0, as_of_idx - ev_idx)
                if (as_of_idx is not None and ev_idx is not None)
                else 0
            )

            fwd_rets: dict[int, float | None] = {h: None for h in (1, 3, 5, 10, 20, 30)}
            vis_mask = 0
            vis_est_mask = 0
            vis_status = "NOT_APPLICABLE"
            mfe_30d: float | None = None
            mae_30d: float | None = None
            mdd_30d: float | None = None
            ever_relimit: bool | None = None
            obs_mfe: float | None = None
            obs_mae: float | None = None
            obs_mdd: float | None = None
            obs_ever_relimit: bool | None = None
            sel_ret: float | None = None
            sel_state = "NOT_APPLICABLE"
            sel_suspend_age: int | None = None

            if is_lu and ev_idx is not None and as_of_idx is not None:
                sym_pf = pf_by_sym.get(sym, {})
                sym_lds = lds_by_sym.get(sym, {}) if has_lds else None
                path_res = _evaluate_birth_forward_path(
                    ts_code=sym,
                    sessions=open_dates,
                    t0_idx=ev_idx,
                    as_of_idx=as_of_idx,
                    sym_rows=sym_pf,
                    limit_state_by_date=sym_lds,
                    collect_daily_obs=True,
                )
                fwd_rets = path_res.rets
                vis_mask = path_res.maturity_mask
                vis_est_mask = path_res.estimated_mask
                vis_status = path_res.maturity_status

                obs_mfe = _clean_num(path_res.mfe_30d)
                obs_mae = _clean_num(path_res.mae_30d)
                obs_mdd = _clean_num(path_res.mdd_30d)
                obs_ever_relimit = path_res.ever_relimit

                if avail_sessions >= LIMIT_ACTIVE_OBSERVATION_SESSIONS:
                    mfe_30d = obs_mfe
                    mae_30d = obs_mae
                    mdd_30d = obs_mdd
                    ever_relimit = obs_ever_relimit
                else:
                    # 未满 30 日：若已观察到再板则为 True，否则三态 UNKNOWN(None) 绝不提前判 False
                    ever_relimit = True if obs_ever_relimit is True else None

                # 任意 horizon (1..30) 精确状态（分离 ACTUAL / SUSPENDED_ESTIMATED / SUSPENDED_OVER_AGE / DATA_MISSING / NOT_DUE）
                due_i = ev_idx + horizon
                if due_i > as_of_idx or due_i >= len(open_dates):
                    sel_state = "NOT_DUE"
                else:
                    obs_match = (
                        path_res.daily_obs[horizon - 1]
                        if len(path_res.daily_obs) >= horizon
                        else None
                    )
                    t0_row = sym_pf.get(ev_dt)
                    t0_ok = (
                        t0_row is not None
                        and t0_row.get("bar_state") == "ACTUAL"
                        and t0_row.get("hfq_close") is not None
                        and t0_row["hfq_close"] > 0
                    )
                    if not t0_ok or obs_match is None:
                        sel_state = "DATA_MISSING"
                    elif obs_match["bar_state"] == "ACTUAL":
                        if obs_match["cum_ret"] is not None:
                            sel_ret = _clean_num(obs_match["cum_ret"])
                            sel_state = "ACTUAL"
                        else:
                            sel_state = "DATA_MISSING"
                    elif obs_match["bar_state"] == "SUSPENDED":
                        if (
                            obs_match["is_estimated"]
                            and obs_match["cum_ret"] is not None
                        ):
                            sel_ret = _clean_num(obs_match["cum_ret"])
                            sel_state = "SUSPENDED_ESTIMATED"
                            # 计算停牌回溯天数
                            for back in range(1, LIMIT_MAX_SUSPENSION_ESTIMATE_AGE + 1):
                                bi = due_i - back
                                if bi < ev_idx:
                                    break
                                br = sym_pf.get(open_dates[bi])
                                if br and br.get("bar_state") == "ACTUAL":
                                    sel_suspend_age = back
                                    break
                        else:
                            # 区分是遇 DATA_MISSING 还是超过 20 日停牌上限
                            saw_gap = False
                            for back in range(1, LIMIT_MAX_SUSPENSION_ESTIMATE_AGE + 1):
                                bi = due_i - back
                                if bi < ev_idx:
                                    break
                                br = sym_pf.get(open_dates[bi])
                                if br is None or br.get("bar_state") not in {
                                    "SUSPENDED",
                                    "ACTUAL",
                                }:
                                    saw_gap = True
                                    break
                                if br.get("bar_state") == "ACTUAL":
                                    break
                            sel_state = (
                                "DATA_MISSING" if saw_gap else "SUSPENDED_OVER_AGE"
                            )
                    else:
                        sel_state = str(obs_match["bar_state"])
            elif is_lu:
                vis_status = "DATA_MISSING"
                sel_state = "DATA_MISSING"

            events.append(
                {
                    "trade_date": ev_dt.isoformat() if ev_dt else None,
                    "ts_code": sym,
                    "code": _pure_code(sym),
                    "name": str(r[2] or sym),
                    "board_group": _opt_str(r[3]),
                    "is_st": _opt_bool(r[4]),
                    "limit_regime_status": _opt_str(r[5]),
                    "limit_reason": _opt_str(r[6]),
                    "up_limit": _clean_num(r[7]),
                    "down_limit": _clean_num(r[8]),
                    "raw_close": _clean_num(r[9]),
                    "is_limit_up": _opt_bool(r[10]),
                    "is_limit_down": _opt_bool(r[11]),
                    "is_broken_limit_up": _opt_bool(r[12]),
                    "is_one_word_up": _opt_bool(r[13]),
                    "streak_days": _opt_int(r[14]),
                    "streak_status": _opt_str(r[15]),
                    "sw_l2_code": _opt_str(r[16]),
                    "prior_pattern": _opt_str(r[17]),
                    "pre_ret5": _clean_num(r[18]),
                    "pre_pos20": _clean_num(r[19]),
                    "fwd_ret_1d": _clean_num(fwd_rets[1]),
                    "fwd_ret_3d": _clean_num(fwd_rets[3]),
                    "fwd_ret_5d": _clean_num(fwd_rets[5]),
                    "fwd_ret_10d": _clean_num(fwd_rets[10]),
                    "fwd_ret_20d": _clean_num(fwd_rets[20]),
                    "fwd_ret_30d": _clean_num(fwd_rets[30]),
                    "fwd_maturity_mask": vis_mask,
                    "fwd_maturity_status": vis_status,
                    "fwd_estimated_mask": vis_est_mask,
                    "fwd_mfe_30d": mfe_30d,
                    "fwd_mae_30d": mae_30d,
                    "fwd_mdd_30d": mdd_30d,
                    "fwd_ever_relimit": ever_relimit,
                    "obs_sessions_elapsed": avail_sessions,
                    "obs_mfe": obs_mfe,
                    "obs_mae": obs_mae,
                    "obs_mdd": obs_mdd,
                    "obs_ever_relimit": obs_ever_relimit,
                    "selected_horizon": horizon,
                    "selected_horizon_ret": sel_ret,
                    "selected_horizon_state": sel_state,
                    "selected_horizon_suspend_age": sel_suspend_age,
                }
            )

        # 5. 行业分制度共性与演化（支持 sector_level=L1/L2/L3，移除 count>0 误滤以保留当日全退潮行业，闭合 P1-17b & P2-09b）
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

        def _evo_col(base: str) -> str:
            cand = f"{base}{evo_suffix}"
            if cand in sec_actual_cols:
                return cand
            if not exclude_st and base in sec_actual_cols:
                return base
            return ""

        evo_names = (
            "evolution_continued",
            "evolution_added",
            "evolution_left",
            "evolution_migrated_in",
            "evolution_migrated_out",
            "evolution_streak_days",
        )
        evo_select_exprs = [
            _evo_col(b) if _evo_col(b) else f"NULL AS {b}{evo_suffix}"
            for b in evo_names
        ]
        evo_status_expr = (
            "evolution_status"
            if "evolution_status" in sec_actual_cols
            else "NULL AS evolution_status"
        )
        left_col = _evo_col("evolution_left")
        mig_out_col = _evo_col("evolution_migrated_out")
        recede_parts = [f"COALESCE({count_col}, 0) > 0"]
        if left_col:
            recede_parts.append(f"COALESCE({left_col}, 0) > 0")
        if mig_out_col:
            recede_parts.append(f"COALESCE({mig_out_col}, 0) > 0")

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
                WHERE trade_date = ?
                  AND CAST(sector_level AS VARCHAR) = ?
                  AND ({" OR ".join(recede_parts)})
                ORDER BY
                    CASE WHEN COALESCE({count_col}, 0) > 0 THEN 0 ELSE 1 END ASC,
                    {lift_col} DESC NULLS LAST,
                    {count_col} DESC NULLS LAST,
                    sector_code ASC
                """,
                [eff_date, sector_level],
            ).fetchall()
            if sec_src is not None
            else []
        )
        commonality = []
        for r in comm_rows:
            cur_lu = int(r[4] or 0) if exclude_st else int(r[3] or 0)
            ev_left = _opt_int(r[13])
            ev_mig_out = _opt_int(r[15])
            commonality.append(
                {
                    "sector_level": sector_level,
                    "sector_code": str(r[0]),
                    "sector_name": str(r[1] or r[0]),
                    "member_count": int(r[2] or 0),
                    "limit_up_count": int(r[3] or 0),
                    "limit_up_count_ex_st": int(r[4] or 0),
                    "expected_limit_up": _clean_num(r[5]),
                    "excess_limit_up": _clean_num(r[6]),
                    "expected_limit_up_ex_st": _clean_num(r[7]),
                    "excess_limit_up_ex_st": _clean_num(r[8]),
                    "commonality_lift": _clean_num(r[9]),
                    "commonality_lift_ex_st": _clean_num(r[10]),
                    "evolution_continued": _opt_int(r[11]),
                    "evolution_added": _opt_int(r[12]),
                    "evolution_left": ev_left,
                    "evolution_migrated_in": _opt_int(r[14]),
                    "evolution_migrated_out": ev_mig_out,
                    "evolution_streak_days": _opt_int(r[16]),
                    "evolution_status": _opt_str(r[17]),
                    "is_fully_receded": cur_lu == 0
                    and ((ev_left or 0) > 0 or (ev_mig_out or 0) > 0),
                }
            )

        return build_v2_envelope(
            {
                "state": "READY"
                if (coverage or events or commonality)
                else "LEGALLY_EMPTY",
                "as_of_date": eff_as_of.isoformat(),
                "is_post_event_review": is_post_event_review,
                "sector_level": sector_level,
                "exclude_st": exclude_st,
                "horizon": horizon,
                "page": page,
                "page_size": page_size,
                "total_count": events_total_count,
                "events_total_count": events_total_count,
                "commonality_total_count": len(commonality),
                "coverage": coverage,
                "events": events,
                "commonality": commonality,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=getattr(leased, "schema_contract_version", None),
        )


def get_sectors_board(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/sectors/board（V3.2）：申万 L1/L2 自定义 RRG/尾迹/双轨主线分/五分母、L3 RRG 恒置 NULL、PIT 成分下钻。"""
    td = _parse_date_param(query.get("trade_date"), "trade_date")
    level = (query.get("sector_level") or "L2").strip().upper()
    if level not in {"L1", "L2", "L3"}:
        raise ValueError("sector_level 必须为 L1 / L2 / L3")
    sector_code = (query.get("sector_code") or "").strip() or None
    trail_days = _parse_int_param(
        query.get("trail_days"), 10, min_value=1, max_value=60
    )
    exclude_st = _parse_bool_param(query.get("exclude_st"), default=False)
    raw_sym = (query.get("ts_code") or "").strip()
    ts_code = normalize_ts_code(raw_sym) if raw_sym else None

    with ctx.reader.leased_cursor() as leased:
        eff_date = td or leased.latest_trade_date
        if eff_date is None:
            return build_v2_envelope(
                {
                    "state": "LEGALLY_EMPTY",
                    "sector_level": level,
                    "exclude_st": exclude_st,
                    "trail_days": trail_days,
                    "total_count": 0,
                    "sectors": [],
                    "rrg_trail": [],
                    "members": [],
                    "members_total_count": 0,
                    "stock_sectors": None,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=None,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )

        if not leased.has_table("sector_daily_metrics"):
            return build_v2_envelope(
                {
                    "state": "NOT_COMPUTED",
                    "sector_level": level,
                    "exclude_st": exclude_st,
                    "trail_days": trail_days,
                    "total_count": 0,
                    "sectors": [],
                    "rrg_trail": [],
                    "members": [],
                    "members_total_count": 0,
                    "stock_sectors": None,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )

        sec_src = leased.read_parquet_sql("sector_daily_metrics")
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

        sec_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"DESCRIBE SELECT * FROM {sec_src}"
            ).fetchall()
        }

        def _sc(
            col: str, cast_t: str = "DOUBLE", fallback_col: str | None = None
        ) -> str:
            if col in sec_cols:
                return col
            if fallback_col and fallback_col in sec_cols:
                return f"{fallback_col} AS {col}"
            return f"NULL::{cast_t} AS {col}"

        sec_where = ["trade_date = ?", "CAST(sector_level AS VARCHAR) = ?"]
        sec_params: list[Any] = [eff_date, level]
        if sector_code:
            sec_where.append("CAST(sector_code AS VARCHAR) = ?")
            sec_params.append(sector_code)

        order_clause = (
            "sector_strength_score DESC NULLS LAST, sector_price_strength DESC NULLS LAST, rs20_pct DESC NULLS LAST, sector_code ASC"
            if level in {"L1", "L2"} and "sector_strength_score" in sec_cols
            else (
                f"{'commonality_lift_ex_st' if exclude_st else 'commonality_lift'} DESC NULLS LAST, "
                "rs20_pct DESC NULLS LAST, sector_code ASC"
            )
        )

        sec_rows = leased.cursor.execute(
            f"""
            SELECT sector_code, sector_name,
                   member_count, active_count,
                   {_sc("suspended_count", "INTEGER")},
                   {_sc("missing_count", "INTEGER")},
                   {_sc("conflict_count", "INTEGER")},
                   {_sc("coverage_ratio")},
                   rs5_pct, rs20_pct, breadth, ma20_width,
                   {_sc("top1_amount_concentration", "DOUBLE", "top1_concentration")},
                   {_sc("moneyflow_net_yuan")},
                   {_sc("moneyflow_covered_amount")},
                   {_sc("moneyflow_net_ratio")},
                   median_pe_ttm_pct5y,
                   limit_up_count, limit_up_count_ex_st,
                   expected_limit_up, excess_limit_up,
                   expected_limit_up_ex_st, excess_limit_up_ex_st,
                   commonality_lift, commonality_lift_ex_st,
                   {_sc("evolution_continued", "INTEGER")},
                   {_sc("evolution_added", "INTEGER")},
                   {_sc("evolution_left", "INTEGER")},
                   {_sc("evolution_migrated_in", "INTEGER")},
                   {_sc("evolution_migrated_out", "INTEGER")},
                   {_sc("evolution_streak_days", "INTEGER")},
                   {_sc("evolution_continued_ex_st", "INTEGER")},
                   {_sc("evolution_added_ex_st", "INTEGER")},
                   {_sc("evolution_left_ex_st", "INTEGER")},
                   {_sc("evolution_migrated_in_ex_st", "INTEGER")},
                   {_sc("evolution_migrated_out_ex_st", "INTEGER")},
                   {_sc("evolution_streak_days_ex_st", "INTEGER")},
                   {_sc("evolution_status", "VARCHAR")},
                   {_sc("sector_index_val")},
                   {_sc("rs_raw")},
                   {_sc("rs_momentum_raw")},
                   {_sc("rs_ratio")},
                   {_sc("rs_momentum")},
                   {_sc("rrg_quadrant", "VARCHAR")},
                   {_sc("rrg_prev_quadrant", "VARCHAR")},
                   {_sc("rrg_quadrant_streak", "INTEGER")},
                   {_sc("sector_price_strength")},
                   {_sc("sector_strength_score")},
                   {_sc("sector_score_coverage_mask", "INTEGER")}
            FROM {sec_src}
            WHERE {" AND ".join(sec_where)}
            ORDER BY {order_clause}
            """,
            sec_params,
        ).fetchall()

        is_l3 = level == "L3"
        sectors = [
            {
                "sector_level": level,
                "sector_code": str(r[0]),
                "sector_name": str(r[1] or r[0]),
                "member_count": int(r[2] or 0),
                "active_count": int(r[3] or 0),
                "suspended_count": _opt_int(r[4]),
                "missing_count": _opt_int(r[5]),
                "conflict_count": _opt_int(r[6]),
                "coverage_ratio": _clean_num(r[7]),
                "rs5_pct": _clean_num(r[8]),
                "rs20_pct": _clean_num(r[9]),
                "breadth": _clean_num(r[10]),
                "ma20_width": _clean_num(r[11]),
                "top1_amount_concentration": _clean_num(r[12]),
                "moneyflow_net_yuan": _clean_num(r[13]),
                "moneyflow_covered_amount": _clean_num(r[14]),
                "moneyflow_net_ratio": _clean_num(r[15]),
                "median_pe_ttm_pct5y": _clean_num(r[16]),
                "limit_up_count": _opt_int(r[17]),
                "limit_up_count_ex_st": _opt_int(r[18]),
                "expected_limit_up": _clean_num(r[19]),
                "excess_limit_up": _clean_num(r[20]),
                "expected_limit_up_ex_st": _clean_num(r[21]),
                "excess_limit_up_ex_st": _clean_num(r[22]),
                "commonality_lift": _clean_num(r[23]),
                "commonality_lift_ex_st": _clean_num(r[24]),
                "evolution_continued": _opt_int(r[31] if exclude_st else r[25]),
                "evolution_added": _opt_int(r[32] if exclude_st else r[26]),
                "evolution_left": _opt_int(r[33] if exclude_st else r[27]),
                "evolution_migrated_in": _opt_int(r[34] if exclude_st else r[28]),
                "evolution_migrated_out": _opt_int(r[35] if exclude_st else r[29]),
                "evolution_streak_days": _opt_int(r[36] if exclude_st else r[30]),
                "evolution_status": _opt_str(r[37]),
                # L3 严格按 TDD §4.2/§6 恒置 11 个 RRG/双轨列为 None
                "sector_index_val": None if is_l3 else _clean_num(r[38]),
                "rs_raw": None if is_l3 else _clean_num(r[39]),
                "rs_momentum_raw": None if is_l3 else _clean_num(r[40]),
                "rs_ratio": None if is_l3 else _clean_num(r[41]),
                "rs_momentum": None if is_l3 else _clean_num(r[42]),
                "rrg_quadrant": None if is_l3 else _opt_str(r[43]),
                "rrg_prev_quadrant": None if is_l3 else _opt_str(r[44]),
                "rrg_quadrant_streak": None if is_l3 else _opt_int(r[45]),
                "sector_price_strength": None if is_l3 else _clean_num(r[46]),
                "sector_strength_score": None if is_l3 else _clean_num(r[47]),
                "sector_score_coverage_mask": None if is_l3 else _opt_int(r[48]),
            }
            for r in sec_rows
        ]

        # RRG 尾迹（仅 L1/L2 且指定 sector_code）
        rrg_trail: list[dict[str, Any]] = []
        if (
            not is_l3
            and sector_code
            and "rs_ratio" in sec_cols
            and "rs_momentum" in sec_cols
        ):
            tr_rows = leased.cursor.execute(
                f"""
                SELECT trade_date, sector_index_val, rs_ratio, rs_momentum,
                       rrg_quadrant, sector_price_strength, sector_strength_score
                FROM {sec_src}
                WHERE CAST(sector_level AS VARCHAR) = ?
                  AND CAST(sector_code AS VARCHAR) = ?
                  AND trade_date <= ?
                ORDER BY trade_date DESC
                LIMIT ?
                """,
                [level, sector_code, eff_date, trail_days],
            ).fetchall()
            for tr in reversed(tr_rows):
                rrg_trail.append(
                    {
                        "trade_date": tr[0].isoformat()
                        if isinstance(tr[0], date)
                        else str(tr[0]),
                        "sector_index_val": _clean_num(tr[1]),
                        "rs_ratio": _clean_num(tr[2]),
                        "rs_momentum": _clean_num(tr[3]),
                        "rrg_quadrant": _opt_str(tr[4]),
                        "sector_price_strength": _clean_num(tr[5]),
                        "sector_strength_score": _clean_num(tr[6]),
                    }
                )

        # R3-P0-11：申万 PIT 成分股下钻改为以 dims/sw_industry_members 左闭右开主表 LEFT JOIN daily_cross_section，
        # 完整保留冲突股与缺行股并标注 member_status，严格守恒 member_count
        members: list[dict[str, Any]] = []
        if sector_code and cs_src is not None and sb_src is not None:
            sw_col = {"L1": "sw_l1_code", "L2": "sw_l2_code", "L3": "sw_l3_code"}[level]
            code_col_mem = {"L1": "l1_code", "L2": "l2_code", "L3": "l3_code"}[level]
            cs_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {cs_src}"
                ).fetchall()
            }

            def _mc(col: str, cast_t: str = "DOUBLE") -> str:
                return f"cs.{col}" if col in cs_cols else f"NULL::{cast_t} AS {col}"

            nc_sql_mem, nc_p = _build_pit_namechange_cte(leased, eff_date)
            sec_mem_uni_tm_sql = sector_member_universe_duckdb_sql(
                ts_code_col="tm.ts_code",
                bar_state_col=None,
                is_bj_col=None,
                is_delisting_col=None,
            )
            sec_mem_uni_cs_sql = sector_member_universe_duckdb_sql(
                ts_code_col="cs.ts_code",
                bar_state_col="cs.bar_state",
                is_bj_col="cs.is_bj" if "is_bj" in cs_cols else None,
                is_delisting_col=(
                    "cs.is_delisting_period"
                    if "is_delisting_period" in cs_cols
                    else None
                ),
            )
            if leased.has_table("dims/sw_industry_members"):
                mem_src = leased.read_parquet_sql("dims/sw_industry_members")
                mem_rows = leased.cursor.execute(
                    f"""
                    WITH {nc_sql_mem},
                    active_mem AS (
                        SELECT DISTINCT
                               TRIM(CAST(ts_code AS VARCHAR)) AS ts_code,
                               TRIM(CAST({code_col_mem} AS VARCHAR)) AS sec_code
                        FROM {mem_src}
                        WHERE in_date <= ?
                          AND (out_date IS NULL OR ? < out_date)
                          AND {code_col_mem} IS NOT NULL
                          AND TRIM(CAST({code_col_mem} AS VARCHAR)) <> ''
                          AND {sector_member_universe_duckdb_sql(ts_code_col="ts_code", bar_state_col=None, is_bj_col=None, is_delisting_col=None)}
                    ),
                    conflict_syms AS (
                        SELECT ts_code
                        FROM active_mem
                        GROUP BY ts_code
                        HAVING COUNT(DISTINCT sec_code) >= 2
                    ),
                    target_mem AS (
                        SELECT DISTINCT am.ts_code, (cf.ts_code IS NOT NULL) AS is_conflict
                        FROM active_mem am
                        LEFT JOIN conflict_syms cf ON cf.ts_code = am.ts_code
                        WHERE am.sec_code = ?
                    ),
                    cs_day AS (
                        SELECT *
                        FROM {cs_src}
                        WHERE trade_date = ?
                    )
                    SELECT tm.ts_code, {_pit_name_expr(leased, eff_date, "tm.ts_code")} AS name,
                           cs.bar_state, cs.is_research_universe, cs.is_st,
                           cs.raw_close, cs.pct_chg, cs.raw_amount, cs.rps20,
                           cs.moneyflow_net_ratio,
                           {_mc("score_price_base")},
                           {_mc("composite_score")},
                           {_mc("score_tier", "VARCHAR")},
                           {_mc("unknown_risk_count", "INTEGER")},
                           CASE
                               WHEN tm.is_conflict THEN 'SW_CONFLICT'
                               WHEN cs.ts_code IS NOT NULL
                                    AND CAST(cs.bar_state AS VARCHAR) = 'ACTUAL'
                                    AND cs.pct_chg IS NOT NULL
                                    AND NOT isnan(cs.pct_chg)
                                    AND NOT isinf(cs.pct_chg) THEN 'NORMAL'
                               WHEN cs.ts_code IS NOT NULL
                                    AND CAST(cs.bar_state AS VARCHAR) = 'SUSPENDED' THEN 'SUSPENDED'
                               ELSE 'DATA_MISSING'
                           END AS member_status,
                           sb.list_date, sb.delist_date,
                           cs.is_delisting_period AS is_delisting_period
                    FROM target_mem tm
                    LEFT JOIN cs_day cs ON TRIM(CAST(cs.ts_code AS VARCHAR)) = tm.ts_code
                    LEFT JOIN {sb_src} sb ON TRIM(CAST(sb.ts_code AS VARCHAR)) = tm.ts_code
                    LEFT JOIN nc ON nc.ts_code = tm.ts_code
                    WHERE {sec_mem_uni_tm_sql}
                      AND (sb.list_date IS NULL OR sb.list_date <= ?)
                      AND (sb.delist_date IS NULL OR sb.delist_date > ?)
                      AND (cs.ts_code IS NULL OR {sec_mem_uni_cs_sql})
                    ORDER BY
                        {_mc("composite_score").split(" AS ")[0]} DESC NULLS LAST,
                        {_mc("score_price_base").split(" AS ")[0]} DESC NULLS LAST,
                        cs.rps20 DESC NULLS LAST,
                        tm.ts_code ASC
                    """,
                    [
                        *nc_p,
                        eff_date,
                        eff_date,
                        sector_code,
                        eff_date,
                        eff_date,
                        eff_date,
                    ],
                ).fetchall()
                members = [
                    {
                        "ts_code": str(m[0]),
                        "code": _pure_code(str(m[0])),
                        "name": str(m[1] or m[0]),
                        "bar_state": str(m[2] or "DATA_MISSING"),
                        "is_research_universe": _opt_bool(m[3]),
                        "is_st": _opt_bool(m[4]),
                        "raw_close": _clean_num(m[5]),
                        "pct_chg": _clean_num(m[6]),
                        "raw_amount": _clean_num(m[7]),
                        "rps20": _clean_num(m[8]),
                        "moneyflow_net_ratio": _clean_num(m[9]),
                        "score_price_base": _clean_num(m[10]),
                        "composite_score": _clean_num(m[11]),
                        "score_tier": _opt_str(m[12]),
                        "unknown_risk_count": _opt_int(m[13]),
                        "member_status": str(m[14]),
                    }
                    for m in mem_rows
                ]
            else:
                nc_cte = f"WITH {nc_sql_mem}"
                mem_rows = leased.cursor.execute(
                    f"""
                    {nc_cte}
                    SELECT cs.ts_code, {_pit_name_expr(leased, eff_date, "cs.ts_code")} AS name,
                           cs.bar_state, cs.is_research_universe, cs.is_st,
                           cs.raw_close, cs.pct_chg, cs.raw_amount, cs.rps20,
                           cs.moneyflow_net_ratio,
                           {_mc("score_price_base")},
                           {_mc("composite_score")},
                           {_mc("score_tier", "VARCHAR")},
                           {_mc("unknown_risk_count", "INTEGER")}
                    FROM {cs_src} cs
                    LEFT JOIN {sb_src} sb ON sb.ts_code = cs.ts_code
                    LEFT JOIN nc ON nc.ts_code = cs.ts_code
                    WHERE cs.trade_date = ?
                      AND CAST(cs.{sw_col} AS VARCHAR) = ?
                      AND (sb.list_date IS NULL OR sb.list_date <= ?)
                      AND (sb.delist_date IS NULL OR sb.delist_date > ?)
                      AND {sec_mem_uni_cs_sql}
                    ORDER BY
                        {_mc("composite_score").split(" AS ")[0]} DESC NULLS LAST,
                        {_mc("score_price_base").split(" AS ")[0]} DESC NULLS LAST,
                        cs.rps20 DESC NULLS LAST,
                        cs.ts_code ASC
                    """,
                    [*nc_p, eff_date, sector_code, eff_date, eff_date],
                ).fetchall()
                members = [
                    {
                        "ts_code": str(m[0]),
                        "code": _pure_code(str(m[0])),
                        "name": str(m[1] or m[0]),
                        "bar_state": str(m[2] or "UNKNOWN"),
                        "is_research_universe": _opt_bool(m[3]),
                        "is_st": _opt_bool(m[4]),
                        "raw_close": _clean_num(m[5]),
                        "pct_chg": _clean_num(m[6]),
                        "raw_amount": _clean_num(m[7]),
                        "rps20": _clean_num(m[8]),
                        "moneyflow_net_ratio": _clean_num(m[9]),
                        "score_price_base": _clean_num(m[10]),
                        "composite_score": _clean_num(m[11]),
                        "score_tier": _opt_str(m[12]),
                        "unknown_risk_count": _opt_int(m[13]),
                        "member_status": (
                            "NORMAL"
                            if (
                                str(m[2] or "") == "ACTUAL"
                                and _clean_num(m[6]) is not None
                            )
                            else (
                                "SUSPENDED"
                                if str(m[2] or "") == "SUSPENDED"
                                else "DATA_MISSING"
                            )
                        ),
                    }
                    for m in mem_rows
                ]

        # 按个股反查所属申万 PIT 行业与 L2 RRG
        stock_sectors: dict[str, Any] | None = None
        if ts_code and cs_src is not None and sb_src is not None:
            cs_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {cs_src}"
                ).fetchall()
            }
            extra_s = [
                f"cs.{c}" if c in cs_cols else f"NULL AS {c}"
                for c in (
                    "sw_l2_rrg_quadrant",
                    "sw_l2_rs_ratio",
                    "sw_l2_rs_momentum",
                    "sw_l2_price_strength",
                    "sw_l2_strength_score",
                )
            ]
            nc_sql_sec, nc_params_sec = _build_pit_namechange_cte(leased, eff_date)
            s_row = leased.cursor.execute(
                f"""
                WITH {nc_sql_sec}
                SELECT cs.ts_code, {_pit_name_expr(leased, eff_date, "cs.ts_code")} AS name,
                       cs.sw_l1_code, cs.sw_l2_code, cs.sw_l3_code,
                       {", ".join(extra_s)}
                FROM {cs_src} cs
                LEFT JOIN {sb_src} sb ON CAST(sb.ts_code AS VARCHAR) = CAST(cs.ts_code AS VARCHAR)
                LEFT JOIN nc ON CAST(nc.ts_code AS VARCHAR) = CAST(cs.ts_code AS VARCHAR)
                WHERE cs.trade_date = ? AND CAST(cs.ts_code AS VARCHAR) = ?
                LIMIT 1
                """,
                [*nc_params_sec, eff_date, ts_code],
            ).fetchone()
            if s_row is not None:
                sw_names: dict[str, str] = {}
                c_list = [str(x) for x in (s_row[2], s_row[3], s_row[4]) if x]
                if c_list and leased.has_table("dims/sw_industry_classify"):
                    sw_src = leased.read_parquet_sql("dims/sw_industry_classify")
                    ph = ",".join("?" for _ in c_list)
                    for nr in leased.cursor.execute(
                        f"SELECT CAST(index_code AS VARCHAR), CAST(industry_name AS VARCHAR) FROM {sw_src} WHERE CAST(index_code AS VARCHAR) IN ({ph})",
                        c_list,
                    ).fetchall():
                        sw_names[str(nr[0])] = str(nr[1])
                stock_sectors = {
                    "ts_code": str(s_row[0]),
                    "code": _pure_code(str(s_row[0])),
                    "name": str(s_row[1] or s_row[0]),
                    "sw_l1_code": _opt_str(s_row[2]),
                    "sw_l1_name": sw_names.get(str(s_row[2])) if s_row[2] else None,
                    "sw_l2_code": _opt_str(s_row[3]),
                    "sw_l2_name": sw_names.get(str(s_row[3])) if s_row[3] else None,
                    "sw_l3_code": _opt_str(s_row[4]),
                    "sw_l3_name": sw_names.get(str(s_row[4])) if s_row[4] else None,
                    "sw_l2_rrg_quadrant": _opt_str(s_row[5]),
                    "sw_l2_rs_ratio": _clean_num(s_row[6]),
                    "sw_l2_rs_momentum": _clean_num(s_row[7]),
                    "sw_l2_price_strength": _clean_num(s_row[8]),
                    "sw_l2_strength_score": _clean_num(s_row[9]),
                }

        return build_v2_envelope(
            {
                "state": "READY" if sectors else "LEGALLY_EMPTY",
                "sector_level": level,
                "exclude_st": exclude_st,
                "trail_days": trail_days,
                "total_count": len(sectors),
                "sectors": sectors,
                "rrg_trail": rrg_trail,
                "members": members,
                "members_total_count": len(members),
                "stock_sectors": stock_sectors,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=getattr(leased, "schema_contract_version", None),
        )
