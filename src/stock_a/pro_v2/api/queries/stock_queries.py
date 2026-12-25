"""个股解析、双坐标 K 线、个股画像与全池截面筛选查询模块。"""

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
from stock_a.pro_v2.compute.chips_lights_engine import decode_bitmask_summary


def get_stocks_resolve(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    q = (query.get("query") or query.get("q") or "").strip()
    if not q:
        raise ValueError("缺少搜索词参数 query")
    limit = _parse_int_param(query.get("limit"), 12, min_value=1, max_value=50)
    as_of = _parse_date_param(query.get("trade_date"), "trade_date")

    with ctx.reader.leased_cursor() as leased:
        eff_date = as_of or leased.latest_trade_date
        sb_src = leased.read_parquet_sql("dims/stock_basic")
        cs_src = leased.read_parquet_sql("daily_cross_section")
        nc_src = leased.read_parquet_sql("dims/namechange")

        # P1-10：历史搜索严格按截至 eff_date 的历史名称与当日截面资格，
        # 移除 OR UPPER(sb.name) 防未来新名穿越，缺截面时研究资格与 ST 诚实返回 None（UNKNOWN）
        q_upper = q.upper()
        like_pat = f"%{q_upper}%"
        sql = f"""
            WITH sb AS (
                SELECT ts_code, symbol, name, market, exchange, list_status, is_bj, list_date
                FROM {sb_src}
            ),
            nc AS (
                SELECT ts_code, name AS eff_name
                FROM {nc_src}
                WHERE ? IS NOT NULL
                  AND start_date <= ?
                  AND (end_date IS NULL OR end_date >= ?)
                  AND (ann_date IS NULL OR ann_date <= ?)
                QUALIFY ROW_NUMBER() OVER (PARTITION BY ts_code ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST) = 1
            ),
            cs AS (
                SELECT ts_code, bar_state, is_research_universe, is_st, raw_close, pct_chg, exclusion_reason
                FROM {cs_src}
                WHERE trade_date = ?
            )
            SELECT
                sb.ts_code,
                sb.symbol,
                COALESCE(nc.eff_name, sb.name) AS display_name,
                sb.market,
                sb.exchange,
                sb.list_status,
                COALESCE(sb.is_bj, FALSE) AS is_bj,
                cs.is_research_universe AS is_research_universe,
                COALESCE(cs.bar_state, 'UNKNOWN') AS bar_state,
                cs.is_st AS is_st,
                cs.raw_close,
                cs.pct_chg,
                cs.exclusion_reason,
                CASE
                    WHEN UPPER(sb.ts_code) = ? THEN 0
                    WHEN UPPER(sb.symbol) = ? THEN 1
                    WHEN UPPER(COALESCE(nc.eff_name, sb.name)) = ? THEN 2
                    WHEN UPPER(sb.symbol) LIKE ? THEN 3
                    ELSE 4
                END AS match_rank
            FROM sb
            LEFT JOIN nc ON sb.ts_code = nc.ts_code
            LEFT JOIN cs ON sb.ts_code = cs.ts_code
            WHERE (? IS NULL OR sb.list_date IS NULL OR sb.list_date <= ?)
              AND (
                  UPPER(sb.ts_code) LIKE ?
                  OR UPPER(sb.symbol) LIKE ?
                  OR UPPER(COALESCE(nc.eff_name, sb.name)) LIKE ?
              )
            ORDER BY match_rank ASC, sb.ts_code ASC
            LIMIT ?
        """
        prefix_pat = f"{q_upper}%"
        rows = leased.cursor.execute(
            sql,
            [
                eff_date,
                eff_date,
                eff_date,
                eff_date,
                eff_date,
                q_upper,
                q_upper,
                q_upper,
                prefix_pat,
                eff_date,
                eff_date,
                like_pat,
                like_pat,
                like_pat,
                limit,
            ],
        ).fetchall()

        candidates = [
            {
                "ts_code": str(r[0]),
                "code": _pure_code(str(r[0])),
                "symbol": str(r[1] or _pure_code(str(r[0]))),
                "source_symbol": str(r[0]),
                "name": str(r[2] or ""),
                "market": str(r[3] or ""),
                "exchange": str(r[4] or ""),
                "list_status": str(r[5] or ""),
                "is_bj": bool(r[6]),
                "is_research_universe": bool(r[7]) if r[7] is not None else None,
                "formal_research_eligible": bool(r[7]) if r[7] is not None else None,
                "bar_state": str(r[8]),
                "target_bar_present": str(r[8]) == "ACTUAL",
                "is_st": bool(r[9]) if r[9] is not None else None,
                "raw_close": _clean_num(r[10]),
                "pct_chg": _clean_num(r[11]),
                "exclusion_reason": r[12],
            }
            for r in rows
        ]
        exact_pure_matches = [c for c in candidates if c["code"].upper() == q_upper]
        return build_v2_envelope(
            {
                "query": q,
                "ambiguous": len(exact_pure_matches) > 1,
                "candidates": candidates,
                "total": len(candidates),
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
        )


def get_stock_kline(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    raw_code = (query.get("ts_code") or query.get("symbol") or "").strip()
    if not raw_code:
        raise ValueError("缺少证券代码参数 ts_code")
    ts_code = normalize_ts_code(raw_code)
    coord = (query.get("coord") or "QFQ").strip().upper()
    period = (query.get("period") or "daily").strip().lower()
    limit = _parse_int_param(query.get("limit"), 750, min_value=1, max_value=20000)
    as_of = _parse_date_param(query.get("trade_date"), "trade_date")

    # 单租约读取 K 线（as_of=None 时在同租约内取快照最新交易日，消除两次独立 leased_cursor 竞态）
    res = ctx.reader.get_kline(
        ts_code,
        as_of_date=as_of,
        coord=coord,
        period=period,
        limit=limit,
    )
    coord_notice = (
        "未复权（RAW）坐标展示真实历史交易价格，按合同隐藏均线与技术叠加线，避免除权跳空产生视觉误导。"
        if coord == "RAW"
        else (
            "动态前复权（QFQ）严格以当前所选研究日复权因子锚定，绝不引入 T+1 之后未来复权信息。"
            if coord == "QFQ"
            else "静态后复权（HFQ）坐标用于跨年连续收益与技术结构计算。"
        )
    )
    res["code"] = _pure_code(ts_code)
    res["coord_notice"] = coord_notice
    res["trade_date"] = res["as_of_date"]
    return sanitize_json_value(res)


def get_stock_profile(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    raw_code = (query.get("ts_code") or query.get("symbol") or "").strip()
    if not raw_code:
        raise ValueError("缺少证券代码参数 ts_code")
    ts_code = normalize_ts_code(raw_code)
    as_of = _parse_date_param(query.get("trade_date"), "trade_date")

    with ctx.reader.leased_cursor() as leased:
        eff_date = as_of or leased.latest_trade_date
        if eff_date is None:
            raise LakeUninitializedError("当前快照暂无交易日数据")
        sb_src = leased.read_parquet_sql("dims/stock_basic")
        cs_src = leased.read_parquet_sql("daily_cross_section")
        pf_src = leased.read_parquet_sql("price_features_by_sym")
        nc_src = leased.read_parquet_sql("dims/namechange")

        sb_row = leased.cursor.execute(
            f"SELECT ts_code, symbol, name, area, industry, market, exchange, list_status, list_date, delist_date, is_bj "
            f"FROM {sb_src} WHERE ts_code = ? LIMIT 1",
            [ts_code],
        ).fetchone()
        if sb_row is None:
            raise ValueError(f"未在证券基础名录中找到：{ts_code}")

        nc_row = leased.cursor.execute(
            f"SELECT name, is_st, is_delisting_period FROM {nc_src} "
            f"WHERE ts_code = ? AND start_date <= ? "
            f"AND (end_date IS NULL OR end_date >= ?) "
            f"AND (ann_date IS NULL OR ann_date <= ?) "
            f"ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST LIMIT 1",
            [ts_code, eff_date, eff_date, eff_date],
        ).fetchone()

        # P1-C：动态探测 daily_cross_section 实际列头，兼容旧快照并透出 Batch 2 新增量价风险与暴露标签
        cs_actual_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"SELECT column_name FROM (DESCRIBE SELECT * FROM {cs_src})"
            ).fetchall()
        }
        cs_extra_exprs = [
            col if col in cs_actual_cols else f"NULL AS {col}"
            for col in (
                "risk_level",
                "risk_primary_reason",
                "risk_contract",
                "exposure_flags",
                "exposure_quality",
            )
        ]

        cs_row = leased.cursor.execute(
            f"""
            SELECT
                bar_state, is_research_universe, is_bj, is_st,
                sw_l1_code, sw_l2_code, sw_l3_code,
                raw_close, pct_chg, raw_amount,
                turnover_rate, turnover_rate_f, turnover_pct60,
                total_mv, circ_mv, pe_ttm, pb, ps_ttm, dv_ttm,
                pe_ttm_pct5y, pb_pct5y, dv_ttm_pct5y,
                rps5, rps5_chg1, rps5_chg3, rps20, rps20_chg1, rps20_chg3,
                rps60, rps120, ma_bull, exclusion_reason,
                d0_signal, d1_structure, d2_state, active_d2_episode_count,
                risk_lower_bound, risk_upper_bound,
                improvement_age_status, improvement_age_sessions, priority_v1_rank,
                risk_flags, risk_valid_mask, positive_flags, positive_valid_mask,
                f_score, sue, sloan_accrual, moneyflow_net_yuan, moneyflow_net_ratio,
                {", ".join(cs_extra_exprs)}
            FROM {cs_src}
            WHERE ts_code = ? AND trade_date = ?
            LIMIT 1
            """,
            [ts_code, eff_date],
        ).fetchone()

        pf_row = leased.cursor.execute(
            f"""
            SELECT
                bar_state, adj_factor, raw_open, raw_high, raw_low, raw_close, raw_vol, raw_amount,
                hfq_ma5, hfq_ma10, hfq_ma20, hfq_ma60, hfq_ma120, hfq_ma250,
                hfq_atr20, hfq_prior_high20, ret1, ret3, ret5, ret20
            FROM {pf_src}
            WHERE ts_code = ? AND trade_date = ?
            LIMIT 1
            """,
            [ts_code, eff_date],
        ).fetchone()

        display_name = (
            str(nc_row[0]) if (nc_row and nc_row[0]) else str(sb_row[2] or "")
        )
        basic_info = {
            "ts_code": str(sb_row[0]),
            "code": _pure_code(str(sb_row[0])),
            "name": display_name,
            "area": sb_row[3],
            "industry": sb_row[4],
            "market": sb_row[5],
            "exchange": sb_row[6],
            "list_status": sb_row[7],
            "list_date": sb_row[8].isoformat() if isinstance(sb_row[8], date) else None,
            "delist_date": sb_row[9].isoformat()
            if isinstance(sb_row[9], date)
            else None,
            "is_bj": bool(sb_row[10]),
            "is_st": bool(cs_row[3])
            if cs_row is not None
            else bool(nc_row[1] if nc_row else False),
            "is_delisting_period": bool(nc_row[2]) if nc_row else False,
        }

        if cs_row is None:
            profile_data = {
                "present": False,
                "bar_state": str(pf_row[0]) if pf_row else "UNKNOWN",
                "is_research_universe": None,
                "exclusion_reason": "目标研究日暂无该股截面计算记录（可能未上市、已退市或尚未计算该日）",
            }
        else:
            profile_data = {
                "present": True,
                "bar_state": str(cs_row[0]),
                "is_research_universe": bool(cs_row[1]),
                "is_bj": bool(cs_row[2]),
                "is_st": bool(cs_row[3]),
                "sw_l1_code": cs_row[4],
                "sw_l2_code": cs_row[5],
                "sw_l3_code": cs_row[6],
                "raw_close": _clean_num(cs_row[7]),
                "pct_chg": _clean_num(cs_row[8]),
                "raw_amount": _clean_num(cs_row[9]),
                "turnover_rate": _clean_num(cs_row[10]),
                "turnover_rate_f": _clean_num(cs_row[11]),
                "turnover_pct60": _clean_num(cs_row[12]),
                "total_mv": _clean_num(cs_row[13]),
                "circ_mv": _clean_num(cs_row[14]),
                "pe_ttm": _clean_num(cs_row[15]),
                "pb": _clean_num(cs_row[16]),
                "ps_ttm": _clean_num(cs_row[17]),
                "dv_ttm": _clean_num(cs_row[18]),
                "pe_ttm_pct5y": _clean_num(cs_row[19]),
                "pb_pct5y": _clean_num(cs_row[20]),
                "dv_ttm_pct5y": _clean_num(cs_row[21]),
                "rps5": _clean_num(cs_row[22]),
                "rps5_chg1": _clean_num(cs_row[23]),
                "rps5_chg3": _clean_num(cs_row[24]),
                "rps20": _clean_num(cs_row[25]),
                "rps20_chg1": _clean_num(cs_row[26]),
                "rps20_chg3": _clean_num(cs_row[27]),
                "rps60": _clean_num(cs_row[28]),
                "rps120": _clean_num(cs_row[29]),
                "ma_bull": cs_row[30],
                "exclusion_reason": str(cs_row[31] or "未提供落选解释"),
                "d0_signal": cs_row[32],
                "d1_structure": cs_row[33],
                "d2_state": cs_row[34],
                "active_d2_episode_count": int(cs_row[35])
                if cs_row[35] is not None
                else 0,
                "risk_lower_bound": _clean_num(cs_row[36]),
                "risk_upper_bound": _clean_num(cs_row[37]),
                "improvement_age_status": cs_row[38],
                "improvement_age_sessions": int(cs_row[39])
                if cs_row[39] is not None
                else None,
                "priority_v1_rank": int(cs_row[40]) if cs_row[40] is not None else None,
                "risk_flags": int(cs_row[41]) if cs_row[41] is not None else 0,
                "risk_valid_mask": int(cs_row[42]) if cs_row[42] is not None else 0,
                "positive_flags": int(cs_row[43]) if cs_row[43] is not None else 0,
                "positive_valid_mask": int(cs_row[44]) if cs_row[44] is not None else 0,
                "f_score": int(cs_row[45]) if cs_row[45] is not None else None,
                "sue": _clean_num(cs_row[46]),
                "sloan_accrual": _clean_num(cs_row[47]),
                "moneyflow_net_yuan": _clean_num(cs_row[48]),
                "moneyflow_net_ratio": _clean_num(cs_row[49]),
                "risk_level": str(cs_row[50]) if cs_row[50] is not None else None,
                "risk_primary_reason": (
                    str(cs_row[51]) if cs_row[51] is not None else None
                ),
                "risk_contract": str(cs_row[52]) if cs_row[52] is not None else None,
                "exposure_flags": (
                    [x for x in str(cs_row[53]).split(",") if x]
                    if cs_row[53] is not None and str(cs_row[53]).strip()
                    else ([] if cs_row[53] is not None else None)
                ),
                "exposure_quality": (
                    str(cs_row[54]) if cs_row[54] is not None else None
                ),
                "five_lights": decode_bitmask_summary(
                    risk_flags=cs_row[41],
                    risk_valid_mask=cs_row[42],
                    positive_flags=cs_row[43],
                    positive_valid_mask=cs_row[44],
                    is_bj=bool(cs_row[2]),
                    sw_l1_code=cs_row[4],
                ),
            }

        technical = None
        if pf_row is not None:
            adj = _clean_num(pf_row[1])
            scale = (1.0 / adj) if (adj and adj > 0) else None
            technical = {
                "adj_factor": adj,
                "raw_open": _clean_num(pf_row[2]),
                "raw_high": _clean_num(pf_row[3]),
                "raw_low": _clean_num(pf_row[4]),
                "raw_close": _clean_num(pf_row[5]),
                "raw_vol": _clean_num(pf_row[6]),
                "raw_amount": _clean_num(pf_row[7]),
                "qfq_ma5": (_clean_num(pf_row[8]) * scale)
                if (scale and pf_row[8] is not None)
                else None,
                "qfq_ma10": (_clean_num(pf_row[9]) * scale)
                if (scale and pf_row[9] is not None)
                else None,
                "qfq_ma20": (_clean_num(pf_row[10]) * scale)
                if (scale and pf_row[10] is not None)
                else None,
                "qfq_ma60": (_clean_num(pf_row[11]) * scale)
                if (scale and pf_row[11] is not None)
                else None,
                "qfq_atr20": (_clean_num(pf_row[14]) * scale)
                if (scale and pf_row[14] is not None)
                else None,
                "qfq_prior_high20": (_clean_num(pf_row[15]) * scale)
                if (scale and pf_row[15] is not None)
                else None,
                "ret1": _clean_num(pf_row[16]),
                "ret3": _clean_num(pf_row[17]),
                "ret5": _clean_num(pf_row[18]),
                "ret20": _clean_num(pf_row[19]),
            }

        # 附加当日 D2 活跃周期、Radar 变化与 Near-Miss 研究上下文（仅表物理不存在时跳过，绝不静默吞异常）
        d2_episodes: list[dict[str, Any]] = []
        radar_events: list[dict[str, Any]] = []
        near_miss_items: list[dict[str, Any]] = []
        if leased.has_table("d2_episode_state"):
            d2_src = leased.read_parquet_sql("d2_episode_state")
            for er in leased.cursor.execute(
                f"""
                SELECT episode_id, parent_episode_id, episode_class, scenario, state,
                       birth_date, invalidation_line, age_sessions, health_bucket,
                       validity, freshness, tracking, is_active, is_primary, transitions
                FROM {d2_src}
                WHERE ts_code = ? AND trade_date = ?
                ORDER BY is_primary DESC, birth_date DESC
                LIMIT 20
                """,
                [ts_code, eff_date],
            ).fetchall():
                d2_episodes.append(
                    {
                        "episode_id": str(er[0]),
                        "parent_episode_id": er[1],
                        "episode_class": er[2],
                        "scenario": er[3],
                        "state": er[4],
                        "birth_date": er[5].isoformat() if er[5] else None,
                        "invalidation_line": _clean_num(er[6]),
                        "age_sessions": int(er[7] or 0),
                        "health_bucket": er[8],
                        "validity": er[9],
                        "freshness": er[10],
                        "tracking": er[11],
                        "is_active": bool(er[12]),
                        "is_primary": bool(er[13]),
                        "transitions": [x for x in str(er[14] or "").split(",") if x],
                    }
                )
        if leased.has_table("stock_radar_events"):
            rd_src = leased.read_parquet_sql("stock_radar_events")
            for rr in leased.cursor.execute(
                f"""
                SELECT event_type, scenario, is_primary_event, priority_rank,
                       why_now, waiting_for, invalid_if, annotations,
                       risk_level, risk_lower_bound, risk_upper_bound, risk_primary_reason,
                       exposure_flags, exposure_quality
                FROM {rd_src}
                WHERE entity_type = 'STOCK' AND entity_id = ? AND trade_date = ?
                ORDER BY is_primary_event DESC
                LIMIT 10
                """,
                [ts_code, eff_date],
            ).fetchall():
                radar_events.append(
                    {
                        "event_type": rr[0],
                        "scenario": rr[1],
                        "is_primary_event": bool(rr[2]),
                        "priority_rank": int(rr[3]) if rr[3] is not None else None,
                        "why_now": rr[4],
                        "waiting_for": rr[5],
                        "invalid_if": rr[6],
                        "annotations": [x for x in str(rr[7] or "").split(",") if x],
                        "risk_level": rr[8],
                        "risk_lower_bound": rr[9],
                        "risk_upper_bound": rr[10],
                        "risk_primary_reason": rr[11],
                        "exposure_flags": [
                            x for x in str(rr[12] or "").split(",") if x
                        ],
                        "exposure_quality": rr[13],
                    }
                )
        if leased.has_table("stock_near_miss"):
            nm_src = leased.read_parquet_sql("stock_near_miss")
            for nr in leased.cursor.execute(
                f"""
                SELECT scenario, path_id, failed_predicate_id, soft_kind,
                       actual_value, threshold_value, operator, distance, tolerance, normalized_distance
                FROM {nm_src}
                WHERE ts_code = ? AND trade_date = ?
                ORDER BY normalized_distance ASC
                LIMIT 10
                """,
                [ts_code, eff_date],
            ).fetchall():
                near_miss_items.append(
                    {
                        "scenario": nr[0],
                        "path_id": nr[1],
                        "failed_predicate_id": nr[2],
                        "soft_kind": nr[3],
                        "actual_value": _clean_num(nr[4]),
                        "threshold_value": _clean_num(nr[5]),
                        "operator": nr[6],
                        "distance": _clean_num(nr[7]),
                        "tolerance": _clean_num(nr[8]),
                        "normalized_distance": _clean_num(nr[9]),
                    }
                )

        return build_v2_envelope(
            {
                "basic": basic_info,
                "profile": profile_data,
                "technical": technical,
                "research_context": {
                    "d2_episodes": d2_episodes,
                    "radar_events": radar_events,
                    "near_miss": near_miss_items,
                },
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
        )


def post_stocks_screen(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    as_of = _parse_date_param(body.get("trade_date"), "trade_date")
    q = str(body.get("q") or "").strip().upper()
    page = _parse_int_param(body.get("page"), 1, min_value=1, max_value=1000)
    page_size = _parse_int_param(body.get("page_size"), 50, min_value=1, max_value=200)
    only_universe = _parse_bool_param(body.get("only_research_universe"), False)
    only_ma_bull = _parse_bool_param(body.get("only_ma_bull"), False)
    sort_by = str(body.get("sort_by") or "rps20").strip()
    sort_dir = (
        "ASC"
        if str(body.get("sort_dir") or "desc").strip().lower() == "asc"
        else "DESC"
    )

    allowed_sorts = {
        "rps20": "cs.rps20",
        "rps5": "cs.rps5",
        "pct_chg": "cs.pct_chg",
        "raw_amount": "cs.raw_amount",
        "turnover_rate": "cs.turnover_rate",
        "pe_ttm": "cs.pe_ttm",
        "ts_code": "cs.ts_code",
    }
    if sort_by not in allowed_sorts:
        raise ValueError(
            f"不支持的排序字段 sort_by={sort_by}，允许值：{sorted(allowed_sorts)}"
        )
    order_col = allowed_sorts[sort_by]

    with ctx.reader.leased_cursor() as leased:
        eff_date = as_of or leased.latest_trade_date
        if eff_date is None:
            raise LakeUninitializedError("当前快照暂无交易日数据")
        cs_src = leased.read_parquet_sql("daily_cross_section")
        sb_src = leased.read_parquet_sql("dims/stock_basic")
        nc_src = leased.read_parquet_sql("dims/namechange")

        # 复用严格 PIT namechange CTE（ann_date <= eff_date），确保筛选列表名称与详情页及 ST 徽标一致
        nc_cte = f"""
            WITH nc AS (
                SELECT ts_code, name AS eff_name
                FROM {nc_src}
                WHERE start_date <= ?
                  AND (end_date IS NULL OR end_date >= ?)
                  AND (ann_date IS NULL OR ann_date <= ?)
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY ts_code ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST
                ) = 1
            )
        """
        nc_params: list[Any] = [eff_date, eff_date, eff_date]

        where_parts = ["cs.trade_date = ?"]
        params: list[Any] = [eff_date]
        if only_universe:
            where_parts.append("cs.is_research_universe = TRUE")
        if only_ma_bull:
            where_parts.append("cs.ma_bull = TRUE")
        if q:
            where_parts.append(
                "(UPPER(cs.ts_code) LIKE ? OR UPPER(COALESCE(nc.eff_name, sb.name, '')) LIKE ?)"
            )
            params.extend([f"%{q}%", f"%{q}%"])
        where_sql = " AND ".join(where_parts)

        total = int(
            leased.cursor.execute(
                f"{nc_cte} SELECT COUNT(*) FROM {cs_src} cs "
                f"LEFT JOIN {sb_src} sb ON cs.ts_code = sb.ts_code "
                f"LEFT JOIN nc ON cs.ts_code = nc.ts_code "
                f"WHERE {where_sql}",
                [*nc_params, *params],
            ).fetchone()[0]
        )
        offset = (page - 1) * page_size
        rows = leased.cursor.execute(
            f"""
            {nc_cte}
            SELECT
                cs.ts_code, COALESCE(nc.eff_name, sb.name, '') AS name, cs.bar_state,
                cs.is_research_universe, cs.is_bj, cs.is_st,
                cs.raw_close, cs.pct_chg, cs.raw_amount,
                cs.turnover_rate, cs.turnover_pct60,
                cs.pe_ttm, cs.pe_ttm_pct5y, cs.pb, cs.pb_pct5y,
                cs.rps5, cs.rps20, cs.rps20_chg1, cs.ma_bull, cs.exclusion_reason
            FROM {cs_src} cs
            LEFT JOIN {sb_src} sb ON cs.ts_code = sb.ts_code
            LEFT JOIN nc ON cs.ts_code = nc.ts_code
            WHERE {where_sql}
            ORDER BY {order_col} {sort_dir} NULLS LAST, cs.ts_code ASC
            LIMIT ? OFFSET ?
            """,
            [*nc_params, *params, page_size, offset],
        ).fetchall()

        items = [
            {
                "ts_code": str(r[0]),
                "code": _pure_code(str(r[0])),
                "name": str(r[1]),
                "bar_state": str(r[2]),
                "is_research_universe": bool(r[3]),
                "is_bj": bool(r[4]),
                "is_st": bool(r[5]),
                "raw_close": _clean_num(r[6]),
                "pct_chg": _clean_num(r[7]),
                "raw_amount": _clean_num(r[8]),
                "turnover_rate": _clean_num(r[9]),
                "turnover_pct60": _clean_num(r[10]),
                "pe_ttm": _clean_num(r[11]),
                "pe_ttm_pct5y": _clean_num(r[12]),
                "pb": _clean_num(r[13]),
                "pb_pct5y": _clean_num(r[14]),
                "rps5": _clean_num(r[15]),
                "rps20": _clean_num(r[16]),
                "rps20_chg1": _clean_num(r[17]),
                "ma_bull": r[18],
                "exclusion_reason": str(r[19] or ""),
            }
            for r in rows
        ]
        return build_v2_envelope(
            {
                "items": items,
                "total": total,
                "page": page,
                "page_size": page_size,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
        )
