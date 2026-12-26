"""个股解析、双坐标 K 线、个股画像与 V3.2 全池截面筛选查询模块。"""

from __future__ import annotations

from datetime import date
from typing import Any
from uuid import uuid4

import polars as pl

from stock_a.pro_v2.api.common import (
    _clean_num,
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
    _pure_code,
    build_pit_name_cte,
    pit_display_name_sql,
)
from stock_a.pro_v2.api.queries.factor_backtest_queries import (
    Phase4RequestError,
    _http_budget,
    _neutralize,
    _require_registered_factor,
    factor_panel,
    signal_fields,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.compute.chips_lights_engine import (
    decode_bitmask_summary,
    decode_tech_risk_summary,
)
from stock_a.pro_v2.compute.decision_contract import (
    DECISION_AT_ALLOWED_FIELDS,
    DecisionAtViolationError,
    normalize_decision_at,
)
from stock_a.pro_v2.compute.thresholds import SCORE_PRESET_WEIGHTS
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError
from stock_a.pro_v2.lake.schemas import DECISION_AT_NEXT_OPEN_0905

_COORD_SEMANTIC_MAP: dict[str, str] = {
    "QFQ": "FORWARD_ADJUSTED",
    "RAW": "RAW_UNADJUSTED",
    "HFQ": "BACKWARD_ADJUSTED",
}

_VALID_RANKING_MODES: frozenset[str] = frozenset(
    {"AUTO", "FULL_4D", "PRICE_BASE", "ALL"}
)
_VALID_RRG_QUADRANTS: frozenset[str] = frozenset(
    {"LEADING", "WEAKENING", "LAGGING", "IMPROVING", "UNKNOWN"}
)
_VALID_SCORE_TIERS: frozenset[str] = frozenset(
    {"FULL_4D", "PARTIAL_COVERAGE", "BASE_ONLY"}
)
_VALID_SAFETY_STATUSES: frozenset[str] = frozenset(
    {"ALL_VERIFIED", "PARTIAL_UNKNOWN", "ALL_UNKNOWN"}
)


def _opt_bool(val: Any) -> bool | None:
    """严格保留三态布尔（None 绝不折为 False，闭合 P0-08b）。"""
    return None if val is None else bool(val)


def _opt_int(val: Any) -> int | None:
    return None if val is None else int(val)


def _opt_str(val: Any) -> str | None:
    return None if val is None else str(val)


def _parse_optional_float(raw: Any, label: str) -> float | None:
    if raw is None or str(raw).strip() == "":
        return None
    if isinstance(raw, bool):
        raise ValueError(f"浮点参数 {label} 不接受布尔值：{raw}")
    try:
        v = float(raw)
    except (TypeError, ValueError) as err:
        raise ValueError(f"浮点参数 {label} 非法：{raw}") from err
    cleaned = _clean_num(v)
    if cleaned is None:
        raise ValueError(f"浮点参数 {label} 不接受 NaN/Inf：{raw}")
    return cleaned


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
        nc_cte_sql, nc_params, is_latest_d = build_pit_name_cte(leased, eff_date)
        disp_name_sql = pit_display_name_sql(
            "sb.ts_code", "sb.name", is_latest_date=is_latest_d
        )
        has_nc_table = leased.has_table("dims/namechange")
        has_alias = leased.has_table("dims/security_alias_map")
        q_upper = q.upper()
        like_pat = f"%{q_upper}%"

        # P1-03：历史曾用名命中须同时证明生效起日（start_date <= eff_date）与明确公告可见日
        # （ann_date IS NOT NULL AND ann_date <= eff_date），缺公告证据严禁经任一路径命中。
        nc_hist_cte = ""
        nc_hist_join = ""
        nc_hist_cond = ""
        nc_hist_params: list[Any] = []
        if has_nc_table:
            nc_src_hist = leased.read_parquet_sql("dims/namechange")
            nc_hist_cte = f""",
            nc_hist AS (
                SELECT DISTINCT CAST(ts_code AS VARCHAR) AS ts_code
                FROM {nc_src_hist}
                WHERE (? IS NULL OR start_date IS NULL OR start_date <= ?)
                  AND ann_date IS NOT NULL
                  AND (? IS NULL OR ann_date <= ?)
                  AND COALESCE(TRIM(CAST(name AS VARCHAR)), '') <> ''
                  AND UPPER(CAST(name AS VARCHAR)) LIKE ?
            )"""
            nc_hist_join = (
                "LEFT JOIN nc_hist ON CAST(sb.ts_code AS VARCHAR) = nc_hist.ts_code"
            )
            nc_hist_cond = "OR nc_hist.ts_code IS NOT NULL"
            nc_hist_params = [eff_date, eff_date, eff_date, eff_date, like_pat]

        alias_cte = ""
        alias_join = ""
        alias_match_cond = ""
        alias_params: list[Any] = []
        if has_alias:
            alias_src = leased.read_parquet_sql("dims/security_alias_map")
            alias_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {alias_src}"
                ).fetchall()
            }
            has_alias_ann = "ann_date" in alias_cols
            # 始终保留已生效代码别名（如 BSE_920_CODE / DELISTED_LEGACY_CODE / PRIMARY_IDENTITY）；
            # HISTORICAL_NAME 两条路径统一要求明确公告可见证据（ann_date IS NOT NULL AND ann_date <= eff_date），
            # 存在 dims/namechange 时由 nc_hist 覆盖该表内标的，此处仅对表外标的或仅有别名表分支兜底放行。
            if has_nc_table:
                if has_alias_ann:
                    nc_src_excl = leased.read_parquet_sql("dims/namechange")
                    hist_name_branch = f"""
                      OR (
                          CAST(relation_kind AS VARCHAR) = 'HISTORICAL_NAME'
                          AND ann_date IS NOT NULL
                          AND (? IS NULL OR ann_date <= ?)
                          AND COALESCE(TRIM(CAST(alias_name AS VARCHAR)), '') <> ''
                          AND UPPER(CAST(alias_name AS VARCHAR)) LIKE ?
                          AND CAST(ts_code AS VARCHAR) NOT IN (
                              SELECT DISTINCT CAST(ts_code AS VARCHAR) FROM {nc_src_excl}
                          )
                      )"""
                    hist_name_params: list[Any] = [eff_date, eff_date, like_pat]
                else:
                    hist_name_branch = ""
                    hist_name_params = []
            elif has_alias_ann:
                hist_name_branch = """
                      OR (
                          CAST(relation_kind AS VARCHAR) = 'HISTORICAL_NAME'
                          AND ann_date IS NOT NULL
                          AND (? IS NULL OR ann_date <= ?)
                          AND COALESCE(TRIM(CAST(alias_name AS VARCHAR)), '') <> ''
                          AND UPPER(CAST(alias_name AS VARCHAR)) LIKE ?
                      )"""
                hist_name_params = [eff_date, eff_date, like_pat]
            else:
                hist_name_branch = ""
                hist_name_params = []

            alias_cte = f""",
            al AS (
                SELECT DISTINCT CAST(ts_code AS VARCHAR) AS ts_code
                FROM {alias_src}
                WHERE (? IS NULL OR effective_start IS NULL OR effective_start <= ?)
                  AND (
                      (
                          (? IS NULL OR effective_end IS NULL OR effective_end >= ?)
                          AND UPPER(CAST(alias_code AS VARCHAR)) LIKE ?
                      ){hist_name_branch}
                  )
            )"""
            alias_join = "LEFT JOIN al ON CAST(sb.ts_code AS VARCHAR) = al.ts_code"
            alias_match_cond = "OR al.ts_code IS NOT NULL"
            alias_params = [
                eff_date,
                eff_date,
                eff_date,
                eff_date,
                like_pat,
                *hist_name_params,
            ]

        sql = f"""
            WITH sb AS (
                SELECT ts_code, symbol, name, market, exchange, list_status, is_bj, list_date
                FROM {sb_src}
            ),
            {nc_cte_sql},
            cs AS (
                SELECT ts_code, bar_state, is_research_universe, is_st, raw_close, pct_chg, exclusion_reason
                FROM {cs_src}
                WHERE trade_date = ?
            ){nc_hist_cte}{alias_cte}
            SELECT
                sb.ts_code,
                sb.symbol,
                {disp_name_sql} AS display_name,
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
                    WHEN UPPER({disp_name_sql}) = ? THEN 2
                    WHEN UPPER(sb.symbol) LIKE ? THEN 3
                    WHEN UPPER({disp_name_sql}) LIKE ? THEN 4
                    ELSE 5
                END AS match_rank
            FROM sb
            LEFT JOIN nc ON CAST(sb.ts_code AS VARCHAR) = CAST(nc.ts_code AS VARCHAR)
            LEFT JOIN cs ON sb.ts_code = cs.ts_code
            {nc_hist_join}
            {alias_join}
            WHERE (? IS NULL OR sb.list_date IS NULL OR sb.list_date <= ?)
              AND (
                  UPPER(sb.ts_code) LIKE ?
                  OR UPPER(sb.symbol) LIKE ?
                  OR UPPER({disp_name_sql}) LIKE ?
                  {nc_hist_cond}
                  {alias_match_cond}
              )
            ORDER BY match_rank ASC, sb.ts_code ASC
            LIMIT ?
        """
        prefix_pat = f"{q_upper}%"
        rows = leased.cursor.execute(
            sql,
            [
                *nc_params,
                eff_date,
                *nc_hist_params,
                *alias_params,
                q_upper,
                q_upper,
                q_upper,
                prefix_pat,
                like_pat,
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
                "entity_type": "STOCK",
                "ts_code": str(r[0]),
                "code": _pure_code(str(r[0])),
                "symbol": str(r[1] or _pure_code(str(r[0]))),
                "source_symbol": str(r[0]),
                "name": str(r[2] or ""),
                "market": str(r[3] or ""),
                "exchange": str(r[4] or ""),
                "list_status": str(r[5] or ""),
                "is_bj": bool(r[6]),
                "is_research_universe": _opt_bool(r[7]),
                "formal_research_eligible": _opt_bool(r[7]),
                "bar_state": str(r[8]),
                "target_bar_present": str(r[8]) == "ACTUAL",
                "is_st": _opt_bool(r[9]),
                "raw_close": _clean_num(r[10]),
                "pct_chg": _clean_num(r[11]),
                "exclusion_reason": r[12],
            }
            for r in rows
        ]
        # R3-P1-20：合并核心指数目录（market-reference-indices.json）以支持按代码/名称搜索核心基准指数
        if len(candidates) < limit:
            try:
                from stock_a.pro_v2.config import _load_market_reference_indices_json

                idx_doc = _load_market_reference_indices_json(ctx.config.config_root)
                existing_codes = {c["ts_code"].upper() for c in candidates}
                idx_close_map: dict[str, tuple[float | None, float | None]] = {}
                if leased.has_table("dims/index_daily") and eff_date is not None:
                    idx_src = leased.read_parquet_sql("dims/index_daily")
                    idx_cols = {
                        str(c[0])
                        for c in leased.cursor.execute(
                            f"DESCRIBE SELECT * FROM {idx_src}"
                        ).fetchall()
                    }
                    pct_expr = "pct_chg" if "pct_chg" in idx_cols else "NULL::DOUBLE"
                    for ir in leased.cursor.execute(
                        f"SELECT CAST(ts_code AS VARCHAR), close, {pct_expr} FROM {idx_src} WHERE trade_date = ?",
                        [eff_date],
                    ).fetchall():
                        idx_close_map[str(ir[0]).upper()] = (
                            _clean_num(ir[1]),
                            _clean_num(ir[2]),
                        )
                for idx_item in idx_doc.get("indices", []):
                    ic = str(
                        idx_item.get("ts_code") or idx_item.get("source_symbol") or ""
                    ).strip()
                    iname = str(idx_item.get("name") or ic).strip()
                    if not ic or ic.upper() in existing_codes:
                        continue
                    ipure = _pure_code(ic)
                    if (
                        q_upper in ic.upper()
                        or q_upper in ipure.upper()
                        or q_upper in iname.upper()
                    ):
                        ic_close, ic_pct = idx_close_map.get(ic.upper(), (None, None))
                        candidates.append(
                            {
                                "entity_type": "INDEX",
                                "ts_code": ic,
                                "code": ipure,
                                "symbol": ipure,
                                "source_symbol": ic,
                                "name": iname,
                                "market": "INDEX",
                                "exchange": ic.split(".")[-1] if "." in ic else "",
                                "list_status": "L",
                                "is_bj": False,
                                "is_research_universe": False,
                                "formal_research_eligible": False,
                                "bar_state": "ACTUAL"
                                if ic_close is not None
                                else "UNKNOWN",
                                "target_bar_present": ic_close is not None,
                                "is_st": False,
                                "raw_close": ic_close,
                                "pct_chg": ic_pct,
                                "exclusion_reason": "REFERENCE_INDEX",
                            }
                        )
                        existing_codes.add(ic.upper())
                        if len(candidates) >= limit:
                            break
            except Exception:
                pass
        exact_pure_matches = [c for c in candidates if c["code"].upper() == q_upper]
        return build_v2_envelope(
            {
                "query": q,
                "ambiguous": len(exact_pure_matches) > 1,
                "candidates": candidates,
                "total_count": len(candidates),
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=getattr(leased, "schema_contract_version", None),
        )


def get_stock_kline(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/stock/kline：统一走 build_v2_envelope 信封，透出 V3.2 按需 QFQ 结构注解。"""
    raw_code = (query.get("ts_code") or query.get("symbol") or "").strip()
    if not raw_code:
        raise ValueError("缺少证券代码参数 ts_code")
    ts_code = normalize_ts_code(raw_code)
    coord = (query.get("coord") or "QFQ").strip().upper()
    period = (query.get("period") or "daily").strip().lower()
    limit = _parse_int_param(query.get("limit"), 750, min_value=1, max_value=20000)
    as_of = _parse_date_param(query.get("trade_date"), "trade_date")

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
    payload = dict(res)
    payload["code"] = _pure_code(ts_code)
    payload["coord_semantic"] = _COORD_SEMANTIC_MAP.get(coord, coord)
    payload["coord_notice"] = coord_notice
    # 明确移除已退役旧 D1 字段，统一使用 structure_annotations
    payload.pop("d1_anchors", None)
    return build_v2_envelope(
        payload,
        snapshot_seq=int(res.get("snapshot_seq") or 0),
        trade_date=res.get("as_of_date"),
        schema_contract_version=res.get("schema_contract_version"),
    )


def _lookup_sw_names(leased: Any, codes: list[str | None]) -> dict[str, str]:
    valid_codes = sorted({str(c).strip() for c in codes if c and str(c).strip()})
    if not valid_codes or not leased.has_table("dims/sw_industry_classify"):
        return {}
    sw_src = leased.read_parquet_sql("dims/sw_industry_classify")
    ph = ",".join("?" for _ in valid_codes)
    rows = leased.cursor.execute(
        f"""
        SELECT CAST(index_code AS VARCHAR), CAST(industry_name AS VARCHAR)
        FROM {sw_src}
        WHERE CAST(index_code AS VARCHAR) IN ({ph})
        """,
        valid_codes,
    ).fetchall()
    return {str(r[0]): str(r[1]) for r in rows if r[0] is not None and r[1] is not None}


def get_stock_profile(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/stock/profile：V3.2 个股完整画像（严格 is_st 三态、申万中文名、L2 RRG、双层 10 灯、双轨评分与最新日 TDX GN）。"""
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
        has_nc_prof = leased.has_table("dims/namechange")
        nc_src = leased.read_parquet_sql("dims/namechange") if has_nc_prof else ""

        sb_row = leased.cursor.execute(
            f"SELECT ts_code, symbol, name, area, industry, market, exchange, list_status, list_date, delist_date, is_bj "
            f"FROM {sb_src} WHERE ts_code = ? LIMIT 1",
            [ts_code],
        ).fetchone()
        if sb_row is None:
            raise ValueError(f"未在证券基础名录中找到：{ts_code}")

        nc_row = (
            leased.cursor.execute(
                f"SELECT name, is_st, is_delisting_period FROM {nc_src} "
                f"WHERE ts_code = ? AND start_date <= ? "
                f"AND (end_date IS NULL OR end_date >= ?) "
                f"AND ann_date IS NOT NULL AND ann_date <= ? "
                f"ORDER BY start_date DESC NULLS LAST, ann_date DESC NULLS LAST LIMIT 1",
                [ts_code, eff_date, eff_date, eff_date],
            ).fetchone()
            if has_nc_prof
            else None
        )

        cs_actual_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"SELECT column_name FROM (DESCRIBE SELECT * FROM {cs_src})"
            ).fetchall()
        }
        cs_want_cols = (
            "bar_state",
            "is_research_universe",
            "is_bj",
            "is_st",
            "is_delisting_period",
            "sw_l1_code",
            "sw_l2_code",
            "sw_l3_code",
            "raw_close",
            "pct_chg",
            "raw_amount",
            "up_limit",
            "down_limit",
            "turnover_rate",
            "turnover_rate_f",
            "turnover_pct60",
            "total_mv",
            "circ_mv",
            "pe_ttm",
            "pb",
            "ps_ttm",
            "dv_ttm",
            "pe_ttm_pct5y",
            "pb_pct5y",
            "dv_ttm_pct5y",
            "rps5",
            "rps5_chg1",
            "rps5_chg3",
            "rps20",
            "rps20_chg1",
            "rps20_chg3",
            "rps60",
            "rps120",
            "ma_bull",
            "exclusion_reason",
            "bias20_atr",
            "ma20_slope_atr",
            "amount_ratio20",
            "clv",
            "pos60",
            "dist_to_high20",
            "volatility20",
            "f_score",
            "sue",
            "sloan_accrual",
            "moneyflow_net_yuan",
            "moneyflow_net_ratio",
            "flow_5d_ratio",
            "flow_20d_ratio",
            "margin_net_buy_ratio",
            "is_margin_eligible",
            "sw_l2_rs20_pct",
            "sw_l2_price_strength",
            "sw_l2_rrg_quadrant",
            "sw_l2_rs_ratio",
            "sw_l2_rs_momentum",
            "sw_l2_strength_score",
            "risk_flags",
            "risk_valid_mask",
            "positive_flags",
            "positive_valid_mask",
            "tech_risk_flags",
            "tech_risk_valid_mask",
            "score_momentum_w1",
            "score_momentum",
            "score_safety_tech",
            "score_safety_known",
            "score_safety_min",
            "score_safety_max",
            "score_safety",
            "unknown_risk_count",
            "safety_eval_status",
            "score_flow",
            "score_fundamental",
            "fundamental_applicable_group",
            "score_fundamental_group_pct",
            "score_price_base",
            "score_price_base_rank",
            "composite_score",
            "partial_composite_score",
            "score_tier",
            "score_coverage_mask",
            "composite_rank",
        )
        cs_sel = [c if c in cs_actual_cols else f"NULL AS {c}" for c in cs_want_cols]
        cs_raw = leased.cursor.execute(
            f"SELECT {', '.join(cs_sel)} FROM {cs_src} WHERE ts_code = ? AND trade_date = ? LIMIT 1",
            [ts_code, eff_date],
        ).fetchone()
        cs_map = (
            dict(zip(cs_want_cols, cs_raw, strict=True)) if cs_raw is not None else None
        )

        pf_actual_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"SELECT column_name FROM (DESCRIBE SELECT * FROM {pf_src})"
            ).fetchall()
        }
        pf_want_cols = (
            "bar_state",
            "adj_factor",
            "raw_open",
            "raw_high",
            "raw_low",
            "raw_close",
            "raw_vol",
            "raw_amount",
            "hfq_ma5",
            "hfq_ma10",
            "hfq_ma20",
            "hfq_ma60",
            "hfq_ma120",
            "hfq_ma250",
            "hfq_atr20",
            "hfq_prior_high20",
            "hfq_prior_low20",
            "ret1",
            "ret3",
            "ret5",
            "ret20",
            "ret60",
            "amount_ma20",
            "amount_ratio20",
            "clv",
            "bias20_atr",
            "ma20_slope_atr",
            "pos60",
            "dist_to_high20",
            "volatility20",
            "range_ratio20",
        )
        pf_sel = [c if c in pf_actual_cols else f"NULL AS {c}" for c in pf_want_cols]
        pf_raw = leased.cursor.execute(
            f"SELECT {', '.join(pf_sel)} FROM {pf_src} WHERE ts_code = ? AND trade_date = ? LIMIT 1",
            [ts_code, eff_date],
        ).fetchone()
        pf_map = (
            dict(zip(pf_want_cols, pf_raw, strict=True)) if pf_raw is not None else None
        )

        # P0-08b：严格保留 is_st 与 is_delisting_period 三态（True/False/None），严禁 bool(None) 折为 False
        cs_is_st = _opt_bool(cs_map["is_st"]) if cs_map is not None else None
        nc_is_st = _opt_bool(nc_row[1]) if nc_row is not None else None
        eff_is_st = cs_is_st if cs_is_st is not None else nc_is_st

        cs_delist = (
            _opt_bool(cs_map["is_delisting_period"]) if cs_map is not None else None
        )
        nc_delist = _opt_bool(nc_row[2]) if nc_row is not None else None
        eff_delist = cs_delist if cs_delist is not None else nc_delist

        sw_l1 = _opt_str(cs_map["sw_l1_code"]) if cs_map is not None else None
        sw_l2 = _opt_str(cs_map["sw_l2_code"]) if cs_map is not None else None
        sw_l3 = _opt_str(cs_map["sw_l3_code"]) if cs_map is not None else None
        sw_names = _lookup_sw_names(leased, [sw_l1, sw_l2, sw_l3])

        # 最新交易日 TDX GN 标签（历史日物理排除）
        tdx_gn_tags: list[dict[str, Any]] = []
        tdx_gn_status = "HISTORICAL_EXCLUDED"
        if (
            leased.latest_trade_date is not None
            and eff_date == leased.latest_trade_date
        ):
            if leased.has_table("tdx_gn_today_only"):
                gn_src = leased.read_parquet_sql("tdx_gn_today_only")
                max_obs_row = leased.cursor.execute(
                    f"SELECT MAX(CAST(observed_date AS DATE)) FROM {gn_src}"
                ).fetchone()
                max_obs = (
                    max_obs_row[0]
                    if (max_obs_row and isinstance(max_obs_row[0], date))
                    else None
                )
                if max_obs == eff_date:
                    tdx_gn_status = "LATEST_DAY_ONLY"
                    for gr in leased.cursor.execute(
                        f"""
                        SELECT CAST(gn_code AS VARCHAR), CAST(gn_name AS VARCHAR), observed_date
                        FROM {gn_src}
                        WHERE CAST(ts_code AS VARCHAR) = ? AND CAST(observed_date AS DATE) = ?
                        ORDER BY gn_code ASC
                        """,
                        [ts_code, eff_date],
                    ).fetchall():
                        tdx_gn_tags.append(
                            {
                                "gn_code": str(gr[0]),
                                "gn_name": str(gr[1] or gr[0]),
                                "observed_date": gr[2].isoformat()
                                if isinstance(gr[2], date)
                                else str(gr[2]),
                            }
                        )
                else:
                    tdx_gn_status = "STALE_OR_UNALIGNED"
            else:
                tdx_gn_status = "NOT_AVAILABLE"

        # P1-03：复用全站统一按日 PIT 简称逻辑（严格要求 ann_date IS NOT NULL AND ann_date <= eff_date）
        nc_cte_prof, nc_params_prof, is_latest_prof = build_pit_name_cte(
            leased, eff_date
        )
        prof_disp_sql = pit_display_name_sql(
            "sb.ts_code", "sb.name", is_latest_date=is_latest_prof
        )
        disp_row = leased.cursor.execute(
            f"""
            WITH {nc_cte_prof}
            SELECT {prof_disp_sql}
            FROM {sb_src} sb
            LEFT JOIN nc ON CAST(sb.ts_code AS VARCHAR) = CAST(nc.ts_code AS VARCHAR)
            WHERE sb.ts_code = ?
            LIMIT 1
            """,
            [*nc_params_prof, ts_code],
        ).fetchone()
        display_name = (
            str(disp_row[0]).strip()
            if (disp_row and disp_row[0] and str(disp_row[0]).strip())
            else str(sb_row[0])
        )
        basic_info = {
            "ts_code": str(sb_row[0]),
            "code": _pure_code(str(sb_row[0])),
            "name": display_name,
            "area": sb_row[3],
            "industry": sb_row[4],
            "sw_l1_code": sw_l1,
            "sw_l1_name": sw_names.get(sw_l1) if sw_l1 else None,
            "sw_l2_code": sw_l2,
            "sw_l2_name": sw_names.get(sw_l2) if sw_l2 else None,
            "sw_l3_code": sw_l3,
            "sw_l3_name": sw_names.get(sw_l3) if sw_l3 else None,
            "market": sb_row[5],
            "exchange": sb_row[6],
            "list_status": sb_row[7],
            "list_date": sb_row[8].isoformat() if isinstance(sb_row[8], date) else None,
            "delist_date": sb_row[9].isoformat()
            if isinstance(sb_row[9], date)
            else None,
            "is_bj": bool(sb_row[10]),
            "is_st": eff_is_st,
            "is_delisting_period": eff_delist,
        }

        if cs_map is None:
            profile_data: dict[str, Any] = {
                "present": False,
                "bar_state": str(pf_map["bar_state"])
                if (pf_map and pf_map["bar_state"])
                else "UNKNOWN",
                "is_research_universe": None,
                "is_st": eff_is_st,
                "is_delisting_period": eff_delist,
                "exclusion_reason": "目标研究日暂无该股截面计算记录（可能未上市、已退市或尚未计算该日）",
            }
        else:
            is_uni = _opt_bool(cs_map["is_research_universe"])
            bar_st = _opt_str(cs_map["bar_state"]) or "UNKNOWN"
            profile_data = {
                "present": True,
                "bar_state": bar_st,
                "is_research_universe": is_uni,
                "is_bj": bool(cs_map["is_bj"]),
                # R3-P1-24：profile.is_st 与 basic.is_st 统一使用 eff_is_st PIT 三态
                "is_st": eff_is_st,
                "is_delisting_period": eff_delist,
                "sw_l1_code": sw_l1,
                "sw_l1_name": sw_names.get(sw_l1) if sw_l1 else None,
                "sw_l2_code": sw_l2,
                "sw_l2_name": sw_names.get(sw_l2) if sw_l2 else None,
                "sw_l3_code": sw_l3,
                "sw_l3_name": sw_names.get(sw_l3) if sw_l3 else None,
                "sw_l2_rs20_pct": _clean_num(cs_map["sw_l2_rs20_pct"]),
                "sw_l2_price_strength": _clean_num(cs_map["sw_l2_price_strength"]),
                "sw_l2_rrg_quadrant": _opt_str(cs_map["sw_l2_rrg_quadrant"]),
                "sw_l2_rs_ratio": _clean_num(cs_map["sw_l2_rs_ratio"]),
                "sw_l2_rs_momentum": _clean_num(cs_map["sw_l2_rs_momentum"]),
                "sw_l2_strength_score": _clean_num(cs_map["sw_l2_strength_score"]),
                "raw_close": _clean_num(cs_map["raw_close"]),
                "pct_chg": _clean_num(cs_map["pct_chg"]),
                "raw_amount": _clean_num(cs_map["raw_amount"]),
                "up_limit": _clean_num(cs_map["up_limit"]),
                "down_limit": _clean_num(cs_map["down_limit"]),
                "turnover_rate": _clean_num(cs_map["turnover_rate"]),
                "turnover_rate_f": _clean_num(cs_map["turnover_rate_f"]),
                "turnover_pct60": _clean_num(cs_map["turnover_pct60"]),
                "total_mv": _clean_num(cs_map["total_mv"]),
                "circ_mv": _clean_num(cs_map["circ_mv"]),
                "pe_ttm": _clean_num(cs_map["pe_ttm"]),
                "pb": _clean_num(cs_map["pb"]),
                "ps_ttm": _clean_num(cs_map["ps_ttm"]),
                "dv_ttm": _clean_num(cs_map["dv_ttm"]),
                "pe_ttm_pct5y": _clean_num(cs_map["pe_ttm_pct5y"]),
                "pb_pct5y": _clean_num(cs_map["pb_pct5y"]),
                "dv_ttm_pct5y": _clean_num(cs_map["dv_ttm_pct5y"]),
                "rps5": _clean_num(cs_map["rps5"]),
                "rps5_chg1": _clean_num(cs_map["rps5_chg1"]),
                "rps5_chg3": _clean_num(cs_map["rps5_chg3"]),
                "rps20": _clean_num(cs_map["rps20"]),
                "rps20_chg1": _clean_num(cs_map["rps20_chg1"]),
                "rps20_chg3": _clean_num(cs_map["rps20_chg3"]),
                "rps60": _clean_num(cs_map["rps60"]),
                "rps120": _clean_num(cs_map["rps120"]),
                "ma_bull": _opt_bool(cs_map["ma_bull"]),
                "bias20_atr": _clean_num(cs_map["bias20_atr"]),
                "ma20_slope_atr": _clean_num(cs_map["ma20_slope_atr"]),
                "amount_ratio20": _clean_num(cs_map["amount_ratio20"]),
                "clv": _clean_num(cs_map["clv"]),
                "pos60": _clean_num(cs_map["pos60"]),
                "dist_to_high20": _clean_num(cs_map["dist_to_high20"]),
                "volatility20": _clean_num(cs_map["volatility20"]),
                "exclusion_reason": str(cs_map["exclusion_reason"] or "未提供落选解释"),
                "f_score": _opt_int(cs_map["f_score"]),
                "sue": _clean_num(cs_map["sue"]),
                "sloan_accrual": _clean_num(cs_map["sloan_accrual"]),
                "moneyflow_net_yuan": _clean_num(cs_map["moneyflow_net_yuan"]),
                "moneyflow_net_ratio": _clean_num(cs_map["moneyflow_net_ratio"]),
                "flow_5d_ratio": _clean_num(cs_map["flow_5d_ratio"]),
                "flow_20d_ratio": _clean_num(cs_map["flow_20d_ratio"]),
                "margin_net_buy_ratio": _clean_num(cs_map["margin_net_buy_ratio"]),
                "is_margin_eligible": _opt_bool(cs_map["is_margin_eligible"]),
                "risk_flags": _opt_int(cs_map["risk_flags"]) or 0,
                "risk_valid_mask": _opt_int(cs_map["risk_valid_mask"]) or 0,
                "positive_flags": _opt_int(cs_map["positive_flags"]) or 0,
                "positive_valid_mask": _opt_int(cs_map["positive_valid_mask"]) or 0,
                "tech_risk_flags": _opt_int(cs_map["tech_risk_flags"]) or 0,
                "tech_risk_valid_mask": _opt_int(cs_map["tech_risk_valid_mask"]) or 0,
                "score_momentum_w1": _clean_num(cs_map["score_momentum_w1"]),
                "score_momentum": _clean_num(cs_map["score_momentum"]),
                "score_safety_tech": _clean_num(cs_map["score_safety_tech"]),
                "score_safety_known": _clean_num(cs_map["score_safety_known"]),
                "score_safety_min": _clean_num(cs_map["score_safety_min"]),
                "score_safety_max": _clean_num(cs_map["score_safety_max"]),
                "score_safety": _clean_num(cs_map["score_safety"]),
                "unknown_risk_count": _opt_int(cs_map["unknown_risk_count"]),
                "safety_eval_status": _opt_str(cs_map["safety_eval_status"]),
                "score_flow": _clean_num(cs_map["score_flow"]),
                "score_fundamental": _clean_num(cs_map["score_fundamental"]),
                "fundamental_applicable_group": _opt_str(
                    cs_map["fundamental_applicable_group"]
                ),
                "score_fundamental_group_pct": _clean_num(
                    cs_map["score_fundamental_group_pct"]
                ),
                "score_price_base": _clean_num(cs_map["score_price_base"]),
                "score_price_base_rank": _opt_int(cs_map["score_price_base_rank"]),
                "composite_score": _clean_num(cs_map["composite_score"]),
                "partial_composite_score": _clean_num(
                    cs_map["partial_composite_score"]
                ),
                "score_tier": _opt_str(cs_map["score_tier"]),
                "score_coverage_mask": _opt_int(cs_map["score_coverage_mask"]),
                "composite_rank": _opt_int(cs_map["composite_rank"]),
                "five_lights": decode_bitmask_summary(
                    risk_flags=cs_map["risk_flags"],
                    risk_valid_mask=cs_map["risk_valid_mask"],
                    positive_flags=cs_map["positive_flags"],
                    positive_valid_mask=cs_map["positive_valid_mask"],
                    is_bj=bool(cs_map["is_bj"]),
                    sw_l1_code=sw_l1,
                ),
                "tech_risk_lights": decode_tech_risk_summary(
                    tech_risk_flags=cs_map["tech_risk_flags"],
                    tech_risk_valid_mask=cs_map["tech_risk_valid_mask"],
                    is_research_universe=is_uni,
                    bar_state=bar_st,
                ),
            }

        technical = None
        if pf_map is not None:
            adj = _clean_num(pf_map["adj_factor"])
            # R3-P1-24：停牌/退市当日缺 adj_factor 时复用 DuckDBReader._resolve_qfq_anchor，与 /stock/kline 口径完全对齐
            if (adj is None or adj <= 0) and eff_date is not None:
                try:
                    cal_src_a = leased.read_parquet_sql("dims/trade_cal")
                    sb_src_a = leased.read_parquet_sql("dims/stock_basic")
                    div_src_a = (
                        leased.read_parquet_sql("symbol_details/dividend")
                        if leased.has_table("symbol_details/dividend")
                        else None
                    )
                    anc_adj, _anc_mode = ctx.reader.resolve_qfq_anchor(
                        leased,
                        price_src=pf_src,
                        cal_src=cal_src_a,
                        sb_src=sb_src_a,
                        div_src=div_src_a,
                        code=ts_code,
                        as_of_date=eff_date,
                    )
                    if anc_adj is not None and anc_adj > 0:
                        adj = anc_adj
                except Exception:
                    pass
            scale = (1.0 / adj) if (adj and adj > 0) else None

            def _qfq(col: str) -> float | None:
                v = _clean_num(pf_map[col])
                return (v * scale) if (scale is not None and v is not None) else None

            technical = {
                "adj_factor": adj,
                "raw_open": _clean_num(pf_map["raw_open"]),
                "raw_high": _clean_num(pf_map["raw_high"]),
                "raw_low": _clean_num(pf_map["raw_low"]),
                "raw_close": _clean_num(pf_map["raw_close"]),
                "raw_vol": _clean_num(pf_map["raw_vol"]),
                "raw_amount": _clean_num(pf_map["raw_amount"]),
                "qfq_ma5": _qfq("hfq_ma5"),
                "qfq_ma10": _qfq("hfq_ma10"),
                "qfq_ma20": _qfq("hfq_ma20"),
                "qfq_ma60": _qfq("hfq_ma60"),
                "qfq_ma120": _qfq("hfq_ma120"),
                "qfq_ma250": _qfq("hfq_ma250"),
                "qfq_atr20": _qfq("hfq_atr20"),
                "qfq_prior_high20": _qfq("hfq_prior_high20"),
                "qfq_prior_low20": _qfq("hfq_prior_low20"),
                "ret1": _clean_num(pf_map["ret1"]),
                "ret3": _clean_num(pf_map["ret3"]),
                "ret5": _clean_num(pf_map["ret5"]),
                "ret20": _clean_num(pf_map["ret20"]),
                "ret60": _clean_num(pf_map["ret60"]),
                "amount_ma20": _clean_num(pf_map["amount_ma20"]),
                "amount_ratio20": _clean_num(pf_map["amount_ratio20"]),
                "clv": _clean_num(pf_map["clv"]),
                "bias20_atr": _clean_num(pf_map["bias20_atr"]),
                "ma20_slope_atr": _clean_num(pf_map["ma20_slope_atr"]),
                "pos60": _clean_num(pf_map["pos60"]),
                "dist_to_high20": _clean_num(pf_map["dist_to_high20"]),
                "volatility20": _clean_num(pf_map["volatility20"]),
                "range_ratio20": _clean_num(pf_map["range_ratio20"]),
            }

        return build_v2_envelope(
            {
                "basic": basic_info,
                "profile": profile_data,
                "technical": technical,
                "tdx_gn_status": tdx_gn_status,
                "tdx_gn_tags": tdx_gn_tags,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=getattr(leased, "schema_contract_version", None),
        )


def post_stocks_screen(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    """POST /api/v2/stocks/screen：V3.2 全维白名单筛选、5 套预设动态重权、双榜分离与 S04 波段因子消费。"""
    as_of = _parse_date_param(body.get("trade_date"), "trade_date")
    q = str(body.get("q") or "").strip().upper()
    page = _parse_int_param(body.get("page"), 1, min_value=1, max_value=1000)
    page_size = _parse_int_param(body.get("page_size"), 50, min_value=1, max_value=200)

    raw_factor_id = body.get("factor_id")
    factor_id = (
        str(raw_factor_id).strip()
        if raw_factor_id is not None and str(raw_factor_id).strip()
        else None
    )
    raw_decision_at = body.get("decision_at")
    decision_at_raw = (
        str(raw_decision_at).strip()
        if raw_decision_at is not None and str(raw_decision_at).strip()
        else None
    )
    factor_min = _parse_optional_float(body.get("factor_min"), "factor_min")
    factor_max = _parse_optional_float(body.get("factor_max"), "factor_max")
    if factor_min is not None and factor_max is not None and factor_min > factor_max:
        raise Phase4RequestError(
            "INVALID_FACTOR_RANGE", "factor_min 不可大于 factor_max"
        )

    explicit_preset = (
        "preset" in body
        and body.get("preset") is not None
        and str(body.get("preset")).strip() != ""
    )
    preset = str(body.get("preset") or "BALANCED").strip().upper()
    if preset not in SCORE_PRESET_WEIGHTS:
        raise ValueError(
            f"不支持的评分预设 preset={preset}，允许值：{sorted(SCORE_PRESET_WEIGHTS)}"
        )
    w_m, w_s, w_f, w_fd = SCORE_PRESET_WEIGHTS[preset]

    ranking_mode = str(body.get("ranking_mode") or "AUTO").strip().upper()
    if ranking_mode not in _VALID_RANKING_MODES:
        raise ValueError(
            f"不支持的榜单模式 ranking_mode={ranking_mode}，允许值：{sorted(_VALID_RANKING_MODES)}"
        )

    only_universe = _parse_bool_param(body.get("only_research_universe"), False)
    exclude_st = _parse_bool_param(body.get("exclude_st"), False)
    only_ma_bull = _parse_bool_param(body.get("only_ma_bull"), False)
    exclude_any_risk_hit = _parse_bool_param(body.get("exclude_any_risk_hit"), False)
    is_margin_eligible_filter = (
        _parse_bool_param(body.get("is_margin_eligible"), False)
        if body.get("is_margin_eligible") is not None
        and str(body.get("is_margin_eligible")).strip() != ""
        else None
    )

    sw_l1_code = str(body.get("sw_l1_code") or "").strip() or None
    sw_l2_code = str(body.get("sw_l2_code") or "").strip() or None
    sw_l3_code = str(body.get("sw_l3_code") or "").strip() or None
    sw_l2_rrg_quadrant = (
        str(body.get("sw_l2_rrg_quadrant") or "").strip().upper() or None
    )
    if sw_l2_rrg_quadrant and sw_l2_rrg_quadrant not in _VALID_RRG_QUADRANTS:
        raise ValueError(f"非法的 RRG 象限过滤：{sw_l2_rrg_quadrant}")

    score_tier_filter = str(body.get("score_tier") or "").strip().upper() or None
    if score_tier_filter and score_tier_filter not in _VALID_SCORE_TIERS:
        raise ValueError(f"非法的 score_tier 过滤：{score_tier_filter}")

    safety_status_filter = (
        str(body.get("safety_eval_status") or "").strip().upper() or None
    )
    if safety_status_filter and safety_status_filter not in _VALID_SAFETY_STATUSES:
        raise ValueError(f"非法的 safety_eval_status 过滤：{safety_status_filter}")

    max_unknown_risk = (
        _parse_int_param(
            body.get("max_unknown_risk_count"), 0, min_value=0, max_value=20
        )
        if body.get("max_unknown_risk_count") is not None
        and str(body.get("max_unknown_risk_count")).strip() != ""
        else None
    )
    require_positive_bits = (
        _parse_int_param(
            body.get("require_positive_bits"), 0, min_value=0, max_value=255
        )
        if body.get("require_positive_bits") is not None
        and str(body.get("require_positive_bits")).strip() != ""
        else None
    )
    gn_code = str(body.get("gn_code") or "").strip() or None

    raw_sort_by = body.get("sort_by")
    sort_by = (
        str(raw_sort_by).strip()
        if raw_sort_by is not None and str(raw_sort_by).strip()
        else None
    )
    raw_sort_dir = str(body.get("sort_dir") or "desc").strip().lower()
    # R3-P2-12：严格白名单校验 sort_dir，拒绝非法排序方向字符串
    if raw_sort_dir not in ("asc", "desc"):
        raise ValueError(f"非法 sort_dir 参数：{raw_sort_dir!r}（仅允许 asc / desc）")
    sort_dir = raw_sort_dir.upper()

    if factor_id is None and (
        factor_min is not None
        or factor_max is not None
        or sort_by == "factor_value"
        or body.get("factor_params") is not None
        or body.get("params") is not None
        or body.get("neutralize") is not None
    ):
        raise Phase4RequestError(
            "FACTOR_ID_REQUIRED",
            "使用因子值过滤、因子参数、中性化或按 factor_value 排序时必须显式指定 factor_id",
        )

    allowed_sorts: dict[str, str] = {
        "factor_value": "fv.factor_value",
        "preset_score": "sc.preset_composite_score",
        "preset_rank": "sc.preset_composite_rank",
        "composite_score": "sc.composite_score",
        "composite_rank": "sc.composite_rank",
        "score_price_base": "sc.score_price_base",
        "score_price_base_rank": "sc.score_price_base_rank",
        "score_momentum": "sc.score_momentum",
        "score_safety": "sc.score_safety",
        "score_flow": "sc.score_flow",
        "score_fundamental_group_pct": "sc.score_fundamental_group_pct",
        "rps20": "sc.rps20",
        "rps5": "sc.rps5",
        "rps60": "sc.rps60",
        "rps120": "sc.rps120",
        "pct_chg": "sc.pct_chg",
        "raw_amount": "sc.raw_amount",
        "turnover_rate": "sc.turnover_rate",
        "pe_ttm": "sc.pe_ttm",
        "pe_ttm_pct5y": "sc.pe_ttm_pct5y",
        "pb": "sc.pb",
        "pb_pct5y": "sc.pb_pct5y",
        "dv_ttm": "sc.dv_ttm",
        "dv_ttm_pct5y": "sc.dv_ttm_pct5y",
        "total_mv": "sc.total_mv",
        "circ_mv": "sc.circ_mv",
        "f_score": "sc.f_score",
        "sue": "sc.sue",
        "sloan_accrual": "sc.sloan_accrual",
        "moneyflow_net_ratio": "sc.moneyflow_net_ratio",
        "flow_5d_ratio": "sc.flow_5d_ratio",
        "flow_20d_ratio": "sc.flow_20d_ratio",
        "margin_net_buy_ratio": "sc.margin_net_buy_ratio",
        "amount_ratio20": "sc.amount_ratio20",
        "bias20_atr": "sc.bias20_atr",
        "ts_code": "sc.ts_code",
    }
    if sort_by is not None and sort_by not in allowed_sorts:
        raise ValueError(
            f"不支持的排序字段 sort_by={sort_by}，允许值：{sorted(allowed_sorts)}"
        )

    range_fields = (
        "rps20",
        "rps5",
        "rps60",
        "rps120",
        "pct_chg",
        "raw_amount",
        "turnover_rate",
        "pe_ttm",
        "pe_ttm_pct5y",
        "pb",
        "pb_pct5y",
        "dv_ttm",
        "dv_ttm_pct5y",
        "total_mv",
        "circ_mv",
        "f_score",
        "sue",
        "sloan_accrual",
        "flow_5d_ratio",
        "flow_20d_ratio",
        "margin_net_buy_ratio",
        "composite_score",
        "score_price_base",
        "score_safety",
        "amount_ratio20",
        "bias20_atr",
    )
    range_filters: list[tuple[str, str, float]] = []
    for fld in range_fields:
        v_min = _parse_optional_float(body.get(f"min_{fld}"), f"min_{fld}")
        if v_min is not None:
            range_filters.append((fld, ">=", v_min))
        v_max = _parse_optional_float(body.get(f"max_{fld}"), f"max_{fld}")
        if v_max is not None:
            range_filters.append((fld, "<=", v_max))

    # S04 全链波段约束校验（凡显式传 decision_at 或 factor_id 即生效；未传时保持既有 5 套预设零退化）
    eff_decision_at: str | None = None
    allowed_wave_fields: frozenset[str] | None = None
    if factor_id is not None:
        _require_registered_factor(ctx.factor_engine, factor_id)
    if decision_at_raw is not None:
        try:
            eff_decision_at = normalize_decision_at(decision_at_raw)
        except ValueError as exc:
            raise Phase4RequestError(
                "DECISION_AT_SCREEN_VIOLATION", str(exc), status=422
            ) from exc
    elif factor_id is not None:
        eff_decision_at = ctx.factor_engine.registry.minimum_decision_at(factor_id)

    if eff_decision_at is not None:
        allowed_wave_fields = DECISION_AT_ALLOWED_FIELDS[eff_decision_at]

        def _reject_wave(reason: str) -> None:
            raise Phase4RequestError(
                "DECISION_AT_SCREEN_VIOLATION",
                f"决策时点 {eff_decision_at} 拒绝越波段筛选条件：{reason}",
                status=422,
            )

        if factor_id is not None:
            try:
                ctx.factor_engine.projected_columns(
                    factor_id, eff_decision_at, neutralize=_neutralize(body)
                )
            except DecisionAtViolationError as exc:
                raise Phase4RequestError(
                    "DECISION_AT_SCREEN_VIOLATION", str(exc), status=422
                ) from exc

        if gn_code is not None:
            _reject_wave("TDX GN 字段 gn_code 在波段/因子筛选路径物理禁用")
        if eff_decision_at != DECISION_AT_NEXT_OPEN_0905:
            if ranking_mode == "FULL_4D":
                _reject_wave("ranking_mode=FULL_4D 依赖 W3 全维主榜")
            if explicit_preset:
                _reject_wave(f"四维预设 preset={preset} 依赖晚波段及 W3 维度")
        if score_tier_filter is not None and "score_tier" not in allowed_wave_fields:
            _reject_wave("score_tier 依赖 W3 全维分层")
        if (
            is_margin_eligible_filter is not None
            and "is_margin_eligible" not in allowed_wave_fields
        ):
            _reject_wave("is_margin_eligible 依赖 W3 两融数据")
        if (
            sw_l2_rrg_quadrant is not None
            and "sw_l2_rrg_quadrant" not in allowed_wave_fields
        ):
            _reject_wave("sw_l2_rrg_quadrant 依赖 18:00 指数复探")
        if (
            safety_status_filter is not None
            and "safety_eval_status" not in allowed_wave_fields
        ):
            _reject_wave("safety_eval_status 依赖 W4 基本面安全评估")
        if (
            max_unknown_risk is not None
            and "unknown_risk_count" not in allowed_wave_fields
        ):
            _reject_wave("max_unknown_risk_count 依赖 W4 风险灯统计")
        if exclude_any_risk_hit and not {
            "risk_flags",
            "risk_valid_mask",
            "unknown_risk_count",
        }.issubset(allowed_wave_fields):
            _reject_wave("exclude_any_risk_hit 依赖 W4 基本面风险灯")
        if (
            require_positive_bits is not None
            and require_positive_bits > 0
            and not {"positive_flags", "positive_valid_mask"}.issubset(
                allowed_wave_fields
            )
        ):
            _reject_wave("require_positive_bits 依赖 W4 正向信号灯")
        for fld, _op, _val in range_filters:
            if fld not in allowed_wave_fields:
                _reject_wave(f"范围过滤字段 {fld} 超出 {eff_decision_at} 白名单")
        if sort_by is not None and sort_by != "factor_value":
            if sort_by in ("preset_score", "preset_rank"):
                if eff_decision_at != DECISION_AT_NEXT_OPEN_0905:
                    _reject_wave(f"排序字段 {sort_by} 依赖 W3 四维预设分")
            elif sort_by != "ts_code" and sort_by not in allowed_wave_fields:
                _reject_wave(f"排序字段 {sort_by} 超出 {eff_decision_at} 白名单")

    allow_four_dim_preset = (
        eff_decision_at is None or eff_decision_at == DECISION_AT_NEXT_OPEN_0905
    )
    guard = _http_budget(body) if factor_id is not None else None
    ranking_universe_downgraded = False

    with ctx.reader.leased_cursor() as leased:
        eff_date = as_of or leased.latest_trade_date
        if eff_date is None:
            raise LakeUninitializedError("当前快照暂无交易日数据")
        cs_src = leased.read_parquet_sql("daily_cross_section")
        sb_src = leased.read_parquet_sql("dims/stock_basic")

        # gn_code 严格防未来与跨日泄漏门禁（仅限 latest_trade_date 且 observed_date == latest_trade_date）
        gn_join_sql = ""
        gn_params: list[Any] = []
        if gn_code is not None:
            if leased.latest_trade_date is None or eff_date != leased.latest_trade_date:
                raise ValueError(
                    f"TDX_GN_HISTORICAL_FORBIDDEN: gn_code 仅允许在最新交易日"
                    f"（{leased.latest_trade_date.isoformat() if leased.latest_trade_date else '无'}）筛选，"
                    f"禁止用于历史日 {eff_date.isoformat()}"
                )
            if not leased.has_table("tdx_gn_today_only"):
                raise ValueError(
                    "TDX_GN_NOT_AVAILABLE: 当前快照未包含 tdx_gn_today_only 表"
                )
            gn_src = leased.read_parquet_sql("tdx_gn_today_only")
            obs_row = leased.cursor.execute(
                f"SELECT MAX(CAST(observed_date AS DATE)) FROM {gn_src}"
            ).fetchone()
            obs_d = obs_row[0] if (obs_row and isinstance(obs_row[0], date)) else None
            if obs_d != eff_date:
                raise ValueError(
                    f"TDX_GN_OBSERVED_DATE_MISMATCH: tdx_gn_today_only.observed_date={obs_d} "
                    f"与最新交易日 {eff_date.isoformat()} 不一致，拒绝筛选"
                )
            gn_join_sql = (
                f"JOIN (SELECT DISTINCT CAST(ts_code AS VARCHAR) AS ts_code FROM {gn_src} "
                f"WHERE CAST(observed_date AS DATE) = ? AND CAST(gn_code AS VARCHAR) = ?) gn_f "
                f"ON CAST(sc.ts_code AS VARCHAR) = gn_f.ts_code"
            )
            gn_params = [eff_date, gn_code]

        cs_actual_cols = {
            str(c[0])
            for c in leased.cursor.execute(
                f"SELECT column_name FROM (DESCRIBE SELECT * FROM {cs_src})"
            ).fetchall()
        }
        has_v3_scores = {
            "score_tier",
            "score_coverage_mask",
            "score_momentum",
            "score_safety",
            "score_flow",
            "score_fundamental_group_pct",
            "score_price_base",
            "unknown_risk_count",
            "fundamental_applicable_group",
        }.issubset(cs_actual_cols)

        # 当日 score_tier 汇总（非 W3 波段物理禁读 score_tier，防晚波段篡改泄漏）
        score_tier_summary: dict[str, int] = {}
        price_base_count = 0
        if has_v3_scores and allow_four_dim_preset:
            for tr in leased.cursor.execute(
                f"""
                SELECT COALESCE(CAST(score_tier AS VARCHAR), 'UNSCORED'), COUNT(*)
                FROM {cs_src}
                WHERE trade_date = ?
                GROUP BY 1
                """,
                [eff_date],
            ).fetchall():
                score_tier_summary[str(tr[0])] = int(tr[1])
        if "score_price_base" in cs_actual_cols:
            price_base_count = int(
                leased.cursor.execute(
                    f"SELECT COUNT(*) FROM {cs_src} WHERE trade_date = ? AND score_price_base IS NOT NULL",
                    [eff_date],
                ).fetchone()[0]
            )
        full_4d_count = score_tier_summary.get("FULL_4D", 0)

        # 决定有效榜单范围 ranking_universe（S04：EOD_1720 / EVENING_2110 下 AUTO 自动降级为 PRICE_BASE）
        if not allow_four_dim_preset:
            if ranking_mode == "AUTO":
                ranking_universe_downgraded = True
                if q:
                    eff_universe = "ALL"
                elif "score_price_base" in cs_actual_cols:
                    eff_universe = "PRICE_BASE"
                else:
                    eff_universe = "ALL"
            else:
                eff_universe = ranking_mode
        elif ranking_mode == "AUTO":
            if q or score_tier_filter is not None:
                eff_universe = "ALL"
            elif not has_v3_scores:
                eff_universe = "ALL"
            elif full_4d_count > 0:
                eff_universe = "FULL_4D"
            elif price_base_count > 0:
                eff_universe = "PRICE_BASE"
            else:
                eff_universe = "ALL"
        else:
            eff_universe = ranking_mode if has_v3_scores else "ALL"

        panel = None
        factor_view_df: pl.DataFrame | None = None
        if factor_id is not None:
            assert guard is not None
            assert eff_decision_at is not None
            factor_req = {
                "decision_at": eff_decision_at,
                "params": body.get("factor_params")
                if body.get("factor_params") is not None
                else body.get("params"),
                "neutralize": body.get("neutralize"),
                "strict_pit": body.get("strict_pit"),
            }
            panel = factor_panel(ctx, leased, factor_req, factor_id, eff_date, guard)
            if panel.signal_state != "READY":
                early_payload = {
                    "preset": preset if allow_four_dim_preset else None,
                    "preset_weights": (
                        {
                            "momentum": w_m,
                            "safety": w_s,
                            "flow": w_f,
                            "fundamental": w_fd,
                        }
                        if allow_four_dim_preset
                        else None
                    ),
                    "ranking_universe": eff_universe,
                    "ranking_universe_downgraded_for_decision_at": ranking_universe_downgraded,
                    "decision_at": eff_decision_at,
                    "factor_id": factor_id,
                    "pit_wave_tag": panel.pit_wave_tag,
                    "coverage": dict(panel.coverage),
                    "low_risk_gate_note": None,
                    "score_tier_summary": score_tier_summary,
                    "items": [],
                    "total_count": 0,
                    "page": page,
                    "page_size": page_size,
                    **signal_fields(ctx.factor_engine, panel.signal_state, panel),
                }
                early_resp = build_v2_envelope(
                    early_payload,
                    snapshot_seq=leased.snapshot_seq,
                    trade_date=eff_date,
                    schema_contract_version=getattr(
                        leased, "schema_contract_version", None
                    ),
                )
            else:
                early_resp = None
                day_events = panel.events.filter(
                    (pl.col("trade_date") == eff_date)
                    & pl.col("factor_value").is_not_null()
                    & pl.col("factor_value").is_finite()
                )
                if factor_min is not None:
                    day_events = day_events.filter(pl.col("factor_value") >= factor_min)
                if factor_max is not None:
                    day_events = day_events.filter(pl.col("factor_value") <= factor_max)
                factor_view_df = day_events.select(
                    pl.col("ts_code").cast(pl.String),
                    pl.col("factor_value").cast(pl.Float64),
                    pl.col("factor_rank").cast(pl.Int64),
                )
        else:
            early_resp = None

        if (
            early_resp is None
            and factor_id is not None
            and (factor_view_df is None or factor_view_df.height == 0)
        ):
            early_resp = build_v2_envelope(
                {
                    "preset": preset if allow_four_dim_preset else None,
                    "preset_weights": (
                        {
                            "momentum": w_m,
                            "safety": w_s,
                            "flow": w_f,
                            "fundamental": w_fd,
                        }
                        if allow_four_dim_preset
                        else None
                    ),
                    "ranking_universe": eff_universe,
                    "ranking_universe_downgraded_for_decision_at": ranking_universe_downgraded,
                    "decision_at": eff_decision_at,
                    "factor_id": factor_id,
                    "pit_wave_tag": panel.pit_wave_tag if panel is not None else None,
                    "coverage": dict(panel.coverage) if panel is not None else {},
                    "low_risk_gate_note": None,
                    "score_tier_summary": score_tier_summary,
                    "items": [],
                    "total_count": 0,
                    "page": page,
                    "page_size": page_size,
                    **signal_fields(ctx.factor_engine, "LEGALLY_EMPTY", panel),
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )

        if early_resp is None:

            def _col(name: str, cast_sql: str = "DOUBLE") -> str:
                if allowed_wave_fields is not None and name not in allowed_wave_fields:
                    return f"NULL::{cast_sql}"
                return f"cs.{name}" if name in cs_actual_cols else f"NULL::{cast_sql}"

            # 预设动态加权与 LOW_RISK 硬门槛（与 scoring_engine.apply_score_preset 100% 数学同构，闭合 R2-P1-20 / R2-P2-13）
            if has_v3_scores and allow_four_dim_preset:
                is_full_sql = (
                    "(COALESCE(CAST(cs.score_coverage_mask AS INTEGER), 0) = 15 "
                    "AND cs.score_momentum IS NOT NULL "
                    "AND cs.score_safety IS NOT NULL "
                    "AND cs.score_flow IS NOT NULL "
                    "AND cs.score_fundamental_group_pct IS NOT NULL)"
                )
                if preset == "LOW_RISK":
                    app_mask_sql = (
                        "CASE WHEN CAST(cs.fundamental_applicable_group AS VARCHAR) = 'FINANCIAL' "
                        "THEN 15 ELSE 31 END"
                    )
                    low_risk_ok_sql = (
                        f"(cs.is_research_universe = TRUE "
                        f"AND cs.is_st = FALSE "
                        f"AND COALESCE(CAST(cs.unknown_risk_count AS INTEGER), 99) = 0 "
                        f"AND ((COALESCE(CAST(cs.risk_flags AS INTEGER), 0) "
                        f"& COALESCE(CAST(cs.risk_valid_mask AS INTEGER), 0) "
                        f"& ({app_mask_sql})) = 0))"
                    )
                    preset_elig_sql = f"({is_full_sql} AND {low_risk_ok_sql})"
                else:
                    preset_elig_sql = is_full_sql
                # R2-P2-13：未达硬门槛者 preset_composite_score 与 preset_composite_rank 双置空
                preset_score_sql = (
                    f"CASE WHEN {preset_elig_sql} THEN "
                    f"({w_m} * cs.score_momentum + {w_s} * cs.score_safety "
                    f"+ {w_f} * cs.score_flow + {w_fd} * cs.score_fundamental_group_pct) "
                    f"ELSE NULL END"
                )
                preset_rank_sql = (
                    f"CASE WHEN {preset_elig_sql} THEN "
                    f"ROW_NUMBER() OVER ("
                    f"PARTITION BY CASE WHEN {preset_elig_sql} THEN 1 ELSE 0 END "
                    f"ORDER BY ({preset_score_sql}) DESC NULLS LAST, "
                    f"cs.score_price_base DESC NULLS LAST, "
                    f"cs.rps20 DESC NULLS LAST, cs.ts_code ASC"
                    f") ELSE NULL END"
                )
            else:
                preset_score_sql = "NULL::DOUBLE"
                preset_rank_sql = "NULL::INTEGER"

            nc_cte_scr, nc_params_scr, is_latest_scr = build_pit_name_cte(
                leased, eff_date
            )
            scr_name_sql = pit_display_name_sql(
                "cs.ts_code", "sb.name", is_latest_date=is_latest_scr
            )
            base_cte = f"""
                WITH {nc_cte_scr},
                sc AS (
                    SELECT
                        cs.ts_code,
                        {scr_name_sql} AS name,
                        cs.bar_state,
                        cs.is_research_universe,
                        cs.is_bj,
                        cs.is_st,
                        cs.sw_l1_code,
                        cs.sw_l2_code,
                        cs.sw_l3_code,
                        cs.raw_close,
                        cs.pct_chg,
                        cs.raw_amount,
                        cs.turnover_rate,
                        cs.turnover_pct60,
                        cs.total_mv,
                        cs.circ_mv,
                        cs.pe_ttm,
                        cs.pe_ttm_pct5y,
                        cs.pb,
                        cs.pb_pct5y,
                        cs.dv_ttm,
                        cs.dv_ttm_pct5y,
                        cs.rps5,
                        cs.rps20,
                        cs.rps20_chg1,
                        cs.rps60,
                        cs.rps120,
                        cs.ma_bull,
                        cs.exclusion_reason,
                        {_col("f_score", "INTEGER")} AS f_score,
                        {_col("sue")} AS sue,
                        {_col("sloan_accrual")} AS sloan_accrual,
                        {_col("moneyflow_net_yuan")} AS moneyflow_net_yuan,
                        {_col("moneyflow_net_ratio")} AS moneyflow_net_ratio,
                        {_col("risk_flags", "INTEGER")} AS risk_flags,
                        {_col("risk_valid_mask", "INTEGER")} AS risk_valid_mask,
                        {_col("positive_flags", "INTEGER")} AS positive_flags,
                        {_col("positive_valid_mask", "INTEGER")} AS positive_valid_mask,
                        {_col("bias20_atr")} AS bias20_atr,
                        {_col("ma20_slope_atr")} AS ma20_slope_atr,
                        {_col("amount_ratio20")} AS amount_ratio20,
                        {_col("clv")} AS clv,
                        {_col("pos60")} AS pos60,
                        {_col("dist_to_high20")} AS dist_to_high20,
                        {_col("flow_5d_ratio")} AS flow_5d_ratio,
                        {_col("flow_20d_ratio")} AS flow_20d_ratio,
                        {_col("margin_net_buy_ratio")} AS margin_net_buy_ratio,
                        {_col("is_margin_eligible", "BOOLEAN")} AS is_margin_eligible,
                        {_col("sw_l2_rrg_quadrant", "VARCHAR")} AS sw_l2_rrg_quadrant,
                        {_col("sw_l2_strength_score")} AS sw_l2_strength_score,
                        {_col("tech_risk_flags", "INTEGER")} AS tech_risk_flags,
                        {_col("tech_risk_valid_mask", "INTEGER")} AS tech_risk_valid_mask,
                        {_col("score_momentum_w1")} AS score_momentum_w1,
                        {_col("score_momentum")} AS score_momentum,
                        {_col("score_safety_tech")} AS score_safety_tech,
                        {_col("score_safety")} AS score_safety,
                        {_col("unknown_risk_count", "INTEGER")} AS unknown_risk_count,
                        {_col("safety_eval_status", "VARCHAR")} AS safety_eval_status,
                        {_col("score_flow")} AS score_flow,
                        {_col("score_fundamental")} AS score_fundamental,
                        {_col("fundamental_applicable_group", "VARCHAR")} AS fundamental_applicable_group,
                        {_col("score_fundamental_group_pct")} AS score_fundamental_group_pct,
                        {_col("score_price_base")} AS score_price_base,
                        {_col("score_price_base_rank", "INTEGER")} AS score_price_base_rank,
                        {_col("composite_score")} AS composite_score,
                        {_col("partial_composite_score")} AS partial_composite_score,
                        {_col("score_tier", "VARCHAR")} AS score_tier,
                        {_col("score_coverage_mask", "INTEGER")} AS score_coverage_mask,
                        {_col("composite_rank", "INTEGER")} AS composite_rank,
                        {preset_score_sql} AS preset_composite_score,
                        {preset_rank_sql} AS preset_composite_rank
                    FROM {cs_src} cs
                    LEFT JOIN {sb_src} sb ON cs.ts_code = sb.ts_code
                    LEFT JOIN nc ON CAST(cs.ts_code AS VARCHAR) = CAST(nc.ts_code AS VARCHAR)
                    WHERE cs.trade_date = ?
                )
            """
            cte_params: list[Any] = [*nc_params_scr, eff_date]

            where_parts: list[str] = ["1 = 1"]
            where_params: list[Any] = []

            if eff_universe == "FULL_4D":
                where_parts.append("sc.preset_composite_rank IS NOT NULL")
            elif eff_universe == "PRICE_BASE":
                where_parts.append("sc.score_price_base IS NOT NULL")

            # R2-P1-20：LOW_RISK 预设在 FULL_4D / PRICE_BASE / ALL 全模式强制过滤 ST、退市/非研究股与已检出基本面重雷股
            if (
                allow_four_dim_preset
                and preset == "LOW_RISK"
                and eff_universe != "FULL_4D"
            ):
                lr_sc_app_mask = (
                    "CASE WHEN CAST(sc.fundamental_applicable_group AS VARCHAR) = 'FINANCIAL' "
                    "THEN 15 ELSE 31 END"
                    if has_v3_scores
                    else "31"
                )
                where_parts.append("sc.is_research_universe = TRUE")
                where_parts.append("sc.is_st = FALSE")
                where_parts.append(
                    f"((COALESCE(CAST(sc.risk_flags AS INTEGER), 0) "
                    f"& COALESCE(CAST(sc.risk_valid_mask AS INTEGER), 0) "
                    f"& ({lr_sc_app_mask})) = 0)"
                )

            if only_universe:
                where_parts.append("sc.is_research_universe = TRUE")
            if exclude_st:
                # 严格剔除 ST 与 ST 未知股（绝不放行 is_st IS NULL）
                where_parts.append("sc.is_st = FALSE")
            if only_ma_bull:
                where_parts.append("sc.ma_bull = TRUE")
            if q:
                where_parts.append(
                    "(UPPER(sc.ts_code) LIKE ? OR UPPER(sc.name) LIKE ?)"
                )
                where_params.extend([f"%{q}%", f"%{q}%"])
            if sw_l1_code:
                where_parts.append("CAST(sc.sw_l1_code AS VARCHAR) = ?")
                where_params.append(sw_l1_code)
            if sw_l2_code:
                where_parts.append("CAST(sc.sw_l2_code AS VARCHAR) = ?")
                where_params.append(sw_l2_code)
            if sw_l3_code:
                where_parts.append("CAST(sc.sw_l3_code AS VARCHAR) = ?")
                where_params.append(sw_l3_code)
            if sw_l2_rrg_quadrant:
                where_parts.append("CAST(sc.sw_l2_rrg_quadrant AS VARCHAR) = ?")
                where_params.append(sw_l2_rrg_quadrant)
            if score_tier_filter:
                where_parts.append("CAST(sc.score_tier AS VARCHAR) = ?")
                where_params.append(score_tier_filter)
            if safety_status_filter:
                where_parts.append("CAST(sc.safety_eval_status AS VARCHAR) = ?")
                where_params.append(safety_status_filter)
            if max_unknown_risk is not None:
                where_parts.append(
                    "sc.unknown_risk_count IS NOT NULL AND sc.unknown_risk_count <= ?"
                )
                where_params.append(max_unknown_risk)
            if is_margin_eligible_filter is not None:
                where_parts.append("sc.is_margin_eligible = ?")
                where_params.append(is_margin_eligible_filter)
            if exclude_any_risk_hit:
                sc_app_mask_sql = (
                    "CASE WHEN CAST(sc.fundamental_applicable_group AS VARCHAR) = 'FINANCIAL' "
                    "THEN 15 ELSE 31 END"
                )
                if has_v3_scores:
                    where_parts.append(
                        f"(COALESCE(CAST(sc.unknown_risk_count AS INTEGER), 99) = 0 "
                        f"AND ((COALESCE(CAST(sc.risk_valid_mask AS INTEGER), 0) & ({sc_app_mask_sql})) = ({sc_app_mask_sql})) "
                        f"AND ((COALESCE(CAST(sc.risk_flags AS INTEGER), 0) "
                        f"& COALESCE(CAST(sc.risk_valid_mask AS INTEGER), 0) & ({sc_app_mask_sql})) = 0) "
                        f"AND ((COALESCE(CAST(sc.tech_risk_valid_mask AS INTEGER), 0) & 31) = 31) "
                        f"AND ((COALESCE(CAST(sc.tech_risk_flags AS INTEGER), 0) "
                        f"& COALESCE(CAST(sc.tech_risk_valid_mask AS INTEGER), 0) & 31) = 0))"
                    )
                else:
                    where_parts.append(
                        "(((COALESCE(CAST(sc.risk_valid_mask AS INTEGER), 0) & 31) = 31) "
                        "AND ((COALESCE(CAST(sc.risk_flags AS INTEGER), 0) "
                        "& COALESCE(CAST(sc.risk_valid_mask AS INTEGER), 0) & 31) = 0))"
                    )
            if require_positive_bits is not None and require_positive_bits > 0:
                where_parts.append(
                    "((COALESCE(CAST(sc.positive_flags AS INTEGER), 0) "
                    "& COALESCE(CAST(sc.positive_valid_mask AS INTEGER), 0) & ?) = ?)"
                )
                where_params.extend([require_positive_bits, require_positive_bits])

            for fld, op, val in range_filters:
                where_parts.append(f"sc.{fld} IS NOT NULL AND sc.{fld} {op} ?")
                where_params.append(val)

            where_sql = " AND ".join(where_parts)

            # 默认稳定排序规则（消费因子默认按 factor_value DESC 排序）
            if sort_by is None:
                if factor_id is not None:
                    order_sql = (
                        "fv.factor_value DESC NULLS LAST, "
                        "sc.score_price_base DESC NULLS LAST, "
                        "sc.rps20 DESC NULLS LAST, sc.ts_code ASC"
                    )
                elif eff_universe == "FULL_4D":
                    order_sql = (
                        "sc.preset_composite_rank ASC NULLS LAST, "
                        "sc.preset_composite_score DESC NULLS LAST, "
                        "sc.score_price_base DESC NULLS LAST, "
                        "sc.rps20 DESC NULLS LAST, sc.ts_code ASC"
                    )
                elif eff_universe == "PRICE_BASE":
                    order_sql = (
                        "sc.score_price_base_rank ASC NULLS LAST, "
                        "sc.score_price_base DESC NULLS LAST, "
                        "sc.rps20 DESC NULLS LAST, sc.ts_code ASC"
                    )
                elif has_v3_scores and allow_four_dim_preset and full_4d_count > 0:
                    order_sql = (
                        "sc.preset_composite_rank ASC NULLS LAST, "
                        "sc.score_price_base DESC NULLS LAST, "
                        "sc.rps20 DESC NULLS LAST, sc.ts_code ASC"
                    )
                elif has_v3_scores and price_base_count > 0:
                    order_sql = (
                        "sc.score_price_base DESC NULLS LAST, "
                        "sc.rps20 DESC NULLS LAST, sc.ts_code ASC"
                    )
                else:
                    order_sql = "sc.rps20 DESC NULLS LAST, sc.ts_code ASC"
            else:
                order_col = allowed_sorts[sort_by]
                order_sql = (
                    f"{order_col} {sort_dir} NULLS LAST, "
                    f"sc.score_price_base DESC NULLS LAST, sc.rps20 DESC NULLS LAST, sc.ts_code ASC"
                )

            factor_view_name: str | None = None
            factor_join_sql = ""
            factor_select_sql = ""
            if factor_view_df is not None:
                factor_view_name = f"_screen_factor_{uuid4().hex[:12]}"
                leased.cursor.register(factor_view_name, factor_view_df)
                factor_join_sql = (
                    f"JOIN {factor_view_name} fv "
                    f"ON CAST(sc.ts_code AS VARCHAR) = CAST(fv.ts_code AS VARCHAR)"
                )
                factor_select_sql = ", fv.factor_value, fv.factor_rank"

            try:
                if guard is not None:
                    guard.check("screen_query")
                total_count = int(
                    leased.cursor.execute(
                        f"{base_cte} SELECT COUNT(*) FROM sc {factor_join_sql} {gn_join_sql} WHERE {where_sql}",
                        [*cte_params, *gn_params, *where_params],
                    ).fetchone()[0]
                )
                if guard is not None:
                    guard.check("screen_rows")
                offset = (page - 1) * page_size
                rows = leased.cursor.execute(
                    f"""
                    {base_cte}
                    SELECT
                        sc.ts_code, sc.name, sc.bar_state, sc.is_research_universe,
                        sc.is_bj, sc.is_st, sc.sw_l1_code, sc.sw_l2_code, sc.sw_l3_code,
                        sc.raw_close, sc.pct_chg, sc.raw_amount,
                        sc.turnover_rate, sc.turnover_pct60, sc.total_mv, sc.circ_mv,
                        sc.pe_ttm, sc.pe_ttm_pct5y, sc.pb, sc.pb_pct5y, sc.dv_ttm, sc.dv_ttm_pct5y,
                        sc.rps5, sc.rps20, sc.rps20_chg1, sc.rps60, sc.rps120,
                        sc.ma_bull, sc.exclusion_reason,
                        sc.f_score, sc.sue, sc.sloan_accrual,
                        sc.moneyflow_net_yuan, sc.moneyflow_net_ratio,
                        sc.flow_5d_ratio, sc.flow_20d_ratio,
                        sc.margin_net_buy_ratio, sc.is_margin_eligible,
                        sc.bias20_atr, sc.ma20_slope_atr, sc.amount_ratio20,
                        sc.clv, sc.pos60, sc.dist_to_high20,
                        sc.sw_l2_rrg_quadrant, sc.sw_l2_strength_score,
                        sc.risk_flags, sc.risk_valid_mask,
                        sc.positive_flags, sc.positive_valid_mask,
                        sc.tech_risk_flags, sc.tech_risk_valid_mask,
                        sc.score_momentum_w1, sc.score_momentum,
                        sc.score_safety_tech, sc.score_safety,
                        sc.unknown_risk_count, sc.safety_eval_status,
                        sc.score_flow, sc.score_fundamental,
                        sc.fundamental_applicable_group, sc.score_fundamental_group_pct,
                        sc.score_price_base, sc.score_price_base_rank,
                        sc.composite_score, sc.partial_composite_score,
                        sc.score_tier, sc.score_coverage_mask, sc.composite_rank,
                        sc.preset_composite_score, sc.preset_composite_rank
                        {factor_select_sql}
                    FROM sc
                    {factor_join_sql}
                    {gn_join_sql}
                    WHERE {where_sql}
                    ORDER BY {order_sql}
                    LIMIT ? OFFSET ?
                    """,
                    [*cte_params, *gn_params, *where_params, page_size, offset],
                ).fetchall()
            finally:
                if factor_view_name is not None:
                    leased.cursor.unregister(factor_view_name)

            sw_codes_needed: list[str | None] = []
            for r in rows:
                sw_codes_needed.append(_opt_str(r[7]))
            sw_names = _lookup_sw_names(leased, sw_codes_needed)

            items = []
            for r in rows:
                item: dict[str, Any] = {
                    "ts_code": str(r[0]),
                    "code": _pure_code(str(r[0])),
                    "name": str(r[1]),
                    "bar_state": str(r[2]),
                    "is_research_universe": _opt_bool(r[3]),
                    "is_bj": bool(r[4]),
                    "is_st": _opt_bool(r[5]),
                    "sw_l1_code": _opt_str(r[6]),
                    "sw_l2_code": _opt_str(r[7]),
                    "sw_l2_name": sw_names.get(str(r[7])) if r[7] else None,
                    "sw_l3_code": _opt_str(r[8]),
                    "raw_close": _clean_num(r[9]),
                    "pct_chg": _clean_num(r[10]),
                    "raw_amount": _clean_num(r[11]),
                    "turnover_rate": _clean_num(r[12]),
                    "turnover_pct60": _clean_num(r[13]),
                    "total_mv": _clean_num(r[14]),
                    "circ_mv": _clean_num(r[15]),
                    "pe_ttm": _clean_num(r[16]),
                    "pe_ttm_pct5y": _clean_num(r[17]),
                    "pb": _clean_num(r[18]),
                    "pb_pct5y": _clean_num(r[19]),
                    "dv_ttm": _clean_num(r[20]),
                    "dv_ttm_pct5y": _clean_num(r[21]),
                    "rps5": _clean_num(r[22]),
                    "rps20": _clean_num(r[23]),
                    "rps20_chg1": _clean_num(r[24]),
                    "rps60": _clean_num(r[25]),
                    "rps120": _clean_num(r[26]),
                    "ma_bull": _opt_bool(r[27]),
                    "exclusion_reason": str(r[28] or ""),
                    "f_score": _opt_int(r[29]),
                    "sue": _clean_num(r[30]),
                    "sloan_accrual": _clean_num(r[31]),
                    "moneyflow_net_yuan": _clean_num(r[32]),
                    "moneyflow_net_ratio": _clean_num(r[33]),
                    "flow_5d_ratio": _clean_num(r[34]),
                    "flow_20d_ratio": _clean_num(r[35]),
                    "margin_net_buy_ratio": _clean_num(r[36]),
                    "is_margin_eligible": _opt_bool(r[37]),
                    "bias20_atr": _clean_num(r[38]),
                    "ma20_slope_atr": _clean_num(r[39]),
                    "amount_ratio20": _clean_num(r[40]),
                    "clv": _clean_num(r[41]),
                    "pos60": _clean_num(r[42]),
                    "dist_to_high20": _clean_num(r[43]),
                    "sw_l2_rrg_quadrant": _opt_str(r[44]),
                    "sw_l2_strength_score": _clean_num(r[45]),
                    "risk_flags": _opt_int(r[46]) or 0,
                    "risk_valid_mask": _opt_int(r[47]) or 0,
                    "positive_flags": _opt_int(r[48]) or 0,
                    "positive_valid_mask": _opt_int(r[49]) or 0,
                    "tech_risk_flags": _opt_int(r[50]) or 0,
                    "tech_risk_valid_mask": _opt_int(r[51]) or 0,
                    "score_momentum_w1": _clean_num(r[52]),
                    "score_momentum": _clean_num(r[53]),
                    "score_safety_tech": _clean_num(r[54]),
                    "score_safety": _clean_num(r[55]),
                    "unknown_risk_count": _opt_int(r[56]),
                    "safety_eval_status": _opt_str(r[57]),
                    "score_flow": _clean_num(r[58]),
                    "score_fundamental": _clean_num(r[59]),
                    "fundamental_applicable_group": _opt_str(r[60]),
                    "score_fundamental_group_pct": _clean_num(r[61]),
                    "score_price_base": _clean_num(r[62]),
                    "score_price_base_rank": _opt_int(r[63]),
                    "composite_score": _clean_num(r[64]),
                    "partial_composite_score": _clean_num(r[65]),
                    "score_tier": _opt_str(r[66]),
                    "score_coverage_mask": _opt_int(r[67]),
                    "composite_rank": _opt_int(r[68]),
                    "preset_composite_score": _clean_num(r[69]),
                    "preset_composite_rank": _opt_int(r[70]),
                }
                if factor_id is not None:
                    item["factor_id"] = factor_id
                    item["factor_value"] = _clean_num(r[71])
                    item["factor_rank"] = _opt_int(r[72])
                items.append(item)

            payload: dict[str, Any] = {
                "preset": preset if allow_four_dim_preset else None,
                "preset_weights": (
                    {
                        "momentum": w_m,
                        "safety": w_s,
                        "flow": w_f,
                        "fundamental": w_fd,
                    }
                    if allow_four_dim_preset
                    else None
                ),
                "ranking_universe": eff_universe,
                "low_risk_gate_note": (
                    "当前处于降级/全池视图，已强制过滤 ST、退市及已检出基本面重雷股；存在未知风险灯或四维未齐标的其预设分与排名均已双置空"
                    if (
                        allow_four_dim_preset
                        and preset == "LOW_RISK"
                        and eff_universe != "FULL_4D"
                    )
                    else None
                ),
                "score_tier_summary": score_tier_summary,
                "items": items,
                "total_count": total_count,
                "page": page,
                "page_size": page_size,
            }
            if eff_decision_at is not None:
                payload["decision_at"] = eff_decision_at
                payload["ranking_universe_downgraded_for_decision_at"] = (
                    ranking_universe_downgraded
                )
            if factor_id is not None:
                eff_sig_state = "READY" if total_count > 0 else "LEGALLY_EMPTY"
                payload["factor_id"] = factor_id
                payload["pit_wave_tag"] = (
                    panel.pit_wave_tag if panel is not None else None
                )
                payload["coverage"] = dict(panel.coverage) if panel is not None else {}
                payload.update(signal_fields(ctx.factor_engine, eff_sig_state, panel))
            early_resp = build_v2_envelope(
                payload,
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )
    if guard is not None:
        guard.check("screen_release")
    return early_resp
