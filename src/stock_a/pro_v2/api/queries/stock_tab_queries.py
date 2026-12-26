"""个股深度研究三 Tab（fund / finance / chips）按需懒加载防穿越查询模块（V3.2 契约补全）。"""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

from stock_a.pro_v2.api.common import (
    _clean_num,
    _parse_date_param,
    _parse_int_param,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.compute._common import SW_FINANCIAL_L1_CODES, compare_reports
from stock_a.pro_v2.compute.financial_pit_engine import (
    F_SCORE_ITEM_KEYS,
    PitPeriodRecord,
    compute_f_score_for_symbol,
    compute_quarterly_series,
    compute_sloan_accrual_for_symbol,
    compute_sue_for_symbol,
    compute_ttm_value,
    encode_f_score_masks,
    filter_pit_dividends,
)
from stock_a.pro_v2.compute.fund_flow_engine import compute_rolling_moneyflow_summary
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError


def _prev_year_same_end(ed: date) -> date:
    try:
        return date(ed.year - 1, ed.month, ed.day)
    except ValueError:
        return date(ed.year - 1, ed.month, 28)


_F_SCORE_ITEM_UI_META: dict[str, tuple[str, str]] = {
    "roa_positive": ("1. ROA_TTM > 0", "ratio"),
    "cfo_positive": ("2. 经营现金流_TTM > 0", "yuan"),
    "delta_roa_positive": ("3. ΔROA_TTM > 0", "ratio"),
    "cfo_gt_net_income": ("4. CFO_TTM > 归母净利_TTM", "yuan"),
    "delta_leverage_down": ("5. 资产负债率下降", "ratio"),
    "delta_current_ratio_up": ("6. 流动比率上升", "number"),
    "no_equity_dilution": ("7. 未显著稀释股本(<=1.005x)", "shares"),
    "delta_gross_margin_up": ("8. Δ毛利率_TTM > 0", "ratio"),
    "delta_asset_turnover_up": ("9. Δ资产周转率_TTM > 0", "number"),
}


def _build_f_score_sue_sloan_details_from_pit(
    *,
    ts_code: str,
    as_of_date: date,
    sw_l1_code: str | None,
    periods: list[dict[str, Any]],
    as_of_factors: dict[str, Any],
    pit_dividends: list[dict[str, Any]] | None = None,
    dividend_data_available: bool = False,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """基于已发布快照 symbol_details/fundamentals_pit + dividend 复调唯一权威引擎构建 F-Score 9 分项、SUE 与 Sloan 详情（零读 raw/）。"""
    auth_f = as_of_factors.get("f_score")
    auth_sue = as_of_factors.get("sue")
    auth_sloan = as_of_factors.get("sloan_accrual")

    has_extended_raw = any(
        p.get(c) is not None
        for p in periods
        for c in (
            "oper_cost",
            "total_liab",
            "total_cur_assets",
            "total_cur_liab",
            "total_share",
        )
    )
    has_persisted_masks = any(p.get("f_score_valid_mask") is not None for p in periods)

    inc_periods: dict[date, PitPeriodRecord] = {}
    bs_periods: dict[date, PitPeriodRecord] = {}
    cf_periods: dict[date, PitPeriodRecord] = {}
    fi_periods: dict[date, PitPeriodRecord] = {}
    pit_recs: dict[date, PitPeriodRecord] = {}

    for p in periods:
        ed_str = p.get("end_date")
        ann_str = p.get("pit_ann_date")
        if not ed_str or not ann_str:
            continue
        ed = date.fromisoformat(ed_str)
        ann = date.fromisoformat(ann_str)
        uf = str(p.get("update_flag") or "0")
        is_conflict = bool(p.get("pit_conflict"))

        pit_recs[ed] = PitPeriodRecord(
            ts_code=ts_code,
            end_date=ed,
            pit_ann_date=ann,
            update_flag=uf,
            values={
                "revenue": p.get("revenue"),
                "oper_cost": p.get("oper_cost"),
                "n_income_attr_p": p.get("n_income_attr_p"),
                "n_cashflow_act": p.get("n_cashflow_act"),
                "total_assets": p.get("total_assets"),
                "total_liab": p.get("total_liab"),
                "total_cur_assets": p.get("total_cur_assets"),
                "total_cur_liab": p.get("total_cur_liab"),
                "total_share": p.get("total_share"),
                "profit_dedt": p.get("profit_dedt"),
                "roe": p.get("roe"),
                "debt_to_assets": p.get("debt_to_assets"),
                "current_ratio": p.get("current_ratio"),
                "grossprofit_margin": p.get("grossprofit_margin"),
            },
            pit_conflict=is_conflict,
        )

        # 按三表实际可用字段分别构造 PitPeriodRecord（冲突行保留入三表以触发官方 R2-P1-15 冲突阻断）
        if is_conflict or any(
            p.get(c) is not None for c in ("revenue", "oper_cost", "n_income_attr_p")
        ):
            inc_periods[ed] = PitPeriodRecord(
                ts_code=ts_code,
                end_date=ed,
                pit_ann_date=ann,
                update_flag=uf,
                values={
                    "revenue": p.get("revenue"),
                    "oper_cost": p.get("oper_cost"),
                    "n_income_attr_p": p.get("n_income_attr_p"),
                },
                pit_conflict=is_conflict,
            )
        if is_conflict or any(
            p.get(c) is not None
            for c in (
                "total_assets",
                "total_liab",
                "total_cur_assets",
                "total_cur_liab",
                "total_share",
            )
        ):
            bs_vals: dict[str, float | None] = {
                "total_assets": p.get("total_assets"),
                "total_liab": p.get("total_liab"),
                "total_cur_assets": p.get("total_cur_assets"),
                "total_cur_liab": p.get("total_cur_liab"),
                "total_share": p.get("total_share"),
            }
            # 兼容老快照（无 total_liab/total_cur_* 原列但有 debt_to_assets/current_ratio）
            if not has_extended_raw and not is_conflict:
                a_v = p.get("total_assets")
                if (
                    bs_vals["total_liab"] is None
                    and a_v is not None
                    and a_v > 0
                    and p.get("debt_to_assets") is not None
                ):
                    bs_vals["total_liab"] = float(p["debt_to_assets"]) * float(a_v)
                if (
                    bs_vals["total_cur_assets"] is None
                    and p.get("current_ratio") is not None
                ):
                    bs_vals["total_cur_liab"] = 1.0
                    bs_vals["total_cur_assets"] = float(p["current_ratio"])
            bs_periods[ed] = PitPeriodRecord(
                ts_code=ts_code,
                end_date=ed,
                pit_ann_date=ann,
                update_flag=uf,
                values=bs_vals,
                pit_conflict=is_conflict,
            )
        if is_conflict or p.get("n_cashflow_act") is not None:
            cf_periods[ed] = PitPeriodRecord(
                ts_code=ts_code,
                end_date=ed,
                pit_ann_date=ann,
                update_flag=uf,
                values={"n_cashflow_act": p.get("n_cashflow_act")},
                pit_conflict=is_conflict,
            )
        if is_conflict or any(
            p.get(c) is not None
            for c in (
                "roe",
                "debt_to_assets",
                "current_ratio",
                "grossprofit_margin",
                "profit_dedt",
            )
        ):
            fi_periods[ed] = PitPeriodRecord(
                ts_code=ts_code,
                end_date=ed,
                pit_ann_date=ann,
                update_flag=uf,
                values={
                    "roe": p.get("roe"),
                    "debt_to_assets": p.get("debt_to_assets"),
                    "current_ratio": p.get("current_ratio"),
                    "grossprofit_margin": p.get("grossprofit_margin"),
                    "profit_dedt": p.get("profit_dedt"),
                },
                pit_conflict=is_conflict,
            )

    latest_seen_ed = max(pit_recs.keys()) if pit_recs else None

    # 1. F-Score 9 分项详情：直接复用生产引擎唯一权威函数 compute_f_score_for_symbol（闭合 8D 域1 P1-03 / P2-02）
    # 先确定当前三表完整归属期（绝不跨期借用更早历史报告期的位图、分红可用标记或总分！）
    periods_by_end = {p["end_date"]: p for p in periods if p.get("end_date")}
    complete_std_eds = sorted(
        (
            d
            for d in (set(inc_periods) & set(bs_periods) & set(cf_periods))
            if not inc_periods[d].pit_conflict
            and not bs_periods[d].pit_conflict
            and not cf_periods[d].pit_conflict
            and (d.month, d.day) in ((3, 31), (6, 30), (9, 30), (12, 31))
        ),
        reverse=True,
    )
    target_f_end = complete_std_eds[0] if complete_std_eds else None
    persisted_f_row = (
        periods_by_end.get(target_f_end.isoformat())
        if target_f_end is not None
        else None
    )
    if (
        persisted_f_row is not None
        and persisted_f_row.get("f_score_report_end_date") is not None
        and persisted_f_row["f_score_report_end_date"] != target_f_end.isoformat()
    ):
        persisted_f_row = None

    eff_div_avail = bool(dividend_data_available) or (
        persisted_f_row is not None
        and persisted_f_row.get("f_score_valid_mask") is not None
        and (int(persisted_f_row["f_score_valid_mask"]) & (1 << 6)) != 0
    )

    f_engine_res = compute_f_score_for_symbol(
        ts_code=ts_code,
        as_of_date=as_of_date,
        sw_l1_code=sw_l1_code,
        income_periods=inc_periods,
        bs_periods=bs_periods,
        cf_periods=cf_periods,
        fi_periods=fi_periods,
        pit_dividends=pit_dividends or [],
        dividend_data_available=eff_div_avail,
    )

    # 格式化 9 分项明细；仅当归属期与 persisted_f_row 严格同报告期且为旧快照缺原列时才借用持久化位图
    f_rep_ed = f_engine_res.get("report_end_date")
    same_period_persisted = (
        persisted_f_row
        if (
            persisted_f_row is not None
            and isinstance(f_rep_ed, date)
            and persisted_f_row.get("end_date") == f_rep_ed.isoformat()
        )
        else None
    )
    eng_items = f_engine_res.get("items") or []
    persisted_pm = (
        int(same_period_persisted["f_score_pass_mask"])
        if same_period_persisted is not None
        and same_period_persisted.get("f_score_pass_mask") is not None
        else None
    )
    persisted_vm = (
        int(same_period_persisted["f_score_valid_mask"])
        if same_period_persisted is not None
        and same_period_persisted.get("f_score_valid_mask") is not None
        else None
    )
    f_items: list[dict[str, Any]] = []
    for idx, it in enumerate(eng_items):
        k = str(it.get("key") or "")
        lbl, unit = _F_SCORE_ITEM_UI_META.get(k, (str(it.get("label") or k), "number"))
        passed_v = it.get("passed")
        reason_v = str(it.get("reason") or "OK")
        if (
            passed_v is None
            and not has_extended_raw
            and persisted_pm is not None
            and persisted_vm is not None
            and idx < len(F_SCORE_ITEM_KEYS)
        ):
            bit = 1 << idx
            if (persisted_vm & bit) != 0:
                passed_v = (persisted_pm & bit) != 0
                reason_v = "权威位图持久化还原"
        elif (
            k == "no_equity_dilution"
            and passed_v is None
            and not has_extended_raw
            and not has_persisted_masks
        ):
            reason_v = "旧快照 fundamentals_pit 未持久化 total_share 原列（重刷后可用）"
        f_items.append(
            {
                "key": k,
                "label": lbl,
                "passed": passed_v,
                "value": _clean_num(it.get("value")),
                "prev_value": _clean_num(it.get("prev_value")),
                "unit": unit,
                "reason": reason_v,
            }
        )

    f_status = str(f_engine_res.get("status") or "INCOMPLETE")
    f_pass_m, f_valid_m = encode_f_score_masks({"items": f_items})
    same_period_row_f = (
        same_period_persisted.get("f_score")
        if same_period_persisted is not None
        else None
    )
    if f_status in (
        "CONFLICT",
        "NOT_APPLICABLE_FINANCIAL_SECTOR",
        "UNKNOWN_INDUSTRY",
        "NO_COMPLETE_REPORT",
    ):
        final_f_score = None
    elif has_extended_raw:
        # 新版快照下：严格信任官方引擎实算结果（INCOMPLETE 时严禁回退 auth_f 制造顶部总分与下方 9 分项撕裂！）
        final_f_score = f_engine_res.get("f_score")
    else:
        final_f_score = (
            auth_f
            if auth_f is not None
            else (
                same_period_row_f
                if same_period_row_f is not None
                else f_engine_res.get("f_score")
            )
        )
        if f_status == "INCOMPLETE" and final_f_score is not None:
            f_status = "COMPUTED"

    is_fin_sector: bool | None = (
        None
        if (sw_l1_code is None or str(sw_l1_code).strip() == "")
        else (str(sw_l1_code).strip() in SW_FINANCIAL_L1_CODES)
    )
    f_score_detail: dict[str, Any] = {
        "status": f_status,
        "f_score": int(final_f_score) if final_f_score is not None else None,
        "f_score_pass_mask": f_pass_m,
        "f_score_valid_mask": f_valid_m,
        "pit_conflict": (f_status == "CONFLICT"),
        "report_end_date": f_rep_ed.isoformat() if isinstance(f_rep_ed, date) else None,
        "latest_seen_period": latest_seen_ed.isoformat() if latest_seen_ed else None,
        "latest_period_incomplete": (
            latest_seen_ed is not None
            and isinstance(f_rep_ed, date)
            and latest_seen_ed != f_rep_ed
        ),
        "is_financial_sector": is_fin_sector,
        "items": f_items,
        "reason": str(f_engine_res.get("reason") or "OK"),
    }

    # 2. SUE 详情（直接复用唯一权威函数 compute_sue_for_symbol，仅同报告期回退防跨期借用）
    sue_eng = compute_sue_for_symbol(
        ts_code=ts_code,
        as_of_date=as_of_date,
        income_periods=inc_periods,
        fi_periods=fi_periods,
    )
    np_q = compute_quarterly_series(inc_periods, "n_income_attr_p")
    sue_ed = sue_eng.get("report_end_date")
    sue_same_row = (
        periods_by_end.get(sue_ed.isoformat()) if isinstance(sue_ed, date) else None
    )
    final_sue = (
        auth_sue
        if auth_sue is not None
        else (
            _clean_num(sue_eng.get("sue"))
            if sue_eng.get("sue") is not None
            else (sue_same_row.get("sue") if sue_same_row is not None else None)
        )
    )
    q_np_list = [
        {"end_date": d.isoformat(), "quarterly_n_income_attr_p": _clean_num(v)}
        for d, v in sorted(np_q.items(), reverse=True)[:8]
    ]
    sue_detail: dict[str, Any] = {
        "status": "COMPUTED"
        if final_sue is not None
        else str(sue_eng.get("status") or "NOT_COMPUTED"),
        "sue": final_sue,
        "report_end_date": sue_ed.isoformat() if isinstance(sue_ed, date) else None,
        "latest_seen_period": latest_seen_ed.isoformat() if latest_seen_ed else None,
        "formula_note": "基于单季扣非/归母净利润同比变动除以近 8 季标准差（含中位数下限保护与研究总体 1%/99% 缩尾）",
        "recent_quarterly_profit": q_np_list,
    }

    # 3. Sloan 应计详情（直接复用唯一权威函数 compute_sloan_accrual_for_symbol）
    sloan_eng = compute_sloan_accrual_for_symbol(
        ts_code=ts_code,
        sw_l1_code=sw_l1_code,
        income_periods=inc_periods,
        bs_periods=bs_periods,
        cf_periods=cf_periods,
    )
    sloan_ed = sloan_eng.get("report_end_date")
    cfo_q = compute_quarterly_series(cf_periods, "n_cashflow_act")
    sloan_np = (
        compute_ttm_value(inc_periods, np_q, sloan_ed, "n_income_attr_p")
        if isinstance(sloan_ed, date)
        else None
    )
    sloan_cfo = (
        compute_ttm_value(cf_periods, cfo_q, sloan_ed, "n_cashflow_act")
        if isinstance(sloan_ed, date)
        else None
    )
    sloan_avg_a: float | None = None
    if isinstance(sloan_ed, date):
        r_c = bs_periods.get(sloan_ed)
        r_p = bs_periods.get(_prev_year_same_end(sloan_ed))
        if (
            r_c is not None
            and r_p is not None
            and not r_c.pit_conflict
            and not r_p.pit_conflict
        ):
            ac = r_c.values.get("total_assets")
            ap = r_p.values.get("total_assets")
            if ac is not None and ap is not None and ac > 0 and ap > 0:
                sloan_avg_a = 0.5 * (ac + ap)
    sloan_same_row = (
        periods_by_end.get(sloan_ed.isoformat()) if isinstance(sloan_ed, date) else None
    )
    final_sloan = (
        auth_sloan
        if auth_sloan is not None
        else (
            _clean_num(sloan_eng.get("sloan_accrual"))
            if sloan_eng.get("sloan_accrual") is not None
            else (
                sloan_same_row.get("sloan_accrual")
                if sloan_same_row is not None
                else None
            )
        )
    )
    sloan_detail: dict[str, Any] = {
        "status": "COMPUTED"
        if final_sloan is not None
        else str(sloan_eng.get("status") or "NOT_COMPUTED"),
        "sloan_accrual": final_sloan,
        "report_end_date": sloan_ed.isoformat() if isinstance(sloan_ed, date) else None,
        "latest_seen_period": latest_seen_ed.isoformat() if latest_seen_ed else None,
        "np_ttm": _clean_num(sloan_np),
        "cfo_ttm": _clean_num(sloan_cfo),
        "avg_total_assets": _clean_num(sloan_avg_a),
        "formula_note": "Sloan 应计 = (归母净利润_TTM - 经营现金流_TTM) / 平均总资产（负方向：越低盈利质量越高）",
    }
    return f_score_detail, sue_detail, sloan_detail


def get_stock_tab(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/stock/tab：个股 3 个按需懒加载深度详情 Tab（name=fund|finance|chips），严格防未来穿越。"""
    raw_code = (query.get("ts_code") or query.get("symbol") or "").strip()
    if not raw_code:
        raise ValueError("缺少必需参数 ts_code")
    ts_code = normalize_ts_code(raw_code)
    tab_name = (query.get("name") or "").strip().lower()
    if tab_name not in ("fund", "finance", "chips"):
        raise ValueError("参数 name 仅支持 fund / finance / chips")
    as_of = _parse_date_param(query.get("trade_date"), "trade_date")
    limit = _parse_int_param(query.get("limit"), 60, min_value=1, max_value=250)

    with ctx.reader.leased_cursor() as leased:
        eff_date = as_of or leased.latest_trade_date
        if eff_date is None:
            raise LakeUninitializedError("当前快照暂无交易日数据")

        if tab_name == "fund":
            official_sessions: list[date] = []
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
                cal_rows = leased.cursor.execute(
                    f"""
                    SELECT DISTINCT CAST(trade_date AS DATE) AS td
                    FROM {cal_src}
                    WHERE is_open = 1 {exch_filter}
                      AND CAST(trade_date AS DATE) <= ?
                    ORDER BY td ASC
                    """,
                    [eff_date],
                ).fetchall()
                official_sessions = [r[0] for r in cal_rows if isinstance(r[0], date)]
            sess_pos = {d: i for i, d in enumerate(official_sessions)}

            cs_flow_summary: dict[str, Any] = {
                "flow_5d_ratio": None,
                "flow_20d_ratio": None,
                "margin_net_buy_ratio": None,
                "is_margin_eligible": None,
            }
            if leased.has_table("daily_cross_section"):
                cs_src_f = leased.read_parquet_sql("daily_cross_section")
                cs_cols_f = {
                    str(c[0])
                    for c in leased.cursor.execute(
                        f"DESCRIBE SELECT * FROM {cs_src_f}"
                    ).fetchall()
                }
                sel_f = [
                    c if c in cs_cols_f else f"NULL AS {c}"
                    for c in (
                        "flow_5d_ratio",
                        "flow_20d_ratio",
                        "margin_net_buy_ratio",
                        "is_margin_eligible",
                    )
                ]
                cf_row = leased.cursor.execute(
                    f"SELECT {', '.join(sel_f)} FROM {cs_src_f} WHERE ts_code = ? AND trade_date = ? LIMIT 1",
                    [ts_code, eff_date],
                ).fetchone()
                if cf_row is not None:
                    cs_flow_summary = {
                        "flow_5d_ratio": _clean_num(cf_row[0]),
                        "flow_20d_ratio": _clean_num(cf_row[1]),
                        "margin_net_buy_ratio": _clean_num(cf_row[2]),
                        "is_margin_eligible": (
                            None if cf_row[3] is None else bool(cf_row[3])
                        ),
                    }

            mf_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/moneyflow_margin"):
                mf_src = leased.read_parquet_sql("symbol_details/moneyflow_margin")
                joins: list[str] = []
                amt_parts: list[str] = []
                if leased.has_table("daily_cross_section"):
                    cs_src = leased.read_parquet_sql("daily_cross_section")
                    joins.append(
                        f"LEFT JOIN {cs_src} cs ON cs.ts_code = m.ts_code AND cs.trade_date = m.trade_date"
                    )
                    amt_parts.append("cs.raw_amount")
                if leased.has_table("price_features_by_sym"):
                    pf_src = leased.read_parquet_sql("price_features_by_sym")
                    joins.append(
                        f"LEFT JOIN {pf_src} pf ON pf.ts_code = m.ts_code AND pf.trade_date = m.trade_date"
                    )
                    amt_parts.append("pf.raw_amount")
                amt_sel = (
                    f"COALESCE({', '.join(amt_parts)})"
                    if len(amt_parts) > 1
                    else (amt_parts[0] if amt_parts else "NULL::DOUBLE")
                )
                cs_join = "\n                    ".join(joins)
                # 多拉 1 日确保返回窗口最旧一条（第 limit 条）亦可准确计算相邻交易日 rzye_diff
                query_limit = max(limit + 1, 25)
                raw_rows = leased.cursor.execute(
                    f"""
                    SELECT m.trade_date, m.moneyflow_net_yuan, m.moneyflow_net_ratio,
                           {amt_sel} AS raw_amount,
                           m.rzye, m.rzmre, m.rzche, m.rqye, m.rzrqye
                    FROM {mf_src} m
                    {cs_join}
                    WHERE m.ts_code = ? AND m.trade_date <= ?
                    ORDER BY m.trade_date DESC
                    LIMIT ?
                    """,
                    [ts_code, eff_date, query_limit],
                ).fetchall()
                asc_rows = list(reversed(raw_rows))
                prev_rzye: float | None = None
                prev_td: date | None = None
                enriched: list[dict[str, Any]] = []
                for r in asc_rows:
                    cur_td = r[0] if isinstance(r[0], date) else None
                    rzye = _clean_num(r[4])
                    rzmre = _clean_num(r[5])
                    rzche = _clean_num(r[6])
                    net_buy = (
                        (rzmre - rzche)
                        if (rzmre is not None and rzche is not None)
                        else None
                    )
                    is_adjacent = (
                        cur_td is not None
                        and prev_td is not None
                        and cur_td in sess_pos
                        and prev_td in sess_pos
                        and sess_pos[cur_td] == sess_pos[prev_td] + 1
                    )
                    rzye_diff = (
                        (rzye - prev_rzye)
                        if (rzye is not None and prev_rzye is not None and is_adjacent)
                        else None
                    )
                    prev_rzye = rzye
                    prev_td = cur_td
                    enriched.append(
                        {
                            "trade_date": cur_td.isoformat() if cur_td else None,
                            "moneyflow_net_yuan": _clean_num(r[1]),
                            "moneyflow_net_ratio": _clean_num(r[2]),
                            "raw_amount": _clean_num(r[3]),
                            "rzye": rzye,
                            "rzmre": rzmre,
                            "rzche": rzche,
                            "margin_net_buy": net_buy,
                            "rzye_diff": rzye_diff,
                            "rqye": _clean_num(r[7]),
                            "rzrqye": _clean_num(r[8]),
                        }
                    )
                rolling_summary = compute_rolling_moneyflow_summary(
                    [
                        {
                            "trade_date": x["trade_date"],
                            "moneyflow_net_yuan": x["moneyflow_net_yuan"],
                            "raw_amount": x["raw_amount"],
                        }
                        for x in enriched
                        if x["trade_date"] is not None
                    ],
                    official_trade_dates=official_sessions[-25:]
                    if official_sessions
                    else None,
                )
                mf_rows = list(reversed(enriched))[:limit]
            else:
                rolling_summary = compute_rolling_moneyflow_summary(
                    [],
                    official_trade_dates=official_sessions[-25:]
                    if official_sessions
                    else None,
                )

            latest_margin_row = next(
                (
                    x
                    for x in mf_rows
                    if x.get("rzye") is not None or x.get("margin_net_buy") is not None
                ),
                None,
            )
            margin_summary = {
                **cs_flow_summary,
                "latest_margin_date": (
                    latest_margin_row["trade_date"] if latest_margin_row else None
                ),
                "rzye": latest_margin_row["rzye"] if latest_margin_row else None,
                "rzmre": latest_margin_row["rzmre"] if latest_margin_row else None,
                "rzche": latest_margin_row["rzche"] if latest_margin_row else None,
                "margin_net_buy": (
                    latest_margin_row["margin_net_buy"] if latest_margin_row else None
                ),
                "rzye_diff": (
                    latest_margin_row["rzye_diff"] if latest_margin_row else None
                ),
            }

            top_inst_rows: list[dict[str, Any]] = []
            top_inst_1d_daily: list[dict[str, Any]] = []
            top_inst_total_count = 0
            if leased.has_table("symbol_details/top_list_inst"):
                ti_src = leased.read_parquet_sql("symbol_details/top_list_inst")
                start_60 = (
                    official_sessions[-60]
                    if len(official_sessions) >= 60
                    else (
                        official_sessions[0]
                        if official_sessions
                        else eff_date - timedelta(days=95)
                    )
                )
                top_inst_total_count = int(
                    leased.cursor.execute(
                        f"SELECT COUNT(*) FROM {ti_src} WHERE ts_code = ? AND trade_date <= ? AND trade_date >= ?",
                        [ts_code, eff_date, start_60],
                    ).fetchone()[0]
                )
                for tr in leased.cursor.execute(
                    f"""
                    SELECT trade_date, board_span, seq_no, exalter, side, buy, sell, net_buy, reason
                    FROM {ti_src}
                    WHERE ts_code = ? AND trade_date <= ? AND trade_date >= ?
                    ORDER BY trade_date DESC, board_span ASC, seq_no ASC
                    LIMIT ?
                    """,
                    [ts_code, eff_date, start_60, min(limit * 5, 500)],
                ).fetchall():
                    top_inst_rows.append(
                        {
                            "trade_date": tr[0].isoformat() if tr[0] else None,
                            "board_span": tr[1],
                            "seq_no": int(tr[2]) if tr[2] is not None else 0,
                            "exalter": tr[3],
                            "side": tr[4],
                            "buy": _clean_num(tr[5]),
                            "sell": _clean_num(tr[6]),
                            "net_buy": _clean_num(tr[7]),
                            "reason": tr[8],
                        }
                    )
                # 5 键去重按日汇总近 60 交易日 1D 机构净买
                for dr in leased.cursor.execute(
                    f"""
                    WITH dedup_1d AS (
                        SELECT DISTINCT trade_date,
                               TRIM(CAST(exalter AS VARCHAR)) AS exalter_norm,
                               ROUND(COALESCE(buy, 0), 4) AS buy_r,
                               ROUND(COALESCE(sell, 0), 4) AS sell_r
                        FROM {ti_src}
                        WHERE ts_code = ? AND trade_date <= ? AND trade_date >= ?
                          AND board_span = '1D'
                          AND TRIM(CAST(exalter AS VARCHAR)) = '机构专用'
                    )
                    SELECT trade_date, SUM(buy_r), SUM(sell_r), SUM(buy_r - sell_r), COUNT(*)
                    FROM dedup_1d
                    GROUP BY trade_date
                    ORDER BY trade_date DESC
                    """,
                    [ts_code, eff_date, start_60],
                ).fetchall():
                    top_inst_1d_daily.append(
                        {
                            "trade_date": dr[0].isoformat() if dr[0] else None,
                            "inst_buy_1d": _clean_num(dr[1]),
                            "inst_sell_1d": _clean_num(dr[2]),
                            "inst_net_buy_1d": _clean_num(dr[3]),
                            "dedup_seat_count": int(dr[4] or 0),
                        }
                    )

            return build_v2_envelope(
                {
                    "ts_code": ts_code,
                    "tab": "fund",
                    "moneyflow_note": "主力资金为大单+特大单买减卖（元单位，按订单规模统计，不冒充机构身份）；滚动占比为区间总净额/区间总成交额",
                    "margin_note": "融资净买入 = 买入额 - 偿还额；融券余额受标的股价波动影响",
                    "rolling_moneyflow": rolling_summary,
                    "margin_summary": margin_summary,
                    "moneyflow_margin": mf_rows,
                    "top_list_inst": top_inst_rows,
                    "top_list_inst_total_count": top_inst_total_count,
                    "top_list_inst_1d_daily": top_inst_1d_daily,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )

        if tab_name == "finance":
            as_of_factors: dict[str, Any] = {
                "f_score": None,
                "sue": None,
                "sloan_accrual": None,
            }
            sw_l1_code: str | None = None
            if leased.has_table("daily_cross_section"):
                cs_src = leased.read_parquet_sql("daily_cross_section")
                f_row = leased.cursor.execute(
                    f"""
                    SELECT f_score, sue, sloan_accrual, sw_l1_code
                    FROM {cs_src}
                    WHERE ts_code = ? AND trade_date = ?
                    LIMIT 1
                    """,
                    [ts_code, eff_date],
                ).fetchone()
                if f_row is not None:
                    as_of_factors = {
                        "f_score": int(f_row[0]) if f_row[0] is not None else None,
                        "sue": _clean_num(f_row[1]),
                        "sloan_accrual": _clean_num(f_row[2]),
                    }
                    sw_l1_code = str(f_row[3]) if f_row[3] is not None else None

            periods: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/fundamentals_pit"):
                fp_src = leased.read_parquet_sql("symbol_details/fundamentals_pit")
                fp_cols = {
                    str(c[0])
                    for c in leased.cursor.execute(
                        f"DESCRIBE SELECT * FROM {fp_src}"
                    ).fetchall()
                }

                def _fp_col(name: str, cast_sql: str) -> str:
                    return name if name in fp_cols else f"NULL::{cast_sql} AS {name}"

                for fr in leased.cursor.execute(
                    f"""
                    SELECT end_date, pit_ann_date, update_flag, revenue, n_income_attr_p,
                           n_cashflow_act, total_assets, roe, debt_to_assets,
                           current_ratio, grossprofit_margin, f_score, sue, sloan_accrual,
                           {_fp_col("oper_cost", "DOUBLE")},
                           {_fp_col("total_liab", "DOUBLE")},
                           {_fp_col("total_cur_assets", "DOUBLE")},
                           {_fp_col("total_cur_liab", "DOUBLE")},
                           {_fp_col("total_share", "DOUBLE")},
                           {_fp_col("profit_dedt", "DOUBLE")},
                           {_fp_col("pit_conflict", "BOOLEAN")},
                           {_fp_col("f_score_pass_mask", "INTEGER")},
                           {_fp_col("f_score_valid_mask", "INTEGER")},
                           {_fp_col("f_score_report_end_date", "DATE")},
                           {_fp_col("f_score_status", "VARCHAR")}
                    FROM {fp_src}
                    WHERE ts_code = ? AND pit_ann_date <= ?
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY end_date
                        ORDER BY pit_ann_date DESC,
                                 CASE WHEN update_flag = '1' THEN 1 WHEN update_flag = '0' THEN 0 ELSE -1 END DESC
                    ) = 1
                    ORDER BY end_date DESC
                    LIMIT ?
                    """,
                    # R3-P0-09：复算与展示分页解耦，固定读取至少 24 期供 F-Score/SUE/Sloan 权威复算，响应再按 limit 截断
                    [ts_code, eff_date, max(min(limit, 40), 24)],
                ).fetchall():
                    # 严禁将 daily_cross_section 的 as_of_factors 无条件回填到 periods[0] 行，
                    # 亦严禁在循环 periods 时用更早历史报告期的 row_f/row_sue/row_sloan 跨期回填 as_of_factors（闭合 8D 域1 P2-02）
                    row_f = int(fr[11]) if fr[11] is not None else None
                    row_sue = _clean_num(fr[12])
                    row_sloan = _clean_num(fr[13])
                    periods.append(
                        {
                            "end_date": fr[0].isoformat() if fr[0] else None,
                            "pit_ann_date": fr[1].isoformat() if fr[1] else None,
                            "update_flag": fr[2],
                            "revenue": _clean_num(fr[3]),
                            "oper_cost": _clean_num(fr[14]),
                            "n_income_attr_p": _clean_num(fr[4]),
                            "n_cashflow_act": _clean_num(fr[5]),
                            "total_assets": _clean_num(fr[6]),
                            "total_liab": _clean_num(fr[15]),
                            "total_cur_assets": _clean_num(fr[16]),
                            "total_cur_liab": _clean_num(fr[17]),
                            "total_share": _clean_num(fr[18]),
                            "profit_dedt": _clean_num(fr[19]),
                            "roe": _clean_num(fr[7]),
                            "debt_to_assets": _clean_num(fr[8]),
                            "current_ratio": _clean_num(fr[9]),
                            "grossprofit_margin": _clean_num(fr[10]),
                            "pit_conflict": bool(fr[20])
                            if fr[20] is not None
                            else False,
                            "f_score": row_f,
                            "f_score_pass_mask": int(fr[21])
                            if fr[21] is not None
                            else None,
                            "f_score_valid_mask": int(fr[22])
                            if fr[22] is not None
                            else None,
                            "f_score_report_end_date": fr[23].isoformat()
                            if fr[23]
                            else None,
                            "f_score_status": str(fr[24])
                            if fr[24] is not None
                            else None,
                            "sue": row_sue,
                            "sloan_accrual": row_sloan,
                        }
                    )

            # 提前读取该股 PIT 可见分红送转记录（供 F-Score 第 7 项 Decimal 送转还原与前端展示共用）
            div_rows: list[dict[str, Any]] = []
            pit_divs_for_f: list[dict[str, Any]] = []
            div_data_available = False
            if leased.has_table("symbol_details/dividend"):
                dv_src = leased.read_parquet_sql("symbol_details/dividend")
                any_div = leased.cursor.execute(
                    f"SELECT 1 FROM {dv_src} LIMIT 1"
                ).fetchone()
                div_data_available = any_div is not None
                div_cols = {
                    str(r[0])
                    for r in leased.cursor.execute(
                        f"DESCRIBE SELECT * FROM {dv_src}"
                    ).fetchall()
                }
                rec_sel = (
                    "record_date"
                    if "record_date" in div_cols
                    else "NULL AS record_date"
                )
                pay_sel = "pay_date" if "pay_date" in div_cols else "NULL AS pay_date"
                list_sel = (
                    "div_listdate"
                    if "div_listdate" in div_cols
                    else "NULL AS div_listdate"
                )
                raw_div = leased.cursor.execute(
                    f"""
                    SELECT ts_code, end_date, ann_date, imp_ann_date, {rec_sel}, ex_date, {pay_sel}, {list_sel}, div_proc, stk_div, cash_div_tax
                    FROM {dv_src}
                    WHERE ts_code = ?
                      AND (
                          (COALESCE(div_proc, '') = '实施' AND (
                              (imp_ann_date IS NOT NULL AND imp_ann_date <= ?)
                              OR (imp_ann_date IS NULL AND ex_date IS NOT NULL AND ex_date <= ?)
                          ))
                          OR (COALESCE(div_proc, '') <> '实施' AND ann_date <= ?)
                      )
                    """,
                    [ts_code, eff_date, eff_date, eff_date],
                ).fetchall()
                if raw_div:
                    import polars as pl

                    div_df = pl.DataFrame(
                        [
                            {
                                "ts_code": dr[0],
                                "end_date": dr[1],
                                "ann_date": dr[2],
                                "imp_ann_date": dr[3],
                                "record_date": dr[4],
                                "ex_date": dr[5],
                                "pay_date": dr[6],
                                "div_listdate": dr[7],
                                "div_proc": dr[8],
                                "stk_div": dr[9],
                                "cash_div_tax": dr[10],
                            }
                            for dr in raw_div
                        ]
                    )
                    pit_divs_for_f = filter_pit_dividends(div_df, as_of_date=eff_date)
                    for d_item in pit_divs_for_f[:20]:
                        div_rows.append(
                            {
                                "end_date": d_item["end_date"].isoformat()
                                if d_item["end_date"]
                                else None,
                                "ann_date": d_item["ann_date"].isoformat()
                                if d_item["ann_date"]
                                else None,
                                "imp_ann_date": d_item["imp_ann_date"].isoformat()
                                if d_item["imp_ann_date"]
                                else None,
                                "record_date": d_item["record_date"].isoformat()
                                if d_item.get("record_date")
                                else None,
                                "ex_date": d_item["ex_date"].isoformat()
                                if d_item["ex_date"]
                                else None,
                                "pay_date": d_item["pay_date"].isoformat()
                                if d_item.get("pay_date")
                                else None,
                                "div_listdate": d_item["div_listdate"].isoformat()
                                if d_item.get("div_listdate")
                                else None,
                                "div_proc": d_item["div_proc"],
                                "ex_effective": bool(d_item["ex_effective"]),
                                "stk_div": _clean_num(d_item["stk_div"]),
                                "cash_div_tax": _clean_num(d_item["cash_div_tax"]),
                            }
                        )

            f_score_detail, sue_detail, sloan_detail = (
                _build_f_score_sue_sloan_details_from_pit(
                    ts_code=ts_code,
                    as_of_date=eff_date,
                    sw_l1_code=sw_l1_code,
                    periods=periods,
                    as_of_factors=as_of_factors,
                    pit_dividends=pit_divs_for_f,
                    dividend_data_available=div_data_available,
                )
            )

            # 完整 FUND_CHANGE 摘要（显式透出 is_ratio / unit / direction / percentage_points / anomaly_reasons）
            fund_change: dict[str, Any] = {
                "status": "NO_COMPARABLE_PERIOD",
                "metrics": [],
                "anomaly_reasons": [],
            }
            by_end = {p["end_date"]: p for p in periods if p["end_date"]}
            complete = [
                p
                for p in periods
                if p["revenue"] is not None
                and p["n_income_attr_p"] is not None
                and p["n_cashflow_act"] is not None
                and p["total_assets"] is not None
            ]
            if complete:
                cur = complete[0]
                cur_ed = date.fromisoformat(cur["end_date"])
                prior_ed = _prev_year_same_end(cur_ed).isoformat()
                prev = by_end.get(prior_ed)
                if prev:
                    metrics_out: list[dict[str, Any]] = []
                    anomaly_reasons: list[str] = []
                    for k, lbl, is_ratio, is_profit in (
                        ("revenue", "营业收入", False, False),
                        ("n_income_attr_p", "归母净利润", False, True),
                        ("n_cashflow_act", "经营现金流", False, True),
                        ("roe", "ROE", True, False),
                        ("grossprofit_margin", "毛利率", True, False),
                        ("debt_to_assets", "资产负债率", True, False),
                    ):
                        cv, pv = cur.get(k), prev.get(k)
                        chg = compare_reports(
                            Decimal(str(cv)) if cv is not None else None,
                            Decimal(str(pv)) if pv is not None else None,
                            ratio=is_ratio,
                            profit=is_profit,
                        )
                        if chg.difference is None:
                            direction = "UNKNOWN"
                        elif chg.difference > 0:
                            direction = "UP"
                        elif chg.difference < 0:
                            direction = "DOWN"
                        else:
                            direction = "FLAT"
                        if chg.profit_transition in ("TURN_LOSS", "TURN_PROFIT"):
                            anomaly_reasons.append(f"{lbl}发生{chg.profit_transition}")
                        metrics_out.append(
                            {
                                "key": k,
                                "label": lbl,
                                "is_ratio": is_ratio,
                                "unit": "ratio" if is_ratio else "yuan",
                                "current": cv,
                                "previous": pv,
                                "difference": float(chg.difference)
                                if chg.difference is not None
                                else None,
                                "relative_change": float(chg.relative_change)
                                if chg.relative_change is not None
                                else None,
                                "percentage_points": float(chg.percentage_points)
                                if chg.percentage_points is not None
                                else None,
                                "profit_transition": chg.profit_transition,
                                "direction": direction,
                            }
                        )
                    fund_change = {
                        "status": "COMPUTED",
                        "latest_complete_period": cur["end_date"],
                        "comparable_prior_period": prior_ed,
                        "latest_seen_period": periods[0]["end_date"],
                        "latest_period_incomplete": periods[0]["end_date"]
                        != cur["end_date"],
                        "metrics": metrics_out,
                        "anomaly_reasons": anomaly_reasons,
                    }

            fc_rows: list[dict[str, Any]] = []
            if leased.has_table("symbol_details/forecast_express"):
                fe_src = leased.read_parquet_sql("symbol_details/forecast_express")
                fe_raw_rows = leased.cursor.execute(
                    f"""
                    SELECT source_kind, end_date, pit_ann_date, forecast_type,
                           p_change_min, p_change_max, revenue, n_income,
                           prior_net_profit, recomputed_yoy, is_turnaround,
                           is_high_growth, basis_status, dedu_status
                    FROM {fe_src}
                    WHERE ts_code = ? AND pit_ann_date <= ?
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY source_kind, end_date
                        ORDER BY pit_ann_date DESC
                    ) = 1
                    ORDER BY pit_ann_date DESC,
                             CASE WHEN source_kind = 'EXPRESS' THEN 0 ELSE 1 END ASC,
                             end_date DESC
                    LIMIT 40
                    """,
                    [ts_code, eff_date],
                ).fetchall()
                visible_express_ends = {
                    er[1] for er in fe_raw_rows if str(er[0] or "") == "EXPRESS"
                }
                for er in fe_raw_rows[:20]:
                    src_kind = str(er[0] or "")
                    end_d = er[1]
                    is_pref = (
                        True
                        if src_kind == "EXPRESS"
                        else (end_d not in visible_express_ends)
                    )
                    fc_rows.append(
                        {
                            "source_kind": src_kind,
                            "end_date": end_d.isoformat() if end_d else None,
                            "pit_ann_date": er[2].isoformat() if er[2] else None,
                            "forecast_type": er[3],
                            "p_change_min": _clean_num(er[4]),
                            "p_change_max": _clean_num(er[5]),
                            "revenue": _clean_num(er[6]),
                            "n_income": _clean_num(er[7]),
                            "prior_net_profit": _clean_num(er[8]),
                            "recomputed_yoy": _clean_num(er[9]),
                            "is_turnaround": bool(er[10]),
                            "is_high_growth": bool(er[11])
                            if er[11] is not None
                            else False,
                            "basis_status": er[12],
                            "is_preferred_for_summary": is_pref,
                            "dedu_status": er[13],
                        }
                    )

            return build_v2_envelope(
                {
                    "ts_code": ts_code,
                    "tab": "finance",
                    "f_score_detail": f_score_detail,
                    "sue_detail": sue_detail,
                    "sloan_detail": sloan_detail,
                    "fundamentals_pit": periods[:limit],
                    "fund_change": fund_change,
                    "forecast_express": fc_rows,
                    "dividends": div_rows,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=eff_date,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )

        # tab_name == "chips"
        is_hist = (
            leased.latest_trade_date is not None and eff_date < leased.latest_trade_date
        )
        hn_rows: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/holdernumber"):
            hn_src = leased.read_parquet_sql("symbol_details/holdernumber")
            for r in leased.cursor.execute(
                f"""
                SELECT end_date, ann_date, holder_num
                FROM {hn_src}
                WHERE ts_code = ? AND ann_date <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY end_date
                    ORDER BY ann_date DESC, holder_num DESC NULLS LAST
                ) = 1
                ORDER BY end_date DESC
                LIMIT ?
                """,
                [ts_code, eff_date, min(max(limit, 1), 40)],
            ).fetchall():
                hn_rows.append(
                    {
                        "end_date": r[0].isoformat() if r[0] else None,
                        "ann_date": r[1].isoformat() if r[1] else None,
                        "holder_num": int(r[2]) if r[2] is not None else None,
                    }
                )

        top10_rows: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/top10"):
            t10_src = leased.read_parquet_sql("symbol_details/top10")
            for r in leased.cursor.execute(
                f"""
                WITH base AS (
                    SELECT end_date, ann_date, TRIM(CAST(holder_name AS VARCHAR)) AS holder_name,
                           hold_amount, hold_ratio, hold_float_ratio, hold_change, holder_type
                    FROM {t10_src}
                    WHERE ts_code = ? AND ann_date <= ?
                ),
                ann_stats AS (
                    SELECT end_date, ann_date, COUNT(DISTINCT holder_name) AS holder_cnt
                    FROM base
                    GROUP BY end_date, ann_date
                ),
                period_meta AS (
                    SELECT end_date,
                           MAX(ann_date) AS latest_ann,
                           MAX(holder_cnt) AS max_single_ann_cnt
                    FROM ann_stats
                    GROUP BY end_date
                ),
                period_mode AS (
                    SELECT pm.end_date, pm.latest_ann,
                           (a.holder_cnt >= pm.max_single_ann_cnt) AS is_full_reissue
                    FROM period_meta pm
                    JOIN ann_stats a
                      ON a.end_date = pm.end_date AND a.ann_date = pm.latest_ann
                ),
                filtered AS (
                    SELECT b.*
                    FROM base b
                    JOIN period_mode m ON b.end_date = m.end_date
                    WHERE (NOT m.is_full_reissue) OR b.ann_date = m.latest_ann
                ),
                deduped AS (
                    SELECT end_date, ann_date, holder_name, hold_amount, hold_ratio,
                           hold_float_ratio, hold_change, holder_type
                    FROM filtered
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY end_date, holder_name
                        ORDER BY ann_date DESC,
                                 hold_amount DESC NULLS LAST,
                                 hold_ratio DESC NULLS LAST,
                                 COALESCE(CAST(holder_type AS VARCHAR), '') ASC
                    ) = 1
                )
                SELECT end_date, ann_date, holder_name, hold_amount, hold_ratio,
                       hold_float_ratio, hold_change, holder_type
                FROM deduped
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY end_date
                    ORDER BY hold_amount DESC NULLS LAST, holder_name ASC
                ) <= 10
                ORDER BY end_date DESC, hold_amount DESC NULLS LAST, holder_name ASC
                LIMIT ?
                """,
                # R3-P1-24：按入参 limit（每期最多 10 行）控制返回行数并保留完整期次
                [ts_code, eff_date, min(max(limit, 10), 120)],
            ).fetchall():
                top10_rows.append(
                    {
                        "end_date": r[0].isoformat() if r[0] else None,
                        "ann_date": r[1].isoformat() if r[1] else None,
                        "holder_name": r[2],
                        "hold_amount": _clean_num(r[3]),
                        "hold_ratio": _clean_num(r[4]),
                        "hold_float_ratio": _clean_num(r[5]),
                        "hold_change": _clean_num(r[6]),
                        "holder_type": r[7],
                    }
                )

        ht_rows: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/holdertrade"):
            ht_src = leased.read_parquet_sql("symbol_details/holdertrade")
            ht_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {ht_src}"
                ).fetchall()
            }
            b_expr = "begin_date" if "begin_date" in ht_cols else "NULL::DATE"
            c_expr = "close_date" if "close_date" in ht_cols else "NULL::DATE"
            p_expr = "avg_price" if "avg_price" in ht_cols else "NULL::DOUBLE"
            for r in leased.cursor.execute(
                f"""
                SELECT ann_date, holder_name, holder_type, in_de, change_vol, change_ratio, total_share,
                       {b_expr} AS begin_date, {c_expr} AS close_date, {p_expr} AS avg_price
                FROM {ht_src}
                WHERE ts_code = ? AND ann_date <= ?
                ORDER BY ann_date DESC, COALESCE(CAST(holder_name AS VARCHAR), '') ASC, COALESCE(CAST(in_de AS VARCHAR), '') ASC, change_vol DESC NULLS LAST
                LIMIT ?
                """,
                [ts_code, eff_date, min(max(limit, 1), 100)],
            ).fetchall():
                ht_rows.append(
                    {
                        "ann_date": r[0].isoformat() if r[0] else None,
                        "holder_name": r[1],
                        "holder_type": r[2],
                        "in_de": r[3],
                        "change_vol": _clean_num(r[4]),
                        "change_ratio": _clean_num(r[5]),
                        "total_share": _clean_num(r[6]),
                        "begin_date": r[7].isoformat() if r[7] else None,
                        "close_date": r[8].isoformat() if r[8] else None,
                        "avg_price": _clean_num(r[9]),
                    }
                )

        pl_rows: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/pledge"):
            pl_src = leased.read_parquet_sql("symbol_details/pledge")
            for r in leased.cursor.execute(
                f"""
                SELECT end_date, pledge_count, unrest_pledge, rest_pledge, total_share, pledge_ratio
                FROM {pl_src}
                WHERE ts_code = ? AND end_date <= ?
                ORDER BY end_date DESC
                LIMIT ?
                """,
                [ts_code, eff_date, min(max(limit, 1), 60)],
            ).fetchall():
                pl_rows.append(
                    {
                        "end_date": r[0].isoformat() if r[0] else None,
                        "pledge_count": int(r[1]) if r[1] is not None else None,
                        "unrest_pledge": _clean_num(r[2]),
                        "rest_pledge": _clean_num(r[3]),
                        "total_share": _clean_num(r[4]),
                        "pledge_ratio": _clean_num(r[5]),
                        "pit_caveat": "NON_PIT_END_DATE" if is_hist else None,
                    }
                )

        rp_rows: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/repurchase"):
            rp_src = leased.read_parquet_sql("symbol_details/repurchase")
            for r in leased.cursor.execute(
                f"""
                SELECT ann_date, end_date, proc, vol, amount, high_limit, low_limit
                FROM {rp_src}
                WHERE ts_code = ? AND ann_date <= ?
                ORDER BY ann_date DESC, COALESCE(CAST(end_date AS VARCHAR), '') DESC, COALESCE(CAST(proc AS VARCHAR), '') ASC
                LIMIT ?
                """,
                [ts_code, eff_date, min(max(limit, 1), 60)],
            ).fetchall():
                rp_rows.append(
                    {
                        "ann_date": r[0].isoformat() if r[0] else None,
                        "end_date": r[1].isoformat() if r[1] else None,
                        "proc": r[2],
                        "vol": _clean_num(r[3]),
                        "amount": _clean_num(r[4]),
                        "high_limit": _clean_num(r[5]),
                        "low_limit": _clean_num(r[6]),
                    }
                )

        bt_rows: list[dict[str, Any]] = []
        if leased.has_table("symbol_details/block_trade"):
            bt_src = leased.read_parquet_sql("symbol_details/block_trade")
            for r in leased.cursor.execute(
                f"""
                SELECT trade_date, row_seq, price, vol, amount, discount_ratio, buyer, seller
                FROM {bt_src}
                WHERE ts_code = ? AND trade_date <= ?
                ORDER BY trade_date DESC, row_seq ASC
                LIMIT ?
                """,
                [ts_code, eff_date, min(max(limit, 1), 100)],
            ).fetchall():
                bt_rows.append(
                    {
                        "trade_date": r[0].isoformat() if r[0] else None,
                        "row_seq": int(r[1]) if r[1] is not None else 0,
                        "price": _clean_num(r[2]),
                        "vol": _clean_num(r[3]),
                        "amount": _clean_num(r[4]),
                        "discount_ratio": _clean_num(r[5]),
                        "buyer": r[6],
                        "seller": r[7],
                    }
                )

        return build_v2_envelope(
            {
                "ts_code": ts_code,
                "tab": "chips",
                "top10_note": "十大流通股东榜外不等于清仓",
                "pledge_pit_caveat": "NON_PIT_END_DATE" if is_hist else None,
                "holdernumber": hn_rows,
                "top10_floatholders": top10_rows,
                "holdertrade": ht_rows,
                "pledge": pl_rows,
                "repurchase": rp_rows,
                "block_trade": bt_rows,
            },
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=getattr(leased, "schema_contract_version", None),
        )
