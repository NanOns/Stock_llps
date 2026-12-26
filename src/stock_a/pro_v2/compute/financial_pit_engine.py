"""工作项 20–21：三时点多期 PIT 财报面板、年内流量拆季与 TTM、预告/快报、分红分阶段可见、
改造 F-Score 9 分项、SUE（单一利润口径）、Sloan 应计与 FUND_CHANGE 变化发现引擎。

严格遵守：
1. 三时点 PIT 隔离：仅可见 pit_ann_date <= as_of_date 的合并报表（report_type='1'），
   更正绝不改写过去；同日同报告期多条不同数值且无明确修订序时显式标冲突，不靠字符串排序猜次序。
2. 流量拆季与 TTM：Q1 用累计，Q2-Q4 减同年上一期（缺中报严禁把 Q3 累计当单季）；
   资产负债表存量严禁求和。
3. 预告/快报：正基数预告下限 >= 30% 命中高增长；快报用 n_income / yoy_net_profit - 1 重算增速，
   负基数/扭亏单列，零基数不可定义；移除 yoy_dedu_np 主筛依赖；同报告期快报优先。
4. 分红送转：按预案/实施/除权阶段时刻过滤 <= as_of_date，后发实施行严禁提前泄露。
5. F-Score / SUE / Sloan：银行与非银金融按 T 日 PIT 申万 L1 标 NOT_APPLICABLE_FINANCIAL_SECTOR
   （行业不明不默认工业）；SUE 固定单一利润口径（严禁扣非与归母混拼）、8 差全零必置 UNKNOWN；
   Sloan 质量因子方向为负。
"""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

import polars as pl

from stock_a.pro_v2.compute._common import (
    SW_FINANCIAL_L1_CODES,
    safe_float as _safe_float,
    to_decimal as _to_decimal,
)
from stock_a.pro_v2.compute.thresholds import (
    DIV_CANCELLED_KEYWORDS as _DIV_CANCELLED_KEYWORDS,
    F_SCORE_DILUTION_MAX_RATIO,
    FORECAST_UNCERTAIN_KEYWORDS as _FORECAST_UNCERTAIN_KEYWORDS,
    HIGH_GROWTH_YOY_THRESHOLD,
    SUE_MEDIAN_FLOOR_RATIO,
)
from stock_a.pro_v2.compute._common import compare_reports

# 标准会计报告期月日 -> 季度序号
_QUARTER_MONTH_DAY: dict[tuple[int, int], int] = {
    (3, 31): 1,
    (6, 30): 2,
    (9, 30): 3,
    (12, 31): 4,
}
_QUARTER_TO_MD: dict[int, tuple[int, int]] = {
    1: (3, 31),
    2: (6, 30),
    3: (9, 30),
    4: (12, 31),
}

# 分红阶段优先级（仅用于同报告期预案与实施同时可见时的去重）
_DIV_STAGE_PRIORITY: dict[str, int] = {
    "实施": 3,
    "股东大会通过": 2,
    "预案": 1,
}


def _quarter_index(d: date) -> int | None:
    q = _QUARTER_MONTH_DAY.get((d.month, d.day))
    if q is None:
        return None
    return d.year * 4 + (q - 1)


def _index_to_end_date(q_idx: int) -> date:
    year, rem = divmod(q_idx, 4)
    m, day = _QUARTER_TO_MD[rem + 1]
    return date(year, m, day)


def _quarter_num(d: date) -> int | None:
    return _QUARTER_MONTH_DAY.get((d.month, d.day))


def _resolve_pit_ann_date(row: dict[str, Any]) -> date | None:
    """解析财报/公告记录的严格 PIT 可见日（P0-05）。

    - 当原始日期列 f_ann_date 与 ann_date 均有效时，可见日严格取两者较晚者 max(f_ann_date, ann_date)，
      不受旧原层残留的过早 pit_ann_date 污染；
    - 仅单列有效时取该有效原始日期列；
    - 仅当原始日期列均缺失（如已物化的 fundamentals_pit 投影行）时，回退使用 pit_ann_date。
    """
    raw_candidates = [
        val
        for key in ("f_ann_date", "ann_date")
        if isinstance((val := row.get(key)), date)
    ]
    if raw_candidates:
        return max(raw_candidates)
    pit = row.get("pit_ann_date")
    return pit if isinstance(pit, date) else None


@dataclass(frozen=True)
class PitPeriodRecord:
    """单股单个报告期在 as_of_date 下的 PIT 可见记录。"""

    ts_code: str
    end_date: date
    pit_ann_date: date
    update_flag: str | None
    values: dict[str, float | None]
    pit_conflict: bool = False
    pit_conflict_reason: str | None = None


def select_pit_statement_periods(
    df: pl.DataFrame | None,
    *,
    as_of_date: date,
    value_cols: tuple[str, ...],
    require_consolidated: bool = True,
) -> dict[tuple[str, date], PitPeriodRecord]:
    """按 (ts_code, end_date) 提取在 as_of_date 下严格可见的最新报表版本。

    同日同报告期存在多条记录时：
    - 若存在唯一 update_flag == '1' 且其余均为 '0'，选修订版 '1'；
    - 若所有候选在 value_cols 上完全一致（误差 <= 1e-12），无实质冲突；
    - 否则标记 pit_conflict=True，严禁靠字符串排序或输入顺序猜测。
    """
    if df is None or df.is_empty():
        return {}

    rows = df.to_dicts()
    grouped: dict[tuple[str, date], list[dict[str, Any]]] = {}
    for row in rows:
        ts_code = row.get("ts_code")
        end_dt = row.get("end_date")
        if not ts_code or not isinstance(end_dt, date):
            continue
        if require_consolidated and "report_type" in row:
            rt = row.get("report_type")
            if rt is not None and str(rt).strip() not in ("", "1"):
                continue
        pit_dt = _resolve_pit_ann_date(row)
        if pit_dt is None or pit_dt > as_of_date:
            continue
        grouped.setdefault((str(ts_code), end_dt), []).append({**row, "_pit": pit_dt})

    result: dict[tuple[str, date], PitPeriodRecord] = {}
    for (ts_code, end_dt), candidates in grouped.items():
        max_pit = max(c["_pit"] for c in candidates)
        latest = [c for c in candidates if c["_pit"] == max_pit]
        chosen, conflict, reason = _resolve_same_day_candidates(latest, value_cols)
        vals = {col: _safe_float(chosen.get(col)) for col in value_cols}
        uf = chosen.get("update_flag")
        uf_str = str(uf).strip() if uf is not None and str(uf).strip() != "" else None
        result[(ts_code, end_dt)] = PitPeriodRecord(
            ts_code=ts_code,
            end_date=end_dt,
            pit_ann_date=max_pit,
            update_flag=uf_str,
            values=vals,
            pit_conflict=conflict,
            pit_conflict_reason=reason,
        )
    return result


def _values_equal(
    a: dict[str, Any], b: dict[str, Any], value_cols: tuple[str, ...]
) -> bool:
    for col in value_cols:
        va = _safe_float(a.get(col))
        vb = _safe_float(b.get(col))
        if va is None and vb is None:
            continue
        if va is None or vb is None:
            return False
        if abs(va - vb) > 1e-12 * max(1.0, abs(va), abs(vb)):
            return False
    return True


def _resolve_same_day_candidates(
    latest: list[dict[str, Any]], value_cols: tuple[str, ...]
) -> tuple[dict[str, Any], bool, str | None]:
    if len(latest) == 1:
        return latest[0], False, None

    # 若全部候选在关键数值列完全一致，则无实质冲突
    first = latest[0]
    if all(_values_equal(first, other, value_cols) for other in latest[1:]):
        return first, False, None

    # 仅在明确存在唯一修订版 ('1') 且其余全为初版 ('0') 时采用修订版
    flags = [
        str(r.get("update_flag")).strip()
        if r.get("update_flag") is not None and str(r.get("update_flag")).strip() != ""
        else None
        for r in latest
    ]
    ones = [r for r, f in zip(latest, flags, strict=True) if f == "1"]
    zeros = [r for r, f in zip(latest, flags, strict=True) if f == "0"]
    if len(ones) == 1 and len(ones) + len(zeros) == len(latest):
        return ones[0], False, None

    # 其余多条数值不等均判定为同日冲突（不靠顺序或字符串排序盲猜）
    return (
        first,
        True,
        f"SAME_DAY_CONFLICT(count={len(latest)},flags={flags})",
    )


def compute_quarterly_series(
    periods: dict[date, PitPeriodRecord],
    field: str,
) -> dict[date, float | None]:
    """将年内累计流量拆分为严格单季值。

    - Q1 = 累计值
    - Q2 = Q2 累计 - 同年 Q1 累计
    - Q3 = Q3 累计 - 同年 Q2 累计（缺中报 Q2 绝不把 Q3 累计当单季）
    - Q4 = Q4 累计 - 同年 Q3 累计
    - 任一所需报告期缺失或 pit_conflict=True，则该单季为 None。
    """
    out: dict[date, float | None] = {}
    for end_dt, rec in periods.items():
        q = _quarter_num(end_dt)
        if q is None or rec.pit_conflict:
            out[end_dt] = None
            continue
        cur_val = rec.values.get(field)
        if cur_val is None:
            out[end_dt] = None
            continue
        if q == 1:
            out[end_dt] = cur_val
            continue
        pm, pd_day = _QUARTER_TO_MD[q - 1]
        prev_dt = date(end_dt.year, pm, pd_day)
        prev_rec = periods.get(prev_dt)
        if prev_rec is None or prev_rec.pit_conflict:
            out[end_dt] = None
            continue
        prev_val = prev_rec.values.get(field)
        if prev_val is None:
            out[end_dt] = None
            continue
        out[end_dt] = cur_val - prev_val
    return out


def compute_ttm_value(
    periods: dict[date, PitPeriodRecord],
    quarterly: dict[date, float | None],
    end_dt: date,
    field: str,
) -> float | None:
    """计算指定报告期的严格 TTM 流量值。

    优先路径 A：4 个连续已知单季之和（t, t-1, t-2, t-3）。
    备用路径 B：Q4 直接取当年 Q4 累计；Q1/Q2/Q3 取 cum(t) + cum(prev_Q4) - cum(prev_same_q)。
    """
    q_idx = _quarter_index(end_dt)
    if q_idx is None:
        return None
    rec = periods.get(end_dt)
    if rec is None or rec.pit_conflict:
        return None

    # 路径 A：4 个连续单季之和
    q_vals = [quarterly.get(_index_to_end_date(q_idx - k)) for k in range(4)]
    if all(v is not None for v in q_vals):
        return float(sum(v for v in q_vals if v is not None))

    # 路径 B：同口径累计差
    q = _quarter_num(end_dt)
    cur_cum = rec.values.get(field)
    if cur_cum is None:
        return None
    if q == 4:
        return cur_cum
    prev_q4_dt = date(end_dt.year - 1, 12, 31)
    prev_same_dt = date(end_dt.year - 1, end_dt.month, end_dt.day)
    prev_q4 = periods.get(prev_q4_dt)
    prev_same = periods.get(prev_same_dt)
    if (
        prev_q4 is None
        or prev_same is None
        or prev_q4.pit_conflict
        or prev_same.pit_conflict
    ):
        return None
    v_q4 = prev_q4.values.get(field)
    v_same = prev_same.values.get(field)
    if v_q4 is None or v_same is None:
        return None
    return cur_cum + v_q4 - v_same


def _coerce_opt_date(val: Any) -> date | None:
    """将 date 对象或 YYYYMMDD/YYYY-MM-DD 字符串安全转为 date（兼容存量 raw/ 字符串列）。"""
    if isinstance(val, date):
        return val
    if val is None:
        return None
    text = str(val).strip()
    if not text:
        return None
    if len(text) == 8 and text.isdigit():
        try:
            return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
        except ValueError:
            return None
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        try:
            return date.fromisoformat(text)
        except ValueError:
            return None
    return None


def filter_pit_dividends(
    dividend_df: pl.DataFrame | None,
    *,
    as_of_date: date,
) -> list[dict[str, Any]]:
    """分红送转分阶段严格 PIT 可见过滤。

    阶段可见规则：
    - 预案可见：ann_date <= as_of_date
    - 实施公告可见：imp_ann_date <= as_of_date（若为实施行且 imp_ann_date > as_of_date，严禁泄露）
    - 除权生效可见：ex_date <= as_of_date 才标 ex_effective=True
    - 四日交割字段（record_date/ex_date/pay_date/div_listdate）：已披露实施行保留实施公告日程，
      非实施行严格脱敏未来日期（仅保留 <= as_of_date）。
    - 同报告期同股若同时可见预案与实施，优先保留实施阶段防重复；不同 ex_date 的独立多次实施并存。
    """
    if dividend_df is None or dividend_df.is_empty():
        return []

    visible: list[dict[str, Any]] = []
    for row in dividend_df.to_dicts():
        ts_code = row.get("ts_code")
        if not ts_code:
            continue
        ann_dt = _coerce_opt_date(row.get("ann_date"))
        imp_dt = _coerce_opt_date(row.get("imp_ann_date"))
        rec_dt = _coerce_opt_date(row.get("record_date"))
        ex_dt = _coerce_opt_date(row.get("ex_date"))
        pay_dt = _coerce_opt_date(row.get("pay_date"))
        list_dt = _coerce_opt_date(row.get("div_listdate"))
        end_dt = _coerce_opt_date(row.get("end_date"))
        div_proc = str(row.get("div_proc") or "").strip()

        is_cancelled = any(k in div_proc for k in _DIV_CANCELLED_KEYWORDS)
        # 判断当前行在 as_of_date 是否已披露（P2-14：实施行严禁缺 imp_ann_date 时回退 ann_date 导致未来泄露）
        if div_proc == "实施":
            if isinstance(imp_dt, date):
                if imp_dt > as_of_date:
                    continue
            elif isinstance(ex_dt, date):
                # 缺 imp_ann_date 时仅当客观已除权生效（ex_date <= as_of_date）才滞后可见
                if ex_dt > as_of_date:
                    continue
            else:
                continue
        else:
            if not isinstance(ann_dt, date) or ann_dt > as_of_date:
                continue

        # 未来阶段字段脱敏（防预案行携带未来实施日/除权日/派息日/上市日泄露）
        vis_imp_dt = (
            imp_dt if isinstance(imp_dt, date) and imp_dt <= as_of_date else None
        )
        vis_ex_dt = ex_dt if isinstance(ex_dt, date) and ex_dt <= as_of_date else None
        if div_proc == "实施":
            vis_rec_dt = rec_dt
            vis_pay_dt = pay_dt
            vis_list_dt = list_dt
        else:
            vis_rec_dt = (
                rec_dt if isinstance(rec_dt, date) and rec_dt <= as_of_date else None
            )
            vis_pay_dt = (
                pay_dt if isinstance(pay_dt, date) and pay_dt <= as_of_date else None
            )
            vis_list_dt = (
                list_dt if isinstance(list_dt, date) and list_dt <= as_of_date else None
            )

        visible.append(
            {
                "ts_code": str(ts_code),
                "end_date": end_dt if isinstance(end_dt, date) else None,
                "ann_date": ann_dt if isinstance(ann_dt, date) else None,
                "imp_ann_date": vis_imp_dt,
                "record_date": vis_rec_dt,
                "ex_date": vis_ex_dt,
                "pay_date": vis_pay_dt,
                "div_listdate": vis_list_dt,
                "div_proc": div_proc,
                "is_cancelled": is_cancelled,
                "ex_effective": vis_ex_dt is not None and not is_cancelled,
                "stk_div": _safe_float(row.get("stk_div")),
                "cash_div_tax": _safe_float(row.get("cash_div_tax")),
                "_stage_prio": _DIV_STAGE_PRIORITY.get(div_proc, 0),
            }
        )

    # 同 (ts_code, end_date) 去重：若有已实施行，压掉同报告期未带独立 ex_date 的旧预案行
    by_key: dict[tuple[str, date | None], list[dict[str, Any]]] = {}
    for item in visible:
        by_key.setdefault((item["ts_code"], item["end_date"]), []).append(item)

    deduped: list[dict[str, Any]] = []
    for _, items in by_key.items():
        has_impl = any(it["div_proc"] == "实施" for it in items)
        if has_impl:
            impl_items = [it for it in items if it["div_proc"] == "实施"]
            # 按 ex_date 去重，保留不同除权日的多次实施
            seen_ex: dict[date | None, dict[str, Any]] = {}
            for it in impl_items:
                prev = seen_ex.get(it["ex_date"])
                if prev is None or (
                    it["imp_ann_date"] is not None
                    and (
                        prev["imp_ann_date"] is None
                        or it["imp_ann_date"] > prev["imp_ann_date"]
                    )
                ):
                    seen_ex[it["ex_date"]] = it
            deduped.extend(seen_ex.values())
        else:
            # 尚无实施行，取优先级最高、公告日最新的记录
            best = max(
                items,
                key=lambda x: (
                    x["_stage_prio"],
                    x["ann_date"] or date(1900, 1, 1),
                ),
            )
            deduped.append(best)

    for it in deduped:
        it.pop("_stage_prio", None)
    deduped.sort(
        key=lambda x: (
            x["ts_code"],
            x["end_date"] or date(1900, 1, 1),
            x["ann_date"] or date(1900, 1, 1),
        ),
        reverse=True,
    )
    return deduped


def build_dividend_history_projection(
    dividend_df: pl.DataFrame | None,
    *,
    as_of_date: date,
) -> list[dict[str, Any]]:
    """构建 symbol_details/dividend 全历史分阶段事件投影（P0-20 + P2-14）。

    与 filter_pit_dividends 的核心区别：
    - 保留截至 as_of_date 已披露的**全部阶段历史事件**（预案 / 股东大会通过 / 实施 / 取消等），
      严禁在物化期用后发实施行压平删掉早期预案或股东大会通过行；
    - 实施行严禁在缺 imp_ann_date 时回退 ann_date；
    - 已披露实施行保留原始 ex_date 供到达除权日后动态生效，查询端再按请求日 T 经 filter_pit_dividends
      动态压平与脱敏未来 ex_date。
    """
    if dividend_df is None or dividend_df.is_empty():
        return []

    by_pk: dict[tuple[str, date, date, str, date | None], dict[str, Any]] = {}
    for row in dividend_df.to_dicts():
        ts_code = str(row.get("ts_code") or "").strip()
        end_dt = _coerce_opt_date(row.get("end_date"))
        ann_dt = _coerce_opt_date(row.get("ann_date"))
        imp_dt = _coerce_opt_date(row.get("imp_ann_date"))
        rec_dt = _coerce_opt_date(row.get("record_date"))
        ex_dt = _coerce_opt_date(row.get("ex_date"))
        pay_dt = _coerce_opt_date(row.get("pay_date"))
        list_dt = _coerce_opt_date(row.get("div_listdate"))
        div_proc = str(row.get("div_proc") or "").strip()
        if not ts_code or not isinstance(end_dt, date):
            continue

        if div_proc == "实施":
            if isinstance(imp_dt, date):
                if imp_dt > as_of_date:
                    continue
            elif isinstance(ex_dt, date):
                if ex_dt > as_of_date:
                    continue
            else:
                continue
            eff_ann = (
                ann_dt
                if isinstance(ann_dt, date)
                else (imp_dt if isinstance(imp_dt, date) else ex_dt)
            )
            store_imp = imp_dt if isinstance(imp_dt, date) else None
            # 已披露实施行保留实施公告公开的四日交割日程供到达对应日程日动态生效
            store_rec = rec_dt if isinstance(rec_dt, date) else None
            store_ex = ex_dt if isinstance(ex_dt, date) else None
            store_pay = pay_dt if isinstance(pay_dt, date) else None
            store_list = list_dt if isinstance(list_dt, date) else None
        else:
            if not isinstance(ann_dt, date) or ann_dt > as_of_date:
                continue
            eff_ann = ann_dt
            # 非实施行（如预案/股东大会通过）严禁偷带未来实施公告日或未来交割日程
            store_imp = (
                imp_dt if isinstance(imp_dt, date) and imp_dt <= as_of_date else None
            )
            store_rec = (
                rec_dt if isinstance(rec_dt, date) and rec_dt <= as_of_date else None
            )
            store_ex = (
                ex_dt if isinstance(ex_dt, date) and ex_dt <= as_of_date else None
            )
            store_pay = (
                pay_dt if isinstance(pay_dt, date) and pay_dt <= as_of_date else None
            )
            store_list = (
                list_dt if isinstance(list_dt, date) and list_dt <= as_of_date else None
            )

        if not isinstance(eff_ann, date):
            continue
        # P1-B：主键纳入 ex_date，完整保留同报告期同公告日不同除权日的多次独立实施
        pk = (ts_code, end_dt, eff_ann, div_proc, store_ex)
        cand = {
            "ts_code": ts_code,
            "end_date": end_dt,
            "ann_date": eff_ann,
            "imp_ann_date": store_imp,
            "record_date": store_rec,
            "ex_date": store_ex,
            "pay_date": store_pay,
            "div_listdate": store_list,
            "div_proc": div_proc,
            "stk_div": _safe_float(row.get("stk_div")),
            "cash_div_tax": _safe_float(row.get("cash_div_tax")),
        }
        prev = by_pk.get(pk)
        if prev is None:
            by_pk[pk] = cand
        else:
            prev_rank = prev["imp_ann_date"] or date(1900, 1, 1)
            cand_rank = cand["imp_ann_date"] or date(1900, 1, 1)
            if cand_rank >= prev_rank:
                by_pk[pk] = cand

    out = list(by_pk.values())
    out.sort(
        key=lambda x: (
            x["ts_code"],
            x["end_date"],
            x["ann_date"],
            x["div_proc"],
            x["ex_date"] or date(1900, 1, 1),
        ),
        reverse=True,
    )
    return out


def compute_split_adjustment_factor_decimal(
    pit_dividends: list[dict[str, Any]],
    *,
    ts_code: str,
    start_date_excl: date,
    end_date_incl: date,
    as_of_date: date,
    dividend_data_available: bool = True,
) -> tuple[Decimal | None, bool, str]:
    """用 Decimal 精确连乘送转还原系数（R2-P2-14，消除 float 连乘 1.0*1.2*1.5*1.005 边界误杀）。"""
    if not dividend_data_available:
        return None, False, "DIVIDEND_SOURCE_UNAVAILABLE"

    factor = Decimal("1")
    applied_count = 0
    for row in pit_dividends:
        if row.get("ts_code") != ts_code:
            continue
        if row.get("is_cancelled") or row.get("div_proc") != "实施":
            continue
        ex_dt = row.get("ex_date")
        if not isinstance(ex_dt, date):
            continue
        if ex_dt <= as_of_date and start_date_excl < ex_dt <= end_date_incl:
            stk_div = row.get("stk_div")
            if stk_div is None:
                return None, False, f"MISSING_STK_DIV_ON_{ex_dt.isoformat()}"
            stk_div_dec = _to_decimal(stk_div)
            if stk_div_dec is None or stk_div_dec < 0:
                return None, False, f"INVALID_NEG_STK_DIV_ON_{ex_dt.isoformat()}"
            if stk_div_dec > 0:
                factor *= Decimal("1") + stk_div_dec
                applied_count += 1
    note = f"APPLIED_{applied_count}_SPLITS" if applied_count > 0 else "NO_SPLIT"
    return factor, True, note


def compute_split_adjustment_factor(
    pit_dividends: list[dict[str, Any]],
    *,
    ts_code: str,
    start_date_excl: date,
    end_date_incl: date,
    as_of_date: date,
    dividend_data_available: bool = True,
) -> tuple[float | None, bool, str]:
    """计算区间 (start_date_excl, end_date_incl] 内已实施且 ex_date <= as_of_date 的送转还原系数。

    - 若分红数据源不可用或区间内有实施记录缺 stk_div，返回 (None, False, reason)
    """
    dec_factor, ok, note = compute_split_adjustment_factor_decimal(
        pit_dividends,
        ts_code=ts_code,
        start_date_excl=start_date_excl,
        end_date_incl=end_date_incl,
        as_of_date=as_of_date,
        dividend_data_available=dividend_data_available,
    )
    if not ok or dec_factor is None:
        return None, ok, note
    return float(dec_factor), True, note


def _build_forecast_record(
    ts_code: str,
    end_dt: date,
    pit_dt: date,
    day_rows: list[dict[str, Any]],
    *,
    high_growth_threshold: float,
) -> dict[str, Any]:
    """将单股单报告期单公告日的预告候选行归约为一条标准化记录。"""
    chosen, conflict, _ = _resolve_same_day_candidates(
        day_rows,
        ("p_change_min", "p_change_max", "net_profit_min", "last_parent_net"),
    )
    fc_type = str(chosen.get("type") or chosen.get("forecast_type") or "").strip()
    p_min = _safe_float(chosen.get("p_change_min"))
    p_max = _safe_float(chosen.get("p_change_max"))
    np_min = _safe_float(chosen.get("net_profit_min"))
    last_np = _safe_float(chosen.get("last_parent_net"))

    is_uncertain = any(k in fc_type for k in _FORECAST_UNCERTAIN_KEYWORDS)
    is_turnaround = False
    recomputed_yoy: float | None = None
    is_high_growth = False
    basis_status = "OK"

    if conflict:
        basis_status = "SAME_DAY_CONFLICT"
    elif is_uncertain:
        basis_status = "UNCERTAIN_OR_WITHDRAWN"
    elif last_np is not None and last_np < 0:
        basis_status = "NEGATIVE_BASE"
        if fc_type == "扭亏" or (np_min is not None and np_min > 0):
            is_turnaround = True
    elif last_np is not None and last_np == 0:
        # P1-03：零基数正利润不属于负→正的扭亏，同比不可定义
        basis_status = "ZERO_BASE"
        is_turnaround = False
        is_high_growth = False
    elif last_np is None:
        # P1-03：未知基数绝不进入正基数高增长分支
        if fc_type == "扭亏":
            is_turnaround = True
            basis_status = "TURNAROUND_DECLARED"
        else:
            basis_status = "UNKNOWN_BASE"
            is_high_growth = False
    else:
        # 严格已证实正基数（last_np > 0）才允许判定 >= high_growth_threshold
        if fc_type == "扭亏":
            is_turnaround = True
            basis_status = "TURNAROUND_DECLARED"
        else:
            if p_min is not None:
                recomputed_yoy = p_min
            elif np_min is not None:
                recomputed_yoy = np_min / last_np - 1.0
            if recomputed_yoy is not None:
                is_high_growth = recomputed_yoy >= high_growth_threshold
            else:
                basis_status = "MISSING_GROWTH_LOWER_BOUND"

    return {
        "ts_code": ts_code,
        "source_kind": "FORECAST",
        "end_date": end_dt,
        "pit_ann_date": pit_dt,
        "forecast_type": fc_type,
        "p_change_min": p_min,
        "p_change_max": p_max,
        "revenue": None,
        "n_income": np_min,
        "prior_net_profit": last_np,
        "recomputed_yoy": recomputed_yoy,
        "is_turnaround": is_turnaround,
        "is_high_growth": is_high_growth,
        "basis_status": basis_status,
        "dedu_status": "NOT_APPLICABLE",
    }


def _build_express_record(
    ts_code: str,
    end_dt: date,
    pit_dt: date,
    day_rows: list[dict[str, Any]],
    *,
    high_growth_threshold: float,
) -> dict[str, Any]:
    """将单股单报告期单公告日的快报候选行归约为一条标准化记录。"""
    chosen, conflict, _ = _resolve_same_day_candidates(
        day_rows, ("revenue", "n_income", "yoy_net_profit")
    )
    rev = _safe_float(chosen.get("revenue"))
    n_inc = _safe_float(chosen.get("n_income"))
    # Tushare express.yoy_net_profit 为上年同期净利润金额（元）
    prior_np = _safe_float(chosen.get("yoy_net_profit"))
    dedu_val = _safe_float(chosen.get("yoy_dedu_np"))

    is_turnaround = False
    recomputed_yoy = None
    is_high_growth = False
    basis_status = "OK"

    if conflict:
        basis_status = "SAME_DAY_CONFLICT"
    elif prior_np is None or n_inc is None:
        basis_status = "MISSING_PROFIT_OR_BASE"
    elif prior_np == 0:
        basis_status = "ZERO_BASE"
        is_turnaround = False
        is_high_growth = False
    elif prior_np < 0:
        basis_status = "NEGATIVE_BASE"
        if n_inc > 0:
            is_turnaround = True
    else:
        recomputed_yoy = n_inc / prior_np - 1.0
        is_high_growth = recomputed_yoy >= high_growth_threshold

    return {
        "ts_code": ts_code,
        "source_kind": "EXPRESS",
        "end_date": end_dt,
        "pit_ann_date": pit_dt,
        "forecast_type": "业绩快报",
        "p_change_min": recomputed_yoy,
        "p_change_max": recomputed_yoy,
        "revenue": rev,
        "n_income": n_inc,
        "prior_net_profit": prior_np,
        "recomputed_yoy": recomputed_yoy,
        "is_turnaround": is_turnaround,
        "is_high_growth": is_high_growth,
        "basis_status": basis_status,
        "dedu_status": "AVAILABLE" if dedu_val is not None else "NOT_PROVIDED",
    }


def build_forecast_express_history_panel(
    forecast_df: pl.DataFrame | None,
    express_df: pl.DataFrame | None,
    *,
    as_of_date: date,
    high_growth_threshold: float = HIGH_GROWTH_YOY_THRESHOLD,
) -> list[dict[str, Any]]:
    """构建 symbol_details/forecast_express 全历史修订事件表（P0-20 零压平、零未来快报泄露）。

    - 保留截至 as_of_date 的全部 (ts_code, source_kind, end_date, pit_ann_date) 历史版本；
    - 不在物化期写死 is_preferred_for_summary（统一置 None），交由查询端按请求日 T 动态裁决。
    """
    records: list[dict[str, Any]] = []

    if forecast_df is not None and not forecast_df.is_empty():
        by_fc_day: dict[tuple[str, date, date], list[dict[str, Any]]] = {}
        for row in forecast_df.to_dicts():
            ts_code = row.get("ts_code")
            end_dt = row.get("end_date")
            pit_dt = _resolve_pit_ann_date(row)
            if (
                not ts_code
                or not isinstance(end_dt, date)
                or pit_dt is None
                or pit_dt > as_of_date
            ):
                continue
            by_fc_day.setdefault((str(ts_code), end_dt, pit_dt), []).append(row)
        for (ts_code, end_dt, pit_dt), day_rows in by_fc_day.items():
            rec = _build_forecast_record(
                ts_code,
                end_dt,
                pit_dt,
                day_rows,
                high_growth_threshold=high_growth_threshold,
            )
            rec["is_preferred_for_summary"] = None
            records.append(rec)

    if express_df is not None and not express_df.is_empty():
        by_ex_day: dict[tuple[str, date, date], list[dict[str, Any]]] = {}
        for row in express_df.to_dicts():
            ts_code = row.get("ts_code")
            end_dt = row.get("end_date")
            pit_dt = _resolve_pit_ann_date(row)
            if (
                not ts_code
                or not isinstance(end_dt, date)
                or pit_dt is None
                or pit_dt > as_of_date
            ):
                continue
            by_ex_day.setdefault((str(ts_code), end_dt, pit_dt), []).append(row)
        for (ts_code, end_dt, pit_dt), day_rows in by_ex_day.items():
            rec = _build_express_record(
                ts_code,
                end_dt,
                pit_dt,
                day_rows,
                high_growth_threshold=high_growth_threshold,
            )
            rec["is_preferred_for_summary"] = None
            records.append(rec)

    records.sort(
        key=lambda x: (
            x["pit_ann_date"],
            1 if x["source_kind"] == "EXPRESS" else 0,
            x["ts_code"],
            x["end_date"],
        ),
        reverse=True,
    )
    return records


def build_forecast_express_panel(
    forecast_df: pl.DataFrame | None,
    express_df: pl.DataFrame | None,
    *,
    as_of_date: date,
    high_growth_threshold: float = HIGH_GROWTH_YOY_THRESHOLD,
) -> list[dict[str, Any]]:
    """构建严格 PIT 预告与快报单日切片视图（同公司同报告期快报优先，移除 yoy_dedu_np 依赖）。

    规则：
    - 正基数预告：区间下限 p_change_min >= 0.30 命中高增长（0.29..0.50 不命中，0.30..0.50 恰命中）；
    - 快报：yoy_net_profit 为上年净利金额（元），可比正基数重算 n_income / yoy_net_profit - 1；
    - 负基数转正单列 is_turnaround=True，不给误导性负基数增速；零基数 recomputed_yoy=None；
    - 同 (ts_code, end_date) 同时可见预告与快报时，输出明细并标 is_preferred_for_summary（快报优先）。
    """
    records: list[dict[str, Any]] = []

    if forecast_df is not None and not forecast_df.is_empty():
        # 按 (ts_code, end_date) 仅保留在 as_of_date 可见的最新预告
        by_fc: dict[tuple[str, date], list[dict[str, Any]]] = {}
        for row in forecast_df.to_dicts():
            ts_code = row.get("ts_code")
            end_dt = row.get("end_date")
            pit_dt = _resolve_pit_ann_date(row)
            if (
                not ts_code
                or not isinstance(end_dt, date)
                or pit_dt is None
                or pit_dt > as_of_date
            ):
                continue
            by_fc.setdefault((str(ts_code), end_dt), []).append({**row, "_pit": pit_dt})

        for (ts_code, end_dt), cands in by_fc.items():
            latest_pit = max(c["_pit"] for c in cands)
            latest_rows = [c for c in cands if c["_pit"] == latest_pit]
            records.append(
                _build_forecast_record(
                    ts_code,
                    end_dt,
                    latest_pit,
                    latest_rows,
                    high_growth_threshold=high_growth_threshold,
                )
            )

    if express_df is not None and not express_df.is_empty():
        by_ex: dict[tuple[str, date], list[dict[str, Any]]] = {}
        for row in express_df.to_dicts():
            ts_code = row.get("ts_code")
            end_dt = row.get("end_date")
            pit_dt = _resolve_pit_ann_date(row)
            if (
                not ts_code
                or not isinstance(end_dt, date)
                or pit_dt is None
                or pit_dt > as_of_date
            ):
                continue
            by_ex.setdefault((str(ts_code), end_dt), []).append({**row, "_pit": pit_dt})

        for (ts_code, end_dt), cands in by_ex.items():
            latest_pit = max(c["_pit"] for c in cands)
            latest_rows = [c for c in cands if c["_pit"] == latest_pit]
            records.append(
                _build_express_record(
                    ts_code,
                    end_dt,
                    latest_pit,
                    latest_rows,
                    high_growth_threshold=high_growth_threshold,
                )
            )

    # 标记同公司同报告期「快报优先」标志，防止首页清单重复计股
    express_keys = {
        (r["ts_code"], r["end_date"]) for r in records if r["source_kind"] == "EXPRESS"
    }
    for r in records:
        if r["source_kind"] == "EXPRESS":
            r["is_preferred_for_summary"] = True
        else:
            r["is_preferred_for_summary"] = (
                r["ts_code"],
                r["end_date"],
            ) not in express_keys

    records.sort(
        key=lambda x: (
            x["pit_ann_date"],
            1 if x["source_kind"] == "EXPRESS" else 0,
            x["ts_code"],
        ),
        reverse=True,
    )
    return records


F_SCORE_ITEM_KEYS: tuple[str, ...] = (
    "roa_positive",
    "cfo_positive",
    "delta_roa_positive",
    "cfo_gt_net_income",
    "delta_leverage_down",
    "delta_current_ratio_up",
    "no_equity_dilution",
    "delta_gross_margin_up",
    "delta_asset_turnover_up",
)


def encode_f_score_masks(f_res: dict[str, Any] | None) -> tuple[int, int]:
    """将 compute_f_score_for_symbol 返回的 9 分项编码为 (pass_mask, valid_mask)（bit 0..8）。"""
    if not f_res:
        return 0, 0
    items = f_res.get("items") or []
    by_key = {str(it.get("key") or ""): it.get("passed") for it in items}
    pass_mask = 0
    valid_mask = 0
    for idx, key in enumerate(F_SCORE_ITEM_KEYS):
        passed = by_key.get(key)
        if passed is True:
            bit = 1 << idx
            pass_mask |= bit
            valid_mask |= bit
        elif passed is False:
            valid_mask |= 1 << idx
    return pass_mask, valid_mask


def compute_f_score_for_symbol(
    *,
    ts_code: str,
    as_of_date: date,
    sw_l1_code: str | None,
    income_periods: dict[date, PitPeriodRecord],
    bs_periods: dict[date, PitPeriodRecord],
    cf_periods: dict[date, PitPeriodRecord],
    fi_periods: dict[date, PitPeriodRecord],
    pit_dividends: list[dict[str, Any]],
    dividend_data_available: bool = True,
) -> dict[str, Any]:
    """计算改造 F-Score 9 分项及总分（银行/非银金融排除；行业不明不默认工业；缺任一项总分置 None）。"""
    if sw_l1_code is None or str(sw_l1_code).strip() == "":
        return {
            "ts_code": ts_code,
            "status": "UNKNOWN_INDUSTRY",
            "f_score": None,
            "report_end_date": None,
            "items": [],
            "reason": "PIT 申万一级行业不明，严禁默认按工业企业计算 F-Score",
        }
    if str(sw_l1_code).strip() in SW_FINANCIAL_L1_CODES:
        return {
            "ts_code": ts_code,
            "status": "NOT_APPLICABLE_FINANCIAL_SECTOR",
            "f_score": None,
            "report_end_date": None,
            "items": [],
            "reason": f"申万一级行业 {sw_l1_code} 属银行/非银金融，不适用工业 F-Score",
        }

    # R2-P1-15：若三表并集中最新标准报告期存在 pit_conflict=True，严禁静默回退到过期上一季
    all_std_dates = sorted(
        (
            d
            for d in (set(income_periods) | set(bs_periods) | set(cf_periods))
            if _quarter_num(d) is not None
        ),
        reverse=True,
    )
    if all_std_dates:
        latest_std = all_std_dates[0]
        if any(
            (latest_std in tbl and tbl[latest_std].pit_conflict)
            for tbl in (income_periods, bs_periods, cf_periods)
        ):
            return {
                "ts_code": ts_code,
                "status": "CONFLICT",
                "f_score": None,
                "report_end_date": latest_std,
                "items": [],
                "reason": f"最新报告期 {latest_std.isoformat()} 存在同日财报数值冲突(pit_conflict=True)，禁止静默回退至过期上季",
            }

    # 寻找最新三表均已可见且无冲突的标准报告期
    common_dates = sorted(
        (
            d
            for d in set(income_periods) & set(bs_periods) & set(cf_periods)
            if _quarter_num(d) is not None
            and not income_periods[d].pit_conflict
            and not bs_periods[d].pit_conflict
            and not cf_periods[d].pit_conflict
        ),
        reverse=True,
    )
    if not common_dates:
        return {
            "ts_code": ts_code,
            "status": "NO_COMPLETE_REPORT",
            "f_score": None,
            "report_end_date": None,
            "items": [],
            "reason": "当前观测日尚无三表齐备且无冲突的合并报表",
        }

    t_end = common_dates[0]
    t_prev_y = date(t_end.year - 1, t_end.month, t_end.day)
    t_prev_2y = date(t_end.year - 2, t_end.month, t_end.day)

    inc_np_q = compute_quarterly_series(income_periods, "n_income_attr_p")
    inc_rev_q = compute_quarterly_series(income_periods, "revenue")
    inc_cost_q = compute_quarterly_series(income_periods, "oper_cost")
    cf_act_q = compute_quarterly_series(cf_periods, "n_cashflow_act")

    def _avg_assets(end_d: date) -> float | None:
        prev_d = date(end_d.year - 1, end_d.month, end_d.day)
        r_cur = bs_periods.get(end_d)
        r_prev = bs_periods.get(prev_d)
        if r_cur is None or r_prev is None or r_cur.pit_conflict or r_prev.pit_conflict:
            return None
        a_cur = r_cur.values.get("total_assets")
        a_prev = r_prev.values.get("total_assets")
        if a_cur is None or a_prev is None or a_cur <= 0 or a_prev <= 0:
            return None
        return 0.5 * (a_cur + a_prev)

    def _debt_ratio(end_d: date) -> float | None:
        r = bs_periods.get(end_d)
        if r is None or r.pit_conflict:
            return None
        liab = r.values.get("total_liab")
        assets = r.values.get("total_assets")
        if liab is None or assets is None or assets <= 0:
            return None
        return liab / assets

    def _current_ratio(end_d: date) -> float | None:
        r = bs_periods.get(end_d)
        if r is None or r.pit_conflict:
            return None
        ca = r.values.get("total_cur_assets")
        cl = r.values.get("total_cur_liab")
        if ca is None or cl is None or cl <= 0:
            return None
        return ca / cl

    def _gross_margin_ttm_only(end_d: date) -> float | None:
        rev_ttm = compute_ttm_value(income_periods, inc_rev_q, end_d, "revenue")
        cost_ttm = compute_ttm_value(income_periods, inc_cost_q, end_d, "oper_cost")
        if rev_ttm is not None and rev_ttm > 0 and cost_ttm is not None:
            return (rev_ttm - cost_ttm) / rev_ttm
        return None

    def _gross_margin_ytd(end_d: date) -> float | None:
        fi = fi_periods.get(end_d)
        if fi is not None and not fi.pit_conflict:
            return fi.values.get("grossprofit_margin")
        return None

    np_ttm_t = compute_ttm_value(income_periods, inc_np_q, t_end, "n_income_attr_p")
    np_ttm_prev = compute_ttm_value(
        income_periods, inc_np_q, t_prev_y, "n_income_attr_p"
    )
    cfo_ttm_t = compute_ttm_value(cf_periods, cf_act_q, t_end, "n_cashflow_act")
    rev_ttm_t = compute_ttm_value(income_periods, inc_rev_q, t_end, "revenue")
    rev_ttm_prev = compute_ttm_value(income_periods, inc_rev_q, t_prev_y, "revenue")
    avg_a_t = _avg_assets(t_end)
    avg_a_prev = _avg_assets(t_prev_y)

    roa_t = (
        (np_ttm_t / avg_a_t) if (np_ttm_t is not None and avg_a_t is not None) else None
    )
    roa_prev = (
        (np_ttm_prev / avg_a_prev)
        if (np_ttm_prev is not None and avg_a_prev is not None)
        else None
    )

    items: list[dict[str, Any]] = []

    # 1. ROA_TTM > 0
    items.append(
        {
            "key": "roa_positive",
            "label": "ROA_TTM > 0",
            "passed": (roa_t > 0.0) if roa_t is not None else None,
            "value": roa_t,
            "prev_value": None,
            "reason": "平均总资产非正或 TTM 归母净利缺失" if roa_t is None else "OK",
        }
    )

    # 2. CFO_TTM > 0
    items.append(
        {
            "key": "cfo_positive",
            "label": "经营现金流_TTM > 0",
            "passed": (cfo_ttm_t > 0.0) if cfo_ttm_t is not None else None,
            "value": cfo_ttm_t,
            "prev_value": None,
            "reason": "经营现金流 TTM 缺失" if cfo_ttm_t is None else "OK",
        }
    )

    # 3. ΔROA > 0
    items.append(
        {
            "key": "delta_roa_positive",
            "label": "ΔROA_TTM > 0",
            "passed": (
                (roa_t > roa_prev)
                if (roa_t is not None and roa_prev is not None)
                else None
            ),
            "value": roa_t,
            "prev_value": roa_prev,
            "reason": "当期或上年同期 ROA_TTM 缺失"
            if (roa_t is None or roa_prev is None)
            else "OK",
        }
    )

    # 4. CFO_TTM > 归母净利_TTM
    if cfo_ttm_t is not None and np_ttm_t is not None:
        both_neg = cfo_ttm_t < 0.0 and np_ttm_t < 0.0
        cfo_note = (
            "合并经营现金流与归母净利口径差异；双负情形（亏损收窄于现金流出）"
            if both_neg
            else "合并经营现金流与归母净利口径差异已披露"
        )
        items.append(
            {
                "key": "cfo_gt_net_income",
                "label": "CFO_TTM > 归母净利_TTM",
                "passed": cfo_ttm_t > np_ttm_t,
                "value": cfo_ttm_t,
                "prev_value": np_ttm_t,
                "reason": cfo_note,
            }
        )
    else:
        items.append(
            {
                "key": "cfo_gt_net_income",
                "label": "CFO_TTM > 归母净利_TTM",
                "passed": None,
                "value": cfo_ttm_t,
                "prev_value": np_ttm_t,
                "reason": "CFO_TTM 或归母净利 TTM 缺失",
            }
        )

    # 5. 资产负债率下降
    lev_t = _debt_ratio(t_end)
    lev_prev = _debt_ratio(t_prev_y)
    items.append(
        {
            "key": "delta_leverage_down",
            "label": "资产负债率下降",
            "passed": (
                (lev_t < lev_prev)
                if (lev_t is not None and lev_prev is not None)
                else None
            ),
            "value": lev_t,
            "prev_value": lev_prev,
            "reason": "当期或上年同期资产负债率缺失"
            if (lev_t is None or lev_prev is None)
            else "OK",
        }
    )

    # 6. 流动比率上升
    cr_t = _current_ratio(t_end)
    cr_prev = _current_ratio(t_prev_y)
    items.append(
        {
            "key": "delta_current_ratio_up",
            "label": "流动比率上升",
            "passed": (
                (cr_t > cr_prev) if (cr_t is not None and cr_prev is not None) else None
            ),
            "value": cr_t,
            "prev_value": cr_prev,
            "reason": "流动资产或正流动负债缺失"
            if (cr_t is None or cr_prev is None)
            else "OK",
        }
    )

    # 7. 送转连乘还原后总股本 <= 上年同期 * 1.005
    bs_t = bs_periods.get(t_end)
    bs_prev = bs_periods.get(t_prev_y)
    sh_t = bs_t.values.get("total_share") if bs_t and not bs_t.pit_conflict else None
    sh_prev = (
        bs_prev.values.get("total_share")
        if bs_prev and not bs_prev.pit_conflict
        else None
    )
    split_factor_dec, split_ok, split_note = compute_split_adjustment_factor_decimal(
        pit_dividends,
        ts_code=ts_code,
        start_date_excl=t_prev_y,
        end_date_incl=t_end,
        as_of_date=as_of_date,
        dividend_data_available=dividend_data_available,
    )
    if (
        sh_t is not None
        and sh_prev is not None
        and sh_prev > 0
        and split_ok
        and split_factor_dec is not None
    ):
        sh_t_dec = _to_decimal(sh_t)
        sh_prev_dec = _to_decimal(sh_prev)
        max_ratio_dec = _to_decimal(F_SCORE_DILUTION_MAX_RATIO)
        if (
            sh_t_dec is not None
            and sh_prev_dec is not None
            and max_ratio_dec is not None
        ):
            adj_prev_dec = sh_prev_dec * split_factor_dec
            passed_dil = sh_t_dec <= adj_prev_dec * max_ratio_dec
            adj_prev_share = float(adj_prev_dec)
            split_factor_f = float(split_factor_dec)
        else:
            adj_prev_share = sh_prev * float(split_factor_dec)
            split_factor_f = float(split_factor_dec)
            passed_dil = sh_t <= adj_prev_share * F_SCORE_DILUTION_MAX_RATIO
        items.append(
            {
                "key": "no_equity_dilution",
                "label": "未显著稀释股本(<=1.005x)",
                "passed": passed_dil,
                "value": sh_t,
                "prev_value": adj_prev_share,
                "reason": f"送转还原系数={split_factor_f:.6f} ({split_note}); 回购抵消增发不解释为未融资",
            }
        )
    else:
        items.append(
            {
                "key": "no_equity_dilution",
                "label": "未显著稀释股本(<=1.005x)",
                "passed": None,
                "value": sh_t,
                "prev_value": sh_prev,
                "reason": f"总股本或送转证据不可用({split_note})",
            }
        )

    # 8. Δ毛利率_TTM > 0（严禁一期 TTM 与一期 YTD 跨口径混拼；仅双方均缺 TTM 时成对回退同季度 YTD）
    gm_t = _gross_margin_ttm_only(t_end)
    gm_prev = _gross_margin_ttm_only(t_prev_y)
    gm_basis_note = "OK"
    if gm_t is None or gm_prev is None:
        ytd_t = _gross_margin_ytd(t_end)
        ytd_prev = _gross_margin_ytd(t_prev_y)
        if ytd_t is not None and ytd_prev is not None:
            gm_t, gm_prev = ytd_t, ytd_prev
            gm_basis_note = "YTD_FALLBACK_PAIRED"
        else:
            gm_t, gm_prev = None, None
            gm_basis_note = "当期或上年同期同口径毛利率缺失"
    items.append(
        {
            "key": "delta_gross_margin_up",
            "label": "Δ毛利率_TTM > 0",
            "passed": (
                (gm_t > gm_prev) if (gm_t is not None and gm_prev is not None) else None
            ),
            "value": gm_t,
            "prev_value": gm_prev,
            "reason": gm_basis_note,
        }
    )

    # 9. Δ资产周转率_TTM > 0
    at_t = (
        (rev_ttm_t / avg_a_t)
        if (rev_ttm_t is not None and avg_a_t is not None)
        else None
    )
    at_prev = (
        (rev_ttm_prev / avg_a_prev)
        if (rev_ttm_prev is not None and avg_a_prev is not None)
        else None
    )
    items.append(
        {
            "key": "delta_asset_turnover_up",
            "label": "Δ资产周转率_TTM > 0",
            "passed": (
                (at_t > at_prev) if (at_t is not None and at_prev is not None) else None
            ),
            "value": at_t,
            "prev_value": at_prev,
            "reason": "当期或上年同期资产周转率缺失"
            if (at_t is None or at_prev is None)
            else "OK",
        }
    )

    all_known = all(it["passed"] is not None for it in items)
    f_score = sum(1 for it in items if it["passed"] is True) if all_known else None
    missing_keys = [it["key"] for it in items if it["passed"] is None]
    _ = t_prev_2y  # 显式留痕：前年同期用于平均总资产验证
    return {
        "ts_code": ts_code,
        "status": "COMPUTED" if all_known else "INCOMPLETE",
        "f_score": f_score,
        "report_end_date": t_end,
        "pit_ann_date": max(
            income_periods[t_end].pit_ann_date,
            bs_periods[t_end].pit_ann_date,
            cf_periods[t_end].pit_ann_date,
        ),
        "items": items,
        "reason": "OK" if all_known else f"缺少分项：{','.join(missing_keys)}",
    }


def compute_sue_for_symbol(
    *,
    ts_code: str,
    as_of_date: date,
    income_periods: dict[date, PitPeriodRecord],
    fi_periods: dict[date, PitPeriodRecord],
) -> dict[str, Any]:
    """计算标准化未预期盈利 SUE（严格单一利润口径、8 历史同比差、不含当期、全零置 UNKNOWN）。"""
    # 候选最新报告期按 end_date 降序
    candidate_dates = sorted(
        (
            d
            for d in (set(income_periods) | set(fi_periods))
            if _quarter_num(d) is not None
        ),
        reverse=True,
    )
    if not candidate_dates:
        return {
            "ts_code": ts_code,
            "status": "NO_REPORT",
            "sue_raw": None,
            "sue": None,
            "profit_basis": None,
            "report_end_date": None,
            "pit_ann_date": None,
            "stale_days": None,
            "reason": "当前观测日无可用季报",
        }

    latest_end = candidate_dates[0]
    # R2-P1-15：最新报告期若存在同日冲突(pit_conflict=True)，严禁静默回退至过期上一季
    if (latest_end in fi_periods and fi_periods[latest_end].pit_conflict) or (
        latest_end in income_periods and income_periods[latest_end].pit_conflict
    ):
        pit_rec = (
            income_periods[latest_end]
            if latest_end in income_periods
            else fi_periods[latest_end]
        )
        return {
            "ts_code": ts_code,
            "status": "CONFLICT",
            "sue_raw": None,
            "sue": None,
            "profit_basis": None,
            "report_end_date": latest_end,
            "pit_ann_date": pit_rec.pit_ann_date,
            "stale_days": None,
            "reason": f"最新报告期 {latest_end.isoformat()} 存在同日财报数值冲突(pit_conflict=True)，禁止静默回退至过期上季",
        }

    # 拆季两套独立口径（严禁混拼！）
    dedt_q = compute_quarterly_series(fi_periods, "profit_dedt")
    np_q = compute_quarterly_series(income_periods, "n_income_attr_p")

    def _try_basis(
        q_map: dict[date, float | None],
        src_periods: dict[date, PitPeriodRecord],
        basis_name: str,
    ) -> dict[str, Any] | None:
        # R2-P1-15 / P1-30：严格锚定本口径自身最新标准报告期，若拆季失败或存在冲突，
        # 绝不静默倒退偷取过旧报告期！
        src_std_dates = [d for d in src_periods if _quarter_num(d) is not None]
        if not src_std_dates:
            return None
        basis_latest = max(src_std_dates)
        if src_periods[basis_latest].pit_conflict:
            return {
                "ts_code": ts_code,
                "status": "CONFLICT",
                "sue_raw": None,
                "sue": None,
                "profit_basis": basis_name,
                "report_end_date": basis_latest,
                "pit_ann_date": src_periods[basis_latest].pit_ann_date,
                "stale_days": None,
                "reason": f"口径 {basis_name} 最新报告期 {basis_latest.isoformat()} 存在冲突，禁止回退旧季",
            }
        if q_map.get(basis_latest) is None:
            return None
        basis_q_idx = _quarter_index(basis_latest)
        assert basis_q_idx is not None
        needed_dates = [_index_to_end_date(basis_q_idx - k) for k in range(13)]
        q_vals = [q_map.get(d) for d in needed_dates]
        if any(v is None for v in q_vals):
            return None
        # dQ[k] = Q(t-k) - Q(t-k-4) for k = 0..8
        dq = [float(q_vals[k]) - float(q_vals[k + 4]) for k in range(9)]  # type: ignore[arg-type]
        dq_cur = dq[0]
        hist_8 = dq[1:9]
        std_hist = statistics.stdev(hist_8)  # ddof=1
        med_abs = statistics.median(abs(x) for x in hist_8)
        denom = max(std_hist, SUE_MEDIAN_FLOOR_RATIO * med_abs)
        pit_dt = src_periods[basis_latest].pit_ann_date
        stale_days = (as_of_date - pit_dt).days
        if denom <= 1e-18:
            return {
                "ts_code": ts_code,
                "status": "UNKNOWN_ZERO_DENOM",
                "sue_raw": None,
                "sue": None,
                "profit_basis": basis_name,
                "report_end_date": basis_latest,
                "pit_ann_date": pit_dt,
                "stale_days": stale_days,
                "reason": "历史8个季度同比差全零，分母为0不可定义",
            }
        sue_raw = dq_cur / denom
        return {
            "ts_code": ts_code,
            "status": "COMPUTED",
            "sue_raw": sue_raw,
            "sue": sue_raw,
            "profit_basis": basis_name,
            "report_end_date": basis_latest,
            "pit_ann_date": pit_dt,
            "stale_days": stale_days,
            "reason": "OK",
        }

    # 两套单一口径独立评估：严格仅接受 report_end_date == latest_end 的结果，同报告期优先全程扣非归母（绝不混拼）；
    # R2-P1-15：无论因冲突、拆季失败还是缺前 12 季历史导致 latest_end 无法得出 SUE，一律锚定 latest_end 返回，
    # 彻底禁止任何条件下静默回退至过期上一季！
    dedt_res = _try_basis(dedt_q, fi_periods, "PROFIT_DEDT")
    np_res = _try_basis(np_q, income_periods, "N_INCOME_ATTR_P")
    valid_dedt = (
        dedt_res
        if (
            dedt_res is not None
            and dedt_res.get("status") != "CONFLICT"
            and dedt_res["report_end_date"] == latest_end
        )
        else None
    )
    valid_np = (
        np_res
        if (
            np_res is not None
            and np_res.get("status") != "CONFLICT"
            and np_res["report_end_date"] == latest_end
        )
        else None
    )
    if valid_dedt is not None:
        return valid_dedt
    if valid_np is not None:
        return valid_np
    latest_has_conflict = (
        dedt_res is not None
        and dedt_res.get("status") == "CONFLICT"
        and dedt_res.get("report_end_date") == latest_end
    ) or (
        np_res is not None
        and np_res.get("status") == "CONFLICT"
        and np_res.get("report_end_date") == latest_end
    )
    if latest_has_conflict:
        c_res = (
            dedt_res
            if (
                dedt_res is not None
                and dedt_res.get("status") == "CONFLICT"
                and dedt_res.get("report_end_date") == latest_end
            )
            else np_res
        )
        assert c_res is not None
        return c_res
    latest_has_split_fail = (
        latest_end in fi_periods and dedt_q.get(latest_end) is None
    ) or (latest_end in income_periods and np_q.get(latest_end) is None)
    if latest_has_split_fail:
        return {
            "ts_code": ts_code,
            "status": "INCOMPLETE",
            "sue_raw": None,
            "sue": None,
            "profit_basis": None,
            "report_end_date": latest_end,
            "pit_ann_date": (
                income_periods[latest_end].pit_ann_date
                if latest_end in income_periods
                else fi_periods[latest_end].pit_ann_date
            ),
            "stale_days": None,
            "reason": f"最新报告期 {latest_end.isoformat()} 拆季失败或利润项缺失，禁止静默回退至过期上一季",
        }

    return {
        "ts_code": ts_code,
        "status": "INSUFFICIENT_HISTORY",
        "sue_raw": None,
        "sue": None,
        "profit_basis": None,
        "report_end_date": latest_end,
        "pit_ann_date": (
            income_periods[latest_end].pit_ann_date
            if latest_end in income_periods
            else fi_periods[latest_end].pit_ann_date
        ),
        "stale_days": None,
        "reason": "单一利润口径连续13季（t-12..t）不完整，拒绝跨口径混拼",
    }


def winsorize_sue_cross_section(
    sue_records: list[dict[str, Any]],
    *,
    lower_q: float = 0.01,
    upper_q: float = 0.99,
    eligible_symbols: set[str] | None = None,
) -> list[dict[str, Any]]:
    """仅在同一可见正式研究截面内对 SUE 原值做 1%/99% 截尾，保留 sue_raw 与 sue（P1-30 排除北交/非研究股）。"""

    def _is_eligible(rec: dict[str, Any]) -> bool:
        code = str(rec.get("ts_code") or "")
        if code.endswith(".BJ"):
            return False
        if eligible_symbols is not None:
            return code in eligible_symbols
        return True

    valid_vals = sorted(
        r["sue_raw"]
        for r in sue_records
        if r.get("sue_raw") is not None and _is_eligible(r)
    )
    if len(valid_vals) < 5:
        for r in sue_records:
            r["sue"] = r.get("sue_raw")
        return sue_records

    def _quantile(sorted_vals: list[float], q: float) -> float:
        pos = (len(sorted_vals) - 1) * q
        lo = int(math.floor(pos))
        hi = int(math.ceil(pos))
        if lo == hi:
            return sorted_vals[lo]
        return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - lo)

    lo_bound = _quantile(valid_vals, lower_q)
    hi_bound = _quantile(valid_vals, upper_q)
    for r in sue_records:
        raw = r.get("sue_raw")
        if raw is None:
            r["sue"] = None
        elif _is_eligible(r):
            r["sue"] = min(max(raw, lo_bound), hi_bound)
        else:
            # 非研究总体（如北交所/退市整理期）绝不污染研究池截尾边界，保留其自身原始值
            r["sue"] = raw
    return sue_records


def compute_sloan_accrual_for_symbol(
    *,
    ts_code: str,
    sw_l1_code: str | None,
    income_periods: dict[date, PitPeriodRecord],
    bs_periods: dict[date, PitPeriodRecord],
    cf_periods: dict[date, PitPeriodRecord],
) -> dict[str, Any]:
    """计算 Sloan 应计 = (TTM 归母净利 - TTM 经营净现金流) / 平均总资产（方向为负，金融业排除）。"""
    if sw_l1_code is None or str(sw_l1_code).strip() == "":
        return {
            "ts_code": ts_code,
            "status": "UNKNOWN_INDUSTRY",
            "sloan_accrual": None,
            "factor_direction": "NEGATIVE",
            "reason": "PIT 申万一级行业不明",
        }
    if str(sw_l1_code).strip() in SW_FINANCIAL_L1_CODES:
        return {
            "ts_code": ts_code,
            "status": "NOT_APPLICABLE_FINANCIAL_SECTOR",
            "sloan_accrual": None,
            "factor_direction": "NEGATIVE",
            "reason": f"金融行业 {sw_l1_code} 不适用 Sloan 应计",
        }

    # R2-P1-15：若三表并集中最新标准报告期存在 pit_conflict=True，严禁静默回退到过期上一季
    all_std_dates = sorted(
        (
            d
            for d in (set(income_periods) | set(bs_periods) | set(cf_periods))
            if _quarter_num(d) is not None
        ),
        reverse=True,
    )
    if all_std_dates:
        latest_std = all_std_dates[0]
        if any(
            (latest_std in tbl and tbl[latest_std].pit_conflict)
            for tbl in (income_periods, bs_periods, cf_periods)
        ):
            return {
                "ts_code": ts_code,
                "status": "CONFLICT",
                "sloan_accrual": None,
                "factor_direction": "NEGATIVE",
                "report_end_date": latest_std,
                "reason": f"最新报告期 {latest_std.isoformat()} 存在同日财报数值冲突(pit_conflict=True)，禁止静默回退至过期上季",
            }

    common_dates = sorted(
        (
            d
            for d in set(income_periods) & set(bs_periods) & set(cf_periods)
            if _quarter_num(d) is not None
            and not income_periods[d].pit_conflict
            and not bs_periods[d].pit_conflict
            and not cf_periods[d].pit_conflict
        ),
        reverse=True,
    )
    if not common_dates:
        return {
            "ts_code": ts_code,
            "status": "NO_COMPLETE_REPORT",
            "sloan_accrual": None,
            "factor_direction": "NEGATIVE",
            "reason": "三表不完整",
        }
    t_end = common_dates[0]
    t_prev_y = date(t_end.year - 1, t_end.month, t_end.day)

    np_ttm = compute_ttm_value(
        income_periods,
        compute_quarterly_series(income_periods, "n_income_attr_p"),
        t_end,
        "n_income_attr_p",
    )
    cfo_ttm = compute_ttm_value(
        cf_periods,
        compute_quarterly_series(cf_periods, "n_cashflow_act"),
        t_end,
        "n_cashflow_act",
    )
    bs_cur = bs_periods.get(t_end)
    bs_prev = bs_periods.get(t_prev_y)
    a_cur = bs_cur.values.get("total_assets") if bs_cur else None
    a_prev = (
        bs_prev.values.get("total_assets")
        if bs_prev and not bs_prev.pit_conflict
        else None
    )
    if (
        np_ttm is None
        or cfo_ttm is None
        or a_cur is None
        or a_prev is None
        or a_cur <= 0
        or a_prev <= 0
    ):
        return {
            "ts_code": ts_code,
            "status": "INCOMPLETE",
            "sloan_accrual": None,
            "factor_direction": "NEGATIVE",
            "report_end_date": t_end,
            "reason": "TTM 归母净利、TTM 经营净现金流或平均总资产缺失",
        }
    avg_assets = 0.5 * (a_cur + a_prev)
    sloan = (np_ttm - cfo_ttm) / avg_assets
    return {
        "ts_code": ts_code,
        "status": "COMPUTED",
        "sloan_accrual": sloan,
        "factor_direction": "NEGATIVE",
        "report_end_date": t_end,
        "reason": "质量因子方向为负（值越大表示利润相对现金偏高）；已披露归母净利与合并现金流口径边界",
    }


def compute_fund_change_for_symbol(
    *,
    ts_code: str,
    income_periods: dict[date, PitPeriodRecord],
    bs_periods: dict[date, PitPeriodRecord],
    cf_periods: dict[date, PitPeriodRecord],
    fi_periods: dict[date, PitPeriodRecord],
) -> dict[str, Any]:
    """FUND_CHANGE 财务变化发现：区分最新可见期与最近三表完整期，逐项对比上年同期。"""
    all_seen_dates = sorted(
        (
            d
            for d in (set(income_periods) | set(bs_periods) | set(cf_periods))
            if _quarter_num(d) is not None
        ),
        reverse=True,
    )
    complete_dates = sorted(
        (
            d
            for d in set(income_periods) & set(bs_periods) & set(cf_periods)
            if _quarter_num(d) is not None
            and not income_periods[d].pit_conflict
            and not bs_periods[d].pit_conflict
            and not cf_periods[d].pit_conflict
        ),
        reverse=True,
    )
    latest_seen = all_seen_dates[0] if all_seen_dates else None
    latest_complete = complete_dates[0] if complete_dates else None

    if latest_complete is None:
        return {
            "ts_code": ts_code,
            "status": "NO_COMPLETE_PERIOD",
            "latest_seen_period": latest_seen,
            "latest_complete_period": None,
            "comparable_prior_period": None,
            "latest_period_incomplete": latest_seen is not None,
            "metrics": [],
            "anomaly_reasons": ["当前观测日无三表齐备报告期"],
        }

    prior_period = date(
        latest_complete.year - 1, latest_complete.month, latest_complete.day
    )
    anomaly_reasons: list[str] = []
    latest_incomplete = latest_seen is not None and latest_seen > latest_complete
    if latest_incomplete:
        missing_tables = [
            name
            for name, mp in (
                ("利润表", income_periods),
                ("资产负债表", bs_periods),
                ("现金流量表", cf_periods),
            )
            if latest_seen not in mp or mp[latest_seen].pit_conflict
        ]
        anomaly_reasons.append(
            f"最新可见期 {latest_seen.isoformat()} 尚未齐备（缺/冲突：{'、'.join(missing_tables)}），变化分析锚定最近完整期 {latest_complete.isoformat()}"
        )

    def _get(mp: dict[date, PitPeriodRecord], d: date, col: str) -> float | None:
        rec = mp.get(d)
        if rec is None or rec.pit_conflict:
            return None
        return rec.values.get(col)

    def _lev(d: date) -> float | None:
        l_val = _get(bs_periods, d, "total_liab")
        a_val = _get(bs_periods, d, "total_assets")
        if l_val is None or a_val is None or a_val <= 0:
            return None
        return l_val / a_val

    specs: list[tuple[str, str, float | None, float | None, bool, bool]] = [
        (
            "revenue",
            "营业收入(累计)",
            _get(income_periods, latest_complete, "revenue"),
            _get(income_periods, prior_period, "revenue"),
            False,
            False,
        ),
        (
            "n_income_attr_p",
            "归母净利润(累计)",
            _get(income_periods, latest_complete, "n_income_attr_p"),
            _get(income_periods, prior_period, "n_income_attr_p"),
            False,
            True,
        ),
        (
            "profit_dedt",
            "扣非净利润(累计)",
            _get(fi_periods, latest_complete, "profit_dedt"),
            _get(fi_periods, prior_period, "profit_dedt"),
            False,
            True,
        ),
        (
            "n_cashflow_act",
            "经营现金流净额(累计)",
            _get(cf_periods, latest_complete, "n_cashflow_act"),
            _get(cf_periods, prior_period, "n_cashflow_act"),
            False,
            True,
        ),
        (
            "roe",
            "ROE",
            _get(fi_periods, latest_complete, "roe"),
            _get(fi_periods, prior_period, "roe"),
            True,
            False,
        ),
        (
            "grossprofit_margin",
            "毛利率",
            _get(fi_periods, latest_complete, "grossprofit_margin"),
            _get(fi_periods, prior_period, "grossprofit_margin"),
            True,
            False,
        ),
        (
            "debt_to_assets",
            "资产负债率",
            _lev(latest_complete),
            _lev(prior_period),
            True,
            False,
        ),
    ]

    metrics: list[dict[str, Any]] = []
    for key, label, cur_v, prev_v, is_ratio, is_profit in specs:
        chg = compare_reports(
            _to_decimal(cur_v),
            _to_decimal(prev_v),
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
        metrics.append(
            {
                "key": key,
                "label": label,
                "current": cur_v,
                "previous": prev_v,
                "difference": float(chg.difference)
                if chg.difference is not None
                else None,
                "relative_change": (
                    float(chg.relative_change)
                    if chg.relative_change is not None
                    else None
                ),
                "percentage_points": (
                    float(chg.percentage_points)
                    if chg.percentage_points is not None
                    else None
                ),
                "profit_transition": chg.profit_transition,
                "direction": direction,
            }
        )
        if chg.profit_transition in ("TURN_LOSS", "TURN_PROFIT"):
            anomaly_reasons.append(f"{label}发生{chg.profit_transition}")

    return {
        "ts_code": ts_code,
        "status": "COMPUTED",
        "latest_seen_period": latest_seen,
        "latest_complete_period": latest_complete,
        "comparable_prior_period": prior_period,
        "latest_period_incomplete": latest_incomplete,
        "metrics": metrics,
        "anomaly_reasons": anomaly_reasons,
    }


def build_fundamentals_pit_table(
    *,
    as_of_date: date,
    income_df: pl.DataFrame | None,
    balancesheet_df: pl.DataFrame | None,
    cashflow_df: pl.DataFrame | None,
    fina_indicator_df: pl.DataFrame | None,
    dividend_df: pl.DataFrame | None,
    sw_l1_by_symbol: dict[str, str | None],
    dividend_data_available: bool = True,
    research_universe_symbols: set[str] | None = None,
) -> tuple[pl.DataFrame, dict[str, dict[str, Any]]]:
    """批量构建 symbol_details/fundamentals_pit 投影表及单股 F-Score/SUE/Sloan/FUND_CHANGE 明细。"""
    inc_all = select_pit_statement_periods(
        income_df,
        as_of_date=as_of_date,
        value_cols=("revenue", "oper_cost", "n_income", "n_income_attr_p"),
    )
    bs_all = select_pit_statement_periods(
        balancesheet_df,
        as_of_date=as_of_date,
        value_cols=(
            "total_assets",
            "total_liab",
            "total_cur_assets",
            "total_cur_liab",
            "total_share",
        ),
    )
    cf_all = select_pit_statement_periods(
        cashflow_df,
        as_of_date=as_of_date,
        value_cols=("n_cashflow_act", "stot_out_inv_act", "n_incr_cash_cash_equ"),
    )
    fi_all = select_pit_statement_periods(
        fina_indicator_df,
        as_of_date=as_of_date,
        value_cols=(
            "roe",
            "debt_to_assets",
            "current_ratio",
            "grossprofit_margin",
            "profit_dedt",
        ),
        require_consolidated=False,
    )
    pit_divs = filter_pit_dividends(dividend_df, as_of_date=as_of_date)

    symbols = sorted(
        {k[0] for k in inc_all}
        | {k[0] for k in bs_all}
        | {k[0] for k in cf_all}
        | {k[0] for k in fi_all}
    )

    by_sym_inc: dict[str, dict[date, PitPeriodRecord]] = {}
    for (sym, ed), rec in inc_all.items():
        by_sym_inc.setdefault(sym, {})[ed] = rec
    by_sym_bs: dict[str, dict[date, PitPeriodRecord]] = {}
    for (sym, ed), rec in bs_all.items():
        by_sym_bs.setdefault(sym, {})[ed] = rec
    by_sym_cf: dict[str, dict[date, PitPeriodRecord]] = {}
    for (sym, ed), rec in cf_all.items():
        by_sym_cf.setdefault(sym, {})[ed] = rec
    by_sym_fi: dict[str, dict[date, PitPeriodRecord]] = {}
    for (sym, ed), rec in fi_all.items():
        by_sym_fi.setdefault(sym, {})[ed] = rec

    sue_list: list[dict[str, Any]] = []
    details_by_sym: dict[str, dict[str, Any]] = {}
    for sym in symbols:
        inc_p = by_sym_inc.get(sym, {})
        bs_p = by_sym_bs.get(sym, {})
        cf_p = by_sym_cf.get(sym, {})
        fi_p = by_sym_fi.get(sym, {})
        sw_l1 = sw_l1_by_symbol.get(sym)

        f_res = compute_f_score_for_symbol(
            ts_code=sym,
            as_of_date=as_of_date,
            sw_l1_code=sw_l1,
            income_periods=inc_p,
            bs_periods=bs_p,
            cf_periods=cf_p,
            fi_periods=fi_p,
            pit_dividends=pit_divs,
            dividend_data_available=dividend_data_available,
        )
        sue_res = compute_sue_for_symbol(
            ts_code=sym,
            as_of_date=as_of_date,
            income_periods=inc_p,
            fi_periods=fi_p,
        )
        sloan_res = compute_sloan_accrual_for_symbol(
            ts_code=sym,
            sw_l1_code=sw_l1,
            income_periods=inc_p,
            bs_periods=bs_p,
            cf_periods=cf_p,
        )
        chg_res = compute_fund_change_for_symbol(
            ts_code=sym,
            income_periods=inc_p,
            bs_periods=bs_p,
            cf_periods=cf_p,
            fi_periods=fi_p,
        )
        sue_list.append(sue_res)
        details_by_sym[sym] = {
            "f_score_detail": f_res,
            "sue_detail": sue_res,
            "sloan_detail": sloan_res,
            "fund_change": chg_res,
            "_inc_periods": inc_p,
            "_bs_periods": bs_p,
            "_cf_periods": cf_p,
        }

    winsorize_sue_cross_section(sue_list, eligible_symbols=research_universe_symbols)

    # 组装 symbol_details/fundamentals_pit 行
    out_rows: list[dict[str, Any]] = []
    for sym in symbols:
        inc_p = by_sym_inc.get(sym, {})
        bs_p = by_sym_bs.get(sym, {})
        cf_p = by_sym_cf.get(sym, {})
        fi_p = by_sym_fi.get(sym, {})
        det = details_by_sym[sym]
        f_det = det["f_score_detail"]
        f_score_val = f_det["f_score"]
        f_end = f_det.get("report_end_date")
        f_status = f_det.get("status")
        f_pass_m, f_valid_m = encode_f_score_masks(f_det)
        sue_val = det["sue_detail"]["sue"]
        sue_end = det["sue_detail"].get("report_end_date")
        sloan_val = det["sloan_detail"]["sloan_accrual"]
        sloan_end = det["sloan_detail"].get("report_end_date")

        all_dates = sorted(set(inc_p) | set(bs_p) | set(cf_p) | set(fi_p))
        latest_ed = all_dates[-1] if all_dates else None
        for ed in all_dates:
            r_inc = inc_p.get(ed)
            r_bs = bs_p.get(ed)
            r_cf = cf_p.get(ed)
            r_fi = fi_p.get(ed)
            pit_dates = [
                r.pit_ann_date for r in (r_inc, r_bs, r_cf, r_fi) if r is not None
            ]
            if not pit_dates:
                continue
            pit_dt = max(pit_dates)
            uf = next(
                (
                    r.update_flag
                    for r in (r_inc, r_bs, r_cf, r_fi)
                    if r and r.update_flag
                ),
                None,
            )
            liab = (
                r_bs.values.get("total_liab")
                if r_bs and not r_bs.pit_conflict
                else None
            )
            assets = (
                r_bs.values.get("total_assets")
                if r_bs and not r_bs.pit_conflict
                else None
            )
            ca = (
                r_bs.values.get("total_cur_assets")
                if r_bs and not r_bs.pit_conflict
                else None
            )
            cl = (
                r_bs.values.get("total_cur_liab")
                if r_bs and not r_bs.pit_conflict
                else None
            )
            t_share = (
                r_bs.values.get("total_share")
                if r_bs and not r_bs.pit_conflict
                else None
            )
            debt_ratio = (
                (liab / assets)
                if (liab is not None and assets is not None and assets > 0)
                else (
                    r_fi.values.get("debt_to_assets")
                    if r_fi and not r_fi.pit_conflict
                    else None
                )
            )
            cur_ratio = (
                (ca / cl)
                if (ca is not None and cl is not None and cl > 0)
                else (
                    r_fi.values.get("current_ratio")
                    if r_fi and not r_fi.pit_conflict
                    else None
                )
            )
            # 严格仅三表冲突置 pit_conflict=True（r_fi 冲突仅将其指标列置 None，严禁广播污染三表 F-Score 判定）
            any_conflict = any(
                r is not None and r.pit_conflict for r in (r_inc, r_bs, r_cf)
            )
            is_f_row = (f_end is not None and ed == f_end) or (
                f_end is None and ed == latest_ed
            )
            out_rows.append(
                {
                    "ts_code": sym,
                    "end_date": ed,
                    "pit_ann_date": pit_dt,
                    "update_flag": uf,
                    "revenue": (
                        r_inc.values.get("revenue")
                        if r_inc and not r_inc.pit_conflict
                        else None
                    ),
                    "oper_cost": (
                        r_inc.values.get("oper_cost")
                        if r_inc and not r_inc.pit_conflict
                        else None
                    ),
                    "n_income_attr_p": (
                        r_inc.values.get("n_income_attr_p")
                        if r_inc and not r_inc.pit_conflict
                        else None
                    ),
                    "n_cashflow_act": (
                        r_cf.values.get("n_cashflow_act")
                        if r_cf and not r_cf.pit_conflict
                        else None
                    ),
                    "total_assets": assets,
                    "total_liab": liab,
                    "total_cur_assets": ca,
                    "total_cur_liab": cl,
                    "total_share": t_share,
                    "profit_dedt": (
                        r_fi.values.get("profit_dedt")
                        if r_fi and not r_fi.pit_conflict
                        else None
                    ),
                    "roe": (
                        r_fi.values.get("roe")
                        if r_fi and not r_fi.pit_conflict
                        else None
                    ),
                    "debt_to_assets": debt_ratio,
                    "current_ratio": cur_ratio,
                    "grossprofit_margin": (
                        r_fi.values.get("grossprofit_margin")
                        if r_fi and not r_fi.pit_conflict
                        else None
                    ),
                    "pit_conflict": any_conflict,
                    "f_score": f_score_val
                    if (f_end is not None and ed == f_end)
                    else None,
                    "f_score_pass_mask": f_pass_m if is_f_row else None,
                    "f_score_valid_mask": f_valid_m if is_f_row else None,
                    "f_score_report_end_date": f_end if is_f_row else None,
                    "f_score_status": f_status if is_f_row else None,
                    "sue": sue_val if (sue_end is not None and ed == sue_end) else None,
                    "sloan_accrual": (
                        sloan_val
                        if (sloan_end is not None and ed == sloan_end)
                        else None
                    ),
                }
            )

    if not out_rows:
        from stock_a.pro_v2.lake.schemas import create_empty_polars_df

        return create_empty_polars_df("symbol_details/fundamentals_pit"), details_by_sym

    return pl.DataFrame(out_rows, infer_schema_length=None), details_by_sym


@dataclass(frozen=True)
class FundamentalsPitIndex:
    """一次性按 ts_code 预索引的 4 张财报 + 分红结构（R2-P0-08：消除跨日/跨年重复 to_dicts 与无用 DataFrame 构造）。"""

    inc_by_sym: dict[str, dict[date, list[tuple[date, dict[str, Any]]]]]
    bs_by_sym: dict[str, dict[date, list[tuple[date, dict[str, Any]]]]]
    cf_by_sym: dict[str, dict[date, list[tuple[date, dict[str, Any]]]]]
    fi_by_sym: dict[str, dict[date, list[tuple[date, dict[str, Any]]]]]
    div_by_sym: dict[str, list[dict[str, Any]]]


_INC_VALUE_COLS = ("revenue", "oper_cost", "n_income", "n_income_attr_p")
_BS_VALUE_COLS = (
    "total_assets",
    "total_liab",
    "total_cur_assets",
    "total_cur_liab",
    "total_share",
)
_CF_VALUE_COLS = ("n_cashflow_act", "stot_out_inv_act", "n_incr_cash_cash_equ")
_FI_VALUE_COLS = (
    "roe",
    "debt_to_assets",
    "current_ratio",
    "grossprofit_margin",
    "profit_dedt",
)


def _index_pit_statements_by_symbol(
    df: pl.DataFrame | None,
    *,
    require_consolidated: bool = True,
) -> dict[str, dict[date, list[tuple[date, dict[str, Any]]]]]:
    """全历史仅 1 次 to_dicts，按 ts_code -> end_date -> [(pit_dt, row_with_pit)] 建索引。"""
    if df is None or df.is_empty():
        return {}
    out: dict[str, dict[date, list[tuple[date, dict[str, Any]]]]] = {}
    for row in df.to_dicts():
        ts_code = row.get("ts_code")
        end_dt = row.get("end_date")
        if not ts_code or not isinstance(end_dt, date):
            continue
        if require_consolidated and "report_type" in row:
            rt = row.get("report_type")
            if rt is not None and str(rt).strip() not in ("", "1"):
                continue
        pit_dt = _resolve_pit_ann_date(row)
        if pit_dt is None:
            continue
        sym_s = str(ts_code)
        row["_pit"] = pit_dt
        out.setdefault(sym_s, {}).setdefault(end_dt, []).append((pit_dt, row))
    return out


def _select_symbol_pit_periods_from_index(
    sym_end_map: dict[date, list[tuple[date, dict[str, Any]]]] | None,
    *,
    ts_code: str,
    as_of_date: date,
    value_cols: tuple[str, ...],
) -> dict[date, PitPeriodRecord]:
    """基于预索引按单股提取 as_of_date 严格可见报表版本（与 select_pit_statement_periods 逐行等价）。"""
    if not sym_end_map:
        return {}
    result: dict[date, PitPeriodRecord] = {}
    for end_dt, entries in sym_end_map.items():
        max_pit: date | None = None
        for p_dt, _ in entries:
            if p_dt <= as_of_date and (max_pit is None or p_dt > max_pit):
                max_pit = p_dt
        if max_pit is None:
            continue
        latest = [row for p_dt, row in entries if p_dt == max_pit]
        chosen, conflict, reason = _resolve_same_day_candidates(latest, value_cols)
        vals = {col: _safe_float(chosen.get(col)) for col in value_cols}
        uf = chosen.get("update_flag")
        uf_str = str(uf).strip() if uf is not None and str(uf).strip() != "" else None
        result[end_dt] = PitPeriodRecord(
            ts_code=ts_code,
            end_date=end_dt,
            pit_ann_date=max_pit,
            update_flag=uf_str,
            values=vals,
            pit_conflict=conflict,
            pit_conflict_reason=reason,
        )
    return result


def _index_dividends_by_symbol(
    dividend_df: pl.DataFrame | None,
) -> dict[str, list[dict[str, Any]]]:
    if dividend_df is None or dividend_df.is_empty():
        return {}
    out: dict[str, list[dict[str, Any]]] = {}
    for row in dividend_df.to_dicts():
        ts_code = row.get("ts_code")
        if not ts_code:
            continue
        out.setdefault(str(ts_code), []).append(row)
    return out


def _filter_symbol_pit_dividends_from_index(
    rows: list[dict[str, Any]] | None,
    *,
    as_of_date: date,
) -> list[dict[str, Any]]:
    """单股分红分阶段严格 PIT 过滤（与 filter_pit_dividends 逐行等价）。"""
    if not rows:
        return []
    by_end: dict[date | None, list[dict[str, Any]]] = {}
    for row in rows:
        ts_code = row.get("ts_code")
        if not ts_code:
            continue
        ann_dt = _coerce_opt_date(row.get("ann_date"))
        imp_dt = _coerce_opt_date(row.get("imp_ann_date"))
        rec_dt = _coerce_opt_date(row.get("record_date"))
        ex_dt = _coerce_opt_date(row.get("ex_date"))
        pay_dt = _coerce_opt_date(row.get("pay_date"))
        list_dt = _coerce_opt_date(row.get("div_listdate"))
        end_dt = _coerce_opt_date(row.get("end_date"))
        div_proc = str(row.get("div_proc") or "").strip()
        is_cancelled = any(k in div_proc for k in _DIV_CANCELLED_KEYWORDS)
        if div_proc == "实施":
            if isinstance(imp_dt, date):
                if imp_dt > as_of_date:
                    continue
            elif isinstance(ex_dt, date):
                if ex_dt > as_of_date:
                    continue
            else:
                continue
        else:
            if not isinstance(ann_dt, date) or ann_dt > as_of_date:
                continue
        vis_imp_dt = (
            imp_dt if isinstance(imp_dt, date) and imp_dt <= as_of_date else None
        )
        vis_ex_dt = ex_dt if isinstance(ex_dt, date) and ex_dt <= as_of_date else None
        if div_proc == "实施":
            vis_rec_dt, vis_pay_dt, vis_list_dt = rec_dt, pay_dt, list_dt
        else:
            vis_rec_dt = (
                rec_dt if isinstance(rec_dt, date) and rec_dt <= as_of_date else None
            )
            vis_pay_dt = (
                pay_dt if isinstance(pay_dt, date) and pay_dt <= as_of_date else None
            )
            vis_list_dt = (
                list_dt if isinstance(list_dt, date) and list_dt <= as_of_date else None
            )
        ed_key = end_dt if isinstance(end_dt, date) else None
        by_end.setdefault(ed_key, []).append(
            {
                "ts_code": str(ts_code),
                "end_date": ed_key,
                "ann_date": ann_dt if isinstance(ann_dt, date) else None,
                "imp_ann_date": vis_imp_dt,
                "record_date": vis_rec_dt,
                "ex_date": vis_ex_dt,
                "pay_date": vis_pay_dt,
                "div_listdate": vis_list_dt,
                "div_proc": div_proc,
                "is_cancelled": is_cancelled,
                "ex_effective": vis_ex_dt is not None and not is_cancelled,
                "stk_div": _safe_float(row.get("stk_div")),
                "cash_div_tax": _safe_float(row.get("cash_div_tax")),
                "_stage_prio": _DIV_STAGE_PRIORITY.get(div_proc, 0),
            }
        )

    deduped: list[dict[str, Any]] = []
    for items in by_end.values():
        if any(it["div_proc"] == "实施" for it in items):
            seen_ex: dict[date | None, dict[str, Any]] = {}
            for it in items:
                if it["div_proc"] != "实施":
                    continue
                prev = seen_ex.get(it["ex_date"])
                if prev is None or (
                    it["imp_ann_date"] is not None
                    and (
                        prev["imp_ann_date"] is None
                        or it["imp_ann_date"] > prev["imp_ann_date"]
                    )
                ):
                    seen_ex[it["ex_date"]] = it
            deduped.extend(seen_ex.values())
        else:
            deduped.append(
                max(
                    items,
                    key=lambda x: (
                        x["_stage_prio"],
                        x["ann_date"] or date(1900, 1, 1),
                    ),
                )
            )
    for it in deduped:
        it.pop("_stage_prio", None)
    return deduped


def build_fundamentals_pit_index(
    *,
    income_df: pl.DataFrame | None,
    balancesheet_df: pl.DataFrame | None,
    cashflow_df: pl.DataFrame | None,
    fina_indicator_df: pl.DataFrame | None,
    dividend_df: pl.DataFrame | None,
) -> FundamentalsPitIndex:
    """一次性构建全池 4 张财报 + 分红预索引，供多日/跨年 M4 增量回填零重复解析复用。"""
    return FundamentalsPitIndex(
        inc_by_sym=_index_pit_statements_by_symbol(
            income_df, require_consolidated=True
        ),
        bs_by_sym=_index_pit_statements_by_symbol(
            balancesheet_df, require_consolidated=True
        ),
        cf_by_sym=_index_pit_statements_by_symbol(
            cashflow_df, require_consolidated=True
        ),
        fi_by_sym=_index_pit_statements_by_symbol(
            fina_indicator_df, require_consolidated=False
        ),
        div_by_sym=_index_dividends_by_symbol(dividend_df),
    )


def compute_symbol_pit_factors_from_index(
    *,
    ts_code: str,
    as_of_date: date,
    sw_l1_code: str | None,
    pit_index: FundamentalsPitIndex,
    dividend_data_available: bool = True,
) -> dict[str, Any] | None:
    """基于预索引直接调用官方单股 F-Score / SUE / Sloan 权威函数（零 Polars 拼表与无用投影开销）。"""
    inc_p = _select_symbol_pit_periods_from_index(
        pit_index.inc_by_sym.get(ts_code),
        ts_code=ts_code,
        as_of_date=as_of_date,
        value_cols=_INC_VALUE_COLS,
    )
    bs_p = _select_symbol_pit_periods_from_index(
        pit_index.bs_by_sym.get(ts_code),
        ts_code=ts_code,
        as_of_date=as_of_date,
        value_cols=_BS_VALUE_COLS,
    )
    cf_p = _select_symbol_pit_periods_from_index(
        pit_index.cf_by_sym.get(ts_code),
        ts_code=ts_code,
        as_of_date=as_of_date,
        value_cols=_CF_VALUE_COLS,
    )
    fi_p = _select_symbol_pit_periods_from_index(
        pit_index.fi_by_sym.get(ts_code),
        ts_code=ts_code,
        as_of_date=as_of_date,
        value_cols=_FI_VALUE_COLS,
    )
    if not (inc_p or bs_p or cf_p or fi_p):
        return None
    pit_divs = _filter_symbol_pit_dividends_from_index(
        pit_index.div_by_sym.get(ts_code), as_of_date=as_of_date
    )
    f_res = compute_f_score_for_symbol(
        ts_code=ts_code,
        as_of_date=as_of_date,
        sw_l1_code=sw_l1_code,
        income_periods=inc_p,
        bs_periods=bs_p,
        cf_periods=cf_p,
        fi_periods=fi_p,
        pit_dividends=pit_divs,
        dividend_data_available=dividend_data_available,
    )
    sue_res = compute_sue_for_symbol(
        ts_code=ts_code,
        as_of_date=as_of_date,
        income_periods=inc_p,
        fi_periods=fi_p,
    )
    sloan_res = compute_sloan_accrual_for_symbol(
        ts_code=ts_code,
        sw_l1_code=sw_l1_code,
        income_periods=inc_p,
        bs_periods=bs_p,
        cf_periods=cf_p,
    )
    return {
        "f_score_detail": f_res,
        "sue_detail": sue_res,
        "sloan_detail": sloan_res,
        "_inc_periods": inc_p,
        "_bs_periods": bs_p,
        "_cf_periods": cf_p,
    }


def _build_sw_l1_pit_lookup(
    sw_members_df: pl.DataFrame | None,
) -> dict[str, list[tuple[date, date | None, str]]]:
    """按 ts_code 预索引左闭右开申万 L1 区间（in_date <= T < out_date），与 resolve_sw_pit_membership 100% 同构。"""
    if sw_members_df is None or sw_members_df.is_empty():
        return {}
    cols = set(sw_members_df.columns)
    if not {"ts_code", "l1_code", "in_date"}.issubset(cols):
        return {}
    has_out = "out_date" in cols
    sel_cols = ["ts_code", "l1_code", "in_date"] + (["out_date"] if has_out else [])
    sub = sw_members_df.select(sel_cols)
    out: dict[str, list[tuple[date, date | None, str]]] = {}
    for row in sub.iter_rows(named=True):
        sym = row.get("ts_code")
        l1 = row.get("l1_code")
        ind = row.get("in_date")
        if not sym or l1 is None or not isinstance(ind, date):
            continue
        l1_s = str(l1).strip()
        if not l1_s:
            continue
        outd = row.get("out_date") if has_out else None
        outd_v = outd if isinstance(outd, date) else None
        out.setdefault(str(sym), []).append((ind, outd_v, l1_s))
    return out


def _resolve_sw_l1_at_date(
    sym: str,
    as_of: date,
    sw_intervals: dict[str, list[tuple[date, date | None, str]]],
    fallback_map: dict[str, str | None] | None,
) -> str | None:
    """左闭右开 [in_date, out_date) 查 PIT 申万一级行业；同日多行业冲突置 None（严禁盲选）。"""
    if sw_intervals:
        hits = {
            l1
            for ind, outd, l1 in sw_intervals.get(sym, ())
            if ind <= as_of and (outd is None or as_of < outd)
        }
        if len(hits) == 1:
            return next(iter(hits))
        if len(hits) > 1:
            return None
        # 若该股存在 sw_members_df 区间但当日未命中，严格返回 None（不回退静态终态表防前视）
        if sym in sw_intervals:
            return None
    if fallback_map:
        v = fallback_map.get(sym)
        return str(v).strip() if v is not None and str(v).strip() else None
    return None


def build_fundamentals_pit_history_table(
    *,
    as_of_date: date,
    income_df: pl.DataFrame | None = None,
    balancesheet_df: pl.DataFrame | None = None,
    cashflow_df: pl.DataFrame | None = None,
    fina_indicator_df: pl.DataFrame | None = None,
    dividend_df: pl.DataFrame | None = None,
    sw_members_df: pl.DataFrame | None = None,
    sw_l1_by_symbol: dict[str, str | None] | None = None,
    dividend_data_available: bool | None = None,
    preindexed_fin: FundamentalsPitIndex | None = None,
) -> pl.DataFrame:
    """按真实公告/修订事件时点生成保留历史版本的 fundamentals_pit 明细表（P0-07 / R2-P1-19 / R2-P2-18）。

    每当同一 (ts_code, end_date) 在新的 pit_ann_date <= as_of_date 出现首次披露或修订，
    均保留该 pit_ann_date 当时可见的完整报表原列（含 oper_cost / total_liab / total_cur_assets /
    total_cur_liab / total_share / profit_dedt / pit_conflict）及该时点严格 PIT 计算的
    权威 f_score / f_score_pass_mask / f_score_valid_mask / f_score_report_end_date /
    f_score_status / sue / sloan_accrual，绝不覆盖抹除早期公告版本，亦不贴回未来数据。
    """
    from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df

    raw_frames = (
        ("inc", income_df, _INC_VALUE_COLS, True),
        ("bs", balancesheet_df, _BS_VALUE_COLS, True),
        ("cf", cashflow_df, _CF_VALUE_COLS, True),
        ("fi", fina_indicator_df, _FI_VALUE_COLS, False),
    )
    ann_dates_by_key: dict[tuple[str, date], set[date]] = {}
    rows_by_table_key: dict[str, dict[tuple[str, date], list[dict[str, Any]]]] = {
        tag: {} for tag, _, _, _ in raw_frames
    }
    sym_pit_max_end: dict[tuple[str, date], date] = {}
    for tag, df, _, req_cons in raw_frames:
        if df is None or df.is_empty():
            continue
        for row in df.iter_rows(named=True):
            sym = row.get("ts_code")
            ed = row.get("end_date")
            pit_dt = _resolve_pit_ann_date(row)
            if (
                not sym
                or not isinstance(ed, date)
                or pit_dt is None
                or pit_dt > as_of_date
            ):
                continue
            if req_cons:
                rt = row.get("report_type")
                if rt is not None and str(rt).strip() not in ("", "1"):
                    continue
            sym_s = str(sym)
            key = (sym_s, ed)
            ann_dates_by_key.setdefault(key, set()).add(pit_dt)
            rows_by_table_key[tag].setdefault(key, []).append({**row, "_pit": pit_dt})
            prev_max_ed = sym_pit_max_end.get((sym_s, pit_dt))
            if prev_max_ed is None or ed > prev_max_ed:
                sym_pit_max_end[(sym_s, pit_dt)] = ed

    if not ann_dates_by_key:
        return create_empty_polars_df("symbol_details/fundamentals_pit")

    pit_idx = (
        preindexed_fin
        if preindexed_fin is not None
        else build_fundamentals_pit_index(
            income_df=income_df,
            balancesheet_df=balancesheet_df,
            cashflow_df=cashflow_df,
            fina_indicator_df=fina_indicator_df,
            dividend_df=dividend_df,
        )
    )
    sw_intervals = _build_sw_l1_pit_lookup(sw_members_df)
    div_avail = (
        bool(dividend_data_available)
        if dividend_data_available is not None
        else (dividend_df is not None and not dividend_df.is_empty())
    )

    # 每个唯一 (sym, pit_dt) 仅在当日严格 PIT 计算 1 次权威 F-Score / SUE / Sloan
    unique_sym_pits = sorted(sym_pit_max_end.keys())
    pit_factors_cache: dict[tuple[str, date], dict[str, Any] | None] = {}
    for sym_s, pit_dt in unique_sym_pits:
        sw_l1 = _resolve_sw_l1_at_date(sym_s, pit_dt, sw_intervals, sw_l1_by_symbol)
        pit_factors_cache[(sym_s, pit_dt)] = compute_symbol_pit_factors_from_index(
            ts_code=sym_s,
            as_of_date=pit_dt,
            sw_l1_code=sw_l1,
            pit_index=pit_idx,
            dividend_data_available=div_avail,
        )

    def _pick_at(cands: list[dict[str, Any]], cutoff: date, val_cols: tuple[str, ...]):
        elig = [c for c in cands if c["_pit"] <= cutoff]
        if not elig:
            return None
        latest_p = max(c["_pit"] for c in elig)
        same_day = [c for c in elig if c["_pit"] == latest_p]
        chosen, conflict, _ = _resolve_same_day_candidates(same_day, val_cols)
        return chosen, conflict

    out_rows: list[dict[str, Any]] = []
    for (sym, ed), pit_set in sorted(ann_dates_by_key.items()):
        for pit_dt in sorted(pit_set):
            r_inc = _pick_at(
                rows_by_table_key["inc"].get((sym, ed), []),
                pit_dt,
                _INC_VALUE_COLS,
            )
            r_bs = _pick_at(
                rows_by_table_key["bs"].get((sym, ed), []),
                pit_dt,
                _BS_VALUE_COLS,
            )
            r_cf = _pick_at(
                rows_by_table_key["cf"].get((sym, ed), []),
                pit_dt,
                _CF_VALUE_COLS,
            )
            r_fi = _pick_at(
                rows_by_table_key["fi"].get((sym, ed), []),
                pit_dt,
                _FI_VALUE_COLS,
            )
            uf = next(
                (
                    str(r[0].get("update_flag"))
                    for r in (r_inc, r_bs, r_cf, r_fi)
                    if r is not None and r[0].get("update_flag") is not None
                ),
                None,
            )
            liab = (
                _safe_float(r_bs[0].get("total_liab"))
                if (r_bs and not r_bs[1])
                else None
            )
            assets = (
                _safe_float(r_bs[0].get("total_assets"))
                if (r_bs and not r_bs[1])
                else None
            )
            ca = (
                _safe_float(r_bs[0].get("total_cur_assets"))
                if (r_bs and not r_bs[1])
                else None
            )
            cl = (
                _safe_float(r_bs[0].get("total_cur_liab"))
                if (r_bs and not r_bs[1])
                else None
            )
            t_share = (
                _safe_float(r_bs[0].get("total_share"))
                if (r_bs and not r_bs[1])
                else None
            )
            debt_ratio = (
                (liab / assets)
                if (liab is not None and assets is not None and assets > 0)
                else (
                    _safe_float(r_fi[0].get("debt_to_assets"))
                    if (r_fi and not r_fi[1])
                    else None
                )
            )
            cur_ratio = (
                (ca / cl)
                if (ca is not None and cl is not None and cl > 0)
                else (
                    _safe_float(r_fi[0].get("current_ratio"))
                    if (r_fi and not r_fi[1])
                    else None
                )
            )
            # 严格仅三表冲突置 pit_conflict=True（r_fi 冲突仅将其指标列置 None，严禁广播污染三表 F-Score 判定）
            any_conflict = any(
                r is not None and bool(r[1]) for r in (r_inc, r_bs, r_cf)
            )

            fac = pit_factors_cache.get((sym, pit_dt))
            f_val = None
            f_pass_m = None
            f_valid_m = None
            f_rep_ed = None
            f_status = None
            sue_val = None
            sloan_val = None
            if fac is not None:
                f_det = fac["f_score_detail"]
                f_end = f_det.get("report_end_date")
                max_ed_at_pit = sym_pit_max_end.get((sym, pit_dt))
                if f_end is not None and ed == f_end:
                    f_val = f_det.get("f_score")
                    f_pass_m, f_valid_m = encode_f_score_masks(f_det)
                    f_rep_ed = f_end
                    f_status = f_det.get("status")
                elif f_end is None and ed == max_ed_at_pit:
                    f_val = None
                    f_pass_m, f_valid_m = 0, 0
                    f_rep_ed = None
                    f_status = f_det.get("status")
                sue_det = fac["sue_detail"]
                if sue_det.get("report_end_date") == ed:
                    sue_val = sue_det.get("sue")
                sloan_det = fac["sloan_detail"]
                if sloan_det.get("report_end_date") == ed:
                    sloan_val = sloan_det.get("sloan_accrual")

            out_rows.append(
                {
                    "ts_code": sym,
                    "end_date": ed,
                    "pit_ann_date": pit_dt,
                    "update_flag": uf,
                    "revenue": (
                        _safe_float(r_inc[0].get("revenue"))
                        if (r_inc and not r_inc[1])
                        else None
                    ),
                    "oper_cost": (
                        _safe_float(r_inc[0].get("oper_cost"))
                        if (r_inc and not r_inc[1])
                        else None
                    ),
                    "n_income_attr_p": (
                        _safe_float(r_inc[0].get("n_income_attr_p"))
                        if (r_inc and not r_inc[1])
                        else None
                    ),
                    "n_cashflow_act": (
                        _safe_float(r_cf[0].get("n_cashflow_act"))
                        if (r_cf and not r_cf[1])
                        else None
                    ),
                    "total_assets": assets,
                    "total_liab": liab,
                    "total_cur_assets": ca,
                    "total_cur_liab": cl,
                    "total_share": t_share,
                    "profit_dedt": (
                        _safe_float(r_fi[0].get("profit_dedt"))
                        if (r_fi and not r_fi[1])
                        else None
                    ),
                    "roe": (
                        _safe_float(r_fi[0].get("roe"))
                        if (r_fi and not r_fi[1])
                        else None
                    ),
                    "debt_to_assets": debt_ratio,
                    "current_ratio": cur_ratio,
                    "grossprofit_margin": (
                        _safe_float(r_fi[0].get("grossprofit_margin"))
                        if (r_fi and not r_fi[1])
                        else None
                    ),
                    "pit_conflict": any_conflict,
                    "f_score": f_val,
                    "f_score_pass_mask": f_pass_m,
                    "f_score_valid_mask": f_valid_m,
                    "f_score_report_end_date": f_rep_ed,
                    "f_score_status": f_status,
                    "sue": sue_val,
                    "sloan_accrual": sloan_val,
                }
            )
    return sanitize_df(
        pl.DataFrame(out_rows, infer_schema_length=None),
        "symbol_details/fundamentals_pit",
    )
