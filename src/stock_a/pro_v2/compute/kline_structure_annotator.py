"""【V3.2 核心引擎 3】单股 K 线按需纯函数结构注解器（零落盘、QFQ 坐标、< 3ms）。

严格遵循 TDD §4.4 与 PRD §3.4 全部冻结规格：
1. 固定基于 `<= end_date (T)` 的最近至多 250 根 `ACTUAL` 日 K 计算，独立于前端显示 `limit`；
   返回全部有效结构并显式标注 `in_visible_window: bool`。
2. 仅在 `QFQ`（`FORWARD_ADJUSTED`）坐标下计算；若 `T` 日缺可用正有限 `adj_factor`（`anchor_adj_factor`），
   立即返回 `status = "COORD_SCALE_UNAVAILABLE"` 且 0 条伪注解。
3. 四类结构注解：
   - `SWING_HIGH / SWING_LOW`：窗口 `[i-2..i+2]`（`2 <= i <= N - 3`，末端 2 根绝不提前确认），
     最右侧唯一极值（如 `[9,10,10,9,8]` 唯一在第二个 `10` 成顶），显式返回 `confirmed_at_date = trade_date[i+2]`，
     高低点各自按时间降序返回最近至多 6 个；
   - `BOX_SUPPORT / BOX_RESISTANCE`：严格不含 `T` 日的前 20 / 60 根 `ACTUAL`（遇 `DATA_MISSING` 截断不足不输出），
     警戒线 `guard_low = box_low - 0.50 * atr20(T)`，`close(T) < guard_low` 标 `BROKEN`（否则 `INTACT`），
     触碰次数定义为窗内 `low[k] <= box_low + 0.10 * atr20(T)` 或 `high[k] >= box_high - 0.10 * atr20(T)` 的 `ACTUAL` 根数；
   - `UNFILLED_GAP_UP / UNFILLED_GAP_DOWN`：近 120 根相邻 `ACTUAL`（允许跨 `SUSPENDED`，严禁跨 `DATA_MISSING`），
     容差 `eps = max(1e-6 * ref, 0.005 * adj[i] / adj[T])` 防除权 1-ULP 与最小跳动幽灵缺口，
     区分 `FILLED / PARTIAL_FILLED / UNFILLED / FILL_STATE_UNKNOWN`（含 `DATA_MISSING` 未完全回补标 `FILL_STATE_UNKNOWN` 并排除），
     上下双向合计按发生日降序返回未完全回补的最近至多 4 个；
   - `VOLUME_BAR_SUPPORT`：近 60 根 `ACTUAL` 满足 `close > open & amount_ratio20 >= 1.5 & clv >= 0.70 & pct_chg >= 0.03`，
     支撑带 `[open, (open + close) / 2]`，后续 `ACTUAL` 日 `close < open` 失效，含 `DATA_MISSING` 未见跌破标 `UNKNOWN` 并排除，
     按发生日降序返回未跌破的最近至多 3 条。
4. 周/月 K 线视图仅做日 K 锚点日期落入对应周/月柱的只读投影（标 `source_period = 'daily'`，同柱多锚按数组返回）。
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    KLINE_ANNOT_MAX_BARS,
    KLINE_BOX_GUARD_ATR_MULT,
    KLINE_BOX_TOUCH_ATR_MULT,
    KLINE_BOX_WINDOWS,
    KLINE_GAP_LOOKBACK,
    KLINE_GAP_MAX_ITEMS,
    KLINE_GAP_REL_EPS,
    KLINE_GAP_TICK_HALF_YUAN,
    KLINE_SWING_HALF_WINDOW,
    KLINE_SWING_MAX_EACH,
    KLINE_VOL_BAR_LOOKBACK,
    KLINE_VOL_BAR_MAX_ITEMS,
    KLINE_VOL_BAR_MIN_AMR20,
    KLINE_VOL_BAR_MIN_CLV,
    KLINE_VOL_BAR_MIN_PCT_CHG,
)


def _finite_pos(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if (math.isfinite(f) and f > 0.0) else None


def _finite_float(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _parse_date(v: Any) -> date | None:
    if isinstance(v, date):
        return v
    if isinstance(v, str) and v:
        try:
            return date.fromisoformat(v[:10])
        except ValueError:
            return None
    return None


def _in_visible(
    anchor_start: date,
    anchor_end: date,
    vis_start: date | None,
    vis_end: date | None,
) -> bool:
    if vis_start is None and vis_end is None:
        return True
    if vis_start is not None and anchor_end < vis_start:
        return False
    if vis_end is not None and anchor_start > vis_end:
        return False
    return True


def _project_annotations_to_period_bars(
    annotations: list[dict[str, Any]],
    period_bars: Sequence[Mapping[str, Any]] | None,
) -> dict[str, list[dict[str, Any]]]:
    """将日 K 结构锚点按日期落入对应周/月柱的只读投影（同柱多锚按数组返回）。"""
    if not annotations or not period_bars:
        return {}

    buckets: list[tuple[date, date, str]] = []
    for bar in period_bars:
        b_td = _parse_date(bar.get("trade_date") or bar.get("period_end_date"))
        b_start = _parse_date(
            bar.get("period_start_date")
            or bar.get("period_start")
            or bar.get("start_date")
            or b_td
        )
        b_end = _parse_date(bar.get("period_end_date") or bar.get("end_date") or b_td)
        if b_td is None or b_start is None or b_end is None:
            continue
        buckets.append((b_start, b_end, b_td.isoformat()))

    if not buckets:
        return {}

    projected: dict[str, list[dict[str, Any]]] = {}
    for ann in annotations:
        anchor_d = _parse_date(ann.get("anchor_date"))
        if anchor_d is None:
            continue
        for b_start, b_end, bar_key in buckets:
            if b_start <= anchor_d <= b_end:
                projected.setdefault(bar_key, []).append(
                    {
                        **ann,
                        "source_period": "daily",
                        "projected_bar_date": bar_key,
                    }
                )
                break
    return projected


def compute_kline_structure_annotations(
    bars_df: pl.DataFrame,
    *,
    end_date: date | None = None,
    anchor_adj_factor: float | None = None,
    visible_start_date: date | None = None,
    visible_end_date: date | None = None,
    period: str = "daily",
    period_bars: Sequence[Mapping[str, Any]] | None = None,
    coord: str = "QFQ",
    max_bars: int = KLINE_ANNOT_MAX_BARS,
) -> dict[str, Any]:
    """按需纯函数计算单股 K 线四类结构注解（零落盘、独立于前端 limit）。

    返回结构：
    ```python
    {
        "status": "READY" | "COORD_SCALE_UNAVAILABLE" | "LEGALLY_EMPTY",
        "coord": "QFQ",
        "source_period": "daily",
        "target_period": "daily" | "weekly" | "monthly",
        "end_date": "YYYY-MM-DD" | None,
        "anchor_adj_factor": float | None,
        "actual_bar_count": int,
        "annotations": [...],
        "swing_highs": [...],
        "swing_lows": [...],
        "boxes": [...],
        "gaps": [...],
        "volume_bars": [...],
        "period_projections": {...},  # 仅 weekly/monthly 且提供 period_bars 时填充
    }
    ```
    """
    coord_norm = str(coord or "QFQ").strip().upper()
    period_norm = str(period or "daily").strip().lower()

    def _empty_result(
        status: str,
        *,
        resolved_end: date | None = None,
        adj_t: float | None = None,
        actual_cnt: int = 0,
    ) -> dict[str, Any]:
        return {
            "status": status,
            "coord": coord_norm,
            "source_period": "daily",
            "target_period": period_norm,
            "end_date": resolved_end.isoformat() if resolved_end else None,
            "anchor_adj_factor": adj_t,
            "actual_bar_count": actual_cnt,
            "annotations": [],
            "swing_highs": [],
            "swing_lows": [],
            "boxes": [],
            "gaps": [],
            "volume_bars": [],
            "period_projections": {},
        }

    if coord_norm not in ("QFQ", "FORWARD_ADJUSTED"):
        return _empty_result("COORD_SCALE_UNAVAILABLE", resolved_end=end_date)

    # R2-P1-06：若空序列且未提供合法锚定复权因子，诚实返 COORD_SCALE_UNAVAILABLE（对齐外层 get_kline）
    if bars_df is None or bars_df.is_empty():
        if anchor_adj_factor is None or _finite_pos(anchor_adj_factor) is None:
            return _empty_result("COORD_SCALE_UNAVAILABLE", resolved_end=end_date)
        return _empty_result("LEGALLY_EMPTY", resolved_end=end_date)

    df = bars_df.with_columns(pl.col("trade_date").cast(pl.Date)).sort("trade_date")
    if end_date is not None:
        df = df.filter(pl.col("trade_date") <= end_date)
    if df.is_empty():
        return _empty_result("LEGALLY_EMPTY", resolved_end=end_date)

    rows = df.to_dicts()
    resolved_end = end_date or _parse_date(rows[-1].get("trade_date"))
    if resolved_end is None:
        return _empty_result("LEGALLY_EMPTY")

    # 1) 解析 T 日（end_date）QFQ 锚定复权因子；缺可用复权因子立即返 COORD_SCALE_UNAVAILABLE
    adj_t = _finite_pos(anchor_adj_factor)
    if adj_t is None:
        # 严格检查 T 日对应行是否具有正有限 adj_factor
        for r in reversed(rows):
            rd = _parse_date(r.get("trade_date"))
            if rd == resolved_end:
                adj_t = _finite_pos(r.get("adj_factor"))
                break
            if rd is not None and rd < resolved_end:
                break
    if adj_t is None:
        return _empty_result("COORD_SCALE_UNAVAILABLE", resolved_end=resolved_end)

    # 2) 遍历原始序列（含 SUSPENDED 与 DATA_MISSING），提取全部 ACTUAL 柱及精确 DATA_MISSING 障碍计数
    actual_records: list[dict[str, Any]] = []
    missing_counter = 0
    prev_missing_cumsum: int | None = None
    has_missing_after_last_actual = False

    for r in rows:
        td = _parse_date(r.get("trade_date"))
        if td is None:
            continue
        state = str(r.get("bar_state") or "").strip().upper()
        row_mc = r.get("missing_cumsum")
        if row_mc is not None:
            try:
                cur_mc = int(row_mc)
            except (TypeError, ValueError):
                cur_mc = None
        else:
            cur_mc = None

        if state in ("DATA_MISSING", "UNKNOWN", ""):
            missing_counter += 1
            if actual_records:
                has_missing_after_last_actual = True
            if cur_mc is not None:
                prev_missing_cumsum = cur_mc
            continue
        if state == "SUSPENDED":
            if cur_mc is not None:
                if prev_missing_cumsum is not None and cur_mc > prev_missing_cumsum:
                    missing_counter += cur_mc - prev_missing_cumsum
                    if actual_records:
                        has_missing_after_last_actual = True
                prev_missing_cumsum = cur_mc
            continue
        if state != "ACTUAL":
            continue

        # 同步感知外部面板已累计的 missing_cumsum 跳跃（防止输入已裁剪掉 DATA_MISSING 行但保留了 missing_cumsum）
        if cur_mc is not None:
            if prev_missing_cumsum is not None and cur_mc > prev_missing_cumsum:
                missing_counter += cur_mc - prev_missing_cumsum
            prev_missing_cumsum = cur_mc

        adj_i = _finite_pos(r.get("adj_factor"))
        hfq_o = _finite_pos(r.get("hfq_open"))
        hfq_h = _finite_pos(r.get("hfq_high"))
        hfq_l = _finite_pos(r.get("hfq_low"))
        hfq_c = _finite_pos(r.get("hfq_close"))
        if (
            hfq_o is None or hfq_h is None or hfq_l is None or hfq_c is None
        ) and adj_i is not None:
            ro = _finite_pos(r.get("raw_open"))
            rh = _finite_pos(r.get("raw_high"))
            rl = _finite_pos(r.get("raw_low"))
            rc = _finite_pos(r.get("raw_close"))
            if ro is not None and rh is not None and rl is not None and rc is not None:
                hfq_o = ro * adj_i
                hfq_h = rh * adj_i
                hfq_l = rl * adj_i
                hfq_c = rc * adj_i

        if (
            adj_i is None
            or hfq_o is None
            or hfq_h is None
            or hfq_l is None
            or hfq_c is None
        ):
            # ACTUAL 行缺价或复权因子视作障碍
            missing_counter += 1
            if actual_records:
                has_missing_after_last_actual = True
            continue

        inv_adj_t = 1.0 / adj_t
        q_o = hfq_o * inv_adj_t
        q_h = hfq_h * inv_adj_t
        q_l = hfq_l * inv_adj_t
        q_c = hfq_c * inv_adj_t
        hfq_atr20 = _finite_pos(r.get("hfq_atr20"))
        q_atr20 = (hfq_atr20 * inv_adj_t) if hfq_atr20 is not None else None

        pct_v = _finite_float(r.get("pct_chg"))
        if pct_v is None:
            rc = _finite_pos(r.get("raw_close"))
            rpc = _finite_pos(r.get("raw_pre_close"))
            if rc is not None and rpc is not None:
                pct_v = rc / rpc - 1.0
            else:
                pct_v = _finite_float(r.get("ret1"))

        actual_records.append(
            {
                "trade_date": td,
                "adj_factor": adj_i,
                "open": q_o,
                "high": q_h,
                "low": q_l,
                "close": q_c,
                "atr20": q_atr20,
                "amount_ratio20": _finite_float(r.get("amount_ratio20")),
                "clv": _finite_float(r.get("clv")),
                "pct_chg": pct_v,
                "miss_prefix": missing_counter,
            }
        )
        has_missing_after_last_actual = False

    if not actual_records:
        return _empty_result(
            "LEGALLY_EMPTY", resolved_end=resolved_end, adj_t=adj_t, actual_cnt=0
        )

    # 固定截取最近至多 max_bars (250) 根 ACTUAL，完全独立于前端 limit
    if len(actual_records) > max_bars:
        actual_records = actual_records[-max_bars:]

    n = len(actual_records)
    dates = [rec["trade_date"] for rec in actual_records]
    opens = [rec["open"] for rec in actual_records]
    highs = [rec["high"] for rec in actual_records]
    lows = [rec["low"] for rec in actual_records]
    closes = [rec["close"] for rec in actual_records]
    adjs = [rec["adj_factor"] for rec in actual_records]
    miss_p = [rec["miss_prefix"] for rec in actual_records]

    def _has_missing_in_span(idx_a: int, idx_b: int) -> bool:
        """检查 actual_records[idx_a .. idx_b] 之间是否存在 DATA_MISSING 断档。"""
        return miss_p[idx_b] > miss_p[idx_a]

    # -------------------------------------------------------------------------
    # 结构 1：SWING_HIGH / SWING_LOW（最右侧唯一极值 + 右 2 确认日）
    # -------------------------------------------------------------------------
    hw = KLINE_SWING_HALF_WINDOW  # 2
    swing_highs: list[dict[str, Any]] = []
    swing_lows: list[dict[str, Any]] = []
    if n >= 2 * hw + 1:
        for i in range(hw, n - hw):
            if _has_missing_in_span(i - hw, i + hw):
                continue
            hi = highs[i]
            win_h = highs[i - hw : i + hw + 1]
            if (
                hi >= highs[i - 2]
                and hi >= highs[i - 1]
                and hi > highs[i + 1]
                and hi > highs[i + 2]
                and hi > min(win_h)
            ):
                d_anchor = dates[i]
                d_conf = dates[i + hw]
                swing_highs.append(
                    {
                        "kind": "SWING_HIGH",
                        "anchor_date": d_anchor.isoformat(),
                        "confirmed_at_date": d_conf.isoformat(),
                        "price": round(hi, 6),
                        "in_visible_window": _in_visible(
                            d_anchor, d_anchor, visible_start_date, visible_end_date
                        ),
                        "source_period": "daily",
                    }
                )
            lo = lows[i]
            win_l = lows[i - hw : i + hw + 1]
            if (
                lo <= lows[i - 2]
                and lo <= lows[i - 1]
                and lo < lows[i + 1]
                and lo < lows[i + 2]
                and lo < max(win_l)
            ):
                d_anchor = dates[i]
                d_conf = dates[i + hw]
                swing_lows.append(
                    {
                        "kind": "SWING_LOW",
                        "anchor_date": d_anchor.isoformat(),
                        "confirmed_at_date": d_conf.isoformat(),
                        "price": round(lo, 6),
                        "in_visible_window": _in_visible(
                            d_anchor, d_anchor, visible_start_date, visible_end_date
                        ),
                        "source_period": "daily",
                    }
                )
    swing_highs.reverse()
    swing_highs = swing_highs[:KLINE_SWING_MAX_EACH]
    swing_lows.reverse()
    swing_lows = swing_lows[:KLINE_SWING_MAX_EACH]

    # -------------------------------------------------------------------------
    # 结构 2：BOX_SUPPORT / BOX_RESISTANCE（严格不含 T 日的前 20 / 60 根 ACTUAL）
    # -------------------------------------------------------------------------
    boxes: list[dict[str, Any]] = []
    end_is_actual = (dates[-1] == resolved_end) and (not has_missing_after_last_actual)
    atr20_t = actual_records[-1]["atr20"] if end_is_actual else None
    if end_is_actual and atr20_t is not None and atr20_t > 0.0:
        close_t = closes[-1]
        for win_bars in KLINE_BOX_WINDOWS:
            # 严格不含 T 日（下标 n-1）：窗为 [n - 1 - win_bars .. n - 2] 共 win_bars 根
            if n < win_bars + 1:
                continue
            start_i = n - 1 - win_bars
            end_i = n - 2
            # 窗内及直至 T 日遇 DATA_MISSING 截断则不输出该周期箱体
            if _has_missing_in_span(start_i, n - 1):
                continue

            box_low = min(lows[start_i : end_i + 1])
            box_high = max(highs[start_i : end_i + 1])
            guard_low = box_low - KLINE_BOX_GUARD_ATR_MULT * atr20_t
            guard_high = box_high + KLINE_BOX_GUARD_ATR_MULT * atr20_t
            support_status = "BROKEN" if close_t < guard_low else "INTACT"
            resist_status = "BROKEN" if close_t > guard_high else "INTACT"

            tol = KLINE_BOX_TOUCH_ATR_MULT * atr20_t
            sup_touches = sum(
                1 for k in range(start_i, end_i + 1) if lows[k] <= box_low + tol
            )
            res_touches = sum(
                1 for k in range(start_i, end_i + 1) if highs[k] >= box_high - tol
            )

            d_start = dates[start_i]
            d_end = dates[end_i]
            in_vis = _in_visible(
                d_start, dates[-1], visible_start_date, visible_end_date
            )

            boxes.append(
                {
                    "kind": "BOX_SUPPORT",
                    "window_bars": win_bars,
                    "anchor_date": d_end.isoformat(),
                    "start_date": d_start.isoformat(),
                    "end_date": d_end.isoformat(),
                    "price": round(box_low, 6),
                    "guard_low": round(guard_low, 6),
                    "status": support_status,
                    "touch_count": sup_touches,
                    "in_visible_window": in_vis,
                    "source_period": "daily",
                }
            )
            boxes.append(
                {
                    "kind": "BOX_RESISTANCE",
                    "window_bars": win_bars,
                    "anchor_date": d_end.isoformat(),
                    "start_date": d_start.isoformat(),
                    "end_date": d_end.isoformat(),
                    "price": round(box_high, 6),
                    "guard_high": round(guard_high, 6),
                    "status": resist_status,
                    "touch_count": res_touches,
                    "in_visible_window": in_vis,
                    "source_period": "daily",
                }
            )

    # -------------------------------------------------------------------------
    # 结构 3：UNFILLED_GAP_UP / UNFILLED_GAP_DOWN（近 120 根、容差防除权幽灵缺口）
    # -------------------------------------------------------------------------
    gaps: list[dict[str, Any]] = []
    gap_scan_start = max(1, n - KLINE_GAP_LOOKBACK)
    for i in range(gap_scan_start, n):
        # 允许跨 SUSPENDED，严禁跨 DATA_MISSING
        if _has_missing_in_span(i - 1, i):
            continue

        tick_eps = KLINE_GAP_TICK_HALF_YUAN * (adjs[i] / adj_t)
        eps_up = max(KLINE_GAP_REL_EPS * highs[i - 1], tick_eps)
        eps_dn = max(KLINE_GAP_REL_EPS * lows[i - 1], tick_eps)

        # 向上缺口：low[i] > high[i-1] + eps_up
        if lows[i] > highs[i - 1] + eps_up:
            g_low = highs[i - 1]
            g_high = lows[i]
            # R2-P2-05：回补判定加相对浮点容差，防复权缩放产生 1e-16~1e-14 正尾差将精准回补误留为 PARTIAL_FILLED
            fill_tol_low = max(1e-9 * abs(g_low), 1e-12)
            fill_tol_high = max(1e-9 * abs(g_high), 1e-12)
            saw_missing = False
            filled = False
            min_low = float("inf")
            for j in range(i + 1, n):
                if _has_missing_in_span(j - 1, j):
                    saw_missing = True
                if lows[j] <= g_low + fill_tol_low:
                    filled = True
                    break
                if lows[j] < min_low:
                    min_low = lows[j]
            if not filled:
                if has_missing_after_last_actual:
                    saw_missing = True
                if saw_missing:
                    # 含 DATA_MISSING 且此前未完全回补 -> FILL_STATE_UNKNOWN 并排除
                    continue
                fill_state = (
                    "PARTIAL_FILLED" if min_low < g_high - fill_tol_high else "UNFILLED"
                )
                d_anchor = dates[i]
                gaps.append(
                    {
                        "kind": "UNFILLED_GAP_UP",
                        "anchor_date": d_anchor.isoformat(),
                        "prev_date": dates[i - 1].isoformat(),
                        "gap_low": round(g_low, 6),
                        "gap_high": round(g_high, 6),
                        "fill_state": fill_state,
                        "in_visible_window": _in_visible(
                            d_anchor, d_anchor, visible_start_date, visible_end_date
                        ),
                        "source_period": "daily",
                    }
                )
        # 向下缺口：high[i] < low[i-1] - eps_dn
        elif highs[i] < lows[i - 1] - eps_dn:
            g_low = highs[i]
            g_high = lows[i - 1]
            # R2-P2-05：回补判定加相对浮点容差，防复权缩放产生 1e-16~1e-14 负尾差将精准回补误留为 PARTIAL_FILLED
            fill_tol_low = max(1e-9 * abs(g_low), 1e-12)
            fill_tol_high = max(1e-9 * abs(g_high), 1e-12)
            saw_missing = False
            filled = False
            max_high = float("-inf")
            for j in range(i + 1, n):
                if _has_missing_in_span(j - 1, j):
                    saw_missing = True
                if highs[j] >= g_high - fill_tol_high:
                    filled = True
                    break
                if highs[j] > max_high:
                    max_high = highs[j]
            if not filled:
                if has_missing_after_last_actual:
                    saw_missing = True
                if saw_missing:
                    continue
                fill_state = (
                    "PARTIAL_FILLED" if max_high > g_low + fill_tol_low else "UNFILLED"
                )
                d_anchor = dates[i]
                gaps.append(
                    {
                        "kind": "UNFILLED_GAP_DOWN",
                        "anchor_date": d_anchor.isoformat(),
                        "prev_date": dates[i - 1].isoformat(),
                        "gap_low": round(g_low, 6),
                        "gap_high": round(g_high, 6),
                        "fill_state": fill_state,
                        "in_visible_window": _in_visible(
                            d_anchor, d_anchor, visible_start_date, visible_end_date
                        ),
                        "source_period": "daily",
                    }
                )
    gaps.reverse()
    gaps = gaps[:KLINE_GAP_MAX_ITEMS]

    # -------------------------------------------------------------------------
    # 结构 4：VOLUME_BAR_SUPPORT（近 60 根放量强阳线支撑带，未跌破至多 3 条）
    # -------------------------------------------------------------------------
    volume_bars: list[dict[str, Any]] = []
    vol_scan_start = max(0, n - KLINE_VOL_BAR_LOOKBACK)
    for i in range(vol_scan_start, n):
        rec = actual_records[i]
        o_i = opens[i]
        c_i = closes[i]
        amr_i = rec["amount_ratio20"]
        clv_i = rec["clv"]
        pct_i = rec["pct_chg"]
        if (
            c_i <= o_i
            or amr_i is None
            or amr_i < KLINE_VOL_BAR_MIN_AMR20
            or clv_i is None
            or clv_i < KLINE_VOL_BAR_MIN_CLV
            or pct_i is None
            or pct_i < KLINE_VOL_BAR_MIN_PCT_CHG
        ):
            continue

        broken = False
        saw_missing = False
        tol_o = max(1e-9 * abs(o_i), 1e-12)
        for j in range(i + 1, n):
            if _has_missing_in_span(j - 1, j):
                saw_missing = True
            if closes[j] < o_i - tol_o:
                broken = True
                break
        if broken:
            continue
        if has_missing_after_last_actual:
            saw_missing = True
        if saw_missing:
            # 后续含 DATA_MISSING 且未见跌破 -> UNKNOWN 并排除出已核支撑
            continue

        d_anchor = dates[i]
        volume_bars.append(
            {
                "kind": "VOLUME_BAR_SUPPORT",
                "anchor_date": d_anchor.isoformat(),
                "zone_low": round(o_i, 6),
                "zone_high": round(0.5 * (o_i + c_i), 6),
                "status": "INTACT",
                "amount_ratio20": round(amr_i, 4),
                "clv": round(clv_i, 4),
                "pct_chg": round(pct_i, 6),
                "in_visible_window": _in_visible(
                    d_anchor, d_anchor, visible_start_date, visible_end_date
                ),
                "source_period": "daily",
            }
        )
    volume_bars.reverse()
    volume_bars = volume_bars[:KLINE_VOL_BAR_MAX_ITEMS]

    annotations = swing_highs + swing_lows + boxes + gaps + volume_bars
    period_projections = (
        _project_annotations_to_period_bars(annotations, period_bars)
        if period_norm in ("weekly", "monthly")
        else {}
    )

    return {
        "status": "READY",
        "coord": coord_norm,
        "source_period": "daily",
        "target_period": period_norm,
        "end_date": resolved_end.isoformat(),
        "anchor_adj_factor": adj_t,
        "actual_bar_count": n,
        "annotations": annotations,
        "swing_highs": swing_highs,
        "swing_lows": swing_lows,
        "boxes": boxes,
        "gaps": gaps,
        "volume_bars": volume_bars,
        "period_projections": period_projections,
    }


__all__ = ["compute_kline_structure_annotations"]
