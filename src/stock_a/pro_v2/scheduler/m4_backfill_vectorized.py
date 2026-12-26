"""M4 跨日严格 PIT 向量化 / 事件驱动回填引擎（R2-P0-08 根治 O(N×T²) 与 825 万 Python dict）。

核心设计（0-ULP / 逐位严格等价于逐日调用 `evaluate_symbol_five_lights_and_three_positives`）：
- 单次排序 + NumPy 紧凑输出数组（825 万行输出总堆内存 ~173 MB，对比原 825 万 Python dict >5 GB 降 30×）；
- `st_warning`（bit 2）：纯向量化位运算；
- `high_pledge`（bit 0）：Polars `join_asof(backward)` + 10 自然日有效期门控；
- `block_discount`（bit 3）：事件表预评估整数分深折价 + Numba 30 自然日双指针滑窗（单调存在性 HIT 优先）；
- `inst_net_buy_5d`（pos bit 1）：稀疏 1D 龙虎榜仅向未来 5 个官方会话累加 + 切片二分回填；
- `holder_num_decline_2q`（pos bit 2）：仅在股东户数公告日调用官方 `evaluate_holder_num_decline_2q` + `join_asof`；
- `active_repurchase`（pos bit 0）：仅在 `{ann_date, ann_date + 90d}` 关键变化日调用官方 `evaluate_active_repurchase` + `join_asof`；
- `heavy_reduction`（bit 1）：仅在 `{ann_date, ann_date + 90d}`（含远期 `close_date` 守卫）关键变化日调用官方
  `evaluate_heavy_reduction`（零拷贝按需 `bisect` 流通股本）+ `join_asof`；
- 财报三维（`f_score / sue / sloan_accrual`）+ `cashflow_anomaly`（bit 4）：
  按 `ts_code` 预分区表 + 事件驱动脏股增量刷新 + 5,500 长度状态数组按日切片向量化回填。
"""

from __future__ import annotations

from bisect import bisect_right
from datetime import date, timedelta
import math
from typing import Any

import numpy as np
import polars as pl

from stock_a.pro_v2.compute.chips_lights_engine import (
    evaluate_active_repurchase,
    evaluate_cashflow_anomaly,
    evaluate_heavy_reduction,
    evaluate_holder_num_decline_2q,
)
from stock_a.pro_v2.compute.financial_pit_engine import (
    FundamentalsPitIndex,
    build_fundamentals_pit_index,
    compute_symbol_pit_factors_from_index,
    winsorize_sue_cross_section,
)
from stock_a.pro_v2.compute.fund_flow_engine import is_deep_discount_exact
from stock_a.pro_v2.compute.thresholds import (
    BLOCK_DISCOUNT_WINDOW_DAYS,
    HEAVY_REDUCTION_WINDOW_DAYS,
    INST_NET_BUY_LOOKBACK_SESSIONS,
    PLEDGE_MAX_AGE_DAYS,
    PLEDGE_RISK_RATIO_THRESHOLD,
    REPURCHASE_WINDOW_DAYS,
)

try:
    from numba import njit
except ImportError:  # pragma: no cover

    def njit(*_args: Any, **_kwargs: Any) -> Any:
        def _dec(fn: Any) -> Any:
            return fn

        return _dec


# 状态编码：0=UNKNOWN / NOT_APPLICABLE, 1=CLEAR, 2=HIT
_ST_UNKNOWN = np.int8(0)
_ST_CLEAR = np.int8(1)
_ST_HIT = np.int8(2)


def _status_to_code(status: str | None) -> int:
    if status == "HIT":
        return 2
    if status == "CLEAR":
        return 1
    return 0


def _group_rows_by_ts_code(df: pl.DataFrame) -> dict[str, list[dict[str, Any]]]:
    if df is None or df.is_empty() or "ts_code" not in df.columns:
        return {}
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in df.with_columns(pl.col("ts_code").cast(pl.String)).to_dicts():
        sym = row.get("ts_code")
        if sym:
            bucket = grouped.get(sym)
            if bucket is None:
                grouped[sym] = [row]
            else:
                bucket.append(row)
    return grouped


@njit(cache=True)
def _eval_block_window_nb(
    cs_sym_starts: np.ndarray,
    cs_sym_ends: np.ndarray,
    cs_td_ords: np.ndarray,
    cs_day_idx: np.ndarray,
    cs_is_bj: np.ndarray,
    ev_sym_starts: np.ndarray,
    ev_sym_ends: np.ndarray,
    ev_td_ords: np.ndarray,
    ev_has_deep: np.ndarray,
    ev_has_unv: np.ndarray,
    day_bt_ready: np.ndarray,
    window_days: int,
) -> tuple[np.ndarray, np.ndarray]:
    """按股票排序视图双指针计算近 30 自然日大宗深折价风险位（严格遵循单调存在性 HIT 优先）。"""
    n = cs_td_ords.shape[0]
    out_flags = np.zeros(n, dtype=np.uint8)
    out_valid = np.zeros(n, dtype=np.uint8)
    n_syms = cs_sym_starts.shape[0]
    span = window_days - 1

    for sid in range(n_syms):
        cs_s = cs_sym_starts[sid]
        cs_e = cs_sym_ends[sid]
        if cs_s >= cs_e:
            continue
        ev_s = ev_sym_starts[sid]
        ev_e = ev_sym_ends[sid]
        if ev_s >= ev_e:
            # 无任何大宗记录：全窗就绪 -> CLEAR，否则 UNKNOWN
            for p in range(cs_s, cs_e):
                if not cs_is_bj[p] and day_bt_ready[cs_day_idx[p]]:
                    out_valid[p] = np.uint8(0x08)
            continue

        lo = ev_s
        hi = ev_s
        deep_cnt = 0
        unv_cnt = 0
        for p in range(cs_s, cs_e):
            td = cs_td_ords[p]
            win_lo = td - span
            while hi < ev_e and ev_td_ords[hi] <= td:
                if ev_has_deep[hi]:
                    deep_cnt += 1
                if ev_has_unv[hi]:
                    unv_cnt += 1
                hi += 1
            while lo < hi and ev_td_ords[lo] < win_lo:
                if ev_has_deep[lo]:
                    deep_cnt -= 1
                if ev_has_unv[lo]:
                    unv_cnt -= 1
                lo += 1
            if cs_is_bj[p]:
                continue
            if deep_cnt > 0:
                out_valid[p] = np.uint8(0x08)
                out_flags[p] = np.uint8(0x08)
            elif unv_cnt == 0 and day_bt_ready[cs_day_idx[p]]:
                out_valid[p] = np.uint8(0x08)

    return out_flags, out_valid


def _build_sorted_series_by_sym(
    src_df: pl.DataFrame | None, val_col: str, scope_syms: set[str] | None = None
) -> dict[str, tuple[list[date], list[float]]]:
    if src_df is None or src_df.is_empty() or val_col not in src_df.columns:
        return {}
    work = src_df.select(
        pl.col("ts_code").cast(pl.String),
        pl.col("trade_date").cast(pl.Date),
        pl.col(val_col).cast(pl.Float64, strict=False).alias("_v"),
    ).filter(
        pl.col("ts_code").is_not_null()
        & (pl.col("ts_code") != "")
        & pl.col("trade_date").is_not_null()
        & pl.col("_v").is_not_null()
        & pl.col("_v").is_finite()
        & (pl.col("_v") > 0)
    )
    if scope_syms is not None:
        if not scope_syms:
            return {}
        work = work.filter(pl.col("ts_code").is_in(sorted(scope_syms)))
    if work.is_empty():
        return {}
    agg = (
        work.unique(subset=["ts_code", "trade_date"], keep="last")
        .sort(["ts_code", "trade_date"])
        .group_by("ts_code", maintain_order=False)
        .agg(pl.col("trade_date").alias("_dates"), pl.col("_v").alias("_vals"))
    )
    return {
        sym: (ds, vs)
        for sym, ds, vs in zip(
            agg["ts_code"].to_list(),
            agg["_dates"].to_list(),
            agg["_vals"].to_list(),
        )
    }


def _apply_asof_event_status(
    *,
    cs_sym_sorted: pl.DataFrame,
    events_df: pl.DataFrame,
    status_col: str,
    default_when_no_event: int,
    day_ready_arr: np.ndarray,
    bit_mask: int,
    out_flags: np.ndarray,
    out_valid: np.ndarray,
) -> None:
    """将按 (ts_code, _ev_date) 构造的分段常值事件表经一次 `join_asof` 贴回原始行序的位掩码数组。"""
    orig_pos = cs_sym_sorted["_orig_pos"].to_numpy()
    day_idx_s = cs_sym_sorted["_day_idx"].to_numpy()
    is_bj_s = cs_sym_sorted["_is_bj"].to_numpy()

    if events_df.is_empty():
        if default_when_no_event == 1:
            ok_m = (~is_bj_s) & day_ready_arr[day_idx_s]
            out_valid[orig_pos[ok_m]] |= np.uint8(bit_mask)
        return

    ev_sorted = events_df.sort(["ts_code", "_ev_date"])
    joined = cs_sym_sorted.select(["ts_code", "trade_date"]).join_asof(
        ev_sorted,
        left_on="trade_date",
        right_on="_ev_date",
        by="ts_code",
        strategy="backward",
        check_sortedness=False,
    )
    st_arr = (
        joined[status_col].fill_null(default_when_no_event).cast(pl.Int8).to_numpy()
    )
    ready_m = (~is_bj_s) & day_ready_arr[day_idx_s]
    valid_m = ready_m & (st_arr >= 1)
    hit_m = ready_m & (st_arr == 2)
    out_valid[orig_pos[valid_m]] |= np.uint8(bit_mask)
    out_flags[orig_pos[hit_m]] |= np.uint8(bit_mask)


def _partition_fin_by_sym(
    df: pl.DataFrame | None, scope_syms: set[str]
) -> tuple[dict[str, pl.DataFrame], dict[str, pl.DataType]]:
    if df is None or df.is_empty() or "ts_code" not in df.columns or not scope_syms:
        return {}, (dict(df.schema) if df is not None else {})
    sub = df.with_columns(pl.col("ts_code").cast(pl.String)).filter(
        pl.col("ts_code").is_in(sorted(scope_syms))
    )
    schema = dict(sub.schema)
    if sub.is_empty():
        return {}, schema
    parts: dict[str, pl.DataFrame] = {}
    for k, grp in sub.partition_by(
        "ts_code", as_dict=True, maintain_order=True
    ).items():
        sym = str(k[0]) if isinstance(k, tuple) else str(k)
        parts[sym] = grp
    return parts, schema


def _concat_fin_subset(
    parts: dict[str, pl.DataFrame],
    schema: dict[str, pl.DataType],
    syms: set[str],
) -> pl.DataFrame:
    if not parts or not syms:
        return pl.DataFrame(schema=schema) if schema else pl.DataFrame()
    frames = [parts[s] for s in syms if s in parts]
    if not frames:
        return pl.DataFrame(schema=schema) if schema else pl.DataFrame()
    if len(frames) == 1:
        return frames[0]
    return pl.concat(frames, how="vertical")


def backfill_m4_pit_lights_and_factors(
    *,
    cs: pl.DataFrame,
    open_dates: list[date],
    full_sse_open_dates: list[date],
    sse_cal_min_date: date | None,
    daily_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None,
    income_df: pl.DataFrame,
    balancesheet_df: pl.DataFrame,
    cashflow_df: pl.DataFrame,
    fina_indicator_df: pl.DataFrame,
    dividend_df: pl.DataFrame,
    holdernumber_df: pl.DataFrame,
    holdertrade_df: pl.DataFrame,
    pledge_df: pl.DataFrame,
    repurchase_df: pl.DataFrame,
    block_trade_df: pl.DataFrame,
    inst_1d_agg: dict[tuple[str, date], dict[str, Any]],
    top_inst_tier_status: str,
    top_inst_missing_dates: set[date] | None,
    ready_map: dict[str, bool],
    ready_dates_by_source: dict[str, set[date]] | None,
    is_calendar_window_fully_ready_fn: Any,
    preindexed_fin: FundamentalsPitIndex | None = None,
    fin_carry_state: dict[str, Any] | None = None,
    parent_prev_fin_df: pl.DataFrame | None = None,
    fin_zero_change_verified: bool = False,
) -> pl.DataFrame:
    """向量化 + 事件驱动精确回填 `f_score / sue / sloan_accrual / risk_* / positive_*`。"""
    if cs.is_empty():
        return cs

    cs_work = cs.sort(["trade_date", "ts_code"])
    n = cs_work.height

    # 1) 构造按日切片边界与紧凑数组索引
    dt_phys = cs_work["trade_date"].cast(pl.Date).to_physical().to_numpy()
    ch_pts = np.flatnonzero(dt_phys[1:] != dt_phys[:-1]) + 1
    day_starts = np.empty(ch_pts.shape[0] + 1, dtype=np.int64)
    day_starts[0] = 0
    day_starts[1:] = ch_pts
    day_ends = np.empty_like(day_starts)
    day_ends[:-1] = ch_pts
    day_ends[-1] = n

    cs_dates: list[date] = cs_work["trade_date"].gather(day_starts.tolist()).to_list()
    n_days = len(cs_dates)
    min_cs_date = cs_dates[0]
    max_cs_date = cs_dates[-1]
    cs_date_to_didx = {d: i for i, d in enumerate(cs_dates)}

    day_counts = (day_ends - day_starts).astype(np.int64, copy=False)
    row_day_idx = np.repeat(np.arange(n_days, dtype=np.int32), day_counts)

    unique_syms: list[str] = (
        cs_work.select(pl.col("ts_code").cast(pl.String))
        .unique()
        .sort("ts_code")["ts_code"]
        .to_list()
    )
    n_syms = len(unique_syms)
    sym_to_sid = {s: i for i, s in enumerate(unique_syms)}
    cs_symbols = set(unique_syms)
    sym_map_df = pl.DataFrame(
        {"ts_code": unique_syms, "_sid": np.arange(n_syms, dtype=np.int32)},
        schema={"ts_code": pl.String, "_sid": pl.Int32},
    )
    row_sym_id = (
        cs_work.select(pl.col("ts_code").cast(pl.String))
        .join(sym_map_df, on="ts_code", how="left")["_sid"]
        .to_numpy()
        .astype(np.int32, copy=False)
    )

    is_bj_col = (
        cs_work["is_bj"].cast(pl.Boolean).fill_null(False)
        if "is_bj" in cs_work.columns
        else pl.Series("_bj", np.zeros(n, dtype=np.bool_))
    )
    row_is_bj = np.ascontiguousarray(
        (
            is_bj_col | cs_work["ts_code"].cast(pl.String).str.ends_with(".BJ")
        ).to_numpy(),
        dtype=np.bool_,
    )
    if "is_st" in cs_work.columns:
        row_is_st = (
            cs_work.select(
                pl.when(pl.col("is_st").is_null())
                .then(pl.lit(-1, dtype=pl.Int8))
                .when(pl.col("is_st") == True)  # noqa: E712
                .then(pl.lit(1, dtype=pl.Int8))
                .otherwise(pl.lit(0, dtype=pl.Int8))
            )
            .to_series()
            .to_numpy()
            .astype(np.int8, copy=False)
        )
    else:
        row_is_st = np.full(n, -1, dtype=np.int8)

    if "is_research_universe" in cs_work.columns:
        row_is_ru = np.ascontiguousarray(
            (
                (~pl.Series("_b", row_is_bj))
                & (cs_work["is_research_universe"].cast(pl.Boolean).fill_null(False))
            ).to_numpy(),
            dtype=np.bool_,
        )
    else:
        row_is_ru = np.ascontiguousarray(~row_is_bj, dtype=np.bool_)

    # 2) 预计算每日来源就绪布尔数组（长度 T <= 1,500，与原逐日逻辑逐位等价）
    ordered_open = sorted(open_dates)
    open_idx = {d: i for i, d in enumerate(ordered_open)}
    eff_full_open = full_sse_open_dates if full_sse_open_dates else ordered_open

    day_plg_ready = np.zeros(n_days, dtype=np.bool_)
    day_ht_ready = np.zeros(n_days, dtype=np.bool_)
    day_bt_ready = np.zeros(n_days, dtype=np.bool_)
    day_rep_ready = np.zeros(n_days, dtype=np.bool_)
    day_hn_ready = np.zeros(n_days, dtype=np.bool_)
    day_ti_valid = np.zeros(n_days, dtype=np.bool_)
    day_recent_5: list[list[date]] = []

    for d_i, td in enumerate(cs_dates):
        idx = open_idx.get(td)
        if idx is not None:
            recent_5 = ordered_open[max(0, idx - 4) : idx + 1]
        else:
            recent_5 = [d for d in ordered_open if d <= td][-5:] or [td]
        day_recent_5.append(recent_5)

        if ready_dates_by_source is not None:
            bt_r = ready_dates_by_source.get("block_trade", set())
            day_bt_ready[d_i] = is_calendar_window_fully_ready_fn(
                td,
                BLOCK_DISCOUNT_WINDOW_DAYS,
                eff_full_open,
                sse_cal_min_date,
                bt_r,
                check_leading_weekend=False,
            )
            ti_r = ready_dates_by_source.get("top_inst", set())
            td_ti_miss = {d for d in recent_5 if d not in ti_r}
            ht_r = ready_dates_by_source.get("stk_holdertrade", set())
            day_ht_ready[d_i] = is_calendar_window_fully_ready_fn(
                td,
                HEAVY_REDUCTION_WINDOW_DAYS,
                eff_full_open,
                sse_cal_min_date,
                ht_r,
                check_leading_weekend=True,
            )
            rep_r = ready_dates_by_source.get("repurchase", set())
            day_rep_ready[d_i] = is_calendar_window_fully_ready_fn(
                td,
                REPURCHASE_WINDOW_DAYS,
                eff_full_open,
                sse_cal_min_date,
                rep_r,
                check_leading_weekend=True,
            )
            hn_r = ready_dates_by_source.get("stk_holdernumber", set())
            day_hn_ready[d_i] = is_calendar_window_fully_ready_fn(
                td,
                HEAVY_REDUCTION_WINDOW_DAYS,
                eff_full_open,
                sse_cal_min_date,
                hn_r,
                check_leading_weekend=True,
            )
            plg_r = ready_dates_by_source.get("pledge_stat", set())
            day_plg_ready[d_i] = any(
                0 <= (td - d).days <= PLEDGE_MAX_AGE_DAYS for d in plg_r
            )
        else:
            td_ti_miss = top_inst_missing_dates or set()
            day_plg_ready[d_i] = bool(ready_map.get("pledge_stat", False))
            day_ht_ready[d_i] = bool(ready_map.get("stk_holdertrade", False))
            day_bt_ready[d_i] = bool(ready_map.get("block_trade", False))
            day_rep_ready[d_i] = bool(ready_map.get("repurchase", False))
            day_hn_ready[d_i] = bool(ready_map.get("stk_holdernumber", False))

        day_ti_valid[d_i] = (
            top_inst_tier_status == "READY"
            and len(recent_5) >= INST_NET_BUY_LOOKBACK_SESSIONS
            and not any(d in td_ti_miss for d in recent_5)
        )

    # 3) 紧凑输出数组（零 825 万 Python dict）
    out_f_score = np.full(n, -1, dtype=np.int16)
    out_sue = np.full(n, np.nan, dtype=np.float64)
    out_sloan = np.full(n, np.nan, dtype=np.float64)
    out_risk_flags = np.zeros(n, dtype=np.uint8)
    out_risk_valid = np.zeros(n, dtype=np.uint8)
    out_pos_flags = np.zeros(n, dtype=np.uint8)
    out_pos_valid = np.zeros(n, dtype=np.uint8)

    non_bj = ~row_is_bj

    # -------------------------------------------------------------------------
    # 灯 3：st_warning（bit 2 = 0x04）— 纯向量化
    # -------------------------------------------------------------------------
    out_risk_valid[non_bj & (row_is_st >= 0)] |= np.uint8(0x04)
    out_risk_flags[non_bj & (row_is_st == 1)] |= np.uint8(0x04)

    # 准备按 (ts_code, trade_date) 排序的轻量视图（供多个 asof / 双指针共用，仅 5 列！）
    need_sym_sorted = (
        (pledge_df is not None and not pledge_df.is_empty())
        or (block_trade_df is not None and not block_trade_df.is_empty())
        or (holdernumber_df is not None and not holdernumber_df.is_empty())
        or (repurchase_df is not None and not repurchase_df.is_empty())
        or (holdertrade_df is not None and not holdertrade_df.is_empty())
    )
    cs_sym_sorted: pl.DataFrame | None = None
    if need_sym_sorted:
        cs_sym_sorted = pl.DataFrame(
            {
                "_orig_pos": np.arange(n, dtype=np.int64),
                "_sid": row_sym_id,
                "_day_idx": row_day_idx,
                "_is_bj": row_is_bj,
                "ts_code": cs_work["ts_code"].cast(pl.String),
                "trade_date": cs_work["trade_date"].cast(pl.Date),
            }
        ).sort(["_sid", "trade_date"])

    # -------------------------------------------------------------------------
    # 灯 1：high_pledge（bit 0 = 0x01）— Polars join_asof(backward)
    # -------------------------------------------------------------------------
    if (
        pledge_df is not None
        and not pledge_df.is_empty()
        and cs_sym_sorted is not None
        and bool(np.any(day_plg_ready))
    ):
        plg_clean = (
            pledge_df.select(
                [
                    pl.col("ts_code").cast(pl.String),
                    pl.col("end_date").cast(pl.Date),
                    pl.col("pledge_ratio").cast(pl.Float64, strict=False),
                ]
            )
            .filter(
                pl.col("ts_code").is_in(unique_syms)
                & pl.col("end_date").is_not_null()
                & (pl.col("end_date") <= max_cs_date)
            )
            .unique(subset=["ts_code", "end_date"], keep="first", maintain_order=True)
            .sort(["ts_code", "end_date"])
        )
        if not plg_clean.is_empty():
            plg_j = cs_sym_sorted.select(["ts_code", "trade_date"]).join_asof(
                plg_clean,
                left_on="trade_date",
                right_on="end_date",
                by="ts_code",
                strategy="backward",
                check_sortedness=False,
            )
            age_ok = (
                (
                    (plg_j["trade_date"] - plg_j["end_date"]).dt.total_days()
                    <= PLEDGE_MAX_AGE_DAYS
                )
                .fill_null(False)
                .to_numpy()
            )
            ratio_arr = (
                plg_j["pledge_ratio"].cast(pl.Float64).fill_null(np.nan).to_numpy()
            )
            ratio_ok = np.isfinite(ratio_arr)
            orig_p = cs_sym_sorted["_orig_pos"].to_numpy()
            d_idx_s = cs_sym_sorted["_day_idx"].to_numpy()
            bj_s = cs_sym_sorted["_is_bj"].to_numpy()
            valid_plg = (~bj_s) & day_plg_ready[d_idx_s] & age_ok & ratio_ok
            hit_plg = valid_plg & (ratio_arr >= float(PLEDGE_RISK_RATIO_THRESHOLD))
            out_risk_valid[orig_p[valid_plg]] |= np.uint8(0x01)
            out_risk_flags[orig_p[hit_plg]] |= np.uint8(0x01)
            del plg_j

    # -------------------------------------------------------------------------
    # 灯 4：block_discount（bit 3 = 0x08）— 稀疏预判 + Numba 30 自然日双指针
    # -------------------------------------------------------------------------
    if block_trade_df is None or block_trade_df.is_empty():
        out_risk_valid[non_bj & day_bt_ready[row_day_idx]] |= np.uint8(0x08)
    else:
        bt_sub = block_trade_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("price").cast(pl.Float64, strict=False),
                pl.col("raw_close").cast(pl.Float64, strict=False)
                if "raw_close" in block_trade_df.columns
                else pl.lit(None, dtype=pl.Float64).alias("raw_close"),
            ]
        ).filter(
            pl.col("ts_code").is_in(unique_syms)
            & pl.col("trade_date").is_not_null()
            & (pl.col("trade_date") <= max_cs_date)
            & (
                pl.col("trade_date")
                >= min_cs_date - timedelta(days=BLOCK_DISCOUNT_WINDOW_DAYS)
            )
        )
        if bt_sub.is_empty():
            out_risk_valid[non_bj & day_bt_ready[row_day_idx]] |= np.uint8(0x08)
        else:
            # 缺 raw_close 的大宗行按 (ts_code, trade_date) 从 daily_df 补齐（对齐原 close_by_date.get(td)）
            if (
                daily_df is not None
                and not daily_df.is_empty()
                and bt_sub["raw_close"].null_count() > 0
            ):
                close_col = "raw_close" if "raw_close" in daily_df.columns else "close"
                if close_col in daily_df.columns:
                    bt_keys = (
                        bt_sub.filter(pl.col("raw_close").is_null())
                        .select(["ts_code", "trade_date"])
                        .unique()
                    )
                    d_close = (
                        daily_df.select(
                            [
                                pl.col("ts_code").cast(pl.String),
                                pl.col("trade_date").cast(pl.Date),
                                pl.col(close_col)
                                .cast(pl.Float64, strict=False)
                                .alias("_d_close"),
                            ]
                        )
                        .join(bt_keys, on=["ts_code", "trade_date"], how="semi")
                        .filter(
                            pl.col("_d_close").is_not_null()
                            & pl.col("_d_close").is_finite()
                            & (pl.col("_d_close") > 0)
                        )
                        .unique(subset=["ts_code", "trade_date"], keep="last")
                    )
                    if not d_close.is_empty():
                        bt_sub = (
                            bt_sub.join(
                                d_close, on=["ts_code", "trade_date"], how="left"
                            )
                            .with_columns(
                                pl.coalesce(
                                    [pl.col("raw_close"), pl.col("_d_close")]
                                ).alias("raw_close")
                            )
                            .drop("_d_close")
                        )

            # 对稀疏大宗行一次性使用权威 is_deep_discount_exact 判定
            ev_sids_l: list[int] = []
            ev_ords_l: list[int] = []
            ev_deep_l: list[bool] = []
            ev_unv_l: list[bool] = []
            for sym_v, td_v, px_v, rc_v in bt_sub.iter_rows():
                sid_v = sym_to_sid.get(str(sym_v))
                if sid_v is None or not isinstance(td_v, date):
                    continue
                deep = is_deep_discount_exact(px_v, rc_v)
                ev_sids_l.append(sid_v)
                ev_ords_l.append(td_v.toordinal())
                ev_deep_l.append(deep is True)
                ev_unv_l.append(deep is None)

            if not ev_sids_l or cs_sym_sorted is None:
                out_risk_valid[non_bj & day_bt_ready[row_day_idx]] |= np.uint8(0x08)
            else:
                ev_df = (
                    pl.DataFrame(
                        {
                            "_sid": pl.Series(ev_sids_l, dtype=pl.Int32),
                            "_ord": pl.Series(ev_ords_l, dtype=pl.Int32),
                            "_deep": pl.Series(ev_deep_l, dtype=pl.Boolean),
                            "_unv": pl.Series(ev_unv_l, dtype=pl.Boolean),
                        }
                    )
                    .group_by(["_sid", "_ord"])
                    .agg(
                        [
                            pl.col("_deep").any().alias("_deep"),
                            pl.col("_unv").any().alias("_unv"),
                        ]
                    )
                    .sort(["_sid", "_ord"])
                )
                # 构造按 _sid 索引的起止数组（长度 n_syms）
                cs_sids_s = (
                    cs_sym_sorted["_sid"].to_numpy().astype(np.int32, copy=False)
                )
                cs_sym_starts = np.searchsorted(
                    cs_sids_s, np.arange(n_syms, dtype=np.int32), side="left"
                ).astype(np.int64)
                cs_sym_ends = np.searchsorted(
                    cs_sids_s, np.arange(n_syms, dtype=np.int32), side="right"
                ).astype(np.int64)

                ev_sids_a = ev_df["_sid"].to_numpy().astype(np.int32, copy=False)
                ev_sym_starts = np.searchsorted(
                    ev_sids_a, np.arange(n_syms, dtype=np.int32), side="left"
                ).astype(np.int64)
                ev_sym_ends = np.searchsorted(
                    ev_sids_a, np.arange(n_syms, dtype=np.int32), side="right"
                ).astype(np.int64)

                cs_td_ords_s = (
                    cs_sym_sorted["trade_date"].to_physical().cast(pl.Int64).to_numpy()
                    + 719163
                ).astype(np.int32, copy=False)
                bt_f, bt_v = _eval_block_window_nb(
                    cs_sym_starts,
                    cs_sym_ends,
                    cs_td_ords_s,
                    cs_sym_sorted["_day_idx"].to_numpy().astype(np.int32, copy=False),
                    cs_sym_sorted["_is_bj"].to_numpy().astype(np.bool_, copy=False),
                    ev_sym_starts,
                    ev_sym_ends,
                    ev_df["_ord"].to_numpy().astype(np.int32, copy=False),
                    ev_df["_deep"].to_numpy().astype(np.bool_, copy=False),
                    ev_df["_unv"].to_numpy().astype(np.bool_, copy=False),
                    day_bt_ready,
                    int(BLOCK_DISCOUNT_WINDOW_DAYS),
                )
                orig_p = cs_sym_sorted["_orig_pos"].to_numpy()
                out_risk_flags[orig_p] |= bt_f
                out_risk_valid[orig_p] |= bt_v

    # -------------------------------------------------------------------------
    # 正向标签 2：inst_net_buy_5d（pos bit 1 = 0x02）— 稀疏 5 日滚动和 + 切片二分
    # -------------------------------------------------------------------------
    if bool(np.any(day_ti_valid)):
        out_pos_valid[non_bj & day_ti_valid[row_day_idx]] |= np.uint8(0x02)
        if inst_1d_agg:
            # 映射每个来源日期 td_ev -> 受其影响（recent_5 包含 td_ev）的 cs_day_idx 列表
            ev_date_to_didxs: dict[date, list[int]] = {}
            for d_i in range(n_days):
                if not day_ti_valid[d_i]:
                    continue
                for r_d in day_recent_5[d_i]:
                    ev_date_to_didxs.setdefault(r_d, []).append(d_i)

            net_5d_acc: dict[tuple[int, int], float] = {}
            for (sym_k, ev_d), rec in inst_1d_agg.items():
                d_targets = ev_date_to_didxs.get(ev_d)
                if not d_targets:
                    continue
                sid_k = sym_to_sid.get(sym_k)
                if sid_k is None:
                    continue
                val_f = float(rec["inst_net_buy_1d"])
                for d_i in d_targets:
                    k_sd = (sid_k, d_i)
                    net_5d_acc[k_sd] = net_5d_acc.get(k_sd, 0.0) + val_f

            for (sid_k, d_i), tot_net in net_5d_acc.items():
                if tot_net <= 0.0:
                    continue
                s_i = int(day_starts[d_i])
                e_i = int(day_ends[d_i])
                pos_rel = int(np.searchsorted(row_sym_id[s_i:e_i], sid_k))
                pos_abs = s_i + pos_rel
                if (
                    pos_abs < e_i
                    and row_sym_id[pos_abs] == sid_k
                    and not row_is_bj[pos_abs]
                ):
                    out_pos_flags[pos_abs] |= np.uint8(0x02)

    # -------------------------------------------------------------------------
    # 正向标签 3：holder_num_decline_2q（pos bit 2 = 0x04）— 公告日事件驱动 + join_asof
    # -------------------------------------------------------------------------
    if (
        holdernumber_df is not None
        and not holdernumber_df.is_empty()
        and cs_sym_sorted is not None
        and bool(np.any(day_hn_ready))
    ):
        hn_scoped = holdernumber_df.filter(
            pl.col("ts_code").cast(pl.String).is_in(unique_syms)
        )
        hn_by_sym = _group_rows_by_ts_code(hn_scoped)
        ev_syms: list[str] = []
        ev_dates: list[date] = []
        ev_sts: list[int] = []
        for sym, rows in hn_by_sym.items():
            cand_dates = sorted(
                {
                    r["ann_date"]
                    for r in rows
                    if isinstance(r.get("ann_date"), date)
                    and r["ann_date"] <= max_cs_date
                }
            )
            if not cand_dates:
                continue
            # 早于 min_cs_date 的历史公告合并到 min_cs_date 一次求值即可（避免无意义旧日评估）
            eff_dates = [d for d in cand_dates if d >= min_cs_date]
            if cand_dates[0] < min_cs_date and (
                not eff_dates or eff_dates[0] > min_cs_date
            ):
                eff_dates.insert(0, min_cs_date)
            for ad in eff_dates:
                res = evaluate_holder_num_decline_2q(
                    rows, as_of_date=ad, source_ready=True
                )
                ev_syms.append(sym)
                ev_dates.append(ad)
                ev_sts.append(_status_to_code(res["status"]))
        hn_ev_df = (
            pl.DataFrame(
                {
                    "ts_code": pl.Series(ev_syms, dtype=pl.String),
                    "_ev_date": pl.Series(ev_dates, dtype=pl.Date),
                    "_st": pl.Series(ev_sts, dtype=pl.Int8),
                }
            )
            if ev_syms
            else pl.DataFrame(
                schema={"ts_code": pl.String, "_ev_date": pl.Date, "_st": pl.Int8}
            )
        )
        _apply_asof_event_status(
            cs_sym_sorted=cs_sym_sorted,
            events_df=hn_ev_df,
            status_col="_st",
            default_when_no_event=0,
            day_ready_arr=day_hn_ready,
            bit_mask=0x04,
            out_flags=out_pos_flags,
            out_valid=out_pos_valid,
        )

    # -------------------------------------------------------------------------
    # 正向标签 1：active_repurchase（pos bit 0 = 0x01）— 关键日事件驱动 + join_asof
    # -------------------------------------------------------------------------
    if bool(np.any(day_rep_ready)):
        if repurchase_df is None or repurchase_df.is_empty() or cs_sym_sorted is None:
            out_pos_valid[non_bj & day_rep_ready[row_day_idx]] |= np.uint8(0x01)
        else:
            rep_scoped = repurchase_df.filter(
                pl.col("ts_code").cast(pl.String).is_in(unique_syms)
            )
            rep_by_sym = _group_rows_by_ts_code(rep_scoped)
            ev_syms_r: list[str] = []
            ev_dates_r: list[date] = []
            ev_sts_r: list[int] = []
            for sym, rows in rep_by_sym.items():
                key_dates: set[date] = set()
                has_prior = False
                for r in rows:
                    ad = r.get("ann_date")
                    if not isinstance(ad, date) or ad > max_cs_date:
                        continue
                    exp_out = ad + timedelta(days=REPURCHASE_WINDOW_DAYS)
                    if ad < min_cs_date:
                        has_prior = True
                    else:
                        key_dates.add(ad)
                    if min_cs_date <= exp_out <= max_cs_date:
                        key_dates.add(exp_out)
                if has_prior:
                    key_dates.add(min_cs_date)
                for kd in sorted(key_dates):
                    res = evaluate_active_repurchase(
                        rows, as_of_date=kd, source_ready=True
                    )
                    ev_syms_r.append(sym)
                    ev_dates_r.append(kd)
                    ev_sts_r.append(_status_to_code(res["status"]))
            rep_ev_df = (
                pl.DataFrame(
                    {
                        "ts_code": pl.Series(ev_syms_r, dtype=pl.String),
                        "_ev_date": pl.Series(ev_dates_r, dtype=pl.Date),
                        "_st": pl.Series(ev_sts_r, dtype=pl.Int8),
                    }
                )
                if ev_syms_r
                else pl.DataFrame(
                    schema={"ts_code": pl.String, "_ev_date": pl.Date, "_st": pl.Int8}
                )
            )
            _apply_asof_event_status(
                cs_sym_sorted=cs_sym_sorted,
                events_df=rep_ev_df,
                status_col="_st",
                default_when_no_event=1,
                day_ready_arr=day_rep_ready,
                bit_mask=0x01,
                out_flags=out_pos_flags,
                out_valid=out_pos_valid,
            )

    # -------------------------------------------------------------------------
    # 灯 2：heavy_reduction（bit 1 = 0x02）— 关键日事件驱动 + 按需 bisect 股本 + join_asof
    # -------------------------------------------------------------------------
    if bool(np.any(day_ht_ready)):
        if holdertrade_df is None or holdertrade_df.is_empty() or cs_sym_sorted is None:
            out_risk_valid[non_bj & day_ht_ready[row_day_idx]] |= np.uint8(0x02)
        else:
            ht_scoped = holdertrade_df.filter(
                pl.col("ts_code").cast(pl.String).is_in(unique_syms)
            )
            ht_by_sym = _group_rows_by_ts_code(ht_scoped)

            # 仅对存在缺/非有限 change_ratio 减持行的极少数股票构建 float_share 有序索引
            def _is_missing_ratio(val: Any) -> bool:
                if val is None:
                    return True
                try:
                    return not math.isfinite(float(val))
                except (TypeError, ValueError):
                    return True

            need_fs_syms: set[str] = set()
            for sym, rows in ht_by_sym.items():
                for r in rows:
                    if _is_missing_ratio(r.get("change_ratio")):
                        need_fs_syms.add(sym)
                        break
            fs_sorted_by_sym = (
                _build_sorted_series_by_sym(
                    daily_basic_df, "float_share", scope_syms=need_fs_syms
                )
                if need_fs_syms
                else {}
            )

            ev_syms_h: list[str] = []
            ev_dates_h: list[date] = []
            ev_sts_h: list[int] = []
            for sym, rows in ht_by_sym.items():
                key_dates_h: set[date] = set()
                has_prior_h = False
                for r in rows:
                    ad = r.get("ann_date")
                    if not isinstance(ad, date) or ad > max_cs_date:
                        continue
                    exp_out = ad + timedelta(days=HEAVY_REDUCTION_WINDOW_DAYS)
                    if ad < min_cs_date:
                        has_prior_h = True
                    else:
                        key_dates_h.add(ad)
                    if min_cs_date <= exp_out <= max_cs_date:
                        key_dates_h.add(exp_out)
                    # R2-P2-15 防御：若脏行缺 change_ratio 且 close_date > ann_date，期间每日钳位参考日不同，纳入 cs_dates
                    cd = r.get("close_date")
                    if (
                        _is_missing_ratio(r.get("change_ratio"))
                        and isinstance(cd, date)
                        and cd > ad
                    ):
                        hi_d = min(cd, exp_out - timedelta(days=1), max_cs_date)
                        lo_d = max(ad, min_cs_date)
                        for c_d in cs_dates:
                            if lo_d <= c_d <= hi_d:
                                key_dates_h.add(c_d)
                if has_prior_h:
                    key_dates_h.add(min_cs_date)

                f_pair = fs_sorted_by_sym.get(sym)
                for kd in sorted(key_dates_h):
                    mini_fs: dict[date, float] = {}
                    if f_pair is not None:
                        f_ds, f_vs = f_pair
                        win_lo_h = kd - timedelta(days=HEAVY_REDUCTION_WINDOW_DAYS - 1)
                        for r in rows:
                            ad_r = r.get("ann_date")
                            if (
                                not _is_missing_ratio(r.get("change_ratio"))
                                or not isinstance(ad_r, date)
                                or not (win_lo_h <= ad_r <= kd)
                            ):
                                continue
                            cd_r = r.get("close_date")
                            ref_d = cd_r if isinstance(cd_r, date) else ad_r
                            if ref_d > kd:
                                ref_d = kd
                            pos_f = bisect_right(f_ds, ref_d) - 1
                            if pos_f >= 0:
                                mini_fs[f_ds[pos_f]] = f_vs[pos_f]
                    res = evaluate_heavy_reduction(
                        rows,
                        as_of_date=kd,
                        float_share_by_date=mini_fs,
                        source_ready=True,
                    )
                    ev_syms_h.append(sym)
                    ev_dates_h.append(kd)
                    ev_sts_h.append(_status_to_code(res["status"]))

            ht_ev_df = (
                pl.DataFrame(
                    {
                        "ts_code": pl.Series(ev_syms_h, dtype=pl.String),
                        "_ev_date": pl.Series(ev_dates_h, dtype=pl.Date),
                        "_st": pl.Series(ev_sts_h, dtype=pl.Int8),
                    }
                )
                if ev_syms_h
                else pl.DataFrame(
                    schema={"ts_code": pl.String, "_ev_date": pl.Date, "_st": pl.Int8}
                )
            )
            _apply_asof_event_status(
                cs_sym_sorted=cs_sym_sorted,
                events_df=ht_ev_df,
                status_col="_st",
                default_when_no_event=1,
                day_ready_arr=day_ht_ready,
                bit_mask=0x02,
                out_flags=out_risk_flags,
                out_valid=out_risk_valid,
            )

    # -------------------------------------------------------------------------
    # 财报三维（f_score / sue / sloan_accrual）+ 灯 5（cashflow_anomaly, bit 4 = 0x10）
    # -------------------------------------------------------------------------
    has_fin = (
        fin_zero_change_verified
        or preindexed_fin is not None
        or any(
            df is not None and not df.is_empty()
            for df in (income_df, balancesheet_df, cashflow_df, fina_indicator_df)
        )
    )
    # 常规单日增量零变更精确继承快路径：若父快照前一交易日后无任何新财报/分红公告，且
    # 当日股票集、研究总体集与申万 L1 行业与前日严格一致，则 0-ULP 直接继承，零 35 万行 to_dicts！
    inherited_fin_ok = False
    if (
        has_fin
        and cs_symbols
        and parent_prev_fin_df is not None
        and not parent_prev_fin_df.is_empty()
        and {
            "ts_code",
            "trade_date",
            "is_research_universe",
            "sw_l1_code",
            "f_score",
            "sue",
            "sloan_accrual",
            "risk_flags",
            "risk_valid_mask",
        }.issubset(set(parent_prev_fin_df.columns))
    ):
        p_dates_uniq = parent_prev_fin_df["trade_date"].cast(pl.Date).unique().to_list()
        if (
            len(p_dates_uniq) == 1
            and isinstance(p_dates_uniq[0], date)
            and p_dates_uniq[0] < cs_dates[0]
        ):
            prev_fin_d = p_dates_uniq[0]
            # 校验 1：全池财报/分红在 (prev_fin_d, max_cs_date] 内零新增公告/除权日（调用方已通过 Parquet 日期列懒扫证实时免重扫）
            # 防御性守卫（域1 R2-P2-03）：若直接调用方未设 fin_zero_change_verified=True 且 dividend 就绪但缺失有效分红表，
            # 或 dividend_df 自身未传但 ready_map['dividend']=True 时拒绝静默继承，防止就绪态由 False->True 跳变漏计分红
            any_new_fin_ann = False
            if not fin_zero_change_verified:
                if bool(ready_map.get("dividend", False)) and (
                    dividend_df is None or dividend_df.is_empty()
                ):
                    any_new_fin_ann = True
                for fdf in (
                    income_df,
                    balancesheet_df,
                    cashflow_df,
                    fina_indicator_df,
                    dividend_df,
                ):
                    if any_new_fin_ann:
                        break
                    if fdf is None or fdf.is_empty():
                        continue
                    for col_c in (
                        "f_ann_date",
                        "ann_date",
                        "imp_ann_date",
                        "pit_ann_date",
                        "ex_date",
                    ):
                        if col_c in fdf.columns:
                            c_s = fdf[col_c].cast(pl.Date, strict=False)
                            if bool(((c_s > prev_fin_d) & (c_s <= max_cs_date)).any()):
                                any_new_fin_ann = True
                                break

            if not any_new_fin_ann:
                p_norm = parent_prev_fin_df.select(
                    [
                        pl.col("ts_code").cast(pl.String),
                        pl.col("is_research_universe")
                        .cast(pl.Boolean)
                        .fill_null(False),
                        pl.col("sw_l1_code")
                        .cast(pl.String)
                        .str.strip_chars()
                        .replace("", None),
                        pl.col("f_score").cast(pl.Int16),
                        pl.col("sue").cast(pl.Float64),
                        pl.col("sloan_accrual").cast(pl.Float64),
                        pl.col("risk_flags").cast(pl.UInt8).fill_null(0),
                        pl.col("risk_valid_mask").cast(pl.UInt8).fill_null(0),
                    ]
                ).unique(subset=["ts_code"], keep="last")
                p_by_sym: dict[
                    str, tuple[bool, str | None, int, float, float, int, int]
                ] = {
                    str(r[0]): (
                        bool(r[1]),
                        r[2],
                        int(r[3]) if r[3] is not None else -1,
                        float(r[4]) if r[4] is not None else float("nan"),
                        float(r[5]) if r[5] is not None else float("nan"),
                        int(r[6]) & 0x10,
                        int(r[7]) & 0x10,
                    )
                    for r in p_norm.iter_rows()
                }
                p_ru_syms = {s for s, tup in p_by_sym.items() if tup[0]}
                # 校验 2：每一目标日的股票集无新入池、研究总体与前日严格一致、sw_l1_code 零变化
                sw_cur_list = (
                    cs_work["sw_l1_code"]
                    .cast(pl.String)
                    .str.strip_chars()
                    .replace("", None)
                    .to_list()
                    if "sw_l1_code" in cs_work.columns
                    else [None] * n
                )
                all_days_match = True
                for d_i in range(len(cs_dates)):
                    s_i = int(day_starts[d_i])
                    e_i = int(day_ends[d_i])
                    day_ru_set: set[str] = set()
                    for pos_r in range(s_i, e_i):
                        sym_r = unique_syms[int(row_sym_id[pos_r])]
                        tup_p = p_by_sym.get(sym_r)
                        if tup_p is None:
                            all_days_match = False
                            break
                        if sw_cur_list[pos_r] != tup_p[1]:
                            all_days_match = False
                            break
                        if row_is_ru[pos_r]:
                            day_ru_set.add(sym_r)
                    if not all_days_match or day_ru_set != p_ru_syms:
                        all_days_match = False
                        break

                if all_days_match:
                    for pos_r in range(n):
                        sym_r = unique_syms[int(row_sym_id[pos_r])]
                        tup_p = p_by_sym[sym_r]
                        out_f_score[pos_r] = tup_p[2]
                        out_sue[pos_r] = tup_p[3]
                        out_sloan[pos_r] = tup_p[4]
                        if non_bj[pos_r]:
                            out_risk_flags[pos_r] |= np.uint8(tup_p[5])
                            out_risk_valid[pos_r] |= np.uint8(tup_p[6])
                    inherited_fin_ok = True

    if has_fin and cs_symbols and not inherited_fin_ok:
        # 编码 sw_l1_code 为紧凑 int32（-1=None/空），供 O(1) 检测每日行业变更
        if "sw_l1_code" in cs_work.columns:
            sw_clean = (
                cs_work["sw_l1_code"]
                .cast(pl.String)
                .str.strip_chars()
                .replace("", None)
            )
            uniq_sw = sorted(sw_clean.drop_nulls().unique().to_list())
            sw_map_df = pl.DataFrame(
                {"_sw": uniq_sw, "_sw_id": np.arange(len(uniq_sw), dtype=np.int32)},
                schema={"_sw": pl.String, "_sw_id": pl.Int32},
            )
            row_sw_id = (
                pl.DataFrame({"_sw": sw_clean})
                .join(sw_map_df, on="_sw", how="left")["_sw_id"]
                .fill_null(-1)
                .to_numpy()
                .astype(np.int32, copy=False)
            )
            sw_id_to_code: list[str] = uniq_sw
            sw_code_to_id: dict[str, int] = {c: i for i, c in enumerate(uniq_sw)}
        else:
            row_sw_id = np.full(n, -1, dtype=np.int32)
            sw_id_to_code = []
            sw_code_to_id = {}

        # 一次性预索引财报/分红（跨年流式场景由上游预建一次复用于全部 6 年，零重复 to_dicts）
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

        # 构建有序 (ann_date, set[sid]) 变更日程表（单指针推进 O(|events| + T)）
        fin_change_by_date: dict[date, set[int]] = {}
        for fdf in (
            income_df,
            balancesheet_df,
            cashflow_df,
            fina_indicator_df,
            dividend_df,
        ):
            if fdf is None or fdf.is_empty() or "ts_code" not in fdf.columns:
                continue
            dcols = [
                c
                for c in (
                    "f_ann_date",
                    "ann_date",
                    "imp_ann_date",
                    "pit_ann_date",
                    "ex_date",
                )
                if c in fdf.columns
            ]
            if not dcols:
                continue
            sub_f = fdf.select([pl.col("ts_code").cast(pl.String), *dcols]).filter(
                pl.col("ts_code").is_in(unique_syms)
            )
            if sub_f.is_empty():
                continue
            for col_c in dcols:
                pairs = (
                    sub_f.select(["ts_code", col_c])
                    .filter(pl.col(col_c).is_not_null())
                    .unique()
                )
                for sym_v, dv in zip(
                    pairs["ts_code"].to_list(), pairs[col_c].to_list()
                ):
                    if isinstance(dv, date) and dv <= max_cs_date:
                        sid_v = sym_to_sid.get(sym_v)
                        if sid_v is not None:
                            fin_change_by_date.setdefault(dv, set()).add(sid_v)

        sorted_fin_events = sorted(fin_change_by_date.items(), key=lambda kv: kv[0])
        ev_ptr = 0
        n_fin_events = len(sorted_fin_events)

        # 5,500 长度当前状态数组
        cur_f_score = np.full(n_syms, -1, dtype=np.int16)
        cur_sue = np.full(n_syms, np.nan, dtype=np.float64)
        cur_sloan = np.full(n_syms, np.nan, dtype=np.float64)
        cur_cf_code = np.zeros(n_syms, dtype=np.int8)

        last_sw_id = np.full(n_syms, -2, dtype=np.int32)  # -2 表示前日不在截面
        prev_in_day = np.zeros(n_syms, dtype=np.bool_)
        prev_ru_mask = np.zeros(n_syms, dtype=np.bool_)
        cur_in_day = np.zeros(n_syms, dtype=np.bool_)
        cur_ru_mask = np.zeros(n_syms, dtype=np.bool_)

        fin_details: dict[str, dict[str, Any]] = {}
        div_avail = ready_map.get(
            "dividend", dividend_df is not None and not dividend_df.is_empty()
        )
        is_first_day = True

        carry_force_sue_recompute = False
        # 跨年衔接前态（Stage D 传入 fin_carry_state 时，免除每年元旦无意义全市场重算 5,500 股）
        if (
            fin_carry_state is not None
            and isinstance(fin_carry_state.get("last_date"), date)
            and fin_carry_state["last_date"] < cs_dates[0]
        ):
            carry_last_d: date = fin_carry_state["last_date"]
            while (
                ev_ptr < n_fin_events and sorted_fin_events[ev_ptr][0] <= carry_last_d
            ):
                ev_ptr += 1
            carry_det: dict[str, dict[str, Any]] = fin_carry_state.get(
                "fin_details", {}
            )
            carry_sw: dict[str, str | None] = fin_carry_state.get("last_sw_by_sym", {})
            carry_cf: dict[str, int] = fin_carry_state.get("cf_code_by_sym", {})
            carry_in: set[str] = fin_carry_state.get("prev_in_syms", set())
            carry_ru: set[str] = fin_carry_state.get("prev_ru_syms", set())
            # R3-P1-04：检测跨年元旦假期已退市/离池的股票（不在本年 sym_to_sid 中），首日强制重算 SUE 缩尾
            if any(s not in sym_to_sid for s in carry_ru) or any(
                s not in sym_to_sid for s in carry_in
            ):
                carry_force_sue_recompute = True
            for sym_c in carry_in:
                sid_c = sym_to_sid.get(sym_c)
                if sid_c is None:
                    continue
                prev_in_day[sid_c] = True
                if sym_c in carry_ru:
                    prev_ru_mask[sid_c] = True
                sw_c = carry_sw.get(sym_c)
                if sw_c is None:
                    last_sw_id[sid_c] = -1
                else:
                    last_sw_id[sid_c] = sw_code_to_id.get(sw_c, -3)
                det_c = carry_det.get(sym_c)
                if det_c is not None:
                    fin_details[sym_c] = det_c
                    fs_v = det_c["f_score_detail"].get("f_score")
                    sue_v = det_c["sue_detail"].get("sue")
                    sl_v = det_c["sloan_detail"].get("sloan_accrual")
                    cur_f_score[sid_c] = int(fs_v) if fs_v is not None else -1
                    cur_sue[sid_c] = float(sue_v) if sue_v is not None else np.nan
                    cur_sloan[sid_c] = float(sl_v) if sl_v is not None else np.nan
                    cur_cf_code[sid_c] = np.int8(carry_cf.get(sym_c, 0))
            is_first_day = False

        for d_i, td in enumerate(cs_dates):
            s_i = int(day_starts[d_i])
            e_i = int(day_ends[d_i])
            day_sids = row_sym_id[s_i:e_i]
            day_sw_ids = row_sw_id[s_i:e_i]
            day_ru = row_is_ru[s_i:e_i]

            cur_in_day.fill(False)
            cur_in_day[day_sids] = True
            cur_ru_mask.fill(False)
            cur_ru_mask[day_sids] = day_ru

            # 1) 离池清理
            dropped_sids = np.flatnonzero(prev_in_day & (~cur_in_day))
            for sid_d in dropped_sids:
                sym_d = unique_syms[int(sid_d)]
                fin_details.pop(sym_d, None)
                cur_f_score[sid_d] = -1
                cur_sue[sid_d] = np.nan
                cur_sloan[sid_d] = np.nan
                cur_cf_code[sid_d] = _ST_UNKNOWN
                last_sw_id[sid_d] = -2

            # 2) 确定当日脏股（公告变更 + 新入池/换行业）
            if is_first_day:
                while ev_ptr < n_fin_events and sorted_fin_events[ev_ptr][0] <= td:
                    ev_ptr += 1
                dirty_sids_set: set[int] = set(day_sids.tolist())
            else:
                dirty_sids_set = set()
                while ev_ptr < n_fin_events and sorted_fin_events[ev_ptr][0] <= td:
                    for sid_ev in sorted_fin_events[ev_ptr][1]:
                        if cur_in_day[sid_ev]:
                            dirty_sids_set.add(sid_ev)
                    ev_ptr += 1
                sw_changed_mask = day_sw_ids != last_sw_id[day_sids]
                if bool(np.any(sw_changed_mask)):
                    dirty_sids_set.update(day_sids[sw_changed_mask].tolist())

            last_sw_id[day_sids] = day_sw_ids
            research_changed = (not is_first_day) and (
                not np.array_equal(cur_ru_mask, prev_ru_mask)
            )
            if d_i == 0 and carry_force_sue_recompute:
                research_changed = True

            # 3) 仅对脏股直接基于预索引增量计算单股权威 F-Score / SUE / Sloan 与现金流异常灯
            if dirty_sids_set:
                for sid_x in dirty_sids_set:
                    sym_x = unique_syms[sid_x]
                    sw_code_x = (
                        sw_id_to_code[int(last_sw_id[sid_x])]
                        if last_sw_id[sid_x] >= 0
                        else None
                    )
                    det_x = compute_symbol_pit_factors_from_index(
                        ts_code=sym_x,
                        as_of_date=td,
                        sw_l1_code=sw_code_x,
                        pit_index=pit_idx,
                        dividend_data_available=div_avail,
                    )
                    if det_x is not None:
                        fin_details[sym_x] = det_x
                        fs_v = det_x["f_score_detail"].get("f_score")
                        sl_v = det_x["sloan_detail"].get("sloan_accrual")
                        cur_f_score[sid_x] = int(fs_v) if fs_v is not None else -1
                        cur_sloan[sid_x] = float(sl_v) if sl_v is not None else np.nan
                        cf_res = evaluate_cashflow_anomaly(
                            sw_l1_code=sw_code_x,
                            income_periods=det_x.get("_inc_periods", {}),
                            bs_periods=det_x.get("_bs_periods", {}),
                            cf_periods=det_x.get("_cf_periods", {}),
                        )
                        cur_cf_code[sid_x] = np.int8(_status_to_code(cf_res["status"]))
                    else:
                        fin_details.pop(sym_x, None)
                        cur_f_score[sid_x] = -1
                        cur_sue[sid_x] = np.nan
                        cur_sloan[sid_x] = np.nan
                        cur_cf_code[sid_x] = _ST_UNKNOWN

            # 4) 仅在有变化日统一横截面缩尾 SUE 并同步至 cur_sue（首日与增量日共用同一幂等入口）
            if (
                dirty_sids_set or dropped_sids.size > 0 or research_changed
            ) and fin_details:
                research_syms = {
                    unique_syms[int(sid_r)] for sid_r in np.flatnonzero(cur_ru_mask)
                }
                sue_recs = [
                    fin_details[sym_k]["sue_detail"]
                    for sym_k in fin_details
                    if cur_in_day[sym_to_sid[sym_k]]
                ]
                winsorize_sue_cross_section(sue_recs, eligible_symbols=research_syms)
                for sym_k, det_k in fin_details.items():
                    sid_k = sym_to_sid[sym_k]
                    if cur_in_day[sid_k]:
                        sv = det_k["sue_detail"].get("sue")
                        cur_sue[sid_k] = float(sv) if sv is not None else np.nan

            # 5) 4 行向量化写回当日全部股票（耗时 < 0.05 ms/天）
            out_f_score[s_i:e_i] = cur_f_score[day_sids]
            out_sue[s_i:e_i] = cur_sue[day_sids]
            out_sloan[s_i:e_i] = cur_sloan[day_sids]
            cf_day = cur_cf_code[day_sids]
            nb_day = non_bj[s_i:e_i]
            out_risk_valid[s_i:e_i] |= np.where(
                nb_day & (cf_day >= 1), np.uint8(0x10), np.uint8(0)
            )
            out_risk_flags[s_i:e_i] |= np.where(
                nb_day & (cf_day == 2), np.uint8(0x10), np.uint8(0)
            )

            prev_in_day[:] = cur_in_day
            prev_ru_mask[:] = cur_ru_mask
            is_first_day = False

        # 保存跨年末状态供下一年无缝续算
        if fin_carry_state is not None and cs_dates:
            fin_carry_state["last_date"] = cs_dates[-1]
            active_sids = np.flatnonzero(prev_in_day)
            fin_carry_state["prev_in_syms"] = {unique_syms[int(s)] for s in active_sids}
            fin_carry_state["prev_ru_syms"] = {
                unique_syms[int(s)] for s in np.flatnonzero(prev_ru_mask)
            }
            fin_carry_state["last_sw_by_sym"] = {
                unique_syms[int(s)]: (
                    sw_id_to_code[int(last_sw_id[s])] if last_sw_id[s] >= 0 else None
                )
                for s in active_sids
            }
            fin_carry_state["cf_code_by_sym"] = {
                unique_syms[int(s)]: int(cur_cf_code[s]) for s in active_sids
            }
            fin_carry_state["fin_details"] = {
                sym_k: det_k
                for sym_k, det_k in fin_details.items()
                if prev_in_day[sym_to_sid[sym_k]]
            }

    # 4) 一次性贴回目标 7 列（彻底零 join、零 Python dict、零 coalesce 留脏旧值）
    f_score_s = pl.Series("_fs_raw", out_f_score, dtype=pl.Int16)
    out = cs_work.with_columns(
        [
            pl.when(f_score_s >= 0)
            .then(f_score_s)
            .otherwise(None)
            .cast(pl.UInt8)
            .alias("f_score"),
            pl.Series("sue", out_sue, dtype=pl.Float64).fill_nan(None),
            pl.Series("sloan_accrual", out_sloan, dtype=pl.Float64).fill_nan(None),
            pl.Series("risk_flags", out_risk_flags, dtype=pl.UInt8),
            pl.Series("risk_valid_mask", out_risk_valid, dtype=pl.UInt8),
            pl.Series("positive_flags", out_pos_flags, dtype=pl.UInt8),
            pl.Series("positive_valid_mask", out_pos_valid, dtype=pl.UInt8),
        ]
    )
    if "_is_delisting_period" in out.columns:
        out = out.drop("_is_delisting_period")
    return out


__all__ = ["backfill_m4_pit_lights_and_factors"]
