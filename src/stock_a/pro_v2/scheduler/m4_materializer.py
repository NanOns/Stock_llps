"""Pro V2 全域 M4 流式物化器（工作项 25）：财报 PIT、资金筹码五灯三正向、双轨温度计与日截面回填。

职责边界：
- 从 raw/ 读取 M4 各域原始 Parquet（兼容 year=YYYY 分区、bucket=BB 分桶与单文件）；
- 在严格无未来函数（pit_ann_date <= T / trade_date <= T）约束下物化：
  1) symbol_details/moneyflow_margin、top_list_inst、block_trade、top10；
  2) symbol_details/fundamentals_pit、dividend、forecast_express；
  3) symbol_details/holdernumber、holdertrade、pledge、repurchase；
  4) market_thermometer（用完整预热窗口计算 250 日滚动分位，落盘时仅取 target_dates，保证断档/跨年与全量 100% 等价）；
- 逐日严格 PIT 回填 daily_cross_section 的 moneyflow_net_yuan、moneyflow_net_ratio、
  f_score、sue、sloan_accrual、risk_flags、risk_valid_mask、positive_flags、positive_valid_mask。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import math
import numpy as np
import polars as pl

from stock_a.pro_v2.client.tushare_fin_chip_fetcher import BUCKETED_RAW_DOMAINS
from stock_a.pro_v2.compute.chips_lights_engine import (
    evaluate_symbol_five_lights_and_three_positives,
)
from stock_a.pro_v2.compute.financial_pit_engine import (
    build_dividend_history_projection,
    build_forecast_express_history_panel,
    build_fundamentals_pit_table,
)
from stock_a.pro_v2.compute.fund_flow_engine import (
    build_block_trade_panel,
    build_top_inst_raw_and_1d_summary,
    compute_moneyflow_and_margin_panel,
)
from stock_a.pro_v2.compute.sector_rrg_engine import finalize_sector_strength_with_m4
from stock_a.pro_v2.compute.thermometer_engine import compute_market_thermometer_series
from stock_a.pro_v2.compute.thresholds import (
    BLOCK_DISCOUNT_WINDOW_DAYS,
    HEAVY_REDUCTION_WINDOW_DAYS,
    PLEDGE_MAX_AGE_DAYS,
    REPURCHASE_WINDOW_DAYS,
    SCORE_FLOW_5D_MIN_VALID_DAYS,
    SCORE_FLOW_5D_WINDOW,
    SCORE_FLOW_20D_MIN_VALID_DAYS,
    SCORE_FLOW_20D_WINDOW,
    SECTOR_MONEYFLOW_MIN_COVERAGE,
)
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df

try:
    from numba import njit, prange
except ImportError:  # pragma: no cover

    def njit(*args, **kwargs):
        def _dec(fn):
            return fn

        return _dec

    prange = range

# 全历史物化 M4 详情表清单（全市场日更下允许受控整表替换，彻底消除上游撤回幽灵）
M4_FULL_HISTORY_DETAIL_TABLES: tuple[str, ...] = (
    "symbol_details/fundamentals_pit",
    "symbol_details/dividend",
    "symbol_details/forecast_express",
    "symbol_details/holdernumber",
    "symbol_details/holdertrade",
    "symbol_details/pledge",
    "symbol_details/repurchase",
    "symbol_details/top10",
)

# W4 原始来源到 8 张全历史详情表的单一真相映射（用于逐表隔离增量重算，防单源更新误清他表父快照）
W4_SOURCE_TO_DETAIL_TABLE: dict[str, str] = {
    "income": "symbol_details/fundamentals_pit",
    "balancesheet": "symbol_details/fundamentals_pit",
    "cashflow": "symbol_details/fundamentals_pit",
    "fina_indicator": "symbol_details/fundamentals_pit",
    "dividend": "symbol_details/dividend",
    "forecast": "symbol_details/forecast_express",
    "express": "symbol_details/forecast_express",
    "stk_holdernumber": "symbol_details/holdernumber",
    "stk_holdertrade": "symbol_details/holdertrade",
    "pledge_stat": "symbol_details/pledge",
    "repurchase": "symbol_details/repurchase",
    "top10_floatholders": "symbol_details/top10",
}

W4_DETAIL_TABLE_SOURCES: dict[str, tuple[str, ...]] = {
    "symbol_details/fundamentals_pit": (
        "income",
        "balancesheet",
        "cashflow",
        "fina_indicator",
    ),
    "symbol_details/dividend": ("dividend",),
    "symbol_details/forecast_express": ("forecast", "express"),
    "symbol_details/holdernumber": ("stk_holdernumber",),
    "symbol_details/holdertrade": ("stk_holdertrade",),
    "symbol_details/pledge": ("pledge_stat",),
    "symbol_details/repurchase": ("repurchase",),
    "symbol_details/top10": ("top10_floatholders",),
}

W4_DETAIL_TABLE_DATE_COL: dict[str, str] = {
    "symbol_details/fundamentals_pit": "pit_ann_date",
    "symbol_details/dividend": "ann_date",
    "symbol_details/forecast_express": "pit_ann_date",
    "symbol_details/holdernumber": "ann_date",
    "symbol_details/holdertrade": "ann_date",
    "symbol_details/pledge": "end_date",
    "symbol_details/repurchase": "ann_date",
    "symbol_details/top10": "ann_date",
}

_HK_EXCHANGE_CODES: frozenset[str] = frozenset({"HKEX", "XHKG", "HK"})


def read_raw_domain(
    raw_root: Path,
    domain: str,
    *,
    date_col: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    columns: list[str] | tuple[str, ...] | None = None,
) -> pl.DataFrame:
    """统一读取 raw/ 下的单文件、year=YYYY 分区或 bucket=BB 分桶域，无文件时返回空 DataFrame。"""
    single_file = raw_root / f"{domain}.parquet"
    domain_dir = (
        raw_root / BUCKETED_RAW_DOMAINS[domain]
        if domain in BUCKETED_RAW_DOMAINS
        else raw_root / domain
    )
    if not domain_dir.is_dir() and domain in BUCKETED_RAW_DOMAINS:
        domain_dir = raw_root / domain

    files: list[Path] = []
    if domain_dir.is_dir():
        year_files = sorted(domain_dir.glob("year=*/part.parquet"))
        if year_files:
            for p in year_files:
                y_tag = p.parent.name
                if y_tag.startswith("year="):
                    try:
                        y_num = int(y_tag[5:])
                    except ValueError:
                        y_num = None
                    if y_num is not None:
                        if start_date is not None and y_num < start_date.year:
                            continue
                        if end_date is not None and y_num > end_date.year:
                            continue
                files.append(p)
        else:
            bucket_files = sorted(domain_dir.glob("bucket=*/part.parquet"))
            if bucket_files:
                files.extend(bucket_files)
            else:
                files.extend(sorted(domain_dir.glob("*.parquet")))
    elif single_file.is_file():
        files.append(single_file)

    if not files:
        return pl.DataFrame()

    try:
        lf = pl.scan_parquet(
            files[0] if len(files) == 1 else files, hive_partitioning=False
        )
        avail_cols = set(lf.collect_schema().names())
        if date_col and date_col in avail_cols:
            if start_date is not None:
                lf = lf.filter(pl.col(date_col) >= start_date)
            if end_date is not None:
                lf = lf.filter(pl.col(date_col) <= end_date)
        if columns is not None:
            keep = [c for c in columns if c in avail_cols]
            if keep:
                lf = lf.select(keep)
        return lf.collect()
    except Exception:
        frames = [pl.read_parquet(p) for p in files]
        df = (
            frames[0] if len(frames) == 1 else pl.concat(frames, how="vertical_relaxed")
        )
        if columns is not None:
            keep = [c for c in columns if c in df.columns]
            if keep:
                df = df.select(keep)

    if date_col and date_col in df.columns:
        if start_date is not None:
            df = df.filter(pl.col(date_col) >= start_date)
        if end_date is not None:
            df = df.filter(pl.col(date_col) <= end_date)
    return df


def _group_rows_by_ts_code(df: pl.DataFrame | None) -> dict[str, list[dict[str, Any]]]:
    if df is None or df.is_empty() or "ts_code" not in df.columns:
        return {}
    out: dict[str, list[dict[str, Any]]] = {}
    for row in df.to_dicts():
        code = str(row.get("ts_code") or "")
        if code:
            out.setdefault(code, []).append(row)
    return out


def _build_dividend_projection(
    dividend_df: pl.DataFrame | None, *, as_of_date: date
) -> pl.DataFrame:
    """保留全历史分阶段分红事件投影（P0-20 严禁在物化期按最终日压平删旧预案）。"""
    hist_rows = build_dividend_history_projection(dividend_df, as_of_date=as_of_date)
    if not hist_rows:
        return create_empty_polars_df("symbol_details/dividend")
    return sanitize_df(
        pl.DataFrame(hist_rows, infer_schema_length=None), "symbol_details/dividend"
    )


def _resolve_hk_closed_dates(
    raw_root: Path,
    trade_cal_df: pl.DataFrame | None,
    explicit_hk_closed_dates: set[date] | None = None,
) -> set[date]:
    """合并显式传入、trade_cal 港交所记录与可选 raw/hk_trade_cal.parquet 提取港股休市日（P0-23）。"""
    closed: set[date] = set(explicit_hk_closed_dates or ())

    def _collect_from_cal(df: pl.DataFrame | None, *, require_hk_exch: bool) -> None:
        if df is None or df.is_empty() or "trade_date" not in df.columns:
            return
        if "is_open" not in df.columns:
            return
        sub = df
        if require_hk_exch:
            if "exchange" not in sub.columns:
                return
            sub = sub.filter(
                pl.col("exchange")
                .cast(pl.String, strict=False)
                .str.to_uppercase()
                .is_in(list(_HK_EXCHANGE_CODES))
            )
        if sub.is_empty():
            return
        sub = sub.filter(pl.col("is_open") == 0)
        for d in sub["trade_date"].drop_nulls().to_list():
            if isinstance(d, date):
                closed.add(d)

    _collect_from_cal(trade_cal_df, require_hk_exch=True)
    hk_cal_path = raw_root / "hk_trade_cal.parquet"
    if hk_cal_path.is_file():
        try:
            hk_df = pl.read_parquet(hk_cal_path)
            _collect_from_cal(hk_df, require_hk_exch=False)
        except Exception:
            pass
    return closed


def _extract_sse_calendar(
    trade_cal_df: pl.DataFrame | None,
    *,
    as_of_date: date,
) -> tuple[list[date], date | None]:
    """提取未经 warmup_start 截断的完整 SSE 官方开市日与日历最早覆盖日（P0-21）。"""
    if (
        trade_cal_df is None
        or trade_cal_df.is_empty()
        or "trade_date" not in trade_cal_df.columns
    ):
        return [], None
    cal_sse = trade_cal_df
    if "exchange" in cal_sse.columns:
        cal_sse = cal_sse.filter(
            pl.col("exchange").is_null()
            | (
                pl.col("exchange").cast(pl.String, strict=False).str.to_uppercase()
                == "SSE"
            )
        )
    if cal_sse.is_empty():
        return [], None
    min_d = cal_sse["trade_date"].min()
    cal_min_date = min_d if isinstance(min_d, date) else None
    open_list = (
        cal_sse.filter((pl.col("is_open") == 1) & (pl.col("trade_date") <= as_of_date))
        .select("trade_date")
        .unique()
        .sort("trade_date")["trade_date"]
        .to_list()
    )
    return [d for d in open_list if isinstance(d, date)], cal_min_date


def _is_calendar_window_fully_ready(
    td: date,
    window_days: int,
    full_sse_open_dates: list[date],
    sse_cal_min_date: date | None,
    ready_dates: set[date],
    *,
    check_leading_weekend: bool = False,
) -> bool:
    """按真实自然日窗口 [td-(window_days-1), td] 核验全窗官方交易日是否 100% 就绪（P0-21）。

    - 若官方日历本身截断在窗口起点之后（sse_cal_min_date > win_start），无法证明前置无交易日，一律返回 False；
    - 对于 W4 公告类源（check_leading_weekend=True），若窗口首日落在周末/节假日，须同时核验紧邻其前的
      上一个官方交易日已就绪（或已有落在 [win_start, win_open[0]) 的就绪记录），防初始化首日漏扫前置周末。
    """
    win_start = td - timedelta(days=window_days - 1)
    if sse_cal_min_date is None or sse_cal_min_date > win_start:
        return False
    i_lo = bisect_left(full_sse_open_dates, win_start)
    i_hi = bisect_right(full_sse_open_dates, td)
    win_open = full_sse_open_dates[i_lo:i_hi]
    if not win_open:
        return False
    if not all(d in ready_dates for d in win_open):
        return False
    if check_leading_weekend and win_open[0] > win_start:
        has_in_gap = any(win_start <= d < win_open[0] for d in ready_dates)
        if not has_in_gap:
            if i_lo <= 0:
                return False
            prev_open = full_sse_open_dates[i_lo - 1]
            if prev_open not in ready_dates:
                return False
    return True


@njit(parallel=True, cache=True)
def _compute_rolling_flow_ratios_nb(
    sym_starts: np.ndarray,
    sym_ends: np.ndarray,
    sess_idx: np.ndarray,
    net_yuan: np.ndarray,
    raw_amount: np.ndarray,
    w5: int,
    min5: int,
    w20: int,
    min20: int,
) -> tuple[np.ndarray, np.ndarray]:
    """20 核按股并行计算官方会话窗口滚动资金比 flow_5d_ratio (5日>=4有效) 与 flow_20d_ratio (20日>=16有效)。

    严格沿官方交易日序号 `sess_idx` 判断滑窗（停牌/缺失占槽不凑天数）；
    同一有效日需同时具备有限 `net_yuan` 与正有限 `raw_amount`。
    """
    n = sess_idx.shape[0]
    out5 = np.full(n, np.nan, dtype=np.float64)
    out20 = np.full(n, np.nan, dtype=np.float64)
    n_syms = sym_starts.shape[0]
    for si in prange(n_syms):
        s = sym_starts[si]
        e = sym_ends[si]
        l5 = s
        sum_n5 = 0.0
        sum_a5 = 0.0
        cnt5 = 0

        l20 = s
        sum_n20 = 0.0
        sum_a20 = 0.0
        cnt20 = 0

        for i in range(s, e):
            cur_idx = sess_idx[i]
            nv = net_yuan[i]
            av = raw_amount[i]
            is_val = math.isfinite(nv) and math.isfinite(av) and av > 0.0
            if is_val:
                sum_n5 += nv
                sum_a5 += av
                cnt5 += 1
                sum_n20 += nv
                sum_a20 += av
                cnt20 += 1

            lo5 = cur_idx - w5 + 1
            while l5 <= i and sess_idx[l5] < lo5:
                onv = net_yuan[l5]
                oav = raw_amount[l5]
                if math.isfinite(onv) and math.isfinite(oav) and oav > 0.0:
                    sum_n5 -= onv
                    sum_a5 -= oav
                    cnt5 -= 1
                l5 += 1

            lo20 = cur_idx - w20 + 1
            while l20 <= i and sess_idx[l20] < lo20:
                onv = net_yuan[l20]
                oav = raw_amount[l20]
                if math.isfinite(onv) and math.isfinite(oav) and oav > 0.0:
                    sum_n20 -= onv
                    sum_a20 -= oav
                    cnt20 -= 1
                l20 += 1

            if cnt5 >= min5 and sum_a5 > 0.0:
                out5[i] = sum_n5 / sum_a5
            if cnt20 >= min20 and sum_a20 > 0.0:
                out20[i] = sum_n20 / sum_a20

    return out5, out20


def _compute_rolling_flow_df(
    mf_margin_df: pl.DataFrame,
    daily_df: pl.DataFrame,
    open_dates: list[date],
    *,
    target_keys_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """计算全量 (trade_date, ts_code) 的 5/20 官方会话滚动主力资金比（严格官方会话窗口）。

    R2-P1-14：按官方交易日历左连接资金流与成交额（禁止 mf inner join d_amt），
    确保停牌或单日缺资金流时仍保留合法 4/5 与 16/20 滚动窗口，对齐 fund_flow_engine。
    """
    empty = pl.DataFrame(
        schema={
            "trade_date": pl.Date,
            "ts_code": pl.String,
            "flow_5d_ratio": pl.Float64,
            "flow_20d_ratio": pl.Float64,
        }
    )
    if (mf_margin_df.is_empty() and daily_df.is_empty()) or not open_dates:
        return empty
    amt_col = "raw_amount" if "raw_amount" in daily_df.columns else "amount"
    if amt_col not in daily_df.columns:
        return empty

    cal_map = pl.DataFrame(
        {
            "trade_date": sorted(open_dates),
            "_sess_idx": list(range(len(open_dates))),
        },
        schema={"trade_date": pl.Date, "_sess_idx": pl.Int32},
    )
    d_amt = (
        daily_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col(amt_col).cast(pl.Float64).alias("_amt"),
            ]
        )
        .filter(
            pl.col("_amt").is_not_null()
            & pl.col("_amt").is_finite()
            & (pl.col("_amt") > 0.0)
        )
        .unique(subset=["trade_date", "ts_code"], keep="last")
    )
    mf = (
        mf_margin_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("moneyflow_net_yuan").cast(pl.Float64).alias("_net"),
            ]
        )
        .filter(pl.col("_net").is_not_null() & pl.col("_net").is_finite())
        .unique(subset=["trade_date", "ts_code"], keep="last")
        if not mf_margin_df.is_empty()
        else pl.DataFrame(
            schema={"trade_date": pl.Date, "ts_code": pl.String, "_net": pl.Float64}
        )
    )
    key_parts = [
        d_amt.select(["trade_date", "ts_code"]),
        mf.select(["trade_date", "ts_code"]),
    ]
    if target_keys_df is not None and not target_keys_df.is_empty():
        key_parts.append(
            target_keys_df.select(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("ts_code").cast(pl.String),
                ]
            )
        )
    all_keys = pl.concat(key_parts, how="vertical").unique()
    joined = (
        all_keys.join(cal_map, on="trade_date", how="inner")
        .join(mf, on=["trade_date", "ts_code"], how="left")
        .join(d_amt, on=["trade_date", "ts_code"], how="left")
        .sort(["ts_code", "_sess_idx"])
    )
    if joined.is_empty():
        return empty

    syms = joined["ts_code"].to_list()
    starts: list[int] = []
    ends: list[int] = []
    gs = 0
    for i in range(1, len(syms)):
        if syms[i] != syms[gs]:
            starts.append(gs)
            ends.append(i)
            gs = i
    starts.append(gs)
    ends.append(len(syms))

    out5, out20 = _compute_rolling_flow_ratios_nb(
        np.asarray(starts, dtype=np.int64),
        np.asarray(ends, dtype=np.int64),
        np.ascontiguousarray(joined["_sess_idx"].to_numpy(), dtype=np.int32),
        np.ascontiguousarray(
            joined["_net"].fill_null(float("nan")).to_numpy(), dtype=np.float64
        ),
        np.ascontiguousarray(
            joined["_amt"].fill_null(float("nan")).to_numpy(), dtype=np.float64
        ),
        int(SCORE_FLOW_5D_WINDOW),
        int(SCORE_FLOW_5D_MIN_VALID_DAYS),
        int(SCORE_FLOW_20D_WINDOW),
        int(SCORE_FLOW_20D_MIN_VALID_DAYS),
    )
    return joined.select(["trade_date", "ts_code"]).with_columns(
        [
            pl.Series("flow_5d_ratio", out5, dtype=pl.Float64).fill_nan(None),
            pl.Series("flow_20d_ratio", out20, dtype=pl.Float64).fill_nan(None),
        ]
    )


def _read_parent_detail_table(
    parent_snapshot_dir: Path | None, table_name: str
) -> pl.DataFrame | None:
    """从父快照读取既有 M4 明细表（R2-P0-07：同时兼容单文件 <table>.parquet 与年分区目录 <table>/year=*/part.parquet）。"""
    if parent_snapshot_dir is None:
        return None
    files: list[Path] = []
    tdir = parent_snapshot_dir / table_name
    if tdir.is_dir():
        files = sorted(tdir.glob("year=*/part.parquet"))
        if not files:
            single_in_dir = tdir / "part.parquet"
            if single_in_dir.is_file():
                files = [single_in_dir]
    if not files:
        single_pq = parent_snapshot_dir / f"{table_name}.parquet"
        if single_pq.is_file():
            files = [single_pq]
    if not files:
        return None
    frames = [pl.read_parquet(f) for f in files]
    non_empty = [f for f in frames if not f.is_empty()]
    if not non_empty:
        return create_empty_polars_df(table_name)
    return pl.concat(non_empty, how="vertical_relaxed")


def backfill_sector_daily_metrics_m4(
    sector_metrics_df: pl.DataFrame,
    cross_section_df: pl.DataFrame,
    *,
    moneyflow_failed_dates: set[date] | None = None,
    moneyflow_min_coverage: float = SECTOR_MONEYFLOW_MIN_COVERAGE,
) -> pl.DataFrame:
    """用回填完 M4 资金流与估值分位的日截面，由同一规范有效成员集聚合行业资金并结算完整主线分。

    严格遵守 TDD §4.2 / §5.1：
    - 彻底废除 `pl.coalesce` 留旧值：仅对明确属于 `moneyflow_failed_dates`（采集失败/待就绪，非 `LEGALLY_EMPTY`）的日期
      保留父快照旧资金值；`READY / LEGALLY_EMPTY` 日期直接以本轮聚合结果覆盖（合法空/撤回严格置 NULL）；
    - 由同一规范非冲突有效活跃成员集同步聚合 `moneyflow_net_yuan` 分子、`moneyflow_covered_amount` 分母
      与 `moneyflow_covered_active` 计数，确保资金覆盖率 `moneyflow_covered_active / active_count >= 0.80` 精确；
    - 随后调用 `finalize_sector_strength_with_m4` 结算 L1/L2 完整 `sector_strength_score` 与 `sector_score_coverage_mask`（L3 恒 NULL）。
    """
    if sector_metrics_df.is_empty():
        return sector_metrics_df
    if cross_section_df.is_empty():
        return finalize_sector_strength_with_m4(
            sector_metrics_df, moneyflow_min_coverage=moneyflow_min_coverage
        )

    cs = cross_section_df.with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("ts_code").cast(pl.String),
        ]
    )
    # 严格限定沪深三板正式研究总体（物理排除 .BJ / 非研究股，同时剔除 PRE_LISTING / POST_DELISTING）
    if "is_research_universe" in cs.columns:
        cs = cs.filter(pl.col("is_research_universe") == True)  # noqa: E712
    else:
        cs = cs.filter(~pl.col("ts_code").str.ends_with(".BJ"))
    if "is_bj" in cs.columns:
        cs = cs.filter(pl.col("is_bj").fill_null(False) == False)  # noqa: E712

    if "bar_state" in cs.columns:
        cs_in_mkt = cs.filter(
            ~pl.col("bar_state")
            .cast(pl.String)
            .is_in(["PRE_LISTING", "POST_DELISTING"])
        )
        is_actual_expr = pl.col("bar_state").cast(pl.String) == "ACTUAL"
    else:
        cs_in_mkt = cs
        is_actual_expr = pl.lit(True)

    if cs_in_mkt.is_empty():
        return finalize_sector_strength_with_m4(
            sector_metrics_df, moneyflow_min_coverage=moneyflow_min_coverage
        )

    has_mf = "moneyflow_net_yuan" in cs_in_mkt.columns
    has_amt = "raw_amount" in cs_in_mkt.columns
    has_pe = "pe_ttm_pct5y" in cs_in_mkt.columns
    if not has_mf and not has_pe:
        return finalize_sector_strength_with_m4(
            sector_metrics_df, moneyflow_min_coverage=moneyflow_min_coverage
        )

    mf_val_expr = (
        pl.col("moneyflow_net_yuan").cast(pl.Float64, strict=False)
        if has_mf
        else pl.lit(None, dtype=pl.Float64)
    )
    amt_val_expr = (
        pl.col("raw_amount").cast(pl.Float64, strict=False)
        if has_amt
        else pl.lit(None, dtype=pl.Float64)
    )
    mf_only_valid = is_actual_expr & mf_val_expr.is_not_null() & mf_val_expr.is_finite()
    # 同一规范有效成员集（分子分母同源）：非冲突 + ACTUAL + 研究总体 + 资金流有限 + 正成交额
    same_mf_member = (
        mf_only_valid
        & amt_val_expr.is_not_null()
        & amt_val_expr.is_finite()
        & (amt_val_expr > 0.0)
    )
    pe_val_expr = (
        pl.col("pe_ttm_pct5y").cast(pl.Float64, strict=False)
        if has_pe
        else pl.lit(None, dtype=pl.Float64)
    )
    pe_valid = pe_val_expr.is_not_null() & pe_val_expr.is_finite()

    cs_in_mkt = cs_in_mkt.with_columns(
        [
            same_mf_member.alias("_mf_mem"),
            mf_only_valid.alias("_mf_any"),
            pl.when(same_mf_member)
            .then(mf_val_expr)
            .otherwise(None)
            .alias("_mf_net_m"),
            pl.when(mf_only_valid)
            .then(mf_val_expr)
            .otherwise(None)
            .alias("_mf_net_any"),
            pl.when(same_mf_member)
            .then(amt_val_expr)
            .otherwise(None)
            .alias("_mf_amt_m"),
            pl.when(pe_valid).then(pe_val_expr).otherwise(None).alias("_pe_m"),
        ]
    )

    level_frames: list[pl.DataFrame] = []
    for lvl, col_name in (
        ("L1", "sw_l1_code"),
        ("L2", "sw_l2_code"),
        ("L3", "sw_l3_code"),
    ):
        if col_name not in cs_in_mkt.columns:
            continue
        sub = cs_in_mkt.filter(
            pl.col(col_name).is_not_null()
            & (pl.col(col_name).cast(pl.String).str.strip_chars() != "")
        )
        if sub.is_empty():
            continue
        grp = (
            sub.with_columns(
                pl.col(col_name).cast(pl.String).str.strip_chars().alias("_sec_code")
            )
            .group_by(["trade_date", "_sec_code"])
            .agg(
                [
                    pl.col("_mf_mem")
                    .sum()
                    .cast(pl.Int32)
                    .alias("moneyflow_covered_active"),
                    # 优先使用分子分母同集的资金净额；仅当全行业无 raw_amount 时保留纯展示 moneyflow_net_yuan（分母/比率/主线分仍严格 NULL）
                    pl.when(pl.col("_mf_mem").sum() > 0)
                    .then(pl.col("_mf_net_m").sum())
                    .when(pl.col("_mf_any").sum() > 0)
                    .then(pl.col("_mf_net_any").sum())
                    .otherwise(None)
                    .alias("_bf_mf_net"),
                    pl.when(pl.col("_mf_mem").sum() > 0)
                    .then(pl.col("_mf_amt_m").sum())
                    .otherwise(None)
                    .alias("_bf_mf_amt"),
                    pl.when(pl.col("_pe_m").is_not_null().sum() > 0)
                    .then(pl.col("_pe_m").median())
                    .otherwise(None)
                    .alias("_bf_med_pe"),
                ]
            )
            .with_columns(pl.lit(lvl, dtype=pl.String).alias("_sec_lvl"))
        )
        level_frames.append(grp)

    if not level_frames:
        return finalize_sector_strength_with_m4(
            sector_metrics_df, moneyflow_min_coverage=moneyflow_min_coverage
        )

    agg_all = pl.concat(level_frames, how="vertical")
    failed_dates_list = sorted(moneyflow_failed_dates) if moneyflow_failed_dates else []
    keep_parent_mf = (
        pl.col("trade_date").is_in(failed_dates_list)
        if failed_dates_list
        else pl.lit(False)
    )

    # 覆盖本轮日期的行业资金与估值分位（仅当 trade_date 落在本轮 cross_section_df 中才刷新）
    cs_dates_list = sorted(cs_in_mkt["trade_date"].unique().to_list())
    in_target_dates = pl.col("trade_date").is_in(cs_dates_list)

    joined = sector_metrics_df.with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("sector_level").cast(pl.String).alias("_sec_lvl"),
            pl.col("sector_code").cast(pl.String).alias("_sec_code"),
        ]
    ).join(agg_all, on=["trade_date", "_sec_lvl", "_sec_code"], how="left")

    new_mf_net = (
        pl.when(in_target_dates & ~keep_parent_mf)
        .then(pl.col("_bf_mf_net"))
        .otherwise(pl.col("moneyflow_net_yuan"))
    )
    new_mf_amt = (
        pl.when(in_target_dates & ~keep_parent_mf)
        .then(pl.col("_bf_mf_amt"))
        .otherwise(pl.col("moneyflow_covered_amount"))
    )
    new_mf_ratio = (
        pl.when(
            new_mf_net.is_not_null() & new_mf_amt.is_not_null() & (new_mf_amt > 0.0)
        )
        .then(new_mf_net / new_mf_amt)
        .otherwise(None)
    )
    new_med_pe = (
        pl.when(in_target_dates)
        .then(pl.col("_bf_med_pe"))
        .otherwise(pl.col("median_pe_ttm_pct5y"))
    )

    out = joined.with_columns(
        [
            new_mf_net.alias("moneyflow_net_yuan"),
            new_mf_amt.alias("moneyflow_covered_amount"),
            new_mf_ratio.alias("moneyflow_net_ratio"),
            new_med_pe.alias("median_pe_ttm_pct5y"),
            pl.col("moneyflow_covered_active").fill_null(0).cast(pl.Int32),
        ]
    )

    # P1-03：预先留存 moneyflow_failed_dates 日的父快照原主线分与掩码，防覆盖计数为 0 时被误清零
    parent_failed_keep: pl.DataFrame | None = None
    if failed_dates_list:
        parent_failed_keep = (
            sector_metrics_df.with_columns(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("sector_level").cast(pl.String),
                    pl.col("sector_code").cast(pl.String),
                ]
            )
            .filter(pl.col("trade_date").is_in(failed_dates_list))
            .select(
                [
                    "trade_date",
                    "sector_level",
                    "sector_code",
                    pl.col("sector_strength_score").alias("_prev_full_str"),
                    pl.col("sector_score_coverage_mask").alias("_prev_cov_mask"),
                ]
            )
        )

    cov_active_df = out.select(
        [
            pl.col("trade_date"),
            pl.col("sector_level"),
            pl.col("sector_code"),
            pl.col("moneyflow_covered_active"),
        ]
    )
    out = out.drop(
        [
            "_sec_lvl",
            "_sec_code",
            "_bf_mf_net",
            "_bf_mf_amt",
            "_bf_med_pe",
            "moneyflow_covered_active",
        ]
    )
    finalized = finalize_sector_strength_with_m4(
        out,
        moneyflow_covered_active_df=cov_active_df,
        moneyflow_min_coverage=moneyflow_min_coverage,
    )
    if parent_failed_keep is not None and not parent_failed_keep.is_empty():
        finalized = (
            finalized.with_columns(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("sector_level").cast(pl.String),
                    pl.col("sector_code").cast(pl.String),
                ]
            )
            .join(
                parent_failed_keep,
                on=["trade_date", "sector_level", "sector_code"],
                how="left",
            )
            .with_columns(
                [
                    pl.when(pl.col("trade_date").is_in(failed_dates_list))
                    .then(pl.col("_prev_full_str"))
                    .otherwise(pl.col("sector_strength_score"))
                    .alias("sector_strength_score"),
                    pl.when(pl.col("trade_date").is_in(failed_dates_list))
                    .then(pl.col("_prev_cov_mask"))
                    .otherwise(pl.col("sector_score_coverage_mask"))
                    .alias("sector_score_coverage_mask"),
                ]
            )
            .drop(["_prev_full_str", "_prev_cov_mask"])
        )
        return sanitize_df(finalized, "sector_daily_metrics")
    return finalized


def _build_simple_detail_projection(
    raw_df: pl.DataFrame | None,
    *,
    table_name: str,
    date_col: str,
    as_of_date: date,
) -> pl.DataFrame:
    if raw_df is None or raw_df.is_empty():
        return create_empty_polars_df(table_name)
    df = raw_df
    if date_col in df.columns:
        df = df.filter(
            pl.col(date_col).is_not_null() & (pl.col(date_col) <= as_of_date)
        )
    if table_name == "symbol_details/top10" and "end_date" in df.columns:
        # P0-29：symbol_details/top10 按 end_date 年分区，显式剔除空 end_date 防落入非法 year=0000
        df = df.filter(pl.col("end_date").is_not_null())
    if df.is_empty():
        return create_empty_polars_df(table_name)
    return sanitize_df(df, table_name)


def can_inherit_parent_fin_zero_change(
    raw_root: Path,
    target_cs_df: pl.DataFrame,
    parent_prev_fin_df: pl.DataFrame | None,
) -> bool:
    """毫秒级懒扫验证常规日更能否 0-ULP 精确继承父快照前一日财报因子（免全盘读取 5 张 35 万行宽表）。

    必须同时满足全部 4 项硬条件，任一不满足立刻返回 False 回退完整读取与精准重算：
    1) parent_prev_fin_df 为严格早于 min(target_dates) 的单日全市场快照；
    2) target_cs_df 中每日股票集无新入池、研究总体集合与前日完全相等、sw_l1_code 零变动；
    3) raw/{income,balancesheet,cashflow,fina_indicator,dividend} 仅懒扫日期列确认在
       (prev_date, max_target_date] 内绝对无新增公告或除权日；
    4) 至少存在 1 张非空财报源文件。
    """
    if (
        target_cs_df.is_empty()
        or parent_prev_fin_df is None
        or parent_prev_fin_df.is_empty()
    ):
        return False
    req_p = {
        "ts_code",
        "trade_date",
        "is_research_universe",
        "sw_l1_code",
        "f_score",
        "sue",
        "sloan_accrual",
        "risk_flags",
        "risk_valid_mask",
    }
    if not req_p.issubset(set(parent_prev_fin_df.columns)):
        return False
    p_dates = parent_prev_fin_df["trade_date"].cast(pl.Date).unique().to_list()
    if len(p_dates) != 1 or not isinstance(p_dates[0], date):
        return False
    prev_d = p_dates[0]
    t_dates = sorted(target_cs_df["trade_date"].cast(pl.Date).unique().to_list())
    if not t_dates or not isinstance(t_dates[0], date) or prev_d >= t_dates[0]:
        return False
    max_d = t_dates[-1]

    # 条件 2：快速核对股票集、研究总体与 sw_l1_code 零变化
    p_map = {
        str(r[0]): (bool(r[1]), r[2])
        for r in parent_prev_fin_df.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("is_research_universe").cast(pl.Boolean).fill_null(False),
                pl.col("sw_l1_code")
                .cast(pl.String)
                .str.strip_chars()
                .replace("", None),
            ]
        )
        .unique(subset=["ts_code"], keep="last")
        .iter_rows()
    }
    p_ru = {s for s, (ru, _) in p_map.items() if ru}
    t_sw_col = (
        pl.col("sw_l1_code").cast(pl.String).str.strip_chars().replace("", None)
        if "sw_l1_code" in target_cs_df.columns
        else pl.lit(None, dtype=pl.String).alias("sw_l1_code")
    )
    t_ru_col = (
        pl.col("is_research_universe").cast(pl.Boolean).fill_null(False)
        if "is_research_universe" in target_cs_df.columns
        else pl.lit(False, dtype=pl.Boolean).alias("is_research_universe")
    )
    t_check = target_cs_df.select(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("ts_code").cast(pl.String),
            t_ru_col.alias("_ru"),
            t_sw_col.alias("_sw"),
        ]
    )
    for _, sub_d in t_check.group_by("trade_date", maintain_order=False):
        day_ru: set[str] = set()
        for sym_s, ru_b, sw_s in sub_d.select(["ts_code", "_ru", "_sw"]).iter_rows():
            prev_t = p_map.get(str(sym_s))
            if prev_t is None or prev_t[1] != sw_s:
                return False
            if ru_b:
                day_ru.add(str(sym_s))
        if day_ru != p_ru:
            return False

    # 条件 3 & 4：仅懒扫 5 张财报/分红 Parquet 日期列，毫秒级确认 (prev_d, max_d] 零新增公告
    fin_date_cols = (
        "f_ann_date",
        "ann_date",
        "imp_ann_date",
        "pit_ann_date",
        "ex_date",
    )
    # R3-P1-16：按用户最高权威决定（简单稳妥确定性优先于脆弱优化快路），保守关闭零变更继承快路
    _ = (raw_root, target_cs_df, parent_prev_fin_df, fin_date_cols)
    return False


def materialize_m4_domain(
    *,
    raw_root: Path,
    price_features_df: pl.DataFrame,
    full_cross_section_df: pl.DataFrame,
    target_cross_section_df: pl.DataFrame,
    full_limit_events_df: pl.DataFrame,
    full_limit_states_df: pl.DataFrame | None = None,
    full_limit_coverage_df: pl.DataFrame | None = None,
    extended_cs_df: pl.DataFrame | None = None,
    stock_basic_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    daily_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None,
    as_of_date: date,
    warmup_start: date,
    target_dates: list[date] | None = None,
    include_empty_tables: bool = False,
    include_empty_full_history_details: bool = False,
    top_inst_tier_status: str = "READY",
    source_ready_flags: dict[str, bool] | None = None,
    top_inst_missing_dates: set[date] | None = None,
    ready_dates_by_source: dict[str, set[date]] | None = None,
    failed_dates_by_source: dict[str, set[date]] | None = None,
    hk_closed_dates: set[date] | None = None,
    changed_w4_symbols: set[str] | None = None,
    changed_w4_symbols_by_table: dict[str, set[str] | None] | None = None,
    parent_snapshot_dir: Path | None = None,
    thermometer_full_history: bool = True,
    skip_thermometer: bool = False,
    parent_thermometer_df: pl.DataFrame | None = None,
    thermometer_recompute_from_date: date | None = None,
    precomputed_daily_aggregates: dict[date, dict[str, Any]] | None = None,
    thermometer_open_dates_override: list[date] | None = None,
    w4_table_modes_out: dict[str, str] | None = None,
) -> tuple[pl.DataFrame, dict[str, pl.DataFrame]]:
    """统一物化工作项 20–24 全域表，并逐日严格 PIT 回填 target_cross_section_df。

    V3.2 关键硬化：
    - 市场温度计全历史直推（废除 310 会话截窗，`thermometer_full_history=True` 时读取权威起点至今全历史）；
    - 8 张 W4 明细表支持 `changed_w4_symbols + parent_snapshot_dir` 局部增量更新，避免日更重写 5,500 股全历史；
    - 回填 `flow_5d_ratio / flow_20d_ratio / margin_net_buy_ratio / is_margin_eligible`；
    - 严格按 `ready_dates_by_source / failed_dates_by_source` 废除 `pl.coalesce` 留旧值（合法空/撤回必清旧值）。
    """
    ready_map = source_ready_flags or {}
    failed_by_src = failed_dates_by_source or {}

    # 1. 读取 raw/ 中的 M4 原始域（温度计全历史重算时 index_daily / hsgt / margin 从权威起点全读）
    thermo_read_start = None if thermometer_full_history else warmup_start
    index_daily_df = read_raw_domain(
        raw_root,
        "index_daily",
        date_col="trade_date",
        start_date=thermo_read_start,
        end_date=as_of_date,
    )
    moneyflow_df = read_raw_domain(
        raw_root,
        "moneyflow",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
        columns=(
            "ts_code",
            "trade_date",
            "buy_lg_amount",
            "buy_elg_amount",
            "sell_lg_amount",
            "sell_elg_amount",
        ),
    )
    hsgt_df = read_raw_domain(
        raw_root,
        "moneyflow_hsgt",
        date_col="trade_date",
        start_date=thermo_read_start,
        end_date=as_of_date,
    )
    margin_df = read_raw_domain(
        raw_root,
        "margin",
        date_col="trade_date",
        start_date=thermo_read_start,
        end_date=as_of_date,
    )
    margin_detail_df = read_raw_domain(
        raw_root,
        "margin_detail",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
        columns=(
            "ts_code",
            "trade_date",
            "rzye",
            "rzmre",
            "rzche",
            "rqye",
            "rzrqye",
        ),
    )
    # P0-04：严格按 W3 结算就绪日期裁剪 margin / margin_detail，严禁晚间消费路径读到未过 09:05 截止窗的 W3 提前回包
    if ready_dates_by_source is not None:
        m_ready_dates = ready_dates_by_source.get("margin", set())
        if not margin_df.is_empty():
            margin_df = (
                margin_df.filter(pl.col("trade_date").is_in(sorted(m_ready_dates)))
                if m_ready_dates
                else margin_df.clear()
            )
        md_ready_dates = ready_dates_by_source.get("margin_detail", set())
        if not margin_detail_df.is_empty():
            margin_detail_df = (
                margin_detail_df.filter(
                    pl.col("trade_date").is_in(sorted(md_ready_dates))
                )
                if md_ready_dates
                else margin_detail_df.clear()
            )
    top_inst_df = read_raw_domain(
        raw_root,
        "top_inst",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )
    block_trade_df = read_raw_domain(
        raw_root,
        "block_trade",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )

    # 财报与筹码域：常规增量先探测能否 0-ULP 继承父快照财报因子，仅在需要重算或物化财报明细表时全读 5 张财报大表
    parent_prev_fin_df: pl.DataFrame | None = None
    fin_zero_change_ok = False
    is_inc_early = (
        parent_snapshot_dir is not None
        and target_dates is not None
        and len(target_dates) > 0
    )
    if is_inc_early and parent_snapshot_dir is not None and target_dates is not None:
        t_min_fin = min(target_dates)
        fin_tbl_changed = False
        if changed_w4_symbols_by_table is not None:
            for ft in ("symbol_details/fundamentals_pit", "symbol_details/dividend"):
                if ft in changed_w4_symbols_by_table:
                    cset = changed_w4_symbols_by_table[ft]
                    if cset is None or len(cset) > 0:
                        fin_tbl_changed = True
                        break
        elif changed_w4_symbols is not None and len(changed_w4_symbols) > 0:
            fin_tbl_changed = True
        if not fin_tbl_changed:
            prev_cs_dir = parent_snapshot_dir / "daily_cross_section"
            if prev_cs_dir.is_dir():
                p_fin_cols = [
                    "ts_code",
                    "trade_date",
                    "is_research_universe",
                    "sw_l1_code",
                    "f_score",
                    "sue",
                    "sloan_accrual",
                    "risk_flags",
                    "risk_valid_mask",
                ]
                for p_yf in sorted(
                    prev_cs_dir.glob("year=*/part.parquet"), reverse=True
                ):
                    y_tag = p_yf.parent.name
                    if y_tag.startswith("year=") and y_tag[5:].isdigit():
                        if int(y_tag[5:]) > t_min_fin.year:
                            continue
                    lf_pf = pl.scan_parquet(p_yf, hive_partitioning=False)
                    if not set(p_fin_cols).issubset(
                        set(lf_pf.collect_schema().names())
                    ):
                        break
                    prev_max_df = (
                        lf_pf.select(pl.col("trade_date").cast(pl.Date))
                        .filter(pl.col("trade_date") < t_min_fin)
                        .select(pl.col("trade_date").max().alias("m"))
                        .collect()
                    )
                    prev_max_d = prev_max_df["m"][0] if prev_max_df.height > 0 else None
                    if isinstance(prev_max_d, date):
                        parent_prev_fin_df = (
                            lf_pf.select(p_fin_cols)
                            .filter(pl.col("trade_date").cast(pl.Date) == prev_max_d)
                            .collect()
                        )
                        break
            if (
                parent_prev_fin_df is not None
                and changed_w4_symbols_by_table is not None
                and not changed_w4_symbols_by_table.get(
                    "symbol_details/fundamentals_pit"
                )
                and not changed_w4_symbols_by_table.get("symbol_details/dividend")
            ):
                fin_zero_change_ok = can_inherit_parent_fin_zero_change(
                    raw_root, target_cross_section_df, parent_prev_fin_df
                )

    # R3-P1-12：遍历全部 8 张 W4 M4 详情表统一检测同契约 Schema 演进漂移，任一漂移即强制该表整表重建
    evolved_m4_tables: set[str] = set()
    if parent_snapshot_dir is not None:
        import pyarrow.parquet as pq

        from stock_a.pro_v2.lake.schemas import (
            compute_arrow_schema_hash,
            compute_table_schema_hash,
        )

        for tbl_chk in M4_FULL_HISTORY_DETAIL_TABLES:
            p_single = parent_snapshot_dir / f"{tbl_chk}.parquet"
            p_dir = parent_snapshot_dir / tbl_chk
            chk_file: Path | None = None
            if p_single.is_file():
                chk_file = p_single
            elif p_dir.is_dir():
                parts = sorted(p_dir.glob("year=*/part.parquet"))
                if parts:
                    chk_file = parts[0]
            if chk_file is None:
                continue
            try:
                if compute_arrow_schema_hash(
                    pq.read_schema(chk_file)
                ) != compute_table_schema_hash(tbl_chk):
                    evolved_m4_tables.add(tbl_chk)
            except OSError:
                continue
    fin_parent_schema_evolved = "symbol_details/fundamentals_pit" in evolved_m4_tables

    if fin_zero_change_ok and not fin_parent_schema_evolved:
        income_df = pl.DataFrame()
        balancesheet_df = pl.DataFrame()
        cashflow_df = pl.DataFrame()
        fina_indicator_df = pl.DataFrame()
        dividend_df = pl.DataFrame()
    else:
        fin_zero_change_ok = False
        income_df = read_raw_domain(raw_root, "income")
        balancesheet_df = read_raw_domain(raw_root, "balancesheet")
        cashflow_df = read_raw_domain(raw_root, "cashflow")
        fina_indicator_df = read_raw_domain(raw_root, "fina_indicator")
        dividend_df = read_raw_domain(raw_root, "dividend")
    forecast_df = read_raw_domain(raw_root, "forecast")
    express_df = read_raw_domain(raw_root, "express")
    holdernumber_df = read_raw_domain(raw_root, "stk_holdernumber")
    holdertrade_df = read_raw_domain(raw_root, "stk_holdertrade")
    pledge_df = read_raw_domain(raw_root, "pledge_stat")
    repurchase_df = read_raw_domain(raw_root, "repurchase")
    top10_df = read_raw_domain(raw_root, "top10_floatholders")

    payloads: dict[str, pl.DataFrame] = {}

    # 2. 资金流与两融明细（symbol_details/moneyflow_margin）
    mf_margin_full = compute_moneyflow_and_margin_panel(
        daily_df=daily_df,
        moneyflow_df=moneyflow_df,
        margin_detail_df=margin_detail_df,
        stock_basic_df=stock_basic_df,
        as_of_date=as_of_date,
    )
    mf_margin_out = (
        mf_margin_full.filter(pl.col("trade_date").is_in(target_dates))
        if (target_dates is not None and not mf_margin_full.is_empty())
        else mf_margin_full
    )
    if not mf_margin_out.is_empty() or include_empty_tables:
        payloads["symbol_details/moneyflow_margin"] = sanitize_df(
            mf_margin_out, "symbol_details/moneyflow_margin"
        )

    # 3. 龙虎榜机构明细与 1D 机构净买入汇总
    top_inst_raw_df, inst_1d_agg = build_top_inst_raw_and_1d_summary(
        top_inst_df,
        as_of_date=as_of_date,
        stock_basic_df=stock_basic_df,
        tier_status=top_inst_tier_status,
    )
    top_inst_out = (
        top_inst_raw_df.filter(pl.col("trade_date").is_in(target_dates))
        if (target_dates is not None and not top_inst_raw_df.is_empty())
        else top_inst_raw_df
    )
    if not top_inst_out.is_empty() or include_empty_tables:
        payloads["symbol_details/top_list_inst"] = sanitize_df(
            top_inst_out, "symbol_details/top_list_inst"
        )

    # 4. 大宗交易明细（R2-P2-17：半连接 stock_basic 剔除可转债等非 A 股代码）
    block_full_df = build_block_trade_panel(
        block_trade_df,
        daily_df,
        as_of_date=as_of_date,
        stock_basic_df=stock_basic_df,
    )
    block_out = (
        block_full_df.filter(pl.col("trade_date").is_in(target_dates))
        if (target_dates is not None and not block_full_df.is_empty())
        else block_full_df
    )
    if not block_out.is_empty() or include_empty_tables:
        payloads["symbol_details/block_trade"] = sanitize_df(
            block_out, "symbol_details/block_trade"
        )

    # 5. 双轨市场温度计（V3.2 废除 310 会话截窗：全历史直推；R2-P0-05：W2/W4 单源补缺 skip_thermometer=True 时绝不用残窗覆写父快照温度计）
    full_sse_open_dates, sse_cal_min_date = _extract_sse_calendar(
        trade_cal_df, as_of_date=as_of_date
    )
    open_dates: list[date] = [
        d for d in full_sse_open_dates if warmup_start <= d <= as_of_date
    ]
    if not open_dates and not full_cross_section_df.is_empty():
        open_dates = sorted(full_cross_section_df["trade_date"].unique().to_list())

    if not skip_thermometer:
        if thermometer_open_dates_override is not None:
            thermo_open_dates = sorted(set(thermometer_open_dates_override))
        elif (
            thermometer_full_history
            and parent_thermometer_df is not None
            and not parent_thermometer_df.is_empty()
            and thermometer_recompute_from_date is not None
        ):
            p_min_d = parent_thermometer_df["trade_date"].min()
            cs_min_d = (
                full_cross_section_df["trade_date"].min()
                if not full_cross_section_df.is_empty()
                else None
            )
            eff_candidates = [d for d in (p_min_d, cs_min_d) if isinstance(d, date)]
            eff_thermo_start = min(eff_candidates) if eff_candidates else warmup_start
            thermo_open_dates = [
                d for d in full_sse_open_dates if eff_thermo_start <= d <= as_of_date
            ] or open_dates
        elif thermometer_full_history and not full_cross_section_df.is_empty():
            cs_min_d = full_cross_section_df["trade_date"].min()
            eff_thermo_start = cs_min_d if isinstance(cs_min_d, date) else warmup_start
            thermo_open_dates = [
                d for d in full_sse_open_dates if eff_thermo_start <= d <= as_of_date
            ] or open_dates
        else:
            thermo_open_dates = open_dates

        eff_hk_closed = _resolve_hk_closed_dates(
            raw_root, trade_cal_df, hk_closed_dates
        )

        thermo_full = compute_market_thermometer_series(
            open_trade_dates=thermo_open_dates,
            index_daily_df=index_daily_df if not index_daily_df.is_empty() else None,
            daily_cross_section_df=full_cross_section_df
            if not full_cross_section_df.is_empty()
            else None,
            limit_events_df=full_limit_events_df
            if not full_limit_events_df.is_empty()
            else None,
            daily_limit_states_df=full_limit_states_df
            if (
                full_limit_states_df is not None and not full_limit_states_df.is_empty()
            )
            else None,
            limit_board_coverage_df=full_limit_coverage_df
            if (
                full_limit_coverage_df is not None
                and not full_limit_coverage_df.is_empty()
            )
            else None,
            price_features_df=price_features_df
            if not price_features_df.is_empty()
            else None,
            hsgt_df=hsgt_df if not hsgt_df.is_empty() else None,
            margin_df=margin_df if not margin_df.is_empty() else None,
            hk_closed_dates=eff_hk_closed if eff_hk_closed else None,
            parent_thermometer_df=parent_thermometer_df,
            recompute_from_date=thermometer_recompute_from_date,
            precomputed_daily_aggregates=precomputed_daily_aggregates,
        )
        thermo_out = (
            thermo_full
            if thermometer_full_history
            else (
                thermo_full.filter(pl.col("trade_date").is_in(target_dates))
                if (target_dates is not None and not thermo_full.is_empty())
                else thermo_full
            )
        )
        if not thermo_out.is_empty() or include_empty_tables:
            payloads["market_thermometer"] = sanitize_df(
                thermo_out, "market_thermometer"
            )

        # 同步将指数收盘价投影至不可变快照 dims/index_daily，供观察池等只读消费端在统一快照租约内读取
        if not index_daily_df.is_empty() and {
            "ts_code",
            "trade_date",
            "close",
        }.issubset(set(index_daily_df.columns)):
            payloads["dims/index_daily"] = (
                index_daily_df.select(["ts_code", "trade_date", "close"])
                .unique(subset=["ts_code", "trade_date"], keep="last")
                .sort(["ts_code", "trade_date"])
            )

    # 6. 财报与筹码 8 张明细表（域2 P1-02/P2-01：严格逐表隔离，按表决定 skip / partial / full，并保护失败域父快照）
    emit_empty_hist = include_empty_tables or include_empty_full_history_details
    is_incremental_snap = parent_snapshot_dir is not None and target_dates is not None

    def _merge_w4_detail_incremental(
        table_name: str, new_partial_df: pl.DataFrame, syms_set: set[str]
    ) -> pl.DataFrame:
        parent_df = _read_parent_detail_table(parent_snapshot_dir, table_name)
        if parent_df is None or parent_df.is_empty():
            return sanitize_df(new_partial_df, table_name)
        kept = parent_df.filter(
            ~pl.col("ts_code").cast(pl.String).is_in(sorted(syms_set))
        )
        if new_partial_df.is_empty():
            return sanitize_df(kept, table_name)
        if kept.is_empty():
            return sanitize_df(new_partial_df, table_name)
        return sanitize_df(
            pl.concat([kept, new_partial_df], how="vertical_relaxed"), table_name
        )

    ready_by_src = ready_dates_by_source or {}

    def _table_has_any_ready_source(table_name: str) -> bool:
        srcs = W4_DETAIL_TABLE_SOURCES.get(table_name, ())
        return any(bool(ready_map.get(s)) or bool(ready_by_src.get(s)) for s in srcs)

    def _table_all_sources_failed(table_name: str) -> bool:
        srcs = W4_DETAIL_TABLE_SOURCES.get(table_name, ())
        if not srcs:
            return False
        if _table_has_any_ready_source(table_name):
            return False
        return all(bool(failed_by_src.get(s)) for s in srcs)

    def _table_all_sources_explicitly_unready(
        table_name: str, raw_frames: tuple[pl.DataFrame, ...]
    ) -> bool:
        if any(not df_r.is_empty() for df_r in raw_frames):
            return False
        if _table_has_any_ready_source(table_name):
            return False
        srcs = W4_DETAIL_TABLE_SOURCES.get(table_name, ())
        tracked = [s for s in srcs if s in ready_map]
        return bool(tracked) and all(not bool(ready_map[s]) for s in tracked)

    def _resolve_w4_table_plan(
        table_name: str, raw_frames: tuple[pl.DataFrame, ...]
    ) -> tuple[str, set[str] | None]:
        if not is_incremental_snap:
            return "full", None
        # 失败域保护：若该表所有上游源均在本轮失败，严禁重写/清空父快照历史行
        if _table_all_sources_failed(table_name):
            return "skip", None
        if changed_w4_symbols_by_table is not None:
            if table_name not in changed_w4_symbols_by_table:
                return "skip", None
            tbl_syms = changed_w4_symbols_by_table[table_name]
            if tbl_syms is None:
                if _table_all_sources_explicitly_unready(table_name, raw_frames):
                    return "skip", None
                return "full", None
            if len(tbl_syms) == 0:
                return "skip", None
            return "partial", set(tbl_syms)
        if changed_w4_symbols is not None:
            if len(changed_w4_symbols) == 0:
                return "skip", None
            if _table_all_sources_explicitly_unready(table_name, raw_frames):
                return "skip", None
            return "partial", set(changed_w4_symbols)
        if _table_all_sources_explicitly_unready(table_name, raw_frames):
            return "skip", None
        return "full", None

    def _scope_raw_for(
        df_in: pl.DataFrame, scope_syms: set[str] | None
    ) -> pl.DataFrame:
        if scope_syms is None or df_in.is_empty() or "ts_code" not in df_in.columns:
            return df_in
        return df_in.filter(pl.col("ts_code").cast(pl.String).is_in(sorted(scope_syms)))

    def _record_w4_mode(tbl_name: str, mode_val: str) -> None:
        if w4_table_modes_out is not None:
            w4_table_modes_out[tbl_name] = mode_val

    # 6.1 symbol_details/fundamentals_pit（联动 dividend 变更股 + 父快照 Schema 演进自动全表重建，闭合 8D 域1 P1-01/P1-02 与域2 P1-01）
    fin_mode, fin_syms = _resolve_w4_table_plan(
        "symbol_details/fundamentals_pit",
        (income_df, balancesheet_df, cashflow_df, fina_indicator_df),
    )
    emit_explicit_full_fin = (
        is_incremental_snap
        and fin_mode == "full"
        and changed_w4_symbols_by_table is not None
        and changed_w4_symbols_by_table.get("symbol_details/fundamentals_pit") is None
        and "symbol_details/fundamentals_pit" in changed_w4_symbols_by_table
    )
    if fin_parent_schema_evolved:
        fin_mode, fin_syms = "full", None
    elif is_incremental_snap and changed_w4_symbols_by_table is not None:
        if "symbol_details/dividend" in changed_w4_symbols_by_table:
            div_changed_entry = changed_w4_symbols_by_table["symbol_details/dividend"]
            if div_changed_entry is None:
                fin_mode, fin_syms = "full", None
            elif len(div_changed_entry) > 0:
                if fin_mode == "skip":
                    fin_mode, fin_syms = "partial", set(div_changed_entry)
                elif fin_mode == "partial" and fin_syms is not None:
                    fin_syms = set(fin_syms) | set(div_changed_entry)

    if fin_mode != "skip":
        inc_for_det = _scope_raw_for(income_df, fin_syms)
        bs_for_det = _scope_raw_for(balancesheet_df, fin_syms)
        cf_for_det = _scope_raw_for(cashflow_df, fin_syms)
        fi_for_det = _scope_raw_for(fina_indicator_df, fin_syms)
        emit_partial_fin = fin_mode == "partial" and bool(fin_syms)
        has_fin_raw = any(
            not df.is_empty()
            for df in (inc_for_det, bs_for_det, cf_for_det, fi_for_det)
        )
        if (
            has_fin_raw
            or emit_partial_fin
            or fin_parent_schema_evolved
            or emit_explicit_full_fin
        ):
            if has_fin_raw:
                from stock_a.pro_v2.compute.financial_pit_engine import (
                    build_fundamentals_pit_history_table,
                )

                # 严禁回退使用最新终态截面 sw_l1_code 倒签历史（防前视泄漏）；
                # 仅以 raw/sw_industry_members 左闭右开 PIT 区间判定，缺行业表时诚实标 UNKNOWN_INDUSTRY
                sw_mem_for_det = read_raw_domain(raw_root, "sw_industry_members")
                div_for_det = _scope_raw_for(dividend_df, fin_syms)
                div_avail_det = ready_map.get(
                    "dividend", dividend_df is not None and not dividend_df.is_empty()
                )
                fund_pit_df = build_fundamentals_pit_history_table(
                    as_of_date=as_of_date,
                    income_df=inc_for_det,
                    balancesheet_df=bs_for_det,
                    cashflow_df=cf_for_det,
                    fina_indicator_df=fi_for_det,
                    dividend_df=div_for_det,
                    sw_members_df=sw_mem_for_det
                    if not sw_mem_for_det.is_empty()
                    else None,
                    dividend_data_available=div_avail_det,
                )
            else:
                fund_pit_df = create_empty_polars_df("symbol_details/fundamentals_pit")
            if emit_partial_fin and fin_syms:
                fund_pit_df = _merge_w4_detail_incremental(
                    "symbol_details/fundamentals_pit", fund_pit_df, fin_syms
                )
            if (
                not fund_pit_df.is_empty()
                or emit_empty_hist
                or emit_partial_fin
                or fin_parent_schema_evolved
                or emit_explicit_full_fin
            ):
                payloads["symbol_details/fundamentals_pit"] = sanitize_df(
                    fund_pit_df, "symbol_details/fundamentals_pit"
                )
                _record_w4_mode(
                    "symbol_details/fundamentals_pit",
                    "partial" if emit_partial_fin else "full",
                )
            else:
                _record_w4_mode("symbol_details/fundamentals_pit", "skip")
        elif emit_empty_hist:
            payloads["symbol_details/fundamentals_pit"] = create_empty_polars_df(
                "symbol_details/fundamentals_pit"
            )
            _record_w4_mode("symbol_details/fundamentals_pit", "full")
        else:
            _record_w4_mode("symbol_details/fundamentals_pit", "skip")
    else:
        _record_w4_mode("symbol_details/fundamentals_pit", "skip")

    # 6.2 symbol_details/dividend
    div_mode, div_syms = _resolve_w4_table_plan(
        "symbol_details/dividend", (dividend_df,)
    )
    if div_mode != "skip" or "symbol_details/dividend" in evolved_m4_tables:
        if "symbol_details/dividend" in evolved_m4_tables:
            div_mode, div_syms = "full", None
        emit_partial_div = div_mode == "partial" and bool(div_syms)
        emit_explicit_full_div = is_incremental_snap and div_mode == "full"
        div_proj = _build_dividend_projection(
            _scope_raw_for(dividend_df, div_syms), as_of_date=as_of_date
        )
        if emit_partial_div and div_syms:
            div_proj = _merge_w4_detail_incremental(
                "symbol_details/dividend", div_proj, div_syms
            )
        if (
            not div_proj.is_empty()
            or emit_empty_hist
            or emit_partial_div
            or emit_explicit_full_div
            or "symbol_details/dividend" in evolved_m4_tables
        ):
            payloads["symbol_details/dividend"] = div_proj
            _record_w4_mode(
                "symbol_details/dividend", "partial" if emit_partial_div else "full"
            )
        else:
            _record_w4_mode("symbol_details/dividend", "skip")
    else:
        _record_w4_mode("symbol_details/dividend", "skip")

    # 6.3 symbol_details/forecast_express
    fe_mode, fe_syms = _resolve_w4_table_plan(
        "symbol_details/forecast_express", (forecast_df, express_df)
    )
    if fe_mode != "skip" or "symbol_details/forecast_express" in evolved_m4_tables:
        if "symbol_details/forecast_express" in evolved_m4_tables:
            fe_mode, fe_syms = "full", None
        emit_partial_fe = fe_mode == "partial" and bool(fe_syms)
        emit_explicit_full_fe = is_incremental_snap and fe_mode == "full"
        fe_rows = build_forecast_express_history_panel(
            _scope_raw_for(forecast_df, fe_syms),
            _scope_raw_for(express_df, fe_syms),
            as_of_date=as_of_date,
        )
        fe_proj = (
            sanitize_df(
                pl.DataFrame(fe_rows, infer_schema_length=None),
                "symbol_details/forecast_express",
            )
            if fe_rows
            else create_empty_polars_df("symbol_details/forecast_express")
        )
        if emit_partial_fe and fe_syms:
            fe_proj = _merge_w4_detail_incremental(
                "symbol_details/forecast_express", fe_proj, fe_syms
            )
        if (
            not fe_proj.is_empty()
            or emit_empty_hist
            or emit_partial_fe
            or emit_explicit_full_fe
            or "symbol_details/forecast_express" in evolved_m4_tables
        ):
            payloads["symbol_details/forecast_express"] = fe_proj
            _record_w4_mode(
                "symbol_details/forecast_express",
                "partial" if emit_partial_fe else "full",
            )
        else:
            _record_w4_mode("symbol_details/forecast_express", "skip")
    else:
        _record_w4_mode("symbol_details/forecast_express", "skip")

    # 6.4–6.8 holdernumber / holdertrade / pledge / repurchase / top10
    for tbl, raw_df_i, dcol in (
        ("symbol_details/holdernumber", holdernumber_df, "ann_date"),
        ("symbol_details/holdertrade", holdertrade_df, "ann_date"),
        ("symbol_details/pledge", pledge_df, "end_date"),
        ("symbol_details/repurchase", repurchase_df, "ann_date"),
        ("symbol_details/top10", top10_df, "ann_date"),
    ):
        tbl_mode, tbl_syms = _resolve_w4_table_plan(tbl, (raw_df_i,))
        if tbl in evolved_m4_tables:
            tbl_mode, tbl_syms = "full", None
        if tbl_mode == "skip":
            _record_w4_mode(tbl, "skip")
            continue
        emit_partial_tbl = tbl_mode == "partial" and bool(tbl_syms)
        emit_explicit_full_tbl = is_incremental_snap and tbl_mode == "full"
        proj = _build_simple_detail_projection(
            _scope_raw_for(raw_df_i, tbl_syms),
            table_name=tbl,
            date_col=dcol,
            as_of_date=as_of_date,
        )
        if emit_partial_tbl and tbl_syms:
            proj = _merge_w4_detail_incremental(tbl, proj, tbl_syms)
        if (
            not proj.is_empty()
            or emit_empty_hist
            or emit_partial_tbl
            or emit_explicit_full_tbl
            or tbl in evolved_m4_tables
        ):
            payloads[tbl] = proj
            _record_w4_mode(tbl, "partial" if emit_partial_tbl else "full")
        else:
            _record_w4_mode(tbl, "skip")

    # 7. 回填 target_cross_section_df（严格按每个 trade_date 当日 PIT 评估 + 废 coalesce）
    cs_out = _backfill_cross_section_m4_columns(
        target_cs_df=target_cross_section_df,
        extended_cs_df=extended_cs_df,
        mf_margin_df=mf_margin_full,
        open_dates=open_dates,
        full_sse_open_dates=full_sse_open_dates,
        sse_cal_min_date=sse_cal_min_date,
        daily_df=daily_df,
        daily_basic_df=daily_basic_df,
        income_df=income_df,
        balancesheet_df=balancesheet_df,
        cashflow_df=cashflow_df,
        fina_indicator_df=fina_indicator_df,
        dividend_df=dividend_df,
        holdernumber_df=holdernumber_df,
        holdertrade_df=holdertrade_df,
        pledge_df=pledge_df,
        repurchase_df=repurchase_df,
        block_trade_df=block_full_df,
        inst_1d_agg=inst_1d_agg,
        as_of_date=as_of_date,
        top_inst_tier_status=top_inst_tier_status,
        top_inst_missing_dates=top_inst_missing_dates,
        ready_map=ready_map,
        ready_dates_by_source=ready_dates_by_source,
        failed_dates_by_source=failed_by_src,
        parent_prev_fin_df=parent_prev_fin_df,
        fin_zero_change_verified=fin_zero_change_ok,
    )
    return cs_out, payloads


def _backfill_cross_section_m4_columns(
    *,
    target_cs_df: pl.DataFrame,
    extended_cs_df: pl.DataFrame | None,
    mf_margin_df: pl.DataFrame,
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
    as_of_date: date,
    top_inst_tier_status: str,
    top_inst_missing_dates: set[date] | None,
    ready_map: dict[str, bool],
    ready_dates_by_source: dict[str, set[date]] | None = None,
    failed_dates_by_source: dict[str, set[date]] | None = None,
    preindexed_fin: Any = None,
    fin_carry_state: dict[str, Any] | None = None,
    parent_prev_fin_df: pl.DataFrame | None = None,
    fin_zero_change_verified: bool = False,
) -> pl.DataFrame:
    """逐日严格 PIT 回填 daily_cross_section 的资金流、5/20日滚动资金比、两融净买比、财务三维与五灯三正向掩码。"""
    if target_cs_df.is_empty():
        return target_cs_df

    cs = target_cs_df.with_columns(
        [
            pl.col("trade_date").cast(pl.Date),
            pl.col("ts_code").cast(pl.String),
        ]
    )
    failed_map = failed_dates_by_source or {}
    mf_failed_list = sorted(failed_map.get("moneyflow", set()))
    md_failed_list = sorted(failed_map.get("margin_detail", set()))
    keep_mf_expr = (
        pl.col("trade_date").is_in(mf_failed_list) if mf_failed_list else pl.lit(False)
    )
    keep_md_expr = (
        pl.col("trade_date").is_in(md_failed_list) if md_failed_list else pl.lit(False)
    )

    # 7.1 资金流、5/20 会话滚动资金比与两融净买比回填（严格按来源状态覆盖，彻底废除 pl.coalesce 留旧值）
    roll_flow_df = _compute_rolling_flow_df(
        mf_margin_df,
        daily_df,
        full_sse_open_dates if full_sse_open_dates else open_dates,
        target_keys_df=cs.select(["trade_date", "ts_code"]).unique(),
    )

    if not mf_margin_df.is_empty():
        mf_cols = mf_margin_df.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("moneyflow_net_yuan").cast(pl.Float64).alias("_mf_net"),
                pl.col("moneyflow_net_ratio").cast(pl.Float64).alias("_mf_ratio"),
                pl.col("rzmre").cast(pl.Float64).alias("_rzmre"),
                pl.col("rzche").cast(pl.Float64).alias("_rzche"),
                (
                    pl.col("rzye").is_not_null()
                    | pl.col("rzmre").is_not_null()
                    | pl.col("rzche").is_not_null()
                    | pl.col("rqye").is_not_null()
                    | pl.col("rzrqye").is_not_null()
                ).alias("_in_margin_row"),
            ]
        ).unique(subset=["trade_date", "ts_code"], keep="last")
        cs = cs.join(mf_cols, on=["trade_date", "ts_code"], how="left")
    else:
        cs = cs.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias("_mf_net"),
                pl.lit(None, dtype=pl.Float64).alias("_mf_ratio"),
                pl.lit(None, dtype=pl.Float64).alias("_rzmre"),
                pl.lit(None, dtype=pl.Float64).alias("_rzche"),
                pl.lit(False, dtype=pl.Boolean).alias("_in_margin_row"),
            ]
        )

    if not roll_flow_df.is_empty():
        cs = cs.join(
            roll_flow_df.rename({"flow_5d_ratio": "_f5_r", "flow_20d_ratio": "_f20_r"}),
            on=["trade_date", "ts_code"],
            how="left",
        )
    else:
        cs = cs.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias("_f5_r"),
                pl.lit(None, dtype=pl.Float64).alias("_f20_r"),
            ]
        )

    # W3 margin_detail 就绪日期（P0-04 严格 fail-closed：仅采信显式登记的就绪日期，严禁从原始非空回包反推）
    if ready_dates_by_source is not None and "margin_detail" in ready_dates_by_source:
        w3_ready_list = sorted(ready_dates_by_source["margin_detail"])
    else:
        w3_ready_list = []

    w3_ready_expr = (
        pl.col("trade_date").is_in(w3_ready_list) if w3_ready_list else pl.lit(False)
    )
    circ_mv_expr = (
        pl.col("circ_mv").cast(pl.Float64)
        if "circ_mv" in cs.columns
        else pl.lit(None, dtype=pl.Float64)
    )
    new_margin_ratio = (
        pl.when(
            pl.col("_rzmre").is_not_null()
            & pl.col("_rzmre").is_finite()
            & pl.col("_rzche").is_not_null()
            & pl.col("_rzche").is_finite()
            & circ_mv_expr.is_not_null()
            & circ_mv_expr.is_finite()
            & (circ_mv_expr > 0.0)
        )
        .then((pl.col("_rzmre") - pl.col("_rzche")) / circ_mv_expr)
        .otherwise(None)
    )
    new_is_margin = (
        pl.when(w3_ready_expr)
        .then(pl.col("_in_margin_row").fill_null(False))
        .otherwise(None)
    )

    # 若父列不存在先补齐占位再按状态条件覆盖（杜绝无脑 coalesce 残留撤回旧值）
    for c_name, c_dtype in (
        ("moneyflow_net_yuan", pl.Float64),
        ("moneyflow_net_ratio", pl.Float64),
        ("flow_5d_ratio", pl.Float64),
        ("flow_20d_ratio", pl.Float64),
        ("margin_net_buy_ratio", pl.Float64),
        ("is_margin_eligible", pl.Boolean),
    ):
        if c_name not in cs.columns:
            cs = cs.with_columns(pl.lit(None, dtype=c_dtype).alias(c_name))

    cs = cs.with_columns(
        [
            pl.when(keep_mf_expr)
            .then(pl.col("moneyflow_net_yuan"))
            .otherwise(pl.col("_mf_net"))
            .alias("moneyflow_net_yuan"),
            pl.when(keep_mf_expr)
            .then(pl.col("moneyflow_net_ratio"))
            .otherwise(pl.col("_mf_ratio"))
            .alias("moneyflow_net_ratio"),
            pl.when(keep_mf_expr)
            .then(pl.col("flow_5d_ratio"))
            .otherwise(pl.col("_f5_r"))
            .alias("flow_5d_ratio"),
            pl.when(keep_mf_expr)
            .then(pl.col("flow_20d_ratio"))
            .otherwise(pl.col("_f20_r"))
            .alias("flow_20d_ratio"),
            pl.when(keep_md_expr)
            .then(pl.col("margin_net_buy_ratio"))
            .otherwise(new_margin_ratio)
            .alias("margin_net_buy_ratio"),
            pl.when(keep_md_expr)
            .then(pl.col("is_margin_eligible"))
            .otherwise(new_is_margin)
            .alias("is_margin_eligible"),
        ]
    ).drop(
        [
            "_mf_net",
            "_mf_ratio",
            "_rzmre",
            "_rzche",
            "_in_margin_row",
            "_f5_r",
            "_f20_r",
        ]
    )

    # 7.2 R2-P0-08：全列式 + 事件驱动向量化回填五灯三正向与 F-Score/SUE/Sloan（彻底消除 O(N×T²) 与 825 万 Python dict）
    has_fin = any(
        not df.is_empty()
        for df in (income_df, balancesheet_df, cashflow_df, fina_indicator_df)
    )
    has_chip_or_flow = any(
        not df.is_empty()
        for df in (
            holdernumber_df,
            holdertrade_df,
            pledge_df,
            repurchase_df,
            block_trade_df,
        )
    ) or bool(inst_1d_agg)

    has_st_evidence = "is_st" in cs.columns and cs["is_st"].drop_nulls().len() > 0
    if (
        not has_fin
        and not has_chip_or_flow
        and ready_dates_by_source is None
        and not ready_map
        and not has_st_evidence
    ):
        return sanitize_df(cs, "daily_cross_section")

    from stock_a.pro_v2.scheduler.m4_backfill_vectorized import (
        backfill_m4_pit_lights_and_factors,
    )

    cs_out = backfill_m4_pit_lights_and_factors(
        cs=cs,
        open_dates=open_dates,
        full_sse_open_dates=full_sse_open_dates,
        sse_cal_min_date=sse_cal_min_date,
        daily_df=daily_df,
        daily_basic_df=daily_basic_df,
        income_df=income_df,
        balancesheet_df=balancesheet_df,
        cashflow_df=cashflow_df,
        fina_indicator_df=fina_indicator_df,
        dividend_df=dividend_df,
        holdernumber_df=holdernumber_df,
        holdertrade_df=holdertrade_df,
        pledge_df=pledge_df,
        repurchase_df=repurchase_df,
        block_trade_df=block_trade_df,
        inst_1d_agg=inst_1d_agg,
        top_inst_tier_status=top_inst_tier_status,
        top_inst_missing_dates=top_inst_missing_dates,
        ready_map=ready_map,
        ready_dates_by_source=ready_dates_by_source,
        is_calendar_window_fully_ready_fn=_is_calendar_window_fully_ready,
        preindexed_fin=preindexed_fin,
        fin_carry_state=fin_carry_state,
        parent_prev_fin_df=parent_prev_fin_df,
        fin_zero_change_verified=fin_zero_change_verified,
    )
    return sanitize_df(cs_out, "daily_cross_section")


__all__ = [
    "M4_FULL_HISTORY_DETAIL_TABLES",
    "W4_DETAIL_TABLE_DATE_COL",
    "W4_DETAIL_TABLE_SOURCES",
    "W4_SOURCE_TO_DETAIL_TABLE",
    "backfill_sector_daily_metrics_m4",
    "materialize_m4_domain",
    "read_raw_domain",
]
