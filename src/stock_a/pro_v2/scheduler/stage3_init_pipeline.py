"""Pro V2 无长锁分片断点初始化流水线（服务小试 / Stage 2 短窗 / Stage 3 五年全量，P0-26/P0-06/P0-07b/P2-04）。

架构原则（TDD §5 合同硬化）：
1. 严禁在单一 publish_lock_guard 长事务内连续数小时执行网络采集与反复重写整年分区：
   - 阶段 1（短锁 < 50ms）：活跃湖门禁核验 + 创建 job_runs 记录后立即提交释锁；
   - 阶段 2（无长锁 + prevent_system_sleep）：
     * 维表拉取后短锁落 raw/；
     * 逐日行情/W2/W3/W4 按自然月分片经 BackfillRunner 落 _inbox + 短锁按年合桶（写放大降幅 >99%）；
     * index_daily 按区间一次拉取（8 次替代 13,568 次）；moneyflow_hsgt / margin 按年区间拉取；
     * suspend_d / block_trade 支持区间拉取时按双月/双周拉取（自动兼容仅支持 trade_date 的桩）；
     * W4 公告域按月拉取；include_stock_domains=True 时按股已全量拉完 dividend，严禁 W4 重复逐自然日扫 dividend；
     * 按股 7 域交错回补 + disclosure_date 按报告期断点回补（闭合 P0-07b）；
     * 全程协作式取消检查（_cancel_event）+ 配额耗尽优雅挂起（SUSPENDED_QUOTA）；
     * 采集阶段严禁向 wave_source_status / wave_watermark 提前提交脏 READY 水印！
   - 阶段 3（无长锁纯计算）：基于最终 raw/ 按独立证券池与北京时间截止窗纯内存核验逐日状态，
     按官方交易日历升序连续推进 latest_td（遇首个缺 daily/adj_factor 断档日立即截断，绝不跳日造黑洞），
     执行 07-25 全链派生计算；
   - 阶段 4（秒级短锁原子发布）：单事务内写全部确认水印 + 原子发布快照 + 更新 active_snapshot + 完结 job_runs；
   - 阶段 5（释锁后）：异常隔离同步观察池日轨（A13）。
"""

from __future__ import annotations

import inspect
import time
from contextlib import suppress
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.client import backfill_runner as _br_mod
from stock_a.pro_v2.client.backfill_runner import (
    DomainRunStats,
    prevent_system_sleep,
)
from stock_a.pro_v2.client.rate_limiter import TushareDailyQuotaError
from stock_a.pro_v2.client.tushare_market_fetcher import (
    _concat_frames,
    build_security_alias_map_df,
    normalize_ts_code,
)
from stock_a.pro_v2.compute.core_profile import build_daily_cross_section
from stock_a.pro_v2.compute.price_features import (
    build_price_panel,
    compute_price_features_panel,
)
from stock_a.pro_v2.lake.snapshot_manager import atomic_write_parquet
from stock_a.pro_v2.scheduler import w0_w1_fetcher as _w01_mod
from stock_a.pro_v2.scheduler.stock_domain_updater import (
    compute_pledge_stat_coverage_by_date,
    refresh_tdx_gn_for_date,
    register_pledge_stat_readiness_from_raw,
)
from stock_a.pro_v2.scheduler.w0_w1_fetcher import (
    W1_CORE_SOURCES,
    _evaluate_code_set_coverage,
    _extract_codes,
    _extract_daily_traded_codes,
    _extract_raw_suspended_codes,
    compute_expected_listed_codes,
    evaluate_daily_coverage_with_suspend_guard,
)
from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import (
    W2_SOURCES,
    W3_SOURCES,
    W4_ANN_SOURCES,
    W4_STOCK_SOURCES,
    _classify_fetch_exception,
    _next_probe_time,
    fetch_w1_index_for_date_range,
    is_past_release_cutoff,
    sync_w4_wave_watermark,
)

PILOT_MAX_SYMBOLS: int = 100


def _group_dates_by_month(
    open_dates: list[date],
) -> list[tuple[date, date, tuple[date, ...]]]:
    """将有序交易日按自然月分组，供 BackfillRunner 按月落 _inbox、按年短锁合桶。"""
    buckets: dict[tuple[int, int], list[date]] = {}
    for d in sorted(open_dates):
        buckets.setdefault((d.year, d.month), []).append(d)
    chunks: list[tuple[date, date, tuple[date, ...]]] = []
    for ym in sorted(buckets.keys()):
        ds = buckets[ym]
        chunks.append((ds[0], ds[-1], tuple(ds)))
    return chunks


def _group_dates_by_year(
    open_dates: list[date],
) -> list[tuple[date, date, tuple[date, ...]]]:
    buckets: dict[int, list[date]] = {}
    for d in sorted(open_dates):
        buckets.setdefault(d.year, []).append(d)
    chunks: list[tuple[date, date, tuple[date, ...]]] = []
    for y in sorted(buckets.keys()):
        ds = buckets[y]
        chunks.append((ds[0], ds[-1], tuple(ds)))
    return chunks


def _build_calendar_chunks(
    start_date: date,
    end_date: date,
    *,
    span_days: int,
) -> list[tuple[date, date, tuple[date, ...]]]:
    """按固定自然日跨度（如 14 日双周 / 31 日自然月 / 60 日双月）切分日期区间。"""
    chunks: list[tuple[date, date, tuple[date, ...]]] = []
    cur = start_date
    step = max(1, int(span_days))
    while cur <= end_date:
        c_end = min(end_date, cur + timedelta(days=step - 1))
        chunks.append((cur, c_end, (cur, c_end)))
        cur = c_end + timedelta(days=1)
    return chunks


def _supports_range_without_ts_code(fn: Any) -> bool:
    """探测 fetcher 方法是否接受全市场 (start_date, end_date) 参数（区分真实 fetcher 与仅支持 trade_date 的极简桩）。"""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    params = sig.parameters
    return "start_date" in params and "end_date" in params


def _filter_df_codes(
    df: pl.DataFrame | None, norm_codes: list[str] | None
) -> pl.DataFrame:
    if df is None or df.is_empty():
        return pl.DataFrame()
    if norm_codes is not None and "ts_code" in df.columns:
        return df.filter(pl.col("ts_code").cast(pl.String).is_in(norm_codes))
    return df


def _read_raw_yearly_for_eval(
    raw_root: Path,
    domain: str,
    *,
    start_date: date,
    end_date: date,
    norm_codes: list[str] | None,
) -> pl.DataFrame:
    dom_dir = raw_root / domain
    if not dom_dir.is_dir():
        return pl.DataFrame()
    files = []
    for p in sorted(dom_dir.glob("year=*/part.parquet")):
        yn = p.parent.name
        if yn.startswith("year=") and yn[5:].isdigit():
            yv = int(yn[5:])
            if yv < start_date.year or yv > end_date.year:
                continue
        files.append(p)
    if not files:
        return pl.DataFrame()
    frames = [pl.read_parquet(f) for f in files]
    non_empty = [f for f in frames if not f.is_empty()]
    if not non_empty:
        return pl.DataFrame()
    df = pl.concat(non_empty, how="diagonal_relaxed")
    if "trade_date" in df.columns:
        df = df.filter(
            (pl.col("trade_date") >= start_date) & (pl.col("trade_date") <= end_date)
        )
    return _filter_df_codes(df, norm_codes)


def _group_df_by_trade_date(df: pl.DataFrame) -> dict[date, pl.DataFrame]:
    if df.is_empty() or "trade_date" not in df.columns:
        return {}
    out: dict[date, pl.DataFrame] = {}
    for (td_val,), part in df.group_by("trade_date", maintain_order=True):
        if isinstance(td_val, date):
            out[td_val] = part
    return out


def _group_ann_counts_by_window(
    df: pl.DataFrame,
    *,
    date_col_candidates: tuple[str, ...],
    open_dates: list[date],
) -> dict[date, int]:
    """按每个交易日覆盖的自然日公告窗口 (prev_open_td, td] 统计落盘公告行数。"""
    if df.is_empty():
        return {}
    col_name = next((c for c in date_col_candidates if c in df.columns), None)
    if col_name is None:
        return {}
    ann_dates = [d for d in df[col_name].drop_nulls().to_list() if isinstance(d, date)]
    if not ann_dates:
        return {}
    counts: dict[date, int] = {}
    prev_td: date | None = None
    for td in sorted(open_dates):
        lo = (prev_td + timedelta(days=1)) if prev_td is not None else td
        c = sum(1 for d in ann_dates if lo <= d <= td)
        if c > 0:
            counts[td] = c
        prev_td = td
    return counts


def _next_open_map(cal_df: pl.DataFrame, open_dates: list[date]) -> dict[date, date]:
    """从交易日历为每个开市日映射其下一个官方开市日（供 W3 次交易日 09:05 截止窗判定）。"""
    if cal_df.is_empty() or not open_dates:
        return {}
    df = cal_df
    if "exchange" in df.columns:
        df = df.filter(
            pl.col("exchange").is_null()
            | (
                pl.col("exchange").cast(pl.String, strict=False).str.to_uppercase()
                == "SSE"
            )
        )
    all_open = (
        df.filter(pl.col("is_open") == 1)
        .select("trade_date")
        .unique()
        .sort("trade_date")["trade_date"]
        .to_list()
    )
    pos = {d: i for i, d in enumerate(all_open) if isinstance(d, date)}
    out: dict[date, date] = {}
    for d in open_dates:
        idx = pos.get(d)
        if idx is not None and idx + 1 < len(all_open):
            out[d] = all_open[idx + 1]
    return out


def _evaluate_all_staged_statuses(
    *,
    orch: Any,
    raw_root: Path,
    cal_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    open_dates: list[date],
    norm_codes: list[str] | None,
    include_extended_waves: bool,
    include_stock_domains: bool,
    fetcher: Any,
    fin_fetcher: Any | None,
    per_day_errors: dict[tuple[str, date], Exception],
    domain_errors: dict[str, str],
    index_status_rows: list[dict[str, Any]],
    now_dt: datetime | None,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    date | None,
]:
    """基于最终落盘 raw/ 纯内存核验全部逐日逐源状态与波段水印，并按连续性规则计算 latest_td。

    核心保障：
    - W0/W1 严格按先 daily 再 suspend_d（vol>0 优先）与独立在市池核验 adj_factor / stk_limit；
    - W2/W3/W4 严格执行北京时间发布截止窗门禁；
    - latest_td 严格按 open_dates 升序连续推进，遇到首个 daily 或 adj_factor 非 READY 日立即截断（P0-06）！
    """
    if not open_dates:
        return [], [], [], None

    s_d, e_d = open_dates[0], open_dates[-1]
    daily_by_d = _group_df_by_trade_date(
        _read_raw_yearly_for_eval(
            raw_root, "daily", start_date=s_d, end_date=e_d, norm_codes=norm_codes
        )
    )
    susp_by_d = _group_df_by_trade_date(
        _read_raw_yearly_for_eval(
            raw_root, "suspend_d", start_date=s_d, end_date=e_d, norm_codes=norm_codes
        )
    )
    adj_by_d = _group_df_by_trade_date(
        _read_raw_yearly_for_eval(
            raw_root, "adj_factor", start_date=s_d, end_date=e_d, norm_codes=norm_codes
        )
    )
    basic_by_d = _group_df_by_trade_date(
        _read_raw_yearly_for_eval(
            raw_root, "daily_basic", start_date=s_d, end_date=e_d, norm_codes=norm_codes
        )
    )
    limit_by_d = _group_df_by_trade_date(
        _read_raw_yearly_for_eval(
            raw_root, "stk_limit", start_date=s_d, end_date=e_d, norm_codes=norm_codes
        )
    )

    mf_by_d: dict[date, pl.DataFrame] = {}
    hsgt_by_d: dict[date, pl.DataFrame] = {}
    tl_by_d: dict[date, pl.DataFrame] = {}
    ti_by_d: dict[date, pl.DataFrame] = {}
    bt_by_d: dict[date, pl.DataFrame] = {}
    margin_by_d: dict[date, pl.DataFrame] = {}
    md_by_d: dict[date, pl.DataFrame] = {}
    w4_counts: dict[str, dict[date, int]] = {}
    next_open = _next_open_map(cal_df, open_dates)

    if include_extended_waves:
        mf_by_d = _group_df_by_trade_date(
            _read_raw_yearly_for_eval(
                raw_root,
                "moneyflow",
                start_date=s_d,
                end_date=e_d,
                norm_codes=norm_codes,
            )
        )
        hsgt_path = raw_root / "moneyflow_hsgt.parquet"
        if hsgt_path.is_file():
            hsgt_df = pl.read_parquet(hsgt_path)
            if not hsgt_df.is_empty() and "trade_date" in hsgt_df.columns:
                hsgt_by_d = _group_df_by_trade_date(
                    hsgt_df.filter(
                        (pl.col("trade_date") >= s_d) & (pl.col("trade_date") <= e_d)
                    )
                )
        tl_by_d = _group_df_by_trade_date(
            _read_raw_yearly_for_eval(
                raw_root,
                "top_list",
                start_date=s_d,
                end_date=e_d,
                norm_codes=norm_codes,
            )
        )
        ti_by_d = _group_df_by_trade_date(
            _read_raw_yearly_for_eval(
                raw_root,
                "top_inst",
                start_date=s_d,
                end_date=e_d,
                norm_codes=norm_codes,
            )
        )
        bt_by_d = _group_df_by_trade_date(
            _read_raw_yearly_for_eval(
                raw_root,
                "block_trade",
                start_date=s_d,
                end_date=e_d,
                norm_codes=norm_codes,
            )
        )
        margin_by_d = _group_df_by_trade_date(
            _read_raw_yearly_for_eval(
                raw_root, "margin", start_date=s_d, end_date=e_d, norm_codes=None
            )
        )
        md_by_d = _group_df_by_trade_date(
            _read_raw_yearly_for_eval(
                raw_root,
                "margin_detail",
                start_date=s_d,
                end_date=e_d,
                norm_codes=norm_codes,
            )
        )
        from stock_a.pro_v2.scheduler.m4_materializer import read_raw_domain

        for w4_src, dcols in (
            ("forecast", ("ann_date",)),
            ("express", ("ann_date",)),
            ("dividend", ("ann_date", "imp_ann_date")),
            ("stk_holdernumber", ("ann_date",)),
            ("stk_holdertrade", ("ann_date",)),
            ("repurchase", ("ann_date",)),
        ):
            if w4_src == "dividend" and include_stock_domains:
                continue
            raw_w4 = read_raw_domain(raw_root, w4_src)
            if not raw_w4.is_empty():
                w4_counts[w4_src] = _group_ann_counts_by_window(
                    raw_w4, date_col_candidates=dcols, open_dates=open_dates
                )

    source_statuses: list[dict[str, Any]] = list(index_status_rows)
    watermarks: list[dict[str, Any]] = []
    missing_records: list[dict[str, Any]] = []
    for row in index_status_rows:
        if row["status"] not in {"READY", "LEGALLY_EMPTY", "UNSUPPORTED_TIER"}:
            missing_records.append(
                {
                    "trade_date": row["trade_date"].isoformat(),
                    "wave_code": row["wave_code"],
                    "source_name": row["source_name"],
                    "status": row["status"],
                }
            )

    day_core_price_ready: dict[date, bool] = {}

    for td in open_dates:
        listed = compute_expected_listed_codes(stock_basic_df, td, ts_codes=norm_codes)
        fallback_exp = len(listed) if listed else stock_basic_df.height

        # ---- W0 / W1 ----
        d_err = per_day_errors.get(("daily", td))
        s_err = per_day_errors.get(("suspend_d", td))
        a_err = per_day_errors.get(("adj_factor", td))
        b_err = per_day_errors.get(("daily_basic", td))
        l_err = per_day_errors.get(("stk_limit", td))

        d_df = daily_by_d.get(td, pl.DataFrame())
        actual_daily = _extract_codes(d_df)
        daily_traded = _extract_daily_traded_codes(d_df)

        # suspend_d 核验（含 daily vol>0 优先裁决）
        if s_err is not None or "suspend_d" in domain_errors:
            s_msg = str(s_err or domain_errors.get("suspend_d"))[:300]
            suspend_ready = False
            eff_susp: set[str] = set()
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W0_EOD_VERIFY",
                    "source_name": "suspend_d",
                    "status": "FAILED",
                    "expected_count": 0,
                    "actual_count": 0,
                    "missing_summary": s_msg,
                    "next_probe_at": None,
                }
            )
            missing_records.append(
                {
                    "trade_date": td.isoformat(),
                    "wave_code": "W0_EOD_VERIFY",
                    "source_name": "suspend_d",
                    "status": "FAILED",
                }
            )
            watermarks.append(
                {
                    "trade_date": td,
                    "wave_code": "W0_EOD_VERIFY",
                    "status": "FAILED",
                    "row_count": 0,
                    "detail_note": s_msg,
                }
            )
            susp_row_cnt = 0
        else:
            suspend_ready = True
            s_df = susp_by_d.get(td, pl.DataFrame())
            susp_row_cnt = s_df.height
            raw_susp = _extract_raw_suspended_codes(s_df)
            eff_susp = raw_susp - daily_traded
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W0_EOD_VERIFY",
                    "source_name": "suspend_d",
                    "status": "READY" if susp_row_cnt > 0 else "LEGALLY_EMPTY",
                    "expected_count": 0,
                    "actual_count": susp_row_cnt,
                    "missing_summary": None,
                    "next_probe_at": None,
                }
            )

        # daily 核验
        w1_map: dict[str, str] = {}
        if d_err is not None or "daily" in domain_errors:
            d_msg = str(d_err or domain_errors.get("daily"))[:300]
            w1_map["daily"] = "FAILED"
            daily_act = 0
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "daily",
                    "status": "FAILED",
                    "expected_count": len(listed) or fallback_exp,
                    "actual_count": 0,
                    "missing_summary": d_msg,
                    "next_probe_at": None,
                }
            )
            missing_records.append(
                {
                    "trade_date": td.isoformat(),
                    "wave_code": "W1",
                    "source_name": "daily",
                    "status": "FAILED",
                }
            )
        else:
            d_st, d_exp, d_act, d_msg = evaluate_daily_coverage_with_suspend_guard(
                actual_codes=actual_daily,
                listed_codes=listed,
                effective_suspended_codes=eff_susp,
                suspend_ready=suspend_ready,
                source_name="daily",
            )
            w1_map["daily"] = d_st
            daily_act = d_act
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "daily",
                    "status": d_st,
                    "expected_count": d_exp if listed else fallback_exp,
                    "actual_count": d_act,
                    "missing_summary": d_msg,
                    "next_probe_at": None,
                }
            )
            if d_st != "READY":
                missing_records.append(
                    {
                        "trade_date": td.isoformat(),
                        "wave_code": "W1",
                        "source_name": "daily",
                        "status": d_st,
                    }
                )

        if suspend_ready:
            watermarks.append(
                {
                    "trade_date": td,
                    "wave_code": "W0_EOD_VERIFY",
                    "status": "READY"
                    if w1_map["daily"] == "READY"
                    else "WAIT_SOURCE_READY",
                    "row_count": susp_row_cnt,
                    "detail_note": (
                        None
                        if w1_map["daily"] == "READY"
                        else "suspend_d 已采集，等待 daily 核验通过"
                    ),
                }
            )

        # adj_factor 独立在市池核验（含停牌股）
        if a_err is not None or "adj_factor" in domain_errors:
            a_msg = str(a_err or domain_errors.get("adj_factor"))[:300]
            w1_map["adj_factor"] = "FAILED"
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "adj_factor",
                    "status": "FAILED",
                    "expected_count": len(listed) or fallback_exp,
                    "actual_count": 0,
                    "missing_summary": a_msg,
                    "next_probe_at": None,
                }
            )
            missing_records.append(
                {
                    "trade_date": td.isoformat(),
                    "wave_code": "W1",
                    "source_name": "adj_factor",
                    "status": "FAILED",
                }
            )
        else:
            a_st, a_exp, a_act, a_msg = _evaluate_code_set_coverage(
                _extract_codes(adj_by_d.get(td, pl.DataFrame())),
                listed,
                source_name="adj_factor",
            )
            w1_map["adj_factor"] = a_st
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "adj_factor",
                    "status": a_st,
                    "expected_count": a_exp if listed else fallback_exp,
                    "actual_count": a_act,
                    "missing_summary": a_msg,
                    "next_probe_at": None,
                }
            )
            if a_st != "READY":
                missing_records.append(
                    {
                        "trade_date": td.isoformat(),
                        "wave_code": "W1",
                        "source_name": "adj_factor",
                        "status": a_st,
                    }
                )

        # daily_basic 独立应交易池核验
        if b_err is not None or "daily_basic" in domain_errors:
            b_msg = str(b_err or domain_errors.get("daily_basic"))[:300]
            w1_map["daily_basic"] = "FAILED"
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "daily_basic",
                    "status": "FAILED",
                    "expected_count": len(listed) or fallback_exp,
                    "actual_count": 0,
                    "missing_summary": b_msg,
                    "next_probe_at": None,
                }
            )
            missing_records.append(
                {
                    "trade_date": td.isoformat(),
                    "wave_code": "W1",
                    "source_name": "daily_basic",
                    "status": "FAILED",
                }
            )
        else:
            b_st, b_exp, b_act, b_msg = evaluate_daily_coverage_with_suspend_guard(
                actual_codes=_extract_codes(basic_by_d.get(td, pl.DataFrame())),
                listed_codes=listed,
                effective_suspended_codes=eff_susp,
                suspend_ready=suspend_ready,
                source_name="daily_basic",
                known_traded_codes=daily_traded,
            )
            w1_map["daily_basic"] = b_st
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "daily_basic",
                    "status": b_st,
                    "expected_count": b_exp if listed else fallback_exp,
                    "actual_count": b_act,
                    "missing_summary": b_msg,
                    "next_probe_at": None,
                }
            )
            if b_st != "READY":
                missing_records.append(
                    {
                        "trade_date": td.isoformat(),
                        "wave_code": "W1",
                        "source_name": "daily_basic",
                        "status": b_st,
                    }
                )

        # stk_limit 独立全量在市池核验
        if l_err is not None or "stk_limit" in domain_errors:
            l_msg = str(l_err or domain_errors.get("stk_limit"))[:300]
            w1_map["stk_limit"] = "FAILED"
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "stk_limit",
                    "status": "FAILED",
                    "expected_count": len(listed) or fallback_exp,
                    "actual_count": 0,
                    "missing_summary": l_msg,
                    "next_probe_at": None,
                }
            )
            missing_records.append(
                {
                    "trade_date": td.isoformat(),
                    "wave_code": "W1",
                    "source_name": "stk_limit",
                    "status": "FAILED",
                }
            )
        else:
            l_st, l_exp, l_act, l_msg = _evaluate_code_set_coverage(
                _extract_codes(limit_by_d.get(td, pl.DataFrame())),
                listed,
                source_name="stk_limit",
            )
            w1_map["stk_limit"] = l_st
            source_statuses.append(
                {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "stk_limit",
                    "status": l_st,
                    "expected_count": l_exp if listed else fallback_exp,
                    "actual_count": l_act,
                    "missing_summary": l_msg,
                    "next_probe_at": None,
                }
            )
            if l_st != "READY":
                missing_records.append(
                    {
                        "trade_date": td.isoformat(),
                        "wave_code": "W1",
                        "source_name": "stk_limit",
                        "status": l_st,
                    }
                )

        all_w1_ok = all(w1_map.get(s) == "READY" for s in W1_CORE_SOURCES)
        any_w1_ok = any(w1_map.get(s) == "READY" for s in W1_CORE_SOURCES)
        all_w1_fail = all(w1_map.get(s) == "FAILED" for s in W1_CORE_SOURCES)
        w1_wm_st = (
            "READY"
            if all_w1_ok
            else (
                "PARTIAL"
                if any_w1_ok
                else ("FAILED" if all_w1_fail else "WAIT_SOURCE_READY")
            )
        )
        not_ready = [s for s in W1_CORE_SOURCES if w1_map.get(s) != "READY"]
        watermarks.append(
            {
                "trade_date": td,
                "wave_code": "W1",
                "status": w1_wm_st,
                "row_count": daily_act,
                "detail_note": (
                    None if all_w1_ok else f"未就绪核心源：{', '.join(not_ready)}"
                ),
            }
        )
        day_core_price_ready[td] = (
            w1_map.get("daily") == "READY" and w1_map.get("adj_factor") == "READY"
        )

        # ---- W2 / W3 / W4 ----
        if include_extended_waves:
            exp_trading = listed - eff_susp
            w2_st_map: dict[str, str] = {}
            w2_rows = 0
            w2_data = {
                "moneyflow": (
                    mf_by_d.get(td, pl.DataFrame()),
                    False,
                    fetcher,
                    "fetch_moneyflow",
                ),
                "moneyflow_hsgt": (
                    hsgt_by_d.get(td, pl.DataFrame()),
                    True,
                    fetcher,
                    "fetch_moneyflow_hsgt",
                ),
                "top_list": (
                    tl_by_d.get(td, pl.DataFrame()),
                    True,
                    fetcher,
                    "fetch_top_list",
                ),
                "top_inst": (
                    ti_by_d.get(td, pl.DataFrame()),
                    True,
                    fetcher,
                    "fetch_top_inst",
                ),
                "block_trade": (
                    bt_by_d.get(td, pl.DataFrame()),
                    True,
                    fin_fetcher or fetcher,
                    "fetch_block_trade",
                ),
            }
            w2_attempted = 0
            for src, (df_day, empty_legal, obj, mname) in w2_data.items():
                if obj is None or not hasattr(obj, mname):
                    continue
                w2_attempted += 1
                err_s = per_day_errors.get((src, td))
                if err_s is not None or src in domain_errors:
                    st_c, sum_c = (
                        _classify_fetch_exception(err_s)
                        if err_s is not None
                        else ("FAILED", str(domain_errors[src])[:200])
                    )
                    w2_st_map[src] = st_c
                    source_statuses.append(
                        {
                            "trade_date": td,
                            "wave_code": "W2",
                            "source_name": src,
                            "status": st_c,
                            "expected_count": 1,
                            "actual_count": 0,
                            "missing_summary": sum_c,
                            "next_probe_at": None,
                        }
                    )
                    if st_c != "UNSUPPORTED_TIER":
                        missing_records.append(
                            {
                                "trade_date": td.isoformat(),
                                "wave_code": "W2",
                                "source_name": src,
                                "status": st_c,
                            }
                        )
                    continue
                if not df_day.is_empty():
                    if src == "moneyflow" and listed and "ts_code" in df_day.columns:
                        act_mf = _extract_codes(df_day)
                        mf_st, mf_exp, mf_act, mf_msg = (
                            evaluate_daily_coverage_with_suspend_guard(
                                actual_codes=act_mf,
                                listed_codes=listed,
                                effective_suspended_codes=eff_susp,
                                suspend_ready=suspend_ready,
                                source_name="moneyflow",
                                known_traded_codes=daily_traded,
                            )
                        )
                        if mf_st != "READY":
                            w2_st_map[src] = mf_st
                            source_statuses.append(
                                {
                                    "trade_date": td,
                                    "wave_code": "W2",
                                    "source_name": src,
                                    "status": mf_st,
                                    "expected_count": mf_exp,
                                    "actual_count": mf_act,
                                    "missing_summary": mf_msg,
                                    "next_probe_at": _next_probe_time(
                                        30, now_dt=now_dt
                                    ),
                                }
                            )
                            missing_records.append(
                                {
                                    "trade_date": td.isoformat(),
                                    "wave_code": "W2",
                                    "source_name": src,
                                    "status": mf_st,
                                }
                            )
                            continue
                    w2_st_map[src] = "READY"
                    w2_rows += df_day.height
                    source_statuses.append(
                        {
                            "trade_date": td,
                            "wave_code": "W2",
                            "source_name": src,
                            "status": "READY",
                            "expected_count": (
                                len(exp_trading)
                                if (src == "moneyflow" and exp_trading)
                                else df_day.height
                            ),
                            "actual_count": df_day.height,
                            "missing_summary": None,
                            "next_probe_at": None,
                        }
                    )
                elif empty_legal:
                    past_cut, cut_dt = is_past_release_cutoff(src, td, now_dt=now_dt)
                    if not past_cut:
                        w2_st_map[src] = "WAIT_SOURCE_READY"
                        source_statuses.append(
                            {
                                "trade_date": td,
                                "wave_code": "W2",
                                "source_name": src,
                                "status": "WAIT_SOURCE_READY",
                                "expected_count": 0,
                                "actual_count": 0,
                                "missing_summary": f"{src} 未到发布截止窗（{cut_dt.strftime('%Y-%m-%d %H:%M')}）",
                                "next_probe_at": cut_dt.astimezone(timezone.utc),
                            }
                        )
                        missing_records.append(
                            {
                                "trade_date": td.isoformat(),
                                "wave_code": "W2",
                                "source_name": src,
                                "status": "WAIT_SOURCE_READY",
                            }
                        )
                    else:
                        w2_st_map[src] = "LEGALLY_EMPTY"
                        source_statuses.append(
                            {
                                "trade_date": td,
                                "wave_code": "W2",
                                "source_name": src,
                                "status": "LEGALLY_EMPTY",
                                "expected_count": 0,
                                "actual_count": 0,
                                "missing_summary": "已过发布截止窗且当日合法空",
                                "next_probe_at": None,
                            }
                        )
                else:
                    past_cut, cut_dt = is_past_release_cutoff(src, td, now_dt=now_dt)
                    w2_st_map[src] = "WAIT_SOURCE_READY"
                    source_statuses.append(
                        {
                            "trade_date": td,
                            "wave_code": "W2",
                            "source_name": src,
                            "status": "WAIT_SOURCE_READY",
                            "expected_count": 1,
                            "actual_count": 0,
                            "missing_summary": f"{src} 当日数据尚未发布，待后续补探",
                            "next_probe_at": (
                                _next_probe_time(30, now_dt=now_dt)
                                if past_cut
                                else cut_dt.astimezone(timezone.utc)
                            ),
                        }
                    )
                    missing_records.append(
                        {
                            "trade_date": td.isoformat(),
                            "wave_code": "W2",
                            "source_name": src,
                            "status": "WAIT_SOURCE_READY",
                        }
                    )
            if w2_attempted > 0:
                done_w2 = sum(
                    1
                    for s in W2_SOURCES
                    if w2_st_map.get(s) in {"READY", "LEGALLY_EMPTY"}
                )
                eff_w2 = done_w2 + sum(
                    1 for s in W2_SOURCES if w2_st_map.get(s) == "UNSUPPORTED_TIER"
                )
                w2_wm = (
                    "READY"
                    if done_w2 == len(W2_SOURCES)
                    else (
                        "PARTIAL"
                        if eff_w2 > 0
                        else (
                            "FAILED"
                            if any(
                                w2_st_map.get(s) in {"FAILED", "TRUNCATED"}
                                for s in W2_SOURCES
                            )
                            else "WAIT_SOURCE_READY"
                        )
                    )
                )
                watermarks.append(
                    {
                        "trade_date": td,
                        "wave_code": "W2",
                        "status": w2_wm,
                        "row_count": w2_rows,
                        "detail_note": f"W2 汇总 {done_w2}/{len(W2_SOURCES)} 项就绪",
                    }
                )

            # W3 两融
            w3_st_map: dict[str, str] = {}
            w3_rows = 0
            w3_attempted = 0
            for src, df_day, mname in (
                ("margin", margin_by_d.get(td, pl.DataFrame()), "fetch_margin"),
                (
                    "margin_detail",
                    md_by_d.get(td, pl.DataFrame()),
                    "fetch_margin_detail",
                ),
            ):
                if not hasattr(fetcher, mname):
                    continue
                w3_attempted += 1
                err_s = per_day_errors.get((src, td))
                if err_s is not None or src in domain_errors:
                    st_c, sum_c = (
                        _classify_fetch_exception(err_s)
                        if err_s is not None
                        else ("FAILED", str(domain_errors[src])[:200])
                    )
                    w3_st_map[src] = st_c
                    source_statuses.append(
                        {
                            "trade_date": td,
                            "wave_code": "W3",
                            "source_name": src,
                            "status": st_c,
                            "expected_count": 1,
                            "actual_count": 0,
                            "missing_summary": sum_c,
                            "next_probe_at": None,
                        }
                    )
                    if st_c != "UNSUPPORTED_TIER":
                        missing_records.append(
                            {
                                "trade_date": td.isoformat(),
                                "wave_code": "W3",
                                "source_name": src,
                                "status": st_c,
                            }
                        )
                    continue
                from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import (
                    evaluate_w3_source_status,
                )

                w3_st, w3_exp, w3_act, w3_sum, w3_probe = evaluate_w3_source_status(
                    src,
                    df_day,
                    trade_date=td,
                    now_dt=now_dt,
                    next_open_date=next_open.get(td),
                )
                w3_st_map[src] = w3_st
                if w3_st == "READY":
                    w3_rows += w3_act
                source_statuses.append(
                    {
                        "trade_date": td,
                        "wave_code": "W3",
                        "source_name": src,
                        "status": w3_st,
                        "expected_count": w3_exp,
                        "actual_count": w3_act,
                        "missing_summary": w3_sum,
                        "next_probe_at": w3_probe,
                    }
                )
                if w3_st != "READY":
                    missing_records.append(
                        {
                            "trade_date": td.isoformat(),
                            "wave_code": "W3",
                            "source_name": src,
                            "status": w3_st,
                        }
                    )
            if w3_attempted > 0:
                done_w3 = sum(
                    1
                    for s in W3_SOURCES
                    if w3_st_map.get(s) in {"READY", "LEGALLY_EMPTY"}
                )
                eff_w3 = done_w3 + sum(
                    1 for s in W3_SOURCES if w3_st_map.get(s) == "UNSUPPORTED_TIER"
                )
                w3_wm = (
                    "READY"
                    if done_w3 == len(W3_SOURCES)
                    else (
                        "PARTIAL"
                        if eff_w3 > 0
                        else (
                            "FAILED"
                            if any(
                                w3_st_map.get(s) in {"FAILED", "TRUNCATED"}
                                for s in W3_SOURCES
                            )
                            else "WAIT_SOURCE_READY"
                        )
                    )
                )
                watermarks.append(
                    {
                        "trade_date": td,
                        "wave_code": "W3",
                        "status": w3_wm,
                        "row_count": w3_rows,
                        "detail_note": f"W3 两融汇总 {done_w3}/{len(W3_SOURCES)} 项就绪",
                    }
                )

            # W4 公告域
            if fin_fetcher is not None:
                w4_st_map: dict[str, str] = {}
                w4_rows = 0
                w4_expected = tuple(
                    s for s in W4_ANN_SOURCES if hasattr(fin_fetcher, f"fetch_{s}")
                )
                for src in w4_expected:
                    if src == "dividend" and include_stock_domains:
                        # 按股域已全量拉取 dividend，不重复逐自然日扫；按按股域结果登记状态
                        if "dividend" in domain_errors:
                            w4_st_map[src] = "FAILED"
                            source_statuses.append(
                                {
                                    "trade_date": td,
                                    "wave_code": "W4",
                                    "source_name": src,
                                    "status": "FAILED",
                                    "expected_count": 1,
                                    "actual_count": 0,
                                    "missing_summary": domain_errors["dividend"][:200],
                                    "next_probe_at": None,
                                }
                            )
                        else:
                            w4_st_map[src] = "READY"
                            source_statuses.append(
                                {
                                    "trade_date": td,
                                    "wave_code": "W4",
                                    "source_name": src,
                                    "status": "READY",
                                    "expected_count": stock_basic_df.height,
                                    "actual_count": stock_basic_df.height,
                                    "missing_summary": None,
                                    "next_probe_at": None,
                                }
                            )
                        continue

                    err_s = per_day_errors.get((src, td))
                    if err_s is not None or src in domain_errors:
                        st_c, sum_c = (
                            _classify_fetch_exception(err_s)
                            if err_s is not None
                            else ("FAILED", str(domain_errors[src])[:200])
                        )
                        w4_st_map[src] = st_c
                        source_statuses.append(
                            {
                                "trade_date": td,
                                "wave_code": "W4",
                                "source_name": src,
                                "status": st_c,
                                "expected_count": 1,
                                "actual_count": 0,
                                "missing_summary": sum_c,
                                "next_probe_at": None,
                            }
                        )
                        if st_c != "UNSUPPORTED_TIER":
                            missing_records.append(
                                {
                                    "trade_date": td.isoformat(),
                                    "wave_code": "W4",
                                    "source_name": src,
                                    "status": st_c,
                                }
                            )
                        continue
                    cnt = w4_counts.get(src, {}).get(td, 0)
                    if cnt > 0:
                        w4_st_map[src] = "READY"
                        w4_rows += cnt
                        source_statuses.append(
                            {
                                "trade_date": td,
                                "wave_code": "W4",
                                "source_name": src,
                                "status": "READY",
                                "expected_count": cnt,
                                "actual_count": cnt,
                                "missing_summary": None,
                                "next_probe_at": None,
                            }
                        )
                    else:
                        past_cut, cut_dt = is_past_release_cutoff(
                            src, td, now_dt=now_dt
                        )
                        if not past_cut:
                            w4_st_map[src] = "WAIT_SOURCE_READY"
                            source_statuses.append(
                                {
                                    "trade_date": td,
                                    "wave_code": "W4",
                                    "source_name": src,
                                    "status": "WAIT_SOURCE_READY",
                                    "expected_count": 0,
                                    "actual_count": 0,
                                    "missing_summary": f"公告域 {src} 未到发布截止窗（{cut_dt.strftime('%Y-%m-%d %H:%M')}）",
                                    "next_probe_at": cut_dt.astimezone(timezone.utc),
                                }
                            )
                            missing_records.append(
                                {
                                    "trade_date": td.isoformat(),
                                    "wave_code": "W4",
                                    "source_name": src,
                                    "status": "WAIT_SOURCE_READY",
                                }
                            )
                        else:
                            w4_st_map[src] = "LEGALLY_EMPTY"
                            source_statuses.append(
                                {
                                    "trade_date": td,
                                    "wave_code": "W4",
                                    "source_name": src,
                                    "status": "LEGALLY_EMPTY",
                                    "expected_count": 0,
                                    "actual_count": 0,
                                    "missing_summary": "已过发布截止窗且无新增公告",
                                    "next_probe_at": None,
                                }
                            )
                # R2-P1-21：W4 水印汇总严分公告域（6源）与按股域（7源），未开启按股域时绝不标 W4=READY
                if not include_stock_domains:
                    for stock_src in W4_STOCK_SOURCES:
                        w4_st_map[stock_src] = "WAIT_SOURCE_READY"
                        source_statuses.append(
                            {
                                "trade_date": td,
                                "wave_code": "W4",
                                "source_name": stock_src,
                                "status": "WAIT_SOURCE_READY",
                                "expected_count": 0,
                                "actual_count": 0,
                                "missing_summary": "短窗初始化未开启按股域采集(include_stock_domains=False)",
                                "next_probe_at": None,
                            }
                        )
                w4_full_expected = (*w4_expected, *W4_STOCK_SOURCES)
                if w4_full_expected:
                    done_ann = sum(
                        1
                        for s in w4_expected
                        if w4_st_map.get(s) in {"READY", "LEGALLY_EMPTY"}
                    )
                    done_stock = sum(
                        1
                        for s in W4_STOCK_SOURCES
                        if w4_st_map.get(s) in {"READY", "LEGALLY_EMPTY"}
                    )
                    done_w4 = done_ann + done_stock
                    eff_w4 = done_w4 + sum(
                        1
                        for s in w4_full_expected
                        if w4_st_map.get(s) == "UNSUPPORTED_TIER"
                    )
                    w4_wm = (
                        "READY"
                        if done_w4 == len(w4_full_expected)
                        else (
                            "PARTIAL"
                            if eff_w4 > 0
                            else (
                                "FAILED"
                                if any(
                                    w4_st_map.get(s) in {"FAILED", "TRUNCATED"}
                                    for s in w4_full_expected
                                )
                                else "WAIT_SOURCE_READY"
                            )
                        )
                    )
                    watermarks.append(
                        {
                            "trade_date": td,
                            "wave_code": "W4",
                            "status": w4_wm,
                            "row_count": w4_rows,
                            "w4_coverage_ratio": done_w4 / len(w4_full_expected),
                            "detail_note": (
                                f"W4 全域汇总：公告域 {done_ann}/{len(w4_expected)}、"
                                f"按股域 {done_stock}/{len(W4_STOCK_SOURCES)} 就绪"
                            ),
                        }
                    )

    # P0-06：严格按官方交易日历升序连续推进 latest_td，遇首个不具备 daily+adj_factor 双 READY 的日期立即截断！
    latest_td: date | None = None
    for td in open_dates:
        if day_core_price_ready.get(td, False):
            latest_td = td
        else:
            break

    return source_statuses, watermarks, missing_records, latest_td


def run_staged_init_pipeline(
    orch: Any,
    *,
    start_date: date,
    end_date: date,
    ts_codes: list[str] | None = None,
    fetch_sw_industry: bool = False,
    include_extended_waves: bool = False,
    include_stock_domains: bool = False,
    allow_overwrite_active: bool = False,
    user_confirmed_g3: bool = False,
    stage2_verified: bool = False,
    job_kind_override: str | None = None,
    batch_window_id: str | None = None,
    now_dt: datetime | None = None,
    force_streaming: bool = False,
    streaming_batch_syms: int | None = None,
) -> Any:
    """无长锁分片断点初始化主入口（供 WaveOrchestrator.run_minimal_init 与 FullInitG3Controller 统一调用）。"""
    from stock_a.pro_v2.scheduler import wave_orchestrator as _wo_mod
    from stock_a.pro_v2.scheduler.wave_orchestrator import (
        OrchestratorRunResult,
        _read_raw_yearly,
    )

    connect_v2 = _wo_mod.connect_v2
    publish_lock_guard = _wo_mod.publish_lock_guard
    create_job_run = _wo_mod.create_job_run
    finish_job_run = _wo_mod.finish_job_run
    get_active_snapshot = _wo_mod.get_active_snapshot
    upsert_wave_source_status = _wo_mod.upsert_wave_source_status
    upsert_wave_watermark = _w01_mod.upsert_wave_watermark

    orch._cancel_event.clear()
    t0 = time.perf_counter()
    if start_date > end_date:
        raise ValueError(f"初始化日期区间非法：{start_date} > {end_date}")
    norm_codes = sorted({normalize_ts_code(c) for c in ts_codes}) if ts_codes else None

    # P2-05 / V3-P0-09 / E06：下沉 has_verified_stage2_in_pg(conn) 至本入口，彻底消灭外部布尔参数 stage2_verified 旁路，
    # 且统一消费 CURRENT_SCHEMA_CONTRACT_VERSION 与 gate_verified=TRUE（拒绝旧版契约凭据放行）。
    from stock_a.pro_v2.lake.schemas import CURRENT_SCHEMA_CONTRACT_VERSION

    effective_job_kind = (
        str(job_kind_override).strip()
        if job_kind_override and str(job_kind_override).strip()
        else (
            "FULL_INIT"
            if (include_extended_waves or include_stock_domains)
            else "MINIMAL_INIT"
        )
    )
    is_large_pool = (norm_codes is None) or (len(norm_codes) > PILOT_MAX_SYMBOLS)
    requires_stage3_g3 = (
        (end_date - start_date).days > 120 and is_large_pool
    ) or effective_job_kind == "STAGE3_FULL_HISTORY"
    if requires_stage3_g3:
        if user_confirmed_g3 is not True:
            raise PermissionError(
                f"G3_USER_CONFIRMATION_REQUIRED: 大范围历史初始化（超过 120 自然日且标的数超过小试上限）"
                f"必须先通过 {CURRENT_SCHEMA_CONTRACT_VERSION} Stage 2 全池短窗实测并经用户显式确认（user_confirmed_g3=True）"
            )
        from stock_a.pro_v2.client.pilot_drill import has_verified_stage2_in_pg

        with connect_v2(config=orch.config, dsn=orch.dsn, read_only=True) as gate_conn:
            pg_stage2_ok = has_verified_stage2_in_pg(
                gate_conn, required_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION
            )
        if not pg_stage2_ok:
            raise PermissionError(
                f"G3_STAGE2_REQUIRED: PG stock.job_runs 中未查到已通过 6 项原子门禁（gate_verified=TRUE）"
                f"且 schema_contract_version={CURRENT_SCHEMA_CONTRACT_VERSION!r} 的 STAGE2_SHORT_WINDOW SUCCESS 记录"
                f"（已拒绝外部 stage2_verified 旁路及旧版契约记录）"
            )
    eff_batch_id = (
        batch_window_id
        or f"{effective_job_kind}_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}"
    )

    fetcher = orch._get_fetcher()
    fin_fetcher = (
        orch._get_fin_fetcher()
        if (include_extended_waves or include_stock_domains)
        else None
    )

    with (
        prevent_system_sleep(),
        connect_v2(config=orch.config, dsn=orch.dsn, read_only=False) as conn,
    ):
        job_id: int | None = None
        try:
            # ---------- 阶段 1：秒级短锁核验活跃湖并创建 job_runs，随即释锁 ----------
            with publish_lock_guard(conn):
                existing_active = get_active_snapshot(conn)
                if existing_active is not None:
                    if not allow_overwrite_active:
                        raise RuntimeError(
                            f"ACTIVE_LAKE_PROTECTED: 当前数据湖已存在活跃快照 {existing_active.active_snapshot_dir} "
                            f"(seq={existing_active.snapshot_seq})，禁止重复初始化覆写历史与名录；"
                            "请改用一键补日（run_daily_catchup）或在独立空湖目录小试"
                        )
                    if norm_codes is not None:
                        raise ValueError(
                            "ACTIVE_LAKE_SUBSET_FORBIDDEN: 禁止在活跃湖上以部分股票子集执行初始化覆写全市场名录与历史分区"
                        )
                # 域2 P1-3：在发布独占锁内自动回收上次硬中断/SIGKILL 可能遗留的孤儿 _stream_init_* 目录
                if hasattr(orch.snapshot_manager, "cleanup_orphan_stream_work_dirs"):
                    orch.snapshot_manager.cleanup_orphan_stream_work_dirs(conn)
                job_id = create_job_run(
                    conn,
                    job_kind=effective_job_kind,
                    wave_code="BACKFILL"
                    if effective_job_kind == "STAGE3_FULL_HISTORY"
                    else "W1",
                    target_trade_date=end_date,
                    summary_text=f"初始化({effective_job_kind}) {start_date.isoformat()}..{end_date.isoformat()}",
                    schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                )
                conn.commit()

            # ---------- 阶段 2：无长锁采集（读端全程零阻塞，且绝不提前写 wave_source_status 脏水印） ----------
            cal_end = end_date + timedelta(days=40)
            # R2-P2-11：短窗/Stage 2 也向前预留 30 自然日交易日历余量（0 额外 API 请求），消除首日左截尾 UNKNOWN
            cal_start = (
                min(start_date, start_date - timedelta(days=365))
                if include_stock_domains
                else start_date - timedelta(days=30)
            )
            cal_df = fetcher.fetch_trade_cal(cal_start, cal_end)

            # R2-P1-02：跨北向停披日改调官方独立接口 hk_tradecal（禁止错调 trade_cal(exchange='HKEX') 或吞错锁外裸写）
            hk_cal_df = pl.DataFrame()
            hsgt_cutoff = (
                orch.config.regime_calendar.hsgt_net_buy_discontinued_effective
            )
            if cal_start < hsgt_cutoff:
                hk_end = min(end_date, hsgt_cutoff)
                if not hasattr(fetcher, "fetch_hk_trade_cal"):
                    raise RuntimeError(
                        "初始化跨越北向停披日，但 fetcher 缺少官方 hk_tradecal 采集方法 fetch_hk_trade_cal"
                    )
                hk_cal_df = fetcher.fetch_hk_trade_cal(cal_start, hk_end)
                if hk_cal_df is None or hk_cal_df.is_empty():
                    raise RuntimeError(
                        f"hk_tradecal 返回空日历：{cal_start.isoformat()}..{hk_end.isoformat()}"
                    )

            stock_basic_df = fetcher.fetch_stock_basic()
            if norm_codes is not None and not stock_basic_df.is_empty():
                stock_basic_df = stock_basic_df.filter(
                    pl.col("ts_code").cast(pl.String).is_in(norm_codes)
                )
            namechange_df = (
                fetcher.fetch_namechange()
                if hasattr(fetcher, "fetch_namechange")
                else pl.DataFrame()
            )
            namechange_df = _filter_df_codes(namechange_df, norm_codes)

            sw_cls_df = pl.DataFrame()
            sw_mem_df = pl.DataFrame()
            if fetch_sw_industry and hasattr(fetcher, "fetch_sw_industry_classify"):
                sw_cls_df = fetcher.fetch_sw_industry_classify()
                if hasattr(fetcher, "fetch_sw_industry_members"):
                    sw_mem_df = fetcher.fetch_sw_industry_members(sw_cls_df)

            # 维表短锁原子落 raw/ 后立即释锁
            with publish_lock_guard(conn):
                orch.snapshot_manager.merge_df_into_raw(conn, "trade_cal", cal_df)
                if not hk_cal_df.is_empty():
                    orch.snapshot_manager.merge_df_into_raw(
                        conn,
                        "hk_trade_cal",
                        hk_cal_df,
                        api_name="hk_tradecal",
                    )
                orch.snapshot_manager.merge_df_into_raw(
                    conn,
                    "stock_basic",
                    stock_basic_df,
                    replace_scope="full_table"
                    if norm_codes is not None
                    else "dedup_merge",
                )
                if not namechange_df.is_empty():
                    orch.snapshot_manager.merge_df_into_raw(
                        conn, "namechange", namechange_df
                    )
                if not sw_cls_df.is_empty():
                    orch.snapshot_manager.merge_df_into_raw(
                        conn,
                        "sw_industry_classify",
                        sw_cls_df,
                        api_name="index_classify",
                    )
                if not sw_mem_df.is_empty():
                    orch.snapshot_manager.merge_df_into_raw(
                        conn,
                        "sw_industry_members",
                        sw_mem_df,
                        api_name="index_member_all",
                        replace_scope="full_table",
                    )
                conn.commit()

            open_dates = orch._extract_open_dates(cal_df, start_date, end_date)
            month_chunks = _group_dates_by_month(open_dates)
            year_chunks = _group_dates_by_year(open_dates)

            runner = _br_mod.BackfillRunner(
                config=orch.config,
                dsn=orch.dsn,
                market_fetcher=fetcher,
                fin_chip_fetcher=fin_fetcher or fetcher,
                snapshot_manager=orch.snapshot_manager,
            )

            def _run_chunked_domain(
                *,
                domain: str,
                chunks: list[tuple[date, date, tuple[date, ...]]],
                fn: Any,
                replace_scope: str = "dedup_merge",
            ) -> DomainRunStats:
                if hasattr(runner, "run_date_chunked_domain_backfill"):
                    return runner.run_date_chunked_domain_backfill(
                        domain=domain,
                        batch_window_id=eff_batch_id,
                        date_chunks=chunks,
                        fetch_chunk_fn=fn,
                        replace_scope=replace_scope,
                        conn=conn,
                        cancel_event=orch._cancel_event,
                        merge_every_chunks=12,
                        has_chunk_error_fn=lambda cs, ce, _d=domain: any(
                            dk == _d and cs <= dd <= ce for dk, dd in per_day_errors
                        ),
                    )
                # 兼容仅实现按股接口的测试用精简 BackfillRunner 桩：仍按无长锁分片采集 + 短锁合入 raw/
                st_fb = DomainRunStats(domain=domain, status="RUNNING")
                frames_fb: list[pl.DataFrame] = []
                for cs, ce, cds in chunks:
                    if orch._cancel_event.is_set():
                        st_fb.status = "CANCELLED"
                        return st_fb
                    try:
                        part_df = fn(cs, ce, cds)
                        if part_df is not None and not part_df.is_empty():
                            frames_fb.append(part_df)
                            st_fb.rows += part_df.height
                    except TushareDailyQuotaError as q_err:
                        st_fb.status = "SUSPENDED_QUOTA"
                        st_fb.error = str(q_err)
                        return st_fb
                    except Exception as f_err:
                        st_fb.status = "FAILED"
                        st_fb.error = f"{type(f_err).__name__}: {f_err}"
                        return st_fb
                if frames_fb:
                    merged_fb = _concat_frames(frames_fb)
                    with publish_lock_guard(conn):
                        orch.snapshot_manager.merge_df_into_raw(
                            conn, domain, merged_fb, replace_scope=replace_scope
                        )
                        conn.commit()
                st_fb.status = "SUCCESS"
                return st_fb

            per_day_errors: dict[tuple[str, date], Exception] = {}
            domain_errors: dict[str, str] = {}
            quota_suspended_msg: str | None = None
            cancelled = False

            def _check_abort() -> bool:
                nonlocal cancelled
                if orch._cancel_event.is_set():
                    cancelled = True
                    return True
                return quota_suspended_msg is not None

            def _run_daily_loop_chunk(
                src_name: str,
                fetch_day_fn: Any,
                dates_in_chunk: Any,
            ) -> pl.DataFrame:
                frames: list[pl.DataFrame] = []
                for td in dates_in_chunk:
                    if orch._cancel_event.is_set():
                        break
                    try:
                        part = _filter_df_codes(fetch_day_fn(td), norm_codes)
                        if not part.is_empty():
                            frames.append(part)
                    except TushareDailyQuotaError:
                        raise
                    except (
                        KeyError,
                        TypeError,
                        AttributeError,
                        ZeroDivisionError,
                        NameError,
                        IndexError,
                        AssertionError,
                        SyntaxError,
                    ):
                        raise
                    except Exception as err:
                        per_day_errors[(src_name, td)] = err
                return _concat_frames(frames) if frames else pl.DataFrame()

            # Step 2.1: W0/W1 核心逐日域（先 daily -> 再 suspend_d -> 再 adj_factor / daily_basic / stk_limit）
            w0_w1_jobs: list[
                tuple[str, Any, list[tuple[date, date, tuple[date, ...]]]]
            ] = [
                (
                    "daily",
                    lambda _s, _e, ds: _run_daily_loop_chunk(
                        "daily", lambda td: fetcher.fetch_daily(trade_date=td), ds
                    ),
                    month_chunks,
                ),
            ]
            # suspend_d：支持全市场区间时按 60 天双月拉取，大幅压降请求数；否则退回按月逐日分片
            if hasattr(fetcher, "fetch_suspend_d"):
                if len(open_dates) > 25 and _supports_range_without_ts_code(
                    fetcher.fetch_suspend_d
                ):

                    def _fetch_susp_range(cs: date, ce: date, ds: Any) -> pl.DataFrame:
                        try:
                            return _filter_df_codes(
                                fetcher.fetch_suspend_d(start_date=cs, end_date=ce),
                                norm_codes,
                            )
                        except (TypeError, ValueError):
                            return _run_daily_loop_chunk(
                                "suspend_d",
                                lambda td: fetcher.fetch_suspend_d(trade_date=td),
                                ds,
                            )

                    w0_w1_jobs.append(
                        (
                            "suspend_d",
                            _fetch_susp_range,
                            _build_calendar_chunks(start_date, end_date, span_days=60),
                        )
                    )
                else:
                    w0_w1_jobs.append(
                        (
                            "suspend_d",
                            lambda _s, _e, ds: _run_daily_loop_chunk(
                                "suspend_d",
                                lambda td: fetcher.fetch_suspend_d(trade_date=td),
                                ds,
                            ),
                            month_chunks,
                        )
                    )
            else:
                domain_errors["suspend_d"] = "fetcher 缺少 fetch_suspend_d 实现"

            w0_w1_jobs.extend(
                [
                    (
                        "adj_factor",
                        lambda _s, _e, ds: _run_daily_loop_chunk(
                            "adj_factor",
                            lambda td: fetcher.fetch_adj_factor(trade_date=td),
                            ds,
                        ),
                        month_chunks,
                    ),
                    (
                        "daily_basic",
                        lambda _s, _e, ds: _run_daily_loop_chunk(
                            "daily_basic",
                            lambda td: fetcher.fetch_daily_basic(trade_date=td),
                            ds,
                        ),
                        month_chunks,
                    ),
                ]
            )
            if hasattr(fetcher, "fetch_stk_limit"):
                w0_w1_jobs.append(
                    (
                        "stk_limit",
                        lambda _s, _e, ds: _run_daily_loop_chunk(
                            "stk_limit",
                            lambda td: fetcher.fetch_stk_limit(trade_date=td),
                            ds,
                        ),
                        month_chunks,
                    )
                )
            else:
                domain_errors["stk_limit"] = "fetcher 缺少 fetch_stk_limit 实现"

            def _mark_failed_chunks_from_per_day_errors(
                dom_name: str,
                dom_chunks: list[tuple[date, date, tuple[date, ...]]],
            ) -> None:
                """若某分片内捕获了单日失败，将含失败日的分片 checkpoint 回标 FAILED，防止断点续跑跳过缺失日。"""
                if not hasattr(runner, "run_date_chunked_domain_backfill"):
                    return
                err_dates = [
                    d_dt for d_key, d_dt in per_day_errors if d_key == dom_name
                ]
                if not err_dates:
                    return
                import hashlib as _hashlib
                from stock_a.pro_v2.client.backfill_runner import (
                    upsert_backfill_checkpoint,
                )

                marked = False
                for c_idx, (cs, ce, cds) in enumerate(dom_chunks):
                    if any(cs <= e_dt <= ce for e_dt in err_dates):
                        can = f"{dom_name}|{cs.isoformat()}|{ce.isoformat()}|{len(cds)}"
                        sk = f"d{c_idx:04d}_{_hashlib.sha256(can.encode('ascii')).hexdigest()[:12]}"
                        upsert_backfill_checkpoint(
                            conn,
                            domain=dom_name,
                            batch_window_id=eff_batch_id,
                            shard_key=sk,
                            status="FAILED",
                            error_message=f"分片内存在单日采集失败（域 {dom_name}），等待续跑补齐",
                        )
                        marked = True
                if marked:
                    conn.commit()

            for dom, fn, chunks in w0_w1_jobs:
                if _check_abort():
                    break
                if not chunks:
                    continue
                st = _run_chunked_domain(
                    domain=dom,
                    chunks=chunks,
                    fn=fn,
                    replace_scope="dedup_merge",
                )
                # R2-E-P1-1：无论后续分片是 SUCCESS 还是 CANCELLED/SUSPENDED_QUOTA/FAILED，
                # 均须立即无条件回标前序已发生单日失败的分片为 FAILED，杜绝续跑永久跳过缺失日！
                _mark_failed_chunks_from_per_day_errors(dom, chunks)
                if st.status == "CANCELLED":
                    cancelled = True
                    break
                if st.status == "SUSPENDED_QUOTA":
                    quota_suspended_msg = st.error or f"{dom} 触发每日配额上限"
                    break
                if st.status == "FAILED":
                    domain_errors[dom] = st.error or f"{dom} 采集失败"

            # Step 2.2: 扩展波段（W1 指数区间一次拉 + W2/W3/W4 区间与分片）
            index_status_rows: list[dict[str, Any]] = []
            if include_extended_waves and not _check_abort() and open_dates:
                # 1) index_daily 按完整区间一次性拉取（8 次而非 13,568 次！），短锁落 raw/
                idx_df, index_status_rows, _ = fetch_w1_index_for_date_range(
                    orch,
                    None,
                    fetcher=fetcher,
                    open_dates=open_dates,
                    now_dt=now_dt,
                    write_status_to_pg=False,
                )
                if not idx_df.is_empty():
                    with publish_lock_guard(conn):
                        orch.snapshot_manager.merge_df_into_raw(
                            conn, "index_daily", idx_df
                        )
                        conn.commit()

                # 2) W2 & W3
                ext_jobs: list[
                    tuple[str, Any, list[tuple[date, date, tuple[date, ...]]], str]
                ] = []
                if hasattr(fetcher, "fetch_moneyflow"):
                    ext_jobs.append(
                        (
                            "moneyflow",
                            lambda _s, _e, ds: _run_daily_loop_chunk(
                                "moneyflow",
                                lambda td: fetcher.fetch_moneyflow(trade_date=td),
                                ds,
                            ),
                            month_chunks,
                            "dedup_merge",
                        )
                    )
                if hasattr(fetcher, "fetch_moneyflow_hsgt"):
                    ext_jobs.append(
                        (
                            "moneyflow_hsgt",
                            lambda cs, ce, _ds: fetcher.fetch_moneyflow_hsgt(cs, ce),
                            year_chunks,
                            "dedup_merge",
                        )
                    )
                if hasattr(fetcher, "fetch_top_list"):
                    ext_jobs.append(
                        (
                            "top_list",
                            lambda _s, _e, ds: _run_daily_loop_chunk(
                                "top_list",
                                lambda td: fetcher.fetch_top_list(trade_date=td),
                                ds,
                            ),
                            month_chunks,
                            "dedup_merge",
                        )
                    )
                if hasattr(fetcher, "fetch_top_inst"):
                    ext_jobs.append(
                        (
                            "top_inst",
                            lambda _s, _e, ds: _run_daily_loop_chunk(
                                "top_inst",
                                lambda td: fetcher.fetch_top_inst(trade_date=td),
                                ds,
                            ),
                            month_chunks,
                            "full_day",
                        )
                    )
                bt_obj = fin_fetcher or fetcher
                if bt_obj is not None and hasattr(bt_obj, "fetch_block_trade"):
                    if len(open_dates) > 25 and _supports_range_without_ts_code(
                        bt_obj.fetch_block_trade
                    ):

                        def _fetch_bt_range(
                            cs: date, ce: date, ds: Any
                        ) -> pl.DataFrame:
                            try:
                                return _filter_df_codes(
                                    bt_obj.fetch_block_trade(
                                        start_date=cs, end_date=ce
                                    ),
                                    norm_codes,
                                )
                            except (TypeError, ValueError):
                                return _run_daily_loop_chunk(
                                    "block_trade",
                                    lambda td: bt_obj.fetch_block_trade(trade_date=td),
                                    ds,
                                )

                        ext_jobs.append(
                            (
                                "block_trade",
                                _fetch_bt_range,
                                _build_calendar_chunks(
                                    start_date, end_date, span_days=14
                                ),
                                "full_day",
                            )
                        )
                    else:
                        ext_jobs.append(
                            (
                                "block_trade",
                                lambda _s, _e, ds: _run_daily_loop_chunk(
                                    "block_trade",
                                    lambda td: bt_obj.fetch_block_trade(trade_date=td),
                                    ds,
                                ),
                                month_chunks,
                                "full_day",
                            )
                        )

                if hasattr(fetcher, "fetch_margin"):
                    if len(open_dates) > 25 and _supports_range_without_ts_code(
                        fetcher.fetch_margin
                    ):

                        def _fetch_margin_range(
                            cs: date, ce: date, ds: Any
                        ) -> pl.DataFrame:
                            try:
                                return fetcher.fetch_margin(start_date=cs, end_date=ce)
                            except (TypeError, ValueError):
                                return _run_daily_loop_chunk(
                                    "margin",
                                    lambda td: fetcher.fetch_margin(trade_date=td),
                                    ds,
                                )

                        ext_jobs.append(
                            ("margin", _fetch_margin_range, year_chunks, "dedup_merge")
                        )
                    else:
                        ext_jobs.append(
                            (
                                "margin",
                                lambda _s, _e, ds: _run_daily_loop_chunk(
                                    "margin",
                                    lambda td: fetcher.fetch_margin(trade_date=td),
                                    ds,
                                ),
                                month_chunks,
                                "dedup_merge",
                            )
                        )
                if hasattr(fetcher, "fetch_margin_detail"):
                    ext_jobs.append(
                        (
                            "margin_detail",
                            lambda _s, _e, ds: _run_daily_loop_chunk(
                                "margin_detail",
                                lambda td: fetcher.fetch_margin_detail(trade_date=td),
                                ds,
                            ),
                            month_chunks,
                            "dedup_merge",
                        )
                    )

                # 3) W4 公告域（按月区间拉取；若 include_stock_domains=True 则严禁再重复按自然日扫 dividend！）
                if fin_fetcher is not None:
                    ann_chunks = _build_calendar_chunks(
                        start_date, end_date, span_days=31
                    )
                    for ann_src in (
                        "forecast",
                        "express",
                        "stk_holdernumber",
                        "stk_holdertrade",
                        "repurchase",
                    ):
                        mname = f"fetch_{ann_src}"
                        if hasattr(fin_fetcher, mname):
                            ext_jobs.append(
                                (
                                    ann_src,
                                    (
                                        lambda m=mname: (
                                            lambda cs, ce, _ds: _filter_df_codes(
                                                getattr(fin_fetcher, m)(
                                                    start_date=cs, end_date=ce
                                                ),
                                                norm_codes,
                                            )
                                        )
                                    )(),
                                    ann_chunks,
                                    "dedup_merge",
                                )
                            )
                    if not include_stock_domains and hasattr(
                        fin_fetcher, "fetch_dividend"
                    ):

                        def _fetch_div_chunk(
                            cs: date, ce: date, _ds: Any
                        ) -> pl.DataFrame:
                            frames_d: list[pl.DataFrame] = []
                            cur_d = cs
                            while cur_d <= ce:
                                if orch._cancel_event.is_set():
                                    break
                                try:
                                    p = _filter_df_codes(
                                        fin_fetcher.fetch_dividend(ann_date=cur_d),
                                        norm_codes,
                                    )
                                    if not p.is_empty():
                                        frames_d.append(p)
                                except TushareDailyQuotaError:
                                    raise
                                except Exception as err:
                                    per_day_errors[("dividend", cur_d)] = err
                                cur_d += timedelta(days=1)
                            return (
                                _concat_frames(frames_d) if frames_d else pl.DataFrame()
                            )

                        ext_jobs.append(
                            ("dividend", _fetch_div_chunk, ann_chunks, "dedup_merge")
                        )

                for dom, fn, chunks, r_scope in ext_jobs:
                    if _check_abort():
                        break
                    st = _run_chunked_domain(
                        domain=dom,
                        chunks=chunks,
                        fn=fn,
                        replace_scope=r_scope,
                    )
                    # R2-E-P1-1：无条件回标含单日失败的前序分片为 FAILED
                    _mark_failed_chunks_from_per_day_errors(dom, chunks)
                    if st.status == "CANCELLED":
                        cancelled = True
                        break
                    if st.status == "SUSPENDED_QUOTA":
                        quota_suspended_msg = st.error or f"{dom} 触发每日配额上限"
                        break
                    if st.status == "FAILED":
                        domain_errors[dom] = st.error or f"{dom} 采集失败"

            # Step 2.3: 按股财报/筹码 7 域交错回补 + disclosure_date 报告期回补（P0-07b）
            stock_stats: dict[str, Any] = {}
            disc_stats: Any = None
            target_codes: list[str] = []
            fin_start = min(start_date, orch.config.regime_calendar.fundamentals_start)
            chips_start = min(start_date, start_date - timedelta(days=365))
            if include_stock_domains and fin_fetcher is not None and not _check_abort():
                target_codes = (
                    stock_basic_df["ts_code"].cast(pl.String).drop_nulls().to_list()
                    if not stock_basic_df.is_empty()
                    else []
                )
                if target_codes:
                    interleave_sig = inspect.signature(
                        runner.run_interleaved_stock_domains
                    )
                    interleave_kw: dict[str, Any] = {
                        "batch_window_id": eff_batch_id,
                        "ts_codes": target_codes,
                        "start_date": fin_start,
                        "chips_start_date": chips_start,
                        "end_date": end_date,
                        "conn": conn,
                    }
                    if "cancel_event" in interleave_sig.parameters:
                        interleave_kw["cancel_event"] = orch._cancel_event
                    stock_stats = runner.run_interleaved_stock_domains(**interleave_kw)
                    for dom_name, st in stock_stats.items():
                        if st.status == "CANCELLED":
                            cancelled = True
                        elif st.status == "SUSPENDED_QUOTA":
                            quota_suspended_msg = (
                                quota_suspended_msg
                                or st.error
                                or f"{dom_name} 触发每日配额上限"
                            )
                        elif st.status != "SUCCESS":
                            domain_errors[dom_name] = st.error or f"{dom_name} 采集失败"

                if (
                    not _check_abort()
                    and hasattr(fetcher, "fetch_disclosure_date")
                    and hasattr(runner, "run_disclosure_date_backfill")
                ):
                    disc_stats = runner.run_disclosure_date_backfill(
                        batch_window_id=eff_batch_id,
                        start_date=start_date,
                        end_date=end_date,
                        ts_codes=norm_codes,
                        conn=conn,
                        cancel_event=orch._cancel_event,
                    )
                    if disc_stats.status == "CANCELLED":
                        cancelled = True
                    elif disc_stats.status == "SUSPENDED_QUOTA":
                        quota_suspended_msg = (
                            quota_suspended_msg
                            or disc_stats.error
                            or "disclosure_date 触发每日配额上限"
                        )
                    elif disc_stats.status != "SUCCESS":
                        domain_errors["disclosure_date"] = (
                            disc_stats.error or "disclosure_date 采集失败"
                        )

            # ---------- 取消或配额耗尽优雅退出（零脏水印、不发半成品快照，断点与原始响应分片已完整保留！） ----------
            if cancelled:
                from stock_a.pro_v2.lake.raw_source_archive import (
                    flush_registered_capture_buffers,
                )

                flush_registered_capture_buffers(orch.config.raw_source_inbox_root)
                elapsed_ms = int((time.perf_counter() - t0) * 1000)
                summary = (
                    f"初始化({effective_job_kind}) 已按用户请求在安全边界取消"
                    "（已合桶分片与 checkpoint 已保留，PG 水印与活跃快照未污染，支持断点续传）"
                )
                finish_job_run(
                    conn,
                    job_run_id=job_id,
                    status="CANCELLED",
                    elapsed_ms=elapsed_ms,
                    summary_text=summary,
                    schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                )
                conn.commit()
                return OrchestratorRunResult(
                    job_run_id=job_id,
                    job_kind=effective_job_kind,
                    status="CANCELLED",
                    processed_dates=(),
                    snapshot_seq=None,
                    snapshot_dir=None,
                    missing_sources=(),
                    elapsed_ms=elapsed_ms,
                    summary=summary,
                )

            if quota_suspended_msg is not None:
                from stock_a.pro_v2.lake.raw_source_archive import (
                    flush_registered_capture_buffers,
                )

                flush_registered_capture_buffers(orch.config.raw_source_inbox_root)
                elapsed_ms = int((time.perf_counter() - t0) * 1000)
                summary = (
                    f"初始化({effective_job_kind}) 触发 Tushare 每日配额上限优雅挂起："
                    f"{quota_suspended_msg[:200]}（已合桶分片与 checkpoint 完整保留，PG 水印零污染）"
                )
                finish_job_run(
                    conn,
                    job_run_id=job_id,
                    status="SUSPENDED_QUOTA",
                    elapsed_ms=elapsed_ms,
                    error_code="TushareDailyQuotaError",
                    error_message=quota_suspended_msg[:400],
                    summary_text=summary,
                    schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                )
                conn.commit()
                return OrchestratorRunResult(
                    job_run_id=job_id,
                    job_kind=effective_job_kind,
                    status="SUSPENDED_QUOTA",
                    processed_dates=(),
                    snapshot_seq=None,
                    snapshot_dir=None,
                    missing_sources=(),
                    elapsed_ms=elapsed_ms,
                    summary=summary,
                )

            # ---------- 阶段 3：无长锁纯内存覆盖核验 + 连续性截断 + 全链派生计算 ----------
            raw_root = orch.config.raw_root
            staged_statuses, staged_watermarks, missing_records, latest_td = (
                _evaluate_all_staged_statuses(
                    orch=orch,
                    raw_root=raw_root,
                    cal_df=cal_df,
                    stock_basic_df=stock_basic_df,
                    open_dates=open_dates,
                    norm_codes=norm_codes,
                    include_extended_waves=include_extended_waves,
                    include_stock_domains=include_stock_domains,
                    fetcher=fetcher,
                    fin_fetcher=fin_fetcher,
                    per_day_errors=per_day_errors,
                    domain_errors=domain_errors,
                    index_status_rows=index_status_rows,
                    now_dt=now_dt,
                )
            )
            for dom_name, st in stock_stats.items():
                if st.status != "SUCCESS":
                    missing_records.append(
                        {
                            "trade_date": end_date.isoformat(),
                            "wave_code": "W4",
                            "source_name": dom_name,
                            "status": st.status,
                        }
                    )
            if disc_stats is not None and disc_stats.status != "SUCCESS":
                missing_records.append(
                    {
                        "trade_date": end_date.isoformat(),
                        "wave_code": "W4",
                        "source_name": "disclosure_date",
                        "status": disc_stats.status,
                    }
                )

            # TDX GN 当日概念（在最新连续有效日读取，不阻塞主链路）
            tdx_df = pl.DataFrame()
            tdx_status_rec: dict[str, Any] | None = None
            obs_day = latest_td or (open_dates[-1] if open_dates else end_date)
            tdx_df, tdx_status_rec = refresh_tdx_gn_for_date(
                orch,
                None,
                fetcher=fetcher,
                observed_date=obs_day,
                write_status_to_pg=False,
            )
            if not tdx_df.is_empty():
                with publish_lock_guard(conn):
                    orch.snapshot_manager.merge_df_into_raw(
                        conn, "tdx_gn_members", tdx_df, replace_scope="full_table"
                    )
                    conn.commit()
            if tdx_status_rec is not None:
                staged_statuses.append(tdx_status_rec)

            # 若连首个交易日都未达到 daily+adj_factor 双 READY，绝不发布空/黑洞脏快照！
            if latest_td is None:
                with publish_lock_guard(conn):
                    for s_rec in staged_statuses:
                        upsert_wave_source_status(conn, **s_rec)
                    for wm_rec in staged_watermarks:
                        upsert_wave_watermark(conn, **wm_rec)
                    elapsed_ms = int((time.perf_counter() - t0) * 1000)
                    summary = (
                        f"初始化({effective_job_kind}) 未产生连续有效的核心交易日，"
                        f"已跳过脏快照发布（待补 {len(missing_records)} 项）"
                    )
                    finish_job_run(
                        conn,
                        job_run_id=job_id,
                        status="WAIT_SOURCE_READY",
                        elapsed_ms=elapsed_ms,
                        summary_text=summary,
                    )
                    conn.commit()
                return OrchestratorRunResult(
                    job_run_id=job_id,
                    job_kind=effective_job_kind,
                    status="WAIT_SOURCE_READY",
                    processed_dates=tuple(open_dates),
                    snapshot_seq=None,
                    snapshot_dir=None,
                    missing_sources=tuple(missing_records),
                    elapsed_ms=elapsed_ms,
                    summary=summary,
                )

            if orch._cancel_event.is_set():
                elapsed_ms = int((time.perf_counter() - t0) * 1000)
                summary = f"初始化({effective_job_kind}) 在计算阶段前按用户请求取消（PG 水印零污染）"
                finish_job_run(
                    conn,
                    job_run_id=job_id,
                    status="CANCELLED",
                    elapsed_ms=elapsed_ms,
                    summary_text=summary,
                )
                conn.commit()
                return OrchestratorRunResult(
                    job_run_id=job_id,
                    job_kind=effective_job_kind,
                    status="CANCELLED",
                    processed_dates=(),
                    snapshot_seq=None,
                    snapshot_dir=None,
                    missing_sources=(),
                    elapsed_ms=elapsed_ms,
                    summary=summary,
                )

            # 仅对 [start_date, latest_td] 连续有效交易日区间执行派生计算（杜绝跳日黑洞！）
            compute_end = latest_td
            compute_open_dates = [d for d in open_dates if d <= compute_end]

            # 从内存 staged_statuses + 按股域就绪状态构造 M4 / W2 / W3 就绪与失败映射（含 moneyflow / margin_detail）
            m4_ready_dates_by_src: dict[str, set[date]] = {
                s: set()
                for s in (
                    "pledge_stat",
                    "stk_holdertrade",
                    "block_trade",
                    "repurchase",
                    "stk_holdernumber",
                    "dividend",
                    "top_inst",
                    "moneyflow",
                    "margin_detail",
                )
            }
            m4_failed_dates_by_src: dict[str, set[date]] = {
                s: set() for s in m4_ready_dates_by_src
            }
            m4_latest_by_src: dict[str, tuple[date, str]] = {}
            for s_rec in staged_statuses:
                sn = str(s_rec["source_name"])
                td_v = s_rec["trade_date"]
                st_v = str(s_rec["status"]).upper()
                if sn in m4_ready_dates_by_src and td_v <= compute_end:
                    if st_v in {"READY", "LEGALLY_EMPTY"}:
                        m4_ready_dates_by_src[sn].add(td_v)
                    elif st_v in {
                        "FAILED",
                        "WAIT_SOURCE_READY",
                        "PENDING",
                        "TRUNCATED",
                    }:
                        m4_failed_dates_by_src[sn].add(td_v)
                    prev_rec = m4_latest_by_src.get(sn)
                    if prev_rec is None or td_v >= prev_rec[0]:
                        m4_latest_by_src[sn] = (td_v, st_v)

            # 补充按股域覆盖的 pledge_stat 实采周截止日与 dividend 全历史就绪日期
            if include_stock_domains and target_codes:
                if "pledge_stat" in stock_stats:
                    # R2-F-P1-1：阶段 3 与阶段 4 复用同一单一真相 compute_pledge_stat_coverage_by_date(..., polled_full_pool=...)，
                    # 确保全池 SUCCESS 时双双 READY、部分失败未扫完时双双 WAIT_SOURCE_READY，PG 与快照 M4 永不分裂！
                    plg_full_polled = stock_stats["pledge_stat"].status == "SUCCESS"
                    _, plg_counts, plg_ready_dates = (
                        compute_pledge_stat_coverage_by_date(
                            raw_root,
                            all_codes=target_codes,
                            window_start=chips_start,
                            window_end=compute_end,
                            polled_full_pool=plg_full_polled,
                        )
                    )
                    m4_ready_dates_by_src["pledge_stat"].update(plg_ready_dates)
                    if plg_ready_dates:
                        m4_latest_by_src["pledge_stat"] = (
                            max(plg_ready_dates),
                            "READY",
                        )
                    elif plg_counts:
                        m4_latest_by_src["pledge_stat"] = (
                            max(plg_counts),
                            "WAIT_SOURCE_READY",
                        )
                    elif plg_full_polled:
                        m4_latest_by_src["pledge_stat"] = (
                            compute_end,
                            "LEGALLY_EMPTY",
                        )
                for dom_name in (
                    "stk_holdertrade",
                    "repurchase",
                    "stk_holdernumber",
                    "dividend",
                ):
                    if (
                        dom_name in stock_stats
                        and stock_stats[dom_name].status == "SUCCESS"
                    ):
                        cov_lo = max(
                            cal_start,
                            fin_start if dom_name == "dividend" else chips_start,
                        )
                        for c_dt in orch._extract_open_dates(
                            cal_df, cov_lo, compute_end
                        ):
                            m4_ready_dates_by_src[dom_name].add(c_dt)
                        m4_latest_by_src[dom_name] = (compute_end, "READY")

            ready_ok = {"READY", "LEGALLY_EMPTY"}
            m4_ready_flags = {
                s: (m4_latest_by_src[s][1] in ready_ok)
                for s in (
                    "pledge_stat",
                    "stk_holdertrade",
                    "block_trade",
                    "repurchase",
                    "stk_holdernumber",
                    "dividend",
                )
                if s in m4_latest_by_src
            }
            recent_5 = sorted(compute_open_dates)[-5:]
            top_inst_by_day = {
                s_rec["trade_date"]: str(s_rec["status"]).upper()
                for s_rec in staged_statuses
                if s_rec["source_name"] == "top_inst"
                and s_rec["trade_date"] in recent_5
            }
            if any(v == "UNSUPPORTED_TIER" for v in top_inst_by_day.values()) or (
                m4_latest_by_src.get("top_inst", (compute_end, ""))[1]
                == "UNSUPPORTED_TIER"
            ):
                m4_top_inst_tier = "UNSUPPORTED_TIER"
                m4_top_inst_missing: set[date] = set()
            else:
                m4_top_inst_tier = "READY"
                m4_top_inst_missing = {
                    d for d in recent_5 if top_inst_by_day.get(d) not in ready_ok
                }

            # R2-P0-04：大面板（估计行数 >= 400,000 或 force_streaming=True）自动下沉按股分批 + 按年流式低内存管线，
            # 彻底消除 825 万行多宽表同驻 16.76 GB OOM 风险，零拷贝预建年分区直交 SnapshotManager。
            from stock_a.pro_v2.scheduler.streaming_full_pipeline import (
                DEFAULT_STREAM_BATCH_SYMS,
                DEFAULT_STREAM_ROW_THRESHOLD,
                run_streaming_full_init_pipeline,
            )

            n_est_syms = len(norm_codes) if norm_codes else stock_basic_df.height
            est_total_rows = n_est_syms * len(compute_open_dates)
            use_streaming_pipeline = bool(
                force_streaming
                or est_total_rows >= DEFAULT_STREAM_ROW_THRESHOLD
                or effective_job_kind == "STAGE3_FULL_HISTORY"
            )

            stream_work_dir: Path | None = None
            prebuilt_files: dict[str, Path | dict[int, Path]] | None = None
            if use_streaming_pipeline:
                import shutil
                import uuid

                stream_work_dir = (
                    orch.config.staging_root
                    / f"_stream_init_{job_id}_{uuid.uuid4().hex[:8]}"
                )
                stream_res = run_streaming_full_init_pipeline(
                    raw_root=raw_root,
                    work_dir=stream_work_dir,
                    cal_df=cal_df,
                    stock_basic_df=stock_basic_df,
                    namechange_df=namechange_df,
                    sw_mem_df=sw_mem_df,
                    sw_cls_df=sw_cls_df,
                    regime_calendar=orch.config.regime_calendar,
                    start_date=start_date,
                    compute_end=compute_end,
                    ts_codes=norm_codes,
                    batch_syms=(
                        int(streaming_batch_syms)
                        if streaming_batch_syms is not None
                        else DEFAULT_STREAM_BATCH_SYMS
                    ),
                    include_empty_m4=True,
                    top_inst_tier_status=m4_top_inst_tier,
                    source_ready_flags=m4_ready_flags or None,
                    top_inst_missing_dates=m4_top_inst_missing or None,
                    ready_dates_by_source=m4_ready_dates_by_src,
                    failed_dates_by_source=m4_failed_dates_by_src,
                )
                prebuilt_files = stream_res.prebuilt_table_files
                payloads: dict[str, pl.DataFrame] = {
                    "dims/trade_cal": cal_df,
                    "dims/stock_basic": stock_basic_df,
                    **stream_res.small_table_payloads,
                }
            else:
                daily_all = _read_raw_yearly(
                    raw_root, "daily", start_date=start_date, end_date=compute_end
                )
                adj_all = _read_raw_yearly(
                    raw_root, "adj_factor", start_date=start_date, end_date=compute_end
                )
                basic_all = _read_raw_yearly(
                    raw_root, "daily_basic", start_date=start_date, end_date=compute_end
                )
                susp_all = _read_raw_yearly(
                    raw_root, "suspend_d", start_date=start_date, end_date=compute_end
                )

                base_panel = build_price_panel(
                    trade_cal_df=cal_df,
                    stock_basic_df=stock_basic_df,
                    daily_df=daily_all,
                    adj_factor_df=adj_all,
                    suspend_d_df=susp_all,
                    start_date=start_date,
                    end_date=compute_end,
                    ts_codes=norm_codes,
                )
                del adj_all, susp_all
                price_feats = compute_price_features_panel(base_panel)
                del base_panel
                cross_section, extended_cs = build_daily_cross_section(
                    price_features_df=price_feats,
                    stock_basic_df=stock_basic_df,
                    daily_basic_df=basic_all,
                    namechange_df=namechange_df,
                    sw_members_df=sw_mem_df,
                    trade_cal_df=cal_df,
                    return_extended=False,
                )
                stk_limit_all = _read_raw_yearly(
                    raw_root, "stk_limit", start_date=start_date, end_date=compute_end
                )

                dag_out = orch._run_v3_linear_dag_pipeline(
                    price_features_df=price_feats,
                    cross_section_df=cross_section,
                    extended_cs_df=extended_cs,
                    stock_basic_df=stock_basic_df,
                    sw_members_df=sw_mem_df,
                    sw_classify_df=sw_cls_df,
                    stk_limit_df=stk_limit_all,
                    trade_cal_df=cal_df,
                    as_of_date=compute_end,
                    target_dates=None,
                    daily_df=daily_all,
                    daily_basic_df=basic_all,
                    warmup_start=start_date,
                    include_empty_m4=True,
                    top_inst_tier_status=m4_top_inst_tier,
                    source_ready_flags=m4_ready_flags or None,
                    top_inst_missing_dates=m4_top_inst_missing or None,
                    ready_dates_by_source=m4_ready_dates_by_src,
                    failed_dates_by_source=m4_failed_dates_by_src,
                    thermometer_full_history=True,
                )
                del daily_all, basic_all, stk_limit_all, cross_section, extended_cs

                payloads = {
                    "dims/trade_cal": cal_df,
                    "dims/stock_basic": stock_basic_df,
                    "price_features_by_sym": price_feats,
                    "daily_cross_section": dag_out.daily_cross_section,
                    "limit_events": dag_out.limit_events,
                    "limit_daily_status": dag_out.limit_daily_status,
                    "limit_board_coverage_day": dag_out.limit_board_coverage_day,
                    "sector_daily_metrics": dag_out.sector_daily_metrics,
                    **dag_out.m4_payloads,
                }
            if not namechange_df.is_empty():
                payloads["dims/namechange"] = namechange_df
            if not stock_basic_df.is_empty():
                alias_map_df = build_security_alias_map_df(
                    stock_basic_df, namechange_df=namechange_df
                )
                if not alias_map_df.is_empty():
                    payloads["dims/security_alias_map"] = alias_map_df
            if not sw_cls_df.is_empty():
                payloads["dims/sw_industry_classify"] = sw_cls_df
            if not sw_mem_df.is_empty():
                payloads["dims/sw_industry_members"] = sw_mem_df
            if not tdx_df.is_empty():
                payloads["tdx_gn_today_only"] = tdx_df

            cov_start_d = compute_open_dates[0] if compute_open_dates else start_date
            cov_end_d = latest_td
            # R3-P0-03：所有正式初始化任务（Stage 2/Stage 3/普通初始化/50股演练）统一强制经 _staging -> VERIFYING_GATE -> 6 项质量门禁
            is_init_gated = effective_job_kind in {
                "STAGE2_SHORT_WINDOW",
                "STAGE3_FULL_HISTORY",
                "INIT_FULL_LOAD",
                "PILOT_50_DRILL",
            }

            from stock_a.pro_v2.lake.schemas import CURRENT_SCHEMA_CONTRACT_VERSION
            from stock_a.pro_v2.scheduler.pg_state import mark_job_run_verifying_gate

            def _write_all_staged_watermarks(
                pg_conn: psycopg.Connection[Any],
                *,
                published_snapshot_seq: int | None = None,
            ) -> None:
                for s_rec in staged_statuses:
                    rec_kw = dict(s_rec)
                    if published_snapshot_seq is not None and rec_kw.get("status") in {
                        "READY",
                        "LEGALLY_EMPTY",
                    }:
                        rec_kw["published_snapshot_seq"] = published_snapshot_seq
                        rec_kw["pending_publish"] = False
                    upsert_wave_source_status(pg_conn, **rec_kw)
                for wm_rec in staged_watermarks:
                    upsert_wave_watermark(pg_conn, **wm_rec)
                # 登记按股域覆盖（财报四表 / top10_floatholders / pledge_stat 非北交实采周日 / 公告域 / disclosure_date）
                if include_stock_domains and target_codes:
                    if "pledge_stat" in stock_stats:
                        plg_full_polled = stock_stats["pledge_stat"].status == "SUCCESS"
                        if plg_full_polled or (stock_stats["pledge_stat"].rows > 0):
                            register_pledge_stat_readiness_from_raw(
                                pg_conn,
                                raw_root=raw_root,
                                all_codes=target_codes,
                                window_start=chips_start,
                                window_end=end_date,
                                polled_full_pool=plg_full_polled,
                                published_snapshot_seq=published_snapshot_seq,
                            )
                    for dom_name in (
                        "income",
                        "balancesheet",
                        "cashflow",
                        "fina_indicator",
                        "top10_floatholders",
                        "stk_holdertrade",
                        "repurchase",
                        "stk_holdernumber",
                        "dividend",
                    ):
                        if dom_name not in stock_stats:
                            continue
                        st_obj = stock_stats[dom_name]
                        if st_obj.status == "SUCCESS":
                            cov_lo = max(
                                cal_start,
                                fin_start
                                if dom_name
                                in {
                                    "income",
                                    "balancesheet",
                                    "cashflow",
                                    "fina_indicator",
                                    "dividend",
                                }
                                else chips_start,
                            )
                            for c_dt in orch._extract_open_dates(
                                cal_df, cov_lo, end_date
                            ):
                                upsert_wave_source_status(
                                    pg_conn,
                                    trade_date=c_dt,
                                    wave_code="W4",
                                    source_name=dom_name,
                                    status="READY",
                                    expected_count=len(target_codes),
                                    actual_count=len(target_codes),
                                    published_snapshot_seq=published_snapshot_seq,
                                    pending_publish=(published_snapshot_seq is None),
                                )
                        else:
                            for c_dt in compute_open_dates:
                                upsert_wave_source_status(
                                    pg_conn,
                                    trade_date=c_dt,
                                    wave_code="W4",
                                    source_name=dom_name,
                                    status=(
                                        "WAIT_SOURCE_READY"
                                        if st_obj.status == "SUSPENDED_QUOTA"
                                        else "FAILED"
                                    ),
                                    expected_count=len(target_codes),
                                    actual_count=0,
                                    missing_summary=st_obj.error,
                                )
                    if disc_stats is not None:
                        disc_st = (
                            "READY"
                            if disc_stats.status == "SUCCESS"
                            else (
                                disc_stats.status
                                if disc_stats.status
                                in {
                                    "PENDING",
                                    "READY",
                                    "WAIT_SOURCE_READY",
                                    "LEGALLY_EMPTY",
                                    "UNSUPPORTED_TIER",
                                    "FAILED",
                                    "TRUNCATED",
                                }
                                else "FAILED"
                            )
                        )
                        disc_days = (
                            compute_open_dates if disc_st == "READY" else [end_date]
                        )
                        for d_dt in disc_days:
                            upsert_wave_source_status(
                                pg_conn,
                                trade_date=d_dt,
                                wave_code="W4",
                                source_name="disclosure_date",
                                status=disc_st,
                                expected_count=disc_stats.rows,
                                actual_count=disc_stats.rows,
                                missing_summary=disc_stats.error,
                                published_snapshot_seq=(
                                    published_snapshot_seq
                                    if disc_st in {"READY", "LEGALLY_EMPTY"}
                                    else None
                                ),
                                pending_publish=(
                                    (published_snapshot_seq is None)
                                    if disc_st in {"READY", "LEGALLY_EMPTY"}
                                    else False
                                ),
                            )
                    # 按公告域 + 按股域统一口径重算窗口内每日 W4 水印
                    for td_w4 in compute_open_dates:
                        sync_w4_wave_watermark(
                            pg_conn,
                            trade_date=td_w4,
                            elapsed_ms=0,
                            detail_prefix="W4 初始化全域汇总",
                        )

            gate_res_out: dict[str, Any] | None = None
            try:
                if is_init_gated and missing_records:
                    # R3-P0-03：正式初始化存在未补齐缺源时严禁直切 active_snapshot，保留 raw/ 待补并落 FAILED/WAIT_SOURCE_READY
                    elapsed_ms = int((time.perf_counter() - t0) * 1000)
                    final_status = (
                        "FAILED"
                        if effective_job_kind == "STAGE2_SHORT_WINDOW"
                        else "WAIT_SOURCE_READY"
                    )
                    miss_brief = ", ".join(
                        sorted(
                            {
                                f"{m.get('wave_code', '')}:{m.get('source_name', '')}"
                                for m in missing_records
                            }
                        )[:8]
                    )
                    summary = (
                        f"初始化({effective_job_kind})存在 {len(missing_records)} 项核心缺源（{miss_brief}），"
                        f"已拦截直切 active_snapshot（请补源后重试）"
                    )
                    finish_job_run(
                        conn,
                        job_run_id=job_id,
                        status=final_status,
                        elapsed_ms=elapsed_ms,
                        snapshot_seq_after=None,
                        summary_text=summary,
                        error_code="INIT_MISSING_REQUIRED_SOURCES",
                        error_message=summary[:450],
                        gate_verified=False,
                        schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                        coverage_start_date=cov_start_d,
                        coverage_end_date=cov_end_d,
                    )
                    conn.commit()
                    return OrchestratorRunResult(
                        job_run_id=job_id,
                        job_kind=effective_job_kind,
                        status=final_status,
                        processed_dates=tuple(compute_open_dates),
                        snapshot_seq=None,
                        snapshot_dir=None,
                        missing_sources=tuple(missing_records),
                        elapsed_ms=elapsed_ms,
                        summary=summary,
                        quality_gate={
                            "ok": False,
                            "gate_failures": [summary],
                            "physical_consistency": {"ok": False, "checked_rows": 0},
                        },
                    )
                if is_init_gated and not missing_records:
                    # ---------- R2-P0-10 & R3-P0-03：全量初始化原子门禁前移至 _staging 校验，全过才切 active_snapshot 与提交水印 ----------
                    staged_snap = orch.snapshot_manager.stage_snapshot(
                        conn,
                        table_payloads=payloads,
                        prebuilt_table_files=prebuilt_files,
                        write_mode="FULL_PARTITION",
                        latest_trade_date=latest_td,
                        schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                        require_lock=False,
                    )
                    try:
                        mark_job_run_verifying_gate(
                            conn,
                            job_run_id=job_id,
                            snapshot_seq_after=None,
                            summary_text=(
                                f"初始化({effective_job_kind})候选快照 {staged_snap.snapshot_name} 已暂存于 _staging，"
                                f"正在执行 {CURRENT_SCHEMA_CONTRACT_VERSION} 六项原子质量门禁校验（active_snapshot 未切换）"
                            ),
                            coverage_start_date=cov_start_d,
                            coverage_end_date=cov_end_d,
                        )
                        conn.commit()

                        from stock_a.pro_v2.client.pilot_drill import (
                            _run_post_init_quality_gate,
                        )

                        gate_res = _run_post_init_quality_gate(
                            config=orch.config,
                            dsn=orch.dsn,
                            start_date=start_date,
                            end_date=compute_end,
                            include_extended_waves=include_extended_waves,
                            require_downstream_nonempty=(
                                effective_job_kind != "PILOT_50_DRILL"
                            ),
                            staging_snapshot_dir=staged_snap.staging_dir,
                            staging_snapshot_seq=staged_snap.next_seq,
                            expected_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                            include_stock_domains=include_stock_domains,
                            ts_codes_subset=norm_codes,
                        )
                        gate_res_out = gate_res
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                        if not gate_res["ok"]:
                            # 门禁任一项失败：彻底清理 _staging、零污染 active_snapshot 与水印，仅落 FAILED
                            orch.snapshot_manager.abort_staged_snapshot(staged_snap)
                            final_status = "FAILED"
                            fail_msg = "; ".join(gate_res["gate_failures"])[:450]
                            summary = f"初始化({effective_job_kind})六项质量门禁未通过（已拦截切入 active_snapshot 并清理 _staging）：{fail_msg}"
                            finish_job_run(
                                conn,
                                job_run_id=job_id,
                                status="FAILED",
                                elapsed_ms=elapsed_ms,
                                snapshot_seq_after=None,
                                summary_text=summary,
                                error_code="STAGE2_QUALITY_GATE_FAILED",
                                error_message=fail_msg,
                                gate_verified=False,
                                schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                                coverage_start_date=cov_start_d,
                                coverage_end_date=cov_end_d,
                            )
                            conn.commit()
                            return OrchestratorRunResult(
                                job_run_id=job_id,
                                job_kind=effective_job_kind,
                                status=final_status,
                                processed_dates=tuple(compute_open_dates),
                                snapshot_seq=None,
                                snapshot_dir=None,
                                missing_sources=tuple(missing_records),
                                elapsed_ms=elapsed_ms,
                                summary=summary,
                                quality_gate=gate_res_out,
                            )

                        # 全部 6 项门禁通过：秒级短锁内单事务原子切入 active_snapshot + 写水印 + 写 SUCCESS(gate_verified=TRUE)
                        final_status = "SUCCESS"
                        summary = (
                            f"初始化({effective_job_kind})六项质量门禁全部通过：{len(compute_open_dates)}/{len(open_dates)} 个连续有效交易日，"
                            f"{stock_basic_df.height} 只证券，快照 seq={staged_snap.next_seq} ({CURRENT_SCHEMA_CONTRACT_VERSION})"
                        )

                        def _atomic_stage2_commit_cb(
                            pg_c: psycopg.Connection[Any],
                            seq_val: int,
                            _snap_name: str,
                        ) -> None:
                            _write_all_staged_watermarks(
                                pg_c, published_snapshot_seq=seq_val
                            )
                            finish_job_run(
                                pg_c,
                                job_run_id=job_id,
                                status="SUCCESS",
                                elapsed_ms=int((time.perf_counter() - t0) * 1000),
                                snapshot_seq_after=seq_val,
                                summary_text=summary,
                                gate_verified=True,
                                schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                                coverage_start_date=cov_start_d,
                                coverage_end_date=cov_end_d,
                            )

                        with publish_lock_guard(conn):
                            pub = orch.snapshot_manager.commit_staged_snapshot(
                                conn,
                                staged_snap,
                                job_run_id=job_id,
                                probe_dsn=orch.dsn,
                                before_commit_cb=_atomic_stage2_commit_cb,
                            )
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                    except Exception:
                        orch.snapshot_manager.abort_staged_snapshot(staged_snap)
                        raise
                else:
                    # ---------- 非 Stage 2 门禁分支：秒级短锁单事务原子提交快照 + 水印(绑定seq) + 任务终态 ----------
                    final_status = (
                        "SUCCESS" if not missing_records else "WAIT_SOURCE_READY"
                    )
                    init_summary_box: dict[str, Any] = {"summary": "", "elapsed_ms": 0}

                    def _atomic_non_gated_commit_cb(
                        pg_c: psycopg.Connection[Any],
                        seq_val: int,
                        _snap_name: str,
                    ) -> None:
                        _write_all_staged_watermarks(
                            pg_c, published_snapshot_seq=seq_val
                        )
                        cur_elapsed = int((time.perf_counter() - t0) * 1000)
                        cur_summary = (
                            f"初始化({effective_job_kind})完成：{len(compute_open_dates)}/{len(open_dates)} 个连续有效交易日，"
                            f"{stock_basic_df.height} 只证券，快照 seq={seq_val}"
                            + (
                                f"，尚有 {len(missing_records)} 项单源待补"
                                if missing_records
                                else "，核心 W0/W1 齐全"
                            )
                        )
                        init_summary_box["elapsed_ms"] = cur_elapsed
                        init_summary_box["summary"] = cur_summary
                        finish_job_run(
                            pg_c,
                            job_run_id=job_id,
                            status=final_status,
                            elapsed_ms=cur_elapsed,
                            snapshot_seq_after=seq_val,
                            summary_text=cur_summary,
                            gate_verified=False,
                            schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                            coverage_start_date=cov_start_d,
                            coverage_end_date=cov_end_d,
                        )

                    with publish_lock_guard(conn):
                        pub = orch.snapshot_manager.publish_snapshot(
                            conn,
                            table_payloads=payloads,
                            prebuilt_table_files=prebuilt_files,
                            write_mode="FULL_PARTITION",
                            latest_trade_date=latest_td,
                            job_run_id=job_id,
                            probe_dsn=orch.dsn,
                            schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                            before_commit_cb=_atomic_non_gated_commit_cb,
                        )
                    elapsed_ms = (
                        int(init_summary_box["elapsed_ms"])
                        if init_summary_box["summary"]
                        else int((time.perf_counter() - t0) * 1000)
                    )
                    summary = init_summary_box["summary"] or (
                        f"初始化({effective_job_kind})完成：{len(compute_open_dates)}/{len(open_dates)} 个连续有效交易日，"
                        f"{stock_basic_df.height} 只证券，快照 seq={pub.snapshot_seq}"
                    )
            finally:
                if stream_work_dir is not None and stream_work_dir.exists():
                    import shutil

                    shutil.rmtree(stream_work_dir, ignore_errors=True)

            result_obj = OrchestratorRunResult(
                job_run_id=job_id,
                job_kind=effective_job_kind,
                status=final_status,
                processed_dates=tuple(compute_open_dates),
                snapshot_seq=pub.snapshot_seq,
                snapshot_dir=pub.snapshot_dir,
                missing_sources=tuple(missing_records),
                elapsed_ms=elapsed_ms,
                summary=summary,
                quality_gate=gate_res_out,
            )

            # ---------- 阶段 5：释锁后异常隔离同步观察池日轨（P0-28 + A13） ----------
            result_obj = orch._sync_watch_pool_after_publish(
                conn, result_obj=result_obj, as_of_date=latest_td
            )
            return result_obj
        except Exception as exc:
            with suppress(Exception):
                from stock_a.pro_v2.lake.raw_source_archive import (
                    flush_registered_capture_buffers,
                )

                flush_registered_capture_buffers(orch.config.raw_source_inbox_root)
            elapsed_ms = int((time.perf_counter() - t0) * 1000)
            if job_id is not None and not conn.closed:
                with suppress(Exception):
                    conn.rollback()
                    finish_job_run(
                        conn,
                        job_run_id=job_id,
                        status="FAILED",
                        elapsed_ms=elapsed_ms,
                        error_code=type(exc).__name__,
                        error_message=str(exc)[:500],
                        schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                    )
                    conn.commit()
            raise


__all__ = [
    "PILOT_MAX_SYMBOLS",
    "run_staged_init_pipeline",
]
