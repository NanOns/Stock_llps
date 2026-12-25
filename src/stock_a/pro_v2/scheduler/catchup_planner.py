"""Tushare Pro V2 只读日更与补缺计划预览模块（闭合 R2-P2-23，并保持 wave_orchestrator 模块精简）。"""

from __future__ import annotations

import threading
from bisect import bisect_left, bisect_right
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from stock_a.pro_v2.scheduler.pg_state import connect_v2, get_active_snapshot
from stock_a.pro_v2.scheduler.w0_w1_fetcher import W1_CORE_SOURCES
from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import (
    ALL_TRACKED_WAVE_CODES,
    W2_SOURCES,
    W3_SOURCES,
    W4_ANN_SOURCES,
)

# 与 pg_state.list_missing_wave_sources 100% 同步的缺口状态集合
_MISSING_SOURCE_STATUSES: frozenset[str] = frozenset(
    {"PENDING", "WAIT_SOURCE_READY", "FAILED", "TRUNCATED"}
)

# 轻量级 SSE 交易日历进程缓存（失效键为 (path, mtime_ns, size)，文件改动立即失效）
_CAL_OPEN_DATES_CACHE: dict[tuple[str, int, int], tuple[date, ...]] = {}
_CAL_OPEN_DATES_CACHE_LOCK = threading.Lock()


def load_sse_open_dates_cached(raw_root: Path) -> tuple[date, ...]:
    """按 (path, mtime_ns, size) 缓存 SSE 交易日有序元组，消除 /jobs/plan 重复读盘解码。"""
    cal_path = raw_root / "trade_cal.parquet"
    try:
        st = cal_path.stat()
    except OSError:
        return ()
    cache_key = (str(cal_path), int(st.st_mtime_ns), int(st.st_size))
    with _CAL_OPEN_DATES_CACHE_LOCK:
        hit = _CAL_OPEN_DATES_CACHE.get(cache_key)
    if hit is not None:
        return hit
    try:
        cal_df = pl.read_parquet(cal_path)
    except OSError:
        return ()
    if cal_df.is_empty():
        return ()
    df = cal_df
    if "exchange" in df.columns:
        df = df.filter(
            pl.col("exchange").is_null()
            | (
                pl.col("exchange").cast(pl.String, strict=False).str.to_uppercase()
                == "SSE"
            )
        )
    open_dates = tuple(
        df.filter(pl.col("is_open") == 1)
        .select("trade_date")
        .unique()
        .sort("trade_date")["trade_date"]
        .to_list()
    )
    with _CAL_OPEN_DATES_CACHE_LOCK:
        if len(_CAL_OPEN_DATES_CACHE) > 16:
            _CAL_OPEN_DATES_CACHE.clear()
        _CAL_OPEN_DATES_CACHE[cache_key] = open_dates
    return open_dates


def build_expected_wave_source_pairs(
    *,
    include_extended_waves: bool,
    fetcher: Any | None = None,
    fin_fetcher: Any | None = None,
) -> list[tuple[str, str]]:
    """生成指定开关与 fetcher 能力下应登记的 (wave_code, source_name) 预期源列表。"""
    expected_pairs: list[tuple[str, str]] = [("W0_EOD_VERIFY", "suspend_d")]
    expected_pairs.extend(("W1", s) for s in W1_CORE_SOURCES)
    if not include_extended_waves:
        return expected_pairs
    if fetcher is None or hasattr(fetcher, "fetch_index_daily"):
        expected_pairs.append(("W1", "index_daily"))
    w2_methods = {
        "moneyflow": (fetcher, "fetch_moneyflow"),
        "moneyflow_hsgt": (fetcher, "fetch_moneyflow_hsgt"),
        "top_list": (fetcher, "fetch_top_list"),
        "top_inst": (fetcher, "fetch_top_inst"),
        "block_trade": (fin_fetcher or fetcher, "fetch_block_trade"),
    }
    for s in W2_SOURCES:
        obj, mname = w2_methods[s]
        if (fetcher is None and fin_fetcher is None) or (
            obj is not None and hasattr(obj, mname)
        ):
            expected_pairs.append(("W2", s))
    w3_methods = {
        "margin": (fetcher, "fetch_margin"),
        "margin_detail": (fetcher, "fetch_margin_detail"),
    }
    for s in W3_SOURCES:
        obj, mname = w3_methods[s]
        if fetcher is None or (obj is not None and hasattr(obj, mname)):
            expected_pairs.append(("W3", s))
    if fin_fetcher is not None or fetcher is None:
        for s in W4_ANN_SOURCES:
            mname = f"fetch_{s}"
            if fin_fetcher is None or hasattr(fin_fetcher, mname):
                expected_pairs.append(("W4", s))
    return expected_pairs


def build_daily_catchup_plan(
    *,
    config: Any,
    dsn: str | None,
    target_end_date: date,
    include_extended_waves: bool = True,
    fetcher: Any | None = None,
    fin_fetcher: Any | None = None,
    connect_fn: Any = connect_v2,
) -> dict[str, Any]:
    """纯只读日更计划预览：单次 PG 往返合并统计与缺口扫描，状态过滤与排序与原版 100% 等价。"""
    tracked_set = set(ALL_TRACKED_WAVE_CODES)
    open_dates_all = load_sse_open_dates_cached(config.raw_root)

    def _slice_open(lo: date, hi: date) -> list[date]:
        if not open_dates_all or lo > hi:
            return []
        i0 = bisect_left(open_dates_all, lo)
        i1 = bisect_right(open_dates_all, hi)
        return list(open_dates_all[i0:i1])

    with connect_fn(config=config, dsn=dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        if active is None or active.latest_trade_date is None:
            return {
                "_snapshot_seq": active.snapshot_seq if active else 0,
                "_schema_contract_version": (
                    active.schema_contract_version if active else None
                ),
                "initialized": False,
                "can_run": False,
                "reason": "数据湖尚未初始化，请先执行初始化",
                "latest_trade_date": None,
                "target_end_date": target_end_date.isoformat(),
                "new_dates": [],
                "crosses_year_boundary": False,
                "missing_source_dates": [],
                "skipped_ready_sources_count": 0,
                "waves_covered": list(ALL_TRACKED_WAVE_CODES),
            }

        hist_end = min(active.latest_trade_date, target_end_date)
        new_dates = _slice_open(
            active.latest_trade_date + timedelta(days=1), target_end_date
        )

        # 单趟扫描 wave_source_status 同时聚合 min_w1_date、skipped_ready、missing_rows 与 existing_keys
        min_w1_date: date | None = None
        skipped_ready = 0
        missing_by_date: dict[date, list[dict[str, str]]] = {}
        missing_total = 0
        existing_keys: set[tuple[date, str, str]] = set()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT trade_date, wave_code, source_name, status
                FROM stock.wave_source_status
                WHERE trade_date <= %s
                """,
                (target_end_date,),
            )
            for td_v, wc_raw, src_raw, st_raw in cur.fetchall():
                wc = str(wc_raw)
                src = str(src_raw)
                st = str(st_raw)
                if wc == "W1" and (min_w1_date is None or td_v < min_w1_date):
                    min_w1_date = td_v
                if td_v <= hist_end:
                    existing_keys.add((td_v, wc, src))
                if st in ("READY", "LEGALLY_EMPTY"):
                    skipped_ready += 1
                elif wc in tracked_set and st in _MISSING_SOURCE_STATUSES:
                    missing_by_date.setdefault(td_v, []).append(
                        {
                            "wave_code": wc,
                            "source_name": src,
                            "status": st,
                        }
                    )
                    missing_total += 1

    # 扫描历史区间内未登记预期源
    if min_w1_date is not None and min_w1_date <= hist_end:
        covered_dates = _slice_open(min_w1_date, hist_end)
        if covered_dates:
            expected_pairs = build_expected_wave_source_pairs(
                include_extended_waves=include_extended_waves,
                fetcher=fetcher,
                fin_fetcher=fin_fetcher,
            )
            for td in covered_dates:
                for w_code, src_name in expected_pairs:
                    if (td, w_code, src_name) not in existing_keys:
                        missing_by_date.setdefault(td, []).append(
                            {
                                "wave_code": w_code,
                                "source_name": src_name,
                                "status": "PENDING",
                            }
                        )
                        missing_total += 1

    crosses_year = any(d.year != active.latest_trade_date.year for d in new_dates)
    return {
        "_snapshot_seq": active.snapshot_seq,
        "_schema_contract_version": active.schema_contract_version,
        "initialized": True,
        "can_run": bool(new_dates or missing_by_date),
        "latest_trade_date": active.latest_trade_date.isoformat(),
        "target_end_date": target_end_date.isoformat(),
        "new_dates": [d.isoformat() for d in new_dates],
        "new_date_count": len(new_dates),
        "crosses_year_boundary": crosses_year,
        "missing_source_dates": [
            {
                "trade_date": d.isoformat(),
                "sources": sorted(
                    srcs, key=lambda s: (s["wave_code"], s["source_name"])
                ),
            }
            for d, srcs in sorted(missing_by_date.items())
        ],
        "missing_source_count": missing_total,
        "skipped_ready_sources_count": skipped_ready,
        "waves_covered": list(ALL_TRACKED_WAVE_CODES),
        "summary": (
            f"预计补齐 {len(new_dates)} 个断档新日"
            f"{'（含跨年）' if crosses_year else ''}、"
            f"{len(missing_by_date)} 个历史单源缺口日（共 {missing_total} 项），"
            f"自动跳过 {skipped_ready} 项已就绪源"
        ),
    }


__all__ = [
    "build_daily_catchup_plan",
    "build_expected_wave_source_pairs",
    "load_sse_open_dates_cached",
]
