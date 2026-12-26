"""Tushare Pro V2 只读日更与补缺计划预览模块（闭合 R2-P2-23，并保持 wave_orchestrator 模块精简）。"""

from __future__ import annotations

import threading
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    BLOCK_DISCOUNT_WINDOW_DAYS,
    INST_NET_BUY_LOOKBACK_SESSIONS,
    SCORE_FLOW_20D_WINDOW,
)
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

        # 单趟扫描 wave_source_status 同时聚合 min_w1_date、skipped_ready、missing_rows、pending_publish 与 existing_keys
        min_w1_date: date | None = None
        skipped_ready = 0
        missing_by_date: dict[date, list[dict[str, str]]] = {}
        missing_total = 0
        pending_publish_by_date: dict[date, list[dict[str, str]]] = {}
        pending_publish_total = 0
        existing_keys: set[tuple[date, str, str]] = set()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT trade_date, wave_code, source_name, status, pending_publish
                FROM stock.wave_source_status
                WHERE trade_date <= %s
                """,
                (target_end_date,),
            )
            for row in cur.fetchall():
                td_v = row[0]
                wc = str(row[1])
                src = str(row[2])
                st = str(row[3])
                is_pending_pub = bool(row[4]) if len(row) > 4 else False
                if wc == "W1" and (min_w1_date is None or td_v < min_w1_date):
                    min_w1_date = td_v
                if td_v <= hist_end:
                    existing_keys.add((td_v, wc, src))
                if st in ("READY", "LEGALLY_EMPTY"):
                    if is_pending_pub and wc in tracked_set:
                        pending_publish_by_date.setdefault(td_v, []).append(
                            {
                                "wave_code": wc,
                                "source_name": src,
                                "status": st,
                            }
                        )
                        pending_publish_total += 1
                    else:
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
        "can_run": bool(new_dates or missing_by_date or pending_publish_by_date),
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
        "pending_publish_dates": [
            {
                "trade_date": d.isoformat(),
                "sources": sorted(
                    srcs, key=lambda s: (s["wave_code"], s["source_name"])
                ),
            }
            for d, srcs in sorted(pending_publish_by_date.items())
        ],
        "pending_publish_count": pending_publish_total,
        "skipped_ready_sources_count": skipped_ready,
        "waves_covered": list(ALL_TRACKED_WAVE_CODES),
        "summary": (
            f"预计补齐 {len(new_dates)} 个断档新日"
            f"{'（含跨年）' if crosses_year else ''}、"
            f"{len(missing_by_date)} 个历史单源缺口日（共 {missing_total} 项）"
            + (
                f"、补发 {len(pending_publish_by_date)} 个已采待发布日（共 {pending_publish_total} 项）"
                if pending_publish_total > 0
                else ""
            )
            + f"，自动跳过 {skipped_ready} 项已发布就绪源"
        ),
    }


@dataclass(frozen=True)
class BackfillPropagationPlan:
    """单源补缺滚动窗口传播计划（TDD §5.2，闭合 P1-37a / AUDIT-P0-09）。"""

    w1_core_recompute_dates: tuple[date, ...]
    m4_score_recompute_dates: tuple[date, ...]
    rebuild_thermometer_full: bool
    pending_watch_pool_repair_range: tuple[date, date] | None


_W1_PROPAGATE_SOURCES: frozenset[str] = frozenset(
    {
        "daily",
        "adj_factor",
        "daily_basic",
        "stk_limit",
        "suspend_d",
        "sw_members",
        "sw_industry_members",
        "index_daily",
    }
)
_W4_PROPAGATE_SOURCES: frozenset[str] = frozenset(
    {
        "income",
        "balancesheet",
        "cashflow",
        "fina_indicator",
        "forecast",
        "express",
        "dividend",
        "stk_holdernumber",
        "stk_holdertrade",
        "pledge_stat",
        "repurchase",
        "top10_floatholders",
    }
)
_THERMO_PROPAGATE_SOURCES: frozenset[str] = frozenset(
    {
        "daily",
        "adj_factor",
        "stk_limit",
        "suspend_d",
        "index_daily",
        "moneyflow_hsgt",
        "margin",
        "margin_detail",
    }
)


def expand_backfill_propagation_dates(
    *,
    missing_sources_by_date: dict[date, set[str]],
    new_dates: list[date],
    open_dates: list[date],
    as_of_date: date,
) -> BackfillPropagationPlan:
    """按 TDD §5.2 单源补缺规则精确展开受影响的最小滚动重算日期集合。

    传播契约：
    - 补 D 日 W1 核心源（daily/adj_factor/daily_basic/stk_limit/suspend_d/sw_members/index_daily）-> [D, as_of_date]；
    - 补 D 日 moneyflow -> [D, D + 19 个官方会话]（覆盖 5/20 日滚动资金比）；
    - 补 D 日 top_list / top_inst -> [D, D + 4 个官方会话]（覆盖 5 日机构净买正向）；
    - 补 D 日 margin / margin_detail -> 个股重算 D 日 + `rebuild_thermometer_full = True`（全历史重算温度计）；
    - 补 D 日 block_trade -> [D, D + 30 自然日] 内官方会话；
    - 补财报/公告/筹码源 -> [D, as_of_date]；
    - 观察池物理隔离红线：若存在早于 `as_of_date` 的历史补缺，记录 `pending_watch_pool_repair_range`，
      严禁自动静默覆写历史 `watch_daily_track`。
    """
    ordered_open = sorted(d for d in set(open_dates) if d <= as_of_date)
    pos_map = {d: i for i, d in enumerate(ordered_open)}

    w1_dates: set[date] = {d for d in new_dates if d <= as_of_date}
    m4_dates: set[date] = set(w1_dates)
    rebuild_thermo = bool(w1_dates)
    hist_touched: list[date] = []

    def _open_slice_from(start_d: date, max_sessions: int | None = None) -> list[date]:
        if start_d in pos_map:
            i0 = pos_map[start_d]
        else:
            i0 = 0
            while i0 < len(ordered_open) and ordered_open[i0] < start_d:
                i0 += 1
        if max_sessions is None:
            return ordered_open[i0:]
        return ordered_open[i0 : i0 + max_sessions]

    for d_miss, srcs in missing_sources_by_date.items():
        if d_miss > as_of_date or not srcs:
            continue
        if d_miss < as_of_date:
            hist_touched.append(d_miss)
        if srcs & _THERMO_PROPAGATE_SOURCES:
            rebuild_thermo = True

        if srcs & _W1_PROPAGATE_SOURCES:
            span = _open_slice_from(d_miss, None)
            w1_dates.update(span)
            m4_dates.update(span)

        if "moneyflow" in srcs:
            m4_dates.update(_open_slice_from(d_miss, SCORE_FLOW_20D_WINDOW))

        if srcs & {"top_list", "top_inst"}:
            m4_dates.update(_open_slice_from(d_miss, INST_NET_BUY_LOOKBACK_SESSIONS))

        if srcs & {"margin", "margin_detail"}:
            if d_miss in pos_map or d_miss <= as_of_date:
                m4_dates.add(d_miss)

        if "block_trade" in srcs:
            end_cal = min(
                as_of_date, d_miss + timedelta(days=BLOCK_DISCOUNT_WINDOW_DAYS)
            )
            m4_dates.update(d for d in ordered_open if d_miss <= d <= end_cal)

        if srcs & _W4_PROPAGATE_SOURCES:
            m4_dates.update(_open_slice_from(d_miss, None))

        if "moneyflow_hsgt" in srcs:
            rebuild_thermo = True
            if d_miss in pos_map or d_miss <= as_of_date:
                m4_dates.add(d_miss)

    # R3-P0-06c：待纠错队列完整涵盖因补缺向后滚动重算的全部历史交易日（排除当日 as_of_date）
    repair_hist_dates = sorted(d for d in (w1_dates | m4_dates) if d < as_of_date)
    if not repair_hist_dates and hist_touched:
        repair_hist_dates = sorted(hist_touched)
    repair_range: tuple[date, date] | None = (
        (repair_hist_dates[0], repair_hist_dates[-1]) if repair_hist_dates else None
    )

    return BackfillPropagationPlan(
        w1_core_recompute_dates=tuple(sorted(w1_dates)),
        m4_score_recompute_dates=tuple(sorted(m4_dates)),
        rebuild_thermometer_full=rebuild_thermo,
        pending_watch_pool_repair_range=repair_range,
    )


def build_w4_change_recovery_plan(
    *,
    parent_snap_dir: Path,
    compute_end_date: date,
    run_stock_inc: bool,
    include_extended_waves: bool,
    missing_by_date: dict[date, set[str]],
    resolved_missing_by_date: dict[date, set[str]],
    pending_publish_keys_pre: set[tuple[date, str, str]],
    resolved_missing_keys: set[tuple[date, str, str]],
    still_missing_keys: set[tuple[date, str, str]],
    still_missing_no_wc_by_date: dict[date, set[str]],
    w4_ann_changed_by_src: dict[str, set[str]],
    w4_ann_nonempty_dates_by_src: dict[str, set[date]],
    w4_ann_empty_windows_with_td: list[tuple[date, str, date, date]],
    stock_inc_changed_by_dom: dict[str, set[str]],
    stock_inc_changed_syms: set[str],
    w4_source_to_detail_table: dict[str, str],
    w4_detail_table_date_col: dict[str, str],
    scan_parquet_fn: Any,
) -> tuple[
    dict[str, set[str] | None] | None,
    dict[str, set[date]],
    dict[str, set[date]],
]:
    """按 (交易日, 波段, 来源) 生成 W4 明细增量/全量重投影计划及实际覆盖日期集合（P0-01）。

    严禁按源名跨日遮蔽：同一源在 E 日失败不得阻断 D 日跨重启待发布撤回的恢复重投影。
    """

    def _is_missing(td_k: date, wc_k: str, src_k: str) -> bool:
        return (td_k, wc_k, src_k) in still_missing_keys or (
            src_k in still_missing_no_wc_by_date.get(td_k, set())
        )

    pending_w4_pre_ready_keys: set[tuple[date, str, str]] = {
        (td_k, wc_k, src_k)
        for (td_k, wc_k, src_k) in pending_publish_keys_pre
        if wc_k == "W4"
        and src_k in _W4_PROPAGATE_SOURCES
        and td_k <= compute_end_date
        and not _is_missing(td_k, wc_k, src_k)
    }
    resolved_w4_ready_keys: set[tuple[date, str, str]] = {
        (td_k, wc_k, src_k)
        for (td_k, wc_k, src_k) in resolved_missing_keys
        if wc_k == "W4"
        and src_k in _W4_PROPAGATE_SOURCES
        and td_k <= compute_end_date
        and not _is_missing(td_k, wc_k, src_k)
    }
    has_w4_backfill_miss = bool(
        pending_w4_pre_ready_keys or resolved_w4_ready_keys
    ) or any(
        bool(srcs & _W4_PROPAGATE_SOURCES)
        for srcs in (
            list(missing_by_date.values()) + list(resolved_missing_by_date.values())
        )
    )
    w4_partial_covered_dates_by_src: dict[str, set[date]] = {}
    w4_verified_empty_dates_by_src: dict[str, set[date]] = {}
    if not (run_stock_inc or include_extended_waves or has_w4_backfill_miss):
        return None, w4_partial_covered_dates_by_src, w4_verified_empty_dates_by_src

    changed_w4_by_table: dict[str, set[str] | None] = {}

    def _add_table_syms(tbl_name: str, syms: set[str]) -> None:
        if not syms:
            return
        cur_v = changed_w4_by_table.get(tbl_name)
        if cur_v is None and tbl_name in changed_w4_by_table:
            return
        if cur_v is None:
            changed_w4_by_table[tbl_name] = set(syms)
        else:
            cur_v.update(syms)

    for src_k, syms_v in w4_ann_changed_by_src.items():
        tbl_k = w4_source_to_detail_table.get(src_k)
        if tbl_k and syms_v:
            _add_table_syms(tbl_k, syms_v)
    for src_k, td_set in w4_ann_nonempty_dates_by_src.items():
        for td_c in td_set:
            if td_c <= compute_end_date and not _is_missing(td_c, "W4", src_k):
                w4_partial_covered_dates_by_src.setdefault(src_k, set()).add(td_c)
    for dom_k, syms_v in stock_inc_changed_by_dom.items():
        tbl_k = w4_source_to_detail_table.get(dom_k)
        if tbl_k and syms_v:
            _add_table_syms(tbl_k, syms_v)

    # 公告域合法空（含上游撤回）：回查父快照在该自然日窗口是否存在残留旧公告，精准纳入重算清除
    for td_e, src_k, w_start, w_end in w4_ann_empty_windows_with_td:
        if td_e > compute_end_date or _is_missing(td_e, "W4", src_k):
            continue
        tbl_k = w4_source_to_detail_table.get(src_k)
        if not tbl_k:
            continue
        if not parent_snap_dir.is_dir():
            w4_verified_empty_dates_by_src.setdefault(src_k, set()).add(td_e)
            continue
        dcol_k = w4_detail_table_date_col.get(tbl_k, "ann_date")
        p_files: list[Path] = []
        p_dir = parent_snap_dir / tbl_k
        p_single = parent_snap_dir / f"{tbl_k}.parquet"
        if p_dir.is_dir():
            p_files = sorted(p_dir.glob("year=*/part.parquet"))
            if not p_files and (p_dir / "part.parquet").is_file():
                p_files = [p_dir / "part.parquet"]
        elif p_single.is_file():
            p_files = [p_single]
        if not p_files:
            w4_verified_empty_dates_by_src.setdefault(src_k, set()).add(td_e)
            continue
        try:
            p_lf = scan_parquet_fn(p_files, columns=["ts_code", dcol_k])
            if p_lf is not None:
                d_expr = pl.col(dcol_k).cast(pl.Date, strict=False)
                stale_syms = {
                    str(c)
                    for c in p_lf.filter(
                        d_expr.is_not_null() & (d_expr >= w_start) & (d_expr <= w_end)
                    )
                    .select(pl.col("ts_code").cast(pl.String))
                    .unique()
                    .collect()["ts_code"]
                    .drop_nulls()
                    .to_list()
                    if str(c).strip()
                }
                if stale_syms:
                    _add_table_syms(tbl_k, stale_syms)
                    w4_partial_covered_dates_by_src.setdefault(src_k, set()).add(td_e)
                elif w4_ann_changed_by_src.get(src_k):
                    w4_partial_covered_dates_by_src.setdefault(src_k, set()).add(td_e)
                else:
                    w4_verified_empty_dates_by_src.setdefault(src_k, set()).add(td_e)
            else:
                changed_w4_by_table[tbl_k] = None
        except Exception:
            changed_w4_by_table[tbl_k] = None

    # 跨重启待发布 W4 键与已解决历史补缺键按 (td, W4, src) 独立恢复，绝不被同源他日失败遮蔽
    for td_k, wc_k, src_k in sorted(pending_w4_pre_ready_keys | resolved_w4_ready_keys):
        tbl_k = w4_source_to_detail_table.get(src_k)
        if not tbl_k:
            continue
        is_cross_restart_pending = (td_k, wc_k, src_k) in pending_w4_pre_ready_keys
        covered_this_run = td_k in w4_partial_covered_dates_by_src.get(
            src_k, set()
        ) or td_k in w4_verified_empty_dates_by_src.get(src_k, set())
        if is_cross_restart_pending or not covered_this_run:
            changed_w4_by_table[tbl_k] = None

    if (
        not stock_inc_changed_by_dom
        and stock_inc_changed_syms
        and not w4_ann_changed_by_src
    ):
        for tbl_k in (
            "symbol_details/fundamentals_pit",
            "symbol_details/pledge",
            "symbol_details/top10",
        ):
            _add_table_syms(tbl_k, stock_inc_changed_syms)

    return (
        changed_w4_by_table,
        w4_partial_covered_dates_by_src,
        w4_verified_empty_dates_by_src,
    )


def filter_published_source_keys_by_coverage(
    candidate_keys: set[tuple[date, str, str]],
    *,
    catchup_payloads: dict[str, pl.DataFrame],
    sparse_clear_ranges: dict[str, list[date]],
    full_replace_allow_empty_tables: list[str] | set[str],
    published_w1_dates: set[date],
    published_m4_dates: set[date],
    still_missing_by_date: dict[date, set[str]],
    w4_source_to_detail_table: dict[str, str],
    still_missing_keys: set[tuple[date, str, str]] | None = None,
    w4_detail_modes: dict[str, str] | None = None,
    w4_partial_covered_dates_by_source: dict[str, set[date]] | None = None,
    w4_verified_empty_dates_by_source: dict[str, set[date]] | None = None,
) -> set[tuple[date, str, str]]:
    """按本次实际随快照发布的表载荷、明细覆盖/撤回范围与 (交易日, 波段, 来源) 失败集过滤可核销键（P0-01 杜绝未发先核销）。"""
    allow_empty_set = set(full_replace_allow_empty_tables)
    sparse_sets = {k: set(v) for k, v in sparse_clear_ranges.items()}
    payload_keys = set(catchup_payloads)
    has_cs = "daily_cross_section" in payload_keys
    has_pf = "price_features_by_sym" in payload_keys
    has_thermo = "market_thermometer" in payload_keys
    dim_table_by_src = {
        "sw_industry_members": "dims/sw_industry_members",
        "sw_industry_classify": "dims/sw_industry_classify",
        "stock_basic": "dims/stock_basic",
        "namechange": "dims/namechange",
        "trade_cal": "dims/trade_cal",
        "hk_tradecal": "dims/trade_cal",
    }

    verified: set[tuple[date, str, str]] = set()
    for td_k, wc_k, src_k in candidate_keys:
        if still_missing_keys is not None and (td_k, wc_k, src_k) in still_missing_keys:
            continue
        if src_k in still_missing_by_date.get(td_k, set()):
            continue
        if wc_k == "W0_PREOPEN":
            dim_tbl = dim_table_by_src.get(src_k)
            if dim_tbl and dim_tbl in payload_keys:
                verified.add((td_k, wc_k, src_k))
            continue
        if wc_k in {"W0_EOD_VERIFY", "W1"}:
            if src_k in {
                "daily",
                "adj_factor",
                "daily_basic",
                "stk_limit",
                "suspend_d",
            }:
                if has_pf and has_cs and td_k in published_w1_dates:
                    verified.add((td_k, wc_k, src_k))
            elif src_k == "index_daily":
                if td_k in published_m4_dates and bool(
                    {"sector_daily_metrics", "market_thermometer", "dims/index_daily"}
                    & payload_keys
                ):
                    verified.add((td_k, wc_k, src_k))
            elif src_k == "tdx_gn_members":
                if "tdx_gn_today_only" in payload_keys:
                    verified.add((td_k, wc_k, src_k))
            continue
        if wc_k == "W2":
            if src_k == "moneyflow":
                if (
                    has_cs
                    and td_k in published_m4_dates
                    and td_k
                    in sparse_sets.get("symbol_details/moneyflow_margin", set())
                ):
                    verified.add((td_k, wc_k, src_k))
            elif src_k == "moneyflow_hsgt":
                if has_thermo and td_k in published_m4_dates:
                    verified.add((td_k, wc_k, src_k))
            elif src_k in {"top_list", "top_inst"}:
                if (
                    has_cs
                    and td_k in published_m4_dates
                    and td_k in sparse_sets.get("symbol_details/top_list_inst", set())
                ):
                    verified.add((td_k, wc_k, src_k))
            elif src_k == "block_trade":
                if (
                    has_cs
                    and td_k in published_m4_dates
                    and td_k in sparse_sets.get("symbol_details/block_trade", set())
                ):
                    verified.add((td_k, wc_k, src_k))
            continue
        if wc_k == "W3":
            if src_k == "margin":
                if has_thermo and td_k in published_m4_dates:
                    verified.add((td_k, wc_k, src_k))
            elif src_k == "margin_detail":
                if (
                    has_cs
                    and td_k in published_m4_dates
                    and td_k
                    in sparse_sets.get("symbol_details/moneyflow_margin", set())
                ):
                    verified.add((td_k, wc_k, src_k))
            continue
        if wc_k == "W4":
            tbl_k = w4_source_to_detail_table.get(src_k)
            if tbl_k is not None:
                if not (has_cs and td_k in published_m4_dates):
                    continue
                in_payload = tbl_k in payload_keys and (
                    not catchup_payloads[tbl_k].is_empty() or tbl_k in allow_empty_set
                )
                if w4_detail_modes is not None:
                    mode = w4_detail_modes.get(tbl_k, "skip")
                    if mode == "full":
                        if in_payload:
                            verified.add((td_k, wc_k, src_k))
                    elif mode == "partial":
                        covered_dates = (
                            w4_partial_covered_dates_by_source.get(src_k, set())
                            if w4_partial_covered_dates_by_source is not None
                            else set()
                        )
                        verified_empty = (
                            w4_verified_empty_dates_by_source.get(src_k, set())
                            if w4_verified_empty_dates_by_source is not None
                            else set()
                        )
                        if (in_payload and td_k in covered_dates) or (
                            td_k in verified_empty
                        ):
                            verified.add((td_k, wc_k, src_k))
                    else:
                        verified_empty = (
                            w4_verified_empty_dates_by_source.get(src_k, set())
                            if w4_verified_empty_dates_by_source is not None
                            else set()
                        )
                        if td_k in verified_empty:
                            verified.add((td_k, wc_k, src_k))
                elif in_payload:
                    verified.add((td_k, wc_k, src_k))
            elif has_cs and td_k in published_m4_dates:
                verified.add((td_k, wc_k, src_k))
    return verified


__all__ = [
    "BackfillPropagationPlan",
    "_THERMO_PROPAGATE_SOURCES",
    "_W1_PROPAGATE_SOURCES",
    "_W4_PROPAGATE_SOURCES",
    "build_daily_catchup_plan",
    "build_expected_wave_source_pairs",
    "build_w4_change_recovery_plan",
    "expand_backfill_propagation_dates",
    "filter_published_source_keys_by_coverage",
    "load_sse_open_dates_cached",
]
