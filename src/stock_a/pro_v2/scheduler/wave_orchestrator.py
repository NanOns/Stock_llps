"""Tushare Pro V2 最小初始化路径、W0/W1 采集骨架、断档补日与单源缺日自动补齐协调器。

合同依据（TDD §5 + 工作项 09）：
- W0/W1 顺序防死锁：先取 daily，再执行 W0_EOD_VERIFY 裁决盘中停复牌（daily vol>0 优先），
  再拉 adj_factor / daily_basic，绝不拿停牌日统一从 adj_factor 期望池扣减；
- 诚实波段水印：逐源写入 stock.wave_source_status；任一核心来源缺失或异常时，
  W1 标 PARTIAL / WAIT_SOURCE_READY，严禁虚标 READY；
- 断档补日与单源缺日补齐：自动扫描 active_snapshot.latest_trade_date 之后的缺失交易日
  （含跨年/长假）及 wave_source_status 历史缺口日，仅定向补拉缺失源，无缺口来源不重复拉取；
- 全程在 PG 发布顾问锁保护下原子合并 raw/、重算受影响日期并原子发布不可变快照。
"""

from __future__ import annotations

import threading
import time
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.client.tushare_market_fetcher import (
    TushareMarketFetcher,
    TushareProClient,
    build_security_alias_map_df,
    normalize_ts_code,
)
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.lake.schemas import CURRENT_SCHEMA_CONTRACT_VERSION
from stock_a.pro_v2.lake.snapshot_manager import SnapshotManager
from stock_a.pro_v2.scheduler.catchup_planner import (
    BackfillPropagationPlan,
    _THERMO_PROPAGATE_SOURCES,
    _W1_PROPAGATE_SOURCES,
    _W4_PROPAGATE_SOURCES,
    build_daily_catchup_plan,
    expand_backfill_propagation_dates,
    load_sse_open_dates_cached,
)
from stock_a.pro_v2.scheduler.pg_state import (
    PRO_V2_PUBLISH_LOCK_KEY,
    connect_v2,
    create_job_run,
    finish_job_run,
    get_active_snapshot,
    list_job_runs,
    list_missing_wave_sources,
    list_pending_publish_wave_sources,
    mark_wave_sources_published,
    publish_lock_guard,
    record_watch_pool_pending_repair,
    upsert_wave_source_status,
)
from stock_a.pro_v2.scheduler.w0_w1_fetcher import (
    W0_W1_ALL_CORE_SOURCES,
    W1_CORE_SOURCES,
)

# 延迟绑定重型计算引擎（Numba/LLVM），消除只读 API / jobs/plan 启动时的冷导入开销（闭合 R2-P2-23），
# 同时通过 PEP 562 __getattr__ 100% 兼容外部模块属性访问与 monkeypatch.setattr 拦截。
_LAZY_COMPUTE_EXPORTS: dict[str, tuple[str, str]] = {
    "build_daily_cross_section": (
        "stock_a.pro_v2.compute.core_profile",
        "build_daily_cross_section",
    ),
    "build_price_panel": (
        "stock_a.pro_v2.compute.price_features",
        "build_price_panel",
    ),
    "compute_price_features_incremental": (
        "stock_a.pro_v2.compute.price_features",
        "compute_price_features_incremental",
    ),
    "compute_price_features_panel": (
        "stock_a.pro_v2.compute.price_features",
        "compute_price_features_panel",
    ),
    "compute_valuation_pct5y_df": (
        "stock_a.pro_v2.compute.rolling_percentiles",
        "compute_valuation_pct5y_df",
    ),
}


def __getattr__(name: str) -> Any:
    if name in _LAZY_COMPUTE_EXPORTS:
        mod_name, attr_name = _LAZY_COMPUTE_EXPORTS[name]
        import importlib

        val = getattr(importlib.import_module(mod_name), attr_name)
        globals()[name] = val
        return val
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _resolve_compute_fn(name: str) -> Any:
    existing = globals().get(name)
    if existing is not None:
        return existing
    return __getattr__(name)


def _extend_base_panel_for_long_suspended_symbols(
    base_panel: pl.DataFrame,
    *,
    raw_root: Path,
    parent_snap_dir: Path | None,
    cal_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    price_warmup_start: date,
    earliest_dirty: date,
    min_actual_bars: int = 250,
) -> tuple[pl.DataFrame, dict[str, int]]:
    """三类窗口真增量前态补齐（TDD §5.2，闭合 P0-02）：

    对在 `[price_warmup_start, earliest_dirty)` 内有效 `ACTUAL` 根数不足 `min_actual_bars` (250)
    且在 `price_warmup_start` 前已上市的长停牌/复牌股，定向从父快照 `price_features_by_sym`
    （或回退 `raw/daily+adj_factor+suspend_d`）补齐其前序连续基础面板，直至凑满 250 根 `ACTUAL`
    或遇上市首日，确保无论停牌 150 天还是 600 天复牌，`MA250 / ATR20 / pos60 / amount_ma20`
    与全量重算 100% 逐比特等价。
    返回 `(extended_base_panel, sym_missing_offsets_override)`。
    """
    if base_panel.is_empty():
        return base_panel, {}

    bp = base_panel.with_columns(pl.col("ts_code").cast(pl.String))
    dirty_syms_df = (
        bp.filter(pl.col("trade_date") >= earliest_dirty).select("ts_code").unique()
    )
    if dirty_syms_df.is_empty():
        return base_panel, {}

    pre_actual = (
        bp.filter(
            (pl.col("trade_date") < earliest_dirty)
            & (pl.col("bar_state").cast(pl.String) == "ACTUAL")
        )
        .group_by("ts_code")
        .agg(pl.len().alias("_act_n"))
    )
    cand = (
        dirty_syms_df.join(pre_actual, on="ts_code", how="left")
        .with_columns(pl.col("_act_n").fill_null(0))
        .filter(pl.col("_act_n") < min_actual_bars)
    )
    if cand.is_empty():
        return base_panel, {}

    if not stock_basic_df.is_empty() and "list_date" in stock_basic_df.columns:
        sb_sub = stock_basic_df.select(
            [pl.col("ts_code").cast(pl.String), pl.col("list_date").cast(pl.Date)]
        ).unique(subset=["ts_code"], keep="last")
        cand = cand.join(sb_sub, on="ts_code", how="left").filter(
            pl.col("list_date").is_null() | (pl.col("list_date") < price_warmup_start)
        )
    if cand.is_empty():
        return base_panel, {}

    need_map: dict[str, int] = {
        str(sym): max(0, int(min_actual_bars) - int(cnt))
        for sym, cnt in cand.select(["ts_code", "_act_n"]).iter_rows()
    }
    need_syms = sorted(need_map.keys())
    base_cols = [
        "ts_code",
        "trade_date",
        "bar_state",
        "is_intraday_suspend",
        "missing_cumsum",
        "adj_factor",
        "raw_open",
        "raw_high",
        "raw_low",
        "raw_close",
        "raw_pre_close",
        "raw_vol",
        "raw_amount",
        "hfq_open",
        "hfq_high",
        "hfq_low",
        "hfq_close",
    ]

    hist_df: pl.DataFrame | None = None
    prev_pf_root = (
        parent_snap_dir / "price_features_by_sym"
        if parent_snap_dir is not None
        else None
    )
    if prev_pf_root is not None and prev_pf_root.is_dir():
        pf_files = sorted(prev_pf_root.glob("year=*/part.parquet"))
        if pf_files:
            lf = _scan_parquet_relaxed(pf_files, columns=base_cols)
            if lf is not None:
                hist_df = lf.filter(
                    pl.col("ts_code").cast(pl.String).is_in(need_syms)
                    & (pl.col("trade_date") < price_warmup_start)
                ).collect()

    found_syms: set[str] = set()
    if hist_df is not None and not hist_df.is_empty():
        found_syms = set(
            hist_df.select(pl.col("ts_code").cast(pl.String))
            .unique()["ts_code"]
            .to_list()
        )
    missing_syms = [s for s in need_syms if s not in found_syms]

    if missing_syms:
        # 对父快照缺失历史的长停牌标的按股回退从 raw/ 精准补建前序基础面板
        daily_old = _read_raw_yearly(
            raw_root, "daily", end_date=price_warmup_start - timedelta(days=1)
        )
        if not daily_old.is_empty():
            daily_old = daily_old.filter(
                pl.col("ts_code").cast(pl.String).is_in(missing_syms)
            )
        if not daily_old.is_empty():
            adj_old = _read_raw_yearly(
                raw_root, "adj_factor", end_date=price_warmup_start - timedelta(days=1)
            )
            if not adj_old.is_empty():
                adj_old = adj_old.filter(
                    pl.col("ts_code").cast(pl.String).is_in(missing_syms)
                )
            susp_old = _read_raw_yearly(
                raw_root, "suspend_d", end_date=price_warmup_start - timedelta(days=1)
            )
            if not susp_old.is_empty():
                susp_old = susp_old.filter(
                    pl.col("ts_code").cast(pl.String).is_in(missing_syms)
                )
            min_d = daily_old["trade_date"].min()
            if isinstance(min_d, date):
                raw_hist_df = _resolve_compute_fn("build_price_panel")(
                    trade_cal_df=cal_df,
                    stock_basic_df=stock_basic_df,
                    daily_df=daily_old,
                    adj_factor_df=adj_old,
                    suspend_d_df=susp_old,
                    start_date=min_d,
                    end_date=price_warmup_start - timedelta(days=1),
                    ts_codes=missing_syms,
                )
                if not raw_hist_df.is_empty():
                    if hist_df is None or hist_df.is_empty():
                        hist_df = raw_hist_df
                    else:
                        hist_df = pl.concat(
                            [hist_df, raw_hist_df], how="diagonal_relaxed"
                        )

    if hist_df is None or hist_df.is_empty():
        return base_panel, {}

    hist_df = hist_df.with_columns(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("bar_state").cast(pl.String),
        ]
    ).sort(["ts_code", "trade_date"])

    extra_parts: list[pl.DataFrame] = []
    offset_overrides: dict[str, int] = {}
    for sym in need_syms:
        sub = hist_df.filter(pl.col("ts_code") == sym)
        if sub.is_empty():
            continue
        req_n = need_map[sym]
        act_dates = sub.filter(pl.col("bar_state") == "ACTUAL")["trade_date"].to_list()
        if not act_dates:
            continue
        cutoff_d = act_dates[-req_n] if len(act_dates) >= req_n else act_dates[0]
        kept = sub.filter(pl.col("trade_date") >= cutoff_d)
        earlier = sub.filter(pl.col("trade_date") < cutoff_d)
        if not earlier.is_empty() and "missing_cumsum" in earlier.columns:
            last_mc = earlier["missing_cumsum"][-1]
            offset_overrides[sym] = int(last_mc) if last_mc is not None else 0
        else:
            offset_overrides[sym] = 0
        if not kept.is_empty():
            extra_parts.append(kept.select([c for c in base_cols if c in kept.columns]))

    if not extra_parts:
        return base_panel, {}

    extra_all = pl.concat(extra_parts, how="vertical_relaxed")
    combined = (
        pl.concat(
            [
                extra_all.select([c for c in bp.columns if c in extra_all.columns]),
                bp.with_columns(pl.col("bar_state").cast(pl.String)),
            ],
            how="diagonal_relaxed",
        )
        .unique(subset=["ts_code", "trade_date"], keep="last")
        .sort(["ts_code", "trade_date"])
    )
    return combined, offset_overrides


@dataclass(frozen=True)
class OrchestratorRunResult:
    """初始化或日更补齐任务的执行结果摘要。"""

    job_run_id: int
    job_kind: str
    status: str
    processed_dates: tuple[date, ...]
    snapshot_seq: int | None
    snapshot_dir: str | None
    missing_sources: tuple[dict[str, Any], ...]
    elapsed_ms: int
    summary: str
    quality_gate: dict[str, Any] | None = None
    pending_watch_pool_repair_range: tuple[date, date] | None = None


def _read_raw_single(raw_root: Path, filename: str) -> pl.DataFrame:
    path = raw_root / filename
    if not path.is_file():
        return pl.DataFrame()
    return pl.read_parquet(path)


def _read_raw_yearly(
    raw_root: Path,
    domain: str,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    columns: Sequence[str] | None = None,
) -> pl.DataFrame:
    dom_dir = raw_root / domain
    if not dom_dir.is_dir():
        return pl.DataFrame()
    files = sorted(dom_dir.glob("year=*/part.parquet"))
    if not files:
        return pl.DataFrame()
    selected_files: list[Path] = []
    for f in files:
        y_name = f.parent.name
        if y_name.startswith("year=") and y_name[5:].isdigit():
            yv = int(y_name[5:])
            if start_date is not None and yv < start_date.year:
                continue
            if end_date is not None and yv > end_date.year:
                continue
        selected_files.append(f)
    if not selected_files:
        return pl.DataFrame()
    if columns is not None:
        lf = _scan_parquet_relaxed(selected_files, columns=list(columns))
        if lf is None:
            return pl.DataFrame()
        schema_names = set(lf.collect_schema().names())
        if "trade_date" in schema_names:
            if start_date is not None:
                lf = lf.filter(pl.col("trade_date") >= start_date)
            if end_date is not None:
                lf = lf.filter(pl.col("trade_date") <= end_date)
        return lf.collect()
    frames = [pl.read_parquet(f) for f in selected_files]
    non_empty = [df for df in frames if not df.is_empty()]
    if not non_empty:
        return pl.DataFrame()
    combined = pl.concat(non_empty, how="diagonal_relaxed")
    if "trade_date" in combined.columns:
        if start_date is not None:
            combined = combined.filter(pl.col("trade_date") >= start_date)
        if end_date is not None:
            combined = combined.filter(pl.col("trade_date") <= end_date)
    return combined


def _scan_parquet_relaxed(
    files: list[Path],
    *,
    columns: tuple[str, ...] | list[str] | None = None,
) -> pl.LazyFrame | None:
    """跨年异构分区安全懒加载：逐文件投影并用 diagonal_relaxed 合并，杜绝旧年份缺新列触发 SchemaError。"""
    lfs: list[pl.LazyFrame] = []
    for p in files:
        lf = pl.scan_parquet(str(p))
        if columns is not None:
            present = set(lf.collect_schema().names())
            keep = [c for c in columns if c in present]
            if not keep:
                continue
            lf = lf.select(keep)
        lfs.append(lf)
    if not lfs:
        return None
    if len(lfs) == 1:
        return lfs[0]
    return pl.concat(lfs, how="diagonal_relaxed")


class WaveOrchestrator:
    """V2 初始化、W0/W1 采集与一键断档/单源补齐调度器。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        dsn: str | None = None,
        fetcher: Any | None = None,
        fin_fetcher: Any | None = None,
    ) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        self.dsn = dsn
        self._fetcher = fetcher
        self._fin_fetcher = fin_fetcher
        self._custom_fetcher_supplied = fetcher is not None
        self.snapshot_manager = SnapshotManager(self.config)
        self._bg_lock = threading.Lock()
        self._bg_thread: threading.Thread | None = None
        self._cancel_event = threading.Event()
        self._last_async_error: str | None = None

    def _get_fetcher(self) -> Any:
        if self._fetcher is None:
            self._fetcher = TushareMarketFetcher(TushareProClient(config=self.config))
        return self._fetcher

    def _get_fin_fetcher(self) -> Any | None:
        if self._fin_fetcher is not None:
            return self._fin_fetcher
        if self._custom_fetcher_supplied:
            return None
        from stock_a.pro_v2.client.tushare_fin_chip_fetcher import (
            TushareFinChipFetcher,
        )

        client = getattr(self._get_fetcher(), "client", None) or TushareProClient(
            config=self.config
        )
        self._fin_fetcher = TushareFinChipFetcher(client)
        return self._fin_fetcher

    def request_cancel(self) -> dict[str, Any]:
        """请求协作式取消当前运行中任务（在安全边界退出并释放锁）。"""
        self._cancel_event.set()
        return {
            "ok": True,
            "cancel_requested": True,
            "running_async": self.is_running_async(),
            "message": "已发出取消请求，当前任务将在安全边界中止并保留已提交分片",
        }

    def recover_interrupted_jobs(
        self, conn: psycopg.Connection[Any] | None = None
    ) -> int:
        """跨重启恢复：将在库中残留为 RUNNING 的僵尸任务安全收敛为 FAILED。

        安全隔离：外部调用（未持有发布锁）时先非阻塞探测 PRO_V2_PUBLISH_LOCK_KEY，
        若其他进程正持有发布锁运行合法任务，立即返回 0 绝不误杀。
        """
        if conn is None and self.is_running_async():
            return 0
        if conn is not None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.job_runs
                    SET status = 'FAILED',
                        finished_at = NOW(),
                        error_code = 'INTERRUPTED_BY_RESTART',
                        error_message = '进程重启或异常中断（含 VERIFYING_GATE 门禁中断），已自动收敛为可重试状态'
                    WHERE status IN ('RUNNING', 'VERIFYING_GATE')
                    """
                )
                return int(cur.rowcount)

        with connect_v2(config=self.config, dsn=self.dsn, read_only=False) as own_conn:
            with own_conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_try_advisory_xact_lock(%s)",
                    (PRO_V2_PUBLISH_LOCK_KEY,),
                )
                got_lock = bool(cur.fetchone()[0])
                if not got_lock:
                    own_conn.rollback()
                    return 0
                cur.execute(
                    """
                    UPDATE stock.job_runs
                    SET status = 'FAILED',
                        finished_at = NOW(),
                        error_code = 'INTERRUPTED_BY_RESTART',
                        error_message = '进程重启或异常中断（含 VERIFYING_GATE 门禁中断），已自动收敛为可重试状态'
                    WHERE status IN ('RUNNING', 'VERIFYING_GATE')
                    """
                )
                recovered = cur.rowcount
            own_conn.commit()
        return int(recovered)

    @staticmethod
    def _resolve_m4_source_readiness(
        conn: psycopg.Connection[Any],
        *,
        as_of_date: date,
        open_dates: list[date],
    ) -> tuple[
        str,
        dict[str, bool],
        set[date],
        dict[str, set[date]],
        dict[str, set[date]],
    ]:
        """从 stock.wave_source_status 按日期汇总 M4/W2/W3 各源真实就绪与失败态（严禁拿末日水印套用历史）。"""
        tracked_m4 = (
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
        recent_5 = [d for d in sorted(open_dates) if d <= as_of_date][-5:]
        ready_ok = {"READY", "LEGALLY_EMPTY"}
        ready_dates_by_source: dict[str, set[date]] = {s: set() for s in tracked_m4}
        failed_dates_by_source: dict[str, set[date]] = {s: set() for s in tracked_m4}
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (source_name) source_name, status, trade_date
                FROM stock.wave_source_status
                WHERE source_name = ANY(%s)
                  AND trade_date <= %s
                ORDER BY source_name, trade_date DESC
                """,
                (list(tracked_m4), as_of_date),
            )
            latest_by_src = {str(r[0]): str(r[1]).upper() for r in cur.fetchall()}

            cur.execute(
                """
                SELECT source_name, trade_date, status
                FROM stock.wave_source_status
                WHERE source_name = ANY(%s)
                  AND trade_date <= %s
                """,
                (list(tracked_m4), as_of_date),
            )
            for s_name, td_val, st_val in cur.fetchall():
                if not isinstance(td_val, date):
                    continue
                sn = str(s_name)
                st_u = str(st_val or "").upper()
                if st_u in ready_ok:
                    ready_dates_by_source.setdefault(sn, set()).add(td_val)
                elif st_u in {"FAILED", "WAIT_SOURCE_READY", "PENDING", "TRUNCATED"}:
                    failed_dates_by_source.setdefault(sn, set()).add(td_val)

            top_inst_statuses: dict[date, str] = {}
            if recent_5:
                cur.execute(
                    """
                    SELECT trade_date, status
                    FROM stock.wave_source_status
                    WHERE source_name = 'top_inst'
                      AND trade_date = ANY(%s)
                    """,
                    (recent_5,),
                )
                top_inst_statuses = {r[0]: str(r[1]).upper() for r in cur.fetchall()}

        source_ready_flags: dict[str, bool] = {}
        for src in (
            "pledge_stat",
            "stk_holdertrade",
            "block_trade",
            "repurchase",
            "stk_holdernumber",
            "dividend",
            "moneyflow",
            "margin_detail",
        ):
            st = latest_by_src.get(src)
            if st is not None:
                source_ready_flags[src] = st in ready_ok

        top_inst_missing: set[date] = set()
        if any(st == "UNSUPPORTED_TIER" for st in top_inst_statuses.values()) or (
            latest_by_src.get("top_inst") == "UNSUPPORTED_TIER"
        ):
            top_inst_tier_status = "UNSUPPORTED_TIER"
        else:
            top_inst_tier_status = "READY"
            for d in recent_5:
                st = top_inst_statuses.get(d)
                if st is None or st not in ready_ok:
                    top_inst_missing.add(d)

        return (
            top_inst_tier_status,
            source_ready_flags,
            top_inst_missing,
            ready_dates_by_source,
            failed_dates_by_source,
        )

    def _find_unregistered_expected_sources(
        self,
        conn: psycopg.Connection[Any],
        *,
        cal_df: pl.DataFrame,
        end_date: date,
        include_extended_waves: bool,
        fetcher: Any | None = None,
        fin_fetcher: Any | None = None,
    ) -> list[dict[str, Any]]:
        """扫描已初始化区间内根本未登记水印的历史日×预期源，防止无水印行永不补采（P0-01）。"""
        from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import (
            W2_SOURCES,
            W3_SOURCES,
            W4_ANN_SOURCES,
        )

        with conn.cursor() as cur:
            cur.execute(
                "SELECT MIN(trade_date) FROM stock.wave_source_status WHERE wave_code = 'W1'"
            )
            min_row = cur.fetchone()
            min_date = min_row[0] if min_row and min_row[0] is not None else None
            if min_date is None or min_date > end_date:
                return []
            cur.execute(
                """
                SELECT trade_date, wave_code, source_name
                FROM stock.wave_source_status
                WHERE trade_date >= %s AND trade_date <= %s
                """,
                (min_date, end_date),
            )
            existing_keys = {(r[0], str(r[1]), str(r[2])) for r in cur.fetchall()}

        covered_dates = self._extract_open_dates(cal_df, min_date, end_date)
        if not covered_dates:
            return []

        expected_pairs: list[tuple[str, str]] = [("W0_EOD_VERIFY", "suspend_d")]
        expected_pairs.extend(("W1", s) for s in W1_CORE_SOURCES)
        if include_extended_waves:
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

        unregistered: list[dict[str, Any]] = []
        for td in covered_dates:
            for w_code, src_name in expected_pairs:
                if (td, w_code, src_name) not in existing_keys:
                    unregistered.append(
                        {
                            "trade_date": td,
                            "wave_code": w_code,
                            "source_name": src_name,
                            "status": "PENDING",
                            "expected_count": 0,
                            "actual_count": 0,
                            "missing_summary": "历史交易日尚未登记该预期数据源",
                            "next_probe_at": None,
                        }
                    )
        return unregistered

    @staticmethod
    def _load_sse_open_dates_cached(raw_root: Path) -> tuple[date, ...]:
        """委托 catchup_planner.load_sse_open_dates_cached。"""
        return load_sse_open_dates_cached(raw_root)

    def plan_daily_catchup(
        self,
        *,
        target_end_date: date,
        include_extended_waves: bool = True,
    ) -> dict[str, Any]:
        """纯只读日更计划预览（委托 catchup_planner 单次 PG 往返，闭合 R2-P2-23）。"""
        return build_daily_catchup_plan(
            config=self.config,
            dsn=self.dsn,
            target_end_date=target_end_date,
            include_extended_waves=include_extended_waves,
            fetcher=self._fetcher,
            fin_fetcher=self._fin_fetcher,
            connect_fn=connect_v2,
        )

    @staticmethod
    def _resolve_latest_ready_date(
        conn: psycopg.Connection[Any],
        candidate_dates: list[date],
        fallback: date | None,
    ) -> date | None:
        """按官方交易日历升序严格连续核验 daily + adj_factor 双 READY，遇首个缺口日立即截断（闭合 P0-06）。"""
        if not candidate_dates:
            return fallback
        ordered = sorted(
            d for d in set(candidate_dates) if (fallback is None or d > fallback)
        )
        if not ordered:
            return fallback
        with conn.cursor() as cur:
            cur.execute(
                "SELECT trade_date, COUNT(DISTINCT source_name) "
                "FROM stock.wave_source_status "
                "WHERE wave_code = 'W1' AND source_name IN ('daily', 'adj_factor') "
                "AND status = 'READY' AND trade_date = ANY(%s) "
                "GROUP BY trade_date",
                (ordered,),
            )
            ready_set = {r[0] for r in cur.fetchall() if int(r[1]) == 2}
        latest = fallback
        for td in ordered:
            if td in ready_set:
                latest = td
            else:
                # 严禁跳过缺口日 D1 推进后续日 D2 制造全市场 DATA_MISSING 黑洞！
                break
        return latest

    def _sync_watch_pool_after_publish(
        self,
        conn: psycopg.Connection[Any],
        *,
        result_obj: OrchestratorRunResult,
        as_of_date: date | None,
    ) -> OrchestratorRunResult:
        """在释放排他发布锁且新快照提交后同步观察池日轨（异常隔离保护 A13，闭合 P0-28）。"""
        if as_of_date is None:
            return result_obj
        try:
            from stock_a.pro_v2.api.queries.watch_pool_queries import (
                sync_watch_pool_daily_tracks,
            )
            from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader

            _wp_reader = DuckDBReader(config=self.config, dsn=self.dsn)
            try:
                sync_watch_pool_daily_tracks(
                    conn, reader=_wp_reader, as_of_date=as_of_date
                )
                conn.commit()
            finally:
                _wp_reader.close_all()
        except Exception as wp_exc:
            with suppress(Exception):
                conn.rollback()
            return OrchestratorRunResult(
                job_run_id=result_obj.job_run_id,
                job_kind=result_obj.job_kind,
                status=result_obj.status,
                processed_dates=result_obj.processed_dates,
                snapshot_seq=result_obj.snapshot_seq,
                snapshot_dir=result_obj.snapshot_dir,
                missing_sources=result_obj.missing_sources,
                elapsed_ms=result_obj.elapsed_ms,
                summary=f"{result_obj.summary}（提示：快照已提交，观察池日轨同步异常待重试：{type(wp_exc).__name__}）",
            )
        return result_obj

    def is_running_async(self) -> bool:
        with self._bg_lock:
            return self._bg_thread is not None and self._bg_thread.is_alive()

    def get_initialize_status(self) -> dict[str, Any]:
        """返回数据湖当前初始化状态、契约版本、Stage 2 门禁态、最新快照、最近任务与未齐源摘要。"""
        from stock_a.pro_v2.client.pilot_drill import has_verified_stage2_in_pg

        with connect_v2(config=self.config, dsn=self.dsn, read_only=True) as conn:
            active = get_active_snapshot(conn)
            runs = list_job_runs(conn, limit=10)
            missing = list_missing_wave_sources(conn)
            stage2_verified = has_verified_stage2_in_pg(conn)
        active_job_status: str | None = None
        for r in runs:
            st = str(r.get("status") or "")
            if st in {"RUNNING", "VERIFYING_GATE"}:
                active_job_status = st
                break
        return {
            "ok": True,
            "state": (
                "LAKE_UNINITIALIZED"
                if active is None
                else (
                    "READY"
                    if active.latest_trade_date is not None
                    else "EMPTY_SNAPSHOT"
                )
            ),
            "initialized": active is not None,
            "active_snapshot_dir": active.active_snapshot_dir if active else None,
            "snapshot_seq": active.snapshot_seq if active else 0,
            "schema_contract_version": (
                active.schema_contract_version if active else None
            ),
            "stage2_verified": bool(stage2_verified),
            "active_job_status": active_job_status,
            "latest_trade_date": (
                active.latest_trade_date.isoformat()
                if active and active.latest_trade_date
                else None
            ),
            "trade_date": (
                active.latest_trade_date.isoformat()
                if active and active.latest_trade_date
                else None
            ),
            "running_async": self.is_running_async(),
            "last_async_error": self._last_async_error,
            "missing_source_count": len(missing),
            "missing_sources_preview": [
                {
                    "trade_date": m["trade_date"].isoformat(),
                    "wave_code": m["wave_code"],
                    "source_name": m["source_name"],
                    "status": m["status"],
                    "missing_summary": m["missing_summary"],
                }
                for m in missing[:20]
            ],
            "recent_runs": runs,
        }

    def run_minimal_init(
        self,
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
    ) -> OrchestratorRunResult:
        """执行无长锁分片断点初始化路径（统一服务小试 / Stage 2 / Stage 3，闭合 P0-26/P0-06/P0-07b/P2-04）。"""
        from stock_a.pro_v2.scheduler.stage3_init_pipeline import (
            run_staged_init_pipeline,
        )

        return run_staged_init_pipeline(
            self,
            start_date=start_date,
            end_date=end_date,
            ts_codes=ts_codes,
            fetch_sw_industry=fetch_sw_industry,
            include_extended_waves=include_extended_waves,
            include_stock_domains=include_stock_domains,
            allow_overwrite_active=allow_overwrite_active,
            user_confirmed_g3=user_confirmed_g3,
            stage2_verified=stage2_verified,
            job_kind_override=job_kind_override,
            batch_window_id=batch_window_id,
            now_dt=now_dt,
            force_streaming=force_streaming,
            streaming_batch_syms=streaming_batch_syms,
        )

    @staticmethod
    def _record_dim_source_status(
        conn: psycopg.Connection[Any],
        *,
        trade_date: date,
        source_name: str,
        status: str,
        row_count: int = 0,
        summary: str | None = None,
        pending_publish: bool = False,
    ) -> None:
        """将 W0_PREOPEN 维表刷新状态同步落库 wave_source_status，消除 job_runs 与缺口表自相矛盾（P1-37b / P0-01）。"""
        upsert_wave_source_status(
            conn,
            trade_date=trade_date,
            wave_code="W0_PREOPEN",
            source_name=source_name,
            status=status,
            expected_count=row_count if status == "READY" else 1,
            actual_count=row_count if status == "READY" else 0,
            missing_summary=summary,
            pending_publish=pending_publish if status == "READY" else False,
        )
        if status == "READY":
            # 维表为全量最新静态表：一旦最新刷新成功，收敛该维表历史未闭环的 FAILED/TRUNCATED 缺口
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.wave_source_status
                    SET status = 'READY',
                        missing_summary = '已由最新全量维表刷新自动补齐',
                        updated_at = NOW()
                    WHERE wave_code = 'W0_PREOPEN'
                      AND source_name = %s
                      AND trade_date < %s
                      AND status IN ('FAILED', 'TRUNCATED', 'WAIT_SOURCE_READY', 'PENDING')
                    """,
                    (source_name, trade_date),
                )

    def run_daily_catchup(
        self,
        *,
        target_end_date: date,
        ts_codes: list[str] | None = None,
        include_extended_waves: bool = True,
        include_stock_domains: bool | None = None,
        daily_stock_batch_size: int = 50,
        now_dt: datetime | None = None,
        user_confirmed_g3: bool = False,
        stage2_verified: bool = False,
    ) -> OrchestratorRunResult:
        """一键补日：补齐断档连续新日（含跨年）、五波段历史单源缺口、W2/W4 截止窗重探与 8 域按股/周六游标增量。"""
        from stock_a.pro_v2.client.rate_limiter import today_shanghai
        from stock_a.pro_v2.scheduler.stock_domain_updater import (
            CURSOR_BATCH_WINDOW_ID,
            CURSOR_DOMAIN,
            DAILY_ROTATION_STOCK_DOMAINS,
            _should_trigger_weekly_rotation,
            refresh_tdx_gn_for_date,
            run_daily_stock_domains_incremental,
        )
        from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import (
            ALL_TRACKED_WAVE_CODES,
            W2_SOURCES,
            W3_SOURCES,
            W4_ANN_SOURCES,
            W4_STOCK_SOURCES,
            fetch_w1_index_for_date_range,
            fetch_w2_for_date,
            fetch_w3_for_date,
            fetch_w4_for_date_range,
        )

        # R3-P0-07：调度入口强校验 target_end_date <= 北京时间今日（禁未来日期采集）
        today_bj = now_dt.date() if now_dt is not None else today_shanghai()
        if target_end_date > today_bj:
            raise ValueError(
                f"FUTURE_DATE_NOT_ALLOWED: target_end_date ({target_end_date.isoformat()}) "
                f"超过当前北京时间日期 ({today_bj.isoformat()})，拒绝执行未来日期采集"
            )

        self._cancel_event.clear()
        t0 = time.perf_counter()
        norm_codes = (
            sorted({normalize_ts_code(c) for c in ts_codes}) if ts_codes else None
        )
        fetcher = self._get_fetcher()
        fin_fetcher = self._get_fin_fetcher() if include_extended_waves else None
        run_stock_inc = (
            include_stock_domains
            if include_stock_domains is not None
            else (include_extended_waves and fin_fetcher is not None)
        )

        with connect_v2(config=self.config, dsn=self.dsn, read_only=False) as conn:
            job_id: int | None = None
            lock_ctx = publish_lock_guard(conn)
            lock_held = False
            try:
                lock_ctx.__enter__()
                lock_held = True
                self.recover_interrupted_jobs(conn)
                active = get_active_snapshot(conn)
                if active is None or active.latest_trade_date is None:
                    raise RuntimeError(
                        "数据湖尚未初始化，请先执行初始化后再运行一键补日"
                    )
                # R3-P0-07：待补跨度 >120 自然日时强制要求 Stage 2 gate_verified 与 user_confirmed_g3 双重授权
                if (
                    target_end_date > active.latest_trade_date
                    and (target_end_date - active.latest_trade_date).days > 120
                ):
                    from stock_a.pro_v2.client.pilot_drill import (
                        has_verified_stage2_in_pg,
                    )

                    if user_confirmed_g3 is not True or not has_verified_stage2_in_pg(
                        conn
                    ):
                        raise PermissionError(
                            f"G3_CONFIRMATION_REQUIRED: 补日跨度 {(target_end_date - active.latest_trade_date).days} 自然日 (>120)，"
                            "须先通过 Stage 2 V3.0 门禁并显式传入 user_confirmed_g3=True"
                        )
                    _ = stage2_verified

                if True:
                    job_id = create_job_run(
                        conn,
                        job_kind="DAILY_CATCHUP",
                        wave_code="W1",
                        target_trade_date=target_end_date,
                        summary_text=f"一键补日至 {target_end_date.isoformat()}",
                    )
                    conn.commit()

                    raw_root = self.config.raw_root
                    # 1) 刷新日历与基础维表（P1-37b：成功/失败一律落库 W0_PREOPEN wave_source_status）
                    cal_existing = _read_raw_single(raw_root, "trade_cal.parquet")
                    cal_start = (
                        active.latest_trade_date - timedelta(days=10)
                        if not cal_existing.is_empty()
                        else target_end_date - timedelta(days=365)
                    )
                    cal_new = fetcher.fetch_trade_cal(
                        cal_start, target_end_date + timedelta(days=40)
                    )
                    if not cal_new.is_empty():
                        self.snapshot_manager.merge_df_into_raw(
                            conn, "trade_cal", cal_new
                        )
                    cal_df = _read_raw_single(raw_root, "trade_cal.parquet")

                    dim_refresh_errors: list[dict[str, Any]] = []
                    if norm_codes is None and hasattr(fetcher, "fetch_stock_basic"):
                        try:
                            sb_new = fetcher.fetch_stock_basic()
                            if sb_new is not None and not sb_new.is_empty():
                                self.snapshot_manager.merge_df_into_raw(
                                    conn,
                                    "stock_basic",
                                    sb_new,
                                    replace_scope="dedup_merge",
                                )
                                self._record_dim_source_status(
                                    conn,
                                    trade_date=target_end_date,
                                    source_name="stock_basic",
                                    status="READY",
                                    row_count=sb_new.height,
                                )
                        except Exception as dim_exc:
                            msg = f"stock_basic 刷新失败：{type(dim_exc).__name__}: {str(dim_exc)[:200]}"
                            self._record_dim_source_status(
                                conn,
                                trade_date=target_end_date,
                                source_name="stock_basic",
                                status="FAILED",
                                summary=msg,
                            )
                            dim_refresh_errors.append(
                                {
                                    "trade_date": target_end_date.isoformat(),
                                    "wave_code": "W0_PREOPEN",
                                    "source_name": "stock_basic",
                                    "status": "FAILED",
                                }
                            )
                    if norm_codes is None and hasattr(fetcher, "fetch_namechange"):
                        try:
                            nc_new = fetcher.fetch_namechange()
                            if nc_new is not None and not nc_new.is_empty():
                                self.snapshot_manager.merge_df_into_raw(
                                    conn, "namechange", nc_new
                                )
                                self._record_dim_source_status(
                                    conn,
                                    trade_date=target_end_date,
                                    source_name="namechange",
                                    status="READY",
                                    row_count=nc_new.height,
                                )
                        except Exception as dim_exc:
                            msg = f"namechange 刷新失败：{type(dim_exc).__name__}: {str(dim_exc)[:200]}"
                            self._record_dim_source_status(
                                conn,
                                trade_date=target_end_date,
                                source_name="namechange",
                                status="FAILED",
                                summary=msg,
                            )
                            dim_refresh_errors.append(
                                {
                                    "trade_date": target_end_date.isoformat(),
                                    "wave_code": "W0_PREOPEN",
                                    "source_name": "namechange",
                                    "status": "FAILED",
                                }
                            )
                    sw_cls_refreshed = pl.DataFrame()
                    sw_mem_refreshed = pl.DataFrame()
                    sw_mem_changed = False
                    if (
                        norm_codes is None
                        and (raw_root / "sw_industry_classify.parquet").is_file()
                        and hasattr(fetcher, "fetch_sw_industry_classify")
                    ):
                        try:
                            sw_cls_new = fetcher.fetch_sw_industry_classify()
                            if sw_cls_new is not None and not sw_cls_new.is_empty():
                                self.snapshot_manager.merge_df_into_raw(
                                    conn,
                                    "sw_industry_classify",
                                    sw_cls_new,
                                    api_name="index_classify",
                                )
                                sw_cls_refreshed = sw_cls_new
                                self._record_dim_source_status(
                                    conn,
                                    trade_date=target_end_date,
                                    source_name="sw_industry_classify",
                                    status="READY",
                                    row_count=sw_cls_new.height,
                                )
                                if hasattr(fetcher, "fetch_sw_industry_members"):
                                    sw_mem_new = fetcher.fetch_sw_industry_members(
                                        sw_cls_new
                                    )
                                    old_sw_mem = _read_raw_single(
                                        raw_root, "sw_industry_members.parquet"
                                    )
                                    if (
                                        sw_mem_new is not None
                                        and not sw_mem_new.is_empty()
                                        and (
                                            old_sw_mem.is_empty()
                                            or sw_mem_new.height
                                            >= int(old_sw_mem.height * 0.5)
                                        )
                                    ):
                                        self.snapshot_manager.merge_df_into_raw(
                                            conn,
                                            "sw_industry_members",
                                            sw_mem_new,
                                            api_name="index_member_all",
                                            replace_scope="full_table",
                                        )
                                        sw_mem_changed = (
                                            old_sw_mem.is_empty()
                                            or not sw_mem_new.equals(old_sw_mem)
                                        )
                                        sw_mem_refreshed = sw_mem_new
                                        self._record_dim_source_status(
                                            conn,
                                            trade_date=target_end_date,
                                            source_name="sw_industry_members",
                                            status="READY",
                                            row_count=sw_mem_new.height,
                                            pending_publish=sw_mem_changed,
                                        )
                                    elif (
                                        sw_mem_new is not None
                                        and not old_sw_mem.is_empty()
                                    ):
                                        msg = (
                                            f"申万行业成分行数异常暴跌（新 {sw_mem_new.height} < 旧 {old_sw_mem.height}×50%），"
                                            "已拦截整表覆盖并标记 TRUNCATED"
                                        )
                                        self._record_dim_source_status(
                                            conn,
                                            trade_date=target_end_date,
                                            source_name="sw_industry_members",
                                            status="TRUNCATED",
                                            summary=msg,
                                        )
                                        dim_refresh_errors.append(
                                            {
                                                "trade_date": target_end_date.isoformat(),
                                                "wave_code": "W0_PREOPEN",
                                                "source_name": "sw_industry_members",
                                                "status": "TRUNCATED",
                                            }
                                        )
                        except Exception as dim_exc:
                            msg = f"sw_industry 刷新失败：{type(dim_exc).__name__}: {str(dim_exc)[:200]}"
                            self._record_dim_source_status(
                                conn,
                                trade_date=target_end_date,
                                source_name="sw_industry_members",
                                status="FAILED",
                                summary=msg,
                            )
                            dim_refresh_errors.append(
                                {
                                    "trade_date": target_end_date.isoformat(),
                                    "wave_code": "W0_PREOPEN",
                                    "source_name": "sw_industry_members",
                                    "status": "FAILED",
                                }
                            )

                    stock_basic_full = _read_raw_single(raw_root, "stock_basic.parquet")
                    is_partial_code_subset = (
                        norm_codes is not None and stock_basic_full.is_empty()
                    )
                    if norm_codes is not None and not stock_basic_full.is_empty():
                        full_set = set(
                            stock_basic_full["ts_code"].cast(pl.String).to_list()
                        )
                        norm_set = set(norm_codes)
                        unknown_codes = sorted(norm_set - full_set)
                        if unknown_codes:
                            raise ValueError(
                                f"run_daily_catchup 包含未知证券代码（拒绝局部覆写全市场）：{unknown_codes[:5]}"
                            )
                        if not full_set.issubset(norm_set):
                            raise ValueError(
                                "run_daily_catchup 禁止传入部分 ts_codes 真子集走 UPSERT_DATES 覆写全市场截面与水印"
                                "（如需单股补录请显式使用 UPSERT_SYMBOL_DAY）"
                            )
                        stock_basic_df = stock_basic_full.filter(
                            pl.col("ts_code").cast(pl.String).is_in(norm_codes)
                        )
                    else:
                        stock_basic_df = stock_basic_full
                    namechange_df = _read_raw_single(raw_root, "namechange.parquet")
                    sw_mem_df = _read_raw_single(
                        raw_root, "sw_industry_members.parquet"
                    )

                    # 2) 识别三类待处理日期（排除已由上方处理的 W0_PREOPEN 全局维表条目避免混入行情重算）
                    new_dates = self._extract_open_dates(
                        cal_df,
                        active.latest_trade_date + timedelta(days=1),
                        target_end_date,
                    )
                    wave_scope = (
                        ALL_TRACKED_WAVE_CODES
                        if include_extended_waves
                        else ("W0_EOD_VERIFY", "W1")
                    )
                    missing_rows = list_missing_wave_sources(
                        conn,
                        end_date=target_end_date,
                        wave_codes=wave_scope,
                    )
                    # P0-01：恢复上次原层已落地（READY/LEGALLY_EMPTY）但派生尚未切换发布的受影响范围
                    pending_pub_rows = list_pending_publish_wave_sources(
                        conn,
                        end_date=target_end_date,
                        wave_codes=wave_scope,
                    )
                    pending_publish_by_date: dict[date, set[str]] = {}
                    pending_dim_keys_pre: set[tuple[date, str, str]] = set()
                    for pp_row in pending_pub_rows:
                        pp_wc = str(pp_row["wave_code"])
                        pp_src = str(pp_row["source_name"])
                        pp_td = pp_row["trade_date"]
                        if pp_wc == "W0_PREOPEN":
                            pending_dim_keys_pre.add((pp_td, pp_wc, pp_src))
                            if pp_src == "sw_industry_members":
                                sw_mem_changed = True
                            continue
                        pending_publish_by_date.setdefault(pp_td, set()).add(pp_src)
                    unreg_rows = self._find_unregistered_expected_sources(
                        conn,
                        cal_df=cal_df,
                        end_date=min(active.latest_trade_date, target_end_date),
                        include_extended_waves=include_extended_waves,
                        fetcher=fetcher,
                        fin_fetcher=fin_fetcher,
                    )
                    missing_by_date: dict[date, set[str]] = {}
                    missing_by_date_wave: dict[tuple[date, str], set[str]] = {}
                    for m in list(missing_rows) + unreg_rows:
                        if str(m["wave_code"]) == "W0_PREOPEN":
                            continue
                        if (
                            not run_stock_inc
                            and str(m["wave_code"]) == "W4"
                            and str(m["source_name"]) in W4_STOCK_SOURCES
                        ):
                            continue
                        missing_by_date.setdefault(m["trade_date"], set()).add(
                            m["source_name"]
                        )
                        missing_by_date_wave.setdefault(
                            (m["trade_date"], str(m["wave_code"])), set()
                        ).add(m["source_name"])

                    # 判断是否触发周六/周度 20% 游标轮询（即使周六无新交易日也允许推进按股轮询）
                    weekly_due = False
                    if run_stock_inc and not stock_basic_df.is_empty():
                        with conn.cursor() as cur:
                            cur.execute(
                                """
                                SELECT source_ann_or_modify_date
                                FROM stock.backfill_checkpoint
                                WHERE domain = %s AND batch_window_id = %s AND shard_key = %s
                                """,
                                (
                                    CURSOR_DOMAIN,
                                    CURSOR_BATCH_WINDOW_ID,
                                    DAILY_ROTATION_STOCK_DOMAINS[0],
                                ),
                            )
                            c_row = cur.fetchone()
                        last_weekly_d = c_row[0] if c_row else None
                        weekly_due = _should_trigger_weekly_rotation(
                            target_end_date, active.latest_trade_date, last_weekly_d
                        )

                    all_target_dates = sorted(
                        set(new_dates)
                        | set(missing_by_date)
                        | set(pending_publish_by_date)
                    )
                    if not all_target_dates and not weekly_due and not sw_mem_changed:
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                        summary = (
                            f"数据已最新至 {active.latest_trade_date.isoformat()}，无断档或单源缺口"
                            + (
                                f"（维表告警 {len(dim_refresh_errors)} 项）"
                                if dim_refresh_errors
                                else ""
                            )
                        )
                        early_status = (
                            "WAIT_SOURCE_READY" if dim_refresh_errors else "SUCCESS"
                        )
                        finish_job_run(
                            conn,
                            job_run_id=job_id,
                            status=early_status,
                            elapsed_ms=elapsed_ms,
                            snapshot_seq_after=active.snapshot_seq,
                            summary_text=summary,
                        )
                        conn.commit()
                        early_res = OrchestratorRunResult(
                            job_run_id=job_id,
                            job_kind="DAILY_CATCHUP",
                            status=early_status,
                            processed_dates=(),
                            snapshot_seq=active.snapshot_seq,
                            snapshot_dir=active.active_snapshot_dir,
                            missing_sources=tuple(dim_refresh_errors),
                            elapsed_ms=elapsed_ms,
                            summary=summary,
                        )
                    else:
                        early_res = None

                    if early_res is None:
                        # 3) 预查 all_target_dates 上已完成源集合（P0-27 根因修复：按 expected - done 精确差集补拉！）
                        done_by_date_wave: dict[tuple[date, str], set[str]] = {}
                        if all_target_dates:
                            with conn.cursor() as cur:
                                cur.execute(
                                    """
                                    SELECT trade_date, wave_code, source_name
                                    FROM stock.wave_source_status
                                    WHERE trade_date = ANY(%s)
                                      AND status IN ('READY', 'LEGALLY_EMPTY', 'UNSUPPORTED_TIER')
                                    """,
                                    (all_target_dates,),
                                )
                                for td_v, wc_v, sn_v in cur.fetchall():
                                    done_by_date_wave.setdefault(
                                        (td_v, str(wc_v)), set()
                                    ).add(str(sn_v))

                        # 构建每个目标日的下一开市日映射，供 W3 次交易日 09:05 截止窗判定
                        cal_all_open = self._extract_open_dates(
                            cal_df,
                            (
                                all_target_dates[0]
                                if all_target_dates
                                else active.latest_trade_date
                            ),
                            target_end_date + timedelta(days=40),
                        )
                        open_pos = {d: i for i, d in enumerate(cal_all_open)}
                        next_open_by_day = {
                            d: cal_all_open[open_pos[d] + 1]
                            for d in all_target_dates
                            if d in open_pos and open_pos[d] + 1 < len(cal_all_open)
                        }

                        expected_pool = stock_basic_df.height
                        still_missing: list[dict[str, Any]] = list(dim_refresh_errors)
                        new_date_set = set(new_dates)
                        cancelled = False
                        prev_cal_anchor = active.latest_trade_date
                        index_dates_to_fetch: list[date] = []
                        w4_ann_changed_syms: set[str] = set()
                        w4_ann_changed_by_src: dict[str, set[str]] = {}
                        w4_ann_empty_windows: list[tuple[str, date, date]] = []

                        for td in all_target_dates:
                            if self._cancel_event.is_set():
                                cancelled = True
                                break
                            is_new_day = td in new_date_set
                            done_w0_w1 = done_by_date_wave.get(
                                (td, "W0_EOD_VERIFY"), set()
                            ) | done_by_date_wave.get((td, "W1"), set())
                            w0_w1_miss = missing_by_date_wave.get(
                                (td, "W0_EOD_VERIFY"), set()
                            ) | missing_by_date_wave.get((td, "W1"), set())
                            if is_new_day:
                                only_w0_w1 = set(W0_W1_ALL_CORE_SOURCES) - done_w0_w1
                            else:
                                only_w0_w1 = (
                                    w0_w1_miss - {"index_daily", "tdx_gn_members"}
                                ) - done_w0_w1

                            if only_w0_w1:
                                day_miss = self._fetch_and_record_w0_w1_for_date(
                                    conn,
                                    fetcher=fetcher,
                                    trade_date=td,
                                    expected_pool=expected_pool,
                                    ts_codes=norm_codes,
                                    only_sources=only_w0_w1,
                                    stock_basic_df=stock_basic_df,
                                )
                                still_missing.extend(day_miss)

                            if include_extended_waves:
                                done_w1 = done_by_date_wave.get((td, "W1"), set())
                                if "index_daily" not in done_w1 and (
                                    is_new_day or "index_daily" in w0_w1_miss
                                ):
                                    index_dates_to_fetch.append(td)

                                done_w2 = done_by_date_wave.get((td, "W2"), set())
                                w2_miss = missing_by_date_wave.get((td, "W2"), set())
                                only_w2 = (
                                    (set(W2_SOURCES) - done_w2)
                                    if is_new_day
                                    else (w2_miss - done_w2)
                                )
                                if only_w2:
                                    from stock_a.pro_v2.scheduler.w0_w1_fetcher import (
                                        compute_expected_listed_codes,
                                        load_daily_codes_for_date,
                                        load_suspended_codes_for_date,
                                    )

                                    with conn.cursor() as cur:
                                        cur.execute(
                                            "SELECT status FROM stock.wave_source_status "
                                            "WHERE trade_date = %s AND wave_code = 'W0_EOD_VERIFY' "
                                            "AND source_name = 'suspend_d'",
                                            (td,),
                                        )
                                        susp_row = cur.fetchone()
                                    td_suspend_ready = bool(
                                        susp_row
                                        and str(susp_row[0])
                                        in {"READY", "LEGALLY_EMPTY"}
                                    )
                                    td_listed = compute_expected_listed_codes(
                                        stock_basic_df, td, ts_codes=norm_codes
                                    )
                                    _, td_daily_traded = load_daily_codes_for_date(
                                        self.config.raw_root, td, ts_codes=norm_codes
                                    )
                                    td_eff_susp = (
                                        load_suspended_codes_for_date(
                                            self.config.raw_root,
                                            td,
                                            ts_codes=norm_codes,
                                            daily_traded_codes=td_daily_traded,
                                        )
                                        if td_suspend_ready
                                        else set()
                                    )
                                    td_trading = td_listed - td_eff_susp
                                    still_missing.extend(
                                        fetch_w2_for_date(
                                            self,
                                            conn,
                                            market_fetcher=fetcher,
                                            fin_fetcher=fin_fetcher,
                                            trade_date=td,
                                            only_sources=only_w2,
                                            expected_trading_codes=td_trading,
                                            now_dt=now_dt,
                                            suspend_ready=td_suspend_ready,
                                            listed_codes=td_listed,
                                            effective_suspended_codes=td_eff_susp,
                                            daily_traded_codes=td_daily_traded,
                                            ts_codes=norm_codes,
                                        )
                                    )

                                done_w3 = done_by_date_wave.get((td, "W3"), set())
                                w3_miss = missing_by_date_wave.get((td, "W3"), set())
                                only_w3 = (
                                    (set(W3_SOURCES) - done_w3)
                                    if is_new_day
                                    else (w3_miss - done_w3)
                                )
                                if only_w3:
                                    still_missing.extend(
                                        fetch_w3_for_date(
                                            self,
                                            conn,
                                            market_fetcher=fetcher,
                                            trade_date=td,
                                            only_sources=only_w3,
                                            now_dt=now_dt,
                                            next_open_date=next_open_by_day.get(td),
                                        )
                                    )

                                done_w4 = done_by_date_wave.get((td, "W4"), set())
                                w4_miss = missing_by_date_wave.get((td, "W4"), set())
                                only_w4 = (
                                    (set(W4_ANN_SOURCES) - done_w4)
                                    if is_new_day
                                    else (w4_miss - done_w4)
                                )
                                if only_w4:
                                    if is_new_day and prev_cal_anchor < td:
                                        ann_start = prev_cal_anchor + timedelta(days=1)
                                    else:
                                        prior_cal_days = self._extract_open_dates(
                                            cal_df,
                                            td - timedelta(days=30),
                                            td - timedelta(days=1),
                                        )
                                        ann_start = (
                                            prior_cal_days[-1] + timedelta(days=1)
                                            if prior_cal_days
                                            else td
                                        )
                                    still_missing.extend(
                                        fetch_w4_for_date_range(
                                            self,
                                            conn,
                                            fin_fetcher=fin_fetcher,
                                            trade_date=td,
                                            ann_start_date=ann_start,
                                            ann_end_date=td,
                                            only_sources=only_w4,
                                            now_dt=now_dt,
                                            changed_symbols_out=w4_ann_changed_syms,
                                            changed_symbols_by_source_out=w4_ann_changed_by_src,
                                            empty_source_windows_out=w4_ann_empty_windows,
                                        )
                                    )
                            if is_new_day:
                                prev_cal_anchor = td

                        # 合并多日缺失的 index_daily 为区间一次拉取（大幅压降请求）
                        if not cancelled and index_dates_to_fetch:
                            _, _, idx_miss = fetch_w1_index_for_date_range(
                                self,
                                conn,
                                fetcher=fetcher,
                                open_dates=index_dates_to_fetch,
                                now_dt=now_dt,
                                write_status_to_pg=True,
                            )
                            still_missing.extend(idx_miss)

                        # 3.5) P0-25：8 大按股/周频/披露日历/TDX GN 增量更新 + 周六 20% 游标轮询
                        stock_inc_updated_any = False
                        stock_inc_earliest_eff_date: date | None = None
                        stock_inc_changed_syms: set[str] = set()
                        stock_inc_changed_by_dom: dict[str, set[str]] = {}
                        tdx_gn_df = pl.DataFrame()
                        if not cancelled and run_stock_inc:
                            stock_inc_miss, stock_inc_meta = (
                                run_daily_stock_domains_incremental(
                                    self,
                                    conn,
                                    fetcher=fetcher,
                                    fin_fetcher=fin_fetcher,
                                    stock_basic_df=stock_basic_df,
                                    target_date=target_end_date,
                                    prev_anchor_date=active.latest_trade_date,
                                    ts_codes=norm_codes,
                                    daily_batch_size=daily_stock_batch_size,
                                    now_dt=now_dt,
                                    cancel_event=self._cancel_event,
                                )
                            )
                            still_missing.extend(stock_inc_miss)
                            raw_eff_d = stock_inc_meta.get("earliest_effective_date")
                            if isinstance(raw_eff_d, str) and raw_eff_d.strip():
                                try:
                                    stock_inc_earliest_eff_date = date.fromisoformat(
                                        raw_eff_d.strip()
                                    )
                                except ValueError:
                                    stock_inc_earliest_eff_date = None
                            stock_inc_changed_syms.update(
                                str(c)
                                for c in (stock_inc_meta.get("updated_symbols") or ())
                                if str(c).strip()
                            )
                            for dom_k, dom_codes in (
                                stock_inc_meta.get("updated_symbols_by_domain") or {}
                            ).items():
                                clean_dom_codes = {
                                    str(c) for c in (dom_codes or ()) if str(c).strip()
                                }
                                if clean_dom_codes:
                                    stock_inc_changed_by_dom.setdefault(
                                        str(dom_k), set()
                                    ).update(clean_dom_codes)
                            stock_inc_updated_any = any(
                                int(v) > 0
                                for v in (
                                    stock_inc_meta.get("updated_counts") or {}
                                ).values()
                            ) or bool(stock_inc_changed_syms)
                            if self._cancel_event.is_set():
                                cancelled = True

                        if cancelled:
                            conn.rollback()
                            elapsed_ms = int((time.perf_counter() - t0) * 1000)
                            summary = "一键补日已按用户请求在安全边界取消（未发布水印已回滚，下次补日将自动续算）"
                            finish_job_run(
                                conn,
                                job_run_id=job_id,
                                status="CANCELLED",
                                elapsed_ms=elapsed_ms,
                                snapshot_seq_after=active.snapshot_seq,
                                summary_text=summary,
                            )
                            conn.commit()
                            return OrchestratorRunResult(
                                job_run_id=job_id,
                                job_kind="DAILY_CATCHUP",
                                status="CANCELLED",
                                processed_dates=(),
                                snapshot_seq=active.snapshot_seq,
                                snapshot_dir=active.active_snapshot_dir,
                                missing_sources=tuple(still_missing),
                                elapsed_ms=elapsed_ms,
                                summary=summary,
                            )

                        # 4) P0-06：严格按官方日历升序连续推进 latest_td（遇首个缺 daily/adj_factor 断档日立即截断！）
                        latest_td = self._resolve_latest_ready_date(
                            conn, new_dates, fallback=active.latest_trade_date
                        )
                        if latest_td is not None:
                            tdx_gn_df, _ = refresh_tdx_gn_for_date(
                                self,
                                conn,
                                fetcher=fetcher,
                                observed_date=latest_td,
                                write_status_to_pg=True,
                            )

                        valid_dirty_targets = [
                            d
                            for d in all_target_dates
                            if latest_td is not None and d <= latest_td
                        ]
                        # 若仅执行了周六按股轮询或申万成员表变更且最新有效日已存在，将 latest_td 纳入重算以刷新派生
                        if (
                            not valid_dirty_targets
                            and (stock_inc_updated_any or sw_mem_changed)
                            and latest_td is not None
                        ):
                            valid_dirty_targets = [latest_td]

                        if not valid_dirty_targets:
                            elapsed_ms = int((time.perf_counter() - t0) * 1000)
                            summary = (
                                f"一键补日未推进最新交易日（仍为 {active.latest_trade_date.isoformat()}）："
                                f"存在断档前序核心缺口或 {len(still_missing)} 项来源待补（已保留合法来源待下轮续推）"
                            )
                            finish_job_run(
                                conn,
                                job_run_id=job_id,
                                status="WAIT_SOURCE_READY",
                                elapsed_ms=elapsed_ms,
                                snapshot_seq_after=active.snapshot_seq,
                                summary_text=summary,
                            )
                            conn.commit()
                            return OrchestratorRunResult(
                                job_run_id=job_id,
                                job_kind="DAILY_CATCHUP",
                                status="WAIT_SOURCE_READY",
                                processed_dates=tuple(all_target_dates),
                                snapshot_seq=active.snapshot_seq,
                                snapshot_dir=active.active_snapshot_dir,
                                missing_sources=tuple(still_missing),
                                elapsed_ms=elapsed_ms,
                                summary=summary,
                            )

                        compute_end_date = (
                            latest_td
                            if latest_td is not None
                            else valid_dirty_targets[-1]
                        )

                        # R3-P2-08：精确识别本轮真正补齐成功的历史缺口，全失败且无新日/按股/申万变化时不发布空快照
                        still_missing_by_date: dict[date, set[str]] = {}
                        for sm_item in still_missing:
                            sm_dt_raw = sm_item.get("trade_date")
                            sm_src = str(sm_item.get("source_name") or "")
                            sm_dt = (
                                date.fromisoformat(sm_dt_raw)
                                if isinstance(sm_dt_raw, str)
                                else (
                                    sm_dt_raw if isinstance(sm_dt_raw, date) else None
                                )
                            )
                            if sm_dt is not None and sm_src:
                                still_missing_by_date.setdefault(sm_dt, set()).add(
                                    sm_src
                                )
                        resolved_missing_by_date: dict[date, set[str]] = {}
                        for d_m, srcs_m in missing_by_date.items():
                            if d_m > compute_end_date:
                                continue
                            done_srcs = srcs_m - still_missing_by_date.get(d_m, set())
                            if done_srcs:
                                resolved_missing_by_date.setdefault(d_m, set()).update(
                                    done_srcs
                                )
                        # P0-01：合并本次原层已落地（或上次中断遗留）待发布的受影响逐源范围（<= compute_end_date）
                        pending_pub_now_rows = list_pending_publish_wave_sources(
                            conn,
                            end_date=compute_end_date,
                            wave_codes=wave_scope,
                        )
                        published_source_keys_to_clear: set[tuple[date, str, str]] = (
                            set(pending_dim_keys_pre) if sw_mem_changed else set()
                        )
                        if sw_mem_changed:
                            published_source_keys_to_clear.add(
                                (target_end_date, "W0_PREOPEN", "sw_industry_members")
                            )
                        for pp_row in pending_pub_now_rows:
                            pp_wc = str(pp_row["wave_code"])
                            pp_src = str(pp_row["source_name"])
                            pp_td = pp_row["trade_date"]
                            if pp_wc == "W0_PREOPEN":
                                if pp_src == "sw_industry_members" and sw_mem_changed:
                                    published_source_keys_to_clear.add(
                                        (pp_td, pp_wc, pp_src)
                                    )
                                continue
                            if pp_td <= compute_end_date:
                                published_source_keys_to_clear.add(
                                    (pp_td, pp_wc, pp_src)
                                )
                                if (
                                    pp_td not in new_date_set
                                    and pp_src
                                    not in still_missing_by_date.get(pp_td, set())
                                ):
                                    resolved_missing_by_date.setdefault(
                                        pp_td, set()
                                    ).add(pp_src)
                        for d_p, srcs_p in pending_publish_by_date.items():
                            if d_p > compute_end_date or d_p in new_date_set:
                                continue
                            done_p = srcs_p - still_missing_by_date.get(d_p, set())
                            if done_p:
                                resolved_missing_by_date.setdefault(d_p, set()).update(
                                    done_p
                                )

                        if (
                            not new_dates
                            and not stock_inc_updated_any
                            and not sw_mem_changed
                            and not resolved_missing_by_date
                            and missing_by_date
                        ):
                            elapsed_ms = int((time.perf_counter() - t0) * 1000)
                            summary = (
                                f"历史单源补缺重试均未成功（仍缺 {len(still_missing)} 项），"
                                f"已跳过无效重算与空快照发布（保留 seq={active.snapshot_seq}）"
                            )
                            finish_job_run(
                                conn,
                                job_run_id=job_id,
                                status="WAIT_SOURCE_READY",
                                elapsed_ms=elapsed_ms,
                                snapshot_seq_after=active.snapshot_seq,
                                summary_text=summary,
                            )
                            conn.commit()
                            return OrchestratorRunResult(
                                job_run_id=job_id,
                                job_kind="DAILY_CATCHUP",
                                status="WAIT_SOURCE_READY",
                                processed_dates=(),
                                snapshot_seq=active.snapshot_seq,
                                snapshot_dir=active.active_snapshot_dir,
                                missing_sources=tuple(still_missing),
                                elapsed_ms=elapsed_ms,
                                summary=summary,
                            )

                        # 单源补缺滚动窗口传播规划（TDD §5.2，闭合 P1-37a / AUDIT-P0-09 / R3-P0-06a,b,c / R3-P2-08）
                        cal_all_to_end = self._extract_open_dates(
                            cal_df,
                            min(valid_dirty_targets[0], active.latest_trade_date)
                            - timedelta(days=365),
                            compute_end_date,
                        )
                        prop_plan = expand_backfill_propagation_dates(
                            missing_sources_by_date=resolved_missing_by_date,
                            new_dates=[d for d in new_dates if d <= compute_end_date],
                            open_dates=cal_all_to_end,
                            as_of_date=compute_end_date,
                        )
                        w4_eff_dates: set[date] = set()
                        if (
                            stock_inc_earliest_eff_date is not None
                            and stock_inc_earliest_eff_date < compute_end_date
                            and cal_all_to_end
                        ):
                            eff_floor = max(
                                cal_all_to_end[0], stock_inc_earliest_eff_date
                            )
                            w4_eff_dates = {
                                d
                                for d in cal_all_to_end
                                if eff_floor <= d <= compute_end_date
                            }
                        recompute_m4_dates = sorted(
                            set(prop_plan.m4_score_recompute_dates)
                            | w4_eff_dates
                            | ({compute_end_date} if stock_inc_updated_any else set())
                        )
                        if not recompute_m4_dates:
                            recompute_m4_dates = list(valid_dirty_targets)
                        recompute_w1_dates = sorted(prop_plan.w1_core_recompute_dates)
                        # R3-P0-06b：申万成员表实质变化时显式触发行业/RRG 与 W1 受影响区间重算
                        if sw_mem_changed and cal_all_to_end:
                            sw_recalc_start = max(
                                cal_all_to_end[0],
                                active.latest_trade_date,
                            )
                            sw_span = {
                                d
                                for d in cal_all_to_end
                                if sw_recalc_start <= d <= compute_end_date
                            }
                            if sw_span:
                                recompute_w1_dates = sorted(
                                    set(recompute_w1_dates) | sw_span
                                )
                                recompute_m4_dates = sorted(
                                    set(recompute_m4_dates) | sw_span
                                )
                        # R3-P1-11：raw 合并已完成，提交并释放 PG 排他发布锁，纯计算段完全无锁执行（不阻塞全站只读 API）
                        conn.commit()
                        if lock_held:
                            lock_ctx.__exit__(None, None, None)
                            lock_held = False
                        parent_snap_dir = (
                            self.config.snapshots_root / active.active_snapshot_dir
                        )
                        sw_cls_df_all = _read_raw_single(
                            raw_root, "sw_industry_classify.parquet"
                        )

                        from stock_a.pro_v2.scheduler.m4_materializer import (
                            M4_FULL_HISTORY_DETAIL_TABLES,
                            W4_DETAIL_TABLE_DATE_COL,
                            W4_SOURCE_TO_DETAIL_TABLE,
                        )

                        # R2-P0-06 + 域2 P1-02/P2-01 + P0-01：按 8 张详情表精准隔离变更股，单源更新绝不误清他表父快照，
                        # 且撤回为空或跨重启待发布 W4 源必清旧公告
                        has_w4_backfill_miss = any(
                            bool(srcs & _W4_PROPAGATE_SOURCES)
                            for srcs in (
                                list(missing_by_date.values())
                                + list(resolved_missing_by_date.values())
                            )
                        )
                        still_missing_w4_sources = {
                            str(item.get("source_name"))
                            for item in still_missing
                            if str(item.get("wave_code")) == "W4"
                            and item.get("source_name")
                        }
                        changed_w4_by_table: dict[str, set[str] | None] | None = None
                        if (
                            run_stock_inc
                            or include_extended_waves
                            or has_w4_backfill_miss
                        ):
                            changed_w4_by_table = {}

                            def _add_table_syms(tbl_name: str, syms: set[str]) -> None:
                                if not syms or changed_w4_by_table is None:
                                    return
                                cur_v = changed_w4_by_table.get(tbl_name)
                                if cur_v is None and tbl_name in changed_w4_by_table:
                                    return
                                if cur_v is None:
                                    changed_w4_by_table[tbl_name] = set(syms)
                                else:
                                    cur_v.update(syms)

                            for src_k, syms_v in w4_ann_changed_by_src.items():
                                tbl_k = W4_SOURCE_TO_DETAIL_TABLE.get(src_k)
                                if tbl_k and syms_v:
                                    _add_table_syms(tbl_k, syms_v)
                            for dom_k, syms_v in stock_inc_changed_by_dom.items():
                                tbl_k = W4_SOURCE_TO_DETAIL_TABLE.get(dom_k)
                                if tbl_k and syms_v:
                                    _add_table_syms(tbl_k, syms_v)

                            # 公告域合法空（含上游撤回）：回查父快照在该自然日窗口是否存在残留旧公告，精准纳入重算清除
                            if w4_ann_empty_windows and parent_snap_dir.is_dir():
                                for src_k, w_start, w_end in w4_ann_empty_windows:
                                    tbl_k = W4_SOURCE_TO_DETAIL_TABLE.get(src_k)
                                    if not tbl_k:
                                        continue
                                    dcol_k = W4_DETAIL_TABLE_DATE_COL.get(
                                        tbl_k, "ann_date"
                                    )
                                    p_files: list[Path] = []
                                    p_dir = parent_snap_dir / tbl_k
                                    p_single = parent_snap_dir / f"{tbl_k}.parquet"
                                    if p_dir.is_dir():
                                        p_files = sorted(
                                            p_dir.glob("year=*/part.parquet")
                                        )
                                        if (
                                            not p_files
                                            and (p_dir / "part.parquet").is_file()
                                        ):
                                            p_files = [p_dir / "part.parquet"]
                                    elif p_single.is_file():
                                        p_files = [p_single]
                                    if not p_files:
                                        continue
                                    try:
                                        p_lf = _scan_parquet_relaxed(
                                            p_files, columns=["ts_code", dcol_k]
                                        )
                                        if p_lf is not None:
                                            d_expr = pl.col(dcol_k).cast(
                                                pl.Date, strict=False
                                            )
                                            stale_syms = {
                                                str(c)
                                                for c in p_lf.filter(
                                                    d_expr.is_not_null()
                                                    & (d_expr >= w_start)
                                                    & (d_expr <= w_end)
                                                )
                                                .select(
                                                    pl.col("ts_code").cast(pl.String)
                                                )
                                                .unique()
                                                .collect()["ts_code"]
                                                .drop_nulls()
                                                .to_list()
                                                if str(c).strip()
                                            }
                                            if stale_syms:
                                                _add_table_syms(tbl_k, stale_syms)
                                    except Exception:
                                        changed_w4_by_table[tbl_k] = None

                            # 历史单源 W4 补缺与跨重启待发布 W4 源：已就绪（未在 still_missing 失败）的跨重启待发布源
                            # 或尚未覆盖的目标表显式置为 None（单表全量重投影，含合法空集撤回清旧行）
                            pending_w4_sources: set[str] = {
                                src_k
                                for srcs in pending_publish_by_date.values()
                                for src_k in (srcs & _W4_PROPAGATE_SOURCES)
                            }
                            for srcs in list(missing_by_date.values()) + list(
                                resolved_missing_by_date.values()
                            ):
                                for src_k in srcs & _W4_PROPAGATE_SOURCES:
                                    if src_k in still_missing_w4_sources:
                                        continue
                                    tbl_k = W4_SOURCE_TO_DETAIL_TABLE.get(src_k)
                                    if tbl_k and (
                                        tbl_k not in changed_w4_by_table
                                        or src_k in pending_w4_sources
                                    ):
                                        changed_w4_by_table[tbl_k] = None

                            # 兼容外部自定义测试直接往 stock_inc_meta["updated_symbols"] 注入无分域信息的情况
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

                        # 若仅触发 W2/W4/W3 单源补缺（无新日且未补 W1 核心源）：直读父快照 Step 1–3，仅跑 Step 4–5！
                        if not recompute_w1_dates and parent_snap_dir.is_dir():
                            m4_earliest = recompute_m4_dates[0]
                            # R3-P2-09：扩大 daily_basic/daily 回查窗口至 365 日，保障长停牌/早公告减持股比例换算
                            daily_m4 = _read_raw_yearly(
                                raw_root,
                                "daily",
                                start_date=m4_earliest - timedelta(days=365),
                                end_date=compute_end_date,
                            )
                            basic_m4 = _read_raw_yearly(
                                raw_root,
                                "daily_basic",
                                start_date=m4_earliest - timedelta(days=365),
                                end_date=compute_end_date,
                            )
                            cal_open_for_m4 = self._extract_open_dates(
                                cal_df,
                                m4_earliest - timedelta(days=365),
                                compute_end_date,
                            )
                            (
                                m4_top_inst_tier,
                                m4_ready_flags,
                                m4_top_inst_missing,
                                m4_ready_dates_by_src,
                                m4_failed_dates_by_src,
                            ) = self._resolve_m4_source_readiness(
                                conn,
                                as_of_date=compute_end_date,
                                open_dates=cal_open_for_m4,
                            )
                            dirty_cs, dirty_sector_metrics, dirty_m4_payloads = (
                                self._run_step4_and_step5_from_parent(
                                    parent_snapshot_dir=parent_snap_dir,
                                    target_dates=recompute_m4_dates,
                                    as_of_date=compute_end_date,
                                    stock_basic_df=stock_basic_df,
                                    trade_cal_df=cal_df,
                                    daily_df=daily_m4,
                                    daily_basic_df=basic_m4,
                                    top_inst_tier_status=m4_top_inst_tier,
                                    source_ready_flags=m4_ready_flags or None,
                                    top_inst_missing_dates=m4_top_inst_missing or None,
                                    ready_dates_by_source=m4_ready_dates_by_src,
                                    failed_dates_by_source=m4_failed_dates_by_src,
                                    changed_w4_symbols_by_table=changed_w4_by_table,
                                    rebuild_thermometer_full=prop_plan.rebuild_thermometer_full,
                                )
                            )
                            effective_m4_payloads = (
                                {
                                    k: v
                                    for k, v in dirty_m4_payloads.items()
                                    if k not in M4_FULL_HISTORY_DETAIL_TABLES
                                }
                                if is_partial_code_subset
                                else dict(dirty_m4_payloads)
                            )
                            # R2-P0-05 双保险：未触发全历史重算温度计时，严禁以任何残窗温度计覆写父快照健康历史
                            if not prop_plan.rebuild_thermometer_full:
                                effective_m4_payloads.pop("market_thermometer", None)
                            catchup_payloads: dict[str, pl.DataFrame] = {
                                "dims/trade_cal": cal_df,
                                "daily_cross_section": dirty_cs,
                                "sector_daily_metrics": dirty_sector_metrics,
                                **effective_m4_payloads,
                            }
                            dirty_dates_list = recompute_m4_dates
                            sparse_clear_ranges: dict[str, list[date]] = {
                                "sector_daily_metrics": dirty_dates_list,
                                "symbol_details/moneyflow_margin": dirty_dates_list,
                                "symbol_details/top_list_inst": dirty_dates_list,
                                "symbol_details/block_trade": dirty_dates_list,
                            }
                            full_replace_dims: list[str] = []
                            if (
                                prop_plan.rebuild_thermometer_full
                                and "market_thermometer" in catchup_payloads
                            ):
                                full_replace_dims.append("market_thermometer")
                        else:
                            # 含新日或 W1 核心补缺：三类窗口真增量前态（正式接通 compute_price_features_incremental）+ 轻量 Step 3 RRG 直推
                            earliest_dirty = min(
                                recompute_w1_dates[0]
                                if recompute_w1_dates
                                else recompute_m4_dates[0],
                                recompute_m4_dates[0],
                            )
                            # 价格双管道前态：~460 自然日覆盖正常股 >=260 根 ACTUAL + 125 会话，长停牌股再按股定向补至 260 根 ACTUAL
                            price_warmup_start = earliest_dirty - timedelta(days=460)
                            # 5 年估值分位首批扫描下界（P0-06：仅作分批扫描起点，不截断长停牌股，
                            # 由 patch_incremental_val5y_columns 逐股向更早历史补满前 1,249 根 ACTUAL 或至已存历史起点）
                            val5y_warmup_start = earliest_dirty - timedelta(days=2300)
                            # M4/涨停/温度计衔接短窗（70 自然日 ≈ 48 官方会话，覆盖 20 日均额 / 30 日大宗 / 20 日前置形态与连板）
                            short_hist_start = earliest_dirty - timedelta(days=70)

                            # 1) R2-P2-06：仅对 [earliest_dirty, compute_end_date] 建新基础面板，
                            #    历史前态直接复读父快照 price_features_by_sym 并正式走 compute_price_features_incremental 单一入口！
                            daily_new = _read_raw_yearly(
                                raw_root,
                                "daily",
                                start_date=earliest_dirty,
                                end_date=compute_end_date,
                            )
                            adj_new = _read_raw_yearly(
                                raw_root,
                                "adj_factor",
                                start_date=earliest_dirty,
                                end_date=compute_end_date,
                            )
                            susp_new = _read_raw_yearly(
                                raw_root,
                                "suspend_d",
                                start_date=earliest_dirty,
                                end_date=compute_end_date,
                            )
                            new_base = _resolve_compute_fn("build_price_panel")(
                                trade_cal_df=cal_df,
                                stock_basic_df=stock_basic_df,
                                daily_df=daily_new,
                                adj_factor_df=adj_new,
                                suspend_d_df=susp_new,
                                start_date=earliest_dirty,
                                end_date=compute_end_date,
                                ts_codes=norm_codes,
                            )

                            prev_pf_root = parent_snap_dir / "price_features_by_sym"
                            prior_pf_win = pl.DataFrame()
                            if prev_pf_root.is_dir():
                                pf_win_files: list[Path] = []
                                for p_f in sorted(
                                    prev_pf_root.glob("year=*/part.parquet")
                                ):
                                    y_tag = p_f.parent.name
                                    if (
                                        y_tag.startswith("year=")
                                        and y_tag[5:].isdigit()
                                    ):
                                        yv = int(y_tag[5:])
                                        if (
                                            yv < price_warmup_start.year
                                            or yv > earliest_dirty.year
                                        ):
                                            continue
                                    pf_win_files.append(p_f)
                                if pf_win_files:
                                    lf_pf = _scan_parquet_relaxed(pf_win_files)
                                    if lf_pf is not None:
                                        lf_pf = lf_pf.filter(
                                            (pl.col("trade_date") >= price_warmup_start)
                                            & (pl.col("trade_date") < earliest_dirty)
                                        )
                                        if norm_codes is not None:
                                            lf_pf = lf_pf.filter(
                                                pl.col("ts_code")
                                                .cast(pl.String)
                                                .is_in(norm_codes)
                                            )
                                        prior_pf_win = lf_pf.collect()

                            # 父快照缺历史前态时安全回退从 raw/ 建前态，确保无论何种情景均统一经 compute_price_features_incremental 计算
                            if prior_pf_win.is_empty():
                                daily_pre = _read_raw_yearly(
                                    raw_root,
                                    "daily",
                                    start_date=price_warmup_start,
                                    end_date=earliest_dirty - timedelta(days=1),
                                )
                                adj_pre = _read_raw_yearly(
                                    raw_root,
                                    "adj_factor",
                                    start_date=price_warmup_start,
                                    end_date=earliest_dirty - timedelta(days=1),
                                )
                                susp_pre = _read_raw_yearly(
                                    raw_root,
                                    "suspend_d",
                                    start_date=price_warmup_start,
                                    end_date=earliest_dirty - timedelta(days=1),
                                )
                                prior_base_raw = (
                                    _resolve_compute_fn("build_price_panel")(
                                        trade_cal_df=cal_df,
                                        stock_basic_df=stock_basic_df,
                                        daily_df=daily_pre,
                                        adj_factor_df=adj_pre,
                                        suspend_d_df=susp_pre,
                                        start_date=price_warmup_start,
                                        end_date=earliest_dirty - timedelta(days=1),
                                        ts_codes=norm_codes,
                                    )
                                    if not daily_pre.is_empty()
                                    else pl.DataFrame()
                                )
                                prior_pf_win = (
                                    _resolve_compute_fn("compute_price_features_panel")(
                                        prior_base_raw
                                    )
                                    if not prior_base_raw.is_empty()
                                    else pl.DataFrame()
                                )
                                prior_base_seed = prior_base_raw
                            else:
                                prior_base_seed = prior_pf_win

                            # 长停牌/复牌股定向补齐前序 ACTUAL 根数至满 260 根（对齐 compute_price_features_incremental 260 根门槛）
                            seed_for_ext = (
                                pl.concat(
                                    [prior_base_seed, new_base], how="diagonal_relaxed"
                                )
                                if not prior_base_seed.is_empty()
                                else new_base
                            )
                            full_base_ext, long_susp_offsets = (
                                _extend_base_panel_for_long_suspended_symbols(
                                    seed_for_ext,
                                    raw_root=raw_root,
                                    parent_snap_dir=parent_snap_dir,
                                    cal_df=cal_df,
                                    stock_basic_df=stock_basic_df,
                                    price_warmup_start=price_warmup_start,
                                    earliest_dirty=earliest_dirty,
                                    min_actual_bars=260,
                                )
                            )
                            prior_base_ext = full_base_ext.filter(
                                pl.col("trade_date") < earliest_dirty
                            )

                            dirty_feats = _resolve_compute_fn(
                                "compute_price_features_incremental"
                            )(
                                prior_base_panel=prior_base_ext,
                                new_base_panel=new_base,
                                target_start_date=earliest_dirty,
                                trade_cal_df=cal_df,
                                missing_cumsum_offsets=long_susp_offsets or None,
                            )

                            # 复用父快照已算好的前导特征 + 新算 dirty_feats 拼成 all_feats（零重复算前导 300 日！）
                            all_feats = (
                                pl.concat(
                                    [
                                        prior_pf_win.with_columns(
                                            pl.col("ts_code").cast(pl.String)
                                        ),
                                        dirty_feats.with_columns(
                                            pl.col("ts_code").cast(pl.String)
                                        ),
                                    ],
                                    how="diagonal_relaxed",
                                )
                                .unique(subset=["ts_code", "trade_date"], keep="last")
                                .sort(["ts_code", "trade_date"])
                                if not prior_pf_win.is_empty()
                                else dirty_feats
                            )
                            dirty_dates_list = sorted(
                                set(dirty_feats["trade_date"].unique().to_list())
                                | set(recompute_m4_dates)
                            )

                            basic_win_short = _read_raw_yearly(
                                raw_root,
                                "daily_basic",
                                start_date=price_warmup_start,
                                end_date=compute_end_date,
                            )
                            full_cs_win, full_ext_cs_win = _resolve_compute_fn(
                                "build_daily_cross_section"
                            )(
                                price_features_df=all_feats,
                                stock_basic_df=stock_basic_df,
                                daily_basic_df=basic_win_short,
                                namechange_df=namechange_df,
                                sw_members_df=sw_mem_df,
                                trade_cal_df=cal_df,
                                target_dates=dirty_dates_list,
                                skip_valuation_pct5y=True,
                                return_extended=False,
                            )

                            # 5 年估值分位真增量轻读（R2-P1-2：常规单日直走父快照 6 列 + 40ms 倒序核，历史补缺自动回退完整 BIT 核）
                            from stock_a.pro_v2.scheduler.pipeline_steps import (
                                patch_incremental_val5y_columns,
                            )

                            full_cs_win = patch_incremental_val5y_columns(
                                full_cs_win=full_cs_win,
                                all_feats=all_feats,
                                raw_root=raw_root,
                                prev_snap_dir=parent_snap_dir,
                                active_latest_trade_date=(
                                    active.latest_trade_date
                                    if active is not None
                                    else None
                                ),
                                dirty_dates_list=dirty_dates_list,
                                val5y_warmup_start=val5y_warmup_start,
                                price_warmup_start=price_warmup_start,
                                compute_end_date=compute_end_date,
                                read_raw_yearly_fn=_read_raw_yearly,
                            )
                            full_ext_cs_win = full_cs_win

                            # 仅读 70 天短窗供 Step 2 涨停连板 / Step 4 20日资金与30日大宗 / 温度计 20 日均额衔接
                            daily_m4_win = _read_raw_yearly(
                                raw_root,
                                "daily",
                                start_date=short_hist_start,
                                end_date=compute_end_date,
                                columns=["ts_code", "trade_date", "close", "amount"],
                            )
                            stk_limit_win = _read_raw_yearly(
                                raw_root,
                                "stk_limit",
                                start_date=short_hist_start,
                                end_date=compute_end_date,
                            )
                            pf_for_dag = all_feats.filter(
                                pl.col("trade_date") >= short_hist_start
                            )

                            # R2-P1-11：彻底废除加载 825 万行父快照个股宽表！
                            # 1) 轻读父快照 L1/L2 sector_daily_metrics（~24.7 万行）直推 RRG；
                            # 2) 轻读父快照 market_thermometer（1,500 行）+ 仅 70 天短窗轻列衔接 20 日均额与 3 日宽度！
                            def _load_parent_window(
                                tbl: str,
                                cols: list[str],
                                *,
                                win_start: date | None = None,
                                win_end: date | None = None,
                                extra_filter: pl.Expr | None = None,
                            ) -> pl.DataFrame | None:
                                tdir = parent_snap_dir / tbl
                                files: list[Path] = []
                                if tdir.is_dir():
                                    for p in sorted(tdir.glob("year=*/part.parquet")):
                                        y_tag = p.parent.name
                                        if (
                                            y_tag.startswith("year=")
                                            and y_tag[5:].isdigit()
                                        ):
                                            yv = int(y_tag[5:])
                                            if (
                                                win_start is not None
                                                and yv < win_start.year
                                            ):
                                                continue
                                            if (
                                                win_end is not None
                                                and yv > win_end.year
                                            ):
                                                continue
                                        files.append(p)
                                    if not files and (tdir / "part.parquet").is_file():
                                        files = [tdir / "part.parquet"]
                                elif (parent_snap_dir / f"{tbl}.parquet").is_file():
                                    files = [parent_snap_dir / f"{tbl}.parquet"]
                                if not files:
                                    return None
                                lf = _scan_parquet_relaxed(files, columns=cols)
                                if lf is None:
                                    return None
                                if win_start is not None:
                                    lf = lf.filter(pl.col("trade_date") >= win_start)
                                if win_end is not None:
                                    lf = lf.filter(pl.col("trade_date") < win_end)
                                if extra_filter is not None:
                                    lf = lf.filter(extra_filter)
                                return lf.collect()

                            parent_sec_l12 = _load_parent_window(
                                "sector_daily_metrics",
                                [
                                    "trade_date",
                                    "sector_level",
                                    "sector_code",
                                    "member_count",
                                    "active_count",
                                    "suspended_count",
                                    "missing_count",
                                    "conflict_count",
                                    "sector_index_val",
                                ],
                                win_end=earliest_dirty,
                                extra_filter=pl.col("sector_level")
                                .cast(pl.String)
                                .is_in(["L1", "L2"]),
                            )
                            parent_thermo_df = _load_parent_window(
                                "market_thermometer",
                                [
                                    "trade_date",
                                    "raw_amount_ma20_yuan",
                                    "raw_advance_ratio",
                                    "raw_seal_rate",
                                    "raw_max_streak",
                                    "max_streak_is_lower_bound",
                                    "mkt02_breadth_delta3",
                                    "breadth_axis",
                                    "participation_axis",
                                    "pressure_axis",
                                ],
                                win_end=earliest_dirty,
                            )

                            # 仅读 70 自然日短窗父快照轻列（用于涨停前导 ST/行业、行业共性前 1 日演化与温度计 20 日均额衔接）
                            hist_cs_short = _load_parent_window(
                                "daily_cross_section",
                                [
                                    "trade_date",
                                    "ts_code",
                                    "bar_state",
                                    "is_research_universe",
                                    "is_bj",
                                    "is_st",
                                    "is_delisting_period",
                                    "sw_l1_code",
                                    "sw_l2_code",
                                    "sw_l3_code",
                                    "pct_chg",
                                    "raw_amount",
                                    "amount_ratio20",
                                ],
                                win_start=short_hist_start,
                                win_end=earliest_dirty,
                            )
                            if (
                                hist_cs_short is not None
                                and not hist_cs_short.is_empty()
                            ):
                                ext_cs_for_dag = pl.concat(
                                    [
                                        hist_cs_short.with_columns(
                                            pl.col("ts_code").cast(pl.String)
                                        ),
                                        full_ext_cs_win.with_columns(
                                            pl.col("ts_code").cast(pl.String)
                                        ),
                                    ],
                                    how="diagonal_relaxed",
                                ).unique(subset=["trade_date", "ts_code"], keep="last")
                            else:
                                ext_cs_for_dag = full_ext_cs_win

                            # 兜底：若父快照缺失 market_thermometer（罕见旧无温度计快照），回退加载轻历史
                            if parent_thermo_df is None or parent_thermo_df.is_empty():
                                hist_cs_thermo = _load_parent_window(
                                    "daily_cross_section",
                                    [
                                        "trade_date",
                                        "ts_code",
                                        "bar_state",
                                        "is_research_universe",
                                        "is_bj",
                                        "is_delisting_period",
                                        "pct_chg",
                                        "raw_amount",
                                        "amount_ratio20",
                                    ],
                                    win_end=earliest_dirty,
                                )
                                hist_pf_thermo = _load_parent_window(
                                    "price_features_by_sym",
                                    [
                                        "trade_date",
                                        "ts_code",
                                        "bar_state",
                                        "amount_ratio20",
                                    ],
                                    win_end=earliest_dirty,
                                )
                                hist_le_thermo = _load_parent_window(
                                    "limit_events",
                                    [
                                        "trade_date",
                                        "ts_code",
                                        "limit_regime_status",
                                        "is_limit_up",
                                        "is_broken_limit_up",
                                        "is_limit_down",
                                        "streak_days",
                                        "streak_status",
                                    ],
                                    win_end=earliest_dirty,
                                )
                                hist_lds_thermo = _load_parent_window(
                                    "limit_daily_status",
                                    [
                                        "trade_date",
                                        "ts_code",
                                        "limit_regime_status",
                                        "is_limit_down",
                                    ],
                                    win_end=earliest_dirty,
                                )
                                hist_lc_thermo = _load_parent_window(
                                    "limit_board_coverage_day",
                                    ["trade_date", "board_group", "n_total"],
                                    win_end=earliest_dirty,
                                )
                            else:
                                hist_cs_thermo = hist_cs_short
                                hist_pf_thermo = None
                                hist_le_thermo = None
                                hist_lds_thermo = None
                                hist_lc_thermo = None

                            cal_open_for_m4 = self._extract_open_dates(
                                cal_df, short_hist_start, compute_end_date
                            )
                            (
                                m4_top_inst_tier,
                                m4_ready_flags,
                                m4_top_inst_missing,
                                m4_ready_dates_by_src,
                                m4_failed_dates_by_src,
                            ) = self._resolve_m4_source_readiness(
                                conn,
                                as_of_date=compute_end_date,
                                open_dates=cal_open_for_m4,
                            )

                            dag_out = self._run_v3_linear_dag_pipeline(
                                price_features_df=pf_for_dag,
                                cross_section_df=full_cs_win,
                                extended_cs_df=ext_cs_for_dag,
                                stock_basic_df=stock_basic_df,
                                sw_members_df=sw_mem_df,
                                sw_classify_df=sw_cls_df_all,
                                stk_limit_df=stk_limit_win,
                                trade_cal_df=cal_df,
                                as_of_date=compute_end_date,
                                target_dates=dirty_dates_list,
                                daily_df=daily_m4_win,
                                daily_basic_df=basic_win_short,
                                warmup_start=short_hist_start,
                                include_empty_m4=False,
                                include_empty_full_history_details=(
                                    not is_partial_code_subset
                                ),
                                top_inst_tier_status=m4_top_inst_tier,
                                source_ready_flags=m4_ready_flags or None,
                                top_inst_missing_dates=m4_top_inst_missing or None,
                                ready_dates_by_source=m4_ready_dates_by_src,
                                failed_dates_by_source=m4_failed_dates_by_src,
                                changed_w4_symbols_by_table=changed_w4_by_table,
                                parent_snapshot_dir=parent_snap_dir,
                                thermometer_full_history=True,
                                thermometer_hist_cs_df=hist_cs_thermo,
                                thermometer_hist_pf_df=hist_pf_thermo,
                                thermometer_hist_limit_events_df=hist_le_thermo,
                                thermometer_hist_limit_states_df=hist_lds_thermo,
                                thermometer_hist_limit_cov_df=hist_lc_thermo,
                                parent_sector_metrics_df=parent_sec_l12,
                                parent_thermometer_df=parent_thermo_df,
                                thermometer_recompute_from_date=(
                                    earliest_dirty
                                    if (
                                        parent_thermo_df is not None
                                        and not parent_thermo_df.is_empty()
                                    )
                                    else None
                                ),
                            )

                            effective_m4_payloads = (
                                {
                                    k: v
                                    for k, v in dag_out.m4_payloads.items()
                                    if k not in M4_FULL_HISTORY_DETAIL_TABLES
                                }
                                if is_partial_code_subset
                                else dag_out.m4_payloads
                            )
                            catchup_payloads = {
                                "dims/trade_cal": cal_df,
                                "price_features_by_sym": dirty_feats,
                                "daily_cross_section": dag_out.daily_cross_section,
                                "limit_events": dag_out.limit_events,
                                "limit_daily_status": dag_out.limit_daily_status,
                                "limit_board_coverage_day": dag_out.limit_board_coverage_day,
                                "sector_daily_metrics": dag_out.sector_daily_metrics,
                                **effective_m4_payloads,
                            }
                            sparse_clear_ranges = {
                                "limit_events": dirty_dates_list,
                                "limit_daily_status": dirty_dates_list,
                                "limit_board_coverage_day": dirty_dates_list,
                                "sector_daily_metrics": dirty_dates_list,
                                "symbol_details/moneyflow_margin": dirty_dates_list,
                                "symbol_details/top_list_inst": dirty_dates_list,
                                "symbol_details/block_trade": dirty_dates_list,
                            }
                            full_replace_dims = []
                            if "market_thermometer" in catchup_payloads:
                                full_replace_dims.append("market_thermometer")

                        if not is_partial_code_subset and not stock_basic_df.is_empty():
                            catchup_payloads["dims/stock_basic"] = stock_basic_df
                            full_replace_dims.append("dims/stock_basic")
                            alias_df = build_security_alias_map_df(
                                stock_basic_df, namechange_df=namechange_df
                            )
                            if not alias_df.is_empty():
                                catchup_payloads["dims/security_alias_map"] = alias_df
                                full_replace_dims.append("dims/security_alias_map")
                        if not is_partial_code_subset and not namechange_df.is_empty():
                            catchup_payloads["dims/namechange"] = namechange_df
                            full_replace_dims.append("dims/namechange")
                        if not sw_cls_refreshed.is_empty():
                            catchup_payloads["dims/sw_industry_classify"] = (
                                sw_cls_refreshed
                            )
                            full_replace_dims.append("dims/sw_industry_classify")
                        if not sw_mem_refreshed.is_empty():
                            catchup_payloads["dims/sw_industry_members"] = (
                                sw_mem_refreshed
                            )
                            full_replace_dims.append("dims/sw_industry_members")
                        elif sw_mem_changed and not sw_mem_df.is_empty():
                            # P0-01 跨重启恢复：上次已落盘 raw/sw_industry_members 且置 pending_publish，
                            # 本轮未重新拉到新表时仍须用已读 raw 维表写入新快照，防漏发却被核销
                            catchup_payloads["dims/sw_industry_members"] = sw_mem_df
                            full_replace_dims.append("dims/sw_industry_members")
                        if (
                            sw_mem_changed
                            and "dims/sw_industry_members" not in catchup_payloads
                        ):
                            published_source_keys_to_clear = {
                                k
                                for k in published_source_keys_to_clear
                                if not (
                                    k[1] == "W0_PREOPEN"
                                    and k[2] == "sw_industry_members"
                                )
                            }
                        if not tdx_gn_df.is_empty():
                            catchup_payloads["tdx_gn_today_only"] = tdx_gn_df
                            full_replace_dims.append("tdx_gn_today_only")

                        full_replace_m4_details: list[str] = (
                            [
                                t
                                for t in M4_FULL_HISTORY_DETAIL_TABLES
                                if t in catchup_payloads
                            ]
                            if not is_partial_code_subset
                            else []
                        )
                        from stock_a.pro_v2.scheduler.catchup_planner import (
                            filter_published_source_keys_by_coverage,
                        )

                        published_source_keys_to_clear = (
                            filter_published_source_keys_by_coverage(
                                published_source_keys_to_clear,
                                catchup_payloads=catchup_payloads,
                                sparse_clear_ranges=sparse_clear_ranges,
                                full_replace_allow_empty_tables=full_replace_m4_details,
                                published_w1_dates=set(recompute_w1_dates)
                                if "price_features_by_sym" in catchup_payloads
                                else set(),
                                published_m4_dates=set(dirty_dates_list),
                                still_missing_by_date=still_missing_by_date,
                                w4_source_to_detail_table=W4_SOURCE_TO_DETAIL_TABLE,
                            )
                        )
                        # R3-P1-11：纯计算完毕，重新获取短时排他发布锁并复核活跃快照序号未被并发改写
                        if not lock_held:
                            lock_ctx = publish_lock_guard(conn)
                            lock_ctx.__enter__()
                            lock_held = True
                        cur_active_chk = get_active_snapshot(conn)
                        if (
                            cur_active_chk is None
                            or cur_active_chk.snapshot_seq != active.snapshot_seq
                        ):
                            raise RuntimeError(
                                "SNAPSHOT_CONFLICT_RETRY_REQUIRED: 补日计算期间活跃快照已被并发更新，请重试"
                            )
                        final_status = (
                            "SUCCESS" if not still_missing else "WAIT_SOURCE_READY"
                        )
                        repair_note = (
                            f"；历史补缺涉及 {prop_plan.pending_watch_pool_repair_range[0].isoformat()}.."
                            f"{prop_plan.pending_watch_pool_repair_range[1].isoformat()}（观察池历史日轨已隔离，需显式纠错入口重算）"
                            if prop_plan.pending_watch_pool_repair_range is not None
                            else ""
                        )
                        backfill_day_count = len(
                            set(missing_by_date) | set(resolved_missing_by_date)
                        )
                        touched_srcs = sorted(
                            {
                                s
                                for d_m, s_set in resolved_missing_by_date.items()
                                if d_m < compute_end_date
                                for s in s_set
                            }
                        )
                        summary_box: dict[str, Any] = {"summary": "", "elapsed_ms": 0}

                        def _atomic_catchup_commit_cb(
                            pg_c: psycopg.Connection[Any],
                            seq_val: int,
                            _snap_name: str,
                        ) -> None:
                            # P0-01：与活跃快照指针切换同事务绑定 snapshot_seq 并核销待重算范围
                            if published_source_keys_to_clear:
                                mark_wave_sources_published(
                                    pg_c,
                                    snapshot_seq=seq_val,
                                    published_keys=published_source_keys_to_clear,
                                )
                            if prop_plan.pending_watch_pool_repair_range is not None:
                                r_start, r_end = (
                                    prop_plan.pending_watch_pool_repair_range
                                )
                                record_watch_pool_pending_repair(
                                    pg_c,
                                    start_date=r_start,
                                    end_date=r_end,
                                    source_job_run_id=job_id,
                                    snapshot_seq=seq_val,
                                    reason=(
                                        f"历史单源补缺({', '.join(touched_srcs) or 'BACKFILL'}) "
                                        f"涉及 {r_start.isoformat()}..{r_end.isoformat()}"
                                    ),
                                )
                            cur_elapsed = int((time.perf_counter() - t0) * 1000)
                            cur_summary = (
                                f"一键补日完成：处理 {len(dirty_dates_list)} 个受影响交易日"
                                f"（新增 {len(new_dates)} 日，补缺/待发 {backfill_day_count} 日），"
                                f"快照 seq={seq_val}"
                                + (
                                    f"，仍有 {len(still_missing)} 项单源待补"
                                    if still_missing
                                    else "，全部核心源齐全"
                                )
                                + repair_note
                            )
                            summary_box["elapsed_ms"] = cur_elapsed
                            summary_box["summary"] = cur_summary
                            finish_job_run(
                                pg_c,
                                job_run_id=job_id,
                                status=final_status,
                                elapsed_ms=cur_elapsed,
                                snapshot_seq_after=seq_val,
                                summary_text=cur_summary,
                                schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                                coverage_start_date=dirty_dates_list[0]
                                if dirty_dates_list
                                else None,
                                coverage_end_date=latest_td,
                            )

                        pub = self.snapshot_manager.publish_snapshot(
                            conn,
                            table_payloads=catchup_payloads,
                            write_mode="UPSERT_DATES",
                            clear_ranges=sparse_clear_ranges,
                            full_replace_tables=full_replace_dims,
                            full_replace_allow_empty_tables=full_replace_m4_details,
                            latest_trade_date=latest_td,
                            job_run_id=job_id,
                            probe_dsn=self.dsn,
                            schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
                            before_commit_cb=_atomic_catchup_commit_cb,
                        )
                        elapsed_ms = (
                            int(summary_box["elapsed_ms"])
                            if summary_box["summary"]
                            else int((time.perf_counter() - t0) * 1000)
                        )
                        summary = summary_box["summary"] or (
                            f"一键补日完成：处理 {len(dirty_dates_list)} 个受影响交易日"
                            f"（新增 {len(new_dates)} 日，补缺/待发 {backfill_day_count} 日），"
                            f"快照 seq={pub.snapshot_seq}" + repair_note
                        )
                        result_obj = OrchestratorRunResult(
                            job_run_id=job_id,
                            job_kind="DAILY_CATCHUP",
                            status=final_status,
                            processed_dates=tuple(valid_dirty_targets),
                            snapshot_seq=pub.snapshot_seq,
                            snapshot_dir=pub.snapshot_dir,
                            missing_sources=tuple(still_missing),
                            elapsed_ms=elapsed_ms,
                            summary=summary,
                            pending_watch_pool_repair_range=prop_plan.pending_watch_pool_repair_range,
                        )
                        sync_as_of = latest_td
                    else:
                        result_obj = early_res
                        sync_as_of = active.latest_trade_date

                # P0-28：无论是否有新日，释锁后均同步观察池日轨（覆盖盘后/历史入池与无新日早退）
                if lock_held:
                    lock_ctx.__exit__(None, None, None)
                    lock_held = False
                return self._sync_watch_pool_after_publish(
                    conn, result_obj=result_obj, as_of_date=sync_as_of
                )
            except Exception as exc:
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
                        )
                        conn.commit()
                raise
            finally:
                if lock_held:
                    with suppress(Exception):
                        lock_ctx.__exit__(None, None, None)
                    lock_held = False

    def start_async(
        self,
        *,
        mode: str,
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        """在后台单写者线程启动初始化或一键补日（防止 HTTP 阻塞与并发写冲突）。"""
        with self._bg_lock:
            if self._bg_thread is not None and self._bg_thread.is_alive():
                return {
                    "ok": False,
                    "code": "JOB_ALREADY_RUNNING",
                    "message": "已有 V2 数据任务正在运行，请等待完成",
                }
            target_fn = (
                self.run_minimal_init
                if mode == "INITIALIZE"
                else self.run_daily_catchup
            )

            self._last_async_error = None

            def _runner() -> None:
                try:
                    target_fn(**kwargs)
                except Exception as exc:
                    self._last_async_error = f"{type(exc).__name__}: {str(exc)[:400]}"

            th = threading.Thread(
                target=_runner, name=f"pro_v2_{mode.lower()}", daemon=True
            )
            self._bg_thread = th
            th.start()
            return {
                "ok": True,
                "started": True,
                "mode": mode,
                "message": "任务已提交后台执行，请通过状态接口查看进度",
            }

    @staticmethod
    def _extract_open_dates(
        cal_df: pl.DataFrame, start_date: date, end_date: date
    ) -> list[date]:
        if cal_df.is_empty() or start_date > end_date:
            return []
        df = cal_df
        if "exchange" in df.columns:
            df = df.filter(
                pl.col("exchange").is_null()
                | (
                    pl.col("exchange").cast(pl.String, strict=False).str.to_uppercase()
                    == "SSE"
                )
            )
        return (
            df.filter(
                (pl.col("is_open") == 1)
                & (pl.col("trade_date") >= start_date)
                & (pl.col("trade_date") <= end_date)
            )
            .select("trade_date")
            .unique()
            .sort("trade_date")["trade_date"]
            .to_list()
        )

    def _run_v3_linear_dag_pipeline(self, **kwargs: Any) -> Any:
        from stock_a.pro_v2.scheduler.pipeline_steps import (
            run_v3_linear_dag_pipeline,
        )

        return run_v3_linear_dag_pipeline(self, **kwargs)

    def _run_step4_and_step5_from_parent(self, **kwargs: Any) -> Any:
        from stock_a.pro_v2.scheduler.pipeline_steps import (
            run_step4_and_step5_from_parent,
        )

        return run_step4_and_step5_from_parent(self, **kwargs)

    def _fetch_and_record_w0_w1_for_date(
        self,
        conn: psycopg.Connection[Any],
        *,
        fetcher: Any,
        trade_date: date,
        expected_pool: int,
        ts_codes: list[str] | None,
        only_sources: set[str] | None,
        stock_basic_df: pl.DataFrame | None = None,
    ) -> list[dict[str, Any]]:
        from stock_a.pro_v2.scheduler.w0_w1_fetcher import (
            fetch_and_record_w0_w1_for_date,
        )

        return fetch_and_record_w0_w1_for_date(
            self,
            conn,
            fetcher=fetcher,
            trade_date=trade_date,
            expected_pool=expected_pool,
            ts_codes=ts_codes,
            only_sources=only_sources,
            stock_basic_df=stock_basic_df,
        )


__all__ = [
    "BackfillPropagationPlan",
    "OrchestratorRunResult",
    "W1_CORE_SOURCES",
    "WaveOrchestrator",
    "expand_backfill_propagation_dates",
]
