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
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.client.tushare_market_fetcher import (
    TushareMarketFetcher,
    TushareProClient,
    normalize_ts_code,
)
from stock_a.pro_v2.compute.core_profile import build_daily_cross_section
from stock_a.pro_v2.compute.limit_commonality_engine import (
    OUTCOME_HORIZONS,
)

_ALL_MATURED_MASK = (1 << len(OUTCOME_HORIZONS)) - 1
from stock_a.pro_v2.compute.price_features import (
    build_price_panel,
    compute_price_features_incremental,
    compute_price_features_panel,
)
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.lake.snapshot_manager import SnapshotManager
from stock_a.pro_v2.scheduler.pg_state import (
    PRO_V2_PUBLISH_LOCK_KEY,
    connect_v2,
    create_job_run,
    finish_job_run,
    get_active_snapshot,
    list_job_runs,
    list_missing_wave_sources,
    publish_lock_guard,
)

W1_CORE_SOURCES: tuple[str, ...] = ("daily", "adj_factor", "daily_basic")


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
                        error_message = '进程重启或异常中断，已自动收敛为可重试状态'
                    WHERE status = 'RUNNING'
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
                        error_message = '进程重启或异常中断，已自动收敛为可重试状态'
                    WHERE status = 'RUNNING'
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
    ) -> tuple[str, dict[str, bool], set[date]]:
        """从 stock.wave_source_status 汇总 M4 各源真实就绪态，严禁把失败/失权源误判为 CLEAR。"""
        tracked_m4 = (
            "pledge_stat",
            "stk_holdertrade",
            "block_trade",
            "repurchase",
            "stk_holdernumber",
            "dividend",
            "top_inst",
        )
        recent_5 = [d for d in sorted(open_dates) if d <= as_of_date][-5:]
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

        ready_ok = {"READY", "LEGALLY_EMPTY"}
        source_ready_flags: dict[str, bool] = {}
        for src in (
            "pledge_stat",
            "stk_holdertrade",
            "block_trade",
            "repurchase",
            "stk_holdernumber",
            "dividend",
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
                if st is not None and st not in ready_ok:
                    top_inst_missing.add(d)
            if (
                not top_inst_statuses
                and latest_by_src.get("top_inst") is not None
                and latest_by_src["top_inst"] not in ready_ok
            ):
                top_inst_missing.update(recent_5)

        return top_inst_tier_status, source_ready_flags, top_inst_missing

    def plan_daily_catchup(self, *, target_end_date: date) -> dict[str, Any]:
        """纯只读日更计划预览（不发网络请求、不改库）：展示断档日、跨年标记与单源缺口清单。"""
        from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import ALL_TRACKED_WAVE_CODES

        with connect_v2(config=self.config, dsn=self.dsn, read_only=True) as conn:
            active = get_active_snapshot(conn)
            if active is None or active.latest_trade_date is None:
                return {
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

            raw_root = self.config.raw_root
            cal_df = _read_raw_single(raw_root, "trade_cal.parquet")
            new_dates = self._extract_open_dates(
                cal_df, active.latest_trade_date + timedelta(days=1), target_end_date
            )
            missing_rows = list_missing_wave_sources(
                conn, end_date=target_end_date, wave_codes=ALL_TRACKED_WAVE_CODES
            )
            missing_by_date: dict[date, list[dict[str, str]]] = {}
            for m in missing_rows:
                missing_by_date.setdefault(m["trade_date"], []).append(
                    {
                        "wave_code": str(m["wave_code"]),
                        "source_name": str(m["source_name"]),
                        "status": str(m["status"]),
                    }
                )

            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM stock.wave_source_status
                    WHERE trade_date <= %s
                      AND status IN ('READY', 'LEGALLY_EMPTY')
                    """,
                    (target_end_date,),
                )
                skipped_ready = int(cur.fetchone()[0])

        crosses_year = any(d.year != active.latest_trade_date.year for d in new_dates)
        return {
            "initialized": True,
            "can_run": bool(new_dates or missing_by_date),
            "latest_trade_date": active.latest_trade_date.isoformat(),
            "target_end_date": target_end_date.isoformat(),
            "new_dates": [d.isoformat() for d in new_dates],
            "new_date_count": len(new_dates),
            "crosses_year_boundary": crosses_year,
            "missing_source_dates": [
                {"trade_date": d.isoformat(), "sources": srcs}
                for d, srcs in sorted(missing_by_date.items())
            ],
            "missing_source_count": len(missing_rows),
            "skipped_ready_sources_count": skipped_ready,
            "waves_covered": list(ALL_TRACKED_WAVE_CODES),
            "summary": (
                f"预计补齐 {len(new_dates)} 个断档新日"
                f"{'（含跨年）' if crosses_year else ''}、"
                f"{len(missing_by_date)} 个历史单源缺口日（共 {len(missing_rows)} 项），"
                f"自动跳过 {skipped_ready} 项已就绪源"
            ),
        }

    @staticmethod
    def _resolve_latest_ready_date(
        conn: psycopg.Connection[Any],
        candidate_dates: list[date],
        fallback: date | None,
    ) -> date | None:
        """从 wave_source_status 精确核验同时具备 daily 与 adj_factor READY 的最新交易日，杜绝虚推。"""
        if not candidate_dates:
            return fallback
        with conn.cursor() as cur:
            cur.execute(
                "SELECT trade_date, COUNT(DISTINCT source_name) "
                "FROM stock.wave_source_status "
                "WHERE wave_code = 'W1' AND source_name IN ('daily', 'adj_factor') "
                "AND status = 'READY' AND trade_date = ANY(%s) "
                "GROUP BY trade_date",
                (candidate_dates,),
            )
            ready_days = [r[0] for r in cur.fetchall() if int(r[1]) == 2]
        if not ready_days:
            return fallback
        best = max(ready_days)
        return max(fallback, best) if fallback is not None else best

    def is_running_async(self) -> bool:
        with self._bg_lock:
            return self._bg_thread is not None and self._bg_thread.is_alive()

    def get_initialize_status(self) -> dict[str, Any]:
        """返回数据湖当前初始化状态、最新快照、最近任务与未齐源摘要。"""
        with connect_v2(config=self.config, dsn=self.dsn, read_only=True) as conn:
            active = get_active_snapshot(conn)
            runs = list_job_runs(conn, limit=10)
            missing = list_missing_wave_sources(conn)
        return {
            "ok": True,
            "initialized": active is not None,
            "active_snapshot_dir": active.active_snapshot_dir if active else None,
            "snapshot_seq": active.snapshot_seq if active else 0,
            "latest_trade_date": (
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
    ) -> OrchestratorRunResult:
        """执行空湖最小初始化路径（支持小样本与指定区间）：拉取基础维表 + W0/W1 行情 → 计算 → 原子发布。"""
        t0 = time.perf_counter()
        if start_date > end_date:
            raise ValueError(f"初始化日期区间非法：{start_date} > {end_date}")
        norm_codes = (
            sorted({normalize_ts_code(c) for c in ts_codes}) if ts_codes else None
        )
        fetcher = self._get_fetcher()

        with connect_v2(config=self.config, dsn=self.dsn, read_only=False) as conn:
            job_id = create_job_run(
                conn,
                job_kind="MINIMAL_INIT",
                wave_code="W1",
                target_trade_date=end_date,
                summary_text=f"最小初始化 {start_date.isoformat()}..{end_date.isoformat()}",
            )
            conn.commit()

            try:
                with publish_lock_guard(conn):
                    # 1. 拉取基础维表：trade_cal 超前 40 天以覆盖周/月闭合性校验
                    cal_end = end_date + timedelta(days=40)
                    cal_df = fetcher.fetch_trade_cal(start_date, cal_end)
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
                    if (
                        norm_codes is not None
                        and not namechange_df.is_empty()
                        and "ts_code" in namechange_df.columns
                    ):
                        namechange_df = namechange_df.filter(
                            pl.col("ts_code").cast(pl.String).is_in(norm_codes)
                        )

                    sw_cls_df = pl.DataFrame()
                    sw_mem_df = pl.DataFrame()
                    if fetch_sw_industry and hasattr(
                        fetcher, "fetch_sw_industry_classify"
                    ):
                        sw_cls_df = fetcher.fetch_sw_industry_classify()
                        if hasattr(fetcher, "fetch_sw_industry_members"):
                            sw_mem_df = fetcher.fetch_sw_industry_members(sw_cls_df)

                    # 合并维表入 raw/（显式传 api_name 确保申万目录与成分按合同去重）
                    self.snapshot_manager.merge_df_into_raw(conn, "trade_cal", cal_df)
                    self.snapshot_manager.merge_df_into_raw(
                        conn,
                        "stock_basic",
                        stock_basic_df,
                        replace_scope="full_table"
                        if norm_codes is not None
                        else "dedup_merge",
                    )
                    if not namechange_df.is_empty():
                        self.snapshot_manager.merge_df_into_raw(
                            conn, "namechange", namechange_df
                        )
                    if not sw_cls_df.is_empty():
                        self.snapshot_manager.merge_df_into_raw(
                            conn,
                            "sw_industry_classify",
                            sw_cls_df,
                            api_name="index_classify",
                        )
                    if not sw_mem_df.is_empty():
                        self.snapshot_manager.merge_df_into_raw(
                            conn,
                            "sw_industry_members",
                            sw_mem_df,
                            api_name="index_member_all",
                            replace_scope="full_table",
                        )

                    # 2. 解析目标区间内的官方开市日并逐日执行 W0/W1 采集
                    open_dates = self._extract_open_dates(cal_df, start_date, end_date)
                    expected_pool = stock_basic_df.height
                    missing_records: list[dict[str, Any]] = []

                    for td in open_dates:
                        day_missing = self._fetch_and_record_w0_w1_for_date(
                            conn,
                            fetcher=fetcher,
                            trade_date=td,
                            expected_pool=expected_pool,
                            ts_codes=norm_codes,
                            only_sources=None,
                        )
                        missing_records.extend(day_missing)

                    # 3. 从 raw/ 读取并执行 07 + 08 计算引擎
                    raw_root = self.config.raw_root
                    daily_all = _read_raw_yearly(
                        raw_root, "daily", start_date=start_date, end_date=end_date
                    )
                    adj_all = _read_raw_yearly(
                        raw_root, "adj_factor", start_date=start_date, end_date=end_date
                    )
                    basic_all = _read_raw_yearly(
                        raw_root,
                        "daily_basic",
                        start_date=start_date,
                        end_date=end_date,
                    )
                    susp_all = _read_raw_yearly(
                        raw_root, "suspend_d", start_date=start_date, end_date=end_date
                    )

                    base_panel = build_price_panel(
                        trade_cal_df=cal_df,
                        stock_basic_df=stock_basic_df,
                        daily_df=daily_all,
                        adj_factor_df=adj_all,
                        suspend_d_df=susp_all,
                        start_date=start_date,
                        end_date=end_date,
                        ts_codes=norm_codes,
                    )
                    price_feats = compute_price_features_panel(base_panel)
                    cross_section, extended_cs = build_daily_cross_section(
                        price_features_df=price_feats,
                        stock_basic_df=stock_basic_df,
                        daily_basic_df=basic_all,
                        namechange_df=namechange_df,
                        sw_members_df=sw_mem_df,
                        trade_cal_df=cal_df,
                    )
                    stk_limit_all = _read_raw_yearly(
                        raw_root, "stk_limit", start_date=start_date, end_date=end_date
                    )
                    (
                        m4_top_inst_tier,
                        m4_ready_flags,
                        m4_top_inst_missing,
                    ) = self._resolve_m4_source_readiness(
                        conn, as_of_date=end_date, open_dates=open_dates
                    )
                    (
                        cross_section,
                        limit_events_df,
                        limit_cov_df,
                        sector_metrics_df,
                        r03_baskets_df,
                        d1_anchors_df,
                        d2_states_df,
                        radar_events_df,
                        near_miss_df,
                        m4_payloads,
                    ) = self._run_limit_and_sector_pipeline(
                        price_features_df=price_feats,
                        cross_section_df=cross_section,
                        extended_cs_df=extended_cs,
                        stock_basic_df=stock_basic_df,
                        sw_members_df=sw_mem_df,
                        stk_limit_df=stk_limit_all,
                        trade_cal_df=cal_df,
                        as_of_date=end_date,
                        prior_baskets_df=None,
                        target_dates=None,
                        daily_df=daily_all,
                        daily_basic_df=basic_all,
                        warmup_start=start_date,
                        include_empty_m4=True,
                        top_inst_tier_status=m4_top_inst_tier,
                        source_ready_flags=m4_ready_flags or None,
                        top_inst_missing_dates=m4_top_inst_missing or None,
                    )

                    latest_td = self._resolve_latest_ready_date(
                        conn, open_dates, fallback=None
                    )
                    payloads: dict[str, pl.DataFrame] = {
                        "dims/trade_cal": cal_df,
                        "dims/stock_basic": stock_basic_df,
                        "price_features_by_sym": price_feats,
                        "daily_cross_section": cross_section,
                        "limit_events": limit_events_df,
                        "limit_board_coverage_day": limit_cov_df,
                        "sector_daily_metrics": sector_metrics_df,
                        "r03_frozen_baskets": r03_baskets_df,
                        "d1_structure_anchors": d1_anchors_df,
                        "d2_episode_state": d2_states_df,
                        "stock_radar_events": radar_events_df,
                        "stock_near_miss": near_miss_df,
                        **m4_payloads,
                    }
                    if not namechange_df.is_empty():
                        payloads["dims/namechange"] = namechange_df
                    if not sw_cls_df.is_empty():
                        payloads["dims/sw_industry_classify"] = sw_cls_df
                    if not sw_mem_df.is_empty():
                        payloads["dims/sw_industry_members"] = sw_mem_df

                    pub = self.snapshot_manager.publish_snapshot(
                        conn,
                        table_payloads=payloads,
                        write_mode="FULL_PARTITION",
                        latest_trade_date=latest_td,
                        job_run_id=job_id,
                    )

                    elapsed_ms = int((time.perf_counter() - t0) * 1000)
                    final_status = (
                        "SUCCESS" if not missing_records else "WAIT_SOURCE_READY"
                    )
                    summary = (
                        f"初始化完成：{len(open_dates)} 个交易日，{stock_basic_df.height} 只证券，"
                        f"快照 seq={pub.snapshot_seq}"
                        + (
                            f"，尚有 {len(missing_records)} 项单源待补"
                            if missing_records
                            else "，核心 W0/W1 齐全"
                        )
                    )
                    finish_job_run(
                        conn,
                        job_run_id=job_id,
                        status=final_status,
                        elapsed_ms=elapsed_ms,
                        snapshot_seq_after=pub.snapshot_seq,
                        summary_text=summary,
                    )
                    conn.commit()
                    return OrchestratorRunResult(
                        job_run_id=job_id,
                        job_kind="MINIMAL_INIT",
                        status=final_status,
                        processed_dates=tuple(open_dates),
                        snapshot_seq=pub.snapshot_seq,
                        snapshot_dir=pub.snapshot_dir,
                        missing_sources=tuple(missing_records),
                        elapsed_ms=elapsed_ms,
                        summary=summary,
                    )
            except Exception as exc:
                elapsed_ms = int((time.perf_counter() - t0) * 1000)
                if not conn.closed:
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

    def run_daily_catchup(
        self,
        *,
        target_end_date: date,
        ts_codes: list[str] | None = None,
        include_extended_waves: bool = True,
    ) -> OrchestratorRunResult:
        """一键补日：自动补齐断档新交易日（含跨年）与 wave_source_status 中全五波段历史单源缺口。"""
        from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import (
            ALL_TRACKED_WAVE_CODES,
            fetch_w1_index_for_date,
            fetch_w2_for_date,
            fetch_w3_for_date,
            fetch_w4_for_date_range,
        )

        self._cancel_event.clear()
        t0 = time.perf_counter()
        norm_codes = (
            sorted({normalize_ts_code(c) for c in ts_codes}) if ts_codes else None
        )
        fetcher = self._get_fetcher()
        fin_fetcher = self._get_fin_fetcher() if include_extended_waves else None

        with connect_v2(config=self.config, dsn=self.dsn, read_only=False) as conn:
            job_id: int | None = None
            try:
                with publish_lock_guard(conn):
                    # 必须在发布锁内先收敛上次异常残留的僵尸 RUNNING 记录，杜绝跨进程误杀
                    self.recover_interrupted_jobs(conn)
                    # 必须在发布锁内读取 active_snapshot，彻底消除跨进程 TOCTOU 竞态
                    active = get_active_snapshot(conn)
                    if active is None or active.latest_trade_date is None:
                        raise RuntimeError(
                            "数据湖尚未初始化，请先执行初始化后再运行一键补日"
                        )

                    job_id = create_job_run(
                        conn,
                        job_kind="DAILY_CATCHUP",
                        wave_code="W1",
                        target_trade_date=target_end_date,
                        summary_text=f"一键补日至 {target_end_date.isoformat()}",
                    )
                    conn.commit()

                    raw_root = self.config.raw_root
                    # 1) 刷新日历（确保覆盖到 target_end_date + 40 天）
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
                    stock_basic_full = _read_raw_single(raw_root, "stock_basic.parquet")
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

                    # 2) 识别两类待处理日期：
                    #    A. latest_trade_date 之后的断档新交易日（含跨年）
                    #    B. wave_source_status 中历史未齐单源所在交易日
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
                    missing_by_date: dict[date, set[str]] = {}
                    missing_by_date_wave: dict[tuple[date, str], set[str]] = {}
                    for m in missing_rows:
                        missing_by_date.setdefault(m["trade_date"], set()).add(
                            m["source_name"]
                        )
                        missing_by_date_wave.setdefault(
                            (m["trade_date"], str(m["wave_code"])), set()
                        ).add(m["source_name"])

                    all_target_dates = sorted(set(new_dates) | set(missing_by_date))
                    if not all_target_dates:
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                        summary = f"数据已最新至 {active.latest_trade_date.isoformat()}，无断档或单源缺口"
                        finish_job_run(
                            conn,
                            job_run_id=job_id,
                            status="SUCCESS",
                            elapsed_ms=elapsed_ms,
                            snapshot_seq_after=active.snapshot_seq,
                            summary_text=summary,
                        )
                        conn.commit()
                        return OrchestratorRunResult(
                            job_run_id=job_id,
                            job_kind="DAILY_CATCHUP",
                            status="SUCCESS",
                            processed_dates=(),
                            snapshot_seq=active.snapshot_seq,
                            snapshot_dir=active.active_snapshot_dir,
                            missing_sources=(),
                            elapsed_ms=elapsed_ms,
                            summary=summary,
                        )

                    # 3) 按日期升序逐日补拉：历史缺口日仅补拉缺失源，不重拉无缺源
                    expected_pool = stock_basic_df.height
                    still_missing: list[dict[str, Any]] = []
                    new_date_set = set(new_dates)
                    cancelled = False
                    prev_cal_anchor = active.latest_trade_date
                    for td in all_target_dates:
                        if self._cancel_event.is_set():
                            cancelled = True
                            break
                        is_new_day = td in new_date_set
                        w0_w1_miss = missing_by_date_wave.get(
                            (td, "W0_EOD_VERIFY"), set()
                        ) | missing_by_date_wave.get((td, "W1"), set())
                        # 仅当新交易日或 W0/W1 核心源本身存在缺口时才触发 W0/W1 补拉，不重拉无缺源
                        w0_w1_core_miss = w0_w1_miss - {"index_daily"}
                        if is_new_day or w0_w1_core_miss:
                            only_w0_w1 = (
                                w0_w1_core_miss
                                if w0_w1_core_miss
                                else (None if is_new_day else set())
                            )
                            day_miss = self._fetch_and_record_w0_w1_for_date(
                                conn,
                                fetcher=fetcher,
                                trade_date=td,
                                expected_pool=expected_pool,
                                ts_codes=norm_codes,
                                only_sources=only_w0_w1,
                            )
                            still_missing.extend(day_miss)

                        if include_extended_waves:
                            # W1 指数（18:00 独立追踪）
                            if is_new_day or "index_daily" in w0_w1_miss:
                                still_missing.extend(
                                    fetch_w1_index_for_date(
                                        self,
                                        conn,
                                        fetcher=fetcher,
                                        trade_date=td,
                                        only_sources={"index_daily"}
                                        if not is_new_day
                                        else None,
                                    )
                                )
                            # W2 资金/北向/龙虎榜/大宗
                            w2_miss = missing_by_date_wave.get((td, "W2"), set())
                            if is_new_day or w2_miss:
                                still_missing.extend(
                                    fetch_w2_for_date(
                                        self,
                                        conn,
                                        market_fetcher=fetcher,
                                        fin_fetcher=fin_fetcher,
                                        trade_date=td,
                                        only_sources=w2_miss
                                        if not is_new_day
                                        else None,
                                    )
                                )
                            # W3 两融
                            w3_miss = missing_by_date_wave.get((td, "W3"), set())
                            if is_new_day or w3_miss:
                                still_missing.extend(
                                    fetch_w3_for_date(
                                        self,
                                        conn,
                                        market_fetcher=fetcher,
                                        trade_date=td,
                                        only_sources=w3_miss
                                        if not is_new_day
                                        else None,
                                    )
                                )
                            # W4 公告域按自然日扫过周末与长假（历史缺口重扫同样需回溯至上一开市日+1，防漏周末/长假公告）
                            w4_miss = missing_by_date_wave.get((td, "W4"), set())
                            if is_new_day or w4_miss:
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
                                        only_sources=w4_miss
                                        if not is_new_day
                                        else None,
                                    )
                                )
                        if is_new_day:
                            prev_cal_anchor = td

                    if cancelled:
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                        summary = "一键补日已按用户请求在安全边界取消"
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

                    # 4) 仅推进到 daily 与 adj_factor 双 READY 的最新交易日（不因末日失败丢弃已成功前序断档日，也不虚推无因子日）
                    earliest_dirty = all_target_dates[0]
                    latest_td = self._resolve_latest_ready_date(
                        conn, all_target_dates, fallback=active.latest_trade_date
                    )
                    # 若无历史缺口补齐且新日期无一达到 daily+adj_factor 双 READY（无论 daily_basic/suspend_d 是否也缺失），
                    # 直接跳过发布空变更/全 DATA_MISSING 快照
                    if latest_td == active.latest_trade_date and not missing_by_date:
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                        summary = (
                            f"一键补日未推进最新交易日（仍为 {active.latest_trade_date.isoformat()}）："
                            f"{len(still_missing)} 项来源待补"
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
                    # 严格将计算与发布截止日限制在 latest_td，绝不把核心源未双 READY 的末日半成品写入正式快照
                    compute_end_date = (
                        latest_td if latest_td is not None else all_target_dates[-1]
                    )

                    warmup_start = earliest_dirty - timedelta(days=2300)

                    daily_win = _read_raw_yearly(
                        raw_root,
                        "daily",
                        start_date=warmup_start,
                        end_date=compute_end_date,
                    )
                    adj_win = _read_raw_yearly(
                        raw_root,
                        "adj_factor",
                        start_date=warmup_start,
                        end_date=compute_end_date,
                    )
                    basic_win = _read_raw_yearly(
                        raw_root,
                        "daily_basic",
                        start_date=warmup_start,
                        end_date=compute_end_date,
                    )
                    susp_win = _read_raw_yearly(
                        raw_root,
                        "suspend_d",
                        start_date=warmup_start,
                        end_date=compute_end_date,
                    )

                    full_base = build_price_panel(
                        trade_cal_df=cal_df,
                        stock_basic_df=stock_basic_df,
                        daily_df=daily_win,
                        adj_factor_df=adj_win,
                        suspend_d_df=susp_win,
                        start_date=warmup_start,
                        end_date=compute_end_date,
                        ts_codes=norm_codes,
                    )
                    # 从活跃快照继承截断点 warmup_start 之前的 missing_cumsum 偏移量，防止 2120 日窗口归零跳变
                    missing_offsets: dict[str, int] = {}
                    prev_pf_root = (
                        self.config.snapshots_root
                        / active.active_snapshot_dir
                        / "price_features_by_sym"
                    )
                    prev_pf_files = []
                    if prev_pf_root.is_dir():
                        for p in sorted(prev_pf_root.glob("year=*/part.parquet")):
                            y_tag = p.parent.name
                            if y_tag.startswith("year="):
                                try:
                                    if int(y_tag[5:]) > warmup_start.year:
                                        continue
                                except ValueError:
                                    pass
                            prev_pf_files.append(p)
                    if prev_pf_files:
                        prev_pf_hist = (
                            pl.scan_parquet([str(p) for p in prev_pf_files])
                            .select(["ts_code", "trade_date", "missing_cumsum"])
                            .filter(pl.col("trade_date") < warmup_start)
                            .group_by("ts_code")
                            .agg(
                                pl.col("missing_cumsum")
                                .sort_by("trade_date")
                                .last()
                                .alias("mc")
                            )
                            .collect()
                        )
                        for rec in prev_pf_hist.iter_rows(named=True):
                            if rec["mc"] is not None:
                                missing_offsets[str(rec["ts_code"])] = int(rec["mc"])

                    all_feats = compute_price_features_incremental(
                        prior_base_panel=pl.DataFrame(),
                        new_base_panel=full_base,
                        target_start_date=warmup_start,
                        warmup_sessions=2300,
                        trade_cal_df=cal_df,
                        missing_cumsum_offsets=missing_offsets,
                    )
                    dirty_feats = all_feats.filter(
                        pl.col("trade_date") >= earliest_dirty
                    )
                    dirty_dates_list = sorted(
                        dirty_feats["trade_date"].unique().to_list()
                    )
                    # 保留完整预热窗口的 extended_cs 供 10-14 历史 ST/Seed/LOO/演化基准使用，落盘时再按 dirty_dates_list 过滤
                    full_cs_win, full_ext_cs_win = build_daily_cross_section(
                        price_features_df=all_feats,
                        stock_basic_df=stock_basic_df,
                        daily_basic_df=basic_win,
                        namechange_df=namechange_df,
                        sw_members_df=sw_mem_df,
                        trade_cal_df=cal_df,
                        target_dates=None,
                    )
                    stk_limit_win = _read_raw_yearly(
                        raw_root,
                        "stk_limit",
                        start_date=warmup_start,
                        end_date=compute_end_date,
                    )
                    prior_baskets: pl.DataFrame | None = None
                    prev_bk_root = (
                        self.config.snapshots_root
                        / active.active_snapshot_dir
                        / "r03_frozen_baskets"
                    )
                    if prev_bk_root.is_dir():
                        bk_files = sorted(prev_bk_root.glob("year=*/part.parquet"))
                        if bk_files:
                            prior_baskets = (
                                pl.scan_parquet([str(p) for p in bk_files])
                                .filter(pl.col("trade_date") < earliest_dirty)
                                .collect()
                            )
                    # 读取上一快照中未全成熟的历史涨停事件（跨年支持），同时保留同日全部事件（跌停/炸板/已成熟），
                    # 防止 UPSERT_DATES 按 trade_date 覆盖时误抹除同日其他事件（P0 防护）
                    prior_unmatured_events: pl.DataFrame | None = None
                    prior_touched_full_events: pl.DataFrame | None = None
                    prev_ev_root = (
                        self.config.snapshots_root
                        / active.active_snapshot_dir
                        / "limit_events"
                    )
                    if prev_ev_root.is_dir():
                        ev_files = sorted(prev_ev_root.glob("year=*/part.parquet"))
                        if ev_files:
                            prior_unmatured_events = (
                                pl.scan_parquet([str(p) for p in ev_files])
                                .filter(
                                    (pl.col("trade_date") < earliest_dirty)
                                    & (pl.col("is_limit_up") == True)  # noqa: E712
                                    & (pl.col("fwd_maturity_mask") < _ALL_MATURED_MASK)
                                )
                                .collect()
                            )
                            if (
                                prior_unmatured_events is not None
                                and not prior_unmatured_events.is_empty()
                            ):
                                touched_hist_dates = (
                                    prior_unmatured_events["trade_date"]
                                    .unique()
                                    .to_list()
                                )
                                prior_touched_full_events = (
                                    pl.scan_parquet([str(p) for p in ev_files])
                                    .filter(
                                        pl.col("trade_date").is_in(touched_hist_dates)
                                    )
                                    .collect()
                                )
                    # 读取上一快照的 D1 锚点与 D2 完整前态，保证跨年/断档续算无损
                    prior_d1_anchors: pl.DataFrame | None = None
                    prev_d1_root = (
                        self.config.snapshots_root
                        / active.active_snapshot_dir
                        / "d1_structure_anchors"
                    )
                    if prev_d1_root.is_dir():
                        d1_files = sorted(prev_d1_root.glob("year=*/part.parquet"))
                        if d1_files:
                            prior_d1_anchors = (
                                pl.scan_parquet([str(p) for p in d1_files])
                                .filter(pl.col("created_date") < earliest_dirty)
                                .collect()
                            )
                    prior_d2_states: pl.DataFrame | None = None
                    prev_d2_root = (
                        self.config.snapshots_root
                        / active.active_snapshot_dir
                        / "d2_episode_state"
                    )
                    if prev_d2_root.is_dir():
                        d2_files = sorted(prev_d2_root.glob("year=*/part.parquet"))
                        if d2_files:
                            prior_d2_states = (
                                pl.scan_parquet([str(p) for p in d2_files])
                                .filter(pl.col("trade_date") < earliest_dirty)
                                .collect()
                            )
                    cal_open_for_m4 = self._extract_open_dates(
                        cal_df, warmup_start, compute_end_date
                    )
                    (
                        m4_top_inst_tier,
                        m4_ready_flags,
                        m4_top_inst_missing,
                    ) = self._resolve_m4_source_readiness(
                        conn,
                        as_of_date=compute_end_date,
                        open_dates=cal_open_for_m4,
                    )
                    (
                        dirty_cs,
                        dirty_limit_events,
                        dirty_limit_cov,
                        dirty_sector_metrics,
                        dirty_r03_baskets,
                        dirty_d1_anchors,
                        dirty_d2_states,
                        dirty_radar_events,
                        dirty_near_miss,
                        dirty_m4_payloads,
                    ) = self._run_limit_and_sector_pipeline(
                        price_features_df=all_feats,
                        cross_section_df=full_cs_win,
                        extended_cs_df=full_ext_cs_win,
                        stock_basic_df=stock_basic_df,
                        sw_members_df=sw_mem_df,
                        stk_limit_df=stk_limit_win,
                        trade_cal_df=cal_df,
                        as_of_date=compute_end_date,
                        prior_baskets_df=prior_baskets,
                        prior_unmatured_events_df=prior_unmatured_events,
                        prior_touched_full_events_df=prior_touched_full_events,
                        prior_d1_anchors_df=prior_d1_anchors,
                        prior_d2_states_df=prior_d2_states,
                        target_dates=dirty_dates_list,
                        daily_df=daily_win,
                        daily_basic_df=basic_win,
                        warmup_start=warmup_start,
                        include_empty_m4=False,
                        top_inst_tier_status=m4_top_inst_tier,
                        source_ready_flags=m4_ready_flags or None,
                        top_inst_missing_dates=m4_top_inst_missing or None,
                    )

                    catchup_payloads: dict[str, pl.DataFrame] = {
                        "dims/trade_cal": cal_df,
                        "price_features_by_sym": dirty_feats,
                        "daily_cross_section": dirty_cs,
                        "limit_events": dirty_limit_events,
                        "limit_board_coverage_day": dirty_limit_cov,
                        "sector_daily_metrics": dirty_sector_metrics,
                        "r03_frozen_baskets": dirty_r03_baskets,
                        "d1_structure_anchors": dirty_d1_anchors,
                        "d2_episode_state": dirty_d2_states,
                        "stock_radar_events": dirty_radar_events,
                        "stock_near_miss": dirty_near_miss,
                        **dirty_m4_payloads,
                    }
                    pub = self.snapshot_manager.publish_snapshot(
                        conn,
                        table_payloads=catchup_payloads,
                        write_mode="UPSERT_DATES",
                        clear_ranges={"d1_structure_anchors": dirty_dates_list},
                        latest_trade_date=latest_td,
                        job_run_id=job_id,
                    )

                    elapsed_ms = int((time.perf_counter() - t0) * 1000)
                    final_status = (
                        "SUCCESS" if not still_missing else "WAIT_SOURCE_READY"
                    )
                    summary = (
                        f"一键补日完成：处理 {len(all_target_dates)} 个交易日"
                        f"（新增 {len(new_dates)} 日，补缺 {len(missing_by_date)} 日），"
                        f"快照 seq={pub.snapshot_seq}"
                        + (
                            f"，仍有 {len(still_missing)} 项单源待补"
                            if still_missing
                            else "，全部核心源齐全"
                        )
                    )
                    finish_job_run(
                        conn,
                        job_run_id=job_id,
                        status=final_status,
                        elapsed_ms=elapsed_ms,
                        snapshot_seq_after=pub.snapshot_seq,
                        summary_text=summary,
                    )
                    conn.commit()
                    result_obj = OrchestratorRunResult(
                        job_run_id=job_id,
                        job_kind="DAILY_CATCHUP",
                        status=final_status,
                        processed_dates=tuple(all_target_dates),
                        snapshot_seq=pub.snapshot_seq,
                        snapshot_dir=pub.snapshot_dir,
                        missing_sources=tuple(still_missing),
                        elapsed_ms=elapsed_ms,
                        summary=summary,
                    )

                # 在释放排他发布锁且新快照提交后同步观察池日轨（防共享顾问锁死锁 + 独立捕获保护 A13 分层原子性）
                if latest_td is not None:
                    try:
                        from stock_a.pro_v2.api.queries.watch_pool_queries import (
                            sync_watch_pool_daily_tracks,
                        )
                        from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader

                        _wp_reader = DuckDBReader(config=self.config, dsn=self.dsn)
                        try:
                            sync_watch_pool_daily_tracks(
                                conn, reader=_wp_reader, as_of_date=latest_td
                            )
                            conn.commit()
                        finally:
                            _wp_reader.close_all()
                    except Exception as wp_exc:
                        with suppress(Exception):
                            conn.rollback()
                        result_obj = OrchestratorRunResult(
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
        return (
            cal_df.filter(
                (pl.col("is_open") == 1)
                & (pl.col("trade_date") >= start_date)
                & (pl.col("trade_date") <= end_date)
            )
            .select("trade_date")
            .unique()
            .sort("trade_date")["trade_date"]
            .to_list()
        )

    def _run_limit_and_sector_pipeline(self, **kwargs: Any) -> dict[str, pl.DataFrame]:
        from stock_a.pro_v2.scheduler.pipeline_steps import (
            run_limit_and_sector_pipeline,
        )

        return run_limit_and_sector_pipeline(self, **kwargs)

    def _fetch_and_record_w0_w1_for_date(
        self,
        conn: psycopg.Connection[Any],
        *,
        fetcher: Any,
        trade_date: date,
        expected_pool: int,
        ts_codes: list[str] | None,
        only_sources: set[str] | None,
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
        )


__all__ = [
    "OrchestratorRunResult",
    "W1_CORE_SOURCES",
    "WaveOrchestrator",
]
