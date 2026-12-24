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
    build_limit_events_and_coverage,
    compute_sector_limit_commonality_and_evolution,
    refresh_limit_events_maturity,
)

_ALL_MATURED_MASK = (1 << len(OUTCOME_HORIZONS)) - 1
from stock_a.pro_v2.compute.price_features import (
    DEFAULT_INCREMENTAL_WARMUP_SESSIONS,
    build_price_panel,
    compute_price_features_incremental,
    compute_price_features_panel,
)
from stock_a.pro_v2.compute.risk_priority_engine import (
    run_d0_d1_d2_risk_priority_pipeline,
)
from stock_a.pro_v2.compute.sector_r03_engine import build_sector_r03_and_loo
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.lake.schemas import sanitize_df
from stock_a.pro_v2.lake.snapshot_manager import SnapshotManager
from stock_a.pro_v2.scheduler.pg_state import (
    connect_v2,
    create_job_run,
    finish_job_run,
    get_active_snapshot,
    list_job_runs,
    list_missing_wave_sources,
    publish_lock_guard,
    upsert_wave_source_status,
    upsert_wave_watermark,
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
    ) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        self.dsn = dsn
        self._fetcher = fetcher
        self.snapshot_manager = SnapshotManager(self.config)
        self._bg_lock = threading.Lock()
        self._bg_thread: threading.Thread | None = None
        self._last_async_error: str | None = None

    def _get_fetcher(self) -> Any:
        if self._fetcher is None:
            self._fetcher = TushareMarketFetcher(TushareProClient(config=self.config))
        return self._fetcher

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
                        conn, "stock_basic", stock_basic_df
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
                        cross_section,
                        limit_events_df,
                        limit_cov_df,
                        sector_metrics_df,
                        r03_baskets_df,
                        d1_anchors_df,
                        d2_states_df,
                        radar_events_df,
                        near_miss_df,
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
    ) -> OrchestratorRunResult:
        """一键补日：自动补齐断档新交易日（含跨年）与 wave_source_status 中历史单源缺口。"""
        t0 = time.perf_counter()
        norm_codes = (
            sorted({normalize_ts_code(c) for c in ts_codes}) if ts_codes else None
        )
        fetcher = self._get_fetcher()

        with connect_v2(config=self.config, dsn=self.dsn, read_only=False) as conn:
            job_id: int | None = None
            try:
                with publish_lock_guard(conn):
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
                    missing_rows = list_missing_wave_sources(
                        conn,
                        end_date=target_end_date,
                        wave_codes=("W0_EOD_VERIFY", "W1"),
                    )
                    missing_by_date: dict[date, set[str]] = {}
                    for m in missing_rows:
                        missing_by_date.setdefault(m["trade_date"], set()).add(
                            m["source_name"]
                        )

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
                    for td in all_target_dates:
                        # 若该日已有历史缺失登记（含前次未推末日部分源已 READY），仅补拉缺失源，避免重复消耗配额
                        only_src = (
                            missing_by_date[td]
                            if td in missing_by_date
                            else (None if td in new_date_set else set())
                        )
                        day_miss = self._fetch_and_record_w0_w1_for_date(
                            conn,
                            fetcher=fetcher,
                            trade_date=td,
                            expected_pool=expected_pool,
                            ts_codes=norm_codes,
                            only_sources=only_src,
                        )
                        still_missing.extend(day_miss)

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
                    )

                    pub = self.snapshot_manager.publish_snapshot(
                        conn,
                        table_payloads={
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
                        },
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
                    return OrchestratorRunResult(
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

    def _run_limit_and_sector_pipeline(
        self,
        *,
        price_features_df: pl.DataFrame,
        cross_section_df: pl.DataFrame,
        extended_cs_df: pl.DataFrame,
        stock_basic_df: pl.DataFrame,
        sw_members_df: pl.DataFrame,
        stk_limit_df: pl.DataFrame,
        trade_cal_df: pl.DataFrame,
        as_of_date: date,
        prior_baskets_df: pl.DataFrame | None,
        prior_unmatured_events_df: pl.DataFrame | None = None,
        prior_touched_full_events_df: pl.DataFrame | None = None,
        prior_d1_anchors_df: pl.DataFrame | None = None,
        prior_d2_states_df: pl.DataFrame | None = None,
        target_dates: list[date] | None,
    ) -> tuple[
        pl.DataFrame,
        pl.DataFrame,
        pl.DataFrame,
        pl.DataFrame,
        pl.DataFrame,
        pl.DataFrame,
        pl.DataFrame,
        pl.DataFrame,
        pl.DataFrame,
    ]:
        """统一执行工作项 10-18：涨停/共性/R03/LOO + D0/D1/D2/风险/Priority/Radar/Near-Miss，并回填日截面。"""
        daily_states, limit_events, limit_cov = build_limit_events_and_coverage(
            price_features_df=price_features_df,
            stock_basic_df=stock_basic_df,
            trade_cal_df=trade_cal_df,
            cross_section_df=extended_cs_df,
            stk_limit_df=stk_limit_df,
            regime_calendar=self.config.regime_calendar,
            as_of_date=as_of_date,
        )
        comm_df = compute_sector_limit_commonality_and_evolution(
            daily_limit_states_df=daily_states,
            limit_events_df=limit_events,
            limit_board_coverage_df=limit_cov,
            stock_basic_df=stock_basic_df,
            cross_section_df=extended_cs_df,
            sw_members_df=sw_members_df,
            trade_cal_df=trade_cal_df,
        )
        sector_metrics, r03_baskets, stock_loo = build_sector_r03_and_loo(
            price_features_df=price_features_df,
            cross_section_df=extended_cs_df,
            sw_members_df=sw_members_df,
            trade_cal_df=trade_cal_df,
            limit_commonality_df=comm_df,
            prior_baskets_df=prior_baskets_df,
            target_dates=target_dates,
        )

        # 回填 daily_cross_section 的涨跌停价与 LOO 字段
        cs = cross_section_df
        if not cs.is_empty():
            if not daily_states.is_empty():
                lim_cols = daily_states.select(
                    [
                        pl.col("trade_date"),
                        pl.col("ts_code").cast(pl.String),
                        pl.col("up_limit").alias("_up_limit"),
                        pl.col("down_limit").alias("_down_limit"),
                    ]
                )
                cs = (
                    cs.with_columns(pl.col("ts_code").cast(pl.String))
                    .join(lim_cols, on=["trade_date", "ts_code"], how="left")
                    .with_columns(
                        [
                            pl.coalesce(["_up_limit", "up_limit"]).alias("up_limit"),
                            pl.coalesce(["_down_limit", "down_limit"]).alias(
                                "down_limit"
                            ),
                        ]
                    )
                    .drop(["_up_limit", "_down_limit"])
                )
            if not stock_loo.is_empty():
                loo_cols = stock_loo.select(
                    [
                        pl.col("trade_date"),
                        pl.col("ts_code").cast(pl.String),
                        pl.col("sw_l2_loo_confirmed_raw").alias("_loo_conf"),
                        pl.col("r03_support_sector_code").alias("_r03_sec"),
                        pl.col("r03_support_level").alias("_r03_lvl"),
                        pl.col("r03_loo_qual_tier").alias("_r03_tier"),
                    ]
                )
                cs = (
                    cs.with_columns(pl.col("ts_code").cast(pl.String))
                    .join(loo_cols, on=["trade_date", "ts_code"], how="left")
                    .with_columns(
                        [
                            pl.coalesce(["_loo_conf", "sw_l2_loo_confirmed_raw"]).alias(
                                "sw_l2_loo_confirmed_raw"
                            ),
                            pl.coalesce(["_r03_sec", "r03_support_sector_code"]).alias(
                                "r03_support_sector_code"
                            ),
                            pl.coalesce(["_r03_lvl", "r03_support_level"]).alias(
                                "r03_support_level"
                            ),
                            pl.coalesce(["_r03_tier", "r03_loo_qual_tier"]).alias(
                                "r03_loo_qual_tier"
                            ),
                        ]
                    )
                    .drop(["_loo_conf", "_r03_sec", "_r03_lvl", "_r03_tier"])
                )
            cs = sanitize_df(cs, "daily_cross_section")

        # 串接工作项 15-18：D0 -> D1 -> D2 -> 五维风险/Priority/Radar/Near-Miss，并回填日截面
        (
            cs,
            d1_anchors_df,
            d2_states_df,
            radar_events_df,
            near_miss_df,
        ) = run_d0_d1_d2_risk_priority_pipeline(
            price_features_df=price_features_df,
            cross_section_df=cs,
            extended_cs_df=extended_cs_df,
            daily_limit_states_df=daily_states,
            stock_loo_df=stock_loo,
            trade_cal_df=trade_cal_df,
            prior_d1_anchors_df=prior_d1_anchors_df,
            prior_d2_states_df=prior_d2_states_df,
            target_dates=target_dates,
        )

        if target_dates is not None:
            t_list = list(target_dates)
            if not cs.is_empty():
                cs = sanitize_df(
                    cs.filter(pl.col("trade_date").is_in(t_list)),
                    "daily_cross_section",
                )
            if not d2_states_df.is_empty():
                d2_states_df = sanitize_df(
                    d2_states_df.filter(pl.col("trade_date").is_in(t_list)),
                    "d2_episode_state",
                )
            if not radar_events_df.is_empty():
                radar_events_df = sanitize_df(
                    radar_events_df.filter(pl.col("trade_date").is_in(t_list)),
                    "stock_radar_events",
                )
            if not near_miss_df.is_empty():
                near_miss_df = sanitize_df(
                    near_miss_df.filter(pl.col("trade_date").is_in(t_list)),
                    "stock_near_miss",
                )
            if not limit_events.is_empty():
                limit_events = sanitize_df(
                    limit_events.filter(pl.col("trade_date").is_in(t_list)),
                    "limit_events",
                )
            # 合并刷新后的历史未成熟涨停事件（仅补写新成熟期限，冻结出生事实），
            # 并用同日完整历史事件底表兜底保留跌停/炸板/已成熟事件，避免 UPSERT_DATES 整日抹除
            if (
                prior_unmatured_events_df is not None
                and not prior_unmatured_events_df.is_empty()
            ):
                refreshed_hist = refresh_limit_events_maturity(
                    existing_events_df=prior_unmatured_events_df,
                    price_features_df=price_features_df,
                    trade_cal_df=trade_cal_df,
                    as_of_date=as_of_date,
                )
                hist_parts: list[pl.DataFrame] = []
                if (
                    prior_touched_full_events_df is not None
                    and not prior_touched_full_events_df.is_empty()
                ):
                    hist_parts.append(prior_touched_full_events_df)
                if not refreshed_hist.is_empty():
                    hist_parts.append(refreshed_hist)
                if hist_parts:
                    hist_parts.append(limit_events)
                    limit_events = sanitize_df(
                        pl.concat(hist_parts, how="vertical_relaxed").unique(
                            subset=["trade_date", "ts_code"],
                            keep="last",
                            maintain_order=True,
                        ),
                        "limit_events",
                    )
            if not limit_cov.is_empty():
                limit_cov = sanitize_df(
                    limit_cov.filter(pl.col("trade_date").is_in(t_list)),
                    "limit_board_coverage_day",
                )

        return (
            cs,
            limit_events,
            limit_cov,
            sector_metrics,
            r03_baskets,
            d1_anchors_df,
            d2_states_df,
            radar_events_df,
            near_miss_df,
        )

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
        """严格按顺序执行单日采集：先取 daily → 再 W0_EOD_VERIFY（suspend_d）→ adj_factor / daily_basic。"""
        t_day = time.perf_counter()
        missing: list[dict[str, Any]] = []
        target_sources = (
            only_sources
            if only_sources is not None
            else {"daily", "suspend_d", "adj_factor", "daily_basic", "stk_limit"}
        )

        def _filter_codes(df: pl.DataFrame) -> pl.DataFrame:
            if ts_codes is not None and not df.is_empty() and "ts_code" in df.columns:
                return df.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
            return df

        # Step 1: 先取 daily；若本轮仅补其他单源，从库内回读已有 daily 状态与行数，防清零或误标 W0_EOD_VERIFY
        daily_ok = False
        daily_count = 0
        if "daily" not in target_sources:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status, actual_count FROM stock.wave_source_status "
                    "WHERE trade_date = %s AND wave_code = 'W1' AND source_name = 'daily'",
                    (trade_date,),
                )
                prev_daily = cur.fetchone()
            if prev_daily is not None:
                daily_ok = str(prev_daily[0]) == "READY"
                daily_count = int(prev_daily[1] or 0)
        if "daily" in target_sources:
            daily_ok = True
            try:
                d_df = _filter_codes(fetcher.fetch_daily(trade_date=trade_date))
                if d_df.is_empty():
                    daily_ok = False
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W1",
                        source_name="daily",
                        status="WAIT_SOURCE_READY",
                        expected_count=expected_pool,
                        actual_count=0,
                        missing_summary="当日 daily 尚未返回有效行情",
                    )
                    missing.append(
                        {
                            "trade_date": trade_date.isoformat(),
                            "wave_code": "W1",
                            "source_name": "daily",
                            "status": "WAIT_SOURCE_READY",
                        }
                    )
                else:
                    self.snapshot_manager.merge_df_into_raw(conn, "daily", d_df)
                    daily_count = d_df.height
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W1",
                        source_name="daily",
                        status="READY",
                        expected_count=expected_pool,
                        actual_count=daily_count,
                    )
            except Exception as err:
                daily_ok = False
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="daily",
                    status="FAILED",
                    expected_count=expected_pool,
                    actual_count=0,
                    missing_summary=str(err)[:300],
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": "daily",
                        "status": "FAILED",
                    }
                )

        # Step 2: 在 daily 之后执行 W0_EOD_VERIFY（拉取 suspend_d，合法空记 LEGALLY_EMPTY）
        if "suspend_d" in target_sources and hasattr(fetcher, "fetch_suspend_d"):
            try:
                s_df = _filter_codes(fetcher.fetch_suspend_d(trade_date=trade_date))
                if not s_df.is_empty():
                    self.snapshot_manager.merge_df_into_raw(conn, "suspend_d", s_df)
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W0_EOD_VERIFY",
                        source_name="suspend_d",
                        status="READY",
                        expected_count=0,
                        actual_count=s_df.height,
                    )
                else:
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W0_EOD_VERIFY",
                        source_name="suspend_d",
                        status="LEGALLY_EMPTY",
                        expected_count=0,
                        actual_count=0,
                    )
                upsert_wave_watermark(
                    conn,
                    trade_date=trade_date,
                    wave_code="W0_EOD_VERIFY",
                    status="READY" if daily_ok else "WAIT_SOURCE_READY",
                    row_count=s_df.height,
                    elapsed_ms=int((time.perf_counter() - t_day) * 1000),
                )
            except Exception as err:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W0_EOD_VERIFY",
                    source_name="suspend_d",
                    status="FAILED",
                    expected_count=0,
                    actual_count=0,
                    missing_summary=str(err)[:300],
                )
                upsert_wave_watermark(
                    conn,
                    trade_date=trade_date,
                    wave_code="W0_EOD_VERIFY",
                    status="FAILED",
                    row_count=0,
                    detail_note=str(err)[:300],
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W0_EOD_VERIFY",
                        "source_name": "suspend_d",
                        "status": "FAILED",
                    }
                )

        # Step 3: 拉取 adj_factor 与 daily_basic（独立状态，单项缺失不阻塞另一项，也不虚标 W1=READY）
        for src_name, method_name in (
            ("adj_factor", "fetch_adj_factor"),
            ("daily_basic", "fetch_daily_basic"),
        ):
            if src_name not in target_sources:
                continue
            try:
                fn = getattr(fetcher, method_name)
                src_df = _filter_codes(fn(trade_date=trade_date))
                if src_df.is_empty():
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W1",
                        source_name=src_name,
                        status="WAIT_SOURCE_READY",
                        expected_count=expected_pool,
                        actual_count=0,
                        missing_summary=f"当日 {src_name} 尚未就绪（返回 0 行）",
                    )
                    missing.append(
                        {
                            "trade_date": trade_date.isoformat(),
                            "wave_code": "W1",
                            "source_name": src_name,
                            "status": "WAIT_SOURCE_READY",
                        }
                    )
                else:
                    self.snapshot_manager.merge_df_into_raw(conn, src_name, src_df)
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W1",
                        source_name=src_name,
                        status="READY",
                        expected_count=expected_pool,
                        actual_count=src_df.height,
                    )
            except Exception as err:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name=src_name,
                    status="FAILED",
                    expected_count=expected_pool,
                    actual_count=0,
                    missing_summary=str(err)[:300],
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": src_name,
                        "status": "FAILED",
                    }
                )

        # Step 4: 增量拉取官方涨跌停价 stk_limit（可选增强源，不阻断 W1_CORE_SOURCES，但异常/缺失如实落库）
        if "stk_limit" in target_sources and hasattr(fetcher, "fetch_stk_limit"):
            try:
                sl_df = _filter_codes(fetcher.fetch_stk_limit(trade_date=trade_date))
                if not sl_df.is_empty():
                    self.snapshot_manager.merge_df_into_raw(conn, "stk_limit", sl_df)
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W1",
                        source_name="stk_limit",
                        status="READY",
                        expected_count=expected_pool,
                        actual_count=sl_df.height,
                    )
                else:
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W1",
                        source_name="stk_limit",
                        status="WAIT_SOURCE_READY",
                        expected_count=expected_pool,
                        actual_count=0,
                        missing_summary="当日 stk_limit 尚未就绪（返回 0 行）",
                    )
            except Exception as err:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="stk_limit",
                    status="FAILED",
                    expected_count=expected_pool,
                    actual_count=0,
                    missing_summary=str(err)[:300],
                )

        # 汇总当日 W1 水印：查询当日 W1 核心三源真实状态，绝不虚标 READY
        with conn.cursor() as cur:
            cur.execute(
                "SELECT source_name, status FROM stock.wave_source_status "
                "WHERE trade_date = %s AND wave_code = 'W1'",
                (trade_date,),
            )
            w1_states = {str(r[0]): str(r[1]) for r in cur.fetchall()}

        all_w1_ready = all(w1_states.get(s) == "READY" for s in W1_CORE_SOURCES)
        any_w1_ready = any(w1_states.get(s) == "READY" for s in W1_CORE_SOURCES)
        all_w1_failed = all(w1_states.get(s) == "FAILED" for s in W1_CORE_SOURCES)
        w1_status = (
            "READY"
            if all_w1_ready
            else (
                "PARTIAL"
                if any_w1_ready
                else ("FAILED" if all_w1_failed else "WAIT_SOURCE_READY")
            )
        )
        not_ready_list = [s for s in W1_CORE_SOURCES if w1_states.get(s) != "READY"]
        upsert_wave_watermark(
            conn,
            trade_date=trade_date,
            wave_code="W1",
            status=w1_status,
            row_count=daily_count,
            elapsed_ms=int((time.perf_counter() - t_day) * 1000),
            detail_note=(
                None if all_w1_ready else f"未就绪核心源：{', '.join(not_ready_list)}"
            ),
        )
        return missing


__all__ = [
    "OrchestratorRunResult",
    "W1_CORE_SOURCES",
    "WaveOrchestrator",
]
