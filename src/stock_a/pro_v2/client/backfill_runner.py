"""Tushare Pro V2 5 年断点续传采集器、两级刷盘协议（_inbox -> 16 分桶归并）与 Windows 防休眠引擎。"""

from __future__ import annotations

import ctypes
import hashlib
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import psycopg
import pyarrow.parquet as pq

from stock_a.pro_v2.client.rate_limiter import TushareDailyQuotaError, today_shanghai
from stock_a.pro_v2.client.tushare_fin_chip_fetcher import TushareFinChipFetcher
from stock_a.pro_v2.client.tushare_market_fetcher import (
    TushareMarketFetcher,
    TushareProClient,
    _concat_frames,
    atomic_write_parquet,
    normalize_ts_code,
)
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.lake.snapshot_manager import SnapshotManager
from stock_a.pro_v2.scheduler.pg_state import connect_v2, publish_lock_guard

_ES_CONTINUOUS = 0x80000000
_ES_SYSTEM_REQUIRED = 0x00000001

# 按股拉取且需跨接口交错调度的 7 个财报/筹码核心域
INTERLEAVED_STOCK_DOMAINS: tuple[str, ...] = (
    "income",
    "balancesheet",
    "cashflow",
    "fina_indicator",
    "dividend",
    "top10_floatholders",
    "pledge_stat",
)


@contextmanager
def prevent_system_sleep() -> Iterator[bool]:
    """Windows 防休眠上下文管理器（SetThreadExecutionState），非 Windows 平台安全空操作。"""
    activated = False
    if sys.platform == "win32":
        try:
            res = ctypes.windll.kernel32.SetThreadExecutionState(
                _ES_CONTINUOUS | _ES_SYSTEM_REQUIRED
            )
            activated = bool(res)
        except (AttributeError, OSError):
            activated = False
    try:
        yield activated
    finally:
        if activated and sys.platform == "win32":
            try:
                ctypes.windll.kernel32.SetThreadExecutionState(_ES_CONTINUOUS)
            except (AttributeError, OSError):
                pass


@dataclass(frozen=True)
class CheckpointRecord:
    """PG backfill_checkpoint 单分片进度记录。"""

    domain: str
    batch_window_id: str
    shard_key: str
    status: str
    inbox_rel_path: str | None
    row_count: int


def upsert_backfill_checkpoint(
    conn: psycopg.Connection[Any],
    *,
    domain: str,
    batch_window_id: str,
    shard_key: str,
    status: str,
    inbox_rel_path: str | None = None,
    row_count: int = 0,
    report_period: date | None = None,
    source_ann_or_modify_date: date | None = None,
    error_message: str | None = None,
) -> None:
    """写入或更新 backfill_checkpoint 分片状态。"""
    sql = (
        "INSERT INTO stock.backfill_checkpoint "
        "(domain, batch_window_id, shard_key, status, inbox_rel_path, row_count, "
        "report_period, source_ann_or_modify_date, fetched_at, merged_at, error_message, updated_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, "
        "CASE WHEN %s IN ('INBOX_WRITTEN', 'MERGED') THEN NOW() ELSE NULL END, "
        "CASE WHEN %s = 'MERGED' THEN NOW() ELSE NULL END, %s, NOW()) "
        "ON CONFLICT (domain, batch_window_id, shard_key) DO UPDATE SET "
        "status = EXCLUDED.status, "
        "inbox_rel_path = EXCLUDED.inbox_rel_path, "
        "row_count = EXCLUDED.row_count, "
        "report_period = COALESCE(EXCLUDED.report_period, stock.backfill_checkpoint.report_period), "
        "source_ann_or_modify_date = COALESCE(EXCLUDED.source_ann_or_modify_date, stock.backfill_checkpoint.source_ann_or_modify_date), "
        "fetched_at = COALESCE(stock.backfill_checkpoint.fetched_at, EXCLUDED.fetched_at), "
        "merged_at = COALESCE(EXCLUDED.merged_at, stock.backfill_checkpoint.merged_at), "
        "error_message = EXCLUDED.error_message, "
        "updated_at = NOW()"
    )
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                domain,
                batch_window_id,
                shard_key,
                status,
                inbox_rel_path,
                row_count,
                report_period,
                source_ann_or_modify_date,
                status,
                status,
                error_message,
            ),
        )


def load_backfill_checkpoints(
    conn: psycopg.Connection[Any],
    *,
    domain: str,
    batch_window_id: str,
) -> dict[str, CheckpointRecord]:
    """读取指定域与批次的全部已登记分片进度（用于断点续传跳过已拉分片）。"""
    sql = (
        "SELECT domain, batch_window_id, shard_key, status, inbox_rel_path, row_count "
        "FROM stock.backfill_checkpoint WHERE domain = %s AND batch_window_id = %s"
    )
    with conn.cursor() as cur:
        cur.execute(sql, (domain, batch_window_id))
        rows = cur.fetchall()
    return {
        str(r[2]): CheckpointRecord(
            domain=str(r[0]),
            batch_window_id=str(r[1]),
            shard_key=str(r[2]),
            status=str(r[3]),
            inbox_rel_path=str(r[4]) if r[4] is not None else None,
            row_count=int(r[5]),
        )
        for r in rows
    }


def _chunk_list(items: Sequence[str], size: int) -> list[list[str]]:
    step = max(1, int(size))
    return [list(items[i : i + step]) for i in range(0, len(items), step)]


def _shard_key_for_batch(
    idx: int,
    batch_codes: Sequence[str],
    *,
    domain: str = "",
    start_date: date | None = None,
    end_date: date | None = None,
) -> str:
    """将分片键绑定到域、日期窗口与实际股票成员集合指纹，防止换池/改批大小/改日期范围时盲跳旧 MERGED。"""
    s_str = start_date.isoformat() if start_date is not None else "OPEN"
    e_str = end_date.isoformat() if end_date is not None else "OPEN"
    canonical = f"{domain}|{s_str}|{e_str}|{','.join(sorted(batch_codes))}"
    digest = hashlib.sha256(canonical.encode("ascii")).hexdigest()[:12]
    return f"b{idx:04d}_{digest}"


@dataclass
class DomainRunStats:
    """单域采集与归并统计。"""

    domain: str
    status: str
    rows: int = 0
    batches_fetched: int = 0
    batches_resumed_from_inbox: int = 0
    batches_skipped_merged: int = 0
    merge_count: int = 0
    elapsed_ms: int = 0
    error: str | None = None


class BackfillRunner:
    """5 年全量与样本断点续传采集协调器（两级刷盘 + 跨接口交错 + 配额优雅挂起）。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        client: TushareProClient | None = None,
        market_fetcher: Any | None = None,
        fin_chip_fetcher: Any | None = None,
        snapshot_manager: SnapshotManager | None = None,
        dsn: str | None = None,
        inbox_batch_size: int = 100,
        merge_every_stocks: int = 1000,
    ) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        if market_fetcher is not None and fin_chip_fetcher is not None:
            self.client = client
            self.market_fetcher = market_fetcher
            self.fin_chip_fetcher = fin_chip_fetcher
        else:
            self.client = client or TushareProClient(config=self.config)
            self.market_fetcher = market_fetcher or TushareMarketFetcher(self.client)
            self.fin_chip_fetcher = fin_chip_fetcher or TushareFinChipFetcher(
                self.client
            )
        self.snapshot_manager = snapshot_manager or SnapshotManager(config=self.config)
        self.dsn = dsn
        self.inbox_batch_size = max(1, int(inbox_batch_size))
        self.merge_every_stocks = max(self.inbox_batch_size, int(merge_every_stocks))

    def _inbox_path(
        self, domain: str, batch_window_id: str, shard_key: str
    ) -> tuple[Path, str]:
        rel = f"{domain}/{batch_window_id}/part_{shard_key}.parquet"
        return self.config.inbox_root / rel, rel

    def _flush_pending_inbox(
        self,
        conn: psycopg.Connection[Any],
        *,
        domain: str,
        batch_window_id: str,
        pending_shards: list[tuple[str, Path, int]],
        replace_scope: str = "dedup_merge",
    ) -> int:
        """获取发布锁一次性归并 _inbox 分片进 raw/；任何分片缺失物理文件或行数失配一律硬报错，严禁标 MERGED。"""
        if not pending_shards:
            return 0
        files: list[Path] = []
        for shard_key, path, row_count in pending_shards:
            if not path.is_file():
                raise FileNotFoundError(
                    f"分片 {domain}/{batch_window_id}/{shard_key} 预期 {row_count} 行但物理文件缺失（含 0 行完成证据）：{path}"
                )
            actual_rows = int(pq.read_metadata(path).num_rows)
            if actual_rows != row_count:
                raise ValueError(
                    f"分片 {domain}/{batch_window_id}/{shard_key} 物理行数与账本不符："
                    f"实际 {actual_rows} != 预期 {row_count} ({path})"
                )
            files.append(path)
        with publish_lock_guard(conn):
            self.snapshot_manager.merge_inbox_files_into_raw(
                conn,
                domain,
                files,
                api_name=domain,
                delete_inbox_after_merge=False,
                replace_scope=replace_scope,
            )
            for shard_key, _, row_count in pending_shards:
                upsert_backfill_checkpoint(
                    conn,
                    domain=domain,
                    batch_window_id=batch_window_id,
                    shard_key=shard_key,
                    status="MERGED",
                    inbox_rel_path=None,
                    row_count=row_count,
                )
            conn.commit()
        for p in files:
            try:
                p.unlink()
            except OSError:
                pass
        return len(pending_shards)

    def run_stock_batched_domain(
        self,
        *,
        domain: str,
        batch_window_id: str,
        ts_codes: Sequence[str],
        fetch_one_fn: Callable[[str], pl.DataFrame],
        window_start: date | None = None,
        window_end: date | None = None,
        replace_scope: str | None = None,
        conn: psycopg.Connection[Any] | None = None,
    ) -> DomainRunStats:
        """对单个按股采集域执行两级刷盘（每 inbox_batch_size 股写 _inbox，每 merge_every_stocks 股锁内合桶）。"""
        t0 = time.monotonic()
        eff_scope = replace_scope or (
            "symbol_day" if domain in {"top_inst", "block_trade"} else "dedup_merge"
        )
        stats = DomainRunStats(domain=domain, status="RUNNING")
        own_conn = conn is None
        pg_conn = (
            connect_v2(config=self.config, dsn=self.dsn, read_only=False)
            if own_conn
            else conn
        )
        assert pg_conn is not None
        try:
            existing = load_backfill_checkpoints(
                pg_conn, domain=domain, batch_window_id=batch_window_id
            )
            batches = _chunk_list(
                [normalize_ts_code(c) for c in ts_codes], self.inbox_batch_size
            )
            pending_inbox: list[tuple[str, Path, int]] = []
            accumulated_stocks = 0

            for idx, batch_codes in enumerate(batches):
                shard_key = _shard_key_for_batch(
                    idx,
                    batch_codes,
                    domain=domain,
                    start_date=window_start,
                    end_date=window_end,
                )
                cp = existing.get(shard_key)
                if cp is not None and cp.status == "MERGED":
                    stats.batches_skipped_merged += 1
                    stats.rows += cp.row_count
                    continue
                if (
                    cp is not None
                    and cp.status == "INBOX_WRITTEN"
                    and cp.inbox_rel_path
                ):
                    inbox_abs = self.config.inbox_root / cp.inbox_rel_path
                    if inbox_abs.is_file():
                        stats.batches_resumed_from_inbox += 1
                        stats.rows += cp.row_count
                        pending_inbox.append((shard_key, inbox_abs, cp.row_count))
                        accumulated_stocks += len(batch_codes)
                        if accumulated_stocks >= self.merge_every_stocks:
                            self._flush_pending_inbox(
                                pg_conn,
                                domain=domain,
                                batch_window_id=batch_window_id,
                                pending_shards=pending_inbox,
                                replace_scope=eff_scope,
                            )
                            stats.merge_count += 1
                            pending_inbox.clear()
                            accumulated_stocks = 0
                        continue

                frames: list[pl.DataFrame] = []
                try:
                    for code in batch_codes:
                        part = fetch_one_fn(code)
                        if not part.is_empty():
                            frames.append(part)
                except TushareDailyQuotaError as err:
                    # 触发配额挂起前先把前面已完成并写盘的分片合桶入 raw/，避免遗留滞留 _inbox
                    if pending_inbox:
                        self._flush_pending_inbox(
                            pg_conn,
                            domain=domain,
                            batch_window_id=batch_window_id,
                            pending_shards=pending_inbox,
                            replace_scope=eff_scope,
                        )
                        stats.merge_count += 1
                        pending_inbox.clear()
                        accumulated_stocks = 0
                    upsert_backfill_checkpoint(
                        pg_conn,
                        domain=domain,
                        batch_window_id=batch_window_id,
                        shard_key=shard_key,
                        status="SUSPENDED_QUOTA",
                        error_message=str(err),
                    )
                    pg_conn.commit()
                    stats.status = "SUSPENDED_QUOTA"
                    stats.error = str(err)
                    stats.elapsed_ms = int((time.monotonic() - t0) * 1000)
                    return stats

                batch_df = _concat_frames(frames)
                inbox_abs, inbox_rel = self._inbox_path(
                    domain, batch_window_id, shard_key
                )
                row_cnt = batch_df.height
                if row_cnt > 0:
                    atomic_write_parquet(batch_df, inbox_abs)
                else:
                    # 0 行也写空占位标记文件，确保断点续跑可确认该批次已拉取
                    atomic_write_parquet(
                        pl.DataFrame({"ts_code": pl.Series([], dtype=pl.String)}),
                        inbox_abs,
                    )
                upsert_backfill_checkpoint(
                    pg_conn,
                    domain=domain,
                    batch_window_id=batch_window_id,
                    shard_key=shard_key,
                    status="INBOX_WRITTEN",
                    inbox_rel_path=inbox_rel,
                    row_count=row_cnt,
                )
                pg_conn.commit()
                stats.batches_fetched += 1
                stats.rows += row_cnt
                pending_inbox.append((shard_key, inbox_abs, row_cnt))
                accumulated_stocks += len(batch_codes)

                if accumulated_stocks >= self.merge_every_stocks:
                    self._flush_pending_inbox(
                        pg_conn,
                        domain=domain,
                        batch_window_id=batch_window_id,
                        pending_shards=pending_inbox,
                        replace_scope=eff_scope,
                    )
                    stats.merge_count += 1
                    pending_inbox.clear()
                    accumulated_stocks = 0

            # 尾批合桶
            if pending_inbox:
                self._flush_pending_inbox(
                    pg_conn,
                    domain=domain,
                    batch_window_id=batch_window_id,
                    pending_shards=pending_inbox,
                    replace_scope=eff_scope,
                )
                stats.merge_count += 1
                pending_inbox.clear()

            stats.status = "SUCCESS"
        finally:
            if own_conn:
                pg_conn.close()
        stats.elapsed_ms = int((time.monotonic() - t0) * 1000)
        return stats

    def run_interleaved_stock_domains(
        self,
        *,
        batch_window_id: str,
        ts_codes: Sequence[str],
        start_date: date | None = None,
        chips_start_date: date | None = None,
        end_date: date | None = None,
        domains: Sequence[str] = INTERLEAVED_STOCK_DOMAINS,
        conn: psycopg.Connection[Any] | None = None,
    ) -> dict[str, DomainRunStats]:
        """跨接口交错调度按股域，防单一财务接口连续触发单接口限频；遵循两级刷盘协议。"""
        f_start = start_date or self.config.regime_calendar.fundamentals_start
        m_start = chips_start_date or self.config.regime_calendar.market_daily_start
        e_dt = end_date or today_shanghai()
        fetchers: dict[str, Callable[[str], pl.DataFrame]] = {
            "income": lambda c: self.fin_chip_fetcher.fetch_income(
                c, start_date=f_start, end_date=e_dt
            ),
            "balancesheet": lambda c: self.fin_chip_fetcher.fetch_balancesheet(
                c, start_date=f_start, end_date=e_dt
            ),
            "cashflow": lambda c: self.fin_chip_fetcher.fetch_cashflow(
                c, start_date=f_start, end_date=e_dt
            ),
            "fina_indicator": lambda c: self.fin_chip_fetcher.fetch_fina_indicator(
                c, start_date=f_start, end_date=e_dt
            ),
            "dividend": lambda c: self.fin_chip_fetcher.fetch_dividend(ts_code=c),
            "top10_floatholders": lambda c: (
                self.fin_chip_fetcher.fetch_top10_floatholders(
                    c, start_date=m_start, end_date=e_dt
                )
            ),
            "pledge_stat": lambda c: self.fin_chip_fetcher.fetch_pledge_stat(ts_code=c),
        }

        own_conn = conn is None
        pg_conn = (
            connect_v2(config=self.config, dsn=self.dsn, read_only=False)
            if own_conn
            else conn
        )
        assert pg_conn is not None
        results = {d: DomainRunStats(domain=d, status="RUNNING") for d in domains}
        t_start = time.monotonic()
        try:
            batches = _chunk_list(
                [normalize_ts_code(c) for c in ts_codes], self.inbox_batch_size
            )
            existing_map = {
                d: load_backfill_checkpoints(
                    pg_conn, domain=d, batch_window_id=batch_window_id
                )
                for d in domains
            }
            pending_map: dict[str, list[tuple[str, Path, int]]] = {
                d: [] for d in domains
            }
            acc_stocks: dict[str, int] = {d: 0 for d in domains}

            for idx, batch_codes in enumerate(batches):
                for domain in domains:
                    d_start = (
                        m_start
                        if domain == "top10_floatholders"
                        else (
                            None if domain in {"dividend", "pledge_stat"} else f_start
                        )
                    )
                    d_end = None if domain in {"dividend", "pledge_stat"} else e_dt
                    shard_key = _shard_key_for_batch(
                        idx,
                        batch_codes,
                        domain=domain,
                        start_date=d_start,
                        end_date=d_end,
                    )
                    st = results[domain]
                    if st.status == "SUSPENDED_QUOTA":
                        continue
                    cp = existing_map[domain].get(shard_key)
                    if cp is not None and cp.status == "MERGED":
                        st.batches_skipped_merged += 1
                        st.rows += cp.row_count
                        continue
                    if (
                        cp is not None
                        and cp.status == "INBOX_WRITTEN"
                        and cp.inbox_rel_path
                    ):
                        inbox_abs = self.config.inbox_root / cp.inbox_rel_path
                        if inbox_abs.is_file():
                            st.batches_resumed_from_inbox += 1
                            st.rows += cp.row_count
                            pending_map[domain].append(
                                (shard_key, inbox_abs, cp.row_count)
                            )
                            acc_stocks[domain] += len(batch_codes)
                            if acc_stocks[domain] >= self.merge_every_stocks:
                                self._flush_pending_inbox(
                                    pg_conn,
                                    domain=domain,
                                    batch_window_id=batch_window_id,
                                    pending_shards=pending_map[domain],
                                    replace_scope="dedup_merge",
                                )
                                st.merge_count += 1
                                pending_map[domain].clear()
                                acc_stocks[domain] = 0
                            continue

                    fn = fetchers[domain]
                    frames: list[pl.DataFrame] = []
                    try:
                        for code in batch_codes:
                            part = fn(code)
                            if not part.is_empty():
                                frames.append(part)
                    except TushareDailyQuotaError as err:
                        upsert_backfill_checkpoint(
                            pg_conn,
                            domain=domain,
                            batch_window_id=batch_window_id,
                            shard_key=shard_key,
                            status="SUSPENDED_QUOTA",
                            error_message=str(err),
                        )
                        pg_conn.commit()
                        st.status = "SUSPENDED_QUOTA"
                        st.error = str(err)
                        continue

                    batch_df = _concat_frames(frames)
                    inbox_abs, inbox_rel = self._inbox_path(
                        domain, batch_window_id, shard_key
                    )
                    row_cnt = batch_df.height
                    if row_cnt > 0:
                        atomic_write_parquet(batch_df, inbox_abs)
                    else:
                        atomic_write_parquet(
                            pl.DataFrame({"ts_code": pl.Series([], dtype=pl.String)}),
                            inbox_abs,
                        )
                    upsert_backfill_checkpoint(
                        pg_conn,
                        domain=domain,
                        batch_window_id=batch_window_id,
                        shard_key=shard_key,
                        status="INBOX_WRITTEN",
                        inbox_rel_path=inbox_rel,
                        row_count=row_cnt,
                    )
                    pg_conn.commit()
                    st.batches_fetched += 1
                    st.rows += row_cnt
                    pending_map[domain].append((shard_key, inbox_abs, row_cnt))
                    acc_stocks[domain] += len(batch_codes)

                    if acc_stocks[domain] >= self.merge_every_stocks:
                        self._flush_pending_inbox(
                            pg_conn,
                            domain=domain,
                            batch_window_id=batch_window_id,
                            pending_shards=pending_map[domain],
                        )
                        st.merge_count += 1
                        pending_map[domain].clear()
                        acc_stocks[domain] = 0

            for domain in domains:
                st = results[domain]
                if pending_map[domain]:
                    self._flush_pending_inbox(
                        pg_conn,
                        domain=domain,
                        batch_window_id=batch_window_id,
                        pending_shards=pending_map[domain],
                    )
                    st.merge_count += 1
                    pending_map[domain].clear()
                if st.status == "RUNNING":
                    st.status = "SUCCESS"
                st.elapsed_ms = int((time.monotonic() - t_start) * 1000)
        finally:
            if own_conn:
                pg_conn.close()
        return results

    def run_sample_31_interfaces(
        self,
        *,
        sample_ts_codes: Sequence[str],
        batch_window_id: str,
        start_date: date,
        end_date: date,
        recent_days_for_cross_section: int = 5,
    ) -> dict[str, dict[str, Any]]:
        """对指定样本股票集合（如 50 股）拉齐全部 31 个接口并写入 raw/（防休眠 + 锁内归并）。"""
        codes = [normalize_ts_code(c) for c in sample_ts_codes]
        report: dict[str, dict[str, Any]] = {}

        def _record(name: str, df: pl.DataFrame, elapsed_ms: int) -> None:
            report[name] = {
                "rows": df.height,
                "elapsed_ms": elapsed_ms,
                "status": "SUCCESS",
            }

        with (
            prevent_system_sleep(),
            connect_v2(config=self.config, dsn=self.dsn, read_only=False) as conn,
        ):
            # 1. 全局维表与静态目录 (#1, #2, #3, #4, #17, #18, TDX GN)
            # 交易日历末端向后超前 40 天，确保末月/末周 K 线自然周期闭合判定不报 CALENDAR_NOT_COVERED
            t0 = time.monotonic()
            cal_end_date = end_date + timedelta(days=40)
            trade_cal_df = self.market_fetcher.fetch_trade_cal(start_date, cal_end_date)
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(conn, "trade_cal", trade_cal_df)
            _record("trade_cal", trade_cal_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            stock_basic_df = self.market_fetcher.fetch_stock_basic()
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(
                    conn, "stock_basic", stock_basic_df
                )
            _record("stock_basic", stock_basic_df, int((time.monotonic() - t0) * 1000))
            valid_stock_codes = stock_basic_df["ts_code"].cast(pl.String).to_list()

            t0 = time.monotonic()
            nc_frames = [self.market_fetcher.fetch_namechange(ts_code=c) for c in codes]
            namechange_df = _concat_frames(nc_frames)
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(
                    conn, "namechange", namechange_df
                )
            _record("namechange", namechange_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            disc_frames = [
                self.market_fetcher.fetch_disclosure_date(ts_code=c) for c in codes
            ]
            disc_df = _concat_frames(disc_frames)
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(
                    conn, "disclosure_date", disc_df
                )
            _record("disclosure_date", disc_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            sw_cls_df = self.market_fetcher.fetch_sw_industry_classify()
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(
                    conn, "sw_industry_classify", sw_cls_df, api_name="index_classify"
                )
            _record("index_classify", sw_cls_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            sw_mem_df = self.market_fetcher.fetch_sw_industry_members(sw_cls_df)
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(
                    conn,
                    "sw_industry_members",
                    sw_mem_df,
                    api_name="index_member_all",
                    replace_scope="full_table",
                )
            _record("index_member_all", sw_mem_df, int((time.monotonic() - t0) * 1000))

            # 2. 按股拉取 5 年行情/复权/估值/涨跌停/停复牌/资金流/两融明细 (#5, #6, #7, #9, #10, #11, #14)
            per_stock_market_jobs: list[tuple[str, Callable[[str], pl.DataFrame]]] = [
                (
                    "daily",
                    lambda c: self.market_fetcher.fetch_daily(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "adj_factor",
                    lambda c: self.market_fetcher.fetch_adj_factor(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "daily_basic",
                    lambda c: self.market_fetcher.fetch_daily_basic(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "stk_limit",
                    lambda c: self.market_fetcher.fetch_stk_limit(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "suspend_d",
                    lambda c: self.market_fetcher.fetch_suspend_d(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "moneyflow",
                    lambda c: self.market_fetcher.fetch_moneyflow(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "margin_detail",
                    lambda c: self.market_fetcher.fetch_margin_detail(
                        ts_code=c,
                        start_date=start_date,
                        end_date=end_date,
                        valid_stock_codes=valid_stock_codes,
                    ),
                ),
            ]
            for dom, fn in per_stock_market_jobs:
                st = self.run_stock_batched_domain(
                    domain=dom,
                    batch_window_id=batch_window_id,
                    ts_codes=codes,
                    fetch_one_fn=fn,
                    window_start=start_date,
                    window_end=end_date,
                    conn=conn,
                )
                report[dom] = {
                    "rows": st.rows,
                    "elapsed_ms": st.elapsed_ms,
                    "status": st.status,
                    "merges": st.merge_count,
                }

            # 3. 指数、北向、两融总、龙虎榜/机构、大宗交易 (#8, #12, #13, #15, #16, #31)
            t0 = time.monotonic()
            idx_df = self.market_fetcher.fetch_index_daily(start_date, end_date)
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(conn, "index_daily", idx_df)
            _record("index_daily", idx_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            hsgt_df = self.market_fetcher.fetch_moneyflow_hsgt(start_date, end_date)
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(conn, "moneyflow_hsgt", hsgt_df)
            _record("moneyflow_hsgt", hsgt_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            margin_df = self.market_fetcher.fetch_margin(
                start_date=start_date, end_date=end_date
            )
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(conn, "margin", margin_df)
            _record("margin", margin_df, int((time.monotonic() - t0) * 1000))

            # 取最近 N 个开放交易日拉取全市场龙虎榜、龙虎机构与大宗交易（同时覆盖按日整日替换协议）
            open_days = (
                trade_cal_df.filter(pl.col("is_open") == 1)["trade_date"]
                .sort()
                .to_list()
            )
            recent_open = (
                open_days[-recent_days_for_cross_section:] if open_days else []
            )

            t0 = time.monotonic()
            tl_df = _concat_frames(
                [self.market_fetcher.fetch_top_list(trade_date=d) for d in recent_open]
            )
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(conn, "top_list", tl_df)
            _record("top_list", tl_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            ti_df = _concat_frames(
                [self.market_fetcher.fetch_top_inst(trade_date=d) for d in recent_open]
            )
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(
                    conn, "top_inst", ti_df, replace_scope="full_day"
                )
            _record("top_inst", ti_df, int((time.monotonic() - t0) * 1000))

            t0 = time.monotonic()
            bt_df = _concat_frames(
                [
                    self.fin_chip_fetcher.fetch_block_trade(trade_date=d)
                    for d in recent_open
                ]
            )
            with publish_lock_guard(conn):
                self.snapshot_manager.merge_df_into_raw(
                    conn, "block_trade", bt_df, replace_scope="full_day"
                )
            _record("block_trade", bt_df, int((time.monotonic() - t0) * 1000))

            # 4. 跨接口交错拉取 7 个按股财报/筹码域 (#19, #20, #21, #22, #23, #27, #29)
            interleaved = self.run_interleaved_stock_domains(
                batch_window_id=batch_window_id,
                ts_codes=codes,
                start_date=self.config.regime_calendar.fundamentals_start,
                end_date=end_date,
                conn=conn,
            )
            for dom, st in interleaved.items():
                report[dom] = {
                    "rows": st.rows,
                    "elapsed_ms": st.elapsed_ms,
                    "status": st.status,
                    "merges": st.merge_count,
                }

            # 5. 其余 5 个按股/区间财报与筹码域 (#24 forecast, #25 express, #26 holdernumber, #28 holdertrade, #30 repurchase)
            f_start = self.config.regime_calendar.fundamentals_start
            extra_jobs: list[tuple[str, Callable[[str], pl.DataFrame]]] = [
                (
                    "forecast",
                    lambda c: self.fin_chip_fetcher.fetch_forecast(
                        ts_code=c, start_date=f_start, end_date=end_date
                    ),
                ),
                (
                    "express",
                    lambda c: self.fin_chip_fetcher.fetch_express(
                        ts_code=c, start_date=f_start, end_date=end_date
                    ),
                ),
                (
                    "stk_holdernumber",
                    lambda c: self.fin_chip_fetcher.fetch_stk_holdernumber(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "stk_holdertrade",
                    lambda c: self.fin_chip_fetcher.fetch_stk_holdertrade(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
                (
                    "repurchase",
                    lambda c: self.fin_chip_fetcher.fetch_repurchase(
                        ts_code=c, start_date=start_date, end_date=end_date
                    ),
                ),
            ]
            for dom, fn in extra_jobs:
                st = self.run_stock_batched_domain(
                    domain=dom,
                    batch_window_id=batch_window_id,
                    ts_codes=codes,
                    fetch_one_fn=fn,
                    window_start=f_start
                    if dom in {"forecast", "express"}
                    else start_date,
                    window_end=end_date,
                    conn=conn,
                )
                report[dom] = {
                    "rows": st.rows,
                    "elapsed_ms": st.elapsed_ms,
                    "status": st.status,
                    "merges": st.merge_count,
                }

            # 6. TDX GN 只读解析（仅最新交易日，缺失降级空表不阻断）
            obs_day = open_days[-1] if open_days else end_date
            tdx_df = self.market_fetcher.read_tdx_gn_today_only(observed_date=obs_day)
            if not tdx_df.is_empty():
                with publish_lock_guard(conn):
                    self.snapshot_manager.merge_df_into_raw(
                        conn, "tdx_gn_members", tdx_df
                    )
            report["tdx_gn_today_only"] = {"rows": tdx_df.height, "status": "SUCCESS"}

        return report


__all__ = [
    "INTERLEAVED_STOCK_DOMAINS",
    "BackfillRunner",
    "CheckpointRecord",
    "DomainRunStats",
    "load_backfill_checkpoints",
    "prevent_system_sleep",
    "upsert_backfill_checkpoint",
]
