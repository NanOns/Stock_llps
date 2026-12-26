"""Tushare Pro 32 接口零损耗原始响应归档层（Bronze：`lake/raw_source/`）。

职责与不变量：
1. 在任何过滤（如剔除 ETF/特殊码）、单位缩放、重命名、日期裁剪或哨兵填充之前，原封不动保留
   Tushare 接口返回的全部原始列、原始行、原始值与原始单位；
2. 抓取阶段仅向受控 `work_root/_inbox/_raw_source/<api_name>/` 原子写入批量缓冲分片（无长锁、防小文件放大）；
3. 归并阶段必须在 PG 唯一发布锁（`assert_lock_alive`）保护下按 `diagonal_relaxed` 合并并以全行严格去重
   写入受控 `lake/raw_source/`（ZSTD Parquet），杜绝按不完整键误吞任何历史修订记录。
"""

from __future__ import annotations

import atexit
import os
import threading
import uuid
import weakref
import zlib
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import psycopg
import pyarrow.parquet as pq
from tenacity import (
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_incrementing,
)

from stock_a.pro_v2.config import ProV2Config
from stock_a.pro_v2.scheduler.pg_state import assert_lock_alive

# 32 个 Tushare 接口在 lake/raw_source/ 下的完整目录布局（8 单文件 + 12 年分区 + 12 十六分桶 = 32）
SINGLE_FILE_SOURCE_APIS: dict[str, str] = {
    "trade_cal": "trade_cal.parquet",
    "hk_tradecal": "hk_trade_cal.parquet",
    "stock_basic": "stock_basic.parquet",
    "namechange": "namechange.parquet",
    "index_classify": "sw_industry_classify.parquet",
    "index_member_all": "sw_industry_members.parquet",
    "disclosure_date": "disclosure_date.parquet",
    "moneyflow_hsgt": "moneyflow_hsgt.parquet",
}

YEAR_PARTITIONED_SOURCE_APIS: frozenset[str] = frozenset(
    {
        "daily",
        "adj_factor",
        "daily_basic",
        "index_daily",
        "stk_limit",
        "suspend_d",
        "moneyflow",
        "margin",
        "margin_detail",
        "top_list",
        "top_inst",
        "block_trade",
    }
)

BUCKETED_SOURCE_APIS: dict[str, str] = {
    "income": "fundamentals/income",
    "balancesheet": "fundamentals/balancesheet",
    "cashflow": "fundamentals/cashflow",
    "fina_indicator": "fundamentals/fina_indicator",
    "dividend": "fundamentals/dividend",
    "forecast": "fundamentals/forecast",
    "express": "fundamentals/express",
    "stk_holdernumber": "chips/holdernumber",
    "top10_floatholders": "chips/top10_floatholders",
    "stk_holdertrade": "chips/holdertrade",
    "pledge_stat": "chips/pledge_stat",
    "repurchase": "chips/repurchase",
}

ALL_RAW_SOURCE_APIS: frozenset[str] = (
    frozenset(SINGLE_FILE_SOURCE_APIS)
    | YEAR_PARTITIONED_SOURCE_APIS
    | frozenset(BUCKETED_SOURCE_APIS)
)

_NUM_SOURCE_BUCKETS = 16
_ACTIVE_BUFFERS_LOCK = threading.Lock()
_ACTIVE_BUFFERS: dict[str, list[weakref.ReferenceType[RawSourceCaptureBuffer]]] = {}


def _atomic_write_source_parquet(
    df: pl.DataFrame,
    output_path: Path,
    *,
    row_group_size: int | None = None,
) -> Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_name(f".{output_path.name}.tmp.{uuid.uuid4().hex}")
    try:
        pq.write_table(
            df.to_arrow(),
            tmp_path,
            compression="zstd",
            row_group_size=row_group_size,
        )
        retrying = Retrying(
            stop=stop_after_attempt(4),
            retry=retry_if_exception_type(PermissionError),
            wait=wait_incrementing(start=0.05, increment=0.05),
            reraise=True,
        )
        retrying(os.replace, tmp_path, output_path)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise
    return output_path


def _concat_source_frames(frames: list[pl.DataFrame]) -> pl.DataFrame:
    non_empty = [f for f in frames if not f.is_empty()]
    if not non_empty:
        return frames[0] if frames else pl.DataFrame()
    return pl.concat(non_empty, how="diagonal_relaxed")


def _extract_year_label(val: Any) -> str:
    if isinstance(val, date):
        return f"{val.year:04d}"
    text = str(val or "").strip()
    if len(text) >= 4 and text[:4].isdigit():
        return text[:4]
    return "unknown"


def _raw_bucket_id(val: Any) -> int:
    text = str(val or "").strip().upper()
    return int(zlib.crc32(text.encode("utf-8")) % _NUM_SOURCE_BUCKETS)


class RawSourceCaptureBuffer:
    """线程安全的无锁原始响应缓冲器：批量将 Tushare 原样响应刷入 `_inbox/_raw_source/<api>/`。"""

    def __init__(
        self,
        inbox_root: Path,
        *,
        flush_calls: int = 64,
        flush_rows: int = 50_000,
    ) -> None:
        self.inbox_root = Path(inbox_root)
        self._flush_calls = max(1, int(flush_calls))
        self._flush_rows = max(1, int(flush_rows))
        self._lock = threading.Lock()
        self._frames: dict[str, list[pl.DataFrame]] = {}
        self._rows: dict[str, int] = {}
        self._register()

    def _key(self) -> str:
        return str(self.inbox_root.resolve(strict=False)).lower()

    def _register(self) -> None:
        key = self._key()
        with _ACTIVE_BUFFERS_LOCK:
            refs = [r for r in _ACTIVE_BUFFERS.get(key, []) if r() is not None]
            refs.append(weakref.ref(self))
            _ACTIVE_BUFFERS[key] = refs

    def capture(self, api_name: str, df: pl.DataFrame) -> None:
        """原样暂存单次 Tushare 接口返回的非空 DataFrame（零修改、零删行、零删列）。"""
        if api_name not in ALL_RAW_SOURCE_APIS or df.is_empty():
            return
        to_write: list[pl.DataFrame] | None = None
        with self._lock:
            bucket = self._frames.setdefault(api_name, [])
            bucket.append(df)
            cur_rows = self._rows.get(api_name, 0) + df.height
            self._rows[api_name] = cur_rows
            if len(bucket) >= self._flush_calls or cur_rows >= self._flush_rows:
                to_write = self._frames.pop(api_name, [])
                self._rows.pop(api_name, None)
        if to_write:
            self._write_inbox_batch(api_name, to_write)

    def flush(self, *, api_names: Sequence[str] | None = None) -> list[Path]:
        """将当前内存缓冲中的全部（或指定接口）原始响应原子刷盘至 `_inbox/_raw_source/`。"""
        drained: list[tuple[str, list[pl.DataFrame]]] = []
        target_set = set(api_names) if api_names is not None else None
        with self._lock:
            keys = [
                k
                for k in list(self._frames.keys())
                if target_set is None or k in target_set
            ]
            for k in keys:
                frames = self._frames.pop(k, [])
                self._rows.pop(k, None)
                if frames:
                    drained.append((k, frames))
        written: list[Path] = []
        for api_name, frames in drained:
            path = self._write_inbox_batch(api_name, frames)
            if path is not None:
                written.append(path)
        return written

    def _write_inbox_batch(
        self, api_name: str, frames: list[pl.DataFrame]
    ) -> Path | None:
        combined = _concat_source_frames(frames)
        if combined.is_empty():
            return None
        shard = self.inbox_root / api_name / f"{uuid.uuid4().hex}.parquet"
        return _atomic_write_source_parquet(combined, shard)


def flush_registered_capture_buffers(
    inbox_root: Path, *, api_names: Sequence[str] | None = None
) -> list[Path]:
    """触发绑定到指定 `raw_source_inbox_root` 的全部活跃缓冲器刷盘。"""
    key = str(Path(inbox_root).resolve(strict=False)).lower()
    with _ACTIVE_BUFFERS_LOCK:
        alive: list[RawSourceCaptureBuffer] = []
        kept_refs: list[weakref.ReferenceType[RawSourceCaptureBuffer]] = []
        for ref in _ACTIVE_BUFFERS.get(key, []):
            obj = ref()
            if obj is not None:
                alive.append(obj)
                kept_refs.append(ref)
        if kept_refs:
            _ACTIVE_BUFFERS[key] = kept_refs
        else:
            _ACTIVE_BUFFERS.pop(key, None)
    out: list[Path] = []
    for buf in alive:
        out.extend(buf.flush(api_names=api_names))
    return out


def _flush_all_active_buffers_atexit() -> None:
    """进程退出兜底：将内存缓冲中尚未刷盘的原始响应安全落盘至 `_inbox/_raw_source/`（零触碰 PG/raw_source）。"""
    with _ACTIVE_BUFFERS_LOCK:
        alive: list[RawSourceCaptureBuffer] = []
        for refs in _ACTIVE_BUFFERS.values():
            for ref in refs:
                obj = ref()
                if obj is not None:
                    alive.append(obj)
    for buf in alive:
        try:
            buf.flush()
        except OSError:
            pass


atexit.register(_flush_all_active_buffers_atexit)


def _merge_exact_rows(target: Path, incoming: pl.DataFrame) -> pl.DataFrame:
    if target.is_file():
        old_df = pl.read_parquet(target)
        combined = (
            _concat_source_frames([old_df, incoming])
            if not old_df.is_empty()
            else incoming
        )
    else:
        combined = incoming
    return combined.unique(maintain_order=True)


def merge_raw_source_df(
    conn: psycopg.Connection[Any],
    config: ProV2Config,
    api_name: str,
    raw_df: pl.DataFrame,
    *,
    check_lock_fn: Callable[[psycopg.Connection[Any]], Any] = assert_lock_alive,
) -> list[Path]:
    """在 PG 发布锁保护下将单接口纯原始 DataFrame 原子合并进 `lake/raw_source/`。"""
    check_lock_fn(conn)
    if api_name not in ALL_RAW_SOURCE_APIS:
        raise ValueError(f"未知 raw_source 归档接口：{api_name}")
    if raw_df.is_empty():
        return []

    source_root = config.raw_source_root
    source_root.mkdir(parents=True, exist_ok=True)

    # 1. 单文件归档（8 接口）
    if api_name in SINGLE_FILE_SOURCE_APIS:
        target = source_root / SINGLE_FILE_SOURCE_APIS[api_name]
        merged = _merge_exact_rows(target, raw_df)
        _atomic_write_source_parquet(merged, target)
        return [target]

    # 2. 按年分区归档（12 接口；不改动原始 trade_date 列，仅提取年份路由目录）
    if api_name in YEAR_PARTITIONED_SOURCE_APIS:
        if "trade_date" in raw_df.columns:
            with_year = raw_df.with_columns(
                pl.col("trade_date")
                .map_elements(_extract_year_label, return_dtype=pl.String)
                .alias("_raw_src_year")
            )
        else:
            with_year = raw_df.with_columns(pl.lit("unknown").alias("_raw_src_year"))
        written: list[Path] = []
        for (year_lbl,), part_df in with_year.group_by(
            "_raw_src_year", maintain_order=True
        ):
            clean_part = part_df.drop("_raw_src_year")
            target = source_root / api_name / f"year={year_lbl}" / "part.parquet"
            merged = _merge_exact_rows(target, clean_part)
            _atomic_write_source_parquet(merged, target, row_group_size=25_000)
            written.append(target)
        return written

    # 3. 16 哈希分桶归档（12 接口；按原始 ts_code 分桶，不因非标准代码抛错或丢行）
    subdir = BUCKETED_SOURCE_APIS[api_name]
    if "ts_code" in raw_df.columns:
        with_bucket = raw_df.with_columns(
            pl.col("ts_code")
            .map_elements(_raw_bucket_id, return_dtype=pl.Int32)
            .alias("_raw_src_bucket")
        )
    else:
        with_bucket = raw_df.with_columns(
            pl.lit(0, dtype=pl.Int32).alias("_raw_src_bucket")
        )
    written = []
    for (b_id,), part_df in with_bucket.group_by(
        "_raw_src_bucket", maintain_order=True
    ):
        clean_part = part_df.drop("_raw_src_bucket")
        target = source_root / subdir / f"bucket={int(b_id):02d}" / "part.parquet"
        merged = _merge_exact_rows(target, clean_part)
        _atomic_write_source_parquet(merged, target)
        written.append(target)
    return written


def flush_raw_source_inbox(
    conn: psycopg.Connection[Any],
    config: ProV2Config,
    *,
    api_names: Sequence[str] | None = None,
    check_lock_fn: Callable[[psycopg.Connection[Any]], Any] = assert_lock_alive,
) -> dict[str, list[Path]]:
    """在 PG 发布锁内刷出活跃缓冲并归并 `_inbox/_raw_source/` 全部暂存分片进 `lake/raw_source/`。"""
    check_lock_fn(conn)
    inbox_root = config.raw_source_inbox_root
    flush_registered_capture_buffers(inbox_root, api_names=api_names)
    if not inbox_root.is_dir():
        return {}
    target_set = set(api_names) if api_names is not None else None
    results: dict[str, list[Path]] = {}
    for api_dir in sorted(inbox_root.iterdir()):
        if not api_dir.is_dir():
            continue
        api_name = api_dir.name
        if api_name not in ALL_RAW_SOURCE_APIS:
            continue
        if target_set is not None and api_name not in target_set:
            continue
        shards = sorted(api_dir.glob("*.parquet"))
        if not shards:
            continue
        frames = [pl.read_parquet(p) for p in shards]
        combined = _concat_source_frames(frames)
        written = (
            merge_raw_source_df(
                conn, config, api_name, combined, check_lock_fn=check_lock_fn
            )
            if not combined.is_empty()
            else []
        )
        for p in shards:
            try:
                p.unlink()
            except OSError:
                pass
        if written:
            results[api_name] = written
    return results


def list_raw_source_files(config: ProV2Config, api_name: str) -> list[Path]:
    """列出指定接口在 `lake/raw_source/` 下的全部已落盘原始 Parquet 文件。"""
    if api_name not in ALL_RAW_SOURCE_APIS:
        raise ValueError(f"未知 raw_source 归档接口：{api_name}")
    root = config.raw_source_root
    if api_name in SINGLE_FILE_SOURCE_APIS:
        p = root / SINGLE_FILE_SOURCE_APIS[api_name]
        return [p] if p.is_file() else []
    if api_name in YEAR_PARTITIONED_SOURCE_APIS:
        d = root / api_name
        return sorted(d.glob("year=*/part.parquet")) if d.is_dir() else []
    d = root / BUCKETED_SOURCE_APIS[api_name]
    return sorted(d.glob("bucket=*/part.parquet")) if d.is_dir() else []


__all__ = [
    "ALL_RAW_SOURCE_APIS",
    "BUCKETED_SOURCE_APIS",
    "SINGLE_FILE_SOURCE_APIS",
    "YEAR_PARTITIONED_SOURCE_APIS",
    "RawSourceCaptureBuffer",
    "flush_raw_source_inbox",
    "flush_registered_capture_buffers",
    "list_raw_source_files",
    "merge_raw_source_df",
]
