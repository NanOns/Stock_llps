"""不可变快照原子发布器、raw/ 锁内归并、safe_hardlink_or_copy、latest_views.sql 生成与跨进程读租约 GC。"""

from __future__ import annotations

import json
import os
import re
import shutil
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl
import pyarrow.parquet as pq
import psycopg

from stock_a.pro_v2.client.tushare_fin_chip_fetcher import (
    BUCKETED_RAW_DOMAINS,
    bucket_dir_name,
    bucket_for_ts_code,
)
from stock_a.pro_v2.client.tushare_market_fetcher import atomic_write_parquet
from stock_a.pro_v2.config import (
    ProV2Config,
    load_pro_v2_config,
    validate_same_volume,
)
from stock_a.pro_v2.lake.raw_source_archive import (
    ALL_RAW_SOURCE_APIS,
    flush_raw_source_inbox,
)
from stock_a.pro_v2.lake.schemas import (
    CURRENT_SCHEMA_CONTRACT_VERSION,
    LAKE_TABLE_SCHEMAS,
    LEGACY_SCHEMA_CONTRACT_VERSION,
    POSITIVE_BIT_SPEC,
    RISK_BIT_SPEC,
    TUSHARE_31_UNIT_SPECS,
    compute_all_table_schema_hashes,
    compute_arrow_schema_hash,
    get_table_schema,
    sanitize_df,
    write_empty_placeholder,
)
from stock_a.pro_v2.lake.view_comments import (
    VIEW_COMMENTS_CN,
    build_column_comment_map,
)
from stock_a.pro_v2.scheduler.pg_state import (
    assert_lock_alive,
    cleanup_expired_leases,
    connect_v2,
    get_active_snapshot,
    list_active_leased_snapshots,
    set_active_snapshot,
)

from stock_a.pro_v2.lake.table_registry import (
    ENTITY_KEY_UPSERT_TABLES,
    EXTERNAL_SNAPSHOT_TABLES,
    SINGLE_FILE_RAW_DOMAINS,
    TABLE_DATE_COL,
    TABLE_SORT_AND_ROWGROUP,
    TABLE_SYMBOL_DAY_KEYS,
    V3_SCHEMA_CHANGED_TABLES,
    YEAR_PARTITIONED_RAW_DOMAINS,
    YEAR_PARTITIONED_SNAPSHOT_TABLES,
    get_contract_changed_tables,
)
from stock_a.pro_v2.lake.views_renderer import (
    _append_view_and_col_comments,
    _atomic_write_text,
    _resolve_actual_columns,
    _sql_quote,
    render_latest_views_sql,
)

_RE_SNAPSHOT_DIR = re.compile(r"^v_(\d{8}_\d{6})_(\d{6})_([0-9a-f]{6})$")
MANIFEST_FILENAME = "manifest.json"
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
_RAW_DOMAIN_TO_SOURCE_API: dict[str, str] = {
    "hk_trade_cal": "hk_tradecal",
    "sw_industry_classify": "index_classify",
    "sw_industry_members": "index_member_all",
    "holdernumber": "stk_holdernumber",
    "holdertrade": "stk_holdertrade",
}


@dataclass(frozen=True)
class SnapshotPublishResult:
    """不可变快照发布结果摘要。"""

    snapshot_dir: str
    snapshot_seq: int
    latest_trade_date: date | None
    reused_files: int
    written_files: int
    placeholder_files: int
    latest_views_sql: Path
    schema_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION


@dataclass(frozen=True)
class StagedSnapshot:
    """已落盘于 _staging 且写入 manifest.json、等待门禁校验与原子提交的候选快照句柄。"""

    snapshot_name: str
    next_seq: int
    parent_snapshot_seq: int | None
    effective_trade_date: date | None
    staging_dir: Path
    target_dir: Path
    reused_files: int
    written_files: int
    placeholder_files: int
    schema_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION


def read_snapshot_manifest(snapshot_root: Path) -> dict[str, Any] | None:
    """读取快照目录下的 manifest.json；历史旧快照（v2.7）无此文件时返回 None。"""
    m_path = snapshot_root / MANIFEST_FILENAME
    if not m_path.is_file():
        return None
    data = json.loads(m_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not data.get("schema_contract_version"):
        raise ValueError(f"快照清单文件损坏或缺少 schema_contract_version：{m_path}")
    return data


def resolve_snapshot_contract_version(
    snapshot_root: Path,
    *,
    pg_version: str | None = None,
) -> str:
    """解析物理快照目录的契约版本：有 manifest 按 manifest 校验，无 manifest 统一降级为 v2.7。"""
    manifest = read_snapshot_manifest(snapshot_root)
    if manifest is not None:
        m_ver = str(manifest["schema_contract_version"])
        if pg_version is not None and str(pg_version) != m_ver:
            raise ValueError(
                f"快照契约版本分裂：PG={pg_version} 与 manifest.json={m_ver} 不一致（{snapshot_root}）"
            )
        return m_ver
    # R3-P1-07：缺失 manifest.json 时严禁轻信 pg_version 冒充 v3.0，一律保守降级为 v2.7
    if pg_version and str(pg_version) != LEGACY_SCHEMA_CONTRACT_VERSION:
        import logging

        logging.getLogger(__name__).warning(
            "快照目录缺失 manifest.json（PG 标记为 %s），保守降级按 %s 识别：%s",
            pg_version,
            LEGACY_SCHEMA_CONTRACT_VERSION,
            snapshot_root,
        )
    return LEGACY_SCHEMA_CONTRACT_VERSION


def _list_parent_table_files(parent_root: Path, table_name: str) -> list[Path]:
    if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
        t_dir = parent_root / table_name
        if not t_dir.is_dir():
            return []
        return sorted(t_dir.glob("year=*/part.parquet"))
    p = parent_root / f"{table_name}.parquet"
    return [p] if p.is_file() else []


def _parent_files_have_rows(files: list[Path]) -> bool:
    for f in files:
        try:
            if pq.read_metadata(f).num_rows > 0:
                return True
        except OSError:
            return True
    return False


def _evaluate_parent_table_reuse(
    *,
    table_name: str,
    parent_root: Path | None,
    parent_manifest: dict[str, Any] | None,
    parent_contract: str,
    target_contract: str = CURRENT_SCHEMA_CONTRACT_VERSION,
    current_hashes: dict[str, str],
) -> tuple[bool, bool, list[Path]]:
    """判定父快照指定表是否允许复用文件及是否允许跳过父分区重复 sanitize_df。

    返回 (can_reuse_files, trust_parent_skip_sanitize, parent_files)：
    - 同契约且 manifest.table_schema_hashes 一致：允许复用且跳过父分区重复清洗；
    - 跨契约（如 v2.7/v3.0 -> v3.1）：变更表（如 symbol_details/dividend）强拒复用并要求从原始层重建；
      未变更表经 manifest.table_schema_hashes（若存在）与物理 Parquet Schema 逐文件哈希双重核验一致后允许硬链复用，但不跳过清洗。
    """
    if parent_root is None:
        return False, False, []
    parent_files = _list_parent_table_files(parent_root, table_name)
    if not parent_files:
        return False, False, []

    target_hash = current_hashes[table_name]
    if parent_contract == target_contract and parent_manifest:
        m_hashes = parent_manifest.get("table_schema_hashes") or {}
        if m_hashes.get(table_name) == target_hash:
            return True, True, parent_files

    changed_tables = get_contract_changed_tables(parent_contract, target_contract)
    if table_name in changed_tables:
        return False, False, parent_files

    if parent_manifest:
        m_hashes = parent_manifest.get("table_schema_hashes") or {}
        if table_name in m_hashes and m_hashes.get(table_name) != target_hash:
            return False, False, parent_files

    # 跨契约未变更表：逐文件核验物理 Arrow Schema 哈希完全匹配方可复用
    for pf in parent_files:
        try:
            if compute_arrow_schema_hash(pq.read_schema(pf)) != target_hash:
                return False, False, parent_files
        except OSError:
            return False, False, parent_files
    return True, False, parent_files


@dataclass(frozen=True)
class SnapshotGCReport:
    """不可变快照延迟安全回收结果报告。"""

    kept: tuple[str, ...]
    deleted: tuple[str, ...]
    skipped_locked: tuple[str, ...]
    expired_leases_cleaned: int


def safe_hardlink_or_copy(src: Path, dst: Path) -> str:
    """优先同卷硬链接零拷贝复用；遇 WinError 1142(1023 上限)/跨盘自动降级 copy2。"""
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    try:
        os.link(src, dst)
        return "hardlink"
    except OSError:
        shutil.copy2(src, dst)
        return "copy"


def generate_snapshot_name(snapshot_seq: int, *, now: datetime | None = None) -> str:
    """生成唯一不可变快照目录名：v_<YYYYMMDD_HHMMSS>_<seq6>_<rand6>。"""
    dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ts_part = dt.strftime("%Y%m%d_%H%M%S")
    rand_part = uuid.uuid4().hex[:6]
    return f"v_{ts_part}_{snapshot_seq:06d}_{rand_part}"


def parse_snapshot_name(name: str) -> tuple[datetime, int] | None:
    """解析快照目录名中的 UTC 发布时间与递增序号；非法目录名返回 None。"""
    match = _RE_SNAPSHOT_DIR.fullmatch(name)
    if match is None:
        return None
    ts_str, seq_str, _ = match.groups()
    dt = datetime.strptime(ts_str, "%Y%m%d_%H%M%S").replace(tzinfo=timezone.utc)
    return dt, int(seq_str)


def _snapshot_table_rel_path(table_name: str, year: int | None = None) -> Path:
    if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
        y_label = f"year={year:04d}" if year is not None else "year=0000"
        return Path(table_name) / y_label / "part.parquet"
    return Path(f"{table_name}.parquet")


class SnapshotManager:
    """不可变快照原子发布、raw/ 锁内合并与跨进程读租约 GC 管理器。"""

    def __init__(self, config: ProV2Config | None = None) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        validate_same_volume(self.config.staging_root, self.config.snapshots_root)
        validate_same_volume(self.config.trash_root, self.config.snapshots_root)
        for directory in (
            self.config.raw_root,
            self.config.raw_source_root,
            self.config.snapshots_root,
            self.config.staging_root,
            self.config.inbox_root,
            self.config.trash_root,
        ):
            directory.mkdir(parents=True, exist_ok=True)

    def _flush_source_archive_in_lock(
        self,
        conn: psycopg.Connection[Any],
        *,
        domain: str | None = None,
        api_name: str | None = None,
    ) -> None:
        """在已持有的 PG 发布锁内将待落盘的纯原始 Tushare 响应归并至 `lake/raw_source/`。"""
        if domain is None and api_name is None:
            flush_raw_source_inbox(conn, self.config, check_lock_fn=assert_lock_alive)
            return
        raw_key = (api_name or domain or "").strip().strip("/")
        tail_key = raw_key.split("/")[-1] if raw_key else ""
        src_api = _RAW_DOMAIN_TO_SOURCE_API.get(
            raw_key, _RAW_DOMAIN_TO_SOURCE_API.get(tail_key, tail_key)
        )
        if src_api in ALL_RAW_SOURCE_APIS:
            flush_raw_source_inbox(
                conn,
                self.config,
                api_names=[src_api],
                check_lock_fn=assert_lock_alive,
            )

    # ---------- 锁内 raw/ 合并 ----------
    def merge_df_into_raw(
        self,
        conn: psycopg.Connection[Any],
        domain: str,
        incoming_df: pl.DataFrame,
        *,
        api_name: str | None = None,
        replace_scope: str = "dedup_merge",
        clear_dates: Sequence[date] | None = None,
    ) -> list[Path]:
        """在 PG 发布锁保护下将新采集数据原子合并进 raw/。

        replace_scope 显式契约：
        - dedup_merge：普通去重合并域；
        - full_table：单文件维表全量修订原子替换（撤回上游已删除旧区间）；
        - full_day / symbol_day：top_inst 与 block_trade 必须显式二选一，严禁隐式 auto 误删全市场；
        - 若全市场重拉返回合法空日，通过 clear_dates 显式清空指定日期旧脏行。
        """
        assert_lock_alive(conn)
        valid_scopes = {"dedup_merge", "full_table", "full_day", "symbol_day"}
        if replace_scope not in valid_scopes:
            raise ValueError(
                f"非法 raw 合并模式：{replace_scope}（已废除隐式 auto），允许值：{sorted(valid_scopes)}"
            )
        if domain in {"block_trade", "top_inst"} and replace_scope not in {
            "full_day",
            "symbol_day",
        }:
            raise ValueError(
                f"域 {domain} 必须显式指定 replace_scope='full_day' 或 'symbol_day'，拒绝隐式整日覆盖"
            )
        # 无论清洗后是否过滤为空（如 margin_detail 剔除 ETF），先把对应接口的纯原始响应归并落盘 raw_source/
        self._flush_source_archive_in_lock(conn, domain=domain, api_name=api_name)
        clear_list = list(clear_dates or ())
        if incoming_df.is_empty() and not clear_list:
            return []
        spec_key = api_name or domain
        dedup_keys = (
            list(TUSHARE_31_UNIT_SPECS[spec_key].dedup_keys)
            if spec_key in TUSHARE_31_UNIT_SPECS
            else []
        )

        # 1. 单文件表
        if domain in SINGLE_FILE_RAW_DOMAINS:
            target = self.config.raw_root / SINGLE_FILE_RAW_DOMAINS[domain]
            if replace_scope == "full_table":
                if incoming_df.is_empty():
                    raise ValueError(
                        f"单文件维表 {domain} full_table 拒绝传入空表静默清空历史"
                    )
                keys = [k for k in dedup_keys if k in incoming_df.columns]
                merged = (
                    incoming_df.unique(subset=keys, keep="last", maintain_order=True)
                    if keys
                    else incoming_df
                )
            else:
                merged = self._merge_with_existing(target, incoming_df, dedup_keys)
            atomic_write_parquet(merged, target)
            return [target]

        # 2. 年分区表（block_trade 与 top_inst 走显式整日或按股当日替换，杜绝误删与 seq_no 残留）
        if domain in YEAR_PARTITIONED_RAW_DOMAINS:
            if not incoming_df.is_empty() and "trade_date" not in incoming_df.columns:
                raise ValueError(f"年分区域 {domain} 缺少 trade_date 列")
            written: list[Path] = []
            touched_years: set[int] = set(d.year for d in clear_list)
            grouped: dict[int, pl.DataFrame] = {}
            if not incoming_df.is_empty():
                null_td_cnt = int(
                    incoming_df.select(pl.col("trade_date").is_null().sum()).item()
                )
                if null_td_cnt > 0:
                    raise ValueError(
                        f"年分区域 {domain} 存在 trade_date 为 NULL 的记录（共 {null_td_cnt} 行），禁止静默丢弃"
                    )
                with_year = incoming_df.with_columns(
                    pl.col("trade_date").dt.year().alias("_part_year")
                )
                for (year_val,), part_df in with_year.group_by(
                    "_part_year", maintain_order=True
                ):
                    if year_val is None:
                        raise ValueError(
                            f"年分区域 {domain} 存在 trade_date 为 NULL 的记录（共 {part_df.height} 行），禁止静默丢弃"
                        )
                    yv = int(year_val)
                    grouped[yv] = part_df.drop("_part_year")
                    touched_years.add(yv)
            clear_by_year: dict[int, list[date]] = {}
            for d in clear_list:
                clear_by_year.setdefault(d.year, []).append(d)

            for yv in sorted(touched_years):
                target = (
                    self.config.raw_root / domain / f"year={yv:04d}" / "part.parquet"
                )
                clean_part = grouped.get(yv)
                y_clears = clear_by_year.get(yv, [])
                if domain in {"block_trade", "top_inst"}:
                    if clean_part is None or clean_part.is_empty():
                        if target.is_file() and y_clears:
                            old_df = pl.read_parquet(target)
                            kept = old_df.filter(~pl.col("trade_date").is_in(y_clears))
                            atomic_write_parquet(kept, target)
                            written.append(target)
                        continue
                    if replace_scope == "symbol_day":
                        merged = self._replace_symbol_days_with_existing(
                            target, clean_part, extra_clear_days=y_clears
                        )
                    else:
                        merged = self._replace_days_with_existing(
                            target,
                            clean_part,
                            day_col="trade_date",
                            extra_clear_days=y_clears,
                        )
                else:
                    if clean_part is None or clean_part.is_empty():
                        if target.is_file() and y_clears:
                            old_df = pl.read_parquet(target)
                            kept = old_df.filter(~pl.col("trade_date").is_in(y_clears))
                            atomic_write_parquet(kept, target)
                            written.append(target)
                        continue
                    merged = self._merge_with_existing(
                        target, clean_part, dedup_keys, extra_clear_days=y_clears
                    )
                if not merged.is_empty() and "trade_date" in merged.columns:
                    raw_sort = (
                        ["trade_date", "ts_code"]
                        if "ts_code" in merged.columns
                        else ["trade_date"]
                    )
                    merged = merged.sort(raw_sort)
                atomic_write_parquet(merged, target, row_group_size=25_000)
                written.append(target)
            return written

        # 3. 16 哈希分桶表（fundamentals/* 与 chips/*）
        if domain in BUCKETED_RAW_DOMAINS:
            if "ts_code" not in incoming_df.columns:
                raise ValueError(f"分桶域 {domain} 缺少 ts_code 列")
            subdir = BUCKETED_RAW_DOMAINS[domain]
            with_bucket = incoming_df.with_columns(
                pl.col("ts_code")
                .cast(pl.String)
                .map_elements(bucket_for_ts_code, return_dtype=pl.Int32)
                .alias("_bucket_id")
            )
            written = []
            for (b_id,), part_df in with_bucket.group_by(
                "_bucket_id", maintain_order=True
            ):
                clean_part = part_df.drop("_bucket_id")
                target = (
                    self.config.raw_root
                    / subdir
                    / bucket_dir_name(int(b_id))
                    / "part.parquet"
                )
                merged = self._merge_with_existing(
                    target,
                    clean_part,
                    dedup_keys,
                    preserve_value_conflicts=(
                        domain in {"income", "balancesheet", "cashflow"}
                    ),
                )
                atomic_write_parquet(merged, target)
                written.append(target)
            return written

        raise ValueError(f"未知 raw 数据域：{domain}")

    def clear_raw_bucketed_ann_window(
        self,
        conn: psycopg.Connection[Any],
        domain: str,
        *,
        start_date: date,
        end_date: date,
        date_col: str = "ann_date",
    ) -> set[str]:
        """在 PG 发布锁内清理分桶公告域在 [start_date, end_date] 内已被上游撤回的旧行，返回受影响 ts_code。"""
        assert_lock_alive(conn)
        if domain not in BUCKETED_RAW_DOMAINS:
            return set()
        subdir = self.config.raw_root / BUCKETED_RAW_DOMAINS[domain]
        if not subdir.is_dir():
            return set()
        removed_syms: set[str] = set()
        for pf in sorted(subdir.glob("bucket=*/part.parquet")):
            try:
                old_df = pl.read_parquet(pf)
            except OSError:
                continue
            if old_df.is_empty() or date_col not in old_df.columns:
                continue
            d_expr = pl.col(date_col).cast(pl.Date, strict=False)
            hit_mask = (
                d_expr.is_not_null() & (d_expr >= start_date) & (d_expr <= end_date)
            )
            hits = old_df.filter(hit_mask)
            if hits.is_empty():
                continue
            if "ts_code" in hits.columns:
                removed_syms.update(
                    str(c)
                    for c in hits["ts_code"]
                    .cast(pl.String)
                    .drop_nulls()
                    .unique()
                    .to_list()
                    if str(c).strip()
                )
            kept = old_df.filter(~hit_mask)
            atomic_write_parquet(kept, pf)
        return removed_syms

    def merge_inbox_files_into_raw(
        self,
        conn: psycopg.Connection[Any],
        domain: str,
        inbox_files: list[Path],
        *,
        api_name: str | None = None,
        delete_inbox_after_merge: bool = True,
        replace_scope: str = "dedup_merge",
    ) -> list[Path]:
        """在 PG 发布锁内一次性归并多个 _inbox 小分片至 raw/；缺任何分片文件直接硬报错。"""
        assert_lock_alive(conn)
        missing_files = [str(p) for p in inbox_files if not p.is_file()]
        if missing_files:
            raise FileNotFoundError(
                f"域 {domain} 归并中止：以下 _inbox 分片物理文件缺失：{missing_files[:5]}"
            )
        if not inbox_files:
            self._flush_source_archive_in_lock(conn, domain=domain, api_name=api_name)
            return []
        frames = [pl.read_parquet(p) for p in inbox_files]
        non_empty = [f for f in frames if not f.is_empty()]
        written: list[Path] = []
        if non_empty:
            combined = pl.concat(non_empty, how="diagonal_relaxed")
            written = self.merge_df_into_raw(
                conn,
                domain,
                combined,
                api_name=api_name,
                replace_scope=replace_scope,
            )
        else:
            self._flush_source_archive_in_lock(conn, domain=domain, api_name=api_name)
        if delete_inbox_after_merge:
            for p in inbox_files:
                try:
                    p.unlink()
                except OSError:
                    pass
        return written

    @staticmethod
    def _merge_with_existing(
        target: Path,
        incoming: pl.DataFrame,
        dedup_keys: list[str],
        *,
        extra_clear_days: Sequence[date] = (),
        preserve_value_conflicts: bool = False,
    ) -> pl.DataFrame:
        if target.is_file():
            old_df = pl.read_parquet(target)
            if (
                extra_clear_days
                and "trade_date" in old_df.columns
                and not old_df.is_empty()
            ):
                old_df = old_df.filter(
                    ~pl.col("trade_date").is_in(list(extra_clear_days))
                )
            combined = (
                pl.concat([old_df, incoming], how="diagonal_relaxed")
                if not old_df.is_empty()
                else incoming
            )
        else:
            combined = incoming
        if preserve_value_conflicts:
            return combined.unique(maintain_order=True)
        keys = [k for k in dedup_keys if k in combined.columns]
        if keys:
            combined = combined.unique(subset=keys, keep="last", maintain_order=True)
        return combined

    @staticmethod
    def _replace_days_with_existing(
        target: Path,
        incoming: pl.DataFrame,
        *,
        day_col: str,
        extra_clear_days: Sequence[date] = (),
    ) -> pl.DataFrame:
        """按整日先删后插替换（全市场整日拉取时使用，严禁 anti_join 误删合法同笔）。"""
        if not target.is_file():
            return incoming
        old_df = pl.read_parquet(target)
        if old_df.is_empty():
            return incoming
        incoming_days = list(
            set(incoming[day_col].drop_nulls().unique().to_list())
            | set(extra_clear_days)
        )
        if not incoming_days:
            return old_df
        kept_old = old_df.filter(~pl.col(day_col).is_in(incoming_days))
        if kept_old.is_empty():
            return incoming
        return pl.concat([kept_old, incoming], how="diagonal_relaxed")

    @staticmethod
    def _replace_symbol_days_with_existing(
        target: Path,
        incoming: pl.DataFrame,
        *,
        extra_clear_days: Sequence[date] = (),
    ) -> pl.DataFrame:
        """按 (ts_code, trade_date) 精准替换单股当日记录，严防按股拉取清空同日全市场数据；同时支持显式 clear_dates。"""
        if not target.is_file():
            return incoming
        old_df = pl.read_parquet(target)
        if old_df.is_empty():
            return incoming
        if extra_clear_days and "trade_date" in old_df.columns:
            old_df = old_df.filter(~pl.col("trade_date").is_in(list(extra_clear_days)))
            if old_df.is_empty():
                return incoming
        key_df = incoming.select(["ts_code", "trade_date"]).unique()
        if key_df.is_empty():
            return old_df
        kept_old = old_df.join(key_df, on=["ts_code", "trade_date"], how="anti")
        if kept_old.is_empty():
            return incoming
        return pl.concat([kept_old, incoming], how="diagonal_relaxed")

    # ---------- 不可变快照两阶段暂存与原子发布（R2-P0-10 支持 _staging 门禁前置） ----------
    def stage_snapshot(
        self,
        conn: psycopg.Connection[Any],
        *,
        table_payloads: dict[str, pl.DataFrame | dict[int, pl.DataFrame]] | None = None,
        prebuilt_table_files: dict[str, Path | dict[int, Path]] | None = None,
        write_mode: str = "UPSERT_DATES",
        clear_ranges: dict[str, Sequence[date]] | None = None,
        entity_clear_scopes: dict[str, tuple[Sequence[date], Sequence[str] | None]]
        | None = None,
        full_replace_tables: Sequence[str] | frozenset[str] | set[str] | None = None,
        full_replace_allow_empty_tables: Sequence[str]
        | frozenset[str]
        | set[str]
        | None = None,
        latest_trade_date: date | None = None,
        now: datetime | None = None,
        schema_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION,
        require_lock: bool = True,
    ) -> StagedSnapshot:
        """构建完整候选快照至 _staging（含 manifest.json），绝不修改 snapshots/ 或 PG active_snapshot。"""
        if require_lock:
            assert_lock_alive(conn)
        validate_same_volume(self.config.staging_root, self.config.snapshots_root)
        validate_same_volume(self.config.trash_root, self.config.snapshots_root)
        valid_modes = {
            "FULL_PARTITION",
            "UPSERT_DATES",
            "UPSERT_SYMBOL_DAY",
            "CLEAR_RANGE",
        }
        if write_mode not in valid_modes:
            raise ValueError(
                f"非法快照写模式：{write_mode}，允许值：{sorted(valid_modes)}"
            )
        if str(schema_contract_version) != CURRENT_SCHEMA_CONTRACT_VERSION:
            raise ValueError(
                f"CONTRACT_VERSION_MISMATCH: 发布快照契约版本必须为 {CURRENT_SCHEMA_CONTRACT_VERSION!r}，"
                f"收到 {schema_contract_version!r}"
            )

        payloads = table_payloads or {}
        prebuilt_files = prebuilt_table_files or {}
        if prebuilt_files and write_mode != "FULL_PARTITION":
            raise ValueError(
                f"prebuilt_table_files 仅允许在 FULL_PARTITION 模式下使用（当前：{write_mode}）"
            )
        unknown_prebuilt = sorted(
            t
            for t in prebuilt_files
            if t not in LAKE_TABLE_SCHEMAS or t in EXTERNAL_SNAPSHOT_TABLES
        )
        if unknown_prebuilt:
            raise ValueError(
                f"prebuilt_table_files 包含未登记或外部独立表：{unknown_prebuilt}"
            )
        overlap_prebuilt = sorted(set(payloads) & set(prebuilt_files))
        if overlap_prebuilt:
            raise ValueError(
                f"table_payloads 与 prebuilt_table_files 存在冲突表：{overlap_prebuilt}"
            )
        unknown_tables = sorted(
            t
            for t in payloads
            if t not in LAKE_TABLE_SCHEMAS or t in EXTERNAL_SNAPSHOT_TABLES
        )
        if unknown_tables:
            raise ValueError(f"table_payloads 包含未登记或外部独立表：{unknown_tables}")
        clear_map = clear_ranges or {}
        unknown_clear = sorted(
            t
            for t in clear_map
            if t not in LAKE_TABLE_SCHEMAS or t in EXTERNAL_SNAPSHOT_TABLES
        )
        if unknown_clear:
            raise ValueError(f"clear_ranges 包含未登记或外部独立表：{unknown_clear}")
        entity_clear_map = entity_clear_scopes or {}
        unknown_ec = sorted(
            t
            for t in entity_clear_map
            if t not in LAKE_TABLE_SCHEMAS
            or t in EXTERNAL_SNAPSHOT_TABLES
            or t not in ENTITY_KEY_UPSERT_TABLES
        )
        if unknown_ec:
            raise ValueError(
                f"entity_clear_scopes 包含未登记或非实体演进表：{unknown_ec}"
            )
        full_replace_strict_set = frozenset(full_replace_tables or ())
        full_replace_allow_empty_set = frozenset(full_replace_allow_empty_tables or ())
        illegal_empty_dims = sorted(
            t for t in full_replace_allow_empty_set if t.startswith("dims/")
        )
        if illegal_empty_dims:
            raise ValueError(
                f"核心维表禁止加入 full_replace_allow_empty_tables：{illegal_empty_dims}"
            )
        full_replace_set = full_replace_strict_set | full_replace_allow_empty_set
        unknown_fr = sorted(
            t
            for t in full_replace_set
            if t not in LAKE_TABLE_SCHEMAS or t in EXTERNAL_SNAPSHOT_TABLES
        )
        if unknown_fr:
            raise ValueError(
                f"full_replace_tables 包含未登记或外部独立表：{unknown_fr}"
            )
        missing_fr_payload = sorted(
            t for t in full_replace_set if t not in payloads and t not in prebuilt_files
        )
        if missing_fr_payload:
            raise ValueError(
                f"full_replace_tables 指定了未提供 payload 的表：{missing_fr_payload}"
            )

        parent = get_active_snapshot(conn)
        parent_seq = parent.snapshot_seq if parent is not None else None
        next_seq = (parent.snapshot_seq + 1) if parent is not None else 1
        effective_trade_date = (
            latest_trade_date
            if latest_trade_date is not None
            else (parent.latest_trade_date if parent is not None else None)
        )
        snapshot_name = generate_snapshot_name(next_seq, now=now)
        staging_dir = self.config.staging_root / snapshot_name
        target_dir = self.config.snapshots_root / snapshot_name
        parent_root = (
            self.config.snapshots_root / parent.active_snapshot_dir
            if parent is not None
            else None
        )
        parent_manifest = (
            read_snapshot_manifest(parent_root)
            if (parent_root is not None and parent_root.is_dir())
            else None
        )
        parent_contract = (
            resolve_snapshot_contract_version(
                parent_root, pg_version=parent.schema_contract_version
            )
            if (parent is not None and parent_root is not None and parent_root.is_dir())
            else (
                parent.schema_contract_version
                if parent is not None
                else CURRENT_SCHEMA_CONTRACT_VERSION
            )
        )
        current_schema_hashes = compute_all_table_schema_hashes()

        reused_files = 0
        written_files = 0
        placeholder_files = 0

        try:
            staging_dir.mkdir(parents=True, exist_ok=False)

            for table_name in sorted(LAKE_TABLE_SCHEMAS):
                if table_name in EXTERNAL_SNAPSHOT_TABLES:
                    continue
                is_partitioned = table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES
                has_prebuilt_entry = table_name in prebuilt_files
                prebuilt_entry = prebuilt_files.get(table_name)
                if has_prebuilt_entry:
                    exp_hash = current_schema_hashes[table_name]
                    if not is_partitioned:
                        if (
                            not isinstance(prebuilt_entry, Path)
                            or not prebuilt_entry.is_file()
                        ):
                            raise ValueError(
                                f"单文件预建表 {table_name} 缺少合法 Parquet 文件：{prebuilt_entry}"
                            )
                        actual_hash = compute_arrow_schema_hash(
                            pq.read_schema(prebuilt_entry)
                        )
                        if actual_hash != exp_hash:
                            raise ValueError(
                                f"预建表 {table_name} 物理 Schema 哈希不匹配（expected={exp_hash}, actual={actual_hash}）"
                            )
                        dst = staging_dir / _snapshot_table_rel_path(table_name)
                        safe_hardlink_or_copy(prebuilt_entry, dst)
                        written_files += 1
                    else:
                        if not isinstance(prebuilt_entry, dict):
                            raise ValueError(
                                f"年分区预建表 {table_name} 必须提供 dict[int, Path]"
                            )
                        has_any_pb = False
                        for y_k in sorted(prebuilt_entry):
                            yv_int = int(y_k)
                            src_p = prebuilt_entry[y_k]
                            if not isinstance(src_p, Path) or not src_p.is_file():
                                raise ValueError(
                                    f"年分区预建表 {table_name} year={yv_int} 文件缺失：{src_p}"
                                )
                            actual_hash = compute_arrow_schema_hash(
                                pq.read_schema(src_p)
                            )
                            if actual_hash != exp_hash:
                                raise ValueError(
                                    f"预建表 {table_name} year={yv_int} 物理 Schema 哈希不匹配"
                                    f"（expected={exp_hash}, actual={actual_hash}）"
                                )
                            # 域2 P2-1：与 table_payloads 门禁对齐，毫秒级 Lazy 校验主日期列非空且年份一致
                            pb_dcol = TABLE_DATE_COL.get(table_name)
                            if pb_dcol is not None:
                                stat = (
                                    pl.scan_parquet(src_p)
                                    .select(
                                        [
                                            pl.len().alias("cnt"),
                                            pl.col(pb_dcol).null_count().alias("nc"),
                                            pl.col(pb_dcol)
                                            .cast(pl.Date)
                                            .dt.year()
                                            .min()
                                            .alias("miny"),
                                            pl.col(pb_dcol)
                                            .cast(pl.Date)
                                            .dt.year()
                                            .max()
                                            .alias("maxy"),
                                        ]
                                    )
                                    .collect()
                                )
                                row_cnt = int(stat["cnt"][0])
                                null_cnt = int(stat["nc"][0])
                                if null_cnt > 0:
                                    raise ValueError(
                                        f"年分区预建表 {table_name} year={yv_int} 日期列 {pb_dcol} 含 {null_cnt} 条 NULL"
                                    )
                                if row_cnt > 0:
                                    min_y = int(stat["miny"][0])
                                    max_y = int(stat["maxy"][0])
                                    if min_y != yv_int or max_y != yv_int:
                                        raise ValueError(
                                            f"年分区预建表 {table_name} year={yv_int} 日期列 {pb_dcol} "
                                            f"实际年份范围 [{min_y}, {max_y}] 与分区键不符"
                                        )
                            dst_file = staging_dir / _snapshot_table_rel_path(
                                table_name, year=yv_int
                            )
                            safe_hardlink_or_copy(src_p, dst_file)
                            written_files += 1
                            has_any_pb = True
                        if not has_any_pb:
                            dst_file = staging_dir / _snapshot_table_rel_path(
                                table_name, year=0
                            )
                            write_empty_placeholder(table_name, dst_file)
                            placeholder_files += 1
                    continue

                has_payload_entry = table_name in payloads
                payload = payloads.get(table_name)
                clear_dates = list(clear_map.get(table_name, ()))
                ec_scope = entity_clear_map.get(table_name)
                ec_dates: list[date] = list(ec_scope[0]) if ec_scope is not None else []
                ec_symbols: list[str] | None = (
                    list(ec_scope[1])
                    if (ec_scope is not None and ec_scope[1] is not None)
                    else None
                )
                eff_mode = (
                    "FULL_PARTITION" if table_name in full_replace_set else write_mode
                )
                sort_cols, rg_size = TABLE_SORT_AND_ROWGROUP.get(
                    table_name, ((), 25_000)
                )

                can_reuse_parent, skip_parent_sanitize, parent_files = (
                    _evaluate_parent_table_reuse(
                        table_name=table_name,
                        parent_root=parent_root,
                        parent_manifest=parent_manifest,
                        parent_contract=parent_contract,
                        target_contract=schema_contract_version,
                        current_hashes=current_schema_hashes,
                    )
                )
                if parent is not None and not can_reuse_parent and parent_files:
                    if _parent_files_have_rows(parent_files):
                        if eff_mode != "FULL_PARTITION" or not has_payload_entry:
                            if parent_contract == schema_contract_version:
                                raise ValueError(
                                    f"SCHEMA_EVOLUTION_REBUILD_REQUIRED: 同契约"
                                    f"（{schema_contract_version}）下表 {table_name} "
                                    f"物理 Schema 已演进，禁止硬链接复用或增量混并旧列文件，"
                                    f"必须使用 FULL_PARTITION 全量重建"
                                )
                            raise ValueError(
                                f"CROSS_CONTRACT_REBUILD_REQUIRED: 跨契约切换"
                                f"（{parent_contract} -> {schema_contract_version}）"
                                f"禁止硬链接复用或增量混并变更表 {table_name}，必须使用 FULL_PARTITION 全量重建"
                            )

                if not is_partitioned:
                    rel = _snapshot_table_rel_path(table_name)
                    dst = staging_dir / rel
                    parent_file = (
                        parent_root / rel
                        if (
                            can_reuse_parent
                            and parent_root is not None
                            and (parent_root / rel).is_file()
                        )
                        else None
                    )
                    if isinstance(payload, pl.DataFrame) or clear_dates or ec_dates:
                        if (
                            table_name in full_replace_set
                            and table_name not in full_replace_allow_empty_set
                            and (
                                not isinstance(payload, pl.DataFrame)
                                or payload.is_empty()
                            )
                        ):
                            raise ValueError(
                                f"整表替换表 {table_name} 拒绝在 full_replace_tables 下传入空表静默清空历史"
                            )
                        df = self._apply_snapshot_write_mode(
                            table_name=table_name,
                            parent_file=parent_file,
                            incoming_df=payload
                            if isinstance(payload, pl.DataFrame)
                            else None,
                            write_mode=eff_mode,
                            clear_dates=clear_dates,
                            entity_clear_dates=ec_dates,
                            entity_clear_symbols=ec_symbols,
                            skip_parent_sanitize=skip_parent_sanitize,
                        )
                        if sort_cols and not df.is_empty():
                            df = df.sort(list(sort_cols))
                        atomic_write_parquet(df, dst, row_group_size=rg_size)
                        written_files += 1
                    elif parent_file is not None:
                        safe_hardlink_or_copy(parent_file, dst)
                        reused_files += 1
                    else:
                        write_empty_placeholder(table_name, dst)
                        placeholder_files += 1
                    continue

                # 年分区表：按脏年份写出新数据，未脏年份仅在同契约/未变更时通过 safe_hardlink_or_copy 零拷贝复用
                dirty_years: dict[int, pl.DataFrame] = {}
                date_col_spec = TABLE_DATE_COL.get(table_name)
                is_full_df_replace = (
                    eff_mode == "FULL_PARTITION"
                    and has_payload_entry
                    and isinstance(payload, pl.DataFrame)
                )
                if isinstance(payload, dict):
                    for y_key, y_df in payload.items():
                        yv_int = int(y_key)
                        sanitized_y = sanitize_df(y_df, table_name, strict_columns=True)
                        if (
                            date_col_spec
                            and not sanitized_y.is_empty()
                            and date_col_spec in sanitized_y.columns
                        ):
                            null_dt_cnt = int(
                                sanitized_y.select(
                                    pl.col(date_col_spec).is_null().sum()
                                ).item()
                            )
                            if null_dt_cnt > 0:
                                raise ValueError(
                                    f"年分区表 {table_name} (year={yv_int}) 主日期列 {date_col_spec} 含 {null_dt_cnt} 行 NULL，禁止静默丢弃"
                                )
                            years_present = (
                                sanitized_y[date_col_spec]
                                .dt.year()
                                .drop_nulls()
                                .unique()
                                .to_list()
                            )
                            mismatched = [y for y in years_present if int(y) != yv_int]
                            if mismatched:
                                raise ValueError(
                                    f"表 {table_name} 分区键 year={yv_int} 与 DataFrame 实际年份不符：{mismatched}"
                                )
                        dirty_years[yv_int] = sanitized_y
                elif isinstance(payload, pl.DataFrame):
                    date_col = date_col_spec or (
                        "trade_date"
                        if "trade_date" in payload.columns
                        else ("end_date" if "end_date" in payload.columns else None)
                    )
                    if date_col and not payload.is_empty():
                        sanitized = sanitize_df(
                            payload, table_name, strict_columns=True
                        )
                        with_y = sanitized.with_columns(
                            pl.col(date_col).dt.year().alias("_part_year")
                        )
                        for (yv,), grp in with_y.group_by(
                            "_part_year", maintain_order=True
                        ):
                            if yv is None:
                                raise ValueError(
                                    f"年分区表 {table_name} 主日期列 {date_col} 存在 {grp.height} 行 NULL，禁止静默丢弃"
                                )
                            dirty_years[int(yv)] = grp.drop("_part_year")
                clear_by_year: dict[int, list[date]] = {}
                for d in clear_dates:
                    clear_by_year.setdefault(d.year, []).append(d)
                ec_by_year: dict[int, list[date]] = {}
                for d in ec_dates:
                    ec_by_year.setdefault(d.year, []).append(d)
                all_dirty_years = (
                    set(dirty_years) | set(clear_by_year) | set(ec_by_year)
                )

                has_real_partition = False
                # 1) 复用父快照未脏年份（仅同契约/未变更表且非 FULL_PARTITION 整表替换时允许硬链复用）
                if (
                    can_reuse_parent
                    and not is_full_df_replace
                    and parent_root is not None
                    and (parent_root / table_name).is_dir()
                ):
                    for y_dir in sorted((parent_root / table_name).glob("year=*")):
                        src_file = y_dir / "part.parquet"
                        if not src_file.is_file():
                            continue
                        try:
                            yv = int(y_dir.name.split("=", 1)[1])
                        except ValueError:
                            continue
                        if yv in all_dirty_years:
                            continue
                        if yv == 0 and all_dirty_years:
                            continue
                        dst_file = (
                            staging_dir / table_name / y_dir.name / "part.parquet"
                        )
                        safe_hardlink_or_copy(src_file, dst_file)
                        reused_files += 1
                        if yv != 0:
                            has_real_partition = True

                # 2) 写出本轮脏年份（R2-P2-02：dirty_years 已清洗，传 incoming_already_sanitized=True 消除双次 sanitize_df）
                for yv in sorted(all_dirty_years):
                    parent_file = (
                        parent_root / _snapshot_table_rel_path(table_name, year=yv)
                        if (
                            can_reuse_parent
                            and not is_full_df_replace
                            and parent_root is not None
                        )
                        else None
                    )
                    if parent_file is not None and not parent_file.is_file():
                        parent_file = None
                    inc_y = dirty_years.get(yv)
                    df = self._apply_snapshot_write_mode(
                        table_name=table_name,
                        parent_file=parent_file,
                        incoming_df=inc_y,
                        write_mode=eff_mode,
                        clear_dates=clear_by_year.get(yv, ()),
                        entity_clear_dates=ec_by_year.get(yv, ()),
                        entity_clear_symbols=ec_symbols,
                        skip_parent_sanitize=skip_parent_sanitize,
                        incoming_already_sanitized=(inc_y is not None),
                    )
                    if sort_cols and not df.is_empty():
                        df = df.sort(list(sort_cols))
                    dst_file = staging_dir / _snapshot_table_rel_path(
                        table_name, year=yv
                    )
                    atomic_write_parquet(df, dst_file, row_group_size=rg_size)
                    written_files += 1
                    has_real_partition = True

                # 3) 若既无父快照复用又无本轮写入，补 0 行 year=0000 占位防 DuckDB glob 报错
                if not has_real_partition and not any(
                    (staging_dir / table_name).glob("year=*/part.parquet")
                ):
                    dst_file = staging_dir / _snapshot_table_rel_path(
                        table_name, year=0
                    )
                    write_empty_placeholder(table_name, dst_file)
                    placeholder_files += 1

            # 原子写出 <snapshot_dir>/manifest.json 绑定契约版本、snapshot_seq 与全部 26 表 Schema 哈希
            built_ts = (now or datetime.now(_SHANGHAI_TZ)).astimezone(_SHANGHAI_TZ)
            manifest_payload = {
                "schema_contract_version": schema_contract_version,
                "snapshot_seq": int(next_seq),
                "built_at": built_ts.isoformat(),
                "table_schema_hashes": current_schema_hashes,
            }
            _atomic_write_text(
                json.dumps(manifest_payload, ensure_ascii=False, indent=2),
                staging_dir / MANIFEST_FILENAME,
            )
            return StagedSnapshot(
                snapshot_name=snapshot_name,
                next_seq=next_seq,
                parent_snapshot_seq=parent_seq,
                effective_trade_date=effective_trade_date,
                staging_dir=staging_dir,
                target_dir=target_dir,
                reused_files=reused_files,
                written_files=written_files,
                placeholder_files=placeholder_files,
                schema_contract_version=schema_contract_version,
            )
        except Exception:
            if staging_dir.exists():
                shutil.rmtree(staging_dir, ignore_errors=True)
            raise

    @staticmethod
    def abort_staged_snapshot(staged: StagedSnapshot | None) -> None:
        """门禁未通过或中止时立即清理 _staging 候选快照目录（零残留、不触碰 snapshots/）。"""
        if staged is not None and staged.staging_dir.exists():
            shutil.rmtree(staged.staging_dir, ignore_errors=True)

    def commit_staged_snapshot(
        self,
        conn: psycopg.Connection[Any],
        staged: StagedSnapshot,
        *,
        job_run_id: int | None = None,
        probe_dsn: str | None = None,
        before_commit_cb: Callable[[psycopg.Connection[Any], int, str], None]
        | None = None,
    ) -> SnapshotPublishResult:
        """在 PG 发布锁内原子切入 _staging 快照、执行可选同事务回调并提交 active_snapshot。"""
        assert_lock_alive(conn)
        cur_parent = get_active_snapshot(conn)
        cur_parent_seq = cur_parent.snapshot_seq if cur_parent is not None else None
        if cur_parent_seq != staged.parent_snapshot_seq:
            self.abort_staged_snapshot(staged)
            raise RuntimeError(
                f"CONCURRENT_SNAPSHOT_MODIFIED: 暂存基线父快照 seq={staged.parent_snapshot_seq}，"
                f"提交前已被并发推进至 seq={cur_parent_seq}，已中止本次提交"
            )
        conn_identity: tuple[str, int, str] | None = None
        try:
            info = getattr(conn, "info", None)
            c_host = getattr(info, "host", None) if info is not None else None
            c_port = getattr(info, "port", None) if info is not None else None
            c_db = getattr(info, "dbname", None) if info is not None else None
            if c_host is not None and c_port is not None and c_db is not None:
                conn_identity = (str(c_host), int(c_port), str(c_db))
        except (psycopg.Error, ValueError, TypeError):
            conn_identity = None

        snapshot_name = staged.snapshot_name
        next_seq = staged.next_seq
        effective_trade_date = staged.effective_trade_date
        staging_dir = staged.staging_dir
        target_dir = staged.target_dir
        renamed = False
        try:
            assert_lock_alive(conn)
            self._flush_source_archive_in_lock(conn)
            os.rename(staging_dir, target_dir)
            renamed = True

            set_active_snapshot(
                conn,
                active_snapshot_dir=snapshot_name,
                snapshot_seq=next_seq,
                latest_trade_date=effective_trade_date,
                updated_by_job_id=job_run_id,
                schema_contract_version=staged.schema_contract_version,
            )
            if before_commit_cb is not None:
                before_commit_cb(conn, next_seq, snapshot_name)
            conn.commit()
        except Exception:
            if not conn.closed:
                try:
                    conn.rollback()
                except psycopg.Error:
                    pass
            if staging_dir.exists():
                shutil.rmtree(staging_dir, ignore_errors=True)
            if renamed and target_dir.exists():
                # 严禁在 commit 结果未知（如服务端已提交但客户端断连）时盲删 target_dir 毁湖！
                # P1-09：优先绑定显式 probe_dsn；若未传 probe_dsn，仅当写连接 host/port/dbname 与默认配置一致时
                # 复用默认凭据文件认证（dsn=None），否则恒定 UNKNOWN 绝不跨库误删
                commit_state: str = "UNKNOWN"
                can_probe = False
                effective_probe_dsn: str | None = probe_dsn
                if effective_probe_dsn:
                    can_probe = True
                else:
                    pg_cfg = self.config.postgresql
                    if (
                        conn_identity is not None
                        and conn_identity[0] == str(pg_cfg.host)
                        and conn_identity[1] == int(pg_cfg.port)
                        and conn_identity[2] == str(pg_cfg.database)
                    ):
                        can_probe = True
                        effective_probe_dsn = None
                if can_probe:
                    try:
                        with connect_v2(
                            config=self.config,
                            dsn=effective_probe_dsn,
                            read_only=True,
                        ) as probe_conn:
                            cur_active = get_active_snapshot(probe_conn)
                        commit_state = (
                            "COMMITTED"
                            if (
                                cur_active is not None
                                and cur_active.active_snapshot_dir == snapshot_name
                            )
                            else "NOT_COMMITTED"
                        )
                    except (psycopg.Error, ValueError, OSError):
                        commit_state = "UNKNOWN"

                if commit_state == "COMMITTED":
                    latest_views_path = self.config.lake_root / "latest_views.sql"
                    try:
                        sql_text = render_latest_views_sql(
                            self.config.snapshots_root, snapshot_name
                        )
                        _atomic_write_text(sql_text, latest_views_path)
                    except OSError:
                        pass
                    return SnapshotPublishResult(
                        snapshot_dir=snapshot_name,
                        snapshot_seq=next_seq,
                        latest_trade_date=effective_trade_date,
                        reused_files=staged.reused_files,
                        written_files=staged.written_files,
                        placeholder_files=staged.placeholder_files,
                        latest_views_sql=latest_views_path,
                    )
                if commit_state == "NOT_COMMITTED":
                    orphan_trash = (
                        self.config.trash_root
                        / f"{snapshot_name}_orphan_{uuid.uuid4().hex[:6]}"
                    )
                    try:
                        os.rename(target_dir, orphan_trash)
                        shutil.rmtree(orphan_trash, ignore_errors=True)
                    except OSError:
                        shutil.rmtree(target_dir, ignore_errors=True)
                # commit_state == "UNKNOWN" 时保留 target_dir，留待下轮核查与 GC，绝不盲删
            raise

        latest_views_path = self.config.lake_root / "latest_views.sql"
        try:
            sql_text = render_latest_views_sql(
                self.config.snapshots_root, snapshot_name
            )
            _atomic_write_text(sql_text, latest_views_path)
        except OSError:
            # 视图文件刷新失败仅保留待刷新态，严禁把已提交 PG 事务的任务标 FAILED
            pass

        return SnapshotPublishResult(
            snapshot_dir=snapshot_name,
            snapshot_seq=next_seq,
            latest_trade_date=effective_trade_date,
            reused_files=staged.reused_files,
            written_files=staged.written_files,
            placeholder_files=staged.placeholder_files,
            latest_views_sql=latest_views_path,
            schema_contract_version=staged.schema_contract_version,
        )

    def publish_snapshot(
        self,
        conn: psycopg.Connection[Any],
        *,
        table_payloads: dict[str, pl.DataFrame | dict[int, pl.DataFrame]] | None = None,
        prebuilt_table_files: dict[str, Path | dict[int, Path]] | None = None,
        write_mode: str = "UPSERT_DATES",
        clear_ranges: dict[str, Sequence[date]] | None = None,
        entity_clear_scopes: dict[str, tuple[Sequence[date], Sequence[str] | None]]
        | None = None,
        full_replace_tables: Sequence[str] | frozenset[str] | set[str] | None = None,
        full_replace_allow_empty_tables: Sequence[str]
        | frozenset[str]
        | set[str]
        | None = None,
        latest_trade_date: date | None = None,
        job_run_id: int | None = None,
        now: datetime | None = None,
        probe_dsn: str | None = None,
        schema_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION,
        before_commit_cb: Callable[[psycopg.Connection[Any], int, str], None]
        | None = None,
    ) -> SnapshotPublishResult:
        """在 PG 发布锁内原子构建、硬链接复用、补 0 行占位并发布新不可变快照。

        write_mode 显式写模式（默认安全模式 UPSERT_DATES，防漏传误覆写整年历史）：
        - UPSERT_DATES：与父快照未触及日期合并后再写（断档日更/跨年更新/单源缺日补齐默认模式）；
        - FULL_PARTITION：按整表或整年分区替换；
        - UPSERT_SYMBOL_DAY：按显式业务键（ts_code+日期/复合键）精准合并父快照；
        - CLEAR_RANGE：配合 clear_ranges 显式清除指定日期，空表不静默删旧日。
        - entity_clear_scopes：实体/按股演进表在重算修订日时，显式声明
          (clear_dates, clear_symbols_or_None) 以精准清除重算日幽灵实体而不伤早日/他股记录。
        - full_replace_tables：显式指定在 UPSERT_DATES 批次中执行整表替换的全量维表（防上游撤回残留旧行）。
        """
        staged = self.stage_snapshot(
            conn,
            table_payloads=table_payloads,
            prebuilt_table_files=prebuilt_table_files,
            write_mode=write_mode,
            clear_ranges=clear_ranges,
            entity_clear_scopes=entity_clear_scopes,
            full_replace_tables=full_replace_tables,
            full_replace_allow_empty_tables=full_replace_allow_empty_tables,
            latest_trade_date=latest_trade_date,
            now=now,
            schema_contract_version=schema_contract_version,
            require_lock=True,
        )
        return self.commit_staged_snapshot(
            conn,
            staged,
            job_run_id=job_run_id,
            probe_dsn=probe_dsn,
            before_commit_cb=before_commit_cb,
        )

    @staticmethod
    def _apply_snapshot_write_mode(
        *,
        table_name: str,
        parent_file: Path | None,
        incoming_df: pl.DataFrame | None,
        write_mode: str,
        clear_dates: Sequence[date] = (),
        entity_clear_dates: Sequence[date] = (),
        entity_clear_symbols: Sequence[str] | None = None,
        skip_parent_sanitize: bool = False,
        incoming_already_sanitized: bool = False,
    ) -> pl.DataFrame:
        """按显式写模式合并父快照与新数据，严禁无键/无日期列时静默退化为全表/整分区覆写。"""
        if incoming_df is not None:
            sanitized_new = (
                incoming_df
                if incoming_already_sanitized
                else sanitize_df(incoming_df, table_name, strict_columns=True)
            )
        else:
            sanitized_new = sanitize_df(pl.DataFrame(), table_name)
        date_col = TABLE_DATE_COL.get(table_name)
        if write_mode == "FULL_PARTITION":
            if clear_dates:
                if date_col is None or date_col not in sanitized_new.columns:
                    raise ValueError(
                        f"表 {table_name} 未登记日期列，禁止在 FULL_PARTITION 下传递 clear_dates"
                    )
                if not sanitized_new.is_empty():
                    return sanitized_new.filter(
                        ~pl.col(date_col).is_in(list(clear_dates))
                    )
            return sanitized_new

        if parent_file is not None and parent_file.is_file():
            raw_old = pl.read_parquet(parent_file)
            expected_cols = list(get_table_schema(table_name).names)
            if (
                skip_parent_sanitize
                and write_mode in {"UPSERT_DATES", "UPSERT_SYMBOL_DAY", "CLEAR_RANGE"}
                and raw_old.columns == expected_cols
            ):
                # P1-06：同契约同 Schema 哈希父快照已清洗落盘，增量合并免重复重扫父分区历史行
                old_df = raw_old
            else:
                old_df = sanitize_df(raw_old, table_name)
        else:
            old_df = sanitize_df(pl.DataFrame(), table_name)

        if clear_dates:
            if table_name in ENTITY_KEY_UPSERT_TABLES and write_mode != "CLEAR_RANGE":
                raise ValueError(
                    f"实体演进表 {table_name} 禁止在 {write_mode} 下通过 clear_ranges 按日期整日删行（请改用 entity_clear_scopes）"
                )
            if date_col is None or date_col not in old_df.columns:
                raise ValueError(
                    f"表 {table_name} 未登记日期列，禁止执行 CLEAR_RANGE / clear_dates"
                )
            if not old_df.is_empty():
                old_df = old_df.filter(~pl.col(date_col).is_in(list(clear_dates)))

        if entity_clear_dates:
            if date_col is None or date_col not in old_df.columns:
                raise ValueError(
                    f"实体演进表 {table_name} 未登记主日期列，禁止执行 entity_clear_scopes"
                )
            if not old_df.is_empty():
                if entity_clear_symbols is not None:
                    if "ts_code" not in old_df.columns:
                        raise ValueError(
                            f"实体演进表 {table_name} 缺少 ts_code 列，禁止按证券子集执行 entity_clear_scopes"
                        )
                    old_df = old_df.filter(
                        ~(
                            pl.col(date_col).is_in(list(entity_clear_dates))
                            & pl.col("ts_code").is_in(list(entity_clear_symbols))
                        )
                    )
                else:
                    old_df = old_df.filter(
                        ~pl.col(date_col).is_in(list(entity_clear_dates))
                    )

        if write_mode == "CLEAR_RANGE":
            if sanitized_new.is_empty():
                return old_df
            return (
                pl.concat([old_df, sanitized_new], how="diagonal_relaxed")
                if not old_df.is_empty()
                else sanitized_new
            )

        if sanitized_new.is_empty():
            return old_df

        if write_mode == "UPSERT_DATES":
            if table_name in ENTITY_KEY_UPSERT_TABLES:
                key_cols = TABLE_SYMBOL_DAY_KEYS.get(table_name)
                if key_cols is None or any(c not in old_df.columns for c in key_cols):
                    raise ValueError(
                        f"实体演进表 {table_name} 缺少显式业务主键，禁止 UPSERT"
                    )
                if old_df.is_empty():
                    return sanitized_new
                key_df = sanitized_new.select(list(key_cols)).unique()
                kept_old = old_df.join(
                    key_df, on=list(key_cols), how="anti", nulls_equal=True
                )
                return (
                    pl.concat([kept_old, sanitized_new], how="diagonal_relaxed")
                    if not kept_old.is_empty()
                    else sanitized_new
                )
            if date_col is None or date_col not in old_df.columns:
                raise ValueError(
                    f"表 {table_name} 未登记主日期列，禁止使用 UPSERT_DATES（防止静默覆写整表）"
                )
            if old_df.is_empty():
                return sanitized_new
            touch_days = sanitized_new[date_col].drop_nulls().unique().to_list()
            kept_old = (
                old_df.filter(~pl.col(date_col).is_in(touch_days))
                if touch_days
                else old_df
            )
            return (
                pl.concat([kept_old, sanitized_new], how="diagonal_relaxed")
                if not kept_old.is_empty()
                else sanitized_new
            )

        if write_mode == "UPSERT_SYMBOL_DAY":
            key_cols = TABLE_SYMBOL_DAY_KEYS.get(table_name)
            if key_cols is None or any(c not in old_df.columns for c in key_cols):
                raise ValueError(
                    f"表 {table_name} 不支持 UPSERT_SYMBOL_DAY（缺少 ts_code 或显式业务键，禁止退化整分区替换）"
                )
            if old_df.is_empty():
                return sanitized_new
            key_df = sanitized_new.select(list(key_cols)).unique()
            kept_old = old_df.join(
                key_df, on=list(key_cols), how="anti", nulls_equal=True
            )
            return (
                pl.concat([kept_old, sanitized_new], how="diagonal_relaxed")
                if not kept_old.is_empty()
                else sanitized_new
            )

        raise ValueError(f"未处理的快照写模式：{write_mode}")

    # ---------- 跨进程读租约保护与 _trash 安全延迟 GC ----------
    def gc_snapshots(
        self,
        conn: psycopg.Connection[Any],
        *,
        now: datetime | None = None,
    ) -> SnapshotGCReport:
        """延迟安全回收过期快照：保留>=2代+宽限节点+跳过未过期 PG 租约，先 rename 至 _trash 再删。"""
        assert_lock_alive(conn)
        current_time = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        cleaned_leases = cleanup_expired_leases(conn)
        conn.commit()

        active = get_active_snapshot(conn)
        active_dir = active.active_snapshot_dir if active is not None else None
        active_seq = active.snapshot_seq if active is not None else None
        leased_dirs = list_active_leased_snapshots(conn)

        candidates: list[tuple[str, datetime, int]] = []
        for entry in self.config.snapshots_root.iterdir():
            if not entry.is_dir():
                continue
            parsed = parse_snapshot_name(entry.name)
            if parsed is not None:
                candidates.append((entry.name, parsed[0], parsed[1]))
        # 按发布序号降序排列（最新在前）
        candidates.sort(key=lambda item: (item[2], item[1]), reverse=True)

        policy = self.config.snapshot_gc
        protected: set[str] = set(leased_dirs)
        if active_dir:
            protected.add(active_dir)

        # 排除 seq > active_seq 的提交失败无指针孤儿目录，不占 min_keep_generations 保护名额
        valid_candidates = [
            item for item in candidates if active_seq is None or item[2] <= active_seq
        ]
        for name, _, _ in valid_candidates[: policy.min_keep_generations]:
            protected.add(name)

        # 宽限保护（按北京时间分日）：发布未满 grace_hours 且为同日最终节点或与前代间隔 > same_day_grace_minutes
        tz_bj = timezone(timedelta(hours=8))
        grace_delta = timedelta(hours=policy.grace_hours)
        gap_delta = timedelta(minutes=policy.same_day_grace_minutes)
        latest_per_day: dict[date, str] = {}
        asc_candidates = list(reversed(valid_candidates))
        prev_dt: datetime | None = None
        for name, dt, _ in asc_candidates:
            latest_per_day[dt.astimezone(tz_bj).date()] = name
            if (current_time - dt) < grace_delta and (
                prev_dt is None or (dt - prev_dt) > gap_delta
            ):
                protected.add(name)
            prev_dt = dt
        for day_latest in latest_per_day.values():
            for name, dt, _ in valid_candidates:
                if name == day_latest and (current_time - dt) < grace_delta:
                    protected.add(name)
                    break

        kept: list[str] = []
        deleted: list[str] = []
        skipped_locked: list[str] = []

        for name, _, _ in candidates:
            if name in protected:
                kept.append(name)
                continue
            # 移动前二次复核 PG 活跃快照指针与未过期租约，消除 TOCTOU 误删竞态
            fresh_active = get_active_snapshot(conn)
            fresh_leases = list_active_leased_snapshots(conn)
            if (
                fresh_active is not None and name == fresh_active.active_snapshot_dir
            ) or (name in fresh_leases):
                kept.append(name)
                continue
            src_path = self.config.snapshots_root / name
            trash_target = self.config.trash_root / f"{name}_{uuid.uuid4().hex[:6]}"
            try:
                os.rename(src_path, trash_target)
            except PermissionError:
                skipped_locked.append(name)
                kept.append(name)
                continue
            except OSError:
                skipped_locked.append(name)
                kept.append(name)
                continue
            try:
                shutil.rmtree(trash_target)
                deleted.append(name)
            except OSError:
                skipped_locked.append(name)

        # 收束 GC 末尾只读 SELECT 隐式开启的事务，防止复用连接挂起 IDLE IN TRANSACTION
        if not conn.closed and not conn.autocommit:
            conn.rollback()

        return SnapshotGCReport(
            kept=tuple(kept),
            deleted=tuple(deleted),
            skipped_locked=tuple(skipped_locked),
            expired_leases_cleaned=cleaned_leases,
        )

    def cleanup_orphan_dirs(self, conn: psycopg.Connection[Any]) -> dict[str, int]:
        """启动/发布后在发布锁内安全清理遗留的 _staging/ 与 _trash/ 孤儿目录（R3-P1-05：保护 RUNNING 与 VERIFYING_GATE 候选目录并防越界）。"""
        assert_lock_alive(conn)
        has_active_job = False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT EXISTS (SELECT 1 FROM stock.job_runs WHERE status IN ('RUNNING', 'VERIFYING_GATE'))"
                )
                row = cur.fetchone()
                has_active_job = bool(row and row[0])
        except psycopg.Error:
            # 无法确认是否正有活跃任务时，保守跳过 _staging 清理防误删
            has_active_job = True

        removed_staging = 0
        removed_trash = 0
        for root_dir, counter_name in (
            (self.config.staging_root, "staging"),
            (self.config.trash_root, "trash"),
        ):
            if counter_name == "staging" and has_active_job:
                continue
            if not root_dir.is_dir():
                continue
            root_res = root_dir.resolve()
            for entry in list(root_dir.iterdir()):
                try:
                    if entry.is_symlink() or (
                        hasattr(entry, "is_junction") and entry.is_junction()
                    ):
                        continue
                    if not entry.resolve().is_relative_to(root_res):
                        continue
                    if entry.is_dir():
                        shutil.rmtree(entry)
                    else:
                        entry.unlink()
                    if counter_name == "staging":
                        removed_staging += 1
                    else:
                        removed_trash += 1
                except OSError:
                    pass
        return {
            "staging_removed": removed_staging,
            "trash_removed": removed_trash,
            "staging_skipped_verifying_gate": int(has_active_job),
        }

    def cleanup_orphan_stream_work_dirs(
        self,
        conn: psycopg.Connection[Any],
    ) -> int:
        """在持有发布独占锁且无活跃/门禁校验任务时，回收崩溃/SIGKILL 遗留的 `_stream_init_*` 临时目录。"""
        assert_lock_alive(conn)
        if not self.config.staging_root.is_dir():
            return 0
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT EXISTS (SELECT 1 FROM stock.job_runs WHERE status IN ('RUNNING', 'VERIFYING_GATE'))"
                )
                row = cur.fetchone()
                if row and row[0]:
                    return 0
        except psycopg.Error:
            return 0

        removed = 0
        staging_root_res = self.config.staging_root.resolve()
        for entry in list(self.config.staging_root.iterdir()):
            if (
                entry.is_symlink()
                or (hasattr(entry, "is_junction") and entry.is_junction())
                or not entry.is_dir()
                or not entry.name.startswith("_stream_init_")
            ):
                continue
            try:
                if not entry.resolve().is_relative_to(staging_root_res):
                    continue
                shutil.rmtree(entry)
                removed += 1
            except OSError:
                pass
        return removed


__all__ = [
    "EXTERNAL_SNAPSHOT_TABLES",
    "SINGLE_FILE_RAW_DOMAINS",
    "TABLE_SORT_AND_ROWGROUP",
    "YEAR_PARTITIONED_RAW_DOMAINS",
    "YEAR_PARTITIONED_SNAPSHOT_TABLES",
    "SnapshotGCReport",
    "SnapshotManager",
    "SnapshotPublishResult",
    "StagedSnapshot",
    "generate_snapshot_name",
    "parse_snapshot_name",
    "render_latest_views_sql",
    "safe_hardlink_or_copy",
]
