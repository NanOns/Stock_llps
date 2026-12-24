"""不可变快照原子发布器、raw/ 锁内归并、safe_hardlink_or_copy、latest_views.sql 生成与跨进程读租约 GC。"""

from __future__ import annotations

import os
import re
import shutil
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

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
from stock_a.pro_v2.lake.schemas import (
    LAKE_TABLE_SCHEMAS,
    POSITIVE_BIT_SPEC,
    RISK_BIT_SPEC,
    TUSHARE_31_UNIT_SPECS,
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

# 快照内按 year=YYYY 分区的派生表集合
YEAR_PARTITIONED_SNAPSHOT_TABLES: frozenset[str] = frozenset(
    {
        "price_features_by_sym",
        "daily_cross_section",
        "d1_structure_anchors",
        "d2_episode_state",
        "stock_radar_events",
        "stock_near_miss",
        "r03_frozen_baskets",
        "limit_events",
        "sector_daily_metrics",
        "symbol_details/moneyflow_margin",
        "symbol_details/top_list_inst",
        "symbol_details/block_trade",
        "symbol_details/top10",
    }
)

# 派生表显式主日期列注册表（严禁猜测或退化为全表/整分区覆写）
TABLE_DATE_COL: dict[str, str] = {
    "dims/trade_cal": "trade_date",
    "dims/security_alias_map": "effective_start",
    "dims/namechange": "start_date",
    "dims/sw_industry_members": "in_date",
    "price_features_by_sym": "trade_date",
    "daily_cross_section": "trade_date",
    "d1_structure_anchors": "created_date",
    "d2_episode_state": "trade_date",
    "stock_radar_events": "trade_date",
    "stock_near_miss": "trade_date",
    "r03_frozen_baskets": "trade_date",
    "limit_events": "trade_date",
    "limit_board_coverage_day": "trade_date",
    "sector_daily_metrics": "trade_date",
    "tdx_gn_today_only": "observed_date",
    "market_thermometer": "trade_date",
    "symbol_details/moneyflow_margin": "trade_date",
    "symbol_details/top_list_inst": "trade_date",
    "symbol_details/block_trade": "trade_date",
    "symbol_details/top10": "end_date",
    "symbol_details/fundamentals_pit": "pit_ann_date",
    "symbol_details/dividend": "ann_date",
    "symbol_details/forecast_express": "pit_ann_date",
    "symbol_details/holdernumber": "ann_date",
    "symbol_details/holdertrade": "ann_date",
    "symbol_details/pledge": "end_date",
    "symbol_details/repurchase": "ann_date",
}

# UPSERT_SYMBOL_DAY 显式替换键（复合键表按真实业务键替换，避免误删同股同日他项）
TABLE_SYMBOL_DAY_KEYS: dict[str, tuple[str, ...]] = {
    "price_features_by_sym": ("ts_code", "trade_date"),
    "daily_cross_section": ("ts_code", "trade_date"),
    "d1_structure_anchors": ("ts_code", "anchor_id"),
    "d2_episode_state": ("ts_code", "trade_date", "episode_id"),
    "stock_radar_events": (
        "trade_date",
        "entity_type",
        "entity_id",
        "event_type",
        "episode_id",
    ),
    "stock_near_miss": ("trade_date", "ts_code", "scenario", "path_id"),
    "r03_frozen_baskets": ("trade_date", "event_id", "ts_code"),
    "limit_events": ("ts_code", "trade_date"),
    "symbol_details/moneyflow_margin": ("ts_code", "trade_date"),
    "symbol_details/top_list_inst": ("ts_code", "trade_date"),
    "symbol_details/block_trade": ("ts_code", "trade_date"),
    "symbol_details/top10": ("ts_code", "end_date"),
    "symbol_details/fundamentals_pit": ("ts_code", "pit_ann_date", "end_date"),
    "symbol_details/dividend": ("ts_code", "ann_date", "end_date"),
    "symbol_details/forecast_express": (
        "ts_code",
        "source_kind",
        "end_date",
        "pit_ann_date",
    ),
    "symbol_details/holdernumber": ("ts_code", "ann_date", "end_date"),
    "symbol_details/holdertrade": ("ts_code", "ann_date"),
    "symbol_details/pledge": ("ts_code", "end_date"),
    "symbol_details/repurchase": ("ts_code", "ann_date"),
}


# 不属于快照目录内的独立冻结表
EXTERNAL_SNAPSHOT_TABLES: frozenset[str] = frozenset({"w1_core_freeze"})

# 按实体生命周期原地演化的窄事件表：在 UPSERT_DATES 模式下强制改用业务主键 anti-join，
# 绝不按 created_date 整日抹除同日其他股票未触及的锚点。
ENTITY_KEY_UPSERT_TABLES: frozenset[str] = frozenset({"d1_structure_anchors"})

# 各派生表的显式排序键与 RowGroup 大小契约
TABLE_SORT_AND_ROWGROUP: dict[str, tuple[tuple[str, ...], int]] = {
    "price_features_by_sym": (("ts_code", "trade_date"), 25_000),
    "daily_cross_section": (("trade_date", "ts_code"), 15_000),
    "d1_structure_anchors": (("created_date", "ts_code", "anchor_id"), 25_000),
    "d2_episode_state": (("trade_date", "ts_code", "episode_id"), 25_000),
    "stock_radar_events": (("trade_date", "entity_type", "entity_id"), 25_000),
    "stock_near_miss": (("trade_date", "ts_code", "scenario"), 25_000),
    "r03_frozen_baskets": (("trade_date", "event_id", "ts_code"), 25_000),
    "limit_events": (("trade_date", "ts_code"), 25_000),
    "sector_daily_metrics": (("trade_date", "sector_level", "sector_code"), 25_000),
    "symbol_details/moneyflow_margin": (("ts_code", "trade_date"), 25_000),
    "symbol_details/top_list_inst": (("ts_code", "trade_date", "seq_no"), 25_000),
    "symbol_details/block_trade": (("ts_code", "trade_date", "row_seq"), 25_000),
    "symbol_details/top10": (("ts_code", "end_date", "ann_date"), 25_000),
}

# raw/ 中按 year=YYYY 分区存储的时序域
YEAR_PARTITIONED_RAW_DOMAINS: frozenset[str] = frozenset(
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

# raw/ 单文件维表与低频全局表
SINGLE_FILE_RAW_DOMAINS: dict[str, str] = {
    "trade_cal": "trade_cal.parquet",
    "stock_basic": "stock_basic.parquet",
    "namechange": "namechange.parquet",
    "sw_industry_classify": "sw_industry_classify.parquet",
    "sw_industry_members": "sw_industry_members.parquet",
    "tdx_gn_members": "tdx_gn_members.parquet",
    "disclosure_date": "disclosure_date.parquet",
    "moneyflow_hsgt": "moneyflow_hsgt.parquet",
}

_RE_SNAPSHOT_DIR = re.compile(r"^v_(\d{8}_\d{6})_(\d{6})_([0-9a-f]{6})$")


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


def _atomic_write_text(text: str, output_path: Path) -> Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = output_path.with_name(f".{output_path.name}.tmp.{uuid.uuid4().hex}")
    try:
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, output_path)
    except Exception:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
        raise
    return output_path


def _sql_quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _append_view_and_col_comments(
    lines: list[str],
    view_name: str,
    col_names: list[str],
    col_comments: dict[str, str],
) -> None:
    view_desc = VIEW_COMMENTS_CN.get(view_name)
    if view_desc:
        lines.append(f"COMMENT ON VIEW {view_name} IS {_sql_quote(view_desc)};")
    for col in col_names:
        desc = col_comments.get(col)
        if desc:
            lines.append(f"COMMENT ON COLUMN {view_name}.{col} IS {_sql_quote(desc)};")


def _resolve_actual_columns(
    table_name: str, files: list[Path], fallback_cols: list[str]
) -> list[str]:
    """优先读取真实 Parquet 文件头列名，避免旧快照缺新列导致 COMMENT ON COLUMN 报错。"""
    if not files:
        return fallback_cols
    seen: list[str] = []
    seen_set: set[str] = set()
    for path in files:
        try:
            for col in pq.read_schema(path).names:
                if col not in seen_set:
                    seen_set.add(col)
                    seen.append(col)
        except OSError:
            continue
    return seen or fallback_cols


def render_latest_views_sql(snapshots_root: Path, snapshot_dir: str) -> str:
    """基于 schemas.py 与中文注释字典生成指向当前活跃快照的 latest_views.sql。"""
    snap_path = snapshots_root / snapshot_dir
    base = snap_path.as_posix()
    check_exists = snap_path.is_dir()
    col_comments = build_column_comment_map()
    lines: list[str] = [
        "-- Stock A x Tushare Pro V2 当前活跃快照只读视图脚本（自动原子生成，请勿手工修改）",
        f"-- 活跃快照：{snapshot_dir}",
        "-- 使用提示：在 DataGrip 连接 datagrip_views.duckdb 后全选运行本脚本，左侧视图与字段即自带中文注释。",
        "",
    ]
    created_views: dict[str, list[str]] = {}
    for table_name in sorted(LAKE_TABLE_SCHEMAS):
        if table_name in EXTERNAL_SNAPSHOT_TABLES:
            continue
        view_name = "v_" + table_name.replace("/", "_")
        if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
            matched_files = (
                sorted((snap_path / table_name).glob("year=*/part.parquet"))
                if check_exists
                else []
            )
            if check_exists and not matched_files:
                lines.append(f"-- 跳过尚未生成物理文件的分区表：{table_name}")
                continue
            pattern = f"{base}/{table_name}/year=*/part.parquet"
            lines.append(
                f"CREATE OR REPLACE VIEW {view_name} AS "
                f"SELECT * FROM read_parquet('{pattern}', hive_partitioning=false, union_by_name=true);"
            )
        else:
            file_obj = snap_path / f"{table_name}.parquet"
            matched_files = [file_obj] if (check_exists and file_obj.is_file()) else []
            if check_exists and not matched_files:
                lines.append(f"-- 跳过尚未生成物理文件的表：{table_name}")
                continue
            file_path = f"{base}/{table_name}.parquet"
            lines.append(
                f"CREATE OR REPLACE VIEW {view_name} AS "
                f"SELECT * FROM read_parquet('{file_path}');"
            )
        actual_cols = _resolve_actual_columns(
            table_name, matched_files, list(LAKE_TABLE_SCHEMAS[table_name].names)
        )
        created_views[view_name] = actual_cols
        _append_view_and_col_comments(lines, view_name, actual_cols, col_comments)

    # 基于唯一位掩码字典动态展开 v_cross_section_readable
    if "v_daily_cross_section" in created_views:
        bit_exprs: list[str] = []
        extra_col_names: list[str] = []
        for spec in RISK_BIT_SPEC:
            bit_exprs.append(
                f"CASE WHEN (COALESCE(risk_valid_mask, 0) & {spec.mask}) = 0 THEN NULL "
                f"ELSE ((COALESCE(risk_flags, 0) & {spec.mask}) <> 0) END AS risk_{spec.key}"
            )
            extra_col_names.append(f"risk_{spec.key}")
        for spec in POSITIVE_BIT_SPEC:
            bit_exprs.append(
                f"CASE WHEN (COALESCE(positive_valid_mask, 0) & {spec.mask}) = 0 THEN NULL "
                f"ELSE ((COALESCE(positive_flags, 0) & {spec.mask}) <> 0) END AS pos_{spec.key}"
            )
            extra_col_names.append(f"pos_{spec.key}")
        extra_cols = ",\n    ".join(bit_exprs)
        lines.extend(
            [
                "",
                "-- 展开五维风险位掩码与三维正向催化位掩码的语义可读视图",
                "CREATE OR REPLACE VIEW v_cross_section_readable AS",
                "SELECT",
                "    *,",
                f"    {extra_cols}",
                "FROM v_daily_cross_section;",
            ]
        )
        _append_view_and_col_comments(
            lines,
            "v_cross_section_readable",
            created_views["v_daily_cross_section"] + extra_col_names,
            col_comments,
        )

    # 数据字典视图：方便在 DataGrip 直接双击查看全库视图说明与字段说明
    lines.extend(
        [
            "",
            "-- 数据字典视图：全库视图清单与中文用途说明",
            "CREATE OR REPLACE VIEW v_catalog_views AS",
            "SELECT view_name AS 视图名, comment AS 中文说明",
            "FROM duckdb_views()",
            "WHERE NOT internal AND schema_name = current_schema()",
            "ORDER BY view_name;",
            f"COMMENT ON VIEW v_catalog_views IS {_sql_quote(VIEW_COMMENTS_CN['v_catalog_views'])};",
            "",
            "-- 数据字典视图：全部视图字段清单、类型与中文注释",
            "CREATE OR REPLACE VIEW v_catalog_columns AS",
            "SELECT table_name AS 视图名, column_index AS 列序号, column_name AS 字段名, data_type AS 数据类型, comment AS 中文说明",
            "FROM duckdb_columns()",
            "WHERE NOT internal AND schema_name = current_schema() AND table_name LIKE 'v_%'",
            "ORDER BY table_name, column_index;",
            f"COMMENT ON VIEW v_catalog_columns IS {_sql_quote(VIEW_COMMENTS_CN['v_catalog_columns'])};",
            "",
        ]
    )
    return "\n".join(lines)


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
            self.config.snapshots_root,
            self.config.staging_root,
            self.config.inbox_root,
            self.config.trash_root,
            self.config.w1_freeze_root,
        ):
            directory.mkdir(parents=True, exist_ok=True)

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
                with_year = incoming_df.with_columns(
                    pl.col("trade_date").dt.year().alias("_part_year")
                )
                for (year_val,), part_df in with_year.group_by(
                    "_part_year", maintain_order=True
                ):
                    if year_val is None:
                        continue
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
                            target, clean_part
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
                    merged = self._merge_with_existing(target, clean_part, dedup_keys)
                atomic_write_parquet(merged, target)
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
                merged = self._merge_with_existing(target, clean_part, dedup_keys)
                atomic_write_parquet(merged, target)
                written.append(target)
            return written

        raise ValueError(f"未知 raw 数据域：{domain}")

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
        if delete_inbox_after_merge:
            for p in inbox_files:
                try:
                    p.unlink()
                except OSError:
                    pass
        return written

    @staticmethod
    def _merge_with_existing(
        target: Path, incoming: pl.DataFrame, dedup_keys: list[str]
    ) -> pl.DataFrame:
        if target.is_file():
            old_df = pl.read_parquet(target)
            combined = (
                pl.concat([old_df, incoming], how="diagonal_relaxed")
                if not old_df.is_empty()
                else incoming
            )
        else:
            combined = incoming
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
        target: Path, incoming: pl.DataFrame
    ) -> pl.DataFrame:
        """按 (ts_code, trade_date) 精准替换单股当日记录，严防按股拉取清空同日全市场数据。"""
        if not target.is_file():
            return incoming
        old_df = pl.read_parquet(target)
        if old_df.is_empty():
            return incoming
        key_df = incoming.select(["ts_code", "trade_date"]).unique()
        if key_df.is_empty():
            return old_df
        kept_old = old_df.join(key_df, on=["ts_code", "trade_date"], how="anti")
        if kept_old.is_empty():
            return incoming
        return pl.concat([kept_old, incoming], how="diagonal_relaxed")

    # ---------- 不可变快照发布 ----------
    def publish_snapshot(
        self,
        conn: psycopg.Connection[Any],
        *,
        table_payloads: dict[str, pl.DataFrame | dict[int, pl.DataFrame]] | None = None,
        write_mode: str = "UPSERT_DATES",
        clear_ranges: dict[str, Sequence[date]] | None = None,
        latest_trade_date: date | None = None,
        job_run_id: int | None = None,
        now: datetime | None = None,
    ) -> SnapshotPublishResult:
        """在 PG 发布锁内原子构建、硬链接复用、补 0 行占位并发布新不可变快照。

        write_mode 显式写模式（默认安全模式 UPSERT_DATES，防漏传误覆写整年历史）：
        - UPSERT_DATES：与父快照未触及日期合并后再写（断档日更/跨年更新/单源缺日补齐默认模式）；
        - FULL_PARTITION：按整表或整年分区替换；
        - UPSERT_SYMBOL_DAY：按显式业务键（ts_code+日期/复合键）精准合并父快照；
        - CLEAR_RANGE：配合 clear_ranges 显式清除指定日期，空表不静默删旧日。
        """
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

        payloads = table_payloads or {}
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

        parent = get_active_snapshot(conn)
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

        reused_files = 0
        written_files = 0
        placeholder_files = 0

        try:
            staging_dir.mkdir(parents=True, exist_ok=False)

            for table_name in sorted(LAKE_TABLE_SCHEMAS):
                if table_name in EXTERNAL_SNAPSHOT_TABLES:
                    continue
                is_partitioned = table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES
                payload = payloads.get(table_name)
                clear_dates = list(clear_map.get(table_name, ()))
                sort_cols, rg_size = TABLE_SORT_AND_ROWGROUP.get(
                    table_name, ((), 25_000)
                )

                if not is_partitioned:
                    rel = _snapshot_table_rel_path(table_name)
                    dst = staging_dir / rel
                    parent_file = (
                        parent_root / rel
                        if (parent_root is not None and (parent_root / rel).is_file())
                        else None
                    )
                    if isinstance(payload, pl.DataFrame) or clear_dates:
                        df = self._apply_snapshot_write_mode(
                            table_name=table_name,
                            parent_file=parent_file,
                            incoming_df=payload
                            if isinstance(payload, pl.DataFrame)
                            else None,
                            write_mode=write_mode,
                            clear_dates=clear_dates,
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

                # 年分区表：按脏年份写出新数据，未脏年份通过 safe_hardlink_or_copy 零拷贝复用
                dirty_years: dict[int, pl.DataFrame] = {}
                date_col_spec = TABLE_DATE_COL.get(table_name)
                if isinstance(payload, dict):
                    for y_key, y_df in payload.items():
                        yv_int = int(y_key)
                        sanitized_y = sanitize_df(y_df, table_name)
                        if (
                            date_col_spec
                            and not sanitized_y.is_empty()
                            and date_col_spec in sanitized_y.columns
                        ):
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
                        sanitized = sanitize_df(payload, table_name)
                        with_y = sanitized.with_columns(
                            pl.col(date_col).dt.year().alias("_part_year")
                        )
                        for (yv,), grp in with_y.group_by(
                            "_part_year", maintain_order=True
                        ):
                            if yv is not None:
                                dirty_years[int(yv)] = grp.drop("_part_year")
                clear_by_year: dict[int, list[date]] = {}
                for d in clear_dates:
                    clear_by_year.setdefault(d.year, []).append(d)
                all_dirty_years = set(dirty_years) | set(clear_by_year)

                has_real_partition = False
                # 1) 复用父快照未脏年份（跳过 year=0000 占位若本轮已有真实年份）
                if parent_root is not None and (parent_root / table_name).is_dir():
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

                # 2) 写出本轮脏年份（UPSERT_DATES / UPSERT_SYMBOL_DAY / CLEAR_RANGE 与父快照合并）
                for yv in sorted(all_dirty_years):
                    parent_file = (
                        parent_root / _snapshot_table_rel_path(table_name, year=yv)
                        if parent_root is not None
                        else None
                    )
                    if parent_file is not None and not parent_file.is_file():
                        parent_file = None
                    df = self._apply_snapshot_write_mode(
                        table_name=table_name,
                        parent_file=parent_file,
                        incoming_df=dirty_years.get(yv),
                        write_mode=write_mode,
                        clear_dates=clear_by_year.get(yv, ()),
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

            # 原子切换前再次确认 PG 发布锁活性
            assert_lock_alive(conn)
            renamed = False
            os.rename(staging_dir, target_dir)
            renamed = True

            set_active_snapshot(
                conn,
                active_snapshot_dir=snapshot_name,
                snapshot_seq=next_seq,
                latest_trade_date=effective_trade_date,
                updated_by_job_id=job_run_id,
            )
            conn.commit()
        except Exception:
            if not conn.closed:
                try:
                    conn.rollback()
                except psycopg.Error:
                    pass
            if staging_dir.exists():
                shutil.rmtree(staging_dir, ignore_errors=True)
            if locals().get("renamed") and target_dir.exists():
                # 严禁在 commit 结果未知（如服务端已提交但客户端断连）时盲删 target_dir 毁湖！
                commit_state: str = "UNKNOWN"
                try:
                    with connect_v2(config=self.config, read_only=True) as probe_conn:
                        cur_active = get_active_snapshot(probe_conn)
                    commit_state = (
                        "COMMITTED"
                        if (
                            cur_active is not None
                            and cur_active.active_snapshot_dir == snapshot_name
                        )
                        else "NOT_COMMITTED"
                    )
                except psycopg.Error:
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
                        reused_files=reused_files,
                        written_files=written_files,
                        placeholder_files=placeholder_files,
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
            reused_files=reused_files,
            written_files=written_files,
            placeholder_files=placeholder_files,
            latest_views_sql=latest_views_path,
        )

    @staticmethod
    def _apply_snapshot_write_mode(
        *,
        table_name: str,
        parent_file: Path | None,
        incoming_df: pl.DataFrame | None,
        write_mode: str,
        clear_dates: Sequence[date] = (),
    ) -> pl.DataFrame:
        """按显式写模式合并父快照与新数据，严禁无键/无日期列时静默退化为全表/整分区覆写。"""
        sanitized_new = (
            sanitize_df(incoming_df, table_name)
            if incoming_df is not None
            else sanitize_df(pl.DataFrame(), table_name)
        )
        if write_mode == "FULL_PARTITION" and not clear_dates:
            return sanitized_new

        if parent_file is not None and parent_file.is_file():
            old_df = sanitize_df(pl.read_parquet(parent_file), table_name)
        else:
            old_df = sanitize_df(pl.DataFrame(), table_name)

        date_col = TABLE_DATE_COL.get(table_name)
        if clear_dates:
            if date_col is None or date_col not in old_df.columns:
                raise ValueError(
                    f"表 {table_name} 未登记日期列，禁止执行 CLEAR_RANGE / clear_dates"
                )
            if not old_df.is_empty():
                old_df = old_df.filter(~pl.col(date_col).is_in(list(clear_dates)))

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
                kept_old = old_df.join(key_df, on=list(key_cols), how="anti")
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
            kept_old = old_df.join(key_df, on=list(key_cols), how="anti")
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

        return SnapshotGCReport(
            kept=tuple(kept),
            deleted=tuple(deleted),
            skipped_locked=tuple(skipped_locked),
            expired_leases_cleaned=cleaned_leases,
        )

    def cleanup_orphan_dirs(self, conn: psycopg.Connection[Any]) -> dict[str, int]:
        """启动/发布后在发布锁内安全清理遗留的 _staging/ 与 _trash/ 孤儿目录。"""
        assert_lock_alive(conn)
        removed_staging = 0
        removed_trash = 0
        for root_dir, counter_name in (
            (self.config.staging_root, "staging"),
            (self.config.trash_root, "trash"),
        ):
            if not root_dir.is_dir():
                continue
            for entry in list(root_dir.iterdir()):
                try:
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
        return {"staging_removed": removed_staging, "trash_removed": removed_trash}


__all__ = [
    "EXTERNAL_SNAPSHOT_TABLES",
    "SINGLE_FILE_RAW_DOMAINS",
    "TABLE_SORT_AND_ROWGROUP",
    "YEAR_PARTITIONED_RAW_DOMAINS",
    "YEAR_PARTITIONED_SNAPSHOT_TABLES",
    "SnapshotGCReport",
    "SnapshotManager",
    "SnapshotPublishResult",
    "generate_snapshot_name",
    "parse_snapshot_name",
    "render_latest_views_sql",
    "safe_hardlink_or_copy",
]
