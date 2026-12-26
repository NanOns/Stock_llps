"""DuckDB latest_views.sql 原子渲染器与中文视图/列注释生成器。"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pyarrow.parquet as pq

from stock_a.pro_v2.lake.schemas import (
    LAKE_TABLE_SCHEMAS,
    POSITIVE_BIT_SPEC,
    RISK_BIT_SPEC,
    SCORE_COVERAGE_BIT_SPEC,
    TECH_RISK_BIT_SPEC,
)
from stock_a.pro_v2.lake.table_registry import (
    EXTERNAL_SNAPSHOT_TABLES,
    YEAR_PARTITIONED_SNAPSHOT_TABLES,
)
from stock_a.pro_v2.lake.view_comments import (
    CATALOG_VIEW_COLUMN_COMMENTS_CN,
    VIEW_COMMENTS_CN,
    build_column_comment_map,
)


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
        "-- 租约与宽限期提示：外部 DuckDB/DataGrip 直连不持有 PG snapshot_leases 跨进程读租约；",
        "-- 若后台发生新快照发布并超过延迟 GC 宽限期（默认保留 >=2 代及 24h 宽限），旧快照目录可能被移入 _trash 回收。",
        "-- 如外部查询提示文件不存在，请重新运行本 latest_views.sql 脚本刷新视图至最新活跃快照。",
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
                f"SELECT * FROM read_parquet({_sql_quote(pattern)}, hive_partitioning=false, union_by_name=true);"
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
                f"SELECT * FROM read_parquet({_sql_quote(file_path)});"
            )
        actual_cols = _resolve_actual_columns(
            table_name, matched_files, list(LAKE_TABLE_SCHEMAS[table_name].names)
        )
        created_views[view_name] = actual_cols
        _append_view_and_col_comments(lines, view_name, actual_cols, col_comments)

    # 基于唯一位掩码字典动态展开 v_cross_section_readable（兼容旧 v2.7 缺列防报错）
    if "v_daily_cross_section" in created_views:
        actual_cs_cols = set(created_views["v_daily_cross_section"])
        bit_exprs: list[str] = []
        extra_col_names: list[str] = []
        for spec in RISK_BIT_SPEC:
            bit_exprs.append(
                f"CASE WHEN (COALESCE(risk_valid_mask, 0) & {spec.mask}) = 0 THEN NULL "
                f"ELSE ((COALESCE(risk_flags, 0) & {spec.mask}) <> 0) END AS risk_{spec.key}"
            )
            extra_col_names.append(f"risk_{spec.key}")
        if {"tech_risk_flags", "tech_risk_valid_mask"}.issubset(actual_cs_cols):
            for spec in TECH_RISK_BIT_SPEC:
                bit_exprs.append(
                    f"CASE WHEN (COALESCE(tech_risk_valid_mask, 0) & {spec.mask}) = 0 THEN NULL "
                    f"ELSE ((COALESCE(tech_risk_flags, 0) & {spec.mask}) <> 0) END AS tech_{spec.key}"
                )
                extra_col_names.append(f"tech_{spec.key}")
        for spec in POSITIVE_BIT_SPEC:
            bit_exprs.append(
                f"CASE WHEN (COALESCE(positive_valid_mask, 0) & {spec.mask}) = 0 THEN NULL "
                f"ELSE ((COALESCE(positive_flags, 0) & {spec.mask}) <> 0) END AS pos_{spec.key}"
            )
            extra_col_names.append(f"pos_{spec.key}")
        if "score_coverage_mask" in actual_cs_cols:
            for spec in SCORE_COVERAGE_BIT_SPEC:
                bit_exprs.append(
                    f"((COALESCE(score_coverage_mask, 0) & {spec.mask}) <> 0) AS cov_{spec.key}"
                )
                extra_col_names.append(f"cov_{spec.key}")
        extra_cols = ",\n    ".join(bit_exprs)
        lines.extend(
            [
                "",
                "-- 展开基本面五灯、量价五灯、三维正向催化与四维评分覆盖位掩码的语义可读视图",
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

    # 数据字典视图：方便在 DataGrip 直接双击查看全库视图说明与字段说明（R2-P2-03：7 列全附中文注释）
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
        ]
    )
    for col_name, col_desc in CATALOG_VIEW_COLUMN_COMMENTS_CN[
        "v_catalog_views"
    ].items():
        lines.append(
            f'COMMENT ON COLUMN v_catalog_views."{col_name}" IS {_sql_quote(col_desc)};'
        )
    lines.extend(
        [
            "",
            "-- 数据字典视图：全部视图字段清单、类型与中文注释",
            "CREATE OR REPLACE VIEW v_catalog_columns AS",
            "SELECT table_name AS 视图名, column_index AS 列序号, column_name AS 字段名, data_type AS 数据类型, comment AS 中文说明",
            "FROM duckdb_columns()",
            "WHERE NOT internal AND schema_name = current_schema() AND table_name LIKE 'v_%'",
            "ORDER BY table_name, column_index;",
            f"COMMENT ON VIEW v_catalog_columns IS {_sql_quote(VIEW_COMMENTS_CN['v_catalog_columns'])};",
        ]
    )
    for col_name, col_desc in CATALOG_VIEW_COLUMN_COMMENTS_CN[
        "v_catalog_columns"
    ].items():
        lines.append(
            f'COMMENT ON COLUMN v_catalog_columns."{col_name}" IS {_sql_quote(col_desc)};'
        )
    lines.append("")
    return "\n".join(lines)
