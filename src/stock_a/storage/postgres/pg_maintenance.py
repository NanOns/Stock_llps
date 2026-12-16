"""Stock A PostgreSQL 空闲窗口自动维护：死元组清理、索引/TOAST 膨胀回收与统计刷新。"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg import sql

from stock_a.storage.postgres.pg_connect import connect_with_retry
from stock_a.storage.postgres.source_raw import (
    _connection_parameters,
    _validate_connection,
)

_MIN_FULL_TABLE_BYTES = 20 * 1024 * 1024
_MIN_DEAD_TUPLE_COUNT = 10_000
_MIN_DEAD_TUPLE_RATIO = 0.08
_MIN_BLOAT_SIDE_BYTES = 50 * 1024 * 1024


def _format_mb(num_bytes: int) -> float:
    return round(num_bytes / (1024 * 1024), 2)


def _table_bloat_snapshot(cursor: psycopg.Cursor[Any]) -> list[dict[str, Any]]:
    """读取 stock schema 下全部用户表的行数、死元组与堆/索引/TOAST 字节占用。"""
    cursor.execute(
        """
        SELECT s.relname,
               s.n_live_tup,
               s.n_dead_tup,
               pg_total_relation_size(c.oid)::bigint AS total_bytes,
               pg_relation_size(c.oid)::bigint AS heap_bytes,
               pg_indexes_size(c.oid)::bigint AS index_bytes,
               COALESCE(pg_total_relation_size(c.reltoastrelid), 0)::bigint AS toast_bytes,
               s.last_analyze
        FROM pg_stat_user_tables s
        JOIN pg_class c ON c.oid = s.relid
        WHERE s.schemaname = 'stock'
          AND pg_get_userbyid(c.relowner) = 'stock_a'
        ORDER BY pg_total_relation_size(c.oid) DESC, s.relname
        """
    )
    rows: list[dict[str, Any]] = []
    for (
        relname,
        live_tup,
        dead_tup,
        total_bytes,
        heap_bytes,
        index_bytes,
        toast_bytes,
        last_analyze,
    ) in cursor.fetchall():
        rows.append(
            {
                "table_name": str(relname),
                "n_live_tup": int(live_tup or 0),
                "n_dead_tup": int(dead_tup or 0),
                "total_bytes": int(total_bytes or 0),
                "heap_bytes": int(heap_bytes or 0),
                "index_bytes": int(index_bytes or 0),
                "toast_bytes": int(toast_bytes or 0),
                "has_analyze": last_analyze is not None,
            }
        )
    return rows


def _classify_table_action(
    item: Mapping[str, Any],
    *,
    force_full: bool,
) -> str | None:
    """按客观膨胀阈值判定表级维护动作（VACUUM_FULL_ANALYZE / VACUUM_ANALYZE / None）。"""
    live_tup = int(item["n_live_tup"])
    dead_tup = int(item["n_dead_tup"])
    total_bytes = int(item["total_bytes"])
    heap_bytes = int(item["heap_bytes"])
    index_bytes = int(item["index_bytes"])
    toast_bytes = int(item["toast_bytes"])

    total_tup = live_tup + dead_tup
    dead_ratio = (dead_tup / total_tup) if total_tup > 0 else 0.0
    side_bytes = index_bytes + toast_bytes

    if force_full and total_bytes >= _MIN_FULL_TABLE_BYTES:
        return "VACUUM_FULL_ANALYZE"
    if dead_tup >= _MIN_DEAD_TUPLE_COUNT and dead_ratio >= _MIN_DEAD_TUPLE_RATIO:
        return "VACUUM_FULL_ANALYZE"
    if total_bytes >= _MIN_FULL_TABLE_BYTES and side_bytes >= max(
        heap_bytes * 4, _MIN_BLOAT_SIDE_BYTES
    ):
        return "VACUUM_FULL_ANALYZE"
    if dead_tup > 0 or not bool(item["has_analyze"]):
        return "VACUUM_ANALYZE"
    return None


def run_pg_maintenance(
    config: Mapping[str, Any],
    *,
    dry_run: bool = False,
    force_full: bool = False,
    statement_timeout_seconds: float = 1800.0,
) -> dict[str, Any]:
    """在确认无活跃业务任务与写会话的空闲窗口，自动清理 PG 死元组与索引/TOAST 膨胀。"""
    timeout_ms = max(5000, int(statement_timeout_seconds * 1000))
    started_at = datetime.now(timezone.utc)

    with connect_with_retry(
        psycopg,
        base_parameters=_connection_parameters(),
        statement_timeout_ms=timeout_ms,
    ) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute("SET search_path TO stock, pg_catalog")
            _validate_connection(cursor, connection, config)
            cursor.execute(f"SET statement_timeout = {timeout_ms}")

            cursor.execute(
                "SELECT count(*) FROM stock.data_jobs WHERE status IN ('PENDING', 'RUNNING')"
            )
            active_jobs = int(cursor.fetchone()[0] or 0)
            if active_jobs > 0:
                return {
                    "ok": True,
                    "status": "SKIPPED_ACTIVE_JOB",
                    "message": f"检测到 {active_jobs} 个运行中或排队中的数据任务，跳过空闲维护以避免抢锁",
                    "active_jobs": active_jobs,
                    "dry_run": dry_run,
                    "executed_at": started_at.isoformat(),
                }

            cursor.execute(
                """
                SELECT count(*)
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND usename = 'stock_a'
                  AND state IS DISTINCT FROM 'idle'
                """
            )
            active_sessions = int(cursor.fetchone()[0] or 0)
            if active_sessions > 0:
                return {
                    "ok": True,
                    "status": "SKIPPED_ACTIVE_SESSION",
                    "message": f"检测到 {active_sessions} 个活跃 stock_a 数据库会话，跳过空闲维护",
                    "active_sessions": active_sessions,
                    "dry_run": dry_run,
                    "executed_at": started_at.isoformat(),
                }

            before_rows = _table_bloat_snapshot(cursor)
            before_total = sum(int(r["total_bytes"]) for r in before_rows)
            plan: list[dict[str, Any]] = []
            for row in before_rows:
                action = _classify_table_action(row, force_full=force_full)
                if action is not None:
                    plan.append(
                        {
                            "table_name": row["table_name"],
                            "action": action,
                            "before_total_mb": _format_mb(row["total_bytes"]),
                            "before_dead_tup": row["n_dead_tup"],
                        }
                    )

            if dry_run or not plan:
                return {
                    "ok": True,
                    "status": "DRY_RUN" if dry_run else "NO_MAINTENANCE_NEEDED",
                    "message": (
                        "仅只读评估，未执行写维护"
                        if dry_run
                        else "当前全部表死元组与膨胀均在健康阈值内"
                    ),
                    "dry_run": dry_run,
                    "force_full": force_full,
                    "before_total_mb": _format_mb(before_total),
                    "planned_count": len(plan),
                    "planned_actions": plan,
                    "executed_at": started_at.isoformat(),
                }

            executed: list[dict[str, Any]] = []
            for item in plan:
                tbl = item["table_name"]
                action = item["action"]
                stmt_prefix = (
                    "VACUUM (FULL, ANALYZE) "
                    if action == "VACUUM_FULL_ANALYZE"
                    else "VACUUM (ANALYZE) "
                )
                cursor.execute(
                    sql.SQL(stmt_prefix + "{}").format(sql.Identifier("stock", tbl))
                )
                executed.append(item)

            after_rows = {r["table_name"]: r for r in _table_bloat_snapshot(cursor)}
            after_total = sum(int(r["total_bytes"]) for r in after_rows.values())
            for item in executed:
                after = after_rows.get(item["table_name"])
                if after is not None:
                    item["after_total_mb"] = _format_mb(after["total_bytes"])
                    item["after_dead_tup"] = after["n_dead_tup"]

            return {
                "ok": True,
                "status": "MAINTAINED",
                "message": "已完成空闲窗口 PG 膨胀清理与统计刷新",
                "dry_run": False,
                "force_full": force_full,
                "before_total_mb": _format_mb(before_total),
                "after_total_mb": _format_mb(after_total),
                "reclaimed_mb": round(_format_mb(before_total - after_total), 2),
                "executed_count": len(executed),
                "executed_actions": executed,
                "executed_at": started_at.isoformat(),
            }
