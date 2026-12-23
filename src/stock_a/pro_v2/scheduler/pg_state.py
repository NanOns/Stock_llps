"""独立新库 stock_a_v2 连接校验、前向迁移应用、pg_advisory_lock 活性护栏与 8 表读写封装。"""

from __future__ import annotations

import argparse
import json
import os
import socket
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

import psycopg
from psycopg.conninfo import make_conninfo

from stock_a.pro_v2.config import (
    PRO_V2_TARGET_DB,
    PRO_V2_TARGET_SCHEMA,
    ProV2Config,
    load_pro_v2_config,
)

DSN_ENV_NAME = "STOCK_A_V2_PG_DSN"
PRO_V2_PUBLISH_LOCK_KEY = 2026122301
EXPECTED_V2_TABLES: tuple[str, ...] = (
    "pro_v2_wave_watermark",
    "pro_v2_active_snapshot",
    "pro_v2_backfill_checkpoint",
    "pro_v2_job_runs",
    "pro_v2_user_watchlist",
    "pro_v2_watch_pool",
    "pro_v2_watch_daily_track",
    "pro_v2_snapshot_leases",
)


class ProV2DatabaseError(RuntimeError):
    """独立新库 stock_a_v2 连接、身份或约束校验异常。"""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class ProV2LockLostError(ProV2DatabaseError):
    """全局发布顾问锁连接失联或锁丢失异常（触发写者立即停写）。"""


@dataclass(frozen=True)
class ActiveSnapshotRecord:
    """当前活跃不可变快照指针。"""

    active_snapshot_dir: str
    snapshot_seq: int
    latest_trade_date: date | None
    published_at: datetime
    updated_by_job_id: int | None


@dataclass(frozen=True)
class SnapshotLease:
    """跨进程快照读租约句柄（含 lease_token UUID 防 Windows PID 复用误删）。"""

    snapshot_dir: str
    lease_token: uuid.UUID
    holder_pid: int
    host: str
    expires_at: datetime


def resolve_v2_pg_dsn(
    config: ProV2Config | None = None,
    *,
    explicit_dsn: str | None = None,
) -> str:
    """解析独立新库 DSN：优先显式参数/环境变量 STOCK_A_V2_PG_DSN，否则读凭据并强制覆写 dbname='stock_a_v2'。"""
    if explicit_dsn and explicit_dsn.strip():
        return explicit_dsn.strip()
    env_dsn = os.environ.get(DSN_ENV_NAME, "").strip()
    if env_dsn:
        return env_dsn
    cfg = config or load_pro_v2_config(validate_volume=False)
    cred_path = (cfg.private_root / "postgresql.credentials.json").resolve(strict=True)
    try:
        cred_path.relative_to(cfg.private_root.resolve(strict=True))
    except ValueError as error:
        raise ProV2DatabaseError(
            "PG_CRED_OUTSIDE_ROOT", "PG 凭据文件跳出私密配置目录"
        ) from error
    payload = json.loads(cred_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ProV2DatabaseError("PG_CRED_INVALID", "PG 凭据文件格式无效")
    username = str(payload.get("username") or cfg.postgresql.business_login).strip()
    password = str(payload.get("password") or "")
    if not username or not password:
        raise ProV2DatabaseError(
            "PG_CRED_INCOMPLETE", "PG 凭据缺少 username 或 password"
        )
    return make_conninfo(
        host=cfg.postgresql.host,
        port=cfg.postgresql.port,
        dbname=cfg.postgresql.database,
        user=username,
        password=password,
    )


def connect_v2(
    *,
    config: ProV2Config | None = None,
    dsn: str | None = None,
    read_only: bool = False,
    autocommit: bool = False,
) -> psycopg.Connection[Any]:
    """建立独立新库连接并立即强校验 SELECT current_database() == 'stock_a_v2'，严防连错老库。"""
    resolved_dsn = resolve_v2_pg_dsn(config, explicit_dsn=dsn)
    options = "-c default_transaction_read_only=on" if read_only else None
    conn = psycopg.connect(resolved_dsn, autocommit=autocommit, options=options)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(), current_user")
            row = cur.fetchone()
        actual_db = str(row[0]) if row else ""
        if actual_db != PRO_V2_TARGET_DB:
            raise ProV2DatabaseError(
                "WRONG_TARGET_DATABASE",
                f"禁止连接非目标库：期望 {PRO_V2_TARGET_DB}，实际 {actual_db}",
            )
        if not autocommit:
            conn.commit()
    except Exception:
        conn.close()
        raise
    return conn


def acquire_publish_lock(
    conn: psycopg.Connection[Any],
    *,
    lock_key: int = PRO_V2_PUBLISH_LOCK_KEY,
    blocking: bool = True,
) -> bool:
    """获取 PG 会话级全局发布顾问锁。"""
    with conn.cursor() as cur:
        if blocking:
            cur.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
            return True
        cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,))
        row = cur.fetchone()
        return bool(row and row[0])


def release_publish_lock(
    conn: psycopg.Connection[Any],
    *,
    lock_key: int = PRO_V2_PUBLISH_LOCK_KEY,
) -> bool:
    """释放 PG 会话级全局发布顾问锁。"""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
        row = cur.fetchone()
        return bool(row and row[0])


def assert_lock_alive(
    conn: psycopg.Connection[Any],
    *,
    lock_key: int = PRO_V2_PUBLISH_LOCK_KEY,
) -> None:
    """强校验当前连接仍存活、指向 stock_a_v2 且持有指定 pg_advisory_lock，失联立即抛错停写。"""
    if conn.closed:
        raise ProV2LockLostError(
            "LOCK_CONNECTION_CLOSED", "PG 发布锁连接已关闭，禁止继续写入"
        )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT current_database(),
                       EXISTS (
                           SELECT 1
                           FROM pg_locks
                           WHERE pid = pg_backend_pid()
                             AND locktype = 'advisory'
                             AND granted IS TRUE
                             AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = %s
                       )
                """,
                (lock_key,),
            )
            row = cur.fetchone()
    except psycopg.Error as error:
        raise ProV2LockLostError(
            "LOCK_PROBE_FAILED", f"PG 发布锁探活失败：{error}"
        ) from error
    if not row or row[0] != PRO_V2_TARGET_DB:
        raise ProV2LockLostError(
            "LOCK_WRONG_DATABASE", "PG 发布锁连接目标库异常，立即停写"
        )
    if not row[1]:
        raise ProV2LockLostError(
            "LOCK_NOT_HELD", f"当前连接未持有顾问锁 {lock_key}，禁止继续写入"
        )


@contextmanager
def publish_lock_guard(
    conn: psycopg.Connection[Any],
    *,
    lock_key: int = PRO_V2_PUBLISH_LOCK_KEY,
    blocking: bool = True,
) -> Iterator[psycopg.Connection[Any]]:
    """上下文管理器：获取顾问锁、探活确认并在退出时安全释放。"""
    acquired = acquire_publish_lock(conn, lock_key=lock_key, blocking=blocking)
    if not acquired:
        raise ProV2LockLostError(
            "LOCK_BUSY", f"全局发布顾问锁 {lock_key} 正被其他写者占用"
        )
    try:
        assert_lock_alive(conn, lock_key=lock_key)
        yield conn
    finally:
        if not conn.closed:
            try:
                release_publish_lock(conn, lock_key=lock_key)
            except psycopg.Error:
                pass


def apply_migrations(
    *,
    config: ProV2Config | None = None,
    dsn: str | None = None,
) -> list[str]:
    """按文件名升序执行 migrations_v2/*.sql 前向迁移至独立新库 stock_a_v2。"""
    cfg = config or load_pro_v2_config(validate_volume=False)
    mig_dir = cfg.workspace_root / "migrations_v2"
    if not mig_dir.is_dir():
        raise ProV2DatabaseError("MIGRATIONS_V2_MISSING", f"迁移目录不存在：{mig_dir}")
    sql_files = sorted(mig_dir.glob("*.sql"))
    if not sql_files:
        raise ProV2DatabaseError(
            "MIGRATIONS_V2_EMPTY", "migrations_v2 目录下无可执行 SQL 迁移"
        )
    applied: list[str] = []
    with (
        connect_v2(config=cfg, dsn=dsn, read_only=False) as conn,
        publish_lock_guard(conn),
    ):
        with conn.cursor() as cur:
            for sql_file in sql_files:
                sql_text = sql_file.read_text(encoding="utf-8")
                cur.execute(sql_text)
                applied.append(sql_file.name)
        conn.commit()
    return applied


def verify_schema_and_comments(
    *,
    config: ProV2Config | None = None,
    dsn: str | None = None,
) -> dict[str, Any]:
    """独立只读连接核验 stock_a_v2 8 张表存在性及 100% 中文表/列注释覆盖率。"""
    cfg = config or load_pro_v2_config(validate_volume=False)
    with connect_v2(config=cfg, dsn=dsn, read_only=True) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname, obj_description(c.oid, 'pg_class')
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s
              AND c.relkind = 'r'
            ORDER BY c.relname
            """,
            (PRO_V2_TARGET_SCHEMA,),
        )
        table_comments = {str(name): comment for name, comment in cur.fetchall()}
        cur.execute(
            """
            SELECT c.relname, a.attname, col_description(c.oid, a.attnum)
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_attribute a ON a.attrelid = c.oid
            WHERE n.nspname = %s
              AND c.relkind = 'r'
              AND a.attnum > 0
              AND NOT a.attisdropped
            ORDER BY c.relname, a.attnum
            """,
            (PRO_V2_TARGET_SCHEMA,),
        )
        column_rows = cur.fetchall()
    missing_tables = [t for t in EXPECTED_V2_TABLES if t not in table_comments]
    tables_without_cn_comment = [
        t
        for t in EXPECTED_V2_TABLES
        if t in table_comments and not _has_chinese(table_comments[t])
    ]
    total_columns = 0
    columns_without_cn_comment: list[str] = []
    for table_name, col_name, comment in column_rows:
        if table_name not in EXPECTED_V2_TABLES:
            continue
        total_columns += 1
        if not _has_chinese(comment):
            columns_without_cn_comment.append(f"{table_name}.{col_name}")
    ok = not (missing_tables or tables_without_cn_comment or columns_without_cn_comment)
    return {
        "ok": ok,
        "database": PRO_V2_TARGET_DB,
        "schema": PRO_V2_TARGET_SCHEMA,
        "table_count": len(table_comments),
        "expected_table_count": len(EXPECTED_V2_TABLES),
        "missing_tables": missing_tables,
        "tables_without_cn_comment": tables_without_cn_comment,
        "total_columns": total_columns,
        "columns_without_cn_comment": columns_without_cn_comment,
    }


def _has_chinese(text: str | None) -> bool:
    return bool(text and any("\u4e00" <= ch <= "\u9fff" for ch in text))


def get_active_snapshot(conn: psycopg.Connection[Any]) -> ActiveSnapshotRecord | None:
    """读取当前活跃不可变快照单行指针（冷启动空湖返回 None）。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT active_snapshot_dir, snapshot_seq, latest_trade_date, published_at, updated_by_job_id
            FROM stock.pro_v2_active_snapshot
            WHERE singleton_id = 1
            """
        )
        row = cur.fetchone()
    if not row:
        return None
    return ActiveSnapshotRecord(
        active_snapshot_dir=str(row[0]),
        snapshot_seq=int(row[1]),
        latest_trade_date=row[2],
        published_at=row[3],
        updated_by_job_id=int(row[4]) if row[4] is not None else None,
    )


def set_active_snapshot(
    conn: psycopg.Connection[Any],
    *,
    active_snapshot_dir: str,
    snapshot_seq: int,
    latest_trade_date: date | None,
    updated_by_job_id: int | None = None,
) -> None:
    """在当前事务内原子更新活跃快照单行指针（须在发布锁保护下调用）。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO stock.pro_v2_active_snapshot (
                singleton_id, active_snapshot_dir, snapshot_seq, latest_trade_date, published_at, updated_by_job_id
            ) VALUES (1, %s, %s, %s, NOW(), %s)
            ON CONFLICT (singleton_id) DO UPDATE SET
                active_snapshot_dir = EXCLUDED.active_snapshot_dir,
                snapshot_seq = EXCLUDED.snapshot_seq,
                latest_trade_date = EXCLUDED.latest_trade_date,
                published_at = NOW(),
                updated_by_job_id = EXCLUDED.updated_by_job_id
            """,
            (active_snapshot_dir, snapshot_seq, latest_trade_date, updated_by_job_id),
        )


def upsert_wave_watermark(
    conn: psycopg.Connection[Any],
    *,
    trade_date: date,
    wave_code: str,
    status: str,
    row_count: int = 0,
    w4_coverage_ratio: float | None = None,
    elapsed_ms: int = 0,
    detail_note: str | None = None,
    completed_at: datetime | None = None,
) -> None:
    """写入或更新指定交易日指定波段的就绪水印。"""
    resolved_completed = completed_at or (
        datetime.now(timezone.utc) if status == "READY" else None
    )
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO stock.pro_v2_wave_watermark (
                trade_date, wave_code, status, row_count, w4_coverage_ratio,
                elapsed_ms, detail_note, completed_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (trade_date, wave_code) DO UPDATE SET
                status = EXCLUDED.status,
                row_count = EXCLUDED.row_count,
                w4_coverage_ratio = EXCLUDED.w4_coverage_ratio,
                elapsed_ms = EXCLUDED.elapsed_ms,
                detail_note = EXCLUDED.detail_note,
                completed_at = EXCLUDED.completed_at,
                updated_at = NOW()
            """,
            (
                trade_date,
                wave_code,
                status,
                row_count,
                w4_coverage_ratio,
                elapsed_ms,
                detail_note,
                resolved_completed,
            ),
        )


def acquire_snapshot_lease(
    conn: psycopg.Connection[Any],
    *,
    snapshot_dir: str,
    ttl_seconds: int = 60,
    lease_token: uuid.UUID | None = None,
) -> SnapshotLease:
    """为当前读会话登记唯一 UUID 快照读租约。"""
    token = lease_token or uuid.uuid4()
    pid = os.getpid()
    host = socket.gethostname()
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO stock.pro_v2_snapshot_leases (
                snapshot_dir, lease_token, holder_pid, host, acquired_at, expires_at
            ) VALUES (%s, %s, %s, %s, NOW(), NOW() + (%s * INTERVAL '1 second'))
            RETURNING expires_at
            """,
            (snapshot_dir, token, pid, host, ttl_seconds),
        )
        row = cur.fetchone()
    return SnapshotLease(
        snapshot_dir=snapshot_dir,
        lease_token=token,
        holder_pid=pid,
        host=host,
        expires_at=row[0],
    )


def renew_snapshot_lease(
    conn: psycopg.Connection[Any],
    *,
    snapshot_dir: str,
    lease_token: uuid.UUID,
    ttl_seconds: int = 60,
) -> bool:
    """续约指定快照读租约，返回是否续约成功。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE stock.pro_v2_snapshot_leases
            SET expires_at = NOW() + (%s * INTERVAL '1 second')
            WHERE snapshot_dir = %s AND lease_token = %s
            """,
            (ttl_seconds, snapshot_dir, lease_token),
        )
        return cur.rowcount > 0


def release_snapshot_lease(
    conn: psycopg.Connection[Any],
    *,
    snapshot_dir: str,
    lease_token: uuid.UUID,
) -> bool:
    """主动释放指定 UUID 的快照读租约（不按 PID 误删其他会话租约）。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM stock.pro_v2_snapshot_leases
            WHERE snapshot_dir = %s AND lease_token = %s
            """,
            (snapshot_dir, lease_token),
        )
        return cur.rowcount > 0


def list_active_leased_snapshots(conn: psycopg.Connection[Any]) -> set[str]:
    """返回当前存在未过期 PG 读租约的全部快照目录名集合。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT snapshot_dir
            FROM stock.pro_v2_snapshot_leases
            WHERE expires_at > NOW()
            """
        )
        return {str(row[0]) for row in cur.fetchall()}


def cleanup_expired_leases(conn: psycopg.Connection[Any]) -> int:
    """清理已过期的历史快照读租约行。"""
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM stock.pro_v2_snapshot_leases WHERE expires_at <= NOW()"
        )
        return int(cur.rowcount)


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Stock A Tushare Pro V2 独立新库迁移与校验工具"
    )
    parser.add_argument(
        "--apply-migration",
        action="store_true",
        help="应用 migrations_v2/*.sql 并独立读回校验",
    )
    parser.add_argument(
        "--verify-only", action="store_true", help="仅只读核验 8 表结构与 100% 中文注释"
    )
    args = parser.parse_args(argv)
    if args.apply_migration:
        applied = apply_migrations()
        report = verify_schema_and_comments()
        print(
            json.dumps(
                {"applied_migrations": applied, "verification": report},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0 if report["ok"] else 1
    if args.verify_only:
        report = verify_schema_and_comments()
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["ok"] else 1
    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(_main())
