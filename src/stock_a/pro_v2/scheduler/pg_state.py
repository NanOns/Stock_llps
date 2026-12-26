"""独立新库 stock_a_v2 连接校验、前向迁移应用、pg_advisory_lock 活性护栏与 12 表读写封装。"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import psycopg
from psycopg.conninfo import make_conninfo
from psycopg.pq import TransactionStatus

from stock_a.pro_v2.config import (
    PRO_V2_TARGET_DB,
    PRO_V2_TARGET_SCHEMA,
    ProV2Config,
    load_pro_v2_config,
)
from stock_a.pro_v2.lake.schemas import CURRENT_SCHEMA_CONTRACT_VERSION

DSN_ENV_NAME = "STOCK_A_V2_PG_DSN"
PRO_V2_PUBLISH_LOCK_KEY = 2026122301
BASELINE_0001_TABLES: tuple[str, ...] = (
    "wave_watermark",
    "active_snapshot",
    "backfill_checkpoint",
    "job_runs",
    "user_watchlist",
    "watch_pool",
    "watch_daily_track",
    "snapshot_leases",
)
EXPECTED_V2_TABLES: tuple[str, ...] = (
    *BASELINE_0001_TABLES,
    "schema_migrations",
    "wave_source_status",
    "watch_notes",
    "factor_experiments",
    "watch_pool_repair_queue",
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
    schema_contract_version: str = "v2.7"


@dataclass(frozen=True)
class SnapshotLease:
    """跨进程快照读租约句柄（含 lease_token UUID 防 Windows PID 复用误删）。"""

    snapshot_dir: str
    lease_token: uuid.UUID
    holder_pid: int
    host: str
    expires_at: datetime


def resolve_v2_pg_dsn(
    config: ProV2Config | None = None, *, explicit_dsn: str | None = None
) -> str:
    """解析独立新库 DSN：优先显式参数/环境变量 STOCK_A_V2_PG_DSN，否则读凭据并强制覆写 dbname='stock_a_v2'。"""
    if explicit_dsn and explicit_dsn.strip():
        return explicit_dsn.strip()
    env_dsn = os.environ.get(DSN_ENV_NAME, "").strip()
    if env_dsn:
        return env_dsn
    cfg = config or load_pro_v2_config(validate_volume=False)
    priv_root = cfg.private_root.resolve(strict=True)
    cred_path = (priv_root / "postgresql.credentials.json").resolve(strict=True)
    try:
        cred_path.relative_to(priv_root)
    except ValueError as err:
        raise ProV2DatabaseError(
            "PG_CRED_OUTSIDE_ROOT", "PG 凭据文件跳出私密配置目录"
        ) from err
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
        actual_user = str(row[1]) if row else ""
        expected_user = (
            config.postgresql.business_login if config is not None else "stock_a"
        )
        if actual_db != PRO_V2_TARGET_DB:
            raise ProV2DatabaseError(
                "WRONG_TARGET_DATABASE",
                f"禁止连接非目标库：期望 {PRO_V2_TARGET_DB}，实际 {actual_db}",
            )
        if actual_user != expected_user:
            raise ProV2DatabaseError(
                "WRONG_TARGET_USER",
                f"禁止使用非业务账号连接：期望 {expected_user}，实际 {actual_user}",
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
    conn: psycopg.Connection[Any], *, lock_key: int = PRO_V2_PUBLISH_LOCK_KEY
) -> bool:
    """释放 PG 会话级全局发布顾问锁。"""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
        row = cur.fetchone()
        return bool(row and row[0])


def acquire_publish_lock_shared(
    conn: psycopg.Connection[Any],
    *,
    lock_key: int = PRO_V2_PUBLISH_LOCK_KEY,
    blocking: bool = True,
) -> bool:
    """获取 PG 会话级共享顾问锁（供读租约登记与 GC 排他锁互斥，不影响多读者并发）。"""
    with conn.cursor() as cur:
        if blocking:
            cur.execute("SELECT pg_advisory_lock_shared(%s)", (lock_key,))
            return True
        cur.execute("SELECT pg_try_advisory_lock_shared(%s)", (lock_key,))
        row = cur.fetchone()
        return bool(row and row[0])


def release_publish_lock_shared(
    conn: psycopg.Connection[Any], *, lock_key: int = PRO_V2_PUBLISH_LOCK_KEY
) -> bool:
    """释放 PG 会话级共享顾问锁。"""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock_shared(%s)", (lock_key,))
        row = cur.fetchone()
        return bool(row and row[0])


def assert_lock_alive(
    conn: psycopg.Connection[Any], *, lock_key: int = PRO_V2_PUBLISH_LOCK_KEY
) -> None:
    """强校验当前连接仍存活、指向 stock_a_v2 且持有指定 pg_advisory_lock，失联立即抛错停写。"""
    if conn.closed:
        raise ProV2LockLostError(
            "LOCK_CONNECTION_CLOSED", "PG 发布锁连接已关闭，禁止继续写入"
        )
    sql = (
        "SELECT current_database(), EXISTS (SELECT 1 FROM pg_locks WHERE pid = pg_backend_pid() "
        "AND locktype = 'advisory' AND objsubid = 1 AND granted IS TRUE "
        "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) "
        "AND ((classid::bigint << 32) | (objid::bigint & 4294967295)) = %s)"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (lock_key,))
            row = cur.fetchone()
    except psycopg.Error as err:
        raise ProV2LockLostError(
            "LOCK_PROBE_FAILED", f"PG 发布锁探活失败：{err}"
        ) from err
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
    if not acquire_publish_lock(conn, lock_key=lock_key, blocking=blocking):
        raise ProV2LockLostError(
            "LOCK_BUSY", f"全局发布顾问锁 {lock_key} 正被其他写者占用"
        )
    try:
        assert_lock_alive(conn, lock_key=lock_key)
        yield conn
    finally:
        if not conn.closed:
            try:
                if conn.info.transaction_status == TransactionStatus.INERROR:
                    conn.rollback()
                was_idle = conn.info.transaction_status == TransactionStatus.IDLE
                release_publish_lock(conn, lock_key=lock_key)
                # 解锁 SELECT pg_advisory_unlock 在非 autocommit 模式下会隐式开启事务；
                # 若解锁前连接本就空闲，立即 rollback 收束空只读事务，避免残留 IDLE IN TRANSACTION
                if (
                    was_idle
                    and not conn.autocommit
                    and conn.info.transaction_status == TransactionStatus.INTRANS
                ):
                    conn.rollback()
            except psycopg.Error:
                pass


def _ensure_schema_migrations_table(cur: psycopg.Cursor[Any]) -> None:
    """引导创建增量迁移记录表及其中文注释（幂等）。"""
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS stock.schema_migrations (
            filename TEXT PRIMARY KEY,
            checksum_sha256 TEXT NOT NULL CHECK (LENGTH(checksum_sha256) = 64),
            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )
    cur.execute(
        "COMMENT ON TABLE stock.schema_migrations IS "
        "'Tushare Pro V2 独立新库前向迁移应用记录表，用于防止重复执行或追改已应用迁移脚本。'"
    )
    cur.execute(
        "COMMENT ON COLUMN stock.schema_migrations.filename IS "
        "'已应用的迁移 SQL 文件名（如 0001_pro_v2_init.sql）。'"
    )
    cur.execute(
        "COMMENT ON COLUMN stock.schema_migrations.checksum_sha256 IS "
        "'迁移脚本 UTF-8 正文的 64 位小写 SHA-256 校验和。'"
    )
    cur.execute(
        "COMMENT ON COLUMN stock.schema_migrations.applied_at IS "
        "'迁移成功提交落库的带时区时间戳。'"
    )


def apply_migrations(
    *, config: ProV2Config | None = None, dsn: str | None = None
) -> list[str]:
    """按文件名升序增量执行未应用的 migrations_v2/*.sql 前向迁移至独立新库 stock_a_v2。

    规则：
    - 维护 stock.schema_migrations 记录已执行文件名与 SHA-256 校验和；
    - 对已存在 0001 基线表但尚未建立记录表的既有库，核实 8 张基线表齐全后自动登记 0001 基线；
    - 已应用脚本校验和被追改时立即抛错停止，绝不静默跳过或重放；
    - 每个新迁移脚本与成功记录在单事务内原子提交。
    """
    cfg = config or load_pro_v2_config(validate_volume=False)
    mig_dir = cfg.workspace_root / "migrations_v2"
    if not mig_dir.is_dir():
        raise ProV2DatabaseError("MIGRATIONS_V2_MISSING", f"迁移目录不存在：{mig_dir}")
    sql_files = sorted(mig_dir.glob("*.sql"))
    if not sql_files:
        raise ProV2DatabaseError(
            "MIGRATIONS_V2_EMPTY", "migrations_v2 目录下无可执行 SQL 迁移"
        )
    applied_now: list[str] = []
    with (
        connect_v2(config=cfg, dsn=dsn, read_only=False) as conn,
        publish_lock_guard(conn),
    ):
        with conn.cursor() as cur:
            _ensure_schema_migrations_table(cur)
            cur.execute("SELECT filename, checksum_sha256 FROM stock.schema_migrations")
            recorded: dict[str, str] = {str(r[0]): str(r[1]) for r in cur.fetchall()}
            if not recorded:
                cur.execute(
                    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = %s AND c.relkind = 'r'",
                    (PRO_V2_TARGET_SCHEMA,),
                )
                existing_tables = {str(r[0]) for r in cur.fetchall()}
                has_any_baseline = any(
                    t in existing_tables for t in BASELINE_0001_TABLES
                )
                if has_any_baseline:
                    missing_base = [
                        t for t in BASELINE_0001_TABLES if t not in existing_tables
                    ]
                    if missing_base:
                        raise ProV2DatabaseError(
                            "MIGRATION_BASELINE_BROKEN",
                            f"检测到不完整 0001 基线库，缺失表：{missing_base}",
                        )
                    first_file = sql_files[0]
                    if first_file.name == "0001_pro_v2_init.sql":
                        first_sha = hashlib.sha256(first_file.read_bytes()).hexdigest()
                        cur.execute(
                            "INSERT INTO stock.schema_migrations (filename, checksum_sha256) VALUES (%s, %s)",
                            (first_file.name, first_sha),
                        )
                        recorded[first_file.name] = first_sha
        conn.commit()

        for sql_file in sql_files:
            content_bytes = sql_file.read_bytes()
            checksum = hashlib.sha256(content_bytes).hexdigest()
            if sql_file.name in recorded:
                if recorded[sql_file.name] != checksum:
                    raise ProV2DatabaseError(
                        "MIGRATION_CHECKSUM_MISMATCH",
                        f"已应用迁移 {sql_file.name} 校验和不一致（禁止追改已执行迁移脚本）",
                    )
                continue
            with conn.cursor() as cur:
                cur.execute(content_bytes.decode("utf-8"))
                cur.execute(
                    "INSERT INTO stock.schema_migrations (filename, checksum_sha256) VALUES (%s, %s)",
                    (sql_file.name, checksum),
                )
            conn.commit()
            applied_now.append(sql_file.name)
    return applied_now


def _has_chinese(text: str | None) -> bool:
    return bool(text and any("\u4e00" <= ch <= "\u9fff" for ch in text))


def verify_schema_and_comments(
    *, config: ProV2Config | None = None, dsn: str | None = None
) -> dict[str, Any]:
    """独立只读连接核验 stock_a_v2 全部 12 张表存在性及 100% 中文表/列注释覆盖率。"""
    cfg = config or load_pro_v2_config(validate_volume=False)
    q_tbl = (
        "SELECT c.relname, obj_description(c.oid, 'pg_class') FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind = 'r' ORDER BY c.relname"
    )
    q_col = (
        "SELECT c.relname, a.attname, col_description(c.oid, a.attnum) FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid "
        "WHERE n.nspname = %s AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped ORDER BY c.relname, a.attnum"
    )
    with connect_v2(config=cfg, dsn=dsn, read_only=True) as conn, conn.cursor() as cur:
        cur.execute(q_tbl, (PRO_V2_TARGET_SCHEMA,))
        table_comments = {str(name): comment for name, comment in cur.fetchall()}
        cur.execute(q_col, (PRO_V2_TARGET_SCHEMA,))
        column_rows = cur.fetchall()
    missing_tables = [t for t in EXPECTED_V2_TABLES if t not in table_comments]
    tables_no_cn = [
        t
        for t in EXPECTED_V2_TABLES
        if t in table_comments and not _has_chinese(table_comments[t])
    ]
    v2_cols = [(t, c, cm) for t, c, cm in column_rows if t in EXPECTED_V2_TABLES]
    cols_no_cn = [f"{t}.{c}" for t, c, cm in v2_cols if not _has_chinese(cm)]
    return {
        "ok": not (missing_tables or tables_no_cn or cols_no_cn),
        "database": PRO_V2_TARGET_DB,
        "schema": PRO_V2_TARGET_SCHEMA,
        "table_count": len(table_comments),
        "expected_table_count": len(EXPECTED_V2_TABLES),
        "missing_tables": missing_tables,
        "tables_without_cn_comment": tables_no_cn,
        "total_columns": len(v2_cols),
        "columns_without_cn_comment": cols_no_cn,
    }


def get_active_snapshot(conn: psycopg.Connection[Any]) -> ActiveSnapshotRecord | None:
    """读取当前活跃不可变快照单行指针（冷启动空湖返回 None）。"""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT active_snapshot_dir, snapshot_seq, latest_trade_date, published_at, "
            "updated_by_job_id, schema_contract_version "
            "FROM stock.active_snapshot WHERE singleton_id = 1"
        )
        row = cur.fetchone()
    if not row:
        return None
    return ActiveSnapshotRecord(
        str(row[0]),
        int(row[1]),
        row[2],
        row[3],
        int(row[4]) if row[4] is not None else None,
        str(row[5]) if row[5] is not None else "v2.7",
    )


def set_active_snapshot(
    conn: psycopg.Connection[Any],
    *,
    active_snapshot_dir: str,
    snapshot_seq: int,
    latest_trade_date: date | None,
    updated_by_job_id: int | None = None,
    schema_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION,
) -> None:
    """在当前事务内原子更新活跃快照单行指针（须在发布锁保护下调用，显式绑定契约版本）。"""
    if not str(schema_contract_version or "").strip():
        raise ValueError("schema_contract_version 不能为空")
    sql = (
        "INSERT INTO stock.active_snapshot "
        "(singleton_id, active_snapshot_dir, snapshot_seq, latest_trade_date, published_at, "
        "updated_by_job_id, schema_contract_version) "
        "VALUES (1, %s, %s, %s, NOW(), %s, %s) ON CONFLICT (singleton_id) DO UPDATE SET "
        "active_snapshot_dir = EXCLUDED.active_snapshot_dir, snapshot_seq = EXCLUDED.snapshot_seq, "
        "latest_trade_date = EXCLUDED.latest_trade_date, published_at = NOW(), "
        "updated_by_job_id = EXCLUDED.updated_by_job_id, "
        "schema_contract_version = EXCLUDED.schema_contract_version"
    )
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                active_snapshot_dir,
                snapshot_seq,
                latest_trade_date,
                updated_by_job_id,
                str(schema_contract_version),
            ),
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
    sql = (
        "INSERT INTO stock.wave_watermark "
        "(trade_date, wave_code, status, row_count, w4_coverage_ratio, elapsed_ms, detail_note, completed_at, updated_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, "
        "COALESCE(%s::timestamptz, CASE WHEN %s = 'READY' THEN NOW() ELSE NULL END), NOW()) "
        "ON CONFLICT (trade_date, wave_code) DO UPDATE SET "
        "status = EXCLUDED.status, row_count = EXCLUDED.row_count, w4_coverage_ratio = EXCLUDED.w4_coverage_ratio, "
        "elapsed_ms = EXCLUDED.elapsed_ms, detail_note = EXCLUDED.detail_note, completed_at = EXCLUDED.completed_at, updated_at = NOW()"
    )
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                trade_date,
                wave_code,
                status,
                row_count,
                w4_coverage_ratio,
                elapsed_ms,
                detail_note,
                completed_at,
                status,
            ),
        )


def upsert_wave_source_status(
    conn: psycopg.Connection[Any],
    *,
    trade_date: date,
    wave_code: str,
    source_name: str,
    status: str,
    expected_count: int = 0,
    actual_count: int = 0,
    missing_summary: str | None = None,
    next_probe_at: datetime | None = None,
    observed_at: datetime | None = None,
    pending_publish: bool | None = None,
    published_snapshot_seq: int | None = None,
) -> None:
    """写入或更新指定交易日指定波段单个数据源的就绪、缺口与待发布状态（P0-01 持久化未发布范围）。

    pending_publish 语义：
    - 当 status 属于 READY / LEGALLY_EMPTY 时：
      * 若显式绑定 published_snapshot_seq 且未强制 pending_publish=True，则 pending_publish=False；
      * 若未绑定 published_snapshot_seq 且未显式指定 pending_publish，默认置 pending_publish=True
        （表示原层已落地但尚未随新快照原子切换核销），并清空旧 published_snapshot_seq；
    - 当 status 不属于 READY / LEGALLY_EMPTY（如 FAILED/WAIT_SOURCE_READY/TRUNCATED/PENDING）时，
      强制 pending_publish=False（改由缺口重采链负责补拉）。
    """
    is_raw_settled = status in ("READY", "LEGALLY_EMPTY")
    if is_raw_settled:
        if pending_publish is not None:
            eff_pending = bool(pending_publish)
        else:
            eff_pending = published_snapshot_seq is None
        eff_pub_seq = None if eff_pending else published_snapshot_seq
    else:
        eff_pending = False
        eff_pub_seq = None

    sql = (
        "INSERT INTO stock.wave_source_status "
        "(trade_date, wave_code, source_name, status, expected_count, actual_count, "
        "missing_summary, next_probe_at, observed_at, pending_publish, published_snapshot_seq, updated_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s::timestamptz, NOW()), %s, %s, NOW()) "
        "ON CONFLICT (trade_date, wave_code, source_name) DO UPDATE SET "
        "status = EXCLUDED.status, expected_count = EXCLUDED.expected_count, "
        "actual_count = EXCLUDED.actual_count, missing_summary = EXCLUDED.missing_summary, "
        "next_probe_at = EXCLUDED.next_probe_at, observed_at = EXCLUDED.observed_at, "
        "pending_publish = EXCLUDED.pending_publish, "
        "published_snapshot_seq = CASE "
        "  WHEN EXCLUDED.pending_publish = TRUE THEN NULL "
        "  ELSE COALESCE(EXCLUDED.published_snapshot_seq, stock.wave_source_status.published_snapshot_seq) "
        "END, "
        "updated_at = NOW()"
    )
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                trade_date,
                wave_code,
                source_name,
                status,
                expected_count,
                actual_count,
                missing_summary,
                next_probe_at,
                observed_at,
                eff_pending,
                eff_pub_seq,
            ),
        )


def list_pending_publish_wave_sources(
    conn: psycopg.Connection[Any],
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    wave_codes: tuple[str, ...] | list[str] | None = None,
) -> list[dict[str, Any]]:
    """查询原始层已落地（READY/LEGALLY_EMPTY）但派生快照尚未切换核销的待发布逐源范围（P0-01）。"""
    clauses = [
        "pending_publish = TRUE",
        "status IN ('READY', 'LEGALLY_EMPTY')",
    ]
    params: list[Any] = []
    if start_date is not None:
        clauses.append("trade_date >= %s")
        params.append(start_date)
    if end_date is not None:
        clauses.append("trade_date <= %s")
        params.append(end_date)
    if wave_codes:
        clauses.append("wave_code = ANY(%s)")
        params.append(list(wave_codes))
    sql = (
        "SELECT trade_date, wave_code, source_name, status, expected_count, actual_count, "
        "missing_summary, published_snapshot_seq FROM stock.wave_source_status "
        f"WHERE {' AND '.join(clauses)} ORDER BY trade_date ASC, wave_code ASC, source_name ASC"
    )
    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        return [
            {
                "trade_date": row[0],
                "wave_code": str(row[1]),
                "source_name": str(row[2]),
                "status": str(row[3]),
                "expected_count": int(row[4]),
                "actual_count": int(row[5]),
                "missing_summary": row[6],
                "published_snapshot_seq": int(row[7]) if row[7] is not None else None,
            }
            for row in cur.fetchall()
        ]


def mark_wave_sources_published(
    conn: psycopg.Connection[Any],
    *,
    snapshot_seq: int,
    published_keys: list[tuple[date, str, str]]
    | set[tuple[date, str, str]]
    | None = None,
    end_date: date | None = None,
    wave_codes: tuple[str, ...] | list[str] | None = None,
) -> int:
    """在活跃快照切换同事务内绑定 published_snapshot_seq 并原子核销待重算范围（P0-01）。"""
    if int(snapshot_seq) < 0:
        raise ValueError("snapshot_seq 必须为非负整数")
    if published_keys is not None:
        unique_keys = sorted(set(published_keys))
        if not unique_keys:
            return 0
        updated = 0
        with conn.cursor() as cur:
            for td_k, wc_k, sn_k in unique_keys:
                cur.execute(
                    """
                    UPDATE stock.wave_source_status
                    SET pending_publish = FALSE,
                        published_snapshot_seq = %s,
                        updated_at = NOW()
                    WHERE trade_date = %s
                      AND wave_code = %s
                      AND source_name = %s
                      AND status IN ('READY', 'LEGALLY_EMPTY')
                    """,
                    (int(snapshot_seq), td_k, wc_k, sn_k),
                )
                updated += int(cur.rowcount or 0)
        return updated

    clauses = [
        "pending_publish = TRUE",
        "status IN ('READY', 'LEGALLY_EMPTY')",
    ]
    params: list[Any] = [int(snapshot_seq)]
    if end_date is not None:
        clauses.append("trade_date <= %s")
        params.append(end_date)
    if wave_codes:
        clauses.append("wave_code = ANY(%s)")
        params.append(list(wave_codes))
    sql = (
        "UPDATE stock.wave_source_status "
        "SET pending_publish = FALSE, published_snapshot_seq = %s, updated_at = NOW() "
        f"WHERE {' AND '.join(clauses)}"
    )
    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        return int(cur.rowcount or 0)


def list_missing_wave_sources(
    conn: psycopg.Connection[Any],
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    wave_codes: tuple[str, ...] | list[str] | None = None,
) -> list[dict[str, Any]]:
    """查询指定日期范围内尚未就绪（需补拉或重试）的逐源缺口记录。"""
    clauses = ["status IN ('PENDING', 'WAIT_SOURCE_READY', 'FAILED', 'TRUNCATED')"]
    params: list[Any] = []
    if start_date is not None:
        clauses.append("trade_date >= %s")
        params.append(start_date)
    if end_date is not None:
        clauses.append("trade_date <= %s")
        params.append(end_date)
    if wave_codes:
        clauses.append("wave_code = ANY(%s)")
        params.append(list(wave_codes))
    sql = (
        "SELECT trade_date, wave_code, source_name, status, expected_count, actual_count, "
        "missing_summary, next_probe_at FROM stock.wave_source_status "
        f"WHERE {' AND '.join(clauses)} ORDER BY trade_date ASC, wave_code ASC, source_name ASC"
    )
    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        return [
            {
                "trade_date": row[0],
                "wave_code": str(row[1]),
                "source_name": str(row[2]),
                "status": str(row[3]),
                "expected_count": int(row[4]),
                "actual_count": int(row[5]),
                "missing_summary": row[6],
                "next_probe_at": row[7],
            }
            for row in cur.fetchall()
        ]


def acquire_snapshot_lease(
    conn: psycopg.Connection[Any],
    *,
    snapshot_dir: str,
    ttl_seconds: int = 60,
    lease_token: uuid.UUID | None = None,
) -> SnapshotLease:
    """为当前读会话登记唯一 UUID 快照读租约。"""
    if type(ttl_seconds) is not int or ttl_seconds <= 0:
        raise ValueError("ttl_seconds 必须为正整数")
    token, pid, host = lease_token or uuid.uuid4(), os.getpid(), socket.gethostname()
    sql = (
        "INSERT INTO stock.snapshot_leases (snapshot_dir, lease_token, holder_pid, host, acquired_at, expires_at) "
        "VALUES (%s, %s, %s, %s, NOW(), NOW() + (%s * INTERVAL '1 second')) RETURNING expires_at"
    )
    with conn.cursor() as cur:
        cur.execute(sql, (snapshot_dir, token, pid, host, ttl_seconds))
        row = cur.fetchone()
    return SnapshotLease(snapshot_dir, token, pid, host, row[0])


def renew_snapshot_lease(
    conn: psycopg.Connection[Any],
    *,
    snapshot_dir: str,
    lease_token: uuid.UUID,
    ttl_seconds: int = 60,
) -> bool:
    """仅对未过期租约续期，已过期租约禁止复活并返回 False。"""
    if type(ttl_seconds) is not int or ttl_seconds <= 0:
        raise ValueError("ttl_seconds 必须为正整数")
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE stock.snapshot_leases SET expires_at = NOW() + (%s * INTERVAL '1 second') "
            "WHERE snapshot_dir = %s AND lease_token = %s AND expires_at > NOW()",
            (ttl_seconds, snapshot_dir, lease_token),
        )
        return cur.rowcount > 0


def release_snapshot_lease(
    conn: psycopg.Connection[Any], *, snapshot_dir: str, lease_token: uuid.UUID
) -> bool:
    """主动释放指定 UUID 的快照读租约（不按 PID 误删其他会话租约）。"""
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM stock.snapshot_leases WHERE snapshot_dir = %s AND lease_token = %s",
            (snapshot_dir, lease_token),
        )
        return cur.rowcount > 0


def list_active_leased_snapshots(conn: psycopg.Connection[Any]) -> set[str]:
    """返回当前存在未过期 PG 读租约的全部快照目录名集合。"""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT snapshot_dir FROM stock.snapshot_leases WHERE expires_at > NOW()"
        )
        return {str(row[0]) for row in cur.fetchall()}


def cleanup_expired_leases(conn: psycopg.Connection[Any]) -> int:
    """清理已过期的历史快照读租约行。"""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM stock.snapshot_leases WHERE expires_at <= NOW()")
        return int(cur.rowcount)


def create_job_run(
    conn: psycopg.Connection[Any],
    *,
    job_kind: str,
    wave_code: str | None = None,
    target_trade_date: date | None = None,
    summary_text: str | None = None,
    schema_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION,
    coverage_start_date: date | None = None,
    coverage_end_date: date | None = None,
) -> int:
    """创建一条 RUNNING 状态的任务运行审计记录并返回 job_run_id（显式绑定物理契约版本）。"""
    sql = (
        "INSERT INTO stock.job_runs "
        "(job_kind, wave_code, target_trade_date, status, summary_text, "
        "schema_contract_version, gate_verified, coverage_start_date, coverage_end_date) "
        "VALUES (%s, %s, %s, 'RUNNING', %s, %s, FALSE, %s, %s) RETURNING job_run_id"
    )
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                job_kind,
                wave_code,
                target_trade_date,
                summary_text,
                str(schema_contract_version),
                coverage_start_date,
                coverage_end_date,
            ),
        )
        row = cur.fetchone()
    return int(row[0])


def mark_job_run_verifying_gate(
    conn: psycopg.Connection[Any],
    *,
    job_run_id: int,
    snapshot_seq_after: int | None = None,
    summary_text: str | None = None,
    coverage_start_date: date | None = None,
    coverage_end_date: date | None = None,
) -> None:
    """将运行中任务推进至 VERIFYING_GATE 中间态（严禁在 6 项门禁全过前提前写 SUCCESS）。"""
    sql = (
        "UPDATE stock.job_runs SET "
        "status = 'VERIFYING_GATE', "
        "snapshot_seq_after = COALESCE(%s, snapshot_seq_after), "
        "summary_text = COALESCE(%s, summary_text), "
        "coverage_start_date = COALESCE(%s, coverage_start_date), "
        "coverage_end_date = COALESCE(%s, coverage_end_date) "
        "WHERE job_run_id = %s AND status = 'RUNNING'"
    )
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                snapshot_seq_after,
                summary_text,
                coverage_start_date,
                coverage_end_date,
                int(job_run_id),
            ),
        )
        if cur.rowcount != 1:
            raise RuntimeError(
                f"INVALID_JOB_STATE_TRANSITION: job_run_id={job_run_id} 非 RUNNING 状态，禁止静默迁移至 VERIFYING_GATE"
            )


def finish_job_run(
    conn: psycopg.Connection[Any],
    *,
    job_run_id: int,
    status: str,
    elapsed_ms: int,
    snapshot_seq_after: int | None = None,
    summary_text: str | None = None,
    error_code: str | None = None,
    error_message: str | None = None,
    gate_verified: bool | None = None,
    schema_contract_version: str | None = None,
    coverage_start_date: date | None = None,
    coverage_end_date: date | None = None,
) -> None:
    """完结指定任务运行审计记录（原子写入终态、门禁认证与契约版本）。"""
    eff_gate = bool(gate_verified) if gate_verified is not None else False
    # R3-P1-17：原子状态守卫，仅允许从 RUNNING / VERIFYING_GATE 迁入终态，防止僵尸线程覆写已被回收的 FAILED 任务
    sql = (
        "UPDATE stock.job_runs SET "
        "status = %s, finished_at = NOW(), elapsed_ms = %s, "
        "snapshot_seq_after = %s, summary_text = %s, error_code = %s, error_message = %s, "
        "gate_verified = %s, "
        "schema_contract_version = COALESCE(%s, schema_contract_version), "
        "coverage_start_date = COALESCE(%s, coverage_start_date), "
        "coverage_end_date = COALESCE(%s, coverage_end_date) "
        "WHERE job_run_id = %s AND status IN ('RUNNING', 'VERIFYING_GATE') "
        "RETURNING job_run_id"
    )
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                status,
                max(0, int(elapsed_ms)),
                snapshot_seq_after,
                summary_text,
                error_code,
                error_message,
                eff_gate,
                schema_contract_version,
                coverage_start_date,
                coverage_end_date,
                int(job_run_id),
            ),
        )
        updated = cur.fetchone()
    if updated is None:
        raise RuntimeError(
            f"任务状态冲突：job_run_id={job_run_id} 不处于 RUNNING/VERIFYING_GATE，拒绝覆写为 {status}"
        )


def list_job_runs(
    conn: psycopg.Connection[Any], *, limit: int = 30
) -> list[dict[str, Any]]:
    """按开始时间倒序返回最近的任务运行记录。"""
    sql = (
        "SELECT job_run_id, job_kind, wave_code, target_trade_date, status, "
        "started_at, finished_at, elapsed_ms, snapshot_seq_after, summary_text, "
        "error_code, error_message, schema_contract_version, gate_verified, "
        "coverage_start_date, coverage_end_date "
        "FROM stock.job_runs ORDER BY started_at DESC, job_run_id DESC LIMIT %s"
    )
    with conn.cursor() as cur:
        cur.execute(sql, (max(1, min(200, int(limit))),))
        return [
            {
                "job_run_id": int(r[0]),
                "job_kind": str(r[1]),
                "wave_code": str(r[2]) if r[2] is not None else None,
                "target_trade_date": r[3].isoformat() if r[3] is not None else None,
                "status": str(r[4]),
                "started_at": r[5].isoformat() if r[5] is not None else None,
                "finished_at": r[6].isoformat() if r[6] is not None else None,
                "elapsed_ms": int(r[7]) if r[7] is not None else None,
                "snapshot_seq_after": int(r[8]) if r[8] is not None else None,
                "summary_text": r[9],
                "error_code": r[10],
                "error_message": r[11],
                "schema_contract_version": str(r[12]) if r[12] is not None else None,
                "gate_verified": bool(r[13]),
                "coverage_start_date": r[14].isoformat() if r[14] is not None else None,
                "coverage_end_date": r[15].isoformat() if r[15] is not None else None,
            }
            for r in cur.fetchall()
        ]


def list_wave_watermarks_for_date(
    conn: psycopg.Connection[Any], *, trade_date: date
) -> list[dict[str, Any]]:
    """查询指定交易日的波段就绪水印明细。"""
    sql = (
        "SELECT wave_code, status, row_count, w4_coverage_ratio, elapsed_ms, "
        "detail_note, completed_at, updated_at "
        "FROM stock.wave_watermark WHERE trade_date = %s ORDER BY wave_code ASC"
    )
    with conn.cursor() as cur:
        cur.execute(sql, (trade_date,))
        return [
            {
                "wave_code": str(r[0]),
                "status": str(r[1]),
                "row_count": int(r[2]),
                "w4_coverage_ratio": float(r[3]) if r[3] is not None else None,
                "elapsed_ms": int(r[4]),
                "detail_note": r[5],
                "completed_at": r[6].isoformat() if r[6] is not None else None,
                "updated_at": r[7].isoformat() if r[7] is not None else None,
            }
            for r in cur.fetchall()
        ]


def list_wave_source_statuses_for_date(
    conn: psycopg.Connection[Any], *, trade_date: date
) -> list[dict[str, Any]]:
    """查询指定交易日的逐源就绪与缺口状态明细。"""
    sql = (
        "SELECT wave_code, source_name, status, expected_count, actual_count, "
        "missing_summary, next_probe_at, observed_at "
        "FROM stock.wave_source_status WHERE trade_date = %s "
        "ORDER BY wave_code ASC, source_name ASC"
    )
    with conn.cursor() as cur:
        cur.execute(sql, (trade_date,))
        return [
            {
                "wave_code": str(r[0]),
                "source_name": str(r[1]),
                "status": str(r[2]),
                "expected_count": int(r[3]),
                "actual_count": int(r[4]),
                "missing_summary": r[5],
                "next_probe_at": r[6].isoformat() if r[6] is not None else None,
                "observed_at": r[7].isoformat() if r[7] is not None else None,
            }
            for r in cur.fetchall()
        ]


def record_watch_pool_pending_repair(
    conn: psycopg.Connection[Any],
    *,
    start_date: date,
    end_date: date,
    reason: str,
    source_job_run_id: int | None = None,
    snapshot_seq: int | None = None,
) -> int:
    """持久化历史补缺触发的观察池待纠错区间（仅当存在落入区间或受影响的观察池记录时记数并入队）。"""
    if end_date < start_date:
        raise ValueError("待纠错区间 end_date 不能早于 start_date")
    reason_clean = str(reason or "").strip() or "历史单源补缺波及观察池历史日轨"
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(DISTINCT wp.watch_id)
            FROM stock.watch_pool wp
            WHERE wp.watch_status IN ('ACTIVE', 'EXITED')
              AND wp.entry_date <= %s
              AND (wp.exit_date IS NULL OR wp.exit_date >= %s)
              AND EXISTS (
                  SELECT 1 FROM stock.watch_daily_track t
                  WHERE t.watch_id = wp.watch_id
                    AND t.trade_date BETWEEN %s AND %s
              )
            """,
            (end_date, start_date, start_date, end_date),
        )
        affected_cnt = int(cur.fetchone()[0] or 0)
        cur.execute(
            """
            INSERT INTO stock.watch_pool_repair_queue (
                start_date, end_date, source_job_run_id, snapshot_seq,
                affected_watch_count, reason, status
            ) VALUES (%s, %s, %s, %s, %s, %s, 'PENDING')
            RETURNING repair_id
            """,
            (
                start_date,
                end_date,
                source_job_run_id,
                snapshot_seq,
                affected_cnt,
                reason_clean,
            ),
        )
        return int(cur.fetchone()[0])


def list_pending_watch_pool_repairs(
    conn: psycopg.Connection[Any], *, limit: int = 50
) -> list[dict[str, Any]]:
    """查询尚未处理的观察池历史待纠错区间队列。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT repair_id, start_date, end_date, source_job_run_id, snapshot_seq,
                   affected_watch_count, reason, status, created_at
            FROM stock.watch_pool_repair_queue
            WHERE status = 'PENDING'
            ORDER BY start_date ASC, repair_id ASC
            LIMIT %s
            """,
            (max(1, min(200, int(limit))),),
        )
        return [
            {
                "repair_id": int(r[0]),
                "start_date": r[1].isoformat() if isinstance(r[1], date) else str(r[1]),
                "end_date": r[2].isoformat() if isinstance(r[2], date) else str(r[2]),
                "source_job_run_id": int(r[3]) if r[3] is not None else None,
                "snapshot_seq": int(r[4]) if r[4] is not None else None,
                "affected_watch_count": int(r[5]),
                "reason": str(r[6]),
                "status": str(r[7]),
                "created_at": r[8].isoformat() if r[8] is not None else None,
            }
            for r in cur.fetchall()
        ]


def resolve_watch_pool_pending_repairs(
    conn: psycopg.Connection[Any],
    *,
    resolved_reason: str,
    start_date: date | None = None,
    end_date: date | None = None,
) -> int:
    """将覆盖范围内的 PENDING 历史观察池待纠错队列记录标记为 RESOLVED。"""
    reason_clean = str(resolved_reason or "").strip()
    if not reason_clean:
        raise ValueError("标记待纠错队列完成必须提供非空 resolved_reason")
    with conn.cursor() as cur:
        if start_date is not None and end_date is not None:
            cur.execute(
                """
                UPDATE stock.watch_pool_repair_queue
                SET status = 'RESOLVED',
                    resolved_at = NOW(),
                    resolved_reason = %s
                WHERE status = 'PENDING'
                  AND start_date >= %s
                  AND end_date <= %s
                """,
                (reason_clean, start_date, end_date),
            )
        elif start_date is not None:
            cur.execute(
                """
                UPDATE stock.watch_pool_repair_queue
                SET status = 'RESOLVED',
                    resolved_at = NOW(),
                    resolved_reason = %s
                WHERE status = 'PENDING'
                  AND start_date >= %s
                """,
                (reason_clean, start_date),
            )
        elif end_date is not None:
            cur.execute(
                """
                UPDATE stock.watch_pool_repair_queue
                SET status = 'RESOLVED',
                    resolved_at = NOW(),
                    resolved_reason = %s
                WHERE status = 'PENDING'
                  AND end_date <= %s
                """,
                (reason_clean, end_date),
            )
        else:
            cur.execute(
                """
                UPDATE stock.watch_pool_repair_queue
                SET status = 'RESOLVED',
                    resolved_at = NOW(),
                    resolved_reason = %s
                WHERE status = 'PENDING'
                """,
                (reason_clean,),
            )
        return int(cur.rowcount or 0)


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Stock A Tushare Pro V2 独立新库迁移、校验与受控维护 CLI"
    )
    parser.add_argument(
        "--apply-migration",
        action="store_true",
        help="应用 migrations_v2/*.sql 并独立读回校验",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="仅只读核验全部表结构与 100%% 中文注释",
    )
    parser.add_argument(
        "--repair-watch-pool",
        action="store_true",
        help="执行受控历史观察池日轨纠错（必须配合 --reason，可选 --start-date/--end-date/--as-of-date/--watch-ids）",
    )
    parser.add_argument(
        "--reason", type=str, default="", help="受控纠错审计原因（非空）"
    )
    parser.add_argument(
        "--as-of-date",
        type=str,
        default=None,
        help="纠错截止交易日 YYYY-MM-DD（默认活跃快照最新交易日）",
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default=None,
        help="历史纠错起始日期 YYYY-MM-DD（可选）",
    )
    parser.add_argument(
        "--end-date", type=str, default=None, help="历史纠错结束日期 YYYY-MM-DD（可选）"
    )
    parser.add_argument(
        "--watch-ids",
        type=str,
        default=None,
        help="指定纠错的观察记录 ID 逗号分隔列表（可选，如 1,2,3）",
    )
    parser.add_argument(
        "--exclude-exited",
        action="store_true",
        help="仅纠错 ACTIVE 观察记录，跳过 EXITED 记录",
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
    if args.repair_watch_pool:
        if not str(args.reason or "").strip():
            parser.error("--repair-watch-pool 必须提供非空 --reason 审计原因")
        from stock_a.pro_v2.api.queries.watch_pool_queries import (
            repair_watch_pool_history_tracks,
        )
        from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader

        cfg = load_pro_v2_config(ensure_lake_dirs=False, validate_volume=False)
        parsed_start = date.fromisoformat(args.start_date) if args.start_date else None
        parsed_end = date.fromisoformat(args.end_date) if args.end_date else None
        parsed_as_of = date.fromisoformat(args.as_of_date) if args.as_of_date else None
        parsed_ids = (
            [int(x.strip()) for x in args.watch_ids.split(",") if x.strip()]
            if args.watch_ids
            else None
        )
        reader = DuckDBReader(config=cfg)
        try:
            with connect_v2(config=cfg, read_only=False) as conn:
                active = get_active_snapshot(conn)
                eff_as_of = parsed_as_of or (
                    active.latest_trade_date if active is not None else None
                )
                if eff_as_of is None:
                    raise ProV2DatabaseError(
                        "LAKE_UNINITIALIZED",
                        "未指定 --as-of-date 且当前活跃快照无最新交易日，无法执行观察池纠错",
                    )
                res = repair_watch_pool_history_tracks(
                    conn,
                    reader=reader,
                    as_of_date=eff_as_of,
                    authorized_reason=str(args.reason).strip(),
                    watch_ids=parsed_ids,
                    start_date=parsed_start,
                    end_date=parsed_end,
                    include_exited=not bool(args.exclude_exited),
                )
                conn.commit()
        finally:
            reader.close_all()
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(_main())
