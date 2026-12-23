"""进程唯一纯内存 DuckDB 游标池、PG 跨进程快照读租约、动态 T 日 QFQ 缩放与周/月 K 线实时聚合。"""

from __future__ import annotations

import math
import os
import shutil
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import psycopg
from psycopg.pq import TransactionStatus

from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.lake.snapshot_manager import YEAR_PARTITIONED_SNAPSHOT_TABLES
from stock_a.pro_v2.scheduler.pg_state import (
    SnapshotLease,
    acquire_snapshot_lease,
    connect_v2,
    get_active_snapshot,
    release_snapshot_lease,
    renew_snapshot_lease,
)


class LakeUninitializedError(RuntimeError):
    """数据湖冷启动尚无活跃快照（供路由层返回 200 LAKE_UNINITIALIZED 而非 500）。"""


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _clean_float(value: Any) -> float | None:
    if value is None:
        return None
    fval = float(value)
    if math.isnan(fval) or math.isinf(fval):
        return None
    return fval


def _escape_sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


@dataclass
class LeasedSnapshotCursor:
    """绑定单一不可变快照与 PG 读租约的 DuckDB 只读游标句柄。"""

    cursor: duckdb.DuckDBPyConnection
    snapshot_dir: str
    snapshot_root: Path
    snapshot_seq: int
    latest_trade_date: date | None
    lease: SnapshotLease
    _renew_fn: Any

    def table_glob(self, table_name: str) -> str:
        """返回快照内指定表的安全只读 Parquet 路径表达式（物理绝缘 raw/）。"""
        if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
            p = self.snapshot_root / table_name / "year=*" / "part.parquet"
        else:
            p = self.snapshot_root / f"{table_name}.parquet"
        return _escape_sql_path(p)

    def read_parquet_sql(self, table_name: str) -> str:
        """构造 DuckDB read_parquet(...) 只读 SQL 片段。"""
        glob_str = self.table_glob(table_name)
        if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
            return f"read_parquet('{glob_str}', hive_partitioning=false, union_by_name=true)"
        return f"read_parquet('{glob_str}')"

    def renew(self) -> bool:
        """为长查询续期 60s PG 读租约。"""
        return bool(self._renew_fn())


class DuckDBReader:
    """进程级唯一纯内存 DuckDB 实例 + 并发只读游标池（零持久化库文件，共享单一 Buffer Pool）。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        dsn: str | None = None,
    ) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        self.dsn = dsn
        self._lock = threading.Lock()
        self._pg_lock = threading.Lock()
        self._pg_conn: psycopg.Connection[Any] | None = None
        self._main_con: duckdb.DuckDBPyConnection | None = None
        self._spill_root: Path = self.config.duckdb_spill_root
        self._spill_dir = self._spill_root / str(os.getpid())
        self._active_leases: dict[str, SnapshotLease] = {}
        self._closed = False
        self._cleanup_orphan_spill_dirs()

    def _cleanup_orphan_spill_dirs(self) -> int:
        """启动时清理超时 (>24h) 且 PID 已不存在的孤儿 duckdb_spill 目录。"""
        root = self._spill_root
        if not root.is_dir():
            return 0
        removed = 0
        now_ts = time.time()
        current_pid = os.getpid()
        for entry in list(root.iterdir()):
            if not entry.is_dir() or not entry.name.isdigit():
                continue
            pid_val = int(entry.name)
            if pid_val == current_pid:
                continue
            try:
                age_sec = now_ts - entry.stat().st_mtime
            except OSError:
                continue
            if age_sec > 86400 and not _is_pid_alive(pid_val):
                try:
                    shutil.rmtree(entry)
                    removed += 1
                except OSError:
                    pass
        return removed

    def _ensure_main_con(self) -> duckdb.DuckDBPyConnection:
        with self._lock:
            if self._closed:
                raise RuntimeError("DuckDBReader 已关闭，禁止继续派生游标")
            if self._main_con is None:
                self._spill_dir.mkdir(parents=True, exist_ok=True)
                con = duckdb.connect(":memory:")
                con.execute(f"PRAGMA threads={int(self.config.duckdb.threads)}")
                mem_limit = self.config.duckdb.memory_limit.replace("'", "")
                con.execute(f"SET memory_limit='{mem_limit}'")
                con.execute(f"SET temp_directory='{_escape_sql_path(self._spill_dir)}'")
                self._main_con = con
            return self._main_con

    def _ensure_pg_conn(self) -> psycopg.Connection[Any]:
        """复用轻量级 PG 控制连接执行租约登记/续约/释放，消除每请求百毫秒级 TCP 握手开销。"""
        if self._closed:
            raise RuntimeError("DuckDBReader 已关闭，禁止重建 PG 连接")
        if self._pg_conn is not None and not self._pg_conn.closed:
            return self._pg_conn
        self._pg_conn = connect_v2(config=self.config, dsn=self.dsn, read_only=False)
        return self._pg_conn

    def _run_pg_op(self, fn: Any) -> Any:
        with self._pg_lock:
            for attempt in range(2):
                conn = self._ensure_pg_conn()
                try:
                    return fn(conn)
                except psycopg.Error:
                    with suppress(psycopg.Error):
                        conn.close()
                    self._pg_conn = None
                    if attempt == 1:
                        raise
                except Exception:
                    if (
                        not conn.closed
                        and conn.info.transaction_status != TransactionStatus.IDLE
                    ):
                        with suppress(psycopg.Error):
                            conn.rollback()
                    raise

    def close_all(self) -> None:
        """停机释放全部残留 PG 读租约、关闭唯一纯内存实例并清理本进程 <pid> spill 目录。"""
        with self._lock:
            self._closed = True
            pending_leases = list(self._active_leases.values())
            self._active_leases.clear()
            con = self._main_con
            self._main_con = None

        with self._pg_lock:
            if pending_leases:
                with suppress(psycopg.Error):
                    pg_conn = (
                        self._pg_conn
                        if (self._pg_conn is not None and not self._pg_conn.closed)
                        else connect_v2(
                            config=self.config, dsn=self.dsn, read_only=False
                        )
                    )
                    try:
                        for lease in pending_leases:
                            release_snapshot_lease(
                                pg_conn,
                                snapshot_dir=lease.snapshot_dir,
                                lease_token=lease.lease_token,
                            )
                        pg_conn.commit()
                    finally:
                        if pg_conn is not self._pg_conn:
                            with suppress(psycopg.Error):
                                pg_conn.close()
            if self._pg_conn is not None:
                with suppress(psycopg.Error):
                    self._pg_conn.close()
                self._pg_conn = None

        if con is not None:
            with suppress(duckdb.Error):
                con.close()

        if self._spill_dir.exists():
            shutil.rmtree(self._spill_dir, ignore_errors=True)

    @contextmanager
    def leased_cursor(self) -> Iterator[LeasedSnapshotCursor]:
        """锁定当前活跃快照并向 PG 登记唯一 UUID 读租约（登记后二次复核目录可读性），派生只读游标。"""
        main_con = self._ensure_main_con()
        ttl = self.config.duckdb.lease_ttl_seconds

        def _acquire_and_verify(
            pg_conn: psycopg.Connection[Any],
        ) -> tuple[Any, SnapshotLease]:
            for _ in range(2):
                act = get_active_snapshot(pg_conn)
                if act is None:
                    raise LakeUninitializedError("数据湖尚未发布任何不可变快照")
                ls = acquire_snapshot_lease(
                    pg_conn,
                    snapshot_dir=act.active_snapshot_dir,
                    ttl_seconds=ttl,
                )
                pg_conn.commit()
                # 二次复核：确保租约登记后快照目录真实存在且未被并发 GC 移走
                snap_root = self.config.snapshots_root / act.active_snapshot_dir
                if snap_root.is_dir():
                    return act, ls
                release_snapshot_lease(
                    pg_conn,
                    snapshot_dir=ls.snapshot_dir,
                    lease_token=ls.lease_token,
                )
                pg_conn.commit()
            raise LakeUninitializedError(
                f"当前活跃快照目录不可读或已被回收：{act.active_snapshot_dir}"
            )

        active, lease = self._run_pg_op(_acquire_and_verify)

        lease_key = str(lease.lease_token)
        with self._lock:
            self._active_leases[lease_key] = lease

        def _renew() -> bool:
            def _do_renew(c: psycopg.Connection[Any]) -> bool:
                ok = renew_snapshot_lease(
                    c,
                    snapshot_dir=lease.snapshot_dir,
                    lease_token=lease.lease_token,
                    ttl_seconds=ttl,
                )
                c.commit()
                return ok

            return bool(self._run_pg_op(_do_renew))

        cur = main_con.cursor()
        snapshot_root = self.config.snapshots_root / active.active_snapshot_dir
        try:
            yield LeasedSnapshotCursor(
                cursor=cur,
                snapshot_dir=active.active_snapshot_dir,
                snapshot_root=snapshot_root,
                snapshot_seq=active.snapshot_seq,
                latest_trade_date=active.latest_trade_date,
                lease=lease,
                _renew_fn=_renew,
            )
        finally:
            with suppress(duckdb.Error):
                cur.close()
            with self._lock:
                self._active_leases.pop(lease_key, None)
            if not self._closed:
                with suppress(psycopg.Error, RuntimeError):

                    def _release_one(c: psycopg.Connection[Any]) -> None:
                        release_snapshot_lease(
                            c,
                            snapshot_dir=lease.snapshot_dir,
                            lease_token=lease.lease_token,
                        )
                        c.commit()

                    self._run_pg_op(_release_one)

    def get_kline(
        self,
        ts_code: str,
        *,
        as_of_date: date,
        coord: str = "QFQ",
        period: str = "daily",
        limit: int | None = None,
    ) -> dict[str, Any]:
        """查询单股 <= as_of_date 的日/周/月 K 线，支持动态 T 日 QFQ 缩放与后端周/月 MA5/10/20/60。"""
        code = normalize_ts_code(ts_code)
        coord_norm = coord.strip().upper()
        period_norm = period.strip().lower()
        if coord_norm not in {"QFQ", "RAW", "HFQ"}:
            raise ValueError(f"不支持的价格坐标：{coord}")
        if period_norm not in {"daily", "weekly", "monthly"}:
            raise ValueError(f"不支持的 K 线周期：{period}")

        with self.leased_cursor() as leased:
            price_src = leased.read_parquet_sql("price_features_by_sym")
            cal_src = leased.read_parquet_sql("dims/trade_cal")

            if period_norm == "daily":
                bars, anchor_adj_factor, status = self._query_daily_bars_single_scan(
                    leased.cursor,
                    price_src,
                    code=code,
                    as_of_date=as_of_date,
                    coord=coord_norm,
                    limit=limit,
                )
            else:
                bars, anchor_adj_factor, status = self._query_period_bars_single_scan(
                    leased.cursor,
                    price_src,
                    cal_src,
                    code=code,
                    as_of_date=as_of_date,
                    coord=coord_norm,
                    period=period_norm,
                    limit=limit,
                )

            scale_factor = (
                (1.0 / anchor_adj_factor)
                if (coord_norm == "QFQ" and anchor_adj_factor and anchor_adj_factor > 0)
                else None
            )
            return {
                "ok": True,
                "status": status,
                "ts_code": code,
                "as_of_date": as_of_date.isoformat(),
                "coord": coord_norm,
                "period": period_norm,
                "anchor_adj_factor": anchor_adj_factor,
                "scale_factor": scale_factor,
                "snapshot_seq": leased.snapshot_seq,
                "snapshot_dir": leased.snapshot_dir,
                "bars": bars,
            }

    @staticmethod
    def _query_daily_bars_single_scan(
        cur: duckdb.DuckDBPyConnection,
        price_src: str,
        *,
        code: str,
        as_of_date: date,
        coord: str,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], float | None, str]:
        if coord == "RAW":
            sql = f"""
                SELECT
                    trade_date,
                    bar_state,
                    raw_open, raw_high, raw_low, raw_close,
                    raw_vol, raw_amount,
                    CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE),
                    CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE),
                    CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE),
                    CAST(NULL AS DOUBLE) AS anchor_adj
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ?
                ORDER BY trade_date ASC
            """
            rows = cur.execute(sql, [code, as_of_date]).fetchall()
            anchor_adj = None
        elif coord == "HFQ":
            sql = f"""
                SELECT
                    trade_date,
                    bar_state,
                    hfq_open, hfq_high, hfq_low, hfq_close,
                    raw_vol, raw_amount,
                    hfq_ma5, hfq_ma10, hfq_ma20, hfq_ma60, hfq_ma120, hfq_ma250,
                    hfq_atr20, hfq_prior_high20,
                    CAST(NULL AS DOUBLE) AS anchor_adj
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ?
                ORDER BY trade_date ASC
            """
            rows = cur.execute(sql, [code, as_of_date]).fetchall()
            anchor_adj = None
        else:
            # 单次 Parquet 扫描同时确定 <= T 锚定复权因子与动态 QFQ 缩放（零 T+1 泄露）
            sql = f"""
                WITH base AS (
                    SELECT
                        trade_date, bar_state, adj_factor,
                        hfq_open, hfq_high, hfq_low, hfq_close,
                        raw_vol, raw_amount,
                        hfq_ma5, hfq_ma10, hfq_ma20, hfq_ma60, hfq_ma120, hfq_ma250,
                        hfq_atr20, hfq_prior_high20
                    FROM {price_src}
                    WHERE ts_code = ? AND trade_date <= ?
                ),
                anchor AS (
                    SELECT
                        CASE
                            WHEN MAX(CASE WHEN trade_date = ? THEN 1 ELSE 0 END) = 1 THEN
                                CASE
                                    WHEN MAX(CASE WHEN trade_date = ? THEN adj_factor END) > 0
                                    THEN MAX(CASE WHEN trade_date = ? THEN adj_factor END)
                                    ELSE NULL
                                END
                            ELSE ARG_MAX(adj_factor, trade_date)
                                FILTER (WHERE adj_factor IS NOT NULL AND adj_factor > 0)
                        END AS anchor_adj
                    FROM base
                )
                SELECT
                    b.trade_date,
                    b.bar_state,
                    b.hfq_open * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_high * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_low * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_close * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.raw_vol,
                    b.raw_amount,
                    b.hfq_ma5 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_ma10 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_ma20 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_ma60 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_ma120 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_ma250 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_atr20 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    b.hfq_prior_high20 * (1.0 / NULLIF(a.anchor_adj, 0.0)),
                    a.anchor_adj
                FROM base b
                CROSS JOIN anchor a
                ORDER BY b.trade_date ASC
            """
            rows = cur.execute(
                sql, [code, as_of_date, as_of_date, as_of_date, as_of_date]
            ).fetchall()
            if not rows:
                return [], None, "COORD_SCALE_UNAVAILABLE"
            anchor_adj = _clean_float(rows[0][16])
            if anchor_adj is None or anchor_adj <= 0.0:
                return [], None, "COORD_SCALE_UNAVAILABLE"

        if limit is not None and limit > 0 and len(rows) > limit:
            rows = rows[-limit:]
        bars = [
            {
                "trade_date": r[0].isoformat() if isinstance(r[0], date) else str(r[0]),
                "bar_state": str(r[1]) if r[1] is not None else "UNKNOWN",
                "open": _clean_float(r[2]),
                "high": _clean_float(r[3]),
                "low": _clean_float(r[4]),
                "close": _clean_float(r[5]),
                "vol": _clean_float(r[6]),
                "amount": _clean_float(r[7]),
                "ma5": _clean_float(r[8]),
                "ma10": _clean_float(r[9]),
                "ma20": _clean_float(r[10]),
                "ma60": _clean_float(r[11]),
                "ma120": _clean_float(r[12]),
                "ma250": _clean_float(r[13]),
                "atr20": _clean_float(r[14]),
                "prior_high20": _clean_float(r[15]),
                "is_closed": True,
                "period_status": "CLOSED",
                "period_integrity": "COMPLETE"
                if (r[1] is not None and str(r[1]) != "DATA_MISSING")
                else "INCOMPLETE",
            }
            for r in rows
        ]
        return bars, anchor_adj, "OK"

    @staticmethod
    def _query_period_bars_single_scan(
        cur: duckdb.DuckDBPyConnection,
        price_src: str,
        cal_src: str,
        *,
        code: str,
        as_of_date: date,
        coord: str,
        period: str,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], float | None, str]:
        trunc_unit = "week" if period == "weekly" else "month"
        if coord == "RAW":
            o_col, h_col, l_col, c_col = "raw_open", "raw_high", "raw_low", "raw_close"
            ma_select = """
                CAST(NULL AS DOUBLE) AS ma5,
                CAST(NULL AS DOUBLE) AS ma10,
                CAST(NULL AS DOUBLE) AS ma20,
                CAST(NULL AS DOUBLE) AS ma60
            """
            scale_expr = "1.0"
        else:
            o_col, h_col, l_col, c_col = "hfq_open", "hfq_high", "hfq_low", "hfq_close"
            ma_select = """
                CASE WHEN COUNT(close_px) OVER w5 = 5 THEN AVG(close_px) OVER w5 END AS ma5,
                CASE WHEN COUNT(close_px) OVER w10 = 10 THEN AVG(close_px) OVER w10 END AS ma10,
                CASE WHEN COUNT(close_px) OVER w20 = 20 THEN AVG(close_px) OVER w20 END AS ma20,
                CASE WHEN COUNT(close_px) OVER w60 = 60 THEN AVG(close_px) OVER w60 END AS ma60
            """
            scale_expr = (
                "(1.0 / NULLIF(a.anchor_adj, 0.0))" if coord == "QFQ" else "1.0"
            )

        sql = f"""
            WITH raw_sym AS (
                SELECT
                    trade_date, bar_state, adj_factor,
                    {o_col} AS o_raw, {h_col} AS h_raw, {l_col} AS l_raw, {c_col} AS c_raw,
                    raw_vol, raw_amount
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ?
            ),
            anchor AS (
                SELECT
                    CASE
                        WHEN MAX(CASE WHEN trade_date = ? THEN 1 ELSE 0 END) = 1 THEN
                            CASE
                                WHEN MAX(CASE WHEN trade_date = ? THEN adj_factor END) > 0
                                THEN MAX(CASE WHEN trade_date = ? THEN adj_factor END)
                                ELSE NULL
                            END
                        ELSE ARG_MAX(adj_factor, trade_date)
                            FILTER (WHERE adj_factor IS NOT NULL AND adj_factor > 0)
                    END AS anchor_adj
                FROM raw_sym
            ),
            bucket_integrity AS (
                SELECT
                    date_trunc('{trunc_unit}', trade_date)::DATE AS bucket_date,
                    SUM(
                        CASE
                            WHEN bar_state IS NULL OR bar_state IN ('DATA_MISSING', 'UNKNOWN') THEN 1
                            ELSE 0
                        END
                    ) AS missing_cnt
                FROM raw_sym
                GROUP BY 1
            ),
            base AS (
                SELECT
                    date_trunc('{trunc_unit}', r.trade_date)::DATE AS bucket_date,
                    r.trade_date,
                    r.o_raw * ({scale_expr}) AS o_px,
                    r.h_raw * ({scale_expr}) AS h_px,
                    r.l_raw * ({scale_expr}) AS l_px,
                    r.c_raw * ({scale_expr}) AS c_px,
                    r.raw_vol,
                    r.raw_amount,
                    a.anchor_adj
                FROM raw_sym r
                CROSS JOIN anchor a
                WHERE r.bar_state = 'ACTUAL'
                  AND r.c_raw IS NOT NULL
            ),
            agg AS (
                SELECT
                    b.bucket_date,
                    MIN(b.trade_date) AS period_start,
                    MAX(b.trade_date) AS period_end,
                    ARG_MIN(b.o_px, b.trade_date) AS open_px,
                    MAX(b.h_px) AS high_px,
                    MIN(b.l_px) AS low_px,
                    ARG_MAX(b.c_px, b.trade_date) AS close_px,
                    SUM(b.raw_vol) AS vol,
                    SUM(b.raw_amount) AS amount,
                    MAX(b.anchor_adj) AS anchor_adj,
                    COALESCE(MAX(bi.missing_cnt), 0) AS missing_cnt
                FROM base b
                LEFT JOIN bucket_integrity bi ON b.bucket_date = bi.bucket_date
                GROUP BY b.bucket_date
            ),
            cal_span AS (
                SELECT MAX(trade_date) AS cal_max_date FROM {cal_src}
            ),
            cal_bounds AS (
                SELECT
                    date_trunc('{trunc_unit}', trade_date)::DATE AS bucket_date,
                    MAX(trade_date) AS cal_period_last_open
                FROM {cal_src}
                WHERE is_open = 1
                GROUP BY 1
            ),
            with_ma AS (
                SELECT
                    a.period_start,
                    a.period_end,
                    a.open_px,
                    a.high_px,
                    a.low_px,
                    a.close_px,
                    a.vol,
                    a.amount,
                    {ma_select},
                    CASE
                        WHEN c.cal_period_last_open IS NOT NULL
                             AND cs.cal_max_date >= (
                                 CASE
                                     WHEN '{trunc_unit}' = 'week'
                                     THEN (a.bucket_date + INTERVAL 6 DAY)::DATE
                                     ELSE (a.bucket_date + INTERVAL 1 MONTH - INTERVAL 1 DAY)::DATE
                                 END
                             )
                        THEN (c.cal_period_last_open <= ?)
                        ELSE FALSE
                    END AS is_closed,
                    CASE WHEN a.missing_cnt > 0 THEN 'INCOMPLETE' ELSE 'COMPLETE' END AS period_integrity,
                    a.anchor_adj
                FROM agg a
                LEFT JOIN cal_bounds c ON a.bucket_date = c.bucket_date
                CROSS JOIN cal_span cs
                WINDOW
                    w5 AS (ORDER BY a.period_end ROWS BETWEEN 4 PRECEDING AND CURRENT ROW),
                    w10 AS (ORDER BY a.period_end ROWS BETWEEN 9 PRECEDING AND CURRENT ROW),
                    w20 AS (ORDER BY a.period_end ROWS BETWEEN 19 PRECEDING AND CURRENT ROW),
                    w60 AS (ORDER BY a.period_end ROWS BETWEEN 59 PRECEDING AND CURRENT ROW)
            )
            SELECT
                period_start, period_end, open_px, high_px, low_px, close_px,
                vol, amount, ma5, ma10, ma20, ma60, is_closed, period_integrity, anchor_adj
            FROM with_ma
            ORDER BY period_end ASC
        """
        rows = cur.execute(
            sql,
            [
                code,
                as_of_date,
                as_of_date,
                as_of_date,
                as_of_date,
                as_of_date,
            ],
        ).fetchall()
        if coord == "QFQ":
            if not rows:
                return [], None, "COORD_SCALE_UNAVAILABLE"
            anchor_adj = _clean_float(rows[0][14])
            if anchor_adj is None or anchor_adj <= 0.0:
                return [], None, "COORD_SCALE_UNAVAILABLE"
        else:
            anchor_adj = None

        if limit is not None and limit > 0 and len(rows) > limit:
            rows = rows[-limit:]
        bars = [
            {
                "period_start": r[0].isoformat()
                if isinstance(r[0], date)
                else str(r[0]),
                "trade_date": r[1].isoformat() if isinstance(r[1], date) else str(r[1]),
                "open": _clean_float(r[2]),
                "high": _clean_float(r[3]),
                "low": _clean_float(r[4]),
                "close": _clean_float(r[5]),
                "vol": _clean_float(r[6]),
                "amount": _clean_float(r[7]),
                "ma5": _clean_float(r[8]),
                "ma10": _clean_float(r[9]),
                "ma20": _clean_float(r[10]),
                "ma60": _clean_float(r[11]),
                "is_closed": bool(r[12]),
                "period_status": "CLOSED" if r[12] else "UNFINISHED",
                "period_integrity": str(r[13]),
            }
            for r in rows
        ]
        return bars, anchor_adj, "OK"


__all__ = [
    "DuckDBReader",
    "LakeUninitializedError",
    "LeasedSnapshotCursor",
]
