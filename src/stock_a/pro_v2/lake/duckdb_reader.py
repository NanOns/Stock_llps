"""进程唯一纯内存 DuckDB 游标池、PG 跨进程快照读租约、动态 T 日 QFQ 缩放与周/月 K 线实时聚合。"""

from __future__ import annotations

import logging
import math
import os
import re
import shutil
import threading
import time
import uuid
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
from stock_a.pro_v2.lake.schemas import LEGACY_SCHEMA_CONTRACT_VERSION
from stock_a.pro_v2.lake.snapshot_manager import (
    YEAR_PARTITIONED_SNAPSHOT_TABLES,
    resolve_snapshot_contract_version,
)
from stock_a.pro_v2.scheduler.pg_state import (
    SnapshotLease,
    acquire_publish_lock_shared,
    acquire_snapshot_lease,
    connect_v2,
    get_active_snapshot,
    release_publish_lock_shared,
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
    schema_contract_version: str = LEGACY_SCHEMA_CONTRACT_VERSION
    dividend_verified_dates: frozenset[date] | None = None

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

    def has_table(self, table_name: str) -> bool:
        """检查快照内指定表是否存在至少一个物理 Parquet 文件（区分表未初始化与查询故障）。"""
        if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
            t_dir = self.snapshot_root / table_name
            return t_dir.is_dir() and any(t_dir.glob("year=*/part.parquet"))
        return (self.snapshot_root / f"{table_name}.parquet").is_file()

    def renew(self) -> bool:
        """为长查询续期 60s PG 读租约。"""
        return bool(self._renew_fn())


_RE_SPILL_DIR_NAME = re.compile(r"^(\d+)(?:_[0-9a-f]{8})?$")
_LOGGER = logging.getLogger(__name__)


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
        # 每实例分配独立 spill 子目录 (<pid>_<uuid8>)，防止同进程临时 Reader.close_all() 误删主 API spill 目录
        self._spill_dir = self._spill_root / f"{os.getpid()}_{uuid.uuid4().hex[:8]}"
        self._active_leases: dict[str, SnapshotLease] = {}
        self._pending_releases: set[str] = set()
        self._closed = False
        self._cleanup_orphan_spill_dirs()

    def _cleanup_orphan_spill_dirs(self) -> int:
        """启动时清理超时 (>24h) 且 PID 已不存在的孤儿 duckdb_spill 目录（兼容 <pid> 与 <pid>_<hex> 格式）。"""
        root = self._spill_root
        if not root.is_dir():
            return 0
        removed = 0
        now_ts = time.time()
        current_pid = os.getpid()
        for entry in list(root.iterdir()):
            if not entry.is_dir():
                continue
            m = _RE_SPILL_DIR_NAME.fullmatch(entry.name)
            if m is None:
                continue
            pid_val = int(m.group(1))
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
        if self._pg_conn is not None and not self._pg_conn.closed:
            return self._pg_conn
        self._pg_conn = connect_v2(config=self.config, dsn=self.dsn, read_only=False)
        return self._pg_conn

    def _run_pg_op(self, fn: Any, *, during_close: bool = False) -> Any:
        with self._pg_lock:
            if self._closed and not during_close:
                raise RuntimeError("DuckDBReader 已关闭，禁止重建 PG 连接")
            for attempt in range(2):
                conn = None
                try:
                    conn = self._ensure_pg_conn()
                    return fn(conn)
                except psycopg.Error:
                    if conn is not None:
                        with suppress(psycopg.Error):
                            conn.close()
                    self._pg_conn = None
                    if attempt == 1:
                        raise
                except Exception:
                    if (
                        conn is not None
                        and not conn.closed
                        and conn.info.transaction_status != TransactionStatus.IDLE
                    ):
                        with suppress(psycopg.Error):
                            conn.rollback()
                    raise

    def _release_tracked_leases(
        self, leases: list[SnapshotLease], *, during_close: bool = False
    ) -> None:
        if not leases:
            return

        def _delete(conn: psycopg.Connection[Any]) -> None:
            for lease in leases:
                release_snapshot_lease(
                    conn, snapshot_dir=lease.snapshot_dir, lease_token=lease.lease_token
                )
            conn.commit()
            with self._lock:
                for lease in leases:
                    key = str(lease.lease_token)
                    self._pending_releases.discard(key)
                    self._active_leases.pop(key, None)

        try:
            self._run_pg_op(_delete, during_close=during_close)
        except (psycopg.Error, RuntimeError):
            _LOGGER.warning(
                "快照读租约释放未确认，保留 %d 个清理句柄", len(leases), exc_info=True
            )

    def close_all(self) -> None:
        """停机释放全部残留 PG 读租约、关闭唯一纯内存实例并清理本进程 <pid> spill 目录。"""
        with self._lock:
            self._closed = True
            con = self._main_con
            self._main_con = None

        # 等候正在登记的读端完成，以便本次停机能够收回其 UUID。
        with self._pg_lock:
            with self._lock:
                pending_leases = list(self._active_leases.values())
        self._release_tracked_leases(pending_leases, during_close=True)
        with self._pg_lock:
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
        with self._lock:
            pending = [self._active_leases[key] for key in self._pending_releases]
        self._release_tracked_leases(pending)

        def _acquire_and_verify(
            pg_conn: psycopg.Connection[Any],
        ) -> tuple[Any, SnapshotLease]:
            for _ in range(2):
                # 登记读租约与目录可读复核期间短暂持共享顾问锁，与 GC 排他锁严格互斥且不阻断并发读
                acquire_publish_lock_shared(pg_conn)
                try:
                    act = get_active_snapshot(pg_conn)
                    if act is None:
                        raise LakeUninitializedError("数据湖尚未发布任何不可变快照")
                    ls = acquire_snapshot_lease(
                        pg_conn,
                        snapshot_dir=act.active_snapshot_dir,
                        ttl_seconds=ttl,
                    )
                    pg_conn.commit()
                    snap_root = self.config.snapshots_root / act.active_snapshot_dir
                    if snap_root.is_dir():
                        with self._lock:
                            self._active_leases[str(ls.lease_token)] = ls
                        return act, ls
                    release_snapshot_lease(
                        pg_conn,
                        snapshot_dir=ls.snapshot_dir,
                        lease_token=ls.lease_token,
                    )
                    pg_conn.commit()
                finally:
                    with suppress(psycopg.Error):
                        if pg_conn.info.transaction_status == TransactionStatus.INERROR:
                            pg_conn.rollback()
                        release_publish_lock_shared(pg_conn)
                        if (
                            not pg_conn.autocommit
                            and pg_conn.info.transaction_status
                            == TransactionStatus.INTRANS
                        ):
                            pg_conn.rollback()
            raise LakeUninitializedError(
                f"当前活跃快照目录不可读或已被回收：{act.active_snapshot_dir}"
            )

        active, lease = self._run_pg_op(_acquire_and_verify)

        lease_key = str(lease.lease_token)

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

        cur: duckdb.DuckDBPyConnection | None = None
        try:
            cur = main_con.cursor()
            snapshot_root = self.config.snapshots_root / active.active_snapshot_dir
            contract_ver = resolve_snapshot_contract_version(
                snapshot_root, pg_version=active.schema_contract_version
            )
            yield LeasedSnapshotCursor(
                cursor=cur,
                snapshot_dir=active.active_snapshot_dir,
                snapshot_root=snapshot_root,
                snapshot_seq=active.snapshot_seq,
                latest_trade_date=active.latest_trade_date,
                lease=lease,
                _renew_fn=_renew,
                schema_contract_version=contract_ver,
            )
        finally:
            if cur is not None:
                with suppress(duckdb.Error):
                    cur.close()
            with self._lock:
                if lease_key in self._active_leases:
                    self._pending_releases.add(lease_key)
                closed = self._closed
            if not closed:
                self._release_tracked_leases([lease])

    def get_kline(
        self,
        ts_code: str,
        *,
        as_of_date: date | None = None,
        coord: str = "QFQ",
        period: str = "daily",
        limit: int | None = None,
    ) -> dict[str, Any]:
        """查询单股 <= as_of_date 的日/周/月 K 线（as_of_date=None 时在同租约内取快照最新交易日）。"""
        code = normalize_ts_code(ts_code)
        coord_norm = coord.strip().upper()
        period_norm = period.strip().lower()
        if coord_norm not in {"QFQ", "RAW", "HFQ"}:
            raise ValueError(f"不支持的价格坐标：{coord}")
        if period_norm not in {"daily", "weekly", "monthly"}:
            raise ValueError(f"不支持的 K 线周期：{period}")

        with self.leased_cursor() as leased:
            eff_as_of = as_of_date or leased.latest_trade_date
            if eff_as_of is None:
                raise LakeUninitializedError("当前快照暂无交易日数据")
            price_src = leased.read_parquet_sql("price_features_by_sym")
            cal_src = leased.read_parquet_sql("dims/trade_cal")
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            div_src = (
                leased.read_parquet_sql("symbol_details/dividend")
                if leased.has_table("symbol_details/dividend")
                else None
            )

            anchor_adj_factor: float | None = None
            anchor_mode = "NOT_APPLICABLE"
            if coord_norm == "QFQ":
                anchor_adj_factor, anchor_mode = self.resolve_qfq_anchor(
                    leased,
                    price_src=price_src,
                    cal_src=cal_src,
                    sb_src=sb_src,
                    div_src=div_src,
                    code=code,
                    as_of_date=eff_as_of,
                )

            cal_max_date: date | None = None
            cal_warning: str | None = None
            if coord_norm == "QFQ" and (
                anchor_adj_factor is None or anchor_adj_factor <= 0.0
            ):
                bars = []
                status = "COORD_SCALE_UNAVAILABLE"
                if period_norm != "daily":
                    cal_max_row = leased.cursor.execute(
                        f"SELECT MAX(trade_date) FROM {cal_src} WHERE (exchange IS NULL OR UPPER(exchange) = 'SSE')"
                    ).fetchone()
                    cal_max_date = (
                        cal_max_row[0]
                        if (cal_max_row and isinstance(cal_max_row[0], date))
                        else None
                    )
            elif period_norm == "daily":
                bars, status = self._query_daily_bars_single_scan(
                    leased.cursor,
                    price_src,
                    code=code,
                    as_of_date=eff_as_of,
                    coord=coord_norm,
                    anchor_adj_factor=anchor_adj_factor,
                    limit=limit,
                )
            else:
                (
                    bars,
                    status,
                    cal_max_date,
                ) = self._query_period_bars_single_scan(
                    leased.cursor,
                    price_src,
                    cal_src,
                    sb_src,
                    code=code,
                    as_of_date=eff_as_of,
                    coord=coord_norm,
                    period=period_norm,
                    anchor_adj_factor=anchor_adj_factor,
                    limit=limit,
                )
                if any(b.get("period_status") == "CALENDAR_NOT_COVERED" for b in bars):
                    cal_warning = (
                        f"交易日历末端（{cal_max_date.isoformat() if cal_max_date else '空'}）"
                        "尚未覆盖自然周期末日，相关周期状态标为 CALENDAR_NOT_COVERED"
                    )

            scale_factor = (
                (1.0 / anchor_adj_factor)
                if (coord_norm == "QFQ" and anchor_adj_factor and anchor_adj_factor > 0)
                else None
            )
            # V3.2：零落盘按需纯函数 K 线结构注解（仅 QFQ 坐标，固定消费 <= T 最近至多 250 根 ACTUAL，独立于 limit）
            structure_annotations = self._compute_kline_annotations(
                leased.cursor,
                price_src,
                code=code,
                as_of_date=eff_as_of,
                coord=coord_norm,
                period=period_norm,
                anchor_adj_factor=anchor_adj_factor,
                visible_bars=bars,
            )

            payload: dict[str, Any] = {
                "ok": True,
                "status": status,
                "ts_code": code,
                "as_of_date": eff_as_of.isoformat(),
                "coord": coord_norm,
                "period": period_norm,
                "anchor_adj_factor": anchor_adj_factor,
                "anchor_mode": anchor_mode,
                "scale_factor": scale_factor,
                "snapshot_seq": leased.snapshot_seq,
                "snapshot_dir": leased.snapshot_dir,
                "schema_contract_version": leased.schema_contract_version,
                "bars": bars,
                "structure_annotations": structure_annotations,
            }
            if period_norm != "daily":
                payload["calendar_max_date"] = (
                    cal_max_date.isoformat() if cal_max_date is not None else None
                )
                payload["calendar_coverage_warning"] = cal_warning
            return payload

    @staticmethod
    def _compute_kline_annotations(
        cur: duckdb.DuckDBPyConnection,
        price_src: str,
        *,
        code: str,
        as_of_date: date,
        coord: str,
        period: str,
        anchor_adj_factor: float | None,
        visible_bars: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """在 /api/v2/stock/kline (coord=QFQ) 正常路径按需调用 V3.2 结构注解器（独立于前端 limit）。"""
        import polars as pl

        from stock_a.pro_v2.compute.kline_structure_annotator import (
            compute_kline_structure_annotations,
        )
        from stock_a.pro_v2.compute.thresholds import KLINE_ANNOT_MAX_BARS

        if coord != "QFQ":
            return {
                "status": "NOT_APPLICABLE",
                "coord": coord,
                "source_period": "daily",
                "target_period": period,
                "end_date": as_of_date.isoformat(),
                "annotations": [],
                "swing_highs": [],
                "swing_lows": [],
                "boxes": [],
                "gaps": [],
                "volume_bars": [],
                "period_projections": {},
            }
        if anchor_adj_factor is None or anchor_adj_factor <= 0.0:
            return compute_kline_structure_annotations(
                pl.DataFrame(),
                end_date=as_of_date,
                anchor_adj_factor=None,
                period=period,
                coord="QFQ",
            )

        # 读取 <= as_of_date 足以涵盖最近 250 根 ACTUAL 及其中间 SUSPENDED/DATA_MISSING 障碍的日 K 序列
        # 先定位第 250 根 ACTUAL 所在日期作为下界，再取 [lower_date, as_of_date] 全状态行（零遗漏 DATA_MISSING）
        lb_row = cur.execute(
            f"""
            SELECT MIN(trade_date) FROM (
                SELECT trade_date
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ? AND CAST(bar_state AS VARCHAR) = 'ACTUAL'
                ORDER BY trade_date DESC
                LIMIT ?
            )
            """,
            [code, as_of_date, int(KLINE_ANNOT_MAX_BARS)],
        ).fetchone()
        lower_d = lb_row[0] if (lb_row and isinstance(lb_row[0], date)) else None
        if lower_d is None:
            return compute_kline_structure_annotations(
                pl.DataFrame(),
                end_date=as_of_date,
                anchor_adj_factor=anchor_adj_factor,
                period=period,
                coord="QFQ",
            )

        avail_cols = {
            str(r[0])
            for r in cur.execute(
                f"DESCRIBE SELECT * FROM {price_src} LIMIT 0"
            ).fetchall()
        }
        want_cols = [
            "trade_date",
            "bar_state",
            "missing_cumsum",
            "adj_factor",
            "raw_open",
            "raw_high",
            "raw_low",
            "raw_close",
            "raw_pre_close",
            "hfq_open",
            "hfq_high",
            "hfq_low",
            "hfq_close",
            "hfq_atr20",
            "pct_chg",
            "ret1",
            "amount_ratio20",
            "clv",
        ]
        sel_exprs = [
            (
                f"CAST({c} AS VARCHAR) AS {c}"
                if c == "bar_state"
                else (c if c in avail_cols else f"NULL AS {c}")
            )
            for c in want_cols
        ]
        arrow_tbl = cur.execute(
            f"""
            SELECT {", ".join(sel_exprs)}
            FROM {price_src}
            WHERE ts_code = ? AND trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC
            """,
            [code, lower_d, as_of_date],
        ).to_arrow_table()
        bars_df = pl.from_arrow(arrow_tbl)
        if not isinstance(bars_df, pl.DataFrame):
            bars_df = pl.DataFrame()

        vis_start: date | None = None
        vis_end: date | None = None
        if visible_bars:
            vis_dates: list[date] = []
            for b in visible_bars:
                for dk in (
                    "period_start_date",
                    "period_start",
                    "trade_date",
                    "period_end_date",
                ):
                    dv = b.get(dk)
                    if isinstance(dv, str) and len(dv) >= 10:
                        try:
                            vis_dates.append(date.fromisoformat(dv[:10]))
                        except ValueError:
                            pass
            if vis_dates:
                vis_start = min(vis_dates)
                vis_end = max(vis_dates)

        return compute_kline_structure_annotations(
            bars_df,
            end_date=as_of_date,
            anchor_adj_factor=anchor_adj_factor,
            visible_start_date=vis_start,
            visible_end_date=vis_end,
            period=period,
            period_bars=visible_bars if period in ("weekly", "monthly") else None,
            coord="QFQ",
        )

    def _load_verified_dividend_dates_for_gap(
        self,
        *,
        start_after_date: date,
        as_of_date: date,
        snapshot_seq: int | None,
    ) -> set[date] | None:
        """从 PG stock.wave_source_status 只读核验 (start_after_date, as_of_date] 区间内分红采集覆盖日（P1-02）。

        严格独立于任何他股分红公告日；仅接受已核销（pending_publish=FALSE）、明确绑定发布序号
        （published_snapshot_seq IS NOT NULL）且 published_snapshot_seq <= 所读快照序号的
        W4 dividend READY / LEGALLY_EMPTY 记录。snapshot_seq 未知或查询失败时一律 fail-closed 返回 None。
        """
        if self._closed or snapshot_seq is None:
            return None

        target_seq = int(snapshot_seq)

        def _query_div_cov(pg_conn: psycopg.Connection[Any]) -> set[date]:
            with pg_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT trade_date
                    FROM stock.wave_source_status
                    WHERE wave_code = 'W4'
                      AND source_name = 'dividend'
                      AND status IN ('READY', 'LEGALLY_EMPTY')
                      AND trade_date > %s
                      AND trade_date <= %s
                      AND pending_publish = FALSE
                      AND published_snapshot_seq IS NOT NULL
                      AND published_snapshot_seq <= %s
                    """,
                    (start_after_date, as_of_date, target_seq),
                )
                return {r[0] for r in cur.fetchall() if isinstance(r[0], date)}

        try:
            return self._run_pg_op(_query_div_cov)
        except Exception:
            return None

    def resolve_qfq_anchor(
        self,
        leased: LeasedSnapshotCursor,
        *,
        price_src: str,
        cal_src: str,
        sb_src: str,
        div_src: str | None,
        code: str,
        as_of_date: date,
    ) -> tuple[float | None, str]:
        """解析动态 QFQ 锚定复权因子，自动接入可核验分红采集覆盖证据（P1-02）。"""
        preloaded = getattr(leased, "dividend_verified_dates", None)
        snap_seq = getattr(leased, "snapshot_seq", None)

        def _cov_loader(prev_adj_d: date, target_d: date) -> set[date] | None:
            if preloaded is not None:
                return set(preloaded)
            return self._load_verified_dividend_dates_for_gap(
                start_after_date=prev_adj_d,
                as_of_date=target_d,
                snapshot_seq=snap_seq,
            )

        return self._resolve_qfq_anchor(
            leased.cursor,
            price_src,
            cal_src,
            sb_src,
            div_src,
            code=code,
            as_of_date=as_of_date,
            dividend_verified_dates_loader=_cov_loader,
        )

    @staticmethod
    def _resolve_qfq_anchor(
        cur: duckdb.DuckDBPyConnection,
        price_src: str,
        cal_src: str,
        sb_src: str,
        div_src: str | None,
        *,
        code: str,
        as_of_date: date,
        dividend_verified_dates: set[date] | frozenset[date] | None = None,
        dividend_verified_dates_loader: Any | None = None,
    ) -> tuple[float | None, str]:
        """解析动态 QFQ 锚定复权因子（严格防前视，P1-02 杜绝他股未来分红公告伪证覆盖）：

        1. EXACT_AS_OF：as_of_date 当日直接存在合法 adj_factor > 0（始终最高优先级）；
        2. DELISTED_LAST_VALID：股票已退市（as_of_date >= delist_date），回退至 <= delist_date 最近合法因子；
        3. SUSPENDED_NO_EX_DIV_FALLBACK：当日 bar_state='SUSPENDED'、自最近合法因子日后至 as_of_date 全部 SSE 开市日
           连续为 SUSPENDED（零 DATA_MISSING 缺口）、且存在可核验的分红采集覆盖证据（覆盖全部停牌开市日，
           严禁拿 symbol_details/dividend 全表他股未来公告 MAX(ann_date) 伪证），且目标股在停牌区间内无除权除息；
        4. UNAVAILABLE：其余无法证明无除权情形一律 fail-closed，绝不伪造回退。
        """
        row = cur.execute(
            f"""
            SELECT
                MAX(CASE WHEN trade_date = ? AND adj_factor > 0 THEN adj_factor END) AS exact_adj,
                MAX(CASE WHEN trade_date = ? THEN CAST(bar_state AS VARCHAR) END) AS as_of_state,
                ARG_MAX(adj_factor, trade_date) FILTER (WHERE trade_date < ? AND adj_factor > 0) AS prev_adj,
                MAX(trade_date) FILTER (WHERE trade_date < ? AND adj_factor > 0) AS prev_adj_date
            FROM {price_src}
            WHERE ts_code = ? AND trade_date <= ?
            """,
            [as_of_date, as_of_date, as_of_date, as_of_date, code, as_of_date],
        ).fetchone()
        if not row:
            return None, "UNAVAILABLE"
        exact_adj = _clean_float(row[0])
        if exact_adj is not None and exact_adj > 0.0:
            return exact_adj, "EXACT_AS_OF"

        # 情形 2：已退市股票（as_of_date >= delist_date）安全回退至退市前最后有效复权因子
        sb_row = cur.execute(
            f"SELECT delist_date FROM {sb_src} WHERE ts_code = ? LIMIT 1",
            [code],
        ).fetchone()
        delist_dt = sb_row[0] if (sb_row and isinstance(sb_row[0], date)) else None
        if delist_dt is not None and as_of_date >= delist_dt:
            dl_row = cur.execute(
                f"""
                SELECT ARG_MAX(adj_factor, trade_date)
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ? AND adj_factor > 0
                """,
                [code, delist_dt],
            ).fetchone()
            dl_adj = _clean_float(dl_row[0]) if dl_row else None
            if dl_adj is not None and dl_adj > 0.0:
                return dl_adj, "DELISTED_LAST_VALID"

        # 情形 3：当日停牌且 (prev_adj_date, as_of_date] 全部开市日连续停牌且存在可核验分红采集覆盖证明无除权
        as_of_state = str(row[1]) if row[1] is not None else None
        prev_adj = _clean_float(row[2])
        prev_adj_date = row[3] if isinstance(row[3], date) else None
        if (
            as_of_state == "SUSPENDED"
            and prev_adj is not None
            and prev_adj > 0.0
            and prev_adj_date is not None
            and div_src is not None
        ):
            gap_rows = cur.execute(
                f"""
                WITH cal_days AS (
                    SELECT DISTINCT trade_date
                    FROM {cal_src}
                    WHERE is_open = 1
                      AND (exchange IS NULL OR UPPER(exchange) = 'SSE')
                      AND trade_date > ?
                      AND trade_date <= ?
                ),
                sym_days AS (
                    SELECT trade_date, CAST(bar_state AS VARCHAR) AS bs
                    FROM {price_src}
                    WHERE ts_code = ? AND trade_date > ? AND trade_date <= ?
                )
                SELECT c.trade_date, s.bs
                FROM cal_days c
                LEFT JOIN sym_days s ON c.trade_date = s.trade_date
                """,
                [prev_adj_date, as_of_date, code, prev_adj_date, as_of_date],
            ).fetchall()
            gap_open_dates = {r[0] for r in gap_rows if isinstance(r[0], date)}
            all_suspended = bool(gap_open_dates) and all(
                str(r[1] or "") == "SUSPENDED" for r in gap_rows
            )
            if all_suspended:
                verified_div_dates: set[date] | frozenset[date] | None = (
                    dividend_verified_dates
                )
                if (
                    verified_div_dates is None
                    and dividend_verified_dates_loader is not None
                ):
                    verified_div_dates = dividend_verified_dates_loader(
                        prev_adj_date, as_of_date
                    )
                # P1-02 硬门禁：仅当存在独立可核验的分红采集覆盖证明覆盖全部停牌开市日（绝不查他股未来公告 MAX(ann_date)！）
                if verified_div_dates is not None and gap_open_dates.issubset(
                    verified_div_dates
                ):
                    ex_row = cur.execute(
                        f"""
                        SELECT COUNT(*)::BIGINT
                        FROM {div_src}
                        WHERE ts_code = ?
                          AND ex_date > ?
                          AND ex_date <= ?
                          AND (
                              (imp_ann_date IS NOT NULL AND imp_ann_date <= ?)
                              OR (ann_date IS NOT NULL AND ann_date <= ?)
                              OR (imp_ann_date IS NULL AND ann_date IS NULL)
                          )
                        """,
                        [code, prev_adj_date, as_of_date, as_of_date, as_of_date],
                    ).fetchone()
                    ex_cnt = int(ex_row[0]) if (ex_row and ex_row[0] is not None) else 0
                    if ex_cnt == 0:
                        return prev_adj, "SUSPENDED_NO_EX_DIV_FALLBACK"

        return None, "UNAVAILABLE"

    @staticmethod
    def _query_daily_bars_single_scan(
        cur: duckdb.DuckDBPyConnection,
        price_src: str,
        *,
        code: str,
        as_of_date: date,
        coord: str,
        anchor_adj_factor: float | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str]:
        if coord == "RAW":
            sql = f"""
                SELECT
                    trade_date,
                    bar_state,
                    raw_open, raw_high, raw_low, raw_close,
                    raw_vol, raw_amount,
                    CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE),
                    CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE),
                    CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE)
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ?
                ORDER BY trade_date ASC
            """
            rows = cur.execute(sql, [code, as_of_date]).fetchall()
        elif coord == "HFQ":
            sql = f"""
                SELECT
                    trade_date,
                    bar_state,
                    hfq_open, hfq_high, hfq_low, hfq_close,
                    raw_vol, raw_amount,
                    hfq_ma5, hfq_ma10, hfq_ma20, hfq_ma60, hfq_ma120, hfq_ma250,
                    hfq_atr20, hfq_prior_high20
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ?
                ORDER BY trade_date ASC
            """
            rows = cur.execute(sql, [code, as_of_date]).fetchall()
        else:
            if anchor_adj_factor is None or anchor_adj_factor <= 0.0:
                return [], "COORD_SCALE_UNAVAILABLE"
            scale_val = 1.0 / float(anchor_adj_factor)
            sql = f"""
                SELECT
                    trade_date,
                    bar_state,
                    hfq_open * ?,
                    hfq_high * ?,
                    hfq_low * ?,
                    hfq_close * ?,
                    raw_vol,
                    raw_amount,
                    hfq_ma5 * ?,
                    hfq_ma10 * ?,
                    hfq_ma20 * ?,
                    hfq_ma60 * ?,
                    hfq_ma120 * ?,
                    hfq_ma250 * ?,
                    hfq_atr20 * ?,
                    hfq_prior_high20 * ?
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ?
                ORDER BY trade_date ASC
            """
            rows = cur.execute(sql, [scale_val] * 12 + [code, as_of_date]).fetchall()

        if limit is not None and limit > 0 and len(rows) > limit:
            rows = rows[-limit:]
        bars: list[dict[str, Any]] = []
        for r in rows:
            bs = str(r[1]) if r[1] is not None else "UNKNOWN"
            o_px = _clean_float(r[2])
            h_px = _clean_float(r[3])
            l_px = _clean_float(r[4])
            c_px = _clean_float(r[5])
            if bs == "ACTUAL":
                # 日 K 线 ACTUAL 缺任一 OHLC 脏行一律判 INCOMPLETE，绝不伪标 COMPLETE
                integrity = (
                    "COMPLETE"
                    if (
                        o_px is not None
                        and h_px is not None
                        and l_px is not None
                        and c_px is not None
                    )
                    else "INCOMPLETE"
                )
            elif bs == "SUSPENDED":
                integrity = "COMPLETE"
            elif bs in {"PRE_LISTING", "POST_DELISTING"}:
                integrity = "NON_TRADING"
            else:
                integrity = "INCOMPLETE"
            bars.append(
                {
                    "trade_date": r[0].isoformat()
                    if isinstance(r[0], date)
                    else str(r[0]),
                    "bar_state": bs,
                    "open": o_px,
                    "high": h_px,
                    "low": l_px,
                    "close": c_px,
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
                    "period_integrity": integrity,
                }
            )
        return bars, "OK"

    @staticmethod
    def _query_period_bars_single_scan(
        cur: duckdb.DuckDBPyConnection,
        price_src: str,
        cal_src: str,
        sb_src: str,
        *,
        code: str,
        as_of_date: date,
        coord: str,
        period: str,
        anchor_adj_factor: float | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str, date | None]:
        trunc_unit = "week" if period == "weekly" else "month"
        cal_max_row = cur.execute(
            f"SELECT MAX(trade_date) FROM {cal_src} WHERE (exchange IS NULL OR UPPER(exchange) = 'SSE')"
        ).fetchone()
        cal_max_date = (
            cal_max_row[0]
            if (cal_max_row and isinstance(cal_max_row[0], date))
            else None
        )
        if coord == "QFQ" and (anchor_adj_factor is None or anchor_adj_factor <= 0.0):
            return [], "COORD_SCALE_UNAVAILABLE", cal_max_date

        scale_val = (
            (1.0 / float(anchor_adj_factor))
            if (coord == "QFQ" and anchor_adj_factor and anchor_adj_factor > 0.0)
            else 1.0
        )
        if coord == "RAW":
            o_col, h_col, l_col, c_col = "raw_open", "raw_high", "raw_low", "raw_close"
            ma_select = """
                CAST(NULL AS DOUBLE) AS ma5,
                CAST(NULL AS DOUBLE) AS ma10,
                CAST(NULL AS DOUBLE) AS ma20,
                CAST(NULL AS DOUBLE) AS ma60,
                CAST(NULL AS DOUBLE) AS atr20,
                CAST(NULL AS DOUBLE) AS prior_high20
            """
        else:
            o_col, h_col, l_col, c_col = "hfq_open", "hfq_high", "hfq_low", "hfq_close"
            # 仅基于同段（无 INCOMPLETE 缺周/缺月阻断）且 CLOSED+COMPLETE 的有效周期计算均线/ATR20/前20高；
            # 纯停牌周期不占槽不打断；ATR20 需 21 根有效周期（20 期 TR 均值）；prior_high20 严格前 20 根不含当期
            ma_select = """
                CASE WHEN is_valid_ma_bar AND COUNT(valid_close_px) OVER w5 = 5 THEN AVG(valid_close_px) OVER w5 END AS ma5,
                CASE WHEN is_valid_ma_bar AND COUNT(valid_close_px) OVER w10 = 10 THEN AVG(valid_close_px) OVER w10 END AS ma10,
                CASE WHEN is_valid_ma_bar AND COUNT(valid_close_px) OVER w20 = 20 THEN AVG(valid_close_px) OVER w20 END AS ma20,
                CASE WHEN is_valid_ma_bar AND COUNT(valid_close_px) OVER w60 = 60 THEN AVG(valid_close_px) OVER w60 END AS ma60,
                CASE WHEN is_valid_ma_bar AND COUNT(valid_tr) OVER w20 = 20 THEN AVG(valid_tr) OVER w20 END AS atr20,
                CASE WHEN is_valid_ma_bar AND COUNT(valid_high_px) OVER w20_prev = 20 THEN MAX(valid_high_px) OVER w20_prev END AS prior_high20
            """

        sql = f"""
            WITH raw_sym AS (
                SELECT
                    trade_date, bar_state, adj_factor,
                    {o_col} AS o_raw, {h_col} AS h_raw, {l_col} AS l_raw, {c_col} AS c_raw,
                    raw_vol, raw_amount
                FROM {price_src}
                WHERE ts_code = ? AND trade_date <= ?
            ),
            sb_life AS (
                SELECT
                    list_date,
                    delist_date
                FROM {sb_src}
                WHERE ts_code = ?
                LIMIT 1
            ),
            eff_span AS (
                SELECT
                    COALESCE(
                        (SELECT list_date FROM sb_life),
                        (SELECT MIN(trade_date) FROM raw_sym WHERE bar_state NOT IN ('PRE_LISTING', 'POST_DELISTING'))
                    ) AS eff_start,
                    CAST(? AS DATE) AS as_of_end,
                    (SELECT delist_date FROM sb_life) AS delist_end
            ),
            expected_days AS (
                SELECT DISTINCT
                    c.trade_date,
                    date_trunc('{trunc_unit}', c.trade_date)::DATE AS bucket_date
                FROM {cal_src} c
                CROSS JOIN eff_span es
                WHERE c.is_open = 1
                  AND (c.exchange IS NULL OR UPPER(c.exchange) = 'SSE')
                  AND es.eff_start IS NOT NULL
                  AND c.trade_date >= es.eff_start
                  AND c.trade_date <= es.as_of_end
                  AND (es.delist_end IS NULL OR c.trade_date < es.delist_end)
            ),
            joined AS (
                SELECT
                    e.bucket_date,
                    e.trade_date,
                    r.trade_date AS sym_trade_date,
                    r.bar_state,
                    r.o_raw * ? AS o_px,
                    r.h_raw * ? AS h_px,
                    r.l_raw * ? AS l_px,
                    r.c_raw * ? AS c_px,
                    r.raw_vol,
                    r.raw_amount
                FROM expected_days e
                LEFT JOIN raw_sym r ON e.trade_date = r.trade_date
            ),
            agg AS (
                SELECT
                    bucket_date,
                    MIN(trade_date) AS period_start,
                    MAX(trade_date) AS period_end,
                    MAX(trade_date) FILTER (WHERE bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL) AS actual_end_date,
                    ARG_MIN(o_px, trade_date) FILTER (WHERE bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL) AS open_px,
                    MAX(h_px) FILTER (WHERE bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL) AS high_px,
                    MIN(l_px) FILTER (WHERE bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL) AS low_px,
                    ARG_MAX(c_px, trade_date) FILTER (WHERE bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL) AS close_px,
                    SUM(raw_vol) FILTER (WHERE bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL) AS vol_raw_sum,
                    SUM(raw_amount) FILTER (WHERE bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL) AS amount_raw_sum,
                    COUNT(*)::BIGINT AS expected_open_days,
                    SUM(CASE WHEN bar_state = 'ACTUAL' AND o_px IS NOT NULL AND h_px IS NOT NULL AND l_px IS NOT NULL AND c_px IS NOT NULL THEN 1 ELSE 0 END)::BIGINT AS actual_cnt,
                    SUM(CASE WHEN bar_state = 'SUSPENDED' THEN 1 ELSE 0 END)::BIGINT AS suspend_cnt,
                    SUM(
                        CASE
                            WHEN sym_trade_date IS NULL
                                 OR bar_state IS NULL
                                 OR bar_state IN ('DATA_MISSING', 'UNKNOWN')
                                 OR (bar_state = 'ACTUAL' AND (o_px IS NULL OR h_px IS NULL OR l_px IS NULL OR c_px IS NULL))
                            THEN 1
                            ELSE 0
                        END
                    )::BIGINT AS bad_cnt,
                    SUM(CASE WHEN bar_state = 'ACTUAL' AND c_px IS NOT NULL AND raw_vol IS NULL THEN 1 ELSE 0 END)::BIGINT AS vol_missing_cnt,
                    SUM(CASE WHEN bar_state = 'ACTUAL' AND c_px IS NOT NULL AND raw_amount IS NULL THEN 1 ELSE 0 END)::BIGINT AS amt_missing_cnt
                FROM joined
                GROUP BY bucket_date
            ),
            cal_span AS (
                SELECT
                    MIN(trade_date) AS cal_min_date,
                    MAX(trade_date) AS cal_max_date
                FROM {cal_src}
                WHERE (exchange IS NULL OR UPPER(exchange) = 'SSE')
            ),
            cal_bounds AS (
                SELECT
                    date_trunc('{trunc_unit}', trade_date)::DATE AS bucket_date,
                    MAX(trade_date) AS cal_period_last_open
                FROM {cal_src}
                WHERE is_open = 1 AND (exchange IS NULL OR UPPER(exchange) = 'SSE')
                GROUP BY 1
            ),
            eff_left AS (
                SELECT eff_start FROM eff_span
            ),
            left_checked AS (
                -- R2-P1-04：仅当日历缺口 [bucket_date, cal_min_date - 1d] 含至少 1 个工作日（周一..周五）
                -- 才判左截尾未覆盖；若月初恰逢周六/周日且 cal_min_date 为紧邻周一（仅差周末 1-2 天）不误杀。
                SELECT
                    a.*,
                    (
                        cs.cal_min_date IS NULL
                        OR (
                            el.eff_start IS NOT NULL
                            AND el.eff_start < cs.cal_min_date
                            AND cs.cal_min_date > a.bucket_date
                            AND (
                                DATEDIFF('day', a.bucket_date, cs.cal_min_date) >= 3
                                OR (
                                    DATEDIFF('day', a.bucket_date, cs.cal_min_date) = 2
                                    AND EXTRACT(ISODOW FROM a.bucket_date) <> 6
                                )
                                OR (
                                    DATEDIFF('day', a.bucket_date, cs.cal_min_date) = 1
                                    AND EXTRACT(ISODOW FROM a.bucket_date) NOT IN (6, 7)
                                )
                            )
                        )
                    ) AS is_left_cal_gap,
                    cs.cal_max_date
                FROM agg a
                CROSS JOIN cal_span cs
                CROSS JOIN eff_left el
            ),
            classified AS (
                SELECT
                    a.*,
                    CASE
                        WHEN a.is_left_cal_gap THEN 'INCOMPLETE'
                        WHEN a.bad_cnt > 0 THEN 'INCOMPLETE'
                        WHEN a.actual_cnt = 0 AND a.suspend_cnt > 0 THEN 'SUSPENDED'
                        WHEN a.actual_cnt = 0 THEN 'INCOMPLETE'
                        ELSE 'COMPLETE'
                    END AS period_integrity,
                    CASE
                        WHEN a.bad_cnt > 0 OR a.vol_missing_cnt > 0 OR a.amt_missing_cnt > 0
                        THEN 'INCOMPLETE'
                        WHEN a.is_left_cal_gap THEN 'INCOMPLETE'
                        ELSE 'COMPLETE'
                    END AS volume_amount_integrity,
                    CASE
                        WHEN a.is_left_cal_gap
                             OR a.cal_max_date IS NULL
                             OR a.cal_max_date < (
                                CASE
                                    WHEN '{trunc_unit}' = 'week'
                                    THEN (a.bucket_date + INTERVAL 6 DAY)::DATE
                                    ELSE (a.bucket_date + INTERVAL 1 MONTH - INTERVAL 1 DAY)::DATE
                                END
                            ) THEN 'CALENDAR_NOT_COVERED'
                        WHEN c.cal_period_last_open IS NOT NULL AND c.cal_period_last_open <= ?
                        THEN 'CLOSED'
                        ELSE 'UNFINISHED'
                    END AS period_status
                FROM left_checked a
                LEFT JOIN cal_bounds c ON a.bucket_date = c.bucket_date
            ),
            segmented AS (
                SELECT
                    *,
                    -- ALG-03：仅 CLOSED 且 COMPLETE 的完整周期进入正式周/月均线与 ATR20/前高；UNFINISHED 末周仅展示不污染正式指标
                    (
                        period_integrity = 'COMPLETE'
                        AND period_status = 'CLOSED'
                        AND actual_cnt > 0
                        AND close_px IS NOT NULL
                    ) AS is_valid_ma_bar,
                    CASE
                        WHEN period_integrity = 'COMPLETE'
                             AND period_status = 'CLOSED'
                             AND actual_cnt > 0
                             AND close_px IS NOT NULL
                        THEN close_px
                        ELSE NULL
                    END AS valid_close_px,
                    CASE
                        WHEN period_integrity = 'COMPLETE'
                             AND period_status = 'CLOSED'
                             AND actual_cnt > 0
                             AND high_px IS NOT NULL
                        THEN high_px
                        ELSE NULL
                    END AS valid_high_px,
                    SUM(CASE WHEN period_integrity = 'INCOMPLETE' THEN 1 ELSE 0 END)
                        OVER (ORDER BY period_end ROWS UNBOUNDED PRECEDING) AS seg_id
                FROM classified
            ),
            with_tr AS (
                SELECT
                    s.*,
                    CASE
                        WHEN s.is_valid_ma_bar
                        THEN LAG(s.valid_close_px) OVER (
                            PARTITION BY s.seg_id, CASE WHEN s.is_valid_ma_bar THEN 1 ELSE 0 END
                            ORDER BY s.period_end
                        )
                        ELSE NULL
                    END AS prev_valid_close_px
                FROM segmented s
            ),
            tr_ready AS (
                SELECT
                    t.*,
                    CASE
                        WHEN t.is_valid_ma_bar AND t.prev_valid_close_px IS NOT NULL
                        THEN GREATEST(
                            t.high_px - t.low_px,
                            ABS(t.high_px - t.prev_valid_close_px),
                            ABS(t.low_px - t.prev_valid_close_px)
                        )
                        ELSE NULL
                    END AS valid_tr
                FROM with_tr t
            ),
            with_ma AS (
                SELECT
                    s.period_start,
                    s.period_end,
                    s.actual_end_date,
                    -- INCOMPLETE 缺口周期强制置空残缺 OHLC，从源头杜绝残缺周期误绘蜡烛
                    CASE WHEN s.period_integrity = 'INCOMPLETE' THEN NULL ELSE s.open_px END AS open_px,
                    CASE WHEN s.period_integrity = 'INCOMPLETE' THEN NULL ELSE s.high_px END AS high_px,
                    CASE WHEN s.period_integrity = 'INCOMPLETE' THEN NULL ELSE s.low_px END AS low_px,
                    CASE WHEN s.period_integrity = 'INCOMPLETE' THEN NULL ELSE s.close_px END AS close_px,
                    CASE WHEN s.period_integrity <> 'INCOMPLETE' AND s.bad_cnt = 0 AND s.vol_missing_cnt = 0 THEN s.vol_raw_sum ELSE NULL END AS vol,
                    CASE WHEN s.period_integrity <> 'INCOMPLETE' AND s.bad_cnt = 0 AND s.amt_missing_cnt = 0 THEN s.amount_raw_sum ELSE NULL END AS amount,
                    {ma_select},
                    s.period_status,
                    s.period_integrity,
                    s.volume_amount_integrity,
                    s.expected_open_days,
                    s.actual_cnt,
                    s.bad_cnt
                FROM tr_ready s
                WINDOW
                    w5 AS (PARTITION BY s.seg_id, CASE WHEN s.is_valid_ma_bar THEN 1 ELSE 0 END ORDER BY s.period_end ROWS BETWEEN 4 PRECEDING AND CURRENT ROW),
                    w10 AS (PARTITION BY s.seg_id, CASE WHEN s.is_valid_ma_bar THEN 1 ELSE 0 END ORDER BY s.period_end ROWS BETWEEN 9 PRECEDING AND CURRENT ROW),
                    w20 AS (PARTITION BY s.seg_id, CASE WHEN s.is_valid_ma_bar THEN 1 ELSE 0 END ORDER BY s.period_end ROWS BETWEEN 19 PRECEDING AND CURRENT ROW),
                    w20_prev AS (PARTITION BY s.seg_id, CASE WHEN s.is_valid_ma_bar THEN 1 ELSE 0 END ORDER BY s.period_end ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING),
                    w60 AS (PARTITION BY s.seg_id, CASE WHEN s.is_valid_ma_bar THEN 1 ELSE 0 END ORDER BY s.period_end ROWS BETWEEN 59 PRECEDING AND CURRENT ROW)
            )
            SELECT
                period_start, period_end, actual_end_date, open_px, high_px, low_px, close_px,
                vol, amount, ma5, ma10, ma20, ma60, atr20, prior_high20, period_status, period_integrity,
                volume_amount_integrity, expected_open_days, actual_cnt, bad_cnt
            FROM with_ma
            ORDER BY period_end ASC
        """
        rows = cur.execute(
            sql,
            [
                code,
                as_of_date,
                code,
                as_of_date,
                scale_val,
                scale_val,
                scale_val,
                scale_val,
                as_of_date,
            ],
        ).fetchall()

        if limit is not None and limit > 0 and len(rows) > limit:
            rows = rows[-limit:]
        bars = [
            {
                "period_start": r[0].isoformat()
                if isinstance(r[0], date)
                else str(r[0]),
                "trade_date": r[1].isoformat() if isinstance(r[1], date) else str(r[1]),
                "actual_end_date": r[2].isoformat()
                if isinstance(r[2], date)
                else (str(r[2]) if r[2] is not None else None),
                "open": _clean_float(r[3]),
                "high": _clean_float(r[4]),
                "low": _clean_float(r[5]),
                "close": _clean_float(r[6]),
                "vol": _clean_float(r[7]),
                "amount": _clean_float(r[8]),
                "ma5": _clean_float(r[9]),
                "ma10": _clean_float(r[10]),
                "ma20": _clean_float(r[11]),
                "ma60": _clean_float(r[12]),
                "atr20": _clean_float(r[13]),
                "prior_high20": _clean_float(r[14]),
                "is_closed": str(r[15]) == "CLOSED",
                "period_status": str(r[15]),
                "period_integrity": str(r[16]),
                "volume_amount_integrity": str(r[17]),
                "expected_open_days": int(r[18]) if r[18] is not None else 0,
                "actual_open_days": int(r[19]) if r[19] is not None else 0,
                "missing_open_days": int(r[20]) if r[20] is not None else 0,
            }
            for r in rows
        ]
        return bars, "OK", cal_max_date


__all__ = [
    "DuckDBReader",
    "LakeUninitializedError",
    "LeasedSnapshotCursor",
]
