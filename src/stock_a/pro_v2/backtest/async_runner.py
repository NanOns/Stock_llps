"""单机轻量异步量化研究任务队列、PG 持久化账本与快照租约心跳保活器。

设计原则（对齐 AGENTS.md A10/A11/A15/A29 与 GEMINI.md §5/§7）：
1. 不引入 Redis/Celery 等重型组件，使用标准库 ThreadPoolExecutor(max_workers=1) 串行执行长任务，
   避免多任务同时扫描 5 年 Parquet 撑爆本机内存，且不阻塞普通行情只读请求；
2. 全程持独立 DuckDBReader.leased_cursor() + 心跳续约，正常完成、优雅取消或异常退出均在 finally
   100% 释放 snapshot_leases 租约；
3. 状态迁移采用原子 UPDATE ... RETURNING，取消中的任务严禁提交 SUCCEEDED；
4. 所有摘要与完整结果以合法 JSONB 落 PG stock.research_async_jobs，零旁路结果文件。
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from threading import Event, Lock, Thread
from time import monotonic
from typing import Any

from psycopg.rows import dict_row

from stock_a.pro_v2.api.serializers import sanitize_json_value
from stock_a.pro_v2.backtest.experiment_store import ResearchConflict
from stock_a.pro_v2.compute.thresholds import (
    ASYNC_RESEARCH_MAX_PAGE_SIZE,
    ASYNC_RESEARCH_MAX_WORKERS,
)
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader, LeasedSnapshotCursor
from stock_a.pro_v2.lake.schemas import (
    RESEARCH_JOB_STATUS_CANCELLED,
    RESEARCH_JOB_STATUS_FAILED,
    RESEARCH_JOB_STATUS_INTERRUPTED,
    RESEARCH_JOB_STATUS_QUEUED,
    RESEARCH_JOB_STATUS_RUNNING,
    RESEARCH_JOB_STATUS_SUCCEEDED,
    RESEARCH_JOB_STATUSES,
    RESEARCH_JOB_TERMINAL_STATUSES,
    RESEARCH_JOB_TYPES,
    VALID_DECISION_AT,
)
from stock_a.pro_v2.scheduler.pg_state import connect_v2

RESEARCH_JOB_ADVISORY_NS: int = 2026122601


class ResearchJobCancelledError(RuntimeError):
    """异步研究任务收到用户取消指令后立即中止计算并退出。"""


def _strict_json_text(value: Any) -> str:
    return json.dumps(
        sanitize_json_value(value),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


def _normalize_job_uuid(job_id: str | uuid.UUID) -> uuid.UUID:
    if isinstance(job_id, uuid.UUID):
        return job_id
    try:
        return uuid.UUID(str(job_id).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"非法的任务 UUID：{job_id!r}") from exc


def _row_to_dict(row: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(row)
    if isinstance(out.get("job_id"), uuid.UUID):
        out["job_id"] = str(out["job_id"])
    for key in ("start_date", "end_date", "as_of_date"):
        val = out.get(key)
        if isinstance(val, date) and not isinstance(val, datetime):
            out[key] = val.isoformat()
    for key in ("created_at", "started_at", "finished_at"):
        val = out.get(key)
        if isinstance(val, datetime):
            out[key] = val.isoformat()
    return out


class ResearchJobStore:
    """stock.research_async_jobs 的事务化 PG 读写层（唯一连接 stock_a_v2）。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        dsn: str | None = None,
    ) -> None:
        self.config = config or load_pro_v2_config(validate_volume=False)
        self.dsn = dsn

    @contextmanager
    def _conn(self) -> Iterator[Any]:
        with connect_v2(config=self.config, dsn=self.dsn, autocommit=False) as conn:
            yield conn

    def create_job(
        self,
        *,
        job_type: str,
        title: str,
        request_payload: Mapping[str, Any],
        strategy_id: int | None = None,
        factor_id: str | None = None,
        decision_at: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        as_of_date: date | None = None,
        note: str = "",
    ) -> dict[str, Any]:
        if job_type not in RESEARCH_JOB_TYPES:
            raise ValueError(f"不支持的异步研究任务类型：{job_type}")
        clean_title = str(title or "").strip()
        if not clean_title:
            raise ValueError("任务标题不能为空")
        if decision_at is not None and decision_at not in VALID_DECISION_AT:
            raise ValueError(f"无效的决策波段：{decision_at}")
        if start_date and end_date and start_date > end_date:
            raise ValueError("起始交易日不能晚于信号截止日")
        if end_date and as_of_date and end_date > as_of_date:
            raise ValueError("信号截止日不能晚于结算截止日")

        job_uuid = uuid.uuid4()
        req_text = _strict_json_text(dict(request_payload))
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    INSERT INTO stock.research_async_jobs (
                        job_id, job_type, title, strategy_id, factor_id,
                        decision_at, start_date, end_date, as_of_date,
                        request_json, status, progress_pct, stage_label, note
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s::jsonb, %s, 0, '排队等待执行', %s
                    )
                    RETURNING
                        job_id, job_type, title, strategy_id, factor_id,
                        snapshot_seq, schema_contract_version, decision_at,
                        start_date, end_date, as_of_date, request_json,
                        status, progress_pct, stage_label, cancel_requested,
                        summary_json, error_code, error_message,
                        is_starred, note, elapsed_ms,
                        created_at, started_at, finished_at
                    """,
                    (
                        job_uuid,
                        job_type,
                        clean_title,
                        strategy_id,
                        factor_id,
                        decision_at,
                        start_date,
                        end_date,
                        as_of_date,
                        req_text,
                        RESEARCH_JOB_STATUS_QUEUED,
                        str(note or ""),
                    ),
                )
                row = cur.fetchone()
            conn.commit()
        assert row is not None
        return _row_to_dict(row)

    def get_job(
        self, job_id: str | uuid.UUID, *, include_result: bool = True
    ) -> dict[str, Any]:
        uid = _normalize_job_uuid(job_id)
        cols = (
            "job_id, job_type, title, strategy_id, factor_id, "
            "snapshot_seq, schema_contract_version, decision_at, "
            "start_date, end_date, as_of_date, request_json, "
            "status, progress_pct, stage_label, cancel_requested, "
            "summary_json, "
            + ("result_json, " if include_result else "")
            + "error_code, error_message, is_starred, note, elapsed_ms, "
            "created_at, started_at, finished_at"
        )
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    f"SELECT {cols} FROM stock.research_async_jobs WHERE job_id = %s",
                    (uid,),
                )
                row = cur.fetchone()
        if row is None:
            raise KeyError(f"未找到异步研究任务：{uid}")
        return _row_to_dict(row)

    def list_jobs(
        self,
        *,
        job_type: str | None = None,
        status: str | None = None,
        factor_id: str | None = None,
        strategy_id: int | None = None,
        starred_only: bool = False,
        page: int = 1,
        page_size: int = 20,
    ) -> dict[str, Any]:
        if job_type is not None and job_type not in RESEARCH_JOB_TYPES:
            raise ValueError(f"无效的任务类型筛选：{job_type}")
        if status is not None and status not in RESEARCH_JOB_STATUSES:
            raise ValueError(f"无效的任务状态筛选：{status}")
        page = max(1, int(page))
        page_size = min(ASYNC_RESEARCH_MAX_PAGE_SIZE, max(1, int(page_size)))
        clauses: list[str] = []
        params: list[Any] = []
        if job_type:
            clauses.append("job_type = %s")
            params.append(job_type)
        if status:
            clauses.append("status = %s")
            params.append(status)
        if factor_id:
            clauses.append("factor_id = %s")
            params.append(factor_id)
        if strategy_id is not None:
            clauses.append("strategy_id = %s")
            params.append(strategy_id)
        if starred_only:
            clauses.append("is_starred = TRUE")
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    f"SELECT COUNT(*) AS total FROM stock.research_async_jobs {where_sql}",
                    tuple(params),
                )
                total = int(cur.fetchone()["total"])
                cur.execute(
                    f"""
                    SELECT
                        job_id, job_type, title, strategy_id, factor_id,
                        snapshot_seq, schema_contract_version, decision_at,
                        start_date, end_date, as_of_date,
                        status, progress_pct, stage_label, cancel_requested,
                        summary_json, error_code, error_message,
                        is_starred, note, elapsed_ms,
                        created_at, started_at, finished_at
                    FROM stock.research_async_jobs
                    {where_sql}
                    ORDER BY is_starred DESC, created_at DESC
                    LIMIT %s OFFSET %s
                    """,
                    (*params, page_size, (page - 1) * page_size),
                )
                items = [_row_to_dict(r) for r in cur.fetchall()]
        return {
            "total": total,
            "page": page,
            "page_size": page_size,
            "items": items,
        }

    def update_job_meta(
        self,
        job_id: str | uuid.UUID,
        *,
        title: str | None = None,
        is_starred: bool | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        uid = _normalize_job_uuid(job_id)
        sets: list[str] = []
        params: list[Any] = []
        if title is not None:
            clean = str(title).strip()
            if not clean:
                raise ValueError("任务标题不能为空")
            sets.append("title = %s")
            params.append(clean)
        if is_starred is not None:
            sets.append("is_starred = %s")
            params.append(bool(is_starred))
        if note is not None:
            sets.append("note = %s")
            params.append(str(note))
        if not sets:
            return self.get_job(uid, include_result=False)

        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    f"""
                    UPDATE stock.research_async_jobs
                    SET {", ".join(sets)}
                    WHERE job_id = %s
                    RETURNING
                        job_id, job_type, title, strategy_id, factor_id,
                        snapshot_seq, schema_contract_version, decision_at,
                        start_date, end_date, as_of_date,
                        status, progress_pct, stage_label, cancel_requested,
                        summary_json, error_code, error_message,
                        is_starred, note, elapsed_ms,
                        created_at, started_at, finished_at
                    """,
                    (*params, uid),
                )
                row = cur.fetchone()
            conn.commit()
        if row is None:
            raise KeyError(f"未找到异步研究任务：{uid}")
        return _row_to_dict(row)

    def delete_job(self, job_id: str | uuid.UUID) -> bool:
        uid = _normalize_job_uuid(job_id)
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    "SELECT status FROM stock.research_async_jobs WHERE job_id = %s FOR UPDATE",
                    (uid,),
                )
                row = cur.fetchone()
                if row is None:
                    raise KeyError(f"未找到异步研究任务：{uid}")
                if row["status"] in (
                    RESEARCH_JOB_STATUS_QUEUED,
                    RESEARCH_JOB_STATUS_RUNNING,
                ):
                    raise ResearchConflict(
                        "RESEARCH_JOB_ACTIVE_DELETE_FORBIDDEN",
                        reasons=(f"任务当前状态为 {row['status']}，请先取消后再删除",),
                    )
                cur.execute(
                    "DELETE FROM stock.research_async_jobs WHERE job_id = %s",
                    (uid,),
                )
            conn.commit()
        return True

    def request_cancel(self, job_id: str | uuid.UUID) -> dict[str, Any]:
        uid = _normalize_job_uuid(job_id)
        with self._conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    SELECT status, cancel_requested
                    FROM stock.research_async_jobs
                    WHERE job_id = %s
                    FOR UPDATE
                    """,
                    (uid,),
                )
                row = cur.fetchone()
                if row is None:
                    raise KeyError(f"未找到异步研究任务：{uid}")
                st = row["status"]
                if st == RESEARCH_JOB_STATUS_QUEUED:
                    cur.execute(
                        """
                        UPDATE stock.research_async_jobs
                        SET status = %s,
                            cancel_requested = TRUE,
                            stage_label = '排队阶段已取消',
                            finished_at = NOW()
                        WHERE job_id = %s AND status = %s
                        """,
                        (
                            RESEARCH_JOB_STATUS_CANCELLED,
                            uid,
                            RESEARCH_JOB_STATUS_QUEUED,
                        ),
                    )
                elif st == RESEARCH_JOB_STATUS_RUNNING:
                    cur.execute(
                        """
                        UPDATE stock.research_async_jobs
                        SET cancel_requested = TRUE,
                            stage_label = '已收到取消请求，正在安全中止'
                        WHERE job_id = %s AND status = %s
                        """,
                        (uid, RESEARCH_JOB_STATUS_RUNNING),
                    )
            conn.commit()
        return self.get_job(uid, include_result=False)

    def is_cancel_requested(self, job_id: str | uuid.UUID) -> bool:
        uid = _normalize_job_uuid(job_id)
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT cancel_requested, status FROM stock.research_async_jobs WHERE job_id = %s",
                    (uid,),
                )
                row = cur.fetchone()
        if row is None:
            return True
        return bool(row[0]) or row[1] == RESEARCH_JOB_STATUS_CANCELLED

    def claim_for_running(self, job_id: str | uuid.UUID) -> bool:
        uid = _normalize_job_uuid(job_id)
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.research_async_jobs
                    SET status = %s,
                        started_at = NOW(),
                        progress_pct = 5,
                        stage_label = '正在锁定数据湖快照与准备输入'
                    WHERE job_id = %s
                      AND status = %s
                      AND cancel_requested = FALSE
                    RETURNING job_id
                    """,
                    (
                        RESEARCH_JOB_STATUS_RUNNING,
                        uid,
                        RESEARCH_JOB_STATUS_QUEUED,
                    ),
                )
                claimed = cur.fetchone() is not None
            conn.commit()
        return claimed

    def bind_snapshot(
        self,
        job_id: str | uuid.UUID,
        *,
        snapshot_seq: int | None,
        schema_contract_version: str | None,
        start_date: date | None = None,
        end_date: date | None = None,
        as_of_date: date | None = None,
    ) -> None:
        uid = _normalize_job_uuid(job_id)
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.research_async_jobs
                    SET snapshot_seq = %s,
                        schema_contract_version = %s,
                        start_date = COALESCE(%s, start_date),
                        end_date = COALESCE(%s, end_date),
                        as_of_date = COALESCE(%s, as_of_date)
                    WHERE job_id = %s AND status = %s
                    """,
                    (
                        snapshot_seq,
                        schema_contract_version,
                        start_date,
                        end_date,
                        as_of_date,
                        uid,
                        RESEARCH_JOB_STATUS_RUNNING,
                    ),
                )
            conn.commit()

    def update_progress(
        self, job_id: str | uuid.UUID, progress_pct: int, stage_label: str
    ) -> None:
        uid = _normalize_job_uuid(job_id)
        pct = min(99, max(0, int(progress_pct)))
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.research_async_jobs
                    SET progress_pct = %s,
                        stage_label = %s
                    WHERE job_id = %s
                      AND status = %s
                      AND cancel_requested = FALSE
                    """,
                    (pct, str(stage_label)[:200], uid, RESEARCH_JOB_STATUS_RUNNING),
                )
            conn.commit()

    def complete_job(
        self,
        job_id: str | uuid.UUID,
        *,
        summary: Mapping[str, Any],
        result: Mapping[str, Any],
        elapsed_ms: int,
    ) -> bool:
        """原子提交完成态；若期间已收到取消请求，严禁伪造 SUCCEEDED。"""
        uid = _normalize_job_uuid(job_id)
        summary_text = _strict_json_text(dict(summary))
        result_text = _strict_json_text(dict(result))
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.research_async_jobs
                    SET status = %s,
                        progress_pct = 100,
                        stage_label = '计算完成',
                        summary_json = %s::jsonb,
                        result_json = %s::jsonb,
                        error_code = NULL,
                        error_message = NULL,
                        elapsed_ms = %s,
                        finished_at = NOW()
                    WHERE job_id = %s
                      AND status = %s
                      AND cancel_requested = FALSE
                    RETURNING job_id
                    """,
                    (
                        RESEARCH_JOB_STATUS_SUCCEEDED,
                        summary_text,
                        result_text,
                        max(0, int(elapsed_ms)),
                        uid,
                        RESEARCH_JOB_STATUS_RUNNING,
                    ),
                )
                ok = cur.fetchone() is not None
                if not ok:
                    cur.execute(
                        """
                        UPDATE stock.research_async_jobs
                        SET status = %s,
                            stage_label = '任务已取消（结果已丢弃）',
                            elapsed_ms = %s,
                            finished_at = NOW()
                        WHERE job_id = %s
                          AND status = %s
                        """,
                        (
                            RESEARCH_JOB_STATUS_CANCELLED,
                            max(0, int(elapsed_ms)),
                            uid,
                            RESEARCH_JOB_STATUS_RUNNING,
                        ),
                    )
            conn.commit()
        return ok

    def mark_cancelled(self, job_id: str | uuid.UUID, *, elapsed_ms: int) -> None:
        uid = _normalize_job_uuid(job_id)
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.research_async_jobs
                    SET status = %s,
                        cancel_requested = TRUE,
                        stage_label = '任务已安全取消',
                        elapsed_ms = %s,
                        finished_at = NOW()
                    WHERE job_id = %s
                      AND NOT (status = ANY(%s))
                    """,
                    (
                        RESEARCH_JOB_STATUS_CANCELLED,
                        max(0, int(elapsed_ms)),
                        uid,
                        list(RESEARCH_JOB_TERMINAL_STATUSES),
                    ),
                )
            conn.commit()

    def mark_failed(
        self,
        job_id: str | uuid.UUID,
        *,
        error_code: str,
        error_message: str,
        elapsed_ms: int,
    ) -> None:
        uid = _normalize_job_uuid(job_id)
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.research_async_jobs
                    SET status = %s,
                        stage_label = '执行失败',
                        error_code = %s,
                        error_message = %s,
                        elapsed_ms = %s,
                        finished_at = NOW()
                    WHERE job_id = %s
                      AND NOT (status = ANY(%s))
                    """,
                    (
                        RESEARCH_JOB_STATUS_FAILED,
                        str(error_code)[:120],
                        str(error_message)[:4000],
                        max(0, int(elapsed_ms)),
                        uid,
                        list(RESEARCH_JOB_TERMINAL_STATUSES),
                    ),
                )
            conn.commit()

    @contextmanager
    def hold_job_lock(self, job_id: str | uuid.UUID) -> Iterator[bool]:
        """在任务执行期间持有 PG 会话级顾问锁；进程异常崩溃时 PG 自动释放以便启动恢复精准识别僵尸。"""
        uid_str = str(_normalize_job_uuid(job_id))
        with connect_v2(config=self.config, dsn=self.dsn, autocommit=True) as lock_conn:
            acquired = False
            try:
                with lock_conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_try_advisory_lock(%s, hashtext(%s))",
                        (RESEARCH_JOB_ADVISORY_NS, uid_str),
                    )
                    row = cur.fetchone()
                    acquired = bool(row and row[0])
                yield acquired
            finally:
                if acquired:
                    try:
                        with lock_conn.cursor() as cur:
                            cur.execute(
                                "SELECT pg_advisory_unlock(%s, hashtext(%s))",
                                (RESEARCH_JOB_ADVISORY_NS, uid_str),
                            )
                    except Exception:
                        pass

    def mark_interrupted_on_startup(self, *, queued_grace_seconds: int = 5) -> int:
        """服务启动时精准收敛无存活持有者的僵尸任务为 INTERRUPTED，绝不误杀其他存活进程的任务。"""
        grace = max(0, int(queued_grace_seconds))
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE stock.research_async_jobs
                    SET status = %s,
                        stage_label = '服务重启中断',
                        error_code = 'SERVICE_RESTART_INTERRUPTED',
                        error_message = '任务执行期间服务重启，已自动收敛为中断态，可重新提交',
                        finished_at = NOW()
                    WHERE (
                        (status = %s AND pg_try_advisory_xact_lock(%s, hashtext(job_id::text)))
                        OR (
                            status = %s
                            AND created_at <= NOW() - (%s * INTERVAL '1 second')
                            AND pg_try_advisory_xact_lock(%s, hashtext(job_id::text))
                        )
                    )
                    """,
                    (
                        RESEARCH_JOB_STATUS_INTERRUPTED,
                        RESEARCH_JOB_STATUS_RUNNING,
                        RESEARCH_JOB_ADVISORY_NS,
                        RESEARCH_JOB_STATUS_QUEUED,
                        grace,
                        RESEARCH_JOB_ADVISORY_NS,
                    ),
                )
                count = cur.rowcount or 0
            conn.commit()
        return int(count)


@dataclass(frozen=True)
class ResearchJobContext:
    """传递给具体异步任务处理器的运行上下文。"""

    job_id: str
    job_type: str
    request: Mapping[str, Any]
    snapshot: LeasedSnapshotCursor
    report_progress: Callable[[int, str], None]
    check_alive: Callable[[], None]
    bind_dates: Callable[[date | None, date | None, date | None], None]


ResearchJobHandler = Callable[
    [ResearchJobContext], tuple[dict[str, Any], dict[str, Any]]
]


@contextmanager
def leased_cursor_with_heartbeat(
    reader: DuckDBReader,
    *,
    is_cancelled: Callable[[], bool],
) -> Iterator[tuple[LeasedSnapshotCursor, Callable[[], None]]]:
    """长周期研究任务专用快照游标：自动续约同一 UUID 租约，退出 100% 释放。"""
    with reader.leased_cursor() as snapshot:
        if snapshot.lease is None:

            def _check_only_cancel() -> None:
                if is_cancelled():
                    raise ResearchJobCancelledError("RESEARCH_JOB_CANCELLED")

            yield snapshot, _check_only_cancel
            return

        ttl = max(3.0, float(reader.config.duckdb.lease_ttl_seconds))
        started = monotonic()
        stop, lost = Event(), Event()

        def _keep_alive() -> None:
            nonlocal started
            while not stop.wait(ttl / 3.0):
                renewed_at = monotonic()
                try:
                    if not snapshot.renew():
                        lost.set()
                        return
                except Exception:
                    lost.set()
                    return
                started = renewed_at

        def _check_alive() -> None:
            if is_cancelled():
                raise ResearchJobCancelledError("RESEARCH_JOB_CANCELLED")
            if lost.is_set() or (monotonic() - started) >= ttl:
                raise ResearchConflict("SNAPSHOT_LEASE_LOST")

        thread = Thread(
            target=_keep_alive, name="pro-v2-async-research-lease", daemon=True
        )
        thread.start()
        try:
            yield snapshot, _check_alive
        finally:
            stop.set()
            thread.join(timeout=2.0)


class AsyncResearchRunner:
    """单机轻量异步研究任务调度器（默认单 worker 排队执行，防并发内存峰值）。"""

    def __init__(
        self,
        *,
        reader: DuckDBReader,
        store: ResearchJobStore,
        max_workers: int = ASYNC_RESEARCH_MAX_WORKERS,
    ) -> None:
        self.reader = reader
        self.store = store
        self._max_workers = max(1, int(max_workers))
        self._handlers: dict[str, ResearchJobHandler] = {}
        self._executor: ThreadPoolExecutor | None = None
        self._lock = Lock()
        self._cancel_events: dict[str, Event] = {}
        self._futures: dict[str, Future[None]] = {}
        self._closed = False

    def register_handler(self, job_type: str, handler: ResearchJobHandler) -> None:
        if job_type not in RESEARCH_JOB_TYPES:
            raise ValueError(f"无法为未知任务类型注册处理器：{job_type}")
        self._handlers[job_type] = handler

    @property
    def registered_job_types(self) -> tuple[str, ...]:
        return tuple(sorted(self._handlers))

    def _ensure_executor(self) -> ThreadPoolExecutor:
        with self._lock:
            if self._closed:
                raise RuntimeError("异步研究任务调度器已关闭")
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=self._max_workers,
                    thread_name_prefix="pro-v2-research-job",
                )
            return self._executor

    def submit(
        self,
        *,
        job_type: str,
        title: str,
        request_payload: Mapping[str, Any],
        strategy_id: int | None = None,
        factor_id: str | None = None,
        decision_at: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        as_of_date: date | None = None,
        note: str = "",
    ) -> dict[str, Any]:
        if job_type not in self._handlers:
            raise ValueError(
                f"当前版本尚未启用 {job_type} 异步任务处理器（已启用：{', '.join(self.registered_job_types)}）"
            )
        record = self.store.create_job(
            job_type=job_type,
            title=title,
            request_payload=request_payload,
            strategy_id=strategy_id,
            factor_id=factor_id,
            decision_at=decision_at,
            start_date=start_date,
            end_date=end_date,
            as_of_date=as_of_date,
            note=note,
        )
        job_id = str(record["job_id"])
        cancel_ev = Event()
        with self._lock:
            self._cancel_events[job_id] = cancel_ev
        executor = self._ensure_executor()
        fut = executor.submit(
            self._execute_job,
            job_id,
            job_type,
            dict(request_payload),
            cancel_ev,
        )
        with self._lock:
            self._futures[job_id] = fut
        return record

    def cancel(self, job_id: str) -> dict[str, Any]:
        uid_str = str(_normalize_job_uuid(job_id))
        with self._lock:
            ev = self._cancel_events.get(uid_str)
            if ev is not None:
                ev.set()
        return self.store.request_cancel(uid_str)

    def wait_for_job(self, job_id: str, *, timeout: float | None = None) -> None:
        """供测试或同步等待工具等待指定任务线程退出。"""
        uid_str = str(_normalize_job_uuid(job_id))
        with self._lock:
            fut = self._futures.get(uid_str)
        if fut is not None:
            fut.result(timeout=timeout)

    def close(self, *, wait: bool = True) -> None:
        with self._lock:
            self._closed = True
            for ev in self._cancel_events.values():
                ev.set()
            executor = self._executor
            self._executor = None
        if executor is not None:
            executor.shutdown(wait=wait, cancel_futures=True)

    def _execute_job(
        self,
        job_id: str,
        job_type: str,
        request_payload: Mapping[str, Any],
        cancel_ev: Event,
    ) -> None:
        started_mono = monotonic()
        try:
            with self.store.hold_job_lock(job_id) as locked:
                if not locked:
                    return
                if cancel_ev.is_set() or not self.store.claim_for_running(job_id):
                    return
                handler = self._handlers[job_type]

                def _is_cancelled() -> bool:
                    return cancel_ev.is_set() or self.store.is_cancel_requested(job_id)

                with leased_cursor_with_heartbeat(
                    self.reader, is_cancelled=_is_cancelled
                ) as (snapshot, check_alive):
                    self.store.bind_snapshot(
                        job_id,
                        snapshot_seq=snapshot.snapshot_seq,
                        schema_contract_version=snapshot.schema_contract_version,
                    )
                    check_alive()

                    def _report(pct: int, stage: str) -> None:
                        check_alive()
                        self.store.update_progress(job_id, pct, stage)

                    def _bind_dates(
                        sd: date | None, ed: date | None, aod: date | None
                    ) -> None:
                        self.store.bind_snapshot(
                            job_id,
                            snapshot_seq=snapshot.snapshot_seq,
                            schema_contract_version=snapshot.schema_contract_version,
                            start_date=sd,
                            end_date=ed,
                            as_of_date=aod,
                        )

                    ctx = ResearchJobContext(
                        job_id=job_id,
                        job_type=job_type,
                        request=request_payload,
                        snapshot=snapshot,
                        report_progress=_report,
                        check_alive=check_alive,
                        bind_dates=_bind_dates,
                    )
                    summary, result = handler(ctx)
                    check_alive()

                elapsed_ms = int((monotonic() - started_mono) * 1000)
                self.store.complete_job(
                    job_id,
                    summary=summary,
                    result=result,
                    elapsed_ms=elapsed_ms,
                )
        except ResearchJobCancelledError:
            elapsed_ms = int((monotonic() - started_mono) * 1000)
            self.store.mark_cancelled(job_id, elapsed_ms=elapsed_ms)
        except Exception as exc:
            elapsed_ms = int((monotonic() - started_mono) * 1000)
            err_code = getattr(exc, "code", None) or type(exc).__name__
            self.store.mark_failed(
                job_id,
                error_code=str(err_code),
                error_message=str(exc),
                elapsed_ms=elapsed_ms,
            )
        finally:
            with self._lock:
                self._cancel_events.pop(job_id, None)
                self._futures.pop(job_id, None)


__all__ = [
    "AsyncResearchRunner",
    "ResearchJobCancelledError",
    "ResearchJobContext",
    "ResearchJobHandler",
    "ResearchJobStore",
    "leased_cursor_with_heartbeat",
]
