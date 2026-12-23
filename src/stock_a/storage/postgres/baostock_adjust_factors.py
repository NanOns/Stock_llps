"""BaoStock 官方复权因子 PG 持久化、覆盖读取与存量平滑承接规划（S06）。

严格遵循 A10/A11/A15：
- 单一有效当前基准（无历史多版本并存），使用短唯一键原子替换；
- 在 0131 迁移尚未应用于正式 PG 时，只读接口优雅返回空/未迁移状态，绝不破坏既有 206 日合法 QFQ 读取。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from stock_a.sources.baostock.adjust_factors import (
    LOCAL_QFQ_SOURCE_MODE,
    BaoAdjustFactorError,
    BaoAdjustFactorRow,
    BaoAdjustFactorSeries,
)
from stock_a.storage.postgres import source_raw

_FACTOR_TABLES = (
    "source_baostock_adjust_factors",
    "source_baostock_adjust_factor_coverage",
)


def adjust_factor_tables_available(cursor: Any) -> bool:
    """检查 0131 官方复权因子两张核心表是否已在当前 PG 存在。"""
    cursor.execute(
        """
        SELECT count(*)
        FROM information_schema.tables
        WHERE table_schema = 'stock'
          AND table_name = ANY(%s::text[])
        """,
        (list(_FACTOR_TABLES),),
    )
    row = cursor.fetchone()
    return bool(row and int(row[0] or 0) == len(_FACTOR_TABLES))


def require_adjust_factor_tables_available(config: Mapping[str, Any]) -> None:
    """在真正执行新因子/本地 QFQ 生产写入前做早期只读前置检查，缺 0131 表立即明确阻断。"""
    if not isinstance(config, Mapping) or "postgresql" not in config:
        return
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _conn,
        cursor,
        _scope,
    ):
        if not adjust_factor_tables_available(cursor):
            raise BaoAdjustFactorError(
                "ADJUST_FACTOR_MIGRATION_REQUIRED",
                "PG 缺少 0131 官方复权因子表（source_baostock_adjust_factors / "
                "source_baostock_adjust_factor_coverage），禁止无表外采与静默丢弃；"
                "请先经授权应用 migrations/0131_baostock_adjust_factors.sql。",
            )


def read_symbol_adjust_factor_series_in_cursor(
    cursor: Any,
    *,
    symbols: Sequence[str],
) -> dict[str, BaoAdjustFactorSeries]:
    """批量读取指定证券当前已持久化的官方复权因子完整序列与覆盖状态。"""
    norm_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    if not norm_syms or not adjust_factor_tables_available(cursor):
        return {}

    cursor.execute(
        """
        SELECT source_symbol,
               source_code,
               query_start_date,
               factor_query_end_date,
               observed_through_session,
               coverage_status,
               qfq_source_mode,
               event_count,
               latest_divid_operate_date,
               observed_started_at,
               observed_completed_at
        FROM stock.source_baostock_adjust_factor_coverage
        WHERE source_symbol = ANY(%s::text[])
        """,
        (norm_syms,),
    )
    cov_rows = cursor.fetchall()
    if not cov_rows:
        return {}

    cov_by_sym: dict[str, dict[str, Any]] = {}
    event_syms: list[str] = []
    for row in cov_rows:
        sym = str(row[0]).upper()
        cov_by_sym[sym] = {
            "source_symbol": sym,
            "source_code": str(row[1]).lower(),
            "query_start_date": row[2],
            "factor_query_end_date": row[3],
            "observed_through_session": row[4],
            "coverage_status": str(row[5]),
            "qfq_source_mode": str(row[6] or LOCAL_QFQ_SOURCE_MODE),
            "event_count": int(row[7] or 0),
            "latest_divid_operate_date": row[8],
            "observed_started_at": row[9],
            "observed_completed_at": row[10],
        }
        if str(row[5]) == "COMPLETE_EVENTS":
            event_syms.append(sym)

    factors_by_sym: dict[str, list[BaoAdjustFactorRow]] = {
        sym: [] for sym in event_syms
    }
    if event_syms:
        cursor.execute(
            """
            SELECT source_symbol,
                   source_code,
                   divid_operate_date,
                   fore_adjust_factor,
                   back_adjust_factor,
                   adjust_factor
            FROM stock.source_baostock_adjust_factors
            WHERE source_symbol = ANY(%s::text[])
            ORDER BY source_symbol, divid_operate_date ASC
            """,
            (event_syms,),
        )
        for row in cursor.fetchall():
            sym = str(row[0]).upper()
            factors_by_sym.setdefault(sym, []).append(
                BaoAdjustFactorRow(
                    source_symbol=sym,
                    source_code=str(row[1]).lower(),
                    divid_operate_date=row[2],
                    fore_adjust_factor=Decimal(str(row[3])),
                    back_adjust_factor=(
                        Decimal(str(row[4])) if row[4] is not None else None
                    ),
                    adjust_factor=(
                        Decimal(str(row[5])) if row[5] is not None else None
                    ),
                )
            )

    result: dict[str, BaoAdjustFactorSeries] = {}
    for sym, cov in cov_by_sym.items():
        rows_tuple = tuple(factors_by_sym.get(sym, ()))
        # 严格一致性校验：覆盖表记录的 event_count 必须与事件表实际行数一致，否则不视为完整覆盖
        if (
            cov["coverage_status"] == "COMPLETE_EVENTS"
            and len(rows_tuple) != cov["event_count"]
        ):
            continue
        if cov["coverage_status"] == "COMPLETE_NO_EVENTS" and rows_tuple:
            continue
        result[sym] = BaoAdjustFactorSeries(
            source_symbol=sym,
            source_code=cov["source_code"],
            query_start_date=cov["query_start_date"],
            observed_through_session=cov["observed_through_session"],
            coverage_status=cov["coverage_status"],
            rows=rows_tuple,
            observed_started_at=cov["observed_started_at"],
            observed_completed_at=cov["observed_completed_at"],
            query_end_date=cov["factor_query_end_date"],
            qfq_source_mode=cov["qfq_source_mode"],
        )
    return result


def read_symbol_adjust_factor_series(
    config: Mapping[str, Any],
    *,
    symbols: Sequence[str],
) -> dict[str, BaoAdjustFactorSeries]:
    """独立只读事务读取指定证券的官方复权因子完整序列与覆盖状态。"""
    if not symbols:
        return {}
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        return read_symbol_adjust_factor_series_in_cursor(cursor, symbols=symbols)


def read_unreconciled_adjust_factor_series_in_cursor(
    cursor: Any,
    *,
    symbols: Sequence[str] | None = None,
) -> dict[str, BaoAdjustFactorSeries]:
    """只读读取 PG 中尚未完成历史 QFQ 相容性核验/换基（RECONCILE_REQUIRED）的证券因子完整序列。

    利用部分索引 idx_baostock_adj_cov_reconcile_req，日常无事件且已对账时扫描 0 股；
    中断恢复或分段初始化丢失内存 plan 时，可完全依据 PG 实际事实精准找回未完成历史换基股。
    """
    if not adjust_factor_tables_available(cursor):
        return {}
    if symbols is not None:
        norm_syms = sorted(
            {
                str(s).strip().upper()
                for s in symbols
                if isinstance(s, str) and s.strip()
            }
        )
        if not norm_syms:
            return {}
        cursor.execute(
            """
            SELECT source_symbol
            FROM stock.source_baostock_adjust_factor_coverage
            WHERE history_reconcile_status = 'RECONCILE_REQUIRED'
              AND source_symbol = ANY(%s::text[])
            ORDER BY source_symbol
            """,
            (norm_syms,),
        )
    else:
        cursor.execute(
            """
            SELECT source_symbol
            FROM stock.source_baostock_adjust_factor_coverage
            WHERE history_reconcile_status = 'RECONCILE_REQUIRED'
            ORDER BY source_symbol
            """
        )
    pending_syms = [str(r[0]).upper() for r in cursor.fetchall()]
    if not pending_syms:
        return {}
    return read_symbol_adjust_factor_series_in_cursor(cursor, symbols=pending_syms)


def has_unreconciled_adjust_factors_in_cursor(cursor: Any) -> bool:
    """微秒级检查 PG 是否存在尚未完成历史相容性核验/换基的官方因子覆盖。"""
    if not adjust_factor_tables_available(cursor):
        return False
    cursor.execute(
        """
        SELECT 1
        FROM stock.source_baostock_adjust_factor_coverage
        WHERE history_reconcile_status = 'RECONCILE_REQUIRED'
        LIMIT 1
        """
    )
    return cursor.fetchone() is not None


def has_unreconciled_adjust_factors(config: Mapping[str, Any]) -> bool:
    """独立只读事务检查 PG 是否存在未完成历史换基/对账的官方因子覆盖。"""
    if not isinstance(config, Mapping) or "postgresql" not in config:
        return False
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _conn,
        cursor,
        _scope,
    ):
        return has_unreconciled_adjust_factors_in_cursor(cursor)


def has_unadopted_legacy_adjust_factors_in_cursor(
    cursor: Any,
    *,
    cutoff: date,
) -> bool:
    """S13-3 / S14-3：检查 0131 已迁移后是否存在存量 RAW 证券（含活跃股与仅历史存量股）尚未完成官方因子覆盖。

    0131 表未迁移时返回 False（绝不因新表缺失阻断或标脏既有历史业务）。
    多层利用既有索引短路，避免在首次承接前、新增交易日/新股/区间落后时做全历史 GROUP BY 扫大表：
    1) 覆盖表为空 -> O(1) LIMIT 1 核实是否存在 <= cutoff 的 RAW；
    2) 已覆盖区间落后于 [raw_min_d, raw_max_d] -> 仅对越界候选按 (source_symbol, session_date) 主键索引点查；
    3) 最新交易日 raw_max_d 存在未入覆盖表新股 -> 单日反连接毫秒级发现；
    4) 仅当上述全通过时，再用 NOT EXISTS 核实无仅历史存量漏股（零新表/零新索引/不伪造覆盖）。
    """
    if type(cutoff) is not date or not adjust_factor_tables_available(cursor):
        return False
    cursor.execute(
        """
        SELECT count(*)::bigint,
               max(query_start_date),
               min(observed_through_session)
        FROM stock.source_baostock_adjust_factor_coverage
        """
    )
    cov_row = cursor.fetchone()
    cov_count = int(cov_row[0] or 0) if cov_row else 0
    if cov_count == 0:
        cursor.execute(
            """
            SELECT 1
            FROM stock.source_raw_daily
            WHERE session_date <= %s
            LIMIT 1
            """,
            (cutoff,),
        )
        return cursor.fetchone() is not None

    max_cov_start = cov_row[1] if cov_row else None
    min_cov_obs = cov_row[2] if cov_row else None
    cursor.execute(
        """
        SELECT min(session_date), max(session_date)
        FROM stock.source_raw_daily
        WHERE session_date <= %s
        """,
        (cutoff,),
    )
    raw_bounds = cursor.fetchone()
    if not raw_bounds or raw_bounds[0] is None or raw_bounds[1] is None:
        return False
    raw_min_d, raw_max_d = raw_bounds[0], raw_bounds[1]

    if (type(max_cov_start) is date and max_cov_start > raw_min_d) or (
        type(min_cov_obs) is date and min_cov_obs < raw_max_d
    ):
        cursor.execute(
            """
            SELECT 1
            FROM stock.source_baostock_adjust_factor_coverage c
            WHERE (c.query_start_date > %s AND EXISTS (
                       SELECT 1 FROM stock.source_raw_daily r
                       WHERE r.source_symbol = c.source_symbol
                         AND r.session_date < c.query_start_date
                   ))
               OR (c.observed_through_session < %s AND EXISTS (
                       SELECT 1 FROM stock.source_raw_daily r
                       WHERE r.source_symbol = c.source_symbol
                         AND r.session_date > c.observed_through_session
                         AND r.session_date <= %s
                   ))
            LIMIT 1
            """,
            (raw_min_d, raw_max_d, cutoff),
        )
        if cursor.fetchone() is not None:
            return True

    # 检查最新日是否存在未入覆盖表的新股（利用 source_raw_daily_session_symbol_idx，毫秒级）
    cursor.execute(
        """
        SELECT 1
        FROM stock.source_raw_daily r
        WHERE r.session_date = %s
          AND NOT EXISTS (
              SELECT 1
              FROM stock.source_baostock_adjust_factor_coverage c
              WHERE c.source_symbol = r.source_symbol
          )
        LIMIT 1
        """,
        (raw_max_d,),
    )
    if cursor.fetchone() is not None:
        return True

    # 兜底核证历史仅存量证券无遗漏（仅在全池看似已覆盖时执行，无需 GROUP BY 聚合）
    cursor.execute(
        """
        SELECT 1
        FROM stock.source_raw_daily r
        WHERE r.session_date <= %s
          AND NOT EXISTS (
              SELECT 1
              FROM stock.source_baostock_adjust_factor_coverage c
              WHERE c.source_symbol = r.source_symbol
          )
        LIMIT 1
        """,
        (cutoff,),
    )
    return cursor.fetchone() is not None


def has_unadopted_legacy_adjust_factors(
    config: Mapping[str, Any],
    *,
    cutoff: date,
) -> bool:
    """独立只读事务检查是否存在尚未完成首次官方因子承接的存量证券。"""
    if (
        type(cutoff) is not date
        or not isinstance(config, Mapping)
        or "postgresql" not in config
    ):
        return False
    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _conn,
        cursor,
        _scope,
    ):
        return has_unadopted_legacy_adjust_factors_in_cursor(cursor, cutoff=cutoff)


def mark_adjust_factor_reconcile_required_in_cursor(
    cursor: Any,
    *,
    symbols: Sequence[str],
) -> int:
    """S13-1：RAW 实际业务字段发生修订且未同批重写 QFQ 时，同事务将已覆盖证券标为 RECONCILE_REQUIRED。

    仅更新覆盖表中已存在且当前为 RECONCILED 的行，严禁为未覆盖证券伪造覆盖行；
    0131 表未迁移时优雅返回 0（由同事务 BAOSTOCK_QFQ 台账 PENDING 兜底）。
    """
    norm_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    if not norm_syms or not adjust_factor_tables_available(cursor):
        return 0
    cursor.execute(
        """
        UPDATE stock.source_baostock_adjust_factor_coverage
        SET history_reconcile_status = 'RECONCILE_REQUIRED',
            updated_at = now()
        WHERE source_symbol = ANY(%s::text[])
          AND history_reconcile_status = 'RECONCILED'
        """,
        (norm_syms,),
    )
    return int(cursor.rowcount or 0)


def mark_adjust_factor_history_reconciled_in_cursor(
    cursor: Any,
    *,
    series_by_symbol: Mapping[str, BaoAdjustFactorSeries],
) -> int:
    """将已核实与 PG 历史 QFQ 完全一致的 RECONCILE_REQUIRED 证券原子标记为 RECONCILED。

    校验 observed_through_session 与 event_count 一致，避免覆盖并发新写入的因子事件。
    """
    if not series_by_symbol or not adjust_factor_tables_available(cursor):
        return 0
    ordered_items = sorted(series_by_symbol.items())
    if len(ordered_items) > 1 and hasattr(cursor, "executemany"):
        syms_arr = [str(sym).strip().upper() for sym, _ in ordered_items]
        obs_arr = [series.observed_through_session for _, series in ordered_items]
        cnt_arr = [len(series.rows) for _, series in ordered_items]
        cursor.execute(
            """
            UPDATE stock.source_baostock_adjust_factor_coverage AS c
            SET history_reconcile_status = 'RECONCILED',
                updated_at = now()
            FROM unnest(%s::text[], %s::date[], %s::integer[]) AS v(sym, obs, cnt)
            WHERE c.source_symbol = v.sym
              AND c.history_reconcile_status = 'RECONCILE_REQUIRED'
              AND c.observed_through_session = v.obs
              AND c.event_count = v.cnt
            """,
            (syms_arr, obs_arr, cnt_arr),
        )
        return int(cursor.rowcount or 0)
    marked = 0
    for sym, series in ordered_items:
        sym_u = str(sym).strip().upper()
        cursor.execute(
            """
            UPDATE stock.source_baostock_adjust_factor_coverage
            SET history_reconcile_status = 'RECONCILED',
                updated_at = now()
            WHERE source_symbol = %s
              AND history_reconcile_status = 'RECONCILE_REQUIRED'
              AND observed_through_session = %s
              AND event_count = %s
            """,
            (sym_u, series.observed_through_session, len(series.rows)),
        )
        marked += int(cursor.rowcount or 0)
    return marked


def persist_symbol_adjust_factor_series_in_cursor(
    cursor: Any,
    *,
    series_list: Sequence[BaoAdjustFactorSeries],
    source_capture_id: int,
    mark_reconciled: bool = False,
) -> dict[str, Any]:
    """在当前写事务内原子替换每只证券的官方复权因子事件与覆盖状态（单一有效基准，严禁较旧请求降级）。

    S08 历史相容性状态语义：
    - 首次写入新覆盖或因子事件序列（divid_operate_date, fore_adjust_factor）发生任何变更时，
      强制落库为 RECONCILE_REQUIRED（除非本次调用本身就是已完成历史换基的同事务写入 mark_reconciled=True）；
    - 事件序列未变化且非换基事务时，保留原 history_reconcile_status（绝不洗白上次中断留下的 RECONCILE_REQUIRED）。
    """
    if not series_list:
        return {
            "symbols_written": 0,
            "factor_rows_written": 0,
            "downgrade_skipped": 0,
            "changed_event_symbols": (),
            "reconcile_required_symbols": (),
        }
    if not adjust_factor_tables_available(cursor):
        raise BaoAdjustFactorError(
            "ADJUST_FACTOR_MIGRATION_REQUIRED",
            "PG 缺少 0131 官方复权因子表，请先经授权应用 migrations/0131_baostock_adjust_factors.sql。",
        )

    symbols_written = 0
    factor_rows_written = 0
    downgrade_skipped = 0
    changed_event_symbols: list[str] = []
    reconcile_required_symbols: list[str] = []

    use_batch = len(series_list) > 1 and hasattr(cursor, "executemany")
    existing_cov_by_sym: dict[str, tuple[Any, ...]] = {}
    existing_sig_by_sym: dict[str, list[tuple[date, Decimal]]] = {}
    if use_batch:
        batch_syms = sorted({s.source_symbol for s in series_list})
        cursor.execute(
            """
            SELECT source_symbol, observed_through_session, query_start_date, history_reconcile_status
            FROM stock.source_baostock_adjust_factor_coverage
            WHERE source_symbol = ANY(%s::text[])
            ORDER BY source_symbol
            FOR UPDATE
            """,
            (batch_syms,),
        )
        for row in cursor.fetchall():
            existing_cov_by_sym[str(row[0]).upper()] = (row[1], row[2], row[3])
        if existing_cov_by_sym:
            cursor.execute(
                """
                SELECT source_symbol, divid_operate_date, fore_adjust_factor
                FROM stock.source_baostock_adjust_factors
                WHERE source_symbol = ANY(%s::text[])
                ORDER BY source_symbol, divid_operate_date ASC
                """,
                (sorted(existing_cov_by_sym),),
            )
            for row in cursor.fetchall():
                existing_sig_by_sym.setdefault(str(row[0]).upper(), []).append(
                    (row[1], Decimal(str(row[2])))
                )

    batch_factor_rows: list[tuple[Any, ...]] = []
    batch_cov_rows: list[tuple[Any, ...]] = []
    batch_clear_all_syms: list[str] = []

    for series in series_list:
        started_at = series.observed_started_at or series.observed_completed_at
        completed_at = series.observed_completed_at
        if started_at is None or completed_at is None or completed_at < started_at:
            raise BaoAdjustFactorError(
                "FACTOR_OBSERVED_CLOCK_INVALID",
                f"{series.source_symbol} 官方复权因子缺少合法捕获起止时钟",
            )
        # S07-3 防降级与防截短守卫：锁行核对已有覆盖基准，绝不允许较旧观察日或更晚起始日截短已有合法覆盖
        if use_batch:
            existing_cov = existing_cov_by_sym.get(series.source_symbol)
        else:
            cursor.execute(
                """
                SELECT observed_through_session, query_start_date, history_reconcile_status
                FROM stock.source_baostock_adjust_factor_coverage
                WHERE source_symbol = %s
                FOR UPDATE
                """,
                (series.source_symbol,),
            )
            existing_cov = cursor.fetchone()
        if existing_cov is not None and (
            existing_cov[0] > series.observed_through_session
            or series.query_start_date > existing_cov[1]
        ):
            downgrade_skipped += 1
            continue

        # 精确比对已有因子事件序列 (divid_operate_date, fore_adjust_factor)，判定是否存在真实事件变更/修订
        events_changed = existing_cov is None
        existing_dates: set[date] = set()
        if existing_cov is not None:
            if use_batch:
                existing_sig = tuple(existing_sig_by_sym.get(series.source_symbol, ()))
            else:
                cursor.execute(
                    """
                    SELECT divid_operate_date, fore_adjust_factor
                    FROM stock.source_baostock_adjust_factors
                    WHERE source_symbol = %s
                    ORDER BY divid_operate_date ASC
                    """,
                    (series.source_symbol,),
                )
                existing_sig = tuple(
                    (r[0], Decimal(str(r[1]))) for r in cursor.fetchall()
                )
            existing_dates = {d for d, _ in existing_sig}
            incoming_sig = tuple(
                (r.divid_operate_date, r.fore_adjust_factor) for r in series.rows
            )
            events_changed = existing_sig != incoming_sig
            if events_changed:
                changed_event_symbols.append(series.source_symbol)

        if mark_reconciled:
            target_reconcile_status = "RECONCILED"
        elif events_changed:
            target_reconcile_status = "RECONCILE_REQUIRED"
        else:
            prev_rec_st = (
                str(existing_cov[2])
                if existing_cov is not None
                and len(existing_cov) >= 3
                and existing_cov[2]
                else "RECONCILE_REQUIRED"
            )
            target_reconcile_status = (
                "RECONCILED" if prev_rec_st == "RECONCILED" else "RECONCILE_REQUIRED"
            )
        if target_reconcile_status == "RECONCILE_REQUIRED":
            reconcile_required_symbols.append(series.source_symbol)

        query_end_d = series.query_end_date or series.observed_through_session
        new_dates = [r.divid_operate_date for r in series.rows]
        if use_batch:
            if new_dates:
                if existing_dates - set(new_dates):
                    cursor.execute(
                        """
                        DELETE FROM stock.source_baostock_adjust_factors
                        WHERE source_symbol = %s
                          AND NOT (divid_operate_date = ANY(%s::date[]))
                        """,
                        (series.source_symbol, new_dates),
                    )
                for row in series.rows:
                    batch_factor_rows.append(
                        (
                            series.source_symbol,
                            series.source_code,
                            row.divid_operate_date,
                            row.fore_adjust_factor,
                            row.back_adjust_factor,
                            row.adjust_factor,
                            source_capture_id,
                            series.observed_through_session,
                            completed_at,
                        )
                    )
                    factor_rows_written += 1
            elif existing_dates:
                batch_clear_all_syms.append(series.source_symbol)

            latest_op = series.rows[-1].divid_operate_date if series.rows else None
            batch_cov_rows.append(
                (
                    series.source_symbol,
                    series.source_code,
                    series.query_start_date,
                    query_end_d,
                    series.observed_through_session,
                    series.coverage_status,
                    target_reconcile_status,
                    series.qfq_source_mode,
                    len(series.rows),
                    latest_op,
                    source_capture_id,
                    started_at,
                    completed_at,
                )
            )
            symbols_written += 1
            continue

        if new_dates:
            cursor.execute(
                """
                DELETE FROM stock.source_baostock_adjust_factors
                WHERE source_symbol = %s
                  AND NOT (divid_operate_date = ANY(%s::date[]))
                """,
                (series.source_symbol, new_dates),
            )
            for row in series.rows:
                cursor.execute(
                    """
                    INSERT INTO stock.source_baostock_adjust_factors
                      (source_symbol, source_code, divid_operate_date,
                       fore_adjust_factor, back_adjust_factor, adjust_factor,
                       source_capture_id, observed_through_session,
                       observed_completed_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                    ON CONFLICT (source_symbol, divid_operate_date)
                    DO UPDATE SET
                        source_code = EXCLUDED.source_code,
                        fore_adjust_factor = EXCLUDED.fore_adjust_factor,
                        back_adjust_factor = EXCLUDED.back_adjust_factor,
                        adjust_factor = EXCLUDED.adjust_factor,
                        source_capture_id = EXCLUDED.source_capture_id,
                        observed_through_session = EXCLUDED.observed_through_session,
                        observed_completed_at = EXCLUDED.observed_completed_at,
                        updated_at = now()
                    """,
                    (
                        series.source_symbol,
                        series.source_code,
                        row.divid_operate_date,
                        row.fore_adjust_factor,
                        row.back_adjust_factor,
                        row.adjust_factor,
                        source_capture_id,
                        series.observed_through_session,
                        completed_at,
                    ),
                )
                factor_rows_written += 1
        else:
            cursor.execute(
                """
                DELETE FROM stock.source_baostock_adjust_factors
                WHERE source_symbol = %s
                """,
                (series.source_symbol,),
            )

        latest_op = series.rows[-1].divid_operate_date if series.rows else None
        cursor.execute(
            """
            INSERT INTO stock.source_baostock_adjust_factor_coverage
              (source_symbol, source_code, query_start_date,
               factor_query_end_date, observed_through_session, coverage_status,
               history_reconcile_status, qfq_source_mode, event_count,
               latest_divid_operate_date, source_capture_id,
               observed_started_at, observed_completed_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (source_symbol)
            DO UPDATE SET
                source_code = EXCLUDED.source_code,
                query_start_date = LEAST(
                    stock.source_baostock_adjust_factor_coverage.query_start_date,
                    EXCLUDED.query_start_date
                ),
                factor_query_end_date = GREATEST(
                    stock.source_baostock_adjust_factor_coverage.factor_query_end_date,
                    EXCLUDED.factor_query_end_date
                ),
                observed_through_session = GREATEST(
                    stock.source_baostock_adjust_factor_coverage.observed_through_session,
                    EXCLUDED.observed_through_session
                ),
                coverage_status = EXCLUDED.coverage_status,
                history_reconcile_status = EXCLUDED.history_reconcile_status,
                qfq_source_mode = EXCLUDED.qfq_source_mode,
                event_count = EXCLUDED.event_count,
                latest_divid_operate_date = EXCLUDED.latest_divid_operate_date,
                source_capture_id = EXCLUDED.source_capture_id,
                observed_started_at = EXCLUDED.observed_started_at,
                observed_completed_at = EXCLUDED.observed_completed_at,
                updated_at = now()
            """,
            (
                series.source_symbol,
                series.source_code,
                series.query_start_date,
                query_end_d,
                series.observed_through_session,
                series.coverage_status,
                target_reconcile_status,
                series.qfq_source_mode,
                len(series.rows),
                latest_op,
                source_capture_id,
                started_at,
                completed_at,
            ),
        )
        symbols_written += 1

    if use_batch:
        if batch_clear_all_syms:
            cursor.execute(
                """
                DELETE FROM stock.source_baostock_adjust_factors
                WHERE source_symbol = ANY(%s::text[])
                """,
                (batch_clear_all_syms,),
            )
        if batch_factor_rows:
            cursor.executemany(
                """
                INSERT INTO stock.source_baostock_adjust_factors
                  (source_symbol, source_code, divid_operate_date,
                   fore_adjust_factor, back_adjust_factor, adjust_factor,
                   source_capture_id, observed_through_session,
                   observed_completed_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (source_symbol, divid_operate_date)
                DO UPDATE SET
                    source_code = EXCLUDED.source_code,
                    fore_adjust_factor = EXCLUDED.fore_adjust_factor,
                    back_adjust_factor = EXCLUDED.back_adjust_factor,
                    adjust_factor = EXCLUDED.adjust_factor,
                    source_capture_id = EXCLUDED.source_capture_id,
                    observed_through_session = EXCLUDED.observed_through_session,
                    observed_completed_at = EXCLUDED.observed_completed_at,
                    updated_at = now()
                """,
                batch_factor_rows,
            )
        if batch_cov_rows:
            cursor.executemany(
                """
                INSERT INTO stock.source_baostock_adjust_factor_coverage
                  (source_symbol, source_code, query_start_date,
                   factor_query_end_date, observed_through_session, coverage_status,
                   history_reconcile_status, qfq_source_mode, event_count,
                   latest_divid_operate_date, source_capture_id,
                   observed_started_at, observed_completed_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (source_symbol)
                DO UPDATE SET
                    source_code = EXCLUDED.source_code,
                    query_start_date = LEAST(
                        stock.source_baostock_adjust_factor_coverage.query_start_date,
                        EXCLUDED.query_start_date
                    ),
                    factor_query_end_date = GREATEST(
                        stock.source_baostock_adjust_factor_coverage.factor_query_end_date,
                        EXCLUDED.factor_query_end_date
                    ),
                    observed_through_session = GREATEST(
                        stock.source_baostock_adjust_factor_coverage.observed_through_session,
                        EXCLUDED.observed_through_session
                    ),
                    coverage_status = EXCLUDED.coverage_status,
                    history_reconcile_status = EXCLUDED.history_reconcile_status,
                    qfq_source_mode = EXCLUDED.qfq_source_mode,
                    event_count = EXCLUDED.event_count,
                    latest_divid_operate_date = EXCLUDED.latest_divid_operate_date,
                    source_capture_id = EXCLUDED.source_capture_id,
                    observed_started_at = EXCLUDED.observed_started_at,
                    observed_completed_at = EXCLUDED.observed_completed_at,
                    updated_at = now()
                """,
                batch_cov_rows,
            )

    return {
        "symbols_written": symbols_written,
        "factor_rows_written": factor_rows_written,
        "downgrade_skipped": downgrade_skipped,
        "changed_event_symbols": tuple(sorted(changed_event_symbols)),
        "reconcile_required_symbols": tuple(sorted(reconcile_required_symbols)),
    }


def advance_no_event_factor_coverage_in_cursor(
    cursor: Any,
    *,
    symbols: Sequence[str],
    through_session: date,
    source_capture_id: int,
    observed_started_at: datetime,
    observed_completed_at: datetime,
) -> int:
    """对按日清单确证无新除权的已覆盖股票，单调推进 observed_through_session，避免重拉单股因子。"""
    norm_syms = sorted(
        {str(s).strip().upper() for s in symbols if isinstance(s, str) and s.strip()}
    )
    if not norm_syms:
        return 0
    if not adjust_factor_tables_available(cursor):
        raise BaoAdjustFactorError(
            "ADJUST_FACTOR_MIGRATION_REQUIRED",
            "PG 缺少 0131 官方复权因子表，请先经授权应用 migrations/0131_baostock_adjust_factors.sql。",
        )
    cursor.execute(
        """
        UPDATE stock.source_baostock_adjust_factor_coverage
        SET observed_through_session = GREATEST(observed_through_session, %s),
            factor_query_end_date = GREATEST(factor_query_end_date, %s),
            qfq_source_mode = %s,
            source_capture_id = %s,
            observed_started_at = %s,
            observed_completed_at = %s,
            updated_at = now()
        WHERE source_symbol = ANY(%s::text[])
          AND observed_through_session < %s
        """,
        (
            through_session,
            through_session,
            LOCAL_QFQ_SOURCE_MODE,
            source_capture_id,
            observed_started_at,
            observed_completed_at,
            norm_syms,
            through_session,
        ),
    )
    updated = int(cursor.rowcount or 0)
    if updated > 0:
        cursor.execute(
            """
            UPDATE stock.source_baostock_adjust_factors
            SET observed_through_session = GREATEST(observed_through_session, %s),
                observed_completed_at = %s,
                updated_at = now()
            WHERE source_symbol = ANY(%s::text[])
              AND observed_through_session < %s
            """,
            (through_session, observed_completed_at, norm_syms, through_session),
        )
    return updated


def plan_legacy_qfq_factor_adoption(
    config: Mapping[str, Any],
    *,
    target_session: date | None = None,
) -> dict[str, Any]:
    """只读核查存量合法 RAW/QFQ 的官方因子承接范围与预计请求成本（不改动任何数据）。

    原则：
    - 存量已有合法 QFQ 历史不因新增因子表尚未初始化而失效；
    - 仅统计当前活跃/存量证券中缺少 0131 因子覆盖的清单，用于授权后的首次有界单股因子补齐与同基准对账。
    """
    with source_raw._transaction(config, write=False, statement_timeout_ms=60000) as (
        _conn,
        cursor,
        _scope,
    ):
        tables_ready = adjust_factor_tables_available(cursor)
        cursor.execute(
            """
            SELECT source_symbol,
                   min(session_date),
                   max(session_date),
                   count(*),
                   count(*) FILTER (WHERE qfq_close IS NOT NULL)
            FROM stock.source_raw_daily
            GROUP BY source_symbol
            ORDER BY source_symbol
            """
        )
        sym_agg_rows = cursor.fetchall()
        all_stored_syms = [str(r[0]).upper() for r in sym_agg_rows if r[0] is not None]
        all_sym_cnt = len(all_stored_syms)
        min_d = min((r[1] for r in sym_agg_rows if r[1] is not None), default=None)
        max_d = max((r[2] for r in sym_agg_rows if r[2] is not None), default=None)
        total_rows = sum(int(r[3] or 0) for r in sym_agg_rows)
        qfq_rows = sum(int(r[4] or 0) for r in sym_agg_rows)
        cursor.execute(
            """
            SELECT count(DISTINCT session_date)
            FROM stock.source_raw_daily
            """
        )
        day_cnt = int((cursor.fetchone() or (0,))[0] or 0)
        eff_target = target_session or max_d

        active_syms: list[str] = []
        if eff_target is not None:
            cursor.execute(
                """
                SELECT DISTINCT source_symbol
                FROM stock.source_raw_daily
                WHERE session_date = %s
                ORDER BY source_symbol
                """,
                (eff_target,),
            )
            active_syms = [str(r[0]).upper() for r in cursor.fetchall()]
        active_set = set(active_syms)
        hist_only_syms = [s for s in all_stored_syms if s not in active_set]

        covered_syms: set[str] = set()
        if tables_ready and all_stored_syms:
            cursor.execute(
                """
                SELECT source_symbol
                FROM stock.source_baostock_adjust_factor_coverage
                WHERE source_symbol = ANY(%s::text[])
                """,
                (all_stored_syms,),
            )
            covered_syms = {str(r[0]).upper() for r in cursor.fetchall()}

        missing_active = [s for s in active_syms if s not in covered_syms]
        missing_hist_only = [s for s in hist_only_syms if s not in covered_syms]
        missing_all_stored = [s for s in all_stored_syms if s not in covered_syms]
        est_active_calls = len(missing_active)
        est_all_calls = len(missing_all_stored)
        # 仅为单股 query_adjust_factor 网络延时估算（同会话长连接约 0.10–0.15 s/次），非全链入库实测
        est_seconds_low = round(est_active_calls * 0.10, 1)
        est_seconds_high = round(est_active_calls * 0.15, 1)
        return {
            "migration_0131_applied": tables_ready,
            "stored_history_start": min_d.isoformat() if min_d else None,
            "stored_history_end": max_d.isoformat() if max_d else None,
            "stored_session_count": int(day_cnt or 0),
            "stored_distinct_symbols": int(all_sym_cnt or 0),
            "stored_total_rows": int(total_rows or 0),
            "stored_qfq_rows": int(qfq_rows or 0),
            "reference_session": eff_target.isoformat() if eff_target else None,
            "active_symbols_on_reference_session": len(active_syms),
            "historical_only_symbols_count": len(hist_only_syms),
            "already_covered_symbols": len(covered_syms),
            "missing_factor_coverage_symbols": len(missing_active),
            "missing_historical_only_symbols": len(missing_hist_only),
            "missing_all_stored_symbols": len(missing_all_stored),
            "estimated_initial_factor_api_calls": est_active_calls,
            "estimated_all_stored_factor_api_calls": est_all_calls,
            "estimated_initial_seconds_range": [est_seconds_low, est_seconds_high],
            "estimation_basis": "SINGLE_SYMBOL_API_LATENCY_ONLY_NOT_END_TO_END",
            "legacy_qfq_preserved_without_reset": True,
        }
