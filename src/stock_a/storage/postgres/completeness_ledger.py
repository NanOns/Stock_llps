"""双层数据完整度记录表（Data Completeness Ledger）唯一读写实现。

提供 `stock.source_session_completeness` 与 `stock.module_session_completeness` 的
同事务写入、精准 `(source_symbol, session_date)` 除权脏边标记、同事务失效标 `STALE`
及统一完成谓词读取，严禁在其它模块复制平行读写层。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

from . import source_raw

SOURCE_DOMAINS = frozenset(
    {
        "BAOSTOCK_RAW",
        "BAOSTOCK_QFQ",
        "BAOSTOCK_UNIVERSE",
        "BAOSTOCK_STOCK_BASIC",
        "BAOSTOCK_MARKET_INDICES",
        "TDX_SECTOR_MEMBERS",
    }
)
SOURCE_STATUSES = frozenset({"COMPLETE", "INCOMPLETE", "STALE"})
EXDIV_CHECK_STATUSES = frozenset(
    {"NOT_APPLICABLE", "PENDING", "CLEAN", "REBASE_REQUIRED"}
)
MODULE_STATUSES = frozenset({"COMPLETE", "INCOMPLETE", "NOT_DUE", "STALE"})
DUE_CUTOFF_MODULES = frozenset(
    {
        "FORWARD_PATH",
        "SECTOR_FOLLOWUP",
        "FORMAL_STRUCTURE_EVENTS",
        "FORMAL_BENCHMARK_M5",
        "FORMAL_COHORT",
        "FEP_BASELINE",
    }
)


def upsert_source_session_completeness_in_cursor(
    cursor: Any,
    *,
    source_domain: str,
    session_date: date,
    completeness_status: str,
    expected_entity_count: int | None = None,
    actual_entity_count: int = 0,
    exdiv_check_status: str | None = None,
    exdiv_pending_symbol_count: int = 0,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    industry_completeness_status: str | None = None,
    concept_completeness_status: str | None = None,
    calendar_revision: str | None = None,
    invalidated_reason: str | None = None,
    preserve_clean_exdiv: bool = False,
) -> None:
    """在既有 PG 写事务内 UPSERT 第一层来源域完整度状态。"""
    if source_domain not in SOURCE_DOMAINS:
        raise ValueError(f"非法 source_domain: {source_domain}")
    if completeness_status not in SOURCE_STATUSES:
        raise ValueError(f"非法 completeness_status: {completeness_status}")
    if type(session_date) is not date:
        raise ValueError("session_date 必须为 datetime.date")

    if source_domain == "BAOSTOCK_QFQ":
        eff_exdiv = exdiv_check_status or "PENDING"
        if eff_exdiv == "NOT_APPLICABLE" or eff_exdiv not in EXDIV_CHECK_STATUSES:
            raise ValueError(f"BAOSTOCK_QFQ 非法 exdiv_check_status: {eff_exdiv}")
        eff_exdiv_cnt = max(0, int(exdiv_pending_symbol_count or 0))
    else:
        eff_exdiv = "NOT_APPLICABLE"
        eff_exdiv_cnt = 0

    if source_domain != "TDX_SECTOR_MEMBERS":
        ind_sid = None
        con_sid = None
        ind_st = None
        con_st = None
    else:
        ind_sid = (
            int(industry_snapshot_id) if industry_snapshot_id is not None else None
        )
        con_sid = int(concept_snapshot_id) if concept_snapshot_id is not None else None
        ind_st = industry_completeness_status
        con_st = concept_completeness_status

    eff_reason = None if completeness_status == "COMPLETE" else invalidated_reason

    exdiv_update_sql = (
        """exdiv_check_status = CASE
               WHEN stock.source_session_completeness.exdiv_check_status = 'CLEAN'
                AND EXCLUDED.exdiv_check_status = 'PENDING'
               THEN 'CLEAN'
               ELSE EXCLUDED.exdiv_check_status
           END"""
        if preserve_clean_exdiv and source_domain == "BAOSTOCK_QFQ"
        else "exdiv_check_status = EXCLUDED.exdiv_check_status"
    )

    cursor.execute(
        f"""INSERT INTO stock.source_session_completeness (
                source_domain,
                session_date,
                completeness_status,
                expected_entity_count,
                actual_entity_count,
                exdiv_check_status,
                exdiv_pending_symbol_count,
                industry_snapshot_id,
                concept_snapshot_id,
                industry_completeness_status,
                concept_completeness_status,
                calendar_revision,
                invalidated_reason,
                last_verified_at,
                updated_at
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                clock_timestamp(), clock_timestamp()
            )
            ON CONFLICT (source_domain, session_date) DO UPDATE SET
                completeness_status = EXCLUDED.completeness_status,
                expected_entity_count = EXCLUDED.expected_entity_count,
                actual_entity_count = EXCLUDED.actual_entity_count,
                {exdiv_update_sql},
                exdiv_pending_symbol_count = EXCLUDED.exdiv_pending_symbol_count,
                industry_snapshot_id = EXCLUDED.industry_snapshot_id,
                concept_snapshot_id = EXCLUDED.concept_snapshot_id,
                industry_completeness_status = EXCLUDED.industry_completeness_status,
                concept_completeness_status = EXCLUDED.concept_completeness_status,
                calendar_revision = COALESCE(
                    EXCLUDED.calendar_revision,
                    stock.source_session_completeness.calendar_revision
                ),
                invalidated_reason = EXCLUDED.invalidated_reason,
                last_verified_at = CASE
                    WHEN EXCLUDED.completeness_status = 'COMPLETE'
                    THEN clock_timestamp()
                    ELSE stock.source_session_completeness.last_verified_at
                END,
                updated_at = clock_timestamp()""",
        (
            source_domain,
            session_date,
            completeness_status,
            (int(expected_entity_count) if expected_entity_count is not None else None),
            max(0, int(actual_entity_count or 0)),
            eff_exdiv,
            eff_exdiv_cnt,
            ind_sid,
            con_sid,
            ind_st,
            con_st,
            calendar_revision,
            eff_reason,
        ),
    )


def mark_qfq_exdiv_dirty_edges_in_cursor(
    cursor: Any,
    *,
    dirty_symbol_dates: Sequence[tuple[str, date]],
    reason: str = "QFQ_EDGE_CHANGED",
) -> tuple[date, ...]:
    """根据精确 `(source_symbol, session_date)` 变更边同事务标记受影响日 `exdiv_check_status='PENDING'`。

    闭合跨多日停牌反例：对每个改变除权比较依据的 `(symbol, d)`，同时标记：
    1. `d` 本日（若为合格有效 Bar 或处于当前批次变动边）；
    2. 该股在 `d` 之后的紧邻下一个合格有效交易 Bar 所在日期（利用索引 `ORDER BY session_date ASC LIMIT 1`）。
    """
    normalized: list[tuple[str, date]] = sorted(
        {
            (str(sym).strip().upper(), d)
            for sym, d in dirty_symbol_dates
            if sym and type(d) is date
        }
    )
    if not normalized:
        return ()

    syms = [pair[0] for pair in normalized]
    dates = [pair[1] for pair in normalized]

    # 1. 仅标记本日确实为合格有效交易 Bar 的日期，以及所有受影响 (sym, d) 之后的紧邻下一个合格有效交易 Bar 日期
    cursor.execute(
        """
        WITH dirty_edges(source_symbol, session_date) AS (
            SELECT * FROM unnest(%s::text[], %s::date[])
        ),
        present_self AS (
            SELECT DISTINCT d.session_date
            FROM dirty_edges e
            JOIN stock.source_raw_daily d
              ON d.source_symbol = e.source_symbol
             AND d.session_date = e.session_date
            WHERE d.bar_status = 'TARGET_PRESENT'
              AND d.qfq_bar_status = 'TARGET_PRESENT'
              AND d.raw_close_quality = 'OBSERVED'
              AND d.qfq_close_quality = 'OBSERVED'
              AND d.raw_close > 0
              AND d.qfq_close > 0
              AND (d.qfq_tradestatus_value IS NULL OR d.qfq_tradestatus_value::text <> '0')
        ),
        next_valid AS (
            SELECT DISTINCT nxt.session_date
            FROM dirty_edges e
            CROSS JOIN LATERAL (
                SELECT d.session_date
                FROM stock.source_raw_daily d
                WHERE d.source_symbol = e.source_symbol
                  AND d.session_date > e.session_date
                  AND d.bar_status = 'TARGET_PRESENT'
                  AND d.qfq_bar_status = 'TARGET_PRESENT'
                  AND d.raw_close_quality = 'OBSERVED'
                  AND d.qfq_close_quality = 'OBSERVED'
                  AND d.raw_close > 0
                  AND d.qfq_close > 0
                  AND (d.qfq_tradestatus_value IS NULL OR d.qfq_tradestatus_value::text <> '0')
                ORDER BY d.session_date ASC
                LIMIT 1
            ) nxt
        )
        SELECT session_date FROM present_self
        UNION
        SELECT session_date FROM next_valid
        ORDER BY session_date
        """,
        (syms, dates),
    )
    affected_dates = tuple(row[0] for row in cursor.fetchall() if type(row[0]) is date)
    if not affected_dates:
        return ()

    cursor.execute(
        """INSERT INTO stock.source_session_completeness (
               source_domain,
               session_date,
               completeness_status,
               actual_entity_count,
               exdiv_check_status,
               exdiv_pending_symbol_count,
               invalidated_reason,
               last_verified_at,
               updated_at
           )
           SELECT 'BAOSTOCK_QFQ',
                  d,
                  'INCOMPLETE',
                  0,
                  'PENDING',
                  0,
                  %s,
                  clock_timestamp(),
                  clock_timestamp()
           FROM unnest(%s::date[]) AS d
           ON CONFLICT (source_domain, session_date) DO UPDATE SET
               exdiv_check_status = 'PENDING',
               exdiv_pending_symbol_count = 0,
               updated_at = clock_timestamp()""",
        (reason, list(affected_dates)),
    )
    return affected_dates


def update_qfq_exdiv_check_status_in_cursor(
    cursor: Any,
    *,
    session_dates: Sequence[date],
    exdiv_check_status: str,
    exdiv_pending_symbol_count_by_session: Mapping[date, int] | None = None,
) -> None:
    """更新 BAOSTOCK_QFQ 日级除权检测状态（仅当日全股检测闭合后才可置 CLEAN）。"""
    if exdiv_check_status not in {"PENDING", "CLEAN", "REBASE_REQUIRED"}:
        raise ValueError(f"非法 BAOSTOCK_QFQ exdiv_check_status: {exdiv_check_status}")
    ordered = sorted({d for d in session_dates if type(d) is date})
    if not ordered:
        return
    cnt_map = exdiv_pending_symbol_count_by_session or {}
    counts = [
        0 if exdiv_check_status == "CLEAN" else max(0, int(cnt_map.get(d, 0) or 0))
        for d in ordered
    ]
    cursor.execute(
        """UPDATE stock.source_session_completeness AS s
           SET exdiv_check_status = %s,
               exdiv_pending_symbol_count = v.cnt,
               updated_at = clock_timestamp()
           FROM unnest(%s::date[], %s::integer[]) AS v(session_date, cnt)
           WHERE s.source_domain = 'BAOSTOCK_QFQ'
             AND s.session_date = v.session_date""",
        (exdiv_check_status, ordered, counts),
    )


def read_source_session_completeness_in_cursor(
    cursor: Any,
    *,
    source_domain: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
) -> dict[date, dict[str, Any]]:
    """在既有事务内读取指定第一层来源域的完成状态记录。"""
    if source_domain not in SOURCE_DOMAINS:
        raise ValueError(f"非法 source_domain: {source_domain}")
    conds = ["source_domain = %s"]
    params: list[Any] = [source_domain]
    if sessions is not None:
        ordered = sorted({d for d in sessions if type(d) is date})
        if not ordered:
            return {}
        conds.append("session_date = ANY(%s::date[])")
        params.append(ordered)
    if cutoff is not None:
        conds.append("session_date <= %s")
        params.append(cutoff)
    cursor.execute(
        f"""SELECT session_date,
                   completeness_status,
                   expected_entity_count,
                   actual_entity_count,
                   exdiv_check_status,
                   exdiv_pending_symbol_count,
                   industry_snapshot_id,
                   concept_snapshot_id,
                   industry_completeness_status,
                   concept_completeness_status,
                   calendar_revision,
                   invalidated_reason,
                   last_verified_at,
                   updated_at
            FROM stock.source_session_completeness
            WHERE {" AND ".join(conds)}
            ORDER BY session_date""",
        tuple(params),
    )
    out: dict[date, dict[str, Any]] = {}
    for row in cursor.fetchall():
        out[row[0]] = {
            "session_date": row[0],
            "completeness_status": str(row[1]),
            "expected_entity_count": row[2],
            "actual_entity_count": int(row[3] or 0),
            "exdiv_check_status": str(row[4]),
            "exdiv_pending_symbol_count": int(row[5] or 0),
            "industry_snapshot_id": row[6],
            "concept_snapshot_id": row[7],
            "industry_completeness_status": row[8],
            "concept_completeness_status": row[9],
            "calendar_revision": row[10],
            "invalidated_reason": row[11],
            "last_verified_at": row[12],
            "updated_at": row[13],
        }
    return out


def read_source_session_completeness(
    config: Mapping[str, Any],
    *,
    source_domain: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
) -> dict[date, dict[str, Any]]:
    """只读事务读取指定第一层来源域完成状态记录。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        return read_source_session_completeness_in_cursor(
            cursor,
            source_domain=source_domain,
            sessions=sessions,
            cutoff=cutoff,
        )


def upsert_module_session_completeness_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_session: date,
    completeness_status: str,
    scope_key: str = "DEFAULT",
    row_count: int = 0,
    expected_row_count: int | None = None,
    calendar_revision: str | None = None,
    profile_history_session_count: int | None = None,
    d1_history_session_count: int | None = None,
    industry_snapshot_id: int | None = None,
    concept_snapshot_id: int | None = None,
    due_cutoff_session: date | None = None,
    invalidated_reason: str | None = None,
) -> None:
    """在既有 PG 写事务内 UPSERT 第二/三层派生模块完整度状态。"""
    if completeness_status not in MODULE_STATUSES:
        raise ValueError(f"非法 completeness_status: {completeness_status}")
    if type(target_session) is not date:
        raise ValueError("target_session 必须为 datetime.date")
    norm_mod = str(module_code).strip().upper()
    norm_scope = str(scope_key or "DEFAULT").strip()
    if norm_mod in {"FORMAL_COHORT", "FEP_BASELINE"} and (
        not norm_scope or norm_scope == "DEFAULT"
    ):
        raise ValueError(f"{norm_mod} 严禁使用空或 DEFAULT scope_key")
    eff_due = due_cutoff_session if norm_mod in DUE_CUTOFF_MODULES else None
    if completeness_status in {"STALE", "INCOMPLETE"}:
        eff_due = None
    eff_reason = None if completeness_status == "COMPLETE" else invalidated_reason
    cursor.execute(
        """INSERT INTO stock.module_session_completeness (
               module_code,
               scope_key,
               target_session,
               completeness_status,
               row_count,
               expected_row_count,
               calendar_revision,
               profile_history_session_count,
               d1_history_session_count,
               industry_snapshot_id,
               concept_snapshot_id,
               due_cutoff_session,
               invalidated_reason,
               last_verified_at,
               updated_at
           )
           VALUES (
               %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
               clock_timestamp(), clock_timestamp()
           )
           ON CONFLICT (module_code, scope_key, target_session) DO UPDATE SET
               completeness_status = EXCLUDED.completeness_status,
               row_count = EXCLUDED.row_count,
               expected_row_count = EXCLUDED.expected_row_count,
               calendar_revision = COALESCE(
                   EXCLUDED.calendar_revision,
                   stock.module_session_completeness.calendar_revision
               ),
               profile_history_session_count = COALESCE(
                   EXCLUDED.profile_history_session_count,
                   stock.module_session_completeness.profile_history_session_count
               ),
               d1_history_session_count = COALESCE(
                   EXCLUDED.d1_history_session_count,
                   stock.module_session_completeness.d1_history_session_count
               ),
               industry_snapshot_id = COALESCE(
                   EXCLUDED.industry_snapshot_id,
                   stock.module_session_completeness.industry_snapshot_id
               ),
               concept_snapshot_id = COALESCE(
                   EXCLUDED.concept_snapshot_id,
                   stock.module_session_completeness.concept_snapshot_id
               ),
               due_cutoff_session = EXCLUDED.due_cutoff_session,
               invalidated_reason = EXCLUDED.invalidated_reason,
               last_verified_at = CASE
                   WHEN EXCLUDED.completeness_status = 'COMPLETE'
                   THEN clock_timestamp()
                   ELSE stock.module_session_completeness.last_verified_at
               END,
               updated_at = clock_timestamp()""",
        (
            norm_mod,
            norm_scope,
            target_session,
            completeness_status,
            max(0, int(row_count or 0)),
            int(expected_row_count) if expected_row_count is not None else None,
            calendar_revision,
            profile_history_session_count,
            d1_history_session_count,
            industry_snapshot_id,
            concept_snapshot_id,
            eff_due,
            eff_reason,
        ),
    )


def invalidate_module_session_completeness_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_sessions: Sequence[date],
    status: str = "STALE",
    scope_key: str | None = None,
    invalidated_reason: str = "UPSTREAM_SOURCE_CHANGED",
) -> list[date]:
    """同事务将指定模块及目标日的状态标为 STALE/INCOMPLETE，并清空旧到期水位。"""
    if status not in {"STALE", "INCOMPLETE"}:
        raise ValueError(f"失效状态仅允许 STALE 或 INCOMPLETE，实际: {status}")
    ordered = sorted({d for d in target_sessions if type(d) is date})
    if not ordered:
        return []
    norm_mod = str(module_code).strip().upper()
    if scope_key is not None:
        cursor.execute(
            """UPDATE stock.module_session_completeness
               SET completeness_status = %s,
                   due_cutoff_session = NULL,
                   invalidated_reason = %s,
                   updated_at = clock_timestamp()
               WHERE module_code = %s
                 AND scope_key = %s
                 AND target_session = ANY(%s::date[])
               RETURNING target_session""",
            (status, invalidated_reason, norm_mod, str(scope_key).strip(), ordered),
        )
    else:
        cursor.execute(
            """UPDATE stock.module_session_completeness
               SET completeness_status = %s,
                   due_cutoff_session = NULL,
                   invalidated_reason = %s,
                   updated_at = clock_timestamp()
               WHERE module_code = %s
                 AND target_session = ANY(%s::date[])
               RETURNING target_session""",
            (status, invalidated_reason, norm_mod, ordered),
        )
    return sorted({r[0] for r in cursor.fetchall() if type(r[0]) is date})


def read_module_session_completeness_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
    scope_key: str | None = None,
) -> dict[tuple[str, date], dict[str, Any]]:
    """在既有事务内读取指定派生模块的完成状态记录，键为 (scope_key, target_session)。"""
    norm_mod = str(module_code).strip().upper()
    conds = ["module_code = %s"]
    params: list[Any] = [norm_mod]
    if scope_key is not None:
        conds.append("scope_key = %s")
        params.append(str(scope_key).strip())
    if sessions is not None:
        ordered = sorted({d for d in sessions if type(d) is date})
        if not ordered:
            return {}
        conds.append("target_session = ANY(%s::date[])")
        params.append(ordered)
    if cutoff is not None:
        conds.append("target_session <= %s")
        params.append(cutoff)
    cursor.execute(
        f"""SELECT scope_key,
                   target_session,
                   completeness_status,
                   row_count,
                   expected_row_count,
                   calendar_revision,
                   profile_history_session_count,
                   d1_history_session_count,
                   industry_snapshot_id,
                   concept_snapshot_id,
                   due_cutoff_session,
                   invalidated_reason,
                   last_verified_at,
                   updated_at
            FROM stock.module_session_completeness
            WHERE {" AND ".join(conds)}
            ORDER BY target_session, scope_key""",
        tuple(params),
    )
    out: dict[tuple[str, date], dict[str, Any]] = {}
    for row in cursor.fetchall():
        out[(str(row[0]), row[1])] = {
            "scope_key": str(row[0]),
            "target_session": row[1],
            "completeness_status": str(row[2]),
            "row_count": int(row[3] or 0),
            "expected_row_count": row[4],
            "calendar_revision": row[5],
            "profile_history_session_count": row[6],
            "d1_history_session_count": row[7],
            "industry_snapshot_id": row[8],
            "concept_snapshot_id": row[9],
            "due_cutoff_session": row[10],
            "invalidated_reason": row[11],
            "last_verified_at": row[12],
            "updated_at": row[13],
        }
    return out


def read_module_session_completeness(
    config: Mapping[str, Any],
    *,
    module_code: str,
    sessions: Sequence[date] | None = None,
    cutoff: date | None = None,
    scope_key: str | None = None,
) -> dict[tuple[str, date], dict[str, Any]]:
    """只读事务读取指定派生模块完成状态记录。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _scope,
    ):
        return read_module_session_completeness_in_cursor(
            cursor,
            module_code=module_code,
            sessions=sessions,
            cutoff=cutoff,
            scope_key=scope_key,
        )


def is_module_session_complete_in_cursor(
    cursor: Any,
    *,
    module_code: str,
    target_session: date,
    scope_key: str = "DEFAULT",
) -> bool:
    """单一权威完成谓词：仅当台账明确记录 COMPLETE 时返回 True。"""
    rows = read_module_session_completeness_in_cursor(
        cursor,
        module_code=module_code,
        sessions=(target_session,),
        scope_key=scope_key,
    )
    rec = rows.get((str(scope_key or "DEFAULT").strip(), target_session))
    return rec is not None and rec["completeness_status"] == "COMPLETE"


_LEDGER_CALIBRATION_LOCK_KEY = "STOCK_A_COMPLETENESS_LEDGER_WRITER"


def acquire_ledger_writer_lock_in_cursor(cursor: Any) -> None:
    """获取完整度台账唯一写者事务级锁，防校准旧快照晚提交覆盖正常任务刚标好的 STALE/PENDING。"""
    cursor.execute(
        "SELECT pg_advisory_xact_lock(hashtext(%s))",
        (_LEDGER_CALIBRATION_LOCK_KEY,),
    )


def calibrate_source_session_completeness(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    sessions: Sequence[date] | None = None,
    domains: Sequence[str] | None = None,
) -> dict[str, Any]:
    """在唯一写者锁保护下按真实独立业务键校准第一层 6 个来源域的完整度台账。

    严禁凭旧 data_job_progress、MAX(session_date) 或简单行数回填：
    - BAOSTOCK_RAW / BAOSTOCK_QFQ：复用严格双坐标覆盖与捕获请求闭合核验；存量无除权检测证据的 QFQ 日保持 PENDING；
    - BAOSTOCK_UNIVERSE：核验 source_baostock_session_directory 逐日有效成员数；
    - BAOSTOCK_STOCK_BASIC：仅按真实最新捕获日核对 basic 与 display_names 覆盖，绝不逐日复制；
    - BAOSTOCK_MARKET_INDICES：核对官方启用 7 只指数全齐；
    - TDX_SECTOR_MEMBERS：核对行业与 GN 概念双侧独立快照 ID 及 source_quality='COMPLETE'。
    """
    from pathlib import Path
    from stock_a.contracts.loader import load_market_reference_indices_contract
    from stock_a.storage.postgres import data_jobs as data_job_pg

    target_domains = (
        frozenset(domains) & SOURCE_DOMAINS if domains is not None else SOURCE_DOMAINS
    )
    session_filter = (
        sorted({d for d in sessions if type(d) is date and d <= cutoff})
        if sessions is not None
        else None
    )
    session_filter_set = set(session_filter) if session_filter is not None else None

    # 价格双坐标严格覆盖需调用既有严格 read_raw_coverage（不启用近似缓存）
    raw_cov_versions: list[Mapping[str, Any]] = []
    if "BAOSTOCK_RAW" in target_domains or "BAOSTOCK_QFQ" in target_domains:
        cov = data_job_pg.read_raw_coverage(config, cutoff=cutoff, fast_plan_mode=False)
        raw_cov_versions = list(cov.get("price_coordinate_versions") or ())

    idx_contract = load_market_reference_indices_contract(
        Path(config["paths"]["configuration_root"])
    )
    official_index_codes = sorted(
        str(item["source_symbol"]).strip().upper()
        for item in idx_contract.get("indices", ())
        if item.get("enabled") and item.get("source_symbol")
    )

    calibrated_counts: dict[str, int] = {d: 0 for d in sorted(target_domains)}

    with source_raw._transaction(config, write=True, statement_timeout_ms=120000) as (
        _conn,
        cursor,
        _scope,
    ):
        acquire_ledger_writer_lock_in_cursor(cursor)

        # 1. BAOSTOCK_RAW / BAOSTOCK_QFQ
        if "BAOSTOCK_RAW" in target_domains or "BAOSTOCK_QFQ" in target_domains:
            for item in raw_cov_versions:
                if not isinstance(item, Mapping):
                    continue
                s_raw = item.get("session_date")
                s_day = (
                    s_raw
                    if type(s_raw) is date
                    else (
                        date.fromisoformat(str(s_raw))
                        if isinstance(s_raw, str) and s_raw
                        else None
                    )
                )
                if s_day is None or s_day > cutoff:
                    continue
                if session_filter_set is not None and s_day not in session_filter_set:
                    continue
                coord = str(item.get("price_coordinate") or "")
                dom = (
                    "BAOSTOCK_RAW"
                    if coord == "RAW_UNADJUSTED"
                    else ("BAOSTOCK_QFQ" if coord == "FORWARD_ADJUSTED" else None)
                )
                if dom is None or dom not in target_domains:
                    continue
                cov_ok = (
                    item.get("coverage_status") == "COMPLETE"
                    and int(item.get("capture_count") or 0) >= 1
                    and type(item.get("source_capture_id")) is int
                    and int(item.get("source_capture_id") or 0) > 0
                )
                exp_cnt = item.get("expected_row_count")
                act_cnt = int(item.get("row_count") or 0)
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain=dom,
                    session_date=s_day,
                    completeness_status="COMPLETE" if cov_ok else "INCOMPLETE",
                    expected_entity_count=(
                        int(exp_cnt) if type(exp_cnt) is int and exp_cnt >= 0 else None
                    ),
                    actual_entity_count=act_cnt,
                    exdiv_check_status="PENDING" if dom == "BAOSTOCK_QFQ" else None,
                    invalidated_reason=(
                        None if cov_ok else f"{dom}_COVERAGE_INCOMPLETE"
                    ),
                    preserve_clean_exdiv=True,
                )
                calibrated_counts[dom] = calibrated_counts.get(dom, 0) + 1

        # 2. BAOSTOCK_UNIVERSE
        if "BAOSTOCK_UNIVERSE" in target_domains:
            if session_filter is not None:
                cursor.execute(
                    """SELECT session_date, count(*)
                       FROM stock.source_baostock_session_directory
                       WHERE session_date = ANY(%s::date[])
                       GROUP BY session_date
                       ORDER BY session_date""",
                    (session_filter,),
                )
            else:
                cursor.execute(
                    """SELECT session_date, count(*)
                       FROM stock.source_baostock_session_directory
                       WHERE session_date <= %s
                       GROUP BY session_date
                       ORDER BY session_date""",
                    (cutoff,),
                )
            for s_day, cnt in cursor.fetchall():
                cnt_i = int(cnt or 0)
                ok = cnt_i > 0
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain="BAOSTOCK_UNIVERSE",
                    session_date=s_day,
                    completeness_status="COMPLETE" if ok else "INCOMPLETE",
                    expected_entity_count=cnt_i if ok else None,
                    actual_entity_count=cnt_i,
                    invalidated_reason=None if ok else "UNIVERSE_EMPTY",
                )
                calibrated_counts["BAOSTOCK_UNIVERSE"] = (
                    calibrated_counts.get("BAOSTOCK_UNIVERSE", 0) + 1
                )

        # 3. BAOSTOCK_STOCK_BASIC（仅按真实捕获刷新业务日登记，绝不为每个交易日无意义复制）
        if "BAOSTOCK_STOCK_BASIC" in target_domains:
            cursor.execute(
                """SELECT max(captured_at::date),
                          count(*),
                          count(*) FILTER (
                              WHERE EXISTS (
                                  SELECT 1
                                  FROM stock.source_symbol_display_names n
                                  WHERE n.source_symbol = b.source_symbol
                                    AND length(trim(COALESCE(n.display_name, ''))) > 0
                              )
                          )
                   FROM stock.source_baostock_stock_basic b"""
            )
            max_day, tot_b, with_n = cursor.fetchone()
            if type(max_day) is date:
                tot_i = int(tot_b or 0)
                with_i = int(with_n or 0)
                b_ok = tot_i > 0 and with_i == tot_i
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain="BAOSTOCK_STOCK_BASIC",
                    session_date=max_day,
                    completeness_status="COMPLETE" if b_ok else "INCOMPLETE",
                    expected_entity_count=tot_i if tot_i > 0 else None,
                    actual_entity_count=with_i,
                    invalidated_reason=(
                        None if b_ok else "STOCK_BASIC_OR_DISPLAY_NAMES_INCOMPLETE"
                    ),
                )
                calibrated_counts["BAOSTOCK_STOCK_BASIC"] = 1

        # 4. BAOSTOCK_MARKET_INDICES
        if "BAOSTOCK_MARKET_INDICES" in target_domains and official_index_codes:
            if session_filter is not None:
                cursor.execute(
                    """SELECT session_date,
                              count(DISTINCT source_symbol) FILTER (
                                  WHERE bar_status = 'TARGET_PRESENT'
                                    AND price_quality = 'OBSERVED'
                                    AND source_symbol = ANY(%s::text[])
                              )
                       FROM stock.source_market_index_daily
                       WHERE session_date = ANY(%s::date[])
                       GROUP BY session_date
                       ORDER BY session_date""",
                    (official_index_codes, session_filter),
                )
            else:
                cursor.execute(
                    """SELECT session_date,
                              count(DISTINCT source_symbol) FILTER (
                                  WHERE bar_status = 'TARGET_PRESENT'
                                    AND price_quality = 'OBSERVED'
                                    AND source_symbol = ANY(%s::text[])
                              )
                       FROM stock.source_market_index_daily
                       WHERE session_date <= %s
                       GROUP BY session_date
                       ORDER BY session_date""",
                    (official_index_codes, cutoff),
                )
            exp_idx = len(official_index_codes)
            for s_day, obs_cnt in cursor.fetchall():
                obs_i = int(obs_cnt or 0)
                ok = obs_i >= exp_idx
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain="BAOSTOCK_MARKET_INDICES",
                    session_date=s_day,
                    completeness_status="COMPLETE" if ok else "INCOMPLETE",
                    expected_entity_count=exp_idx,
                    actual_entity_count=obs_i,
                    invalidated_reason=None if ok else "MARKET_INDICES_INCOMPLETE",
                )
                calibrated_counts["BAOSTOCK_MARKET_INDICES"] = (
                    calibrated_counts.get("BAOSTOCK_MARKET_INDICES", 0) + 1
                )

        # 5. TDX_SECTOR_MEMBERS（行业与 GN 概念双侧独立快照及质量核证）
        if "TDX_SECTOR_MEMBERS" in target_domains:
            cursor.execute(
                """SELECT COALESCE(effective_trade_date, observed_at::date) AS snap_day,
                          source_kind,
                          snapshot_id,
                          source_quality,
                          (SELECT count(*) FROM stock.tdx_sector_members m
                           WHERE m.snapshot_id = s.snapshot_id) AS mem_cnt
                   FROM stock.tdx_sector_source_snapshots s
                   WHERE COALESCE(effective_trade_date, observed_at::date) <= %s
                   ORDER BY snap_day, observed_at DESC, snapshot_id DESC""",
                (cutoff,),
            )
            tdx_by_day: dict[date, dict[str, Any]] = {}
            for s_day, s_kind, sid, s_qual, m_cnt in cursor.fetchall():
                if type(s_day) is not date:
                    continue
                if session_filter_set is not None and s_day not in session_filter_set:
                    continue
                bucket = tdx_by_day.setdefault(
                    s_day,
                    {
                        "ind_id": None,
                        "con_id": None,
                        "ind_st": None,
                        "con_st": None,
                        "members": 0,
                    },
                )
                side_st = (
                    "COMPLETE"
                    if str(s_qual or "").upper() == "COMPLETE"
                    else "INCOMPLETE"
                )
                if s_kind == "TDX_INDUSTRY" and bucket["ind_id"] is None:
                    bucket["ind_id"] = int(sid)
                    bucket["ind_st"] = side_st
                    bucket["members"] += int(m_cnt or 0)
                elif s_kind == "TDX_CONCEPT" and bucket["con_id"] is None:
                    bucket["con_id"] = int(sid)
                    bucket["con_st"] = side_st
                    bucket["members"] += int(m_cnt or 0)
            for s_day, info in sorted(tdx_by_day.items()):
                both_ok = (
                    info["ind_id"] is not None
                    and info["con_id"] is not None
                    and info["ind_st"] == "COMPLETE"
                    and info["con_st"] == "COMPLETE"
                )
                upsert_source_session_completeness_in_cursor(
                    cursor,
                    source_domain="TDX_SECTOR_MEMBERS",
                    session_date=s_day,
                    completeness_status="COMPLETE" if both_ok else "INCOMPLETE",
                    expected_entity_count=None,
                    actual_entity_count=int(info["members"]),
                    industry_snapshot_id=info["ind_id"],
                    concept_snapshot_id=info["con_id"],
                    industry_completeness_status=info["ind_st"],
                    concept_completeness_status=info["con_st"],
                    invalidated_reason=(
                        None if both_ok else "TDX_PAIR_SIDE_INCOMPLETE"
                    ),
                )
                calibrated_counts["TDX_SECTOR_MEMBERS"] = (
                    calibrated_counts.get("TDX_SECTOR_MEMBERS", 0) + 1
                )

    return {
        "status": "CALIBRATED",
        "cutoff": cutoff.isoformat(),
        "calibrated_counts": calibrated_counts,
    }


def verify_and_mark_qfq_exdiv_sessions(
    config: Mapping[str, Any],
    *,
    target_sessions: Sequence[date],
) -> dict[str, Any]:
    """对给定日期执行有界除权检测，并将已闭合无断口的日期推进为 CLEAN，有断口日标 REBASE_REQUIRED。

    严格落实 R3-02 与施工硬约束 1：
    - 仅当当日全部合格股票检测闭合后才推进为 CLEAN；
    - 窗口左边缘首个存储日与经基础资料确认的上市首日不因无更早历史前序而永久挂 PENDING；
    - 若中间日存在非上市首日且无前序有效 Bar 的异常缺失股，保持 PENDING 绝不缺证称 CLEAN。
    """
    from stock_a.application.baostock_exdiv_rebase import (
        detect_ex_dividend_events_for_sessions,
    )

    ordered = sorted({d for d in target_sessions if type(d) is date})
    if not ordered:
        return {
            "clean_sessions": [],
            "rebase_required_sessions": [],
            "pending_sessions": [],
        }

    events_by_sym = detect_ex_dividend_events_for_sessions(
        config, target_sessions=ordered
    )
    rebase_syms_by_day: dict[date, set[str]] = {}
    for sym, ev_days in events_by_sym.items():
        for d in ev_days:
            rebase_syms_by_day.setdefault(d, set()).add(sym)

    clean_days: list[date] = []
    rebase_days: list[date] = []
    pending_days: list[date] = []

    with source_raw._transaction(config, write=True, statement_timeout_ms=60000) as (
        _conn,
        cursor,
        _scope,
    ):
        acquire_ledger_writer_lock_in_cursor(cursor)
        # 查全库最早存储有效交易日作为初始化窗口左边界，避免初始化窗口首日永久挂 PENDING
        cursor.execute(
            """SELECT min(session_date)
               FROM stock.source_raw_daily
               WHERE bar_status = 'TARGET_PRESENT'
                 AND qfq_bar_status = 'TARGET_PRESENT'"""
        )
        min_stored_day = cursor.fetchone()[0]

        # 查给定目标日中存在“非窗口左边缘、非上市首日（ipo_date < session_date）、却缺失任何前序有效 Bar”的日期
        cursor.execute(
            """
            WITH target_valid AS (
                SELECT d.source_symbol, d.session_date
                FROM stock.source_raw_daily d
                WHERE d.session_date = ANY(%s::date[])
                  AND d.bar_status = 'TARGET_PRESENT'
                  AND d.qfq_bar_status = 'TARGET_PRESENT'
                  AND d.raw_close_quality = 'OBSERVED'
                  AND d.qfq_close_quality = 'OBSERVED'
                  AND d.raw_close > 0
                  AND d.qfq_close > 0
                  AND (d.qfq_tradestatus_value IS NULL OR d.qfq_tradestatus_value::text <> '0')
            )
            SELECT DISTINCT t.session_date
            FROM target_valid t
            LEFT JOIN stock.source_baostock_stock_basic b
              ON b.source_symbol = t.source_symbol
            WHERE (%s::date IS NULL OR t.session_date > %s::date)
              AND (b.ipo_date IS NOT NULL AND b.ipo_date < t.session_date)
              AND NOT EXISTS (
                  SELECT 1
                  FROM stock.source_raw_daily p
                  WHERE p.source_symbol = t.source_symbol
                    AND p.session_date < t.session_date
                    AND p.bar_status = 'TARGET_PRESENT'
                    AND p.qfq_bar_status = 'TARGET_PRESENT'
                    AND p.raw_close_quality = 'OBSERVED'
                    AND p.qfq_close_quality = 'OBSERVED'
                    AND p.raw_close > 0
                    AND p.qfq_close > 0
                    AND (p.qfq_tradestatus_value IS NULL OR p.qfq_tradestatus_value::text <> '0')
              )
            """,
            (ordered, min_stored_day, min_stored_day),
        )
        missing_prev_days = {r[0] for r in cursor.fetchall() if type(r[0]) is date}

        existing_map = read_source_session_completeness_in_cursor(
            cursor, source_domain="BAOSTOCK_QFQ", sessions=ordered
        )

        for d in ordered:
            if d not in existing_map:
                # 若台账尚无该日记录，不擅自伪造 COMPLETE，仅在已有台账行上更新 exdiv 状态
                pending_days.append(d)
                continue
            if d in rebase_syms_by_day:
                rebase_days.append(d)
            elif d in missing_prev_days:
                pending_days.append(d)
            else:
                clean_days.append(d)

        if clean_days:
            update_qfq_exdiv_check_status_in_cursor(
                cursor,
                session_dates=clean_days,
                exdiv_check_status="CLEAN",
            )
        if rebase_days:
            update_qfq_exdiv_check_status_in_cursor(
                cursor,
                session_dates=rebase_days,
                exdiv_check_status="REBASE_REQUIRED",
                exdiv_pending_symbol_count_by_session={
                    d: len(rebase_syms_by_day[d]) for d in rebase_days
                },
            )
        if pending_days:
            existing_pending = [d for d in pending_days if d in existing_map]
            if existing_pending:
                update_qfq_exdiv_check_status_in_cursor(
                    cursor,
                    session_dates=existing_pending,
                    exdiv_check_status="PENDING",
                )

    return {
        "clean_sessions": [d.isoformat() for d in clean_days],
        "rebase_required_sessions": [d.isoformat() for d in rebase_days],
        "pending_sessions": [d.isoformat() for d in pending_days],
        "events_by_symbol": {
            sym: [d.isoformat() for d in days]
            for sym, days in sorted(events_by_sym.items())
        },
    }
