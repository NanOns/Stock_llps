"""涨停专题行业/GN 市场共性窄表（0132）PG 离线生产、精准失效与只读消费者。

职责边界：
1. 0132 迁移未部署时，所有读写入口通过 commonality_schema_ready_in_cursor 优雅降级，
   绝不查询不存在的表，绝不阻断旧日更或旧 Reader；
2. 生产侧严格按现役 R03 目标日已完成绑定（含合法 NO_CHANGE 复用）读取 TDX 成员，
   严禁 <= target_date 历史前填；复用 limit_eligibility.py 单次分类，不新增逐股表；
3. 同事务内参数化批量 UPSERT（同输入 0 更新）并清理同日失效派生键，绝不触碰原 T0 或历史成员；
4. 只读侧提供 groups / series / members（含 LIMIT_UP 与专题内 NON_LIMIT_UP 同类观察）
   及 Auto 分层轻量摘要，绝不触发全市场历史重算或向正式选股/Focus/Cohort 写入。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any

from stock_a.research.limit_commonality import (
    COMMONALITY_BOARD_KINDS,
    BoardCommonalityRow,
    aggregate_board_commonality_day,
    commonality_group_sort_key,
    compute_adjacent_session_evolution,
    compute_board_commonality_metrics,
    compute_rolling_commonality_windows,
    fraction_to_float,
)
from stock_a.research.limit_research import TARGET_BOARDS

from .limit_eligibility import (
    LimitDayClassificationBundle,
    load_limit_day_classification_in_cursor,
)
from .source_raw import _transaction

INITIAL_COMMONALITY_WINDOW_SESSIONS = 30
MAX_SERIES_WINDOW_SESSIONS = 30


def commonality_schema_ready_in_cursor(cursor: Any) -> bool:
    """检查 0132 窄表 stock.limit_board_commonality_day 是否已部署。"""
    cursor.execute("SELECT to_regclass('stock.limit_board_commonality_day')")
    row = cursor.fetchone()
    return bool(row and row[0] is not None)


def commonality_schema_ready(config: Mapping[str, Any]) -> bool:
    """只读检查 0132 迁移是否已应用。"""
    with _transaction(config, write=False) as (_, cursor, _):
        return commonality_schema_ready_in_cursor(cursor)


def resolve_r03_board_snapshots_in_cursor(
    cursor: Any,
    *,
    session: date,
    clock: datetime | None = None,
) -> dict[str, int]:
    """按现役 R03 目标日已完成绑定（含合法 NO_CHANGE）解析当日行业/概念快照 ID，绝不前填。"""
    cursor.execute(
        """
        WITH ledger_native AS (
            SELECT completeness_status, updated_at,
                   industry_snapshot_id, concept_snapshot_id
            FROM stock.module_session_completeness
            WHERE module_code = 'R03_SECTOR_NATIVE'
              AND scope_key = 'DEFAULT'
              AND target_session = %s
            LIMIT 1
        ), latest_stage AS (
            SELECT status, expected_rows, verified_rows, updated_at,
                   industry_snapshot_id, concept_snapshot_id
            FROM stock.data_job_progress
            WHERE target_session = %s
              AND business_table = 'stock.r03_sector_native_day_facts'
            ORDER BY updated_at DESC, job_id DESC
            LIMIT 1
        )
        SELECT COALESCE(ln.industry_snapshot_id, ls.industry_snapshot_id) AS industry_snapshot_id,
               COALESCE(ln.concept_snapshot_id, ls.concept_snapshot_id) AS concept_snapshot_id
        FROM (SELECT 1) _one
        LEFT JOIN ledger_native ln ON TRUE
        LEFT JOIN latest_stage ls ON TRUE
        WHERE (
            ln.completeness_status = 'COMPLETE'
            AND (%s::timestamptz IS NULL OR ln.updated_at <= %s)
        ) OR (
            ln.completeness_status IS NULL
            AND ls.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
            AND ls.expected_rows = ls.verified_rows
            AND (%s::timestamptz IS NULL OR ls.updated_at <= %s)
        )
        """,
        (session, session, clock, clock, clock, clock),
    )
    row = cursor.fetchone()
    if not row:
        return {}
    result: dict[str, int] = {}
    if row[0] is not None:
        result["INDUSTRY"] = int(row[0])
    if row[1] is not None:
        result["CONCEPT"] = int(row[1])
    if result and clock is not None:
        # 校验快照 observed_at 不晚于 clock
        cursor.execute(
            """
            SELECT snapshot_id
            FROM stock.tdx_sector_source_snapshots
            WHERE snapshot_id = ANY(%s::bigint[]) AND observed_at <= %s
            """,
            (list(result.values()), clock),
        )
        valid_ids = {int(r[0]) for r in cursor.fetchall()}
        result = {k: v for k, v in result.items() if v in valid_ids}
    return result


def _load_board_members_for_snapshots_in_cursor(
    cursor: Any,
    *,
    snapshot_id_by_kind: Mapping[str, int],
) -> tuple[dict[tuple[str, str], set[str]], dict[tuple[str, str], str]]:
    """批量加载已绑定 TDX 快照的合法行业/GN 目录及成员集合（排除风格）。"""
    if not snapshot_id_by_kind:
        return {}, {}
    kinds = list(snapshot_id_by_kind.keys())
    snaps = [int(snapshot_id_by_kind[k]) for k in kinds]
    cursor.execute(
        """
        WITH wanted AS (
            SELECT * FROM unnest(%s::text[], %s::bigint[]) AS w(board_kind, snapshot_id)
        )
        SELECT c.board_kind, c.board_native_id, c.board_name, m.source_symbol
        FROM wanted w
        JOIN stock.tdx_sector_catalog c
          ON c.snapshot_id = w.snapshot_id AND c.board_kind = w.board_kind
        LEFT JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
        ORDER BY c.board_kind, c.board_native_id, m.source_symbol
        """,
        (kinds, snaps),
    )
    members_by_key: dict[tuple[str, str], set[str]] = {}
    names_by_key: dict[tuple[str, str], str] = {}
    for bkind, bid, bname, sym in cursor.fetchall():
        key = (str(bkind), str(bid))
        names_by_key[key] = str(bname or bid)
        bucket = members_by_key.setdefault(key, set())
        if sym:
            bucket.add(str(sym))
    return members_by_key, names_by_key


def _load_market_board_coverage_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
) -> dict[date, dict[str, dict[str, int]]]:
    """批量读取 stock.limit_research_coverage_board_day 作为全局 N_r / K_r 权威分母。"""
    if not sessions:
        return {}
    cursor.execute(
        """
        SELECT b.trade_date, b.board, b.assessable, b.close_limit_up, b.target_board
        FROM stock.limit_research_coverage_board_day b
        JOIN stock.limit_research_coverage_day d ON d.trade_date = b.trade_date
        WHERE b.trade_date = ANY(%s::date[]) AND NOT d.needs_refresh
        """,
        (list(sessions),),
    )
    out: dict[date, dict[str, dict[str, int]]] = {}
    for trade_day, board, assessable, close_up, target_board in cursor.fetchall():
        out.setdefault(trade_day, {})[str(board)] = {
            "assessable": int(assessable),
            "close_limit_up": int(close_up),
            "target_board": int(target_board),
        }
    return out


def invalidate_limit_commonality_days_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
) -> int:
    """精准清理指定受影响交易日的共性派生行（仅当 RAW/限价/名录或当日 TDX 快照变更时调用）。"""
    clean_days = sorted({d for d in sessions if type(d) is date})
    if not clean_days or not commonality_schema_ready_in_cursor(cursor):
        return 0
    cursor.execute(
        """
        DELETE FROM stock.limit_board_commonality_day
        WHERE trade_date = ANY(%s::date[])
        """,
        (clean_days,),
    )
    return int(cursor.rowcount or 0)


def read_limit_commonality_refresh_days(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    sessions: Sequence[date],
    candidate_days: Sequence[date] = (),
    initial_window_sessions: int = INITIAL_COMMONALITY_WINDOW_SESSIONS,
) -> list[date]:
    """识别需要补算或重算共性窄表的合法交易日（首启仅最近 30 官方会话中具备合法绑定日）。"""
    valid_sessions = [d for d in sessions if d <= cutoff]
    if not valid_sessions:
        return []
    recent_window = valid_sessions[-max(1, int(initial_window_sessions)) :]
    probe_days = sorted(
        (set(recent_window) | {d for d in candidate_days if d <= cutoff})
        & set(valid_sessions)
    )
    if not probe_days:
        return []
    with _transaction(config, write=False) as (_, cursor, _):
        if not commonality_schema_ready_in_cursor(cursor):
            return []
        cursor.execute(
            """
            SELECT d.trade_date, d.computed_at
            FROM stock.limit_research_coverage_day d
            WHERE d.trade_date = ANY(%s::date[]) AND NOT d.needs_refresh
            """,
            (probe_days,),
        )
        cov_by_day = {day: computed_at for day, computed_at in cursor.fetchall()}
        if not cov_by_day:
            return []

        cursor.execute(
            """
            SELECT trade_date, board_kind, MIN(snapshot_id) AS min_snap,
                   MAX(snapshot_id) AS max_snap, MIN(computed_at) AS min_comp
            FROM stock.limit_board_commonality_day
            WHERE trade_date = ANY(%s::date[])
            GROUP BY trade_date, board_kind
            """,
            (sorted(cov_by_day.keys()),),
        )
        existing: dict[date, dict[str, tuple[int, int, datetime]]] = {}
        for day, bkind, min_snap, max_snap, min_comp in cursor.fetchall():
            existing.setdefault(day, {})[str(bkind)] = (
                int(min_snap),
                int(max_snap),
                min_comp,
            )

        need_days: list[date] = []
        for day in sorted(cov_by_day.keys()):
            snaps = resolve_r03_board_snapshots_in_cursor(cursor, session=day)
            if not snaps:
                # 历史无 R03 合法目标日绑定：不补造、不前填，跳过生产
                continue
            saved_kinds = existing.get(day, {})
            cov_comp = cov_by_day[day]
            up_to_date = set(saved_kinds.keys()) == set(snaps.keys()) and all(
                saved_kinds[k][0] == snaps[k]
                and saved_kinds[k][1] == snaps[k]
                and saved_kinds[k][2] >= cov_comp
                for k in snaps
            )
            if not up_to_date:
                need_days.append(day)
        return need_days


def persist_limit_board_commonality_for_session(
    config: Mapping[str, Any],
    *,
    session: date,
    cutoff: date,
    precomputed_classification: LimitDayClassificationBundle | None = None,
) -> dict[str, Any]:
    """在唯一 Coordinator 单事务内批量生产并原位更新当日行业/GN 共性窄表行。"""
    if session > cutoff:
        raise ValueError("共性聚合目标日超过研究截止")
    with _transaction(config, write=True, statement_timeout_ms=60000) as (_, cursor, _):
        if not commonality_schema_ready_in_cursor(cursor):
            return {
                "status": "SCHEMA_NOT_DEPLOYED",
                "trade_date": session.isoformat(),
                "row_count": 0,
                "written_rows": 0,
                "deleted_rows": 0,
                "snapshot_ids": {},
            }

        cursor.execute(
            """
            SELECT directory_capture_id, stock_basic_capture_id, directory_status,
                   assessment_status, confirmed_total, needs_refresh
            FROM stock.limit_research_coverage_day
            WHERE trade_date = %s
            """,
            (session,),
        )
        cov_row = cursor.fetchone()
        if cov_row is None or bool(cov_row[5]):
            return {
                "status": "MISSING_OR_STALE_BIRTH_COVERAGE",
                "trade_date": session.isoformat(),
                "row_count": 0,
                "written_rows": 0,
                "deleted_rows": 0,
                "snapshot_ids": {},
            }
        (
            dir_cap_id,
            basic_cap_id,
            dir_status,
            _cov_assess_status,
            saved_confirmed_total,
            _needs_refresh,
        ) = cov_row

        snaps = resolve_r03_board_snapshots_in_cursor(cursor, session=session)
        if not snaps:
            return {
                "status": "MISSING_R03_BINDING",
                "trade_date": session.isoformat(),
                "row_count": 0,
                "written_rows": 0,
                "deleted_rows": 0,
                "snapshot_ids": {},
            }

        members_by_key, _ = _load_board_members_for_snapshots_in_cursor(
            cursor, snapshot_id_by_kind=snaps
        )
        all_board_symbols = sorted(
            {sym for syms in members_by_key.values() for sym in syms}
        )

        # 同任务内复用出生分类结果；若出生已完成或部分成员未覆盖，只读按同口径还原
        if (
            precomputed_classification is not None
            and precomputed_classification.session == session
            and precomputed_classification.directory_capture_id == dir_cap_id
            and precomputed_classification.stock_basic_capture_id == basic_cap_id
            and all(
                sym in precomputed_classification.evidence_by_symbol
                for sym in all_board_symbols
            )
        ):
            bundle = precomputed_classification
        else:
            bundle = load_limit_day_classification_in_cursor(
                cursor,
                session=session,
                cutoff=cutoff,
                directory_capture_id=dir_cap_id,
                stock_basic_capture_id=basic_cap_id,
                directory_reconciled=(dir_status == "RECONCILED"),
                extra_symbols=all_board_symbols,
            )

        # 与已保存的 coverage_day / coverage_board_day 核对总确认数与三板别口径一致
        reconciliation_mismatch = len(bundle.coverage.confirmed) != int(
            saved_confirmed_total or 0
        )
        if not reconciliation_mismatch and bundle.coverage.board_counts is not None:
            saved_board_cov = _load_market_board_coverage_in_cursor(
                cursor, sessions=(session,)
            ).get(session, {})
            for b in TARGET_BOARDS:
                calc_b = bundle.coverage.board_counts.get(b) or {}
                saved_b = saved_board_cov.get(b)
                if saved_b is None or (
                    int(calc_b.get("assessable", -1)) != saved_b["assessable"]
                    or int(calc_b.get("close_limit_up", -1))
                    != saved_b["close_limit_up"]
                ):
                    reconciliation_mismatch = True
                    break

        rows: list[BoardCommonalityRow] = aggregate_board_commonality_day(
            trade_date=session,
            roster=bundle.roster,
            coverage=bundle.coverage,
            evidence_by_symbol=bundle.evidence_by_symbol,
            board_members_by_key=members_by_key,
            snapshot_id_by_kind=snaps,
            source_time_quality_by_kind={k: "NON_PIT" for k in snaps},
        )
        if reconciliation_mismatch:
            rows = [
                BoardCommonalityRow(
                    trade_date=r.trade_date,
                    board_kind=r.board_kind,
                    board_native_id=r.board_native_id,
                    security_board=r.security_board,
                    member_count=r.member_count,
                    assessable_count=r.assessable_count,
                    confirmed_roster_count=r.confirmed_roster_count,
                    confirmed_extra_count=r.confirmed_extra_count,
                    confirmed_total_count=r.confirmed_total_count,
                    excluded_st_count=r.excluded_st_count,
                    not_applicable_count=r.not_applicable_count,
                    unknown_eligibility_count=r.unknown_eligibility_count,
                    unknown_st_count=r.unknown_st_count,
                    missing_raw_or_limit_count=r.missing_raw_or_limit_count,
                    unknown_limit_count=r.unknown_limit_count,
                    assessment_status=(
                        "PARTIAL"
                        if r.assessment_status == "COMPLETE"
                        else r.assessment_status
                    ),
                    source_time_quality=r.source_time_quality,
                    snapshot_id=r.snapshot_id,
                )
                for r in rows
            ]

        cursor.execute("SELECT CURRENT_TIMESTAMP")
        (computed_at,) = cursor.fetchone()

        written_rows = 0
        deleted_rows = 0
        if rows:
            cols = (
                [r.trade_date for r in rows],
                [r.board_kind for r in rows],
                [r.board_native_id for r in rows],
                [r.security_board for r in rows],
                [r.member_count for r in rows],
                [r.assessable_count for r in rows],
                [r.confirmed_roster_count for r in rows],
                [r.confirmed_extra_count for r in rows],
                [r.confirmed_total_count for r in rows],
                [r.excluded_st_count for r in rows],
                [r.not_applicable_count for r in rows],
                [r.unknown_eligibility_count for r in rows],
                [r.unknown_st_count for r in rows],
                [r.missing_raw_or_limit_count for r in rows],
                [r.unknown_limit_count for r in rows],
                [r.assessment_status for r in rows],
                [r.source_time_quality for r in rows],
                [r.snapshot_id for r in rows],
                [computed_at for _ in rows],
            )
            cursor.execute(
                """
                WITH incoming AS (
                    SELECT * FROM unnest(
                        %s::date[], %s::text[], %s::text[], %s::text[],
                        %s::integer[], %s::integer[], %s::integer[], %s::integer[], %s::integer[],
                        %s::integer[], %s::integer[], %s::integer[], %s::integer[],
                        %s::integer[], %s::integer[], %s::text[], %s::text[],
                        %s::bigint[], %s::timestamptz[]
                    ) AS v(
                        trade_date, board_kind, board_native_id, security_board,
                        member_count, assessable_count, confirmed_roster_count,
                        confirmed_extra_count, confirmed_total_count,
                        excluded_st_count, not_applicable_count, unknown_eligibility_count,
                        unknown_st_count, missing_raw_or_limit_count, unknown_limit_count,
                        assessment_status, source_time_quality, snapshot_id, computed_at
                    )
                )
                INSERT INTO stock.limit_board_commonality_day (
                    trade_date, board_kind, board_native_id, security_board,
                    member_count, assessable_count, confirmed_roster_count,
                    confirmed_extra_count, confirmed_total_count,
                    excluded_st_count, not_applicable_count, unknown_eligibility_count,
                    unknown_st_count, missing_raw_or_limit_count, unknown_limit_count,
                    assessment_status, source_time_quality, snapshot_id, computed_at
                )
                SELECT * FROM incoming
                ON CONFLICT (trade_date, board_kind, board_native_id, security_board)
                DO UPDATE SET
                    member_count = EXCLUDED.member_count,
                    assessable_count = EXCLUDED.assessable_count,
                    confirmed_roster_count = EXCLUDED.confirmed_roster_count,
                    confirmed_extra_count = EXCLUDED.confirmed_extra_count,
                    confirmed_total_count = EXCLUDED.confirmed_total_count,
                    excluded_st_count = EXCLUDED.excluded_st_count,
                    not_applicable_count = EXCLUDED.not_applicable_count,
                    unknown_eligibility_count = EXCLUDED.unknown_eligibility_count,
                    unknown_st_count = EXCLUDED.unknown_st_count,
                    missing_raw_or_limit_count = EXCLUDED.missing_raw_or_limit_count,
                    unknown_limit_count = EXCLUDED.unknown_limit_count,
                    assessment_status = EXCLUDED.assessment_status,
                    source_time_quality = EXCLUDED.source_time_quality,
                    snapshot_id = EXCLUDED.snapshot_id,
                    computed_at = EXCLUDED.computed_at
                WHERE ROW(
                    stock.limit_board_commonality_day.member_count,
                    stock.limit_board_commonality_day.assessable_count,
                    stock.limit_board_commonality_day.confirmed_roster_count,
                    stock.limit_board_commonality_day.confirmed_extra_count,
                    stock.limit_board_commonality_day.confirmed_total_count,
                    stock.limit_board_commonality_day.excluded_st_count,
                    stock.limit_board_commonality_day.not_applicable_count,
                    stock.limit_board_commonality_day.unknown_eligibility_count,
                    stock.limit_board_commonality_day.unknown_st_count,
                    stock.limit_board_commonality_day.missing_raw_or_limit_count,
                    stock.limit_board_commonality_day.unknown_limit_count,
                    stock.limit_board_commonality_day.assessment_status,
                    stock.limit_board_commonality_day.source_time_quality,
                    stock.limit_board_commonality_day.snapshot_id
                ) IS DISTINCT FROM ROW(
                    EXCLUDED.member_count,
                    EXCLUDED.assessable_count,
                    EXCLUDED.confirmed_roster_count,
                    EXCLUDED.confirmed_extra_count,
                    EXCLUDED.confirmed_total_count,
                    EXCLUDED.excluded_st_count,
                    EXCLUDED.not_applicable_count,
                    EXCLUDED.unknown_eligibility_count,
                    EXCLUDED.unknown_st_count,
                    EXCLUDED.missing_raw_or_limit_count,
                    EXCLUDED.unknown_limit_count,
                    EXCLUDED.assessment_status,
                    EXCLUDED.source_time_quality,
                    EXCLUDED.snapshot_id
                )
                """,
                cols,
            )
            written_rows = int(cursor.rowcount or 0)

            # 清理同日不再存在于当前有效快照目录的旧派生键（保原 T0 与历史来源）
            valid_kinds = [r.board_kind for r in rows]
            valid_ids = [r.board_native_id for r in rows]
            valid_sbs = [r.security_board for r in rows]
            cursor.execute(
                """
                WITH valid_keys AS (
                    SELECT * FROM unnest(%s::text[], %s::text[], %s::text[])
                        AS vk(board_kind, board_native_id, security_board)
                )
                DELETE FROM stock.limit_board_commonality_day t
                WHERE t.trade_date = %s
                  AND NOT EXISTS (
                      SELECT 1 FROM valid_keys vk
                      WHERE vk.board_kind = t.board_kind
                        AND vk.board_native_id = t.board_native_id
                        AND vk.security_board = t.security_board
                  )
                """,
                (valid_kinds, valid_ids, valid_sbs, session),
            )
            deleted_rows = int(cursor.rowcount or 0)
        else:
            cursor.execute(
                "DELETE FROM stock.limit_board_commonality_day WHERE trade_date = %s",
                (session,),
            )
            deleted_rows = int(cursor.rowcount or 0)

        overall_status = (
            "NO_CHANGE"
            if written_rows == 0 and deleted_rows == 0
            else "PARTIAL"
            if reconciliation_mismatch
            else "COMPLETED"
        )
        return {
            "status": overall_status,
            "trade_date": session.isoformat(),
            "row_count": len(rows),
            "written_rows": written_rows,
            "deleted_rows": deleted_rows,
            "reconciliation_mismatch": reconciliation_mismatch,
            "snapshot_ids": snaps,
        }


def _fetch_commonality_rows_by_day_board(
    cursor: Any,
    *,
    sessions: Sequence[date],
    board_kind: str | None = None,
    board_native_id: str | None = None,
) -> tuple[
    dict[tuple[date, str, str], dict[str, dict[str, Any]]],
    dict[tuple[str, str], str],
    dict[tuple[date, str, str], int],
    dict[tuple[date, str, str], str],
]:
    """批量从窄表读取指定日期集合（及可选单组）的分层行与板块名称。"""
    if not sessions:
        return {}, {}, {}, {}
    clauses = ["t.trade_date = ANY(%s::date[])"]
    params: list[Any] = [list(sessions)]
    if board_kind in COMMONALITY_BOARD_KINDS:
        clauses.append("t.board_kind = %s")
        params.append(board_kind)
    if board_native_id:
        clauses.append("t.board_native_id = %s")
        params.append(board_native_id)
    where_sql = " AND ".join(clauses)
    cursor.execute(
        f"""
        SELECT t.trade_date, t.board_kind, t.board_native_id, t.security_board,
               t.member_count, t.assessable_count, t.confirmed_roster_count,
               t.confirmed_extra_count, t.confirmed_total_count,
               t.excluded_st_count, t.not_applicable_count,
               t.unknown_eligibility_count, t.unknown_st_count,
               t.missing_raw_or_limit_count, t.unknown_limit_count,
               t.assessment_status, t.source_time_quality, t.snapshot_id,
               c.board_name
        FROM stock.limit_board_commonality_day t
        JOIN stock.limit_research_coverage_day cov
          ON cov.trade_date = t.trade_date AND NOT cov.needs_refresh
        LEFT JOIN stock.tdx_sector_catalog c
          ON c.snapshot_id = t.snapshot_id
         AND c.board_kind = t.board_kind
         AND c.board_native_id = t.board_native_id
        WHERE {where_sql}
        ORDER BY t.trade_date, t.board_kind, t.board_native_id, t.security_board
        """,
        tuple(params),
    )
    cols = [col.name for col in cursor.description]
    by_key: dict[tuple[date, str, str], dict[str, dict[str, Any]]] = {}
    names: dict[tuple[str, str], str] = {}
    snap_by_key: dict[tuple[date, str, str], int] = {}
    quality_by_key: dict[tuple[date, str, str], str] = {}
    for raw in cursor.fetchall():
        row = dict(zip(cols, raw, strict=True))
        key = (row["trade_date"], str(row["board_kind"]), str(row["board_native_id"]))
        by_key.setdefault(key, {})[str(row["security_board"])] = row
        if row.get("board_name"):
            names[(str(row["board_kind"]), str(row["board_native_id"]))] = str(
                row["board_name"]
            )
        snap_by_key[key] = int(row["snapshot_id"])
        quality_by_key[key] = str(row["source_time_quality"] or "NON_PIT")
    return by_key, names, snap_by_key, quality_by_key


def _load_sector_context_for_day_in_cursor(
    cursor: Any,
    *,
    session: date,
) -> dict[tuple[str, str], dict[str, Any]]:
    """只读关联现役 R03 Native 与 Rotation 阶段事实，不修改现役公式。"""
    context: dict[tuple[str, str], dict[str, Any]] = {}
    cursor.execute(
        """
        SELECT board_kind, board_native_id, maturity_status, breadth_up_ratio,
               quote_coverage, assessment_status
        FROM stock.r03_sector_native_day_facts
        WHERE trade_date = %s
        """,
        (session,),
    )
    for bkind, bid, maturity, breadth, qcov, astat in cursor.fetchall():
        context[(str(bkind), str(bid))] = {
            "native_maturity": maturity,
            "breadth_up_ratio": float(breadth) if breadth is not None else None,
            "quote_coverage": float(qcov) if qcov is not None else None,
            "native_status": astat,
            "rotation_state": None,
            "rotation_status": None,
        }
    cursor.execute(
        """
        SELECT board_kind, board_native_id, rotation_state, assessment_status
        FROM stock.r03_sector_rotation_board_day_facts
        WHERE trade_date = %s
        """,
        (session,),
    )
    for bkind, bid, rot_state, rot_status in cursor.fetchall():
        entry = context.setdefault(
            (str(bkind), str(bid)),
            {
                "native_maturity": None,
                "breadth_up_ratio": None,
                "quote_coverage": None,
                "native_status": None,
                "rotation_state": None,
                "rotation_status": None,
            },
        )
        entry["rotation_state"] = rot_state
        entry["rotation_status"] = rot_status
    return context


def _load_board_linked_themes_in_cursor(
    cursor: Any,
    *,
    research_date: date | None = None,
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """只读加载现役 catalyst_board_relation 已绑定产业主题。"""
    cursor.execute(
        """
        SELECT br.board_kind, br.board_native_id, t.theme_id, t.name,
               t.lifecycle_stage, t.research_date
        FROM stock.catalyst_board_relation br
        JOIN stock.catalyst_theme t ON t.theme_id = br.theme_id
        WHERE (%s::date IS NULL OR t.research_date <= %s)
        ORDER BY t.theme_id DESC
        """,
        (research_date, research_date),
    )
    out: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for bkind, bid, tid, name, stage, rdate in cursor.fetchall():
        out.setdefault((str(bkind), str(bid)), []).append(
            {
                "theme_id": int(tid),
                "name": str(name),
                "lifecycle_stage": stage,
                "research_date": rdate.isoformat() if isinstance(rdate, date) else None,
            }
        )
    return out


def _serialize_metrics(metrics: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "member_count": metrics["member_count"],
        "assessable_count": metrics["assessable_count"],
        "confirmed_roster_count": metrics["confirmed_roster_count"],
        "confirmed_extra_count": metrics["confirmed_extra_count"],
        "confirmed_total_count": metrics["confirmed_total_count"],
        "density": fraction_to_float(metrics["density"]),
        "expected": fraction_to_float(metrics["expected"]),
        "excess": fraction_to_float(metrics["excess"]),
        "lift": fraction_to_float(metrics["lift"]),
        "denominator_complete": bool(metrics["denominator_complete"]),
        "reconciliation_ok": bool(metrics["reconciliation_ok"]),
        "reconciliation_errors": list(metrics["reconciliation_errors"]),
        "assessment_status": metrics["assessment_status"],
        "excluded_st_count": metrics["excluded_st_count"],
        "not_applicable_count": metrics["not_applicable_count"],
        "unknown_eligibility_count": metrics["unknown_eligibility_count"],
        "unknown_st_count": metrics["unknown_st_count"],
        "missing_raw_or_limit_count": metrics["missing_raw_or_limit_count"],
        "unknown_limit_count": metrics["unknown_limit_count"],
        "by_board": metrics["by_board"],
    }


def _serialize_windows(rolling: Mapping[str, Any]) -> dict[str, Any]:
    windows_out: dict[str, Any] = {}
    for k, w in (rolling.get("windows") or {}).items():
        windows_out[k] = {
            **w,
            "pooled_density": fraction_to_float(w.get("pooled_density")),
            "median_daily_density": fraction_to_float(w.get("median_daily_density")),
            "median_daily_excess": fraction_to_float(w.get("median_daily_excess")),
        }
    base = dict(rolling.get("baseline_prior_20") or {})
    base["median_density"] = fraction_to_float(base.get("median_density"))
    base["median_excess"] = fraction_to_float(base.get("median_excess"))
    return {"windows": windows_out, "baseline_prior_20": base}


def read_limit_commonality_groups(
    config: Mapping[str, Any],
    *,
    session: date,
    sessions: Sequence[date],
    cutoff: date,
    board_kind: str | None = None,
    sort: str = "EXCESS",
    only_active: bool = False,
    offset: int = 0,
    limit: int = 50,
    research_date: date | None = None,
) -> dict[str, Any]:
    """只读查询目标日全量行业/GN 市场共性分组（含近 30 会话窗口、基线、Rotation 与独立分页）。"""
    if session > cutoff:
        raise ValueError("查询日期超过研究截止")
    with _transaction(config, write=False) as (_, cursor, _):
        if not commonality_schema_ready_in_cursor(cursor):
            return {
                "view": "groups",
                "status": "NOT_DEPLOYED",
                "target_session": session.isoformat(),
                "research_date": research_date.isoformat() if research_date else None,
                "source_time_quality": "UNKNOWN",
                "summary": None,
                "market_board_coverage": {},
                "cross_industry_themes": [],
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
            }

        valid_sessions = [d for d in sessions if d <= session]
        window_days = valid_sessions[-MAX_SERIES_WINDOW_SESSIONS:]
        prev_session = valid_sessions[-2] if len(valid_sessions) >= 2 else None

        by_key, names, snap_by_key, quality_by_key = (
            _fetch_commonality_rows_by_day_board(
                cursor, sessions=window_days, board_kind=board_kind
            )
        )
        market_cov_by_day = _load_market_board_coverage_in_cursor(
            cursor, sessions=window_days
        )
        day_keys = [(bkind, bid) for (d, bkind, bid) in by_key.keys() if d == session]
        if not day_keys:
            return {
                "view": "groups",
                "status": "NOT_COMPUTED",
                "target_session": session.isoformat(),
                "research_date": research_date.isoformat() if research_date else None,
                "source_time_quality": "NON_PIT",
                "summary": {
                    "total_groups": 0,
                    "active_groups": 0,
                    "new_cluster_groups": 0,
                    "denominator_complete_groups": 0,
                    "unmapped_t0_count": None,
                    "confirmed_t0_total": None,
                },
                "market_board_coverage": market_cov_by_day.get(session, {}),
                "cross_industry_themes": [],
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
            }

        sector_ctx = _load_sector_context_for_day_in_cursor(cursor, session=session)
        linked_themes = _load_board_linked_themes_in_cursor(
            cursor, research_date=research_date
        )

        # 计算当日未映射至任何当日已绑定板块的 T0 数量与当日总确证 T0 数
        snaps_today = resolve_r03_board_snapshots_in_cursor(cursor, session=session)
        cursor.execute(
            """
            SELECT e.source_symbol
            FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day d
              ON d.trade_date = e.t0_session AND NOT d.needs_refresh
            WHERE e.t0_session = %s AND e.currently_confirmed
            """,
            (session,),
        )
        confirmed_t0_syms = {str(r[0]) for r in cursor.fetchall()}
        mapped_t0_syms: set[str] = set()
        if snaps_today and confirmed_t0_syms:
            cursor.execute(
                """
                SELECT DISTINCT m.source_symbol
                FROM stock.tdx_sector_catalog c
                JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
                WHERE c.snapshot_id = ANY(%s::bigint[])
                  AND m.source_symbol = ANY(%s::text[])
                """,
                (list(snaps_today.values()), sorted(confirmed_t0_syms)),
            )
            mapped_t0_syms = {str(r[0]) for r in cursor.fetchall()}
        unmapped_t0_count = (
            len(confirmed_t0_syms - mapped_t0_syms) if snaps_today else None
        )

        # 跨行业已证产业主题摘要（仅报告支持样本数，不编造市场全体分母）
        cursor.execute(
            """
            SELECT t.theme_id, t.name, t.lifecycle_stage, t.research_date,
                   COUNT(DISTINCT e.limit_event_id) AS matched_t0_count,
                   COUNT(DISTINCT e.source_symbol) AS matched_symbol_count
            FROM stock.catalyst_theme t
            JOIN stock.catalyst_theme_event te ON te.theme_id = t.theme_id
            JOIN stock.catalyst_stock_relation sr ON sr.catalyst_event_id = te.catalyst_event_id
            JOIN stock.limit_research_event e
              ON e.source_symbol = sr.source_symbol
             AND e.t0_session = %s AND e.currently_confirmed
            WHERE (%s::date IS NULL OR t.research_date <= %s)
            GROUP BY t.theme_id, t.name, t.lifecycle_stage, t.research_date
            ORDER BY matched_symbol_count DESC, t.theme_id DESC
            LIMIT 30
            """,
            (session, research_date, research_date),
        )
        cross_industry_themes = [
            {
                "theme_id": int(tid),
                "name": str(tname),
                "lifecycle_stage": stage,
                "research_date": rdate.isoformat() if isinstance(rdate, date) else None,
                "matched_t0_count": int(t0_cnt),
                "matched_symbol_count": int(sym_cnt),
                "denominator_note": "SEMANTIC_THEME_NO_MARKET_DENOMINATOR",
            }
            for tid, tname, stage, rdate, t0_cnt, sym_cnt in cursor.fetchall()
        ]

        # 组装每组完整指标、前 20 日基线与相邻日变化提示
        all_items: list[dict[str, Any]] = []
        active_groups = 0
        new_cluster_groups = 0
        denom_complete_groups = 0

        for bkind, bid in sorted(set(day_keys)):
            metrics_by_day: dict[date, dict[str, Any]] = {}
            for d in window_days:
                buckets = by_key.get((d, bkind, bid))
                if buckets:
                    metrics_by_day[d] = compute_board_commonality_metrics(
                        bucket_rows=buckets,
                        market_board_coverage=market_cov_by_day.get(d),
                    )
            today_m = metrics_by_day[session]
            prev_m = metrics_by_day.get(prev_session) if prev_session else None
            rolling = compute_rolling_commonality_windows(
                sessions=window_days,
                target_session=session,
                metrics_by_session=metrics_by_day,
            )
            prev_confirmed = (
                int(prev_m["confirmed_total_count"])
                if prev_m is not None
                and prev_m.get("confirmed_total_count") is not None
                else None
            )
            today_confirmed = int(today_m["confirmed_total_count"] or 0)
            prev_snap = (
                snap_by_key.get((prev_session, bkind, bid)) if prev_session else None
            )
            today_snap = snap_by_key.get((session, bkind, bid))
            new_cluster_signal = bool(
                prev_confirmed is not None
                and prev_confirmed < 2
                and today_confirmed >= 2
                and prev_snap == today_snap
            )
            if today_confirmed > 0:
                active_groups += 1
            if new_cluster_signal:
                new_cluster_groups += 1
            if today_m["denominator_complete"]:
                denom_complete_groups += 1

            sctx = sector_ctx.get((bkind, bid), {})
            entry = {
                "board_kind": bkind,
                "board_native_id": bid,
                "board_name": names.get((bkind, bid), bid),
                "snapshot_id": today_snap,
                "source_time_quality": quality_by_key.get(
                    (session, bkind, bid), "NON_PIT"
                ),
                **today_m,
                "prev_session": prev_session.isoformat() if prev_session else None,
                "prev_confirmed_total_count": prev_confirmed,
                "confirmed_delta_vs_prev": (
                    today_confirmed - prev_confirmed
                    if prev_confirmed is not None
                    else None
                ),
                "snapshot_changed_vs_prev": (
                    prev_snap is not None
                    and today_snap is not None
                    and prev_snap != today_snap
                ),
                "new_cluster_signal": new_cluster_signal,
                "single_stock_streak_only": today_confirmed == 1,
                "rolling": _serialize_windows(rolling),
                "sector_context": sctx,
                "linked_themes": linked_themes.get((bkind, bid), []),
            }
            all_items.append(entry)

        filtered = (
            [item for item in all_items if int(item["confirmed_total_count"] or 0) > 0]
            if only_active
            else all_items
        )

        # 确定性稳定排序
        sort_upper = str(sort or "EXCESS").upper()
        if sort_upper == "CONFIRMED":
            filtered.sort(
                key=lambda x: (
                    -int(x["confirmed_total_count"] or 0),
                    commonality_group_sort_key(x),
                )
            )
        elif sort_upper == "DENSITY":
            filtered.sort(
                key=lambda x: (
                    -(1 if x["denominator_complete"] else 0),
                    -(float(x["density"]) if x["density"] is not None else -1.0),
                    commonality_group_sort_key(x),
                )
            )
        elif sort_upper == "LIFT":
            filtered.sort(
                key=lambda x: (
                    -(1 if x["denominator_complete"] else 0),
                    -(float(x["lift"]) if x["lift"] is not None else -1.0),
                    commonality_group_sort_key(x),
                )
            )
        else:
            filtered.sort(key=commonality_group_sort_key)

        total = len(filtered)
        page_raw = filtered[offset : offset + limit]
        page_items = [
            {
                "board_kind": item["board_kind"],
                "board_native_id": item["board_native_id"],
                "board_name": item["board_name"],
                "snapshot_id": item["snapshot_id"],
                "source_time_quality": item["source_time_quality"],
                **_serialize_metrics(item),
                "prev_session": item["prev_session"],
                "prev_confirmed_total_count": item["prev_confirmed_total_count"],
                "confirmed_delta_vs_prev": item["confirmed_delta_vs_prev"],
                "snapshot_changed_vs_prev": item["snapshot_changed_vs_prev"],
                "new_cluster_signal": item["new_cluster_signal"],
                "single_stock_streak_only": item["single_stock_streak_only"],
                "rolling": item["rolling"],
                "sector_context": item["sector_context"],
                "linked_themes": item["linked_themes"],
            }
            for item in page_raw
        ]

        return {
            "view": "groups",
            "status": "AVAILABLE",
            "target_session": session.isoformat(),
            "research_date": research_date.isoformat() if research_date else None,
            "source_time_quality": "NON_PIT",
            "summary": {
                "total_groups": len(all_items),
                "active_groups": active_groups,
                "new_cluster_groups": new_cluster_groups,
                "denominator_complete_groups": denom_complete_groups,
                "unmapped_t0_count": unmapped_t0_count,
                "confirmed_t0_total": len(confirmed_t0_syms),
            },
            "market_board_coverage": market_cov_by_day.get(session, {}),
            "cross_industry_themes": cross_industry_themes,
            "total": total,
            "offset": offset,
            "limit": limit,
            "items": page_items,
        }


def read_limit_commonality_series(
    config: Mapping[str, Any],
    *,
    session: date,
    sessions: Sequence[date],
    cutoff: date,
    board_kind: str,
    board_native_id: str,
    window_sessions: int = MAX_SERIES_WINDOW_SESSIONS,
) -> dict[str, Any]:
    """读取单个板块近最多 30 官方会话的日级轨迹、窗口统计、前 20 日基线及相邻原子演化。"""
    if session > cutoff:
        raise ValueError("查询日期超过研究截止")
    if board_kind not in COMMONALITY_BOARD_KINDS:
        raise ValueError("板块类型仅支持 INDUSTRY / CONCEPT")
    capped_window = max(1, min(int(window_sessions), MAX_SERIES_WINDOW_SESSIONS))
    valid_sessions = [d for d in sessions if d <= session]
    window_days = valid_sessions[-capped_window:]
    prev_session = valid_sessions[-2] if len(valid_sessions) >= 2 else None

    with _transaction(config, write=False) as (_, cursor, _):
        if not commonality_schema_ready_in_cursor(cursor):
            return {
                "view": "series",
                "status": "NOT_DEPLOYED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "points": [],
            }

        by_key, names, snap_by_key, quality_by_key = (
            _fetch_commonality_rows_by_day_board(
                cursor,
                sessions=window_days,
                board_kind=board_kind,
                board_native_id=board_native_id,
            )
        )
        market_cov_by_day = _load_market_board_coverage_in_cursor(
            cursor, sessions=window_days
        )

        metrics_by_day: dict[date, dict[str, Any]] = {}
        points: list[dict[str, Any]] = []
        for d in window_days:
            buckets = by_key.get((d, board_kind, board_native_id))
            if not buckets:
                # 缺日明确标 NOT_COMPUTED，绝不补 0
                points.append(
                    {
                        "trade_date": d.isoformat(),
                        "status": "NOT_COMPUTED",
                        "snapshot_id": None,
                        "source_time_quality": "UNKNOWN",
                        "member_count": None,
                        "assessable_count": None,
                        "confirmed_roster_count": None,
                        "confirmed_extra_count": None,
                        "confirmed_total_count": None,
                        "density": None,
                        "expected": None,
                        "excess": None,
                        "lift": None,
                    }
                )
                continue
            m = compute_board_commonality_metrics(
                bucket_rows=buckets,
                market_board_coverage=market_cov_by_day.get(d),
            )
            metrics_by_day[d] = m
            sm = _serialize_metrics(m)
            points.append(
                {
                    "trade_date": d.isoformat(),
                    "status": sm["assessment_status"],
                    "snapshot_id": snap_by_key.get((d, board_kind, board_native_id)),
                    "source_time_quality": quality_by_key.get(
                        (d, board_kind, board_native_id), "NON_PIT"
                    ),
                    "member_count": sm["member_count"],
                    "assessable_count": sm["assessable_count"],
                    "confirmed_roster_count": sm["confirmed_roster_count"],
                    "confirmed_extra_count": sm["confirmed_extra_count"],
                    "confirmed_total_count": sm["confirmed_total_count"],
                    "density": sm["density"],
                    "expected": sm["expected"],
                    "excess": sm["excess"],
                    "lift": sm["lift"],
                }
            )

        rolling = _serialize_windows(
            compute_rolling_commonality_windows(
                sessions=window_days,
                target_session=session,
                metrics_by_session=metrics_by_day,
            )
        )

        # 统计窗口内真实事件次数 vs 去重证券数（同一证券多次 T0 绝不混淆）
        valid_snap_days = [
            (d, snap_by_key[(d, board_kind, board_native_id)])
            for d in window_days
            if (d, board_kind, board_native_id) in snap_by_key
        ]
        recent_events_count = 0
        recent_unique_symbols: set[str] = set()
        t0_by_day: dict[date, set[str]] = {}
        if valid_snap_days:
            cursor.execute(
                """
                WITH day_snaps AS (
                    SELECT * FROM unnest(%s::date[], %s::bigint[]) AS ds(trade_date, snapshot_id)
                )
                SELECT ds.trade_date, e.source_symbol, e.limit_event_id
                FROM day_snaps ds
                JOIN stock.tdx_sector_catalog c
                  ON c.snapshot_id = ds.snapshot_id
                 AND c.board_kind = %s AND c.board_native_id = %s
                JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
                JOIN stock.limit_research_event e
                  ON e.t0_session = ds.trade_date
                 AND e.source_symbol = m.source_symbol
                 AND e.currently_confirmed
                """,
                (
                    [d for d, _ in valid_snap_days],
                    [s for _, s in valid_snap_days],
                    board_kind,
                    board_native_id,
                ),
            )
            for t_day, sym, _ev_id in cursor.fetchall():
                recent_events_count += 1
                recent_unique_symbols.add(str(sym))
                t0_by_day.setdefault(t_day, set()).add(str(sym))

        # 严格相邻官方会话原子演化（目标日 vs 上一官方会话）
        curr_snap = snap_by_key.get((session, board_kind, board_native_id))
        prev_snap = (
            snap_by_key.get((prev_session, board_kind, board_native_id))
            if prev_session
            else None
        )
        curr_members: set[str] | None = None
        prev_members: set[str] | None = None
        if curr_snap is not None:
            cursor.execute(
                """
                SELECT m.source_symbol
                FROM stock.tdx_sector_catalog c
                JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
                WHERE c.snapshot_id = %s AND c.board_kind = %s AND c.board_native_id = %s
                """,
                (curr_snap, board_kind, board_native_id),
            )
            curr_members = {str(r[0]) for r in cursor.fetchall()}
        if prev_snap is not None:
            cursor.execute(
                """
                SELECT m.source_symbol
                FROM stock.tdx_sector_catalog c
                JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
                WHERE c.snapshot_id = %s AND c.board_kind = %s AND c.board_native_id = %s
                """,
                (prev_snap, board_kind, board_native_id),
            )
            prev_members = {str(r[0]) for r in cursor.fetchall()}

        curr_evidence = None
        left_probe = (
            (t0_by_day.get(prev_session, set()) - t0_by_day.get(session, set()))
            if prev_session and prev_snap is not None and curr_snap is not None
            else set()
        )
        if left_probe:
            cursor.execute(
                """
                SELECT directory_capture_id, stock_basic_capture_id, directory_status
                FROM stock.limit_research_coverage_day
                WHERE trade_date = %s AND NOT needs_refresh
                """,
                (session,),
            )
            crow = cursor.fetchone()
            if crow:
                bundle = load_limit_day_classification_in_cursor(
                    cursor,
                    session=session,
                    cutoff=cutoff,
                    directory_capture_id=crow[0],
                    stock_basic_capture_id=crow[1],
                    directory_reconciled=(crow[2] == "RECONCILED"),
                    extra_symbols=sorted(left_probe),
                )
                curr_evidence = bundle.evidence_by_symbol

        adjacent_evolution = compute_adjacent_session_evolution(
            curr_confirmed=t0_by_day.get(session, set()),
            prev_confirmed=(
                t0_by_day.get(prev_session, set())
                if prev_session is not None and prev_snap is not None
                else None
            ),
            curr_board_members=curr_members,
            prev_board_members=prev_members,
            curr_evidence_by_symbol=curr_evidence,
            curr_snapshot_id=curr_snap,
            prev_snapshot_id=prev_snap,
            curr_status=(
                metrics_by_day[session]["assessment_status"]
                if session in metrics_by_day
                else "NOT_COMPUTED"
            ),
            prev_status=(
                metrics_by_day[prev_session]["assessment_status"]
                if prev_session in metrics_by_day
                else None
            ),
        )
        sector_ctx = _load_sector_context_for_day_in_cursor(
            cursor, session=session
        ).get((board_kind, board_native_id), {})

        return {
            "view": "series",
            "status": "AVAILABLE" if metrics_by_day else "NOT_COMPUTED",
            "target_session": session.isoformat(),
            "board_kind": board_kind,
            "board_native_id": board_native_id,
            "board_name": names.get((board_kind, board_native_id), board_native_id),
            "source_time_quality": quality_by_key.get(
                (session, board_kind, board_native_id), "NON_PIT"
            ),
            "window_sessions": len(window_days),
            "recent_events_count": recent_events_count,
            "recent_unique_symbol_count": len(recent_unique_symbols),
            "rolling": rolling,
            "adjacent_evolution": adjacent_evolution,
            "sector_context": sector_ctx,
            "points": points,
        }


def read_limit_commonality_members(
    config: Mapping[str, Any],
    *,
    session: date,
    cutoff: date,
    board_kind: str,
    board_native_id: str,
    member_scope: str = "LIMIT_UP",
    offset: int = 0,
    limit: int = 50,
    research_date: date | None = None,
) -> dict[str, Any]:
    """有界读取选中板块当日涨停 T0 成员或专题内未涨停可评估同类成员（绝不写入正式选股/Focus/Cohort）。"""
    if session > cutoff:
        raise ValueError("查询日期超过研究截止")
    scope = str(member_scope or "LIMIT_UP").upper()
    if scope not in {"LIMIT_UP", "NON_LIMIT_UP"}:
        raise ValueError("member_scope 仅支持 LIMIT_UP / NON_LIMIT_UP")

    with _transaction(config, write=False) as (_, cursor, _):
        snaps = resolve_r03_board_snapshots_in_cursor(cursor, session=session)
        snap_id = snaps.get(board_kind)
        if snap_id is None:
            return {
                "view": "members",
                "member_scope": scope,
                "status": "NOT_COMPUTED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
            }

        cursor.execute(
            """
            SELECT c.board_name, m.source_symbol
            FROM stock.tdx_sector_catalog c
            LEFT JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
            WHERE c.snapshot_id = %s AND c.board_kind = %s AND c.board_native_id = %s
            ORDER BY m.source_symbol
            """,
            (snap_id, board_kind, board_native_id),
        )
        rows = cursor.fetchall()
        if not rows:
            return {
                "view": "members",
                "member_scope": scope,
                "status": "NOT_COMPUTED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
            }
        board_name = str(rows[0][0] or board_native_id)
        member_symbols = [str(r[1]) for r in rows if r[1]]

        if scope == "LIMIT_UP":
            from .limit_research import read_limit_daily_context

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day d
                  ON d.trade_date = e.t0_session AND NOT d.needs_refresh
                WHERE e.t0_session = %s AND e.currently_confirmed
                  AND e.source_symbol = ANY(%s::text[])
                """,
                (session, member_symbols),
            )
            (total,) = cursor.fetchone()
            cursor.execute(
                """
                SELECT e.limit_event_id, e.source_symbol, e.board_at_t0,
                       e.outside_roster, e.raw_limit_price, e.raw_t0_close,
                       e.t0_streak_exact, e.t0_streak_lower_bound, e.t0_one_word,
                       e.pre_ret5, e.pre_ret20, e.pre_position20, e.pre_position20_quality,
                       e.t0_amount_ratio20, e.t0_amount_ratio20_quality,
                       e.birth_platform_breakout, e.birth_trend_acceleration,
                       e.birth_d2_scenario, e.birth_board_resonance,
                       e.t0_evidence_quality,
                       r.raw_amount, r.raw_turn,
                       b.display_name,
                       latest_a.review_status, latest_a.summary AS review_summary
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day d
                  ON d.trade_date = e.t0_session AND NOT d.needs_refresh
                LEFT JOIN stock.source_raw_daily r
                  ON r.session_date = e.t0_session AND r.source_symbol = e.source_symbol
                 AND r.raw_source_capture_id = e.raw_source_capture_id
                LEFT JOIN LATERAL (
                    SELECT sb.display_name
                    FROM stock.source_baostock_stock_basic sb
                    WHERE sb.source_symbol = e.source_symbol
                      AND sb.source_capture_id = d.stock_basic_capture_id
                    LIMIT 1
                ) b ON TRUE
                LEFT JOIN LATERAL (
                    SELECT a.review_status, a.summary
                    FROM stock.limit_catalyst_assessment a
                    WHERE a.limit_event_id = e.limit_event_id
                      AND (%s::date IS NULL OR a.research_date <= %s)
                    ORDER BY a.research_date DESC LIMIT 1
                ) latest_a ON TRUE
                WHERE e.t0_session = %s AND e.currently_confirmed
                  AND e.source_symbol = ANY(%s::text[])
                ORDER BY COALESCE(e.t0_streak_exact, e.t0_streak_lower_bound, 0) DESC,
                         e.limit_event_id ASC
                OFFSET %s LIMIT %s
                """,
                (research_date, research_date, session, member_symbols, offset, limit),
            )
            cols = [c.name for c in cursor.description]
            page_rows = [dict(zip(cols, raw, strict=True)) for raw in cursor.fetchall()]
            daily_ctx = read_limit_daily_context(
                cursor,
                keys=[(session, str(r["source_symbol"])) for r in page_rows],
                cutoff=cutoff,
            )
            items = []
            exact_first = 0
            multi_streak = 0
            unknown_streak = 0
            raw_amount_sum = 0.0
            raw_amount_known = 0
            for r in page_rows:
                sym = str(r["source_symbol"])
                ctx = daily_ctx.get((session, sym), {})
                if r.get("t0_streak_exact") == 1:
                    exact_first += 1
                elif (r.get("t0_streak_exact") or 0) >= 2 or (
                    r.get("t0_streak_lower_bound") or 0
                ) >= 2:
                    multi_streak += 1
                else:
                    unknown_streak += 1
                if r.get("raw_amount") is not None:
                    raw_amount_sum += float(r["raw_amount"])
                    raw_amount_known += 1
                items.append(
                    {
                        **r,
                        "raw_limit_price": float(r["raw_limit_price"])
                        if r.get("raw_limit_price") is not None
                        else None,
                        "raw_t0_close": float(r["raw_t0_close"])
                        if r.get("raw_t0_close") is not None
                        else None,
                        "pre_ret5": float(r["pre_ret5"])
                        if r.get("pre_ret5") is not None
                        else None,
                        "pre_ret20": float(r["pre_ret20"])
                        if r.get("pre_ret20") is not None
                        else None,
                        "pre_position20": float(r["pre_position20"])
                        if r.get("pre_position20") is not None
                        else None,
                        "t0_amount_ratio20": float(r["t0_amount_ratio20"])
                        if r.get("t0_amount_ratio20") is not None
                        else None,
                        "raw_amount": float(r["raw_amount"])
                        if r.get("raw_amount") is not None
                        else None,
                        "raw_turn": float(r["raw_turn"])
                        if r.get("raw_turn") is not None
                        else None,
                        "daily_context": ctx,
                        "review_status": r.get("review_status") or "PENDING",
                    }
                )
            return {
                "view": "members",
                "member_scope": "LIMIT_UP",
                "status": "AVAILABLE",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "snapshot_id": snap_id,
                "source_time_quality": "NON_PIT",
                "total": int(total),
                "offset": offset,
                "limit": limit,
                "profile_summary": {
                    "page_exact_first_count": exact_first,
                    "page_multi_streak_count": multi_streak,
                    "page_unknown_streak_count": unknown_streak,
                    "page_raw_amount_sum": round(raw_amount_sum, 2)
                    if raw_amount_known
                    else None,
                    "page_raw_amount_known": raw_amount_known,
                    "page_raw_amount_unknown": len(page_rows) - raw_amount_known,
                },
                "items": items,
            }

        # NON_LIMIT_UP：仅限当日已证 close_limit_up='FALSE' 的可评估同板块成员（绝不把未知限价当未涨停）
        cursor.execute(
            """
            SELECT directory_capture_id, stock_basic_capture_id, directory_status
            FROM stock.limit_research_coverage_day
            WHERE trade_date = %s AND NOT needs_refresh
            """,
            (session,),
        )
        crow = cursor.fetchone()
        if not crow:
            return {
                "view": "members",
                "member_scope": "NON_LIMIT_UP",
                "status": "NOT_COMPUTED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
            }
        bundle = load_limit_day_classification_in_cursor(
            cursor,
            session=session,
            cutoff=cutoff,
            directory_capture_id=crow[0],
            stock_basic_capture_id=crow[1],
            directory_reconciled=(crow[2] == "RECONCILED"),
            extra_symbols=member_symbols,
        )
        from stock_a.research.limit_research import _classify

        non_limit_symbols = sorted(
            sym
            for sym in member_symbols
            if sym not in bundle.coverage.confirmed
            and _classify(bundle.evidence_by_symbol.get(sym)) == "close_not_limit_up"
        )
        total = len(non_limit_symbols)
        page_syms = non_limit_symbols[offset : offset + limit]
        if not page_syms:
            return {
                "view": "members",
                "member_scope": "NON_LIMIT_UP",
                "status": "AVAILABLE",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "snapshot_id": snap_id,
                "source_time_quality": "NON_PIT",
                "scope_note": "专题内未涨停同类观察（仅已证可评估非涨停成员，不写入原正式选股/Focus/Cohort）",
                "total": total,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
            }

        from .limit_research import read_limit_daily_context

        daily_ctx = read_limit_daily_context(
            cursor, keys=[(session, s) for s in page_syms], cutoff=cutoff
        )
        cursor.execute(
            """
            SELECT r.source_symbol, r.raw_close, r.raw_amount, r.raw_turn,
                   l.touched_limit_up, b.display_name
            FROM stock.source_raw_daily r
            LEFT JOIN stock.source_price_limit_day_facts l
              ON l.target_session = r.session_date
             AND l.source_symbol = r.source_symbol
             AND l.source_capture_id = r.raw_source_capture_id
            LEFT JOIN stock.source_baostock_stock_basic b
              ON b.source_symbol = r.source_symbol
             AND b.source_capture_id = %s
            WHERE r.session_date = %s AND r.source_symbol = ANY(%s::text[])
            """,
            (crow[1], session, page_syms),
        )
        raw_map = {
            str(sym): {
                "raw_close": float(cl) if cl is not None else None,
                "raw_amount": float(amt) if amt is not None else None,
                "raw_turn": float(turn) if turn is not None else None,
                "touched_limit_up": touched,
                "display_name": dname,
            }
            for sym, cl, amt, turn, touched, dname in cursor.fetchall()
        }
        items = []
        for sym in page_syms:
            ctx = daily_ctx.get((session, sym), {})
            rm = raw_map.get(sym, {})
            has_signal = bool(
                ctx.get("anchor_states")
                or ctx.get("rps5_change_state") in {"IMPROVED", "EMERGING"}
                or ctx.get("trend") in {"UPTREND", "UPTREND_STRONG"}
            )
            has_profile = ctx.get("trend") is not None or ctx.get("rps20") is not None
            peer_category = (
                "PEER_WITH_STRUCTURE_SIGNAL"
                if has_signal
                else "PEER_WITHOUT_STRUCTURE_SIGNAL"
                if has_profile
                else "PEER_STRUCTURE_INPUT_UNKNOWN"
            )
            items.append(
                {
                    "source_symbol": sym,
                    "display_name": rm.get("display_name"),
                    "board": bundle.evidence_by_symbol[sym].board
                    if sym in bundle.evidence_by_symbol
                    else None,
                    "raw_close": rm.get("raw_close"),
                    "raw_amount": rm.get("raw_amount"),
                    "raw_turn": rm.get("raw_turn"),
                    "touched_limit_up": rm.get("touched_limit_up"),
                    "peer_category": peer_category,
                    "daily_context": ctx,
                }
            )
        return {
            "view": "members",
            "member_scope": "NON_LIMIT_UP",
            "status": "AVAILABLE",
            "target_session": session.isoformat(),
            "board_kind": board_kind,
            "board_native_id": board_native_id,
            "board_name": board_name,
            "snapshot_id": snap_id,
            "source_time_quality": "NON_PIT",
            "scope_note": "专题内未涨停同类观察（仅已证可评估非涨停成员，不写入原正式选股/Focus/Cohort）",
            "total": total,
            "offset": offset,
            "limit": limit,
            "items": items,
            "profile_summary": {
                "with_signal": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_WITH_STRUCTURE_SIGNAL"
                ),
                "without_signal": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_WITHOUT_STRUCTURE_SIGNAL"
                ),
                "structure_unknown": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_STRUCTURE_INPUT_UNKNOWN"
                ),
            },
        }


def read_commonality_summary_for_auto(
    cursor: Any,
    *,
    market_session: date | None,
    clock: datetime,
    samples_by_symbol: Mapping[str, Mapping[str, Any]],
    top_excess_limit: int = 8,
) -> dict[str, Any]:
    """为 Auto 准入与轻量上下文提供完整程序候选及分层摘要（0132 未部署时优雅返回 NOT_DEPLOYED）。"""
    if market_session is None:
        return {
            "status": "NO_MARKET_SESSION",
            "groups_all": [],
            "top_excess_groups": [],
            "new_cluster_groups": [],
            "residual_t0_items": [],
            "group_total": 0,
            "new_group_total": 0,
            "residual_t0_total": len(samples_by_symbol),
            "unmapped_t0_count": len(samples_by_symbol),
            "has_more": False,
        }
    if not commonality_schema_ready_in_cursor(cursor):
        return {
            "status": "NOT_DEPLOYED",
            "groups_all": [],
            "top_excess_groups": [],
            "new_cluster_groups": [],
            "residual_t0_items": [],
            "group_total": 0,
            "new_group_total": 0,
            "residual_t0_total": len(samples_by_symbol),
            "unmapped_t0_count": None,
            "has_more": False,
        }

    # 查找上一官方会话（从已存共性日或覆盖日中取严格前一日）
    cursor.execute(
        """
        SELECT DISTINCT trade_date
        FROM stock.limit_board_commonality_day
        WHERE trade_date <= %s
        ORDER BY trade_date DESC
        LIMIT 2
        """,
        (market_session,),
    )
    days = [r[0] for r in cursor.fetchall()]
    if not days or days[0] != market_session:
        return {
            "status": "NOT_COMPUTED",
            "groups_all": [],
            "top_excess_groups": [],
            "new_cluster_groups": [],
            "residual_t0_items": [],
            "group_total": 0,
            "new_group_total": 0,
            "residual_t0_total": len(samples_by_symbol),
            "unmapped_t0_count": None,
            "has_more": False,
        }
    prev_day = days[1] if len(days) >= 2 else None
    probe_days = [d for d in (prev_day, market_session) if d is not None]
    by_key, names, snap_by_key, _ = _fetch_commonality_rows_by_day_board(
        cursor, sessions=probe_days
    )
    market_cov = _load_market_board_coverage_in_cursor(cursor, sessions=probe_days)
    sector_ctx = _load_sector_context_for_day_in_cursor(cursor, session=market_session)

    # 批量获取当日确证 T0 所属板块成员映射
    snaps = resolve_r03_board_snapshots_in_cursor(
        cursor, session=market_session, clock=clock
    )
    board_t0_members: dict[tuple[str, str], list[dict[str, Any]]] = {}
    mapped_t0_symbols: set[str] = set()
    if snaps and samples_by_symbol:
        cursor.execute(
            """
            SELECT c.board_kind, c.board_native_id, m.source_symbol
            FROM stock.tdx_sector_catalog c
            JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
            WHERE c.snapshot_id = ANY(%s::bigint[])
              AND m.source_symbol = ANY(%s::text[])
            ORDER BY c.board_kind, c.board_native_id, m.source_symbol
            """,
            (list(snaps.values()), sorted(samples_by_symbol.keys())),
        )
        for bkind, bid, sym in cursor.fetchall():
            sym_str = str(sym)
            sample = samples_by_symbol.get(sym_str)
            if sample is not None:
                board_t0_members.setdefault((str(bkind), str(bid)), []).append(
                    dict(sample)
                )
                mapped_t0_symbols.add(sym_str)

    groups_all: list[dict[str, Any]] = []
    for (d, bkind, bid), buckets in by_key.items():
        if d != market_session:
            continue
        m = compute_board_commonality_metrics(
            bucket_rows=buckets, market_board_coverage=market_cov.get(market_session)
        )
        confirmed_total = int(m["confirmed_total_count"] or 0)
        members = board_t0_members.get((bkind, bid), [])
        max_streak = max((int(s.get("streak_count") or 1) for s in members), default=0)
        if confirmed_total == 0 and not members:
            continue
        prev_buckets = by_key.get((prev_day, bkind, bid)) if prev_day else None
        prev_m = (
            compute_board_commonality_metrics(
                bucket_rows=prev_buckets, market_board_coverage=market_cov.get(prev_day)
            )
            if prev_buckets
            else None
        )
        prev_confirmed = (
            int(prev_m["confirmed_total_count"])
            if prev_m is not None and prev_m.get("confirmed_total_count") is not None
            else None
        )
        new_cluster = bool(
            prev_confirmed is not None
            and prev_confirmed < 2
            and confirmed_total >= 2
            and snap_by_key.get((prev_day, bkind, bid))
            == snap_by_key.get((market_session, bkind, bid))
        )
        groups_all.append(
            {
                "theme_key": f"BOARD:{bkind}:{bid}",
                "theme_id": None,
                "name": names.get((bkind, bid), bid),
                "candidate_kind": "BOARD_CLUSTER",
                "board_kind": bkind,
                "board_native_id": bid,
                "stocks": members,
                "limit_up_count": confirmed_total,
                "confirmed_roster_count": m["confirmed_roster_count"],
                "confirmed_extra_count": m["confirmed_extra_count"],
                "assessable_count": m["assessable_count"],
                "density": fraction_to_float(m["density"]),
                "expected": fraction_to_float(m["expected"]),
                "excess": fraction_to_float(m["excess"]),
                "lift": fraction_to_float(m["lift"]),
                "denominator_complete": m["denominator_complete"],
                "assessment_status": m["assessment_status"],
                "new_cluster_signal": new_cluster,
                "prev_confirmed_total_count": prev_confirmed,
                "single_stock_streak_only": confirmed_total == 1 and max_streak >= 2,
                "max_streak": max_streak,
                "sector_context": sector_ctx.get((bkind, bid), {}),
                "has_new_fact": new_cluster,
                "has_new_counter": False,
                "time_due": False,
                "condition_pending": False,
                "evidence_stock_count": 0,
            }
        )

    groups_all.sort(
        key=lambda g: (
            -(1 if g["denominator_complete"] else 0),
            -(1 if g["new_cluster_signal"] else 0),
            -(g["excess"] if g["excess"] is not None else float("-inf")),
            -int(g["limit_up_count"] or 0),
            g["theme_key"],
        )
    )
    top_groups = groups_all[: max(1, int(top_excess_limit))]
    new_groups = [g for g in groups_all if g["new_cluster_signal"]]

    covered_by_top: set[str] = {
        str(s["source_symbol"])
        for g in top_groups
        for s in g.get("stocks") or ()
        if s.get("source_symbol")
    }
    residual_items = [
        {
            "limit_event_id": s.get("limit_event_id"),
            "source_symbol": sym,
            "board_at_t0": s.get("board_at_t0"),
            "streak_count": s.get("streak_count"),
            "has_new_change": s.get("has_new_change"),
            "unmapped_board": sym not in mapped_t0_symbols,
        }
        for sym, s in sorted(samples_by_symbol.items())
        if sym not in covered_by_top
    ]
    return {
        "status": "AVAILABLE",
        "groups_all": groups_all,
        "top_excess_groups": [
            {
                "board_kind": g["board_kind"],
                "board_native_id": g["board_native_id"],
                "board_name": g["name"],
                "confirmed_roster": g["confirmed_roster_count"],
                "confirmed_extra": g["confirmed_extra_count"],
                "confirmed_total": g["limit_up_count"],
                "assessable": g["assessable_count"],
                "density": g["density"],
                "expected": g["expected"],
                "excess": g["excess"],
                "lift": g["lift"],
                "denominator_complete": g["denominator_complete"],
                "new_cluster_signal": g["new_cluster_signal"],
                "sector_context": g["sector_context"],
                "members": [
                    {
                        "limit_event_id": s.get("limit_event_id"),
                        "source_symbol": s.get("source_symbol"),
                    }
                    for s in (g.get("stocks") or ())[:10]
                ],
                "members_total": len(g.get("stocks") or ()),
            }
            for g in top_groups
        ],
        "new_cluster_groups": [
            {
                "board_kind": g["board_kind"],
                "board_native_id": g["board_native_id"],
                "board_name": g["name"],
                "confirmed_total": g["limit_up_count"],
                "prev_confirmed_total": g["prev_confirmed_total_count"],
                "excess": g["excess"],
                "assessable": g["assessable_count"],
            }
            for g in new_groups
        ],
        "residual_t0_items": residual_items,
        "group_total": len(groups_all),
        "new_group_total": len(new_groups),
        "residual_t0_total": len(residual_items),
        "unmapped_t0_count": len(set(samples_by_symbol.keys()) - mapped_t0_symbols),
        "has_more": len(groups_all) > len(top_groups),
    }
