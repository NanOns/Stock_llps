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
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from typing import Any

from stock_a.research.limit_commonality import (
    COMMONALITY_BOARD_KINDS,
    COMMONALITY_SECURITY_BOARDS,
    COMMONALITY_WINDOWS,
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
    load_limit_symbol_evidence_in_cursor,
)
from .source_raw import _transaction

INITIAL_COMMONALITY_WINDOW_SESSIONS = 30
MAX_SERIES_WINDOW_SESSIONS = 30
COMMONALITY_MODULE_CODE = "LIMIT_COMMONALITY"
_SHANGHAI_TZ = timezone(timedelta(hours=8))


def _research_day_cutoff_clock(research_date: date | None) -> datetime:
    """将研究自然日转为 Asia/Shanghai 当日结束时钟（用于可见性门禁）。"""
    now = datetime.now(timezone.utc)
    if research_date is None:
        return now
    day_end = datetime(
        research_date.year,
        research_date.month,
        research_date.day,
        tzinfo=_SHANGHAI_TZ,
    ) + timedelta(days=1)
    return min(day_end.astimezone(timezone.utc), now)


def _completeness_table_ready_in_cursor(cursor: Any) -> bool:
    cursor.execute("SELECT to_regclass('stock.module_session_completeness')")
    row = cursor.fetchone()
    return bool(row and row[0] is not None)


def commonality_schema_ready_in_cursor(cursor: Any) -> bool:
    """检查 0132 窄表 stock.limit_board_commonality_day 是否已部署。"""
    cursor.execute("SELECT to_regclass('stock.limit_board_commonality_day')")
    row = cursor.fetchone()
    return bool(row and row[0] is not None)


def commonality_schema_ready(config: Mapping[str, Any]) -> bool:
    """只读检查 0132 迁移是否已应用。"""
    with _transaction(config, write=False) as (_, cursor, _):
        return commonality_schema_ready_in_cursor(cursor)


def resolve_r03_board_snapshots_batch_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
    clock: datetime | None = None,
) -> dict[date, dict[str, int]]:
    """批量按现役 R03 目标日已完成绑定（含合法 NO_CHANGE）解析各日行业/概念快照 ID，绝不前填。"""
    clean_days = sorted({d for d in sessions if type(d) is date})
    if not clean_days:
        return {}
    cursor.execute(
        """
        WITH wanted AS (
            SELECT unnest(%s::date[]) AS target_session
        ), ledger_native AS (
            SELECT target_session, completeness_status, updated_at,
                   industry_snapshot_id, concept_snapshot_id
            FROM stock.module_session_completeness
            WHERE module_code = 'R03_SECTOR_NATIVE'
              AND scope_key = 'DEFAULT'
              AND target_session = ANY(%s::date[])
        ), latest_stage AS (
            SELECT DISTINCT ON (target_session)
                   target_session, status, expected_rows, verified_rows, updated_at,
                   industry_snapshot_id, concept_snapshot_id
            FROM stock.data_job_progress
            WHERE target_session = ANY(%s::date[])
              AND business_table = 'stock.r03_sector_native_day_facts'
            ORDER BY target_session, updated_at DESC, job_id DESC
        )
        SELECT w.target_session,
               CASE WHEN ln.completeness_status = 'COMPLETE' THEN
                    COALESCE(
                        ln.industry_snapshot_id,
                        CASE WHEN ls.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                                  AND ls.expected_rows = ls.verified_rows
                                  AND (%s::timestamptz IS NULL OR ls.updated_at <= %s)
                             THEN ls.industry_snapshot_id END
                    )
                    ELSE ls.industry_snapshot_id END AS industry_snapshot_id,
               CASE WHEN ln.completeness_status = 'COMPLETE' THEN
                    COALESCE(
                        ln.concept_snapshot_id,
                        CASE WHEN ls.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                                  AND ls.expected_rows = ls.verified_rows
                                  AND (%s::timestamptz IS NULL OR ls.updated_at <= %s)
                             THEN ls.concept_snapshot_id END
                    )
                    ELSE ls.concept_snapshot_id END AS concept_snapshot_id
        FROM wanted w
        LEFT JOIN ledger_native ln ON ln.target_session = w.target_session
        LEFT JOIN latest_stage ls ON ls.target_session = w.target_session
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
        (
            clean_days,
            clean_days,
            clean_days,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
        ),
    )
    out: dict[date, dict[str, int]] = {}
    all_snap_ids: set[int] = set()
    for day, ind_snap, con_snap in cursor.fetchall():
        entry: dict[str, int] = {}
        if ind_snap is not None:
            entry["INDUSTRY"] = int(ind_snap)
            all_snap_ids.add(int(ind_snap))
        if con_snap is not None:
            entry["CONCEPT"] = int(con_snap)
            all_snap_ids.add(int(con_snap))
        if entry:
            out[day] = entry
    if out and clock is not None and all_snap_ids:
        cursor.execute(
            """
            SELECT snapshot_id
            FROM stock.tdx_sector_source_snapshots
            WHERE snapshot_id = ANY(%s::bigint[]) AND observed_at <= %s
            """,
            (sorted(all_snap_ids), clock),
        )
        valid_ids = {int(r[0]) for r in cursor.fetchall()}
        filtered: dict[date, dict[str, int]] = {}
        for day, entry in out.items():
            kept = {k: v for k, v in entry.items() if v in valid_ids}
            if kept:
                filtered[day] = kept
        out = filtered
    return out


def resolve_r03_board_snapshots_in_cursor(
    cursor: Any,
    *,
    session: date,
    clock: datetime | None = None,
) -> dict[str, int]:
    """按现役 R03 目标日已完成绑定（含合法 NO_CHANGE）解析当日行业/概念快照 ID，绝不前填。"""
    return resolve_r03_board_snapshots_batch_in_cursor(
        cursor, sessions=(session,), clock=clock
    ).get(session, {})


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
    clock: datetime | None = None,
) -> tuple[dict[date, dict[str, dict[str, int]]], dict[date, str]]:
    """批量读取 stock.limit_research_coverage_board_day 作为全局 N_r / K_r 权威分母，并返回日级覆盖状态。"""
    if not sessions:
        return {}, {}
    cursor.execute(
        """
        SELECT d.trade_date, d.assessment_status, b.board, b.assessable,
               b.close_limit_up, b.target_board
        FROM stock.limit_research_coverage_day d
        LEFT JOIN stock.limit_research_coverage_board_day b
          ON b.trade_date = d.trade_date
        WHERE d.trade_date = ANY(%s::date[])
          AND NOT d.needs_refresh
          AND (%s::timestamptz IS NULL OR d.computed_at <= %s)
        """,
        (list(sessions), clock, clock),
    )
    out: dict[date, dict[str, dict[str, int]]] = {}
    day_status: dict[date, str] = {}
    for (
        trade_day,
        assess_status,
        board,
        assessable,
        close_up,
        target_board,
    ) in cursor.fetchall():
        day_status[trade_day] = str(assess_status or "NOT_COMPUTED")
        if board is not None:
            out.setdefault(trade_day, {})[str(board)] = {
                "assessable": int(assessable),
                "close_limit_up": int(close_up),
                "target_board": int(target_board),
            }
    return out, day_status


def mark_limit_commonality_stale_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
    reason: str = "上游涨停覆盖或 R03 板块快照已变更，共性派生待刷新。",
) -> int:
    """非破坏性标记指定交易日的共性完成态为 STALE（阻断脏读，绝不误删原 T0 或历史证据）。"""
    clean_days = sorted({d for d in sessions if type(d) is date})
    if not clean_days or not _completeness_table_ready_in_cursor(cursor):
        return 0
    cursor.execute(
        """
        UPDATE stock.module_session_completeness
        SET completeness_status = 'STALE',
            invalidated_reason = %s,
            updated_at = CURRENT_TIMESTAMP
        WHERE module_code = %s
          AND scope_key = 'DEFAULT'
          AND target_session = ANY(%s::date[])
          AND completeness_status <> 'STALE'
        """,
        (reason, COMMONALITY_MODULE_CODE, clean_days),
    )
    return int(cursor.rowcount or 0)


def invalidate_limit_commonality_days_in_cursor(
    cursor: Any,
    *,
    sessions: Sequence[date],
) -> int:
    """精准清理指定受影响交易日的共性派生行并标 STALE（仅当显式物理清理或源修订时调用）。"""
    clean_days = sorted({d for d in sessions if type(d) is date})
    if not clean_days or not commonality_schema_ready_in_cursor(cursor):
        return 0
    mark_limit_commonality_stale_in_cursor(
        cursor, sessions=clean_days, reason="物理清理受影响交易日共性派生行。"
    )
    cursor.execute(
        """
        DELETE FROM stock.limit_board_commonality_day
        WHERE trade_date = ANY(%s::date[])
        """,
        (clean_days,),
    )
    return int(cursor.rowcount or 0)


def inspect_limit_commonality_days(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    sessions: Sequence[date],
    candidate_days: Sequence[date] = (),
    explicit_maintenance_days: Sequence[date] = (),
    initial_window_sessions: int = INITIAL_COMMONALITY_WINDOW_SESSIONS,
) -> dict[date, dict[str, Any]]:
    """统一核验目标日集合的共性完成与待刷新状态（计划、刷新与收口复用同一判据）。"""
    valid_sessions = [d for d in sessions if d <= cutoff]
    valid_set = set(valid_sessions)
    recent_window = (
        valid_sessions[-max(1, int(initial_window_sessions)) :]
        if valid_sessions
        else []
    )
    requested_days = sorted(
        {d for d in (*candidate_days, *explicit_maintenance_days) if type(d) is date}
    )
    states: dict[date, dict[str, Any]] = {}
    with _transaction(config, write=False) as (_, cursor, _):
        if not commonality_schema_ready_in_cursor(cursor):
            for day in requested_days:
                states[day] = {
                    "status": "SCHEMA_NOT_DEPLOYED",
                    "expected_rows": 0,
                    "verified_rows": 0,
                    "snapshot_ids": {},
                }
            return states

        if not valid_sessions:
            for day in requested_days:
                states[day] = {
                    "status": "OUT_OF_SCOPE",
                    "expected_rows": 0,
                    "verified_rows": 0,
                    "snapshot_ids": {},
                }
            return states

        # 仅将历史已产或已登记完成态的日期纳入修订追踪，绝不因旧业务初始化 candidate_days 扩大首启 30 会话窗口
        existing_tracked_days: set[date] = set()
        cursor.execute(
            """
            SELECT DISTINCT trade_date
            FROM stock.limit_board_commonality_day
            WHERE trade_date <= %s
            """,
            (cutoff,),
        )
        existing_tracked_days.update(
            r[0] for r in cursor.fetchall() if type(r[0]) is date
        )
        has_completeness = _completeness_table_ready_in_cursor(cursor)
        if has_completeness:
            cursor.execute(
                """
                SELECT target_session
                FROM stock.module_session_completeness
                WHERE module_code = %s
                  AND scope_key = 'DEFAULT'
                  AND target_session <= %s
                """,
                (COMMONALITY_MODULE_CODE, cutoff),
            )
            existing_tracked_days.update(
                r[0] for r in cursor.fetchall() if type(r[0]) is date
            )

        scoped_base = set(recent_window) | existing_tracked_days
        # 普通 candidate_days 仅在首启 30 会话或已追踪历史内生效；仅显式维护日可超出首启窗口
        explicit_set = {d for d in explicit_maintenance_days if d <= cutoff}
        candidate_in_scope = {
            d for d in candidate_days if d <= cutoff and d in scoped_base
        }
        probe_days = sorted(
            (scoped_base | candidate_in_scope | explicit_set) & valid_set
        )
        probe_set = set(probe_days)
        for day in requested_days:
            if day not in probe_set:
                states[day] = {
                    "status": "OUT_OF_SCOPE",
                    "expected_rows": 0,
                    "verified_rows": 0,
                    "snapshot_ids": {},
                }
        if not probe_days:
            return states

        cursor.execute(
            """
            SELECT d.trade_date, d.computed_at
            FROM stock.limit_research_coverage_day d
            WHERE d.trade_date = ANY(%s::date[]) AND NOT d.needs_refresh
            """,
            (probe_days,),
        )
        cov_by_day = {day: computed_at for day, computed_at in cursor.fetchall()}
        for day in probe_days:
            if day not in cov_by_day:
                states[day] = {
                    "status": "MISSING_OR_STALE_BIRTH_COVERAGE",
                    "expected_rows": 0,
                    "verified_rows": 0,
                    "snapshot_ids": {},
                }
        if not cov_by_day:
            return states

        cov_days = sorted(cov_by_day.keys())
        snaps_by_day = resolve_r03_board_snapshots_batch_in_cursor(
            cursor, sessions=cov_days
        )
        for day in cov_days:
            if day not in snaps_by_day:
                states[day] = {
                    "status": "MISSING_R03_BINDING",
                    "expected_rows": 0,
                    "verified_rows": 0,
                    "snapshot_ids": {},
                }
        if not snaps_by_day:
            return states

        target_days = sorted(snaps_by_day.keys())
        # 全业务键精确比对：核对每个目标日的 (board_kind, board_native_id, security_board, snapshot_id)
        # 与当日合法绑定快照目录 × 4 桶是否完全同构（同数换组、缺一桶多一桶均可立即发现）
        day_kind_pairs: list[tuple[date, str, int]] = [
            (day, bkind, int(snap_id))
            for day in target_days
            for bkind, snap_id in snaps_by_day[day].items()
            if bkind in COMMONALITY_BOARD_KINDS
        ]
        key_diff_by_day: dict[
            date, tuple[int, int, int, int, int, datetime | None]
        ] = {}
        if day_kind_pairs:
            cursor.execute(
                """
                WITH target_snaps AS (
                    SELECT * FROM unnest(%s::date[], %s::text[], %s::bigint[])
                        AS ts(trade_date, board_kind, snapshot_id)
                ), buckets AS (
                    SELECT unnest(%s::text[]) AS security_board
                ), expected_keys AS (
                    SELECT ts.trade_date, c.board_kind, c.board_native_id,
                           b.security_board, ts.snapshot_id
                    FROM target_snaps ts
                    JOIN stock.tdx_sector_catalog c
                      ON c.snapshot_id = ts.snapshot_id
                     AND c.board_kind = ts.board_kind
                    CROSS JOIN buckets b
                ), actual_keys AS (
                    SELECT trade_date, board_kind, board_native_id,
                           security_board, snapshot_id, computed_at
                    FROM stock.limit_board_commonality_day
                    WHERE trade_date = ANY(%s::date[])
                ), joined AS (
                    SELECT COALESCE(e.trade_date, a.trade_date) AS trade_date,
                           (e.trade_date IS NOT NULL) AS in_expected,
                           (a.trade_date IS NOT NULL) AS in_actual,
                           (e.trade_date IS NOT NULL AND a.trade_date IS NOT NULL
                            AND e.snapshot_id <> a.snapshot_id) AS snap_mismatch,
                           a.computed_at
                    FROM expected_keys e
                    FULL OUTER JOIN actual_keys a
                      ON a.trade_date = e.trade_date
                     AND a.board_kind = e.board_kind
                     AND a.board_native_id = e.board_native_id
                     AND a.security_board = e.security_board
                )
                SELECT trade_date,
                       COUNT(*) FILTER (WHERE in_expected) AS exp_cnt,
                       COUNT(*) FILTER (WHERE in_actual) AS act_cnt,
                       COUNT(*) FILTER (WHERE in_expected AND NOT in_actual) AS missing_cnt,
                       COUNT(*) FILTER (WHERE in_actual AND NOT in_expected) AS extra_cnt,
                       COUNT(*) FILTER (WHERE snap_mismatch) AS snap_mismatch_cnt,
                       MIN(computed_at) FILTER (WHERE in_actual) AS min_comp
                FROM joined
                GROUP BY trade_date
                """,
                (
                    [x[0] for x in day_kind_pairs],
                    [x[1] for x in day_kind_pairs],
                    [x[2] for x in day_kind_pairs],
                    list(COMMONALITY_SECURITY_BOARDS),
                    target_days,
                ),
            )
            for (
                day,
                exp_cnt,
                act_cnt,
                miss_cnt,
                extra_cnt,
                snap_mis,
                min_comp,
            ) in cursor.fetchall():
                key_diff_by_day[day] = (
                    int(exp_cnt or 0),
                    int(act_cnt or 0),
                    int(miss_cnt or 0),
                    int(extra_cnt or 0),
                    int(snap_mis or 0),
                    min_comp,
                )

        completeness_by_day: dict[
            date, tuple[str, int | None, int | None, int | None, int | None, datetime]
        ] = {}
        if has_completeness:
            cursor.execute(
                """
                SELECT target_session, completeness_status,
                       industry_snapshot_id, concept_snapshot_id,
                       row_count, expected_row_count, last_verified_at
                FROM stock.module_session_completeness
                WHERE module_code = %s
                  AND scope_key = 'DEFAULT'
                  AND target_session = ANY(%s::date[])
                """,
                (COMMONALITY_MODULE_CODE, target_days),
            )
            for day, cstat, ind_s, con_s, rcnt, ercnt, last_v in cursor.fetchall():
                completeness_by_day[day] = (
                    str(cstat),
                    int(ind_s) if ind_s is not None else None,
                    int(con_s) if con_s is not None else None,
                    int(rcnt) if rcnt is not None else None,
                    int(ercnt) if ercnt is not None else None,
                    last_v,
                )

        for day in target_days:
            snaps = snaps_by_day[day]
            cov_comp = cov_by_day[day]
            exp_cnt, act_cnt, miss_cnt, extra_cnt, snap_mis, min_comp = (
                key_diff_by_day.get(day, (0, 0, 0, 0, 0, None))
            )
            needs_refresh = False
            # 1. 全目录×四桶业务键精确一致（缺键、多键、快照失配一律重算）
            if miss_cnt > 0 or extra_cnt > 0 or snap_mis > 0:
                needs_refresh = True
            # 2. 核对完成水位（复用 module_session_completeness，同输入重确认后下次 0 工作）
            elif has_completeness:
                mc = completeness_by_day.get(day)
                if mc is None:
                    needs_refresh = True
                else:
                    cstat, mc_ind, mc_con, mc_rcnt, mc_ercnt, last_v = mc
                    if (
                        cstat != "COMPLETE"
                        or mc_ind != snaps.get("INDUSTRY")
                        or mc_con != snaps.get("CONCEPT")
                        or mc_rcnt != exp_cnt
                        or mc_ercnt != exp_cnt
                        or last_v < cov_comp
                    ):
                        needs_refresh = True
            else:
                if exp_cnt > 0 and (min_comp is None or min_comp < cov_comp):
                    needs_refresh = True

            states[day] = {
                "status": "NEED_REFRESH" if needs_refresh else "ALREADY_COMPLETE",
                "expected_rows": exp_cnt,
                "verified_rows": act_cnt,
                "snapshot_ids": dict(snaps),
            }
        return states


def read_limit_commonality_refresh_days(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    sessions: Sequence[date],
    candidate_days: Sequence[date] = (),
    explicit_maintenance_days: Sequence[date] = (),
    initial_window_sessions: int = INITIAL_COMMONALITY_WINDOW_SESSIONS,
) -> list[date]:
    """识别需要补算或重算共性窄表的合法交易日（首启严格限最近 30 官方会话；已产历史修订单独纳入；全目录×四桶业务键精确校验）。"""
    states = inspect_limit_commonality_days(
        config,
        cutoff=cutoff,
        sessions=sessions,
        candidate_days=candidate_days,
        explicit_maintenance_days=explicit_maintenance_days,
        initial_window_sessions=initial_window_sessions,
    )
    return sorted(
        day for day, st in states.items() if st.get("status") == "NEED_REFRESH"
    )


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

        # 同任务内复用出生分类结果；绝不把板块额外符号混入全局 coverage 计算，仅按需有界补齐缺失成员证据
        if (
            precomputed_classification is not None
            and precomputed_classification.session == session
            and precomputed_classification.directory_capture_id == dir_cap_id
            and precomputed_classification.stock_basic_capture_id == basic_cap_id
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
                extra_symbols=(),
            )

        evidence_map = dict(bundle.evidence_by_symbol)
        missing_board_symbols = [
            sym for sym in all_board_symbols if sym not in evidence_map
        ]
        if missing_board_symbols:
            extra_ev, _extra_ls, _extra_in_dir = load_limit_symbol_evidence_in_cursor(
                cursor,
                session=session,
                cutoff=cutoff,
                symbols=missing_board_symbols,
                directory_capture_id=dir_cap_id,
                stock_basic_capture_id=basic_cap_id,
            )
            evidence_map.update(extra_ev)

        # 集合级严格全属性身份对账：核对真实 T0 键集合、listing_start、板别、RAW/限价 capture、限价/收盘价、名录外集合及三板别覆盖
        cursor.execute(
            """
            SELECT source_symbol, listing_start, outside_roster, board_at_t0,
                   raw_source_capture_id, raw_limit_price, raw_t0_close
            FROM stock.limit_research_event
            WHERE t0_session = %s AND currently_confirmed
            """,
            (session,),
        )
        saved_t0_rows = cursor.fetchall()
        saved_t0_by_sym = {
            str(r[0]): (r[1], r[2], r[3], r[4], r[5], r[6]) for r in saved_t0_rows
        }
        saved_t0_symbols = set(saved_t0_by_sym.keys())
        saved_extra_symbols = {
            sym for sym, vals in saved_t0_by_sym.items() if vals[1] is True
        }
        reconciliation_reasons: list[str] = []
        if len(saved_t0_rows) != int(saved_confirmed_total or 0):
            reconciliation_reasons.append("CONFIRMED_TOTAL_COUNT_MISMATCH")
        if saved_t0_symbols != set(bundle.coverage.confirmed):
            reconciliation_reasons.append("CONFIRMED_T0_SYMBOL_SET_MISMATCH")
        # 严格按唯一正式资格集合 coverage.confirmed 取正式 birth 子集对账，免疫 ST/未知ST 超集，
        # 同时保持对缺 birth、listing_start、板别、RAW capture、限价与收盘价的完整阻断核验。
        formal_births = {
            sym: bundle.birth_candidates[sym]
            for sym in bundle.coverage.confirmed
            if sym in bundle.birth_candidates
        }
        if saved_t0_symbols != set(formal_births.keys()):
            reconciliation_reasons.append("CONFIRMED_T0_BIRTH_CANDIDATE_MISMATCH")
        else:
            for sym, saved_vals in saved_t0_by_sym.items():
                birth = formal_births.get(sym)
                if birth is None:
                    reconciliation_reasons.append(f"MISSING_BIRTH_CANDIDATE:{sym}")
                    break
                s_ls, _s_extra, s_board, s_raw_cap, s_upper, s_close = saved_vals
                if s_ls != birth.listing_start:
                    reconciliation_reasons.append(
                        f"CONFIRMED_T0_LISTING_START_MISMATCH:{sym}"
                    )
                    break
                if (
                    s_board != birth.board
                    or s_raw_cap != birth.raw_source_capture_id
                    or s_upper != birth.raw_limit_price
                    or s_close != birth.raw_close
                ):
                    reconciliation_reasons.append(
                        f"CONFIRMED_T0_EVIDENCE_MISMATCH:{sym}"
                    )
                    break
        if bundle.roster is not None:
            calc_extra = set(bundle.coverage.extra_confirmed or ())
            if saved_extra_symbols != calc_extra:
                reconciliation_reasons.append("EXTRA_CONFIRMED_SYMBOL_SET_MISMATCH")
        if bundle.coverage.board_counts is not None:
            saved_board_cov_map, _ = _load_market_board_coverage_in_cursor(
                cursor, sessions=(session,)
            )
            saved_board_cov = saved_board_cov_map.get(session, {})
            for b in TARGET_BOARDS:
                calc_b = bundle.coverage.board_counts.get(b) or {}
                saved_b = saved_board_cov.get(b)
                if saved_b is None or (
                    int(calc_b.get("assessable", -1)) != saved_b["assessable"]
                    or int(calc_b.get("close_limit_up", -1))
                    != saved_b["close_limit_up"]
                ):
                    reconciliation_reasons.append(f"BOARD_COVERAGE_MISMATCH:{b}")
                    break
        reconciliation_mismatch = bool(reconciliation_reasons)

        cursor.execute("SELECT CURRENT_TIMESTAMP")
        (computed_at,) = cursor.fetchone()
        expected_row_count = len(members_by_key) * len(COMMONALITY_SECURITY_BOARDS)

        if reconciliation_mismatch:
            # 实际 T0 事实与重分类不一致：保原确证证据零改动，绝不把不可靠重分类写成有效派生统计或下界，显式阻断
            if _completeness_table_ready_in_cursor(cursor):
                cursor.execute(
                    """
                    INSERT INTO stock.module_session_completeness (
                        module_code, scope_key, target_session, completeness_status,
                        row_count, expected_row_count,
                        industry_snapshot_id, concept_snapshot_id,
                        invalidated_reason, verified_research_cutoff,
                        last_verified_at, updated_at
                    )
                    VALUES (%s, 'DEFAULT', %s, 'INCOMPLETE', 0, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (module_code, scope_key, target_session)
                    DO UPDATE SET
                        completeness_status = 'INCOMPLETE',
                        expected_row_count = EXCLUDED.expected_row_count,
                        industry_snapshot_id = EXCLUDED.industry_snapshot_id,
                        concept_snapshot_id = EXCLUDED.concept_snapshot_id,
                        invalidated_reason = EXCLUDED.invalidated_reason,
                        verified_research_cutoff = EXCLUDED.verified_research_cutoff,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (
                        COMMONALITY_MODULE_CODE,
                        session,
                        expected_row_count,
                        snaps.get("INDUSTRY"),
                        snaps.get("CONCEPT"),
                        ",".join(reconciliation_reasons),
                        cutoff,
                        computed_at,
                        computed_at,
                    ),
                )
            return {
                "status": "RECONCILIATION_MISMATCH",
                "trade_date": session.isoformat(),
                "row_count": 0,
                "expected_rows": expected_row_count,
                "verified_rows": 0,
                "written_rows": 0,
                "deleted_rows": 0,
                "reconciliation_mismatch": True,
                "reconciliation_reasons": reconciliation_reasons,
                "snapshot_ids": snaps,
            }

        rows: list[BoardCommonalityRow] = aggregate_board_commonality_day(
            trade_date=session,
            roster=bundle.roster,
            coverage=bundle.coverage,
            evidence_by_symbol=evidence_map,
            board_members_by_key=members_by_key,
            snapshot_id_by_kind=snaps,
            source_time_quality_by_kind={k: "NON_PIT" for k in snaps},
        )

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

        # 同事务独立目录×四桶全业务键读回核验（绝不以 len(rows) 自证）
        exp_kinds = [k for k in snaps if k in COMMONALITY_BOARD_KINDS]
        exp_snaps = [int(snaps[k]) for k in exp_kinds]
        cursor.execute(
            """
            WITH target_snaps AS (
                SELECT * FROM unnest(%s::text[], %s::bigint[]) AS ts(board_kind, snapshot_id)
            ), buckets AS (
                SELECT unnest(%s::text[]) AS security_board
            ), expected_keys AS (
                SELECT c.board_kind, c.board_native_id, b.security_board, ts.snapshot_id
                FROM target_snaps ts
                JOIN stock.tdx_sector_catalog c
                  ON c.snapshot_id = ts.snapshot_id
                 AND c.board_kind = ts.board_kind
                CROSS JOIN buckets b
            ), actual_keys AS (
                SELECT board_kind, board_native_id, security_board, snapshot_id
                FROM stock.limit_board_commonality_day
                WHERE trade_date = %s
            )
            SELECT COUNT(*) FILTER (WHERE e.board_native_id IS NOT NULL) AS exp_cnt,
                   COUNT(*) FILTER (WHERE a.board_native_id IS NOT NULL) AS act_cnt,
                   COUNT(*) FILTER (WHERE e.board_native_id IS NOT NULL AND a.board_native_id IS NULL) AS miss_cnt,
                   COUNT(*) FILTER (WHERE a.board_native_id IS NOT NULL AND e.board_native_id IS NULL) AS extra_cnt,
                   COUNT(*) FILTER (WHERE e.board_native_id IS NOT NULL AND a.board_native_id IS NOT NULL AND e.snapshot_id <> a.snapshot_id) AS snap_mis_cnt
            FROM expected_keys e
            FULL OUTER JOIN actual_keys a
              ON a.board_kind = e.board_kind
             AND a.board_native_id = e.board_native_id
             AND a.security_board = e.security_board
            """,
            (exp_kinds, exp_snaps, list(COMMONALITY_SECURITY_BOARDS), session),
        )
        rb_exp, rb_act, rb_miss, rb_extra, rb_snap_mis = cursor.fetchone()
        rb_exp_int = int(rb_exp or 0)
        rb_act_int = int(rb_act or 0)
        readback_ok = bool(
            rb_exp_int == expected_row_count
            and rb_act_int == rb_exp_int
            and int(rb_miss or 0) == 0
            and int(rb_extra or 0) == 0
            and int(rb_snap_mis or 0) == 0
        )

        # 同事务登记/刷新现役 module_session_completeness 完成水位（同输入 0 写入也推进 last_verified_at，避免永久重算）
        if _completeness_table_ready_in_cursor(cursor):
            comp_status = "COMPLETE" if readback_ok else "INCOMPLETE"
            inv_reason = (
                None
                if readback_ok
                else f"READBACK_KEY_MISMATCH:exp={rb_exp_int},act={rb_act_int},miss={rb_miss},extra={rb_extra},snap={rb_snap_mis}"
            )
            cursor.execute(
                """
                INSERT INTO stock.module_session_completeness (
                    module_code, scope_key, target_session, completeness_status,
                    row_count, expected_row_count,
                    industry_snapshot_id, concept_snapshot_id,
                    invalidated_reason,
                    last_verified_at, updated_at
                )
                VALUES (%s, 'DEFAULT', %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (module_code, scope_key, target_session)
                DO UPDATE SET
                    completeness_status = EXCLUDED.completeness_status,
                    row_count = EXCLUDED.row_count,
                    expected_row_count = EXCLUDED.expected_row_count,
                    industry_snapshot_id = EXCLUDED.industry_snapshot_id,
                    concept_snapshot_id = EXCLUDED.concept_snapshot_id,
                    invalidated_reason = EXCLUDED.invalidated_reason,
                    last_verified_at = EXCLUDED.last_verified_at,
                    updated_at = EXCLUDED.updated_at
                """,
                (
                    COMMONALITY_MODULE_CODE,
                    session,
                    comp_status,
                    rb_act_int,
                    rb_exp_int,
                    snaps.get("INDUSTRY"),
                    snaps.get("CONCEPT"),
                    inv_reason,
                    computed_at,
                    computed_at,
                ),
            )

        if not readback_ok:
            return {
                "status": "READBACK_MISMATCH",
                "trade_date": session.isoformat(),
                "row_count": rb_act_int,
                "expected_rows": rb_exp_int,
                "verified_rows": rb_act_int,
                "written_rows": written_rows,
                "deleted_rows": deleted_rows,
                "reconciliation_mismatch": False,
                "reconciliation_reasons": [
                    f"READBACK_KEY_MISMATCH:exp={rb_exp_int},act={rb_act_int},miss={rb_miss},extra={rb_extra},snap={rb_snap_mis}"
                ],
                "snapshot_ids": snaps,
            }

        overall_status = (
            "NO_CHANGE" if written_rows == 0 and deleted_rows == 0 else "COMPLETED"
        )
        return {
            "status": overall_status,
            "trade_date": session.isoformat(),
            "row_count": rb_act_int,
            "expected_rows": rb_exp_int,
            "verified_rows": rb_act_int,
            "verified_empty_catalog": rb_exp_int == 0,
            "written_rows": written_rows,
            "deleted_rows": deleted_rows,
            "reconciliation_mismatch": False,
            "reconciliation_reasons": [],
            "snapshot_ids": snaps,
        }


def _fetch_commonality_rows_by_day_board(
    cursor: Any,
    *,
    sessions: Sequence[date],
    board_kind: str | None = None,
    board_native_id: str | None = None,
    clock: datetime | None = None,
) -> tuple[
    dict[tuple[date, str, str], dict[str, dict[str, Any]]],
    dict[tuple[str, str], str],
    dict[tuple[date, str, str], int],
    dict[tuple[date, str, str], str],
]:
    """批量从窄表读取当前合法有效的分层行与板块名称（统一必需 COMPLETE 台账、last_verified_at>=cov.computed_at、R03 快照与时钟门禁）。"""
    if not sessions:
        return {}, {}, {}, {}
    valid_snaps_by_day = resolve_r03_board_snapshots_batch_in_cursor(
        cursor, sessions=sessions, clock=clock
    )
    if not valid_snaps_by_day:
        return {}, {}, {}, {}

    valid_days = sorted(valid_snaps_by_day.keys())
    has_completeness = _completeness_table_ready_in_cursor(cursor)
    completeness_join = ""
    completeness_clauses: list[str] = []
    extra_params: list[Any] = []
    if has_completeness:
        # 严格门禁：必需存在 COMPLETE 登记、快照一致、last_verified_at >= cov.computed_at 且 <= clock
        expected_days = valid_days
        expected_ind = [valid_snaps_by_day[d].get("INDUSTRY") for d in expected_days]
        expected_con = [valid_snaps_by_day[d].get("CONCEPT") for d in expected_days]
        completeness_join = """
        JOIN (
            SELECT * FROM unnest(%s::date[], %s::bigint[], %s::bigint[])
                AS es(trade_date, expected_ind_snap, expected_con_snap)
        ) es ON es.trade_date = t.trade_date
        JOIN stock.module_session_completeness cmc
          ON cmc.module_code = %s
         AND cmc.scope_key = 'DEFAULT'
         AND cmc.target_session = t.trade_date
         AND cmc.completeness_status = 'COMPLETE'
         AND cmc.industry_snapshot_id IS NOT DISTINCT FROM es.expected_ind_snap
         AND cmc.concept_snapshot_id IS NOT DISTINCT FROM es.expected_con_snap
         AND cmc.last_verified_at >= cov.computed_at
         AND (%s::timestamptz IS NULL OR cmc.last_verified_at <= %s)
        """
        extra_params.extend(
            [
                expected_days,
                expected_ind,
                expected_con,
                COMMONALITY_MODULE_CODE,
                clock,
                clock,
            ]
        )
    else:
        completeness_clauses.append("t.computed_at >= cov.computed_at")

    clauses = [
        "t.trade_date = ANY(%s::date[])",
        "(%s::timestamptz IS NULL OR (t.computed_at <= %s AND cov.computed_at <= %s))",
        *completeness_clauses,
    ]
    params: list[Any] = [*extra_params, valid_days, clock, clock, clock]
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
        {completeness_join}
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
        d = row["trade_date"]
        bk = str(row["board_kind"])
        expected_snap = valid_snaps_by_day.get(d, {}).get(bk)
        if expected_snap is None or int(row["snapshot_id"]) != expected_snap:
            # 绑定快照已变更但尚未重算：绝不把旧快照行冒充当前有效结果
            continue
        key = (d, bk, str(row["board_native_id"]))
        by_key.setdefault(key, {})[str(row["security_board"])] = row
        if row.get("board_name"):
            names[(bk, str(row["board_native_id"]))] = str(row["board_name"])
        snap_by_key[key] = int(row["snapshot_id"])
        quality_by_key[key] = str(row["source_time_quality"] or "NON_PIT")
    return by_key, names, snap_by_key, quality_by_key


def _load_sector_context_for_day_in_cursor(
    cursor: Any,
    *,
    session: date,
    clock: datetime | None = None,
) -> dict[tuple[str, str], dict[str, Any]]:
    """按现役 module_session_completeness 门禁与真实物理列只读加载 R03 Native 与 Rotation 阶段事实。"""
    context: dict[tuple[str, str], dict[str, Any]] = {}
    # 遵循现役 R03 完成态门禁（与 limit_research.py::refresh_limit_board_changes 同口径）
    cursor.execute(
        """
        WITH targets(business_table, module_code) AS (
            VALUES
                ('stock.r03_sector_native_day_facts', 'R03_SECTOR_NATIVE'),
                ('stock.r03_sector_rotation_board_day_facts', 'R03_SECTOR_ROTATION')
        ), progress AS (
            SELECT DISTINCT ON (p.business_table)
                   p.business_table, p.status, p.updated_at
            FROM stock.data_job_progress p
            JOIN targets t ON t.business_table = p.business_table
            WHERE p.target_session = %s
            ORDER BY p.business_table, p.updated_at DESC, p.job_id DESC
        )
        SELECT t.module_code
        FROM targets t
        LEFT JOIN stock.module_session_completeness mc
          ON mc.module_code = t.module_code
         AND mc.scope_key = 'DEFAULT'
         AND mc.target_session = %s
        LEFT JOIN progress p ON p.business_table = t.business_table
        WHERE (
            mc.completeness_status = 'COMPLETE'
            AND (%s::timestamptz IS NULL OR mc.updated_at <= %s)
        ) OR (
            mc.target_session IS NULL
            AND p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
            AND (%s::timestamptz IS NULL OR p.updated_at <= %s)
        )
        """,
        (session, session, clock, clock, clock, clock),
    )
    ready_modules = {str(r[0]) for r in cursor.fetchall()}

    if "R03_SECTOR_NATIVE" in ready_modules:
        cursor.execute(
            """
            SELECT board_kind, board_id, display_maturity, display_quality,
                   health_state, exhaustion_level, emergence_level,
                   breadth, ma20_width, member_count, actual_quote_count,
                   suspended_count, unknown_quote_count
            FROM stock.r03_sector_native_day_facts
            WHERE trade_date = %s
            """,
            (session,),
        )
        for (
            bkind,
            bid,
            display_maturity,
            display_quality,
            health_state,
            exhaustion_level,
            emergence_level,
            breadth,
            ma20_width,
            member_cnt,
            actual_quote_cnt,
            suspended_cnt,
            unknown_quote_cnt,
        ) in cursor.fetchall():
            qcov = (
                round(float(actual_quote_cnt) / float(member_cnt), 6)
                if member_cnt is not None
                and int(member_cnt) > 0
                and actual_quote_cnt is not None
                else None
            )
            context[(str(bkind), str(bid))] = {
                "native_maturity": display_maturity,
                "native_quality": display_quality,
                "health_state": health_state,
                "exhaustion_level": exhaustion_level,
                "emergence_level": emergence_level,
                "breadth_up_ratio": float(breadth) if breadth is not None else None,
                "ma20_width": float(ma20_width) if ma20_width is not None else None,
                "quote_coverage": qcov,
                "actual_quote_count": int(actual_quote_cnt)
                if actual_quote_cnt is not None
                else None,
                "member_count": int(member_cnt) if member_cnt is not None else None,
                "suspended_count": int(suspended_cnt)
                if suspended_cnt is not None
                else None,
                "unknown_quote_count": int(unknown_quote_cnt)
                if unknown_quote_cnt is not None
                else None,
                "rotation_state": None,
                "rotation_pulse_raw_state": None,
                "rotation_status": "NOT_COMPUTED",
            }

    if "R03_SECTOR_ROTATION" in ready_modules:
        cursor.execute(
            """
            SELECT board_kind, board_id, rotation_state, pulse_raw_state,
                   last_known_state, reason_code
            FROM stock.r03_sector_rotation_board_day_facts
            WHERE trade_date = %s
            """,
            (session,),
        )
        for (
            bkind,
            bid,
            rot_state,
            pulse_raw,
            last_known,
            reason_code,
        ) in cursor.fetchall():
            entry = context.setdefault(
                (str(bkind), str(bid)),
                {
                    "native_maturity": None,
                    "native_quality": "NOT_COMPUTED",
                    "health_state": None,
                    "exhaustion_level": None,
                    "emergence_level": None,
                    "breadth_up_ratio": None,
                    "ma20_width": None,
                    "quote_coverage": None,
                    "actual_quote_count": None,
                    "member_count": None,
                    "suspended_count": None,
                    "unknown_quote_count": None,
                    "rotation_state": None,
                    "rotation_pulse_raw_state": None,
                    "rotation_status": "NOT_COMPUTED",
                },
            )
            entry["rotation_state"] = rot_state
            entry["rotation_pulse_raw_state"] = pulse_raw
            entry["rotation_last_known_state"] = last_known
            entry["rotation_reason_code"] = reason_code
            entry["rotation_status"] = (
                "UNKNOWN" if rot_state == "UNKNOWN" else "OBSERVED"
            )
    return context


def _load_board_linked_themes_in_cursor(
    cursor: Any,
    *,
    research_date: date | None = None,
    clock: datetime | None = None,
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """只读加载现役 catalyst_board_relation + catalyst_theme_day 已绑定产业主题（严格核验关联原文访问与核证时钟）。"""
    cutoff_clock = clock or _research_day_cutoff_clock(research_date)
    cursor.execute(
        """
        SELECT br.board_kind, br.board_native_id, t.theme_id, t.name,
               d.state, d.research_date, d.change_kind, d.accepted_at,
               d.coverage_status, d.counterpoints, br.mechanism,
               br.catalyst_event_id, br.evidence_id,
               ev.verification_status, ev.verification_at,
               ce.access_status, ce.retrieved_at, ce.access_attested_at, ce.stance
        FROM stock.catalyst_board_relation br
        JOIN stock.catalyst_theme t ON t.theme_id = br.theme_id
        JOIN stock.catalyst_event ev
          ON ev.catalyst_event_id = br.catalyst_event_id
         AND ev.accepted_at <= %s
        JOIN stock.catalyst_evidence ce
          ON ce.catalyst_event_id = br.catalyst_event_id
         AND ce.evidence_id = br.evidence_id
         AND ce.accepted_at <= %s
        LEFT JOIN LATERAL (
            SELECT day.state, day.research_date, day.change_kind,
                   day.accepted_at, day.coverage_status, day.counterpoints
            FROM stock.catalyst_theme_day day
            WHERE day.theme_id = t.theme_id
              AND (%s::date IS NULL OR day.research_date <= %s)
              AND day.accepted_at <= %s
            ORDER BY day.research_date DESC, day.accepted_at DESC
            LIMIT 1
        ) d ON TRUE
        WHERE br.linked_at <= %s
        ORDER BY d.research_date DESC NULLS LAST, t.theme_id DESC
        """,
        (
            cutoff_clock,
            cutoff_clock,
            research_date,
            research_date,
            cutoff_clock,
            cutoff_clock,
        ),
    )
    out: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for (
        bkind,
        bid,
        tid,
        name,
        state,
        rdate,
        change_kind,
        accepted_at,
        cov_status,
        counterpoints,
        mechanism,
        ev_id,
        evi_id,
        ev_verdict,
        ev_ver_at,
        ce_access,
        ce_ret,
        ce_att,
        ce_stance,
    ) in cursor.fetchall():
        attested_ok = bool(
            ce_access == "ACCESSED"
            and ce_ret is not None
            and ce_ret <= cutoff_clock
            and ce_att is not None
            and ce_att <= cutoff_clock
        )
        verdict_visible = (
            str(ev_verdict)
            if (ev_ver_at is not None and ev_ver_at <= cutoff_clock)
            else "UNVERIFIED"
        )
        if verdict_visible == "DISPUTED" or str(ce_stance or "").upper() == "COUNTER":
            evidence_status = "DISPUTED_OR_COUNTER"
            evidence_verified = False
        elif (
            attested_ok
            and verdict_visible == "VERIFIED"
            and str(ce_stance or "").upper() == "SUPPORT"
        ):
            evidence_status = "VERIFIED_ACCESSED"
            evidence_verified = True
        else:
            evidence_status = "CANDIDATE_UNVERIFIED"
            evidence_verified = False
        out.setdefault((str(bkind), str(bid)), []).append(
            {
                "theme_id": int(tid),
                "name": str(name),
                "state": state,
                "lifecycle_stage": state,
                "research_date": rdate.isoformat() if isinstance(rdate, date) else None,
                "change_kind": change_kind,
                "accepted_at": accepted_at.isoformat()
                if accepted_at is not None
                else None,
                "coverage_status": cov_status,
                "counterpoints": counterpoints,
                "mechanism": mechanism,
                "catalyst_event_id": int(ev_id),
                "evidence_id": int(evi_id),
                "evidence_verified": evidence_verified,
                "evidence_status": evidence_status,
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
        "observed_roster_density": fraction_to_float(
            metrics.get("observed_roster_density")
        ),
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


def _compute_board_mapping_coverage_in_cursor(
    cursor: Any,
    *,
    snaps: Mapping[str, int],
    t0_symbols: Sequence[str],
) -> dict[str, Any]:
    """按 (board_kind, snapshot_id) 严格配对计算行业/GN 分侧与联合 T0 映射覆盖（区分单侧绑定、合法零目录与未绑定）。"""
    clean_snaps = {
        k: int(v)
        for k, v in snaps.items()
        if k in COMMONALITY_BOARD_KINDS and v is not None
    }
    bound_kinds = sorted(clean_snaps.keys())
    missing_kinds = [k for k in COMMONALITY_BOARD_KINDS if k not in clean_snaps]
    both_bound = len(missing_kinds) == 0

    catalog_count_by_kind: dict[str, int | None] = {
        k: None for k in COMMONALITY_BOARD_KINDS
    }
    if clean_snaps:
        cursor.execute(
            """
            WITH pairs AS (
                SELECT * FROM unnest(%s::text[], %s::bigint[]) AS p(board_kind, snapshot_id)
            )
            SELECT p.board_kind, COUNT(c.id) AS cat_cnt
            FROM pairs p
            LEFT JOIN stock.tdx_sector_catalog c
              ON c.snapshot_id = p.snapshot_id
             AND c.board_kind = p.board_kind
            GROUP BY p.board_kind
            """,
            (list(clean_snaps.keys()), list(clean_snaps.values())),
        )
        for bkind, cnt in cursor.fetchall():
            catalog_count_by_kind[str(bkind)] = int(cnt or 0)

    clean_syms = sorted({str(s) for s in t0_symbols if s})
    mapped_by_kind: dict[str, set[str]] = {k: set() for k in COMMONALITY_BOARD_KINDS}
    board_t0_syms: dict[tuple[str, str], set[str]] = {}
    if clean_snaps and clean_syms:
        cursor.execute(
            """
            WITH pairs AS (
                SELECT * FROM unnest(%s::text[], %s::bigint[]) AS p(board_kind, snapshot_id)
            )
            SELECT c.board_kind, c.board_native_id, m.source_symbol
            FROM pairs p
            JOIN stock.tdx_sector_catalog c
              ON c.snapshot_id = p.snapshot_id
             AND c.board_kind = p.board_kind
            JOIN stock.tdx_sector_members m
              ON m.catalog_id = c.id
             AND m.source_symbol = ANY(%s::text[])
            ORDER BY c.board_kind, c.board_native_id, m.source_symbol
            """,
            (list(clean_snaps.keys()), list(clean_snaps.values()), clean_syms),
        )
        for bkind, bid, sym in cursor.fetchall():
            bk = str(bkind)
            sym_s = str(sym)
            mapped_by_kind[bk].add(sym_s)
            board_t0_syms.setdefault((bk, str(bid)), set()).add(sym_s)

    t0_set = set(clean_syms)
    mapped_any = mapped_by_kind["INDUSTRY"] | mapped_by_kind["CONCEPT"]
    unmatched_any = t0_set - mapped_any
    if both_bound:
        mapping_status = "COMPLETE"
        unmapped_t0_count: int | None = len(unmatched_any)
        mapping_unknown_t0_count = 0
    elif bound_kinds:
        mapping_status = "PARTIAL"
        unmapped_t0_count = None
        mapping_unknown_t0_count = len(unmatched_any)
    else:
        mapping_status = "UNKNOWN"
        unmapped_t0_count = None
        mapping_unknown_t0_count = len(t0_set)

    by_kind_mapping = {}
    for k in COMMONALITY_BOARD_KINDS:
        is_bound = k in clean_snaps
        by_kind_mapping[k] = {
            "bound": is_bound,
            "snapshot_id": clean_snaps.get(k),
            "catalog_count": catalog_count_by_kind.get(k),
            "mapped_t0_count": len(mapped_by_kind[k]) if is_bound else None,
            "unmapped_t0_count": len(t0_set - mapped_by_kind[k]) if is_bound else None,
        }

    return {
        "bound_board_kinds": bound_kinds,
        "missing_board_kinds": missing_kinds,
        "both_kinds_bound": both_bound,
        "mapping_coverage_status": mapping_status,
        "mapped_any_symbols": mapped_any,
        "mapped_by_kind": mapped_by_kind,
        "board_t0_symbols": board_t0_syms,
        "unmapped_t0_count": unmapped_t0_count,
        "mapping_unknown_t0_count": mapping_unknown_t0_count,
        "by_kind_mapping": by_kind_mapping,
    }


def _evaluate_new_cluster_signals_batch_in_cursor(
    cursor: Any,
    *,
    session: date,
    prev_session: date | None,
    cutoff: date,
    candidate_groups: Sequence[tuple[str, str, int | None, int | None]],
    curr_t0_by_group: Mapping[tuple[str, str], set[str]],
    curr_ls_by_sym: Mapping[str, date | None],
    curr_status_by_group: Mapping[tuple[str, str], str],
    prev_status_by_group: Mapping[tuple[str, str], str | None],
    clock: datetime | None = None,
) -> set[tuple[str, str]]:
    """统一复用 compute_adjacent_session_evolution 纯核批量判定新增聚集（groups 与 Auto 100% 同合同，零全市场逐组扫描）。"""
    if not candidate_groups or prev_session is None:
        return set()

    # 1. 收集所有候选组当日 T0 并集（有界小集合）
    probe_syms = sorted(
        {
            sym
            for bkind, bid, _ps, _cs in candidate_groups
            for sym in curr_t0_by_group.get((bkind, bid), ())
        }
    )
    if not probe_syms:
        return set()

    # 2. 读取前日覆盖捕获元信息（单行）并一次批量加载 probe_syms 的前日逐股资格与上市段
    cursor.execute(
        """
        SELECT directory_capture_id, stock_basic_capture_id
        FROM stock.limit_research_coverage_day
        WHERE trade_date = %s AND NOT needs_refresh
          AND (%s::timestamptz IS NULL OR computed_at <= %s)
        """,
        (prev_session, clock, clock),
    )
    prow = cursor.fetchone()
    if not prow:
        return set()
    prev_evidence_all, prev_ls_all, _prev_in_dir = load_limit_symbol_evidence_in_cursor(
        cursor,
        session=prev_session,
        cutoff=cutoff,
        symbols=probe_syms,
        directory_capture_id=prow[0],
        stock_basic_capture_id=prow[1],
    )

    # 3. 一次性查询候选组在前日快照中已存在的 T0 成员及 listing_start
    valid_prev_pairs = [
        (bkind, bid, int(prev_snap))
        for bkind, bid, prev_snap, _curr_snap in candidate_groups
        if prev_snap is not None
    ]
    if not valid_prev_pairs:
        return set()

    cursor.execute(
        """
        WITH pairs AS (
            SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[])
                AS p(board_kind, board_native_id, prev_snap)
        )
        SELECT p.board_kind, p.board_native_id, e.source_symbol, e.listing_start
        FROM pairs p
        JOIN stock.tdx_sector_catalog c
          ON c.snapshot_id = p.prev_snap
         AND c.board_kind = p.board_kind
         AND c.board_native_id = p.board_native_id
        JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
        JOIN stock.limit_research_event e
          ON e.t0_session = %s
         AND e.source_symbol = m.source_symbol
         AND e.currently_confirmed
        JOIN stock.limit_research_coverage_day cov
          ON cov.trade_date = e.t0_session
         AND NOT cov.needs_refresh
         AND (%s::timestamptz IS NULL OR cov.computed_at <= %s)
        """,
        (
            [x[0] for x in valid_prev_pairs],
            [x[1] for x in valid_prev_pairs],
            [x[2] for x in valid_prev_pairs],
            prev_session,
            clock,
            clock,
        ),
    )
    prev_t0_by_group: dict[tuple[str, str], set[str]] = {}
    prev_t0_ls_by_sym: dict[str, date | None] = {}
    for bkind, bid, sym, ls_val in cursor.fetchall():
        sym_s = str(sym)
        prev_t0_by_group.setdefault((str(bkind), str(bid)), set()).add(sym_s)
        prev_t0_ls_by_sym[sym_s] = ls_val if isinstance(ls_val, date) else None

    # 4. 一次性查询 probe_syms 在各候选组前日快照中的成员归属（有界，仅查 probe_syms，绝不扫全板块成员）
    cursor.execute(
        """
        WITH pairs AS (
            SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[])
                AS p(board_kind, board_native_id, prev_snap)
        )
        SELECT p.board_kind, p.board_native_id, m.source_symbol
        FROM pairs p
        JOIN stock.tdx_sector_catalog c
          ON c.snapshot_id = p.prev_snap
         AND c.board_kind = p.board_kind
         AND c.board_native_id = p.board_native_id
        JOIN stock.tdx_sector_members m
          ON m.catalog_id = c.id
         AND m.source_symbol = ANY(%s::text[])
        """,
        (
            [x[0] for x in valid_prev_pairs],
            [x[1] for x in valid_prev_pairs],
            [x[2] for x in valid_prev_pairs],
            probe_syms,
        ),
    )
    prev_member_probe_by_group: dict[tuple[str, str], set[str]] = {}
    for bkind, bid, sym in cursor.fetchall():
        prev_member_probe_by_group.setdefault((str(bkind), str(bid)), set()).add(
            str(sym)
        )

    # 5. 逐候选组调用唯一纯核 compute_adjacent_session_evolution 判定 new_cluster_signal
    confirmed_new_keys: set[tuple[str, str]] = set()
    for bkind, bid, prev_snap, curr_snap in candidate_groups:
        if prev_snap is None or curr_snap is None:
            continue
        key = (bkind, bid)
        curr_set = curr_t0_by_group.get(key, set())
        prev_set = prev_t0_by_group.get(key, set())
        if len(prev_set) >= 2 or len(curr_set) < 2:
            continue
        prev_members_subset = prev_member_probe_by_group.get(key, set()) | prev_set
        curr_members_subset = set(curr_set)
        curr_id_map = {sym: curr_ls_by_sym.get(sym) for sym in curr_set}
        prev_id_map = {
            sym: prev_t0_ls_by_sym.get(sym, prev_ls_all.get(sym))
            for sym in (curr_set | prev_set)
        }
        prev_unresolved: set[str] = set()
        for sym in curr_set - prev_set:
            c_ls = curr_id_map.get(sym)
            p_ls = prev_ls_all.get(sym)
            if c_ls is None:
                prev_unresolved.add(sym)
            elif c_ls <= prev_session and (p_ls is None or p_ls != c_ls):
                prev_unresolved.add(sym)
        evo = compute_adjacent_session_evolution(
            curr_confirmed=curr_set,
            prev_confirmed=prev_set,
            curr_identities=curr_id_map,
            prev_identities=prev_id_map,
            curr_board_members=curr_members_subset,
            prev_board_members=prev_members_subset,
            prev_evidence_by_symbol=prev_evidence_all,
            prev_unresolved_identity=prev_unresolved,
            curr_snapshot_id=curr_snap,
            prev_snapshot_id=prev_snap,
            curr_status=curr_status_by_group.get(key, "PARTIAL"),
            prev_status=prev_status_by_group.get(key),
        )
        if evo.get("new_cluster_signal"):
            confirmed_new_keys.add(key)
    return confirmed_new_keys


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
    theme_offset: int = 0,
    theme_limit: int = 30,
) -> dict[str, Any]:
    """只读查询目标日全量行业/GN 市场共性分组（含近 30 会话窗口、基线、Rotation 与独立分页）。"""
    if session > cutoff:
        raise ValueError("查询日期超过研究截止")
    with _transaction(config, write=False) as (_, cursor, _):
        cutoff_clock = _research_day_cutoff_clock(research_date)
        snaps_today = resolve_r03_board_snapshots_in_cursor(cursor, session=session)
        cross_themes_res = read_cross_industry_themes_summary_in_cursor(
            cursor,
            session=session,
            research_date=research_date,
            clock=cutoff_clock,
            industry_snapshot_id=snaps_today.get("INDUSTRY"),
            offset=theme_offset,
            limit=theme_limit,
        )
        if not commonality_schema_ready_in_cursor(cursor):
            return {
                "view": "groups",
                "status": "NOT_DEPLOYED",
                "target_session": session.isoformat(),
                "research_date": research_date.isoformat() if research_date else None,
                "source_time_quality": "UNKNOWN",
                "summary": None,
                "market_board_coverage": {},
                "cross_industry_themes": cross_themes_res["items"],
                "cross_industry_themes_total": cross_themes_res["total"],
                "cross_industry_themes_offset": cross_themes_res["offset"],
                "cross_industry_themes_limit": cross_themes_res["limit"],
                "cross_industry_themes_has_more": cross_themes_res["has_more"],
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
        market_cov_by_day, market_day_status_by_day = (
            _load_market_board_coverage_in_cursor(cursor, sessions=window_days)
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
                "cross_industry_themes": cross_themes_res["items"],
                "cross_industry_themes_total": cross_themes_res["total"],
                "cross_industry_themes_offset": cross_themes_res["offset"],
                "cross_industry_themes_limit": cross_themes_res["limit"],
                "cross_industry_themes_has_more": cross_themes_res["has_more"],
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
            }

        sector_ctx = _load_sector_context_for_day_in_cursor(cursor, session=session)
        linked_themes = _load_board_linked_themes_in_cursor(
            cursor, research_date=research_date, clock=cutoff_clock
        )

        # 计算当日未映射至行业/GN 的覆盖质量（严格配对 board_kind/snapshot_id，绝不把单侧绑定当全量映射）
        # 并一次性读取全部确证 T0 的 listing_start 与精确/下界连板，供单股连板标签与新增聚集统一判定
        cursor.execute(
            """
            SELECT e.source_symbol, e.listing_start, e.t0_streak_exact, e.t0_streak_lower_bound
            FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day d
              ON d.trade_date = e.t0_session AND NOT d.needs_refresh
            WHERE e.t0_session = %s AND e.currently_confirmed
            """,
            (session,),
        )
        t0_ls_map: dict[str, date | None] = {}
        t0_streak_map: dict[str, tuple[int | None, int | None]] = {}
        for sym, ls_val, s_exact, s_lb in cursor.fetchall():
            sym_s = str(sym)
            t0_ls_map[sym_s] = ls_val if isinstance(ls_val, date) else None
            t0_streak_map[sym_s] = (
                int(s_exact) if s_exact is not None else None,
                int(s_lb) if s_lb is not None else None,
            )
        confirmed_t0_syms = set(t0_ls_map.keys())
        mapping_info = _compute_board_mapping_coverage_in_cursor(
            cursor, snaps=snaps_today, t0_symbols=sorted(confirmed_t0_syms)
        )
        unmapped_t0_count = mapping_info["unmapped_t0_count"]
        mapping_unknown_t0_count = mapping_info["mapping_unknown_t0_count"]
        board_t0_syms = mapping_info["board_t0_symbols"]

        cross_industry_themes = cross_themes_res["items"]

        # 组装每组完整指标、前 20 日基线与相邻日变化提示
        all_items: list[dict[str, Any]] = []
        active_groups = 0
        new_cluster_groups = 0
        denom_complete_groups = 0

        # 统一筛选前日 COMPLETE 且 <2、当日 >=2 的新增聚集候选组（无论快照是否变更，一律走唯一纯核核对前日逐股资格与同上市段）
        new_cluster_candidates: list[tuple[str, str, int | None, int | None]] = []
        curr_status_by_group: dict[tuple[str, str], str] = {}
        prev_status_by_group: dict[tuple[str, str], str | None] = {}
        raw_entries: list[
            tuple[
                str,
                str,
                dict[str, Any],
                dict[str, Any] | None,
                dict[str, Any],
                int | None,
                int | None,
            ]
        ] = []
        for bkind, bid in sorted(set(day_keys)):
            metrics_by_day: dict[date, dict[str, Any]] = {}
            for d in window_days:
                buckets = by_key.get((d, bkind, bid))
                if buckets:
                    metrics_by_day[d] = compute_board_commonality_metrics(
                        bucket_rows=buckets,
                        market_board_coverage=market_cov_by_day.get(d),
                        market_day_status=market_day_status_by_day.get(d),
                    )
            today_m = metrics_by_day[session]
            prev_m = metrics_by_day.get(prev_session) if prev_session else None
            rolling = compute_rolling_commonality_windows(
                sessions=window_days,
                target_session=session,
                metrics_by_session=metrics_by_day,
            )
            prev_snap = (
                snap_by_key.get((prev_session, bkind, bid)) if prev_session else None
            )
            today_snap = snap_by_key.get((session, bkind, bid))
            prev_confirmed = (
                int(prev_m["confirmed_total_count"])
                if prev_m is not None
                and prev_m.get("confirmed_total_count") is not None
                else None
            )
            today_confirmed = (
                int(today_m["confirmed_total_count"])
                if today_m.get("confirmed_total_count") is not None
                else None
            )
            curr_status_by_group[(bkind, bid)] = str(
                today_m.get("assessment_status") or "PARTIAL"
            )
            prev_status_by_group[(bkind, bid)] = (
                str(prev_m.get("assessment_status")) if prev_m is not None else None
            )
            if (
                prev_m is not None
                and prev_m.get("assessment_status") == "COMPLETE"
                and prev_confirmed is not None
                and prev_confirmed < 2
                and today_confirmed is not None
                and today_confirmed >= 2
                and prev_snap is not None
                and today_snap is not None
            ):
                new_cluster_candidates.append((bkind, bid, prev_snap, today_snap))
            raw_entries.append(
                (bkind, bid, today_m, prev_m, rolling, prev_snap, today_snap)
            )

        confirmed_new_cluster_keys = _evaluate_new_cluster_signals_batch_in_cursor(
            cursor,
            session=session,
            prev_session=prev_session,
            cutoff=cutoff,
            candidate_groups=new_cluster_candidates,
            curr_t0_by_group=board_t0_syms,
            curr_ls_by_sym=t0_ls_map,
            curr_status_by_group=curr_status_by_group,
            prev_status_by_group=prev_status_by_group,
        )

        for bkind, bid, today_m, prev_m, rolling, prev_snap, today_snap in raw_entries:
            prev_confirmed = (
                int(prev_m["confirmed_total_count"])
                if prev_m is not None
                and prev_m.get("confirmed_total_count") is not None
                else None
            )
            today_confirmed = (
                int(today_m["confirmed_total_count"])
                if today_m.get("confirmed_total_count") is not None
                else None
            )
            new_cluster_signal = (bkind, bid) in confirmed_new_cluster_keys
            if today_confirmed is not None and today_confirmed > 0:
                active_groups += 1
            if new_cluster_signal:
                new_cluster_groups += 1
            if today_m["denominator_complete"]:
                denom_complete_groups += 1

            # 真实单股连板标签：严格对齐 Auto 口径，仅单股且精确或下界 >= 2 才标 single_stock_streak_only
            grp_syms = board_t0_syms.get((bkind, bid), set())
            single_stock_group = today_confirmed == 1
            single_stock_streak_only = False
            single_stock_first_board_only = False
            single_stock_streak_unknown = False
            if single_stock_group and len(grp_syms) == 1:
                only_sym = next(iter(grp_syms))
                s_exact, s_lb = t0_streak_map.get(only_sym, (None, None))
                if (s_exact is not None and s_exact >= 2) or (
                    s_lb is not None and s_lb >= 2
                ):
                    single_stock_streak_only = True
                elif s_exact == 1:
                    single_stock_first_board_only = True
                else:
                    single_stock_streak_unknown = True
            elif single_stock_group:
                single_stock_streak_unknown = True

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
                    if today_confirmed is not None
                    and prev_confirmed is not None
                    and prev_m is not None
                    and prev_m.get("assessment_status") == "COMPLETE"
                    and today_m.get("assessment_status") == "COMPLETE"
                    else None
                ),
                "snapshot_changed_vs_prev": (
                    prev_snap is not None
                    and today_snap is not None
                    and prev_snap != today_snap
                ),
                "new_cluster_signal": new_cluster_signal,
                "single_stock_group": single_stock_group,
                "single_stock_streak_only": single_stock_streak_only,
                "single_stock_first_board_only": single_stock_first_board_only,
                "single_stock_streak_unknown": single_stock_streak_unknown,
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

        # 确定性稳定排序（排序前保持 Fraction 精确比较，绝不先 round/float）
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
                    -(1 if x["density"] is not None else 0),
                    -(x["density"] if x["density"] is not None else Fraction(0)),
                    commonality_group_sort_key(x),
                )
            )
        elif sort_upper == "LIFT":
            filtered.sort(
                key=lambda x: (
                    -(1 if x["denominator_complete"] else 0),
                    -(1 if x["lift"] is not None else 0),
                    -(x["lift"] if x["lift"] is not None else Fraction(0)),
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
                "single_stock_group": item["single_stock_group"],
                "single_stock_streak_only": item["single_stock_streak_only"],
                "single_stock_first_board_only": item["single_stock_first_board_only"],
                "single_stock_streak_unknown": item["single_stock_streak_unknown"],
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
                "mapping_unknown_t0_count": mapping_unknown_t0_count,
                "mapping_coverage_status": mapping_info["mapping_coverage_status"],
                "bound_board_kinds": mapping_info["bound_board_kinds"],
                "missing_board_kinds": mapping_info["missing_board_kinds"],
                "by_kind_mapping": mapping_info["by_kind_mapping"],
                "confirmed_t0_total": len(confirmed_t0_syms),
            },
            "market_board_coverage": market_cov_by_day.get(session, {}),
            "cross_industry_themes": cross_industry_themes,
            "cross_industry_themes_total": cross_themes_res["total"],
            "cross_industry_themes_offset": cross_themes_res["offset"],
            "cross_industry_themes_limit": cross_themes_res["limit"],
            "cross_industry_themes_has_more": cross_themes_res["has_more"],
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
        market_cov_by_day, market_day_status_by_day = (
            _load_market_board_coverage_in_cursor(cursor, sessions=window_days)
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
                market_day_status=market_day_status_by_day.get(d),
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

        # 统计窗口内真实事件次数 vs 去重上市段主体数（按 1/3/5/10/20/30 六窗口分别聚合；空窗口为 None 绝不填 0）
        valid_snap_days = [
            (d, snap_by_key[(d, board_kind, board_native_id)])
            for d in window_days
            if (d, board_kind, board_native_id) in snap_by_key
        ]
        valid_day_set = {d for d, _ in valid_snap_days}
        recent_events_count = 0
        recent_unique_identities: set[tuple[str, date]] = set()
        recent_unresolved_identity_events = 0
        t0_by_day: dict[date, set[str]] = {}
        t0_identity_by_day: dict[date, dict[str, date | None]] = {}
        events_by_day: dict[date, list[tuple[str, date | None]]] = {}
        if valid_snap_days:
            cursor.execute(
                """
                WITH day_snaps AS (
                    SELECT * FROM unnest(%s::date[], %s::bigint[]) AS ds(trade_date, snapshot_id)
                )
                SELECT ds.trade_date, e.source_symbol, e.listing_start, e.limit_event_id
                FROM day_snaps ds
                JOIN stock.tdx_sector_catalog c
                  ON c.snapshot_id = ds.snapshot_id
                 AND c.board_kind = %s AND c.board_native_id = %s
                JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
                JOIN stock.limit_research_event e
                  ON e.t0_session = ds.trade_date
                 AND e.source_symbol = m.source_symbol
                 AND e.currently_confirmed
                JOIN stock.limit_research_coverage_day cov
                  ON cov.trade_date = e.t0_session AND NOT cov.needs_refresh
                """,
                (
                    [d for d, _ in valid_snap_days],
                    [s for _, s in valid_snap_days],
                    board_kind,
                    board_native_id,
                ),
            )
            for t_day, sym, listing_start, _ev_id in cursor.fetchall():
                sym_str = str(sym)
                ls_clean = listing_start if isinstance(listing_start, date) else None
                recent_events_count += 1
                if ls_clean is not None:
                    recent_unique_identities.add((sym_str, ls_clean))
                else:
                    recent_unresolved_identity_events += 1
                t0_by_day.setdefault(t_day, set()).add(sym_str)
                t0_identity_by_day.setdefault(t_day, {})[sym_str] = ls_clean
                events_by_day.setdefault(t_day, []).append((sym_str, ls_clean))

        # 为 1/3/5/10/20/30 六窗口逐窗聚合事件次数、去重上市段主体数与身份未证数（缺有效日时返回 None，绝不伪 0）
        if session in window_days:
            target_idx = window_days.index(session)
            for w in COMMONALITY_WINDOWS:
                w_key = str(w)
                w_entry = (rolling.get("windows") or {}).get(w_key)
                if w_entry is None:
                    continue
                slice_days = window_days[max(0, target_idx - w + 1) : target_idx + 1]
                valid_in_slice = [d for d in slice_days if d in valid_day_set]
                if not valid_in_slice:
                    w_entry["window_events_count"] = None
                    w_entry["unique_identity_count"] = None
                    w_entry["unresolved_identity_events"] = None
                else:
                    w_ev_cnt = 0
                    w_identities: set[tuple[str, date]] = set()
                    w_unres = 0
                    for d in valid_in_slice:
                        for sym_s, ls_c in events_by_day.get(d, ()):
                            w_ev_cnt += 1
                            if ls_c is not None:
                                w_identities.add((sym_s, ls_c))
                            else:
                                w_unres += 1
                    w_entry["window_events_count"] = w_ev_cnt
                    w_entry["unique_identity_count"] = len(w_identities)
                    w_entry["unresolved_identity_events"] = w_unres

        # 严格相邻官方会话原子演化（目标日 vs 上一官方会话；仅对 left_probe 有界读取，绝不全市场分类）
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
        prev_evidence = None
        curr_unresolved_identity: set[str] = set()
        prev_unresolved_identity: set[str] = set()
        left_probe = (
            (t0_by_day.get(prev_session, set()) - t0_by_day.get(session, set()))
            if prev_session and prev_snap is not None and curr_snap is not None
            else set()
        )
        added_probe = (
            (t0_by_day.get(session, set()) - t0_by_day.get(prev_session, set()))
            if prev_session and prev_snap is not None and curr_snap is not None
            else set()
        )
        if left_probe:
            cursor.execute(
                """
                SELECT directory_capture_id, stock_basic_capture_id
                FROM stock.limit_research_coverage_day
                WHERE trade_date = %s AND NOT needs_refresh
                """,
                (session,),
            )
            crow = cursor.fetchone()
            if crow:
                curr_evidence, curr_ls_map, _in_dir = (
                    load_limit_symbol_evidence_in_cursor(
                        cursor,
                        session=session,
                        cutoff=cutoff,
                        symbols=sorted(left_probe),
                        directory_capture_id=crow[0],
                        stock_basic_capture_id=crow[1],
                    )
                )
                prev_id_map = t0_identity_by_day.get(prev_session, {})
                for sym in left_probe:
                    p_ls = prev_id_map.get(sym)
                    c_ls = curr_ls_map.get(sym)
                    if p_ls is None or c_ls is None or p_ls != c_ls:
                        curr_unresolved_identity.add(sym)
        if added_probe and prev_session is not None:
            cursor.execute(
                """
                SELECT directory_capture_id, stock_basic_capture_id
                FROM stock.limit_research_coverage_day
                WHERE trade_date = %s AND NOT needs_refresh
                """,
                (prev_session,),
            )
            prow = cursor.fetchone()
            if prow:
                prev_evidence, prev_ls_map, _prev_in_dir = (
                    load_limit_symbol_evidence_in_cursor(
                        cursor,
                        session=prev_session,
                        cutoff=cutoff,
                        symbols=sorted(added_probe),
                        directory_capture_id=prow[0],
                        stock_basic_capture_id=prow[1],
                    )
                )
                curr_id_map = t0_identity_by_day.get(session, {})
                for sym in added_probe:
                    c_ls = curr_id_map.get(sym)
                    p_ls = prev_ls_map.get(sym)
                    # 当日新上市(c_ls > prev_session)为合法新主体，仅在上市段缺失或前日存在不同上市段时标身份未证
                    if c_ls is None:
                        prev_unresolved_identity.add(sym)
                    elif c_ls <= prev_session and (p_ls is None or p_ls != c_ls):
                        prev_unresolved_identity.add(sym)

        adjacent_evolution = compute_adjacent_session_evolution(
            curr_confirmed=(
                t0_by_day.get(session, set()) if curr_snap is not None else None
            ),
            prev_confirmed=(
                t0_by_day.get(prev_session, set())
                if prev_session is not None and prev_snap is not None
                else None
            ),
            curr_identities=t0_identity_by_day.get(session)
            if curr_snap is not None
            else None,
            prev_identities=t0_identity_by_day.get(prev_session)
            if prev_session is not None and prev_snap is not None
            else None,
            curr_board_members=curr_members,
            prev_board_members=prev_members,
            curr_evidence_by_symbol=curr_evidence,
            prev_evidence_by_symbol=prev_evidence,
            curr_unresolved_identity=curr_unresolved_identity,
            prev_unresolved_identity=prev_unresolved_identity,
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
            "valid_window_sessions": len(valid_snap_days),
            "recent_events_count": recent_events_count if valid_snap_days else None,
            "recent_unique_symbol_count": len(recent_unique_identities)
            if valid_snap_days
            else None,
            "recent_unresolved_identity_events": recent_unresolved_identity_events
            if valid_snap_days
            else None,
            "rolling": rolling,
            "adjacent_evolution": adjacent_evolution,
            "sector_context": sector_ctx,
            "points": points,
        }


def _build_auto_residual_items(
    samples_by_symbol: Mapping[str, Mapping[str, Any]],
    *,
    covered_by_top: set[str],
    mapped_t0_symbols: set[str],
    both_kinds_bound: bool,
) -> list[dict[str, Any]]:
    """构造未被头部组覆盖（或降级状态下全量）的真实 T0 残余清单，绝不返回总量非零但 items 为空的摘要。

    单侧缺失绑定时，未命中已绑定侧的 T0 只能标 MAPPING_UNKNOWN（unmapped_board=None），绝不伪称已证未映射。
    """
    return [
        {
            "limit_event_id": s.get("limit_event_id"),
            "source_symbol": sym,
            "listing_start": s["listing_start"].isoformat()
            if isinstance(s.get("listing_start"), date)
            else s.get("listing_start"),
            "board_at_t0": s.get("board_at_t0"),
            "t0_streak_exact": s.get("t0_streak_exact"),
            "t0_streak_lower_bound": s.get("t0_streak_lower_bound"),
            "streak_is_exact": s.get("t0_streak_exact") is not None,
            "has_new_change": s.get("has_new_change"),
            "unmapped_board": (
                False
                if sym in mapped_t0_symbols
                else True
                if both_kinds_bound
                else None
            ),
            "mapping_status": (
                "MAPPED"
                if sym in mapped_t0_symbols
                else "UNMAPPED"
                if both_kinds_bound
                else "MAPPING_UNKNOWN"
            ),
        }
        for sym, s in sorted(samples_by_symbol.items())
        if sym not in covered_by_top
    ]


def read_commonality_summary_for_auto(
    cursor: Any,
    *,
    market_session: date | None,
    clock: datetime,
    samples_by_symbol: Mapping[str, Mapping[str, Any]],
    sessions: Sequence[date] | None = None,
    top_excess_limit: int = 8,
    members_preview_limit: int = 10,
) -> dict[str, Any]:
    """为 Auto 准入与轻量上下文提供完整程序候选及分层摘要（严格官方日历、时钟同源一致性、双侧配对映射与统一演化谓词）。"""
    fallback_residuals = _build_auto_residual_items(
        samples_by_symbol,
        covered_by_top=set(),
        mapped_t0_symbols=set(),
        both_kinds_bound=False,
    )
    if market_session is None:
        return {
            "status": "NO_MARKET_SESSION",
            "groups_all": [],
            "top_excess_groups": [],
            "new_cluster_groups": [],
            "residual_t0_items": fallback_residuals,
            "group_total": 0,
            "new_group_total": 0,
            "residual_t0_total": len(fallback_residuals),
            "unmapped_t0_count": None,
            "mapping_unknown_t0_count": len(samples_by_symbol),
            "mapping_coverage_status": "UNKNOWN",
            "bound_board_kinds": [],
            "missing_board_kinds": list(COMMONALITY_BOARD_KINDS),
            "has_more": False,
        }
    if not commonality_schema_ready_in_cursor(cursor):
        return {
            "status": "NOT_DEPLOYED",
            "groups_all": [],
            "top_excess_groups": [],
            "new_cluster_groups": [],
            "residual_t0_items": fallback_residuals,
            "group_total": 0,
            "new_group_total": 0,
            "residual_t0_total": len(fallback_residuals),
            "unmapped_t0_count": None,
            "mapping_unknown_t0_count": len(samples_by_symbol),
            "mapping_coverage_status": "UNKNOWN",
            "bound_board_kinds": [],
            "missing_board_kinds": list(COMMONALITY_BOARD_KINDS),
            "has_more": False,
        }

    # 严格复用现役唯一官方交易日历（research/entry_context/sessions.py::_load_calendar），绝不查多日历混杂表
    if sessions:
        cal_days = sorted(
            {d for d in sessions if type(d) is date and d <= market_session}
        )
    else:
        from stock_a.research.entry_context.sessions import (
            ResearchEntryError,
            _load_calendar,
        )

        try:
            _, _, _, official_sessions = _load_calendar(market_session)
            cal_days = [d for d in official_sessions if d <= market_session]
        except ResearchEntryError:
            cal_days = []

    if not cal_days or cal_days[-1] != market_session:
        prev_day = None
    else:
        prev_day = cal_days[-2] if len(cal_days) >= 2 else None

    probe_days = [d for d in (prev_day, market_session) if d is not None]
    by_key, names, snap_by_key, _ = _fetch_commonality_rows_by_day_board(
        cursor, sessions=probe_days, clock=clock
    )
    today_keys = [(bk, bid) for (d, bk, bid) in by_key.keys() if d == market_session]
    if not today_keys:
        return {
            "status": "NOT_COMPUTED",
            "groups_all": [],
            "top_excess_groups": [],
            "new_cluster_groups": [],
            "residual_t0_items": fallback_residuals,
            "group_total": 0,
            "new_group_total": 0,
            "residual_t0_total": len(fallback_residuals),
            "unmapped_t0_count": None,
            "mapping_unknown_t0_count": len(samples_by_symbol),
            "mapping_coverage_status": "UNKNOWN",
            "bound_board_kinds": [],
            "missing_board_kinds": list(COMMONALITY_BOARD_KINDS),
            "has_more": False,
        }

    market_cov, market_day_status = _load_market_board_coverage_in_cursor(
        cursor, sessions=probe_days, clock=clock
    )
    sector_ctx = _load_sector_context_for_day_in_cursor(
        cursor, session=market_session, clock=clock
    )

    # 按 (board_kind, snapshot_id) 严格配对加载当日合法时钟前已绑定快照的 T0 成员映射与覆盖质量
    snaps = resolve_r03_board_snapshots_in_cursor(
        cursor, session=market_session, clock=clock
    )
    mapping_info = _compute_board_mapping_coverage_in_cursor(
        cursor, snaps=snaps, t0_symbols=sorted(samples_by_symbol.keys())
    )
    mapped_t0_symbols = mapping_info["mapped_any_symbols"]
    both_kinds_bound = mapping_info["both_kinds_bound"]
    board_t0_syms = mapping_info["board_t0_symbols"]
    board_t0_members: dict[tuple[str, str], list[dict[str, Any]]] = {
        key: [
            dict(samples_by_symbol[sym])
            for sym in sorted(syms)
            if sym in samples_by_symbol
        ]
        for key, syms in board_t0_syms.items()
    }

    auto_ls_map: dict[str, date | None] = {}
    for sym, s in samples_by_symbol.items():
        raw_ls = s.get("listing_start")
        auto_ls_map[sym] = (
            raw_ls
            if isinstance(raw_ls, date)
            else date.fromisoformat(raw_ls)
            if isinstance(raw_ls, str) and len(raw_ls) == 10
            else None
        )

    # 统一筛选满足前置条件的候选组，经唯一纯核 compute_adjacent_session_evolution 批量判定新增聚集
    new_cluster_candidates: list[tuple[str, str, int | None, int | None]] = []
    curr_status_by_group: dict[tuple[str, str], str] = {}
    prev_status_by_group: dict[tuple[str, str], str | None] = {}
    pre_entries: list[
        tuple[
            str,
            str,
            dict[str, Any],
            dict[str, Any] | None,
            list[dict[str, Any]],
            int | None,
            int | None,
            bool,
        ]
    ] = []
    for bkind, bid in sorted(set(today_keys)):
        buckets = by_key[(market_session, bkind, bid)]
        m = compute_board_commonality_metrics(
            bucket_rows=buckets,
            market_board_coverage=market_cov.get(market_session),
            market_day_status=market_day_status.get(market_session),
        )
        confirmed_total = (
            int(m["confirmed_total_count"])
            if m.get("confirmed_total_count") is not None
            else 0
        )
        members = board_t0_members.get((bkind, bid), [])
        # 若窄表记录确证 >= 1 但按 clock 读取的真实 T0 成员为空，绝不作为空 stocks 伪候选
        if confirmed_total == 0 or not members:
            continue
        # 严格 clock 同源一致性：只有当前 clock 下可见真实成员数与窄表总确证数一致时，才能用窄表聚合异常值排名/标新增
        clock_consistent = bool(
            m["confirmed_total_count"] is not None
            and len(members) == confirmed_total
            and all(b in buckets for b in COMMONALITY_SECURITY_BOARDS)
        )
        prev_buckets = by_key.get((prev_day, bkind, bid)) if prev_day else None
        prev_m = (
            compute_board_commonality_metrics(
                bucket_rows=prev_buckets,
                market_board_coverage=market_cov.get(prev_day),
                market_day_status=market_day_status.get(prev_day),
            )
            if prev_buckets
            else None
        )
        prev_snap = snap_by_key.get((prev_day, bkind, bid)) if prev_day else None
        today_snap = snap_by_key.get((market_session, bkind, bid))
        prev_confirmed = (
            int(prev_m["confirmed_total_count"])
            if prev_m is not None and prev_m.get("confirmed_total_count") is not None
            else None
        )
        curr_status_by_group[(bkind, bid)] = str(
            m.get("assessment_status") or "PARTIAL"
        )
        prev_status_by_group[(bkind, bid)] = (
            str(prev_m.get("assessment_status")) if prev_m is not None else None
        )
        if (
            clock_consistent
            and prev_m is not None
            and prev_m.get("assessment_status") == "COMPLETE"
            and prev_confirmed is not None
            and prev_confirmed < 2
            and confirmed_total >= 2
            and prev_snap is not None
            and today_snap is not None
        ):
            new_cluster_candidates.append((bkind, bid, prev_snap, today_snap))
        pre_entries.append(
            (bkind, bid, m, prev_m, members, prev_snap, today_snap, clock_consistent)
        )

    confirmed_new_keys = _evaluate_new_cluster_signals_batch_in_cursor(
        cursor,
        session=market_session,
        prev_session=prev_day,
        cutoff=market_session,
        candidate_groups=new_cluster_candidates,
        curr_t0_by_group=board_t0_syms,
        curr_ls_by_sym=auto_ls_map,
        curr_status_by_group=curr_status_by_group,
        prev_status_by_group=prev_status_by_group,
        clock=clock,
    )

    groups_all: list[dict[str, Any]] = []
    consistent_group_count = 0
    for (
        bkind,
        bid,
        m,
        prev_m,
        members,
        _prev_snap,
        _today_snap,
        clock_consistent,
    ) in pre_entries:
        confirmed_total = int(m["confirmed_total_count"] or 0)
        if clock_consistent:
            consistent_group_count += 1
        # 严格区分精确连板与下界连板，绝不把缺失默认 1 当已证首板
        max_streak = max(
            (
                int(s["t0_streak_exact"])
                if s.get("t0_streak_exact") is not None
                else int(s["t0_streak_lower_bound"])
                if s.get("t0_streak_lower_bound") is not None
                else 0
                for s in members
            ),
            default=0,
        )
        prev_confirmed = (
            int(prev_m["confirmed_total_count"])
            if prev_m is not None and prev_m.get("confirmed_total_count") is not None
            else None
        )
        new_cluster = bool(clock_consistent and (bkind, bid) in confirmed_new_keys)
        groups_all.append(
            {
                "theme_key": f"BOARD:{bkind}:{bid}",
                "theme_id": None,
                "name": names.get((bkind, bid), bid),
                "candidate_kind": "BOARD_CLUSTER",
                "board_kind": bkind,
                "board_native_id": bid,
                "stocks": members,
                "limit_up_count": len(members),
                "narrow_confirmed_total_count": confirmed_total,
                "clock_consistent": clock_consistent,
                "confirmed_roster_count": m["confirmed_roster_count"]
                if clock_consistent
                else None,
                "confirmed_extra_count": m["confirmed_extra_count"]
                if clock_consistent
                else None,
                "assessable_count": m["assessable_count"] if clock_consistent else None,
                "density": fraction_to_float(m["density"])
                if clock_consistent
                else None,
                "observed_roster_density": fraction_to_float(
                    m.get("observed_roster_density")
                )
                if clock_consistent
                else None,
                "expected": fraction_to_float(m["expected"])
                if clock_consistent
                else None,
                "excess": fraction_to_float(m["excess"]) if clock_consistent else None,
                "excess_exact": m["excess"] if clock_consistent else None,
                "lift": fraction_to_float(m["lift"]) if clock_consistent else None,
                "denominator_complete": bool(
                    clock_consistent and m["denominator_complete"]
                ),
                "assessment_status": m["assessment_status"]
                if clock_consistent
                else "PARTIAL",
                "new_cluster_signal": new_cluster,
                "prev_confirmed_total_count": prev_confirmed,
                "single_stock_streak_only": len(members) == 1 and max_streak >= 2,
                "max_streak": max_streak,
                "sector_context": sector_ctx.get((bkind, bid), {}),
                "has_new_fact": new_cluster,
                "has_new_counter": False,
                "time_due": False,
                "condition_pending": False,
                "evidence_stock_count": 0,
            }
        )

    if (not groups_all or consistent_group_count == 0) and samples_by_symbol:
        degraded_residuals = _build_auto_residual_items(
            samples_by_symbol,
            covered_by_top=set(),
            mapped_t0_symbols=mapped_t0_symbols,
            both_kinds_bound=both_kinds_bound,
        )
        return {
            "status": "NOT_COMPUTED",
            "reason": (
                "CLOCK_SAMPLE_MISMATCH_WITH_NARROW_TABLE"
                if groups_all and consistent_group_count == 0
                else "NO_VALID_GROUPS_AT_CLOCK"
            ),
            "groups_all": [],
            "top_excess_groups": [],
            "new_cluster_groups": [],
            "residual_t0_items": degraded_residuals,
            "group_total": 0,
            "new_group_total": 0,
            "residual_t0_total": len(degraded_residuals),
            "unmapped_t0_count": mapping_info["unmapped_t0_count"],
            "mapping_unknown_t0_count": mapping_info["mapping_unknown_t0_count"],
            "mapping_coverage_status": mapping_info["mapping_coverage_status"],
            "bound_board_kinds": mapping_info["bound_board_kinds"],
            "missing_board_kinds": mapping_info["missing_board_kinds"],
            "has_more": False,
        }

    # 头部 8 组严格按分母完整 + 精确 excess 排序（不被 new_cluster_signal 挤占）；new_cluster_groups 另列全量
    def _excess_sort_key(g: Mapping[str, Any]) -> tuple[Any, ...]:
        ex = g.get("excess_exact")
        ex_present = 1 if ex is not None else 0
        ex_val = ex if isinstance(ex, Fraction) else Fraction(0)
        return (
            -(1 if g["denominator_complete"] else 0),
            -ex_present,
            -ex_val,
            -int(g["limit_up_count"] or 0),
            g["theme_key"],
        )

    groups_by_excess = sorted(groups_all, key=_excess_sort_key)
    top_groups = groups_by_excess[: max(1, int(top_excess_limit))]
    new_groups = sorted(
        [g for g in groups_all if g["new_cluster_signal"]],
        key=_excess_sort_key,
    )

    # 仅把实际传输给 AI 的头部成员计入 covered_by_top，防止第 11+ 只尾部样本被漏掉
    preview_cap = max(1, int(members_preview_limit))
    top_payloads: list[dict[str, Any]] = []
    covered_by_top: set[str] = set()
    for g in top_groups:
        all_members = list(g.get("stocks") or ())
        shown = all_members[:preview_cap]
        for s in shown:
            if s.get("source_symbol"):
                covered_by_top.add(str(s["source_symbol"]))
        top_payloads.append(
            {
                "board_kind": g["board_kind"],
                "board_native_id": g["board_native_id"],
                "board_name": g["name"],
                "confirmed_roster": g["confirmed_roster_count"],
                "confirmed_extra": g["confirmed_extra_count"],
                "confirmed_total": g["limit_up_count"],
                "assessable": g["assessable_count"],
                "density": g["density"],
                "observed_roster_density": g["observed_roster_density"],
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
                        "t0_streak_exact": s.get("t0_streak_exact"),
                        "t0_streak_lower_bound": s.get("t0_streak_lower_bound"),
                    }
                    for s in shown
                ],
                "members_total": len(all_members),
                "members_truncated": len(all_members) > len(shown),
            }
        )

    residual_items = _build_auto_residual_items(
        samples_by_symbol,
        covered_by_top=covered_by_top,
        mapped_t0_symbols=mapped_t0_symbols,
        both_kinds_bound=both_kinds_bound,
    )
    return {
        "status": "AVAILABLE",
        "groups_all": groups_by_excess,
        "top_excess_groups": top_payloads,
        "new_cluster_groups": [
            {
                "board_kind": g["board_kind"],
                "board_native_id": g["board_native_id"],
                "board_name": g["name"],
                "confirmed_total": g["limit_up_count"],
                "prev_confirmed_total": g["prev_confirmed_total_count"],
                "excess": g["excess"],
                "assessable": g["assessable_count"],
                "members": [
                    {
                        "limit_event_id": s.get("limit_event_id"),
                        "source_symbol": s.get("source_symbol"),
                        "t0_streak_exact": s.get("t0_streak_exact"),
                        "t0_streak_lower_bound": s.get("t0_streak_lower_bound"),
                    }
                    for s in list(g.get("stocks") or ())[:preview_cap]
                ],
                "members_total": len(g.get("stocks") or ()),
            }
            for g in new_groups
        ],
        "residual_t0_items": residual_items,
        "group_total": len(groups_all),
        "new_group_total": len(new_groups),
        "residual_t0_total": len(residual_items),
        "remaining_group_count": max(0, len(groups_all) - len(top_groups)),
        "unmapped_t0_count": mapping_info["unmapped_t0_count"],
        "mapping_unknown_t0_count": mapping_info["mapping_unknown_t0_count"],
        "mapping_coverage_status": mapping_info["mapping_coverage_status"],
        "bound_board_kinds": mapping_info["bound_board_kinds"],
        "missing_board_kinds": mapping_info["missing_board_kinds"],
        "has_more": len(groups_all) > len(top_groups),
        "more_groups_endpoint": (
            "/api/product/limit-up/commonality?view=groups"
            if len(groups_all) > len(top_groups)
            else None
        ),
        "stock_context_endpoint_hint": "stock-a research-auto stock-context",
    }


# 保持公共导出兼容：成员下钻/画像/同类观察与历史前置信号双分母对照已拆离至独立同职责子模块（A04 单文件上限治理）
from .limit_commonality_history import (  # noqa: E402, F401
    read_limit_history_prior_signal_comparison_in_cursor,
)
from .limit_commonality_members import (  # noqa: E402, F401
    read_limit_commonality_members,
)
from .limit_commonality_theme import (  # noqa: E402, F401
    read_cross_industry_themes_summary_in_cursor,
    read_limit_commonality_theme_members,
)
