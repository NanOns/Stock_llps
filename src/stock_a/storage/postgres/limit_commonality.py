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
               CASE WHEN ln.completeness_status = 'COMPLETE'
                    THEN ln.industry_snapshot_id
                    ELSE ls.industry_snapshot_id END AS industry_snapshot_id,
               CASE WHEN ln.completeness_status = 'COMPLETE'
                    THEN ln.concept_snapshot_id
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
        (clean_days, clean_days, clean_days, clock, clock, clock, clock),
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
    valid_sessions = [d for d in sessions if d <= cutoff]
    if not valid_sessions:
        return []
    valid_set = set(valid_sessions)
    recent_window = valid_sessions[-max(1, int(initial_window_sessions)) :]
    with _transaction(config, write=False) as (_, cursor, _):
        if not commonality_schema_ready_in_cursor(cursor):
            return []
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
        if not probe_days:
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

        cov_days = sorted(cov_by_day.keys())
        snaps_by_day = resolve_r03_board_snapshots_batch_in_cursor(
            cursor, sessions=cov_days
        )
        if not snaps_by_day:
            return []

        target_days = sorted(snaps_by_day.keys())
        # 全业务键精确比对：核对每个目标日的 (board_kind, board_native_id, security_board, snapshot_id)
        # 与当日合法绑定快照目录 × 4 桶是否完全同构（同数换组、缺一桶多一桶均可立即发现）
        day_kind_pairs: list[tuple[date, str, int]] = [
            (day, bkind, int(snap_id))
            for day in target_days
            for bkind, snap_id in snaps_by_day[day].items()
            if bkind in COMMONALITY_BOARD_KINDS
        ]
        key_diff_by_day: dict[date, tuple[int, int, int, int, datetime | None]] = {}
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
                miss_cnt,
                extra_cnt,
                snap_mis,
                min_comp,
            ) in cursor.fetchall():
                key_diff_by_day[day] = (
                    int(exp_cnt or 0),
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

        need_days: list[date] = []
        for day in target_days:
            snaps = snaps_by_day[day]
            cov_comp = cov_by_day[day]
            exp_cnt, miss_cnt, extra_cnt, snap_mis, min_comp = key_diff_by_day.get(
                day, (0, 0, 0, 0, None)
            )
            # 1. 全目录×四桶业务键精确一致（缺键、多键、快照失配一律重算）
            if miss_cnt > 0 or extra_cnt > 0 or snap_mis > 0:
                need_days.append(day)
                continue

            # 2. 核对完成水位（复用 module_session_completeness，同输入重确认后下次 0 工作）
            if has_completeness:
                mc = completeness_by_day.get(day)
                if mc is None:
                    need_days.append(day)
                    continue
                cstat, mc_ind, mc_con, mc_rcnt, mc_ercnt, last_v = mc
                if (
                    cstat != "COMPLETE"
                    or mc_ind != snaps.get("INDUSTRY")
                    or mc_con != snaps.get("CONCEPT")
                    or mc_rcnt != exp_cnt
                    or mc_ercnt != exp_cnt
                    or last_v < cov_comp
                ):
                    need_days.append(day)
                    continue
            else:
                if exp_cnt > 0 and (min_comp is None or min_comp < cov_comp):
                    need_days.append(day)
                    continue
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
        if saved_t0_symbols != set(bundle.birth_candidates.keys()):
            reconciliation_reasons.append("CONFIRMED_T0_BIRTH_CANDIDATE_MISMATCH")
        else:
            for sym, saved_vals in saved_t0_by_sym.items():
                birth = bundle.birth_candidates.get(sym)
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
                    invalidated_reason, verified_research_cutoff,
                    last_verified_at, updated_at
                )
                VALUES (%s, 'DEFAULT', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (module_code, scope_key, target_session)
                DO UPDATE SET
                    completeness_status = EXCLUDED.completeness_status,
                    row_count = EXCLUDED.row_count,
                    expected_row_count = EXCLUDED.expected_row_count,
                    industry_snapshot_id = EXCLUDED.industry_snapshot_id,
                    concept_snapshot_id = EXCLUDED.concept_snapshot_id,
                    invalidated_reason = EXCLUDED.invalidated_reason,
                    verified_research_cutoff = EXCLUDED.verified_research_cutoff,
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
                    cutoff,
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
    """只读加载现役 catalyst_board_relation + catalyst_theme_day 已绑定产业主题（严格遵循时间可见性）。"""
    cutoff_clock = clock or _research_day_cutoff_clock(research_date)
    cursor.execute(
        """
        SELECT br.board_kind, br.board_native_id, t.theme_id, t.name,
               d.state, d.research_date, d.change_kind, d.accepted_at,
               d.coverage_status, d.counterpoints, br.mechanism
        FROM stock.catalyst_board_relation br
        JOIN stock.catalyst_theme t ON t.theme_id = br.theme_id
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
        (research_date, research_date, cutoff_clock, cutoff_clock),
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
    ) in cursor.fetchall():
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
                "cross_industry_themes": [],
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
            }

        cutoff_clock = _research_day_cutoff_clock(research_date)
        sector_ctx = _load_sector_context_for_day_in_cursor(cursor, session=session)
        linked_themes = _load_board_linked_themes_in_cursor(
            cursor, research_date=research_date, clock=cutoff_clock
        )

        # 计算当日未映射至任何当日已绑定板块的 T0 数量与当日总确证 T0 数（同时取 listing_start 供跨日身份核对）
        snaps_today = resolve_r03_board_snapshots_in_cursor(cursor, session=session)
        cursor.execute(
            """
            SELECT e.source_symbol, e.listing_start
            FROM stock.limit_research_event e
            JOIN stock.limit_research_coverage_day d
              ON d.trade_date = e.t0_session AND NOT d.needs_refresh
            WHERE e.t0_session = %s AND e.currently_confirmed
            """,
            (session,),
        )
        t0_ls_map = {
            str(sym): (ls if isinstance(ls, date) else None)
            for sym, ls in cursor.fetchall()
        }
        confirmed_t0_syms = set(t0_ls_map.keys())
        comparable_t0_syms_for_prev = (
            sorted(
                sym
                for sym, ls in t0_ls_map.items()
                if ls is not None and prev_session is not None and ls <= prev_session
            )
            if prev_session is not None
            else []
        )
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

        # 跨行业已证产业主题摘要（严格按 listing_start、真实业务关系、支持证据与可见时钟门禁；不编造市场全体分母）
        cursor.execute(
            """
            SELECT t.theme_id, t.name, d.state, d.research_date, d.coverage_status,
                   COUNT(DISTINCT e.limit_event_id) AS matched_t0_count,
                   COUNT(DISTINCT (e.source_symbol, COALESCE(e.listing_start::text, ''))) AS matched_symbol_count
            FROM stock.catalyst_theme t
            JOIN LATERAL (
                SELECT day.state, day.research_date, day.coverage_status
                FROM stock.catalyst_theme_day day
                WHERE day.theme_id = t.theme_id
                  AND (%s::date IS NULL OR day.research_date <= %s)
                  AND day.accepted_at <= %s
                ORDER BY day.research_date DESC, day.accepted_at DESC
                LIMIT 1
            ) d ON TRUE
            JOIN stock.catalyst_theme_event te
              ON te.theme_id = t.theme_id
             AND te.linked_at <= %s
            JOIN stock.catalyst_event ev
              ON ev.catalyst_event_id = te.catalyst_event_id
             AND ev.verification_status IN ('VERIFIED', 'PARTIAL')
             AND ev.accepted_at <= %s
            JOIN stock.catalyst_stock_relation sr
              ON sr.catalyst_event_id = te.catalyst_event_id
             AND sr.relation_kind IN ('DIRECT', 'INDIRECT')
             AND sr.updated_at <= %s
            JOIN stock.catalyst_evidence ce
              ON ce.catalyst_event_id = sr.catalyst_event_id
             AND ce.evidence_id = sr.evidence_id
             AND ce.stance = 'SUPPORT'
             AND ce.accepted_at <= %s
            JOIN stock.limit_research_event e
              ON e.source_symbol = sr.source_symbol
             AND e.listing_start = sr.listing_start
             AND e.t0_session = %s AND e.currently_confirmed
            JOIN stock.limit_research_coverage_day cov
              ON cov.trade_date = e.t0_session AND NOT cov.needs_refresh
            GROUP BY t.theme_id, t.name, d.state, d.research_date, d.coverage_status
            ORDER BY matched_symbol_count DESC, t.theme_id DESC
            LIMIT 30
            """,
            (
                research_date,
                research_date,
                cutoff_clock,
                cutoff_clock,
                cutoff_clock,
                cutoff_clock,
                cutoff_clock,
                session,
            ),
        )
        cross_industry_themes = [
            {
                "theme_id": int(tid),
                "name": str(tname),
                "state": state,
                "lifecycle_stage": state,
                "research_date": rdate.isoformat() if isinstance(rdate, date) else None,
                "coverage_status": cov_status,
                "matched_t0_count": int(t0_cnt),
                "matched_symbol_count": int(sym_cnt),
                "denominator_note": "SEMANTIC_THEME_NO_MARKET_DENOMINATOR",
                "pit_note": "RETROSPECTIVE_OR_RESEARCH_DATE_VISIBLE",
            }
            for tid, tname, state, rdate, cov_status, t0_cnt, sym_cnt in cursor.fetchall()
        ]

        # 组装每组完整指标、前 20 日基线与相邻日变化提示
        all_items: list[dict[str, Any]] = []
        active_groups = 0
        new_cluster_groups = 0
        denom_complete_groups = 0

        # 对「前日 COMPLETE 且 <2、当日 >=2 但快照 ID 变更」的少数候选组，批量核验原成员可比涨停数，避免合法快照更新漏判新增
        snap_changed_candidates: list[tuple[str, str, int, int]] = []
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
                else 0
            )
            if (
                prev_m is not None
                and prev_m.get("assessment_status") == "COMPLETE"
                and prev_confirmed is not None
                and prev_confirmed < 2
                and today_confirmed >= 2
                and prev_snap is not None
                and today_snap is not None
                and prev_snap != today_snap
            ):
                snap_changed_candidates.append((bkind, bid, prev_snap, today_snap))
            raw_entries.append(
                (bkind, bid, today_m, prev_m, rolling, prev_snap, today_snap)
            )

        comparable_new_cluster_keys: set[tuple[str, str]] = set()
        if snap_changed_candidates and comparable_t0_syms_for_prev:
            cursor.execute(
                """
                WITH pairs AS (
                    SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[], %s::bigint[])
                        AS p(board_kind, board_native_id, prev_snap, curr_snap)
                )
                SELECT p.board_kind, p.board_native_id,
                       COUNT(DISTINCT m_curr.source_symbol) AS comparable_t0_cnt
                FROM pairs p
                JOIN stock.tdx_sector_catalog c_curr
                  ON c_curr.snapshot_id = p.curr_snap
                 AND c_curr.board_kind = p.board_kind
                 AND c_curr.board_native_id = p.board_native_id
                JOIN stock.tdx_sector_members m_curr
                  ON m_curr.catalog_id = c_curr.id
                 AND m_curr.source_symbol = ANY(%s::text[])
                JOIN stock.tdx_sector_catalog c_prev
                  ON c_prev.snapshot_id = p.prev_snap
                 AND c_prev.board_kind = p.board_kind
                 AND c_prev.board_native_id = p.board_native_id
                JOIN stock.tdx_sector_members m_prev
                  ON m_prev.catalog_id = c_prev.id
                 AND m_prev.source_symbol = m_curr.source_symbol
                GROUP BY p.board_kind, p.board_native_id
                """,
                (
                    [x[0] for x in snap_changed_candidates],
                    [x[1] for x in snap_changed_candidates],
                    [x[2] for x in snap_changed_candidates],
                    [x[3] for x in snap_changed_candidates],
                    comparable_t0_syms_for_prev,
                ),
            )
            for bkind, bid, comp_cnt in cursor.fetchall():
                if int(comp_cnt or 0) >= 2:
                    comparable_new_cluster_keys.add((str(bkind), str(bid)))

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
                else 0
            )
            # 严格合同：前日必须 COMPLETE 才能证明不足 2；快照相同或快照变化但原成员中已有 >=2 只涨停均可合法判新增
            new_cluster_signal = bool(
                prev_m is not None
                and prev_m.get("assessment_status") == "COMPLETE"
                and prev_confirmed is not None
                and prev_confirmed < 2
                and today_confirmed >= 2
                and (
                    prev_snap == today_snap
                    or (bkind, bid) in comparable_new_cluster_keys
                )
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

        # 统计窗口内真实事件次数 vs 去重上市段主体数（同一证券多次 T0 绝不混淆，缺 listing_start 不合并假主体）
        valid_snap_days = [
            (d, snap_by_key[(d, board_kind, board_native_id)])
            for d in window_days
            if (d, board_kind, board_native_id) in snap_by_key
        ]
        recent_events_count = 0
        recent_unique_identities: set[tuple[str, date]] = set()
        recent_unresolved_identity_events = 0
        t0_by_day: dict[date, set[str]] = {}
        t0_identity_by_day: dict[date, dict[str, date | None]] = {}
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
                recent_events_count += 1
                if isinstance(listing_start, date):
                    recent_unique_identities.add((sym_str, listing_start))
                else:
                    recent_unresolved_identity_events += 1
                t0_by_day.setdefault(t_day, set()).add(sym_str)
                t0_identity_by_day.setdefault(t_day, {})[sym_str] = (
                    listing_start if isinstance(listing_start, date) else None
                )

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
            "recent_events_count": recent_events_count,
            "recent_unique_symbol_count": len(recent_unique_identities),
            "recent_unresolved_identity_events": recent_unresolved_identity_events,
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
        if not commonality_schema_ready_in_cursor(cursor):
            return {
                "view": "members",
                "member_scope": scope,
                "status": "NOT_DEPLOYED",
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
                "profile_summary": None,
            }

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
        cutoff_clock = _research_day_cutoff_clock(research_date)

        # 统一有效性门禁：校选中组共性窄表是否当前有效（四桶齐全 + COMPLETE 台账 + 水位与快照一致）
        valid_by_key, _v_names, _v_snaps, _v_qual = (
            _fetch_commonality_rows_by_day_board(
                cursor,
                sessions=(session,),
                board_kind=board_kind,
                board_native_id=board_native_id,
                clock=cutoff_clock,
            )
        )
        valid_buckets = valid_by_key.get((session, board_kind, board_native_id), {})
        group_commonality_valid = all(
            b in valid_buckets for b in COMMONALITY_SECURITY_BOARDS
        )
        commonality_status = "VALID" if group_commonality_valid else "NOT_COMPUTED"
        member_view_status = (
            "AVAILABLE" if group_commonality_valid else "COMMONALITY_NOT_COMPUTED"
        )

        if scope == "LIMIT_UP":
            from .limit_research import read_limit_daily_context

            # 全组聚合统计（与当前页统计分列，避免第一页样本冒充全组画像）
            cursor.execute(
                """
                SELECT COUNT(*) AS total_cnt,
                       COUNT(*) FILTER (WHERE e.t0_streak_exact = 1) AS exact_first_cnt,
                       COUNT(*) FILTER (
                           WHERE COALESCE(e.t0_streak_exact, 0) >= 2
                              OR COALESCE(e.t0_streak_lower_bound, 0) >= 2
                       ) AS multi_streak_cnt,
                       COUNT(*) FILTER (
                           WHERE e.t0_streak_exact IS NULL
                             AND COALESCE(e.t0_streak_lower_bound, 0) < 2
                       ) AS unknown_streak_cnt,
                       SUM(
                           CASE WHEN rc.provider = 'BAOSTOCK'
                                 AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                                 AND r.amount_quality = 'OBSERVED'
                                 AND r.amount_unit_status = 'CNY_VERIFIED'
                                THEN r.raw_amount END
                       ) AS group_raw_amount_sum,
                       COUNT(*) FILTER (
                           WHERE rc.provider = 'BAOSTOCK'
                             AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                             AND r.amount_quality = 'OBSERVED'
                             AND r.amount_unit_status = 'CNY_VERIFIED'
                             AND r.raw_amount IS NOT NULL
                       ) AS group_raw_amount_known
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day d
                  ON d.trade_date = e.t0_session AND NOT d.needs_refresh
                LEFT JOIN stock.source_raw_daily r
                  ON r.session_date = e.t0_session AND r.source_symbol = e.source_symbol
                 AND r.raw_source_capture_id = e.raw_source_capture_id
                LEFT JOIN stock.source_captures rc
                  ON rc.capture_id = r.raw_source_capture_id
                 AND rc.range_end_session <= %s
                WHERE e.t0_session = %s AND e.currently_confirmed
                  AND e.source_symbol = ANY(%s::text[])
                """,
                (cutoff, session, member_symbols),
            )
            (
                total,
                group_exact_first,
                group_multi_streak,
                group_unknown_streak,
                group_raw_amount_sum,
                group_raw_amount_known,
            ) = cursor.fetchone()
            cursor.execute(
                """
                SELECT e.limit_event_id, e.source_symbol, e.listing_start, e.board_at_t0,
                       e.outside_roster, e.raw_limit_price, e.raw_t0_close,
                       e.t0_streak_exact, e.t0_streak_lower_bound, e.t0_one_word,
                       e.pre_ret5, e.pre_ret20, e.pre_position20, e.pre_position20_quality,
                       e.t0_amount_ratio20, e.t0_amount_ratio20_quality,
                       e.birth_platform_breakout, e.birth_trend_acceleration,
                       e.birth_d2_scenario, e.birth_board_resonance,
                       e.t0_evidence_quality,
                       CASE WHEN rc.provider = 'BAOSTOCK'
                             AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                             AND r.amount_quality = 'OBSERVED'
                             AND r.amount_unit_status = 'CNY_VERIFIED'
                            THEN r.raw_amount END AS raw_amount,
                       CASE WHEN rc.provider = 'BAOSTOCK'
                             AND r.raw_turn_quality = 'OBSERVED'
                            THEN r.raw_turn_value END AS raw_turn,
                       COALESCE(b.code_name, sd.session_code_name) AS display_name,
                       latest_a.review_status, latest_a.summary AS review_summary
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day d
                  ON d.trade_date = e.t0_session AND NOT d.needs_refresh
                LEFT JOIN stock.source_raw_daily r
                  ON r.session_date = e.t0_session AND r.source_symbol = e.source_symbol
                 AND r.raw_source_capture_id = e.raw_source_capture_id
                LEFT JOIN stock.source_captures rc
                  ON rc.capture_id = r.raw_source_capture_id
                 AND rc.range_end_session <= %s
                LEFT JOIN LATERAL (
                    SELECT sb.code_name
                    FROM stock.source_baostock_stock_basic sb
                    WHERE sb.source_symbol = e.source_symbol
                      AND sb.source_capture_id = d.stock_basic_capture_id
                    LIMIT 1
                ) b ON TRUE
                LEFT JOIN LATERAL (
                    SELECT dir.session_code_name
                    FROM stock.source_baostock_session_directory dir
                    WHERE dir.session_date = e.t0_session
                      AND dir.source_symbol = e.source_symbol
                      AND dir.source_capture_id = d.directory_capture_id
                    LIMIT 1
                ) sd ON TRUE
                LEFT JOIN LATERAL (
                    SELECT a.review_status, a.summary
                    FROM stock.limit_catalyst_assessment a
                    WHERE a.limit_event_id = e.limit_event_id
                      AND (%s::date IS NULL OR a.research_date <= %s)
                      AND a.accepted_at <= %s
                    ORDER BY a.research_date DESC, a.accepted_at DESC
                    LIMIT 1
                ) latest_a ON TRUE
                WHERE e.t0_session = %s AND e.currently_confirmed
                  AND e.source_symbol = ANY(%s::text[])
                ORDER BY COALESCE(e.t0_streak_exact, e.t0_streak_lower_bound, 0) DESC,
                         e.limit_event_id ASC
                OFFSET %s LIMIT %s
                """,
                (
                    cutoff,
                    research_date,
                    research_date,
                    cutoff_clock,
                    session,
                    member_symbols,
                    offset,
                    limit,
                ),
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
                        "listing_start": r["listing_start"].isoformat()
                        if isinstance(r.get("listing_start"), date)
                        else None,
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
            total_int = int(total or 0)
            grp_amt_known_int = int(group_raw_amount_known or 0)
            return {
                "view": "members",
                "member_scope": "LIMIT_UP",
                "status": member_view_status,
                "commonality_status": commonality_status,
                "commonality_note": (
                    None
                    if group_commonality_valid
                    else "该板块共性聚合未完成或上游已更新待刷新，当前仅展示独立现役 T0 事实，不代表组共性已完成。"
                ),
                "target_session": session.isoformat(),
                "board_kind": board_kind,
                "board_native_id": board_native_id,
                "board_name": board_name,
                "snapshot_id": snap_id,
                "source_time_quality": "NON_PIT",
                "total": total_int,
                "offset": offset,
                "limit": limit,
                "profile_summary": {
                    "group_total_count": total_int,
                    "group_exact_first_count": int(group_exact_first or 0),
                    "group_multi_streak_count": int(group_multi_streak or 0),
                    "group_unknown_streak_count": int(group_unknown_streak or 0),
                    "group_raw_amount_sum": round(float(group_raw_amount_sum), 2)
                    if grp_amt_known_int > 0 and group_raw_amount_sum is not None
                    else None,
                    "group_raw_amount_known": grp_amt_known_int,
                    "group_raw_amount_unknown": total_int - grp_amt_known_int,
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

        # NON_LIMIT_UP：仅对选中板块成员做有界资格判定（绝不触发全市场分类扫描）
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
        # 查询当日该板块内已确证 T0，排除之
        cursor.execute(
            """
            SELECT source_symbol
            FROM stock.limit_research_event
            WHERE t0_session = %s AND currently_confirmed
              AND source_symbol = ANY(%s::text[])
            """,
            (session, member_symbols),
        )
        confirmed_in_board = {str(r[0]) for r in cursor.fetchall()}
        ev_by_sym, ls_by_sym, in_dir_syms = load_limit_symbol_evidence_in_cursor(
            cursor,
            session=session,
            cutoff=cutoff,
            symbols=member_symbols,
            directory_capture_id=crow[0],
            stock_basic_capture_id=crow[1],
        )
        from stock_a.research.limit_research import _classify

        # 仅保留在当日合法名录内（若名录可枚举）且已证 close_not_limit_up 的非涨停同类
        has_dir = crow[0] is not None
        non_limit_symbols = sorted(
            sym
            for sym in member_symbols
            if sym not in confirmed_in_board
            and (not has_dir or sym in in_dir_syms)
            and _classify(ev_by_sym.get(sym)) == "close_not_limit_up"
        )
        total = len(non_limit_symbols)
        page_syms = non_limit_symbols[offset : offset + limit]
        if not page_syms:
            return {
                "view": "members",
                "member_scope": "NON_LIMIT_UP",
                "status": member_view_status,
                "commonality_status": commonality_status,
                "commonality_note": (
                    None
                    if group_commonality_valid
                    else "该板块共性聚合未完成或上游已更新待刷新，当前仅展示独立现役可评估非涨停成员。"
                ),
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
                "profile_summary": {
                    "group_non_limit_total": total,
                    "page_with_signal": 0,
                    "page_without_signal": 0,
                    "page_structure_unknown": 0,
                },
            }

        from .limit_research import read_limit_daily_context

        daily_ctx = read_limit_daily_context(
            cursor, keys=[(session, s) for s in page_syms], cutoff=cutoff
        )
        cursor.execute(
            """
            SELECT r.source_symbol,
                   CASE WHEN r.raw_close_quality = 'OBSERVED' THEN r.raw_close END AS raw_close,
                   CASE WHEN rc.provider = 'BAOSTOCK'
                         AND r.raw_amount_quality = 'RAW_SOURCE_VALUE_OBSERVED'
                         AND r.amount_quality = 'OBSERVED'
                         AND r.amount_unit_status = 'CNY_VERIFIED'
                        THEN r.raw_amount END AS raw_amount,
                   CASE WHEN rc.provider = 'BAOSTOCK'
                         AND r.raw_turn_quality = 'OBSERVED'
                        THEN r.raw_turn_value END AS raw_turn,
                   l.touched_limit_up,
                   COALESCE(b.code_name, sd.session_code_name) AS display_name
            FROM stock.source_raw_daily r
            JOIN stock.source_captures rc
              ON rc.capture_id = r.raw_source_capture_id
             AND rc.provider = 'BAOSTOCK'
             AND rc.range_end_session <= %s
            LEFT JOIN stock.source_price_limit_day_facts l
              ON l.target_session = r.session_date
             AND l.source_symbol = r.source_symbol
             AND l.source_capture_id = r.raw_source_capture_id
            LEFT JOIN stock.source_baostock_stock_basic b
              ON b.source_symbol = r.source_symbol
             AND b.source_capture_id = %s
            LEFT JOIN stock.source_baostock_session_directory sd
              ON sd.session_date = r.session_date
             AND sd.source_symbol = r.source_symbol
             AND sd.source_capture_id = %s
            WHERE r.session_date = %s AND r.source_symbol = ANY(%s::text[])
            """,
            (cutoff, crow[1], crow[0], session, page_syms),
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
        _ACTIVE_POSITIVE_ANCHOR_STATES = {
            "BREAKOUT",
            "BREAKOUT_CONFIRMED",
            "RETEST",
            "RETEST_HOLD",
            "TRIGGERED",
            "ACTIVE",
            "LAUNCH",
        }
        for sym in page_syms:
            ctx = daily_ctx.get((session, sym), {})
            rm = raw_map.get(sym, {})
            anchor_quality = str(ctx.get("anchor_quality") or "NOT_COMPUTED")
            anchor_states = [
                str(s).upper() for s in (ctx.get("anchor_states") or ()) if s
            ]
            has_verified_anchor = anchor_quality == "OBSERVED" and any(
                st in _ACTIVE_POSITIVE_ANCHOR_STATES for st in anchor_states
            )
            has_verified_rps = str(ctx.get("rps5_change_state") or "").upper() in {
                "IMPROVED",
                "EMERGING",
                "NEW_HIGH",
                "BREAKOUT",
            } or str(ctx.get("rps20_change_state") or "").upper() in {
                "IMPROVED",
                "EMERGING",
                "NEW_HIGH",
                "BREAKOUT",
            }
            trend_observed = str(ctx.get("trend_quality") or "").upper() == "OBSERVED"
            has_verified_trend = trend_observed and str(
                ctx.get("trend") or ""
            ).upper() in {"UPTREND", "UPTREND_STRONG", "STRONG_UP"}
            has_signal = bool(
                has_verified_anchor or has_verified_rps or has_verified_trend
            )
            has_profile = bool(
                trend_observed
                or str(ctx.get("rps20_quality") or "").upper() == "OBSERVED"
                or anchor_quality == "OBSERVED"
            )
            peer_category = (
                "PEER_WITH_STRUCTURE_SIGNAL"
                if has_signal
                else "PEER_WITHOUT_STRUCTURE_SIGNAL"
                if has_profile
                else "PEER_STRUCTURE_INPUT_UNKNOWN"
            )
            ls_val = ls_by_sym.get(sym)
            items.append(
                {
                    "source_symbol": sym,
                    "listing_start": ls_val.isoformat()
                    if isinstance(ls_val, date)
                    else None,
                    "display_name": rm.get("display_name"),
                    "board": ev_by_sym[sym].board if sym in ev_by_sym else None,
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
            "status": member_view_status,
            "commonality_status": commonality_status,
            "commonality_note": (
                None
                if group_commonality_valid
                else "该板块共性聚合未完成或上游已更新待刷新，当前仅展示独立现役可评估非涨停成员。"
            ),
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
                "group_non_limit_total": total,
                "page_with_signal": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_WITH_STRUCTURE_SIGNAL"
                ),
                "page_without_signal": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_WITHOUT_STRUCTURE_SIGNAL"
                ),
                "page_structure_unknown": sum(
                    1
                    for i in items
                    if i["peer_category"] == "PEER_STRUCTURE_INPUT_UNKNOWN"
                ),
            },
        }


def _build_auto_residual_items(
    samples_by_symbol: Mapping[str, Mapping[str, Any]],
    *,
    covered_by_top: set[str],
    mapped_t0_symbols: set[str],
    has_binding: bool,
) -> list[dict[str, Any]]:
    """构造未被头部组覆盖（或降级状态下全量）的真实 T0 残余清单，绝不返回总量非零但 items 为空的摘要。"""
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
            "unmapped_board": (sym not in mapped_t0_symbols) if has_binding else None,
            "mapping_status": (
                "MAPPED"
                if sym in mapped_t0_symbols
                else "UNMAPPED"
                if has_binding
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
    """为 Auto 准入与轻量上下文提供完整程序候选及分层摘要（严格官方日历、时钟同源一致性与绑定门禁）。"""
    fallback_residuals = _build_auto_residual_items(
        samples_by_symbol,
        covered_by_top=set(),
        mapped_t0_symbols=set(),
        has_binding=False,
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
            "has_more": False,
        }

    market_cov, market_day_status = _load_market_board_coverage_in_cursor(
        cursor, sessions=probe_days, clock=clock
    )
    sector_ctx = _load_sector_context_for_day_in_cursor(
        cursor, session=market_session, clock=clock
    )

    # 批量获取当日合法时钟前已绑定快照的 T0 成员映射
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

    # 仅保留具备合法上市段且 listing_start <= prev_day 的当日 T0 用于跨快照可比身份交集
    comparable_auto_syms_for_prev: list[str] = []
    if prev_day is not None:
        for sym, s in sorted(samples_by_symbol.items()):
            raw_ls = s.get("listing_start")
            ls_date = (
                raw_ls
                if isinstance(raw_ls, date)
                else date.fromisoformat(raw_ls)
                if isinstance(raw_ls, str) and len(raw_ls) == 10
                else None
            )
            if ls_date is not None and ls_date <= prev_day:
                comparable_auto_syms_for_prev.append(sym)

    # 预检快照变更但前日 COMPLETE < 2、当日 >= 2 且 clock 成员与窄表一致的候选组真实成员可比性
    snap_changed_pairs: list[tuple[str, str, int, int]] = []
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
        confirmed_total = int(m["confirmed_total_count"] or 0)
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
        if (
            clock_consistent
            and prev_m is not None
            and prev_m.get("assessment_status") == "COMPLETE"
            and prev_confirmed is not None
            and prev_confirmed < 2
            and confirmed_total >= 2
            and prev_snap is not None
            and today_snap is not None
            and prev_snap != today_snap
        ):
            snap_changed_pairs.append((bkind, bid, prev_snap, today_snap))
        pre_entries.append(
            (bkind, bid, m, prev_m, members, prev_snap, today_snap, clock_consistent)
        )

    comparable_new_keys: set[tuple[str, str]] = set()
    if snap_changed_pairs and comparable_auto_syms_for_prev:
        cursor.execute(
            """
            WITH pairs AS (
                SELECT * FROM unnest(%s::text[], %s::text[], %s::bigint[], %s::bigint[])
                    AS p(board_kind, board_native_id, prev_snap, curr_snap)
            )
            SELECT p.board_kind, p.board_native_id,
                   COUNT(DISTINCT m_curr.source_symbol) AS comparable_t0_cnt
            FROM pairs p
            JOIN stock.tdx_sector_catalog c_curr
              ON c_curr.snapshot_id = p.curr_snap
             AND c_curr.board_kind = p.board_kind
             AND c_curr.board_native_id = p.board_native_id
            JOIN stock.tdx_sector_members m_curr
              ON m_curr.catalog_id = c_curr.id
             AND m_curr.source_symbol = ANY(%s::text[])
            JOIN stock.tdx_sector_catalog c_prev
              ON c_prev.snapshot_id = p.prev_snap
             AND c_prev.board_kind = p.board_kind
             AND c_prev.board_native_id = p.board_native_id
            JOIN stock.tdx_sector_members m_prev
              ON m_prev.catalog_id = c_prev.id
             AND m_prev.source_symbol = m_curr.source_symbol
            GROUP BY p.board_kind, p.board_native_id
            """,
            (
                [x[0] for x in snap_changed_pairs],
                [x[1] for x in snap_changed_pairs],
                [x[2] for x in snap_changed_pairs],
                [x[3] for x in snap_changed_pairs],
                comparable_auto_syms_for_prev,
            ),
        )
        for bkind, bid, comp_cnt in cursor.fetchall():
            if int(comp_cnt or 0) >= 2:
                comparable_new_keys.add((str(bkind), str(bid)))

    groups_all: list[dict[str, Any]] = []
    consistent_group_count = 0
    for (
        bkind,
        bid,
        m,
        prev_m,
        members,
        prev_snap,
        today_snap,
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
        new_cluster = bool(
            clock_consistent
            and prev_m is not None
            and prev_m.get("assessment_status") == "COMPLETE"
            and prev_confirmed is not None
            and prev_confirmed < 2
            and confirmed_total >= 2
            and (prev_snap == today_snap or (bkind, bid) in comparable_new_keys)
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
            has_binding=bool(snaps),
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
            "unmapped_t0_count": len(set(samples_by_symbol.keys()) - mapped_t0_symbols)
            if snaps
            else None,
            "mapping_unknown_t0_count": 0 if snaps else len(samples_by_symbol),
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
        has_binding=bool(snaps),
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
            }
            for g in new_groups
        ],
        "residual_t0_items": residual_items,
        "group_total": len(groups_all),
        "new_group_total": len(new_groups),
        "residual_t0_total": len(residual_items),
        "unmapped_t0_count": len(set(samples_by_symbol.keys()) - mapped_t0_symbols)
        if snaps
        else None,
        "mapping_unknown_t0_count": 0 if snaps else len(samples_by_symbol),
        "has_more": len(groups_all) > len(top_groups),
    }


def read_limit_history_prior_signal_comparison_in_cursor(
    cursor: Any,
    *,
    window_sessions: Sequence[date],
    all_sessions: Sequence[date],
    as_of: date | None = None,
    saved_before: datetime | None = None,
    board_kind: str | None = None,
    board_native_id: str | None = None,
    theme_id: int | None = None,
) -> dict[str, Any]:
    """落实 R2 §16.3 前置 D0/D1 信号双分母对照：统计「前置信号总体 → 次日可评估涨停发生率 / 非涨停对照」。

    严格合同（C01）：
    - 目标日同域分母严格复用 limit_eligibility.py 口径（选定名录 + 合法上市段/非BJ/三板别 + RAW 非ST/无板别冲突 + 同 RAW capture 唯一限价事实）；
    - 前置规则明确区分 FOCUS_FORMAL（四场景 D0 正式准入 READY）与 D1（十类结构新生锚），各自独立核验 module_session_completeness=COMPLETE、上市段连续性及前日 capture；
    - 严格三态：任一规则已证正向 → POSITIVE；全部所选模块均完成且全部可证为负 → NEGATIVE；其余（含仅一侧完成且未命中、缺行、UNKNOWN/NOT_READY、重上市换段）→ UNKNOWN 单列，绝不将缺证当 FALSE；
    - 主题筛选无法构造可证当日历史总体/负样本，明确返回 NOT_COMPUTED，绝不用全市场或当前主题成员冒充同域；
    - AS_SAVED 视角缺可靠可见对照证据保持 NOT_COMPUTED；全市场未涨停对照路径结局缺同域事实明确 NOT_COMPUTED。
    """
    signal_definition = (
        "PRIOR_FOCUS_FORMAL_4SCENARIO_READY_OR_D1_NEW_STRUCTURE"
        "（前日 FOCUS_FORMAL 四场景正式准入 READY 或 D1 十类结构当日新生锚；"
        "仅前日 FOCUS_FORMAL 与 D1 均 COMPLETE 且可证全部未命中时计入无信号对照，其余单列 UNKNOWN）"
    )
    empty_payload: dict[str, Any] = {
        "status": "NOT_COMPUTED",
        "reason": None,
        "signal_definition": signal_definition,
        "denominator_note": "分母1=前日前置信号总体中当日同域可评估样本（排除ST/BJ/停牌/无制度/名录外）；与分母2（已涨停样本内前置占比）严格分离；后验非严格PIT。",
        "non_limit_up_path_status": "NOT_COMPUTED",
        "non_limit_up_path_reason": "NO_SAME_DOMAIN_NON_LIMIT_OUTCOME_FACT",
        "board_filter_pit_note": None,
        "evaluated_sessions": 0,
        "both_modules_complete_sessions": 0,
        "window_sessions": len(window_sessions),
        "prior_signal_assessable_total": None,
        "prior_signal_limit_up_count": None,
        "prior_signal_non_limit_up_count": None,
        "prior_signal_limit_up_rate": None,
        "non_signal_assessable_total": None,
        "non_signal_limit_up_count": None,
        "non_signal_limit_up_rate": None,
        "unknown_signal_assessable_total": None,
        "unknown_signal_limit_up_count": None,
    }
    if saved_before is not None:
        return {
            **empty_payload,
            "reason": "AS_SAVED_PRIOR_SIGNAL_CONTROL_UNAVAILABLE",
            "denominator_note": "前置信号总体→次日涨停发生率需完整历史对照，AS_SAVED 视角缺可靠可见证据保持 NOT_COMPUTED。",
        }
    if theme_id is not None:
        return {
            **empty_payload,
            "reason": "THEME_FILTER_CONTROL_UNIVERSE_UNAVAILABLE",
            "denominator_note": "已指定产业主题筛选：主题关系无法构造可证的当日历史完整总体与负样本，对照保持 NOT_COMPUTED，不用全市场或当前主题成员冒充同域。",
        }
    session_idx = {d: i for i, d in enumerate(all_sessions)}
    pairs: list[tuple[date, date]] = []
    for d in window_sessions:
        idx = session_idx.get(d)
        if idx is not None and idx > 0:
            pairs.append((d, all_sessions[idx - 1]))
    if not pairs:
        return {
            **empty_payload,
            "reason": "NO_ADJACENT_PRIOR_SESSION_IN_WINDOW",
        }

    cutoff_day = as_of or max(window_sessions)
    board_filter_active = bool(
        board_kind in COMMONALITY_BOARD_KINDS and board_native_id
    )
    day_list = [p[0] for p in pairs]
    prev_list = [p[1] for p in pairs]
    snap_by_day: dict[date, int] = {}
    board_pit_note: str | None = None
    if board_filter_active:
        snaps_map = resolve_r03_board_snapshots_batch_in_cursor(
            cursor, sessions=day_list
        )
        for d in day_list:
            sid = snaps_map.get(d, {}).get(str(board_kind))
            if sid is not None:
                snap_by_day[d] = sid
        if not snap_by_day:
            return {
                **empty_payload,
                "reason": "BOARD_BINDING_MISSING_IN_WINDOW",
                "denominator_note": "选中板块在历史窗口内缺少合法 R03 目标日绑定快照，无法构造同域前置信号对照。",
            }
        board_pit_note = f"NON_PIT_TDX_TARGET_DAY_BINDING（窗口内已绑定 {len(snap_by_day)}/{len(window_sessions)} 官方会话）"
        pairs = [(d, p) for d, p in pairs if d in snap_by_day]
        day_list = [p[0] for p in pairs]
        prev_list = [p[1] for p in pairs]

    board_join_sql = (
        """
        JOIN stock.tdx_sector_catalog tc
          ON tc.snapshot_id = vd.snap_id
         AND tc.board_kind = %s
         AND tc.board_native_id = %s
        JOIN stock.tdx_sector_members tm
          ON tm.catalog_id = tc.id
         AND tm.source_symbol = dir.source_symbol
        """
        if board_filter_active
        else ""
    )
    snap_array = [snap_by_day.get(d) for d in day_list]
    sql_params: list[Any] = [day_list, prev_list, snap_array, cutoff_day]
    if board_filter_active:
        sql_params.extend([board_kind, board_native_id])

    cursor.execute(
        f"""
        WITH pairs AS (
            SELECT * FROM unnest(%s::date[], %s::date[], %s::bigint[])
                AS p(trade_date, prev_session, snap_id)
        ), bounds AS (
            SELECT %s::date AS cutoff_day
        ), valid_days AS (
            SELECT p.trade_date, p.prev_session, p.snap_id,
                   cov.directory_capture_id, cov.stock_basic_capture_id,
                   EXISTS (
                       SELECT 1 FROM stock.module_session_completeness mc
                       WHERE mc.module_code = 'FOCUS_FORMAL'
                         AND mc.scope_key = 'DEFAULT'
                         AND mc.target_session = p.prev_session
                         AND mc.completeness_status = 'COMPLETE'
                   ) AS d0_mod_complete,
                   EXISTS (
                       SELECT 1 FROM stock.module_session_completeness mc
                       WHERE mc.module_code = 'D1'
                         AND mc.scope_key = 'DEFAULT'
                         AND mc.target_session = p.prev_session
                         AND mc.completeness_status = 'COMPLETE'
                   ) AS d1_mod_complete
            FROM pairs p
            JOIN stock.limit_research_coverage_day cov
              ON cov.trade_date = p.trade_date
             AND NOT cov.needs_refresh
             AND cov.assessment_status = 'COMPLETE'
             AND cov.directory_capture_id IS NOT NULL
             AND cov.stock_basic_capture_id IS NOT NULL
            WHERE EXISTS (
                SELECT 1 FROM stock.module_session_completeness mc
                WHERE mc.module_code IN ('FOCUS_FORMAL', 'D1')
                  AND mc.scope_key = 'DEFAULT'
                  AND mc.target_session = p.prev_session
                  AND mc.completeness_status = 'COMPLETE'
            )
        ), assessable_next AS (
            -- 严格复刻 limit_eligibility.py 同域资格门禁，并按 (trade_date, source_symbol) 去重杜绝重复限价行扩分母
            SELECT DISTINCT ON (vd.trade_date, dir.source_symbol)
                   vd.trade_date, vd.prev_session, vd.d0_mod_complete, vd.d1_mod_complete,
                   dir.source_symbol, b.ipo_date AS listing_start, l.close_limit_up
            FROM valid_days vd
            CROSS JOIN bounds bd
            JOIN stock.source_baostock_session_directory dir
              ON dir.session_date = vd.trade_date
             AND dir.source_capture_id = vd.directory_capture_id
            JOIN stock.source_captures dir_cap
              ON dir_cap.capture_id = dir.source_capture_id
             AND dir_cap.provider = 'BAOSTOCK'
             AND dir_cap.range_end_session <= bd.cutoff_day
            {board_join_sql}
            JOIN stock.source_baostock_stock_basic b
              ON b.source_capture_id = vd.stock_basic_capture_id
             AND b.source_symbol = dir.source_symbol
             AND b.field_quality = 'OBSERVED'
             AND b.security_type = 'STOCK'
             AND b.market IN ('SH', 'SZ')
             AND LEFT(dir.source_symbol, 3) <> 'BJ.'
             AND b.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
             AND b.board = dir.board
             AND b.ipo_date IS NOT NULL
             AND b.ipo_date <= vd.trade_date
             AND (b.out_date IS NULL OR b.out_date > vd.trade_date)
            JOIN stock.source_captures basic_cap
              ON basic_cap.capture_id = b.source_capture_id
             AND basic_cap.provider = 'BAOSTOCK'
             AND basic_cap.range_end_session <= bd.cutoff_day
            JOIN stock.source_raw_daily raw
              ON raw.session_date = vd.trade_date
             AND raw.source_symbol = dir.source_symbol
             AND raw.board = dir.board
             AND raw.raw_is_st_quality = 'OBSERVED'
             AND raw.raw_is_st_value = '0'
            JOIN stock.source_captures raw_cap
              ON raw_cap.capture_id = raw.raw_source_capture_id
             AND raw_cap.provider = 'BAOSTOCK'
             AND raw_cap.range_end_session <= bd.cutoff_day
            JOIN stock.source_price_limit_day_facts l
              ON l.target_session = vd.trade_date
             AND l.source_symbol = raw.source_symbol
             AND l.source_capture_id = raw.raw_source_capture_id
             AND l.limit_status = 'ASSESSABLE'
             AND l.close_limit_up IN ('TRUE', 'FALSE')
             AND (
                 l.close_limit_up = 'FALSE'
                 OR (
                     raw.raw_close_quality = 'OBSERVED'
                     AND raw.raw_close IS NOT NULL
                     AND raw.raw_close > 0
                     AND l.upper_limit IS NOT NULL
                     AND l.upper_limit > 0
                 )
             )
            ORDER BY vd.trade_date, dir.source_symbol, l.id DESC
        ), evaluated AS (
            SELECT a.trade_date, a.source_symbol, a.close_limit_up,
                   a.d0_mod_complete, a.d1_mod_complete,
                   CASE
                       WHEN NOT a.d0_mod_complete OR a.prev_session < a.listing_start THEN 'UNKNOWN'
                       WHEN d0_agg.pos_cnt > 0 THEN 'POSITIVE'
                       WHEN d0_agg.row_cnt > 0 AND d0_agg.unk_cnt = 0 THEN 'NEGATIVE'
                       ELSE 'UNKNOWN'
                   END AS d0_state,
                   CASE
                       WHEN NOT a.d1_mod_complete OR a.prev_session < a.listing_start THEN 'UNKNOWN'
                       WHEN d1_agg.pos_cnt > 0 THEN 'POSITIVE'
                       WHEN d1_agg.row_cnt > 0 AND d1_agg.unk_cnt = 0 THEN 'NEGATIVE'
                       ELSE 'UNKNOWN'
                   END AS d1_state
            FROM assessable_next a
            LEFT JOIN stock.source_raw_daily prev_raw
              ON prev_raw.session_date = a.prev_session
             AND prev_raw.source_symbol = a.source_symbol
            LEFT JOIN LATERAL (
                SELECT COUNT(*) AS row_cnt,
                       COUNT(*) FILTER (WHERE d0.raw_state = 'TRUE' AND d0.admission_status = 'READY') AS pos_cnt,
                       COUNT(*) FILTER (WHERE d0.raw_state = 'UNKNOWN' OR d0.admission_status = 'NOT_READY') AS unk_cnt
                FROM stock.source_d0_formal_admission_day_facts d0
                WHERE a.d0_mod_complete
                  AND a.prev_session >= a.listing_start
                  AND d0.target_session = a.prev_session
                  AND d0.source_symbol = a.source_symbol
                  AND d0.history_window_start >= a.listing_start
                  AND (
                      prev_raw.id IS NULL
                      OR d0.source_capture_id IN (prev_raw.qfq_source_capture_id, prev_raw.raw_source_capture_id)
                  )
            ) d0_agg ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(*) AS row_cnt,
                       COUNT(*) FILTER (WHERE d1.generation_state = 'GENERATED' AND d1.anchor_created_session = a.prev_session) AS pos_cnt,
                       COUNT(*) FILTER (WHERE d1.generation_state = 'UNKNOWN') AS unk_cnt
                FROM stock.source_d1_structure_day_facts d1
                WHERE a.d1_mod_complete
                  AND a.prev_session >= a.listing_start
                  AND d1.target_session = a.prev_session
                  AND d1.source_symbol = a.source_symbol
                  AND d1.history_window_start >= a.listing_start
                  AND (
                      prev_raw.id IS NULL
                      OR d1.target_capture_id IN (prev_raw.qfq_source_capture_id, prev_raw.raw_source_capture_id)
                  )
            ) d1_agg ON TRUE
        ), classified AS (
            SELECT trade_date, close_limit_up, d0_mod_complete, d1_mod_complete,
                   CASE
                       WHEN d0_state = 'POSITIVE' OR d1_state = 'POSITIVE' THEN 'POSITIVE'
                       WHEN d0_state = 'NEGATIVE' AND d1_state = 'NEGATIVE' THEN 'NEGATIVE'
                       ELSE 'UNKNOWN'
                   END AS prior_signal_state
            FROM evaluated
        )
        SELECT COUNT(DISTINCT trade_date) AS evaluated_sessions,
               COUNT(DISTINCT trade_date) FILTER (WHERE d0_mod_complete AND d1_mod_complete) AS both_mod_sessions,
               COUNT(*) FILTER (WHERE prior_signal_state = 'POSITIVE') AS sig_total,
               COUNT(*) FILTER (WHERE prior_signal_state = 'POSITIVE' AND close_limit_up = 'TRUE') AS sig_up,
               COUNT(*) FILTER (WHERE prior_signal_state = 'POSITIVE' AND close_limit_up = 'FALSE') AS sig_non_up,
               COUNT(*) FILTER (WHERE prior_signal_state = 'NEGATIVE') AS nonsig_total,
               COUNT(*) FILTER (WHERE prior_signal_state = 'NEGATIVE' AND close_limit_up = 'TRUE') AS nonsig_up,
               COUNT(*) FILTER (WHERE prior_signal_state = 'UNKNOWN') AS unk_total,
               COUNT(*) FILTER (WHERE prior_signal_state = 'UNKNOWN' AND close_limit_up = 'TRUE') AS unk_up
        FROM classified
        """,
        tuple(sql_params),
    )
    row = cursor.fetchone()
    eval_days = int(row[0] or 0) if row else 0
    both_mod_days = int(row[1] or 0) if row else 0
    if eval_days == 0:
        return {
            **empty_payload,
            "reason": "NO_VALID_ASSESSABLE_SESSIONS_WITH_PRIOR_MODULES",
            "board_filter_pit_note": board_pit_note,
            "denominator_note": "窗口内缺少同时具备合法同域可评估样本与前日已完成 FOCUS_FORMAL/D1 信号的交易日。",
        }
    sig_total = int(row[2] or 0)
    sig_up = int(row[3] or 0)
    sig_non_up = int(row[4] or 0)
    nonsig_total = int(row[5] or 0)
    nonsig_up = int(row[6] or 0)
    unk_total = int(row[7] or 0)
    unk_up = int(row[8] or 0)
    full_coverage = (
        eval_days == len(window_sessions)
        and both_mod_days == len(window_sessions)
        and unk_total == 0
    )
    return {
        "status": "AVAILABLE" if full_coverage else "PARTIAL",
        "reason": None,
        "signal_definition": signal_definition,
        "denominator_note": (
            "分母1=前日 FOCUS_FORMAL/D1 前置信号总体中当日同域可评估样本数（排除ST/BJ/停牌/无制度/名录外）；"
            "仅双模块均完成且可证未命中时进入无信号对照，其余单列 UNKNOWN；与分母2（已涨停样本内前置占比）严格分离；"
            "后验非严格PIT，仅市场路径观察非策略收益。"
        ),
        "non_limit_up_path_status": "NOT_COMPUTED",
        "non_limit_up_path_reason": "NO_SAME_DOMAIN_NON_LIMIT_OUTCOME_FACT",
        "board_filter_pit_note": board_pit_note,
        "evaluated_sessions": eval_days,
        "both_modules_complete_sessions": both_mod_days,
        "window_sessions": len(window_sessions),
        "prior_signal_assessable_total": sig_total,
        "prior_signal_limit_up_count": sig_up,
        "prior_signal_non_limit_up_count": sig_non_up,
        "prior_signal_limit_up_rate": fraction_to_float(Fraction(sig_up, sig_total))
        if sig_total > 0
        else None,
        "non_signal_assessable_total": nonsig_total,
        "non_signal_limit_up_count": nonsig_up,
        "non_signal_limit_up_rate": fraction_to_float(Fraction(nonsig_up, nonsig_total))
        if nonsig_total > 0
        else None,
        "unknown_signal_assessable_total": unk_total,
        "unknown_signal_limit_up_count": unk_up,
    }
