"""日线连板计数事实PG持久化与市场连板梯队只读查询（MKT-04 / §11.4）。"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import date
from typing import Any
from uuid import UUID

from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.research.limit_up_ladder import (
    LIMIT_UP_LADDER_CONTRACT_VERSION,
    DailyLimitObservation,
    evaluate_limit_up_streak_series,
    summarize_market_limit_up_ladder,
)
from stock_a.storage.postgres.price_limits import (
    PRICE_LIMIT_CONTRACT_VERSION,
    verify_authoritative_raw3_universe_in_cursor,
)
from stock_a.storage.postgres.source_raw import _transaction, has_applied_migration


def persist_limit_up_streaks_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int | None = None,
    current_job_id: UUID | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
) -> dict[str, Any]:
    """在单事务内基于已存相邻官方会话限价事实计算并幂等写入目标日连板事实。"""
    if target_session > research_cutoff:
        raise ValueError("连板目标会话不得晚于研究截止日")
    effective_guard_days = (
        max_unconfirmed_invalidation_days
        if max_unconfirmed_invalidation_days is not None or current_job_id is not None
        else 15
    )
    calendar_data, _, calendar_revision, calendar_sessions = _load_calendar(
        research_cutoff
    )
    if target_session not in calendar_sessions:
        raise ValueError("连板目标会话不在官方日历中")
    calendar_id = str(calendar_data["calendar_id"])
    target_idx = calendar_sessions.index(target_session)

    with _transaction(config, write=True, statement_timeout_ms=30000) as (_, cursor, _):
        # 跨捕获查找 <= target_session 已存限价事实的会话集合，并向前回溯连续相邻官方会话段
        cursor.execute(
            """SELECT DISTINCT target_session
               FROM stock.source_price_limit_day_facts
               WHERE contract_version = %s
                 AND calendar_revision = %s
                 AND target_session <= %s""",
            (
                PRICE_LIMIT_CONTRACT_VERSION,
                calendar_revision,
                target_session,
            ),
        )
        available_sessions = {row[0] for row in cursor.fetchall()}
        if target_session not in available_sessions:
            raise ValueError("目标交易日缺少已落库的日线涨跌停限价事实")

        contiguous: list[date] = [target_session]
        idx = target_idx - 1
        while idx >= 0 and calendar_sessions[idx] in available_sessions:
            contiguous.append(calendar_sessions[idx])
            idx -= 1
        contiguous.reverse()
        window_sessions = tuple(contiguous)

        cursor.execute(
            """SELECT target_session, source_symbol, market, board, research_eligible,
                      source_capture_id, limit_status, close_limit_up, touched_limit_up,
                      one_word_limit_up, rule_id
               FROM stock.source_price_limit_day_facts
               WHERE contract_version = %s
                 AND calendar_revision = %s
                 AND target_session = ANY(%s)""",
            (
                PRICE_LIMIT_CONTRACT_VERSION,
                calendar_revision,
                list(window_sessions),
            ),
        )
        obs_by_symbol: dict[str, dict[date, DailyLimitObservation]] = defaultdict(dict)
        meta_at_target: dict[str, tuple[str, str, bool, int]] = {}
        for row in cursor.fetchall():
            (
                sess,
                sym,
                market,
                board,
                eligible,
                row_capture_id,
                limit_status,
                close_up,
                touched_up,
                one_word_up,
                rule_id,
            ) = row
            obs_by_symbol[sym][sess] = DailyLimitObservation(
                session_date=sess,
                limit_status=limit_status,
                close_limit_up=close_up,
                touched_limit_up=touched_up,
                one_word_limit_up=one_word_up,
                rule_id=rule_id,
            )
            if sess == target_session:
                meta_at_target[sym] = (
                    market,
                    board,
                    bool(eligible),
                    int(row_capture_id),
                )

        if not meta_at_target:
            raise ValueError("目标交易日限价事实为空")

        records: list[tuple[Any, ...]] = []
        for sym in sorted(meta_at_target):
            market, board, eligible, row_capture_id = meta_at_target[sym]
            series = evaluate_limit_up_streak_series(
                official_sessions=window_sessions,
                observations_by_session=obs_by_symbol[sym],
            )
            final = series[-1]
            records.append(
                (
                    target_session,
                    sym,
                    market,
                    board,
                    eligible,
                    row_capture_id,
                    "RAW_UNADJUSTED",
                    LIMIT_UP_LADDER_CONTRACT_VERSION,
                    calendar_id,
                    calendar_revision,
                    final.streak_status,
                    final.exact_streak,
                    final.lower_bound_streak,
                    final.is_first_board,
                    final.prior_session_status,
                    final.close_limit_up,
                    final.touched_limit_up,
                    final.one_word_limit_up,
                    final.reason,
                )
            )

        # 检查同键幂等性：已存在则比对全部业务列，同内容 NO_CHANGE，异内容拒绝回滚
        cursor.execute(
            """SELECT source_symbol, market, board, research_eligible,
                      streak_status, exact_streak, lower_bound_streak,
                      is_first_board, prior_session_status,
                      close_limit_up, touched_limit_up, one_word_limit_up, reason
               FROM stock.source_limit_up_streak_day_facts
               WHERE target_session = %s""",
            (target_session,),
        )
        existing = {row[0]: row for row in cursor.fetchall()}
        expected = {
            rec[1]: (
                rec[1],
                rec[2],
                rec[3],
                rec[4],
                rec[10],
                rec[11],
                rec[12],
                rec[13],
                rec[14],
                rec[15],
                rec[16],
                rec[17],
                rec[18],
            )
            for rec in records
        }
        target_symbols = sorted(expected)
        if not target_symbols:
            raise ValueError("目标会话未生成任何合法连板记录，拒绝清理或覆盖现有合法行")
        target_symbol_set = set(target_symbols)

        # F03：同事务复用权威名录与 RAW3 总体核验，并核实当日限价事实集合已完整闭合；
        # 未闭合时禁止清理旧合法连板行且不得假报 NO_CHANGE / PERSISTED 完成。
        univ_state = verify_authoritative_raw3_universe_in_cursor(
            cursor,
            target_sessions=(target_session,),
            research_cutoff=research_cutoff,
        )[target_session]
        expected_dir_symbols = univ_state["expected_dir_symbols"]
        cursor.execute(
            """SELECT DISTINCT source_symbol
               FROM stock.source_price_limit_day_facts
               WHERE target_session = %s""",
            (target_session,),
        )
        stored_pl_symbols = {str(r[0]) for r in cursor.fetchall() if r and r[0]}
        pl_universe_complete = (
            bool(univ_state["raw_universe_complete"])
            and bool(expected_dir_symbols)
            and expected_dir_symbols.issubset(stored_pl_symbols)
            and stored_pl_symbols.issubset(target_symbol_set)
            and expected_dir_symbols.issubset(target_symbol_set)
        )

        if existing == expected and pl_universe_complete:
            from stock_a.storage.postgres import completeness_ledger

            completeness_ledger.complete_module_write_in_cursor(
                cursor,
                module_code="LIMIT_UP_LADDER",
                target_session=target_session,
                row_count=len(records),
                expected_row_count=(
                    len(expected_dir_symbols) if expected_dir_symbols else None
                ),
                completeness_status="COMPLETE",
                calendar_revision=calendar_revision,
                invalidated_reason=None,
            )
            return {
                "status": "NO_CHANGE",
                "universe_complete": True,
                "directory_available": bool(univ_state["directory_verified"]),
                "target_session": target_session.isoformat(),
                "row_count": len(records),
                "contiguous_session_count": len(window_sessions),
                "calendar_revision": calendar_revision,
                "contract_version": LIMIT_UP_LADDER_CONTRACT_VERSION,
            }

        if pl_universe_complete:
            cursor.execute(
                """DELETE FROM stock.source_limit_up_streak_day_facts
                   WHERE target_session = %s AND NOT (source_symbol = ANY(%s::text[]))""",
                (target_session, target_symbols),
            )

        cursor.executemany(
            """INSERT INTO stock.source_limit_up_streak_day_facts (
                   target_session, source_symbol, market, board, research_eligible,
                   source_capture_id, price_coordinate, contract_version,
                   calendar_id, calendar_revision,
                   streak_status, exact_streak, lower_bound_streak,
                   is_first_board, prior_session_status,
                   close_limit_up, touched_limit_up, one_word_limit_up, reason
               ) VALUES (
                   %s, %s, %s, %s, %s,
                   %s, %s, %s,
                   %s, %s,
                   %s, %s, %s,
                   %s, %s,
                   %s, %s, %s, %s
               )
               ON CONFLICT (target_session, source_symbol) DO UPDATE SET
                   market = EXCLUDED.market,
                   board = EXCLUDED.board,
                   research_eligible = EXCLUDED.research_eligible,
                   source_capture_id = EXCLUDED.source_capture_id,
                   price_coordinate = EXCLUDED.price_coordinate,
                   contract_version = EXCLUDED.contract_version,
                   calendar_id = EXCLUDED.calendar_id,
                   calendar_revision = EXCLUDED.calendar_revision,
                   streak_status = EXCLUDED.streak_status,
                   exact_streak = EXCLUDED.exact_streak,
                   lower_bound_streak = EXCLUDED.lower_bound_streak,
                   is_first_board = EXCLUDED.is_first_board,
                   prior_session_status = EXCLUDED.prior_session_status,
                   close_limit_up = EXCLUDED.close_limit_up,
                   touched_limit_up = EXCLUDED.touched_limit_up,
                   one_word_limit_up = EXCLUDED.one_word_limit_up,
                   reason = EXCLUDED.reason""",
            records,
        )
        from stock_a.storage.postgres import completeness_ledger

        completeness_ledger.complete_module_write_in_cursor(
            cursor,
            module_code="LIMIT_UP_LADDER",
            target_session=target_session,
            row_count=len(records),
            expected_row_count=(
                len(expected_dir_symbols) if expected_dir_symbols else None
            ),
            completeness_status="COMPLETE" if pl_universe_complete else "INCOMPLETE",
            calendar_revision=calendar_revision,
            invalidated_reason=(
                None if pl_universe_complete else "LIMIT_UP_UNIVERSE_INCOMPLETE"
            ),
        )
        changed_streaks = [
            symbol
            for symbol in existing.keys() | expected.keys()
            if existing.get(symbol, (None,) * 7)[5:7]
            != expected.get(symbol, (None,) * 7)[5:7]
        ]
        limit_invalidation: dict[str, Any] | None = None
        if changed_streaks and has_applied_migration(config, 126):
            cursor.execute(
                """
                SELECT 1 FROM stock.limit_research_event
                WHERE t0_session = %s AND currently_confirmed
                  AND source_symbol = ANY(%s::text[])
                LIMIT 1
                """,
                (target_session, changed_streaks),
            )
            if cursor.fetchone() is not None:
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    finalize_limit_invalidation_in_cursor,
                )
                from .limit_research import invalidate_limit_day_dependencies

                limit_rep = invalidate_limit_day_dependencies(
                    cursor, session=target_session, cutoff=research_cutoff
                )
                if limit_rep.get("deleted_by_table") or limit_rep.get(
                    "invalidated_days_by_table"
                ):
                    limit_invalidation = finalize_limit_invalidation_in_cursor(
                        cursor,
                        limit_reports=(limit_rep,),
                        cutoff=research_cutoff or target_session,
                        current_job_id=current_job_id,
                        changed_symbols=sorted(
                            {str(sym).strip().upper() for sym in changed_streaks if sym}
                        ),
                        max_unconfirmed_invalidation_days=effective_guard_days,
                        confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                        reason_message="当日连板梯队事实发生变化，涨停专题派生结果已失效。",
                    )

    return {
        "status": "PERSISTED" if pl_universe_complete else "PARTIAL_PERSISTED",
        "universe_complete": pl_universe_complete,
        "directory_available": bool(univ_state["directory_verified"]),
        "missing_directory_symbols_count": len(
            expected_dir_symbols - target_symbol_set
        ),
        "target_session": target_session.isoformat(),
        "row_count": len(records),
        "contiguous_session_count": len(window_sessions),
        "calendar_revision": calendar_revision,
        "contract_version": LIMIT_UP_LADDER_CONTRACT_VERSION,
        "limit_invalidation": limit_invalidation,
    }


def read_market_limit_up_ladder_summary(
    config: Mapping[str, Any],
    *,
    target_session: date,
    source_capture_id: int | None = None,
    calendar_revision: str | None = None,
    research_eligible_only: bool = True,
) -> dict[str, Any]:
    """只读查询目标交易日全市场日线连板梯队汇总。

    按目标日单一有效连板事实读取，并与同日 source_price_limit_day_facts 目标证券集合
    逐一核对完整度；未落库返回 NOT_COMPUTED，残缺返回 INCOMPLETE，完整闭合才返回 AVAILABLE。
    """
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        for module in ("PRICE_LIMITS", "LIMIT_UP_LADDER"):
            state = get_module_session_read_state_in_cursor(
                cursor,
                module_code=module,
                target_session=target_session,
                legacy_readback=True,
            )
            if state["blocked"]:
                return {
                    "status": state["status"],
                    "target_session": target_session.isoformat(),
                    "source_capture_id": source_capture_id,
                    "calendar_revision": calendar_revision,
                    "contract_version": LIMIT_UP_LADDER_CONTRACT_VERSION,
                    "reason": "LIMIT_UP_LADDER_SCOPE_UNAVAILABLE",
                }
        eligible_clause = (
            " AND research_eligible = TRUE" if research_eligible_only else ""
        )
        cursor.execute(
            f"""SELECT source_symbol, streak_status, exact_streak, lower_bound_streak,
                       is_first_board, close_limit_up, touched_limit_up, one_word_limit_up
                FROM stock.source_limit_up_streak_day_facts
                WHERE target_session = %s{eligible_clause}""",
            (target_session,),
        )
        rows = cursor.fetchall()

        cursor.execute(
            f"""SELECT source_symbol
                FROM stock.source_price_limit_day_facts
                WHERE target_session = %s{eligible_clause}""",
            (target_session,),
        )
        expected_symbols = {r[0] for r in cursor.fetchall()}

    if not rows:
        return {
            "status": "NOT_COMPUTED",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "calendar_revision": calendar_revision,
            "contract_version": LIMIT_UP_LADDER_CONTRACT_VERSION,
            "reason": "LIMIT_UP_STREAK_FACTS_NOT_PERSISTED",
        }

    actual_symbols = {r[0] for r in rows}
    if not expected_symbols:
        return {
            "status": "INCOMPLETE",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "calendar_revision": calendar_revision,
            "contract_version": LIMIT_UP_LADDER_CONTRACT_VERSION,
            "expected_symbol_count": 0,
            "actual_symbol_count": len(actual_symbols),
            "missing_symbol_count": 0,
            "extra_symbol_count": len(actual_symbols),
            "reason": "UPSTREAM_PRICE_LIMITS_MISSING",
        }
    if actual_symbols != expected_symbols:
        return {
            "status": "INCOMPLETE",
            "target_session": target_session.isoformat(),
            "source_capture_id": source_capture_id,
            "calendar_revision": calendar_revision,
            "contract_version": LIMIT_UP_LADDER_CONTRACT_VERSION,
            "expected_symbol_count": len(expected_symbols),
            "actual_symbol_count": len(actual_symbols),
            "missing_symbol_count": len(expected_symbols - actual_symbols),
            "extra_symbol_count": len(actual_symbols - expected_symbols),
            "reason": "LIMIT_UP_STREAK_TARGET_SYMBOL_SET_INCOMPLETE",
        }

    items = [
        {
            "streak_status": r[1],
            "exact_streak": r[2],
            "lower_bound_streak": r[3],
            "is_first_board": r[4],
            "close_limit_up": r[5],
            "touched_limit_up": r[6],
            "one_word_limit_up": r[7],
        }
        for r in rows
    ]
    summary = summarize_market_limit_up_ladder(
        target_session=target_session,
        symbol_results=items,
    )
    summary["status"] = "AVAILABLE"
    summary["source_capture_id"] = source_capture_id
    summary["calendar_revision"] = calendar_revision
    summary["research_eligible_only"] = research_eligible_only
    return summary
