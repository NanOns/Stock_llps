"""全市场10项横截面因子正式离线生产链（GAP-02）：共享QFQ基础收益→日期有效总体→批量10因子与10端点落库。"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Any

from stock_a.domain import FieldValue, unknown
from stock_a.research.core import MarketSessionCalendar
from stock_a.research.cross_section import (
    CROSS_SECTION_CONTRACT_VERSION,
    PriceCoordinate,
    ReturnEndpoint,
    calculate_cross_section_batch,
)
from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.storage.postgres.baostock_universe import resolve_date_effective_universe
from stock_a.storage.postgres.cross_section import persist_cross_section_day_facts
from stock_a.storage.postgres.source_raw import _transaction


_RANK_SPECS = (
    ("rps5_current", 5, 0),
    ("rps5_minus1", 5, 1),
    ("rps5_minus3", 5, 3),
    ("rps20_current", 20, 0),
    ("rps20_minus1", 20, 1),
    ("rps20_minus3", 20, 3),
)
_REL_SPECS = (
    ("rel_market_1", 1),
    ("rel_market_3", 3),
    ("rel_market_5", 5),
    ("rel_market_20", 20),
)


def _compute_return_fraction(
    close_end: Decimal | None,
    close_start: Decimal | None,
) -> FieldValue:
    """按 Core 精确有理数公式计算跨日收益 C[end] / C[start] - 1。"""
    if close_end is None or close_start is None:
        return unknown("QFQ_CLOSE_MISSING_OR_UNKNOWN")
    if close_end <= 0 or close_start <= 0:
        return unknown("QFQ_CLOSE_NON_POSITIVE")
    return FieldValue(Fraction(close_end) / Fraction(close_start) - Fraction(1))


def _qfq_coordinate_window_closed(capture_ids: set[int | None]) -> bool:
    """仅认可窗口内均由同一QFQ请求产生的价格；跨捕获不推断换基连续。"""
    return len(capture_ids) == 1 and None not in capture_ids


def persist_source_cross_section_for_session(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int,
    directory_capture_id: int | None = None,
    stock_basic_capture_id: int | None = None,
    shared_input_cache: dict[str, Any] | None = None,
    on_changed_in_tx: Any = None,
) -> dict[str, Any]:
    """基于单一 paired BaoStock QFQ 捕获与日期有效总体，计算并落库目标日全市场10项横截面因子及10端点。"""
    if target_session > research_cutoff:
        raise ValueError("横截面目标会话不得晚于研究截止日")
    calendar_data, _, calendar_revision, calendar_sessions = _load_calendar(
        research_cutoff
    )
    if target_session not in calendar_sessions:
        raise ValueError("横截面目标会话不在官方日历中")
    calendar_id = str(calendar_data["calendar_id"])
    target_idx = calendar_sessions.index(target_session)
    calendar_obj = MarketSessionCalendar(
        calendar_id=calendar_id,
        revision=calendar_revision,
        sessions=tuple(calendar_sessions),
    )

    # 1. 解析目标日及所需历史端点日的日期有效总体（短窗不被长窗缺失阻断）
    needed_universe_offsets = (0, 1, 3, 5, 20)
    needed_price_offsets: set[int] = {0}
    for _, period, offset in _RANK_SPECS:
        needed_price_offsets.add(offset)
        needed_price_offsets.add(offset + period)
    for _, period in _REL_SPECS:
        needed_price_offsets.add(period)

    date_by_offset: dict[int, date] = {}
    for offset in sorted(needed_price_offsets | set(needed_universe_offsets)):
        idx = target_idx - offset
        if idx >= 0:
            date_by_offset[offset] = calendar_sessions[idx]

    def _resolve_universe_cached(
        sess_date: date,
        dir_cap: int | None,
        basic_cap: int | None,
    ) -> dict[str, Any]:
        if shared_input_cache is None:
            return resolve_date_effective_universe(
                config,
                session_date=sess_date,
                directory_capture_id=dir_cap,
                stock_basic_capture_id=basic_cap,
                research_eligible_only=True,
            )
        u_cache = shared_input_cache.setdefault("universe_by_key", {})
        u_key = (sess_date, dir_cap, basic_cap)
        if u_key not in u_cache:
            u_cache[u_key] = resolve_date_effective_universe(
                config,
                session_date=sess_date,
                directory_capture_id=dir_cap,
                stock_basic_capture_id=basic_cap,
                research_eligible_only=True,
            )
        return u_cache[u_key]

    target_universe_info = _resolve_universe_cached(
        target_session, directory_capture_id, stock_basic_capture_id
    )
    if target_universe_info.get("status") != "AVAILABLE":
        raise ValueError(
            f"CROSS_SECTION_TARGET_UNIVERSE_UNAVAILABLE:{target_universe_info.get('reason')}"
        )
    target_members = tuple(sorted(target_universe_info["members"]))
    if not target_members:
        raise ValueError("CROSS_SECTION_TARGET_UNIVERSE_EMPTY")

    universe_capture_id = target_universe_info.get("universe_capture_id")
    pit_status = str(target_universe_info["pit_status"])

    universe_info_by_date: dict[date, dict[str, Any]] = {
        target_session: target_universe_info
    }
    for offset in needed_universe_offsets:
        if offset == 0 or offset not in date_by_offset:
            continue
        ep_date = date_by_offset[offset]
        ep_info = _resolve_universe_cached(
            ep_date, directory_capture_id, stock_basic_capture_id
        )
        if ep_info.get("status") != "AVAILABLE" and directory_capture_id is not None:
            # 跨日增量日更时，历史端点会话（如 t-3）的名录可能归属更早的合法捕获，按该日唯一有效名录回退解析
            ep_info = _resolve_universe_cached(ep_date, None, stock_basic_capture_id)
        if ep_info.get("status") == "AVAILABLE" and ep_info.get("members"):
            universe_info_by_date[ep_date] = ep_info

    # 2. 一次性只读加载所需全部会话的 QFQ 收盘价（共享基础输入，避免重复读库与重复算收益）
    earliest_idx = max(0, target_idx - max(needed_price_offsets))
    price_sessions = list(calendar_sessions[earliest_idx : target_idx + 1])
    all_symbols: set[str] = set()
    for info in universe_info_by_date.values():
        all_symbols.update(info["members"])

    qfq_close_by_session: dict[date, dict[str, Decimal]] = {
        sess: {} for sess in price_sessions
    }
    qfq_capture_by_session: dict[date, dict[str, int]] = {
        sess: {} for sess in price_sessions
    }
    qfq_row_by_session: dict[date, dict[str, dict[str, Any]]] = {
        sess: {} for sess in price_sessions
    }
    session_status_by_session: dict[date, dict[str, str]] = {
        sess: {} for sess in price_sessions
    }
    raw_tradestatus_by_session: dict[date, dict[str, str]] = {
        sess: {} for sess in price_sessions
    }
    directory_status_by_session: dict[date, dict[str, str]] = {
        sess: {} for sess in price_sessions
    }

    def _ingest_raw_row(row_tuple: tuple[Any, ...]) -> None:
        (
            sess,
            sym,
            qfq_capture_id,
            qfq_close,
            qfq_status,
            qfq_quality,
            raw_ts_val,
            raw_ts_qual,
            raw_close,
            raw_close_qual,
            raw_preclose,
            raw_preclose_qual,
            qfq_preclose,
            qfq_preclose_qual,
        ) = row_tuple
        symbol = str(sym)
        if symbol not in all_symbols:
            return
        # QFQ值来自逐坐标来源请求。捕获不同本身不证明换基，也不证明连续；
        # 下方仅允许同捕获或经无除权/复权因子精确不变式证明同基准的完整窗口参加跨日收益/RPS。
        # capture id只用于阻断未经证明的拼接，不作为结果事实的业务键。
        if qfq_capture_id is not None:
            qfq_capture_by_session[sess][symbol] = int(qfq_capture_id)
        qfq_row_by_session[sess][symbol] = {
            "qfq_source_capture_id": int(qfq_capture_id)
            if qfq_capture_id is not None
            else None,
            "raw_close": raw_close,
            "raw_close_quality": raw_close_qual,
            "qfq_close": qfq_close,
            "qfq_close_quality": qfq_quality,
            "raw_preclose": raw_preclose,
            "raw_preclose_quality": raw_preclose_qual,
            "qfq_preclose": qfq_preclose,
            "qfq_preclose_quality": qfq_preclose_qual,
        }
        # C02/R04：严格区分 ACTUAL / CONFIRMED_SUSPENSION / UNKNOWN，保留 RAW tradestatus 证据供冲突检测
        if raw_ts_qual == "OBSERVED" and raw_ts_val == "0":
            raw_tradestatus_by_session[sess][symbol] = "SUSPENDED"
            session_status_by_session[sess][symbol] = "CONFIRMED_SUSPENSION"
            return
        if raw_ts_qual == "OBSERVED" and raw_ts_val == "1":
            raw_tradestatus_by_session[sess][symbol] = "TRADING"
            if (
                qfq_status == "TARGET_PRESENT"
                and qfq_quality == "OBSERVED"
                and qfq_close is not None
                and Decimal(qfq_close) > 0
            ):
                qfq_close_by_session[sess][symbol] = Decimal(qfq_close)
                session_status_by_session[sess][symbol] = "ACTUAL"
            else:
                session_status_by_session[sess][symbol] = "UNKNOWN"
        else:
            # 含 TARGET_MISSING 占位或 raw_tradestatus 未知：暂标 UNKNOWN，允许后续用同会话名录确证停牌补充
            session_status_by_session[sess][symbol] = "UNKNOWN"

    if shared_input_cache is not None:
        raw_cache: dict[date, list[tuple[Any, ...]]] = shared_input_cache.setdefault(
            "raw_rows_by_session", {}
        )
        dir_cache: dict[date, dict[str, str]] = shared_input_cache.setdefault(
            "dir_status_by_session", {}
        )
        loaded_syms_cache: dict[date, set[str]] = shared_input_cache.setdefault(
            "loaded_symbols_by_session", {}
        )
        missing_full_sessions = [
            sess for sess in price_sessions if sess not in loaded_syms_cache
        ]
        partial_missing_by_sess: dict[date, list[str]] = {}
        for sess in price_sessions:
            if sess in loaded_syms_cache:
                delta = all_symbols - loaded_syms_cache[sess]
                if delta:
                    partial_missing_by_sess[sess] = sorted(delta)
        if missing_full_sessions or partial_missing_by_sess:
            sorted_all_syms = sorted(all_symbols)
            with _transaction(config, write=False, statement_timeout_ms=30000) as (
                _,
                cursor,
                _,
            ):
                if missing_full_sessions:
                    for sess in missing_full_sessions:
                        raw_cache.setdefault(sess, [])
                        dir_cache.setdefault(sess, {})
                        loaded_syms_cache[sess] = set(all_symbols)
                    cursor.execute(
                        """SELECT session_date, source_symbol, qfq_source_capture_id,
                                  qfq_close, qfq_bar_status, qfq_close_quality,
                                  raw_tradestatus_value, raw_tradestatus_quality,
                                  raw_close, raw_close_quality,
                                  raw_preclose, raw_preclose_quality,
                                  qfq_preclose, qfq_preclose_quality
                           FROM stock.source_raw_daily
                           WHERE session_date = ANY(%s)
                             AND source_symbol = ANY(%s)""",
                        (missing_full_sessions, sorted_all_syms),
                    )
                    for row_tuple in cursor.fetchall():
                        raw_cache[row_tuple[0]].append(row_tuple)
                    cursor.execute(
                        """SELECT DISTINCT ON (session_date, source_symbol)
                                  session_date, source_symbol, trade_status
                           FROM stock.source_baostock_session_directory
                           WHERE session_date = ANY(%s)
                             AND source_symbol = ANY(%s)
                           ORDER BY session_date, source_symbol, source_capture_id DESC""",
                        (missing_full_sessions, sorted_all_syms),
                    )
                    for sess, sym, dir_ts in cursor.fetchall():
                        dir_cache[sess][str(sym)] = str(dir_ts)
                for sess, delta_syms in partial_missing_by_sess.items():
                    loaded_syms_cache[sess].update(delta_syms)
                    cursor.execute(
                        """SELECT session_date, source_symbol, qfq_source_capture_id,
                                  qfq_close, qfq_bar_status, qfq_close_quality,
                                  raw_tradestatus_value, raw_tradestatus_quality,
                                  raw_close, raw_close_quality,
                                  raw_preclose, raw_preclose_quality,
                                  qfq_preclose, qfq_preclose_quality
                           FROM stock.source_raw_daily
                           WHERE session_date = %s
                             AND source_symbol = ANY(%s)""",
                        (sess, delta_syms),
                    )
                    for row_tuple in cursor.fetchall():
                        raw_cache[sess].append(row_tuple)
                    cursor.execute(
                        """SELECT DISTINCT ON (session_date, source_symbol)
                                  session_date, source_symbol, trade_status
                           FROM stock.source_baostock_session_directory
                           WHERE session_date = %s
                             AND source_symbol = ANY(%s)
                           ORDER BY session_date, source_symbol, source_capture_id DESC""",
                        (sess, delta_syms),
                    )
                    for _s, sym, dir_ts in cursor.fetchall():
                        dir_cache[sess][str(sym)] = str(dir_ts)
        for sess in price_sessions:
            for row_tuple in raw_cache.get(sess, ()):
                _ingest_raw_row(row_tuple)
            sess_dir = dir_cache.get(sess, {})
            for sym in all_symbols:
                dir_ts = sess_dir.get(sym)
                if dir_ts is not None:
                    directory_status_by_session[sess][sym] = dir_ts
    else:
        with _transaction(config, write=False, statement_timeout_ms=30000) as (
            _,
            cursor,
            _,
        ):
            cursor.execute(
                """SELECT session_date, source_symbol, qfq_source_capture_id,
                          qfq_close, qfq_bar_status, qfq_close_quality,
                          raw_tradestatus_value, raw_tradestatus_quality,
                          raw_close, raw_close_quality,
                          raw_preclose, raw_preclose_quality,
                          qfq_preclose, qfq_preclose_quality
                   FROM stock.source_raw_daily
                   WHERE session_date = ANY(%s)
                     AND source_symbol = ANY(%s)""",
                (price_sessions, sorted(all_symbols)),
            )
            for row_tuple in cursor.fetchall():
                _ingest_raw_row(row_tuple)

            # R04：一次性加载整个窗口全部官方会话的逐日名录交易状态（覆盖 T-2 等非五端点内部会话）
            cursor.execute(
                """SELECT DISTINCT ON (session_date, source_symbol)
                          session_date, source_symbol, trade_status
                   FROM stock.source_baostock_session_directory
                   WHERE session_date = ANY(%s) AND source_symbol = ANY(%s)
                   ORDER BY session_date, source_symbol, source_capture_id DESC""",
                (price_sessions, sorted(all_symbols)),
            )
            for sess, sym, dir_ts in cursor.fetchall():
                directory_status_by_session[sess][str(sym)] = str(dir_ts)

    # 同时合并端点已解析名录（兼容未入库的 Mock/单测场景）
    for u_date, u_info in universe_info_by_date.items():
        if u_date not in directory_status_by_session:
            continue
        ts_map = u_info.get("trade_status_by_symbol") or {}
        for sym, ts in ts_map.items():
            directory_status_by_session[u_date].setdefault(str(sym), str(ts))

    # R04：结合 RAW tradestatus 与逐日名录 trade_status，处理内部停牌补充与冲突降级 UNKNOWN
    trade_status_conflicts: list[dict[str, str]] = []
    for sess in price_sessions:
        dir_map = directory_status_by_session[sess]
        raw_ts_map = raw_tradestatus_by_session[sess]
        day_status = session_status_by_session[sess]
        for sym, dir_ts in dir_map.items():
            raw_ts = raw_ts_map.get(sym)
            if raw_ts is not None:
                if (raw_ts == "TRADING" and dir_ts == "SUSPENDED") or (
                    raw_ts == "SUSPENDED" and dir_ts == "TRADING"
                ):
                    # RAW 与名录明确冲突：不得任选方便状态，强制降级 UNKNOWN 并移除价格
                    day_status[sym] = "UNKNOWN"
                    qfq_close_by_session[sess].pop(sym, None)
                    trade_status_conflicts.append(
                        {
                            "session_date": sess.isoformat(),
                            "source_symbol": sym,
                            "raw_tradestatus": raw_ts,
                            "directory_trade_status": dir_ts,
                        }
                    )
                continue
            # RAW 缺行或仅存在 TARGET_MISSING 占位（无 OBSERVED tradestatus）：
            # 若名录明确 SUSPENDED，按合同认定为 CONFIRMED_SUSPENSION
            if dir_ts == "SUSPENDED":
                day_status[sym] = "CONFIRMED_SUSPENSION"

    # 3. 构造共同目标坐标身份与各 ReturnEndpoint（每个端点只算一次）
    target_coordinates: dict[str, PriceCoordinate] = {
        sym: PriceCoordinate(
            entity_id=sym,
            target_date=target_session,
            coordinate_id=(
                f"FORWARD_ADJUSTED:BAOSTOCK_SOURCE_CAPTURE:{qfq_capture_by_session[target_session][sym]}:{sym}"
                if sym in qfq_capture_by_session[target_session]
                else f"FORWARD_ADJUSTED:BAOSTOCK_COORDINATE_UNKNOWN:{sym}"
            ),
            revision=(
                f"BAOSTOCK_QFQ_CAPTURE:{qfq_capture_by_session[target_session][sym]}"
                if sym in qfq_capture_by_session[target_session]
                else "BAOSTOCK_QFQ_COORDINATE_UNKNOWN"
            ),
        )
        for sym in sorted(all_symbols)
    }

    def _build_endpoint(
        *,
        ep_offset: int,
        period: int,
        relative: bool,
    ) -> ReturnEndpoint | None:
        start_offset = ep_offset + period
        if ep_offset not in date_by_offset or start_offset not in date_by_offset:
            return None
        ep_date = date_by_offset[ep_offset]
        start_date = date_by_offset[start_offset]
        u_date = start_date if relative else ep_date
        u_info = universe_info_by_date.get(u_date)
        if u_info is None:
            return None
        members = tuple(sorted(u_info["members"]))
        if not members:
            return None
        ep_close_map = qfq_close_by_session.get(ep_date, {})
        start_close_map = qfq_close_by_session.get(start_date, {})
        start_idx = calendar_sessions.index(start_date)
        ep_idx = calendar_sessions.index(ep_date)
        window_days = calendar_sessions[start_idx : ep_idx + 1]

        returns_map: dict[str, FieldValue] = {}
        win_statuses: dict[str, tuple[str, ...]] = {}
        coords_map: dict[str, PriceCoordinate] = {}
        for sym in members:
            statuses = tuple(
                session_status_by_session.get(d, {}).get(sym, "UNKNOWN")
                for d in window_days
            )
            win_statuses[sym] = statuses
            from stock_a.research.d0_price_facts import (
                qfq_pair_economically_comparable,
            )

            symbol_capture_ids = {
                qfq_capture_by_session.get(day, {}).get(sym)
                for day in window_days
                if session_status_by_session.get(day, {}).get(sym) == "ACTUAL"
            }
            # 来源捕获按证券溯源；证券间捕获不同不影响本证券的窗口。
            # 若本证券窗口跨捕获，须逐相邻实际交易日满足无除权且复权因子精确相等不变式。
            window_coordinate_closed = _qfq_coordinate_window_closed(symbol_capture_ids)
            if (
                not window_coordinate_closed
                and symbol_capture_ids
                and None not in symbol_capture_ids
            ):
                actual_rows = [
                    qfq_row_by_session.get(day, {}).get(sym)
                    for day in window_days
                    if session_status_by_session.get(day, {}).get(sym) == "ACTUAL"
                ]
                if len(actual_rows) >= 2 and all(r is not None for r in actual_rows):
                    window_coordinate_closed = all(
                        qfq_pair_economically_comparable(
                            actual_rows[i], actual_rows[i + 1]
                        )
                        for i in range(len(actual_rows) - 1)
                    )
            # C01：先校验逐日窗口状态（两端必须 ACTUAL，内部仅允许 ACTUAL/CONFIRMED_SUSPENSION），
            # 缺口局部降级为 UNKNOWN，绝不向纯核传入非法已知收益导致整批失败
            endpoints_actual = (
                len(statuses) >= 2
                and statuses[0] == "ACTUAL"
                and statuses[-1] == "ACTUAL"
            )
            interior_valid = all(
                s in {"ACTUAL", "CONFIRMED_SUSPENSION"} for s in statuses[1:-1]
            )
            if endpoints_actual and interior_valid and window_coordinate_closed:
                returns_map[sym] = _compute_return_fraction(
                    ep_close_map.get(sym), start_close_map.get(sym)
                )
            elif not endpoints_actual:
                returns_map[sym] = unknown("CROSS_ENDPOINT_NOT_ACTUAL")
            elif not window_coordinate_closed:
                returns_map[sym] = unknown("QFQ_CROSS_CAPTURE_CONTINUITY_UNPROVEN")
            else:
                returns_map[sym] = unknown("CROSS_INTERIOR_SESSION_UNKNOWN")
            coords_map[sym] = target_coordinates[sym]
        return ReturnEndpoint(
            endpoint_date=ep_date,
            return_period=period,
            return_start_date=start_date,
            universe_date=u_date,
            universe_id=f"BAOSTOCK_DATE_EFFECTIVE:{u_date.isoformat()}",
            universe_revision=f"BAOSTOCK_DATE_EFFECTIVE:{u_date.isoformat()}",
            producer_version=CROSS_SECTION_CONTRACT_VERSION,
            universe_members=members,
            returns=returns_map,
            coordinates=coords_map,
            window_statuses=win_statuses,
        )

    rank_endpoints: dict[str, ReturnEndpoint | None] = {
        key: _build_endpoint(ep_offset=offset, period=period, relative=False)
        for key, period, offset in _RANK_SPECS
    }
    relative_endpoints: dict[str, ReturnEndpoint | None] = {
        key: _build_endpoint(ep_offset=0, period=period, relative=True)
        for key, period in _REL_SPECS
    }

    # 4. 批量计算全市场10项横截面因子与10端点元数据，并单事务落库 PG
    batch_result = calculate_cross_section_batch(
        target_date=target_session,
        calendar=calendar_obj,
        target_universe_members=target_members,
        target_coordinates=target_coordinates,
        rank_endpoints=rank_endpoints,
        relative_endpoints=relative_endpoints,
    )
    persist_report = persist_cross_section_day_facts(
        config,
        batch_result=batch_result,
        expected_source_symbols=tuple(target_members),
        # 目标日横截面可能由多个证券/日期捕获组合而成，不伪造一个整体捕获键。
        price_capture_id=None,
        universe_capture_id=universe_capture_id,
        calendar_id=calendar_id,
        calendar_revision=calendar_revision,
        pit_status=pit_status,
        on_changed_in_tx=on_changed_in_tx,
    )
    return {
        "status": persist_report["status"],
        "target_session": target_session.isoformat(),
        "row_count": persist_report["row_count"],
        "endpoint_count": persist_report["endpoint_count"],
        "universe_capture_id": universe_capture_id,
        "calendar_revision": calendar_revision,
        "contract_version": CROSS_SECTION_CONTRACT_VERSION,
        "universe_quality_summary": {
            "member_count": len(target_members),
            "quarantined_symbol_count": len(
                target_universe_info.get("quarantined_symbols", ())
            ),
            "quarantined_symbols": tuple(
                target_universe_info.get("quarantined_symbols", ())
            ),
            "partial_unknown_symbol_count": len(
                target_universe_info.get("partial_unknown_symbols", ())
            ),
            "missing_basic_symbol_count": len(
                target_universe_info.get("missing_basic_symbols", ())
            ),
            "excluded_by_date_bounds": int(
                target_universe_info.get("excluded_by_date_bounds", 0)
            ),
            "trade_status_conflict_count": len(trade_status_conflicts),
            "trade_status_conflicts": tuple(trade_status_conflicts),
        },
    }
