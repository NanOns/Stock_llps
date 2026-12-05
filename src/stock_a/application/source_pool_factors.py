"""只读组装完整来源池的非PIT横截面价格事实。"""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping, Sequence

from stock_a.application.research_window import resolve_pg_history_window
from stock_a.domain import FieldValue, unknown
from stock_a.research.core import (
    CoreObservation,
    MarketSessionCalendar,
    calculate_core_return,
)
from stock_a.research.cross_section import (
    PriceCoordinate,
    ReturnEndpoint,
    rank_return_endpoint,
)
from stock_a.research.entry import _load_calendar
from stock_a.research.entry_history.history_preview import _resolve_qfq_coordinates
from stock_a.storage.postgres.baostock_price_facts import (
    read_baostock_price_history_batch,
    read_baostock_price_page,
)


def _resolve_qfq_row_capture_id(row: Mapping[str, Any] | None) -> int | None:
    """提取并校验单行真实QFQ来源捕获ID，禁止身份错配或非法值。"""
    if not isinstance(row, Mapping):
        return None
    if "qfq_source_capture_id" in row:
        qfq_capture_id = row.get("qfq_source_capture_id")
        if qfq_capture_id is not None and (
            type(qfq_capture_id) is not int or qfq_capture_id <= 0
        ):
            raise ValueError("RPS历史行qfq_source_capture_id无效")
        if "source_capture_id" in row:
            row_capture_id = row.get("source_capture_id")
            if row_capture_id is not None and row_capture_id != qfq_capture_id:
                raise ValueError(
                    "RPS历史行source_capture_id与qfq_source_capture_id错配"
                )
        return qfq_capture_id
    row_capture_id = row.get("source_capture_id")
    if row_capture_id is not None and (
        type(row_capture_id) is not int or row_capture_id <= 0
    ):
        raise ValueError("RPS历史行source_capture_id无效")
    return row_capture_id


def read_source_pool_rps(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    source_capture_id: int,
    page_size: int = 5000,
    prefetched_histories: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    prefetched_history_sessions: frozenset[date] = frozenset(),
) -> dict[str, Any]:
    """按唯一有效QFQ业务事实与逐股坐标可比性读取两个完整横截面端点。"""
    if (
        type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(page_size) is not int
        or not 1 <= page_size <= 5000
    ):
        raise ValueError("RPS目标、截止、paired capture或分页上限无效")
    from stock_a.research.entry_history.support import (
        _core_observation_from_pg_price_row,
    )

    _, sessions, revision = resolve_pg_history_window(target_session.isoformat(), 24)
    calendar_data, _, _, _ = _load_calendar(target_session)
    calendar = MarketSessionCalendar(calendar_data["calendar_id"], revision, sessions)
    endpoint_members: dict[int, tuple[str, ...]] = {}
    target_page_capture_by_symbol: dict[str, int | None] = {}
    for offset in (0, 3):
        endpoint = sessions[-1 - offset]
        if offset == 3:
            from stock_a.storage.postgres.baostock_universe import (
                resolve_date_effective_universe,
            )

            endpoint_universe = resolve_date_effective_universe(
                config,
                session_date=endpoint,
                research_eligible_only=True,
            )
            historical_symbols = tuple(
                sorted(set(endpoint_universe.get("members", ())))
            )
            if (
                endpoint_universe.get("status") != "AVAILABLE"
                or not historical_symbols
                or len(historical_symbols) != endpoint_universe.get("member_count")
            ):
                raise ValueError(
                    "RPS历史端点没有唯一完整的日期有效MAIN_BOARD/GEM/STAR_BOARD证券总体"
                )
            endpoint_members[offset] = historical_symbols
            continue
        symbols: list[str] = []
        page_offset = 0
        total = None
        raw_seen = 0
        while True:
            page = read_baostock_price_page(
                config,
                target_session=endpoint,
                cutoff=research_cutoff,
                source_capture_id=None,
                price_coordinate="FORWARD_ADJUSTED",
                offset=page_offset,
                limit=page_size,
                market="ALL",
                board="ALL",
                allow_full_pool_page=True,
            )
            if (
                page.get("version_status") != "CLOSED"
                or page.get("partition_closed") is not True
            ):
                raise ValueError(
                    "RPS端点QFQ分区或证券总体未闭合："
                    f"endpoint={endpoint.isoformat()} offset={offset} "
                    f"status={page.get('status')!r} "
                    f"version_status={page.get('version_status')!r} "
                    f"partition_closed={page.get('partition_closed')!r} "
                    f"total={page.get('total_count')!r}"
                )
            if total is None:
                total = int(page["total_count"])
            elif int(page["total_count"]) != total:
                raise ValueError("RPS端点分页期间分母发生变化")
            from stock_a.sources.baostock.identity import eligible_research_board

            page_rows = page.get("rows", ())
            raw_seen += len(page_rows)
            for row in page_rows:
                if (
                    isinstance(row, Mapping)
                    and eligible_research_board(row.get("source_symbol")) is not None
                ):
                    symbol = str(row["source_symbol"])
                    row_qfq_cap = _resolve_qfq_row_capture_id(row)
                    if (
                        row.get("qfq_bar_status") == "TARGET_PRESENT"
                        and row_qfq_cap is None
                    ):
                        raise ValueError("RPS目标日QFQ行缺少有效捕获身份")
                    symbols.append(symbol)
                    target_page_capture_by_symbol[symbol] = row_qfq_cap
            next_offset = page.get("next_offset")
            if next_offset is None:
                break
            page_offset = int(next_offset)
        if (
            total is None
            or raw_seen != total
            or not symbols
            or len(set(symbols)) != len(symbols)
        ):
            raise ValueError("RPS端点代码总体与分页分母不闭合")
        endpoint_members[offset] = tuple(sorted(symbols))

    all_symbols = tuple(sorted(set(endpoint_members[0]) | set(endpoint_members[3])))
    history_rows: dict[tuple[str, date], Mapping[str, Any]] = {}
    session_set = set(sessions)
    used_prefetch = False
    if (
        prefetched_histories is not None
        and session_set <= prefetched_history_sessions
        and all(sym in prefetched_histories for sym in all_symbols)
    ):
        temp_rows: dict[tuple[str, date], Mapping[str, Any]] = {}
        ok_pre = True
        for sym in all_symbols:
            for row in prefetched_histories[sym]:
                session_day = row.get("session_date")
                if session_day not in session_set:
                    continue
                key = (sym, session_day)
                if key in temp_rows:
                    ok_pre = False
                    break
                row_qfq_cap = _resolve_qfq_row_capture_id(row)
                if (
                    row.get("qfq_bar_status") == "TARGET_PRESENT"
                    and row_qfq_cap is None
                ):
                    ok_pre = False
                    break
                if (
                    session_day == target_session
                    and sym in target_page_capture_by_symbol
                    and target_page_capture_by_symbol[sym] is not None
                    and row_qfq_cap != target_page_capture_by_symbol[sym]
                ):
                    ok_pre = False
                    break
                temp_rows[key] = row
            if not ok_pre:
                break
        if ok_pre and all(
            (sym, target_session) in temp_rows for sym in endpoint_members[0]
        ):
            history_rows = temp_rows
            used_prefetch = True
    if not used_prefetch:
        from stock_a.storage.postgres.baostock_price_facts import (
            read_baostock_price_history_bulk,
        )

        bulk = read_baostock_price_history_bulk(
            config,
            source_symbols=all_symbols,
            sessions=sessions,
            price_coordinate="FORWARD_ADJUSTED",
            cutoff=research_cutoff,
            chunk_size=min(500, len(all_symbols)),
            slim_qfq=True,
        )
        if bulk.get("price_coordinate") != "FORWARD_ADJUSTED" or bulk.get(
            "target_sessions"
        ) != [item.isoformat() for item in sessions]:
            raise ValueError("RPS历史批次响应与QFQ capture窗口不一致")
        if bulk.get("status") != "AVAILABLE" or any(
            not isinstance(item, Mapping) or item.get("coverage_status") != "COMPLETE"
            for item in bulk.get("coverage", ())
        ):
            raise ValueError("RPS QFQ历史会话覆盖未完整闭合")
        for sym, rows in bulk["rows_by_symbol"].items():
            for row in rows:
                if not isinstance(row, Mapping):
                    raise ValueError("RPS历史行不是字段映射")
                symbol = str(row["source_symbol"])
                session_day = row["session_date"]
                key = (symbol, session_day)
                if key in history_rows:
                    raise ValueError("RPS历史行重复")
                row_qfq_cap = _resolve_qfq_row_capture_id(row)
                if (
                    row.get("qfq_bar_status") == "TARGET_PRESENT"
                    and row_qfq_cap is None
                ):
                    raise ValueError("RPS历史行缺少有效QFQ捕获身份")
                if (
                    session_day == target_session
                    and symbol in target_page_capture_by_symbol
                    and target_page_capture_by_symbol[symbol] is not None
                    and row_qfq_cap != target_page_capture_by_symbol[symbol]
                ):
                    raise ValueError("RPS目标日历史行与分页捕获身份不一致")
                history_rows[key] = row
        if len(history_rows) != int(bulk.get("total_rows", -1)):
            raise ValueError("RPS历史行数与PG分页分母不一致")

    coords_by_symbol: dict[str, dict[date, str]] = {}
    for symbol in all_symbols:
        symbol_rows = {
            day: history_rows[(symbol, day)]
            for day in sessions
            if (symbol, day) in history_rows
        }
        coords_by_symbol[symbol] = _resolve_qfq_coordinates(
            symbol, sessions, symbol_rows
        )

    ranked: dict[str, dict[str, FieldValue]] = {}
    counts: dict[str, dict[str, Any]] = {}
    for offset in (0, 3):
        end = sessions[-1 - offset]
        endpoint_window = sessions[: len(sessions) - offset][-21:]
        members = endpoint_members[offset]
        endpoint_calendar = MarketSessionCalendar(
            calendar.calendar_id, calendar.revision, endpoint_window
        )
        histories: dict[str, tuple[CoreObservation, ...]] = {}
        window_statuses: dict[str, tuple[str, ...]] = {}
        endpoint_coordinates: dict[str, PriceCoordinate] = {}
        for symbol in members:
            symbol_coords = coords_by_symbol[symbol]
            endpoint_cap = _resolve_qfq_row_capture_id(history_rows.get((symbol, end)))
            if endpoint_cap is None:
                for day in reversed(endpoint_window):
                    cap = _resolve_qfq_row_capture_id(history_rows.get((symbol, day)))
                    if cap is not None:
                        endpoint_cap = cap
                        break
            endpoint_coordinates[symbol] = PriceCoordinate(
                symbol,
                target_session,
                symbol_coords[end],
                str(endpoint_cap) if endpoint_cap is not None else "UNKNOWN",
            )
            observations = tuple(
                _core_observation_from_pg_price_row(
                    row,
                    session=day,
                    source_capture_id=(
                        _resolve_qfq_row_capture_id(row) if row is not None else None
                    ),
                    price_coordinate="FORWARD_ADJUSTED",
                    coordinate_id=symbol_coords[day],
                )
                for day in endpoint_window
                for row in (history_rows.get((symbol, day)),)
            )
            histories[symbol] = observations
            window_statuses[symbol] = tuple(
                observation.state for observation in observations
            )

        for period in (5, 20):
            period_returns = {
                symbol: calculate_core_return(
                    histories[symbol],
                    periods=period,
                    official_calendar=endpoint_calendar,
                )
                for symbol in members
            }
            key = f"rps{period}_{offset}"
            period_statuses = {
                symbol: window_statuses[symbol][-(period + 1) :] for symbol in members
            }
            endpoint = ReturnEndpoint(
                endpoint_date=end,
                return_period=period,
                return_start_date=endpoint_window[-1 - period],
                universe_date=end,
                universe_id="BAOSTOCK_SOURCE_POOL_NON_PIT",
                universe_revision=str(source_capture_id),
                producer_version="CORE_QFQ_SOURCE_RPS_R2",
                universe_members=members,
                returns=period_returns,
                coordinates=endpoint_coordinates,
                window_statuses=period_statuses,
            )
            ranked[key] = rank_return_endpoint(
                endpoint,
                target_date=target_session,
                calendar=calendar,
                target_coordinates=endpoint_coordinates,
            )
            known = sum(
                value.quality == "OBSERVED" for value in period_returns.values()
            )
            counts[key] = {
                "total": len(members),
                "known": known,
                "unknown": len(members) - known,
                "session": end.isoformat(),
            }

    prior_end = sessions[-4]
    facts: dict[str, dict[str, FieldValue]] = {}
    for symbol in endpoint_members[0]:
        fact: dict[str, FieldValue] = {}
        shared_endpoint_coordinate = (
            coords_by_symbol[symbol][prior_end]
            == coords_by_symbol[symbol][target_session]
        )
        for period in (5, 20):
            current = ranked[f"rps{period}_0"][symbol]
            previous = ranked[f"rps{period}_3"].get(
                symbol, unknown("PRIOR_SOURCE_POOL_MEMBER_MISSING")
            )
            if current.quality == previous.quality == "OBSERVED":
                delta = (
                    FieldValue(current.value - previous.value)
                    if shared_endpoint_coordinate
                    else unknown("HISTORICAL_ENDPOINT_COORDINATE_MISMATCH")
                )
            else:
                delta = unknown(current.reason or previous.reason or "RPS_UNKNOWN")
            fact[f"rps{period}"] = current
            fact[f"rps{period}_delta3_pp"] = delta
        facts[symbol] = fact
    return {
        "target_session": target_session,
        "research_cutoff": research_cutoff,
        "source_capture_id": source_capture_id,
        "scope": "SOURCE_POOL_NON_PIT_EXPLORATORY",
        "coordinate": "FORWARD_ADJUSTED",
        "price_coordinate": "FORWARD_ADJUSTED",
        "time_role": "NON_PIT_RETROSPECTIVE",
        "corporate_action_continuity": "NON_PIT_RETROSPECTIVE",
        "formal_research_universe": "UNKNOWN",
        "calendar_revision": revision,
        "endpoint_counts": counts,
        "facts": facts,
    }
