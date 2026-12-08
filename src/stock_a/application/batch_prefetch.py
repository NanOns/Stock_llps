"""多日研究阶段共享的 QFQ 历史并集一次性预读辅助模块。"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date
import logging
from typing import Any, Mapping, Sequence

from stock_a.storage.postgres.baostock_price_facts import (
    read_baostock_price_history_bulk,
)

_LOGGER = logging.getLogger(__name__)


class VerifiedPrefetchedHistoryMap(dict):
    """经 read_baostock_price_history_bulk 逐 chunk 核验完整覆盖的 QFQ 预读映射。

    保留独立的 cutoff、sessions、symbols 与逐日 coverage_by_session 覆盖证明，
    供下游切片投影核验，严禁下游用切片后返回行数自证预期覆盖。
    """

    __slots__ = (
        "cutoff",
        "sessions",
        "symbols",
        "coverage_by_session",
        "expected_symbols_by_session",
        "completed_symbols_by_session",
    )

    def __init__(
        self,
        data: Mapping[str, list[dict[str, Any]]],
        *,
        cutoff: date,
        sessions: frozenset[date],
        symbols: frozenset[str],
        coverage_by_session: Mapping[str, Mapping[str, Any]],
        expected_symbols_by_session: Mapping[str, frozenset[str]] | None = None,
        completed_symbols_by_session: Mapping[str, frozenset[str]] | None = None,
    ) -> None:
        super().__init__(data)
        self.cutoff = cutoff
        self.sessions = sessions
        self.symbols = symbols
        self.coverage_by_session = {
            str(k): dict(v) for k, v in coverage_by_session.items()
        }
        self.expected_symbols_by_session: dict[str, frozenset[str]] | None = (
            {str(k): frozenset(v) for k, v in expected_symbols_by_session.items()}
            if expected_symbols_by_session is not None
            else None
        )
        self.completed_symbols_by_session: dict[str, frozenset[str]] | None = (
            {str(k): frozenset(v) for k, v in completed_symbols_by_session.items()}
            if completed_symbols_by_session is not None
            else None
        )


def is_verified_prefetch_covering(
    prefetched_histories: Any,
    prefetched_history_sessions: frozenset[date] | None,
    *,
    symbols: Sequence[str],
    sessions: Sequence[date],
    research_cutoff: date,
) -> bool:
    """严格核验预读历史是否独立覆盖目标证券、目标会话及相同研究截止日。"""
    if not isinstance(prefetched_histories, VerifiedPrefetchedHistoryMap):
        return False
    if prefetched_histories.cutoff != research_cutoff:
        return False
    req_sessions = set(sessions)
    if (
        prefetched_history_sessions is not None
        and not req_sessions.issubset(prefetched_history_sessions)
    ) or not req_sessions.issubset(prefetched_histories.sessions):
        return False
    req_symbols = set(symbols)
    if not req_symbols.issubset(prefetched_histories.symbols):
        return False
    cov_map = prefetched_histories.coverage_by_session
    exp_sym_map = prefetched_histories.expected_symbols_by_session
    comp_sym_map = prefetched_histories.completed_symbols_by_session
    for day in req_sessions:
        day_iso = day.isoformat()
        cov = cov_map.get(day_iso)
        if not isinstance(cov, Mapping):
            return False
        if not bool(cov.get("coverage_complete")):
            return False
        exp_cnt = int(cov.get("expected_row_count", 0))
        comp_cnt = int(cov.get("completed_request_count", 0))
        if exp_cnt <= 0 or comp_cnt < exp_cnt:
            return False
        if exp_sym_map is not None and comp_sym_map is not None:
            day_exp = exp_sym_map.get(day_iso)
            day_comp = comp_sym_map.get(day_iso)
            if day_exp is None or day_comp is None:
                return False
            if len(day_exp) != exp_cnt or len(day_comp) != comp_cnt:
                return False
    return True


def prefetch_qfq_history_union(
    config: Mapping[str, Any],
    *,
    source_symbols: Sequence[str],
    sessions: Sequence[date],
    cutoff: date,
    slim_qfq: bool = False,
    chunk_size: int = 250,
    max_workers: int = 2,
    stage_label: str = "BATCH_PREFETCH",
) -> dict[str, Any] | None:
    """一次性批量预读多日并集 QFQ 历史并严格核验完整覆盖；任何缺口或异常均安全返回 None 退回逐日读取。"""
    unique_symbols = tuple(sorted({str(s) for s in source_symbols if s}))
    unique_sessions = tuple(sorted({d for d in sessions if isinstance(d, date)}))
    if not unique_symbols or not unique_sessions:
        return None
    session_keys = [day.isoformat() for day in unique_sessions]
    session_key_set = set(session_keys)
    chunks = [
        unique_symbols[i : i + chunk_size]
        for i in range(0, len(unique_symbols), chunk_size)
    ]

    def _fetch_chunk(
        sym_chunk: tuple[str, ...],
    ) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]] | None:
        resp = read_baostock_price_history_bulk(
            config,
            source_symbols=sym_chunk,
            sessions=unique_sessions,
            price_coordinate="FORWARD_ADJUSTED",
            cutoff=cutoff,
            chunk_size=len(sym_chunk),
            slim_qfq=slim_qfq,
        )
        coverage = resp.get("coverage", ())
        if (
            resp.get("status") != "AVAILABLE"
            or resp.get("price_coordinate") != "FORWARD_ADJUSTED"
            or resp.get("target_sessions") != session_keys
            or len(coverage) != len(session_keys)
            or {item.get("session_date") for item in coverage} != session_key_set
            or any(item.get("coverage_status") != "COMPLETE" for item in coverage)
            or resp.get("rows_by_symbol", {}).keys() != set(sym_chunk)
        ):
            return None
        return resp["rows_by_symbol"], list(coverage)

    sym_intern = {s: s for s in unique_symbols}
    merged_rows: dict[str, list[dict[str, Any]]] = {}
    coverage_by_session: dict[str, dict[str, Any]] = {
        key: {
            "row_count": 0,
            "expected_row_count": 0,
            "completed_request_count": 0,
            "coverage_complete": True,
        }
        for key in session_keys
    }
    expected_syms_acc: dict[str, set[str]] = {key: set() for key in session_keys}
    completed_syms_acc: dict[str, set[str]] = {key: set() for key in session_keys}
    has_symbol_level_evidence = True
    try:
        workers = max(1, min(int(max_workers), len(chunks)))
        if workers == 1:
            parts = [_fetch_chunk(chunk) for chunk in chunks]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                parts = list(pool.map(_fetch_chunk, chunks))
        for part in parts:
            if part is None:
                return None
            chunk_rows, chunk_cov = part
            merged_rows.update(chunk_rows)
            for item in chunk_cov:
                day_iso = item["session_date"]
                acc = coverage_by_session[day_iso]
                item_exp_cnt = int(item.get("expected_symbol_count", 0))
                item_comp_cnt = int(item.get("completed_request_count", 0))
                acc["row_count"] += int(item.get("row_count", 0))
                acc["expected_row_count"] += item_exp_cnt
                acc["completed_request_count"] += item_comp_cnt
                if item.get("coverage_status") != "COMPLETE":
                    acc["coverage_complete"] = False
                item_exp_syms = item.get("expected_symbols")
                item_comp_syms = item.get("completed_symbols")
                if (
                    isinstance(item_exp_syms, Sequence)
                    and not isinstance(item_exp_syms, (str, bytes))
                    and isinstance(item_comp_syms, Sequence)
                    and not isinstance(item_comp_syms, (str, bytes))
                    and len(item_exp_syms) == item_exp_cnt
                    and len(item_comp_syms) == item_comp_cnt
                ):
                    expected_syms_acc[day_iso].update(
                        sym_intern.get(str(s), str(s)) for s in item_exp_syms
                    )
                    completed_syms_acc[day_iso].update(
                        sym_intern.get(str(s), str(s)) for s in item_comp_syms
                    )
                else:
                    has_symbol_level_evidence = False
    except Exception as error:  # noqa: BLE001 - 预读失败时退回原逐日逻辑，不影响正确性
        _LOGGER.warning("%s 多日历史并集预读失败，退回逐日读取: %s", stage_label, error)
        return None

    verified_sessions = frozenset(unique_sessions)
    verified_symbols = frozenset(unique_symbols)
    verified_map = VerifiedPrefetchedHistoryMap(
        merged_rows,
        cutoff=cutoff,
        sessions=verified_sessions,
        symbols=verified_symbols,
        coverage_by_session=coverage_by_session,
        expected_symbols_by_session=(
            {k: frozenset(v) for k, v in expected_syms_acc.items()}
            if has_symbol_level_evidence
            else None
        ),
        completed_symbols_by_session=(
            {k: frozenset(v) for k, v in completed_syms_acc.items()}
            if has_symbol_level_evidence
            else None
        ),
    )
    return {
        "rows_by_symbol": verified_map,
        "sessions": verified_sessions,
        "symbols": verified_symbols,
        "cutoff": cutoff,
        "coverage_by_session": coverage_by_session,
    }


def slice_prefetched_history_by_session_map(
    rows_by_symbol: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    symbols: Sequence[str],
    sessions: Sequence[date],
    allowed_keys: frozenset[str] | None = None,
) -> dict[str, dict[date, dict[str, Any]]]:
    """将按股有序的预读历史切片为 {symbol: {session_date: row_dict}}，供正式准入复用。"""
    session_set = set(sessions)
    result: dict[str, dict[date, dict[str, Any]]] = {}
    for sym in symbols:
        sym_rows = rows_by_symbol.get(sym)
        if not sym_rows:
            continue
        by_date: dict[date, dict[str, Any]] = {}
        for row in sym_rows:
            day = row.get("session_date")
            if day in session_set:
                if allowed_keys is None:
                    by_date[day] = dict(row)
                else:
                    by_date[day] = {k: row.get(k) for k in allowed_keys}
        if by_date:
            result[sym] = by_date
    return result


def slice_prefetched_history_rows(
    rows_by_symbol: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    symbols: Sequence[str],
    sessions: Sequence[date],
) -> dict[str, list[Mapping[str, Any]]]:
    """将按股有序的预读历史按目标会话窗口切片为 {symbol: [row, ...]}，供动态 MA 与 Forward Path 复用。"""
    session_set = set(sessions)
    return {
        sym: [
            row
            for row in rows_by_symbol.get(sym, ())
            if row.get("session_date") in session_set
        ]
        for sym in symbols
    }


def try_build_prefetched_forward_history(
    prefetched_histories: Mapping[str, Sequence[Mapping[str, Any]]] | None,
    prefetched_history_sessions: frozenset[date] | None,
    *,
    symbols: Sequence[str],
    max_sessions: Sequence[date],
    research_cutoff: date | None = None,
) -> tuple[dict[str, list[Mapping[str, Any]]], dict[str, dict[str, Any]]] | None:
    """若预读历史经独立核验完整覆盖目标证券、前瞻窗口与相同截止日，投影返回切片与真实覆盖元数据。

    C05/F02：严禁拿切片后的返回行数自证预期覆盖，亦不以整池证券数代替真实日期有效分母；
    必须复用 read_baostock_price_history_bulk 产出的独立日期×证券适用证据按目标子集投影，
    若仅有整批聚合证据、无法证明目标子集或切片行键集与独立适用集合不一致，安全返回 None 退回现役严格读。
    """
    if research_cutoff is None or not is_verified_prefetch_covering(
        prefetched_histories,
        prefetched_history_sessions,
        symbols=symbols,
        sessions=max_sessions,
        research_cutoff=research_cutoff,
    ):
        return None
    assert isinstance(prefetched_histories, VerifiedPrefetchedHistoryMap)
    exp_sym_map = prefetched_histories.expected_symbols_by_session
    comp_sym_map = prefetched_histories.completed_symbols_by_session
    if exp_sym_map is None or comp_sym_map is None:
        return None
    target_symbol_set = frozenset(symbols)
    all_rows_by_symbol = slice_prefetched_history_rows(
        prefetched_histories,
        symbols=symbols,
        sessions=max_sessions,
    )
    per_day_counts: dict[str, int] = {day.isoformat(): 0 for day in max_sessions}
    per_day_actual_syms: dict[str, set[str]] = {
        day.isoformat(): set() for day in max_sessions
    }
    for sym, sym_rows in all_rows_by_symbol.items():
        for row in sym_rows:
            day_iso = row["session_date"].isoformat()
            if day_iso in per_day_counts:
                per_day_counts[day_iso] += 1
                per_day_actual_syms[day_iso].add(sym)
    all_session_versions: dict[str, dict[str, Any]] = {}
    for day in max_sessions:
        day_iso = day.isoformat()
        day_exp_all = exp_sym_map.get(day_iso)
        day_comp_all = comp_sym_map.get(day_iso)
        if day_exp_all is None or day_comp_all is None:
            return None
        projected_exp = day_exp_all & target_symbol_set
        projected_comp = day_comp_all & target_symbol_set
        actual_syms = per_day_actual_syms[day_iso]
        cnt = per_day_counts[day_iso]
        if (
            projected_comp != projected_exp
            or actual_syms != projected_exp
            or cnt != len(projected_exp)
        ):
            return None
        all_session_versions[day_iso] = {
            "status": "CLOSED",
            "row_count": cnt,
            "expected_row_count": len(projected_exp),
            "completed_request_count": len(projected_comp),
        }
    return all_rows_by_symbol, all_session_versions


def load_forward_horizons_qfq_history(
    config: Mapping[str, Any],
    *,
    symbols: Sequence[str],
    max_sessions: Sequence[date],
    research_cutoff: date,
    prefetched_histories: Mapping[str, Sequence[Mapping[str, Any]]] | None,
    prefetched_history_sessions: frozenset[date] | None,
    read_batch_fn: Any,
    error_cls: type[Exception],
) -> tuple[dict[str, list[Mapping[str, Any]]], dict[str, dict[str, Any]]]:
    """优先复用多日预读 QFQ 历史，否则回退为分批分页严格校验读取。"""
    prefetched_slice = try_build_prefetched_forward_history(
        prefetched_histories,
        prefetched_history_sessions,
        symbols=symbols,
        max_sessions=max_sessions,
        research_cutoff=research_cutoff,
    )
    if prefetched_slice is not None:
        return prefetched_slice

    all_rows_by_symbol: dict[str, list[Mapping[str, Any]]] = {
        symbol: [] for symbol in symbols
    }
    all_session_versions: dict[str, dict[str, Any]] = {
        day.isoformat(): {
            "status": "CLOSED",
            "row_count": 0,
            "expected_row_count": 0,
            "completed_request_count": 0,
        }
        for day in max_sessions
    }
    batch_size = max(100, min(500, 4800 // max(1, len(max_sessions))))
    for start in range(0, len(symbols), batch_size):
        symbol_batch = symbols[start : start + batch_size]
        offset = 0
        total = None
        batch_row_count = 0
        batch_coverage = None
        while True:
            page = read_batch_fn(
                config,
                source_symbols=symbol_batch,
                sessions=max_sessions,
                source_capture_id=None,
                price_coordinate="FORWARD_ADJUSTED",
                cutoff=research_cutoff,
                offset=offset,
                limit=5000,
                include_coverage=(offset == 0),
            )
            if page.get("price_coordinate") != "FORWARD_ADJUSTED":
                raise error_cls(
                    "T1_FORWARD_QFQ_IDENTITY_INVALID",
                    "T0/T+1历史Reader没有返回所需QFQ价格坐标。",
                )
            page_info = page["page"]
            if total is None:
                total = int(page_info["total"])
                batch_coverage = page.get("coverage", ())
            elif int(page_info["total"]) != total:
                raise error_cls(
                    "T1_FORWARD_QFQ_DENOMINATOR_CHANGED",
                    "T0/T+1 QFQ历史分页期间分母发生变化。",
                )
            for row in page.get("rows", ()):
                all_rows_by_symbol[row["source_symbol"]].append(row)
                batch_row_count += 1
            next_offset = page_info.get("next_offset")
            if next_offset is None:
                break
            offset = int(next_offset)
        if total is None or batch_row_count != total:
            raise error_cls(
                "T1_FORWARD_QFQ_HISTORY_INCOMPLETE",
                "T0/T+1 QFQ历史分页没有闭合到行数分母。",
            )
        if any(
            item.get("coverage_status") != "COMPLETE" for item in batch_coverage or ()
        ):
            raise error_cls(
                "T1_FORWARD_QFQ_HISTORY_INCOMPLETE",
                "T0/T+1 QFQ历史请求或行覆盖未闭合。",
            )
        for item in batch_coverage or ():
            version = all_session_versions[item["session_date"]]
            version["row_count"] += int(item["row_count"])
            version["expected_row_count"] += int(item["expected_symbol_count"])
            version["completed_request_count"] += int(item["completed_request_count"])
    return all_rows_by_symbol, all_session_versions


def _collect_union_research_symbols(
    config: Mapping[str, Any],
    *,
    days: Sequence[date],
    resolve_day_universe_capture_id: Any,
) -> set[str]:
    from stock_a.application.pg_price_profiles import resolve_date_effective_universe

    union_symbols: set[str] = set()
    for day in days:
        cap_id = (
            resolve_day_universe_capture_id(day)
            if callable(resolve_day_universe_capture_id)
            else None
        )
        univ = resolve_date_effective_universe(
            config,
            session_date=day,
            directory_capture_id=cap_id,
            research_eligible_only=True,
        )
        if univ.get("status") != "AVAILABLE" and cap_id is not None:
            univ = resolve_date_effective_universe(
                config,
                session_date=day,
                directory_capture_id=None,
                research_eligible_only=True,
            )
        if univ.get("status") != "AVAILABLE":
            return set()
        union_symbols.update(univ.get("members", ()))
    return union_symbols


def prefetch_focus_formal_histories(
    config: Mapping[str, Any],
    *,
    pending_days: Sequence[str],
    cutoff: date,
    plan: Mapping[str, Any],
    resolve_day_universe_capture_id: Any,
) -> dict[str, Any] | None:
    """多日 FOCUS_FORMAL + 同日动态 MA 共享一次 QFQ 完整历史并集预读。"""
    if len(pending_days) < 2:
        return None
    try:
        from stock_a.application.pg_price_profiles import resolve_pg_history_window

        day_objs = [date.fromisoformat(d) for d in pending_days]
        union_sessions: set[date] = set()
        d1_win_map = plan.get("d1_history_session_counts_by_session")
        default_d1_win = plan.get("d1_calculation_session_count") or 25
        for day_text in pending_days:
            d1_win = max(
                25,
                int(
                    (
                        d1_win_map.get(day_text)
                        if isinstance(d1_win_map, Mapping)
                        else None
                    )
                    or default_d1_win
                    or 25
                ),
            )
            _, sess_win, _ = resolve_pg_history_window(day_text, d1_win)
            union_sessions.update(sess_win)
        union_symbols = _collect_union_research_symbols(
            config,
            days=day_objs,
            resolve_day_universe_capture_id=resolve_day_universe_capture_id,
        )
        if not union_sessions or not union_symbols:
            return None
        return prefetch_qfq_history_union(
            config,
            source_symbols=tuple(sorted(union_symbols)),
            sessions=tuple(sorted(union_sessions)),
            cutoff=cutoff,
            slim_qfq=False,
            chunk_size=250,
            max_workers=2,
            stage_label="FOCUS_FORMAL",
        )
    except Exception as error:  # noqa: BLE001
        _LOGGER.warning("FOCUS_FORMAL 多日历史预读失败，退回逐日读取: %s", error)
        return None


def prefetch_forward_path_histories(
    config: Mapping[str, Any],
    *,
    pending_days: Sequence[str],
    cutoff: date,
    cal_sessions: Sequence[date],
    resolve_day_universe_capture_id: Any,
) -> dict[str, Any] | None:
    """多日 FORWARD_PATH 共享一次前瞻窗口 QFQ 完整历史并集预读。"""
    if len(pending_days) < 2:
        return None
    try:
        day_objs = [date.fromisoformat(d) for d in pending_days]
        union_sessions: set[date] = set()
        for day in day_objs:
            if day not in cal_sessions:
                continue
            idx = cal_sessions.index(day)
            due_h = [
                h
                for h in (1, 3, 5, 10, 20)
                if idx + h < len(cal_sessions) and cal_sessions[idx + h] <= cutoff
            ]
            if due_h:
                max_h = max(due_h)
                union_sessions.update(cal_sessions[idx : idx + max_h + 1])
        union_symbols = _collect_union_research_symbols(
            config,
            days=day_objs,
            resolve_day_universe_capture_id=resolve_day_universe_capture_id,
        )
        if not union_sessions or not union_symbols:
            return None
        return prefetch_qfq_history_union(
            config,
            source_symbols=tuple(sorted(union_symbols)),
            sessions=tuple(sorted(union_sessions)),
            cutoff=cutoff,
            slim_qfq=False,
            chunk_size=250,
            max_workers=2,
            stage_label="FORWARD_PATH",
        )
    except Exception as error:  # noqa: BLE001
        _LOGGER.warning("FORWARD_PATH 多日历史预读失败，退回逐日读取: %s", error)
        return None
