"""涨停专题共享批量资格读取与逐股分类模块（供出生生产与市场共性聚合复用）。

职责边界：
1. 严格复用现役 BaoStock 目标日选定名录、stock_basic、RAW3 与 source_price_limit_day_facts；
2. 一次会话仅批量读取每类事实一次并调用 research/limit_research.py::classify_limit_day；
3. 正常出生生产在同任务内可将返回的 LimitDayClassificationBundle 内存共享给共性 Writer，
   历史已出生补缺时直接以只读方式按已登记的 directory_capture_id / stock_basic_capture_id 还原，
   绝不重跑出生、不下载、不新增逐股明细表。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

from stock_a.domain.formal_cohort_registration import classify_code_level_stock_identity
from stock_a.research.limit_research import (
    LimitDayCoverage,
    LimitDayEvidence,
    _classify,
    classify_limit_day,
)


@dataclass(frozen=True)
class LimitBirth:
    board: str
    raw_source_capture_id: int
    raw_limit_price: Decimal
    raw_close: Decimal
    evidence_quality: str
    identity_quality: str
    identity_reason: str | None
    listing_start: date | None
    streak_lower_bound: int | None
    streak_exact: int | None
    one_word: str


@dataclass(frozen=True)
class LimitDayClassificationBundle:
    """单交易日批量读取并分类后的完整内存结果（无逐股持久化副本）。"""

    session: date
    directory_capture_id: int | None
    stock_basic_capture_id: int | None
    roster: set[str] | None
    directory_reconciled: bool
    evidence_by_symbol: dict[str, LimitDayEvidence]
    coverage: LimitDayCoverage
    birth_candidates: dict[str, LimitBirth]
    disproven: set[str]


def _build_symbol_evidence_row(
    *,
    row: tuple[Any, ...],
    session: date,
    directory: dict[str, str],
) -> tuple[str, LimitDayEvidence, LimitBirth | None, bool]:
    """统一由单行 SQL 结果构建 LimitDayEvidence、LimitBirth 与 disproven 判定（全仓唯一口径）。"""
    (
        symbol,
        market,
        basic_board,
        security_type,
        ipo_date,
        out_date,
        basic_quality,
        raw_board,
        st,
        st_quality,
        close,
        close_quality,
        raw_capture_id,
        status,
        close_up,
        touched_up,
        one_word,
        upper,
        quality,
        lower,
        exact,
    ) = row
    board = directory.get(symbol) or basic_board
    board_conflict = any(
        value is not None and value != board for value in (basic_board, raw_board)
    )
    identity_status, _, _ = classify_code_level_stock_identity(
        symbol=symbol,
        market=market,
        board=board,
        basic=(security_type, ipo_date, out_date, basic_quality),
        target_session=session,
    )
    listing_proven = not board_conflict and identity_status == "ELIGIBLE"
    is_st = (st == "1") if st_quality == "OBSERVED" and st in {"0", "1"} else None
    if close_up == "TRUE" and (
        close_quality != "OBSERVED" or close is None or close <= 0 or not upper
    ):
        close_up = "UNKNOWN"
    evidence = LimitDayEvidence(
        None if board_conflict else board,
        security_type if basic_quality == "OBSERVED" else None,
        listing_proven,
        is_st,
        status,
        close_up,
        touched_up,
    )
    birth: LimitBirth | None = None
    # 严格复用全仓唯一 _classify 资格口径：仅目标板别、合法上市段、非ST、可评估且收盘涨停才构造正式 LimitBirth，
    # 绝不将当日 ST / 未知 ST / 非目标板别涨停混入正式出生候选超集。
    if _classify(evidence) == "close_limit_up":
        birth = LimitBirth(
            board,
            raw_capture_id,
            upper,
            close,
            quality,
            "UNKNOWN",
            "当日资格已证，跨期身份需独立核对",
            ipo_date,
            lower,
            exact,
            one_word if one_word in {"TRUE", "FALSE"} else "UNKNOWN",
        )
    is_disproven = bool(
        not board_conflict
        and listing_proven
        and security_type == "STOCK"
        and (
            is_st is True
            or status in {"NA_SUSPENDED", "NA_NO_PRICE_LIMIT"}
            or (status == "ASSESSABLE" and close_up == "FALSE")
        )
    )
    return str(symbol), evidence, birth, is_disproven


def load_limit_symbol_evidence_in_cursor(
    cursor: Any,
    *,
    session: date,
    cutoff: date,
    symbols: Sequence[str],
    directory_capture_id: int | None,
    stock_basic_capture_id: int | None,
) -> tuple[dict[str, LimitDayEvidence], dict[str, date | None], set[str]]:
    """有界读取指定证券集合的当日资格证据与上市段（绝不扫描全市场名录，供 GET 下钻与共性补漏复用）。

    返回：
    - evidence_by_symbol: {source_symbol -> LimitDayEvidence}
    - listing_start_by_symbol: {source_symbol -> ipo_date | None}（仅合法 OBSERVED 主资料）
    - in_directory_symbols: 属于当日选定名录的子集
    """
    if session > cutoff:
        raise ValueError("涨停专题目标日超过研究截止")
    clean_symbols = sorted({str(s).strip() for s in symbols if str(s).strip()})
    if not clean_symbols:
        return {}, {}, set()

    directory: dict[str, str] = {}
    if directory_capture_id is not None:
        cursor.execute(
            """
            SELECT d.source_symbol, d.board
            FROM stock.source_baostock_session_directory d
            JOIN stock.source_captures c ON c.capture_id = d.source_capture_id
            WHERE d.session_date = %s AND d.source_capture_id = %s
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
              AND d.source_symbol = ANY(%s::text[])
            """,
            (session, directory_capture_id, cutoff, clean_symbols),
        )
        directory = {
            str(sym): (str(brd) if brd is not None else None)
            for sym, brd in cursor.fetchall()
        }

    cursor.execute(
        """
        WITH requested_symbols AS (
            SELECT unnest(%s::text[]) AS source_symbol
        ), basics AS (
            SELECT b.source_symbol, b.market, b.board, b.security_type, b.ipo_date,
                   b.out_date, b.field_quality
            FROM stock.source_baostock_stock_basic b
            JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
            WHERE c.capture_id = %s AND c.provider = 'BAOSTOCK'
              AND c.range_end_session <= %s
              AND b.source_symbol = ANY(%s::text[])
        ), prices AS (
            SELECT r.* FROM stock.source_raw_daily r
            JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
            WHERE r.session_date = %s AND c.provider = 'BAOSTOCK'
              AND c.range_end_session <= %s
              AND r.source_symbol = ANY(%s::text[])
        )
        SELECT wanted.source_symbol, b.market, b.board, b.security_type, b.ipo_date,
               b.out_date, b.field_quality, r.board, r.raw_is_st_value,
               r.raw_is_st_quality, r.raw_close, r.raw_close_quality,
               r.raw_source_capture_id, l.limit_status, l.close_limit_up,
               l.touched_limit_up, l.one_word_limit_up, l.upper_limit, l.quality,
               s.lower_bound_streak, s.exact_streak
        FROM requested_symbols wanted
        LEFT JOIN basics b USING (source_symbol)
        LEFT JOIN prices r USING (source_symbol)
        LEFT JOIN stock.source_price_limit_day_facts l
          ON l.target_session = r.session_date AND l.source_symbol = r.source_symbol
         AND l.source_capture_id = r.raw_source_capture_id
        LEFT JOIN stock.source_limit_up_streak_day_facts s
          ON s.target_session = l.target_session AND s.source_symbol = l.source_symbol
         AND s.source_capture_id = l.source_capture_id
        ORDER BY wanted.source_symbol
        """,
        (
            clean_symbols,
            stock_basic_capture_id,
            cutoff,
            clean_symbols,
            session,
            cutoff,
            clean_symbols,
        ),
    )
    evidence_by_symbol: dict[str, LimitDayEvidence] = {}
    listing_start_by_symbol: dict[str, date | None] = {}
    for row in cursor.fetchall():
        sym, ev, _birth, _disp = _build_symbol_evidence_row(
            row=row, session=session, directory=directory
        )
        evidence_by_symbol[sym] = ev
        ipo_date = row[4]
        basic_quality = row[6]
        listing_start_by_symbol[sym] = (
            ipo_date
            if basic_quality == "OBSERVED" and isinstance(ipo_date, date)
            else None
        )
    return evidence_by_symbol, listing_start_by_symbol, set(directory.keys())


def load_limit_day_classification_in_cursor(
    cursor: Any,
    *,
    session: date,
    cutoff: date,
    directory_capture_id: int | None,
    stock_basic_capture_id: int | None,
    directory_reconciled: bool,
    extra_symbols: Sequence[str] = (),
) -> LimitDayClassificationBundle:
    """在既有 PG 事务游标内按目标日真实名录与限价事实批量还原逐股资格与覆盖。"""
    if session > cutoff:
        raise ValueError("涨停专题目标日超过研究截止")

    cursor.execute(
        """
        SELECT d.source_symbol, d.board
        FROM stock.source_baostock_session_directory d
        JOIN stock.source_captures c ON c.capture_id = d.source_capture_id
        WHERE d.session_date = %s AND d.source_capture_id = %s
          AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
        ORDER BY d.source_symbol
        """,
        (session, directory_capture_id, cutoff),
    )
    directory_rows = cursor.fetchall()
    directory = dict(directory_rows)
    roster = set(directory) if directory or directory_reconciled else None
    directory_reconciled = (
        directory_reconciled
        and roster is not None
        and len(directory_rows) == len(directory)
    )
    expected_symbols: set[str] = set()
    if directory_reconciled:
        cursor.execute(
            """
            SELECT b.source_symbol FROM stock.source_baostock_stock_basic b
            JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
            WHERE b.source_capture_id = %s
              AND c.provider = 'BAOSTOCK' AND c.range_end_session <= %s
              AND b.field_quality = 'OBSERVED' AND b.security_type = 'STOCK'
              AND b.market IN ('SH', 'SZ') AND b.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
              AND b.ipo_date <= %s AND (b.out_date IS NULL OR b.out_date > %s)
            """,
            (stock_basic_capture_id, cutoff, session, session),
        )
        expected_symbols = {row[0] for row in cursor.fetchall()}
        directory_reconciled = stock_basic_capture_id is not None

    requested_seed = sorted(set(directory) | {str(s) for s in extra_symbols if s})
    cursor.execute(
        """
        WITH requested_symbols AS (
            SELECT unnest(%s::text[]) AS source_symbol
            UNION
            SELECT source_symbol FROM stock.source_price_limit_day_facts
            WHERE target_session = %s AND close_limit_up = 'TRUE'
            UNION
            SELECT source_symbol FROM stock.limit_research_event
            WHERE t0_session = %s
        ), basics AS (
            SELECT b.source_symbol, b.market, b.board, b.security_type, b.ipo_date,
                   b.out_date, b.field_quality
            FROM stock.source_baostock_stock_basic b
            JOIN stock.source_captures c ON c.capture_id = b.source_capture_id
            WHERE c.capture_id = %s AND c.provider = 'BAOSTOCK'
              AND c.range_end_session <= %s
        ), prices AS (
            SELECT r.* FROM stock.source_raw_daily r
            JOIN stock.source_captures c ON c.capture_id = r.raw_source_capture_id
            WHERE r.session_date = %s AND c.provider = 'BAOSTOCK'
              AND c.range_end_session <= %s
        )
        SELECT wanted.source_symbol, b.market, b.board, b.security_type, b.ipo_date,
               b.out_date, b.field_quality, r.board, r.raw_is_st_value,
               r.raw_is_st_quality, r.raw_close, r.raw_close_quality,
               r.raw_source_capture_id, l.limit_status, l.close_limit_up,
               l.touched_limit_up, l.one_word_limit_up, l.upper_limit, l.quality,
               s.lower_bound_streak, s.exact_streak
        FROM requested_symbols wanted
        LEFT JOIN basics b USING (source_symbol)
        LEFT JOIN prices r USING (source_symbol)
        LEFT JOIN stock.source_price_limit_day_facts l
          ON l.target_session = r.session_date AND l.source_symbol = r.source_symbol
         AND l.source_capture_id = r.raw_source_capture_id
        LEFT JOIN stock.source_limit_up_streak_day_facts s
          ON s.target_session = l.target_session AND s.source_symbol = l.source_symbol
         AND s.source_capture_id = l.source_capture_id
        ORDER BY wanted.source_symbol
        """,
        (
            requested_seed,
            session,
            session,
            stock_basic_capture_id,
            cutoff,
            session,
            cutoff,
        ),
    )
    evidence_by_symbol: dict[str, LimitDayEvidence] = {}
    birth_candidates: dict[str, LimitBirth] = {}
    disproven: set[str] = set()
    for row in cursor.fetchall():
        symbol, ev, birth, is_disproven = _build_symbol_evidence_row(
            row=row, session=session, directory=directory
        )
        evidence_by_symbol[symbol] = ev
        if birth is not None:
            birth_candidates[symbol] = birth
        if is_disproven:
            disproven.add(symbol)

    directory_reconciled = directory_reconciled and expected_symbols == {
        symbol for symbol in directory if evidence_by_symbol[symbol].listing_proven
    }
    coverage = classify_limit_day(
        roster=roster,
        roster_reconciled=directory_reconciled,
        evidence_by_symbol=evidence_by_symbol,
    )
    formal_birth_candidates = {
        sym: birth_candidates[sym]
        for sym in coverage.confirmed
        if sym in birth_candidates
    }
    return LimitDayClassificationBundle(
        session=session,
        directory_capture_id=directory_capture_id if roster is not None else None,
        stock_basic_capture_id=stock_basic_capture_id,
        roster=roster,
        directory_reconciled=directory_reconciled,
        evidence_by_symbol=evidence_by_symbol,
        coverage=coverage,
        birth_candidates=formal_birth_candidates,
        disproven=disproven,
    )
