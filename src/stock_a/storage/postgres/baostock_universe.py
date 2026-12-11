"""BaoStock 证券主资料、逐日名录持久化及来源级 NON_PIT 日期有效总体解析（GAP-01/GAP-05）。"""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timezone
import re
from typing import Any
from uuid import UUID

from stock_a.storage.postgres import completeness_ledger
from stock_a.storage.postgres.source_raw import _transaction, has_applied_migration


_SYMBOL_PATTERN = re.compile(r"^(SH|SZ|BJ)\.([0-9]{6})$")
_RESEARCH_ELIGIBLE_BOARDS = frozenset({"MAIN_BOARD", "GEM", "STAR_BOARD"})
_A_SHARE_STOCK_BOARDS = frozenset({"MAIN_BOARD", "GEM", "STAR_BOARD", "BEIJING_BOARD"})
_VALID_MARKETS = frozenset({"SH", "SZ", "BJ", "OTHER"})
_VALID_BOARDS = frozenset(
    {
        "MAIN_BOARD",
        "GEM",
        "STAR_BOARD",
        "BEIJING_BOARD",
        "B_SHARE",
        "INDEX",
        "OTHER",
    }
)


def normalize_baostock_symbol(raw_code: Any) -> tuple[str, str, str] | None:
    """将 BaoStock 市场代码字符串规范化为 (source_symbol, market, digits)。"""
    if not isinstance(raw_code, str):
        return None
    cleaned = raw_code.strip().upper()
    match = _SYMBOL_PATTERN.fullmatch(cleaned)
    if match is None:
        return None
    market, digits = match.groups()
    return (f"{market}.{digits}", market, digits)


def classify_baostock_board(
    market: str, digits: str, *, security_type: str = "STOCK"
) -> str:
    """按市场与6位证券代码段解析板块枚举，严格区分研究池与非研究池/指数/B股。"""
    if security_type == "INDEX":
        return "INDEX"
    if market == "SH":
        if digits.startswith("688") or digits.startswith("689"):
            return "STAR_BOARD"
        if (
            digits.startswith("600")
            or digits.startswith("601")
            or digits.startswith("603")
            or digits.startswith("605")
        ):
            return "MAIN_BOARD"
        if digits.startswith("900"):
            return "B_SHARE"
        if digits.startswith("000"):
            return "INDEX"
        return "OTHER"
    if market == "SZ":
        if digits.startswith(("300", "301", "302")):
            return "GEM"
        if (
            digits.startswith("000")
            or digits.startswith("001")
            or digits.startswith("002")
            or digits.startswith("003")
        ):
            return "MAIN_BOARD"
        if digits.startswith("200"):
            return "B_SHARE"
        if digits.startswith("399"):
            return "INDEX"
        return "OTHER"
    if market == "BJ":
        if digits.startswith(("4", "8", "92")):
            return "BEIJING_BOARD"
        return "OTHER"
    return "OTHER"


def _parse_iso_date(raw: Any) -> tuple[date | None, bool]:
    """解析 YYYY-MM-DD；空值返回 (None, False)，非法非空文本返回 (None, True)。"""
    if raw is None:
        return (None, False)
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return (raw, False)
    text = str(raw).strip()
    if not text:
        return (None, False)
    try:
        parsed = date.fromisoformat(text)
    except ValueError:
        return (None, True)
    if parsed.isoformat() != text:
        return (None, True)
    return (parsed, False)


def normalize_baostock_stock_basic_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    captured_at: datetime,
    pit_status: str = "NON_PIT_RETROSPECTIVE",
    source_clock_role: str = "BAOSTOCK_STOCK_BASIC_CAPTURE",
) -> tuple[dict[str, Any], ...]:
    """规范化 BaoStock query_stock_basic 行，严格执行缺日期降级与冲突隔离。"""
    if captured_at.tzinfo is None:
        raise ValueError("CAPTURED_AT_MUST_BE_TIMEZONE_AWARE")
    if pit_status not in {"NON_PIT_RETROSPECTIVE", "OBSERVED_AT_CAPTURE"}:
        raise ValueError("INVALID_STOCK_BASIC_PIT_STATUS")

    dedup: dict[str, dict[str, Any]] = {}
    for row in rows:
        parsed_sym = normalize_baostock_symbol(
            row.get("code") or row.get("source_symbol")
        )
        if parsed_sym is None:
            continue
        source_symbol, market, digits = parsed_sym
        raw_type = str(row.get("type", "")).strip()
        if raw_type == "1":
            security_type = "STOCK"
        elif raw_type == "2":
            security_type = "INDEX"
        else:
            security_type = "OTHER"

        raw_status = str(row.get("status", "")).strip()
        if raw_status == "1":
            listing_status = "LISTED"
        elif raw_status == "0":
            listing_status = "DELISTED"
        else:
            listing_status = "UNKNOWN"

        board = classify_baostock_board(market, digits, security_type=security_type)
        code_name = str(row.get("code_name") or "").strip()

        ipo_date, ipo_invalid = _parse_iso_date(
            row.get("ipoDate") if "ipoDate" in row else row.get("ipo_date")
        )
        out_date, out_invalid = _parse_iso_date(
            row.get("outDate") if "outDate" in row else row.get("out_date")
        )

        field_quality = "OBSERVED"
        quality_reason: str | None = None
        if ipo_invalid or out_invalid:
            ipo_date = None
            out_date = None
            field_quality = "CONFLICT_QUARANTINED"
            quality_reason = "IPO_OR_OUT_DATE_INVALID_FORMAT"
        elif ipo_date is not None and out_date is not None and out_date < ipo_date:
            ipo_date = None
            out_date = None
            field_quality = "CONFLICT_QUARANTINED"
            quality_reason = "OUT_DATE_BEFORE_IPO_DATE"
        elif security_type == "STOCK" and ipo_date is None:
            field_quality = "PARTIAL_UNKNOWN"
            quality_reason = "IPO_DATE_MISSING"
        elif listing_status == "DELISTED" and out_date is None:
            field_quality = "PARTIAL_UNKNOWN"
            quality_reason = "DELISTED_OUT_DATE_MISSING"

        normalized = {
            "source_symbol": source_symbol,
            "market": market if market in _VALID_MARKETS else "OTHER",
            "board": board if board in _VALID_BOARDS else "OTHER",
            "code_name": code_name,
            "security_type": security_type,
            "listing_status": listing_status,
            "ipo_date": ipo_date,
            "out_date": out_date,
            "field_quality": field_quality,
            "quality_reason": quality_reason,
            "source_clock_role": source_clock_role,
            "pit_status": pit_status,
            "captured_at": captured_at,
        }
        prev = dedup.get(source_symbol)
        if prev is not None and prev != normalized:
            raise ValueError(
                f"DUPLICATE_CONFLICTING_STOCK_BASIC_SYMBOL:{source_symbol}"
            )
        dedup[source_symbol] = normalized
    return tuple(dedup[sym] for sym in sorted(dedup))


def persist_baostock_stock_basic(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
    rows: Iterable[Mapping[str, Any]],
    captured_at: datetime | None = None,
    pit_status: str = "NON_PIT_RETROSPECTIVE",
    source_clock_role: str = "BAOSTOCK_STOCK_BASIC_CAPTURE",
    expected_symbols: Iterable[str] | None = None,
    cutoff: date | None = None,
    current_job_id: UUID | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
    prior_deleted_sessions: Iterable[date] | None = None,
) -> dict[str, Any]:
    """单事务幂等写入 stock.source_baostock_stock_basic；同键异内容拒绝回滚。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise ValueError("INVALID_SOURCE_CAPTURE_ID")
    # D01：脱离协调器上下文的直接调用默认适用现役合同免确认阈值（15天），防止绕过熔断静默大范围删史；
    # 正常协调器任务显式传入其模式对应的阈值与确认指纹。
    effective_guard_days = (
        max_unconfirmed_invalidation_days
        if max_unconfirmed_invalidation_days is not None or current_job_id is not None
        else 15
    )
    effective_captured_at = captured_at or datetime.now(timezone.utc)
    normalized = normalize_baostock_stock_basic_rows(
        rows,
        captured_at=effective_captured_at,
        pit_status=pit_status,
        source_clock_role=source_clock_role,
    )
    if not normalized:
        raise ValueError("BAOSTOCK_STOCK_BASIC_ROWS_EMPTY")
    validated_symbols = None if expected_symbols is None else set(expected_symbols)
    if validated_symbols is not None and validated_symbols != {
        row["source_symbol"] for row in normalized
    }:
        raise ValueError("证券基本资料的规范化代码集合与已验证响应不一致")

    def record_catalog_readback(
        cursor: Any, expected: dict[str, tuple[Any, ...]]
    ) -> None:
        from zoneinfo import ZoneInfo

        cursor.execute(
            """SELECT source_symbol,market,board,code_name,security_type,
                      listing_status,ipo_date,out_date,field_quality,quality_reason,
                      source_clock_role,pit_status,captured_at
               FROM stock.source_baostock_stock_basic WHERE source_capture_id=%s""",
            (source_capture_id,),
        )
        rows_read = cursor.fetchall()
        actual = {row[0]: tuple(row[1:-1]) for row in rows_read}
        if actual != expected or any(
            row[-1] != effective_captured_at for row in rows_read
        ):
            raise ValueError("证券基本资料写事务内独立读回不一致")
        refresh_day = effective_captured_at.astimezone(ZoneInfo("Asia/Shanghai")).date()
        completeness_ledger.upsert_source_session_completeness_in_cursor(
            cursor,
            source_domain="BAOSTOCK_STOCK_BASIC",
            session_date=refresh_day,
            completeness_status="INCOMPLETE",
            expected_entity_count=len(validated_symbols)
            if validated_symbols is not None
            else None,
            actual_entity_count=len(actual),
            scope_capture_id=source_capture_id
            if validated_symbols is not None
            else None,
            invalidated_reason="STOCK_BASIC_NAMES_AWAITING_READBACK"
            if validated_symbols is not None
            else "STOCK_BASIC_RESPONSE_EVIDENCE_MISSING",
        )
        refresh_baostock_basic_names_completeness_in_cursor(cursor)

    with _transaction(config, write=True, statement_timeout_ms=30000) as (_, cursor, _):
        cursor.execute(
            """SELECT source_symbol, market, board, code_name, security_type,
                      listing_status, ipo_date, out_date, field_quality,
                      quality_reason, source_clock_role, pit_status
               FROM stock.source_baostock_stock_basic"""
        )
        existing_rows = cursor.fetchall()
        expected = {
            item["source_symbol"]: (
                item["market"],
                item["board"],
                item["code_name"],
                item["security_type"],
                item["listing_status"],
                item["ipo_date"],
                item["out_date"],
                item["field_quality"],
                item["quality_reason"],
                item["source_clock_role"],
                item["pit_status"],
            )
            for item in normalized
        }
        existing = {row[0]: tuple(row[1:]) for row in existing_rows}
        if existing_rows:
            if existing == expected:
                cursor.executemany(
                    """UPDATE stock.source_baostock_stock_basic
                          SET source_capture_id=%s, captured_at=%s
                        WHERE source_symbol=%s""",
                    [
                        (source_capture_id, item["captured_at"], item["source_symbol"])
                        for item in normalized
                    ],
                )
                record_catalog_readback(cursor, expected)
                return {
                    "status": "NO_CHANGE",
                    "source_capture_id": source_capture_id,
                    "row_count": len(normalized),
                }

        cursor.executemany(
            """INSERT INTO stock.source_baostock_stock_basic (
                   source_capture_id, source_symbol, market, board, code_name,
                   security_type, listing_status, ipo_date, out_date,
                   field_quality, quality_reason, source_clock_role,
                   pit_status, captured_at
               ) VALUES (
                   %s, %s, %s, %s, %s,
                   %s, %s, %s, %s,
                   %s, %s, %s,
                   %s, %s
               )
               ON CONFLICT (source_symbol) DO UPDATE SET
                   source_capture_id = EXCLUDED.source_capture_id,
                   market = EXCLUDED.market,
                   board = EXCLUDED.board,
                   code_name = EXCLUDED.code_name,
                   security_type = EXCLUDED.security_type,
                   listing_status = EXCLUDED.listing_status,
                   ipo_date = EXCLUDED.ipo_date,
                   out_date = EXCLUDED.out_date,
                   field_quality = EXCLUDED.field_quality,
                   quality_reason = EXCLUDED.quality_reason,
                   source_clock_role = EXCLUDED.source_clock_role,
                   pit_status = EXCLUDED.pit_status,
                   captured_at = EXCLUDED.captured_at""",
            [
                (
                    source_capture_id,
                    item["source_symbol"],
                    item["market"],
                    item["board"],
                    item["code_name"],
                    item["security_type"],
                    item["listing_status"],
                    item["ipo_date"],
                    item["out_date"],
                    item["field_quality"],
                    item["quality_reason"],
                    item["source_clock_role"],
                    item["pit_status"],
                    item["captured_at"],
                )
                for item in normalized
            ],
        )
        record_catalog_readback(cursor, expected)
        invalidation_report: dict[str, Any] | None = None
        existing_map = {row[0]: tuple(row[1:]) for row in existing_rows}
        prior_hist_arg = (
            {d for d in prior_deleted_sessions if type(d) is date}
            if prior_deleted_sessions is not None
            else None
        )

        def _structural_key(rec: tuple[Any, ...]) -> tuple[Any, ...]:
            # S01：排除 rec[2]（code_name）及 rec[4]（当前 listing_status 字符串）；
            # 若退市缺 out_date，normalize 阶段已将 rec[7] 置为 PARTIAL_UNKNOWN；
            # 若给出 out_date，rec[6] 变化会精确作用于 day >= out_date，不把当前状态字符串变化等同全上市期身份改变。
            return (rec[0], rec[1], rec[3], rec[5], rec[6], rec[7])

        def _active_meta(rec: tuple[Any, ...]) -> tuple[Any, ...]:
            # 日期有效消费者仅依赖 market/board/security_type/field_quality，不因当前 listing_status 字符串向前清史。
            return (rec[0], rec[1], rec[3], rec[7])

        structural_changed = sorted(
            sym
            for sym in existing_map.keys() | expected.keys()
            if (old := existing_map.get(sym)) is None
            or (new := expected.get(sym)) is None
            or _structural_key(old) != _structural_key(new)
        )
        confirmed_conflict_start_by_sym: dict[str, date] = {}
        identity_invalidated_syms: set[str] = set()
        if structural_changed:
            # D03：同时覆盖完整度台账、已存行情会话与已存画像会话，确保台账为 0 行或部分校准时仍能定位历史业务日。
            cursor.execute(
                """SELECT DISTINCT session_date FROM (
                       SELECT session_date
                       FROM stock.source_session_completeness
                       WHERE source_domain IN ('BAOSTOCK_RAW', 'BAOSTOCK_QFQ')
                       UNION
                       SELECT DISTINCT session_date
                       FROM stock.source_raw_daily
                       UNION
                       SELECT DISTINCT target_session
                       FROM stock.source_symbol_price_profiles
                   ) known
                   ORDER BY session_date"""
            )
            known_price_days = [r[0] for r in cursor.fetchall() if type(r[0]) is date]
            if known_price_days:
                # S01 三类严格分离：
                # 1. coverage_refresh_days：仅刷新价格覆盖度台账（如存量缺Bar、今日新股未采价），不标QFQ脏边、不触发派生失效；
                # 2. identity_invalidated_days/syms：已证真实身份/上市段/分母/冲突修订，触发受影响派生失效；
                # 3. raw_limit_sensitive_days/pairs：仅真正影响已存行情或限价规则的日期/键，才传入 raw_changed_sessions 与 QFQ 脏边。
                coverage_refresh_days: set[date] = set()
                identity_invalidated_days: set[date] = set()
                raw_limit_sensitive_days: set[date] = set()
                raw_limit_sensitive_pairs: list[tuple[str, date]] = []

                def _is_non_unknown_observed_profile(
                    bar_status: Any,
                    price_quality: Any,
                    window_status: Any,
                ) -> bool:
                    bar_s = str(bar_status or "").strip().upper()
                    qual_s = str(price_quality or "").strip().upper()
                    win_s = str(window_status or "").strip().upper()
                    return (
                        qual_s == "OBSERVED"
                        or win_s == "USABLE"
                        or bar_s in {"TARGET_PRESENT", "TDX_TARGET_BAR_PRESENT"}
                    )

                if existing_rows:
                    cursor.execute(
                        """SELECT source_symbol, session_date
                           FROM stock.source_raw_daily
                           WHERE source_symbol = ANY(%s::text[])
                             AND session_date = ANY(%s::date[])""",
                        (structural_changed, known_price_days),
                    )
                    stored_raw_pairs = {
                        (str(r[0]), r[1])
                        for r in cursor.fetchall()
                        if r[0] and type(r[1]) is date
                    }
                    cursor.execute(
                        """SELECT source_symbol,
                                  target_session,
                                  target_bar_status,
                                  target_price_quality,
                                  price_window_status
                           FROM stock.source_symbol_price_profiles
                           WHERE source_symbol = ANY(%s::text[])
                             AND target_session = ANY(%s::date[])""",
                        (structural_changed, known_price_days),
                    )
                    observed_profile_pairs = {
                        (str(r[0]), r[1])
                        for r in cursor.fetchall()
                        if r[0]
                        and type(r[1]) is date
                        and _is_non_unknown_observed_profile(r[2], r[3], r[4])
                    }
                    cursor.execute(
                        """SELECT source_symbol, session_date
                           FROM stock.source_baostock_session_directory
                           WHERE source_symbol = ANY(%s::text[])
                             AND session_date = ANY(%s::date[])""",
                        (structural_changed, known_price_days),
                    )
                    dir_member_pairs = {
                        (str(r[0]), r[1])
                        for r in cursor.fetchall()
                        if r[0] and type(r[1]) is date
                    }
                    cursor.execute(
                        """SELECT DISTINCT target_session FROM (
                               SELECT target_session
                               FROM stock.source_cross_section_day_facts
                               WHERE target_session = ANY(%s::date[])
                               UNION
                               SELECT trade_date AS target_session
                               FROM stock.r03_formal_market_breadth_facts
                               WHERE trade_date = ANY(%s::date[])
                           ) cs_days""",
                        (known_price_days, known_price_days),
                    )
                    days_with_cross_section = {
                        r[0] for r in cursor.fetchall() if type(r[0]) is date
                    }
                    for sym in structural_changed:
                        old = existing_map.get(sym)
                        new = expected.get(sym)
                        old_ipo = old[5] if old is not None else None
                        old_out = old[6] if old is not None else None
                        new_ipo = new[5] if new is not None else None
                        new_out = new[6] if new is not None else None
                        old_meta = _active_meta(old) if old is not None else None
                        new_meta = _active_meta(new) if new is not None else None
                        limit_rule_changed = (
                            old is not None
                            and new is not None
                            and (
                                old[0] != new[0]
                                or old[1] != new[1]
                                or old[3] != new[3]
                                or old[5] != new[5]
                            )
                        )
                        # 有界切片：按旧新上市区间的最小左界与最大右界裁剪扫描窗口，避免全集笛卡尔循环。
                        lo_idx = 0
                        if (
                            old is not None
                            and new is not None
                            and old_ipo is not None
                            and new_ipo is not None
                        ):
                            lo_idx = bisect_left(
                                known_price_days, min(old_ipo, new_ipo)
                            )
                        elif old is None and new_ipo is not None:
                            lo_idx = bisect_left(known_price_days, new_ipo)
                        elif new is None and old_ipo is not None:
                            lo_idx = bisect_left(known_price_days, old_ipo)
                        hi_idx = len(known_price_days)
                        if (
                            old is not None
                            and new is not None
                            and old_out is not None
                            and new_out is not None
                        ):
                            hi_idx = bisect_left(
                                known_price_days, max(old_out, new_out)
                            )
                        elif old is None and new_out is not None:
                            hi_idx = bisect_left(known_price_days, new_out)
                        elif new is None and old_out is not None:
                            hi_idx = bisect_left(known_price_days, old_out)
                        for day in known_price_days[lo_idx:hi_idx]:
                            in_old = (
                                old is not None
                                and (old_ipo is None or day >= old_ipo)
                                and (old_out is None or day < old_out)
                            )
                            in_new = (
                                new is not None
                                and (new_ipo is None or day >= new_ipo)
                                and (new_out is None or day < new_out)
                            )
                            if not (
                                in_old != in_new
                                or (in_old and in_new and old_meta != new_meta)
                            ):
                                continue
                            has_stored_raw = (sym, day) in stored_raw_pairs
                            has_observed_profile = (sym, day) in observed_profile_pairs
                            in_day_directory = (sym, day) in dir_member_pairs
                            affects_existing_cross_section = (
                                day in days_with_cross_section and in_day_directory
                            )
                            # S01：新增上市/新区间且尚无已存行情、该股无已证非UNKNOWN画像、
                            # 且未改变当日已有横截面有效名录分母：属于覆盖待核，不冒充RAW修订、不清无关历史。
                            if (
                                not in_old
                                and in_new
                                and not has_stored_raw
                                and not has_observed_profile
                                and not affects_existing_cross_section
                            ):
                                coverage_refresh_days.add(day)
                                continue
                            # 真实身份/上市段/分母变化：
                            identity_invalidated_days.add(day)
                            identity_invalidated_syms.add(sym)
                            if has_stored_raw:
                                raw_limit_sensitive_days.add(day)
                                raw_limit_sensitive_pairs.append((sym, day))
                            elif limit_rule_changed and has_observed_profile:
                                raw_limit_sensitive_days.add(day)
                else:
                    # S01：首次建立 basic 但库里已存在旧行情/派生会话：
                    # 严格分离 expected - stored（覆盖待核，如存量缺Bar/今日新股未采）与
                    # stored - expected（合法性待核，仅权威证据确证冲突才按实际依赖失效），
                    # 绝不使用 exp_syms ^ cur_syms，亦不把合法 UNKNOWN/缺证画像误判为孤儿错误。
                    cursor.execute(
                        """SELECT source_symbol, session_date
                           FROM stock.source_raw_daily
                           WHERE session_date = ANY(%s::date[])""",
                        (known_price_days,),
                    )
                    stored_by_day: dict[date, set[str]] = {}
                    for raw_sym, raw_day in cursor.fetchall():
                        if type(raw_day) is date and raw_sym:
                            stored_by_day.setdefault(raw_day, set()).add(str(raw_sym))
                    cursor.execute(
                        """SELECT source_symbol,
                                  target_session,
                                  target_bar_status,
                                  target_price_quality,
                                  price_window_status
                           FROM stock.source_symbol_price_profiles
                           WHERE target_session = ANY(%s::date[])""",
                        (known_price_days,),
                    )
                    observed_profiles_by_day: dict[date, set[str]] = {}
                    for prof_sym, prof_day, p_bar, p_qual, p_win in cursor.fetchall():
                        if (
                            type(prof_day) is date
                            and prof_sym
                            and _is_non_unknown_observed_profile(p_bar, p_qual, p_win)
                        ):
                            observed_profiles_by_day.setdefault(prof_day, set()).add(
                                str(prof_sym)
                            )
                    expected_eligible_by_day: dict[date, set[str]] = {}
                    for sym, rec in expected.items():
                        if (
                            rec[3] != "STOCK"
                            or rec[1] not in _A_SHARE_STOCK_BOARDS
                            or rec[7] == "CONFLICT_QUARANTINED"
                            or rec[5] is None
                        ):
                            continue
                        lo_idx = bisect_left(known_price_days, rec[5])
                        hi_idx = (
                            bisect_left(known_price_days, rec[6])
                            if rec[6] is not None
                            else len(known_price_days)
                        )
                        for day in known_price_days[lo_idx:hi_idx]:
                            expected_eligible_by_day.setdefault(day, set()).add(sym)
                    for day in known_price_days:
                        exp_syms = expected_eligible_by_day.get(day, set())
                        cur_syms = stored_by_day.get(day, set())
                        obs_prof_syms = observed_profiles_by_day.get(day, set())
                        # 1) expected - stored：覆盖待核集合（原缺Bar/新股未采）
                        coverage_gap_syms = exp_syms - cur_syms
                        if coverage_gap_syms:
                            coverage_refresh_days.add(day)
                            # 仅当无行情但已有宣称 OBSERVED/USABLE/TARGET_PRESENT 的异常孤儿画像时才计为真实研究冲突；
                            # 合法 UNKNOWN / 缺证画像不因缺 Bar 而被错误清理。
                            orphan_prof_syms = coverage_gap_syms & obs_prof_syms
                            for sym in sorted(orphan_prof_syms):
                                identity_invalidated_days.add(day)
                                identity_invalidated_syms.add(sym)
                                prev_d = confirmed_conflict_start_by_sym.get(sym)
                                if prev_d is None or day < prev_d:
                                    confirmed_conflict_start_by_sym[sym] = day
                        # 2) stored - expected：合法性待核集合（仅权威资料明确排除才确证冲突）
                        stored_extra_syms = cur_syms - exp_syms
                        for sym in sorted(stored_extra_syms):
                            rec = expected.get(sym)
                            if rec is None or rec[7] == "CONFLICT_QUARANTINED":
                                # basic 缺失该股或本身冲突隔离，证据不足：仅刷新覆盖质量，不盲清研究
                                coverage_refresh_days.add(day)
                                continue
                            confirmed_excluded = (
                                rec[3] != "STOCK"
                                or rec[1] not in _A_SHARE_STOCK_BOARDS
                                or (rec[5] is not None and day < rec[5])
                                or (rec[6] is not None and day >= rec[6])
                            )
                            if confirmed_excluded:
                                identity_invalidated_days.add(day)
                                identity_invalidated_syms.add(sym)
                                raw_limit_sensitive_days.add(day)
                                raw_limit_sensitive_pairs.append((sym, day))
                                prev_d = confirmed_conflict_start_by_sym.get(sym)
                                if prev_d is None or day < prev_d:
                                    confirmed_conflict_start_by_sym[sym] = day
                            else:
                                # 如 ipo_date 缺失等非排除态：仅刷新覆盖度，不臆断非法
                                coverage_refresh_days.add(day)

                dirty: tuple[date, ...] = ()
                if raw_limit_sensitive_pairs:
                    dirty = completeness_ledger.mark_qfq_exdiv_dirty_edges_in_cursor(
                        cursor,
                        dirty_symbol_dates=raw_limit_sensitive_pairs,
                        reason="BAOSTOCK_STOCK_BASIC_INTERVAL_CHANGED",
                    )
                all_refresh_days = sorted(
                    coverage_refresh_days | identity_invalidated_days
                )
                if all_refresh_days:
                    completeness_ledger.refresh_price_domain_completeness_in_cursor(
                        cursor,
                        sessions=all_refresh_days,
                        dirty_qfq_sessions=dirty,
                    )
                if identity_invalidated_days:
                    ordered_days = sorted(identity_invalidated_days)
                    from stock_a.storage.postgres.data_jobs_invalidation import (
                        invalidate_derived_for_raw_price_changes_in_cursor,
                    )

                    eff_cutoff = cutoff if type(cutoff) is date else ordered_days[-1]
                    early_changed_periods = _build_limit_identity_periods(
                        existing=existing,
                        expected=expected,
                        has_existing_rows=bool(existing_rows),
                        identity_invalidated_syms=identity_invalidated_syms,
                        confirmed_conflict_start_by_sym=confirmed_conflict_start_by_sym,
                    )
                    limit_identity_ready = bool(
                        early_changed_periods
                    ) and has_applied_migration(config, 126)
                    invalidation_report = invalidate_derived_for_raw_price_changes_in_cursor(
                        cursor,
                        changed_sessions=ordered_days,
                        raw_changed_sessions=sorted(raw_limit_sensitive_days),
                        changed_symbols=sorted(identity_invalidated_syms)
                        or structural_changed,
                        cutoff=eff_cutoff,
                        current_job_id=current_job_id,
                        max_unconfirmed_invalidation_days=effective_guard_days,
                        confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                        prior_deleted_sessions=prior_hist_arg,
                        limit_identity_periods=early_changed_periods
                        if limit_identity_ready
                        else None,
                    )

        if invalidation_report is None:
            changed_periods = _build_limit_identity_periods(
                existing=existing,
                expected=expected,
                has_existing_rows=bool(existing_rows),
                identity_invalidated_syms=identity_invalidated_syms,
                confirmed_conflict_start_by_sym=confirmed_conflict_start_by_sym,
            )
            if changed_periods and has_applied_migration(config, 126):
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    finalize_limit_invalidation_in_cursor,
                )
                from .limit_research import invalidate_limit_identity_revisions

                limit_rep = invalidate_limit_identity_revisions(
                    cursor, periods=changed_periods
                )
                if limit_rep.get("deleted_by_table") or limit_rep.get(
                    "invalidated_days_by_table"
                ):
                    eff_cutoff = (
                        cutoff
                        if type(cutoff) is date
                        else max(
                            (
                                d
                                for days in (
                                    limit_rep.get("invalidated_days_by_table") or {}
                                ).values()
                                for d in days
                                if type(d) is date
                            ),
                            default=date.today(),
                        )
                    )
                    invalidation_report = finalize_limit_invalidation_in_cursor(
                        cursor,
                        limit_reports=(limit_rep,),
                        cutoff=eff_cutoff,
                        current_job_id=current_job_id,
                        changed_symbols=sorted({sym for sym, _ in changed_periods}),
                        max_unconfirmed_invalidation_days=effective_guard_days,
                        confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                        prior_deleted_sessions=prior_hist_arg,
                        reason_message="证券主资料身份发生业务变化，涨停专题派生结果已失效。",
                        require_source_anchor=True,
                    )

    return {
        "status": "PERSISTED",
        "source_capture_id": source_capture_id,
        "row_count": len(normalized),
        "invalidation": invalidation_report,
    }


def _build_limit_identity_periods(
    *,
    existing: Mapping[str, tuple[Any, ...]],
    expected: Mapping[str, tuple[Any, ...]],
    has_existing_rows: bool,
    identity_invalidated_syms: set[str],
    confirmed_conflict_start_by_sym: Mapping[str, date],
) -> list[tuple[str, date | None]]:
    """S01：精准构造涨停专题身份失效区间，不将首次建basic或仅listing_status/新股未采价扩成全市场清史。"""
    if not has_existing_rows:
        return [
            (sym, start_day)
            for sym, start_day in sorted(confirmed_conflict_start_by_sym.items())
        ]
    identity_columns = (0, 1, 3, 5, 6, 7)
    changed_periods: list[tuple[str, date | None]] = []
    for symbol, values in expected.items():
        prior = existing.get(symbol)
        if prior is None:
            if symbol in identity_invalidated_syms:
                changed_periods.append((symbol, values[5]))
            continue
        differences = {
            index for index in identity_columns if values[index] != prior[index]
        }
        if not differences:
            continue
        if differences == {6}:
            starts = (prior[6], values[6])
        elif prior[5] != values[5] and prior[6] and values[5] and prior[6] <= values[5]:
            starts = (prior[6],)
        else:
            starts = (prior[5], values[5])
        changed_periods.append(
            (
                symbol,
                min((day for day in starts if day is not None), default=None),
            )
        )
    return changed_periods


def refresh_baostock_basic_names_completeness_in_cursor(cursor: Any) -> None:
    """仅以实际响应读回绑定验证当前展示名与主资料。"""
    cursor.execute(
        """SELECT max(captured_at) AT TIME ZONE 'Asia/Shanghai'
           FROM stock.source_baostock_stock_basic"""
    )
    clock = cursor.fetchone()[0]
    if clock is None:
        return
    day = clock.date()
    record = completeness_ledger.read_source_session_completeness_in_cursor(
        cursor,
        source_domain="BAOSTOCK_STOCK_BASIC",
        sessions=(day,),
    ).get(day)
    if (
        record is None
        or record["scope_capture_id"] is None
        or record["expected_entity_count"] is None
    ):
        return
    capture_id = record["scope_capture_id"]
    cursor.execute(
        """SELECT count(*),
                  count(*) FILTER (WHERE
                      b.field_quality='CONFLICT_QUARANTINED'
                      OR (b.security_type='STOCK' AND b.board IN ('MAIN_BOARD','GEM','STAR_BOARD','BEIJING_BOARD')
                          AND (b.code_name IS NULL OR btrim(b.code_name)=''
                               OR btrim(b.code_name) IS DISTINCT FROM n.display_name)))
           FROM stock.source_baostock_stock_basic b
           LEFT JOIN stock.source_symbol_display_names n ON n.source_symbol=b.source_symbol
           WHERE b.source_capture_id=%s
             AND (b.captured_at AT TIME ZONE 'Asia/Shanghai')::date=%s""",
        (capture_id, day),
    )
    actual, missing = cursor.fetchone()
    complete = actual == record["expected_entity_count"] and missing == 0
    completeness_ledger.upsert_source_session_completeness_in_cursor(
        cursor,
        source_domain="BAOSTOCK_STOCK_BASIC",
        session_date=day,
        completeness_status="COMPLETE" if complete else "INCOMPLETE",
        expected_entity_count=record["expected_entity_count"],
        actual_entity_count=actual - missing,
        scope_capture_id=capture_id,
        invalidated_reason=None
        if complete
        else "STOCK_BASIC_OR_DISPLAY_NAMES_INCOMPLETE",
    )


def normalize_baostock_session_directory_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    session_date: date,
    captured_at: datetime,
) -> tuple[dict[str, Any], ...]:
    """规范化 BaoStock query_all_stock(day=d) 返回的逐日全证券在市名录。"""
    if type(session_date) is not date:
        raise ValueError("INVALID_SESSION_DATE")
    if captured_at.tzinfo is None:
        raise ValueError("CAPTURED_AT_MUST_BE_TIMEZONE_AWARE")

    dedup: dict[str, dict[str, Any]] = {}
    for row in rows:
        parsed_sym = normalize_baostock_symbol(
            row.get("code") or row.get("source_symbol")
        )
        if parsed_sym is None:
            continue
        source_symbol, market, digits = parsed_sym
        board = classify_baostock_board(market, digits, security_type="STOCK")
        code_name = str(
            row.get("code_name") or row.get("session_code_name") or ""
        ).strip()
        raw_ts = str(
            row.get("tradeStatus")
            if "tradeStatus" in row
            else row.get("trade_status", "")
        ).strip()
        if raw_ts in {"1", "TRADING"}:
            trade_status = "TRADING"
        elif raw_ts in {"0", "SUSPENDED"}:
            trade_status = "SUSPENDED"
        else:
            trade_status = "UNKNOWN"

        normalized = {
            "session_date": session_date,
            "source_symbol": source_symbol,
            "market": market if market in _VALID_MARKETS else "OTHER",
            "board": board if board in _VALID_BOARDS else "OTHER",
            "session_code_name": code_name,
            "trade_status": trade_status,
            "captured_at": captured_at,
        }
        prev = dedup.get(source_symbol)
        if prev is not None and prev != normalized:
            raise ValueError(
                f"DUPLICATE_CONFLICTING_SESSION_DIRECTORY_SYMBOL:{session_date}:{source_symbol}"
            )
        dedup[source_symbol] = normalized
    return tuple(dedup[sym] for sym in sorted(dedup))


def persist_baostock_session_directory(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
    session_date: date,
    rows: Iterable[Mapping[str, Any]],
    complete_response: bool,
    captured_at: datetime | None = None,
    expected_members: Iterable[tuple[str, str]] | None = None,
    expected_symbols: Iterable[str] | None = None,
    cutoff: date | None = None,
    current_job_id: UUID | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
    prior_deleted_sessions: Iterable[date] | None = None,
) -> dict[str, Any]:
    """以完整的逐日供应方响应原子替换名录；不完整响应不触碰既有集合。"""
    if type(source_capture_id) is not int or source_capture_id <= 0:
        raise ValueError("INVALID_SOURCE_CAPTURE_ID")
    effective_guard_days = (
        max_unconfirmed_invalidation_days
        if max_unconfirmed_invalidation_days is not None or current_job_id is not None
        else 15
    )
    if type(complete_response) is not bool:
        raise ValueError("INVALID_SESSION_DIRECTORY_COMPLETENESS")
    if not complete_response:
        return {
            "status": "INCOMPLETE",
            "source_capture_id": source_capture_id,
            "session_date": session_date.isoformat()
            if type(session_date) is date
            else None,
            "row_count": 0,
            "database_write_attempted": False,
        }
    effective_captured_at = captured_at or datetime.now(timezone.utc)
    normalized = normalize_baostock_session_directory_rows(
        rows,
        session_date=session_date,
        captured_at=effective_captured_at,
    )
    if not normalized:
        raise ValueError("BAOSTOCK_SESSION_DIRECTORY_ROWS_EMPTY")

    response_members = None if expected_members is None else set(expected_members)
    normalized_members = {
        (item["source_symbol"], item["trade_status"]) for item in normalized
    }
    if response_members is not None and normalized_members != response_members:
        raise ValueError("名录规范化成员与已验证响应不一致")
    if response_members is None and expected_symbols is not None:
        expected_sym_set = {
            str(s).strip().upper() for s in expected_symbols if str(s or "").strip()
        }
        if expected_sym_set != {sym for sym, _ in normalized_members}:
            raise ValueError("名录规范化代码集合与已验证预期代码不一致")
        response_members = normalized_members

    def _verify_directory(cur: Any) -> None:
        cur.execute(
            """SELECT source_symbol,trade_status,source_capture_id
               FROM stock.source_baostock_session_directory WHERE session_date=%s""",
            (session_date,),
        )
        actual = cur.fetchall()
        if {(r[0], r[1], r[2]) for r in actual} != {
            (symbol, status, source_capture_id) for symbol, status in normalized_members
        }:
            raise ValueError("逐日名录在写事务内独立读回不一致")
        completeness_ledger.upsert_source_session_completeness_in_cursor(
            cur,
            source_domain="BAOSTOCK_UNIVERSE",
            session_date=session_date,
            completeness_status="COMPLETE"
            if response_members is not None
            else "INCOMPLETE",
            expected_entity_count=len(response_members)
            if response_members is not None
            else None,
            actual_entity_count=len(actual),
            invalidated_reason=None
            if response_members is not None
            else "UNIVERSE_RESPONSE_EVIDENCE_MISSING",
            scope_capture_id=source_capture_id
            if response_members is not None
            else None,
        )

    with _transaction(config, write=True, statement_timeout_ms=30000) as (_, cursor, _):
        cursor.execute(
            """SELECT source_symbol, market, board, session_code_name, trade_status
               FROM stock.source_baostock_session_directory
               WHERE session_date = %s""",
            (session_date,),
        )
        existing_rows = cursor.fetchall()
        expected = {
            item["source_symbol"]: (
                item["market"],
                item["board"],
                item["session_code_name"],
                item["trade_status"],
            )
            for item in normalized
        }
        existing = {row[0]: tuple(row[1:]) for row in existing_rows}
        if existing_rows:
            if existing == expected:
                cursor.executemany(
                    """UPDATE stock.source_baostock_session_directory
                          SET source_capture_id=%s, captured_at=%s
                        WHERE session_date=%s AND source_symbol=%s""",
                    [
                        (
                            source_capture_id,
                            item["captured_at"],
                            item["session_date"],
                            item["source_symbol"],
                        )
                        for item in normalized
                    ],
                )
                _verify_directory(cursor)
                return {
                    "status": "NO_CHANGE",
                    "source_capture_id": source_capture_id,
                    "session_date": session_date.isoformat(),
                    "row_count": len(normalized),
                }

        incoming_symbols = [item["source_symbol"] for item in normalized]
        cursor.execute(
            """DELETE FROM stock.source_baostock_session_directory
                WHERE session_date=%s AND NOT (source_symbol=ANY(%s::text[]))""",
            (session_date, incoming_symbols),
        )

        cursor.executemany(
            """INSERT INTO stock.source_baostock_session_directory (
                   source_capture_id, session_date, source_symbol, market,
                   board, session_code_name, trade_status, captured_at
               ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (session_date, source_symbol) DO UPDATE SET
                   source_capture_id = EXCLUDED.source_capture_id,
                   market = EXCLUDED.market,
                   board = EXCLUDED.board,
                   session_code_name = EXCLUDED.session_code_name,
                   trade_status = EXCLUDED.trade_status,
                   captured_at = EXCLUDED.captured_at""",
            [
                (
                    source_capture_id,
                    item["session_date"],
                    item["source_symbol"],
                    item["market"],
                    item["board"],
                    item["session_code_name"],
                    item["trade_status"],
                    item["captured_at"],
                )
                for item in normalized
            ],
        )
        _verify_directory(cursor)
        invalidation_report: dict[str, Any] | None = None
        affected = sorted(
            symbol
            for symbol in existing.keys() | expected.keys()
            if (old := existing.get(symbol)) is None
            or (new := expected.get(symbol)) is None
            or (old[:2], old[3]) != (new[:2], new[3])
        )
        if affected:
            dirty = completeness_ledger.mark_qfq_exdiv_dirty_edges_in_cursor(
                cursor,
                dirty_symbol_dates=[(symbol, session_date) for symbol in affected],
                reason="BAOSTOCK_DIRECTORY_STATUS_CHANGED",
            )
            completeness_ledger.refresh_price_domain_completeness_in_cursor(
                cursor,
                sessions=(session_date,),
                dirty_qfq_sessions=dirty,
            )
            should_invalidate_derived = bool(existing_rows)
            if not should_invalidate_derived:
                # D03：首次建立当日名录时，若库里已存在该日旧行情或旧派生事实，同样须按实际差异触发失效。
                cursor.execute(
                    """SELECT EXISTS (
                           SELECT 1 FROM stock.source_raw_daily WHERE session_date = %s
                       ) OR EXISTS (
                           SELECT 1 FROM stock.source_symbol_price_profiles WHERE target_session = %s
                       )""",
                    (session_date, session_date),
                )
                should_invalidate_derived = bool(cursor.fetchone()[0])
            limit_dir_ready = has_applied_migration(config, 126)
            limit_dir_handled = False
            if should_invalidate_derived:
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    invalidate_derived_for_raw_price_changes_in_cursor,
                )

                prior_hist_arg = (
                    {d for d in prior_deleted_sessions if type(d) is date}
                    if prior_deleted_sessions is not None
                    else None
                )
                eff_cutoff = cutoff if type(cutoff) is date else session_date
                invalidation_report = invalidate_derived_for_raw_price_changes_in_cursor(
                    cursor,
                    changed_sessions=(session_date,),
                    raw_changed_sessions=(session_date,),
                    changed_symbols=affected,
                    cutoff=eff_cutoff,
                    current_job_id=current_job_id,
                    max_unconfirmed_invalidation_days=effective_guard_days,
                    confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                    prior_deleted_sessions=prior_hist_arg,
                    limit_directory_sessions=(session_date,)
                    if limit_dir_ready
                    else None,
                )
                limit_dir_handled = limit_dir_ready
            if limit_dir_ready and not limit_dir_handled:
                from stock_a.storage.postgres.data_jobs_invalidation import (
                    finalize_limit_invalidation_in_cursor,
                )
                from .limit_research import invalidate_limit_directory_session

                limit_rep = invalidate_limit_directory_session(
                    cursor, session=session_date
                )
                if limit_rep.get("deleted_by_table") or limit_rep.get(
                    "invalidated_days_by_table"
                ):
                    prior_hist_arg = (
                        {d for d in prior_deleted_sessions if type(d) is date}
                        if prior_deleted_sessions is not None
                        else None
                    )
                    eff_cutoff = cutoff if type(cutoff) is date else session_date
                    invalidation_report = finalize_limit_invalidation_in_cursor(
                        cursor,
                        limit_reports=(limit_rep,),
                        cutoff=eff_cutoff,
                        current_job_id=current_job_id,
                        changed_symbols=affected,
                        max_unconfirmed_invalidation_days=effective_guard_days,
                        confirmed_invalidation_fingerprint=confirmed_invalidation_fingerprint,
                        prior_deleted_sessions=prior_hist_arg,
                        reason_message="逐日全A名录发生业务变化，涨停专题派生结果已失效。",
                        require_source_anchor=True,
                    )

    return {
        "status": "PERSISTED",
        "source_capture_id": source_capture_id,
        "session_date": session_date.isoformat(),
        "row_count": len(normalized),
        "invalidation": invalidation_report,
    }


def read_stock_basic_ipo_dates(
    config: Mapping[str, Any],
    *,
    source_capture_id: int | None = None,
) -> tuple[int | None, dict[str, date]]:
    """只读读取权威非冲突隔离的上市日期映射（用于限价 IPO 特殊期判定）。"""
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        if source_capture_id is not None:
            cursor.execute(
                """SELECT source_symbol, ipo_date
                   FROM stock.source_baostock_stock_basic
                   WHERE source_capture_id = %s
                     AND field_quality <> 'CONFLICT_QUARANTINED'
                     AND ipo_date IS NOT NULL""",
                (source_capture_id,),
            )
            return (
                source_capture_id,
                {str(sym): ipo for sym, ipo in cursor.fetchall()},
            )

        cursor.execute(
            """SELECT MAX(source_capture_id)
               FROM stock.source_baostock_stock_basic"""
        )
        row = cursor.fetchone()
        latest_capture_id = int(row[0]) if row and row[0] is not None else None
        if latest_capture_id is None:
            return (None, {})

        cursor.execute(
            """SELECT source_symbol, ipo_date
               FROM stock.source_baostock_stock_basic
               WHERE field_quality <> 'CONFLICT_QUARANTINED'
                 AND ipo_date IS NOT NULL"""
        )
        return (
            latest_capture_id,
            {str(sym): ipo for sym, ipo in cursor.fetchall()},
        )


def resolve_date_effective_universe(
    config: Mapping[str, Any],
    *,
    session_date: date,
    directory_capture_id: int | None = None,
    stock_basic_capture_id: int | None = None,
    research_eligible_only: bool = True,
) -> dict[str, Any]:
    """解析目标交易日的来源级 NON_PIT 日期有效全市场总体（绝不用当前名单回填历史）。

    规则：
    - 必须存在目标日 session_date 的 source_baostock_session_directory 事实，缺失返回 NOT_COMPUTED；
    - 结合 source_baostock_stock_basic（如有）执行半开区间 [ipo_date, out_date) 过滤：
      剔除 session_date < ipo_date 与 session_date >= out_date 的证券；
    - research_eligible_only=True 时仅保留 MAIN_BOARD / GEM / STAR_BOARD 普通股票（自动排除 B 股/指数/北交）。
    """
    if type(session_date) is not date:
        raise ValueError("INVALID_SESSION_DATE")

    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        if directory_capture_id is not None:
            cursor.execute(
                """SELECT source_symbol, market, board, session_code_name, trade_status, source_capture_id
                   FROM stock.source_baostock_session_directory
                   WHERE session_date = %s AND source_capture_id = %s
                   ORDER BY source_symbol""",
                (session_date, directory_capture_id),
            )
        else:
            cursor.execute(
                """SELECT source_symbol, market, board, session_code_name, trade_status, source_capture_id
                   FROM stock.source_baostock_session_directory
                   WHERE session_date = %s
                   ORDER BY source_symbol""",
                (session_date,),
            )
        dir_rows = cursor.fetchall()
        if not dir_rows:
            return {
                "status": "NOT_COMPUTED",
                "reason": "SESSION_DIRECTORY_NOT_AVAILABLE"
                if directory_capture_id is None
                else "SESSION_DIRECTORY_CAPTURE_EMPTY",
                "session_date": session_date.isoformat(),
                "directory_capture_id": directory_capture_id,
                "stock_basic_capture_id": None,
                "pit_status": "NON_PIT_RETROSPECTIVE",
                "members": (),
                "trade_status_by_symbol": {},
                "excluded_by_date_bounds": 0,
            }
        dir_cap = (
            directory_capture_id
            if directory_capture_id is not None
            else max(int(row[5]) for row in dir_rows)
        )

        if stock_basic_capture_id is not None:
            cursor.execute(
                """SELECT source_symbol, security_type, ipo_date, out_date, field_quality, source_capture_id
                   FROM stock.source_baostock_stock_basic
                   WHERE source_capture_id = %s""",
                (stock_basic_capture_id,),
            )
        else:
            cursor.execute(
                """SELECT source_symbol, security_type, ipo_date, out_date, field_quality, source_capture_id
                   FROM stock.source_baostock_stock_basic"""
            )
        basic_rows = cursor.fetchall()
        basic_cap: int | None = stock_basic_capture_id
        if basic_cap is None and basic_rows:
            basic_cap = max(int(row[5]) for row in basic_rows)

        basic_by_symbol: dict[str, tuple[str, date | None, date | None, str]] = {}
        for sym, sec_type, ipo_d, out_d, fq, _cap_id in basic_rows:
            basic_by_symbol[str(sym)] = (str(sec_type), ipo_d, out_d, str(fq))

    members: list[str] = []
    quarantined_symbols: list[str] = []
    partial_unknown_symbols: list[str] = []
    missing_basic_symbols: list[str] = []
    trade_status_by_symbol: dict[str, str] = {}
    excluded_by_date_bounds = 0
    for sym, _market, board, _name, trade_status, _dir_cap in dir_rows:
        symbol = str(sym)
        allowed_boards = (
            _RESEARCH_ELIGIBLE_BOARDS
            if research_eligible_only
            else _A_SHARE_STOCK_BOARDS
        )
        if board not in allowed_boards:
            continue
        basic_info = basic_by_symbol.get(symbol)
        if basic_info is not None:
            sec_type, ipo_d, out_d, fq = basic_info
            if sec_type != "STOCK":
                continue
            if fq == "CONFLICT_QUARANTINED":
                # R04/B02：目录已确证在市且研究板别/STOCK资格合法时，不因日期字段冲突静默缩小正式排名总体；
                # 冲突日期已清空为 NULL（不用于日期边界排除），并单列 quarantined_symbols 供下游质量摘要消费。
                quarantined_symbols.append(symbol)
            if fq == "PARTIAL_UNKNOWN":
                partial_unknown_symbols.append(symbol)
            if ipo_d is not None and session_date < ipo_d:
                excluded_by_date_bounds += 1
                continue
            if out_d is not None and session_date >= out_d:
                excluded_by_date_bounds += 1
                continue
        else:
            missing_basic_symbols.append(symbol)
        members.append(symbol)
        trade_status_by_symbol[symbol] = str(trade_status)

    return {
        "status": "AVAILABLE",
        "reason": None,
        "session_date": session_date.isoformat(),
        "directory_capture_id": dir_cap,
        "stock_basic_capture_id": basic_cap,
        "universe_capture_id": dir_cap,
        "pit_status": "NON_PIT_RETROSPECTIVE",
        "members": tuple(members),
        "member_count": len(members),
        "quarantined_symbols": tuple(quarantined_symbols),
        "partial_unknown_symbols": tuple(partial_unknown_symbols),
        "missing_basic_symbols": tuple(missing_basic_symbols),
        "trade_status_by_symbol": trade_status_by_symbol,
        "excluded_by_date_bounds": excluded_by_date_bounds,
    }


def read_baostock_stock_basic_scope(
    config: Mapping[str, Any], *, source_capture_id: int, cutoff: date
) -> tuple[dict[str, Any], ...]:
    """只读回精确BaoStock基本资料捕获的证券身份与规范化关键字段。"""
    if (
        type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(cutoff) is not date
    ):
        raise ValueError("BAOSTOCK_STOCK_BASIC_READ_SCOPE_INVALID")
    with _transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT b.source_symbol,b.market,b.board,b.security_type,
                      b.listing_status,b.ipo_date,b.out_date,b.field_quality
               FROM stock.source_baostock_stock_basic b
               JOIN stock.source_captures c ON c.capture_id=b.source_capture_id
               WHERE b.source_capture_id=%s AND c.provider='BAOSTOCK'
                 AND c.range_end_session<=%s
               ORDER BY b.source_symbol""",
            (source_capture_id, cutoff),
        )
        rows = cursor.fetchall()
    return tuple(
        {
            "source_symbol": str(row[0]),
            "market": str(row[1]),
            "board": str(row[2]),
            "security_type": str(row[3]),
            "listing_status": str(row[4]),
            "ipo_date": row[5],
            "out_date": row[6],
            "field_quality": str(row[7]),
        }
        for row in rows
    )


def read_baostock_session_directory_scope(
    config: Mapping[str, Any],
    *,
    source_capture_id: int,
    session_date: date,
    cutoff: date,
) -> tuple[dict[str, Any], ...]:
    """只读回指定捕获和官方会话的逐日BaoStock名录成员。"""
    if (
        type(source_capture_id) is not int
        or source_capture_id <= 0
        or type(session_date) is not date
        or type(cutoff) is not date
        or session_date > cutoff
    ):
        raise ValueError("BAOSTOCK_SESSION_DIRECTORY_READ_SCOPE_INVALID")
    with _transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT d.source_symbol,d.market,d.board,d.trade_status
               FROM stock.source_baostock_session_directory d
               JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
               WHERE d.source_capture_id=%s AND d.session_date=%s
                 AND d.session_date<=%s AND c.provider='BAOSTOCK'
                 AND c.range_start_session<=d.session_date
                 AND c.range_end_session>=d.session_date
                 AND c.range_end_session<=%s
               ORDER BY d.source_symbol""",
            (source_capture_id, session_date, cutoff, cutoff),
        )
        rows = cursor.fetchall()
    return tuple(
        {
            "source_symbol": str(row[0]),
            "market": str(row[1]),
            "board": str(row[2]),
            "trade_status": str(row[3]),
        }
        for row in rows
    )
