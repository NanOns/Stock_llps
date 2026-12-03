"""13 类正式 Cohort 评价、事件子行、T0 冻结与观察登记生产器（ALG-34 / §11.8）。"""

from __future__ import annotations

from datetime import date, datetime, timezone
from fractions import Fraction
from typing import Any, Mapping

from stock_a.domain.formal_cohort_registration import (
    ObservationBusinessKey,
    PriorEnrollment,
    RegistrationCandidate,
    build_observation_key_manifest,
    d0_admission_observation_subkey,
    d0_parent_detail_observation_subkey,
    d2_cohort_episode_keys,
    resolve_event_enrollment_transition,
    resolve_enrollment_transition,
    resolve_parent_scenario_cohort_state,
    resolve_primary_enrollment_transition,
)
from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.research.state import CONTRACT as D2_CONTRACT
from stock_a.research.state import Rules as D2Rules
from stock_a.storage.postgres.formal_cohort import (
    ALL_FORMAL_COHORT_RULES,
    FORMAL_SECTOR_RULES,
    FORMAL_STOCK_RULES,
    persist_formal_cohort_day,
)
from stock_a.storage.postgres.data_jobs import (
    check_d2_lifecycle_day_completion_in_cursor,
)
from stock_a.storage.postgres.source_raw import _transaction

_ROTATION_STATES = frozenset(
    {"PULSE", "IN", "ACCEPTED", "EXPANDING", "REACCELERATING", "FAILED", "OUT"}
)


def _to_fraction_pair(val: Any) -> tuple[int | None, int | None]:
    if val is None:
        return None, None
    try:
        f = Fraction(str(val))
        return int(f.numerator), int(f.denominator)
    except (TypeError, ValueError, ZeroDivisionError):
        return None, None


def _to_fraction_pair_from_parts(
    numerator: Any, denominator: Any
) -> tuple[int | None, int | None]:
    if numerator is None or denominator is None:
        return None, None
    try:
        den = Fraction(str(denominator))
        if den <= 0:
            return None, None
        value = Fraction(str(numerator)) / den
        return int(value.numerator), int(value.denominator)
    except (TypeError, ValueError, ZeroDivisionError):
        return None, None


def _capture_timestamp_rank(value: Any) -> tuple[int, float]:
    """以明确时区的捕获时间排序；缺失或无时区值不冒充较新时点。"""
    if not isinstance(value, datetime) or value.tzinfo is None:
        return (0, 0.0)
    return (1, value.astimezone(timezone.utc).timestamp())


def _or_reduce_states(states: list[str]) -> str:
    if any(s == "TRUE" for s in states):
        return "TRUE"
    if states and all(s == "FALSE" for s in states):
        return "FALSE"
    return "UNKNOWN"


def _observation_row(
    *,
    target_session: date,
    time_lane: str,
    rule_id: str,
    entity_type: str,
    entity_id: str,
    subkey: str,
    source_symbol: str | None,
    enrollment_kind: str,
    parent_observation_id: int | None,
    episode_id: str | None,
    event_id: str | None,
    linked_anchor_id: str | None,
    p0: tuple[int | None, int | None],
    p0_quality: str,
    coordinate_id: str | None,
    coordinate_quality: str,
    rps20: tuple[int | None, int | None],
    rps20_quality: str,
    pos60: tuple[int | None, int | None],
    pos60_quality: str,
    amount20: tuple[int | None, int | None],
    amount20_quality: str,
    industry_id: str | None,
    industry_quality: str,
    board_type: str | None,
    board_quality: str,
    is_st: bool | None,
    is_st_quality: str,
    safety_gate: bool | None,
    safety_gate_quality: str,
    identity_quality: str,
    source_available_at: datetime | None,
    first_captured_at: datetime | None,
    reasons: list[str],
    failure_level: tuple[int | None, int | None] = (None, None),
    failure_coordinate: str | None = None,
    failure_quality: str = "NOT_APPLICABLE",
) -> tuple[Any, ...]:
    return (
        target_session,
        time_lane,
        rule_id,
        entity_type,
        entity_id,
        subkey,
        source_symbol,
        enrollment_kind,
        parent_observation_id,
        episode_id,
        event_id,
        linked_anchor_id,
        p0[0],
        p0[1],
        coordinate_id,
        rps20[0],
        rps20[1],
        pos60[0],
        pos60[1],
        amount20[0],
        amount20[1],
        industry_id,
        board_type,
        is_st,
        safety_gate,
        source_available_at,
        first_captured_at,
        reasons,
        p0_quality,
        coordinate_quality,
        rps20_quality,
        pos60_quality,
        amount20_quality,
        industry_quality,
        safety_gate_quality,
        identity_quality,
        board_quality,
        is_st_quality,
        failure_level[0],
        failure_level[1],
        failure_coordinate,
        failure_quality,
    )


def _enrollment_transition(
    *,
    state: str,
    previous_state: str | None,
    history: tuple[str | None, int | None],
    event_birth: bool = False,
) -> tuple[str | None, int | None, list[str]]:
    """按已证前态与稳定Enrollment根生成ENTRY/LANDMARK/暂停/退出/re-entry。"""
    last_kind, root_id = history
    kind, parent_id, reasons = resolve_enrollment_transition(
        state=state,
        previous_state=previous_state,
        last_kind=last_kind,
        root_observation_id=root_id,
        event_birth=event_birth,
    )
    return kind, parent_id, list(reasons)


def _read_completed_directory_rows(
    cursor: Any, *, target_session: date, research_cutoff: date
) -> tuple[int | None, list[tuple[Any, ...]], str | None]:
    """从已完成名录任务的单一真实捕获读取目标日全代码集合（支持正常滚动窗口逐日完成证据）。"""
    cursor.execute(
        """SELECT d.source_capture_id, count(*)::bigint
           FROM stock.source_baostock_session_directory d
           JOIN stock.source_captures c ON c.capture_id=d.source_capture_id
           WHERE d.session_date=%s
             AND c.provider='BAOSTOCK'
             AND c.range_start_session<=%s
             AND c.range_end_session>=%s
             AND c.range_end_session<=%s
           GROUP BY d.source_capture_id""",
        (target_session, target_session, target_session, research_cutoff),
    )
    day_caps = [
        (int(r[0]), int(r[1]))
        for r in cursor.fetchall()
        if r[0] is not None and int(r[1]) > 0
    ]
    if not day_caps:
        return None, [], "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
    if len(day_caps) > 1:
        return None, [], "BAOSTOCK_SESSION_DIRECTORY_CAPTURE_AMBIGUOUS"
    capture_id, day_actual_cnt = day_caps[0]
    day_verified = False
    # 1) 优先核验逐日完成证据
    cursor.execute(
        """SELECT p.status,p.completed_at,p.expected_rows,p.verified_rows
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s
             AND p.business_table='stock.source_baostock_session_directory'
             AND p.source_capture_id=%s
             AND NOT (
                 p.status='NO_CHANGE'
                 AND p.completed_at IS NULL
                 AND p.expected_rows IS NULL
             )
           ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
           LIMIT 1""",
        (target_session, capture_id),
    )
    day_prog = cursor.fetchone()
    if (
        day_prog is not None
        and str(day_prog[0]) in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
        and day_prog[1] is not None
        and day_prog[2] is not None
        and day_prog[3] is not None
        and int(day_prog[2]) == int(day_prog[3])
        and int(day_prog[2]) == day_actual_cnt
    ):
        day_verified = True
    else:
        # 2) 兼容既有未被滚动替换的历史整窗累计完成证据
        cursor.execute(
            """SELECT p.target_session,p.expected_rows,p.verified_rows,
                      c.range_start_session,c.range_end_session,c.requested_symbol_count
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               JOIN stock.source_captures c ON c.capture_id=p.source_capture_id
               WHERE p.target_session<=%s
                 AND p.business_table='stock.source_baostock_session_directory'
                 AND p.source_capture_id=%s
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
                 AND p.expected_rows IS NOT NULL
                 AND p.verified_rows=p.expected_rows
               ORDER BY p.target_session DESC,
                        COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
               LIMIT 1""",
            (research_cutoff, capture_id),
        )
        win_prog = cursor.fetchone()
        if win_prog is not None and win_prog[0] >= target_session:
            _, _, _, official_sessions = _load_calendar(research_cutoff)
            range_start, range_end, req_cnt = win_prog[3], win_prog[4], win_prog[5]
            span_sessions = tuple(
                day for day in official_sessions if range_start <= day <= range_end
            )
            if (
                req_cnt is not None
                and int(req_cnt) == len(span_sessions)
                and target_session in span_sessions
            ):
                cursor.execute(
                    """SELECT count(*) FROM stock.source_baostock_session_directory
                       WHERE source_capture_id=%s AND session_date BETWEEN %s AND %s
                         AND session_date<=%s""",
                    (capture_id, range_start, range_end, research_cutoff),
                )
                if int(cursor.fetchone()[0] or 0) == int(win_prog[1]):
                    day_verified = True
    if not day_verified:
        return None, [], "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
    cursor.execute(
        """SELECT source_symbol,market,board,session_code_name,trade_status
           FROM stock.source_baostock_session_directory
           WHERE session_date=%s AND source_capture_id=%s
           ORDER BY source_symbol""",
        (target_session, capture_id),
    )
    rows = list(cursor.fetchall())
    if not rows or len(rows) != day_actual_cnt:
        return None, [], "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
    return int(capture_id), rows, None


def _read_completed_stock_basic(
    cursor, *, research_cutoff: date
) -> tuple[int | None, dict[str, tuple[Any, ...]]]:
    """只读取研究截止内已完成的最近stock_basic捕获，值仍按NON_PIT解释。"""
    cursor.execute(
        """SELECT DISTINCT ON (p.source_capture_id)
                  p.source_capture_id,p.expected_rows,p.verified_rows,p.status,
                  p.completed_at,c.validated_at,c.range_end_session
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           JOIN stock.source_captures c ON c.capture_id=p.source_capture_id
           WHERE p.target_session<=%s
             AND p.business_table='stock.source_baostock_stock_basic'
             AND p.source_capture_id IS NOT NULL
             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
             AND p.completed_at IS NOT NULL
             AND c.provider='BAOSTOCK'
             AND c.range_end_session IS NOT NULL
             AND c.range_end_session<=%s
           ORDER BY p.source_capture_id,COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC""",
        (research_cutoff, research_cutoff),
    )
    candidates = [
        row for row in cursor.fetchall() if row[1] is not None and row[2] is not None
    ]
    candidates.sort(
        key=lambda row: (
            _capture_timestamp_rank(row[5]),
            _capture_timestamp_rank(row[4]),
        ),
        reverse=True,
    )
    for (
        capture_id,
        expected,
        verified,
        _status,
        completed_at,
        _validated_at,
        _range_end,
    ) in candidates:
        if int(expected) != int(verified) or completed_at is None:
            continue
        cursor.execute(
            """SELECT source_symbol,security_type,ipo_date,out_date,field_quality
               FROM stock.source_baostock_stock_basic WHERE source_capture_id=%s
               ORDER BY source_symbol""",
            (capture_id,),
        )
        rows = cursor.fetchall()
        if len(rows) == int(expected):
            selected_rows = list(rows)
            selected_rank = (
                _capture_timestamp_rank(_validated_at),
                _capture_timestamp_rank(completed_at),
            )
            for peer in candidates:
                peer_rank = (
                    _capture_timestamp_rank(peer[5]),
                    _capture_timestamp_rank(peer[4]),
                )
                if peer[0] == capture_id or peer_rank != selected_rank:
                    continue
                cursor.execute(
                    """SELECT source_symbol,security_type,ipo_date,out_date,field_quality
                       FROM stock.source_baostock_stock_basic WHERE source_capture_id=%s
                       ORDER BY source_symbol""",
                    (peer[0],),
                )
                peer_rows = list(cursor.fetchall())
                if len(peer_rows) == int(peer[1]) and peer_rows != selected_rows:
                    return None, {}
            return int(capture_id), {str(row[0]): tuple(row[1:]) for row in rows}
    return None, {}


def _completed_day_fact_table(
    cursor: Any, *, business_table: str, target_session: date, date_column: str
) -> bool:
    if (business_table, date_column) not in {
        ("stock.source_pool_seed_day_facts", "target_session"),
        ("stock.r03_sector_native_day_facts", "trade_date"),
        ("stock.r03_sector_rotation_board_day_facts", "trade_date"),
    }:
        raise ValueError("正式Cohort完成态查询表不在白名单中")
    cursor.execute(
        """SELECT p.status,p.expected_rows,p.verified_rows,p.completed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s AND p.business_table=%s
             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
             AND p.completed_at IS NOT NULL
           ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
           LIMIT 1""",
        (target_session, business_table),
    )
    progress = cursor.fetchone()
    if (
        progress is None
        or progress[1] is None
        or progress[2] is None
        or int(progress[1]) != int(progress[2])
    ):
        return False
    cursor.execute(
        f"SELECT count(*) FROM {business_table} WHERE {date_column}=%s",
        (target_session,),
    )
    return int(cursor.fetchone()[0] or 0) == int(progress[1])


def _read_tdx_board_catalog_in_cursor(
    cursor: Any, *, target_session: date, research_cutoff: date | None = None
) -> list[tuple[str, str]]:
    """只用完整TDX任务进度绑定的精确snapshot枚举板块，不取MAX(snapshot_id)。"""
    cursor.execute(
        """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                  p.expected_rows,p.verified_rows,p.status,p.completed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s
             AND p.business_table='stock.tdx_sector_members'
             AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
             AND p.completed_at IS NOT NULL
           ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
           LIMIT 1""",
        (target_session,),
    )
    progress = cursor.fetchone()
    if progress is None:
        # 初始化回看历史输出日时，TDX成员快照按研究截止日采集一次并由该日与历史日共用；
        # 仅回退到同截止日内已完整核验的最近一笔 COMPLETED TDX 进度（仍做成员总数读回核验）。
        cutoff_bound = (
            research_cutoff if research_cutoff is not None else target_session
        )
        cursor.execute(
            """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                      p.expected_rows,p.verified_rows,p.status,p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session>=%s
                 AND p.target_session<=%s
                 AND p.business_table='stock.tdx_sector_members'
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE')
                 AND p.completed_at IS NOT NULL
                 AND p.industry_snapshot_id IS NOT NULL
                 AND p.concept_snapshot_id IS NOT NULL
                 AND p.expected_rows IS NOT NULL
                 AND p.verified_rows IS NOT NULL
                 AND p.expected_rows=p.verified_rows
               ORDER BY p.target_session ASC,
                        COALESCE(p.updated_at,j.updated_at) DESC,
                        p.job_id DESC
               LIMIT 1""",
            (target_session, cutoff_bound),
        )
        progress = cursor.fetchone()
    if (
        progress is None
        or progress[0] is None
        or progress[1] is None
        or progress[2] is None
        or progress[3] is None
        or int(progress[2]) != int(progress[3])
    ):
        return []
    cursor.execute(
        """SELECT count(*) FROM stock.tdx_sector_members m
           JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
           WHERE c.snapshot_id=ANY(%s::bigint[])""",
        ([int(progress[0]), int(progress[1])],),
    )
    if int(cursor.fetchone()[0] or 0) != int(progress[2]):
        return []
    from stock_a.sources.tdx.sector_members import EXCLUDED_NON_CONCEPT_GN_BOARD_IDS

    cursor.execute(
        """SELECT DISTINCT board_kind,board_native_id
           FROM stock.tdx_sector_catalog
           WHERE snapshot_id=ANY(%s::bigint[])
             AND NOT (board_kind='CONCEPT' AND board_native_id=ANY(%s::text[]))
           ORDER BY board_kind,board_native_id""",
        (
            [int(progress[0]), int(progress[1])],
            sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS),
        ),
    )
    return [(str(row[0]), str(row[1])) for row in cursor.fetchall()]


def produce_formal_cohort_day(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    time_lane: str = "H",
    first_captured_at: datetime | None = None,
    source_available_at: datetime | None = None,
    selected_rules: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    """基于 PG 已存 R02/R03/R04 正式上游生产 13 类正式 Cohort 评价与 T0 冻结登记。"""
    if target_session > research_cutoff:
        raise ValueError("正式Cohort目标日不得晚于研究截止日")
    if time_lane not in {"H", "L", "LATE"}:
        raise ValueError("time_lane 必须为 H/L/LATE")
    if time_lane in {"L", "LATE"} and (
        first_captured_at is None or source_available_at is None
    ):
        raise ValueError("L/LATE观察必须提供已验证来源可用时刻和首次实际捕获时刻")
    if time_lane in {"L", "LATE"} and (
        first_captured_at.tzinfo is None
        or source_available_at.tzinfo is None
        or source_available_at > first_captured_at
    ):
        raise ValueError("L/LATE观察时间必须带时区且来源可用不晚于首次捕获")
    calendar_data, _, calendar_revision, calendar_sessions = _load_calendar(
        research_cutoff
    )
    calendar_id = str(calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
    target_calendar, _, _, _ = _load_calendar(target_session)
    d2_rule_identity = D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity
    if target_session not in calendar_sessions:
        raise ValueError("目标日不在官方交易日历中")
    t_idx = calendar_sessions.index(target_session)
    prev_session = calendar_sessions[t_idx - 1] if t_idx > 0 else None

    target_rules = tuple(
        ALL_FORMAL_COHORT_RULES if selected_rules is None else selected_rules
    )
    if (
        not target_rules
        or len(set(target_rules)) != len(target_rules)
        or any(rule not in ALL_FORMAL_COHORT_RULES for rule in target_rules)
    ):
        raise ValueError("正式Cohort规则范围必须为有效且不重复的注册规则")
    want_stock = any(r in FORMAL_STOCK_RULES for r in target_rules)
    want_sector = any(r in FORMAL_SECTOR_RULES for r in target_rules)

    with _transaction(config, write=False, statement_timeout_ms=30000) as (
        _,
        cursor,
        _,
    ):
        raw_stocks: list[tuple[Any, ...]] = []
        universe_by_symbol: dict[str, tuple[str, str, str, str]] = {}
        seed_by_symbol: dict[str, tuple[Any, ...]] = {}
        d2_primary_by_symbol: dict[str, tuple[Any, ...]] = {}
        d2_states_by_symbol: dict[str, list[tuple[Any, ...]]] = {}
        d2_episode_meta_by_id: dict[str, tuple[Any, ...]] = {}
        admission_by_key: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
        pb_cont_by_key: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
        pb_cont_scenario_by_key: dict[tuple[str, str], tuple[str, str | None]] = {}
        pb_cont_admission_by_key: dict[tuple[str, str], tuple[Any, ...]] = {}
        profile_by_symbol: dict[str, tuple[Any, ...]] = {}
        cross_by_symbol: dict[str, tuple[Any, ...]] = {}
        industry_by_symbol: dict[str, str] = {}
        industry_quality_by_symbol: dict[str, str] = {}
        seed_day_complete = False
        d2_day_complete = False
        stock_scope_incomplete: str | None = None
        incomplete_rules: set[str] = set()

        if want_stock:
            directory_capture_id, directory_rows, directory_error = (
                _read_completed_directory_rows(
                    cursor,
                    target_session=target_session,
                    research_cutoff=research_cutoff,
                )
            )
            if directory_error:
                stock_scope_incomplete = directory_error
                if not want_sector:
                    return {
                        "status": "NOT_COMPUTED",
                        "reason_code": directory_error,
                        "target_session": target_session.isoformat(),
                        "rule_count": len(target_rules),
                        "persisted_rule_ids": [],
                        "incomplete_rule_ids": sorted(target_rules),
                        "incomplete_reasons_by_rule": {
                            rule_id: (directory_error,) for rule_id in target_rules
                        },
                        "eligible_source_count": 0,
                        "isolated_source_count": 0,
                    }
                directory_rows = []
                incomplete_rules.update(
                    rule for rule in FORMAL_STOCK_RULES if rule in target_rules
                )
            _basic_capture_id, basic_by_symbol = _read_completed_stock_basic(
                cursor, research_cutoff=research_cutoff
            )
            cursor.execute(
                """SELECT source_symbol, board, raw_is_st_value, raw_is_st_quality,
                          qfq_close, qfq_close_quality, qfq_source_capture_id, source_capture_id
                   FROM stock.source_raw_daily
                   WHERE session_date=%s
                   ORDER BY source_symbol""",
                (target_session,),
            )
            raw_by_symbol = {str(row[0]): row for row in cursor.fetchall()}
            for (
                sym,
                market,
                directory_board,
                _code_name,
                _trade_status,
            ) in directory_rows:
                symbol = str(sym)
                board = str(directory_board)
                raw = raw_by_symbol.get(symbol)
                basic = basic_by_symbol.get(symbol)
                security_type, ipo_date, out_date, basic_quality = (
                    basic if basic is not None else (None, None, None, None)
                )
                if (
                    basic_quality == "OBSERVED"
                    and security_type is not None
                    and security_type != "STOCK"
                ):
                    universe_status = "EXCLUDED"
                    entity_id = f"EXCLUDED:{symbol}"
                    identity_quality = "UNKNOWN"
                elif board == "BEIJING_BOARD" or symbol.startswith("BJ."):
                    universe_status = "EXCLUDED"
                    entity_id = f"EXCLUDED:{symbol}"
                    identity_quality = "UNKNOWN"
                elif board not in ("MAIN_BOARD", "GEM", "STAR_BOARD"):
                    universe_status = "UNMAPPED_UNKNOWN"
                    entity_id = f"UNMAPPED:{symbol}"
                    identity_quality = "UNKNOWN"
                elif str(market) not in {"SH", "SZ"}:
                    universe_status = "UNMAPPED_UNKNOWN"
                    entity_id = f"UNMAPPED:{symbol}"
                    identity_quality = "UNKNOWN"
                elif (
                    basic_quality == "OBSERVED"
                    and ipo_date is not None
                    and target_session < ipo_date
                ) or (
                    basic_quality == "OBSERVED"
                    and out_date is not None
                    and target_session >= out_date
                ):
                    universe_status = "EXCLUDED"
                    entity_id = f"EXCLUDED:{symbol}"
                    identity_quality = "UNKNOWN"
                elif (
                    basic_quality == "OBSERVED"
                    and security_type == "STOCK"
                    and ipo_date is not None
                    and target_session >= ipo_date
                    and (out_date is None or target_session < out_date)
                ):
                    # 按 §11.8 唯一代码级 NON_PIT 描述性研究口径：
                    # 承认合法 BaoStock 基础资料、实际上市期间与无冲突沪深来源代码作为描述性身份。
                    universe_status = "ELIGIBLE"
                    entity_id = symbol
                    identity_quality = "OBSERVED"
                else:
                    universe_status = "UNMAPPED_UNKNOWN"
                    entity_id = f"UNMAPPED:{symbol}"
                    identity_quality = "UNKNOWN"
                universe_by_symbol[symbol] = (
                    universe_status,
                    entity_id,
                    board,
                    identity_quality,
                )
                if raw is None:
                    raw_stocks.append(
                        (symbol, board, None, "UNKNOWN", None, "UNKNOWN", None, None)
                    )
                else:
                    raw_stocks.append(
                        (
                            symbol,
                            board,
                            raw[2],
                            raw[3],
                            raw[4],
                            raw[5],
                            raw[6],
                            raw[7],
                        )
                    )
            price_capture_ids = sorted(
                {
                    int(capture_id)
                    for row in raw_stocks
                    for capture_id in (row[6], row[7])
                    if capture_id is not None
                }
            )
            capture_clock_by_id: dict[int, tuple[Any, ...]] = {}
            if price_capture_ids:
                cursor.execute(
                    """SELECT capture_id,read_started_at,source_available_at,source_time_quality
                       FROM stock.source_captures WHERE capture_id=ANY(%s::bigint[])""",
                    (price_capture_ids,),
                )
                capture_clock_by_id = {
                    int(row[0]): tuple(row[1:]) for row in cursor.fetchall()
                }

            cursor.execute(
                """SELECT source_symbol, formal_seed_state, formal_seed_reasons,
                          safety_state, safety_reasons, formal_universe_state,
                          formal_universe_reason, source_capture_id
                   FROM stock.source_pool_seed_day_facts
                   WHERE target_session=%s
                     AND producer_version='SOURCE_POOL_SEED_CORE_PROFILE_R2'""",
                (target_session,),
            )
            for r in cursor.fetchall():
                seed_by_symbol[r[0]] = r

            seed_day_complete = _completed_day_fact_table(
                cursor,
                business_table="stock.source_pool_seed_day_facts",
                target_session=target_session,
                date_column="target_session",
            )
            if not seed_day_complete:
                seed_by_symbol.clear()

            d2_completion = check_d2_lifecycle_day_completion_in_cursor(
                cursor,
                target_session=target_session,
                calendar_id=calendar_id,
                rule_identity=d2_rule_identity,
            )
            d2_day_complete = bool(d2_completion.get("is_complete"))

            admission_capture_id = None
            cursor.execute(
                """SELECT p.source_capture_id,p.expected_rows,p.verified_rows
                   FROM stock.data_job_progress p
                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                   WHERE p.target_session=%s
                     AND p.business_table='stock.source_d0_formal_admission_day_facts'
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND p.completed_at IS NOT NULL
                     AND p.source_capture_id IS NOT NULL
                     AND p.expected_rows IS NOT NULL
                     AND p.verified_rows=p.expected_rows
                   ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                   LIMIT 1""",
                (target_session,),
            )
            admission_progress = cursor.fetchone()
            if admission_progress is not None:
                candidate_capture = int(admission_progress[0])
                cursor.execute(
                    """SELECT count(*) FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session, candidate_capture),
                )
                if int(cursor.fetchone()[0] or 0) == int(admission_progress[1]):
                    admission_capture_id = candidate_capture

            cursor.execute(
                """SELECT entity_id, primary_status, primary_reason, primary_episode_id
                   FROM stock.d2_primary_episode_day_facts
                   WHERE session_date=%s AND entity_type='STOCK'
                     AND calendar_id=%s AND rule_identity=%s""",
                (target_session, calendar_id, d2_rule_identity),
            )
            for r in cursor.fetchall():
                sym = r[0].split(":", 1)[-1] if ":" in r[0] else r[0]
                d2_primary_by_symbol[sym] = r

            cursor.execute(
                """SELECT entity_id, episode_id, effective_eligibility_value,
                          effective_eligibility_quality, effective_bucket,
                          display_maturity, tracking, exit_ordinal,exit_reason,
                          validity_value,validity_quality,health_quality
                   FROM stock.d2_episode_day_states
                   WHERE session_date=%s AND entity_type='STOCK'
                     AND calendar_id=%s AND rule_identity=%s""",
                (target_session, calendar_id, d2_rule_identity),
            )
            for r in cursor.fetchall():
                sym = r[0].split(":", 1)[-1] if ":" in r[0] else r[0]
                d2_states_by_symbol.setdefault(sym, []).append(r)
            episode_ids = sorted(
                {str(row[1]) for rows in d2_states_by_symbol.values() for row in rows}
            )
            if episode_ids:
                cursor.execute(
                    """SELECT episode_id,entity_id,event_id,parent_episode_id,
                              linked_anchor_id,failure_level_numerator,
                              failure_level_denominator,failure_coordinate,birth_session,
                              scenario
                       FROM stock.d2_episodes
                       WHERE entity_type='STOCK' AND episode_id=ANY(%s::text[])
                       ORDER BY episode_id""",
                    (episode_ids,),
                )
                d2_episode_meta_by_id = {
                    str(row[0]): tuple(row) for row in cursor.fetchall()
                }

            if admission_capture_id is not None:
                cursor.execute(
                    """SELECT source_symbol,scenario,raw_state,admission_status,
                              admission_reason,event_id,linked_anchor_id,
                              failure_level_numerator,failure_level_denominator,
                              failure_coordinate,prior_episode_id
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                       ORDER BY source_symbol,scenario,event_id""",
                    (target_session, admission_capture_id),
                )
                for r in cursor.fetchall():
                    admission_by_key.setdefault((str(r[0]), str(r[1])), []).append(r)

            pb_cont_rules = set(target_rules) & {
                "STOCK_D0_STRONG_PULLBACK",
                "STOCK_D0_TREND_CONTINUE",
            }
            if pb_cont_rules:
                pb_cont_scenarios = ("STRONG_PULLBACK", "TREND_CONTINUE")
                expected_pb_keys = {
                    (str(symbol), scenario)
                    for symbol in seed_by_symbol
                    for scenario in pb_cont_scenarios
                }
                pb_scenario_capture_id: int | None = None
                pb_scenario_expected_rows: int | None = None
                cursor.execute(
                    """SELECT p.source_capture_id,p.expected_rows,p.verified_rows,
                              p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session=%s
                         AND p.stage_code='STATIC_RESEARCH'
                         AND p.business_table='stock.source_d0_scenario_day_facts'
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.source_capture_id IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                         AND p.completed_at IS NOT NULL
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session,),
                )
                pb_scenario_progress = cursor.fetchone()
                if pb_scenario_progress is not None:
                    (
                        candidate_capture_id,
                        candidate_expected_rows,
                        candidate_verified_rows,
                        candidate_completed_at,
                    ) = pb_scenario_progress
                    if (
                        type(candidate_capture_id) is int
                        and candidate_capture_id > 0
                        and candidate_expected_rows is not None
                        and int(candidate_expected_rows)
                        == int(candidate_verified_rows or -1)
                        and candidate_completed_at is not None
                    ):
                        pb_scenario_capture_id = candidate_capture_id
                        pb_scenario_expected_rows = int(candidate_expected_rows)

                pb_scenario_rows: list[tuple[Any, ...]] = []
                pb_scenario_scope_complete = False
                if (
                    pb_scenario_capture_id is not None
                    and pb_scenario_expected_rows is not None
                    and seed_day_complete
                    and bool(seed_by_symbol)
                ):
                    cursor.execute(
                        """SELECT count(*)
                           FROM stock.source_d0_scenario_day_facts
                           WHERE target_session=%s AND source_capture_id=%s
                             AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN')""",
                        (target_session, pb_scenario_capture_id),
                    )
                    total_scenario_rows = int(cursor.fetchone()[0] or 0)
                    cursor.execute(
                        """SELECT provider,range_start_session,range_end_session,
                                  price_coordinates,source_time_quality,source_clock_role,
                                  source_available_at,unit_contract_version
                           FROM stock.source_captures
                           WHERE capture_id=%s AND range_end_session<=%s""",
                        (pb_scenario_capture_id, research_cutoff),
                    )
                    capture = cursor.fetchone()
                    cursor.execute(
                        """SELECT id,source_symbol,scenario,source_count,
                                  source_capture_id,scenario_state,scenario_reason,
                                  source_time_quality,source_clock_role,
                                  source_available_at,price_coordinate,calendar_id,
                                  calendar_revision,research_mode
                           FROM stock.source_d0_scenario_day_facts
                           WHERE target_session=%s AND source_capture_id=%s
                             AND scenario=ANY(%s::text[])
                           ORDER BY source_symbol,scenario""",
                        (
                            target_session,
                            pb_scenario_capture_id,
                            list(pb_cont_scenarios),
                        ),
                    )
                    pb_scenario_rows = cursor.fetchall()
                    actual_pb_keys = {
                        (str(row[1]), str(row[2])) for row in pb_scenario_rows
                    }
                    pb_scenario_scope_complete = bool(
                        capture is not None
                        and capture[0] == "BAOSTOCK"
                        and d2_day_complete
                        and capture[1] is not None
                        and capture[1] <= target_session
                        and capture[2] is not None
                        and capture[2] >= target_session
                        # D0进度绑定目标日真实价格捕获；RAW与QFQ允许各自捕获，
                        # 不要求同一个捕获同时声明两种坐标。
                        and "FORWARD_ADJUSTED" in (capture[3] or ())
                        and set(capture[3] or ())
                        <= {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
                        and capture[4] == "NON_PIT_OBSERVED"
                        and capture[5] == "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
                        and capture[6] is None
                        and bool(capture[7])
                        and total_scenario_rows == pb_scenario_expected_rows
                        and len(actual_pb_keys) == len(pb_scenario_rows)
                        and actual_pb_keys == expected_pb_keys
                        and all(
                            row[2] in pb_cont_scenarios
                            and type(row[4]) is int
                            and row[4] == pb_scenario_capture_id
                            and int(row[3]) == len(seed_by_symbol)
                            and row[5] in {"TRUE", "FALSE", "UNKNOWN"}
                            and row[7] == "NON_PIT_OBSERVED"
                            and row[8] == "BAOSTOCK_QUERY_CAPTURED_NON_PIT"
                            and row[9] is None
                            and row[10] == "FORWARD_ADJUSTED"
                            and row[11] == calendar_id
                            and row[12] == target_calendar["revision"]
                            and row[13] == "NON_PIT_EXPLORATORY"
                            for row in pb_scenario_rows
                        )
                    )

                if pb_scenario_scope_complete:
                    raw_id_by_pb_key = {
                        (str(row[1]), str(row[2])): int(row[0])
                        for row in pb_scenario_rows
                    }
                    pb_cont_scenario_by_key.update(
                        {
                            (str(row[1]), str(row[2])): (
                                str(row[5]),
                                str(row[6]) if row[6] is not None else None,
                            )
                            for row in pb_scenario_rows
                        }
                    )
                    cursor.execute(
                        """SELECT raw_fact_id,source_symbol,scenario,source_capture_id,
                                  raw_state,admission_status,admission_reason,event_id,
                                  linked_anchor_id,failure_level_numerator,
                                  failure_level_denominator,failure_coordinate,
                                  prior_episode_id
                           FROM stock.source_d0_formal_admission_day_facts
                           WHERE target_session=%s AND source_capture_id=%s
                             AND scenario=ANY(%s::text[])
                           ORDER BY source_symbol,scenario""",
                        (
                            target_session,
                            pb_scenario_capture_id,
                            list(pb_cont_scenarios),
                        ),
                    )
                    pb_formal_rows = cursor.fetchall()
                    expected_pb_admission_keys = {
                        (raw_id_by_pb_key[key], key[0], key[1])
                        for key in expected_pb_keys
                    }
                    actual_pb_admission_keys = {
                        (int(row[0]), str(row[1]), str(row[2]))
                        for row in pb_formal_rows
                    }
                    pb_admission_scope_complete = (
                        len(actual_pb_admission_keys) == len(pb_formal_rows)
                        and actual_pb_admission_keys == expected_pb_admission_keys
                        and all(
                            row[3] == pb_scenario_capture_id
                            and row[4]
                            == pb_cont_scenario_by_key[(str(row[1]), str(row[2]))][0]
                            and row[5]
                            in {"READY", "BLOCKED", "NOT_READY", "NOT_REQUIRED"}
                            and (
                                row[4] == "TRUE"
                                and row[5] in {"READY", "BLOCKED", "NOT_READY"}
                                or row[4] == "FALSE"
                                and row[5] == "NOT_REQUIRED"
                                or row[4] == "UNKNOWN"
                                and row[5] == "NOT_READY"
                            )
                            for row in pb_formal_rows
                        )
                    )
                    if pb_admission_scope_complete:
                        for row in pb_formal_rows:
                            key = (str(row[1]), str(row[2]))
                            pb_cont_admission_by_key[key] = (
                                row[1],
                                row[2],
                                row[4],
                                row[5],
                                row[6],
                                row[7],
                                row[8],
                                row[9],
                                row[10],
                                row[11],
                                row[12],
                            )
                else:
                    pb_admission_scope_complete = False
                if not pb_scenario_scope_complete or not pb_admission_scope_complete:
                    incomplete_rules.update(pb_cont_rules)

            cursor.execute(
                """SELECT source_symbol, scenario, parent_episode_id, peak_event_id,
                          peak_ordinal_key, raw_state, admission_status, admission_reason,
                          event_id, linked_anchor_id, failure_level_numerator,
                          failure_level_denominator, failure_coordinate
                   FROM stock.d0_parent_scenario_detail_facts
                   WHERE target_session=%s
                   ORDER BY source_symbol, scenario, parent_episode_id, peak_ordinal_key""",
                (target_session,),
            )
            for r in cursor.fetchall():
                pb_cont_by_key.setdefault((r[0], r[1]), []).append(r)

            cursor.execute(
                """SELECT source_symbol, pos60_exact_numerator, pos60_exact_denominator,
                          pos60_quality, liquidity_mean20_exact_numerator,
                          liquidity_mean20_exact_denominator, liquidity_mean20_quality
                   FROM stock.source_symbol_price_profiles
                   WHERE target_session=%s""",
                (target_session,),
            )
            for r in cursor.fetchall():
                profile_by_symbol[r[0]] = r

            cursor.execute(
                """SELECT source_symbol, rps20_exact, rps20_quality
                   FROM stock.source_cross_section_day_facts
                   WHERE target_session=%s""",
                (target_session,),
            )
            for r in cursor.fetchall():
                cross_by_symbol[r[0]] = r

            # 承认个股自身唯一合法 TDX 主行业（不因 LOO support_status 为 NA/UNKNOWN 或无关缺行业记录阻断）
            cursor.execute(
                """SELECT target_entity_id,primary_industry_id,support_status
                   FROM stock.r03_sector_loo_support_facts
                   WHERE trade_date=%s AND board_kind='INDUSTRY'""",
                (target_session,),
            )
            industry_rows_by_symbol: dict[str, list[tuple[Any, ...]]] = {}
            for entity_id, ind_id, support_status in cursor.fetchall():
                sym = str(entity_id).split(":", 1)[-1]
                industry_rows_by_symbol.setdefault(sym, []).append(
                    (ind_id, support_status)
                )
            for sym, rows in industry_rows_by_symbol.items():
                ids = {str(row[0]) for row in rows if row[0] is not None}
                if len(ids) == 1:
                    industry_by_symbol[sym] = next(iter(ids))
                    industry_quality_by_symbol[sym] = "NON_PIT"
                else:
                    industry_quality_by_symbol[sym] = "UNKNOWN"

            # 兜底：若 T0 当日存在实际采集且在截止前可取得的 TDX 行业快照，为缺失个股补齐唯一行业（绝不为无快照历史日伪造）
            cursor.execute(
                """SELECT snapshot_id
                   FROM stock.tdx_sector_source_snapshots
                   WHERE source_kind='TDX_TDXHY_CFG'
                     AND observed_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')
                     AND (
                         (observed_at AT TIME ZONE 'Asia/Shanghai')::date = %s
                         OR snapshot_id IN (
                             SELECT p.industry_snapshot_id
                             FROM stock.data_job_progress p
                             WHERE p.target_session=%s
                               AND p.business_table='stock.tdx_sector_members'
                               AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                               AND p.industry_snapshot_id IS NOT NULL
                         )
                     )
                   ORDER BY observed_at DESC, snapshot_id DESC
                   LIMIT 1""",
                (research_cutoff, target_session, target_session),
            )
            t0_ind_snap = cursor.fetchone()
            if t0_ind_snap is not None:
                cursor.execute(
                    """SELECT m.source_symbol, m.board_native_id
                       FROM stock.tdx_sector_members m
                       JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                       WHERE c.snapshot_id=%s
                         AND m.board_kind='INDUSTRY'
                         AND m.membership_quality='OBSERVED_SOURCE_RELATION'
                         AND LEFT(m.source_symbol, 3) <> 'BJ.'""",
                    (int(t0_ind_snap[0]),),
                )
                snap_ind_by_sym: dict[str, set[str]] = {}
                for sym_v, bid_v in cursor.fetchall():
                    if sym_v and bid_v:
                        snap_ind_by_sym.setdefault(str(sym_v), set()).add(str(bid_v))
                for sym_v, bids in snap_ind_by_sym.items():
                    if sym_v not in industry_by_symbol:
                        if len(bids) == 1:
                            industry_by_symbol[sym_v] = next(iter(bids))
                            industry_quality_by_symbol[sym_v] = "NON_PIT"
                        else:
                            industry_quality_by_symbol[sym_v] = "UNKNOWN"

        native_sectors: list[tuple[Any, ...]] = []
        rotation_by_board: dict[tuple[str, str], tuple[Any, ...]] = {}
        rotation_episode_meta_by_id: dict[int, tuple[Any, ...]] = {}
        rotation_parent_rule_by_episode: dict[str, str] = {}
        rotation_day_complete = False
        rotation_prior_state_by_id: dict[int, tuple[str, bool, str | None]] = {}
        if want_sector:
            native_complete = _completed_day_fact_table(
                cursor,
                business_table="stock.r03_sector_native_day_facts",
                target_session=target_session,
                date_column="trade_date",
            )
            rotation_complete = _completed_day_fact_table(
                cursor,
                business_table="stock.r03_sector_rotation_board_day_facts",
                target_session=target_session,
                date_column="trade_date",
            )
            rotation_day_complete = rotation_complete
            catalog_keys = _read_tdx_board_catalog_in_cursor(
                cursor,
                target_session=target_session,
                research_cutoff=research_cutoff,
            )
            cursor.execute(
                """SELECT board_kind, board_id, safety_state, prewatch_raw_state,
                          warm_raw_state, confirmed_raw_state,
                          prewatch_raw_reason, warm_raw_reason, confirmed_raw_reason
                   FROM stock.r03_sector_native_day_facts
                   WHERE trade_date=%s
                   ORDER BY board_kind, board_id""",
                (target_session,),
            )
            native_rows = cursor.fetchall()

            cursor.execute(
                """SELECT board_kind,board_id,episode_id,rotation_state,reason_code
                   FROM stock.r03_sector_rotation_board_day_facts
                   WHERE trade_date=%s ORDER BY board_kind,board_id""",
                (target_session,),
            )
            for r in cursor.fetchall():
                rotation_by_board[(r[0], r[1])] = r

            # Native/Rotation结果是待评价的子集，不能反推T0完整板块总体。
            # 无已证明TDX目录时仅局部阻断六类板块规则，允许同批独立股票规则继续。
            all_board_keys = set(catalog_keys)
            if not all_board_keys:
                incomplete_rules.update(FORMAL_SECTOR_RULES)
            native_by_board = {(str(row[0]), str(row[1])): row for row in native_rows}
            for board_key in sorted(all_board_keys):
                native = native_by_board.get(board_key)
                if native is None or not native_complete:
                    native_sectors.append(
                        (
                            board_key[0],
                            board_key[1],
                            "UNKNOWN",
                            "UNKNOWN",
                            "UNKNOWN",
                            "UNKNOWN",
                            "R03_NATIVE_FACT_NOT_COMPUTED"
                            if not native_complete
                            else "R03_NATIVE_BOARD_FACT_MISSING",
                            "R03_NATIVE_FACT_NOT_COMPUTED"
                            if not native_complete
                            else "R03_NATIVE_BOARD_FACT_MISSING",
                            "R03_NATIVE_FACT_NOT_COMPUTED"
                            if not native_complete
                            else "R03_NATIVE_BOARD_FACT_MISSING",
                        )
                    )
                else:
                    native_sectors.append(native)
                if not rotation_complete:
                    existing_rotation = rotation_by_board.get(board_key)
                    rotation_by_board[board_key] = (
                        board_key[0],
                        board_key[1],
                        existing_rotation[2] if existing_rotation else None,
                        "UNKNOWN",
                        "R03_ROTATION_FACT_NOT_COMPUTED",
                    )
                elif board_key not in rotation_by_board:
                    rotation_by_board[board_key] = (
                        board_key[0],
                        board_key[1],
                        None,
                        "UNKNOWN",
                        "R03_ROTATION_FACT_NOT_COMPUTED"
                        if not rotation_complete
                        else "R03_ROTATION_BOARD_FACT_MISSING",
                    )
            rotation_ids = sorted(
                {
                    int(row[2])
                    for row in rotation_by_board.values()
                    if row[2] is not None
                }
            )
            if rotation_ids:
                cursor.execute(
                    """SELECT id,episode_key,board_kind,board_id,t0_session,
                              parent_episode_id,left_censored
                       FROM stock.r03_sector_rotation_episodes
                       WHERE id=ANY(%s::bigint[]) ORDER BY id""",
                    (rotation_ids,),
                )
                rotation_episode_meta_by_id = {
                    int(row[0]): tuple(row) for row in cursor.fetchall()
                }
                parent_rotation_ids = sorted(
                    {
                        int(meta[5])
                        for meta in rotation_episode_meta_by_id.values()
                        if meta[5] is not None
                    }
                )
                missing_parent_ids = [
                    episode_id
                    for episode_id in parent_rotation_ids
                    if episode_id not in rotation_episode_meta_by_id
                ]
                if missing_parent_ids:
                    cursor.execute(
                        """SELECT id,episode_key,board_kind,board_id,t0_session,
                                  parent_episode_id,left_censored
                           FROM stock.r03_sector_rotation_episodes
                           WHERE id=ANY(%s::bigint[]) ORDER BY id""",
                        (missing_parent_ids,),
                    )
                    rotation_episode_meta_by_id.update(
                        {int(row[0]): tuple(row) for row in cursor.fetchall()}
                    )
                parent_days = {
                    meta[4]
                    for episode_id, meta in rotation_episode_meta_by_id.items()
                    if episode_id in parent_rotation_ids and meta[4] is not None
                }
                for parent_day in parent_days:
                    if not _completed_day_fact_table(
                        cursor,
                        business_table="stock.r03_sector_rotation_board_day_facts",
                        target_session=parent_day,
                        date_column="trade_date",
                    ):
                        continue
                    cursor.execute(
                        """SELECT f.episode_id,f.rotation_state
                           FROM stock.r03_sector_rotation_board_day_facts f
                           JOIN stock.r03_sector_rotation_episodes e
                             ON e.id=f.episode_id
                            AND e.board_kind=f.board_kind AND e.board_id=f.board_id
                            AND e.t0_session=f.trade_date
                           WHERE f.trade_date=%s AND f.episode_id=ANY(%s::bigint[])
                           ORDER BY f.episode_id""",
                        (
                            parent_day,
                            [
                                episode_id
                                for episode_id in parent_rotation_ids
                                if rotation_episode_meta_by_id.get(
                                    episode_id, (None,) * 5
                                )[4]
                                == parent_day
                            ],
                        ),
                    )
                    for episode_id, rotation_state in cursor.fetchall():
                        parent_rule = {
                            "ACCEPTED": "ROTATION_ACCEPTED",
                            "EXPANDING": "ROTATION_EXPANDING",
                            "REACCELERATING": "ROTATION_REACCELERATING",
                        }.get(str(rotation_state))
                        if parent_rule:
                            rotation_parent_rule_by_episode[str(episode_id)] = (
                                parent_rule
                            )

        # 恢复最近已证规则状态和原始Enrollment根；不以ID大小代替业务时间。
        prev_eval_state: dict[tuple[str, str, str], str] = {}
        if target_rules:
            cursor.execute(
                """SELECT DISTINCT ON (rule_id,entity_type,entity_id)
                          rule_id,entity_type,entity_id,state,target_session
                   FROM stock.formal_cohort_evaluations
                   WHERE target_session<%s AND rule_id=ANY(%s::text[])
                   ORDER BY rule_id,entity_type,entity_id,target_session DESC""",
                (target_session, list(target_rules)),
            )
            for r_id, e_type, e_id, state, state_day in cursor.fetchall():
                if state_day != prev_session:
                    prev_eval_state[(r_id, e_type, e_id)] = "UNKNOWN"
                else:
                    prev_eval_state[(r_id, e_type, e_id)] = str(state)

        enrollment_history: dict[
            tuple[str, str, str, str], tuple[str | None, int | None]
        ] = {}
        cursor.execute(
            """WITH latest AS (
                    SELECT DISTINCT ON (rule_id,entity_type,entity_id,observation_sub_key)
                           rule_id,entity_type,entity_id,observation_sub_key,t0_session,
                           id,enrollment_kind,
                           episode_id,event_id,linked_anchor_id,source_symbol,
                           t0_failure_level_numerator,t0_failure_level_denominator,
                           t0_failure_level_coordinate,t0_failure_level_quality
                    FROM stock.formal_research_observations
                    WHERE t0_session<%s AND time_lane=%s
                      AND rule_id=ANY(%s::text[])
                    ORDER BY rule_id,entity_type,entity_id,observation_sub_key,t0_session DESC
                ), roots AS (
                    SELECT DISTINCT ON (rule_id,entity_type,entity_id,observation_sub_key)
                           rule_id,entity_type,entity_id,observation_sub_key,id,t0_session
                    FROM stock.formal_research_observations
                    WHERE t0_session<%s AND time_lane=%s
                      AND rule_id=ANY(%s::text[])
                      AND enrollment_kind IN ('ENTRY','REENTRY','FIRST_OBSERVED_LEFT_CENSORED')
                    ORDER BY rule_id,entity_type,entity_id,observation_sub_key,t0_session DESC
                )
                SELECT l.rule_id,l.entity_type,l.entity_id,l.observation_sub_key,
                       l.t0_session,l.enrollment_kind,r.id,r.t0_session,
                       l.id,l.episode_id,l.event_id,
                       l.linked_anchor_id,l.source_symbol,l.t0_failure_level_numerator,
                       l.t0_failure_level_denominator,l.t0_failure_level_coordinate,
                       l.t0_failure_level_quality
                FROM latest l LEFT JOIN roots r
                  USING (rule_id,entity_type,entity_id,observation_sub_key)""",
            (
                target_session,
                time_lane,
                list(target_rules),
                target_session,
                time_lane,
                list(target_rules),
            ),
        )
        for (
            rule_id,
            entity_type,
            entity_id,
            subkey,
            last_session,
            last_kind,
            root_id,
            root_session,
            last_id,
            last_episode_id,
            last_event_id,
            last_anchor_id,
            last_symbol,
            failure_num,
            failure_den,
            failure_coordinate,
            failure_quality,
        ) in cursor.fetchall():
            enrollment_history[(rule_id, entity_type, entity_id, subkey)] = (
                str(last_kind),
                int(root_id) if root_id is not None else None,
                {
                    "id": int(last_id),
                    "t0_session": last_session,
                    "root_t0_session": root_session,
                    "episode_id": last_episode_id,
                    "event_id": last_event_id,
                    "linked_anchor_id": last_anchor_id,
                    "source_symbol": last_symbol,
                    "failure_level": (failure_num, failure_den),
                    "failure_coordinate": failure_coordinate,
                    "failure_quality": failure_quality,
                },
            )
        parent_root_candidates: dict[tuple[str, str, str], set[int]] = {}
        for (
            rule_id,
            entity_type,
            entity_id,
            _subkey,
        ), history in enrollment_history.items():
            fact = history[2]
            parent_episode_id = (
                fact.get("episode_id") if isinstance(fact, Mapping) else None
            )
            if parent_episode_id is None or history[1] is None:
                continue
            parent_root_candidates.setdefault(
                (entity_type, entity_id, str(parent_episode_id)), set()
            ).add(int(history[1]))
        parent_root_by_episode = {
            key: next(iter(root_ids))
            for key, root_ids in parent_root_candidates.items()
            if len(root_ids) == 1
        }
        parent_rule_root_candidates: dict[tuple[str, str, str, str], set[int]] = {}
        for key, history in enrollment_history.items():
            episode_id = history[2].get("episode_id")
            if episode_id is not None and history[1] is not None:
                parent_rule_root_candidates.setdefault(
                    (key[0], key[1], key[2], str(episode_id)), set()
                ).add(int(history[1]))
        parent_root_by_rule_episode = {
            key: next(iter(root_ids))
            for key, root_ids in parent_rule_root_candidates.items()
            if len(root_ids) == 1
        }
        parent_episode_scenarios: dict[str, str] = {}
        d2_parent_ids = sorted(
            {
                str(episode[3])
                for episode in d2_episode_meta_by_id.values()
                if episode[3] is not None
            }
        )
        if d2_parent_ids:
            cursor.execute(
                """SELECT episode_id,scenario FROM stock.d2_episodes
                   WHERE entity_type='STOCK' AND episode_id=ANY(%s::text[])
                   ORDER BY episode_id""",
                (d2_parent_ids,),
            )
            parent_episode_scenarios = {
                str(row[0]): str(row[1]) for row in cursor.fetchall()
            }

        def parent_enrollment_root(
            *,
            entity_type: str,
            entity_id: str,
            parent_episode_id: Any,
            current_rule_id: str,
        ) -> int | None:
            parent_text = str(parent_episode_id)
            if entity_type == "STOCK":
                scenario = parent_episode_scenarios.get(parent_text)
                scenario_rule = {
                    "LAUNCH_CONFIRM": "STOCK_D0_LAUNCH_CONFIRM",
                    "RECOVERY_TURN": "STOCK_D0_RECOVERY_TURN",
                    "STRONG_PULLBACK": "STOCK_D0_STRONG_PULLBACK",
                    "TREND_CONTINUE": "STOCK_D0_TREND_CONTINUE",
                    "CORE_EARLY": "STOCK_WARM",
                }.get(scenario)
                if scenario_rule is None:
                    return None
                return parent_root_by_rule_episode.get(
                    (scenario_rule, entity_type, entity_id, parent_text)
                )
            if entity_type in {"INDUSTRY", "CONCEPT"}:
                rotation_rule = rotation_parent_rule_by_episode.get(parent_text)
                if rotation_rule is None:
                    return None
                return parent_root_by_rule_episode.get(
                    (rotation_rule, entity_type, entity_id, parent_text)
                )
            rule_root = parent_root_by_rule_episode.get(
                (current_rule_id, entity_type, entity_id, parent_text)
            )
            if rule_root is not None:
                return rule_root
            return parent_root_by_episode.get((entity_type, entity_id, parent_text))

        if want_sector and rotation_day_complete:
            prior_rotation_ids = sorted(
                {
                    int(str(history[2].get("episode_id")))
                    for key, history in enrollment_history.items()
                    if key[0].startswith("ROTATION_")
                    and key[1] in {"INDUSTRY", "CONCEPT"}
                    and history[2].get("episode_id") is not None
                    and str(history[2].get("episode_id")).isascii()
                    and str(history[2].get("episode_id")).isdecimal()
                }
            )
            if prior_rotation_ids:
                cursor.execute(
                    """SELECT episode_id,rotation_state,stale,reason_code
                       FROM stock.r03_sector_rotation_day_states
                       WHERE trade_date=%s AND episode_id=ANY(%s::bigint[])
                       ORDER BY episode_id""",
                    (target_session, prior_rotation_ids),
                )
                rotation_prior_state_by_id = {
                    int(row[0]): (str(row[1]), bool(row[2]), row[3])
                    for row in cursor.fetchall()
                }

    evaluations: list[tuple[Any, ...]] = []
    subrows_by_eval_key: dict[tuple[str, str, str], list[tuple[Any, ...]]] = {}
    observations: list[tuple[Any, ...]] = []

    # 1. 评估股票 7 类规则
    for (
        sym,
        board,
        raw_is_st_val,
        raw_is_st_qual,
        qfq_close,
        qfq_qual,
        qfq_cap,
        raw_cap,
    ) in raw_stocks:
        is_st = (
            (raw_is_st_val == "1")
            if raw_is_st_qual == "OBSERVED" and raw_is_st_val in ("0", "1")
            else None
        )
        cap_id = qfq_cap or raw_cap
        seed = seed_by_symbol.get(sym)
        u_status, entity_id, _market, identity_quality = universe_by_symbol.get(
            sym,
            ("UNMAPPED_UNKNOWN", f"UNMAPPED:{sym}", "UNKNOWN", "UNKNOWN"),
        )

        for rule_id in target_rules:
            if rule_id not in FORMAL_STOCK_RULES or rule_id in incomplete_rules:
                continue
            observation_specs: list[dict[str, Any]] = []
            if u_status == "EXCLUDED":
                eval_state, reasons, ev_cnt = (
                    "FALSE",
                    ["BOARD_EXCLUDED_FROM_FORMAL_STOCK_COHORT"],
                    0,
                )
            elif rule_id == "STOCK_SEED":
                if seed is None:
                    eval_state, reasons, ev_cnt = (
                        "UNKNOWN",
                        ["SEED_FACT_NOT_COMPUTED"],
                        0,
                    )
                else:
                    eval_state = seed[1] or "UNKNOWN"
                    reasons = list(seed[2] or ())
                    ev_cnt = 1 if eval_state == "TRUE" else 0
                    if eval_state == "TRUE":
                        observation_specs.append(
                            {
                                "subkey": "PRIMARY",
                                "episode_id": None,
                                "event_id": None,
                                "linked_anchor_id": None,
                                "failure_level": (None, None),
                                "failure_coordinate": None,
                                "failure_quality": "NOT_APPLICABLE",
                                "event_birth": False,
                            }
                        )
            elif rule_id in ("STOCK_WARM", "STOCK_CONFIRMED"):
                eps = d2_states_by_symbol.get(sym, [])
                primary = d2_primary_by_symbol.get(sym)
                if not d2_day_complete:
                    eval_state, reasons, ev_cnt = (
                        "UNKNOWN",
                        ["D2_LIFECYCLE_NOT_COMPLETE"],
                        0,
                    )
                elif primary is None:
                    eval_state, reasons, ev_cnt = (
                        "UNKNOWN",
                        ["D2_SYMBOL_PRIMARY_NOT_COMPUTED"],
                        0,
                    )
                elif primary[1] == "UNKNOWN":
                    eval_state, reasons, ev_cnt = (
                        "UNKNOWN",
                        [str(primary[2] or "D2_PRIMARY_UNKNOWN")],
                        0,
                    )
                elif primary[1] == "SELECTED" and not eps:
                    eval_state, reasons, ev_cnt = (
                        "UNKNOWN",
                        ["D2_SELECTED_EPISODE_DAY_STATE_MISSING"],
                        0,
                    )
                else:
                    matched_eps = d2_cohort_episode_keys(
                        rule_id=rule_id,
                        episode_state_rows=eps,
                    )
                    unknown_eps = [
                        e
                        for e in eps
                        if e[3] != "OBSERVED"
                        or e[2] is None
                        or (e[2] is True and e[4] is None)
                        or e[10] != "OBSERVED"
                        or e[9] not in {"VALID", "INVALIDATED"}
                        or e[6] not in {"ACTIVE", "PAUSED", "CLOSED", "FOLLOWUP"}
                        or e[5] not in {"SEED", "PREWATCH", "WARM", "CONFIRMED", "NONE"}
                    ]
                    if matched_eps:
                        eval_state, reasons, ev_cnt = "TRUE", [], len(matched_eps)
                        for state in matched_eps:
                            episode = d2_episode_meta_by_id.get(str(state[1]))
                            if episode is None:
                                continue
                            observation_specs.append(
                                {
                                    "subkey": str(episode[0]),
                                    "episode_id": str(episode[0]),
                                    "parent_episode_id": episode[3],
                                    "event_id": episode[2],
                                    "linked_anchor_id": episode[4],
                                    "failure_level": _to_fraction_pair_from_parts(
                                        episode[5], episode[6]
                                    ),
                                    "failure_coordinate": episode[7],
                                    "failure_quality": "OBSERVED"
                                    if all(
                                        value is not None
                                        for value in _to_fraction_pair_from_parts(
                                            episode[5], episode[6]
                                        )
                                    )
                                    and episode[7]
                                    else "UNKNOWN",
                                    "event_birth": episode[8] == target_session,
                                }
                            )
                        if len(observation_specs) < len(matched_eps):
                            eval_state, reasons = (
                                "UNKNOWN",
                                ["D2_EPISODE_IDENTITY_NOT_PROVEN"],
                            )
                    elif unknown_eps:
                        eval_state, reasons, ev_cnt = (
                            "UNKNOWN",
                            ["D2_ELIGIBILITY_UNKNOWN"],
                            0,
                        )
                    else:
                        eval_state, reasons, ev_cnt = "FALSE", ["D2_BUCKET_NOT_MET"], 0
            elif rule_id in ("STOCK_D0_LAUNCH_CONFIRM", "STOCK_D0_RECOVERY_TURN"):
                scen = (
                    "LAUNCH_CONFIRM"
                    if rule_id == "STOCK_D0_LAUNCH_CONFIRM"
                    else "RECOVERY_TURN"
                )
                admissions = admission_by_key.get((sym, scen), [])
                raw_states = {str(row[2]) for row in admissions}
                raw_state = (
                    next(iter(raw_states)) if len(raw_states) == 1 else "UNKNOWN"
                )
                if not admissions:
                    if raw_state == "FALSE":
                        eval_state, reasons, ev_cnt = (
                            "FALSE",
                            ["D0_RAW_SCENARIO_FALSE"],
                            0,
                        )
                    elif raw_state == "UNKNOWN":
                        eval_state, reasons, ev_cnt = (
                            "UNKNOWN",
                            ["D0_RAW_SCENARIO_UNKNOWN_OR_MISSING"],
                            0,
                        )
                    else:
                        eval_state, reasons, ev_cnt = (
                            "UNKNOWN",
                            ["D0_ADMISSION_NOT_COMPUTED"],
                            0,
                        )
                else:
                    admission_states: list[str] = []
                    ready_count = 0
                    for adm in admissions:
                        adm_status = str(adm[3])
                        if adm_status == "READY":
                            sub_state = "TRUE"
                            ready_count += 1
                            event_id = adm[5]
                            episode_matches = [
                                item
                                for item in d2_episode_meta_by_id.values()
                                if item[2] == event_id
                                and str(item[1]).split(":", 1)[-1] == sym
                                and (adm[10] is None or item[3] == adm[10])
                            ]
                            episode = (
                                episode_matches[0]
                                if len(episode_matches) == 1
                                else None
                            )
                            failure_pair = _to_fraction_pair_from_parts(adm[7], adm[8])
                            failure_coordinate = adm[9]
                            if episode is not None:
                                failure_pair = _to_fraction_pair_from_parts(
                                    episode[5], episode[6]
                                )
                                failure_coordinate = episode[7]
                            observation_specs.append(
                                {
                                    "subkey": d0_admission_observation_subkey(event_id),
                                    "episode_id": str(episode[0]) if episode else None,
                                    "parent_episode_id": episode[3]
                                    if episode
                                    else adm[10],
                                    "event_id": event_id,
                                    "linked_anchor_id": adm[6],
                                    "failure_level": failure_pair,
                                    "failure_coordinate": failure_coordinate,
                                    "failure_quality": "OBSERVED"
                                    if all(value is not None for value in failure_pair)
                                    and failure_coordinate
                                    else "UNKNOWN",
                                    "event_birth": episode[8] == target_session
                                    if episode is not None
                                    else True,
                                }
                            )
                            subrows_by_eval_key.setdefault(
                                (rule_id, "STOCK", entity_id), []
                            ).append(
                                (
                                    target_session,
                                    rule_id,
                                    entity_id,
                                    str(event_id or f"{scen}:READY"),
                                    adm[10],
                                    None,
                                    adm[5],
                                    adm[6],
                                    "TRUE",
                                    adm_status,
                                    [],
                                    adm[7],
                                    adm[8],
                                    adm[9],
                                )
                            )
                        elif adm_status == "NOT_REQUIRED" and raw_state == "FALSE":
                            sub_state = "FALSE"
                        elif adm_status == "BLOCKED":
                            sub_state = "FALSE"
                        elif adm_status == "NOT_READY":
                            sub_state = "UNKNOWN"
                        else:
                            sub_state = "UNKNOWN"
                        admission_states.append(sub_state)
                    eval_state = _or_reduce_states(admission_states)
                    reasons = (
                        []
                        if eval_state == "TRUE"
                        else [str(admissions[0][4] or "D0_ADMISSION_UNKNOWN")]
                    )
                    ev_cnt = ready_count
            else:
                scen = (
                    "STRONG_PULLBACK"
                    if rule_id == "STOCK_D0_STRONG_PULLBACK"
                    else "TREND_CONTINUE"
                )
                details = pb_cont_by_key.get((sym, scen), [])
                summary = pb_cont_scenario_by_key.get((sym, scen))
                admission = pb_cont_admission_by_key.get((sym, scen))
                if summary is None or admission is None:
                    eval_state, reasons, ev_cnt = (
                        "UNKNOWN",
                        ["PB_CONT_TOTAL_OR_ADMISSION_NOT_COMPUTED"],
                        0,
                    )
                else:
                    formal_raw_state, scenario_reason = summary
                    total_admission_status = str(admission[3])
                    total_admission_reason = str(admission[4] or "")
                    resolution = resolve_parent_scenario_cohort_state(
                        total_raw_state=formal_raw_state,
                        total_admission_status=total_admission_status,
                        detail_facts=tuple(
                            (str(row[5]), str(row[6])) for row in details
                        ),
                    )
                    if resolution.incomplete:
                        incomplete_rules.add(rule_id)
                    sub_list: list[tuple[Any, ...]] = []
                    ready_cnt = 0
                    for d, sub_state in zip(
                        details, resolution.detail_states, strict=True
                    ):
                        # (source_symbol, scenario, parent_episode_id, peak_event_id, peak_ordinal_key,
                        #  raw_state, admission_status, admission_reason, event_id, linked_anchor_id,
                        #  failure_level_numerator, failure_level_denominator, failure_coordinate)
                        (
                            p_ep,
                            pk_ev,
                            pk_ord,
                            raw_state,
                            admission_status,
                            admission_reason,
                            ev_id,
                            lnk_id,
                            f_num,
                            f_den,
                            f_coord,
                        ) = d[2:]
                        admission_status = str(admission_status)
                        sub_key = d0_parent_detail_observation_subkey(
                            p_ep, pk_ord, ev_id
                        )
                        if sub_state == "TRUE":
                            ready_cnt += 1
                            child_matches = [
                                episode
                                for episode in d2_episode_meta_by_id.values()
                                if episode[2] == ev_id
                                and str(episode[1]).split(":", 1)[-1] == sym
                                and episode[3] == p_ep
                            ]
                            child_episode = (
                                child_matches[0] if len(child_matches) == 1 else None
                            )
                            observation_specs.append(
                                {
                                    "subkey": sub_key,
                                    "episode_id": str(child_episode[0])
                                    if child_episode
                                    else None,
                                    "parent_episode_id": str(p_ep),
                                    "event_id": ev_id,
                                    "linked_anchor_id": lnk_id,
                                    "failure_level": _to_fraction_pair_from_parts(
                                        child_episode[5] if child_episode else f_num,
                                        child_episode[6] if child_episode else f_den,
                                    ),
                                    "failure_coordinate": child_episode[7]
                                    if child_episode
                                    else f_coord,
                                    "failure_quality": "OBSERVED"
                                    if all(
                                        value is not None
                                        for value in _to_fraction_pair_from_parts(
                                            child_episode[5]
                                            if child_episode
                                            else f_num,
                                            child_episode[6]
                                            if child_episode
                                            else f_den,
                                        )
                                    )
                                    and (child_episode[7] if child_episode else f_coord)
                                    else "UNKNOWN",
                                    "event_birth": child_episode[8] == target_session
                                    if child_episode is not None
                                    else True,
                                }
                            )
                        sub_list.append(
                            (
                                target_session,
                                rule_id,
                                entity_id,
                                sub_key,
                                p_ep,
                                pk_ev,
                                ev_id,
                                lnk_id,
                                sub_state,
                                admission_status,
                                [str(admission_reason)] if admission_reason else [],
                                f_num,
                                f_den,
                                f_coord,
                            )
                        )

                    eval_state = resolution.evaluation_state
                    reasons = (
                        []
                        if eval_state == "TRUE"
                        else [
                            scenario_reason
                            or total_admission_reason
                            or next(
                                iter(resolution.reason_codes),
                                "D0_PARENT_DETAIL_OR_TOTAL_UNKNOWN",
                            )
                        ]
                    )
                    ev_cnt = ready_cnt
                    if details:
                        subrows_by_eval_key[(rule_id, "STOCK", entity_id)] = sub_list

            if u_status == "UNMAPPED_UNKNOWN" and eval_state == "TRUE":
                eval_state = "UNKNOWN"
                reasons = list(
                    dict.fromkeys(["STABLE_SECURITY_ID_NOT_VERIFIED", *reasons])
                )

            evaluations.append(
                (
                    target_session,
                    rule_id,
                    "STOCK",
                    entity_id,
                    sym,
                    board,
                    is_st,
                    u_status,
                    eval_state,
                    reasons,
                    ev_cnt,
                    cap_id,
                    calendar_revision,
                    "NON_PIT_RETROSPECTIVE",
                )
            )

            # T0观察在合法代码级描述性实体身份（ELIGIBLE）下建立；未映射槽保持隔离。
            if (
                u_status == "ELIGIBLE"
                and not observation_specs
                and not any(
                    key[:3] == (rule_id, "STOCK", entity_id)
                    and value[1] is not None
                    and value[0] != "EXIT_PROVED"
                    for key, value in enrollment_history.items()
                )
            ):
                p0 = _to_fraction_pair(qfq_close if qfq_qual == "OBSERVED" else None)
                profile = profile_by_symbol.get(sym)
                cross = cross_by_symbol.get(sym)
                pos60 = (
                    (int(profile[1]), int(profile[2]))
                    if profile and profile[1] is not None and profile[2] is not None
                    else (None, None)
                )
                amount20 = (
                    (int(profile[4]), int(profile[5]))
                    if profile and profile[4] is not None and profile[5] is not None
                    else (None, None)
                )
                rps20 = _to_fraction_pair(cross[1] if cross else None)
                safety_state = (
                    str(seed[3]) if seed and seed[3] is not None else "UNKNOWN"
                )
                safety = (
                    True
                    if safety_state == "TRUE"
                    else False
                    if safety_state == "FALSE"
                    else None
                )
                industry_id = industry_by_symbol.get(sym)
                p0_quality = (
                    "OBSERVED" if all(value is not None for value in p0) else "UNKNOWN"
                )
                t0_coord_id = (
                    f"BAOSTOCK_QFQ_CAPTURE:{int(qfq_cap)}"
                    if qfq_cap is not None and p0_quality == "OBSERVED"
                    else None
                )
                t0_coord_quality = "OBSERVED" if t0_coord_id is not None else "UNKNOWN"
                pos_quality = (
                    "OBSERVED" if profile and profile[3] == "OBSERVED" else "UNKNOWN"
                )
                amount_quality = (
                    "OBSERVED" if profile and profile[6] == "OBSERVED" else "UNKNOWN"
                )
                rps_quality = (
                    "OBSERVED" if cross and cross[2] == "OBSERVED" else "UNKNOWN"
                )
                safety_quality = (
                    "OBSERVED" if safety_state in {"TRUE", "FALSE"} else "UNKNOWN"
                )
                st_quality = (
                    "OBSERVED"
                    if raw_is_st_qual == "OBSERVED" and raw_is_st_val in {"0", "1"}
                    else "UNKNOWN"
                )
                board_quality = "OBSERVED" if board else "UNKNOWN"
                capture_for_clock = qfq_cap or raw_cap
                clock = (
                    capture_clock_by_id.get(int(capture_for_clock))
                    if capture_for_clock is not None
                    else None
                )
                if time_lane in {"L", "LATE"} and (
                    clock is None
                    or clock[2] != "VERIFIED_SOURCE_TIME"
                    or clock[1] is None
                    or clock[1] != source_available_at
                    or clock[0] != first_captured_at
                ):
                    raise ValueError("L/LATE观察时钟与已存真实来源捕获不匹配")
                observed_at = (
                    first_captured_at
                    if time_lane in {"L", "LATE"}
                    else clock[0]
                    if clock is not None
                    else None
                )
                available_at = (
                    source_available_at
                    if time_lane in {"L", "LATE"}
                    else clock[1]
                    if clock is not None and clock[2] == "VERIFIED_SOURCE_TIME"
                    else None
                )
                key = (rule_id, "STOCK", entity_id, "PRIMARY")
                prior_history = enrollment_history.get(key, (None, None, None))
                last_kind, root_id = prior_history[0], prior_history[1]
                prior_state = prev_eval_state.get((rule_id, "STOCK", entity_id))
                kind, parent_id, transition_reasons = (
                    resolve_primary_enrollment_transition(
                        state=eval_state,
                        previous_state=prior_state,
                        last_kind=last_kind,
                        root_observation_id=root_id,
                    )
                )
                reason_codes = list(transition_reasons)
                if kind is not None:
                    observations.append(
                        _observation_row(
                            target_session=target_session,
                            time_lane=time_lane,
                            rule_id=rule_id,
                            entity_type="STOCK",
                            entity_id=entity_id,
                            subkey="PRIMARY",
                            source_symbol=sym,
                            enrollment_kind=kind,
                            parent_observation_id=parent_id,
                            episode_id=None,
                            event_id=None,
                            linked_anchor_id=None,
                            p0=p0,
                            p0_quality=p0_quality,
                            coordinate_id=t0_coord_id,
                            coordinate_quality=t0_coord_quality,
                            rps20=rps20,
                            rps20_quality=rps_quality,
                            pos60=pos60,
                            pos60_quality=pos_quality,
                            amount20=amount20,
                            amount20_quality=amount_quality,
                            industry_id=industry_id,
                            industry_quality=industry_quality_by_symbol.get(
                                sym, "UNKNOWN"
                            ),
                            board_type=board,
                            board_quality=board_quality,
                            is_st=is_st,
                            is_st_quality=st_quality,
                            safety_gate=safety,
                            safety_gate_quality=safety_quality,
                            identity_quality=identity_quality,
                            source_available_at=available_at,
                            first_captured_at=observed_at,
                            reasons=reason_codes,
                        )
                    )

            # 每个真实D0事件/D2 Episode各自登记；事件子键绝不压成PRIMARY。
            active_history = [
                (key, value)
                for key, value in enrollment_history.items()
                if key[:3] == (rule_id, "STOCK", entity_id)
                and value[1] is not None
                and value[0] != "EXIT_PROVED"
            ]
            if observation_specs or u_status == "UNMAPPED_UNKNOWN" or active_history:
                profile = profile_by_symbol.get(sym)
                cross = cross_by_symbol.get(sym)
                p0 = _to_fraction_pair(qfq_close if qfq_qual == "OBSERVED" else None)
                p0_obs = all(value is not None for value in p0)
                t0_coord_id = (
                    f"BAOSTOCK_QFQ_CAPTURE:{int(qfq_cap)}"
                    if qfq_cap is not None and p0_obs
                    else None
                )
                t0_coord_quality = "OBSERVED" if t0_coord_id is not None else "UNKNOWN"
                pos60 = (
                    (int(profile[1]), int(profile[2]))
                    if profile and profile[1] is not None and profile[2] is not None
                    else (None, None)
                )
                amount20 = (
                    (int(profile[4]), int(profile[5]))
                    if profile and profile[4] is not None and profile[5] is not None
                    else (None, None)
                )
                rps20 = _to_fraction_pair(cross[1] if cross else None)
                safety_state = (
                    str(seed[3]) if seed and seed[3] is not None else "UNKNOWN"
                )
                safety_gate = (
                    True
                    if safety_state == "TRUE"
                    else False
                    if safety_state == "FALSE"
                    else None
                )
                capture_for_clock = qfq_cap or raw_cap
                clock = (
                    capture_clock_by_id.get(int(capture_for_clock))
                    if capture_for_clock is not None
                    else None
                )
                if time_lane in {"L", "LATE"} and (
                    clock is None
                    or clock[2] != "VERIFIED_SOURCE_TIME"
                    or clock[1] is None
                    or clock[1] != source_available_at
                    or clock[0] != first_captured_at
                ):
                    raise ValueError("L/LATE_CLOCK_NOT_VERIFIED")
                observed_at = (
                    first_captured_at
                    if time_lane in {"L", "LATE"}
                    else clock[0]
                    if clock is not None
                    else None
                )
                available_at = (
                    source_available_at
                    if time_lane in {"L", "LATE"}
                    else clock[1]
                    if clock is not None and clock[2] == "VERIFIED_SOURCE_TIME"
                    else None
                )
                current_subkeys = {str(spec["subkey"]) for spec in observation_specs}
                detail_states = {
                    str(row[3]): str(row[8])
                    for row in subrows_by_eval_key.get(
                        (rule_id, "STOCK", entity_id), ()
                    )
                }
                d2_states = {
                    str(row[1]): row for row in d2_states_by_symbol.get(sym, ())
                }

                def emit(spec, kind, parent_id, reason_codes):
                    failure_pair = spec.get("failure_level", (None, None))
                    observations.append(
                        _observation_row(
                            target_session=target_session,
                            time_lane=time_lane,
                            rule_id=rule_id,
                            entity_type="STOCK",
                            entity_id=entity_id,
                            subkey=str(spec["subkey"]),
                            source_symbol=sym,
                            enrollment_kind=kind,
                            parent_observation_id=parent_id,
                            episode_id=spec.get("episode_id"),
                            event_id=spec.get("event_id"),
                            linked_anchor_id=spec.get("linked_anchor_id"),
                            p0=p0,
                            p0_quality="OBSERVED" if p0_obs else "UNKNOWN",
                            coordinate_id=t0_coord_id,
                            coordinate_quality=t0_coord_quality,
                            rps20=rps20,
                            rps20_quality="OBSERVED"
                            if cross and cross[2] == "OBSERVED"
                            else "UNKNOWN",
                            pos60=pos60,
                            pos60_quality="OBSERVED"
                            if profile and profile[3] == "OBSERVED"
                            else "UNKNOWN",
                            amount20=amount20,
                            amount20_quality="OBSERVED"
                            if profile and profile[6] == "OBSERVED"
                            else "UNKNOWN",
                            industry_id=industry_by_symbol.get(sym),
                            industry_quality=industry_quality_by_symbol.get(
                                sym, "UNKNOWN"
                            ),
                            board_type=board,
                            board_quality="OBSERVED" if board else "UNKNOWN",
                            is_st=is_st,
                            is_st_quality="OBSERVED"
                            if raw_is_st_qual == "OBSERVED"
                            and raw_is_st_val in {"0", "1"}
                            else "UNKNOWN",
                            safety_gate=safety_gate,
                            safety_gate_quality="OBSERVED"
                            if seed and seed[3] in {"TRUE", "FALSE"}
                            else "UNKNOWN",
                            identity_quality=identity_quality,
                            source_available_at=available_at,
                            first_captured_at=observed_at,
                            reasons=reason_codes,
                            failure_level=_to_fraction_pair_from_parts(*failure_pair),
                            failure_coordinate=spec.get("failure_coordinate"),
                            failure_quality=spec.get(
                                "failure_quality", "NOT_APPLICABLE"
                            ),
                        )
                    )

                for spec in observation_specs:
                    if u_status == "ELIGIBLE" and eval_state != "TRUE":
                        continue
                    if (
                        u_status == "UNMAPPED_UNKNOWN"
                        and "STABLE_SECURITY_ID_NOT_VERIFIED" not in reasons
                    ):
                        continue
                    subkey = str(spec["subkey"])
                    prior = enrollment_history.get(
                        (rule_id, "STOCK", entity_id, subkey), (None, None, None)
                    )
                    parent_episode_id = spec.get("parent_episode_id")
                    parent_episode_root = (
                        parent_enrollment_root(
                            entity_type="STOCK",
                            entity_id=entity_id,
                            parent_episode_id=parent_episode_id,
                            current_rule_id=rule_id,
                        )
                        if parent_episode_id is not None
                        else None
                    )
                    kind, parent_id, transition_reasons = (
                        resolve_event_enrollment_transition(
                            identity_quality=identity_quality,
                            state="TRUE",
                            previous_state=prev_eval_state.get(
                                (rule_id, "STOCK", entity_id)
                            ),
                            prior_kind=prior[0],
                            prior_root_observation_id=prior[1],
                            event_birth=bool(spec.get("event_birth")),
                            episode_id=spec.get("episode_id"),
                            event_id=spec.get("event_id"),
                            parent_episode_id=(
                                str(parent_episode_id)
                                if parent_episode_id is not None
                                else None
                            ),
                            parent_episode_root_observation_id=parent_episode_root,
                        )
                    )
                    if kind is None:
                        continue
                    emit_reasons = list(transition_reasons)
                    emit({**spec, "subkey": subkey}, kind, parent_id, emit_reasons)

                for prior_key, prior in active_history:
                    prior_subkey = str(prior_key[3])
                    if prior_subkey in current_subkeys:
                        continue
                    prior_fact = prior[2]
                    state = d2_states.get(str(prior_fact.get("episode_id")))
                    explicit_exit = (
                        bool(
                            state
                            and state[7] is not None
                            and state[8] in {"INVALIDATED", "EXPIRED", "EXITED"}
                            and state[10] == "OBSERVED"
                        )
                        or detail_states.get(prior_subkey) == "FALSE"
                    )
                    if identity_quality != "OBSERVED" or eval_state == "UNKNOWN":
                        kind, exit_reasons = (
                            "UNKNOWN_PAUSED",
                            ["EVENT_IDENTITY_OR_STATE_UNKNOWN"],
                        )
                    elif eval_state == "FALSE" or explicit_exit:
                        kind, exit_reasons = "EXIT_PROVED", ["TRUE_TO_FALSE_EVENT_EXIT"]
                    else:
                        kind, exit_reasons = (
                            "UNKNOWN_PAUSED",
                            ["EVENT_SPECIFIC_STATE_NOT_PROVEN"],
                        )
                    emit(
                        {"subkey": prior_subkey, **prior_fact},
                        kind,
                        int(prior[1]),
                        exit_reasons,
                    )

    # 2. 评估板块 6 类规则（行业与概念严格独立）
    for (
        b_kind,
        b_id,
        safety_st,
        pw_st,
        warm_st,
        conf_st,
        pw_rsn,
        warm_rsn,
        conf_rsn,
    ) in native_sectors:
        e_type = "INDUSTRY" if b_kind == "INDUSTRY" else "CONCEPT"
        rot = rotation_by_board.get((b_kind, b_id))
        for rule_id in target_rules:
            if rule_id not in FORMAL_SECTOR_RULES or rule_id in incomplete_rules:
                continue
            if rule_id == "SECTOR_PREWATCH":
                eval_state = pw_st or "UNKNOWN"
                reasons = [pw_rsn] if pw_rsn and eval_state != "TRUE" else []
            elif rule_id == "SECTOR_WARM":
                eval_state = warm_st or "UNKNOWN"
                reasons = [warm_rsn] if warm_rsn and eval_state != "TRUE" else []
            elif rule_id == "SECTOR_CONFIRMED_RAW":
                eval_state = conf_st or "UNKNOWN"
                reasons = [conf_rsn] if conf_rsn and eval_state != "TRUE" else []
            else:
                expected_rot = rule_id.replace("ROTATION_", "")
                if rot is None or rot[3] == "UNKNOWN":
                    eval_state = "UNKNOWN"
                    reasons = [
                        (rot[4] if rot is not None else None)
                        or "ROTATION_STATE_NOT_COMPUTED"
                    ]
                elif rot[3] == expected_rot:
                    rotation_id = int(rot[2]) if rot[2] is not None else None
                    if (
                        rotation_id is None
                        or rotation_id not in rotation_episode_meta_by_id
                    ):
                        eval_state = "UNKNOWN"
                        reasons = ["ROTATION_EPISODE_ID_NOT_PROVEN"]
                    else:
                        eval_state = "TRUE"
                        reasons = []
                else:
                    eval_state = "FALSE"
                    reasons = [f"ROTATION_STATE_{rot[3]}"]
            evaluations.append(
                (
                    target_session,
                    rule_id,
                    e_type,
                    b_id,
                    None,
                    b_kind,
                    None,
                    "ELIGIBLE",
                    eval_state,
                    reasons,
                    1 if eval_state == "TRUE" else 0,
                    None,
                    calendar_revision,
                    "NON_PIT_RETROSPECTIVE",
                )
            )
            if (
                rule_id.startswith("ROTATION_")
                and rot is not None
                and rot[2] is not None
                and int(rot[2]) in rotation_episode_meta_by_id
            ):
                rotation_id = int(rot[2])
                rotation_meta = rotation_episode_meta_by_id[rotation_id]
                observation_sub_key = str(rotation_id)
                observation_episode_id = str(rotation_id)
                observation_event_id = str(rotation_meta[1])
                parent_rotation_episode_id = rotation_meta[5]
                event_birth = (
                    eval_state == "TRUE"
                    and rotation_meta[4] == target_session
                    and not bool(rotation_meta[6])
                )
            else:
                observation_sub_key = "PRIMARY"
                observation_episode_id = None
                observation_event_id = None
                parent_rotation_episode_id = None
                event_birth = False
            registration_key = (rule_id, e_type, b_id, observation_sub_key)
            prior_kind, prior_root = enrollment_history.get(
                registration_key, (None, None, None)
            )[:2]
            prior_state = prev_eval_state.get((rule_id, e_type, b_id))
            kind, parent_id, registration_reasons = _enrollment_transition(
                state=eval_state,
                previous_state=prior_state,
                history=(prior_kind, prior_root),
                event_birth=event_birth,
            )
            if parent_rotation_episode_id is not None and kind in {
                "ENTRY",
                "REENTRY",
                "FIRST_OBSERVED_LEFT_CENSORED",
            }:
                parent_root = parent_enrollment_root(
                    entity_type=e_type,
                    entity_id=b_id,
                    parent_episode_id=parent_rotation_episode_id,
                    current_rule_id=rule_id,
                )
                if parent_root is None:
                    kind, parent_id = "UNKNOWN_PAUSED", None
                    registration_reasons = [
                        "ROTATION_PARENT_ENROLLMENT_ROOT_NOT_PROVEN"
                    ]
                else:
                    parent_id = parent_root
                    registration_reasons = [
                        "ROTATION_CHILD_LINKED_TO_PARENT_ENROLLMENT"
                    ]
            if kind is not None:
                safety_gate = (
                    True
                    if safety_st == "TRUE"
                    else False
                    if safety_st == "FALSE"
                    else None
                )
                safety_quality = (
                    "OBSERVED" if safety_st in {"TRUE", "FALSE"} else "UNKNOWN"
                )
                observations.append(
                    _observation_row(
                        target_session=target_session,
                        time_lane=time_lane,
                        rule_id=rule_id,
                        entity_type=e_type,
                        entity_id=b_id,
                        subkey=observation_sub_key,
                        source_symbol=None,
                        enrollment_kind=kind,
                        parent_observation_id=parent_id,
                        episode_id=observation_episode_id,
                        event_id=observation_event_id,
                        linked_anchor_id=None,
                        p0=(None, None),
                        p0_quality="NOT_APPLICABLE",
                        coordinate_id=None,
                        coordinate_quality="NOT_APPLICABLE",
                        rps20=(None, None),
                        rps20_quality="NOT_APPLICABLE",
                        pos60=(None, None),
                        pos60_quality="NOT_APPLICABLE",
                        amount20=(None, None),
                        amount20_quality="NOT_APPLICABLE",
                        industry_id=None,
                        industry_quality="NOT_APPLICABLE",
                        board_type=b_kind,
                        board_quality="OBSERVED",
                        is_st=None,
                        is_st_quality="NOT_APPLICABLE",
                        safety_gate=safety_gate,
                        safety_gate_quality=safety_quality,
                        identity_quality="NOT_APPLICABLE",
                        source_available_at=None,
                        first_captured_at=None,
                        reasons=registration_reasons,
                    )
                )

            if rule_id.startswith("ROTATION_"):
                for prior_key, prior in enrollment_history.items():
                    if (
                        prior_key[0] != rule_id
                        or prior_key[1] != e_type
                        or prior_key[2] != b_id
                        or prior_key[3] == observation_sub_key
                        or prior[0] == "EXIT_PROVED"
                    ):
                        continue
                    prior_fact = prior[2]
                    prior_episode_id = prior_fact.get("episode_id")
                    if (
                        prior_episode_id is None
                        or not str(prior_episode_id).isascii()
                        or not str(prior_episode_id).isdecimal()
                    ):
                        continue
                    prior_numeric_id = int(str(prior_episode_id))
                    day_state = rotation_prior_state_by_id.get(prior_numeric_id)
                    if (
                        rotation_day_complete
                        and day_state is not None
                        and not day_state[1]
                        and day_state[0] in _ROTATION_STATES
                    ):
                        prior_state = (
                            "TRUE"
                            if day_state[0] == rule_id.removeprefix("ROTATION_")
                            else "FALSE"
                        )
                        prior_reasons = ["R03_ROTATION_EPISODE_DAY_STATE_OBSERVED"]
                    else:
                        prior_state = "UNKNOWN"
                        prior_reasons = [
                            str(
                                (day_state[2] if day_state else None)
                                or "R03_ROTATION_ORIGINAL_EPISODE_DAY_NOT_COMPUTED"
                            )
                        ]
                    prior_kind, prior_parent, transition_reasons = (
                        _enrollment_transition(
                            state=prior_state,
                            previous_state=None,
                            history=(prior[0], prior[1]),
                            event_birth=False,
                        )
                    )
                    if prior_kind is None:
                        continue
                    observations.append(
                        _observation_row(
                            target_session=target_session,
                            time_lane=time_lane,
                            rule_id=rule_id,
                            entity_type=e_type,
                            entity_id=b_id,
                            subkey=str(prior_key[3]),
                            source_symbol=None,
                            enrollment_kind=prior_kind,
                            parent_observation_id=prior_parent,
                            episode_id=str(prior_episode_id),
                            event_id=prior_fact.get("event_id"),
                            linked_anchor_id=prior_fact.get("linked_anchor_id"),
                            p0=(None, None),
                            p0_quality="NOT_APPLICABLE",
                            coordinate_id=None,
                            coordinate_quality="NOT_APPLICABLE",
                            rps20=(None, None),
                            rps20_quality="NOT_APPLICABLE",
                            pos60=(None, None),
                            pos60_quality="NOT_APPLICABLE",
                            amount20=(None, None),
                            amount20_quality="NOT_APPLICABLE",
                            industry_id=None,
                            industry_quality="NOT_APPLICABLE",
                            board_type=e_type,
                            board_quality="OBSERVED",
                            is_st=None,
                            is_st_quality="NOT_APPLICABLE",
                            safety_gate=None,
                            safety_gate_quality="NOT_APPLICABLE",
                            identity_quality="NOT_APPLICABLE",
                            source_available_at=None,
                            first_captured_at=None,
                            reasons=list(
                                dict.fromkeys([*prior_reasons, *transition_reasons])
                            ),
                        )
                    )

    prior_enrollments: list[PriorEnrollment] = []
    for (
        rule_id,
        entity_type,
        entity_id,
        subkey,
    ), history in enrollment_history.items():
        last_kind, root_id, fact = history
        prior_key = ObservationBusinessKey(
            t0_session=fact["t0_session"],
            time_lane=time_lane,
            rule_id=rule_id,
            entity_type=entity_type,
            entity_id=entity_id,
            observation_sub_key=subkey,
        )
        root_key = (
            ObservationBusinessKey(
                t0_session=fact["root_t0_session"],
                time_lane=time_lane,
                rule_id=rule_id,
                entity_type=entity_type,
                entity_id=entity_id,
                observation_sub_key=subkey,
            )
            if root_id is not None and fact.get("root_t0_session") is not None
            else None
        )
        prior_enrollments.append(
            PriorEnrollment(
                observation_id=int(fact["id"]),
                key=prior_key,
                enrollment_kind=str(last_kind),
                root_observation_id=int(root_id) if root_id is not None else None,
                root_key=root_key,
                episode_id=(
                    str(fact["episode_id"])
                    if fact.get("episode_id") is not None
                    else None
                ),
                event_id=(
                    str(fact["event_id"]) if fact.get("event_id") is not None else None
                ),
                linked_anchor_id=(
                    str(fact["linked_anchor_id"])
                    if fact.get("linked_anchor_id") is not None
                    else None
                ),
                source_symbol=(
                    str(fact["source_symbol"])
                    if fact.get("source_symbol") is not None
                    else None
                ),
            )
        )

    registration_candidates: list[RegistrationCandidate] = []
    for row in observations:
        (
            row_t0,
            row_lane,
            row_rule,
            row_entity_type,
            row_entity_id,
            row_subkey,
            row_source_symbol,
            row_enrollment_kind,
            row_parent_id,
            row_episode_id,
            row_event_id,
            row_anchor_id,
        ) = row[:12]
        if row_rule in FORMAL_STOCK_RULES:
            if row_rule in {
                "STOCK_D0_STRONG_PULLBACK",
                "STOCK_D0_TREND_CONTINUE",
            }:
                origin_kind = "D0_PARENT_SCENARIO_DETAIL"
            elif row_rule in {
                "STOCK_D0_LAUNCH_CONFIRM",
                "STOCK_D0_RECOVERY_TURN",
            }:
                origin_kind = "D0_FORMAL_ADMISSION"
            elif row_rule == "STOCK_SEED":
                origin_kind = "SOURCE_POOL_SEED"
            elif row_rule in {"STOCK_WARM", "STOCK_CONFIRMED"}:
                origin_kind = "D2_EPISODE"
            elif row_episode_id is not None:
                origin_kind = "D2_EPISODE"
            elif row_event_id is not None:
                origin_kind = "D0_EVENT"
            else:
                origin_kind = "STOCK_PRIMARY_STATE"
        elif str(row_rule).startswith("ROTATION_"):
            origin_kind = "R03_ROTATION_EPISODE"
        else:
            origin_kind = "R03_NATIVE_BOARD"
        origin_key = tuple(
            str(value)
            for value in (
                row_source_symbol or row_entity_id,
                row_subkey,
                row_episode_id,
                row_event_id,
                row_anchor_id,
            )
            if value is not None and str(value)
        )
        registration_candidates.append(
            RegistrationCandidate(
                key=ObservationBusinessKey(
                    t0_session=row_t0,
                    time_lane=str(row_lane),
                    rule_id=str(row_rule),
                    entity_type=str(row_entity_type),
                    entity_id=str(row_entity_id),
                    observation_sub_key=str(row_subkey),
                ),
                enrollment_kind=str(row_enrollment_kind),
                parent_observation_id=(
                    int(row_parent_id) if row_parent_id is not None else None
                ),
                source_symbol=(
                    str(row_source_symbol) if row_source_symbol is not None else None
                ),
                episode_id=(
                    str(row_episode_id) if row_episode_id is not None else None
                ),
                event_id=(str(row_event_id) if row_event_id is not None else None),
                linked_anchor_id=(
                    str(row_anchor_id) if row_anchor_id is not None else None
                ),
                origin_kind=origin_kind,
                origin_key=origin_key,
            )
        )
    complete_candidate_rules = tuple(
        rule for rule in target_rules if rule not in incomplete_rules
    )
    observation_key_manifest = build_observation_key_manifest(
        registration_candidates,
        prior_enrollments,
        expected_rule_ids=complete_candidate_rules,
    )
    incomplete_rules.update(observation_key_manifest.incomplete_reasons_by_rule)
    if observation_key_manifest.incomplete_reasons_by_rule:
        incomplete_rule_ids = set(observation_key_manifest.incomplete_reasons_by_rule)
        evaluations = [row for row in evaluations if row[1] not in incomplete_rule_ids]
        subrows_by_eval_key = {
            key: value
            for key, value in subrows_by_eval_key.items()
            if key[0] not in incomplete_rule_ids
        }
        observations = [
            row for row in observations if row[2] not in incomplete_rule_ids
        ]

    rules_to_write = tuple(
        rule for rule in target_rules if rule not in incomplete_rules
    )
    persisted_observation_manifest = {
        rule_id: list(observation_key_manifest.descriptors_by_rule.get(rule_id, ()))
        for rule_id in rules_to_write
    }
    observations_by_short_key = {
        (
            row[0].isoformat(),
            str(row[1]),
            str(row[2]),
            str(row[3]),
            str(row[4]),
            str(row[5]),
        ): row
        for row in observations
    }
    manifest_observations: list[tuple[Any, ...]] = []
    manifest_mismatch_rules: set[str] = set()
    for rule_id in rules_to_write:
        descriptors = persisted_observation_manifest[rule_id]
        descriptor_keys = [tuple(descriptor["key"]) for descriptor in descriptors]
        candidate_keys = {key for key in observations_by_short_key if key[2] == rule_id}
        if set(descriptor_keys) != candidate_keys:
            manifest_mismatch_rules.add(rule_id)
            continue
        manifest_observations.extend(
            observations_by_short_key[key] for key in descriptor_keys
        )
    if manifest_mismatch_rules:
        incomplete_rules.update(manifest_mismatch_rules)
        rules_to_write = tuple(
            rule for rule in rules_to_write if rule not in manifest_mismatch_rules
        )
        persisted_observation_manifest = {
            rule: descriptors
            for rule, descriptors in persisted_observation_manifest.items()
            if rule not in manifest_mismatch_rules
        }
        evaluations = [
            row for row in evaluations if row[1] not in manifest_mismatch_rules
        ]
        subrows_by_eval_key = {
            key: value
            for key, value in subrows_by_eval_key.items()
            if key[0] not in manifest_mismatch_rules
        }
        manifest_observations = [
            row
            for row in manifest_observations
            if row[2] not in manifest_mismatch_rules
        ]
    observations = manifest_observations
    if not rules_to_write:
        scoped_incomplete = sorted(
            rule
            for rule in (set(target_rules) | incomplete_rules)
            if rule in target_rules
        )
        return {
            "status": "NOT_COMPUTED",
            "reason_code": stock_scope_incomplete or "FORMAL_COHORT_RULE_SCOPE_EMPTY",
            "target_session": target_session.isoformat(),
            "rule_count": len(target_rules),
            "persisted_rule_ids": [],
            "incomplete_rule_ids": scoped_incomplete,
            "incomplete_reasons_by_rule": {
                **dict(observation_key_manifest.incomplete_reasons_by_rule),
                **{
                    rule_id: ("OBSERVATION_MANIFEST_KEYSET_MISMATCH",)
                    for rule_id in sorted(manifest_mismatch_rules)
                },
            },
            "observation_key_manifest": {},
        }
    persist_res = persist_formal_cohort_day(
        config,
        target_session=target_session,
        evaluations=evaluations,
        subrows_by_eval_key=subrows_by_eval_key,
        observations=observations,
        time_lane=time_lane,
        selected_rules=rules_to_write,
    )
    scoped_incomplete_rules = sorted(
        rule for rule in incomplete_rules if rule in target_rules
    )
    return {
        **persist_res,
        "status": "INCOMPLETE"
        if stock_scope_incomplete or scoped_incomplete_rules
        else "PERSISTED",
        "reason_codes": scoped_incomplete_rules,
        "reason_code": stock_scope_incomplete,
        "target_session": target_session.isoformat(),
        "rule_count": len(rules_to_write),
        "persisted_rule_ids": list(rules_to_write),
        "incomplete_rule_ids": scoped_incomplete_rules,
        "incomplete_reasons_by_rule": {
            **dict(observation_key_manifest.incomplete_reasons_by_rule),
            **{
                rule_id: ("OBSERVATION_MANIFEST_KEYSET_MISMATCH",)
                for rule_id in sorted(manifest_mismatch_rules)
            },
        },
        "observation_key_manifest": persisted_observation_manifest,
    }
