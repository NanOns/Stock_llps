"""FEP描述性Baseline的PG原始事实读取、typed写入与只读读取。"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date
from fractions import Fraction
from typing import Any

from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.storage.postgres.research_facts import PATH_VERSION, ResearchFactConflict
from stock_a.storage.postgres.source_raw import _transaction

_TABLE = "source_fep_baseline_facts"
# C05：严格与轻量 FEP 统一复用同一合法多捕获 QFQ 研究总体口径（主板/创业板/科创板，核 BAOSTOCK + cutoff + adjustflag='2' 请求闭合）
# 先物化合法 (capture_id, source_code) 请求集再与日线表做双键 Hash Join，避免 PG 选 Merge Join(capture_id) 产生千万级笛卡尔积。
_VALID_QFQ_RESEARCH_UNIVERSE_SQL = (
    "WITH valid_qfq_reqs AS MATERIALIZED ("
    "SELECT qreq.capture_id, qreq.source_code, qc.range_start_session, qc.range_end_session "
    "FROM stock.source_captures qc "
    "JOIN stock.source_capture_requests qreq ON qreq.capture_id=qc.capture_id "
    "AND qreq.adjustment_flag='2' "
    "AND qreq.request_status IN ('COMPLETED','NO_DATA') "
    "AND (qreq.request_status='NO_DATA' OR qreq.completed_through_session>=qreq.range_end_session) "
    "WHERE qc.provider='BAOSTOCK' AND qc.range_end_session<=%s "
    "AND qc.price_coordinates @> ARRAY['FORWARD_ADJUSTED']::text[]"
    ") "
    "SELECT r.session_date, r.source_symbol FROM stock.source_raw_daily r "
    "JOIN valid_qfq_reqs vq ON vq.capture_id=r.qfq_source_capture_id "
    "AND vq.source_code=r.source_code "
    "AND vq.range_start_session<=r.session_date "
    "AND vq.range_end_session>=r.session_date "
    "WHERE r.session_date=ANY(%s::date[]) AND r.qfq_source_capture_id IS NOT NULL "
    "AND r.board IN ('MAIN_BOARD','GEM','STAR_BOARD')"
)
_COLUMNS = (
    "research_cutoff",
    "source_capture_id",
    "target_session",
    "period_start_session",
    "period_end_session",
    "rule_id",
    "rule_version",
    "profile_family",
    "profile_revision",
    "history_session_count",
    "d1_history_session_count",
    "event_window_start",
    "calendar_revision",
    "path_rule_version",
    "source_time_quality",
    "parser_contract",
    "lane",
    "horizon",
    "summary_scope",
    "group_code",
    "metric_code",
    "condition_code",
    "market_condition_code",
    "status",
    "capability_code",
    "entity_code",
    "target_code",
    "scope",
    "price_coordinate",
    "source_pool_count",
    "t0_match_count",
    "t0_no_match_count",
    "t0_unknown_count",
    "entry_count",
    "daily_landmark_count",
    "reentry_count",
    "left_censored_count",
    "member_count",
    "due_count",
    "not_due_count",
    "observed_count",
    "unknown_count",
    "not_computed_count",
    "positive_count",
    "non_positive_count",
    "p25_numerator",
    "p25_denominator",
    "p50_numerator",
    "p50_denominator",
    "p75_numerator",
    "p75_denominator",
    "median_difference_numerator",
    "median_difference_denominator",
    "positive_fraction_difference_numerator",
    "positive_fraction_difference_denominator",
    "requested_date_count",
    "condition_date_count",
    "valid_date_count",
    "not_due_date_count",
    "unknown_date_count",
    "not_computed_date_count",
    "equal_date_mean_median_difference_numerator",
    "equal_date_mean_median_difference_denominator",
    "equal_date_mean_positive_fraction_difference_numerator",
    "equal_date_mean_positive_fraction_difference_denominator",
    "positive_direction_date_count",
    "negative_direction_date_count",
    "zero_direction_date_count",
    "market_metric_numerator",
    "market_metric_denominator",
    "market_source_count",
    "market_eligible_count",
    "market_time_quality",
    "reason_codes",
    "reason_counts",
)
_RESTATABLE_COLUMNS = (
    "status",
    "due_count",
    "not_due_count",
    "observed_count",
    "unknown_count",
    "not_computed_count",
    "positive_count",
    "non_positive_count",
    "p25_numerator",
    "p25_denominator",
    "p50_numerator",
    "p50_denominator",
    "p75_numerator",
    "p75_denominator",
    "median_difference_numerator",
    "median_difference_denominator",
    "positive_fraction_difference_numerator",
    "positive_fraction_difference_denominator",
    "requested_date_count",
    "condition_date_count",
    "valid_date_count",
    "not_due_date_count",
    "unknown_date_count",
    "not_computed_date_count",
    "equal_date_mean_median_difference_numerator",
    "equal_date_mean_median_difference_denominator",
    "equal_date_mean_positive_fraction_difference_numerator",
    "equal_date_mean_positive_fraction_difference_denominator",
    "positive_direction_date_count",
    "negative_direction_date_count",
    "zero_direction_date_count",
    "reason_codes",
    "reason_counts",
)


def _forward_calendar_matches_rule_scope(
    *,
    rule_revision: str,
    forward_revision: str,
    target_session: date,
    endpoint_session: date,
) -> bool:
    """按T0至端点覆盖年度核对规则链与Forward路径修订。"""
    from stock_a.research.entry_context.sessions import _load_calendar
    from stock_a.research.source_forward_path import (
        forward_calendar_revision_compatible,
    )

    try:
        official_revision_chain = _load_calendar(endpoint_session)[2]
    except ValueError:
        return False
    return forward_calendar_revision_compatible(
        target_session,
        endpoint_session,
        rule_revision=rule_revision,
        path_revision=forward_revision,
        official_revision_chain=official_revision_chain,
    )


def read_fep_source_contexts(
    config: Mapping[str, Any],
    *,
    research_cutoff: date,
    source_capture_id: int | None = None,
    rule_ids: tuple[str, ...],
    horizons: tuple[int, ...],
    target_sessions: Sequence[date] | None = None,
) -> list[dict[str, Any]]:
    """从截止内Raw、三态、登记、Forward及市场宽度事实读取完整输入。

    D1: 允许 source_capture_id 为 None，使不同交易日的独立合法BaoStock捕获能够进入跨日日期等权统计；
    同T0内部仍严格绑定该T0自身的 source_capture_id、价格坐标与分母，不允许跨捕获混拼同日分母。
    """
    if (
        type(research_cutoff) is not date
        or (
            source_capture_id is not None
            and (type(source_capture_id) is not int or source_capture_id <= 0)
        )
        or not rule_ids
        or len(set(rule_ids)) != len(rule_ids)
        or any(not isinstance(rule, str) or not rule.strip() for rule in rule_ids)
        or not horizons
        or tuple(sorted(set(horizons))) != horizons
        or any(horizon not in {1, 3, 5} for horizon in horizons)
        or (
            target_sessions is not None
            and any(type(day) is not date for day in target_sessions)
        )
    ):
        raise ValueError("FEP来源读取的截止、来源捕获、规则或期限无效")

    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        where_clauses = [
            "r.target_session<=%s",
            "r.rule_id=ANY(%s)",
            "r.scope='NON_PIT_EXPLORATORY'",
            "c.range_end_session<=%s",
        ]
        params: list[Any] = [research_cutoff, list(rule_ids), research_cutoff]
        if source_capture_id is not None:
            where_clauses.append("r.source_capture_id=%s")
            params.append(source_capture_id)
        if target_sessions is not None:
            if not target_sessions:
                return []
            where_clauses.append("r.target_session=ANY(%s::date[])")
            params.append(sorted(set(target_sessions)))
        cursor.execute(
            f"""SELECT r.id,r.target_session,r.source_symbol,r.source_capture_id,
                      r.rule_id,r.rule_version,r.profile_revision,
                      r.history_session_count,r.d1_history_session_count,
                      r.event_window_start,r.calendar_revision,r.state,r.reasons,r.scope,
                      c.source_time_quality,c.parser_contract,c.source_clock_role,
                      c.source_available_at
               FROM source_rule_evaluations r
               JOIN source_captures c ON c.capture_id=r.source_capture_id
                                      AND c.provider='BAOSTOCK'
                                      AND c.range_start_session<=r.target_session
                                      AND c.range_end_session>=r.target_session
               WHERE {" AND ".join(where_clauses)}
               ORDER BY r.target_session,r.rule_id,r.source_capture_id,
                        r.profile_revision,r.source_symbol""",
            tuple(params),
        )
        rows = cursor.fetchall()

        grouped: dict[tuple[Any, ...], list[tuple[Any, ...]]] = {}
        for row in rows:
            key = (
                row[1],
                row[3],
                row[4],
                row[5],
                row[6],
                row[7],
                row[8],
                row[9],
                row[10],
                row[14],
                row[15],
                row[16],
            )
            grouped.setdefault(key, []).append(row)

        contexts = []
        for key, scope_rows in sorted(grouped.items(), key=lambda item: item[0]):
            (
                target,
                capture,
                rule,
                rule_version,
                profile_revision,
                history_count,
                d1_history_count,
                event_window_start,
                calendar_revision,
                source_time_quality,
                parser_contract,
                source_clock_role,
            ) = key
            rule_facts = {}
            fact_ids = []
            for row in scope_rows:
                fact_id, symbol, state, reasons, scope = (
                    row[0],
                    row[2],
                    row[11],
                    row[12],
                    row[13],
                )
                if scope != "NON_PIT_EXPLORATORY" or symbol in rule_facts:
                    raise ResearchFactConflict("FEP T0规则事实有重复代码或范围错误")
                if state not in {"TRUE", "FALSE", "UNKNOWN"}:
                    raise ResearchFactConflict("FEP T0规则三态无效")
                fact_ids.append(fact_id)
                rule_facts[symbol] = {
                    "id": fact_id,
                    "state": state,
                    "reasons": list(reasons or ()),
                }

            cursor.execute(
                """SELECT r.source_symbol FROM source_raw_daily r
                   WHERE r.session_date=%s
                     AND (
                         r.qfq_source_capture_id=%s
                         OR EXISTS (
                             SELECT 1 FROM source_captures c
                             WHERE c.capture_id=r.qfq_source_capture_id
                               AND c.parser_contract='BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1'
                         )
                     )
                     AND r.board IN ('MAIN_BOARD','GEM','STAR_BOARD')
                   ORDER BY r.source_symbol""",
                (target, capture),
            )
            raw_symbols = [row[0] for row in cursor.fetchall()]
            raw_symbol_set = set(raw_symbols)
            if len(raw_symbols) != len(raw_symbol_set):
                raise ResearchFactConflict("FEP T0 QFQ来源代码重复")

            true_fact_ids = [
                fact["id"] for fact in rule_facts.values() if fact["state"] == "TRUE"
            ]
            if true_fact_ids:
                cursor.execute(
                    """SELECT rule_fact_id,enrollment_kind
                       FROM source_research_enrollments
                       WHERE rule_fact_id=ANY(%s) ORDER BY rule_fact_id""",
                    (true_fact_ids,),
                )
                enrollment_rows = cursor.fetchall()
            else:
                enrollment_rows = []
            enrollments_by_fact: dict[int, list[str]] = {}
            for fact_id, kind in enrollment_rows:
                enrollments_by_fact.setdefault(fact_id, []).append(kind)
            enrollment_kinds = {}
            enrollment_complete = set(enrollments_by_fact) == set(
                true_fact_ids
            ) and all(len(kinds) == 1 for kinds in enrollments_by_fact.values())
            for symbol, fact in rule_facts.items():
                if fact["state"] == "TRUE":
                    kinds = enrollments_by_fact.get(fact["id"], ())
                    if len(kinds) == 1:
                        enrollment_kinds[symbol] = kinds[0]

            cursor.execute(
                """SELECT source_symbol,horizon,endpoint_session,maturity,
                          endpoint_quality,endpoint_reason,endpoint_numerator,
                          endpoint_denominator,path_quality,path_reasons,
                          mfe_numerator,mfe_denominator,mae_numerator,mae_denominator,
                          mdd_numerator,mdd_denominator,
                          mfe_quality,mfe_reason,mae_quality,mae_reason,
                          mdd_quality,mdd_reason,price_coordinate,scope,
                          path_rule_version,calendar_revision
                   FROM source_forward_path_facts f
                   WHERE f.target_session=%s
                     AND (
                         f.source_capture_id=%s
                         OR EXISTS (
                             SELECT 1 FROM source_captures c
                             WHERE c.capture_id=f.source_capture_id
                               AND c.parser_contract='BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1'
                         )
                     )
                     AND f.horizon=ANY(%s)
                     AND f.path_rule_version=%s
                     AND f.price_coordinate='FORWARD_ADJUSTED'
                     AND f.scope='NON_PIT_EXPLORATORY'
                     AND f.target_session<=%s AND f.endpoint_session<=%s
                   ORDER BY f.horizon,f.calendar_revision,f.source_symbol""",
                (
                    target,
                    capture,
                    list(horizons),
                    PATH_VERSION,
                    research_cutoff,
                    research_cutoff,
                ),
            )
            forward_by_horizon: dict[int, dict[str, dict[str, Any]]] = {
                horizon: {} for horizon in horizons
            }
            forward_path_scopes: dict[tuple[str, int], dict[str, dict[str, Any]]] = {}
            forward_rows = cursor.fetchall()
            calendar_compatibility: dict[tuple[Any, ...], bool] = {}
            for row in forward_rows:
                (
                    symbol,
                    horizon,
                    endpoint_session,
                    maturity,
                    endpoint_quality,
                    endpoint_reason,
                    endpoint_numerator,
                    endpoint_denominator,
                    path_quality,
                    path_reasons,
                    mfe_numerator,
                    mfe_denominator,
                    mae_numerator,
                    mae_denominator,
                    mdd_numerator,
                    mdd_denominator,
                    mfe_quality,
                    mfe_reason,
                    mae_quality,
                    mae_reason,
                    mdd_quality,
                    mdd_reason,
                    coordinate,
                    scope,
                    path_version,
                    forward_calendar_revision,
                ) = row
                compatibility_key = (
                    calendar_revision,
                    forward_calendar_revision,
                    target,
                    endpoint_session,
                )
                if compatibility_key not in calendar_compatibility:
                    calendar_compatibility[compatibility_key] = (
                        _forward_calendar_matches_rule_scope(
                            rule_revision=calendar_revision,
                            forward_revision=forward_calendar_revision,
                            target_session=target,
                            endpoint_session=endpoint_session,
                        )
                    )
                compatible_calendar = calendar_compatibility[compatibility_key]
                scoped_rows = forward_path_scopes.setdefault(
                    (forward_calendar_revision, horizon), {}
                )
                if symbol in scoped_rows:
                    raise ResearchFactConflict("FEP同T0期限存在重复Forward来源代码")
                forward = {
                    "endpoint_session": endpoint_session,
                    "maturity": maturity,
                    "endpoint_quality": endpoint_quality,
                    "endpoint_reason": endpoint_reason,
                    "endpoint_numerator": endpoint_numerator,
                    "endpoint_denominator": endpoint_denominator,
                    "path_quality": path_quality,
                    "path_reasons": list(path_reasons or ()),
                    "mfe_numerator": mfe_numerator,
                    "mfe_denominator": mfe_denominator,
                    "mae_numerator": mae_numerator,
                    "mae_denominator": mae_denominator,
                    "mdd_numerator": mdd_numerator,
                    "mdd_denominator": mdd_denominator,
                    "mfe_quality": mfe_quality,
                    "mfe_reason": mfe_reason,
                    "mae_quality": mae_quality,
                    "mae_reason": mae_reason,
                    "mdd_quality": mdd_quality,
                    "mdd_reason": mdd_reason,
                    "valid_forward_identity": (
                        coordinate == "FORWARD_ADJUSTED"
                        and scope == "NON_PIT_EXPLORATORY"
                        and path_version == PATH_VERSION
                        and compatible_calendar
                        and endpoint_session <= research_cutoff
                    ),
                }
                scoped_rows[symbol] = forward
                if compatible_calendar:
                    if symbol in forward_by_horizon[horizon]:
                        raise ResearchFactConflict(
                            "FEP同T0期限命中多个兼容Forward日历版本"
                        )
                    forward_by_horizon[horizon][symbol] = forward

            cursor.execute(
                """SELECT id,contract_version,calendar_revision,source_count,
                          eligible_count,source_time_quality,source_clock_role
                   FROM source_market_breadth_days
                   WHERE target_session=%s AND source_capture_id=%s
                     AND target_session<=%s
                     AND price_coordinate='FORWARD_ADJUSTED'
                   ORDER BY contract_version,calendar_revision""",
                (target, capture, research_cutoff),
            )
            market_days = cursor.fetchall()
            market = None
            if len(market_days) == 1:
                (
                    breadth_day_id,
                    contract_version,
                    breadth_calendar_revision,
                    market_source_count,
                    market_eligible_count,
                    market_time_quality,
                    market_clock_role,
                ) = market_days[0]
                cursor.execute(
                    """SELECT source_symbol,delta_indicator,classification,
                              primary_unknown_reason
                       FROM source_market_breadth_symbols
                       WHERE breadth_day_id=%s AND target_session=%s
                         AND source_capture_id=%s
                         AND target_session<=%s
                         AND price_coordinate='FORWARD_ADJUSTED'
                       ORDER BY source_symbol""",
                    (
                        breadth_day_id,
                        target,
                        capture,
                        research_cutoff,
                    ),
                )
                market_rows = cursor.fetchall()
                deltas = [row[1] for row in market_rows if row[1] is not None]
                reasons = Counter(
                    row[3] for row in market_rows if row[1] is None and row[3]
                )
                market = {
                    "day_id": breadth_day_id,
                    "contract_version": contract_version,
                    "calendar_revision": breadth_calendar_revision,
                    "source_count": market_source_count,
                    "eligible_count": market_eligible_count,
                    "time_quality": market_time_quality,
                    "clock_role": market_clock_role,
                    "row_count": len(market_rows),
                    "symbols": {row[0] for row in market_rows},
                    "eligible_row_count": len(deltas),
                    "metric": Fraction(sum(deltas), len(deltas)) if deltas else None,
                    "reason_counts": dict(reasons),
                    "complete_for_condition": (
                        breadth_calendar_revision == calendar_revision
                        and market_source_count == len(rule_facts)
                        and len(market_rows) == market_source_count
                        and {row[0] for row in market_rows} == set(rule_facts)
                        and market_eligible_count == market_source_count
                        and len(deltas) == market_eligible_count
                        and market_time_quality != "UNKNOWN"
                    ),
                }

            contexts.append(
                {
                    "target_session": target,
                    "source_capture_id": capture,
                    "rule_id": rule,
                    "rule_version": rule_version,
                    "profile_revision": profile_revision,
                    "profile_family": profile_revision.split("|", 1)[0],
                    "history_session_count": history_count,
                    "d1_history_session_count": d1_history_count,
                    "event_window_start": event_window_start,
                    "calendar_revision": calendar_revision,
                    "source_time_quality": source_time_quality,
                    "parser_contract": parser_contract,
                    "source_clock_role": source_clock_role,
                    "source_available_at": scope_rows[0][17],
                    "rule_facts": rule_facts,
                    "raw_symbols": raw_symbol_set,
                    "raw_count": len(raw_symbols),
                    "enrollments": enrollment_kinds,
                    "enrollment_complete": enrollment_complete,
                    "forward_by_horizon": forward_by_horizon,
                    "forward_path_scopes": forward_path_scopes,
                    "market": market,
                }
            )
    return contexts


def _ratio(numerator: Any, denominator: Any) -> str | None:
    if numerator is None or denominator is None:
        return None
    if int(denominator) <= 0:
        raise ResearchFactConflict("FEP持久化分母必须为正")
    return str(Fraction(int(numerator), int(denominator)))


_T0_KEY_COLUMNS = (
    "target_session",
    "rule_id",
    "lane",
    "horizon",
    "group_code",
    "metric_code",
    "condition_code",
)
_EQUAL_DATE_KEY_COLUMNS = (
    "period_start_session",
    "period_end_session",
    "rule_id",
    "lane",
    "horizon",
    "group_code",
    "metric_code",
    "condition_code",
)


def _fep_business_key(row: tuple[Any, ...]) -> tuple[Any, ...]:
    summary_scope = row[_COLUMNS.index("summary_scope")]
    key_columns = _T0_KEY_COLUMNS if summary_scope == "T0" else _EQUAL_DATE_KEY_COLUMNS
    return (summary_scope, *(row[_COLUMNS.index(name)] for name in key_columns))


def fep_ledger_key(
    summary_scope: str,
    target: date | None,
    start: date | None,
    end: date | None,
    rule: str,
    lane: str,
    horizon: int,
) -> tuple[str, date]:
    if summary_scope == "T0" and target is not None:
        return f"T0:{target.isoformat()}:{rule}:{lane}:{horizon}", target
    if summary_scope == "EQUAL_DATE" and start is not None and end is not None:
        return (
            f"EQUAL_DATE:{start.isoformat()}..{end.isoformat()}:{rule}:{lane}:{horizon}",
            end,
        )
    raise ValueError("FEP台账缺少真实区间或T0交易日")


def invalidate_fep_scopes_in_cursor(
    cursor: Any, deleted: Sequence[Sequence[Any]]
) -> None:
    from stock_a.storage.postgres.completeness_ledger import (
        invalidate_module_session_completeness_in_cursor,
    )

    for key, day in sorted({fep_ledger_key(*row) for row in deleted}):
        invalidate_module_session_completeness_in_cursor(
            cursor,
            module_code="FEP_BASELINE",
            target_sessions=(day,),
            scope_key=key,
            invalidated_reason="FEP_CURRENT_SCOPE_RESTATED",
        )


def _row_values(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row.get(column) for column in _COLUMNS)


def persist_fep_baseline_rows(
    config: Mapping[str, Any],
    rows: list[Mapping[str, Any]],
    *,
    allow_statistical_restatement: bool = True,
) -> dict[str, Any]:
    """以一个串行化事务按单一有效业务键幂等写入与合法修订替换；禁止早截止降级已成熟事实。"""
    if not rows:
        raise ValueError("FEP没有可持久化的typed结果")
    values = [_row_values(row) for row in rows]
    if any(len(value) != len(_COLUMNS) for value in values):
        raise ValueError("FEP typed行列结构不完整")
    insert_sql = (
        f"INSERT INTO {_TABLE} ({','.join(_COLUMNS)}) "
        f"VALUES ({','.join(['%s'] * len(_COLUMNS))}) ON CONFLICT DO NOTHING"
    )
    rules = sorted({row[5] for row in values})
    summary_scope_index = _COLUMNS.index("summary_scope")
    status_index = _COLUMNS.index("status")
    cutoff_index = _COLUMNS.index("research_cutoff")
    cutoffs = sorted({row[0] for row in values})
    horizons = sorted({row[17] for row in values})
    lanes = sorted({row[16] for row in values})
    if (
        any(
            (type(row[1]) is not int or row[1] <= 0)
            if row[summary_scope_index] == "T0"
            else row[1] is not None
            for row in values
        )
        or any(row[summary_scope_index] not in {"T0", "EQUAL_DATE"} for row in values)
        or len(cutoffs) != 1
    ):
        raise ValueError("单次FEP写入必须绑定唯一截止与合法T0来源捕获")

    expected_by_key: dict[tuple[Any, ...], tuple[Any, ...]] = {}
    for value in values:
        key = _fep_business_key(value)
        if key in expected_by_key and expected_by_key[key] != value:
            raise ResearchFactConflict("FEP输入批次同业务键包含异内容")
        expected_by_key[key] = value

    t0_key_set = set(_T0_KEY_COLUMNS) | {"summary_scope"}
    equal_key_set = set(_EQUAL_DATE_KEY_COLUMNS) | {"summary_scope"}
    t0_updatable_cols = tuple(c for c in _COLUMNS if c not in t0_key_set)
    equal_updatable_cols = tuple(c for c in _COLUMNS if c not in equal_key_set)
    t0_key_filter = " AND ".join(f"{column}=%s" for column in _T0_KEY_COLUMNS)
    equal_key_filter = " AND ".join(
        f"{column} IS NOT DISTINCT FROM %s" for column in _EQUAL_DATE_KEY_COLUMNS
    )
    update_t0_sql = (
        f"UPDATE {_TABLE} SET "
        + ",".join(f"{column}=%s" for column in t0_updatable_cols)
        + f" WHERE summary_scope='T0' AND {t0_key_filter}"
    )
    update_equal_sql = (
        f"UPDATE {_TABLE} SET "
        + ",".join(f"{column}=%s" for column in equal_updatable_cols)
        + f" WHERE summary_scope='EQUAL_DATE' AND {equal_key_filter}"
    )

    t0_sessions = sorted(
        {
            row[_COLUMNS.index("target_session")]
            for row in values
            if row[summary_scope_index] == "T0"
            and row[_COLUMNS.index("target_session")] is not None
        }
    )
    equal_periods = sorted(
        {
            (
                row[_COLUMNS.index("period_start_session")],
                row[_COLUMNS.index("period_end_session")],
            )
            for row in values
            if row[summary_scope_index] == "EQUAL_DATE"
        }
    )

    with _transaction(config, write=True, statement_timeout_ms=90000) as (
        _,
        cursor,
        _,
    ):
        cursor.executemany(insert_sql, values)
        inserted = cursor.rowcount
        stored: list[tuple[Any, ...]] = []
        if t0_sessions:
            cursor.execute(
                f"""SELECT {",".join(_COLUMNS)} FROM {_TABLE}
                    WHERE summary_scope='T0'
                      AND target_session=ANY(%s::date[])
                      AND rule_id=ANY(%s) AND horizon=ANY(%s) AND lane=ANY(%s)""",
                (t0_sessions, rules, horizons, lanes),
            )
            stored.extend(cursor.fetchall())
        if equal_periods:
            starts = [p[0] for p in equal_periods]
            ends = [p[1] for p in equal_periods]
            cursor.execute(
                f"""SELECT {",".join(_COLUMNS)} FROM {_TABLE}
                    WHERE summary_scope='EQUAL_DATE'
                      AND (period_start_session, period_end_session) IN (
                          SELECT * FROM unnest(%s::date[], %s::date[])
                      )
                      AND rule_id=ANY(%s) AND horizon=ANY(%s) AND lane=ANY(%s)""",
                (starts, ends, rules, horizons, lanes),
            )
            stored.extend(cursor.fetchall())
        stored_by_key = {_fep_business_key(tuple(row)): tuple(row) for row in stored}
        if len(stored_by_key) != len(stored):
            raise ResearchFactConflict("FEP已存范围存在重复业务键；事务已回滚")
        restated = 0
        protected_mature = 0
        not_due_count_index = _COLUMNS.index("not_due_count")
        not_due_date_count_index = _COLUMNS.index("not_due_date_count")
        valid_date_count_index = _COLUMNS.index("valid_date_count")
        target_session_index = _COLUMNS.index("target_session")
        rule_id_index = _COLUMNS.index("rule_id")
        rule_version_index = _COLUMNS.index("rule_version")
        profile_family_index = _COLUMNS.index("profile_family")
        calendar_revision_index = _COLUMNS.index("calendar_revision")
        path_rule_version_index = _COLUMNS.index("path_rule_version")
        source_time_quality_index = _COLUMNS.index("source_time_quality")
        parser_contract_index = _COLUMNS.index("parser_contract")
        lane_index = _COLUMNS.index("lane")
        horizon_index = _COLUMNS.index("horizon")
        restated_t0_partitions: set[tuple[Any, ...]] = set()
        t0_semantic_indexes = tuple(
            i for i, col in enumerate(_COLUMNS) if col != "research_cutoff"
        )
        for key, expected in expected_by_key.items():
            actual = stored_by_key.get(key)
            if actual is None:
                raise ResearchFactConflict("FEP业务键写入后未读回")
            if actual == expected:
                continue
            # B3: 保护已成熟 T0 及 EQUAL_DATE 事实不被较早 research_cutoff 降级或覆盖
            is_earlier_cutoff = (
                actual[cutoff_index] is not None
                and expected[cutoff_index] is not None
                and actual[cutoff_index] > expected[cutoff_index]
            )
            if is_earlier_cutoff:
                if expected[summary_scope_index] == "T0" and (
                    (
                        expected[status_index] == "NOT_DUE"
                        and actual[status_index] != "NOT_DUE"
                    )
                    or int(expected[not_due_count_index] or 0)
                    > int(actual[not_due_count_index] or 0)
                ):
                    protected_mature += 1
                    continue
                if expected[summary_scope_index] == "EQUAL_DATE" and (
                    int(expected[not_due_date_count_index] or 0)
                    > int(actual[not_due_date_count_index] or 0)
                    or (
                        int(expected[not_due_date_count_index] or 0) > 0
                        and int(expected[valid_date_count_index] or 0)
                        < int(actual[valid_date_count_index] or 0)
                    )
                ):
                    protected_mature += 1
                    continue
            if not allow_statistical_restatement:
                raise ResearchFactConflict(
                    "同一FEP业务键的已存typed内容不同；事务已回滚"
                )
            if expected[summary_scope_index] == "T0":
                update_sql = update_t0_sql
                upd_cols = t0_updatable_cols
                key_cols = _T0_KEY_COLUMNS
            else:
                update_sql = update_equal_sql
                upd_cols = equal_updatable_cols
                key_cols = _EQUAL_DATE_KEY_COLUMNS
            cursor.execute(
                update_sql,
                tuple(expected[_COLUMNS.index(name)] for name in upd_cols)
                + tuple(expected[_COLUMNS.index(name)] for name in key_cols),
            )
            if cursor.rowcount != 1:
                raise ResearchFactConflict("FEP同键定点修订未更新唯一业务行")
            restated += 1
            if expected[summary_scope_index] == "T0" and any(
                actual[idx] != expected[idx] for idx in t0_semantic_indexes
            ):
                restated_t0_partitions.add(
                    (
                        expected[target_session_index],
                        expected[rule_id_index],
                        expected[rule_version_index],
                        expected[profile_family_index],
                        expected[calendar_revision_index],
                        expected[path_rule_version_index],
                        expected[source_time_quality_index],
                        expected[parser_contract_index],
                        expected[lane_index],
                        expected[horizon_index],
                    )
                )
        # B2: 若单日 T0 发生真实数值修订，事务内同步失效覆盖该日但未在本次批次重算的其他旧 EQUAL_DATE 汇总
        invalidated_stale_equal_count = 0
        invalidated_equal_cutoffs: set[date] = set()
        invalidated_scopes = []
        if restated_t0_partitions:
            equal_partitions = {}
            context_indexes = (
                rule_id_index,
                rule_version_index,
                profile_family_index,
                calendar_revision_index,
                path_rule_version_index,
                source_time_quality_index,
                parser_contract_index,
                lane_index,
                horizon_index,
            )
            for value in values:
                if value[summary_scope_index] == "EQUAL_DATE":
                    context_key = tuple(value[index] for index in context_indexes)
                    equal_partitions.setdefault(context_key, set()).add(
                        (
                            value[_COLUMNS.index("period_start_session")],
                            value[_COLUMNS.index("period_end_session")],
                        )
                    )
            for (
                t0_day,
                r_id,
                r_ver,
                p_fam,
                c_rev,
                p_ver,
                stq,
                p_ctr,
                ln,
                hrz,
            ) in sorted(restated_t0_partitions):
                batch_equal_periods = sorted(
                    equal_partitions.get(
                        (r_id, r_ver, p_fam, c_rev, p_ver, stq, p_ctr, ln, hrz), ()
                    )
                )
                if batch_equal_periods:
                    cursor.execute(
                        f"""DELETE FROM {_TABLE}
                            WHERE summary_scope='EQUAL_DATE'
                              AND source_capture_id IS NULL
                              AND rule_id=%s AND rule_version=%s
                              AND profile_family=%s AND calendar_revision=%s
                              AND path_rule_version=%s AND source_time_quality=%s
                              AND parser_contract=%s AND lane=%s AND horizon=%s
                              AND period_start_session<=%s AND %s<=period_end_session
                              AND NOT (
                                  (period_start_session, period_end_session) IN (
                                      SELECT * FROM unnest(%s::date[], %s::date[])
                                  )
                              )
                            RETURNING research_cutoff, summary_scope, target_session,
                                      period_start_session, period_end_session, rule_id, lane, horizon""",
                        (
                            r_id,
                            r_ver,
                            p_fam,
                            c_rev,
                            p_ver,
                            stq,
                            p_ctr,
                            ln,
                            hrz,
                            t0_day,
                            t0_day,
                            [p[0] for p in batch_equal_periods],
                            [p[1] for p in batch_equal_periods],
                        ),
                    )
                else:
                    cursor.execute(
                        f"""DELETE FROM {_TABLE}
                            WHERE summary_scope='EQUAL_DATE'
                              AND source_capture_id IS NULL
                              AND rule_id=%s AND rule_version=%s
                              AND profile_family=%s AND calendar_revision=%s
                              AND path_rule_version=%s AND source_time_quality=%s
                              AND parser_contract=%s AND lane=%s AND horizon=%s
                              AND period_start_session<=%s AND %s<=period_end_session
                            RETURNING research_cutoff, summary_scope, target_session,
                                      period_start_session, period_end_session, rule_id, lane, horizon""",
                        (
                            r_id,
                            r_ver,
                            p_fam,
                            c_rev,
                            p_ver,
                            stq,
                            p_ctr,
                            ln,
                            hrz,
                            t0_day,
                            t0_day,
                        ),
                    )
                deleted_cutoffs = cursor.fetchall()
                invalidated_stale_equal_count += len(deleted_cutoffs)
                invalidated_scopes.extend(row[1:] for row in deleted_cutoffs)
                invalidated_equal_cutoffs.update(
                    row[0] for row in deleted_cutoffs if row[0] is not None
                )
        if invalidated_equal_cutoffs:
            cursor.execute(
                """UPDATE stock.data_job_progress p
                   SET status='NOT_COMPUTED', completed_units=0, expected_rows=NULL,
                       verified_rows=NULL, inserted_rows=0, updated_rows=0,
                       quality_status=NULL, error_code='DERIVED_RESULT_CLEARED',
                       error_message='单日FEP统计已修订，覆盖该日的旧区间汇总已失效。',
                       updated_at=clock_timestamp(), completed_at=NULL, verified_at=NULL
                   FROM stock.data_jobs j
                   WHERE p.job_id=j.job_id
                     AND p.business_table='stock.source_fep_baseline_facts'
                     AND j.research_cutoff=ANY(%s)
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')""",
                (sorted(invalidated_equal_cutoffs),),
            )
        from stock_a.storage.postgres import completeness_ledger

        invalidate_fep_scopes_in_cursor(cursor, invalidated_scopes)
        scope_columns = (
            "summary_scope",
            "target_session",
            "period_start_session",
            "period_end_session",
            "rule_id",
            "lane",
            "horizon",
        )
        scope_indexes = tuple(_COLUMNS.index(col) for col in scope_columns)
        scopes = {}
        for value in values:
            dimensions = tuple(value[i] for i in scope_indexes)
            scopes.setdefault(dimensions, []).append(value)
        for dimensions, expected_rows in scopes.items():
            scope_key, ledger_day = fep_ledger_key(*dimensions)
            where = " AND ".join(
                f"{col} IS NOT DISTINCT FROM %s" for col in scope_columns
            )
            cursor.execute(
                f"SELECT {','.join(_COLUMNS)} FROM {_TABLE} WHERE {where}", dimensions
            )
            actual_rows = [tuple(row) for row in cursor.fetchall()]
            if actual_rows and all(
                row[cutoff_index] > cutoffs[0] for row in actual_rows
            ):
                continue
            scope_complete = {row[cutoff_index] for row in actual_rows} == {
                cutoffs[0]
            } and set(map(_fep_business_key, actual_rows)) == set(
                map(_fep_business_key, expected_rows)
            )
            if dimensions[0] == "T0":
                expected_count = 13
                scope_complete = scope_complete and not _validate_fep_baseline_closure(
                    actual_rows, require_equal_date=False
                )
                scope_complete = scope_complete and not any(
                    row[_COLUMNS.index("not_computed_count")] for row in actual_rows
                )
            else:
                expected_count = 4
                group_indexes = tuple(
                    _COLUMNS.index(col)
                    for col in ("group_code", "metric_code", "condition_code")
                )
                scope_complete = scope_complete and {
                    tuple(row[i] for i in group_indexes) for row in actual_rows
                } == {
                    ("MATCH_VS_NO_MATCH", "RAW_CLOSE_RETURN", condition)
                    for condition in (
                        "ALL",
                        "B_FIXED_POSITIVE",
                        "B_FIXED_NON_POSITIVE",
                        "B_FIXED_UNKNOWN",
                    )
                }
            completeness_ledger.complete_module_write_in_cursor(
                cursor,
                module_code="FEP_BASELINE",
                target_session=ledger_day,
                scope_key=scope_key,
                row_count=len(actual_rows),
                expected_row_count=expected_count,
                completeness_status="COMPLETE" if scope_complete else "INCOMPLETE",
                due_cutoff_session=cutoffs[0] if scope_complete else None,
                invalidated_reason=None
                if scope_complete
                else "FEP_SCOPE_CLOSURE_UNVERIFIED",
            )
    return {
        "inserted_row_count": inserted,
        "verified_row_count": len(expected_by_key),
        "restated_row_count": restated,
        "protected_mature_count": protected_mature,
        "invalidated_stale_equal_date_count": invalidated_stale_equal_count,
        "status": "PERSISTED_AND_IDEMPOTENT",
        "database_write_attempted": True,
        "transaction": "SERIALIZABLE_SINGLE_BATCH",
    }


def _validate_fep_baseline_closure(
    rows: list[tuple[Any, ...]],
    *,
    require_equal_date: bool = True,
) -> list[str]:
    """证明每个T0三组、比较行及（在跨日模式下）四个条件日期分区都完整且唯一。"""
    reasons = []
    if not rows:
        return ["FEP_READER_T0_ROWS_MISSING"]
    keys = [_fep_business_key(tuple(row)) for row in rows]
    if len(keys) != len(set(keys)):
        reasons.append("FEP_READER_DUPLICATE_BUSINESS_SCOPE")
    index = {name: _COLUMNS.index(name) for name in _COLUMNS}
    t0_rows = [row for row in rows if row[index["summary_scope"]] == "T0"]
    equal_rows = [row for row in rows if row[index["summary_scope"]] == "EQUAL_DATE"]
    if len(t0_rows) + len(equal_rows) != len(rows):
        reasons.append("FEP_READER_UNKNOWN_SUMMARY_SCOPE")
    expected_t0 = {
        (group, metric, "ALL")
        for group in ("MATCH", "NO_MATCH", "UNKNOWN")
        for metric in ("RAW_CLOSE_RETURN", "RAW_MFE", "RAW_MAE", "RAW_MDD_CLOSE")
    } | {("MATCH_VS_NO_MATCH", "RAW_CLOSE_RETURN", "ALL")}
    targets = sorted({row[index["target_session"]] for row in t0_rows})
    if not targets:
        reasons.append("FEP_READER_T0_ROWS_MISSING")
    for target in targets:
        day_rows = [row for row in t0_rows if row[index["target_session"]] == target]
        by_scope = {
            (
                row[index["group_code"]],
                row[index["metric_code"]],
                row[index["condition_code"]],
            ): row
            for row in day_rows
        }
        if len(by_scope) != len(day_rows) or set(by_scope) != expected_t0:
            reasons.append("FEP_READER_T0_GROUP_METRIC_INCOMPLETE")
            continue
        match_row = by_scope[("MATCH", "RAW_CLOSE_RETURN", "ALL")]
        source_count = match_row[index["source_pool_count"]]
        true_count = match_row[index["t0_match_count"]]
        false_count = match_row[index["t0_no_match_count"]]
        unknown_state_count = match_row[index["t0_unknown_count"]]
        state_denominators = {
            tuple(
                row[index[name]]
                for name in (
                    "source_pool_count",
                    "t0_match_count",
                    "t0_no_match_count",
                    "t0_unknown_count",
                )
            )
            for row in day_rows
        }
        if (
            None in (source_count, true_count, false_count, unknown_state_count)
            or true_count + false_count + unknown_state_count != source_count
            or state_denominators
            != {(source_count, true_count, false_count, unknown_state_count)}
        ):
            reasons.append("FEP_READER_T0_STATE_DENOMINATOR_OPEN")
        lane_member_column = {
            "ENTRY": "entry_count",
            "DAILY_LANDMARK": "daily_landmark_count",
            "REENTRY": "reentry_count",
        }.get(rows[0][index["lane"]])
        if lane_member_column is None:
            reasons.append("FEP_READER_LANE_INVALID")
            continue
        expected_members = {
            "MATCH": match_row[index[lane_member_column]],
            "NO_MATCH": false_count,
            "UNKNOWN": unknown_state_count,
        }
        for group, expected_member_count in expected_members.items():
            group_rows = [
                by_scope[(group, metric, "ALL")]
                for metric in (
                    "RAW_CLOSE_RETURN",
                    "RAW_MFE",
                    "RAW_MAE",
                    "RAW_MDD_CLOSE",
                )
            ]
            if any(
                row[index["member_count"]] != expected_member_count
                for row in group_rows
            ):
                reasons.append("FEP_READER_T0_GROUP_DENOMINATOR_MISMATCH")
            path_rows = group_rows[1:]
            endpoint_row = group_rows[0]
            endpoint_due_count = endpoint_row[index["due_count"]]
            endpoint_not_due_count = endpoint_row[index["not_due_count"]]
            endpoint_member_count = endpoint_row[index["member_count"]]
            if (
                any(
                    type(value) is not int or value < 0
                    for value in (
                        endpoint_due_count,
                        endpoint_not_due_count,
                        endpoint_member_count,
                    )
                )
                or endpoint_due_count + endpoint_not_due_count != endpoint_member_count
            ):
                reasons.append("FEP_READER_T0_ENDPOINT_MATURITY_DENOMINATOR_OPEN")
            due_counts = {row[index["due_count"]] for row in path_rows}
            if len(due_counts) != 1 or any(
                type(row[index["due_count"]]) is not int or row[index["due_count"]] < 0
                for row in path_rows
            ):
                reasons.append("FEP_READER_T0_PATH_METRIC_DUE_DENOMINATOR_MISMATCH")
            for row in path_rows:
                member_count = row[index["member_count"]]
                due_count = row[index["due_count"]]
                not_due_count = row[index["not_due_count"]]
                observed_count = row[index["observed_count"]]
                unknown_count = row[index["unknown_count"]]
                not_computed_count = row[index["not_computed_count"]]
                counts = (
                    member_count,
                    due_count,
                    not_due_count,
                    observed_count,
                    unknown_count,
                    not_computed_count,
                )
                if (
                    any(type(value) is not int or value < 0 for value in counts)
                    or due_count != endpoint_due_count
                    or (
                        not_due_count
                        + observed_count
                        + unknown_count
                        + not_computed_count
                        != member_count
                    )
                ):
                    reasons.append("FEP_READER_T0_PATH_METRIC_QUALITY_PARTITION_OPEN")
                expected_status = (
                    "NOT_EVALUABLE"
                    if member_count == 0
                    else "OBSERVED"
                    if observed_count > 0
                    else "NOT_DUE"
                    if not_due_count == member_count
                    else "UNKNOWN"
                    if unknown_count > 0
                    else "NOT_COMPUTED"
                )
                if row[index["status"]] != expected_status:
                    reasons.append("FEP_READER_T0_PATH_METRIC_STATUS_MISMATCH")
                for quantile in ("p25", "p50", "p75"):
                    numerator = row[index[f"{quantile}_numerator"]]
                    denominator = row[index[f"{quantile}_denominator"]]
                    if (
                        (numerator is None) != (denominator is None)
                        or denominator is not None
                        and (int(denominator) <= 0 or observed_count == 0)
                        or observed_count > 0
                        and (numerator is None or denominator is None)
                    ):
                        reasons.append("FEP_READER_T0_PATH_METRIC_QUANTILE_MISMATCH")
        if by_scope.get(("MATCH_VS_NO_MATCH", "RAW_CLOSE_RETURN", "ALL")) is None:
            reasons.append("FEP_READER_T0_COMPARISON_MISSING")

    if require_equal_date:
        expected_conditions = {
            ("MATCH_VS_NO_MATCH", "RAW_CLOSE_RETURN", condition)
            for condition in (
                "ALL",
                "B_FIXED_POSITIVE",
                "B_FIXED_NON_POSITIVE",
                "B_FIXED_UNKNOWN",
            )
        }
        equal_scopes = [
            (
                row[index["group_code"]],
                row[index["metric_code"]],
                row[index["condition_code"]],
            )
            for row in equal_rows
        ]
        if (
            len(equal_scopes) != len(set(equal_scopes))
            or set(equal_scopes) != expected_conditions
        ):
            reasons.append("FEP_READER_EQUAL_DATE_CONDITIONS_INCOMPLETE")
        if equal_rows:
            expected_start = min(targets) if targets else None
            expected_end = max(targets) if targets else None
            requested = len(targets)
            for row in equal_rows:
                if (
                    row[index["period_start_session"]] != expected_start
                    or row[index["period_end_session"]] != expected_end
                    or row[index["requested_date_count"]] != requested
                ):
                    reasons.append("FEP_READER_EQUAL_DATE_RANGE_MISMATCH")
                    break
    return sorted(set(reasons))


def _comparison_group(row: tuple[Any, ...] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    index = {name: _COLUMNS.index(name) for name in _COLUMNS}
    return {
        "status": row[index["status"]],
        "member_count": row[index["member_count"]],
        "due_count": row[index["due_count"]],
        "not_due_count": row[index["not_due_count"]],
        "observed_count": row[index["observed_count"]],
        "unknown_count": row[index["unknown_count"]],
        "not_computed_count": row[index["not_computed_count"]],
        "p25": _ratio(row[index["p25_numerator"]], row[index["p25_denominator"]]),
        "p50": _ratio(row[index["p50_numerator"]], row[index["p50_denominator"]]),
        "p75": _ratio(row[index["p75_numerator"]], row[index["p75_denominator"]]),
    }


def _same_t0_lane_comparison(
    rows: list[tuple[Any, ...]], *, counterpart_closure_reasons: list[str]
) -> dict[str, Any]:
    """从同一typed表的T0 MATCH行生成只读、日期等权lane对照。"""
    index = {name: _COLUMNS.index(name) for name in _COLUMNS}
    identity_fields = (
        "source_capture_id",
        "source_capture_id",
        "target_session",
        "rule_id",
        "rule_version",
        "profile_family",
        "profile_revision",
        "history_session_count",
        "d1_history_session_count",
        "event_window_start",
        "calendar_revision",
        "path_rule_version",
        "source_time_quality",
        "parser_contract",
        "horizon",
        "summary_scope",
        "group_code",
        "condition_code",
        "market_condition_code",
        "market_time_quality",
        "entity_code",
        "target_code",
        "scope",
        "price_coordinate",
    )
    identity_indexes = tuple(index[name] for name in identity_fields)
    groups: dict[tuple[str, date, str], tuple[Any, ...] | None] = {}
    dates = sorted(
        {
            row[index["target_session"]]
            for row in rows
            if row[index["summary_scope"]] == "T0"
            and row[index["group_code"]] == "MATCH"
        }
    )
    duplicate_keys: set[tuple[str, date, str]] = set()
    for row in rows:
        if (
            row[index["summary_scope"]] != "T0"
            or row[index["group_code"]] != "MATCH"
            or row[index["condition_code"]] != "ALL"
        ):
            continue
        key = (
            row[index["lane"]],
            row[index["target_session"]],
            row[index["metric_code"]],
        )
        if key in groups:
            duplicate_keys.add(key)
        else:
            groups[key] = row

    metrics = []
    for metric_code in (
        "RAW_CLOSE_RETURN",
        "RAW_MFE",
        "RAW_MAE",
        "RAW_MDD_CLOSE",
    ):
        date_rows = []
        differences = []
        status_counts = Counter()
        for target in dates:
            entry_key = ("ENTRY", target, metric_code)
            reentry_key = ("REENTRY", target, metric_code)
            entry_row = groups.get(entry_key)
            reentry_row = groups.get(reentry_key)
            entry = _comparison_group(entry_row)
            reentry = _comparison_group(reentry_row)
            pair_status = "NO_COMPARABLE_PAIR"
            difference = None
            identity_matches = bool(
                entry_row is not None
                and reentry_row is not None
                and tuple(entry_row[i] for i in identity_indexes)
                == tuple(reentry_row[i] for i in identity_indexes)
            )
            if entry_key in duplicate_keys or reentry_key in duplicate_keys:
                pair_status = "INCOMPLETE"
            elif entry_row is not None and reentry_row is not None:
                if not identity_matches:
                    pair_status = "INPUT_IDENTITY_MISMATCH"
                elif (
                    entry["status"] == "OBSERVED"
                    and reentry["status"] == "OBSERVED"
                    and entry["observed_count"] > 0
                    and reentry["observed_count"] > 0
                    and entry["p50"] is not None
                    and reentry["p50"] is not None
                ):
                    pair_status = "OBSERVED"
                    difference = Fraction(reentry["p50"]) - Fraction(entry["p50"])
                    differences.append(difference)
                else:
                    statuses = {entry["status"], reentry["status"]}
                    pair_status = next(
                        (
                            status
                            for status in (
                                "INCOMPLETE",
                                "UNKNOWN",
                                "NOT_COMPUTED",
                                "NOT_DUE",
                                "NOT_EVALUABLE",
                            )
                            if status in statuses
                        ),
                        "NO_COMPARABLE_PAIR",
                    )
            status_counts[pair_status] += 1
            date_rows.append(
                {
                    "target_session": target.isoformat(),
                    "status": pair_status,
                    "entry": entry,
                    "reentry": reentry,
                    "reentry_minus_entry_p50": str(difference)
                    if difference is not None
                    else None,
                }
            )

        paired_dates = len(differences)
        status = (
            "NO_COMPARABLE_PAIR"
            if paired_dates == 0
            else "INSUFFICIENT_INDEPENDENT_DATES"
            if paired_dates == 1
            else "DESCRIPTIVE_ONLY"
        )
        metrics.append(
            {
                "metric_code": metric_code,
                "status": status,
                "requested_t0_date_count": len(dates),
                "paired_t0_date_count": paired_dates,
                "no_comparable_pair_date_count": status_counts["NO_COMPARABLE_PAIR"],
                "not_due_date_count": status_counts["NOT_DUE"],
                "unknown_date_count": status_counts["UNKNOWN"],
                "not_computed_date_count": status_counts["NOT_COMPUTED"],
                "incomplete_date_count": status_counts["INCOMPLETE"]
                + status_counts["INPUT_IDENTITY_MISMATCH"],
                "not_evaluable_date_count": status_counts["NOT_EVALUABLE"],
                "equal_date_mean_p50_difference": str(
                    sum(differences, Fraction()) / paired_dates
                )
                if paired_dates
                else None,
                "positive_direction_date_count": sum(
                    value > 0 for value in differences
                ),
                "negative_direction_date_count": sum(
                    value < 0 for value in differences
                ),
                "zero_direction_date_count": sum(value == 0 for value in differences),
                "dates": date_rows,
            }
        )

    overall = (
        "INCOMPLETE"
        if counterpart_closure_reasons
        else "DESCRIPTIVE_ONLY"
        if any(item["paired_t0_date_count"] > 1 for item in metrics)
        else "INSUFFICIENT_INDEPENDENT_DATES"
        if any(item["paired_t0_date_count"] == 1 for item in metrics)
        else "NO_COMPARABLE_PAIR"
    )
    return {
        "status": overall,
        "direction": "REENTRY_MINUS_ENTRY",
        "comparison_source": "PERSISTED_TYPED_T0_MATCH_ROWS",
        "scope": "NON_PIT_EXPLORATORY",
        "price_coordinate": "FORWARD_ADJUSTED",
        "capability": "DESCRIPTIVE_ONLY",
        "causal_or_strategy_claim": False,
        "reason_codes": counterpart_closure_reasons,
        "requested_t0_date_count": len(dates),
        "metrics": metrics,
    }


def _inspect_upstream_fep_keys_in_cursor(
    cursor: Any,
    *,
    target_sessions: Sequence[date],
    rule_ids: Sequence[str],
    horizons: Sequence[int],
    research_cutoff: date,
    due_by_day_horizon: Mapping[tuple[date, int], bool],
    endpoint_by_day_horizon: Mapping[tuple[date, int], date | None],
) -> dict[str, Any]:
    """在同一只读事务内对FEP直接上游（规则、QFQ总体、TRUE登记、到期Forward）执行轻量键级核验。"""
    sessions_list = sorted(set(target_sessions))
    rules_list = list(dict.fromkeys(rule_ids))
    horizons_list = sorted(set(horizons))
    if not sessions_list or not rules_list or not horizons_list:
        return {
            "upstream_rules": {},
            "qfq_mismatch_contexts": [],
            "incomplete_enrollments": [],
            "incomplete_forward": [],
        }

    # 1. 上游规则事实键集合（含 TRUE 事实 ID 与上下文身份）
    cursor.execute(
        """SELECT r.target_session, r.rule_id, r.source_capture_id,
                  r.rule_version, r.profile_revision, r.calendar_revision,
                  r.id, r.source_symbol, r.state
           FROM stock.source_rule_evaluations r
           JOIN stock.source_captures c
             ON c.capture_id=r.source_capture_id
            AND c.provider='BAOSTOCK'
            AND c.range_start_session<=r.target_session
            AND c.range_end_session>=r.target_session
            AND c.range_end_session<=%s
           WHERE r.target_session=ANY(%s::date[])
             AND r.rule_id=ANY(%s)
             AND r.scope='NON_PIT_EXPLORATORY'""",
        (research_cutoff, sessions_list, rules_list),
    )
    rule_scopes: dict[
        tuple[date, str],
        dict[tuple[int, str, str, str], dict[str, Any]],
    ] = {}
    all_true_fact_ids: list[int] = []
    for (
        t_day,
        r_id,
        cap_id,
        r_ver,
        p_rev,
        c_rev,
        fact_id,
        symbol,
        state,
    ) in cursor.fetchall():
        meta_key = (int(cap_id), str(r_ver), str(p_rev), str(c_rev))
        bucket = rule_scopes.setdefault((t_day, str(r_id)), {}).setdefault(
            meta_key,
            {
                "symbols": set(),
                "true_fact_ids": set(),
                "duplicate_symbol": False,
            },
        )
        sym = str(symbol)
        if sym in bucket["symbols"]:
            bucket["duplicate_symbol"] = True
        bucket["symbols"].add(sym)
        if state == "TRUE":
            fid = int(fact_id)
            bucket["true_fact_ids"].add(fid)
            all_true_fact_ids.append(fid)

    # 2. C05：多捕获（含除权换基）统一核验合法 BAOSTOCK 来源、research_cutoff 与 adjustflag='2' 请求闭合
    cursor.execute(_VALID_QFQ_RESEARCH_UNIVERSE_SQL, (research_cutoff, sessions_list))
    qfq_symbols_by_day: dict[date, set[str]] = {}
    for s_day, symbol in cursor.fetchall():
        qfq_symbols_by_day.setdefault(s_day, set()).add(str(symbol))

    # 3. 核验每个 TRUE 规则事实在 source_research_enrollments 中恰好存在 1 条登记
    enroll_counts_by_fact: dict[int, int] = {}
    if all_true_fact_ids:
        cursor.execute(
            """SELECT rule_fact_id, count(*)::int
               FROM stock.source_research_enrollments
               WHERE rule_fact_id=ANY(%s::bigint[])
               GROUP BY rule_fact_id""",
            (sorted(set(all_true_fact_ids)),),
        )
        for fid, cnt in cursor.fetchall():
            enroll_counts_by_fact[int(fid)] = int(cnt)

    # 4. 核验已到期 horizon 的 Forward 键集合与官方端点日及日历兼容链（基于 0088 单一有效事实唯一键）
    cursor.execute(
        """SELECT f.target_session, f.horizon,
                  f.source_symbol, f.endpoint_session, f.calendar_revision
           FROM stock.source_forward_path_facts f
           WHERE f.target_session=ANY(%s::date[])
             AND f.horizon=ANY(%s)
             AND f.price_coordinate='FORWARD_ADJUSTED'
             AND f.scope='NON_PIT_EXPLORATORY'
             AND f.path_rule_version=%s
             AND f.endpoint_session<=%s""",
        (sessions_list, horizons_list, PATH_VERSION, research_cutoff),
    )
    forward_rows_by_day_h: dict[tuple[date, int], list[tuple[str, date, str]]] = {}
    for t_day, h_val, symbol, ep_day, f_cal_rev in cursor.fetchall():
        forward_rows_by_day_h.setdefault((t_day, int(h_val)), []).append(
            (str(symbol), ep_day, str(f_cal_rev))
        )

    upstream_rules: dict[tuple[date, str], list[tuple[int, str, str, str, int]]] = {}
    qfq_mismatch_contexts: list[dict[str, Any]] = []
    incomplete_enrollments: list[dict[str, Any]] = []
    incomplete_forward: list[dict[str, Any]] = []
    cal_compat_cache: dict[tuple[str, str, date, date], bool] = {}

    for day in sessions_list:
        for rule in rules_list:
            scopes_map = rule_scopes.get((day, rule), {})
            if not scopes_map:
                continue
            entries: list[tuple[int, str, str, str, int]] = []
            for meta_key, info in scopes_map.items():
                cap_id, r_ver, p_rev, c_rev = meta_key
                entries.append((cap_id, r_ver, p_rev, c_rev, len(info["symbols"])))
            upstream_rules[(day, rule)] = entries
            if len(scopes_map) != 1:
                continue
            meta_key, info = next(iter(scopes_map.items()))
            cap_id, _r_ver, _p_rev, c_rev = meta_key
            rule_symbols = info["symbols"]
            qfq_symbols = qfq_symbols_by_day.get(day, set())
            if info["duplicate_symbol"] or qfq_symbols != rule_symbols:
                qfq_mismatch_contexts.append(
                    {
                        "target_session": day.isoformat(),
                        "rule_id": rule,
                        "source_capture_id": cap_id,
                        "rule_symbol_count": len(rule_symbols),
                        "qfq_symbol_count": len(qfq_symbols),
                    }
                )
            true_ids = info["true_fact_ids"]
            missing_enroll = sum(
                1 for fid in true_ids if enroll_counts_by_fact.get(fid, 0) != 1
            )
            if missing_enroll > 0:
                incomplete_enrollments.append(
                    {
                        "target_session": day.isoformat(),
                        "rule_id": rule,
                        "true_fact_count": len(true_ids),
                        "invalid_enrollment_count": missing_enroll,
                    }
                )
            for h in horizons_list:
                if not due_by_day_horizon.get((day, h), False):
                    continue
                expected_ep = endpoint_by_day_horizon.get((day, h))
                raw_fwd = forward_rows_by_day_h.get((day, h), [])
                compat_symbols: set[str] = set()
                fwd_conflict = False
                for sym, ep_day, f_cal_rev in raw_fwd:
                    ckey = (c_rev, f_cal_rev, day, ep_day)
                    if ckey not in cal_compat_cache:
                        cal_compat_cache[ckey] = _forward_calendar_matches_rule_scope(
                            rule_revision=c_rev,
                            forward_revision=f_cal_rev,
                            target_session=day,
                            endpoint_session=ep_day,
                        )
                    if not cal_compat_cache[ckey]:
                        continue
                    if sym in compat_symbols or ep_day != expected_ep:
                        fwd_conflict = True
                        break
                    compat_symbols.add(sym)
                if fwd_conflict or compat_symbols != rule_symbols:
                    incomplete_forward.append(
                        {
                            "target_session": day.isoformat(),
                            "rule_id": rule,
                            "horizon": h,
                            "expected_symbols": len(rule_symbols),
                            "forward_symbols": len(compat_symbols),
                        }
                    )

    return {
        "upstream_rules": upstream_rules,
        "qfq_mismatch_contexts": qfq_mismatch_contexts,
        "incomplete_enrollments": incomplete_enrollments,
        "incomplete_forward": incomplete_forward,
    }


def read_fep_baseline(
    config: Mapping[str, Any],
    *,
    research_cutoff: date,
    source_capture_id: int | None = None,
    rule_id: str,
    horizon: int,
    lane: str,
    target_session: date | None = None,
    period_start: date | None = None,
    period_end: date | None = None,
) -> dict[str, Any]:
    """在同一只读快照事务中读取已完成的T0组统计及等权日期汇总，执行早as-of投影与独立完整性核验。"""
    if (
        type(research_cutoff) is not date
        or (
            source_capture_id is not None
            and (type(source_capture_id) is not int or source_capture_id <= 0)
        )
        or not isinstance(rule_id, str)
        or not rule_id.strip()
        or horizon not in {1, 3, 5}
        or lane not in {"ENTRY", "DAILY_LANDMARK", "REENTRY"}
        or (target_session is not None and type(target_session) is not date)
        or (period_start is not None and type(period_start) is not date)
        or (period_end is not None and type(period_end) is not date)
        or (
            period_start is not None
            and period_end is not None
            and period_start > period_end
        )
    ):
        raise ValueError("FEP只读查询参数无效")
    if target_session is not None and (
        period_start is not None or period_end is not None
    ):
        raise ValueError("FEP单日target_session与区间period_start/period_end参数互斥")
    effective_end = (
        min(period_end, research_cutoff) if period_end is not None else research_cutoff
    )
    if target_session is not None and target_session > research_cutoff:
        raise ValueError("FEP目标交易日不得晚于研究截止日")
    if period_start is not None and period_start > effective_end:
        raise ValueError("FEP区间起始日不得晚于有效研究截止日")
    query_lanes = ("ENTRY", "REENTRY") if lane in {"ENTRY", "REENTRY"} else (lane,)
    index = {name: _COLUMNS.index(name) for name in _COLUMNS}
    integrity_reasons: list[str] = []
    _, _, _, cal_sessions = _load_calendar(research_cutoff)
    cal_idx_map = {s: idx for idx, s in enumerate(cal_sessions)}

    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        t0_where = [
            "summary_scope='T0'",
            "rule_id=%s",
            "horizon=%s",
            "lane=ANY(%s)",
            "target_session<=%s",
        ]
        t0_params: list[Any] = [rule_id, horizon, list(query_lanes), effective_end]
        if target_session is not None:
            t0_where.append("target_session=%s")
            t0_params.append(target_session)
        elif period_start is not None:
            t0_where.append("target_session>=%s")
            t0_params.append(period_start)

        cursor.execute(
            f"""SELECT {",".join(_COLUMNS)} FROM {_TABLE}
                WHERE {" AND ".join(t0_where)}
                ORDER BY lane,target_session,condition_code,group_code,metric_code""",
            tuple(t0_params),
        )
        from stock_a.storage.postgres.completeness_ledger import (
            read_module_session_completeness_in_cursor,
        )

        stored_t0 = list(cursor.fetchall())
        ledger = read_module_session_completeness_in_cursor(
            cursor,
            module_code="FEP_BASELINE",
            cutoff=effective_end,
        )
        t0_rows = []
        for row in stored_t0:
            day = row[index["target_session"]]
            stored_cutoff = row[index["research_cutoff"]]
            key = fep_ledger_key(
                "T0", day, None, None, rule_id, row[index["lane"]], horizon
            )
            state = ledger.get(key)
            day_pos = cal_idx_map.get(day)
            due = (
                day_pos is not None
                and day_pos + horizon < len(cal_sessions)
                and cal_sessions[day_pos + horizon] <= research_cutoff
            )
            if state is not None and state["completeness_status"] != "COMPLETE":
                integrity_reasons.append("FEP_LEDGER_SCOPE_UNAVAILABLE")
                continue
            if stored_cutoff > research_cutoff and due:
                integrity_reasons.append("FEP_AS_OF_CAPTURE_SCOPE_UNAVAILABLE")
                continue
            t0_rows.append(row)

        # 在同一只读事务中核验期望 T0 日期集合（来自现役 source_rule_evaluations），
        # 绝不静默丢弃整日缺失的 T0 或坏日。
        exp_where = [
            "r.rule_id=%s",
            "r.scope='NON_PIT_EXPLORATORY'",
            "r.target_session<=%s",
            "c.provider='BAOSTOCK'",
            "c.range_start_session<=r.target_session",
            "c.range_end_session>=r.target_session",
            "c.range_end_session<=%s",
        ]
        exp_params: list[Any] = [rule_id, effective_end, research_cutoff]
        if target_session is not None:
            exp_where.append("r.target_session=%s")
            exp_params.append(target_session)
        elif period_start is not None:
            exp_where.append("r.target_session>=%s")
            exp_params.append(period_start)
        if source_capture_id is not None and target_session is not None:
            exp_where.append("r.source_capture_id=%s")
            exp_params.append(source_capture_id)
        cursor.execute(
            f"""SELECT DISTINCT r.target_session
                FROM source_rule_evaluations r
                JOIN source_captures c ON c.capture_id=r.source_capture_id
                WHERE {" AND ".join(exp_where)}
                ORDER BY r.target_session""",
            tuple(exp_params),
        )
        expected_t0_sessions = {row[0] for row in cursor.fetchall()}

        stored_t0_sessions = {
            row[index["target_session"]]
            for row in t0_rows
            if row[index["lane"]] == lane
        }
        missing_expected_sessions = sorted(expected_t0_sessions - stored_t0_sessions)
        if missing_expected_sessions and stored_t0_sessions:
            integrity_reasons.append("FEP_EXPECTED_T0_SESSIONS_MISSING")
        # 若用户显式指定了区间 [period_start, period_end]，校验区间内官方交易日是否整日缺失，
        # 绝不静默缩短请求区间并宣称 AVAILABLE，也不得吞掉官方日历异常。
        if (
            target_session is None
            and (period_start is not None or period_end is not None)
            and stored_t0_sessions
        ):
            range_start = period_start or min(stored_t0_sessions)
            official_in_range = {
                s for s in cal_sessions if range_start <= s <= effective_end
            }
            if official_in_range and (official_in_range - stored_t0_sessions):
                integrity_reasons.append("FEP_REQUESTED_RANGE_SESSIONS_MISSING")

        target_sessions = {row[index["target_session"]] for row in t0_rows}
        if target_sessions:
            due_map: dict[tuple[date, int], bool] = {}
            endpoint_map: dict[tuple[date, int], date | None] = {}
            for day in target_sessions:
                d_idx = cal_idx_map.get(day)
                if d_idx is None or d_idx + horizon >= len(cal_sessions):
                    due_map[(day, horizon)] = False
                    endpoint_map[(day, horizon)] = None
                else:
                    ep_day = cal_sessions[d_idx + horizon]
                    due_map[(day, horizon)] = ep_day <= research_cutoff
                    endpoint_map[(day, horizon)] = ep_day
            upstream_check = _inspect_upstream_fep_keys_in_cursor(
                cursor,
                target_sessions=sorted(target_sessions),
                rule_ids=(rule_id,),
                horizons=(horizon,),
                research_cutoff=research_cutoff,
                due_by_day_horizon=due_map,
                endpoint_by_day_horizon=endpoint_map,
            )
            if upstream_check["qfq_mismatch_contexts"]:
                integrity_reasons.append("FEP_UPSTREAM_QFQ_POOL_MISMATCH")
            if upstream_check["incomplete_enrollments"]:
                integrity_reasons.append("FEP_UPSTREAM_ENROLLMENTS_INCOMPLETE")
            if upstream_check["incomplete_forward"]:
                integrity_reasons.append("FEP_UPSTREAM_FORWARD_FACTS_INCOMPLETE")
            upstream_rules_map = upstream_check["upstream_rules"]
            for row in t0_rows:
                if row[index["lane"]] != lane:
                    continue
                t_day = row[index["target_session"]]
                up_entries = upstream_rules_map.get((t_day, rule_id), [])
                if len(up_entries) != 1:
                    integrity_reasons.append("FEP_UPSTREAM_RULE_CONTEXT_INCOMPLETE")
                    break
                up_cap, up_rver, up_prev, up_crev, up_sym_cnt = up_entries[0]
                if (
                    int(row[index["source_capture_id"]] or 0) != up_cap
                    or str(row[index["rule_version"]]) != up_rver
                    or str(row[index["profile_revision"]]) != up_prev
                    or str(row[index["calendar_revision"]]) != up_crev
                    or int(row[index["source_pool_count"]] or 0) != up_sym_cnt
                ):
                    integrity_reasons.append("FEP_UPSTREAM_IDENTITY_OR_POOL_CHANGED")
                    break

        equal_rows: list[tuple[Any, ...]] = []
        if target_sessions and target_session is None:
            p_start = min(target_sessions)
            p_end = max(target_sessions)
            context_columns = (
                "rule_version",
                "profile_family",
                "calendar_revision",
                "path_rule_version",
                "source_time_quality",
                "parser_contract",
                "lane",
                "horizon",
            )
            t0_contexts = {
                tuple(row[index[name]] for name in context_columns) for row in t0_rows
            }
            cursor.execute(
                f"""SELECT {",".join(_COLUMNS)} FROM {_TABLE}
                    WHERE summary_scope='EQUAL_DATE'
                      AND source_capture_id IS NULL
                      AND rule_id=%s AND horizon=%s AND lane=ANY(%s)
                      AND period_start_session=%s AND period_end_session=%s
                    ORDER BY lane,condition_code,group_code,metric_code""",
                (rule_id, horizon, list(query_lanes), p_start, p_end),
            )
            equal_rows = [
                row
                for row in cursor.fetchall()
                if tuple(row[index[name]] for name in context_columns) in t0_contexts
                and row[index["research_cutoff"]] <= research_cutoff
                and ledger.get(
                    fep_ledger_key(
                        "EQUAL_DATE",
                        None,
                        p_start,
                        p_end,
                        rule_id,
                        row[index["lane"]],
                        horizon,
                    ),
                    {},
                ).get("completeness_status", "COMPLETE")
                == "COMPLETE"
            ]

    # 早 as-of 投影：不泄露官方到期日晚于 research_cutoff 的晚期限统计，
    # 同时保留合法零样本(member_count==0 -> NOT_EVALUABLE)语义且不取消完整性核验。
    raw_lane_t0_rows = [row for row in t0_rows if row[index["lane"]] == lane]
    projected_t0_rows: list[tuple[Any, ...]] = []
    projected_not_due_any = False
    for row in t0_rows:
        t0_day = row[index["target_session"]]
        t0_idx = cal_idx_map.get(t0_day)
        is_future_for_cutoff = False
        if t0_idx is not None:
            ep_idx = t0_idx + horizon
            if ep_idx >= len(cal_sessions) or cal_sessions[ep_idx] > research_cutoff:
                is_future_for_cutoff = True
        if is_future_for_cutoff and row[index["status"]] != "NOT_DUE":
            projected_not_due_any = True
            row_list = list(row)
            row_list[index["research_cutoff"]] = research_cutoff
            member_cnt = int(row_list[index["member_count"]] or 0)
            is_zero_sample_group = (
                row_list[index["group_code"]] != "MATCH_VS_NO_MATCH" and member_cnt == 0
            )
            row_list[index["status"]] = (
                "NOT_EVALUABLE" if is_zero_sample_group else "NOT_DUE"
            )
            row_list[index["due_count"]] = 0
            row_list[index["not_due_count"]] = member_cnt
            row_list[index["observed_count"]] = 0
            row_list[index["unknown_count"]] = 0
            row_list[index["not_computed_count"]] = 0
            row_list[index["positive_count"]] = 0
            row_list[index["non_positive_count"]] = 0
            for num_col in (
                "p25_numerator",
                "p25_denominator",
                "p50_numerator",
                "p50_denominator",
                "p75_numerator",
                "p75_denominator",
                "median_difference_numerator",
                "median_difference_denominator",
                "positive_fraction_difference_numerator",
                "positive_fraction_difference_denominator",
            ):
                row_list[index[num_col]] = None
            row_list[index["reason_codes"]] = ["HORIZON_NOT_DUE_AT_AS_OF"]
            row_list[index["reason_counts"]] = [member_cnt]
            projected_t0_rows.append(tuple(row_list))
        else:
            projected_t0_rows.append(row)
    if projected_not_due_any:
        # 若有 T0 行被早 as-of 投影为 NOT_DUE，已存的晚截止 EQUAL_DATE 不得直接返回。
        equal_rows = []

    comparison_rows = tuple((*projected_t0_rows, *equal_rows))
    rows = [row for row in comparison_rows if row[index["lane"]] == lane]
    if not rows:
        return {
            "status": "NOT_COMPUTED",
            "reason_codes": ["NO_PERSISTED_FEP_BASELINE"],
            "research_cutoff": research_cutoff.isoformat(),
            "source_capture_id": source_capture_id,
            "target_session": target_session.isoformat() if target_session else None,
            "period_start_session": period_start.isoformat() if period_start else None,
            "period_end_session": period_end.isoformat() if period_end else None,
            "rule_id": rule_id,
            "horizon": horizon,
            "lane": lane,
            "capability": "DESCRIPTIVE_ONLY",
            "model_capability": "NOT_ENABLED",
        }
    records = []
    for row in rows:
        record = dict(zip(_COLUMNS, row))
        for code in (
            "p25",
            "p50",
            "p75",
            "median_difference",
            "positive_fraction_difference",
            "equal_date_mean_median_difference",
            "equal_date_mean_positive_fraction_difference",
            "market_metric",
        ):
            numerator = record.pop(f"{code}_numerator")
            denominator = record.pop(f"{code}_denominator")
            record[code] = _ratio(numerator, denominator)
        record["target_session"] = (
            record["target_session"].isoformat() if record["target_session"] else None
        )
        record["period_start_session"] = (
            record["period_start_session"].isoformat()
            if record["period_start_session"]
            else None
        )
        record["period_end_session"] = (
            record["period_end_session"].isoformat()
            if record["period_end_session"]
            else None
        )
        record["event_window_start"] = (
            record["event_window_start"].isoformat()
            if record["event_window_start"]
            else None
        )
        record["research_cutoff"] = record["research_cutoff"].isoformat()
        records.append(record)
    partition_columns = (
        "rule_id",
        "rule_version",
        "profile_family",
        "calendar_revision",
        "path_rule_version",
        "source_time_quality",
        "parser_contract",
    )
    partitions = {
        tuple(row[_COLUMNS.index(name)] for name in partition_columns) for row in rows
    }
    # A1: 单日查询不需要 EQUAL_DATE，但必须保留适用的 T0 完整键、分母、质量与比较条目检查；
    # 早截止投影同样不得取消 T0 原始及投影后的完整性核验。
    require_equal_date = target_session is None and not projected_not_due_any
    closure_reasons = _validate_fep_baseline_closure(
        rows, require_equal_date=require_equal_date
    )
    if projected_not_due_any and raw_lane_t0_rows:
        closure_reasons.extend(
            _validate_fep_baseline_closure(raw_lane_t0_rows, require_equal_date=False)
        )
    closure_reasons.extend(integrity_reasons)
    if len(partitions) != 1:
        closure_reasons.append("FEP_READER_MULTIPLE_INPUT_PARTITIONS")
    if source_capture_id is not None and target_session is not None:
        matched_caps = {
            row[index["source_capture_id"]]
            for row in rows
            if row[index["summary_scope"]] == "T0"
        }
        if matched_caps and source_capture_id not in matched_caps:
            closure_reasons.append("FEP_REQUESTED_CAPTURE_MISMATCH")
    t0_dates_in_result = sorted(
        {
            row[index["target_session"]]
            for row in rows
            if row[index["summary_scope"]] == "T0"
            and row[index["target_session"]] is not None
        }
    )
    result = {
        "status": "AVAILABLE" if not closure_reasons else "INCOMPLETE",
        "reason_codes": sorted(set(closure_reasons)),
        "research_cutoff": research_cutoff.isoformat(),
        "source_capture_id": source_capture_id,
        "target_session": target_session.isoformat() if target_session else None,
        "period_start_session": (
            t0_dates_in_result[0].isoformat() if t0_dates_in_result else None
        ),
        "period_end_session": (
            t0_dates_in_result[-1].isoformat() if t0_dates_in_result else None
        ),
        "rule_id": rule_id,
        "rule_version": rows[0][_COLUMNS.index("rule_version")],
        "horizon": horizon,
        "lane": lane,
        "profile_family": rows[0][_COLUMNS.index("profile_family")],
        "calendar_revision": rows[0][_COLUMNS.index("calendar_revision")],
        "path_rule_version": rows[0][_COLUMNS.index("path_rule_version")],
        "entity": "SOURCE_STOCK",
        "target": "RAW_CLOSE_RETURN",
        "scope": "NON_PIT_EXPLORATORY",
        "price_coordinate": "FORWARD_ADJUSTED",
        "capability": "DESCRIPTIVE_ONLY",
        "model_capability": "NOT_ENABLED",
        "rows": records,
    }
    if lane in {"ENTRY", "REENTRY"}:
        counterpart = "REENTRY" if lane == "ENTRY" else "ENTRY"
        counterpart_rows = [
            row for row in comparison_rows if row[_COLUMNS.index("lane")] == counterpart
        ]
        raw_counterpart_t0 = [
            row for row in t0_rows if row[_COLUMNS.index("lane")] == counterpart
        ]
        if not counterpart_rows:
            counterpart_reasons = ["FEP_READER_COUNTERPART_LANE_MISSING"]
        else:
            counterpart_reasons = _validate_fep_baseline_closure(
                counterpart_rows, require_equal_date=require_equal_date
            )
            if projected_not_due_any and raw_counterpart_t0:
                counterpart_reasons.extend(
                    _validate_fep_baseline_closure(
                        raw_counterpart_t0, require_equal_date=False
                    )
                )
        if (
            counterpart_rows
            and len(
                {
                    (
                        row[_COLUMNS.index("rule_id")],
                        row[_COLUMNS.index("rule_version")],
                        row[_COLUMNS.index("profile_family")],
                        row[_COLUMNS.index("calendar_revision")],
                        row[_COLUMNS.index("path_rule_version")],
                        row[_COLUMNS.index("source_time_quality")],
                        row[_COLUMNS.index("parser_contract")],
                    )
                    for row in counterpart_rows
                }
            )
            != 1
        ):
            counterpart_reasons.append("FEP_READER_MULTIPLE_INPUT_PARTITIONS")
        result["same_t0_comparison"] = _same_t0_lane_comparison(
            comparison_rows,
            counterpart_closure_reasons=sorted(set(counterpart_reasons)),
        )
    return result


def inspect_fep_baseline_scope_completeness(
    config: Mapping[str, Any],
    *,
    research_cutoff: date,
    target_sessions: Sequence[date],
    rule_ids: tuple[str, ...],
    horizons: tuple[int, ...],
    lanes: tuple[str, ...] = ("ENTRY", "DAILY_LANDMARK", "REENTRY"),
    lightweight: bool = False,
) -> dict[str, Any]:
    """轻量只读核验指定请求范围的 FEP 统计完整性，不触发任何金融统计重算。

    供计划阶段(_complete_plan)与执行后独立读回共同复用，统一完成判据：
    1. 核对请求的 target_sessions × rule_ids 上游 source_rule_evaluations 与已到期 Forward 是否齐全；
    2. 核对已存 T0 行的全部 13 个必要业务键、分母/质量闭合及与当前上游身份一致性；
    3. 核对研究截止推进后已到期 (target_session, horizon) 不得停留在 NOT_DUE；
    4. 核对覆盖 [min(target_sessions), max(target_sessions)] 的 EQUAL_DATE 四条件键完整。
    """
    selected_sessions = tuple(sorted(set(target_sessions)))
    if not selected_sessions or not rule_ids or not horizons or not lanes:
        return {
            "is_complete": False,
            "status": "INVALID_SCOPE",
            "reason_codes": ["FEP_SCOPE_EMPTY"],
            "missing_upstream_contexts": [],
            "incomplete_upstream_forward": [],
            "missing_t0_scopes": [],
            "invalid_t0_scopes": [],
            "stale_t0_scopes": [],
            "missing_equal_date_scopes": [],
            "existing_row_count": 0,
            "expected_min_row_count": 0,
        }
    if lightweight:
        from stock_a.storage.postgres import completeness_ledger

        start, end = selected_sessions[0], selected_sessions[-1]
        t0_keys = {
            fep_ledger_key("T0", day, None, None, rule, lane, h)
            for day in selected_sessions
            for rule in rule_ids
            for lane in lanes
            for h in horizons
        }
        equal_keys = {
            fep_ledger_key("EQUAL_DATE", None, start, end, rule, lane, h)
            for rule in rule_ids
            for lane in lanes
            for h in horizons
        }
        requested = t0_keys | equal_keys
        recorded = completeness_ledger.read_module_session_completeness(
            config,
            module_code="FEP_BASELINE",
            sessions=selected_sessions,
        )
        if requested <= recorded.keys() and all(
            recorded[key]["completeness_status"] == "COMPLETE"
            and recorded[key]["due_cutoff_session"] == research_cutoff
            for key in requested
        ):
            row_count = sum(recorded[key]["row_count"] for key in requested)
            return {
                "is_complete": True,
                "status": "COMPLETE_FROM_LEDGER",
                "reason_codes": [],
                "missing_upstream_contexts": [],
                "incomplete_upstream_forward": [],
                "missing_t0_scopes": [],
                "invalid_t0_scopes": [],
                "stale_t0_scopes": [],
                "missing_equal_date_scopes": [],
                "existing_row_count": row_count,
                "expected_min_row_count": len(t0_keys) * 13 + len(equal_keys) * 4,
            }
        invalid = {
            key
            for key in requested & recorded.keys()
            if recorded[key]["completeness_status"] != "COMPLETE"
            or recorded[key]["due_cutoff_session"] != research_cutoff
        }
        if invalid:
            return {
                "is_complete": False,
                "status": "PARTIAL",
                "reason_codes": ["FEP_LEDGER_SCOPE_OR_CUTOFF_INCOMPLETE"],
                "missing_upstream_contexts": [],
                "incomplete_upstream_forward": [],
                "missing_t0_scopes": [],
                "invalid_t0_scopes": [],
                "stale_t0_scopes": [
                    {"target_session": day.isoformat(), "reason": key}
                    for key, day in sorted(invalid & t0_keys)
                ],
                "missing_equal_date_scopes": [
                    {
                        "period_start": start.isoformat(),
                        "period_end": end.isoformat(),
                        "reason": key,
                    }
                    for key, _ in sorted(invalid & equal_keys)
                ],
                "existing_row_count": sum(
                    recorded[key]["row_count"] for key in requested & recorded.keys()
                ),
                "expected_min_row_count": len(t0_keys) * 13 + len(equal_keys) * 4,
            }
        return _inspect_fep_baseline_scope_lightweight(
            config,
            research_cutoff=research_cutoff,
            selected_sessions=selected_sessions,
            rule_ids=rule_ids,
            horizons=horizons,
            lanes=lanes,
        )

    _, _, _, cal_sessions = _load_calendar(research_cutoff)
    cal_idx_map = {s: idx for idx, s in enumerate(cal_sessions)}
    due_by_day_horizon: dict[tuple[date, int], bool] = {}
    endpoint_by_day_horizon: dict[tuple[date, int], date | None] = {}
    for day in selected_sessions:
        idx = cal_idx_map.get(day)
        for h in horizons:
            if idx is None or idx + h >= len(cal_sessions):
                due_by_day_horizon[(day, h)] = False
                endpoint_by_day_horizon[(day, h)] = None
            else:
                ep = cal_sessions[idx + h]
                due_by_day_horizon[(day, h)] = ep <= research_cutoff
                endpoint_by_day_horizon[(day, h)] = ep

    p_start = selected_sessions[0]
    p_end = selected_sessions[-1]
    requested_day_count = len(selected_sessions)
    index = {name: _COLUMNS.index(name) for name in _COLUMNS}
    expected_equal_conditions = {
        ("MATCH_VS_NO_MATCH", "RAW_CLOSE_RETURN", cond)
        for cond in (
            "ALL",
            "B_FIXED_POSITIVE",
            "B_FIXED_NON_POSITIVE",
            "B_FIXED_UNKNOWN",
        )
    }

    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        # 1-2. 复用统一轻量只读键级核验：规则、QFQ总体、TRUE登记与已到期Forward键集合/端点
        upstream_check = _inspect_upstream_fep_keys_in_cursor(
            cursor,
            target_sessions=selected_sessions,
            rule_ids=rule_ids,
            horizons=horizons,
            research_cutoff=research_cutoff,
            due_by_day_horizon=due_by_day_horizon,
            endpoint_by_day_horizon=endpoint_by_day_horizon,
        )
        upstream_rules = upstream_check["upstream_rules"]
        incomplete_upstream_qfq_pool = upstream_check["qfq_mismatch_contexts"]
        incomplete_upstream_enrollments = upstream_check["incomplete_enrollments"]
        incomplete_upstream_forward = upstream_check["incomplete_forward"]

        # 3. 轻量读取目标范围已存 T0 行
        cursor.execute(
            f"""SELECT {",".join(_COLUMNS)} FROM {_TABLE}
                WHERE summary_scope='T0'
                  AND target_session=ANY(%s::date[])
                  AND rule_id=ANY(%s)
                  AND horizon=ANY(%s)
                  AND lane=ANY(%s)""",
            (list(selected_sessions), list(rule_ids), list(horizons), list(lanes)),
        )
        t0_rows = [tuple(row) for row in cursor.fetchall()]

        # 4. 轻量读取覆盖精确请求区间的 EQUAL_DATE 行
        cursor.execute(
            f"""SELECT {",".join(_COLUMNS)} FROM {_TABLE}
                WHERE summary_scope='EQUAL_DATE'
                  AND source_capture_id IS NULL
                  AND period_start_session=%s
                  AND period_end_session=%s
                  AND rule_id=ANY(%s)
                  AND horizon=ANY(%s)
                  AND lane=ANY(%s)""",
            (p_start, p_end, list(rule_ids), list(horizons), list(lanes)),
        )
        equal_rows = [tuple(row) for row in cursor.fetchall()]

    missing_upstream_contexts: list[dict[str, str]] = []
    for day in selected_sessions:
        for rule in rule_ids:
            meta_list = upstream_rules.get((day, rule), [])
            if len(meta_list) != 1:
                missing_upstream_contexts.append(
                    {"target_session": day.isoformat(), "rule_id": rule}
                )

    t0_by_scope: dict[tuple[date, str, int, str], list[tuple[Any, ...]]] = {}
    for row in t0_rows:
        t0_by_scope.setdefault(
            (
                row[index["target_session"]],
                str(row[index["rule_id"]]),
                int(row[index["horizon"]]),
                str(row[index["lane"]]),
            ),
            [],
        ).append(row)

    missing_t0_scopes: list[dict[str, Any]] = []
    invalid_t0_scopes: list[dict[str, Any]] = []
    stale_t0_scopes: list[dict[str, Any]] = []
    for day in selected_sessions:
        for rule in rule_ids:
            meta_list = upstream_rules.get((day, rule), [])
            up_meta = meta_list[0] if len(meta_list) == 1 else None
            for h in horizons:
                is_due = due_by_day_horizon[(day, h)]
                for ln in lanes:
                    scope_rows = t0_by_scope.get((day, rule, h, ln), [])
                    if not scope_rows:
                        missing_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                            }
                        )
                        continue
                    closure_err = _validate_fep_baseline_closure(
                        scope_rows, require_equal_date=False
                    )
                    if closure_err:
                        invalid_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                                "reasons": closure_err,
                            }
                        )
                        continue
                    sample = scope_rows[0]
                    if up_meta is not None:
                        cap_id, rver, prev, crev, sym_cnt = up_meta
                        if (
                            int(sample[index["source_capture_id"]] or 0) != cap_id
                            or str(sample[index["rule_version"]]) != rver
                            or str(sample[index["profile_revision"]]) != prev
                            or str(sample[index["calendar_revision"]]) != crev
                            or int(sample[index["source_pool_count"]] or 0) != sym_cnt
                        ):
                            stale_t0_scopes.append(
                                {
                                    "target_session": day.isoformat(),
                                    "rule_id": rule,
                                    "horizon": h,
                                    "lane": ln,
                                    "reason": "UPSTREAM_IDENTITY_CHANGED",
                                }
                            )
                            continue
                    if is_due and any(
                        r[index["status"]] == "NOT_DUE"
                        and int(r[index["member_count"]] or 0) > 0
                        for r in scope_rows
                    ):
                        stale_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                                "reason": "HORIZON_NOW_DUE_AT_CUTOFF",
                            }
                        )

    eq_by_scope: dict[tuple[str, int, str], list[tuple[Any, ...]]] = {}
    for row in equal_rows:
        eq_by_scope.setdefault(
            (
                str(row[index["rule_id"]]),
                int(row[index["horizon"]]),
                str(row[index["lane"]]),
            ),
            [],
        ).append(row)

    missing_equal_date_scopes: list[dict[str, Any]] = []
    for rule in rule_ids:
        for h in horizons:
            due_days_for_h = sum(
                1 for day in selected_sessions if due_by_day_horizon[(day, h)]
            )
            expected_not_due_days = requested_day_count - due_days_for_h
            for ln in lanes:
                scope_eq = eq_by_scope.get((rule, h, ln), [])
                eq_keys = [
                    (
                        r[index["group_code"]],
                        r[index["metric_code"]],
                        r[index["condition_code"]],
                    )
                    for r in scope_eq
                ]
                if (
                    len(eq_keys) != len(set(eq_keys))
                    or set(eq_keys) != expected_equal_conditions
                    or any(
                        int(r[index["requested_date_count"]] or 0)
                        != requested_day_count
                        for r in scope_eq
                    )
                ):
                    missing_equal_date_scopes.append(
                        {
                            "rule_id": rule,
                            "horizon": h,
                            "lane": ln,
                            "reason": "EQUAL_DATE_CONDITIONS_OR_RANGE_INCOMPLETE",
                        }
                    )
                    continue
                all_eq_row = next(
                    (r for r in scope_eq if r[index["condition_code"]] == "ALL"), None
                )
                if (
                    all_eq_row is not None
                    and int(all_eq_row[index["not_due_date_count"]] or 0)
                    > expected_not_due_days
                ):
                    missing_equal_date_scopes.append(
                        {
                            "rule_id": rule,
                            "horizon": h,
                            "lane": ln,
                            "reason": "EQUAL_DATE_STALE_NOT_DUE_AT_CUTOFF",
                        }
                    )

    reason_codes: list[str] = []
    if missing_upstream_contexts:
        reason_codes.append("FEP_UPSTREAM_CONTEXTS_MISSING")
    if incomplete_upstream_qfq_pool:
        reason_codes.append("FEP_UPSTREAM_QFQ_POOL_MISMATCH")
    if incomplete_upstream_enrollments:
        reason_codes.append("FEP_UPSTREAM_ENROLLMENTS_INCOMPLETE")
    if incomplete_upstream_forward:
        reason_codes.append("FEP_UPSTREAM_FORWARD_INCOMPLETE")
    if missing_t0_scopes:
        reason_codes.append("FEP_T0_SCOPES_MISSING")
    if invalid_t0_scopes:
        reason_codes.append("FEP_T0_SCOPES_INVALID")
    if stale_t0_scopes:
        reason_codes.append("FEP_T0_SCOPES_STALE")
    if missing_equal_date_scopes:
        reason_codes.append("FEP_EQUAL_DATE_SCOPES_MISSING")

    is_complete = not reason_codes
    expected_min_row_count = (
        len(selected_sessions) * len(rule_ids) * len(horizons) * len(lanes) * 13
        + len(rule_ids) * len(horizons) * len(lanes) * 4
    )
    result_payload = {
        "is_complete": is_complete,
        "status": (
            "COMPLETE"
            if is_complete
            else "UPSTREAM_INCOMPLETE"
            if (
                missing_upstream_contexts
                or incomplete_upstream_qfq_pool
                or incomplete_upstream_enrollments
                or incomplete_upstream_forward
            )
            else "PARTIAL"
            if (t0_rows or equal_rows)
            else "MISSING"
        ),
        "reason_codes": reason_codes,
        "missing_upstream_contexts": missing_upstream_contexts,
        "incomplete_upstream_qfq_pool": incomplete_upstream_qfq_pool,
        "incomplete_upstream_enrollments": incomplete_upstream_enrollments,
        "incomplete_upstream_forward": incomplete_upstream_forward,
        "missing_t0_scopes": missing_t0_scopes,
        "invalid_t0_scopes": invalid_t0_scopes,
        "stale_t0_scopes": stale_t0_scopes,
        "missing_equal_date_scopes": missing_equal_date_scopes,
        "existing_row_count": len(t0_rows) + len(equal_rows),
        "expected_min_row_count": expected_min_row_count,
    }
    return result_payload


def _inspect_fep_baseline_scope_lightweight(
    config: Mapping[str, Any],
    *,
    research_cutoff: date,
    selected_sessions: tuple[date, ...],
    rule_ids: tuple[str, ...],
    horizons: tuple[int, ...],
    lanes: tuple[str, ...],
) -> dict[str, Any]:
    """普通计划阶段使用的轻量增量 FEP 完整性检查：
    1. 在 PG 端执行键级对称差/聚合核验上游规则、QFQ 研究总体、TRUE 登记与已到期 Forward 键/端点，
       不再将百万行宽明细拉入 Python；
    2. 轻量读取目标区间 T0 聚合与 EQUAL_DATE 区间汇总，核对完整上下文身份与新到期 NOT_DUE；
    3. 按实际覆盖范围（followup_target_sessions / 单日范围）比较上游更新时间与 FEP 完成时间，
       严禁跨无关日期取全局最大完成时间掩盖早日输入修订。"""
    _, _, _, cal_sessions = _load_calendar(research_cutoff)
    cal_idx_map = {s: idx for idx, s in enumerate(cal_sessions)}
    due_by_day_horizon: dict[tuple[date, int], bool] = {}
    endpoint_by_day_horizon: dict[tuple[date, int], date | None] = {}
    for day in selected_sessions:
        idx = cal_idx_map.get(day)
        for h in horizons:
            if idx is None or idx + h >= len(cal_sessions):
                due_by_day_horizon[(day, h)] = False
                endpoint_by_day_horizon[(day, h)] = None
            else:
                ep = cal_sessions[idx + h]
                due_by_day_horizon[(day, h)] = ep <= research_cutoff
                endpoint_by_day_horizon[(day, h)] = ep

    p_start = selected_sessions[0]
    p_end = selected_sessions[-1]
    requested_day_count = len(selected_sessions)
    selected_sessions_set = set(selected_sessions)
    sessions_list = list(selected_sessions)
    rules_list = list(rule_ids)
    horizons_list = list(horizons)
    lanes_list = list(lanes)
    expected_equal_conditions = {
        ("MATCH_VS_NO_MATCH", "RAW_CLOSE_RETURN", cond)
        for cond in (
            "ALL",
            "B_FIXED_POSITIVE",
            "B_FIXED_NON_POSITIVE",
            "B_FIXED_UNKNOWN",
        )
    }
    complete_states = {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}

    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        # 1. 上游规则上下文元数据聚合（避免 count(DISTINCT) 排序瓶颈，改用 HashAggregate + 必要查重）
        cursor.execute(
            """SELECT r.target_session, r.rule_id, r.source_capture_id,
                      r.rule_version, r.profile_revision, r.calendar_revision,
                      count(*)::bigint AS total_rows,
                      count(*) FILTER (WHERE r.state='TRUE')::bigint AS true_cnt
               FROM stock.source_rule_evaluations r
               JOIN stock.source_captures c
                 ON c.capture_id=r.source_capture_id
                AND c.provider='BAOSTOCK'
                AND c.range_start_session<=r.target_session
                AND c.range_end_session>=r.target_session
                AND c.range_end_session<=%s
               WHERE r.target_session=ANY(%s::date[])
                 AND r.rule_id=ANY(%s)
                 AND r.scope='NON_PIT_EXPLORATORY'
               GROUP BY r.target_session, r.rule_id, r.source_capture_id,
                        r.rule_version, r.profile_revision, r.calendar_revision""",
            (research_cutoff, sessions_list, rules_list),
        )
        upstream_rules: dict[
            tuple[date, str], list[tuple[int, str, str, str, int, bool, int]]
        ] = {}
        for (
            t_day,
            r_id,
            cap_id,
            r_ver,
            p_rev,
            c_rev,
            tot_r,
            true_c,
        ) in cursor.fetchall():
            upstream_rules.setdefault((t_day, str(r_id)), []).append(
                (
                    int(cap_id),
                    str(r_ver),
                    str(p_rev),
                    str(c_rev),
                    int(tot_r or 0),
                    False,
                    int(true_c or 0),
                )
            )

        # 2. PG 端 QFQ 正式板块研究总体与规则评价集合相等核验（A ⊆ B 且 |A|=|B| <=> A=B，全程 HashAggregate 无排序）
        single_ctx_days_caps: dict[tuple[date, str], tuple[int, str, int]] = {}
        for (d_k, r_k), metas in upstream_rules.items():
            if len(metas) == 1:
                single_ctx_days_caps[(d_k, r_k)] = (
                    metas[0][0],
                    metas[0][3],
                    metas[0][4],
                )

        qfq_diff_rows: list[tuple[Any, ...]] = []
        qfq_mismatch_keys: set[tuple[date, str]] = set()
        if single_ctx_days_caps:
            sc_days = sorted({d_k for (d_k, _) in single_ctx_days_caps})
            sc_cids = sorted({v[0] for v in single_ctx_days_caps.values()})
            cursor.execute(
                f"""WITH qfq_all AS MATERIALIZED ({_VALID_QFQ_RESEARCH_UNIVERSE_SQL}),
                   qfq_total_cnt AS MATERIALIZED (
                       SELECT session_date, count(*)::bigint AS qfq_cnt
                       FROM qfq_all
                       GROUP BY 1
                   ),
                   rule_agg AS (
                       SELECT r.target_session, r.rule_id, r.source_capture_id,
                              count(*)::bigint AS rule_cnt,
                              count(*) FILTER (
                                  WHERE qa.source_symbol IS NOT NULL
                              )::bigint AS matched_cnt
                       FROM stock.source_rule_evaluations r
                       LEFT JOIN qfq_all qa
                         ON qa.session_date=r.target_session
                        AND qa.source_symbol=r.source_symbol
                       WHERE r.target_session=ANY(%s::date[])
                         AND r.rule_id=ANY(%s)
                         AND r.source_capture_id=ANY(%s::bigint[])
                         AND r.scope='NON_PIT_EXPLORATORY'
                       GROUP BY 1, 2, 3
                   )
                   SELECT ra.target_session, ra.rule_id, ra.source_capture_id,
                          ra.rule_cnt,
                          COALESCE(qc.qfq_cnt, 0)::bigint AS qfq_cnt,
                          ra.matched_cnt
                   FROM rule_agg ra
                   LEFT JOIN qfq_total_cnt qc
                     ON qc.session_date=ra.target_session
                   WHERE ra.matched_cnt <> ra.rule_cnt
                      OR ra.rule_cnt <> COALESCE(qc.qfq_cnt, 0)""",
                (research_cutoff, sc_days, sc_days, rules_list, sc_cids),
            )
            for row in cursor.fetchall():
                if (row[0], str(row[1])) in single_ctx_days_caps and int(
                    row[2]
                ) == single_ctx_days_caps[(row[0], str(row[1]))][0]:
                    qfq_diff_rows.append(row)
                    qfq_mismatch_keys.add((row[0], str(row[1])))

        # 3. PG 端 TRUE 规则事实与 source_research_enrollments 1-to-1 核验
        cursor.execute(
            """WITH true_rules AS MATERIALIZED (
                   SELECT r.id, r.target_session, r.rule_id
                   FROM stock.source_rule_evaluations r
                   JOIN stock.source_captures c
                     ON c.capture_id=r.source_capture_id
                    AND c.provider='BAOSTOCK'
                    AND c.range_start_session<=r.target_session
                    AND c.range_end_session>=r.target_session
                    AND c.range_end_session<=%s
                   WHERE r.target_session=ANY(%s::date[])
                     AND r.rule_id=ANY(%s)
                     AND r.scope='NON_PIT_EXPLORATORY'
                     AND r.state='TRUE'
               ),
               en_cnt AS (
                   SELECT e.rule_fact_id, count(*)::int AS cnt
                   FROM stock.source_research_enrollments e
                   WHERE e.rule_fact_id IN (SELECT id FROM true_rules)
                   GROUP BY e.rule_fact_id
               )
               SELECT tr.target_session, tr.rule_id,
                      count(*)::bigint AS true_cnt,
                      count(*) FILTER (WHERE COALESCE(en.cnt, 0) <> 1)::bigint AS invalid_cnt
               FROM true_rules tr
               LEFT JOIN en_cnt en ON en.rule_fact_id=tr.id
               GROUP BY tr.target_session, tr.rule_id
               HAVING count(*) FILTER (WHERE COALESCE(en.cnt, 0) <> 1) > 0""",
            (research_cutoff, sessions_list, rules_list),
        )
        enroll_diff_rows = cursor.fetchall()

        # 4. PG 端已到期 Forward 键集合、官方端点日与日历修订核验：
        #    先按 (day, cap, h, cal_rev) 对 Forward 与 QFQ 总体比对（免去乘以 5 个 rule_id 的 5 倍展开）；
        #    仅对存在跨日历修订、单股除权换基或与 QFQ 总体不一致的极少数范围局部复用严格复核。
        due_day_arr: list[date] = []
        due_h_arr: list[int] = []
        due_ep_arr: list[date] = []
        for day in selected_sessions:
            for h in horizons:
                if due_by_day_horizon.get((day, h), False):
                    ep_val = endpoint_by_day_horizon.get((day, h))
                    if ep_val is not None:
                        due_day_arr.append(day)
                        due_h_arr.append(int(h))
                        due_ep_arr.append(ep_val)
        fwd_diff_rows: list[tuple[Any, ...]] = []
        fwd_cross_cal_scopes: list[tuple[date, str, int, int, str]] = []
        if due_day_arr and single_ctx_days_caps:
            due_days_set = set(due_day_arr)
            # 按 (day, cap, cal_rev) 收集需核验的 rule 列表
            rules_by_day_cap_cal: dict[
                tuple[date, int, str], list[tuple[str, int]]
            ] = {}
            for (d_k, r_k), (cap_v, cal_v, sym_c) in single_ctx_days_caps.items():
                if d_k not in due_days_set:
                    continue
                rules_by_day_cap_cal.setdefault((d_k, cap_v, cal_v), []).append(
                    (r_k, sym_c)
                )

            if rules_by_day_cap_cal:
                chk_days = sorted({k[0] for k in rules_by_day_cap_cal})
                cursor.execute(
                    f"""WITH due_ep AS MATERIALIZED (
                           SELECT *
                           FROM unnest(%s::date[], %s::smallint[], %s::date[])
                             AS d(target_session, horizon, expected_ep)
                       ),
                       qfq_all AS MATERIALIZED ({_VALID_QFQ_RESEARCH_UNIVERSE_SQL}),
                       fwd_agg AS (
                           SELECT f.target_session, f.horizon, f.calendar_revision,
                                  count(*)::bigint AS total_rows,
                                  count(*) FILTER (WHERE f.endpoint_session=de.expected_ep)::bigint AS ok_ep_rows,
                                  count(*) FILTER (WHERE f.endpoint_session<>de.expected_ep)::bigint AS bad_ep_rows,
                                  count(*) FILTER (
                                      WHERE f.endpoint_session=de.expected_ep
                                        AND qa.source_symbol IS NOT NULL
                                  )::bigint AS matched_qfq_rows
                           FROM stock.source_forward_path_facts f
                           JOIN due_ep de
                             ON de.target_session=f.target_session AND de.horizon=f.horizon
                           LEFT JOIN qfq_all qa
                             ON qa.session_date=f.target_session
                            AND qa.source_symbol=f.source_symbol
                           WHERE f.target_session=ANY(%s::date[])
                             AND f.horizon=ANY(%s::smallint[])
                             AND f.price_coordinate='FORWARD_ADJUSTED'
                             AND f.scope='NON_PIT_EXPLORATORY'
                             AND f.path_rule_version=%s
                             AND f.endpoint_session<=%s
                           GROUP BY 1, 2, 3
                       )
                       SELECT fa.target_session, fa.horizon, fa.calendar_revision,
                              fa.total_rows, fa.ok_ep_rows, fa.bad_ep_rows, fa.matched_qfq_rows
                       FROM fwd_agg fa""",
                    (
                        due_day_arr,
                        due_h_arr,
                        due_ep_arr,
                        research_cutoff,
                        chk_days,
                        chk_days,
                        horizons_list,
                        PATH_VERSION,
                        research_cutoff,
                    ),
                )
                fwd_agg_by_dh: dict[
                    tuple[date, int], list[tuple[str, int, int, int, int]]
                ] = {}
                for (
                    f_day,
                    f_h,
                    f_cal,
                    tot_r,
                    ok_ep,
                    bad_ep,
                    m_qfq,
                ) in cursor.fetchall():
                    fwd_agg_by_dh.setdefault((f_day, int(f_h)), []).append(
                        (
                            str(f_cal),
                            int(tot_r or 0),
                            int(ok_ep or 0),
                            int(bad_ep or 0),
                            int(m_qfq or 0),
                        )
                    )

                cal_compat_cache: dict[tuple[str, str, date, date], bool] = {}
                for (d_k, _cap_v, cal_v), rule_items in rules_by_day_cap_cal.items():
                    for h_v in horizons:
                        if not due_by_day_horizon.get((d_k, h_v), False):
                            continue
                        exp_ep = endpoint_by_day_horizon.get((d_k, h_v))
                        if exp_ep is None:
                            continue
                        tot_sum = 0
                        ok_ep_sum = 0
                        bad_ep_sum = 0
                        m_qfq_sum = 0
                        for f_cal, tot_r, ok_ep, bad_ep, m_qfq in fwd_agg_by_dh.get(
                            (d_k, h_v), ()
                        ):
                            ckey = (cal_v, f_cal, d_k, exp_ep)
                            if ckey not in cal_compat_cache:
                                cal_compat_cache[ckey] = (
                                    _forward_calendar_matches_rule_scope(
                                        rule_revision=cal_v,
                                        forward_revision=f_cal,
                                        target_session=d_k,
                                        endpoint_session=exp_ep,
                                    )
                                )
                            if not cal_compat_cache[ckey]:
                                continue
                            tot_sum += tot_r
                            ok_ep_sum += ok_ep
                            bad_ep_sum += bad_ep
                            m_qfq_sum += m_qfq
                        for r_k, sym_c in rule_items:
                            is_exact_ok = (
                                bad_ep_sum == 0
                                and tot_sum == sym_c
                                and ok_ep_sum == sym_c
                                and m_qfq_sum == sym_c
                            )
                            if not is_exact_ok:
                                fwd_diff_rows.append((d_k, r_k, h_v, sym_c, m_qfq_sum))

            # 仅对存在跨日历修订的极少数范围复用严格键级复核
            if fwd_cross_cal_scopes:
                cross_days = sorted({item[0] for item in fwd_cross_cal_scopes})
                cross_rules = sorted({item[1] for item in fwd_cross_cal_scopes})
                cross_horizons = sorted({item[2] for item in fwd_cross_cal_scopes})
                cross_res = _inspect_upstream_fep_keys_in_cursor(
                    cursor,
                    target_sessions=cross_days,
                    rule_ids=cross_rules,
                    horizons=cross_horizons,
                    research_cutoff=research_cutoff,
                    due_by_day_horizon=due_by_day_horizon,
                    endpoint_by_day_horizon=endpoint_by_day_horizon,
                )
                cross_scope_set = {
                    (d.isoformat(), r, h) for d, r, h, _, _ in fwd_cross_cal_scopes
                }
                for item in cross_res.get("incomplete_forward", ()):
                    if (
                        item.get("target_session"),
                        item.get("rule_id"),
                        item.get("horizon"),
                    ) in cross_scope_set:
                        fwd_diff_rows.append(
                            (
                                date.fromisoformat(str(item["target_session"])),
                                str(item["rule_id"]),
                                int(item["horizon"]),
                                int(item.get("expected_symbols") or 0),
                                int(item.get("forward_symbols") or 0),
                            )
                        )

        # 5. 读取已存 FEP T0 汇总行（按实际日/规则/horizon/lane 复用现役 _validate_fep_baseline_closure）
        cursor.execute(
            f"""SELECT {",".join(_COLUMNS)}
                FROM {_TABLE}
                WHERE summary_scope='T0'
                  AND target_session=ANY(%s::date[])
                  AND rule_id=ANY(%s)
                  AND horizon=ANY(%s)
                  AND lane=ANY(%s)""",
            (sessions_list, rules_list, horizons_list, lanes_list),
        )
        t0_rows = cursor.fetchall()
        t0_total_rows = len(t0_rows)

        # 6. 读取已存 EQUAL_DATE 区间汇总（最多 180 行，复用现役闭合判据）
        cursor.execute(
            f"""SELECT {",".join(_COLUMNS)}
                FROM {_TABLE}
                WHERE summary_scope='EQUAL_DATE'
                  AND source_capture_id IS NULL
                  AND period_start_session=%s
                  AND period_end_session=%s
                  AND rule_id=ANY(%s)
                  AND horizon=ANY(%s)
                  AND lane=ANY(%s)""",
            (p_start, p_end, rules_list, horizons_list, lanes_list),
        )
        equal_rows = cursor.fetchall()

        # 7. 读取上游与 FEP 自身进度（按 followup_target_sessions 识别真实覆盖范围，严禁跨无关日期取全局最大）
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session, p.business_table, COALESCE(p.rule_ids, ARRAY[]::text[]))
                      p.target_session, p.business_table, p.status,
                      p.expected_rows, p.verified_rows, p.completed_at,
                      p.source_capture_id, p.rule_ids,
                      COALESCE(p.updated_at, j.updated_at) AS eff_updated_at,
                      j.research_cutoff
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=ANY(%s::date[])
                 AND p.business_table IN (
                     'stock.source_rule_evaluations',
                     'stock.source_research_enrollments',
                     'stock.source_forward_path_facts'
                 )
                 AND NOT (
                     p.status IN ('NOT_STARTED', 'NO_CHANGE')
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
               ORDER BY p.target_session, p.business_table, COALESCE(p.rule_ids, ARRAY[]::text[]),
                        COALESCE(p.updated_at, j.updated_at) DESC, p.job_id DESC""",
            (sessions_list,),
        )
        upstream_prog_rows = cursor.fetchall()

        cursor.execute(
            """SELECT p.target_session, p.status, p.expected_rows, p.verified_rows,
                      p.completed_at, p.followup_target_sessions,
                      COALESCE(p.updated_at, j.updated_at) AS eff_updated_at,
                      j.research_cutoff
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.business_table='stock.source_fep_baseline_facts'
                 AND (
                     p.target_session=ANY(%s::date[])
                     OR p.followup_target_sessions && %s::date[]
                 )
                 AND NOT (
                     p.status IN ('NOT_STARTED', 'NO_CHANGE')
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
               ORDER BY COALESCE(p.updated_at, j.updated_at) DESC, p.job_id DESC""",
            (sessions_list, sessions_list),
        )
        fep_prog_rows = cursor.fetchall()

    # 解析每个 T0 的上游最新更新时间
    rule_prog_by_day: dict[date, list[tuple[Any, ...]]] = {}
    enroll_prog_by_day: dict[date, tuple[Any, ...]] = {}
    fwd_prog_by_day: dict[date, tuple[Any, ...]] = {}
    for row in upstream_prog_rows:
        p_day, p_tbl, _st, _exp, _ver, _comp, _cap, _rids, p_upd, _jcut = row
        if not isinstance(p_day, date):
            continue
        if p_tbl == "stock.source_rule_evaluations":
            rule_prog_by_day.setdefault(p_day, []).append(row)
        elif p_tbl == "stock.source_research_enrollments":
            prev = enroll_prog_by_day.get(p_day)
            if prev is None or (
                p_upd is not None and (prev[8] is None or p_upd > prev[8])
            ):
                enroll_prog_by_day[p_day] = row
        elif p_tbl == "stock.source_forward_path_facts":
            prev = fwd_prog_by_day.get(p_day)
            if prev is None or (
                p_upd is not None and (prev[8] is None or p_upd > prev[8])
            ):
                fwd_prog_by_day[p_day] = row

    # 按实际覆盖范围解析每个 T0 的 FEP 完成时间与精确 EQUAL_DATE 区间完成时间
    fep_completed_at_by_day: dict[date, Any] = {}
    equal_date_completed_at: Any = None
    has_any_fep_progress = bool(fep_prog_rows)
    for (
        p_day,
        p_st,
        p_exp,
        p_ver,
        p_comp,
        p_f_sessions,
        _p_upd,
        _p_jcut,
    ) in fep_prog_rows:
        if (
            p_st not in complete_states
            or p_comp is None
            or p_exp is None
            or p_ver is None
            or int(p_exp) != int(p_ver)
        ):
            continue
        covered_days: set[date] = set()
        if p_f_sessions:
            covered_days = {
                d if isinstance(d, date) else date.fromisoformat(str(d))
                for d in p_f_sessions
                if d is not None
            }
        elif isinstance(p_day, date):
            covered_days = {p_day}
        for cov_d in covered_days & selected_sessions_set:
            prev_c = fep_completed_at_by_day.get(cov_d)
            if prev_c is None or p_comp > prev_c:
                fep_completed_at_by_day[cov_d] = p_comp
        if (
            covered_days
            and min(covered_days) == p_start
            and max(covered_days) == p_end
            and selected_sessions_set.issubset(covered_days)
        ):
            if equal_date_completed_at is None or p_comp > equal_date_completed_at:
                equal_date_completed_at = p_comp

    missing_upstream_contexts: list[dict[str, str]] = []
    incomplete_upstream_qfq_pool: list[dict[str, Any]] = []
    incomplete_upstream_enrollments: list[dict[str, Any]] = []
    incomplete_upstream_forward: list[dict[str, Any]] = []

    for day in selected_sessions:
        for rule in rule_ids:
            meta_list = upstream_rules.get((day, rule), [])
            if len(meta_list) != 1:
                missing_upstream_contexts.append(
                    {"target_session": day.isoformat(), "rule_id": rule}
                )
            elif meta_list[0][5]:  # duplicate_symbol
                incomplete_upstream_qfq_pool.append(
                    {
                        "target_session": day.isoformat(),
                        "rule_id": rule,
                        "source_capture_id": meta_list[0][0],
                        "rule_symbol_count": meta_list[0][4],
                        "qfq_symbol_count": meta_list[0][4],
                        "reason": "RULE_DUPLICATE_SYMBOL",
                    }
                )

    for q_day, q_rule, q_cap, r_cnt, q_cnt, _m_cnt in qfq_diff_rows:
        incomplete_upstream_qfq_pool.append(
            {
                "target_session": q_day.isoformat(),
                "rule_id": str(q_rule),
                "source_capture_id": int(q_cap),
                "rule_symbol_count": int(r_cnt or 0),
                "qfq_symbol_count": int(q_cnt or 0),
            }
        )

    for e_day, e_rule, t_cnt, inv_cnt in enroll_diff_rows:
        incomplete_upstream_enrollments.append(
            {
                "target_session": e_day.isoformat(),
                "rule_id": str(e_rule),
                "true_fact_count": int(t_cnt or 0),
                "invalid_enrollment_count": int(inv_cnt or 0),
            }
        )

    for f_day, f_rule, f_h, exp_s, fwd_s in fwd_diff_rows:
        incomplete_upstream_forward.append(
            {
                "target_session": f_day.isoformat(),
                "rule_id": str(f_rule),
                "horizon": int(f_h),
                "expected_symbols": int(exp_s),
                "forward_symbols": int(fwd_s),
            }
        )

    # 分日比较上游更新时间与该日实际覆盖的 FEP 完成时间
    needed_rules_set = set(rule_ids)
    upstream_changed_days: set[date] = set()
    max_scope_upstream_upd: Any = None
    for day in selected_sessions:
        max_up_upd = None
        for r in rule_prog_by_day.get(day, ()):
            rids_r = r[7]
            r_set = set(rids_r) if rids_r else needed_rules_set
            if not (r_set & needed_rules_set):
                continue
            upd_r = r[8]
            if upd_r is not None and (max_up_upd is None or upd_r > max_up_upd):
                max_up_upd = upd_r
        en_rec = enroll_prog_by_day.get(day)
        if en_rec is not None and en_rec[8] is not None:
            if max_up_upd is None or en_rec[8] > max_up_upd:
                max_up_upd = en_rec[8]
        day_due_horizons = [
            h for h in horizons if due_by_day_horizon.get((day, h), False)
        ]
        if day_due_horizons:
            fw_rec = fwd_prog_by_day.get(day)
            if fw_rec is not None and fw_rec[8] is not None:
                if max_up_upd is None or fw_rec[8] > max_up_upd:
                    max_up_upd = fw_rec[8]
        if max_up_upd is not None and (
            max_scope_upstream_upd is None or max_up_upd > max_scope_upstream_upd
        ):
            max_scope_upstream_upd = max_up_upd
        day_fep_comp = fep_completed_at_by_day.get(day)
        if day_fep_comp is not None and max_up_upd is not None:
            if max_up_upd > day_fep_comp:
                upstream_changed_days.add(day)
        elif day_fep_comp is None and has_any_fep_progress and max_up_upd is not None:
            # 存在 FEP 进度但找不到覆盖该 T0 的合法完成范围记录，不能假报完整
            upstream_changed_days.add(day)

    index = {name: _COLUMNS.index(name) for name in _COLUMNS}
    t0_by_scope: dict[tuple[date, str, int, str], list[tuple[Any, ...]]] = {}
    t0_by_rhl: dict[tuple[str, int, str], list[tuple[Any, ...]]] = {}
    for row in t0_rows:
        t0_d = row[index["target_session"]]
        r_id = str(row[index["rule_id"]])
        h_v = int(row[index["horizon"]])
        ln_v = str(row[index["lane"]])
        t0_by_scope.setdefault((t0_d, r_id, h_v, ln_v), []).append(row)
        t0_by_rhl.setdefault((r_id, h_v, ln_v), []).append(row)

    missing_t0_scopes: list[dict[str, Any]] = []
    invalid_t0_scopes: list[dict[str, Any]] = []
    stale_t0_scopes: list[dict[str, Any]] = []
    for day in selected_sessions:
        for rule in rule_ids:
            meta_list = upstream_rules.get((day, rule), [])
            up_meta = meta_list[0] if len(meta_list) == 1 else None
            for h in horizons:
                is_due = due_by_day_horizon[(day, h)]
                for ln in lanes:
                    scope_rows = t0_by_scope.get((day, rule, h, ln), [])
                    if not scope_rows:
                        missing_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                            }
                        )
                        continue
                    closure_err = _validate_fep_baseline_closure(
                        scope_rows, require_equal_date=False
                    )
                    if closure_err:
                        invalid_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                                "reasons": closure_err,
                            }
                        )
                        continue
                    meta_tuples = {
                        (
                            r[index["source_capture_id"]],
                            r[index["rule_version"]],
                            r[index["profile_revision"]],
                            r[index["calendar_revision"]],
                            r[index["source_pool_count"]],
                        )
                        for r in scope_rows
                    }
                    if len(meta_tuples) != 1:
                        invalid_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                                "reasons": ["T0_METADATA_CONFLICT"],
                            }
                        )
                        continue
                    sample = scope_rows[0]
                    identity_changed = False
                    if up_meta is not None:
                        cap_id, rver, prev, crev, sym_cnt, _dup, _tc = up_meta
                        if (
                            int(sample[index["source_capture_id"]] or 0) != cap_id
                            or str(sample[index["rule_version"]]) != rver
                            or str(sample[index["profile_revision"]]) != prev
                            or str(sample[index["calendar_revision"]]) != crev
                            or int(sample[index["source_pool_count"]] or 0) != sym_cnt
                        ):
                            identity_changed = True
                    if identity_changed or day in upstream_changed_days:
                        stale_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                                "reason": (
                                    "UPSTREAM_IDENTITY_CHANGED"
                                    if identity_changed
                                    else "UPSTREAM_INPUT_CHANGED"
                                ),
                            }
                        )
                        continue
                    if is_due and any(
                        r[index["status"]] == "NOT_DUE"
                        and int(r[index["member_count"]] or 0) > 0
                        for r in scope_rows
                    ):
                        stale_t0_scopes.append(
                            {
                                "target_session": day.isoformat(),
                                "rule_id": rule,
                                "horizon": h,
                                "lane": ln,
                                "reason": "HORIZON_NOW_DUE_AT_CUTOFF",
                            }
                        )

    eq_by_scope: dict[tuple[str, int, str], list[tuple[Any, ...]]] = {}
    for row in equal_rows:
        eq_by_scope.setdefault(
            (
                str(row[index["rule_id"]]),
                int(row[index["horizon"]]),
                str(row[index["lane"]]),
            ),
            [],
        ).append(row)

    equal_date_stale_by_upstream = bool(
        (
            equal_date_completed_at is not None
            and max_scope_upstream_upd is not None
            and max_scope_upstream_upd > equal_date_completed_at
        )
        or (
            equal_date_completed_at is None
            and has_any_fep_progress
            and max_scope_upstream_upd is not None
            and bool(equal_rows)
        )
    )
    missing_equal_date_scopes: list[dict[str, Any]] = []
    for rule in rule_ids:
        for h in horizons:
            due_days_for_h = sum(
                1 for day in selected_sessions if due_by_day_horizon[(day, h)]
            )
            expected_not_due_days = requested_day_count - due_days_for_h
            for ln in lanes:
                scope_eq = eq_by_scope.get((rule, h, ln), [])
                scope_t0_all = t0_by_rhl.get((rule, h, ln), [])
                eq_closure_reasons: list[str] = []
                if scope_eq and scope_t0_all:
                    eq_closure_reasons = [
                        code
                        for code in _validate_fep_baseline_closure(
                            scope_t0_all + scope_eq, require_equal_date=True
                        )
                        if code
                        in {
                            "FEP_READER_DUPLICATE_BUSINESS_SCOPE",
                            "FEP_READER_EQUAL_DATE_CONDITIONS_INCOMPLETE",
                            "FEP_READER_EQUAL_DATE_RANGE_MISMATCH",
                        }
                    ]
                eq_keys = [
                    (
                        r[index["group_code"]],
                        r[index["metric_code"]],
                        r[index["condition_code"]],
                    )
                    for r in scope_eq
                ]
                if (
                    bool(eq_closure_reasons)
                    or len(eq_keys) != len(set(eq_keys))
                    or set(eq_keys) != expected_equal_conditions
                    or any(
                        r[index["period_start_session"]] != p_start
                        or r[index["period_end_session"]] != p_end
                        or int(r[index["requested_date_count"]] or 0)
                        != requested_day_count
                        for r in scope_eq
                    )
                ):
                    missing_equal_date_scopes.append(
                        {
                            "rule_id": rule,
                            "horizon": h,
                            "lane": ln,
                            "reason": "EQUAL_DATE_CONDITIONS_OR_RANGE_INCOMPLETE",
                        }
                    )
                    continue
                if equal_date_stale_by_upstream:
                    missing_equal_date_scopes.append(
                        {
                            "rule_id": rule,
                            "horizon": h,
                            "lane": ln,
                            "reason": "EQUAL_DATE_UPSTREAM_INPUT_CHANGED",
                        }
                    )
                    continue
                all_eq_row = next(
                    (r for r in scope_eq if r[index["condition_code"]] == "ALL"), None
                )
                if (
                    all_eq_row is not None
                    and int(all_eq_row[index["not_due_date_count"]] or 0)
                    > expected_not_due_days
                ):
                    missing_equal_date_scopes.append(
                        {
                            "rule_id": rule,
                            "horizon": h,
                            "lane": ln,
                            "reason": "EQUAL_DATE_STALE_NOT_DUE_AT_CUTOFF",
                        }
                    )

    reason_codes: list[str] = []
    if missing_upstream_contexts:
        reason_codes.append("FEP_UPSTREAM_CONTEXTS_MISSING")
    if incomplete_upstream_qfq_pool:
        reason_codes.append("FEP_UPSTREAM_QFQ_POOL_MISMATCH")
    if incomplete_upstream_enrollments:
        reason_codes.append("FEP_UPSTREAM_ENROLLMENTS_INCOMPLETE")
    if incomplete_upstream_forward:
        reason_codes.append("FEP_UPSTREAM_FORWARD_INCOMPLETE")
    if missing_t0_scopes:
        reason_codes.append("FEP_T0_SCOPES_MISSING")
    if invalid_t0_scopes:
        reason_codes.append("FEP_T0_SCOPES_INVALID")
    if stale_t0_scopes:
        reason_codes.append("FEP_T0_SCOPES_STALE")
    if missing_equal_date_scopes:
        reason_codes.append("FEP_EQUAL_DATE_SCOPES_MISSING")

    is_complete = not reason_codes
    expected_min_row_count = (
        len(selected_sessions) * len(rule_ids) * len(horizons) * len(lanes) * 13
        + len(rule_ids) * len(horizons) * len(lanes) * 4
    )
    return {
        "is_complete": is_complete,
        "status": (
            "COMPLETE"
            if is_complete
            else "UPSTREAM_INCOMPLETE"
            if (
                missing_upstream_contexts
                or incomplete_upstream_qfq_pool
                or incomplete_upstream_enrollments
                or incomplete_upstream_forward
            )
            else "PARTIAL"
            if (t0_total_rows > 0 or bool(equal_rows))
            else "MISSING"
        ),
        "reason_codes": reason_codes,
        "missing_upstream_contexts": missing_upstream_contexts,
        "incomplete_upstream_qfq_pool": incomplete_upstream_qfq_pool,
        "incomplete_upstream_enrollments": incomplete_upstream_enrollments,
        "incomplete_upstream_forward": incomplete_upstream_forward,
        "missing_t0_scopes": missing_t0_scopes,
        "invalid_t0_scopes": invalid_t0_scopes,
        "stale_t0_scopes": stale_t0_scopes,
        "missing_equal_date_scopes": missing_equal_date_scopes,
        "existing_row_count": t0_total_rows + len(equal_rows),
        "expected_min_row_count": expected_min_row_count,
    }
