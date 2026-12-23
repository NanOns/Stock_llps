"""正式研究到期独立读回、Cohort/Focus 键集与业务表计数核验（M02）。

从 storage/postgres/data_jobs.py 按真实职责迁出，保持严格读回、逐规则/冻结 T0 语义与
合法 UNKNOWN/NOT_DUE 判据不变。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Any

from . import source_raw
from .data_job_completion import (
    DataJobPgError,
    _FACT_DATE_COUNT_QUERIES,
    _MULTI_SLICE_FACT_TABLES,
    check_d2_lifecycle_day_completion_in_cursor,
)


def confirm_t0_tdx_non_pit_only_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    cutoff: date,
    progress_rows_by_table: Mapping[str, tuple[Any, ...]] | None = None,
) -> bool:
    """确认 T0 无当日合法 TDX 快照但 [target_session, cutoff] 已存在通过读回核验的 NON_PIT 快照进度。"""
    complete_progress_states = {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
    cached_progress = progress_rows_by_table or {}
    non_pit_progress_by_table: dict[str, tuple[Any, ...] | None] = {}
    for business_table in (
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    ):
        row = cached_progress.get(business_table)
        if (
            row is None
            or row[0] is None
            or row[1] is None
            or row[2] not in complete_progress_states
            or row[3] is None
            or row[4] is None
            or row[5] != "COMPLETE_NON_PIT_CURRENT_MEMBERSHIP"
            or row[6] is None
        ):
            cursor.execute(
                """SELECT p.industry_snapshot_id,p.concept_snapshot_id,p.status,
                          p.expected_rows,p.verified_rows,p.quality_status,p.completed_at
                   FROM stock.data_job_progress p
                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                   WHERE p.target_session>=%s
                     AND p.target_session<=%s
                     AND p.stage_code='SOURCE_SECTOR_MEMBERS'
                     AND p.business_table=%s
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND p.completed_at IS NOT NULL
                     AND p.industry_snapshot_id IS NOT NULL
                     AND p.concept_snapshot_id IS NOT NULL
                     AND p.expected_rows IS NOT NULL
                     AND p.verified_rows IS NOT NULL
                     AND p.expected_rows=p.verified_rows
                     AND p.quality_status='COMPLETE_NON_PIT_CURRENT_MEMBERSHIP'
                   ORDER BY p.target_session ASC,
                            COALESCE(p.updated_at,j.updated_at) DESC,
                            p.job_id DESC
                   LIMIT 1""",
                (target_session, cutoff, business_table),
            )
            row = cursor.fetchone()
        non_pit_progress_by_table[business_table] = row
    non_pit_rows = list(non_pit_progress_by_table.values())
    if not (
        all(
            row is not None
            and row[0] is not None
            and row[1] is not None
            and row[2] in complete_progress_states
            and row[3] is not None
            and row[4] is not None
            and row[5] == "COMPLETE_NON_PIT_CURRENT_MEMBERSHIP"
            and row[6] is not None
            for row in non_pit_rows
        )
        and len({(int(row[0]), int(row[1])) for row in non_pit_rows}) == 1
    ):
        return False
    np_ind_id, np_con_id = (
        int(non_pit_rows[0][0]),
        int(non_pit_rows[0][1]),
    )
    if np_ind_id == np_con_id:
        return False
    np_array = [np_ind_id, np_con_id]
    cursor.execute(
        """SELECT snapshot_id,source_kind,clock_quality
           FROM stock.tdx_sector_source_snapshots
           WHERE snapshot_id=ANY(%s::bigint[])""",
        (np_array,),
    )
    np_meta = {int(r[0]): (str(r[1]), str(r[2])) for r in cursor.fetchall()}
    if np_meta != {
        np_ind_id: ("TDX_TDXHY_CFG", "UNKNOWN"),
        np_con_id: ("TDX_INFOHARBOR_BLOCK_DAT", "UNKNOWN"),
    }:
        return False
    np_count_queries = {
        "stock.tdx_sector_source_snapshots": (
            "SELECT count(*) FROM stock.tdx_sector_source_snapshots "
            "WHERE snapshot_id=ANY(%s::bigint[])"
        ),
        "stock.tdx_sector_catalog": (
            "SELECT count(*) FROM stock.tdx_sector_catalog "
            "WHERE snapshot_id=ANY(%s::bigint[])"
        ),
        "stock.tdx_sector_members": (
            "SELECT count(*) FROM stock.tdx_sector_members m "
            "JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id "
            "WHERE c.snapshot_id=ANY(%s::bigint[])"
        ),
    }
    for b_tbl, b_query in np_count_queries.items():
        cursor.execute(b_query, (np_array,))
        actual_cnt = int(cursor.fetchone()[0] or 0)
        prog = non_pit_progress_by_table[b_tbl]
        if int(prog[3]) != actual_cnt or int(prog[4]) != actual_cnt:
            return False
    return True


def _fast_fraction_from_scalar(val: Any) -> Fraction | None:
    """将 int/Decimal/str 精确转换为 Fraction（整数 Decimal 走快路径，语义与 Fraction(str(val)) 完全一致）。"""
    if val is None:
        return None
    if type(val) is int:
        return Fraction(val)
    if isinstance(val, Decimal):
        try:
            if not val.is_finite():
                return None
            val_int = int(val)
            if val == val_int:
                return Fraction(val_int)
            return Fraction(val)
        except (TypeError, ValueError, ArithmeticError):
            return None
    try:
        return Fraction(str(val))
    except (TypeError, ValueError, ZeroDivisionError, ArithmeticError):
        return None


def _fast_fraction_pair(
    num: Any, den: Any, *, positive_den_only: bool = False
) -> Fraction | None:
    """将分子/分母精确转换为 Fraction（整数 Decimal 走快路径，与 Fraction(str(num))/Fraction(str(den)) 完全一致）。"""
    if num is None or den is None:
        return None
    if type(num) is int and type(den) is int:
        if (positive_den_only and den <= 0) or den == 0:
            return None
        return Fraction(num, den)
    if isinstance(num, Decimal) and isinstance(den, Decimal):
        try:
            if not num.is_finite() or not den.is_finite():
                return None
            if (positive_den_only and den <= 0) or den == 0:
                return None
            n_int = int(num)
            d_int = int(den)
            if num == n_int and den == d_int:
                return Fraction(n_int, d_int)
            return Fraction(num) / Fraction(den)
        except (TypeError, ValueError, ZeroDivisionError, ArithmeticError):
            return None
    try:
        den_f = Fraction(str(den))
        if (positive_den_only and den_f <= 0) or den_f == 0:
            return None
        return Fraction(str(num)) / den_f
    except (TypeError, ValueError, ZeroDivisionError, ArithmeticError):
        return None


def _populate_formal_t0_m5_candidates_in_cursor(
    cursor: Any,
    oracle: dict[str, Any],
    *,
    target_session: date,
) -> dict[str, Any]:
    """按需为 T0 成员输入补齐 M5 候选评价映射（按 symbol 复用指标与快速分数转换，语义 100% 等价）。"""
    if oracle.get("_m5_loaded", True):
        return oracle
    from stock_a.storage.postgres.formal_cohort import FORMAL_STOCK_RULES

    raw_eval_rows = oracle.get("_raw_eval_rows") or ()
    seed_by_symbol = oracle.get("_seed_by_symbol") or {}
    entity_by_symbol = oracle["entity_by_symbol"]
    t0_price_info = oracle["tdx_t0_price_info"]
    verified_industry_by_entity = oracle["verified_industry_by_entity"]
    industry_quality_by_entity = oracle["industry_quality_by_entity"]
    universe_sets_complete = bool(oracle["universe_complete"])
    upstream_progress_complete = bool(oracle.get("upstream_progress_complete"))

    cursor.execute(
        """SELECT source_symbol,pos60_exact_numerator,pos60_exact_denominator,
                  pos60_quality,liquidity_mean20_exact_numerator,
                  liquidity_mean20_exact_denominator,liquidity_mean20_quality
           FROM stock.source_symbol_price_profiles
           WHERE target_session=%s""",
        (target_session,),
    )
    prof_by_symbol = {str(r[0]): r[1:] for r in cursor.fetchall()}
    cursor.execute(
        """SELECT source_symbol,rps20_exact,rps20_quality
           FROM stock.source_cross_section_day_facts
           WHERE target_session=%s""",
        (target_session,),
    )
    cs_by_symbol = {str(r[0]): r[1:] for r in cursor.fetchall()}

    # 按 symbol 预先转换 1 次 (pos60, amt20, rps20, parse_ok)，避免 5 条规则重复构造 Fraction
    sym_metrics_cache: dict[
        str,
        tuple[Fraction | None, Fraction | None, Fraction | None, bool, str, str, str],
    ] = {}
    m5_eval_by_rule_entity: dict[tuple[str, str], dict[str, Any]] = {}
    m5_eval_inputs_complete = bool(FORMAL_STOCK_RULES)
    expected_m5_eval_keys: set[tuple[str, str]] = set()

    for (
        rule_id,
        entity_id,
        source_symbol,
        board,
        is_st,
        universe_status,
        rule_state,
    ) in raw_eval_rows:
        if not source_symbol or universe_status != "ELIGIBLE":
            continue
        rule_id_s = str(rule_id)
        entity_id_s = str(entity_id)
        symbol = str(source_symbol)
        expected_m5_eval_keys.add((rule_id_s, entity_id_s))
        if entity_by_symbol.get(symbol) != entity_id_s:
            m5_eval_inputs_complete = False
            continue
        key = (rule_id_s, entity_id_s)
        if key in m5_eval_by_rule_entity:
            m5_eval_inputs_complete = False
            m5_eval_by_rule_entity.pop(key, None)
            continue
        metrics = sym_metrics_cache.get(symbol)
        if metrics is None:
            prof = prof_by_symbol.get(symbol, (None, None, None, None, None, None))
            cs = cs_by_symbol.get(symbol, (None, None))
            pos_num, pos_den, pos_quality, amt_num, amt_den, amt_quality = prof
            rps_value, rps_quality = cs
            parse_ok = True
            pos60: Fraction | None = None
            amt20: Fraction | None = None
            rps20: Fraction | None = None
            if (
                pos_quality == "OBSERVED"
                and pos_num is not None
                and pos_den is not None
            ):
                pos60 = _fast_fraction_pair(pos_num, pos_den)
                if pos60 is None:
                    parse_ok = False
            if (
                parse_ok
                and amt_quality == "OBSERVED"
                and amt_num is not None
                and amt_den is not None
            ):
                amt20 = _fast_fraction_pair(amt_num, amt_den)
                if amt20 is None:
                    parse_ok = False
            if parse_ok and rps_quality == "OBSERVED" and rps_value is not None:
                rps20 = _fast_fraction_from_scalar(rps_value)
                if rps20 is None:
                    parse_ok = False
            if not parse_ok:
                pos60 = amt20 = rps20 = None
            metrics = (
                pos60,
                amt20,
                rps20,
                parse_ok,
                str(pos_quality or "UNKNOWN"),
                str(amt_quality or "UNKNOWN"),
                str(rps_quality or "UNKNOWN"),
            )
            sym_metrics_cache[symbol] = metrics
        pos60, amt20, rps20, parse_ok, pos_q_s, amt_q_s, rps_q_s = metrics
        if not parse_ok:
            m5_eval_inputs_complete = False
        safety_state = seed_by_symbol.get(symbol)
        price_info = t0_price_info.get(symbol, {})
        m5_eval_by_rule_entity[key] = {
            "entity_id": entity_id_s,
            "source_symbol": symbol,
            "rule_state": str(rule_state),
            "safety_gate_passed": True
            if safety_state == "TRUE"
            else False
            if safety_state == "FALSE"
            else None,
            "board_type": str(board) if board is not None else None,
            "board_quality": "OBSERVED" if board is not None else "UNKNOWN",
            "is_st": is_st,
            "is_st_quality": "OBSERVED" if is_st is not None else "UNKNOWN",
            "industry_id": verified_industry_by_entity.get(entity_id_s),
            "industry_quality": industry_quality_by_entity.get(entity_id_s, "UNKNOWN"),
            "p0": price_info.get("p0")
            if price_info.get("quality") == "OBSERVED"
            else None,
            "p0_quality": str(price_info.get("quality") or "UNKNOWN"),
            "rps20": rps20,
            "rps20_quality": rps_q_s,
            "pos60": pos60,
            "pos60_quality": pos_q_s,
            "amt20": amt20,
            "amt20_quality": amt_q_s,
            "safety_quality": "OBSERVED"
            if safety_state in {"TRUE", "FALSE"}
            else "UNKNOWN",
        }
    if (
        not universe_sets_complete
        or not upstream_progress_complete
        or set(m5_eval_by_rule_entity) != expected_m5_eval_keys
    ):
        m5_eval_inputs_complete = False

    oracle["m5_evaluation_candidates"] = m5_eval_by_rule_entity
    oracle["m5_inputs_complete"] = m5_eval_inputs_complete
    oracle["_m5_loaded"] = True
    return oracle


def _formal_t0_forward_member_inputs_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    cutoff: date,
    enforce_pit_clock: bool = False,
    tdx_only_fast_path: bool = False,
    include_m5_candidates: bool = True,
    tdx_snapshot_cache: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """从已存T0总体、Seed、QFQ与有效成员事实独立重建可证明的固定成员键。"""
    from fractions import Fraction

    from stock_a.domain.formal_forward_benchmarks import (
        evaluate_market_benchmark_eligibility,
    )
    from stock_a.sources.tdx.sector_members import EXCLUDED_NON_CONCEPT_GN_BOARD_IDS
    from stock_a.storage.postgres.formal_cohort import FORMAL_STOCK_RULES
    from stock_a.storage.postgres.tdx_sector_members import (
        read_legal_t0_tdx_snapshots_in_cursor,
    )

    complete_progress_states = {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
    legal_t0_snaps = read_legal_t0_tdx_snapshots_in_cursor(
        cursor,
        t0_session=target_session,
        research_cutoff=cutoff,
    )
    snapshot_ids_by_kind = legal_t0_snaps["snapshot_ids_by_pit"][
        bool(enforce_pit_clock)
    ]
    snapshot_meta_by_id = legal_t0_snaps["snapshot_meta_by_id"]

    if tdx_only_fast_path:
        # 当该 T0 仅有板块观察（无 STOCK/MARKET 需求）且已证全库无合法 T0 TDX 快照时，
        # 跳过全市场股票评价与日线扫描，仅按同口径核实 TDX 非 PIT 状态。
        if not snapshot_ids_by_kind["INDUSTRY"] and not snapshot_ids_by_kind["CONCEPT"]:
            np_prog: dict[str, tuple[Any, ...] | None] = {}
            for b_tbl in (
                "stock.tdx_sector_source_snapshots",
                "stock.tdx_sector_catalog",
                "stock.tdx_sector_members",
            ):
                cursor.execute(
                    """SELECT p.industry_snapshot_id,p.concept_snapshot_id,p.status,
                              p.expected_rows,p.verified_rows,p.quality_status,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session>=%s
                         AND p.target_session<=%s
                         AND p.stage_code='SOURCE_SECTOR_MEMBERS'
                         AND p.business_table=%s
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.industry_snapshot_id IS NOT NULL
                         AND p.concept_snapshot_id IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows IS NOT NULL
                         AND p.expected_rows=p.verified_rows
                         AND p.quality_status='COMPLETE_NON_PIT_CURRENT_MEMBERSHIP'
                       ORDER BY p.target_session ASC,
                                COALESCE(p.updated_at,j.updated_at) DESC,
                                p.job_id DESC
                       LIMIT 1""",
                    (target_session, cutoff, b_tbl),
                )
                np_prog[b_tbl] = cursor.fetchone()
            np_rows = list(np_prog.values())
            if (
                all(r is not None for r in np_rows)
                and len({(int(r[0]), int(r[1])) for r in np_rows}) == 1
            ):
                np_ind_id, np_con_id = int(np_rows[0][0]), int(np_rows[0][1])
                np_arr = [np_ind_id, np_con_id]
                cursor.execute(
                    """SELECT snapshot_id,source_kind,clock_quality
                       FROM stock.tdx_sector_source_snapshots
                       WHERE snapshot_id=ANY(%s::bigint[])""",
                    (np_arr,),
                )
                np_meta = {int(r[0]): (str(r[1]), str(r[2])) for r in cursor.fetchall()}
                if np_ind_id != np_con_id and np_meta == {
                    np_ind_id: ("TDX_TDXHY_CFG", "UNKNOWN"),
                    np_con_id: ("TDX_INFOHARBOR_BLOCK_DAT", "UNKNOWN"),
                }:
                    fast_counts_ok = True
                    for b_tbl, b_q in (
                        (
                            "stock.tdx_sector_source_snapshots",
                            "SELECT count(*) FROM stock.tdx_sector_source_snapshots WHERE snapshot_id=ANY(%s::bigint[])",
                        ),
                        (
                            "stock.tdx_sector_catalog",
                            "SELECT count(*) FROM stock.tdx_sector_catalog WHERE snapshot_id=ANY(%s::bigint[])",
                        ),
                        (
                            "stock.tdx_sector_members",
                            "SELECT count(*) FROM stock.tdx_sector_members m JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id WHERE c.snapshot_id=ANY(%s::bigint[])",
                        ),
                    ):
                        cursor.execute(b_q, (np_arr,))
                        act_c = int(cursor.fetchone()[0] or 0)
                        pr = np_prog[b_tbl]
                        if int(pr[3]) != act_c or int(pr[4]) != act_c:
                            fast_counts_ok = False
                            break
                    if fast_counts_ok:
                        return {
                            "universe_complete": False,
                            "entity_by_symbol": {},
                            "tdx_t0_price_info": {},
                            "market_members": None,
                            "tdx_members_by_board": {},
                            "tdx_board_unavailable_reason": {},
                            "tdx_non_pit_only_confirmed": True,
                            "industry_snapshot_present": False,
                            "verified_industry_by_entity": {},
                            "industry_quality_by_entity": {},
                            "m5_evaluation_candidates": {},
                            "m5_inputs_complete": False,
                        }

    def _completed_progress_matches(
        *, stage_code: str, business_table: str, actual_count: int
    ) -> bool:
        cursor.execute(
            """SELECT p.status,p.expected_rows,p.verified_rows,p.quality_status,
                      p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=%s AND p.stage_code=%s
                 AND p.business_table=%s
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
               ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
               LIMIT 1""",
            (target_session, stage_code, business_table),
        )
        progress = cursor.fetchone()
        return bool(
            progress is not None
            and str(progress[0]) in complete_progress_states
            and progress[1] is not None
            and progress[2] is not None
            and progress[3]
            and int(progress[1]) == actual_count
            and int(progress[2]) == actual_count
        )

    upstream_progress_complete = True
    for stage_code, business_table, count_sql in (
        (
            "CORE_PROFILE",
            "stock.source_symbol_price_profiles",
            "SELECT count(*) FROM stock.source_symbol_price_profiles WHERE target_session=%s",
        ),
        (
            "CROSS_SECTION",
            "stock.source_cross_section_day_facts",
            "SELECT count(*) FROM stock.source_cross_section_day_facts WHERE target_session=%s",
        ),
    ):
        cursor.execute(count_sql, (target_session,))
        actual_count = int(cursor.fetchone()[0] or 0)
        upstream_progress_complete = upstream_progress_complete and (
            _completed_progress_matches(
                stage_code=stage_code,
                business_table=business_table,
                actual_count=actual_count,
            )
        )
    cursor.execute(
        """SELECT count(*) FROM stock.source_pool_seed_day_facts
           WHERE target_session=%s""",
        (target_session,),
    )
    seed_total_count = int(cursor.fetchone()[0] or 0)
    cursor.execute(
        """SELECT count(*) FROM stock.source_pool_seed_day_facts
           WHERE target_session=%s
             AND producer_version='SOURCE_POOL_SEED_CORE_PROFILE_R2'""",
        (target_session,),
    )
    seed_r2_count = int(cursor.fetchone()[0] or 0)
    upstream_progress_complete = upstream_progress_complete and (
        seed_total_count == seed_r2_count
        and _completed_progress_matches(
            stage_code="STATIC_RESEARCH",
            business_table="stock.source_pool_seed_day_facts",
            actual_count=seed_total_count,
        )
    )

    stock_rules_set = set(FORMAL_STOCK_RULES)
    cursor.execute(
        """SELECT rule_id,entity_id,source_symbol,board_kind,is_st,
                  universe_status,state,entity_type
           FROM stock.formal_cohort_evaluations
           WHERE target_session=%s""",
        (target_session,),
    )
    raw_eval_rows = [
        row[:7]
        for row in cursor.fetchall()
        if row[7] == "STOCK" and row[0] in stock_rules_set
    ]
    raw_eval_rows.sort(key=lambda r: (str(r[0]), str(r[1])))
    evaluation_rows = [(row[0], row[1], row[2], row[5]) for row in raw_eval_rows]
    cursor.execute(
        """SELECT source_symbol,safety_state
           FROM stock.source_pool_seed_day_facts
           WHERE target_session=%s
             AND producer_version='SOURCE_POOL_SEED_CORE_PROFILE_R2'""",
        (target_session,),
    )
    seed_rows_raw = cursor.fetchall()
    seed_by_symbol: dict[str, Any] = {}
    safety_values: dict[str, set[str]] = {}
    for sym_r, saf_r in seed_rows_raw:
        sym_s = str(sym_r)
        seed_by_symbol[sym_s] = saf_r
        safety_values.setdefault(sym_s, set()).add(str(saf_r))
    safety_by_symbol = {
        symbol: next(iter(values)) if len(values) == 1 else "UNKNOWN"
        for symbol, values in safety_values.items()
    }
    entity_ids_by_symbol: dict[str, set[str]] = {}
    universe_status_by_symbol: dict[str, set[str]] = {}
    symbols_by_rule: dict[str, set[str]] = {}
    for rule_id, entity_id, source_symbol, universe_status in evaluation_rows:
        if not source_symbol:
            continue
        symbol = str(source_symbol)
        entity_ids_by_symbol.setdefault(symbol, set()).add(str(entity_id))
        universe_status_by_symbol.setdefault(symbol, set()).add(str(universe_status))
        if universe_status == "ELIGIBLE":
            symbols_by_rule.setdefault(str(rule_id), set()).add(symbol)
    entity_by_symbol: dict[str, str] = {}
    for symbol, identities in entity_ids_by_symbol.items():
        if (
            len(identities) == 1
            and next(iter(identities))
            and not next(iter(identities)).startswith("UNMAPPED:")
            and len(universe_status_by_symbol.get(symbol, ())) == 1
            and next(iter(universe_status_by_symbol.get(symbol, ())))
            in {"ELIGIBLE", "EXCLUDED"}
        ):
            entity_by_symbol[symbol] = next(iter(identities))
    entity_to_symbols: dict[str, set[str]] = {}
    for symbol, entity_id in entity_by_symbol.items():
        entity_to_symbols.setdefault(entity_id, set()).add(symbol)
    for symbols in entity_to_symbols.values():
        if len(symbols) > 1:
            for symbol in symbols:
                entity_by_symbol.pop(symbol, None)
    universe_sets_complete = (
        bool(FORMAL_STOCK_RULES)
        and set(symbols_by_rule) >= set(FORMAL_STOCK_RULES)
        and all(
            symbols_by_rule.get(rule, set())
            == symbols_by_rule.get(FORMAL_STOCK_RULES[0], set())
            for rule in FORMAL_STOCK_RULES
        )
        and not any(
            "UNMAPPED_UNKNOWN" in statuses
            for statuses in universe_status_by_symbol.values()
        )
        and all(
            symbol in entity_by_symbol
            for symbol in symbols_by_rule.get(FORMAL_STOCK_RULES[0], set())
        )
    )
    if any(
        symbol not in entity_by_symbol
        for symbol in symbols_by_rule.get(FORMAL_STOCK_RULES[0], set())
    ):
        universe_sets_complete = False

    cursor.execute(
        """SELECT source_symbol,qfq_close,qfq_price_quality,qfq_bar_status,
                  qfq_source_capture_id,qfq_adjustflag,qfq_tradestatus_value,
                  qfq_tradestatus_quality,raw_tradestatus_value,raw_tradestatus_quality
           FROM stock.source_raw_daily
           WHERE session_date=%s
           ORDER BY source_symbol,qfq_source_capture_id""",
        (target_session,),
    )
    raw_rows: dict[str, list[tuple[Any, ...]]] = {}
    capture_ids: set[int] = set()
    for row in cursor.fetchall():
        raw_rows.setdefault(str(row[0]), []).append(row)
        if type(row[4]) is int and row[4] > 0:
            capture_ids.add(int(row[4]))

    cursor.execute(
        """SELECT source_capture_id,source_symbol,trade_status
           FROM stock.source_baostock_session_directory
           WHERE session_date=%s
           ORDER BY source_capture_id,source_symbol""",
        (target_session,),
    )
    directory_rows = cursor.fetchall()
    for capture_id, _symbol, _status in directory_rows:
        if type(capture_id) is int and capture_id > 0:
            capture_ids.add(int(capture_id))
    capture_by_id: dict[int, dict[str, Any]] = {}
    if capture_ids:
        cursor.execute(
            """SELECT capture_id,provider,range_start_session,range_end_session,
                      price_coordinates,unit_contract_version
               FROM stock.source_captures
               WHERE capture_id=ANY(%s::bigint[]) AND range_end_session<=%s""",
            (sorted(capture_ids), cutoff),
        )
        capture_by_id = {
            int(row[0]): {
                "provider": row[1],
                "range_start_session": row[2],
                "range_end_session": row[3],
                "price_coordinates": set(row[4] or ()),
                "unit_contract_version": row[5],
            }
            for row in cursor.fetchall()
        }
    trade_statuses: dict[str, set[str]] = {}
    for capture_id, symbol, status in directory_rows:
        capture = capture_by_id.get(capture_id) if type(capture_id) is int else None
        if (
            capture is None
            or capture["provider"] != "BAOSTOCK"
            or capture["range_start_session"] is None
            or capture["range_start_session"] > target_session
            or capture["range_end_session"] < target_session
        ):
            continue
        trade_statuses.setdefault(str(symbol), set()).add(str(status))

    def _actual_qfq_point(row: tuple[Any, ...], symbol: str) -> Fraction | None:
        (
            _symbol,
            close_raw,
            close_quality,
            bar_status,
            capture_id,
            adjustflag,
            qfq_trade,
            qfq_trade_quality,
            raw_trade,
            raw_trade_quality,
        ) = row
        if (
            close_quality != "OBSERVED"
            or bar_status != "TARGET_PRESENT"
            or str(adjustflag) != "2"
            or type(capture_id) is not int
        ):
            return None
        capture = capture_by_id.get(capture_id)
        if (
            capture is None
            or capture["provider"] != "BAOSTOCK"
            or capture["range_start_session"] is None
            or capture["range_start_session"] > target_session
            or capture["range_end_session"] < target_session
            or "FORWARD_ADJUSTED" not in capture["price_coordinates"]
            or not capture["unit_contract_version"]
        ):
            return None
        statuses = trade_statuses.get(symbol, set())
        if len(statuses) > 1 or (statuses and statuses != {"TRADING"}):
            return None
        has_trading_evidence = statuses == {"TRADING"}
        if qfq_trade_quality == "OBSERVED":
            if str(qfq_trade) != "1":
                return None
            has_trading_evidence = True
        if raw_trade_quality == "OBSERVED":
            if str(raw_trade) != "1":
                return None
            has_trading_evidence = True
        if not has_trading_evidence or close_raw is None:
            return None
        close = _fast_fraction_from_scalar(close_raw)
        return close if close is not None and close > 0 else None

    t0_price_info: dict[str, dict[str, Any]] = {}
    for symbol, rows in raw_rows.items():
        candidates: list[tuple[Fraction, int, str]] = []
        for row in rows:
            point = _actual_qfq_point(row, symbol)
            if point is not None:
                capture_id = int(row[4])
                capture = capture_by_id[capture_id]
                candidates.append(
                    (point, capture_id, str(capture["unit_contract_version"]))
                )
        prices = {row[0] for row in candidates}
        units = {row[2] for row in candidates}
        if len(prices) == 1 and len(units) == 1:
            price = next(iter(prices))
            capture_set = {row[1] for row in candidates}
            sole_cap = next(iter(capture_set)) if len(capture_set) == 1 else None
            t0_price_info[symbol] = {
                "p0": price,
                "quality": "OBSERVED",
                "capture_id": sole_cap,
                "coordinate_id": (
                    f"BAOSTOCK_QFQ_CAPTURE:{sole_cap}" if sole_cap is not None else None
                ),
                "coordinate_quality": "OBSERVED" if sole_cap is not None else "UNKNOWN",
                "reasons": (
                    []
                    if sole_cap is not None
                    else ["T0_ECONOMIC_BASIS_REQUIRES_T0_TO_ENDPOINT_CAPTURE_PROOF"]
                ),
            }
        else:
            t0_price_info[symbol] = {
                "p0": None,
                "quality": "UNKNOWN",
                "capture_id": None,
                "coordinate_id": None,
                "coordinate_quality": "UNKNOWN",
                "reasons": [
                    "T0_QFQ_PRICE_MISSING"
                    if not prices
                    else "T0_QFQ_PRICE_CAPTURE_CONFLICT"
                ],
            }

    market_members: dict[str, dict[str, Any]] | None = None
    market_eligible: bool | None = None
    market_coverage: Fraction | None = None
    market_reason: str | None = None
    if universe_sets_complete and upstream_progress_complete:
        eligible_symbols = sorted(symbols_by_rule[FORMAL_STOCK_RULES[0]])
        basket_symbols = [
            symbol
            for symbol in eligible_symbols
            if safety_by_symbol.get(symbol) == "TRUE"
            and t0_price_info.get(symbol, {}).get("quality") == "OBSERVED"
            and symbol in entity_by_symbol
        ]
        market_eligible, market_coverage, market_reason = (
            evaluate_market_benchmark_eligibility(
                known_research_universe_count=len(eligible_symbols),
                eligible_basket_count=len(basket_symbols),
            )
        )
        market_members = {}
        if market_eligible and basket_symbols:
            weight = Fraction(1, len(basket_symbols))
            for symbol in basket_symbols:
                price = t0_price_info[symbol]
                market_members[entity_by_symbol[symbol]] = {
                    "source_symbol": symbol,
                    "p0": price["p0"],
                    "p0_quality": "OBSERVED",
                    "coordinate_id": price["coordinate_id"],
                    "coordinate_quality": price["coordinate_quality"],
                    "price_source_capture_id": price["capture_id"],
                    "weight": weight,
                }

    snapshot_ids = sorted(
        set(snapshot_ids_by_kind["INDUSTRY"] + snapshot_ids_by_kind["CONCEPT"])
    )
    tdx_progress_complete = True
    progress_rows_by_table: dict[str, tuple[Any, ...]] = {}
    for business_table in (
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    ):
        cursor.execute(
            """SELECT p.industry_snapshot_id,p.concept_snapshot_id,p.status,
                      p.expected_rows,p.verified_rows,p.quality_status,p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=%s AND p.stage_code='SOURCE_SECTOR_MEMBERS'
                 AND p.business_table=%s
                 AND p.industry_snapshot_id IS NOT NULL
                 AND p.concept_snapshot_id IS NOT NULL
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
               ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
               LIMIT 1""",
            (target_session, business_table),
        )
        progress_rows_by_table[business_table] = cursor.fetchone()
    tdx_progress_rows = list(progress_rows_by_table.values())
    if any(
        row is None
        or row[0] is None
        or row[1] is None
        or row[2] not in complete_progress_states
        or row[3] is None
        or row[4] is None
        or row[5] != "COMPLETE_NON_PIT_CURRENT_MEMBERSHIP"
        or row[6] is None
        for row in tdx_progress_rows
    ):
        tdx_progress_complete = False
    elif len({(int(row[0]), int(row[1])) for row in tdx_progress_rows}) != 1:
        tdx_progress_complete = False
    else:
        industry_snapshot_id, concept_snapshot_id = (
            int(tdx_progress_rows[0][0]),
            int(tdx_progress_rows[0][1]),
        )
        if set(snapshot_ids_by_kind["INDUSTRY"]) != {industry_snapshot_id} or set(
            snapshot_ids_by_kind["CONCEPT"]
        ) != {concept_snapshot_id}:
            tdx_progress_complete = False
        if tdx_progress_complete:
            snapshot_array = [industry_snapshot_id, concept_snapshot_id]
            table_count_queries = {
                "stock.tdx_sector_source_snapshots": (
                    "SELECT count(*) FROM stock.tdx_sector_source_snapshots "
                    "WHERE snapshot_id=ANY(%s::bigint[])"
                ),
                "stock.tdx_sector_catalog": (
                    "SELECT count(*) FROM stock.tdx_sector_catalog "
                    "WHERE snapshot_id=ANY(%s::bigint[])"
                ),
                "stock.tdx_sector_members": (
                    "SELECT count(*) FROM stock.tdx_sector_members m "
                    "JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id "
                    "WHERE c.snapshot_id=ANY(%s::bigint[])"
                ),
            }
            for business_table, query in table_count_queries.items():
                cursor.execute(query, (snapshot_array,))
                actual_count = int(cursor.fetchone()[0] or 0)
                progress = progress_rows_by_table[business_table]
                if int(progress[3]) != actual_count or int(progress[4]) != actual_count:
                    tdx_progress_complete = False
    tdx_non_pit_only_confirmed = False
    if not snapshot_ids_by_kind["INDUSTRY"] and not snapshot_ids_by_kind["CONCEPT"]:
        tdx_non_pit_only_confirmed = confirm_t0_tdx_non_pit_only_in_cursor(
            cursor,
            target_session=target_session,
            cutoff=cutoff,
            progress_rows_by_table=progress_rows_by_table,
        )
    tdx_members_by_board: dict[tuple[str, str], dict[str, dict[str, Any]] | None] = {}
    tdx_board_unavailable_reason: dict[tuple[str, str], str] = {}
    tdx_member_symbols: dict[tuple[int, str, str], set[str]] = {}
    tdx_bad_membership_keys: set[tuple[int, str, str]] = set()
    tdx_catalog_keys: dict[int, set[tuple[str, str]]] = {}
    excluded_gn_ids = sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS)
    if snapshot_ids:
        snap_cache_key = ("tdx_members_and_catalog", tuple(snapshot_ids))
        cached_tdx = (
            tdx_snapshot_cache.get(snap_cache_key)
            if tdx_snapshot_cache is not None
            else None
        )
        if cached_tdx is not None:
            tdx_member_symbols, tdx_bad_membership_keys, tdx_catalog_keys = cached_tdx
        else:
            cursor.execute(
                """SELECT c.snapshot_id,m.board_kind,m.board_native_id,m.source_symbol,
                          m.membership_quality
                   FROM stock.tdx_sector_members m
                   JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                   WHERE c.snapshot_id=ANY(%s::bigint[])
                     AND NOT (c.board_kind='CONCEPT' AND c.board_native_id=ANY(%s::text[]))
                   ORDER BY c.snapshot_id,m.board_kind,m.board_native_id,m.source_symbol""",
                (snapshot_ids, excluded_gn_ids),
            )
            for snapshot_id, kind, board_id, symbol, quality in cursor.fetchall():
                if symbol is not None and str(symbol).startswith("BJ."):
                    continue
                if quality == "OBSERVED_SOURCE_RELATION" and symbol:
                    tdx_member_symbols.setdefault(
                        (int(snapshot_id), str(kind), str(board_id)), set()
                    ).add(str(symbol))
                else:
                    tdx_bad_membership_keys.add(
                        (int(snapshot_id), str(kind), str(board_id))
                    )
            cursor.execute(
                """SELECT snapshot_id,board_kind,board_native_id
                   FROM stock.tdx_sector_catalog
                   WHERE snapshot_id=ANY(%s::bigint[])
                     AND NOT (board_kind='CONCEPT' AND board_native_id=ANY(%s::text[]))""",
                (snapshot_ids, excluded_gn_ids),
            )
            for snapshot_id, kind, board_id in cursor.fetchall():
                tdx_catalog_keys.setdefault(int(snapshot_id), set()).add(
                    (str(kind), str(board_id))
                )
            if tdx_snapshot_cache is not None:
                tdx_snapshot_cache[snap_cache_key] = (
                    tdx_member_symbols,
                    tdx_bad_membership_keys,
                    tdx_catalog_keys,
                )
    for kind, current_snapshot_ids in snapshot_ids_by_kind.items():
        if not current_snapshot_ids:
            continue
        board_keys = (
            set.intersection(
                *(
                    tdx_catalog_keys.get(snapshot_id, set())
                    for snapshot_id in current_snapshot_ids
                )
            )
            if current_snapshot_ids
            else set()
        )
        for board_kind, board_id in sorted(board_keys):
            if any(
                (snapshot_id, board_kind, board_id) in tdx_bad_membership_keys
                for snapshot_id in current_snapshot_ids
            ):
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_BOARD_HAS_UNMAPPED_MEMBER_SLOT"
                )
                continue
            member_sets = [
                tdx_member_symbols.get((snapshot_id, board_kind, board_id), set())
                for snapshot_id in current_snapshot_ids
            ]
            if any(member_set != member_sets[0] for member_set in member_sets[1:]):
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_MEMBERSHIP_SNAPSHOT_CONFLICT"
                )
                continue
            symbols = sorted(member_sets[0])
            if not symbols:
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_BOARD_HAS_NO_MEMBERS"
                )
                continue
            if any(symbol not in entity_by_symbol for symbol in symbols):
                tdx_members_by_board[(board_kind, board_id)] = None
                tdx_board_unavailable_reason[(board_kind, board_id)] = (
                    "T0_MEMBER_IDENTITY_UNKNOWN"
                )
                continue
            weight = Fraction(1, len(symbols))
            board_members: dict[str, dict[str, Any]] = {}
            for symbol in symbols:
                info = t0_price_info.get(symbol, {})
                board_members[entity_by_symbol[symbol]] = {
                    "source_symbol": symbol,
                    "p0": info.get("p0"),
                    "p0_quality": info.get("quality", "UNKNOWN"),
                    "coordinate_id": info.get("coordinate_id"),
                    "coordinate_quality": info.get("coordinate_quality", "UNKNOWN"),
                    "price_source_capture_id": info.get("capture_id"),
                    "weight": weight,
                }
            tdx_members_by_board[(board_kind, board_id)] = board_members

    industry_membership_maps: list[dict[str, set[str]]] = []
    for snapshot_id in snapshot_ids_by_kind["INDUSTRY"]:
        symbol_boards: dict[str, set[str]] = {}
        for (candidate_snapshot, kind, board_id), symbols in tdx_member_symbols.items():
            if candidate_snapshot == snapshot_id and kind == "INDUSTRY":
                for symbol in symbols:
                    symbol_boards.setdefault(symbol, set()).add(board_id)
        industry_membership_maps.append(symbol_boards)
    verified_industry_by_symbol: dict[str, str] = {}
    industry_snapshot_present = bool(snapshot_ids_by_kind["INDUSTRY"])
    industry_snapshot_is_non_pit = any(
        bool(snapshot_meta_by_id.get(int(sid), {}).get("is_descriptive_non_pit"))
        for sid in snapshot_ids_by_kind["INDUSTRY"]
    )
    if industry_membership_maps and all(
        mapping == industry_membership_maps[0]
        for mapping in industry_membership_maps[1:]
    ):
        verified_industry_by_symbol = {
            symbol: next(iter(board_ids))
            for symbol, board_ids in industry_membership_maps[0].items()
            if len(board_ids) == 1
        }
    if enforce_pit_clock:
        cursor.execute(
            """SELECT target_entity_id,primary_industry_id
               FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s AND board_kind='INDUSTRY'
                 AND recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')
               ORDER BY target_entity_id""",
            (target_session, cutoff),
        )
    else:
        cursor.execute(
            """SELECT target_entity_id,primary_industry_id
               FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s AND trade_date<=%s AND board_kind='INDUSTRY'
               ORDER BY target_entity_id""",
            (target_session, cutoff),
        )
    loo_industry_values: dict[str, set[str]] = {}
    for entity_id, industry_id in cursor.fetchall():
        if industry_id is not None:
            loo_industry_values.setdefault(str(entity_id), set()).add(str(industry_id))
    entity_by_symbol = dict(entity_by_symbol)
    verified_industry_by_entity: dict[str, str] = {}
    industry_quality_by_entity: dict[str, str] = {}
    resolved_ind_quality = "NON_PIT" if industry_snapshot_is_non_pit else "OBSERVED"
    for symbol, industry_id in verified_industry_by_symbol.items():
        ent = entity_by_symbol.get(symbol)
        if ent is None:
            continue
        loo_ids = loo_industry_values.get(ent)
        if loo_ids and loo_ids != {industry_id}:
            continue
        verified_industry_by_entity[ent] = industry_id
        industry_quality_by_entity[ent] = resolved_ind_quality

    oracle_result: dict[str, Any] = {
        "universe_complete": universe_sets_complete,
        "upstream_progress_complete": upstream_progress_complete,
        "market_eligible": market_eligible,
        "market_coverage": market_coverage,
        "market_reason": market_reason,
        "entity_by_symbol": entity_by_symbol,
        "tdx_t0_price_info": t0_price_info,
        "market_members": market_members,
        "tdx_members_by_board": tdx_members_by_board,
        "tdx_board_unavailable_reason": tdx_board_unavailable_reason,
        "tdx_non_pit_only_confirmed": tdx_non_pit_only_confirmed,
        "industry_snapshot_present": industry_snapshot_present,
        "verified_industry_by_entity": verified_industry_by_entity,
        "industry_quality_by_entity": industry_quality_by_entity,
        "m5_evaluation_candidates": {},
        "m5_inputs_complete": False,
        "_m5_loaded": False,
        "_raw_eval_rows": raw_eval_rows,
        "_seed_by_symbol": seed_by_symbol,
    }
    if include_m5_candidates:
        _populate_formal_t0_m5_candidates_in_cursor(
            cursor, oracle_result, target_session=target_session
        )
    return oracle_result


def _m5_control_candidate_oracle_complete(
    *,
    stock_observation_ids: Sequence[int],
    universe_complete: bool,
    m5_inputs_complete: bool,
    cohort_status: str,
) -> bool:
    """只在存在股票目标时要求重建M5候选；合法空控制集仍须Cohort闭合。"""
    if cohort_status != "AVAILABLE":
        return False
    if not stock_observation_ids:
        return True
    return universe_complete and m5_inputs_complete


def read_formal_focus_expected_keys_in_cursor(
    cursor: Any,
    *,
    target_session: date,
    calendar_id: str,
    rule_identity: str,
) -> dict[str, Any]:
    """独立从完成D2 episode与既有活动Focus重建指定日应有队列键。"""
    completion = check_d2_lifecycle_day_completion_in_cursor(
        cursor,
        target_session=target_session,
        calendar_id=calendar_id,
        rule_identity=rule_identity,
    )
    if not completion.get("is_complete"):
        return {
            "status": "NOT_COMPUTED",
            "reason_code": completion.get("reason") or "D2_LIFECYCLE_NOT_COMPUTED",
            "expected_episode_ids": (),
            "actual_episode_ids": (),
        }
    cursor.execute(
        """SELECT s.episode_id,s.display_maturity,s.effective_eligibility_value,
                  s.effective_eligibility_quality,s.validity_value,s.validity_quality,
                  s.health_quality,s.tracking,s.exit_ordinal,s.exit_reason
           FROM stock.d2_episode_day_states s
           JOIN stock.d2_episodes e USING (episode_id)
           WHERE s.session_date=%s AND s.entity_type='STOCK'
             AND e.entity_type='STOCK' AND s.calendar_id=%s AND s.rule_identity=%s
           ORDER BY s.episode_id""",
        (target_session, calendar_id, rule_identity),
    )
    current_rows = cursor.fetchall()
    cursor.execute(
        """SELECT DISTINCT ON (episode_id) episode_id,tracking_status
           FROM stock.formal_focus_episode_day_facts
           WHERE target_session<%s
           ORDER BY episode_id,target_session DESC""",
        (target_session,),
    )
    previous_status = {str(row[0]): str(row[1]) for row in cursor.fetchall()}
    live_states = {"ACTIVE", "PAUSED_UNKNOWN", "PAUSED_NOT_QUALIFIED"}
    expected: set[str] = set()
    for row in current_rows:
        (
            episode_id,
            maturity,
            eligible,
            eligible_quality,
            validity,
            validity_quality,
            _health_quality,
            tracking,
            exit_ordinal,
            exit_reason,
        ) = row
        terminal = exit_ordinal is not None and exit_reason in {
            "INVALIDATED",
            "EXPIRED",
            "EXITED",
        }
        if terminal and str(exit_reason).upper() == "INVALIDATED":
            terminal = validity_quality == "OBSERVED" and validity == "INVALIDATED"
        quality_known = (
            eligible_quality == "OBSERVED" and validity_quality == "OBSERVED"
        )
        active = (
            quality_known
            and eligible is True
            and maturity in {"WARM", "CONFIRMED"}
            and tracking == "ACTIVE"
        )
        if terminal or active or previous_status.get(str(episode_id)) in live_states:
            expected.add(str(episode_id))
    # 已跟踪但当日缺少精确D2行的活动Episode，生产者会以PAUSED_UNKNOWN保留，期望键集合必须同步纳入。
    for prev_episode_id, prev_state in previous_status.items():
        if prev_state in live_states:
            expected.add(prev_episode_id)
    cursor.execute(
        """SELECT episode_id FROM stock.formal_focus_episode_day_facts
           WHERE target_session=%s""",
        (target_session,),
    )
    actual = {str(row[0]) for row in cursor.fetchall()}
    cursor.execute(
        """SELECT p.status,p.expected_rows,p.verified_rows,p.completed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id=p.job_id
           WHERE p.target_session=%s
             AND p.business_table='stock.formal_focus_episode_day_facts'
             AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                      AND p.expected_rows IS NULL)
           ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
           LIMIT 1""",
        (target_session,),
    )
    focus_progress = cursor.fetchone()
    progress_complete = bool(
        focus_progress is not None
        and focus_progress[0] in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
        and focus_progress[1] is not None
        and focus_progress[2] is not None
        and focus_progress[3] is not None
        and int(focus_progress[1]) == int(focus_progress[2])
        and len(actual) == int(focus_progress[1])
    )
    return {
        "status": "AVAILABLE" if expected == actual else "INCOMPLETE",
        "reason_code": None
        if expected == actual
        else "FORMAL_FOCUS_EPISODE_KEYSET_MISMATCH",
        "progress_complete": progress_complete,
        "expected_episode_ids": tuple(sorted(expected)),
        "actual_episode_ids": tuple(sorted(actual)),
        "expected_rows": len(expected),
        "actual_rows": len(actual),
    }


def read_formal_focus_expected_keys(
    config: Mapping[str, Any],
    *,
    target_session: date,
    calendar_id: str,
    rule_identity: str,
) -> dict[str, Any]:
    """在单一只读快照中重建并核对指定Focus日期的episode短键集合。"""
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        return read_formal_focus_expected_keys_in_cursor(
            cursor,
            target_session=target_session,
            calendar_id=calendar_id,
            rule_identity=rule_identity,
        )


def read_formal_cohort_evaluation_keys(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    rule_ids: Sequence[str],
) -> dict[str, Any]:
    """以已完成BaoStock名录/基础资料和TDX/R03板块目录独立重建Cohort评价短键。"""
    from datetime import datetime, timezone

    from stock_a.domain.formal_cohort_registration import (
        classify_code_level_stock_identity,
    )
    from stock_a.sources.tdx.sector_members import EXCLUDED_NON_CONCEPT_GN_BOARD_IDS
    from stock_a.storage.postgres.formal_cohort import (
        ALL_FORMAL_COHORT_RULES,
        FORMAL_SECTOR_RULES,
        FORMAL_STOCK_RULES,
    )

    if (
        type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or not isinstance(rule_ids, Sequence)
        or isinstance(rule_ids, (str, bytes))
        or not rule_ids
        or any(
            not isinstance(rule, str) or rule not in ALL_FORMAL_COHORT_RULES
            for rule in rule_ids
        )
        or len(set(rule_ids)) != len(rule_ids)
    ):
        raise DataJobPgError(
            "FORMAL_COHORT_KEY_SCOPE_INVALID",
            "Cohort评价键核验须绑定截止内目标日及唯一注册规则切片",
        )
    rules = tuple(sorted(rule_ids))
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        expected_stock_entities: list[str] = []
        stock_roster_error: str | None = None
        if set(rules) & set(FORMAL_STOCK_RULES):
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
                stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
            elif len(day_caps) > 1:
                stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_CAPTURE_AMBIGUOUS"
            else:
                capture_id, day_actual_cnt = day_caps[0]
                day_verified = False
                # 1) 优先核验逐日完成证据（支持正常滚动窗口部分日期被后续合法捕获替换）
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
                    and str(day_prog[0])
                    in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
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
                        """SELECT p.target_session,p.status,p.completed_at,
                                  p.expected_rows,p.verified_rows
                           FROM stock.data_job_progress p
                           JOIN stock.data_jobs j ON j.job_id=p.job_id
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
                        cursor.execute(
                            """SELECT count(*)::bigint
                               FROM stock.source_baostock_session_directory
                               WHERE source_capture_id=%s AND session_date<=%s""",
                            (capture_id, win_prog[0]),
                        )
                        if int(cursor.fetchone()[0] or 0) == int(win_prog[3]):
                            day_verified = True
                if not day_verified:
                    stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
                else:
                    cursor.execute(
                        """SELECT source_symbol,market,board,session_code_name,trade_status
                           FROM stock.source_baostock_session_directory
                           WHERE source_capture_id=%s AND session_date=%s
                           ORDER BY source_symbol""",
                        (capture_id, target_session),
                    )
                    selected_directory = list(cursor.fetchall())
                    if (
                        not selected_directory
                        or len(selected_directory) != day_actual_cnt
                    ):
                        stock_roster_error = "BAOSTOCK_SESSION_DIRECTORY_NOT_COMPLETE"
                    else:
                        source_symbols = [str(row[0]) for row in selected_directory]
                        if len(set(source_symbols)) != len(source_symbols):
                            stock_roster_error = (
                                "BAOSTOCK_SESSION_DIRECTORY_DUPLICATE_SYMBOL"
                            )
                        else:
                            # 独立读取研究截止内已完成最近 stock_basic，按 §11.8 推导代码级身份键
                            def _ts_rank(val: Any) -> datetime:
                                if isinstance(val, datetime):
                                    return (
                                        val.astimezone(timezone.utc)
                                        if val.tzinfo is not None
                                        else val.replace(tzinfo=timezone.utc)
                                    )
                                return datetime.min.replace(tzinfo=timezone.utc)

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
                            basic_candidates = [
                                row
                                for row in cursor.fetchall()
                                if row[1] is not None and row[2] is not None
                            ]
                            basic_candidates.sort(
                                key=lambda r: (_ts_rank(r[5]), _ts_rank(r[4])),
                                reverse=True,
                            )
                            basic_by_symbol: dict[str, tuple[Any, ...]] = {}
                            for (
                                b_cap,
                                b_exp,
                                b_ver,
                                _b_st,
                                b_comp,
                                b_val,
                                _b_end,
                            ) in basic_candidates:
                                if int(b_exp) != int(b_ver) or b_comp is None:
                                    continue
                                cursor.execute(
                                    """SELECT source_symbol,security_type,ipo_date,out_date,field_quality
                                       FROM stock.source_baostock_stock_basic
                                       WHERE source_capture_id=%s
                                       ORDER BY source_symbol""",
                                    (b_cap,),
                                )
                                b_rows = list(cursor.fetchall())
                                if len(b_rows) == int(b_exp):
                                    sel_rank = (_ts_rank(b_val), _ts_rank(b_comp))
                                    conflict = False
                                    for peer in basic_candidates:
                                        peer_rank = (
                                            _ts_rank(peer[5]),
                                            _ts_rank(peer[4]),
                                        )
                                        if peer[0] == b_cap or peer_rank != sel_rank:
                                            continue
                                        cursor.execute(
                                            """SELECT source_symbol,security_type,ipo_date,out_date,field_quality
                                               FROM stock.source_baostock_stock_basic
                                               WHERE source_capture_id=%s
                                               ORDER BY source_symbol""",
                                            (peer[0],),
                                        )
                                        peer_rows = list(cursor.fetchall())
                                        if (
                                            len(peer_rows) == int(peer[1])
                                            and peer_rows != b_rows
                                        ):
                                            conflict = True
                                            break
                                    if not conflict:
                                        basic_by_symbol = {
                                            str(r[0]): tuple(r[1:]) for r in b_rows
                                        }
                                    break
                            for sym_v, mkt_v, brd_v, _nm, _ts in selected_directory:
                                _u_st, ent_id, _iq = classify_code_level_stock_identity(
                                    symbol=str(sym_v),
                                    market=str(mkt_v) if mkt_v is not None else None,
                                    board=str(brd_v) if brd_v is not None else None,
                                    basic=basic_by_symbol.get(str(sym_v)),
                                    target_session=target_session,
                                )
                                expected_stock_entities.append(ent_id)

        board_keys: list[tuple[str, str]] = []
        sector_roster_error: str | None = None
        if set(rules) & set(FORMAL_SECTOR_RULES):
            cursor.execute(
                """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                          p.expected_rows,p.verified_rows,p.completed_at
                   FROM stock.data_job_progress p
                   JOIN stock.data_jobs j ON j.job_id=p.job_id
                   WHERE p.target_session=%s
                     AND p.business_table='stock.tdx_sector_members'
                     AND p.industry_snapshot_id IS NOT NULL
                     AND p.concept_snapshot_id IS NOT NULL
                     AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                     AND p.completed_at IS NOT NULL
                     AND p.expected_rows IS NOT NULL
                     AND p.verified_rows=p.expected_rows
                   ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                   LIMIT 1""",
                (target_session,),
            )
            sector_progress = cursor.fetchone()
            if sector_progress is None:
                # 初始化回看历史输出日时，TDX成员快照按研究截止日采集一次并由该日与历史日共用；
                # 仅回退到同截止日内已完整核验的最近一笔 COMPLETED TDX 进度（仍做成员总数读回核验）。
                cursor.execute(
                    """SELECT p.industry_snapshot_id,p.concept_snapshot_id,
                              p.expected_rows,p.verified_rows,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session>=%s
                         AND p.target_session<=%s
                         AND p.business_table='stock.tdx_sector_members'
                         AND p.industry_snapshot_id IS NOT NULL
                         AND p.concept_snapshot_id IS NOT NULL
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                       ORDER BY p.target_session ASC,
                                COALESCE(p.updated_at,j.updated_at) DESC,
                                p.job_id DESC
                       LIMIT 1""",
                    (target_session, research_cutoff),
                )
                sector_progress = cursor.fetchone()
            if sector_progress is not None:
                industry_id, concept_id, expected_rows, verified_rows, _completed = (
                    sector_progress
                )
                snapshot_ids = [int(industry_id), int(concept_id)]
                cursor.execute(
                    """SELECT count(*) FROM stock.tdx_sector_members m
                       JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
                       WHERE c.snapshot_id=ANY(%s::bigint[])""",
                    (snapshot_ids,),
                )
                if int(cursor.fetchone()[0] or 0) != int(expected_rows):
                    sector_roster_error = "TDX_SECTOR_ROSTER_READBACK_MISMATCH"
                else:
                    cursor.execute(
                        """SELECT DISTINCT board_kind,board_native_id
                           FROM stock.tdx_sector_catalog
                           WHERE snapshot_id=ANY(%s::bigint[])
                             AND NOT (board_kind='CONCEPT' AND board_native_id=ANY(%s::text[]))
                           ORDER BY board_kind,board_native_id""",
                        (snapshot_ids, sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS)),
                    )
                    board_keys = [
                        (str(row[0]), str(row[1])) for row in cursor.fetchall()
                    ]
                    if not board_keys:
                        sector_roster_error = "R03_SECTOR_UNIVERSE_NOT_AVAILABLE"
            else:
                sector_roster_error = "COMPLETE_TDX_BOARD_CATALOG_NOT_PROVEN"

        expected_by_rule: dict[str, tuple[tuple[str, str, str], ...]] = {}
        status_by_rule: dict[str, str] = {}
        reason_by_rule: dict[str, str | None] = {}
        for rule_id in rules:
            if rule_id in FORMAL_STOCK_RULES:
                expected_by_rule[rule_id] = tuple(
                    (rule_id, "STOCK", ent_id) for ent_id in expected_stock_entities
                )
                if stock_roster_error:
                    status_by_rule[rule_id] = "NOT_COMPUTED"
                    reason_by_rule[rule_id] = stock_roster_error
            else:
                expected_by_rule[rule_id] = tuple(
                    (
                        rule_id,
                        "INDUSTRY" if board_kind == "INDUSTRY" else "CONCEPT",
                        board_id,
                    )
                    for board_kind, board_id in board_keys
                )
                if sector_roster_error:
                    status_by_rule[rule_id] = "NOT_COMPUTED"
                    reason_by_rule[rule_id] = sector_roster_error
        cursor.execute(
            """SELECT rule_id,entity_type,entity_id
               FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND rule_id=ANY(%s::text[])
               ORDER BY rule_id,entity_type,entity_id""",
            (target_session, list(rules)),
        )
        actual_by_rule: dict[str, list[tuple[str, str, str]]] = {
            rule_id: [] for rule_id in rules
        }
        for rule_id, entity_type, entity_id in cursor.fetchall():
            actual_by_rule[str(rule_id)].append(
                (str(rule_id), str(entity_type), str(entity_id))
            )
        expected_normalized = {
            rule_id: tuple(sorted(keys)) for rule_id, keys in expected_by_rule.items()
        }
        actual_normalized = {
            rule_id: tuple(sorted(keys)) for rule_id, keys in actual_by_rule.items()
        }
        for rule_id in rules:
            if rule_id in status_by_rule:
                continue
            status_by_rule[rule_id] = (
                "AVAILABLE"
                if actual_normalized[rule_id] == expected_normalized[rule_id]
                else "INCOMPLETE"
            )
            reason_by_rule[rule_id] = (
                None
                if status_by_rule[rule_id] == "AVAILABLE"
                else "FORMAL_COHORT_EVALUATION_KEYSET_MISMATCH"
            )
        available_count = sum(
            status == "AVAILABLE" for status in status_by_rule.values()
        )
        return {
            "status": "AVAILABLE"
            if available_count == len(rules)
            else "PARTIAL"
            if available_count
            else "NOT_COMPUTED",
            "reason_code": None
            if available_count == len(rules)
            else "RULE_SLICE_INCOMPLETE",
            "status_by_rule": status_by_rule,
            "reason_by_rule": reason_by_rule,
            "expected_keys_by_rule": expected_normalized,
            "actual_keys_by_rule": actual_normalized,
            "expected_rows_by_rule": {
                rule_id: len(keys) for rule_id, keys in expected_normalized.items()
            },
            "actual_rows_by_rule": {
                rule_id: len(keys) for rule_id, keys in actual_normalized.items()
            },
        }


def read_formal_cohort_event_subrow_keys(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    rule_id: str,
    calendar_id: str,
    expected_evaluation_keys: Sequence[tuple[str, str, str]],
) -> dict[str, Any]:
    """从已闭合R04准入/父峰事实独立重建指定D0规则的子行短键。"""
    from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

    if (
        type(target_session) is not date
        or type(research_cutoff) is not date
        or target_session > research_cutoff
        or rule_id not in ALL_FORMAL_COHORT_RULES
        or not isinstance(expected_evaluation_keys, Sequence)
        or isinstance(expected_evaluation_keys, (str, bytes))
        or any(
            not isinstance(item, tuple) or len(item) != 3 or item[0] != rule_id
            for item in expected_evaluation_keys
        )
    ):
        raise DataJobPgError(
            "FORMAL_COHORT_SUBROW_SCOPE_INVALID",
            "Cohort子行核验须绑定截止内目标日、单一注册规则及独立评价键集",
        )

    expected_eval = set(expected_evaluation_keys)
    expected_subrow_keys: set[tuple[str, str]] = set()
    stock_rule_to_scenario = {
        "STOCK_D0_LAUNCH_CONFIRM": "LAUNCH_CONFIRM",
        "STOCK_D0_RECOVERY_TURN": "RECOVERY_TURN",
        "STOCK_D0_STRONG_PULLBACK": "STRONG_PULLBACK",
        "STOCK_D0_TREND_CONTINUE": "TREND_CONTINUE",
    }
    scenario = stock_rule_to_scenario.get(rule_id)

    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _scope,
    ):
        if rule_id in stock_rule_to_scenario:
            expected_entities = {
                str(key[2]) for key in expected_eval if key[1] == "STOCK"
            }
            symbol_to_entity: dict[str, str] = {}
            for entity in expected_entities:
                if entity.startswith("UNMAPPED:"):
                    sym_mapped = entity.removeprefix("UNMAPPED:")
                elif entity.startswith("EXCLUDED:"):
                    sym_mapped = entity.removeprefix("EXCLUDED:")
                else:
                    sym_mapped = entity
                if not sym_mapped or (
                    sym_mapped in symbol_to_entity
                    and symbol_to_entity[sym_mapped] != entity
                ):
                    return {
                        "status": "NOT_COMPUTED",
                        "reason_code": "FORMAL_COHORT_STABLE_ID_SOURCE_LINK_UNAVAILABLE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                symbol_to_entity[sym_mapped] = entity
            cursor.execute(
                """SELECT entity_id,source_symbol,universe_status
                   FROM stock.formal_cohort_evaluations
                   WHERE target_session=%s AND rule_id=%s AND entity_type='STOCK'
                   ORDER BY entity_id""",
                (target_session, rule_id),
            )
            evaluation_rows = cursor.fetchall()
            actual_eval = {(rule_id, "STOCK", str(row[0])) for row in evaluation_rows}
            if actual_eval != expected_eval:
                return {
                    "status": "INCOMPLETE",
                    "reason_code": "FORMAL_COHORT_EVALUATION_KEYS_CHANGED_DURING_SUBROW_READBACK",
                    "expected_keys": (),
                    "actual_keys": (),
                    "expected_rows": None,
                    "actual_rows": None,
                }
            entity_by_symbol: dict[str, tuple[str, str]] = {}
            for entity, symbol, universe_status in evaluation_rows:
                symbol_text = str(symbol) if symbol is not None else ""
                if not symbol_text or symbol_to_entity.get(symbol_text) != str(entity):
                    return {
                        "status": "INCOMPLETE",
                        "reason_code": "FORMAL_COHORT_EVALUATION_SOURCE_IDENTITY_MISMATCH",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                entity_by_symbol[symbol_text] = (str(entity), str(universe_status))

            if scenario in {"LAUNCH_CONFIRM", "RECOVERY_TURN"}:
                cursor.execute(
                    """SELECT p.source_capture_id,p.expected_rows,p.verified_rows,
                              p.status,p.completed_at,c.range_end_session
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       JOIN stock.source_captures c ON c.capture_id=p.source_capture_id
                       WHERE p.target_session=%s
                         AND p.business_table='stock.source_d0_formal_admission_day_facts'
                         AND p.source_capture_id IS NOT NULL
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                         AND c.provider='BAOSTOCK'
                         AND c.range_end_session<=%s
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session, research_cutoff),
                )
                progress = cursor.fetchone()
                if progress is None:
                    return {
                        "status": "NOT_COMPUTED",
                        "reason_code": "FORMAL_ADMISSION_SOURCE_PROGRESS_NOT_COMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                (
                    capture_id,
                    expected_rows,
                    verified_rows,
                    _status,
                    completed_at,
                    _end,
                ) = progress
                cursor.execute(
                    """SELECT count(*)::bigint,
                              count(DISTINCT source_capture_id)::bigint,
                              min(source_capture_id)::bigint
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session,),
                )
                day_adm_total, day_adm_cap_cnt, day_adm_cap = cursor.fetchone()
                effective_capture_id = (
                    int(day_adm_cap)
                    if int(day_adm_cap_cnt or 0) == 1
                    and day_adm_cap is not None
                    and int(day_adm_total or 0) == int(expected_rows)
                    else capture_id
                )
                cursor.execute(
                    """SELECT count(*)::bigint,count(DISTINCT (source_symbol,scenario))::bigint
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s
                         AND scenario IN ('LAUNCH_CONFIRM','RECOVERY_TURN')""",
                    (target_session, effective_capture_id),
                )
                total_rows, distinct_rows = cursor.fetchone()
                if (
                    completed_at is None
                    or int(expected_rows) != int(verified_rows)
                    or int(total_rows) != int(expected_rows)
                    or int(distinct_rows) != int(expected_rows)
                ):
                    return {
                        "status": "INCOMPLETE",
                        "reason_code": "FORMAL_ADMISSION_SOURCE_KEYSET_INCOMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": int(expected_rows),
                        "actual_rows": int(total_rows),
                    }
                cursor.execute(
                    """SELECT source_symbol,raw_role,raw_state,admission_status,event_id,
                              calendar_id
                       FROM stock.source_d0_formal_admission_day_facts
                       WHERE target_session=%s AND source_capture_id=%s AND scenario=%s
                       ORDER BY source_symbol""",
                    (target_session, effective_capture_id, scenario),
                )
                admission_rows = cursor.fetchall()
                for (
                    symbol,
                    raw_role,
                    raw_state,
                    admission_status,
                    event_id,
                    admission_calendar_id,
                ) in admission_rows:
                    if admission_calendar_id != calendar_id:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_CALENDAR_ID_MISMATCH",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    symbol_text = str(symbol)
                    mapped = entity_by_symbol.get(symbol_text)
                    if mapped is None:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_SYMBOL_OUTSIDE_CLOSED_ROSTER",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    entity_id, universe_status = mapped
                    if admission_status != "READY":
                        continue
                    if raw_role != "FORMAL" or raw_state != "TRUE" or event_id is None:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_READY_EVENT_IDENTITY_INVALID",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    if universe_status == "EXCLUDED":
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "FORMAL_ADMISSION_READY_FOR_EXCLUDED_ENTITY",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    expected_subrow_keys.add((entity_id, str(event_id)))
            else:
                cursor.execute(
                    """SELECT p.status,p.expected_rows,p.verified_rows,p.completed_at
                       FROM stock.data_job_progress p
                       JOIN stock.data_jobs j ON j.job_id=p.job_id
                       WHERE p.target_session=%s
                         AND p.business_table='stock.d0_parent_scenario_detail_facts'
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                         AND p.completed_at IS NOT NULL
                         AND p.expected_rows IS NOT NULL
                         AND p.verified_rows=p.expected_rows
                       ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
                       LIMIT 1""",
                    (target_session,),
                )
                detail_progress = cursor.fetchone()
                if detail_progress is None:
                    return {
                        "status": "NOT_COMPUTED",
                        "reason_code": "D0_PARENT_DETAIL_SOURCE_PROGRESS_NOT_COMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": None,
                        "actual_rows": None,
                    }
                cursor.execute(
                    """SELECT count(*)::bigint
                       FROM stock.d0_parent_scenario_detail_facts
                       WHERE target_session=%s""",
                    (target_session,),
                )
                actual_detail_rows = int(cursor.fetchone()[0] or 0)
                expected_detail_rows = int(detail_progress[1])
                if (
                    detail_progress[0]
                    not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                    or detail_progress[3] is None
                    or int(detail_progress[2]) != expected_detail_rows
                    or actual_detail_rows != expected_detail_rows
                ):
                    return {
                        "status": "INCOMPLETE",
                        "reason_code": "D0_PARENT_DETAIL_SOURCE_KEYSET_INCOMPLETE",
                        "expected_keys": (),
                        "actual_keys": (),
                        "expected_rows": expected_detail_rows,
                        "actual_rows": actual_detail_rows,
                    }
                cursor.execute(
                    """SELECT source_symbol,parent_episode_id,peak_ordinal_key,event_id
                       FROM stock.d0_parent_scenario_detail_facts
                       WHERE target_session=%s AND scenario=%s
                       ORDER BY source_symbol,parent_episode_id,peak_ordinal_key,event_id""",
                    (target_session, scenario),
                )
                detail_rows = cursor.fetchall()
                for (
                    symbol,
                    parent_episode_id,
                    peak_ordinal_key,
                    event_id,
                ) in detail_rows:
                    symbol_text = str(symbol)
                    mapped = entity_by_symbol.get(symbol_text)
                    if mapped is None:
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "D0_PARENT_DETAIL_SYMBOL_OUTSIDE_CLOSED_ROSTER",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    entity_id, universe_status = mapped
                    if universe_status == "EXCLUDED":
                        return {
                            "status": "INCOMPLETE",
                            "reason_code": "D0_PARENT_DETAIL_FOR_EXCLUDED_ENTITY",
                            "expected_keys": (),
                            "actual_keys": (),
                            "expected_rows": None,
                            "actual_rows": None,
                        }
                    event_suffix = str(event_id) if event_id is not None else ""
                    expected_subrow_keys.add(
                        (
                            entity_id,
                            f"{parent_episode_id}:{int(peak_ordinal_key)}:{event_suffix}",
                        )
                    )

        cursor.execute(
            """SELECT s.entity_id,s.sub_event_key,e.rule_id,e.entity_type,e.entity_id
               FROM stock.formal_cohort_event_subrows s
               LEFT JOIN stock.formal_cohort_evaluations e ON e.id=s.evaluation_id
               WHERE s.target_session=%s AND s.rule_id=%s
               ORDER BY s.entity_id,s.sub_event_key""",
            (target_session, rule_id),
        )
        actual_rows = cursor.fetchall()
        if any(
            row[2] != rule_id or row[3] != "STOCK" or str(row[4]) != str(row[0])
            for row in actual_rows
        ):
            return {
                "status": "INCOMPLETE",
                "reason_code": "FORMAL_COHORT_SUBROW_EVALUATION_LINK_MISMATCH",
                "expected_keys": tuple(sorted(expected_subrow_keys)),
                "actual_keys": tuple(
                    sorted((str(row[0]), str(row[1])) for row in actual_rows)
                ),
                "expected_rows": len(expected_subrow_keys),
                "actual_rows": len(actual_rows),
            }
        actual_subrow_keys = {(str(row[0]), str(row[1])) for row in actual_rows}
        if actual_subrow_keys != expected_subrow_keys:
            return {
                "status": "INCOMPLETE",
                "reason_code": "FORMAL_COHORT_SUBROW_KEYSET_MISMATCH",
                "expected_keys": tuple(sorted(expected_subrow_keys)),
                "actual_keys": tuple(sorted(actual_subrow_keys)),
                "expected_rows": len(expected_subrow_keys),
                "actual_rows": len(actual_subrow_keys),
            }
    return {
        "status": "AVAILABLE",
        "reason_code": None,
        "expected_keys": tuple(sorted(expected_subrow_keys)),
        "actual_keys": tuple(sorted(actual_subrow_keys)),
        "expected_rows": len(expected_subrow_keys),
        "actual_rows": len(actual_subrow_keys),
    }


def read_business_table_count(
    cursor_or_conn: Any,
    *,
    business_table: str,
    target_session: date,
    research_cutoff: date | None = None,
    source_capture_id: int | None = None,
    profile_history_session_count: int | None = None,
    d1_history_session_count: int | None = None,
    producer_version: str | Sequence[str] | None = None,
    rule_ids: Sequence[str] | None = None,
    time_lane: str | None = None,
    calendar_revision: str | None = None,
    sector_snapshot_ids: Mapping[str, int] | None = None,
    followup_target_sessions: Sequence[date] | None = None,
) -> int:
    """按唯一有效业务日期与真实业务维度独立读回已提交行数。"""
    if (
        type(target_session) is not date
        or (
            research_cutoff is not None
            and (type(research_cutoff) is not date or target_session > research_cutoff)
        )
        or (
            rule_ids is not None
            and (
                not isinstance(rule_ids, Sequence)
                or isinstance(rule_ids, (str, bytes))
                or not rule_ids
                or any(
                    not isinstance(rule_id, str) or not rule_id for rule_id in rule_ids
                )
                or len(set(rule_ids)) != len(rule_ids)
            )
        )
        or (
            time_lane is not None
            and (
                business_table != "stock.formal_research_observations"
                or not isinstance(time_lane, str)
                or time_lane not in {"H", "L", "LATE"}
            )
        )
    ):
        raise DataJobPgError(
            "DATA_JOB_CUTOFF_REQUIRED", "事实读回必须绑定不超过截止日的官方会话"
        )
    effective_cutoff = (
        research_cutoff if research_cutoff is not None else target_session
    )
    snapshots = [
        sector_snapshot_ids[kind]
        for kind in ("INDUSTRY", "CONCEPT")
        if isinstance(sector_snapshot_ids, Mapping)
        and type(sector_snapshot_ids.get(kind)) is int
    ]
    producer_versions = (
        [producer_version]
        if isinstance(producer_version, str)
        else list(producer_version or ())
    )
    queries = {
        "stock.source_captures": (
            """SELECT count(*) FROM stock.source_captures
               WHERE capture_id=%s AND provider IN ('BAOSTOCK','TDX')
                 AND range_end_session<=%s""",
            lambda: (source_capture_id, effective_cutoff),
        ),
        "stock.source_capture_requests": (
            """SELECT count(*) FROM stock.source_capture_requests
               WHERE capture_id=%s AND range_start_session<=%s
                 AND range_end_session>=%s AND range_end_session<=%s
                 AND EXISTS (
                     SELECT 1 FROM stock.source_captures c
                     WHERE c.capture_id=source_capture_requests.capture_id
                       AND c.provider='BAOSTOCK'
                 )""",
            lambda: (
                source_capture_id,
                target_session,
                target_session,
                effective_cutoff,
            ),
        ),
        "stock.tdx_sector_source_snapshots": (
            "SELECT count(*) FROM stock.tdx_sector_source_snapshots WHERE snapshot_id=ANY(%s::bigint[])",
            lambda: (snapshots,),
        ),
        "stock.tdx_sector_catalog": (
            "SELECT count(*) FROM stock.tdx_sector_catalog WHERE snapshot_id=ANY(%s::bigint[])",
            lambda: (snapshots,),
        ),
        "stock.tdx_sector_members": (
            """SELECT count(*) FROM stock.tdx_sector_members m
               JOIN stock.tdx_sector_catalog c ON c.id=m.catalog_id
               WHERE c.snapshot_id=ANY(%s::bigint[])""",
            lambda: (snapshots,),
        ),
        "stock.source_raw_daily": (
            """SELECT count(*) FROM stock.source_raw_daily d
               WHERE d.session_date=%s
                 AND d.session_date<=%s
                 AND (
                     %s::bigint IS NULL
                     OR d.source_capture_id=%s
                     OR d.raw_source_capture_id=%s
                     OR d.qfq_source_capture_id=%s
                 )
                 AND EXISTS (
                     SELECT 1 FROM stock.source_captures c
                     WHERE c.capture_id IN (
                         d.source_capture_id,
                         d.raw_source_capture_id,
                         d.qfq_source_capture_id
                     )
                       AND c.provider='BAOSTOCK'
                       AND c.range_end_session<=%s
                 )""",
            lambda: (
                target_session,
                effective_cutoff,
                source_capture_id,
                source_capture_id,
                source_capture_id,
                source_capture_id,
                effective_cutoff,
            ),
        ),
        "stock.source_symbol_price_profiles": (
            """SELECT count(*) FROM stock.source_symbol_price_profiles
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d0_scenario_day_facts": (
            """SELECT count(*) FROM stock.source_d0_scenario_day_facts
               WHERE target_session=%s
                 AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN')""",
            lambda: (target_session,),
        ),
        "stock.source_pool_seed_day_facts": (
            """SELECT count(*) FROM stock.source_pool_seed_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d0_launch_day_facts": (
            """SELECT count(*) FROM stock.source_d0_launch_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d1_structure_day_facts": (
            """SELECT count(*) FROM stock.source_d1_structure_day_facts
               WHERE target_session=%s
                 AND (%s::int IS NULL OR d1_history_session_count=%s)""",
            lambda: (
                target_session,
                d1_history_session_count,
                d1_history_session_count,
            ),
        ),
        "stock.source_d1_material_anchor_day_facts": (
            """SELECT count(*) FROM stock.source_d1_material_anchor_day_facts a
               JOIN stock.source_d1_structure_day_facts d ON d.id=a.d1_structure_id
               WHERE d.target_session=%s
                 AND (%s::int IS NULL OR d.d1_history_session_count=%s)""",
            lambda: (
                target_session,
                d1_history_session_count,
                d1_history_session_count,
            ),
        ),
        "stock.source_d1_anchor_day_observations": (
            """SELECT count(*) FROM stock.source_d1_anchor_day_observations
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_research_enrollments": (
            """SELECT count(*) FROM stock.source_research_enrollments e
               JOIN stock.source_d0_launch_day_facts d ON d.id=e.d0_fact_id
               WHERE d.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_d0_formal_admission_day_facts": (
            """SELECT count(*) FROM stock.source_d0_formal_admission_day_facts
               WHERE target_session=%s
                 AND admission_contract='STOCK_A_D0_EVENT_ADMISSION_R1'
                 AND scenario IN ('LAUNCH_CONFIRM', 'RECOVERY_TURN')""",
            lambda: (target_session,),
        ),
        "stock.source_t0_early_observation_facts": (
            """SELECT count(*)
               FROM stock.source_t0_early_observation_facts o
               WHERE o.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_rule_evaluations": (
            """SELECT count(*)
               FROM stock.source_rule_evaluations r
               WHERE r.target_session=%s
                 AND (%s=false OR r.rule_id=ANY(%s::text[]))""",
            lambda: (
                target_session,
                bool(rule_ids),
                list(rule_ids or ()),
            ),
        ),
        "stock.source_price_limit_day_facts": (
            """SELECT count(*) FROM stock.source_price_limit_day_facts
               WHERE target_session=%s
                 AND contract_version=%s AND calendar_revision=%s""",
            lambda: (
                target_session,
                producer_version,
                calendar_revision,
            ),
        ),
        "stock.source_limit_up_streak_day_facts": (
            """SELECT count(*) FROM stock.source_limit_up_streak_day_facts
               WHERE target_session=%s
                 AND contract_version=%s AND calendar_revision=%s""",
            lambda: (
                target_session,
                producer_version,
                calendar_revision,
            ),
        ),
        "stock.source_baostock_stock_basic": (
            """SELECT count(*) FROM stock.source_baostock_stock_basic
               WHERE source_capture_id=%s""",
            lambda: (source_capture_id,),
        ),
        "stock.source_baostock_session_directory": (
            """SELECT count(*) FROM stock.source_baostock_session_directory
               WHERE source_capture_id=%s AND session_date=%s""",
            lambda: (source_capture_id, target_session),
        ),
        "stock.source_market_index_daily": (
            """SELECT count(*) FROM stock.source_market_index_daily
               WHERE source_capture_id=%s AND session_date<=%s""",
            lambda: (source_capture_id, target_session),
        ),
        "stock.source_cross_section_day_facts": (
            """SELECT count(*) FROM stock.source_cross_section_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_cross_section_endpoints": (
            """SELECT count(*) FROM stock.source_cross_section_endpoints
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_index_day_facts": (
            """SELECT count(*) FROM stock.source_market_index_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_environment_day_facts": (
            """SELECT count(*) FROM stock.source_market_environment_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_forward_path_facts": (
            """SELECT count(*) FROM stock.source_forward_path_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_cohort_group_stats": (
            """SELECT count(*) FROM stock.source_cohort_group_stats
               WHERE target_session=%s AND research_cutoff=%s""",
            lambda: (
                target_session,
                effective_cutoff,
            ),
        ),
        "stock.formal_focus_episode_day_facts": (
            "SELECT count(*) FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_cohort_evaluations": (
            """SELECT count(*) FROM stock.formal_cohort_evaluations
               WHERE target_session=%s AND (%s=false OR rule_id=ANY(%s::text[]))""",
            lambda: (target_session, bool(rule_ids), list(rule_ids or ())),
        ),
        "stock.formal_cohort_event_subrows": (
            """SELECT count(*) FROM stock.formal_cohort_event_subrows
               WHERE target_session=%s AND (%s=false OR rule_id=ANY(%s::text[]))""",
            lambda: (target_session, bool(rule_ids), list(rule_ids or ())),
        ),
        "stock.formal_research_observations": (
            """SELECT count(*) FROM stock.formal_research_observations
               WHERE t0_session=%s AND (%s=false OR rule_id=ANY(%s::text[]))
                 AND (%s::text IS NULL OR time_lane=%s)""",
            lambda: (
                target_session,
                bool(rule_ids),
                list(rule_ids or ()),
                time_lane,
                time_lane,
            ),
        ),
        "stock.formal_forward_benchmark_members": (
            "SELECT count(*) FROM stock.formal_forward_benchmark_members WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_forward_target_outcomes": (
            "SELECT count(*) FROM stock.formal_forward_target_outcomes WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_forward_benchmarks": (
            "SELECT count(*) FROM stock.formal_forward_benchmarks WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_m5_matched_controls": (
            "SELECT count(*) FROM stock.formal_m5_matched_controls WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.formal_m5_control_outcomes": (
            """SELECT count(*) FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session=%s""",
            lambda: (target_session,),
        ),
        "stock.formal_structure_first_events": (
            "SELECT count(*) FROM stock.formal_structure_first_events WHERE t0_session=%s",
            lambda: (target_session,),
        ),
        "stock.source_fep_baseline_facts": (
            """SELECT count(*) FROM stock.source_fep_baseline_facts
               WHERE (
                   %s=true AND (
                       (summary_scope='T0' AND target_session=ANY(%s::date[]))
                       OR (
                           summary_scope='EQUAL_DATE'
                           AND source_capture_id IS NULL
                           AND period_start_session=%s
                           AND period_end_session=%s
                       )
                   )
               ) OR (
                   %s=false AND research_cutoff=%s
               )""",
            lambda: (
                bool(followup_target_sessions),
                list(followup_target_sessions or ()),
                min(followup_target_sessions)
                if followup_target_sessions
                else target_session,
                max(followup_target_sessions)
                if followup_target_sessions
                else target_session,
                bool(followup_target_sessions),
                effective_cutoff,
            ),
        ),
        "stock.source_research_observation_segment_days": (
            """SELECT count(*) FROM stock.source_research_observation_segment_days
               WHERE t0_session=%s
                 AND observation_session<=%s
                 AND (%s=false OR rule_id=ANY(%s::text[]))""",
            lambda: (
                target_session,
                effective_cutoff,
                bool(rule_ids),
                list(rule_ids or ()),
            ),
        ),
        "stock.source_market_breadth_days": (
            """SELECT count(*) FROM stock.source_market_breadth_days
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_rps_pulse_t0_change_facts": (
            """SELECT count(*) FROM stock.source_rps_pulse_t0_change_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_breadth_change_days": (
            """SELECT count(*) FROM stock.source_market_breadth_change_days
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_breadth_symbols": (
            """SELECT count(*) FROM stock.source_market_breadth_symbols
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_formal_market_breadth_facts": (
            """SELECT count(*) FROM stock.r03_formal_market_breadth_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_participation_days": (
            """SELECT count(*) FROM stock.source_market_participation_days
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_market_participation_unknown_reasons": (
            """SELECT count(*) FROM stock.source_market_participation_unknown_reasons r
               JOIN stock.source_market_participation_days d
                 ON d.id=r.participation_day_id
               WHERE d.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_native_day_facts": (
            """SELECT count(*) FROM stock.r03_sector_native_day_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_rotation_board_day_facts": (
            """SELECT count(*) FROM stock.r03_sector_rotation_board_day_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_rotation_day_states": (
            """SELECT count(*) FROM stock.r03_sector_rotation_day_states s
               WHERE s.trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_overlap_clusters": (
            """SELECT count(*) FROM stock.r03_sector_overlap_clusters
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.r03_sector_loo_support_facts": (
            """SELECT count(*) FROM stock.r03_sector_loo_support_facts
               WHERE trade_date=%s""",
            lambda: (target_session,),
        ),
        "stock.d2_episode_day_states": (
            """SELECT count(*) FROM stock.d2_episode_day_states
               WHERE session_date=%s""",
            lambda: (target_session,),
        ),
        "stock.d2_primary_episode_day_facts": (
            """SELECT count(*) FROM stock.d2_primary_episode_day_facts
               WHERE session_date=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_risk_day_facts": (
            """SELECT count(*) FROM stock.stock_risk_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_priority_day_facts": (
            """SELECT count(*) FROM stock.stock_priority_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_radar_day_events": (
            """SELECT count(*) FROM stock.stock_radar_day_events
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.stock_near_miss_day_facts": (
            """SELECT count(*) FROM stock.stock_near_miss_day_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.d0_parent_scenario_detail_facts": (
            """SELECT count(*) FROM stock.d0_parent_scenario_detail_facts
               WHERE target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_sector_cross_period_pulse_facts": (
            """SELECT count(*) FROM stock.source_sector_cross_period_pulse_facts p
               WHERE p.target_session=%s""",
            lambda: (target_session,),
        ),
        "stock.source_sector_pulse_adjacent_transitions": (
            """SELECT count(*)
               FROM stock.source_sector_pulse_adjacent_transitions t
               JOIN stock.source_sector_cross_period_pulse_facts previous
                 ON previous.id=t.previous_pulse_id
               JOIN stock.source_sector_cross_period_pulse_facts target
                 ON target.id=t.target_pulse_id
               WHERE previous.target_session=%s AND target.target_session=%s""",
            lambda: (
                (followup_target_sessions or (target_session,))[0],
                target_session,
            ),
        ),
        "stock.source_sector_pulse_followup_facts": (
            """SELECT count(*) FROM stock.source_sector_pulse_followup_facts f
               JOIN stock.source_sector_cross_period_pulse_facts p
                 ON p.id=f.pulse_fact_id
               WHERE p.target_session=%s
                 AND (%s=false OR f.target_session=ANY(%s::date[]))""",
            lambda: (
                target_session,
                bool(followup_target_sessions),
                list(followup_target_sessions or ()),
            ),
        ),
        "stock.source_sector_pulse_cohort_group_facts": (
            """SELECT count(*) FROM stock.source_sector_pulse_cohort_group_facts g
               WHERE g.t0_session=%s AND g.research_cutoff=%s""",
            lambda: (
                target_session,
                effective_cutoff,
            ),
        ),
        "stock.source_sector_pulse_cohort_reason_facts": (
            """SELECT count(*) FROM stock.source_sector_pulse_cohort_reason_facts r
               JOIN stock.source_sector_pulse_cohort_group_facts g
                 ON g.id=r.cohort_group_fact_id
               WHERE g.t0_session=%s AND g.research_cutoff=%s""",
            lambda: (
                target_session,
                effective_cutoff,
            ),
        ),
    }
    selected = queries.get(business_table)
    if selected is None:
        raise DataJobPgError("DATA_JOB_TABLE_REJECTED", "业务表不在任务进度读回白名单")
    sql, parameters = selected
    if business_table in {
        "stock.source_captures",
        "stock.source_capture_requests",
    } and (type(source_capture_id) is not int or source_capture_id <= 0):
        raise DataJobPgError(
            "DATA_JOB_READBACK_KEY_REQUIRED", "读回事实缺少真实来源捕获数字键"
        )
    if (
        business_table == "stock.source_raw_daily"
        and source_capture_id is not None
        and (type(source_capture_id) is not int or source_capture_id <= 0)
    ):
        raise DataJobPgError(
            "DATA_JOB_READBACK_KEY_REQUIRED", "读回事实来源捕获数字键非法"
        )
    if business_table in {
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    } and (not isinstance(sector_snapshot_ids, Mapping) or not snapshots):
        raise DataJobPgError(
            "DATA_JOB_READBACK_KEY_REQUIRED", "板块读回缺少行业/GN快照键"
        )
    if isinstance(cursor_or_conn, Mapping):
        with source_raw._transaction(
            cursor_or_conn, write=False, statement_timeout_ms=45000
        ) as (
            _connection,
            cursor,
            _scope,
        ):
            cursor.execute(sql, parameters())
            return int(cursor.fetchone()[0])
    if hasattr(cursor_or_conn, "execute"):
        cursor_or_conn.execute(sql, parameters())
        return int(cursor_or_conn.fetchone()[0])
    with cursor_or_conn.cursor() as cursor:
        cursor.execute(sql, parameters())
        return int(cursor.fetchone()[0])


def read_cohort_stats_complete(
    config: Mapping[str, Any],
    *,
    target_session: date,
    research_cutoff: date,
    expected_rules: Sequence[str] | None = None,
) -> bool:
    """核对指定目标日与截止日下全部选定规则与5个期限的Cohort统计是否均已完整落库。"""
    from stock_a.application.source_cohort_stats import _COHORT_RULE_IDS

    rules = tuple(expected_rules) if expected_rules is not None else _COHORT_RULE_IDS
    expected_rows = len(rules) * 5 * 6
    with source_raw._transaction(config, write=False, statement_timeout_ms=10000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres.completeness_ledger import (
            read_module_session_completeness_in_cursor,
        )

        records = read_module_session_completeness_in_cursor(
            cursor,
            module_code="COHORT_STATS",
            sessions=(target_session,),
        )
        default_rec = records.get(("DEFAULT", target_session))
        default_blocked = (
            default_rec is not None and default_rec["completeness_status"] != "COMPLETE"
        )
        for rule in rules:
            rule_rec = records.get((rule, target_session))
            if rule_rec is not None:
                if rule_rec["completeness_status"] != "COMPLETE":
                    return False
            elif default_blocked:
                return False
        cursor.execute(
            """SELECT count(*), count(DISTINCT rule_id)
               FROM stock.source_cohort_group_stats
               WHERE target_session=%s AND research_cutoff=%s
                 AND rule_id=ANY(%s)""",
            (target_session, research_cutoff, list(rules)),
        )
        row = cursor.fetchone()
        actual_rows = int(row[0] or 0)
        actual_rules = int(row[1] or 0)
    return actual_rows == expected_rows and actual_rules == len(rules)


def read_forward_path_due_complete(
    config: Mapping[str, Any],
    *,
    target_session: date,
    due_horizons: Sequence[int],
    research_cutoff: date | None = None,
) -> bool:
    """核对单日 T0 全部已到期期限在 Forward 中是否完整落库（公开单日兼容入口）。"""
    ordered_h = tuple(sorted({int(h) for h in due_horizons if int(h) > 0}))
    if not ordered_h:
        return True
    eff_cutoff = research_cutoff
    if eff_cutoff is None:
        from stock_a.research.entry_context.sessions import _load_calendar

        _, _, _, cal = _load_calendar(date(target_session.year + 1, 12, 31))
        pos = cal.index(target_session)
        eff_cutoff = cal[pos + max(ordered_h)]
    batch = read_forward_path_due_complete_batch(
        config,
        due_horizons_by_session={target_session: ordered_h},
        research_cutoff=eff_cutoff,
    )
    return bool(batch.get(target_session, False))


def read_sector_followup_due_complete(
    config: Mapping[str, Any],
    *,
    t0_session: date,
    due_target_sessions: Sequence[date],
    research_cutoff: date | None = None,
) -> bool:
    """核对单日 T0 板块脉冲在全部已到期跟踪目标日是否完整落库（公开单日兼容入口）。"""
    ordered_due = tuple(sorted(set(due_target_sessions)))
    if not ordered_due:
        return True
    eff_cutoff = research_cutoff or max(ordered_due)
    batch = read_sector_followup_due_complete_batch(
        config,
        due_targets_by_t0={t0_session: ordered_due},
        research_cutoff=eff_cutoff,
    )
    return bool(batch.get(t0_session, False))


def read_forward_path_due_complete_batch(
    config: Mapping[str, Any],
    *,
    due_horizons_by_session: Mapping[date, Sequence[int]],
    research_cutoff: date,
) -> dict[date, bool]:
    """用正式会话端点与已核验水位判断日更是否需要生产Forward；未校准存量保原严格核验。"""
    from stock_a.research.entry_context.sessions import _load_calendar
    from stock_a.storage.postgres import completeness_ledger

    result: dict[date, bool] = {}
    need_check: dict[date, tuple[int, ...]] = {}
    for sess, horizons in due_horizons_by_session.items():
        ordered_h = tuple(sorted({int(h) for h in horizons if int(h) > 0}))
        if not ordered_h:
            result[sess] = True
        else:
            need_check[sess] = ordered_h
    if not need_check:
        return result

    _, _, revision, calendar = _load_calendar(research_cutoff)
    positions = {day: i for i, day in enumerate(calendar)}
    records = completeness_ledger.read_module_session_completeness(
        config,
        module_code="FORWARD_PATH",
        sessions=sorted(need_check),
        scope_key="DEFAULT",
    )
    remaining_check: dict[date, tuple[int, ...]] = {}
    for day, ordered_h in need_check.items():
        pos = positions.get(day)
        if pos is None or any(pos + h >= len(calendar) for h in ordered_h):
            result[day] = False
            continue
        required_max = max(calendar[pos + h] for h in ordered_h)
        rec = records.get(("DEFAULT", day))
        if rec is not None:
            verified = rec.get("due_cutoff_session")
            input_cutoff = rec.get("verified_research_cutoff")
            result[day] = bool(
                rec.get("completeness_status") == "COMPLETE"
                and rec.get("calendar_revision") == revision
                and type(verified) is date
                and type(input_cutoff) is date
                and required_max <= verified <= input_cutoff <= research_cutoff
            )
            continue
        remaining_check[day] = ordered_h

    if not remaining_check:
        return result

    sessions_list = sorted(remaining_check)
    all_horizons = sorted({h for hs in remaining_check.values() for h in hs})
    min_session, max_session = sessions_list[0], sessions_list[-1]
    with source_raw._transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """WITH qfq_universe AS MATERIALIZED (
                   SELECT raw.session_date, raw.source_symbol
                   FROM stock.source_raw_daily raw
                   WHERE raw.session_date >= %s
                     AND raw.session_date <= %s
                     AND raw.session_date = ANY(%s::date[])
                     AND raw.qfq_source_capture_id IS NOT NULL
                     AND raw.board IN ('MAIN_BOARD', 'GEM', 'STAR_BOARD')
               ),
               qfq_cnt AS (
                   SELECT session_date, count(*)::bigint AS expected_cnt
                   FROM qfq_universe
                   GROUP BY session_date
               ),
               fp_agg AS (
                   SELECT f.target_session,
                          f.horizon,
                          count(*)::bigint AS total_cnt,
                          count(*) FILTER (
                              WHERE q.source_symbol IS NOT NULL
                          )::bigint AS matched_cnt
                   FROM stock.source_forward_path_facts f
                   LEFT JOIN qfq_universe q
                     ON q.session_date = f.target_session
                    AND q.source_symbol = f.source_symbol
                   WHERE f.target_session >= %s
                     AND f.target_session <= %s
                     AND f.target_session = ANY(%s::date[])
                     AND f.horizon = ANY(%s::smallint[])
                     AND f.price_coordinate = 'FORWARD_ADJUSTED'
                     AND f.scope = 'NON_PIT_EXPLORATORY'
                   GROUP BY f.target_session, f.horizon
               )
               SELECT qc.session_date,
                      qc.expected_cnt,
                      fa.horizon,
                      COALESCE(fa.total_cnt, 0)::bigint,
                      COALESCE(fa.matched_cnt, 0)::bigint
               FROM qfq_cnt qc
               LEFT JOIN fp_agg fa
                 ON fa.target_session = qc.session_date""",
            (
                min_session,
                max_session,
                sessions_list,
                min_session,
                max_session,
                sessions_list,
                all_horizons,
            ),
        )
        expected_by_sess: dict[date, int] = {}
        fp_stats: dict[tuple[date, int], tuple[int, int]] = {}
        for sess_d, exp_c, h_val, tot_c, match_c in cursor.fetchall():
            expected_by_sess[sess_d] = int(exp_c or 0)
            if h_val is not None:
                fp_stats[(sess_d, int(h_val))] = (int(tot_c or 0), int(match_c or 0))
    for sess, ordered_h in remaining_check.items():
        exp_cnt = expected_by_sess.get(sess, 0)
        result[sess] = exp_cnt > 0 and all(
            fp_stats.get((sess, h), (0, 0)) == (exp_cnt, exp_cnt) for h in ordered_h
        )
    return result


def read_sector_followup_due_complete_batch(
    config: Mapping[str, Any],
    *,
    due_targets_by_t0: Mapping[date, Sequence[date]],
    research_cutoff: date,
) -> dict[date, bool]:
    """使用真实端点读取已核验板块跟踪水位；未校准存量保原严格核验。"""
    from stock_a.application.source_d0_raw import _official_calendar
    from stock_a.storage.postgres import completeness_ledger

    result: dict[date, bool] = {}
    need_check: dict[date, tuple[date, ...]] = {}
    for t0_sess, due_targets in due_targets_by_t0.items():
        ordered_due = tuple(sorted(set(due_targets)))
        if not ordered_due:
            result[t0_sess] = True
        else:
            need_check[t0_sess] = ordered_due
    if not need_check:
        return result

    calendar = _official_calendar(research_cutoff)
    revision = calendar["calendar_revision"]
    records = completeness_ledger.read_module_session_completeness(
        config,
        module_code="SECTOR_FOLLOWUP",
        sessions=sorted(need_check),
        scope_key="DEFAULT",
    )
    remaining_sf: dict[date, tuple[date, ...]] = {}
    for t0_sess, ordered_due in need_check.items():
        rec = records.get(("DEFAULT", t0_sess))
        if rec is not None:
            verified = rec.get("due_cutoff_session")
            input_cutoff = rec.get("verified_research_cutoff")
            result[t0_sess] = bool(
                rec.get("completeness_status") == "COMPLETE"
                and rec.get("calendar_revision") == revision
                and type(verified) is date
                and type(input_cutoff) is date
                and max(ordered_due) <= verified <= input_cutoff <= research_cutoff
            )
            continue
        remaining_sf[t0_sess] = ordered_due

    if not remaining_sf:
        return result

    t0_list = sorted(remaining_sf)
    all_due_targets = sorted({d for due_seq in remaining_sf.values() for d in due_seq})
    with source_raw._transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session)
                      p.target_session, p.expected_rows, p.verified_rows
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.stage_code='SECTOR_PULSE'
                 AND p.target_session=ANY(%s::date[])
                 AND p.business_table='stock.source_sector_cross_period_pulse_facts'
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
                 AND p.completed_at IS NOT NULL
               ORDER BY p.target_session,
                        COALESCE(p.updated_at, j.updated_at) DESC,
                        p.job_id DESC""",
            (t0_list,),
        )
        pulse_progress_by_t0 = {row[0]: (row[1], row[2]) for row in cursor.fetchall()}
        cursor.execute(
            """SELECT target_session, count(*)
               FROM stock.source_sector_cross_period_pulse_facts
               WHERE target_session=ANY(%s::date[])
               GROUP BY target_session""",
            (t0_list,),
        )
        pulse_cnt_by_t0 = {row[0]: int(row[1] or 0) for row in cursor.fetchall()}
        active_t0_list = [t0 for t0 in t0_list if pulse_cnt_by_t0.get(t0, 0) > 0]
        followup_counts: dict[tuple[date, date], int] = {}
        if active_t0_list and all_due_targets:
            cursor.execute(
                """SELECT p.target_session, f.target_session,
                          count(DISTINCT f.pulse_fact_id)
                   FROM stock.source_sector_pulse_followup_facts f
                   JOIN stock.source_sector_cross_period_pulse_facts p
                     ON p.id=f.pulse_fact_id
                   WHERE p.target_session=ANY(%s::date[])
                     AND f.target_session=ANY(%s::date[])
                   GROUP BY p.target_session, f.target_session""",
                (active_t0_list, all_due_targets),
            )
            followup_counts = {
                (row[0], row[1]): int(row[2] or 0) for row in cursor.fetchall()
            }
    for t0_sess, ordered_due in remaining_sf.items():
        pulse_progress = pulse_progress_by_t0.get(t0_sess)
        pulse_cnt = pulse_cnt_by_t0.get(t0_sess, 0)
        if pulse_cnt <= 0:
            if pulse_progress is None:
                result[t0_sess] = False
            else:
                exp_rows, ver_rows = pulse_progress
                result[t0_sess] = exp_rows == 0 and ver_rows == 0
            continue
        if (
            pulse_progress is not None
            and pulse_progress[0] is not None
            and int(pulse_progress[0]) > pulse_cnt
        ):
            result[t0_sess] = False
            continue
        result[t0_sess] = all(
            followup_counts.get((t0_sess, day), 0) == pulse_cnt for day in ordered_due
        )
    return result
