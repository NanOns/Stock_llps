"""正式研究到期工作范围入口与增量锁定核验（M02）。

从 storage/postgres/data_jobs.py 按真实职责迁出，保持唯一实现与原锁/事务边界。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

from . import source_raw
from .data_job_completion import DataJobPgError
from .data_job_formal_completion import (
    _fast_fraction_from_scalar,
    _fast_fraction_pair,
    _formal_t0_forward_member_inputs_in_cursor,
    _m5_control_candidate_oracle_complete,
    _populate_formal_t0_m5_candidates_in_cursor,
    read_formal_focus_expected_keys_in_cursor,
)
from .data_job_formal_scope_full import _read_formal_maturation_work_scope_locked


def read_formal_maturation_work_scope(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    official_sessions: Sequence[date],
    target_sessions: Sequence[date] | None = None,
    include_all_prior_t0: bool = True,
    lightweight_plan: bool = False,
    calendar_revision: str | None = None,
) -> dict[str, Any]:
    """从T0观察、冻结篮子及后继结果键判定成熟补缺与合法空总体。"""
    from fractions import Fraction

    if (
        type(cutoff) is not date
        or not isinstance(official_sessions, Sequence)
        or isinstance(official_sessions, (str, bytes))
        or tuple(sorted(set(official_sessions))) != tuple(official_sessions)
        or any(type(day) is not date or day > cutoff for day in official_sessions)
        or target_sessions is not None
        and (
            not isinstance(target_sessions, Sequence)
            or isinstance(target_sessions, (str, bytes))
            or any(type(day) is not date or day > cutoff for day in target_sessions)
        )
    ):
        raise DataJobPgError(
            "FORMAL_MATURITY_SCOPE_INVALID",
            "正式后继补缺范围必须绑定截止内有序官方会话",
        )
    from stock_a.domain.formal_forward_benchmarks import (
        frozen_benchmark_members_have_complete_p0,
        is_forward_output_complete,
        is_permanent_unknown_forward_reasons,
        is_valid_frozen_benchmark_members,
        is_valid_frozen_m5_controls,
    )

    horizons = (1, 3, 5, 10, 20)
    variants = ("ITT", "CLEAN_SENSITIVITY")

    def _forward_output_is_complete(
        quality: str,
        reasons: Sequence[str] | None,
        *,
        benchmark_kind: str | None = None,
    ) -> bool:
        return is_forward_output_complete(
            quality, reasons, benchmark_kind=benchmark_kind
        )

    mature_kinds = {
        "ENTRY",
        "DAILY_LANDMARK",
        "REENTRY",
        "FIRST_OBSERVED_LEFT_CENSORED",
    }
    session_index = {day: index for index, day in enumerate(official_sessions)}

    def _expected_endpoints(t0: date) -> dict[int, date | None]:
        index = session_index.get(t0)
        if index is None:
            return {horizon: None for horizon in horizons}
        return {
            horizon: official_sessions[index + horizon]
            if index + horizon < len(official_sessions)
            else None
            for horizon in horizons
        }

    if lightweight_plan:
        return _read_formal_maturation_work_scope_incremental_locked(
            config,
            cutoff=cutoff,
            official_sessions=official_sessions,
            target_sessions=target_sessions,
            include_all_prior_t0=include_all_prior_t0,
            horizons=horizons,
            mature_kinds=mature_kinds,
            session_index=session_index,
            _expected_endpoints=_expected_endpoints,
            calendar_revision=calendar_revision,
        )
    return _read_formal_maturation_work_scope_locked(
        config,
        cutoff=cutoff,
        official_sessions=official_sessions,
        target_sessions=target_sessions,
        include_all_prior_t0=include_all_prior_t0,
        horizons=horizons,
        variants=variants,
        mature_kinds=mature_kinds,
        session_index=session_index,
        _expected_endpoints=_expected_endpoints,
        _forward_output_is_complete=_forward_output_is_complete,
        is_permanent_unknown_forward_reasons=is_permanent_unknown_forward_reasons,
        frozen_benchmark_members_have_complete_p0=frozen_benchmark_members_have_complete_p0,
        is_valid_frozen_benchmark_members=is_valid_frozen_benchmark_members,
        is_valid_frozen_m5_controls=is_valid_frozen_m5_controls,
        Fraction=Fraction,
    )


def _read_formal_maturation_work_scope_incremental_locked(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    official_sessions: Sequence[date],
    target_sessions: Sequence[date] | None,
    include_all_prior_t0: bool,
    horizons: tuple[int, ...],
    mature_kinds: set[str],
    session_index: Mapping[date, int],
    _expected_endpoints: Any,
    calendar_revision: str | None = None,
) -> dict[str, Any]:
    """普通计划阶段的增量成熟检查：复用现役完成进度、官方日历新到期端点与聚合行数，
    跳过已完整闭合且上游未变历史T0的全量明细读回与M5/冻结成员重建。"""
    from stock_a.storage.postgres.formal_cohort import (
        ALL_FORMAL_COHORT_RULES,
        _FORMAL_COHORT_PROGRESS_TABLES,
    )

    bm_tables = (
        "stock.formal_forward_benchmark_members",
        "stock.formal_forward_target_outcomes",
        "stock.formal_forward_benchmarks",
        "stock.formal_m5_matched_controls",
        "stock.formal_m5_control_outcomes",
    )
    se_table = "stock.formal_structure_first_events"
    complete_states = {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}

    with source_raw._transaction(config, write=False, statement_timeout_ms=30000) as (
        _connection,
        cursor,
        _identity,
    ):
        scoped_targets = (
            tuple(sorted({day for day in target_sessions if day <= cutoff}))
            if target_sessions
            else ()
        )
        mature_kinds_list = sorted(mature_kinds)
        if not include_all_prior_t0 and scoped_targets:
            cursor.execute(
                """SELECT t0_session,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]))::bigint,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]) AND entity_type='STOCK')::bigint
                   FROM stock.formal_research_observations
                   WHERE t0_session=ANY(%s::date[])
                   GROUP BY t0_session""",
                (mature_kinds_list, mature_kinds_list, list(scoped_targets)),
            )
        else:
            cursor.execute(
                """SELECT t0_session,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]))::bigint,
                          count(*) FILTER (WHERE enrollment_kind=ANY(%s::text[]) AND entity_type='STOCK')::bigint
                   FROM stock.formal_research_observations
                   WHERE t0_session<=%s
                   GROUP BY t0_session""",
                (mature_kinds_list, mature_kinds_list, cutoff),
            )
        obs_counts_by_t0: dict[date, tuple[int, int]] = {}
        for t0_d, m_cnt, s_cnt in cursor.fetchall():
            if isinstance(t0_d, date):
                obs_counts_by_t0[t0_d] = (int(m_cnt or 0), int(s_cnt or 0))

        if not include_all_prior_t0 and scoped_targets:
            selected_t0_sessions = set(scoped_targets)
        else:
            selected_t0_sessions = set(obs_counts_by_t0) | set(scoped_targets)
            selected_t0_sessions = {d for d in selected_t0_sessions if d <= cutoff}
        if not selected_t0_sessions:
            empty_res = {
                "status": "AVAILABLE",
                "formal_benchmark_m5_work_sessions": (),
                "formal_structure_events_work_sessions": (),
                "by_session": {},
                "database_write_attempted": False,
            }
            return empty_res

        t0_list = sorted(selected_t0_sessions)
        # 1. 单次聚合读取 Cohort、Benchmark/M5、Structure Events 最新进度
        all_prog_tables = [
            *_FORMAL_COHORT_PROGRESS_TABLES,
            *bm_tables,
            se_table,
        ]
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session, p.stage_code, p.business_table)
                      p.target_session, p.stage_code, p.business_table,
                      p.status, p.expected_rows, p.verified_rows,
                      p.completed_at, p.calendar_revision,
                      COALESCE(p.updated_at, j.updated_at) AS eff_updated_at,
                      j.research_cutoff
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=ANY(%s::date[])
                 AND p.business_table=ANY(%s::text[])
                 AND (
                     p.stage_code LIKE 'FORMAL_COHORT:%%'
                     OR p.stage_code IN ('FORMAL_BENCHMARK_M5', 'FORMAL_STRUCTURE_EVENTS')
                 )
                 AND NOT (
                     p.status IN ('NOT_STARTED', 'NO_CHANGE')
                     AND p.completed_at IS NULL
                     AND p.expected_rows IS NULL
                 )
               ORDER BY p.target_session, p.stage_code, p.business_table,
                        COALESCE(p.updated_at, j.updated_at) DESC, p.job_id DESC""",
            (t0_list, all_prog_tables),
        )
        cohort_prog_by_t0: dict[date, dict[tuple[str, str], tuple[Any, ...]]] = {}
        bm_prog_by_t0: dict[date, dict[str, tuple[Any, ...]]] = {}
        se_prog_by_t0: dict[date, tuple[Any, ...]] = {}
        all_cohort_rules_set = set(ALL_FORMAL_COHORT_RULES)
        for (
            p_t0,
            p_stage,
            p_tbl,
            p_status,
            p_exp,
            p_ver,
            p_comp,
            p_crev,
            p_upd,
            p_jcut,
        ) in cursor.fetchall():
            stage_s = str(p_stage or "")
            tbl_s = str(p_tbl or "")
            rec = (p_status, p_exp, p_ver, p_comp, p_crev, p_upd, p_jcut)
            if stage_s.startswith("FORMAL_COHORT:"):
                sel_rule = stage_s.removeprefix("FORMAL_COHORT:")
                if sel_rule in all_cohort_rules_set:
                    cohort_prog_by_t0.setdefault(p_t0, {})[(sel_rule, tbl_s)] = rec
            elif stage_s == "FORMAL_BENCHMARK_M5" and tbl_s in bm_tables:
                bm_prog_by_t0.setdefault(p_t0, {})[tbl_s] = rec
            elif stage_s == "FORMAL_STRUCTURE_EVENTS" and tbl_s == se_table:
                se_prog_by_t0[p_t0] = rec

        # 2. 仅对进度已呈完成态的候选 T0 核对轻量聚合行数与已到期 NOT_DUE 残留，
        #    进度已明确为 NOT_COMPUTED / INCOMPLETE / FAILED / NOT_STARTED 的 T0 无需额外扫描。
        expected_cohort_keys = {
            (r, t)
            for r in ALL_FORMAL_COHORT_RULES
            for t in _FORMAL_COHORT_PROGRESS_TABLES
        }
        cohort_ok_by_t0: dict[date, tuple[bool, str | None, Any]] = {}
        for day_c in t0_list:
            cmap = cohort_prog_by_t0.get(day_c)
            if not cmap:
                cohort_ok_by_t0[day_c] = (False, "FORMAL_COHORT_NOT_COMPUTED", None)
                continue
            if set(cmap) != expected_cohort_keys:
                cohort_ok_by_t0[day_c] = (False, "FORMAL_COHORT_PROGRESS_MISSING", None)
                continue
            ok_c = True
            max_c_upd = None
            for rec in cmap.values():
                st_r, exp_r, ver_r, comp_r, _crev_r, upd_r, _jc_r = rec
                if (
                    st_r not in complete_states
                    or exp_r is None
                    or ver_r is None
                    or comp_r is None
                    or int(exp_r) != int(ver_r)
                ):
                    ok_c = False
                    break
                if upd_r is not None and (max_c_upd is None or upd_r > max_c_upd):
                    max_c_upd = upd_r
            cohort_ok_by_t0[day_c] = (
                (True, None, max_c_upd)
                if ok_c
                else (False, "FORMAL_COHORT_PROGRESS_NOT_COMPLETE", max_c_upd)
            )

        # 筛选可能已闭合（进度均完整且非空/空且需核对表行数）的 T0 集合
        bm_candidate_days: list[date] = []
        se_candidate_days: list[date] = []
        for day_c in t0_list:
            c_ok, _c_reason, c_upd = cohort_ok_by_t0[day_c]
            m_cnt, _s_cnt = obs_counts_by_t0.get(day_c, (0, 0))
            if c_ok:
                bmap = bm_prog_by_t0.get(day_c, {})
                if m_cnt == 0 or (
                    set(bmap) == set(bm_tables)
                    and all(
                        rec[0] in complete_states
                        and rec[1] is not None
                        and rec[2] is not None
                        and rec[3] is not None
                        and int(rec[1]) == int(rec[2])
                        for rec in bmap.values()
                    )
                ):
                    bm_candidate_days.append(day_c)
                se_rec = se_prog_by_t0.get(day_c)
                if se_rec is not None and (
                    se_rec[0] in complete_states
                    and se_rec[1] is not None
                    and se_rec[2] is not None
                    and se_rec[3] is not None
                    and int(se_rec[1]) == int(se_rec[2])
                ):
                    se_candidate_days.append(day_c)

        # 3. 轻量 SQL 按 (t0_session, horizon) 聚合键集、官方端点与 is_forward_output_complete 完成语义，
        #    仅扫描候选闭合 T0；对无法在聚合中证明的 honest-unknown 特殊 T0 局部回退严格复核。
        from stock_a.domain.formal_forward_benchmarks import (
            INCOMPLETE_FORWARD_OUTPUT_REASONS,
            PERMANENT_UNKNOWN_REASONS_BY_BENCHMARK_KIND,
            _PERMANENT_UNKNOWN_REASONS_ALL,
            frozen_benchmark_members_have_complete_p0,
            is_forward_output_complete,
            is_permanent_unknown_forward_reasons,
            is_valid_frozen_benchmark_members,
            is_valid_frozen_m5_controls,
        )

        incomplete_reasons_list = sorted(INCOMPLETE_FORWARD_OUTPUT_REASONS)
        perm_unknown_all_list = sorted(_PERMANENT_UNKNOWN_REASONS_ALL)
        perm_unknown_support_list = sorted(
            PERMANENT_UNKNOWN_REASONS_BY_BENCHMARK_KIND["SUPPORT_CONCEPT"]
        )
        perm_unknown_primary_list = sorted(
            PERMANENT_UNKNOWN_REASONS_BY_BENCHMARK_KIND["PRIMARY_INDUSTRY"]
        )
        perm_unknown_self_list = sorted(
            PERMANENT_UNKNOWN_REASONS_BY_BENCHMARK_KIND["SELF_BASKET"]
        )
        perm_unknown_market_list = sorted(
            PERMANENT_UNKNOWN_REASONS_BY_BENCHMARK_KIND["MARKET"]
        )
        horizons_list = list(horizons)

        bm_member_cnt: dict[date, int] = {}
        bm_valid_member_scopes: dict[tuple[date, str, str], tuple[int, bool]] = {}
        bm_all_member_scopes_by_t0: dict[date, set[tuple[str, str]]] = {}
        bm_invalid_member_scopes_by_t0: dict[date, set[tuple[str, str]]] = {}
        bm_bench_ref_conflict_t0: set[date] = set()
        bm_bench_mcnt_conflict_t0: set[date] = set()
        bm_bench_market_cov_bad_t0: set[date] = set()
        bm_bench_scopes_by_t0: dict[
            date, list[tuple[str, str, int, int, bool, bool, bool]]
        ] = {}
        bm_ctrl_cnt: dict[date, int] = {}
        bm_ctrl_stats: dict[date, tuple[int, int, int, int]] = {}
        bm_target_by_h: dict[tuple[date, int], tuple[int, int, int, int, int]] = {}
        bm_target_total: dict[date, int] = {}
        bm_bench_by_h: dict[tuple[date, int], tuple[int, int, int, int, int, int]] = {}
        bm_bench_total: dict[date, int] = {}
        bm_m5_out_by_h: dict[tuple[date, int], tuple[int, int, int, int, int]] = {}
        bm_m5_out_total: dict[date, int] = {}

        if bm_candidate_days:
            from fractions import Fraction as _BmFraction

            ep_t0_arr: list[date] = []
            ep_h_arr: list[int] = []
            ep_d_arr: list[date | None] = []
            ep_due_arr: list[bool] = []
            for d_cand in bm_candidate_days:
                cand_eps = _expected_endpoints(d_cand)
                for h_v in horizons:
                    ep_v = cand_eps.get(h_v)
                    ep_t0_arr.append(d_cand)
                    ep_h_arr.append(int(h_v))
                    ep_d_arr.append(ep_v)
                    ep_due_arr.append(ep_v is not None and ep_v <= cutoff)

            # 3.1 核验已存冻结基准篮子成员唯一性、权重、市场门槛及非停牌成员 P0 质量
            cursor.execute(
                """WITH susp AS MATERIALIZED (
                       SELECT session_date, source_symbol
                       FROM stock.source_baostock_session_directory
                       WHERE session_date=ANY(%s::date[])
                         AND trade_status='SUSPENDED'
                   ),
                   m_rows AS (
                       SELECT m.t0_session,
                              m.benchmark_kind,
                              m.benchmark_ref_id,
                              m.member_entity_id,
                              m.weight_numerator,
                              m.weight_denominator,
                              m.t0_p0_quality,
                              (s.source_symbol IS NOT NULL) AS is_suspended,
                              count(*) OVER (
                                  PARTITION BY m.t0_session, m.benchmark_kind, m.benchmark_ref_id
                              )::bigint AS scope_cnt
                       FROM stock.formal_forward_benchmark_members m
                       LEFT JOIN susp s
                         ON s.session_date=m.t0_session
                        AND s.source_symbol=m.source_symbol
                       WHERE m.t0_session=ANY(%s::date[])
                   )
                   SELECT t0_session,
                          benchmark_kind,
                          benchmark_ref_id,
                          count(*)::bigint AS member_cnt,
                          count(DISTINCT member_entity_id) FILTER (
                              WHERE member_entity_id IS NOT NULL AND member_entity_id <> ''
                          )::bigint AS distinct_eid_cnt,
                          count(*) FILTER (
                              WHERE weight_numerator IS NULL
                                 OR weight_denominator IS NULL
                                 OR weight_numerator <= 0
                                 OR weight_denominator <= 0
                          )::bigint AS bad_weight_cnt,
                          bool_and(
                              weight_numerator IS NOT NULL
                              AND weight_denominator IS NOT NULL
                              AND weight_numerator > 0
                              AND weight_denominator > 0
                              AND weight_numerator * scope_cnt = weight_denominator
                          ) AS all_equal_weight,
                          count(*) FILTER (WHERE NOT is_suspended)::bigint AS active_cnt,
                          count(*) FILTER (
                              WHERE NOT is_suspended
                                AND COALESCE(t0_p0_quality, '') <> 'OBSERVED'
                          )::bigint AS active_p0_bad_cnt
                   FROM m_rows
                   GROUP BY t0_session, benchmark_kind, benchmark_ref_id""",
                (bm_candidate_days, bm_candidate_days),
            )
            non_equal_member_scopes: list[tuple[date, str, str, int, bool]] = []
            for (
                t0_d,
                b_kind,
                b_ref,
                m_cnt,
                dist_eid,
                bad_w,
                all_eq_w,
                act_cnt,
                act_p0_bad,
            ) in cursor.fetchall():
                m_cnt_i = int(m_cnt or 0)
                k_str = str(b_kind)
                r_str = str(b_ref)
                bm_member_cnt[t0_d] = bm_member_cnt.get(t0_d, 0) + m_cnt_i
                bm_all_member_scopes_by_t0.setdefault(t0_d, set()).add((k_str, r_str))
                p0_ok = int(act_cnt or 0) > 0 and int(act_p0_bad or 0) == 0
                if (
                    m_cnt_i <= 0
                    or int(dist_eid or 0) != m_cnt_i
                    or int(bad_w or 0) > 0
                    or (k_str == "MARKET" and m_cnt_i < 2)
                    or (
                        k_str in {"MARKET", "PRIMARY_INDUSTRY", "SUPPORT_CONCEPT"}
                        and not bool(all_eq_w)
                    )
                ):
                    bm_invalid_member_scopes_by_t0.setdefault(t0_d, set()).add(
                        (k_str, r_str)
                    )
                elif bool(all_eq_w):
                    bm_valid_member_scopes[(t0_d, k_str, r_str)] = (m_cnt_i, p0_ok)
                else:
                    non_equal_member_scopes.append((t0_d, k_str, r_str, m_cnt_i, p0_ok))

            # 极少数非等权 SELF_BASKET 冻结篮子复用现役 is_valid_frozen_benchmark_members 精确核验权重和
            if non_equal_member_scopes:
                ne_days = sorted({x[0] for x in non_equal_member_scopes})
                ne_keys = {(x[0], x[1], x[2]) for x in non_equal_member_scopes}
                cursor.execute(
                    """SELECT t0_session, benchmark_kind, benchmark_ref_id,
                              member_entity_id, weight_numerator, weight_denominator
                       FROM stock.formal_forward_benchmark_members
                       WHERE t0_session=ANY(%s::date[])
                         AND benchmark_kind='SELF_BASKET'""",
                    (ne_days,),
                )
                ne_rows_by_key: dict[
                    tuple[date, str, str],
                    tuple[list[str | None], list[_BmFraction | None]],
                ] = {}
                for t0_d, b_kind, b_ref, m_eid, w_num, w_den in cursor.fetchall():
                    k3 = (t0_d, str(b_kind), str(b_ref))
                    if k3 not in ne_keys:
                        continue
                    eids, wts = ne_rows_by_key.setdefault(k3, ([], []))
                    eids.append(str(m_eid) if m_eid is not None else None)
                    try:
                        w_val = (
                            _BmFraction(int(w_num), int(w_den))
                            if w_num is not None
                            and w_den is not None
                            and int(w_den) > 0
                            else None
                        )
                    except (TypeError, ValueError, ZeroDivisionError):
                        w_val = None
                    wts.append(w_val)
                for t0_d, k_str, r_str, m_cnt_i, p0_ok in non_equal_member_scopes:
                    eids, wts = ne_rows_by_key.get((t0_d, k_str, r_str), ([], []))
                    if is_valid_frozen_benchmark_members(
                        k_str, entity_ids=eids, weights=wts
                    ):
                        bm_valid_member_scopes[(t0_d, k_str, r_str)] = (m_cnt_i, p0_ok)
                    else:
                        bm_invalid_member_scopes_by_t0.setdefault(t0_d, set()).add(
                            (k_str, r_str)
                        )

            # 3.2 核验已存 M5 控制组 rank、身份、k、精确等权及 MATCHED 行 P0 证据
            cursor.execute(
                """WITH obs_ctrl AS (
                       SELECT c.t0_session,
                              c.observation_id,
                              (ob.id IS NOT NULL) AS valid_obs,
                              count(*)::bigint AS row_cnt,
                              count(DISTINCT c.match_status)::int AS status_cnt,
                              min(c.match_status) AS status_val,
                              count(DISTINCT c.match_k)::int AS k_cnt,
                              min(c.match_k)::int AS k_val,
                              min(c.control_rank)::int AS min_rank,
                              max(c.control_rank)::int AS max_rank,
                              count(DISTINCT c.control_rank)::int AS distinct_rank_cnt,
                              count(DISTINCT c.control_entity_id) FILTER (
                                  WHERE c.control_entity_id IS NOT NULL
                                    AND c.control_entity_id <> ''
                              )::int AS distinct_eid_cnt,
                              count(DISTINCT c.control_symbol) FILTER (
                                  WHERE c.control_symbol IS NOT NULL
                                    AND c.control_symbol <> ''
                              )::int AS distinct_sym_cnt,
                              count(*) FILTER (
                                  WHERE c.weight_num IS NULL
                                     OR c.weight_den IS NULL
                                     OR c.weight_num <= 0
                                     OR c.weight_den <= 0
                                     OR c.weight_num * c.match_k <> c.weight_den
                              )::int AS bad_weight_cnt,
                              count(*) FILTER (
                                  WHERE c.match_status = 'MATCHED'
                                    AND c.control_rank > 0
                                    AND COALESCE(c.t0_p0_quality, '') <> 'OBSERVED'
                              )::int AS p0_bad_cnt
                       FROM stock.formal_m5_matched_controls c
                       LEFT JOIN stock.formal_research_observations ob
                         ON ob.id=c.observation_id
                        AND ob.t0_session=c.t0_session
                        AND ob.enrollment_kind=ANY(%s::text[])
                        AND ob.entity_type='STOCK'
                       WHERE c.t0_session=ANY(%s::date[])
                       GROUP BY c.t0_session, c.observation_id, (ob.id IS NOT NULL)
                   )
                   SELECT t0_session,
                          COALESCE(sum(row_cnt), 0)::bigint AS total_rows,
                          count(*) FILTER (WHERE valid_obs)::bigint AS valid_obs_cnt,
                          count(*) FILTER (
                              WHERE NOT valid_obs
                                 OR status_cnt <> 1
                                 OR k_cnt <> 1
                                 OR NOT (
                                     (
                                         status_val = 'INSUFFICIENT_MATCH'
                                         AND row_cnt = 1
                                         AND min_rank = 0
                                         AND max_rank = 0
                                         AND k_val < 3
                                     )
                                     OR (
                                         status_val = 'MATCHED'
                                         AND k_val IN (3, 4, 5)
                                         AND row_cnt = k_val
                                         AND min_rank = 1
                                         AND max_rank = k_val
                                         AND distinct_rank_cnt = k_val
                                         AND distinct_eid_cnt = k_val
                                         AND distinct_sym_cnt = k_val
                                         AND bad_weight_cnt = 0
                                     )
                                 )
                          )::bigint AS invalid_struct_cnt,
                          count(*) FILTER (
                              WHERE valid_obs AND p0_bad_cnt > 0
                          )::bigint AS p0_bad_obs_cnt
                   FROM obs_ctrl
                   GROUP BY t0_session""",
                (mature_kinds_list, bm_candidate_days),
            )
            for t0_d, tot_v, v_obs, inv_v, p0_bad_v in cursor.fetchall():
                bm_ctrl_cnt[t0_d] = int(tot_v or 0)
                bm_ctrl_stats[t0_d] = (
                    int(tot_v or 0),
                    int(v_obs or 0),
                    int(inv_v or 0),
                    int(p0_bad_v or 0),
                )

            cursor.execute(
                """WITH exp_ep AS (
                       SELECT *
                       FROM unnest(%s::date[], %s::smallint[], %s::date[], %s::boolean[])
                         AS e(t0_session, horizon, expected_ep, is_due)
                   )
                   SELECT o.t0_session,
                          o.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT o.observation_id) FILTER (
                              WHERE ob.id IS NOT NULL
                          )::bigint AS valid_obs_cnt,
                          count(*) FILTER (
                              WHERE ob.id IS NULL OR NOT (o.horizon = ANY(%s::smallint[]))
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND (
                                    o.endpoint_session IS DISTINCT FROM ep.expected_ep
                                    OR NOT (
                                        (
                                            o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                            AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                        )
                                        OR (
                                            o.outcome_quality = 'UNKNOWN'
                                            AND NOT ('BENCHMARK_INPUT_RESTATED' = ANY(COALESCE(o.reason_codes, ARRAY[]::text[])))
                                            AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                        )
                                    )
                                )
                          )::bigint AS due_bad_cnt,
                          count(*) FILTER (
                              WHERE COALESCE(ep.is_due, FALSE) IS FALSE
                                AND NOT (
                                    (o.endpoint_session IS NULL AND o.outcome_quality = 'NOT_DUE')
                                    OR (
                                        o.endpoint_session IS NOT NULL
                                        AND o.endpoint_session > %s
                                        AND (
                                            (
                                                o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                                AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                            )
                                            OR (
                                                o.outcome_quality = 'UNKNOWN'
                                                AND NOT ('BENCHMARK_INPUT_RESTATED' = ANY(COALESCE(o.reason_codes, ARRAY[]::text[])))
                                                AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                            )
                                        )
                                    )
                                )
                          )::bigint AS future_bad_cnt
                   FROM stock.formal_forward_target_outcomes o
                   LEFT JOIN stock.formal_research_observations ob
                     ON ob.id=o.observation_id
                    AND ob.t0_session=o.t0_session
                    AND ob.enrollment_kind=ANY(%s::text[])
                    AND ob.entity_type='STOCK'
                   LEFT JOIN exp_ep ep
                     ON ep.t0_session=o.t0_session AND ep.horizon=o.horizon
                   WHERE o.t0_session=ANY(%s::date[])
                   GROUP BY o.t0_session, o.horizon""",
                (
                    ep_t0_arr,
                    ep_h_arr,
                    ep_d_arr,
                    ep_due_arr,
                    horizons_list,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    cutoff,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    mature_kinds_list,
                    bm_candidate_days,
                ),
            )
            for (
                t0_d,
                h_v,
                tot_v,
                v_obs,
                inv_k,
                due_bad,
                fut_bad,
            ) in cursor.fetchall():
                c_i = int(tot_v or 0)
                bm_target_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_obs or 0),
                    int(inv_k or 0),
                    int(due_bad or 0),
                    int(fut_bad or 0),
                )
                bm_target_total[t0_d] = bm_target_total.get(t0_d, 0) + c_i

            cursor.execute(
                """WITH exp_ep AS (
                       SELECT *
                       FROM unnest(%s::date[], %s::smallint[], %s::date[], %s::boolean[])
                         AS e(t0_session, horizon, expected_ep, is_due)
                   )
                   SELECT b.t0_session,
                          b.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT (ob.id, b.benchmark_kind)) FILTER (
                              WHERE ob.id IS NOT NULL
                                AND (
                                    (ob.entity_type = 'STOCK'
                                     AND b.benchmark_kind IN ('MARKET', 'PRIMARY_INDUSTRY', 'SUPPORT_CONCEPT'))
                                    OR (ob.entity_type IN ('INDUSTRY', 'CONCEPT')
                                     AND b.benchmark_kind = 'SELF_BASKET')
                                )
                          )::bigint AS valid_key_cnt,
                          count(*) FILTER (
                              WHERE ob.id IS NULL
                                 OR NOT (b.horizon = ANY(%s::smallint[]))
                                 OR NOT (
                                     (ob.entity_type = 'STOCK'
                                      AND b.benchmark_kind IN ('MARKET', 'PRIMARY_INDUSTRY', 'SUPPORT_CONCEPT'))
                                     OR (ob.entity_type IN ('INDUSTRY', 'CONCEPT')
                                      AND b.benchmark_kind = 'SELF_BASKET')
                                 )
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND (
                                    b.endpoint_session IS DISTINCT FROM ep.expected_ep
                                    OR NOT (
                                        (
                                            b.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                            AND NOT (COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                        )
                                        OR (
                                            b.outcome_quality = 'UNKNOWN'
                                            AND NOT ('BENCHMARK_INPUT_RESTATED' = ANY(COALESCE(b.reason_codes, ARRAY[]::text[])))
                                            AND (
                                                (b.benchmark_kind = 'SUPPORT_CONCEPT'
                                                 AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                OR (b.benchmark_kind = 'PRIMARY_INDUSTRY'
                                                 AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                OR (b.benchmark_kind = 'SELF_BASKET'
                                                 AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                OR (b.benchmark_kind = 'MARKET'
                                                 AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                OR (b.benchmark_kind NOT IN ('SUPPORT_CONCEPT', 'MARKET', 'PRIMARY_INDUSTRY', 'SELF_BASKET')
                                                 AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                            )
                                        )
                                    )
                                )
                                AND NOT (
                                    b.endpoint_session = ep.expected_ep
                                    AND b.outcome_quality = 'UNKNOWN'
                                    AND b.benchmark_kind IN ('PRIMARY_INDUSTRY', 'SELF_BASKET')
                                    AND COALESCE(b.reason_codes, ARRAY[]::text[]) && ARRAY[
                                        'T0_NON_PIT_SNAPSHOT_UNAVAILABLE',
                                        'T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS'
                                    ]::text[]
                                )
                          )::bigint AS due_bad_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND b.endpoint_session = ep.expected_ep
                                AND b.outcome_quality = 'UNKNOWN'
                                AND b.benchmark_kind IN ('PRIMARY_INDUSTRY', 'SELF_BASKET')
                                AND COALESCE(b.reason_codes, ARRAY[]::text[]) && ARRAY[
                                    'T0_NON_PIT_SNAPSHOT_UNAVAILABLE',
                                    'T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS'
                                ]::text[]
                          )::bigint AS honest_unknown_suspect_cnt,
                          count(*) FILTER (
                              WHERE COALESCE(ep.is_due, FALSE) IS FALSE
                                AND NOT (
                                    (b.endpoint_session IS NULL AND b.outcome_quality = 'NOT_DUE')
                                    OR (
                                        b.endpoint_session IS NOT NULL
                                        AND b.endpoint_session > %s
                                        AND (
                                            (
                                                b.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                                AND NOT (COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                            )
                                            OR (
                                                b.outcome_quality = 'UNKNOWN'
                                                AND NOT ('BENCHMARK_INPUT_RESTATED' = ANY(COALESCE(b.reason_codes, ARRAY[]::text[])))
                                                AND (
                                                    (b.benchmark_kind = 'SUPPORT_CONCEPT'
                                                     AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                    OR (b.benchmark_kind = 'PRIMARY_INDUSTRY'
                                                     AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                    OR (b.benchmark_kind = 'SELF_BASKET'
                                                     AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                    OR (b.benchmark_kind = 'MARKET'
                                                     AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                    OR (b.benchmark_kind NOT IN ('SUPPORT_CONCEPT', 'MARKET', 'PRIMARY_INDUSTRY', 'SELF_BASKET')
                                                     AND COALESCE(b.reason_codes, ARRAY[]::text[]) && %s::text[])
                                                )
                                            )
                                        )
                                    )
                                )
                          )::bigint AS future_bad_cnt
                   FROM stock.formal_forward_benchmarks b
                   LEFT JOIN stock.formal_research_observations ob
                     ON ('OBS:' || ob.id::text) = b.target_key
                    AND ob.t0_session = b.t0_session
                    AND ob.enrollment_kind = ANY(%s::text[])
                   LEFT JOIN exp_ep ep
                     ON ep.t0_session = b.t0_session AND ep.horizon = b.horizon
                   WHERE b.t0_session = ANY(%s::date[])
                   GROUP BY b.t0_session, b.horizon""",
                (
                    ep_t0_arr,
                    ep_h_arr,
                    ep_d_arr,
                    ep_due_arr,
                    horizons_list,
                    incomplete_reasons_list,
                    perm_unknown_support_list,
                    perm_unknown_primary_list,
                    perm_unknown_self_list,
                    perm_unknown_market_list,
                    perm_unknown_all_list,
                    cutoff,
                    incomplete_reasons_list,
                    perm_unknown_support_list,
                    perm_unknown_primary_list,
                    perm_unknown_self_list,
                    perm_unknown_market_list,
                    perm_unknown_all_list,
                    mature_kinds_list,
                    bm_candidate_days,
                ),
            )
            for (
                t0_d,
                h_v,
                tot_v,
                v_key,
                inv_k,
                due_bad,
                honest_susp,
                fut_bad,
            ) in cursor.fetchall():
                c_i = int(tot_v or 0)
                bm_bench_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_key or 0),
                    int(inv_k or 0),
                    int(due_bad or 0),
                    int(honest_susp or 0),
                    int(fut_bad or 0),
                )
                bm_bench_total[t0_d] = bm_bench_total.get(t0_d, 0) + c_i

            # 3.3 核验 formal_forward_benchmarks 跨期限 ref 一致性、成员计数一致性、市场覆盖率门槛及与冻结篮子对账
            cursor.execute(
                """SELECT t0_session,
                          bool_or(ref_cnt <> 1) AS has_ref_conflict,
                          bool_or(mcnt_distinct <> 1) AS has_mcnt_conflict,
                          bool_or(market_cov_bad) AS has_market_cov_bad
                   FROM (
                       SELECT b.t0_session,
                              ob.id AS obs_id,
                              b.benchmark_kind,
                              count(DISTINCT b.benchmark_ref_id)::int AS ref_cnt,
                              count(DISTINCT b.basket_member_count)::int AS mcnt_distinct,
                              bool_or(
                                  b.benchmark_kind = 'MARKET'
                                  AND b.coverage_ratio_num IS NOT NULL
                                  AND b.coverage_ratio_den IS NOT NULL
                                  AND b.coverage_ratio_den > 0
                                  AND b.coverage_ratio_num * 5 < b.coverage_ratio_den * 4
                                  AND NOT (
                                      b.benchmark_ref_id = 'MARKET_UNIVERSE'
                                      AND COALESCE(b.basket_member_count, 0) = 0
                                      AND b.outcome_quality IN ('UNKNOWN', 'NOT_DUE')
                                      AND 'COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE' = ANY(
                                          COALESCE(b.reason_codes, ARRAY[]::text[])
                                      )
                                  )
                              ) AS market_cov_bad
                       FROM stock.formal_forward_benchmarks b
                       JOIN stock.formal_research_observations ob
                         ON ('OBS:' || ob.id::text) = b.target_key
                        AND ob.t0_session = b.t0_session
                        AND ob.enrollment_kind = ANY(%s::text[])
                       WHERE b.t0_session = ANY(%s::date[])
                       GROUP BY b.t0_session, ob.id, b.benchmark_kind
                   ) obs_b
                   GROUP BY t0_session
                   HAVING bool_or(ref_cnt <> 1)
                       OR bool_or(mcnt_distinct <> 1)
                       OR bool_or(market_cov_bad)""",
                (mature_kinds_list, bm_candidate_days),
            )
            for t0_d, has_ref_c, has_mcnt_c, has_cov_b in cursor.fetchall():
                if has_ref_c:
                    bm_bench_ref_conflict_t0.add(t0_d)
                if has_mcnt_c:
                    bm_bench_mcnt_conflict_t0.add(t0_d)
                if has_cov_b:
                    bm_bench_market_cov_bad_t0.add(t0_d)

            cursor.execute(
                """SELECT b.t0_session,
                          b.benchmark_kind,
                          b.benchmark_ref_id,
                          COALESCE(min(b.basket_member_count), 0)::int AS min_mcnt,
                          COALESCE(max(b.basket_member_count), 0)::int AS max_mcnt,
                          bool_and(
                              b.benchmark_kind = 'SUPPORT_CONCEPT'
                              AND b.benchmark_ref_id = 'UNRESOLVED'
                              AND 'T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT' = ANY(
                                  COALESCE(b.reason_codes, ARRAY[]::text[])
                              )
                          ) AS all_confirmed_na_support,
                          bool_and(
                              b.benchmark_kind = 'MARKET'
                              AND b.benchmark_ref_id = 'MARKET_UNIVERSE'
                              AND COALESCE(b.basket_member_count, 0) = 0
                              AND b.outcome_quality IN ('UNKNOWN', 'NOT_DUE')
                              AND 'COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE' = ANY(
                                  COALESCE(b.reason_codes, ARRAY[]::text[])
                              )
                          ) AS all_confirmed_market_cov_unknown,
                          bool_or(b.outcome_quality = 'UNKNOWN') AS has_unknown
                   FROM stock.formal_forward_benchmarks b
                   JOIN stock.formal_research_observations ob
                     ON ('OBS:' || ob.id::text) = b.target_key
                    AND ob.t0_session = b.t0_session
                    AND ob.enrollment_kind = ANY(%s::text[])
                   WHERE b.t0_session = ANY(%s::date[])
                   GROUP BY b.t0_session, b.benchmark_kind, b.benchmark_ref_id""",
                (mature_kinds_list, bm_candidate_days),
            )
            for (
                t0_d,
                b_kind,
                b_ref,
                min_mc,
                max_mc,
                all_na_sup,
                all_mkt_cov_unk,
                has_unk,
            ) in cursor.fetchall():
                bm_bench_scopes_by_t0.setdefault(t0_d, []).append(
                    (
                        str(b_kind),
                        str(b_ref),
                        int(min_mc or 0),
                        int(max_mc or 0),
                        bool(all_na_sup),
                        bool(all_mkt_cov_unk),
                        bool(has_unk),
                    )
                )

            cursor.execute(
                """WITH exp_ep AS (
                       SELECT *
                       FROM unnest(%s::date[], %s::smallint[], %s::date[], %s::boolean[])
                         AS e(t0_session, horizon, expected_ep, is_due)
                   )
                   SELECT ob.t0_session,
                          o.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT (o.observation_id, o.variant)) FILTER (
                              WHERE ob.enrollment_kind = ANY(%s::text[])
                                AND ob.entity_type = 'STOCK'
                                AND o.variant IN ('ITT', 'CLEAN_SENSITIVITY')
                          )::bigint AS valid_key_cnt,
                          count(*) FILTER (
                              WHERE NOT (
                                  ob.enrollment_kind = ANY(%s::text[])
                                  AND ob.entity_type = 'STOCK'
                                  AND o.variant IN ('ITT', 'CLEAN_SENSITIVITY')
                                  AND o.horizon = ANY(%s::smallint[])
                              )
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE ep.is_due IS TRUE
                                AND NOT (
                                    (
                                        o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                        AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                    )
                                    OR (
                                        o.outcome_quality = 'UNKNOWN'
                                        AND NOT ('BENCHMARK_INPUT_RESTATED' = ANY(COALESCE(o.reason_codes, ARRAY[]::text[])))
                                        AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                    )
                                )
                          )::bigint AS due_bad_cnt,
                          count(*) FILTER (
                              WHERE COALESCE(ep.is_due, FALSE) IS FALSE
                                AND NOT (
                                    (
                                        o.outcome_quality IN ('OBSERVED', 'MARKED_ESTIMATE', 'PARTIAL_UNVALUED')
                                        AND NOT (COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[])
                                    )
                                    OR (
                                        o.outcome_quality = 'UNKNOWN'
                                        AND NOT ('BENCHMARK_INPUT_RESTATED' = ANY(COALESCE(o.reason_codes, ARRAY[]::text[])))
                                        AND COALESCE(o.reason_codes, ARRAY[]::text[]) && %s::text[]
                                    )
                                )
                          )::bigint AS future_bad_cnt
                   FROM stock.formal_m5_control_outcomes o
                   JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
                   LEFT JOIN exp_ep ep
                     ON ep.t0_session=ob.t0_session AND ep.horizon=o.horizon
                   WHERE ob.t0_session=ANY(%s::date[])
                   GROUP BY ob.t0_session, o.horizon""",
                (
                    ep_t0_arr,
                    ep_h_arr,
                    ep_d_arr,
                    ep_due_arr,
                    mature_kinds_list,
                    mature_kinds_list,
                    horizons_list,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    incomplete_reasons_list,
                    perm_unknown_all_list,
                    bm_candidate_days,
                ),
            )
            for (
                t0_d,
                h_v,
                tot_v,
                v_key,
                inv_k,
                due_bad,
                fut_bad,
            ) in cursor.fetchall():
                c_i = int(tot_v or 0)
                bm_m5_out_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_key or 0),
                    int(inv_k or 0),
                    int(due_bad or 0),
                    int(fut_bad or 0),
                )
                bm_m5_out_total[t0_d] = bm_m5_out_total.get(t0_d, 0) + c_i

        se_by_h: dict[tuple[date, int], tuple[int, int, int, int]] = {}
        se_total: dict[date, int] = {}
        if se_candidate_days:
            cursor.execute(
                """SELECT e.t0_session,
                          e.horizon,
                          count(*)::bigint AS total_rows,
                          count(DISTINCT e.observation_id) FILTER (
                              WHERE ob.id IS NOT NULL
                          )::bigint AS valid_obs_cnt,
                          count(*) FILTER (
                              WHERE ob.id IS NULL
                                 OR NOT (e.horizon = ANY(%s::smallint[]))
                          )::bigint AS invalid_key_cnt,
                          count(*) FILTER (
                              WHERE e.first_exit_quality = 'NOT_DUE'
                                 OR e.first_exit_quality IS NULL
                          )::bigint AS not_due_cnt
                   FROM stock.formal_structure_first_events e
                   LEFT JOIN stock.formal_research_observations ob
                     ON ob.id=e.observation_id
                    AND ob.t0_session=e.t0_session
                    AND ob.enrollment_kind=ANY(%s::text[])
                   WHERE e.t0_session=ANY(%s::date[])
                   GROUP BY e.t0_session, e.horizon""",
                (horizons_list, mature_kinds_list, se_candidate_days),
            )
            for t0_d, h_v, tot_v, v_obs, inv_k, nd_v in cursor.fetchall():
                c_i = int(tot_v or 0)
                se_by_h[(t0_d, int(h_v))] = (
                    c_i,
                    int(v_obs or 0),
                    int(inv_k or 0),
                    int(nd_v or 0),
                )
                se_total[t0_d] = se_total.get(t0_d, 0) + c_i

        by_session: dict[str, dict[str, Any]] = {}
        benchmark_work: list[date] = []
        structure_work: list[date] = []
        strict_fallback_days: list[date] = []

        for t0 in t0_list:
            mature_cnt, stock_cnt = obs_counts_by_t0.get(t0, (0, 0))
            non_stock_cnt = max(0, mature_cnt - stock_cnt)
            expected_bench_per_h = stock_cnt * 3 + non_stock_cnt
            endpoints = _expected_endpoints(t0)
            due = {
                h: ep for h, ep in endpoints.items() if ep is not None and ep <= cutoff
            }
            c_ok, c_reason, c_upd = cohort_ok_by_t0[t0]
            cohort_status = "AVAILABLE" if c_ok else "INCOMPLETE"

            bm_reasons: list[str] = []
            se_reasons: list[str] = []
            bm_expected = {tbl: 0 for tbl in bm_tables}
            se_expected = {se_table: 0}
            needs_strict_fallback = False

            if t0 not in session_index:
                bm_reasons.append("T0_NOT_IN_OFFICIAL_CALENDAR")
                se_reasons.append("T0_NOT_IN_OFFICIAL_CALENDAR")

            # --- 判定 FORMAL_BENCHMARK_M5 ---
            if not c_ok:
                bm_reasons.append(c_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE")
            elif mature_cnt == 0:
                if (
                    bm_member_cnt.get(t0, 0)
                    or bm_ctrl_cnt.get(t0, 0)
                    or bm_target_total.get(t0, 0)
                    or bm_bench_total.get(t0, 0)
                    or bm_m5_out_total.get(t0, 0)
                ):
                    bm_reasons.append(
                        "FORMAL_BENCHMARK_STALE_FACTS_WITH_EMPTY_OBSERVATION_SCOPE"
                    )
            else:
                bmap = bm_prog_by_t0.get(t0, {})
                if set(bmap) != set(bm_tables):
                    bm_reasons.append("FORMAL_BENCHMARK_M5_PROGRESS_MISSING")
                else:
                    actual_by_tbl = {
                        "stock.formal_forward_benchmark_members": bm_member_cnt.get(
                            t0, 0
                        ),
                        "stock.formal_forward_target_outcomes": bm_target_total.get(
                            t0, 0
                        ),
                        "stock.formal_forward_benchmarks": bm_bench_total.get(t0, 0),
                        "stock.formal_m5_matched_controls": bm_ctrl_cnt.get(t0, 0),
                        "stock.formal_m5_control_outcomes": bm_m5_out_total.get(t0, 0),
                    }
                    min_bm_comp = None
                    for tbl in bm_tables:
                        st_r, exp_r, ver_r, comp_r, _crev_r, _upd_r, _jcut_r = bmap[tbl]
                        if (
                            st_r not in complete_states
                            or exp_r is None
                            or ver_r is None
                            or comp_r is None
                            or int(exp_r) != int(ver_r)
                        ):
                            bm_reasons.append(
                                "FORMAL_BENCHMARK_M5_PROGRESS_NOT_COMPLETE"
                            )
                            break
                        bm_expected[tbl] = int(exp_r)
                        if actual_by_tbl[tbl] != int(exp_r):
                            bm_reasons.append("FORMAL_BENCHMARK_M5_ROW_COUNT_MISMATCH")
                            break
                        if min_bm_comp is None or comp_r < min_bm_comp:
                            min_bm_comp = comp_r
                    if not bm_reasons:
                        if (
                            c_upd is not None
                            and min_bm_comp is not None
                            and c_upd > min_bm_comp
                        ):
                            bm_reasons.append("FORMAL_COHORT_UPDATED_AFTER_BENCHMARK")
                    if not bm_reasons:
                        # 核对 M5 冻结控制组覆盖全部有效 STOCK 观察、结构/rank/权重与 P0 证据
                        ctrl_tot, ctrl_vobs, ctrl_inv, ctrl_p0_bad = bm_ctrl_stats.get(
                            t0, (0, 0, 0, 0)
                        )
                        if stock_cnt == 0:
                            if ctrl_tot > 0:
                                bm_reasons.append("M5_CONTROLS_STALE_FOR_EMPTY_STOCK")
                        elif ctrl_vobs != stock_cnt or ctrl_inv > 0:
                            bm_reasons.append("M5_CONTROLS_KEYSET_INCOMPLETE")
                        elif ctrl_p0_bad > 0:
                            bm_reasons.append("M5_CONTROL_T0_PRICE_ANCHOR_INCOMPLETE")

                        # 核对 Target Outcomes 全部 5 期限键集、官方端点与 is_forward_output_complete
                        t_extra_horizons = {
                            h_k
                            for (d_k, h_k) in bm_target_by_h
                            if d_k == t0 and h_k not in horizons
                        }
                        if t_extra_horizons:
                            bm_reasons.append("TARGET_OUTCOME_KEYSET_INCOMPLETE")
                        elif stock_cnt == 0:
                            if bm_target_total.get(t0, 0) > 0:
                                bm_reasons.append("TARGET_OUTCOME_KEYSET_INCOMPLETE")
                        else:
                            for h_val in horizons:
                                t_tot, t_vobs, t_inv, t_dbad, t_fbad = (
                                    bm_target_by_h.get((t0, h_val), (0, 0, 0, 0, 0))
                                )
                                if (
                                    t_tot != stock_cnt
                                    or t_vobs != stock_cnt
                                    or t_inv > 0
                                ):
                                    bm_reasons.append(
                                        "TARGET_OUTCOME_KEYSET_INCOMPLETE"
                                    )
                                    break
                                if t_dbad > 0:
                                    bm_reasons.append(
                                        "TARGET_OUTCOME_DUE_KEY_NOT_MATURE"
                                    )
                                    break
                                if t_fbad > 0:
                                    bm_reasons.append(
                                        "TARGET_OUTCOME_FUTURE_KEY_STATE_INVALID"
                                    )
                                    break

                        # 核对 Benchmarks 全部 5 期限键集、官方端点与分 kind 完成语义
                        b_extra_horizons = {
                            h_k
                            for (d_k, h_k) in bm_bench_by_h
                            if d_k == t0 and h_k not in horizons
                        }
                        if b_extra_horizons:
                            bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        else:
                            for h_val in horizons:
                                (
                                    b_tot,
                                    b_vkey,
                                    b_inv,
                                    b_dbad,
                                    b_hsusp,
                                    b_fbad,
                                ) = bm_bench_by_h.get((t0, h_val), (0, 0, 0, 0, 0, 0))
                                if (
                                    b_tot != expected_bench_per_h
                                    or b_vkey != expected_bench_per_h
                                    or b_inv > 0
                                ):
                                    bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                                    break
                                if b_dbad > 0:
                                    bm_reasons.append("BENCHMARK_DUE_KEY_NOT_MATURE")
                                    break
                                if b_fbad > 0:
                                    bm_reasons.append(
                                        "BENCHMARK_FUTURE_KEY_STATE_INVALID"
                                    )
                                    break
                                if b_hsusp > 0:
                                    needs_strict_fallback = True

                        # 核对冻结基准引用一致性、真实冻结篮子结构、P0 质量及孤儿篮子
                        if t0 in bm_bench_ref_conflict_t0:
                            bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        if t0 in bm_bench_mcnt_conflict_t0:
                            bm_reasons.append("BENCHMARK_T0_MEMBER_COUNT_CONFLICT")
                        if t0 in bm_bench_market_cov_bad_t0:
                            bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        invalid_m_scopes = bm_invalid_member_scopes_by_t0.get(t0, set())
                        if invalid_m_scopes:
                            bm_reasons.append(
                                "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                            )
                        referenced_scopes: set[tuple[str, str]] = set()
                        for (
                            b_kind,
                            b_ref,
                            min_mc,
                            max_mc,
                            all_na_sup,
                            all_mkt_cov_unk,
                            has_unk,
                        ) in bm_bench_scopes_by_t0.get(t0, ()):
                            if min_mc != max_mc:
                                bm_reasons.append("BENCHMARK_T0_MEMBER_COUNT_CONFLICT")
                                continue
                            scope_k = (b_kind, b_ref)
                            valid_m = bm_valid_member_scopes.get((t0, b_kind, b_ref))
                            if valid_m is not None:
                                m_cnt_i, p0_ok = valid_m
                                referenced_scopes.add(scope_k)
                                if b_kind == "MARKET" and b_ref != "MARKET_UNIVERSE":
                                    bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                                elif min_mc != m_cnt_i:
                                    bm_reasons.append(
                                        "BENCHMARK_SUMMARY_MEMBER_COUNT_DIFFERS_FROM_INDEPENDENT_SET"
                                    )
                                elif not p0_ok:
                                    bm_reasons.append(
                                        "BENCHMARK_FROZEN_MEMBER_T0_PRICE_INCOMPLETE"
                                    )
                            elif (
                                b_kind == "SUPPORT_CONCEPT"
                                and b_ref == "UNRESOLVED"
                                and all_na_sup
                                and min_mc == 0
                                and scope_k
                                not in bm_all_member_scopes_by_t0.get(t0, set())
                            ):
                                continue
                            elif scope_k in invalid_m_scopes:
                                bm_reasons.append(
                                    "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                                )
                            elif (
                                b_kind == "MARKET"
                                and b_ref == "MARKET_UNIVERSE"
                                and all_mkt_cov_unk
                                and min_mc == 0
                                and scope_k
                                not in bm_all_member_scopes_by_t0.get(t0, set())
                            ):
                                # 合法不满足市场基准资格（如 79% 覆盖率或不足 2 股）的未冻结 UNKNOWN/NOT_DUE 候选：
                                # 交由现有严格核验器用独立 Oracle 核实总体完整且资格确实不满足，不重复实现规则。
                                needs_strict_fallback = True
                            elif has_unk and min_mc == 0:
                                needs_strict_fallback = True
                            else:
                                bm_reasons.append("BENCHMARK_KEYSET_INCOMPLETE")
                        orphan_m_scopes = (
                            bm_all_member_scopes_by_t0.get(t0, set())
                            - referenced_scopes
                        )
                        if orphan_m_scopes:
                            bm_reasons.append(
                                "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                            )

                        # 核对 M5 Control Outcomes 到期键集 (observation_id, ITT/CLEAN_SENSITIVITY) 与完成语义
                        m_extra_horizons = {
                            h_k
                            for (d_k, h_k) in bm_m5_out_by_h
                            if d_k == t0 and h_k not in horizons
                        }
                        if m_extra_horizons:
                            bm_reasons.append("M5_OUTCOME_KEYSET_INCOMPLETE")
                        elif stock_cnt == 0:
                            if bm_m5_out_total.get(t0, 0) > 0:
                                bm_reasons.append("M5_OUTCOME_KEYSET_INCOMPLETE")
                        else:
                            for h_val in horizons:
                                m_tot, m_vkey, m_inv, m_dbad, m_fbad = (
                                    bm_m5_out_by_h.get((t0, h_val), (0, 0, 0, 0, 0))
                                )
                                if h_val in due:
                                    if (
                                        m_tot != stock_cnt * 2
                                        or m_vkey != stock_cnt * 2
                                        or m_inv > 0
                                    ):
                                        bm_reasons.append(
                                            "M5_OUTCOME_KEYSET_INCOMPLETE"
                                        )
                                        break
                                    if m_dbad > 0:
                                        bm_reasons.append(
                                            "M5_OUTCOME_DUE_KEY_NOT_MATURE"
                                        )
                                        break
                                else:
                                    if m_inv > 0 or m_fbad > 0:
                                        bm_reasons.append(
                                            "M5_OUTCOME_KEYSET_INCOMPLETE"
                                        )
                                        break

            # --- 判定 FORMAL_STRUCTURE_EVENTS ---
            if due:
                expected_se_rows = mature_cnt * len(due)
                se_expected[se_table] = expected_se_rows
                if not c_ok:
                    se_reasons.append(c_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE")
                else:
                    se_rec = se_prog_by_t0.get(t0)
                    if se_rec is None:
                        se_reasons.append("FORMAL_STRUCTURE_EVENTS_NOT_COMPUTED")
                    else:
                        st_s, exp_s, ver_s, comp_s, crev_s, _upd_s, _jcut_s = se_rec
                        actual_se_total = se_total.get(t0, 0)
                        if (
                            st_s not in complete_states
                            or exp_s is None
                            or ver_s is None
                            or comp_s is None
                            or int(exp_s) != int(ver_s)
                            or int(exp_s) != actual_se_total
                            or int(exp_s) < expected_se_rows
                            or (
                                calendar_revision is not None
                                and crev_s != calendar_revision
                            )
                        ):
                            se_reasons.append(
                                "FORMAL_STRUCTURE_EVENTS_PROGRESS_OR_COUNT_INCOMPLETE"
                            )
                        elif c_upd is not None and c_upd > comp_s:
                            se_reasons.append("FORMAL_COHORT_UPDATED_AFTER_STRUCTURE")
                        else:
                            se_extra_horizons = {
                                h_k
                                for (d_k, h_k) in se_by_h
                                if d_k == t0 and h_k not in horizons
                            }
                            if se_extra_horizons:
                                se_reasons.append("STRUCTURE_DUE_KEYSET_INCOMPLETE")
                            else:
                                for h_val in horizons:
                                    s_tot, s_vobs, s_inv, s_nd = se_by_h.get(
                                        (t0, h_val), (0, 0, 0, 0)
                                    )
                                    if h_val in due:
                                        if (
                                            s_tot != mature_cnt
                                            or s_vobs != mature_cnt
                                            or s_inv > 0
                                            or s_nd > 0
                                        ):
                                            se_reasons.append(
                                                "FORMAL_STRUCTURE_DUE_KEY_NOT_MATURE"
                                            )
                                            break
                                    elif s_inv > 0 or s_nd > 0:
                                        se_reasons.append(
                                            "STRUCTURE_DUE_KEYSET_INCOMPLETE"
                                        )
                                        break

            if not bm_reasons and needs_strict_fallback:
                strict_fallback_days.append(t0)

            if bm_reasons:
                benchmark_work.append(t0)
            if se_reasons and due:
                structure_work.append(t0)
            by_session[t0.isoformat()] = {
                "due_horizons": tuple(sorted(due)),
                "observation_count": mature_cnt,
                "benchmark_observation_count": mature_cnt,
                "cohort_status": cohort_status,
                "cohort_reason": c_reason,
                "formal_benchmark_m5_complete": not bm_reasons,
                "formal_benchmark_m5_reason_codes": sorted(set(bm_reasons)),
                "formal_benchmark_m5_expected_rows": bm_expected,
                "formal_structure_events_complete": not se_reasons,
                "formal_structure_events_reason_codes": sorted(set(se_reasons)),
                "formal_structure_events_expected_rows": se_expected,
                "empty_scope_unmapped_stock_count": 0,
                "empty_scope_unknown_evaluation_count": 0,
            }

        # 退出外层只读事务后再执行局部严格回退，避免在同一连接上产生嵌套事务冲突。
    if strict_fallback_days:
        from fractions import Fraction

        strict_res = _read_formal_maturation_work_scope_locked(
            config,
            cutoff=cutoff,
            official_sessions=official_sessions,
            target_sessions=tuple(strict_fallback_days),
            include_all_prior_t0=False,
            horizons=horizons,
            variants=("ITT", "CLEAN_SENSITIVITY"),
            mature_kinds=mature_kinds,
            session_index=session_index,
            _expected_endpoints=_expected_endpoints,
            _forward_output_is_complete=is_forward_output_complete,
            is_permanent_unknown_forward_reasons=is_permanent_unknown_forward_reasons,
            frozen_benchmark_members_have_complete_p0=frozen_benchmark_members_have_complete_p0,
            is_valid_frozen_benchmark_members=is_valid_frozen_benchmark_members,
            is_valid_frozen_m5_controls=is_valid_frozen_m5_controls,
            Fraction=Fraction,
        )
        strict_bm_work = set(strict_res.get("formal_benchmark_m5_work_sessions", ()))
        strict_se_work = set(
            strict_res.get("formal_structure_events_work_sessions", ())
        )
        for s_day in strict_fallback_days:
            s_iso = s_day.isoformat()
            if s_iso in strict_res.get("by_session", {}):
                by_session[s_iso] = strict_res["by_session"][s_iso]
            if s_day in strict_bm_work and s_day not in benchmark_work:
                benchmark_work.append(s_day)
            if s_day in strict_se_work and s_day not in structure_work:
                structure_work.append(s_day)
        benchmark_work.sort()
        structure_work.sort()

    result = {
        "status": "AVAILABLE",
        "formal_benchmark_m5_work_sessions": tuple(benchmark_work),
        "formal_structure_events_work_sessions": tuple(structure_work),
        "by_session": by_session,
        "database_write_attempted": False,
    }
    return result
