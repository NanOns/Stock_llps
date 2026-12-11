"""正式研究到期工作范围全量核验实现（M02）。

从 storage/postgres/data_jobs.py 按真实职责迁出，供 data_job_formal_scope.py 调用。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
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


def _read_formal_maturation_work_scope_locked(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    official_sessions: Sequence[date],
    target_sessions: Sequence[date] | None,
    include_all_prior_t0: bool,
    horizons: tuple[int, ...],
    variants: tuple[str, ...],
    mature_kinds: set[str],
    session_index: Mapping[date, int],
    _expected_endpoints: Any,
    _forward_output_is_complete: Any,
    is_permanent_unknown_forward_reasons: Any,
    frozen_benchmark_members_have_complete_p0: Any,
    is_valid_frozen_benchmark_members: Any,
    is_valid_frozen_m5_controls: Any,
    Fraction: Any,
) -> dict[str, Any]:
    with source_raw._transaction(config, write=False, statement_timeout_ms=90000) as (
        _connection,
        cursor,
        _identity,
    ):
        scoped_targets = (
            tuple(sorted({day for day in target_sessions if day <= cutoff}))
            if target_sessions
            else ()
        )
        if not include_all_prior_t0 and scoped_targets:
            cursor.execute(
                """SELECT id,t0_session,enrollment_kind,rule_id,entity_type,entity_id,
                          t0_industry_id,episode_id,event_id,time_lane
                   FROM stock.formal_research_observations
                   WHERE t0_session=ANY(%s::date[])
                   ORDER BY t0_session,id""",
                (list(scoped_targets),),
            )
        else:
            cursor.execute(
                """SELECT id,t0_session,enrollment_kind,rule_id,entity_type,entity_id,
                          t0_industry_id,episode_id,event_id,time_lane
                   FROM stock.formal_research_observations
                   WHERE t0_session<=%s
                   ORDER BY t0_session,id""",
                (cutoff,),
            )
        observations_by_t0: dict[date, list[tuple[Any, ...]]] = {}
        for (
            observation_id,
            t0_session,
            enrollment_kind,
            rule_id,
            entity_type,
            entity_id,
            industry_id,
            episode_id,
            event_id,
            time_lane,
        ) in cursor.fetchall():
            observations_by_t0.setdefault(t0_session, []).append(
                (
                    int(observation_id),
                    str(enrollment_kind),
                    str(rule_id),
                    str(entity_type),
                    str(entity_id),
                    str(industry_id) if industry_id is not None else None,
                    str(episode_id) if episode_id is not None else None,
                    str(event_id) if event_id is not None else None,
                    str(time_lane),
                )
            )
        if not include_all_prior_t0 and scoped_targets:
            selected_t0_sessions = set(scoped_targets)
        else:
            selected_t0_sessions = set(observations_by_t0)
            selected_t0_sessions.update(scoped_targets)
            selected_t0_sessions = {
                day for day in selected_t0_sessions if day <= cutoff
            }
        if not selected_t0_sessions:
            return {
                "status": "AVAILABLE",
                "formal_benchmark_m5_work_sessions": (),
                "formal_structure_events_work_sessions": (),
                "by_session": {},
                "database_write_attempted": False,
            }

        t0_list = sorted(selected_t0_sessions)
        t0_array = t0_list
        cursor.execute(
            """SELECT observation_id,t0_session,horizon,endpoint_session,
                      outcome_quality,reason_codes
               FROM stock.formal_forward_target_outcomes
               WHERE t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        target_rows: dict[
            date, dict[tuple[int, int], tuple[date | None, str, list[str]]]
        ] = {}
        for (
            observation_id,
            t0,
            horizon,
            endpoint,
            quality,
            reasons,
        ) in cursor.fetchall():
            target_rows.setdefault(t0, {})[(int(observation_id), int(horizon))] = (
                endpoint,
                str(quality),
                list(reasons or ()),
            )

        cursor.execute(
            """SELECT t0_session,target_key,horizon,benchmark_kind,benchmark_ref_id,
                      endpoint_session,basket_member_count,outcome_quality,
                      coverage_ratio_num,coverage_ratio_den,reason_codes
               FROM stock.formal_forward_benchmarks
               WHERE t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        benchmark_rows: dict[
            date,
            list[
                tuple[
                    str,
                    int,
                    str,
                    str,
                    date | None,
                    int,
                    str,
                    int | None,
                    int | None,
                    list[str],
                ]
            ],
        ] = {}
        for (
            t0,
            target_key,
            horizon,
            kind,
            ref,
            endpoint,
            member_count,
            quality,
            cov_num,
            cov_den,
            reasons,
        ) in cursor.fetchall():
            benchmark_rows.setdefault(t0, []).append(
                (
                    str(target_key),
                    int(horizon),
                    str(kind),
                    str(ref),
                    endpoint,
                    int(member_count),
                    str(quality),
                    cov_num,
                    cov_den,
                    list(reasons or ()),
                )
            )

        cursor.execute(
            """SELECT t0_session,benchmark_kind,benchmark_ref_id,member_entity_id,
                      source_symbol,t0_p0_numerator,t0_p0_denominator,t0_p0_quality,
                      coordinate_id,coordinate_quality,price_source_capture_id,
                      weight_numerator,weight_denominator
               FROM stock.formal_forward_benchmark_members
               WHERE t0_session=ANY(%s::date[])
               ORDER BY t0_session,benchmark_kind,benchmark_ref_id,member_entity_id""",
            (t0_array,),
        )
        benchmark_members_by_t0: dict[
            date, dict[tuple[str, str], dict[str, tuple[Any, ...]]]
        ] = {}
        duplicate_benchmark_member_scopes: set[tuple[date, str, str]] = set()
        for row in cursor.fetchall():
            (
                t0,
                kind,
                ref,
                member_entity_id,
                source_symbol,
                p0_num,
                p0_den,
                p0_quality,
                coordinate_id,
                coordinate_quality,
                source_capture_id,
                weight_num,
                weight_den,
            ) = row
            scope = (str(kind), str(ref))
            member_key = str(member_entity_id)
            member_row = (
                str(source_symbol),
                p0_num,
                p0_den,
                str(p0_quality),
                coordinate_id,
                str(coordinate_quality),
                source_capture_id,
                weight_num,
                weight_den,
            )
            scope_rows = benchmark_members_by_t0.setdefault(t0, {}).setdefault(
                scope, {}
            )
            if member_key in scope_rows:
                duplicate_benchmark_member_scopes.add((t0, scope[0], scope[1]))
            else:
                scope_rows[member_key] = member_row
        benchmark_member_counts: dict[date, dict[tuple[str, str], int]] = {
            t0: {scope: len(rows) for scope, rows in scopes.items()}
            for t0, scopes in benchmark_members_by_t0.items()
        }

        cursor.execute(
            """SELECT observation_id,t0_session,control_rank,control_entity_id,
                      control_symbol,match_status,match_k,distance_num,distance_den,
                      weight_num,weight_den,t0_p0_quality
               FROM stock.formal_m5_matched_controls
               WHERE t0_session=ANY(%s::date[])
               ORDER BY t0_session,observation_id,control_rank""",
            (t0_array,),
        )
        controls_by_t0: dict[date, dict[int, list[tuple[Any, ...]]]] = {}
        control_p0_quality_by_t0: dict[date, dict[int, list[str]]] = {}
        for row in cursor.fetchall():
            (
                obs_id,
                t0,
                rank,
                entity_id,
                symbol,
                status,
                match_k,
                distance_num,
                distance_den,
                weight_num,
                weight_den,
                t0_p0_quality,
            ) = row
            controls_by_t0.setdefault(t0, {}).setdefault(int(obs_id), []).append(
                (
                    int(rank),
                    entity_id,
                    symbol,
                    str(status),
                    int(match_k),
                    distance_num,
                    distance_den,
                    weight_num,
                    weight_den,
                )
            )
            if str(status) == "MATCHED" and int(rank) > 0:
                control_p0_quality_by_t0.setdefault(t0, {}).setdefault(
                    int(obs_id), []
                ).append(str(t0_p0_quality))

        cursor.execute(
            """SELECT o.observation_id,ob.t0_session,o.horizon,o.variant,
                      o.outcome_quality,o.reason_codes
               FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        m5_rows: dict[date, dict[tuple[int, int, str], tuple[str, list[str]]]] = {}
        for obs_id, t0, horizon, variant, quality, reasons in cursor.fetchall():
            m5_rows.setdefault(t0, {})[(int(obs_id), int(horizon), str(variant))] = (
                str(quality),
                list(reasons or ()),
            )

        cursor.execute(
            """SELECT observation_id,t0_session,horizon,first_exit_quality
               FROM stock.formal_structure_first_events
               WHERE t0_session=ANY(%s::date[])""",
            (t0_array,),
        )
        structure_rows: dict[date, dict[tuple[int, int], str]] = {}
        for obs_id, t0, horizon, quality in cursor.fetchall():
            structure_rows.setdefault(t0, {})[(int(obs_id), int(horizon))] = str(
                quality
            )

        from stock_a.storage.postgres.formal_cohort import (
            ALL_FORMAL_COHORT_RULES,
            _FORMAL_COHORT_PROGRESS_TABLES,
        )

        cursor.execute(
            """SELECT session_date, source_symbol
               FROM stock.source_baostock_session_directory
               WHERE session_date=ANY(%s::date[])
                 AND trade_status='SUSPENDED'""",
            (t0_array,),
        )
        suspended_symbols_by_t0: dict[date, set[str]] = {}
        for s_date, s_sym in cursor.fetchall():
            suspended_symbols_by_t0.setdefault(s_date, set()).add(str(s_sym))

        # 批量预读所有 t0 的 Cohort 规则切片完成状态与未知评价计数（替代循环内 60 条/天 SQL，语义 100% 等价）
        _cohort_prog_by_t0: dict[date, dict[tuple[str, str], tuple[Any, ...]]] = {}
        cursor.execute(
            """SELECT DISTINCT ON (p.target_session,p.stage_code,p.business_table)
                      p.target_session,p.stage_code,p.business_table,p.status,
                      p.expected_rows,p.verified_rows,p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=ANY(%s::date[])
                 AND p.business_table=ANY(%s::text[])
                 AND p.stage_code LIKE 'FORMAL_COHORT:%%'
                 AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                          AND p.expected_rows IS NULL)
               ORDER BY p.target_session,p.stage_code,p.business_table,
                        COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC""",
            (t0_array, list(_FORMAL_COHORT_PROGRESS_TABLES)),
        )
        _all_cohort_rules_set = set(ALL_FORMAL_COHORT_RULES)
        for (
            p_t0,
            p_stage,
            p_tbl,
            p_status,
            p_exp,
            p_ver,
            p_comp,
        ) in cursor.fetchall():
            if not isinstance(p_stage, str) or not p_stage.startswith("FORMAL_COHORT:"):
                continue
            sel_rule = p_stage.removeprefix("FORMAL_COHORT:")
            if sel_rule in _all_cohort_rules_set:
                _cohort_prog_by_t0.setdefault(p_t0, {})[(sel_rule, str(p_tbl))] = (
                    p_status,
                    p_exp,
                    p_ver,
                    p_comp,
                )
        _cohort_eval_cnt_by_t0_rule: dict[tuple[date, str], int] = {}
        _unknown_eval_counts_by_t0: dict[date, tuple[int, int]] = {}
        cursor.execute(
            """SELECT target_session, rule_id,
                      count(*)::bigint,
                      count(*) FILTER (
                          WHERE entity_type='STOCK'
                            AND universe_status='UNMAPPED_UNKNOWN'
                      )::bigint,
                      count(*) FILTER (WHERE state='UNKNOWN')::bigint
               FROM stock.formal_cohort_evaluations
               WHERE target_session=ANY(%s::date[])
                 AND rule_id=ANY(%s::text[])
               GROUP BY target_session, rule_id""",
            (t0_array, list(ALL_FORMAL_COHORT_RULES)),
        )
        for ev_t0, ev_rule, ev_cnt, ev_unmapped, ev_unk in cursor.fetchall():
            _cohort_eval_cnt_by_t0_rule[(ev_t0, str(ev_rule))] = int(ev_cnt or 0)
            prev_u, prev_k = _unknown_eval_counts_by_t0.get(ev_t0, (0, 0))
            _unknown_eval_counts_by_t0[ev_t0] = (
                prev_u + int(ev_unmapped or 0),
                prev_k + int(ev_unk or 0),
            )
        _cohort_subrow_cnt_by_t0_rule: dict[tuple[date, str], int] = {}
        cursor.execute(
            """SELECT target_session, rule_id, count(*)::bigint
               FROM stock.formal_cohort_event_subrows
               WHERE target_session=ANY(%s::date[])
                 AND rule_id=ANY(%s::text[])
               GROUP BY target_session, rule_id""",
            (t0_array, list(ALL_FORMAL_COHORT_RULES)),
        )
        for sr_t0, sr_rule, sr_cnt in cursor.fetchall():
            _cohort_subrow_cnt_by_t0_rule[(sr_t0, str(sr_rule))] = int(sr_cnt or 0)
        _cohort_obs_h_cnt_by_t0_rule: dict[tuple[date, str], int] = {}
        cursor.execute(
            """SELECT t0_session, rule_id, count(*)::bigint
               FROM stock.formal_research_observations
               WHERE t0_session=ANY(%s::date[])
                 AND time_lane='H'
                 AND rule_id=ANY(%s::text[])
               GROUP BY t0_session, rule_id""",
            (t0_array, list(ALL_FORMAL_COHORT_RULES)),
        )
        for ob_t0, ob_rule, ob_cnt in cursor.fetchall():
            _cohort_obs_h_cnt_by_t0_rule[(ob_t0, str(ob_rule))] = int(ob_cnt or 0)
        _expected_cohort_prog_keys = {
            (sel_r, tbl_r)
            for sel_r in ALL_FORMAL_COHORT_RULES
            for tbl_r in _FORMAL_COHORT_PROGRESS_TABLES
        }
        _cohort_status_by_t0: dict[date, tuple[str, str | None]] = {}
        for day_c in t0_list:
            prog_map = _cohort_prog_by_t0.get(day_c)
            if not prog_map:
                _cohort_status_by_t0[day_c] = (
                    "NOT_COMPUTED",
                    "FORMAL_COHORT_NOT_COMPUTED",
                )
                continue
            if set(prog_map) != _expected_cohort_prog_keys:
                _cohort_status_by_t0[day_c] = (
                    "INCOMPLETE",
                    "FORMAL_COHORT_PROGRESS_MISSING",
                )
                continue
            day_status: tuple[str, str | None] = ("AVAILABLE", None)
            for sel_r in ALL_FORMAL_COHORT_RULES:
                for tbl_r in _FORMAL_COHORT_PROGRESS_TABLES:
                    st_r, exp_r, ver_r, comp_r = prog_map[(sel_r, tbl_r)]
                    if (
                        st_r not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
                        or exp_r is None
                        or ver_r is None
                        or comp_r is None
                        or int(exp_r) != int(ver_r)
                    ):
                        day_status = (
                            "INCOMPLETE",
                            "FORMAL_COHORT_PROGRESS_NOT_COMPLETE",
                        )
                        break
                    if tbl_r == "stock.formal_cohort_evaluations":
                        act_r = _cohort_eval_cnt_by_t0_rule.get((day_c, sel_r), 0)
                    elif tbl_r == "stock.formal_cohort_event_subrows":
                        act_r = _cohort_subrow_cnt_by_t0_rule.get((day_c, sel_r), 0)
                    else:
                        act_r = _cohort_obs_h_cnt_by_t0_rule.get((day_c, sel_r), 0)
                    if act_r != int(exp_r):
                        day_status = (
                            "INCOMPLETE",
                            "FORMAL_COHORT_FACT_COUNT_MISMATCH",
                        )
                        break
                if day_status[0] != "AVAILABLE":
                    break
            _cohort_status_by_t0[day_c] = day_status

        by_session: dict[str, dict[str, Any]] = {}
        benchmark_work: list[date] = []
        structure_work: list[date] = []

        def _eval_t0_chunk(
            chunk_days: Sequence[date], cursor: Any
        ) -> list[tuple[date, bool, bool, dict[str, Any]]]:
            chunk_results: list[tuple[date, bool, bool, dict[str, Any]]] = []
            tdx_snapshot_cache: dict[str, Any] = {}
            _pos_frac_cache: dict[tuple[Any, Any], Fraction | None] = {}
            chunk_benchmark_work: list[date] = []
            chunk_structure_work: list[date] = []
            chunk_by_session: dict[str, dict[str, Any]] = {}
            for t0 in chunk_days:
                t0_observations = observations_by_t0.get(t0, ())
                all_observation_ids = {
                    row[0] for row in t0_observations if row[1] in mature_kinds
                }
                benchmark_observation_ids = {
                    row[0] for row in t0_observations if row[1] in mature_kinds
                }
                m5_observation_ids = {
                    row[0]
                    for row in t0_observations
                    if row[1] in mature_kinds and row[3] == "STOCK"
                }
                target_outcome_observation_ids = m5_observation_ids
                endpoints = _expected_endpoints(t0)
                due = {
                    horizon: endpoint
                    for horizon, endpoint in endpoints.items()
                    if endpoint is not None and endpoint <= cutoff
                }
                cohort_status, cohort_reason = _cohort_status_by_t0.get(
                    t0, ("NOT_COMPUTED", "FORMAL_COHORT_NOT_COMPUTED")
                )
                (
                    unknown_stock_scope_rows,
                    unknown_cohort_evaluation_rows,
                ) = _unknown_eval_counts_by_t0.get(t0, (0, 0))

                benchmark_incomplete: list[str] = []
                structure_incomplete: list[str] = []
                if t0 not in session_index:
                    benchmark_incomplete.append("T0_NOT_IN_OFFICIAL_CALENDAR")
                    structure_incomplete.append("T0_NOT_IN_OFFICIAL_CALENDAR")
                benchmark_expected = {
                    "stock.formal_forward_benchmark_members": 0,
                    "stock.formal_forward_target_outcomes": 0,
                    "stock.formal_forward_benchmarks": 0,
                    "stock.formal_m5_matched_controls": 0,
                    "stock.formal_m5_control_outcomes": 0,
                }
                structure_expected = {"stock.formal_structure_first_events": 0}

                if not benchmark_observation_ids:
                    if cohort_status != "AVAILABLE":
                        benchmark_incomplete.append(
                            cohort_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE"
                        )
                    if (
                        target_rows.get(t0)
                        or benchmark_rows.get(t0)
                        or controls_by_t0.get(t0)
                        or m5_rows.get(t0)
                        or benchmark_member_counts.get(t0)
                    ):
                        benchmark_incomplete.append(
                            "FORMAL_BENCHMARK_STALE_FACTS_WITH_EMPTY_OBSERVATION_SCOPE"
                        )
                else:

                    def _parse_pos_fraction(num: Any, den: Any) -> Fraction | None:
                        if num is None or den is None:
                            return None
                        f_key = (num, den)
                        if f_key in _pos_frac_cache:
                            return _pos_frac_cache[f_key]
                        res_f = _fast_fraction_pair(num, den, positive_den_only=True)
                        if len(_pos_frac_cache) < 4096:
                            _pos_frac_cache[f_key] = res_f
                        return res_f

                    _valid_members_cache: dict[
                        tuple[str, int, tuple[Fraction, ...]], bool
                    ] = {}

                    def _frozen_members_structurally_valid(
                        kind: str,
                        members_map: Mapping[str, tuple[Any, ...]],
                        *,
                        cov_ratios: Sequence[Fraction] = (),
                    ) -> bool:
                        cache_k = (kind, id(members_map), tuple(cov_ratios))
                        cached = _valid_members_cache.get(cache_k)
                        if cached is not None:
                            return cached
                        valid = is_valid_frozen_benchmark_members(
                            kind,
                            entity_ids=list(members_map.keys()),
                            weights=[
                                _parse_pos_fraction(m[7], m[8])
                                for m in members_map.values()
                            ],
                            coverage_ratios=cov_ratios,
                        )
                        _valid_members_cache[cache_k] = valid
                        return valid

                    def _frozen_controls_structurally_valid(
                        rows: Sequence[tuple[Any, ...]],
                    ) -> bool:
                        normalized = [
                            (
                                int(r[0]),
                                str(r[1]) if r[1] is not None else None,
                                str(r[2]) if r[2] is not None else None,
                                str(r[3]),
                                int(r[4]),
                                _parse_pos_fraction(r[7], r[8]),
                            )
                            for r in rows
                        ]
                        return is_valid_frozen_m5_controls(normalized)

                    # 先识别已合法冻结的基准引用与M5控制组：后继到期仅核验独立PG冻结事实与到期成熟，
                    # 不再因当前LOO/TDX或重跑M5推翻已合法冻结。
                    stored_refs_by_obs_kind: dict[tuple[int, str], set[str]] = {}
                    stored_covs_by_obs_kind: dict[tuple[int, str], list[Fraction]] = {}
                    stored_support_rows_by_obs: dict[
                        int, list[tuple[str, list[str]]]
                    ] = {}
                    for (
                        target_key,
                        _horizon,
                        kind,
                        ref,
                        _endpoint,
                        _member_count,
                        _quality,
                        cov_num,
                        cov_den,
                        reasons,
                    ) in benchmark_rows.get(t0, ()):
                        if not target_key.startswith("OBS:"):
                            continue
                        try:
                            parsed_obs_id = int(target_key[4:])
                        except ValueError:
                            continue
                        if parsed_obs_id not in benchmark_observation_ids:
                            continue
                        stored_refs_by_obs_kind.setdefault(
                            (parsed_obs_id, kind), set()
                        ).add(ref)
                        if kind == "SUPPORT_CONCEPT":
                            stored_support_rows_by_obs.setdefault(
                                parsed_obs_id, []
                            ).append((ref, list(reasons or ())))
                        if kind == "MARKET" and cov_num is not None and cov_den:
                            try:
                                stored_covs_by_obs_kind.setdefault(
                                    (parsed_obs_id, kind), []
                                ).append(
                                    Fraction(str(cov_num)) / Fraction(str(cov_den))
                                )
                            except (TypeError, ValueError, ZeroDivisionError):
                                pass

                    t0_members_map = benchmark_members_by_t0.get(t0, {})
                    frozen_ref_by_obs_kind: dict[tuple[int, str], str] = {}
                    frozen_valid_scopes: set[tuple[str, str]] = set()
                    for (obs_id, kind), refs in stored_refs_by_obs_kind.items():
                        if len(refs) != 1:
                            continue
                        ref = next(iter(refs))
                        if (t0, kind, ref) in duplicate_benchmark_member_scopes:
                            continue
                        members_map = t0_members_map.get((kind, ref), {})
                        if _frozen_members_structurally_valid(
                            kind,
                            members_map,
                            cov_ratios=stored_covs_by_obs_kind.get((obs_id, kind), ()),
                        ):
                            frozen_ref_by_obs_kind[(obs_id, kind)] = ref
                            frozen_valid_scopes.add((kind, ref))

                    # A3: 按观察自身识别已证无支持概念的锁定观察，不因后继 LOO 变化误判未完成。
                    frozen_confirmed_na_support_obs: set[int] = {
                        obs_id
                        for obs_id, items in stored_support_rows_by_obs.items()
                        if (obs_id, "SUPPORT_CONCEPT") not in frozen_ref_by_obs_kind
                        and items
                        and all(
                            ref == "UNRESOLVED"
                            and is_permanent_unknown_forward_reasons(
                                reasons, benchmark_kind="SUPPORT_CONCEPT"
                            )
                            for ref, reasons in items
                        )
                    }

                    controls_by_obs = controls_by_t0.get(t0, {})
                    control_p0_by_obs = control_p0_quality_by_t0.get(t0, {})
                    frozen_m5_obs_ids = {
                        obs_id
                        for obs_id in m5_observation_ids
                        if _frozen_controls_structurally_valid(
                            controls_by_obs.get(obs_id, ())
                        )
                    }
                    for obs_id in frozen_m5_obs_ids:
                        p0_quals = control_p0_by_obs.get(obs_id, ())
                        if p0_quals and not frozen_benchmark_members_have_complete_p0(
                            p0_quals
                        ):
                            benchmark_incomplete.append(
                                "M5_CONTROL_T0_PRICE_ANCHOR_INCOMPLETE"
                            )

                    member_oracle_by_pit: dict[bool, tuple[bool, dict[str, Any]]] = {}
                    t0_has_stock_obs = bool(
                        target_outcome_observation_ids or m5_observation_ids
                    )

                    def _get_member_oracle(
                        pit_flag: bool,
                        *,
                        require_full: bool = False,
                        require_m5: bool = False,
                    ) -> dict[str, Any]:
                        need_full = bool(require_full or require_m5 or t0_has_stock_obs)
                        cached = member_oracle_by_pit.get(pit_flag)
                        if cached is not None and (cached[0] or not need_full):
                            oracle = cached[1]
                            if require_m5 and not oracle.get("_m5_loaded", True):
                                _populate_formal_t0_m5_candidates_in_cursor(
                                    cursor, oracle, target_session=t0
                                )
                            return oracle
                        oracle = _formal_t0_forward_member_inputs_in_cursor(
                            cursor,
                            target_session=t0,
                            cutoff=cutoff,
                            enforce_pit_clock=pit_flag,
                            tdx_only_fast_path=(not need_full),
                            include_m5_candidates=require_m5,
                            tdx_snapshot_cache=tdx_snapshot_cache,
                        )
                        member_oracle_by_pit[pit_flag] = (need_full, oracle)
                        return oracle

                    expected_target_keys = {
                        (obs_id, horizon)
                        for obs_id in target_outcome_observation_ids
                        for horizon in horizons
                    }
                    benchmark_expected["stock.formal_forward_target_outcomes"] = len(
                        expected_target_keys
                    )
                    actual_target = target_rows.get(t0, {})
                    if set(actual_target) != expected_target_keys:
                        benchmark_incomplete.append("TARGET_OUTCOME_KEYSET_INCOMPLETE")
                    for (obs_id, horizon), expected_endpoint in (
                        (key, endpoints[key[1]]) for key in expected_target_keys
                    ):
                        actual = actual_target.get((obs_id, horizon))
                        is_due = (
                            expected_endpoint is not None
                            and expected_endpoint <= cutoff
                        )
                        if actual is None:
                            continue
                        endpoint, quality, reasons = actual
                        if is_due and (
                            endpoint != expected_endpoint
                            or not _forward_output_is_complete(quality, reasons)
                        ):
                            benchmark_incomplete.append(
                                "TARGET_OUTCOME_DUE_KEY_NOT_MATURE"
                            )
                        if not is_due and not (
                            (endpoint is None and quality == "NOT_DUE")
                            or (
                                endpoint is not None
                                and endpoint > cutoff
                                and _forward_output_is_complete(quality, reasons)
                            )
                        ):
                            benchmark_incomplete.append(
                                "TARGET_OUTCOME_FUTURE_KEY_STATE_INVALID"
                            )

                    expected_scopes_by_observation: dict[int, set[tuple[str, str]]] = {
                        obs_id: set() for obs_id in benchmark_observation_ids
                    }
                    unfrozen_stock_rows = [
                        row
                        for row in t0_observations
                        if row[0] in benchmark_observation_ids
                        and row[3] == "STOCK"
                        and (
                            (row[0], "MARKET") not in frozen_ref_by_obs_kind
                            or (row[0], "PRIMARY_INDUSTRY")
                            not in frozen_ref_by_obs_kind
                            or (row[0], "SUPPORT_CONCEPT") not in frozen_ref_by_obs_kind
                        )
                    ]
                    unfrozen_stock_entity_ids = sorted(
                        {row[4] for row in unfrozen_stock_rows}
                    )
                    primary_industry_by_entity_pit: dict[
                        tuple[bool, str], list[tuple[str | None, str]]
                    ] = {}
                    support_ref_by_entity_pit: dict[tuple[bool, str], str] = {}
                    support_na_by_entity_pit: dict[tuple[bool, str], bool] = {}
                    if unfrozen_stock_entity_ids:
                        cursor.execute(
                            """SELECT target_entity_id,primary_industry_id,support_status,
                                      (recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
                               FROM stock.r03_sector_loo_support_facts
                               WHERE trade_date=%s AND trade_date<=%s AND board_kind='INDUSTRY'
                                 AND target_entity_id=ANY(%s::text[])
                               ORDER BY target_entity_id,primary_industry_id,support_status""",
                            (cutoff, t0, cutoff, unfrozen_stock_entity_ids),
                        )
                        for (
                            entity_id,
                            industry_id,
                            status,
                            within_pit,
                        ) in cursor.fetchall():
                            item = (
                                str(industry_id) if industry_id is not None else None,
                                str(status),
                            )
                            primary_industry_by_entity_pit.setdefault(
                                (False, str(entity_id)), []
                            ).append(item)
                            if bool(within_pit):
                                primary_industry_by_entity_pit.setdefault(
                                    (True, str(entity_id)), []
                                ).append(item)
                        cursor.execute(
                            """SELECT f.target_entity_id,f.algorithm_support_board_id,
                                      f.support_status,f.candidate_count,
                                      count(c.id)::bigint,
                                      count(*) FILTER (WHERE c.is_selected_support)::bigint,
                                      max(c.board_id) FILTER (WHERE c.is_selected_support),
                                      (f.recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
                               FROM stock.r03_sector_loo_support_facts f
                               LEFT JOIN stock.r03_sector_loo_candidate_facts c
                                 ON c.loo_fact_id=f.id
                               WHERE f.trade_date=%s AND f.trade_date<=%s AND f.board_kind='CONCEPT'
                                 AND f.target_entity_id=ANY(%s::text[])
                               GROUP BY f.id,f.target_entity_id,f.algorithm_support_board_id,
                                        f.support_status,f.candidate_count,f.recorded_at
                               ORDER BY f.target_entity_id""",
                            (cutoff, t0, cutoff, unfrozen_stock_entity_ids),
                        )
                        for (
                            entity_id,
                            support_id,
                            support_status,
                            expected_count,
                            actual_count,
                            selected_count,
                            selected_id,
                            within_pit,
                        ) in cursor.fetchall():
                            valid_selected = (
                                support_status == "SELECTED"
                                and support_id is not None
                                and expected_count is not None
                                and int(expected_count) == int(actual_count or 0)
                                and int(selected_count or 0) == 1
                                and str(selected_id) == str(support_id)
                            )
                            confirmed_na = (
                                support_status == "NA"
                                and expected_count is not None
                                and int(expected_count) == int(actual_count or 0)
                            )
                            for pit_flag in (
                                (False, True) if bool(within_pit) else (False,)
                            ):
                                support_ref_by_entity_pit[
                                    (pit_flag, str(entity_id))
                                ] = str(support_id) if valid_selected else "UNRESOLVED"
                                support_na_by_entity_pit[(pit_flag, str(entity_id))] = (
                                    confirmed_na
                                )

                    unfrozen_rotation_observations = [
                        row
                        for row in t0_observations
                        if row[0] in benchmark_observation_ids
                        and row[3] in {"INDUSTRY", "CONCEPT"}
                        and row[2].startswith("ROTATION_")
                        and (row[0], "SELF_BASKET") not in frozen_ref_by_obs_kind
                    ]
                    rotation_ids = sorted(
                        {
                            int(row[6])
                            for row in unfrozen_rotation_observations
                            if row[6] and row[6].isdigit()
                        }
                    )
                    rotation_key_by_id_pit: dict[
                        tuple[bool, int], tuple[str, str, str]
                    ] = {}
                    rotation_member_expected_by_scope_pit: dict[
                        tuple[bool, str, str], dict[str, tuple[Any, ...]] | None
                    ] = {}
                    if rotation_ids:
                        cursor.execute(
                            """SELECT e.id,e.episode_key,e.board_kind,e.board_id,
                                      e.frozen_member_count,b.entity_id,b.weight,b.p_price,
                                      (e.recorded_at < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai')) AS within_pit_clock
                               FROM stock.r03_sector_rotation_episodes e
                               LEFT JOIN stock.r03_sector_rotation_basket_members b
                                 ON b.episode_id=e.id
                               WHERE e.id=ANY(%s::bigint[]) AND e.t0_session=%s
                                 AND e.t0_session<=%s
                               ORDER BY e.id,b.entity_id""",
                            (cutoff, rotation_ids, t0, cutoff),
                        )
                        raw_rot_rows = cursor.fetchall()
                        needed_rot_pits = (
                            {row[8] != "H" for row in unfrozen_rotation_observations}
                            if raw_rot_rows
                            else set()
                        )
                        for pit_flag in needed_rot_pits:
                            # 存在匹配当前 T0 出生日的未冻结轮动篮子时，必须复用完整 oracle 核验成员映射与 T0 价格，
                            # 绝不能因无历史 TDX 快照而走 tdx_only_fast_path 用空映射假称已证无成员。
                            oracle = _get_member_oracle(pit_flag, require_full=True)
                            source_symbol_by_entity = {
                                entity_id: symbol
                                for symbol, entity_id in oracle[
                                    "entity_by_symbol"
                                ].items()
                            }
                            rot_rows_map: dict[str, list[tuple[Any, ...]]] = {}
                            rot_expected_counts: dict[str, int] = {}
                            for (
                                episode_id,
                                episode_key,
                                b_kind,
                                b_id,
                                frozen_count,
                                entity_id,
                                weight,
                                p_price,
                                within_pit,
                            ) in raw_rot_rows:
                                if pit_flag and not bool(within_pit):
                                    continue
                                key = str(episode_key)
                                rotation_key_by_id_pit[(pit_flag, int(episode_id))] = (
                                    key,
                                    str(b_kind),
                                    str(b_id),
                                )
                                rot_expected_counts[key] = int(frozen_count)
                                if entity_id is not None:
                                    rot_rows_map.setdefault(key, []).append(
                                        (str(entity_id), weight, p_price)
                                    )
                            for (
                                episode_key,
                                expected_count,
                            ) in rot_expected_counts.items():
                                rows = rot_rows_map.get(episode_key, [])
                                ref = f"ROTATION_EPISODE:{episode_key}"
                                if len(rows) != expected_count or len(
                                    {r[0] for r in rows}
                                ) != len(rows):
                                    rotation_member_expected_by_scope_pit[
                                        (pit_flag, "SELF_BASKET", ref)
                                    ] = None
                                    continue
                                expected_rows: dict[str, tuple[Any, ...]] = {}
                                weights: list[Fraction] = []
                                for entity_id, raw_weight, raw_p0 in rows:
                                    symbol = source_symbol_by_entity.get(entity_id)
                                    price_info = (
                                        oracle["tdx_t0_price_info"].get(symbol, {})
                                        if symbol
                                        else {}
                                    )
                                    try:
                                        weight = Fraction(str(raw_weight))
                                        p0 = Fraction(str(raw_p0))
                                    except (TypeError, ValueError, ZeroDivisionError):
                                        expected_rows = {}
                                        break
                                    if (
                                        not symbol
                                        or price_info.get("quality") != "OBSERVED"
                                        or price_info.get("p0") != p0
                                    ):
                                        expected_rows = {}
                                        break
                                    weights.append(weight)
                                    expected_rows[entity_id] = (
                                        symbol,
                                        p0.numerator,
                                        p0.denominator,
                                        "OBSERVED",
                                        price_info.get("coordinate_id"),
                                        str(
                                            price_info.get("coordinate_quality")
                                            or "UNKNOWN"
                                        ),
                                        price_info.get("capture_id"),
                                        weight.numerator,
                                        weight.denominator,
                                    )
                                rotation_member_expected_by_scope_pit[
                                    (pit_flag, "SELF_BASKET", ref)
                                ] = (
                                    expected_rows
                                    if expected_rows
                                    and sum(weights, Fraction()) == Fraction(1)
                                    else None
                                )

                    unfrozen_scope_pits: dict[tuple[str, str], set[bool]] = {}
                    confirmed_na_support_obs: set[int] = set()
                    unfrozen_support_unresolved_obs: set[int] = set()
                    for row in t0_observations:
                        (
                            obs_id,
                            enrollment_kind,
                            rule_id,
                            entity_type,
                            entity_id,
                            industry_id,
                            episode_id,
                            event_id,
                            time_lane,
                        ) = row
                        if obs_id not in benchmark_observation_ids:
                            continue
                        obs_pit = time_lane != "H"
                        if entity_type == "STOCK":
                            if (obs_id, "MARKET") in frozen_ref_by_obs_kind:
                                market_scope = (
                                    "MARKET",
                                    frozen_ref_by_obs_kind[(obs_id, "MARKET")],
                                )
                            else:
                                market_scope = ("MARKET", "MARKET_UNIVERSE")
                                unfrozen_scope_pits.setdefault(market_scope, set()).add(
                                    obs_pit
                                )
                            if (obs_id, "PRIMARY_INDUSTRY") in frozen_ref_by_obs_kind:
                                ind_scope = (
                                    "PRIMARY_INDUSTRY",
                                    frozen_ref_by_obs_kind[
                                        (obs_id, "PRIMARY_INDUSTRY")
                                    ],
                                )
                            else:
                                obs_member_oracle = _get_member_oracle(obs_pit)
                                expected_industry_id = obs_member_oracle[
                                    "verified_industry_by_entity"
                                ].get(entity_id)
                                if industry_id != expected_industry_id:
                                    benchmark_incomplete.append(
                                        "T0_PRIMARY_INDUSTRY_DOES_NOT_MATCH_LOO_SOURCE_FACT"
                                    )
                                ind_scope = (
                                    "PRIMARY_INDUSTRY",
                                    industry_id or "UNRESOLVED",
                                )
                                unfrozen_scope_pits.setdefault(ind_scope, set()).add(
                                    obs_pit
                                )
                            if (obs_id, "SUPPORT_CONCEPT") in frozen_ref_by_obs_kind:
                                con_scope = (
                                    "SUPPORT_CONCEPT",
                                    frozen_ref_by_obs_kind[(obs_id, "SUPPORT_CONCEPT")],
                                )
                            elif obs_id in frozen_confirmed_na_support_obs:
                                con_scope = ("SUPPORT_CONCEPT", "UNRESOLVED")
                                confirmed_na_support_obs.add(obs_id)
                            else:
                                sup_ref = support_ref_by_entity_pit.get(
                                    (obs_pit, entity_id), "UNRESOLVED"
                                )
                                con_scope = ("SUPPORT_CONCEPT", sup_ref)
                                unfrozen_scope_pits.setdefault(con_scope, set()).add(
                                    obs_pit
                                )
                                if sup_ref == "UNRESOLVED":
                                    if support_na_by_entity_pit.get(
                                        (obs_pit, entity_id), False
                                    ):
                                        confirmed_na_support_obs.add(obs_id)
                                    else:
                                        unfrozen_support_unresolved_obs.add(obs_id)
                            expected_scopes_by_observation[obs_id] = {
                                market_scope,
                                ind_scope,
                                con_scope,
                            }
                        elif entity_type in {"INDUSTRY", "CONCEPT"}:
                            if (obs_id, "SELF_BASKET") in frozen_ref_by_obs_kind:
                                self_scope = (
                                    "SELF_BASKET",
                                    frozen_ref_by_obs_kind[(obs_id, "SELF_BASKET")],
                                )
                            else:
                                if rule_id.startswith("ROTATION_"):
                                    rotation = (
                                        rotation_key_by_id_pit.get(
                                            (obs_pit, int(episode_id))
                                        )
                                        if episode_id and episode_id.isdigit()
                                        else None
                                    )
                                    if (
                                        rotation
                                        and rotation[0] == str(event_id)
                                        and rotation[1:]
                                        == (
                                            entity_type,
                                            entity_id.split(":", 1)[-1],
                                        )
                                    ):
                                        self_ref = f"ROTATION_EPISODE:{rotation[0]}"
                                    elif enrollment_kind == "DAILY_LANDMARK":
                                        # 后续DAILY_LANDMARK使用被观察板块当日T0完整M等权，与Producer一致。
                                        self_ref = f"{entity_type}:{entity_id.split(':', 1)[-1]}"
                                    else:
                                        self_ref = "ROTATION_UNRESOLVED"
                                else:
                                    self_ref = (
                                        f"{entity_type}:{entity_id.split(':', 1)[-1]}"
                                    )
                                self_scope = ("SELF_BASKET", self_ref)
                                unfrozen_scope_pits.setdefault(self_scope, set()).add(
                                    obs_pit
                                )
                            expected_scopes_by_observation[obs_id] = {self_scope}

                    benchmark_by_key: dict[
                        tuple[int, int, str, str],
                        tuple[date | None, int, str, int | None, int | None, list[str]],
                    ] = {}
                    scope_member_counts: dict[tuple[str, str], set[int]] = {}
                    for (
                        target_key,
                        horizon,
                        kind,
                        ref,
                        endpoint,
                        member_count,
                        quality,
                        cov_num,
                        cov_den,
                        reasons,
                    ) in benchmark_rows.get(t0, ()):
                        if horizon not in horizons:
                            benchmark_incomplete.append("BENCHMARK_HORIZON_INVALID")
                            continue
                        if not target_key.startswith("OBS:"):
                            benchmark_incomplete.append("BENCHMARK_TARGET_KEY_INVALID")
                            continue
                        try:
                            obs_id = int(target_key[4:])
                        except ValueError:
                            benchmark_incomplete.append("BENCHMARK_TARGET_KEY_INVALID")
                            continue
                        if obs_id not in benchmark_observation_ids:
                            continue
                        scope = (kind, ref)
                        benchmark_by_key[(obs_id, horizon, kind, ref)] = (
                            endpoint,
                            member_count,
                            quality,
                            cov_num,
                            cov_den,
                            reasons,
                        )
                        scope_member_counts.setdefault(scope, set()).add(member_count)

                    expected_benchmark_keys = {
                        (obs_id, horizon, kind, ref)
                        for obs_id, scopes in expected_scopes_by_observation.items()
                        for horizon in horizons
                        for kind, ref in scopes
                    }
                    benchmark_expected["stock.formal_forward_benchmarks"] = len(
                        expected_benchmark_keys
                    )
                    if set(benchmark_by_key) != expected_benchmark_keys:
                        benchmark_incomplete.append("BENCHMARK_KEYSET_INCOMPLETE")

                    non_pit_no_snapshot_cache: dict[tuple[str, str], bool] = {}

                    def _is_confirmed_honest_unknown_scope(
                        scope: tuple[str, str],
                    ) -> bool:
                        """核验独立 Oracle 已证无法冻结篮子的 scope 是否按合同诚实写入 0 成员与精确原因。"""
                        if scope in non_pit_no_snapshot_cache:
                            return non_pit_no_snapshot_cache[scope]
                        kind_s, ref_s = scope
                        if (
                            scope in frozen_valid_scopes
                            or t0_members_map.get(scope)
                            or benchmark_member_counts.get(t0, {}).get(scope, 0) != 0
                        ):
                            non_pit_no_snapshot_cache[scope] = False
                            return False
                        pit_flag = True in (unfrozen_scope_pits.get(scope) or {False})
                        oracle = _get_member_oracle(pit_flag)
                        expected_reasons: set[str] = set()
                        if kind_s == "MARKET":
                            if not oracle["universe_complete"] and oracle.get(
                                "upstream_progress_complete"
                            ):
                                expected_reasons = {"T0_RESEARCH_UNIVERSE_INCOMPLETE"}
                            elif (
                                oracle["universe_complete"]
                                and oracle.get("market_eligible") is False
                            ):
                                expected_reasons = {
                                    "COMPLETE_UNKNOWN_MARKET_BASKET_COVERAGE"
                                }
                            else:
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                        elif kind_s == "PRIMARY_INDUSTRY" and ref_s == "UNRESOLVED":
                            expected_reasons = {"T0_PRIMARY_INDUSTRY_UNKNOWN"}
                        elif kind_s == "SUPPORT_CONCEPT" and ref_s == "UNRESOLVED":
                            expected_reasons = {
                                "T0_LOO_CONFIRMED_NO_SUPPORT_CONCEPT",
                                "T0_LOO_SUPPORT_CONCEPT_UNKNOWN",
                                "T0_LOO_SUPPORT_CONCEPT_FACT_MISSING",
                                "T0_LOO_CANDIDATE_SET_MISSING",
                                "T0_LOO_CANDIDATE_SET_INCOMPLETE_OR_CONFLICTED",
                                "T0_SUPPORT_CONCEPT_NOT_SELECTED_OR_UNKNOWN",
                            }
                        elif kind_s in {
                            "SELF_BASKET",
                            "PRIMARY_INDUSTRY",
                            "SUPPORT_CONCEPT",
                        }:
                            if kind_s == "SELF_BASKET" and ref_s.startswith(
                                "ROTATION_EPISODE:"
                            ):
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                            board_key_tuple: tuple[str, str] | None = None
                            if kind_s == "PRIMARY_INDUSTRY":
                                board_key_tuple = ("INDUSTRY", ref_s)
                            elif kind_s == "SUPPORT_CONCEPT":
                                board_key_tuple = ("CONCEPT", ref_s)
                            else:
                                b_kind, sep, b_id = ref_s.partition(":")
                                if sep and b_kind in {"INDUSTRY", "CONCEPT"}:
                                    board_key_tuple = (b_kind, b_id)
                            exp_m = (
                                oracle["tdx_members_by_board"].get(board_key_tuple)
                                if board_key_tuple is not None
                                else None
                            )
                            if exp_m is not None:
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                            unavail_reason = (
                                oracle.get("tdx_board_unavailable_reason", {}).get(
                                    board_key_tuple
                                )
                                if board_key_tuple is not None
                                else None
                            )
                            if unavail_reason:
                                expected_reasons = {f"{kind_s}_{unavail_reason}"}
                            elif oracle.get("tdx_non_pit_only_confirmed") is True:
                                expected_reasons = {
                                    f"{kind_s}_NO_T0_EFFECTIVE_MEMBERSHIP_SNAPSHOT"
                                }
                            else:
                                non_pit_no_snapshot_cache[scope] = False
                                return False
                        else:
                            non_pit_no_snapshot_cache[scope] = False
                            return False

                        scope_rows = [
                            (h_val, row_val)
                            for (
                                _o_id,
                                h_val,
                                k_val,
                                r_val,
                            ), row_val in benchmark_by_key.items()
                            if k_val == kind_s and r_val == ref_s
                        ]
                        if not scope_rows:
                            non_pit_no_snapshot_cache[scope] = False
                            return False
                        all_honest = True
                        for h_val, (
                            ep_val,
                            mc_val,
                            q_val,
                            _cn,
                            _cd,
                            rs_val,
                        ) in scope_rows:
                            exp_ep = endpoints[h_val]
                            due_flag = exp_ep is not None and exp_ep <= cutoff
                            reason_set = {str(x) for x in (rs_val or ())}
                            if mc_val != 0 or not (reason_set & expected_reasons):
                                all_honest = False
                                break
                            if due_flag:
                                if ep_val != exp_ep or q_val != "UNKNOWN":
                                    all_honest = False
                                    break
                            else:
                                if ep_val is not None or q_val != "NOT_DUE":
                                    all_honest = False
                                    break
                        non_pit_no_snapshot_cache[scope] = all_honest
                        return all_honest

                    def _is_confirmed_non_pit_no_t0_snapshot_scope(
                        scope: tuple[str, str],
                    ) -> bool:
                        return _is_confirmed_honest_unknown_scope(scope)

                    rotation_unresolved_cache: dict[tuple[str, str], bool] = {}

                    def _is_confirmed_rotation_unresolved_scope(
                        scope: tuple[str, str],
                    ) -> bool:
                        if scope in rotation_unresolved_cache:
                            return rotation_unresolved_cache[scope]
                        if scope != ("SELF_BASKET", "ROTATION_UNRESOLVED"):
                            rotation_unresolved_cache[scope] = False
                            return False
                        if (
                            scope in frozen_valid_scopes
                            or t0_members_map.get(scope)
                            or benchmark_member_counts.get(t0, {}).get(scope, 0) != 0
                        ):
                            rotation_unresolved_cache[scope] = False
                            return False
                        scope_rows = [
                            (h_val, row_val)
                            for (
                                _o_id,
                                h_val,
                                k_val,
                                r_val,
                            ), row_val in benchmark_by_key.items()
                            if (k_val, r_val) == scope
                        ]
                        if not scope_rows:
                            rotation_unresolved_cache[scope] = False
                            return False
                        all_honest = True
                        for h_val, (
                            ep_val,
                            mc_val,
                            q_val,
                            _cn,
                            _cd,
                            rs_val,
                        ) in scope_rows:
                            exp_ep = endpoints[h_val]
                            due_flag = exp_ep is not None and exp_ep <= cutoff
                            reason_set = {str(x) for x in (rs_val or ())}
                            if (
                                mc_val != 0
                                or "T0_ROTATION_EPISODE_ID_MISSING_OR_AMBIGUOUS"
                                not in reason_set
                            ):
                                all_honest = False
                                break
                            if due_flag:
                                if ep_val != exp_ep or q_val != "UNKNOWN":
                                    all_honest = False
                                    break
                            else:
                                if ep_val is not None or q_val != "NOT_DUE":
                                    all_honest = False
                                    break
                        rotation_unresolved_cache[scope] = all_honest
                        return all_honest

                    for (obs_id, horizon, kind, ref), (
                        endpoint,
                        _member_count,
                        quality,
                        _cov_num,
                        _cov_den,
                        reasons,
                    ) in benchmark_by_key.items():
                        expected_endpoint = endpoints[horizon]
                        is_due = (
                            expected_endpoint is not None
                            and expected_endpoint <= cutoff
                        )
                        if is_due and (
                            endpoint != expected_endpoint
                            or (
                                not _forward_output_is_complete(
                                    quality, reasons, benchmark_kind=kind
                                )
                                and not (
                                    quality == "UNKNOWN"
                                    and (
                                        _is_confirmed_non_pit_no_t0_snapshot_scope(
                                            (kind, ref)
                                        )
                                        or _is_confirmed_rotation_unresolved_scope(
                                            (kind, ref)
                                        )
                                    )
                                )
                            )
                        ):
                            benchmark_incomplete.append("BENCHMARK_DUE_KEY_NOT_MATURE")
                        if not is_due and not (
                            (endpoint is None and quality == "NOT_DUE")
                            or (
                                endpoint is not None
                                and endpoint > cutoff
                                and _forward_output_is_complete(
                                    quality, reasons, benchmark_kind=kind
                                )
                            )
                        ):
                            benchmark_incomplete.append(
                                "BENCHMARK_FUTURE_KEY_STATE_INVALID"
                            )

                    def _expected_member_fields(
                        member: Mapping[str, Any] | tuple[Any, ...],
                    ) -> tuple[Any, ...]:
                        if isinstance(member, tuple):
                            return member
                        p0 = member.get("p0")
                        if member.get("p0_quality") != "OBSERVED":
                            p0 = None
                        p0_pair = (
                            (p0.numerator, p0.denominator)
                            if isinstance(p0, Fraction)
                            else (None, None)
                        )
                        weight = member.get("weight")
                        weight_pair = (
                            (weight.numerator, weight.denominator)
                            if isinstance(weight, Fraction)
                            else (None, None)
                        )
                        return (
                            member.get("source_symbol"),
                            *p0_pair,
                            str(member.get("p0_quality") or "UNKNOWN"),
                            member.get("coordinate_id"),
                            str(member.get("coordinate_quality") or "UNKNOWN"),
                            member.get("price_source_capture_id"),
                            *weight_pair,
                        )

                    scopes_to_verify = (
                        {
                            scope
                            for scopes in expected_scopes_by_observation.values()
                            for scope in scopes
                        }
                        | set(scope_member_counts)
                        | set(t0_members_map)
                    )
                    member_oracle_complete = True
                    independent_member_total = 0
                    for scope in sorted(scopes_to_verify):
                        counts = scope_member_counts.get(scope, set())
                        if counts and len(counts) != 1:
                            benchmark_incomplete.append(
                                "BENCHMARK_T0_MEMBER_COUNT_CONFLICT"
                            )
                        actual_member_count = benchmark_member_counts.get(t0, {}).get(
                            scope, 0
                        )
                        if (
                            t0,
                            scope[0],
                            scope[1],
                        ) in duplicate_benchmark_member_scopes:
                            benchmark_incomplete.append(
                                "BENCHMARK_FIXED_MEMBER_DUPLICATE_ENTITY_KEY"
                            )
                        actual_members = t0_members_map.get(scope, {})
                        if (
                            scope in frozen_valid_scopes
                            and scope not in unfrozen_scope_pits
                        ):
                            # 已合法冻结的基准成员集：后继到期校验独立PG成员结构完整性、P0 齐备性与汇总计数一致。
                            if not _frozen_members_structurally_valid(
                                scope[0], actual_members
                            ):
                                benchmark_incomplete.append(
                                    "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                                )
                            t0_suspended = suspended_symbols_by_t0.get(t0, ())
                            active_p0_quals = [
                                m[3]
                                for m in actual_members.values()
                                if str(m[0]) not in t0_suspended
                            ]
                            if not frozen_benchmark_members_have_complete_p0(
                                active_p0_quals
                            ):
                                benchmark_incomplete.append(
                                    "BENCHMARK_FROZEN_MEMBER_T0_PRICE_INCOMPLETE"
                                )
                            if counts and next(iter(counts)) != actual_member_count:
                                benchmark_incomplete.append(
                                    "BENCHMARK_SUMMARY_MEMBER_COUNT_DIFFERS_FROM_INDEPENDENT_SET"
                                )
                            independent_member_total += actual_member_count
                            continue

                        scope_pits = unfrozen_scope_pits.get(scope) or {False}
                        # B4: 只要未冻结scope包含L/LATE观察，必须按严格PIT核验，绝不借H非PIT证据冒充L。
                        pit_for_scope = True in scope_pits
                        member_oracle = _get_member_oracle(pit_for_scope)
                        if scope == ("MARKET", "MARKET_UNIVERSE"):
                            if not member_oracle["universe_complete"]:
                                if not _is_confirmed_honest_unknown_scope(scope):
                                    benchmark_incomplete.append(
                                        "T0_MARKET_MEMBER_EXPECTED_ID_SET_UNVERIFIABLE"
                                    )
                                    expected_members = None
                                else:
                                    expected_members = None
                            else:
                                expected_members = member_oracle.get("market_members")
                        elif scope[0] == "PRIMARY_INDUSTRY":
                            expected_members = member_oracle[
                                "tdx_members_by_board"
                            ].get(("INDUSTRY", scope[1]))
                        elif scope[0] == "SUPPORT_CONCEPT":
                            if scope[1] == "UNRESOLVED":
                                expected_members = (
                                    {}
                                    if (
                                        confirmed_na_support_obs
                                        and not unfrozen_support_unresolved_obs
                                    )
                                    else None
                                )
                            else:
                                expected_members = member_oracle[
                                    "tdx_members_by_board"
                                ].get(("CONCEPT", scope[1]))
                        elif scope[0] == "SELF_BASKET":
                            expected_members = (
                                rotation_member_expected_by_scope_pit.get(
                                    (pit_for_scope, scope[0], scope[1])
                                )
                            )
                            if expected_members is None and not scope[1].startswith(
                                "ROTATION_EPISODE:"
                            ):
                                board_kind, separator, board_id = scope[1].partition(
                                    ":"
                                )
                                if separator and board_kind in {"INDUSTRY", "CONCEPT"}:
                                    expected_members = member_oracle[
                                        "tdx_members_by_board"
                                    ].get((board_kind, board_id))
                        else:
                            expected_members = None
                        if expected_members is None:
                            if _is_confirmed_non_pit_no_t0_snapshot_scope(
                                scope
                            ) or _is_confirmed_rotation_unresolved_scope(scope):
                                continue
                            member_oracle_complete = False
                            if scope[0] == "MARKET":
                                benchmark_incomplete.append(
                                    "MARKET_MEMBER_KEYSET_NOT_INDEPENDENTLY_REBUILT"
                                )
                            elif scope[0] == "SELF_BASKET":
                                benchmark_incomplete.append(
                                    "SELF_BASKET_MEMBER_KEYSET_NOT_INDEPENDENTLY_REBUILT"
                                )
                            else:
                                benchmark_incomplete.append(
                                    "STOCK_SECTOR_REFERENCE_MEMBER_KEYSET_NOT_INDEPENDENTLY_REBUILT"
                                )
                        else:
                            expected_fields = {
                                str(entity_id): _expected_member_fields(member)
                                for entity_id, member in expected_members.items()
                            }
                            if set(actual_members) != set(expected_fields):
                                benchmark_incomplete.append(
                                    f"{scope[0]}_MEMBER_ENTITY_KEYSET_MISMATCH"
                                )
                            if actual_member_count != len(expected_fields):
                                benchmark_incomplete.append(
                                    "BENCHMARK_FIXED_MEMBER_KEYSET_INCOMPLETE"
                                )
                            expected_cap_ids_for_scope = sorted(
                                {
                                    int(v[6])
                                    for v in expected_fields.values()
                                    if type(v[6]) is int and v[6] > 0
                                }
                            )
                            rebased_cap_ids_for_scope: set[int] = set()
                            if expected_cap_ids_for_scope:
                                cursor.execute(
                                    """SELECT capture_id
                                       FROM stock.source_captures
                                       WHERE capture_id=ANY(%s::bigint[])
                                         AND parser_contract='BAOSTOCK_EX_DIVIDEND_QFQ_REBASE_R1'""",
                                    (expected_cap_ids_for_scope,),
                                )
                                rebased_cap_ids_for_scope = {
                                    int(r[0]) for r in cursor.fetchall()
                                }
                            for entity_id in set(actual_members) & set(expected_fields):
                                actual = actual_members[entity_id]
                                actual_p0 = (
                                    _fast_fraction_pair(actual[1], actual[2])
                                    if actual[1] is not None and actual[2] is not None
                                    else (
                                        None
                                        if actual[1] is None and actual[2] is None
                                        else "INVALID"
                                    )
                                )
                                actual_weight = (
                                    _fast_fraction_pair(actual[7], actual[8])
                                    if actual[7] is not None and actual[8] is not None
                                    else None
                                )
                                expected = expected_fields[entity_id]
                                expected_p0 = (
                                    _fast_fraction_pair(expected[1], expected[2])
                                    if expected[1] is not None
                                    and expected[2] is not None
                                    else (
                                        None
                                        if expected[1] is None and expected[2] is None
                                        else "INVALID"
                                    )
                                )
                                expected_weight = (
                                    _fast_fraction_pair(expected[7], expected[8])
                                    if expected[7] is not None
                                    and expected[8] is not None
                                    else None
                                )
                                # 合法供应方除权换基后，原 T0 冻结成员表严格保留旧 T0 p0 与旧捕获 ID 不得篡改；
                                # 只要证券、权重与原冻结观测质量有效且当前 PG 捕获为合法换基捕获，即合法放行原冻结证据。
                                supplier_rebased_frozen_member = (
                                    actual[0] == expected[0]
                                    and actual[7:9] == expected[7:9]
                                    and actual_weight == expected_weight
                                    and actual[3] == "OBSERVED"
                                    and isinstance(actual_p0, Fraction)
                                    and actual_p0 > 0
                                    and expected[3] == "OBSERVED"
                                    and type(expected[6]) is int
                                    and expected[6] in rebased_cap_ids_for_scope
                                    and actual[6] != expected[6]
                                )
                                if not supplier_rebased_frozen_member and (
                                    actual[0] != expected[0]
                                    or actual[1:3] != expected[1:3]
                                    or actual[3:7] != expected[3:7]
                                    or actual_p0 != expected_p0
                                    or actual[7:9] != expected[7:9]
                                    or actual_weight != expected_weight
                                ):
                                    benchmark_incomplete.append(
                                        f"{scope[0]}_MEMBER_P0_COORDINATE_OR_WEIGHT_MISMATCH"
                                    )
                            independent_member_total += len(expected_fields)
                            if counts and next(iter(counts)) != len(expected_fields):
                                benchmark_incomplete.append(
                                    "BENCHMARK_SUMMARY_MEMBER_COUNT_DIFFERS_FROM_INDEPENDENT_SET"
                                )
                    benchmark_expected["stock.formal_forward_benchmark_members"] = (
                        independent_member_total if member_oracle_complete else -1
                    )

                    if any(
                        obs_id not in m5_observation_ids for obs_id in controls_by_obs
                    ):
                        benchmark_incomplete.append(
                            "M5_CONTROL_PRESENT_FOR_NON_STOCK_OBSERVATION"
                        )
                    if cohort_status != "AVAILABLE":
                        benchmark_incomplete.append(
                            cohort_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE"
                        )
                    unfrozen_m5_obs_ids = sorted(m5_observation_ids - frozen_m5_obs_ids)
                    expected_control_rows = sum(
                        len(controls_by_obs[obs_id]) for obs_id in frozen_m5_obs_ids
                    )
                    m5_oracle_complete = cohort_status == "AVAILABLE"
                    if unfrozen_m5_obs_ids:
                        from stock_a.domain.formal_forward_benchmarks import (
                            M5Candidate,
                            match_m5_controls_for_t0,
                        )

                        cursor.execute(
                            """SELECT id,rule_id,entity_id,source_symbol,
                                      t0_p0_numerator,t0_p0_denominator,t0_p0_quality,
                                      t0_rps20_num,t0_rps20_den,t0_rps20_quality,
                                      t0_pos60_num,t0_pos60_den,t0_pos60_quality,
                                      t0_amt20_num,t0_amt20_den,t0_amt20_quality,
                                      t0_industry_id,t0_board_type,t0_is_st,t0_safety_gate_passed,
                                      t0_industry_quality,t0_board_quality,t0_is_st_quality,
                                      t0_safety_gate_quality,time_lane
                               FROM stock.formal_research_observations
                               WHERE t0_session=%s AND entity_type='STOCK'
                                 AND id=ANY(%s::bigint[])
                               ORDER BY id""",
                            (t0, unfrozen_m5_obs_ids),
                        )
                        target_inputs_by_id = {
                            int(row[0]): row for row in cursor.fetchall()
                        }

                        def _fraction_pair(
                            num: Any, den: Any, quality: str
                        ) -> Fraction | None:
                            if quality != "OBSERVED" or num is None or den is None:
                                return None
                            return _fast_fraction_pair(num, den)

                        def _potential_unknown_m5_candidate(
                            target: M5Candidate,
                            candidate: M5Candidate,
                            *,
                            industry_snapshot_present: bool = False,
                        ) -> bool:
                            if (
                                candidate.entity_id == target.entity_id
                                or candidate.rule_state == "TRUE"
                            ):
                                return False
                            if candidate.safety_gate_passed is False:
                                return False
                            if (
                                target.board_type is not None
                                and candidate.board_type is not None
                                and candidate.board_type != target.board_type
                            ):
                                return False
                            if (
                                target.is_st is not None
                                and candidate.is_st is not None
                                and candidate.is_st != target.is_st
                            ):
                                return False
                            if (
                                target.industry_id is not None
                                and candidate.industry_id is not None
                                and candidate.industry_id != target.industry_id
                            ):
                                return False
                            if (
                                industry_snapshot_present
                                and target.industry_id is not None
                                and candidate.industry_id is None
                            ):
                                return False
                            if candidate.p0 is not None and candidate.p0 <= 0:
                                return False
                            if candidate.amt20 is not None and candidate.amt20 <= 0:
                                return False
                            if target.rps20 is not None and candidate.rps20 is not None:
                                if abs(candidate.rps20 - target.rps20) > Fraction(10):
                                    return False
                            if target.pos60 is not None and candidate.pos60 is not None:
                                if abs(candidate.pos60 - target.pos60) > Fraction(1, 5):
                                    return False
                            if (
                                target.amt20 is not None
                                and target.amt20 > 0
                                and candidate.amt20 is not None
                                and candidate.amt20 > 0
                            ):
                                ratio = candidate.amt20 / target.amt20
                                if ratio < Fraction(1, 2) or ratio > Fraction(2):
                                    return False
                            return (
                                candidate.rule_state != "FALSE"
                                or candidate.safety_gate_passed is not True
                                or candidate.board_type is None
                                or candidate.is_st is None
                                or candidate.industry_id is None
                                or candidate.p0 is None
                                or candidate.rps20 is None
                                or candidate.pos60 is None
                                or candidate.amt20 is None
                            )

                        def _observation_matches_source_candidate(
                            observation: tuple[Any, ...], candidate: Mapping[str, Any]
                        ) -> bool:
                            (
                                _obs_id,
                                _rule_id,
                                _entity_id,
                                _symbol,
                                p0_num,
                                p0_den,
                                p0_quality,
                                rps_num,
                                rps_den,
                                rps_quality,
                                pos_num,
                                pos_den,
                                pos_quality,
                                amt_num,
                                amt_den,
                                amt_quality,
                                industry_id,
                                board_type,
                                is_st,
                                safety,
                                industry_quality,
                                board_quality,
                                is_st_quality,
                                safety_quality,
                                _time_lane,
                            ) = observation
                            target_values = {
                                "p0": _fraction_pair(p0_num, p0_den, str(p0_quality)),
                                "rps20": _fraction_pair(
                                    rps_num, rps_den, str(rps_quality)
                                ),
                                "pos60": _fraction_pair(
                                    pos_num, pos_den, str(pos_quality)
                                ),
                                "amt20": _fraction_pair(
                                    amt_num, amt_den, str(amt_quality)
                                ),
                                "industry_id": (
                                    str(industry_id)
                                    if industry_quality in {"OBSERVED", "NON_PIT"}
                                    and industry_id is not None
                                    else None
                                ),
                                "board_type": (
                                    str(board_type)
                                    if board_quality == "OBSERVED"
                                    and board_type is not None
                                    else None
                                ),
                                "is_st": is_st if is_st_quality == "OBSERVED" else None,
                                "safety_gate_passed": (
                                    safety if safety_quality == "OBSERVED" else None
                                ),
                            }
                            qualities_match = (
                                (p0_quality == "OBSERVED")
                                == (candidate["p0_quality"] == "OBSERVED")
                                and (rps_quality == "OBSERVED")
                                == (candidate["rps20_quality"] == "OBSERVED")
                                and (pos_quality == "OBSERVED")
                                == (candidate["pos60_quality"] == "OBSERVED")
                                and (amt_quality == "OBSERVED")
                                == (candidate["amt20_quality"] == "OBSERVED")
                                and (industry_quality in {"OBSERVED", "NON_PIT"})
                                == (
                                    candidate["industry_quality"]
                                    in {"OBSERVED", "NON_PIT"}
                                )
                                and (board_quality == "OBSERVED")
                                == (candidate["board_quality"] == "OBSERVED")
                                and (is_st_quality == "OBSERVED")
                                == (candidate["is_st_quality"] == "OBSERVED")
                                and (safety_quality == "OBSERVED")
                                == (candidate["safety_quality"] == "OBSERVED")
                            )
                            return (
                                candidate["rule_state"] == "TRUE"
                                and qualities_match
                                and all(
                                    target_values[field] == candidate[field]
                                    for field in target_values
                                )
                            )

                        candidate_pool_by_pit_rule: dict[
                            tuple[bool, str], list[Any]
                        ] = {}
                        for obs_id in unfrozen_m5_obs_ids:
                            actual_rows = controls_by_obs.get(obs_id, ())
                            target_row = target_inputs_by_id.get(obs_id)
                            expected_rows: list[tuple[Any, ...]] | None = None
                            target_identity_valid = True
                            if target_row is None:
                                m5_oracle_complete = False
                                benchmark_incomplete.append(
                                    "M5_TARGET_OBSERVATION_INPUTS_MISSING"
                                )
                                continue
                            obs_pit = str(target_row[24]) != "H"
                            member_oracle = _get_member_oracle(obs_pit)
                            if cohort_status == "AVAILABLE" and bool(
                                member_oracle["universe_complete"]
                            ):
                                member_oracle = _get_member_oracle(
                                    obs_pit, require_m5=True
                                )
                            obs_m5_oracle_ok = _m5_control_candidate_oracle_complete(
                                stock_observation_ids=(obs_id,),
                                universe_complete=bool(
                                    member_oracle["universe_complete"]
                                ),
                                m5_inputs_complete=bool(
                                    member_oracle.get("m5_inputs_complete")
                                ),
                                cohort_status=cohort_status,
                            )
                            if not obs_m5_oracle_ok:
                                # 若因当日存在未映射身份股导致研究总体未闭合，但上游进度完整且 Cohort 可用，
                                # 按 §11.9 生产端必须诚实落单行 (0, None, None, 'UNKNOWN', 0, None, None)。
                                if (
                                    not member_oracle["universe_complete"]
                                    and bool(
                                        member_oracle.get("upstream_progress_complete")
                                    )
                                    and cohort_status == "AVAILABLE"
                                ):
                                    expected_rows = [
                                        (0, None, None, "UNKNOWN", 0, None, None)
                                    ]
                                    actual_normalized_u: list[tuple[Any, ...]] = [
                                        (
                                            row[0],
                                            str(row[1]) if row[1] is not None else None,
                                            str(row[2]) if row[2] is not None else None,
                                            row[3],
                                            row[4],
                                            _fraction_pair(row[5], row[6], "OBSERVED")
                                            if row[5] is not None and row[6] is not None
                                            else None,
                                            _fraction_pair(row[7], row[8], "OBSERVED")
                                            if row[7] is not None and row[8] is not None
                                            else None,
                                        )
                                        for row in actual_rows
                                    ]
                                    if actual_normalized_u != expected_rows:
                                        benchmark_incomplete.append(
                                            "M5_CONTROL_RANK_ID_SYMBOL_DISTANCE_WEIGHT_OR_STATUS_MISMATCH"
                                        )
                                    expected_control_rows += len(expected_rows)
                                    continue
                                m5_oracle_complete = False
                                benchmark_incomplete.append(
                                    "M5_CANDIDATE_UNIVERSE_OR_STABLE_INPUTS_NOT_INDEPENDENTLY_REBUILT"
                                )
                                continue
                            (
                                _target_id,
                                rule_id,
                                target_entity_id,
                                target_symbol,
                                p0_num,
                                p0_den,
                                p0_quality,
                                rps_num,
                                rps_den,
                                rps_quality,
                                pos_num,
                                pos_den,
                                pos_quality,
                                amt_num,
                                amt_den,
                                amt_quality,
                                target_industry,
                                target_board,
                                target_is_st,
                                target_safety,
                                target_industry_quality,
                                target_board_quality,
                                target_is_st_quality,
                                target_safety_quality,
                                _obs_lane,
                            ) = target_row
                            target_entity_id = str(target_entity_id)
                            target_symbol = str(target_symbol or "")
                            if (
                                member_oracle["entity_by_symbol"].get(target_symbol)
                                != target_entity_id
                            ):
                                m5_oracle_complete = False
                                target_identity_valid = False
                                benchmark_incomplete.append(
                                    "M5_TARGET_STABLE_IDENTITY_NOT_VERIFIED"
                                )
                            verified_industry = member_oracle[
                                "verified_industry_by_entity"
                            ].get(target_entity_id)
                            industry_id = (
                                str(target_industry)
                                if target_industry_quality in {"OBSERVED", "NON_PIT"}
                                and target_industry is not None
                                and verified_industry == str(target_industry)
                                else None
                            )
                            target = M5Candidate(
                                entity_id=target_entity_id,
                                source_symbol=target_symbol,
                                rule_state="TRUE",
                                safety_gate_passed=(
                                    target_safety
                                    if target_safety_quality == "OBSERVED"
                                    else None
                                ),
                                board_type=(
                                    str(target_board)
                                    if target_board_quality == "OBSERVED"
                                    and target_board is not None
                                    else None
                                ),
                                is_st=(
                                    target_is_st
                                    if target_is_st_quality == "OBSERVED"
                                    else None
                                ),
                                industry_id=industry_id,
                                p0=_fraction_pair(p0_num, p0_den, str(p0_quality)),
                                rps20=_fraction_pair(
                                    rps_num, rps_den, str(rps_quality)
                                ),
                                pos60=_fraction_pair(
                                    pos_num, pos_den, str(pos_quality)
                                ),
                                amt20=_fraction_pair(
                                    amt_num, amt_den, str(amt_quality)
                                ),
                            )
                            source_target = member_oracle[
                                "m5_evaluation_candidates"
                            ].get((str(rule_id), target_entity_id))
                            target_features_match = (
                                source_target is not None
                                and source_target["source_symbol"] == target_symbol
                                and _observation_matches_source_candidate(
                                    target_row, source_target
                                )
                            )
                            if not target_features_match:
                                m5_oracle_complete = False
                                target_identity_valid = False
                                benchmark_incomplete.append(
                                    "M5_TARGET_FEATURES_DIFFER_FROM_INDEPENDENT_SOURCE_CANDIDATE"
                                )
                            pool_key = (obs_pit, str(rule_id))
                            candidate_pool = candidate_pool_by_pit_rule.get(pool_key)
                            if candidate_pool is None:
                                candidate_pool = [
                                    M5Candidate(
                                        **{
                                            field: candidate[field]
                                            for field in (
                                                "entity_id",
                                                "source_symbol",
                                                "rule_state",
                                                "safety_gate_passed",
                                                "board_type",
                                                "is_st",
                                                "industry_id",
                                                "p0",
                                                "rps20",
                                                "pos60",
                                                "amt20",
                                            )
                                        }
                                    )
                                    for (
                                        candidate_rule,
                                        _entity,
                                    ), candidate in member_oracle[
                                        "m5_evaluation_candidates"
                                    ].items()
                                    if candidate_rule == str(rule_id)
                                ]
                                candidate_pool_by_pit_rule[pool_key] = candidate_pool
                            obs_ind_snapshot_present = bool(
                                member_oracle.get("industry_snapshot_present")
                            )
                            kernel_match = match_m5_controls_for_t0(
                                target, candidate_pool
                            )
                            if any(
                                _potential_unknown_m5_candidate(
                                    target,
                                    candidate,
                                    industry_snapshot_present=obs_ind_snapshot_present,
                                )
                                for candidate in candidate_pool
                            ):
                                kernel_match = {
                                    "match_status": "UNKNOWN",
                                    "match_k": 0,
                                    "controls": [],
                                }
                            match_status = str(kernel_match["match_status"])
                            match_k = int(kernel_match["match_k"])
                            if match_status == "MATCHED":
                                expected_rows = [
                                    (
                                        int(control["rank"]),
                                        str(control["entity_id"]),
                                        str(control["source_symbol"]),
                                        match_status,
                                        match_k,
                                        control["distance"],
                                        control["weight"],
                                    )
                                    for control in kernel_match["controls"]
                                ]
                            else:
                                expected_rows = [
                                    (0, None, None, match_status, match_k, None, None)
                                ]
                            if not target_identity_valid:
                                expected_rows = None
                            if expected_rows is None:
                                benchmark_incomplete.append(
                                    "M5_CONTROL_MEMBER_IDS_NOT_INDEPENDENTLY_REBUILT_FROM_T0_CANDIDATES"
                                )
                                continue
                            actual_normalized: list[tuple[Any, ...]] = []
                            for row in actual_rows:
                                (
                                    rank,
                                    entity_id,
                                    symbol,
                                    status,
                                    match_k,
                                    dist_num,
                                    dist_den,
                                    weight_num,
                                    weight_den,
                                ) = row
                                distance = (
                                    _fraction_pair(dist_num, dist_den, "OBSERVED")
                                    if dist_num is not None and dist_den is not None
                                    else None
                                )
                                weight = (
                                    _fraction_pair(weight_num, weight_den, "OBSERVED")
                                    if weight_num is not None and weight_den is not None
                                    else None
                                )
                                actual_normalized.append(
                                    (
                                        rank,
                                        str(entity_id)
                                        if entity_id is not None
                                        else None,
                                        str(symbol) if symbol is not None else None,
                                        status,
                                        match_k,
                                        distance,
                                        weight,
                                    )
                                )
                            if actual_normalized != expected_rows:
                                benchmark_incomplete.append(
                                    "M5_CONTROL_RANK_ID_SYMBOL_DISTANCE_WEIGHT_OR_STATUS_MISMATCH"
                                )
                            expected_control_rows += len(expected_rows)
                    benchmark_expected["stock.formal_m5_matched_controls"] = (
                        expected_control_rows if m5_oracle_complete else -1
                    )

                    expected_m5_keys = {
                        (obs_id, horizon, variant)
                        for obs_id in m5_observation_ids
                        for horizon in due
                        for variant in variants
                    }
                    actual_m5 = m5_rows.get(t0, {})
                    actual_stock_m5 = {
                        key for key in actual_m5 if key[0] in m5_observation_ids
                    }
                    non_stock_m5 = {
                        key for key in actual_m5 if key[0] not in m5_observation_ids
                    }
                    actual_due_m5 = {key for key in actual_stock_m5 if key[1] in due}
                    actual_invalid_m5 = {
                        key
                        for key in actual_stock_m5
                        if key[1] not in horizons or key[2] not in variants
                    }
                    later_mature_m5 = {
                        key
                        for key in actual_stock_m5
                        if key[1] in horizons
                        and key[1] not in due
                        and key[2] in variants
                        and _forward_output_is_complete(
                            actual_m5[key][0], actual_m5[key][1]
                        )
                    }
                    actual_invalid_later_m5 = {
                        key
                        for key in actual_stock_m5
                        if key[1] in horizons
                        and key[1] not in due
                        and key[2] in variants
                        and key not in later_mature_m5
                    }
                    if (
                        actual_due_m5 != expected_m5_keys
                        or non_stock_m5
                        or actual_invalid_m5
                        or actual_invalid_later_m5
                    ):
                        benchmark_incomplete.append("M5_OUTCOME_KEYSET_INCOMPLETE")
                    for obs_id, horizon, _variant in expected_m5_keys:
                        outcome = actual_m5.get((obs_id, horizon, _variant))
                        is_due = (
                            endpoints[horizon] is not None
                            and endpoints[horizon] <= cutoff
                        )
                        quality = outcome[0] if outcome is not None else None
                        reasons = outcome[1] if outcome is not None else ()
                        if (
                            quality is None
                            or (
                                is_due
                                and not _forward_output_is_complete(quality, reasons)
                            )
                            or (not is_due and quality != "NOT_DUE")
                        ):
                            benchmark_incomplete.append(
                                "M5_OUTCOME_MATURITY_SCOPE_INCOMPLETE"
                            )
                    benchmark_expected["stock.formal_m5_control_outcomes"] = len(
                        expected_m5_keys
                    ) + len(later_mature_m5)

                structure_obs_ids = all_observation_ids
                expected_structure_keys = {
                    (obs_id, horizon)
                    for obs_id in structure_obs_ids
                    for horizon, endpoint in due.items()
                    if endpoint <= cutoff
                }
                actual_structure = structure_rows.get(t0, {})
                actual_due_structure = {
                    key
                    for key in actual_structure
                    if key[0] in structure_obs_ids and key[1] in due
                }
                invalid_structure_keys = {
                    key
                    for key in actual_structure
                    if key[0] not in structure_obs_ids or key[1] not in horizons
                }
                later_mature_structure = {
                    key
                    for key in actual_structure
                    if key[0] in structure_obs_ids
                    and key[1] in horizons
                    and key[1] not in due
                    and actual_structure.get(key) != "NOT_DUE"
                }
                invalid_later_structure = {
                    key
                    for key in actual_structure
                    if key[0] in structure_obs_ids
                    and key[1] in horizons
                    and key[1] not in due
                    and key not in later_mature_structure
                }
                if (
                    actual_due_structure != expected_structure_keys
                    or invalid_structure_keys
                    or invalid_later_structure
                    or any(
                        actual_structure.get(key) == "NOT_DUE"
                        for key in expected_structure_keys
                    )
                ):
                    structure_incomplete.append("STRUCTURE_DUE_KEYSET_INCOMPLETE")
                if cohort_status != "AVAILABLE":
                    structure_incomplete.append(
                        cohort_reason or "FORMAL_COHORT_UPSTREAM_NOT_COMPLETE"
                    )
                structure_expected["stock.formal_structure_first_events"] = len(
                    expected_structure_keys
                ) + len(later_mature_structure)

                if benchmark_incomplete:
                    chunk_benchmark_work.append(t0)
                if structure_incomplete and due:
                    chunk_structure_work.append(t0)
                chunk_by_session[t0.isoformat()] = {
                    "due_horizons": tuple(sorted(due)),
                    "observation_count": len(all_observation_ids),
                    "benchmark_observation_count": len(benchmark_observation_ids),
                    "cohort_status": cohort_status,
                    "cohort_reason": cohort_reason,
                    "formal_benchmark_m5_complete": not benchmark_incomplete,
                    "formal_benchmark_m5_reason_codes": sorted(
                        set(benchmark_incomplete)
                    ),
                    "formal_benchmark_m5_expected_rows": benchmark_expected,
                    "formal_structure_events_complete": not structure_incomplete,
                    "formal_structure_events_reason_codes": sorted(
                        set(structure_incomplete)
                    ),
                    "formal_structure_events_expected_rows": structure_expected,
                    "empty_scope_unmapped_stock_count": unknown_stock_scope_rows,
                    "empty_scope_unknown_evaluation_count": unknown_cohort_evaluation_rows,
                }
            bw_set = set(chunk_benchmark_work)
            sw_set = set(chunk_structure_work)
            for day_item in chunk_days:
                chunk_results.append(
                    (
                        day_item,
                        day_item in bw_set,
                        day_item in sw_set,
                        chunk_by_session[day_item.isoformat()],
                    )
                )
            return chunk_results

        if len(t0_list) >= 4:
            num_workers = min(4, len(t0_list))
            day_buckets: list[list[date]] = [[] for _ in range(num_workers)]
            for idx_d, day_d in enumerate(t0_list):
                day_buckets[idx_d % num_workers].append(day_d)

            def _run_t0_bucket(
                days_part: list[date],
            ) -> list[tuple[date, bool, bool, dict[str, Any]]]:
                with source_raw._transaction(
                    config, write=False, statement_timeout_ms=90000
                ) as (_w_conn, w_cur, _w_id):
                    return _eval_t0_chunk(days_part, w_cur)

            per_day_out: dict[date, tuple[bool, bool, dict[str, Any]]] = {}
            with ThreadPoolExecutor(max_workers=num_workers) as pool:
                for part_res in pool.map(_run_t0_bucket, [b for b in day_buckets if b]):
                    for day_item, is_bw, is_sw, payload_item in part_res:
                        per_day_out[day_item] = (is_bw, is_sw, payload_item)
            for day_item in t0_list:
                is_bw, is_sw, payload_item = per_day_out[day_item]
                if is_bw:
                    benchmark_work.append(day_item)
                if is_sw:
                    structure_work.append(day_item)
                by_session[day_item.isoformat()] = payload_item
        else:
            for day_item, is_bw, is_sw, payload_item in _eval_t0_chunk(t0_list, cursor):
                if is_bw:
                    benchmark_work.append(day_item)
                if is_sw:
                    structure_work.append(day_item)
                by_session[day_item.isoformat()] = payload_item
        result = {
            "status": "AVAILABLE",
            "formal_benchmark_m5_work_sessions": tuple(benchmark_work),
            "formal_structure_events_work_sessions": tuple(structure_work),
            "by_session": by_session,
            "database_write_attempted": False,
        }
        return result
