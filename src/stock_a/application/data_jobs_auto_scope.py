"""自动日更范围判定与计划补全（M01）。

从 application/data_jobs.py（原 DataJobCoordinator._compute_auto_daily_scope 与 _complete_plan）
按真实职责迁出，保持唯一实现，严格单向依赖 data_jobs_planning / data_jobs_sources / data_jobs_price_stage。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any

from stock_a.application.data_jobs_errors import (
    DataJobError,
    _ALL_BASE_MODULES,
    _ALL_RESEARCH_MODULES,
    _ALL_SOURCE_MODULES,
    _ALL_SOURCE_MODULES_ORDERED,
    _CLEANUP_OPERATIONS,
    _LIMIT_RESEARCH_STAGE_TABLES,
    _MAX_PRICE_HISTORY_SESSIONS,
    _MAX_SESSION_COUNT,
    _MODULES,
    _MODULE_DIRECT_DOWNSTREAM,
    _MODULE_ORDER,
    _OPERATIONS,
    _R03_TABLE_BY_MODULE,
    _STAGE_LABELS,
    _STAGE_ORDER,
    _STAGE_TABLES,
    _UNCOORDINATED_RESEARCH_CONSUMERS,
)
from stock_a.application.data_jobs_planning import (
    _apply_fill_missing_completed_no_change,
    _blocked_plan,
    _canonical_formal_cohort_rule_ids,
    _canonical_observation_rule_ids,
    _forward_path_dependency_status,
    _job_request_key,
    _load_official_sessions,
    _module_output_sessions,
    _parse_session,
    _positive_integer,
    _preview_unplanned_r03_invalidation,
    _price_coordinate_versions,
    _request_fields,
    _summarize_planned_stages,
    build_data_job_plan,
    recent_official_sessions,
    resolve_downstream_modules,
    select_session_windows,
)
from stock_a.application.data_jobs_price_stage import (
    _check_baostock_prices_window_complete,
)
from stock_a.application.data_jobs_recovery import (
    _append_formal_cohort_rule_units,
    _unit,
)
from stock_a.application.data_jobs_sources import (
    _check_baostock_market_indices_complete,
    _check_baostock_universe_complete,
    _check_tdx_sector_members_complete,
    _missing_baostock_market_index_sessions,
    _resolve_authorized_source_window,
    _selected_source_modules,
)
from stock_a.research.entry import _load_calendar
from stock_a.storage.postgres import business_reset as business_reset_pg
from stock_a.storage.postgres import data_jobs as data_job_pg
from stock_a.storage.postgres.source_raw import has_applied_migration


def _r03_stale_missing_metric_days(
    config: Mapping[str, Any],
    *,
    check_days: Sequence[date],
    official_sessions: Sequence[date],
    official_idx: Mapping[date, int],
) -> tuple[set[str], set[str]]:
    """仅识别上游 t-3/t-1 在旧 R03 之后补齐/修订且存在真实非空指标、导致旧 R03 缺 dq5/bd1 的日期。

    短窗口下合法历史不足导致的 dq5/breadth_delta1 全未知不视为过时，避免重复补缺无意义重算。
    """
    if not check_days:
        return set(), set()
    from stock_a.storage.postgres import source_raw as _r03_raw_pg

    t1_by_day: dict[date, date] = {}
    t3_by_day: dict[date, date] = {}
    for d in check_days:
        pos = official_idx.get(d, -1)
        if pos >= 1:
            t1_by_day[d] = official_sessions[pos - 1]
        if pos >= 3:
            t3_by_day[d] = official_sessions[pos - 3]
    all_t1 = sorted(set(t1_by_day.values()))
    all_t3 = sorted(set(t3_by_day.values()))
    all_prog_days = sorted(set(check_days) | set(all_t1) | set(all_t3))

    with _r03_raw_pg._transaction(config, write=False) as (_conn, cur, _scope):
        cur.execute(
            """
            SELECT trade_date,
                   count(*) FILTER (WHERE dq5 IS NOT NULL)::bigint,
                   count(*) FILTER (WHERE breadth_delta1 IS NOT NULL)::bigint
            FROM stock.r03_sector_native_day_facts
            WHERE trade_date = ANY(%s::date[])
            GROUP BY trade_date
            """,
            (list(check_days),),
        )
        known_counts = {
            td: (int(dq5_c or 0), int(bd1_c or 0))
            for td, dq5_c, bd1_c in cur.fetchall()
        }
        zero_dq5_days = [d for d in check_days if known_counts.get(d, (0, 0))[0] == 0]
        zero_bd1_days = [d for d in check_days if known_counts.get(d, (0, 0))[1] == 0]
        if not zero_dq5_days and not zero_bd1_days:
            return set(), set()

        cur.execute(
            """
            SELECT stage_code, target_session, MAX(completed_at)
            FROM stock.data_job_progress
            WHERE target_session = ANY(%s::date[])
              AND stage_code IN ('R03_SECTOR_NATIVE', 'CORE_PROFILE', 'CROSS_SECTION')
              AND status IN ('COMPLETED', 'ALREADY_COMPLETE')
              AND completed_at IS NOT NULL
            GROUP BY stage_code, target_session
            """,
            (all_prog_days,),
        )
        completed_at_map = {
            (str(st), td): ts for st, td, ts in cur.fetchall() if ts is not None
        }
        t3_has_rps5: set[date] = set()
        if zero_dq5_days and all_t3:
            cur.execute(
                """
                SELECT target_session
                FROM stock.source_cross_section_day_facts
                WHERE target_session = ANY(%s::date[])
                  AND rps5 IS NOT NULL
                GROUP BY target_session
                """,
                (all_t3,),
            )
            t3_has_rps5 = {r[0] for r in cur.fetchall()}
        t1_has_ma20: set[date] = set()
        if zero_bd1_days and all_t1:
            cur.execute(
                """
                SELECT target_session
                FROM stock.source_symbol_price_profiles
                WHERE target_session = ANY(%s::date[])
                  AND ma20 IS NOT NULL
                GROUP BY target_session
                """,
                (all_t1,),
            )
            t1_has_ma20 = {r[0] for r in cur.fetchall()}

    stale_dq5: set[str] = set()
    for d in zero_dq5_days:
        t3_d = t3_by_day.get(d)
        if t3_d is None or t3_d not in t3_has_rps5:
            continue
        r03_ts = completed_at_map.get(("R03_SECTOR_NATIVE", d))
        up_ts = max(
            (
                ts
                for ts in (
                    completed_at_map.get(("CORE_PROFILE", t3_d)),
                    completed_at_map.get(("CROSS_SECTION", t3_d)),
                )
                if ts is not None
            ),
            default=None,
        )
        if up_ts is not None and (r03_ts is None or up_ts > r03_ts):
            stale_dq5.add(d.isoformat())

    stale_bd1: set[str] = set()
    for d in zero_bd1_days:
        t1_d = t1_by_day.get(d)
        if t1_d is None or t1_d not in t1_has_ma20:
            continue
        r03_ts = completed_at_map.get(("R03_SECTOR_NATIVE", d))
        up_ts = completed_at_map.get(("CORE_PROFILE", t1_d))
        if up_ts is not None and (r03_ts is None or up_ts > r03_ts):
            stale_bd1.add(d.isoformat())

    return stale_dq5, stale_bd1


def compute_auto_daily_scope(
    coordinator,
    *,
    coverage: Mapping[str, Any],
    official_sessions: Sequence[date],
    target: date,
    cutoff: date | None = None,
) -> dict[str, Any]:
    """基于官方日历、合法初始化请求范围、各独立来源覆盖、模块完成水位与到期后继，自动求取日更范围。"""
    scope_cutoff = cutoff or coordinator.research_cutoff
    eligible = [d for d in official_sessions if d <= target]
    if not eligible:
        return {
            "kind": "NOT_INITIALIZED",
            "target_session": target.isoformat(),
            "reason": "没有截止内官方交易会话。",
        }
    capture_versions, _ = _price_coordinate_versions(coverage, cutoff=scope_cutoff)
    complete_price_days = {
        sess
        for sess, coords in capture_versions.items()
        if "RAW_UNADJUSTED" in coords and "FORWARD_ADJUSTED" in coords
    }
    any_price_days = {
        sess
        for sess, coords in capture_versions.items()
        if "RAW_UNADJUSTED" in coords or "FORWARD_ADJUSTED" in coords
    }
    completed_by_mod = coverage.get("completed_sessions_by_module")
    if not isinstance(completed_by_mod, Mapping):
        watermarks = data_job_pg.read_module_completion_watermarks(
            coordinator.config, cutoff=scope_cutoff, fast_plan_mode=True
        )
        completed_by_mod = watermarks.get("completed_sessions_by_module", {})

    # 仅以实时 PG 实测完成水位为准，避免旧 coverage 快照掩盖真实缺口
    def _mod_done(mod_key: str) -> set[str]:
        return set(completed_by_mod.get(mod_key, ()))

    core_done = _mod_done("CORE_PROFILE")
    d0_done = _mod_done("D0")
    _warmup_only_mods = {
        "CORE_PROFILE",
        "CROSS_SECTION",
        "D0",
        "SEED",
        "STATIC_RESEARCH",
        "PRICE_LIMITS",
        "LIMIT_UP_LADDER",
    }
    formal_biz_done_union: set[str] = set()
    all_biz_done_union: set[str] = set()
    for mod in (*_ALL_BASE_MODULES, *_ALL_RESEARCH_MODULES):
        done_mod_days = _mod_done(mod)
        all_biz_done_union.update(done_mod_days)
        if mod not in _warmup_only_mods:
            formal_biz_done_union.update(done_mod_days)

    # 复用现役 stock.data_jobs 中的合法初始化请求范围，确保已知请求首日未完成但后日完成时不被排除
    req_base_anchors: list[date] = []
    req_biz_anchors: list[date] = []
    recent_init_jobs = data_job_pg.read_recent_jobs(
        coordinator.config, limit=20, mode="INITIALIZE"
    )
    for init_job in recent_init_jobs:
        if not isinstance(init_job, Mapping):
            continue
        if init_job.get("operation") in _CLEANUP_OPERATIONS:
            continue
        raw_t = init_job.get("target_session")
        job_target = (
            raw_t
            if isinstance(raw_t, date)
            else (date.fromisoformat(str(raw_t)) if raw_t else None)
        )
        if job_target is None or job_target > target:
            continue
        eligible_to_job = [d for d in eligible if d <= job_target]
        if not eligible_to_job:
            continue
        sel_mods = list(init_job.get("selected_modules") or ())
        mod_cnts = list(init_job.get("module_output_session_counts") or ())
        if "BAOSTOCK_PRICES" in sel_mods:
            hist_cnt = int(init_job.get("history_session_count") or 0)
            if hist_cnt > 0:
                req_base_anchors.append(
                    eligible_to_job[-min(len(eligible_to_job), hist_cnt)]
                )
        _warmup_expanded_mods = {
            "CORE_PROFILE",
            "CROSS_SECTION",
            "D0",
            "SEED",
            "STATIC_RESEARCH",
            "PRICE_LIMITS",
            "LIMIT_UP_LADDER",
        }
        formal_biz_cnts = [
            int(mod_cnts[idx])
            for idx, mod in enumerate(sel_mods)
            if mod not in _ALL_SOURCE_MODULES
            and mod not in _warmup_expanded_mods
            and idx < len(mod_cnts)
            and isinstance(mod_cnts[idx], int)
            and mod_cnts[idx] > 0
        ]
        biz_cnts = formal_biz_cnts or [
            int(mod_cnts[idx])
            for idx, mod in enumerate(sel_mods)
            if mod not in _ALL_SOURCE_MODULES
            and idx < len(mod_cnts)
            and isinstance(mod_cnts[idx], int)
            and mod_cnts[idx] > 0
        ]
        if biz_cnts:
            biz_span = max(biz_cnts)
            req_biz_anchors.append(
                eligible_to_job[-min(len(eligible_to_job), biz_span)]
            )

    base_anchor_candidates: list[date] = list(req_base_anchors)
    for s in any_price_days:
        d = date.fromisoformat(s)
        if d <= target:
            base_anchor_candidates.append(d)
    biz_anchor_candidates_dates: list[date] = list(req_biz_anchors)
    biz_fact_days_for_anchor = (
        formal_biz_done_union
        if (formal_biz_done_union or req_biz_anchors)
        else (d0_done or core_done or all_biz_done_union)
    )
    for s in biz_fact_days_for_anchor:
        d = date.fromisoformat(s)
        if d <= target:
            biz_anchor_candidates_dates.append(d)

    if not base_anchor_candidates and not biz_anchor_candidates_dates:
        return {
            "kind": "NOT_INITIALIZED",
            "target_session": target.isoformat(),
            "base_coverage": coordinator._contiguous_coverage(
                eligible, set(), anchor_start=None, target=target
            ),
            "business_coverage": coordinator._contiguous_coverage(
                eligible, set(), anchor_start=None, target=target
            ),
            "reason": "尚未完成数据初始化；请先在“数据初始化”菜单完成基础与业务数据初始化。",
        }

    base_anchor = min(base_anchor_candidates) if base_anchor_candidates else None
    biz_anchor = (
        min(biz_anchor_candidates_dates) if biz_anchor_candidates_dates else None
    )
    if biz_anchor is None:
        return {
            "kind": "NOT_INITIALIZED",
            "target_session": target.isoformat(),
            "base_coverage": coordinator._contiguous_coverage(
                eligible,
                complete_price_days,
                anchor_start=base_anchor,
                target=target,
            ),
            "business_coverage": coordinator._contiguous_coverage(
                eligible, set(), anchor_start=None, target=target
            ),
            "reason": "当前仅存在基础行情数据，尚未初始化系统业务数据；请先在“数据初始化”菜单初始化系统业务数据。",
        }
    if base_anchor is None:
        base_anchor = biz_anchor

    base_expected_days = [d for d in eligible if base_anchor <= d <= target]
    px_window_check = _check_baostock_prices_window_complete(
        coordinator.config,
        sessions=base_expected_days,
        cutoff=scope_cutoff,
        preloaded_price_versions=coverage.get("price_coordinate_versions"),
    )
    verified_price_days = {
        iso
        for iso, ok in px_window_check.get("session_complete_by_day", {}).items()
        if ok
    }
    base_cov = coordinator._contiguous_coverage(
        eligible, verified_price_days, anchor_start=base_anchor, target=target
    )
    biz_expected_days = [d for d in eligible if biz_anchor <= d <= target]
    biz_expected_isos = [d.isoformat() for d in biz_expected_days]

    # 独立检查各必需来源（价格双坐标、基本资料/名称、逐日名录、启用指数、TDX 行业/GN 快照）
    missing_base_days = set(base_cov["missing_sessions"])
    univ_check = _check_baostock_universe_complete(
        coordinator.config,
        sessions=base_expected_days,
        cutoff=scope_cutoff,
    )
    needed_univ_days = sorted(
        d.isoformat()
        for d in base_expected_days
        if not univ_check.get("directory_complete_by_day", {}).get(d.isoformat(), False)
    )
    basic_needed = (not bool(univ_check.get("basic_complete"))) or (
        not bool(univ_check.get("display_names_complete"))
    )
    missing_index_days = [
        d.isoformat()
        for d in _missing_baostock_market_index_sessions(
            coordinator.config, sessions=base_expected_days
        )
    ]
    from stock_a.application.source_sector_pulse import (
        resolve_source_sector_snapshot_pair,
        resolve_source_sector_snapshot_pairs_by_session,
    )
    from stock_a.storage.postgres.sector_pulse_facts import (
        read_stored_sector_pulse_capture_ids_by_session,
        read_stored_sector_pulse_snapshots_by_session,
    )

    tdx_pair = resolve_source_sector_snapshot_pair(coordinator.config)
    tdx_needed = not _check_tdx_sector_members_complete(
        coordinator.config,
        target_session=target,
        cutoff=scope_cutoff,
        sector_pair=tdx_pair,
        preloaded_watermarks=coverage,
    )
    qfq_price_days = {
        sess
        for sess, coords in capture_versions.items()
        if "FORWARD_ADJUSTED" in coords
    } | verified_price_days
    eligible_idx_by_day = {d: idx for idx, d in enumerate(eligible)}
    pulse_check_days: set[date] = set(biz_expected_days)
    for d in biz_expected_days:
        d_idx = eligible_idx_by_day.get(d, -1)
        if d_idx > 0:
            pulse_check_days.add(eligible[d_idx - 1])
    stored_pulse_snaps = read_stored_sector_pulse_snapshots_by_session(
        coordinator.config, sessions=sorted(pulse_check_days)
    )
    resolved_pulse_snaps = resolve_source_sector_snapshot_pairs_by_session(
        coordinator.config,
        sorted(pulse_check_days),
        stored_snapshots=stored_pulse_snaps,
    )
    stored_pulse_captures = read_stored_sector_pulse_capture_ids_by_session(
        coordinator.config, sessions=biz_expected_days
    )
    px_ep_caps: dict[str, int] = {
        str(k): int(v)
        for k, v in (
            px_window_check.get("endpoint_capture_ids_by_session") or {}
        ).items()
        if type(v) is int and v > 0
    }
    for pv_item in coverage.get("price_coordinate_versions") or ():
        if (
            isinstance(pv_item, Mapping)
            and pv_item.get("price_coordinate") == "FORWARD_ADJUSTED"
        ):
            pv_day = str(pv_item.get("session_date") or "")
            pv_cap = pv_item.get("source_capture_id")
            if not (type(pv_cap) is int and pv_cap > 0):
                pv_cap = pv_item.get("scope_capture_id")
            if (
                pv_day
                and pv_day not in px_ep_caps
                and type(pv_cap) is int
                and pv_cap > 0
            ):
                px_ep_caps[pv_day] = pv_cap
    stale_pulse_capture_days: set[str] = set()
    for d in biz_expected_days:
        d_iso = d.isoformat()
        expected_qfq_cap = px_ep_caps.get(d_iso)
        stored_caps = stored_pulse_captures.get(d)
        if (
            type(expected_qfq_cap) is int
            and expected_qfq_cap > 0
            and stored_caps
            and stored_caps != {expected_qfq_cap}
        ):
            stale_pulse_capture_days.add(d_iso)

    # 检查每个业务模块在 [biz_anchor, target] 的缺失日
    missing_by_module: dict[str, set[str]] = {}
    fully_complete_biz_days = set(biz_expected_isos)
    sector_transition_boundary_sessions: dict[str, str] = {}
    for mod in (*_ALL_BASE_MODULES, *_ALL_RESEARCH_MODULES):
        done_set = _mod_done(mod)
        if mod == "FOCUS_FORMAL":
            # FOCUS_RESEARCH_CONTEXT（冻结规则评价与T0早期板内观察）挂在 FOCUS_FORMAL 输出日期下执行，
            # 两者任一未完成或被标为 STALE 时均须纳入 FOCUS_FORMAL 待补齐集合。
            done_set = done_set & _mod_done("FOCUS_RESEARCH_CONTEXT")
        if mod in {"FORWARD_PATH", "SECTOR_FOLLOWUP", "FORMAL_STRUCTURE_EVENTS"}:
            expected_for_mod = {
                d.isoformat()
                for idx, d in enumerate(eligible)
                if biz_anchor <= d <= target and idx + 1 < len(eligible)
            }
        elif mod == "SECTOR_TRANSITION":
            expected_for_mod = set()
            for d in biz_expected_days:
                d_iso = d.isoformat()
                if d_iso in done_set:
                    expected_for_mod.add(d_iso)
                    continue
                d_idx = eligible_idx_by_day.get(d, -1)
                if d_idx < 24:
                    sector_transition_boundary_sessions[d_iso] = (
                        "CALENDAR_LOOKBACK_BOUNDARY"
                    )
                    continue
                prev_d = eligible[d_idx - 1]
                warmup_window = eligible[d_idx - 24 : d_idx]
                if any(
                    w_day < base_anchor and w_day.isoformat() not in qfq_price_days
                    for w_day in warmup_window
                ):
                    sector_transition_boundary_sessions[d_iso] = (
                        "PRIOR_SESSION_OUTSIDE_INITIALIZED_BASE_SCOPE"
                    )
                    continue
                prev_snap_pair = stored_pulse_snaps.get(
                    prev_d
                ) or resolved_pulse_snaps.get(prev_d.isoformat())
                curr_snap_pair = stored_pulse_snaps.get(d) or resolved_pulse_snaps.get(
                    d_iso
                )
                if (
                    (not tdx_needed or d < target)
                    and prev_snap_pair is not None
                    and curr_snap_pair is not None
                    and prev_snap_pair != curr_snap_pair
                ):
                    sector_transition_boundary_sessions[d_iso] = (
                        "ADJACENT_SNAPSHOT_INCOMPARABLE"
                    )
                    continue
                expected_for_mod.add(d_iso)
        elif mod == "FEP_BASELINE":
            # FEP_BASELINE 由下方 inspect_fep_baseline_scope_completeness 按完整 biz_expected_days 核验
            missing_by_module[mod] = set()
            continue
        else:
            expected_for_mod = set(biz_expected_isos)
        mod_missing = expected_for_mod - done_set
        if mod == "SECTOR_PULSE" and stale_pulse_capture_days:
            mod_missing |= stale_pulse_capture_days & expected_for_mod
        elif mod == "SECTOR_FOLLOWUP" and stale_pulse_capture_days:
            mod_missing |= stale_pulse_capture_days & expected_for_mod
        missing_by_module[mod] = mod_missing
        fully_complete_biz_days -= mod_missing

    biz_missing_from_base = {
        d for d in missing_base_days if d >= biz_anchor.isoformat()
    }
    eligible_iso_list = [d.isoformat() for d in eligible]
    eligible_pos = {iso: i for i, iso in enumerate(eligible_iso_list)}

    stateful_modules = {
        "LIMIT_UP_LADDER",
        "MARKET_INDICES_ENV",
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "D2_LIFECYCLE",
        "FORMAL_FOCUS",
        "OBSERVATION_SEGMENTS",
    }
    adjacent_modules = {
        "D0",
        "SECTOR_TRANSITION",
        "RPS_PULSE_GROUPS",
    }
    module_sessions: dict[str, list[str]] = {}
    for mod in (*_ALL_BASE_MODULES, *_ALL_RESEARCH_MODULES):
        mod_days = set(missing_by_module.get(mod, set())) | biz_missing_from_base
        if mod in adjacent_modules and biz_missing_from_base:
            for m_iso in list(biz_missing_from_base):
                pos = eligible_pos.get(m_iso)
                if pos is not None and pos + 1 < len(eligible_iso_list):
                    nxt = eligible_iso_list[pos + 1]
                    if nxt in biz_expected_isos:
                        mod_days.add(nxt)
        if mod in stateful_modules and mod_days:
            earliest_gap = min(mod_days)
            for iso in biz_expected_isos:
                if iso >= earliest_gap:
                    mod_days.add(iso)
        module_sessions[mod] = sorted(mod_days)

    # A02：市场宽度(r03_formal_market_breadth_facts)补齐/更新 → 自动联动 MARKET_INDICES_ENV 当日及滞回后继
    mkt_breadth_scheduled = {
        iso
        for iso in module_sessions.get("MARKET_BREADTH", ())
        if iso in biz_expected_isos
    }
    stale_env_breadth_days: set[str] = set(mkt_breadth_scheduled)
    if biz_expected_days:
        try:
            from stock_a.storage.postgres.source_raw import (
                _transaction as _env_chk_tx,
            )

            with _env_chk_tx(
                coordinator.config, write=False, statement_timeout_ms=10000
            ) as (_conn, _chk_cur, _):
                _chk_cur.execute(
                    """
                    SELECT b.trade_date
                    FROM stock.r03_formal_market_breadth_facts b
                    LEFT JOIN stock.source_market_environment_day_facts e
                      ON e.target_session = b.trade_date
                    WHERE b.trade_date = ANY(%s::date[])
                      AND b.status = 'OBSERVED'
                      AND (
                          e.target_session IS NULL
                          OR e.breadth_source_kind IS DISTINCT FROM 'FORMAL_UNIVERSE'
                          OR e.breadth_axis = 'UNKNOWN'
                      )
                    """,
                    (list(biz_expected_days),),
                )
                for (td_val,) in _chk_cur.fetchall():
                    if isinstance(td_val, date):
                        stale_env_breadth_days.add(td_val.isoformat())
        except Exception:  # noqa: BLE001
            pass
    if stale_env_breadth_days:
        earliest_env_day = min(stale_env_breadth_days)
        env_cascade = {
            iso for iso in biz_expected_isos if iso >= earliest_env_day
        } | stale_env_breadth_days
        module_sessions["MARKET_INDICES_ENV"] = sorted(
            set(module_sessions.get("MARKET_INDICES_ENV", ())) | env_cascade
        )

    # A02-3 / T18-A04：核查已完成的 R03_SECTOR_NATIVE 对应 t-1/t-3 合法预热端点是否缺失，
    # 或历史仍残留已正式排除的非题材GN板块/行数与进度失配
    r03_native_done = _mod_done("R03_SECTOR_NATIVE")
    r03_existing_check_days = [
        d for d in biz_expected_days if d.isoformat() in r03_native_done
    ]
    r03_stale_dq5_days, r03_stale_bd1_days = _r03_stale_missing_metric_days(
        coordinator.config,
        check_days=r03_existing_check_days,
        official_sessions=eligible,
        official_idx=eligible_idx_by_day,
    )
    r03_dep_recompute_days: set[str] = set()
    if r03_existing_check_days:
        try:
            from stock_a.sources.tdx.sector_members import (
                EXCLUDED_NON_CONCEPT_GN_BOARD_IDS,
            )
            from stock_a.storage.postgres.source_raw import (
                _transaction as _r03_chk_tx,
            )

            with _r03_chk_tx(
                coordinator.config, write=False, statement_timeout_ms=10000
            ) as (_conn, _r03_cur, _):
                _r03_cur.execute(
                    """
                    SELECT DISTINCT trade_date
                    FROM stock.r03_sector_native_day_facts
                    WHERE trade_date = ANY(%s::date[])
                      AND board_kind = 'CONCEPT'
                      AND board_id = ANY(%s::text[])
                    """,
                    (
                        list(r03_existing_check_days),
                        sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS),
                    ),
                )
                for (td_val,) in _r03_cur.fetchall():
                    if isinstance(td_val, date):
                        r03_dep_recompute_days.add(td_val.isoformat())
                # A03：即使表内已无排除 GN 残留，也必须核验实际板块键集/行数与
                # data_job_progress(expected_rows/verified_rows) 及绑定合法 TDX 目录一致
                _r03_cur.execute(
                    """
                    SELECT trade_date,
                           array_agg(DISTINCT (board_kind || ':' || board_id) ORDER BY (board_kind || ':' || board_id))
                    FROM stock.r03_sector_native_day_facts
                    WHERE trade_date = ANY(%s::date[])
                    GROUP BY trade_date
                    """,
                    (list(r03_existing_check_days),),
                )
                actual_r03_keys_by_day: dict[date, set[str]] = {
                    td_val: {str(k) for k in (keys_arr or ())}
                    for td_val, keys_arr in _r03_cur.fetchall()
                    if isinstance(td_val, date)
                }
                _r03_cur.execute(
                    """
                    SELECT DISTINCT ON (target_session)
                           target_session,
                           expected_rows,
                           verified_rows,
                           industry_snapshot_id,
                           concept_snapshot_id
                    FROM stock.data_job_progress
                    WHERE target_session = ANY(%s::date[])
                      AND business_table = 'stock.r03_sector_native_day_facts'
                      AND status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                    ORDER BY target_session, completed_at DESC NULLS LAST, updated_at DESC NULLS LAST, job_id DESC
                    """,
                    (list(r03_existing_check_days),),
                )
                prog_by_day: dict[date, tuple[Any, ...]] = {}
                snap_ids_to_check: set[int] = set()
                for row_p in _r03_cur.fetchall():
                    td_p = row_p[0]
                    if isinstance(td_p, date):
                        prog_by_day[td_p] = row_p
                        for sid_val in (row_p[3], row_p[4]):
                            if type(sid_val) is int and sid_val > 0:
                                snap_ids_to_check.add(sid_val)
                catalog_keys_by_snap: dict[tuple[int, str], set[str]] = {}
                if snap_ids_to_check:
                    _r03_cur.execute(
                        """
                        SELECT snapshot_id, board_kind, board_native_id
                        FROM stock.tdx_sector_catalog
                        WHERE snapshot_id = ANY(%s::bigint[])
                          AND NOT (board_kind = 'CONCEPT' AND board_native_id = ANY(%s::text[]))
                        """,
                        (
                            sorted(snap_ids_to_check),
                            sorted(EXCLUDED_NON_CONCEPT_GN_BOARD_IDS),
                        ),
                    )
                    for s_id, b_kind, b_id in _r03_cur.fetchall():
                        catalog_keys_by_snap.setdefault(
                            (int(s_id), str(b_kind)), set()
                        ).add(f"{b_kind}:{b_id}")
                for chk_day in r03_existing_check_days:
                    actual_keys = actual_r03_keys_by_day.get(chk_day, set())
                    actual_cnt = len(actual_keys)
                    prog_row = prog_by_day.get(chk_day)
                    if prog_row is None or actual_cnt <= 0:
                        r03_dep_recompute_days.add(chk_day.isoformat())
                        continue
                    _td_p, exp_r, ver_r, ind_sid, con_sid = prog_row
                    if (
                        exp_r is None
                        or ver_r is None
                        or int(exp_r) != actual_cnt
                        or int(ver_r) != actual_cnt
                    ):
                        r03_dep_recompute_days.add(chk_day.isoformat())
                        continue
                    if (
                        type(ind_sid) is int
                        and ind_sid > 0
                        and type(con_sid) is int
                        and con_sid > 0
                    ):
                        expected_cat_keys = catalog_keys_by_snap.get(
                            (ind_sid, "INDUSTRY"), set()
                        ) | catalog_keys_by_snap.get((con_sid, "CONCEPT"), set())
                        if expected_cat_keys and actual_keys != expected_cat_keys:
                            r03_dep_recompute_days.add(chk_day.isoformat())
        except Exception:  # noqa: BLE001
            pass
    r03_missing_core_endpoints: set[str] = set()
    r03_missing_cs_d0_endpoints: set[str] = set()
    for d in r03_existing_check_days:
        d_iso = d.isoformat()
        d_idx = eligible_idx_by_day.get(d, -1)
        t1_d = eligible[d_idx - 1] if d_idx >= 1 else None
        t3_d = eligible[d_idx - 3] if d_idx >= 3 else None
        if t1_d is not None and t1_d >= base_anchor:
            t1_iso = t1_d.isoformat()
            if t1_iso not in core_done:
                r03_missing_core_endpoints.add(t1_iso)
                r03_dep_recompute_days.add(d_iso)
            elif d_iso in r03_stale_bd1_days:
                r03_dep_recompute_days.add(d_iso)
            if t1_iso not in _mod_done("CROSS_SECTION"):
                r03_missing_cs_d0_endpoints.add(t1_iso)
                r03_dep_recompute_days.add(d_iso)
            if t1_iso not in d0_done:
                r03_missing_cs_d0_endpoints.add(t1_iso)
                r03_dep_recompute_days.add(d_iso)
        if t3_d is not None and t3_d >= base_anchor:
            t3_iso = t3_d.isoformat()
            if t3_iso not in core_done:
                r03_missing_core_endpoints.add(t3_iso)
                r03_dep_recompute_days.add(d_iso)
            elif d_iso in r03_stale_dq5_days:
                r03_dep_recompute_days.add(d_iso)
    if r03_missing_core_endpoints:
        module_sessions["CORE_PROFILE"] = sorted(
            set(module_sessions.get("CORE_PROFILE", ())) | r03_missing_core_endpoints
        )
        module_sessions["CROSS_SECTION"] = sorted(
            set(module_sessions.get("CROSS_SECTION", ())) | r03_missing_core_endpoints
        )
    if r03_missing_cs_d0_endpoints:
        for _ep_mod in ("CROSS_SECTION", "D0"):
            module_sessions[_ep_mod] = sorted(
                set(module_sessions.get(_ep_mod, ())) | r03_missing_cs_d0_endpoints
            )
    if r03_dep_recompute_days:
        min_r03_dep = min(r03_dep_recompute_days)
        stateful_after = {
            iso for iso in biz_expected_isos if iso >= min_r03_dep
        } | r03_dep_recompute_days
        for _r03_m in ("R03_SECTOR_OVERLAP", "R03_SECTOR_LOO"):
            module_sessions[_r03_m] = sorted(
                set(module_sessions.get(_r03_m, ())) | r03_dep_recompute_days
            )
        for _st_m in ("R03_SECTOR_NATIVE", "R03_SECTOR_ROTATION", "D2_LIFECYCLE"):
            module_sessions[_st_m] = sorted(
                set(module_sessions.get(_st_m, ())) | stateful_after
            )

    # A03：D2_LIFECYCLE 或 R03 存在缺口/需级联重算时，自动将受影响日期同步并入下游 R05 消费者，
    # 具体到规则级别的精准筛选由 _complete_plan 负责，无关规则保持 NO_CHANGE。
    d2_auto_days = set(module_sessions.get("D2_LIFECYCLE", ()))
    if d2_auto_days:
        for r05_dep_mod in (
            "FORMAL_FOCUS",
            "FORMAL_COHORT",
            "FORMAL_BENCHMARK_M5",
            "FORMAL_STRUCTURE_EVENTS",
        ):
            module_sessions[r05_dep_mod] = sorted(
                set(module_sessions.get(r05_dep_mod, ())) | d2_auto_days
            )
        min_d2_day = min(d2_auto_days)
        earlier_se_days = {iso for iso in biz_expected_isos if iso < min_d2_day}
        if earlier_se_days:
            module_sessions["FORMAL_STRUCTURE_EVENTS"] = sorted(
                set(module_sessions.get("FORMAL_STRUCTURE_EVENTS", ()))
                | earlier_se_days
            )
    r03_auto_days = set(module_sessions.get("R03_SECTOR_NATIVE", ())) | set(
        module_sessions.get("R03_SECTOR_ROTATION", ())
    )
    if r03_auto_days:
        min_r03_day = min(r03_auto_days)
        r03_cascade_days = {
            iso for iso in biz_expected_isos if iso >= min_r03_day
        } | r03_auto_days
        for r05_dep_mod in ("FORMAL_COHORT", "FORMAL_BENCHMARK_M5"):
            module_sessions[r05_dep_mod] = sorted(
                set(module_sessions.get(r05_dep_mod, ())) | r03_cascade_days
            )

    # 检查已登记旧 T0 刚到期的后继（严禁吞异常假报 NO_CHANGE；使用增量轻量模式）
    mature_followup_sessions: set[str] = set()
    mature_forward_sessions: set[str] = set()
    maturation_check_unavailable = False
    maturation_check_error: str | None = None
    r05_scope: dict[str, Any] = {}
    try:
        _, _, _scope_cal_rev, _ = _load_calendar(scope_cutoff)
        r05_scope = data_job_pg.read_formal_maturation_work_scope(
            coordinator.config,
            cutoff=scope_cutoff,
            official_sessions=tuple(eligible),
            target_sessions=tuple(biz_expected_days),
            lightweight_plan=True,
            calendar_revision=_scope_cal_rev,
        )
        if r05_scope.get("status") != "AVAILABLE":
            maturation_check_unavailable = True
            maturation_check_error = (
                f"正式成熟范围检查不可用: {r05_scope.get('status')}"
            )
        else:
            for mod_key, field_name in (
                ("FORMAL_BENCHMARK_M5", "formal_benchmark_m5_work_sessions"),
                (
                    "FORMAL_STRUCTURE_EVENTS",
                    "formal_structure_events_work_sessions",
                ),
            ):
                work_days = {
                    d.isoformat()
                    for d in r05_scope.get(field_name, ())
                    if isinstance(d, date)
                }
                if work_days:
                    mature_followup_sessions.update(work_days)
                    module_sessions[mod_key] = sorted(
                        set(module_sessions.get(mod_key, ())) | work_days
                    )
    except Exception as error:  # noqa: BLE001
        maturation_check_unavailable = True
        maturation_check_error = f"正式成熟范围检查异常: {error}"

    # 批量检查 FORWARD_PATH 与 SECTOR_FOLLOWUP 已存在但有新到期 horizon 的旧日
    due_horizons_by_day: dict[date, tuple[int, ...]] = {}
    due_targets_by_day: dict[date, tuple[date, ...]] = {}
    for d in biz_expected_days:
        idx = eligible_pos.get(d.isoformat(), -1)
        due_h = tuple(
            h for h in (1, 3, 5, 10, 20) if idx >= 0 and idx + h < len(eligible)
        )
        if due_h:
            due_horizons_by_day[d] = due_h
            due_targets_by_day[d] = tuple(eligible[idx + h] for h in due_h)

    fp_complete_by_day: dict[date, bool] = {}
    if due_horizons_by_day:
        try:
            fp_complete_by_day = data_job_pg.read_forward_path_due_complete_batch(
                coordinator.config,
                due_horizons_by_session=due_horizons_by_day,
                research_cutoff=scope_cutoff,
            )
        except Exception as error:  # noqa: BLE001
            maturation_check_unavailable = True
            maturation_check_error = (
                maturation_check_error or f"Forward到期检查异常: {error}"
            )
            fp_complete_by_day = {d: False for d in due_horizons_by_day}

    sf_complete_by_day: dict[date, bool] = {}
    if due_targets_by_day:
        try:
            sf_complete_by_day = data_job_pg.read_sector_followup_due_complete_batch(
                coordinator.config,
                due_targets_by_t0=due_targets_by_day,
                research_cutoff=scope_cutoff,
            )
        except Exception as error:  # noqa: BLE001
            maturation_check_unavailable = True
            maturation_check_error = (
                maturation_check_error or f"板块跟踪到期检查异常: {error}"
            )
            sf_complete_by_day = {d: False for d in due_targets_by_day}

    for d in biz_expected_days:
        if d not in due_horizons_by_day:
            continue
        fp_complete = bool(fp_complete_by_day.get(d, False))
        if not fp_complete:
            mature_followup_sessions.add(d.isoformat())
            mature_forward_sessions.add(d.isoformat())
            module_sessions["FORWARD_PATH"] = sorted(
                set(module_sessions.get("FORWARD_PATH", ())) | {d.isoformat()}
            )
        elif d.isoformat() not in biz_missing_from_base:
            module_sessions["FORWARD_PATH"] = [
                x for x in module_sessions.get("FORWARD_PATH", ()) if x != d.isoformat()
            ]
            missing_by_module.get("FORWARD_PATH", set()).discard(d.isoformat())
        sf_complete = bool(sf_complete_by_day.get(d, False))
        if not sf_complete:
            mature_followup_sessions.add(d.isoformat())
            module_sessions["SECTOR_FOLLOWUP"] = sorted(
                set(module_sessions.get("SECTOR_FOLLOWUP", ())) | {d.isoformat()}
            )
        elif (
            d.isoformat() not in biz_missing_from_base
            and d.isoformat() not in stale_pulse_capture_days
        ):
            module_sessions["SECTOR_FOLLOWUP"] = [
                x
                for x in module_sessions.get("SECTOR_FOLLOWUP", ())
                if x != d.isoformat()
            ]
            missing_by_module.get("SECTOR_FOLLOWUP", set()).discard(d.isoformat())

    # 当 TDX 需要为 target 刷新或修复时，确保 target 的板块下游模块可联动更新
    if tdx_needed and target.isoformat() in biz_expected_isos:
        target_iso_tdx = target.isoformat()
        for sec_mod in (
            "SECTOR_PULSE",
            "SECTOR_TRANSITION",
            "R03_SECTOR_NATIVE",
            "R03_SECTOR_ROTATION",
            "R03_SECTOR_OVERLAP",
            "R03_SECTOR_LOO",
        ):
            module_sessions[sec_mod] = sorted(
                set(module_sessions.get(sec_mod, ())) | {target_iso_tdx}
            )

    # 当旧 T0 的 Forward 路径有新到期补算时，联动更新受影响的旧 T0 与最新 target 的 Cohort 统计
    if mature_forward_sessions:
        target_iso = target.isoformat()
        module_sessions["COHORT_STATS"] = sorted(
            set(module_sessions.get("COHORT_STATS", ()))
            | set(mature_forward_sessions)
            | {target_iso}
        )

    # 复用现役轻量只读核验 inspect_fep_baseline_scope_completeness 检查完整已初始化业务区间
    # [biz_anchor, target] 的 T0 完整性、成熟更新与 EQUAL_DATE 区间闭合（不缩成单日 target），
    # 并完整消费其返回的上游 QFQ 总体/登记/Forward 缺口，按真实依赖安排有界上游补缺。
    fep_non_mature_missing_days: set[str] = set()
    fep_upstream_recompute_by_module: dict[str, set[str]] = {}

    def _schedule_fep_upstream(mod_name: str, days_to_add: set[str]) -> None:
        valid_days = {d for d in days_to_add if d in biz_expected_isos}
        if not valid_days:
            return
        target_mods = (
            (mod_name, "FOCUS_FORMAL")
            if mod_name == "FOCUS_RESEARCH_CONTEXT"
            else (mod_name,)
        )
        for target_mod in target_mods:
            module_sessions[target_mod] = sorted(
                set(module_sessions.get(target_mod, ())) | valid_days
            )
            fep_upstream_recompute_by_module.setdefault(target_mod, set()).update(
                valid_days
            )
        fully_complete_biz_days.difference_update(valid_days)

    if biz_expected_days:
        from stock_a.storage.postgres.fep_baseline import (
            inspect_fep_baseline_scope_completeness,
        )

        fep_rules = (
            "LAUNCH_CONFIRM",
            "RECOVERY_TURN",
            "s1",
            "s2",
            "seed",
        )
        fep_horizons = (1, 3, 5)
        fep_scope_check: dict[str, Any] = {}
        try:
            fep_scope_check = inspect_fep_baseline_scope_completeness(
                coordinator.config,
                research_cutoff=scope_cutoff,
                target_sessions=tuple(biz_expected_days),
                rule_ids=fep_rules,
                horizons=fep_horizons,
                lightweight=True,
            )
        except Exception as error:  # noqa: BLE001
            maturation_check_unavailable = True
            maturation_check_error = (
                maturation_check_error or f"FEP基线完整性检查异常: {error}"
            )
            fep_scope_check = {"is_complete": False}

        qfq_pool_gap_days: set[str] = {
            str(item["target_session"])
            for item in (fep_scope_check.get("incomplete_upstream_qfq_pool") or ())
            if isinstance(item, Mapping) and isinstance(item.get("target_session"), str)
        }
        missing_ctx_gap_days: set[str] = {
            str(item["target_session"])
            for item in (fep_scope_check.get("missing_upstream_contexts") or ())
            if isinstance(item, Mapping) and isinstance(item.get("target_session"), str)
        }
        enroll_gap_days: set[str] = {
            str(item["target_session"])
            for item in (fep_scope_check.get("incomplete_upstream_enrollments") or ())
            if isinstance(item, Mapping) and isinstance(item.get("target_session"), str)
        }
        forward_gap_days: set[str] = {
            str(item["target_session"])
            for item in (fep_scope_check.get("incomplete_upstream_forward") or ())
            if isinstance(item, Mapping) and isinstance(item.get("target_session"), str)
        }

        # 1) QFQ 合法研究总体与规则评价集合不一致：按真实公式窗口、横截面与状态连续性安排有界重算
        #    不触碰 BaoStock/TDX 来源采集，不扩大到无关历史日。
        if qfq_pool_gap_days:
            valid_qfq_days = {d for d in qfq_pool_gap_days if d in biz_expected_isos}
            if valid_qfq_days:
                min_qfq_day = min(valid_qfq_days)
                qfq_stateful_days = {
                    iso for iso in biz_expected_isos if iso >= min_qfq_day
                }
                qfq_adj_days = set(valid_qfq_days)
                for q_iso in valid_qfq_days:
                    q_pos = eligible_pos.get(q_iso)
                    if q_pos is not None and q_pos + 1 < len(eligible_iso_list):
                        nxt_iso = eligible_iso_list[q_pos + 1]
                        if nxt_iso in biz_expected_isos:
                            qfq_adj_days.add(nxt_iso)
                for direct_mod in (
                    "CORE_PROFILE",
                    "CROSS_SECTION",
                    "MARKET_BREADTH",
                    "MARKET_PARTICIPATION",
                    "SEED",
                    "D1",
                    "FOCUS_FORMAL",
                    "FOCUS_RESEARCH_CONTEXT",
                    "R03_SECTOR_OVERLAP",
                    "R03_SECTOR_LOO",
                    "SECTOR_PULSE",
                ):
                    _schedule_fep_upstream(direct_mod, valid_qfq_days)
                _schedule_fep_upstream("D0", qfq_adj_days)
                # E09：RAW-only 模块（PRICE_LIMITS / LIMIT_UP_LADDER）与 QFQ 总体缺口解耦，
                # 仅在独立核验确认存在真实 RAW3 证券总体或事实表缺口时才排入重算。
                from stock_a.application.data_jobs_exdiv import (
                    find_raw_price_limit_gap_sessions,
                )

                raw_pl_gaps, raw_st_gaps = find_raw_price_limit_gap_sessions(
                    coordinator.config,
                    session_isos=valid_qfq_days,
                    research_cutoff=scope_cutoff,
                )
                if raw_pl_gaps:
                    pl_sched = set(raw_pl_gaps)
                    for p_iso in raw_pl_gaps:
                        p_pos = eligible_pos.get(p_iso)
                        if p_pos is not None and p_pos + 1 < len(eligible_iso_list):
                            nxt_p = eligible_iso_list[p_pos + 1]
                            if nxt_p in biz_expected_isos:
                                pl_sched.add(nxt_p)
                    _schedule_fep_upstream("PRICE_LIMITS", pl_sched)
                raw_streak_seed = raw_pl_gaps | raw_st_gaps
                if raw_streak_seed:
                    min_raw_st = min(raw_streak_seed)
                    _schedule_fep_upstream(
                        "LIMIT_UP_LADDER",
                        {iso for iso in biz_expected_isos if iso >= min_raw_st},
                    )
                for st_mod in (
                    "MARKET_INDICES_ENV",
                    "R03_SECTOR_NATIVE",
                    "R03_SECTOR_ROTATION",
                    "D2_LIFECYCLE",
                    "FORMAL_FOCUS",
                    "FORMAL_COHORT",
                    "FORMAL_BENCHMARK_M5",
                    "OBSERVATION_SEGMENTS",
                    "RPS_PULSE_GROUPS",
                ):
                    _schedule_fep_upstream(st_mod, qfq_stateful_days)
                qfq_due_se_days = {
                    iso
                    for iso in qfq_stateful_days
                    if eligible_pos.get(iso, -1) + 1 < len(eligible_iso_list)
                }
                if qfq_due_se_days:
                    _schedule_fep_upstream("FORMAL_STRUCTURE_EVENTS", qfq_due_se_days)
                qfq_due_fwd_days = {
                    d.isoformat()
                    for d in due_horizons_by_day
                    if d.isoformat() in valid_qfq_days
                }
                if qfq_due_fwd_days:
                    _schedule_fep_upstream("FORWARD_PATH", qfq_due_fwd_days)
                    _schedule_fep_upstream(
                        "COHORT_STATS", qfq_due_fwd_days | {target.isoformat()}
                    )
                    mature_forward_sessions.update(qfq_due_fwd_days)
                fep_non_mature_missing_days.update(valid_qfq_days)

        # 2) 缺失规则评价上下文：仅安排受影响日的规则评价与登记，不盲目扩大到全市场重算
        if missing_ctx_gap_days:
            valid_ctx_days = {d for d in missing_ctx_gap_days if d in biz_expected_isos}
            if valid_ctx_days:
                _schedule_fep_upstream("FOCUS_RESEARCH_CONTEXT", valid_ctx_days)
                _schedule_fep_upstream("D0", valid_ctx_days)
                fep_non_mature_missing_days.update(valid_ctx_days)

        # 3) TRUE 规则事实与研究登记不一致：仅安排 D0（生产 source_research_enrollments）及直接下游
        if enroll_gap_days:
            valid_en_days = {d for d in enroll_gap_days if d in biz_expected_isos}
            if valid_en_days:
                min_en_day = min(valid_en_days)
                en_seg_days = {iso for iso in biz_expected_isos if iso >= min_en_day}
                en_rps_days = set(valid_en_days)
                for e_iso in valid_en_days:
                    e_pos = eligible_pos.get(e_iso)
                    if e_pos is not None and e_pos + 1 < len(eligible_iso_list):
                        nxt_iso = eligible_iso_list[e_pos + 1]
                        if nxt_iso in biz_expected_isos:
                            en_rps_days.add(nxt_iso)
                _schedule_fep_upstream("D0", valid_en_days)
                _schedule_fep_upstream("OBSERVATION_SEGMENTS", en_seg_days)
                _schedule_fep_upstream("RPS_PULSE_GROUPS", en_rps_days)
                fep_non_mature_missing_days.update(valid_en_days)

        # 4) 已到期 Forward 路径缺行或与合法总体不一致：仅安排 FORWARD_PATH 与 COHORT_STATS
        if forward_gap_days:
            valid_fwd_days = {
                d.isoformat()
                for d in due_horizons_by_day
                if d.isoformat() in forward_gap_days
            }
            if valid_fwd_days:
                _schedule_fep_upstream("FORWARD_PATH", valid_fwd_days)
                _schedule_fep_upstream(
                    "COHORT_STATS", valid_fwd_days | {target.isoformat()}
                )
                mature_followup_sessions.update(valid_fwd_days)
                mature_forward_sessions.update(valid_fwd_days)

        fep_needs_run = (
            not bool(fep_scope_check.get("is_complete"))
            or bool(mature_forward_sessions)
            or bool(biz_missing_from_base)
        )
        if fep_needs_run:
            module_sessions["FEP_BASELINE"] = list(biz_expected_isos)
            for item in (
                *(fep_scope_check.get("missing_t0_scopes") or ()),
                *(fep_scope_check.get("invalid_t0_scopes") or ()),
                *(fep_scope_check.get("missing_upstream_contexts") or ()),
                *(fep_scope_check.get("incomplete_upstream_qfq_pool") or ()),
                *(fep_scope_check.get("incomplete_upstream_enrollments") or ()),
            ):
                day_s = (
                    item.get("target_session") if isinstance(item, Mapping) else None
                )
                if isinstance(day_s, str):
                    fep_non_mature_missing_days.add(day_s)
            if fep_non_mature_missing_days:
                missing_by_module["FEP_BASELINE"] = set(fep_non_mature_missing_days)
                fully_complete_biz_days -= fep_non_mature_missing_days
            elif not bool(fep_scope_check.get("is_complete")):
                missing_by_module["FEP_BASELINE"] = {target.isoformat()}
                fully_complete_biz_days.discard(target.isoformat())
        else:
            module_sessions["FEP_BASELINE"] = []
            missing_by_module["FEP_BASELINE"] = set()

    limit_research_only_sessions: list[str] = []
    limit_outcome_only_sessions: list[str] = []
    limit_birth_only_sessions: list[str] = []
    limit_commonality_only_sessions: list[str] = []
    limit_candidate_days = tuple(day for day in biz_expected_days if day in eligible)
    limit_scope_error = None
    if limit_candidate_days and has_applied_migration(coordinator.config, 127):
        from stock_a.research.limit_research import OUTCOME_HORIZONS
        from stock_a.storage.postgres.limit_research import (
            read_limit_birth_warmup_days,
            read_limit_refresh_days,
        )

        try:
            (
                missing_births,
                missing_tracking,
                missing_outcomes,
            ) = read_limit_refresh_days(
                coordinator.config,
                through=target,
                cutoff=scope_cutoff,
                candidates=limit_candidate_days,
                sessions=official_sessions,
                split_outcomes=True,
            )
            candidate_set = set(limit_candidate_days)
            official_index = {sess: idx for idx, sess in enumerate(official_sessions)}
            formal_required_birth_days = (
                {
                    official_sessions[official_index[day] - horizon]
                    for day in limit_candidate_days
                    if day in official_index
                    for horizon in OUTCOME_HORIZONS
                    if horizon <= official_index[day]
                }
                - candidate_set
                - missing_births
            )
            if formal_required_birth_days:
                fillable_required_births = set(
                    read_limit_birth_warmup_days(
                        coordinator.config,
                        candidates=tuple(sorted(formal_required_birth_days)),
                        cutoff=scope_cutoff,
                    ).keys()
                )
                if fillable_required_births:
                    missing_births.update(fillable_required_births)
                    missing_outcomes.update(
                        official_sessions[official_index[b_day] + horizon]
                        for b_day in fillable_required_births
                        if b_day in official_index
                        for horizon in OUTCOME_HORIZONS
                        if official_index[b_day] + horizon < len(official_sessions)
                        and official_sessions[official_index[b_day] + horizon]
                        in candidate_set
                    )
        except Exception as error:  # noqa: BLE001
            limit_scope_error = f"涨停专题完整性检查异常: {error}"
        else:
            pending_in_scope = {
                day.isoformat()
                for day in (missing_births & candidate_set)
                | (missing_tracking & candidate_set)
                | (missing_outcomes & candidate_set)
                if day <= target
            }
            pending_tracking_all = {
                day.isoformat()
                for day in (missing_births & candidate_set) | missing_tracking
                if day <= target
            }
            pending_outcome_only = {
                day.isoformat()
                for day in missing_outcomes - missing_tracking
                if day <= target and day.isoformat() not in pending_tracking_all
            }
            pending_hist_births = {
                day.isoformat()
                for day in (
                    missing_births - candidate_set - missing_tracking - missing_outcomes
                )
                if day <= target
            }
            ladder_pending = set(module_sessions.get("LIMIT_UP_LADDER", ()))
            limit_research_only_sessions = sorted(pending_tracking_all - ladder_pending)
            limit_outcome_only_sessions = sorted(pending_outcome_only - ladder_pending)
            limit_birth_only_sessions = sorted(pending_hist_births - ladder_pending)
            # 仅正式输出窗内的缺口扣减普通业务覆盖，绝不将历史预热出生日倒推为普通业务起点
            if pending_in_scope:
                fully_complete_biz_days -= pending_in_scope

        # 0132 市场共性窄表独立缺口检测（仅在 0132 已部署且非纯基础模式时检查；首启严格限最近 30 会话 + 历史已产修订，绝不传全量 limit_candidate_days 扩窗）
        if has_applied_migration(coordinator.config, 132):
            from stock_a.storage.postgres.limit_commonality import (
                read_limit_commonality_refresh_days,
            )

            try:
                comm_refresh = read_limit_commonality_refresh_days(
                    coordinator.config,
                    cutoff=target,
                    sessions=official_sessions,
                )
            except Exception as exc:  # noqa: BLE001
                limit_scope_error = (
                    limit_scope_error or f"涨停市场共性缺口检查失败：{exc}"
                )
                comm_refresh = []
            limit_commonality_only_sessions = sorted(
                day.isoformat() for day in comm_refresh if day <= target
            )

    biz_cov = coordinator._contiguous_coverage(
        eligible, fully_complete_biz_days, anchor_start=biz_anchor, target=target
    )
    all_pending_biz = sorted(
        {d for days in module_sessions.values() for d in days}
        | set(limit_research_only_sessions)
        | set(limit_outcome_only_sessions)
        | set(limit_birth_only_sessions)
        | set(limit_commonality_only_sessions)
    )
    non_mature_pending_biz = sorted(
        {
            d
            for mod, days in module_sessions.items()
            for d in days
            if mod
            not in {
                "FORWARD_PATH",
                "SECTOR_FOLLOWUP",
                "FORMAL_BENCHMARK_M5",
                "FORMAL_STRUCTURE_EVENTS",
                "COHORT_STATS",
                "FEP_BASELINE",
            }
            or (
                mod == "FEP_BASELINE"
                and d in fep_non_mature_missing_days
                and d not in mature_followup_sessions
            )
            or (
                mod != "FEP_BASELINE"
                and d not in mature_followup_sessions
                and not (mature_forward_sessions and d == target.isoformat())
            )
        }
    )
    # C02：双坐标齐全不等于跨日QFQ经济连续；对已初始化业务区间做一次有界未对齐除权检测
    from stock_a.application.data_jobs_exdiv import (
        detect_pending_exdiv_sessions_for_scope,
    )

    pending_exdiv_sessions, pending_exdiv_symbols = (
        detect_pending_exdiv_sessions_for_scope(
            coordinator.config, sessions=biz_expected_days
        )
        if biz_expected_days
        else ([], [])
    )
    all_pending_base = sorted(missing_base_days | set(pending_exdiv_sessions))
    financial_capture = univ_check.get("basic_capture_id")
    financial_due = None
    financial_plan_error = None
    valuation_pending_session = None
    policy = coordinator.config.get("fundamental_source")
    if (
        coordinator.execution_authorized
        and has_applied_migration(coordinator.config, 127)
        and isinstance(policy, Mapping)
        and policy.get("network_authorized") is True
        and type(financial_capture) is int
    ):
        from stock_a.application.fundamental import count_configured_due_quarters

        try:
            financial_due = count_configured_due_quarters(
                coordinator.config,
                target_session=target,
                cutoff=scope_cutoff,
                stock_basic_capture_id=financial_capture,
            )
        except Exception as error:  # noqa: BLE001
            financial_plan_error = f"季频财务到期检查异常: {error}"
    if (
        coordinator.execution_authorized
        and has_applied_migration(coordinator.config, 120)
        and not all_pending_base
        and isinstance(policy, Mapping)
        and policy.get("valuation_network_authorized") is True
    ):
        from stock_a.storage.postgres.fundamental import read_missing_valuation_keys

        try:
            pending_valuation = read_missing_valuation_keys(
                coordinator.config,
                sessions=base_expected_days,
                cutoff=scope_cutoff,
                limit=1,
            )
        except Exception as error:  # noqa: BLE001
            financial_plan_error = financial_plan_error or f"估值缺键检查异常: {error}"
        else:
            if pending_valuation:
                valuation_pending_session = pending_valuation[0][0].isoformat()

    from stock_a.storage.postgres.fundamental import repair_missing_fund_changes

    fund_change_pending = False
    if has_applied_migration(coordinator.config, 127):
        try:
            fund_change_pending = repair_missing_fund_changes(
                coordinator.config, through=target, budget=1, inspect_only=True
            )["pending"]
        except Exception as error:  # noqa: BLE001
            financial_plan_error = (
                financial_plan_error or f"财务派生缺键检查异常: {error}"
            )
    if maturation_check_unavailable:
        kind = "MATURATION_CHECK_UNAVAILABLE"
    elif (
        not all_pending_base
        and not all_pending_biz
        and not needed_univ_days
        and not basic_needed
        and not missing_index_days
        and not tdx_needed
        and not financial_due
        and not fund_change_pending
        and limit_scope_error is None
        and financial_plan_error is None
        and valuation_pending_session is None
    ):
        kind = "NO_CHANGE"
    elif (
        len(base_cov["internal_gap_sessions"]) > 0
        or len(biz_cov["internal_gap_sessions"]) > 0
        or len(all_pending_base) > 1
        or len(non_mature_pending_biz) > 1
        or any(d < target.isoformat() for d in needed_univ_days)
        or any(d < target.isoformat() for d in missing_index_days)
    ):
        kind = "GAP_BACKFILL"
    else:
        kind = "CONTINUOUS_DAILY"

    return {
        "kind": kind,
        "target_session": target.isoformat(),
        "base_coverage": base_cov,
        "business_coverage": biz_cov,
        "baostock_price_sessions": all_pending_base,
        "pending_exdiv_sessions": pending_exdiv_sessions,
        "pending_exdiv_symbols": pending_exdiv_symbols,
        "universe_sessions": needed_univ_days,
        "basic_needed": basic_needed,
        "index_sessions": missing_index_days,
        "tdx_needed": tdx_needed,
        "maturation_check_unavailable": maturation_check_unavailable,
        "maturation_check_error": maturation_check_error,
        "missing_business_sessions": all_pending_biz,
        "internal_gap_sessions": sorted(
            set(base_cov["internal_gap_sessions"])
            | set(biz_cov["internal_gap_sessions"])
        ),
        "mature_followup_sessions": sorted(mature_followup_sessions),
        "limit_formal_output_sessions": [
            day.isoformat() for day in limit_candidate_days
        ],
        "limit_research_only_sessions": limit_research_only_sessions,
        "limit_outcome_only_sessions": limit_outcome_only_sessions,
        "limit_birth_only_sessions": limit_birth_only_sessions,
        "limit_commonality_only_sessions": limit_commonality_only_sessions,
        "limit_scope_error": limit_scope_error,
        "fundamental_due_checks": financial_due,
        "fund_change_pending": fund_change_pending,
        "fundamental_basic_capture_id": financial_capture,
        "fundamental_plan_error": financial_plan_error,
        "valuation_pending_session": valuation_pending_session,
        "sector_transition_boundary_sessions": dict(
            sorted(sector_transition_boundary_sessions.items())
        ),
        "module_sessions": module_sessions,
        "fep_upstream_recompute_by_module": {
            k: sorted(v) for k, v in fep_upstream_recompute_by_module.items() if v
        },
        "_plan_reuse": {
            "scope_cutoff": scope_cutoff,
            "r05_maturity_scope": r05_scope,
            "fep_scope_check": fep_scope_check if biz_expected_days else None,
            "fep_checked_sessions": tuple(biz_expected_days),
            "univ_check": univ_check,
            "univ_checked_sessions": tuple(base_expected_days),
            "px_window_check": px_window_check,
            "px_checked_sessions": tuple(base_expected_days),
            "tdx_needed": tdx_needed,
            "tdx_target": target,
            "missing_index_days": set(missing_index_days),
            "index_checked_sessions": tuple(base_expected_days),
            "r03_stale_dq5_days": r03_stale_dq5_days,
            "r03_stale_bd1_days": r03_stale_bd1_days,
            "r03_checked_days": tuple(r03_existing_check_days),
            "fp_complete_by_day": fp_complete_by_day,
            "sf_complete_by_day": sf_complete_by_day,
            "fep_upstream_recompute_by_module": {
                k: sorted(v)
                for k, v in sorted(fep_upstream_recompute_by_module.items())
                if v
            },
        },
    }


def complete_plan(
    coordinator,
    plan: dict[str, Any],
    request: Mapping[str, Any],
    coverage: Mapping[str, Any],
    sector_pair: Mapping[str, Any],
    forward_path_seed_availability: Mapping[str, bool],
    *,
    plan_reuse: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    _reuse = plan_reuse if isinstance(plan_reuse, Mapping) else {}
    _plan_cutoff_date = date.fromisoformat(plan["research_cutoff"])
    _reuse_same_cutoff = _reuse.get("scope_cutoff") == _plan_cutoff_date
    plan["selected_modules"] = request["selected_modules"]
    plan["source_modules"] = request["source_modules"]
    plan["base_modules"] = request["base_modules"]
    plan["research_modules"] = request["research_modules"]
    plan["initialization_mode"] = request["initialization_mode"]
    plan["daily_mode"] = request["daily_mode"]
    plan["observation_rule_ids"] = request["observation_rule_ids"]
    plan["formal_cohort_rule_ids"] = request["formal_cohort_rule_ids"]
    plan["replace_known_incomplete_observation_successors"] = request[
        "replace_known_incomplete_observation_successors"
    ]
    output_counts = dict(request["module_output_session_counts"])
    for module in request["selected_modules"]:
        if module in output_counts:
            continue
        if module == "BAOSTOCK_PRICES":
            output_counts[module] = max(
                1, len(plan.get("baostock_price_output_sessions", ()))
            )
        elif module == "TDX_SECTOR_MEMBERS":
            output_counts[module] = 1
        elif module == "D0":
            output_counts[module] = max(
                1, int(plan.get("d0_output_session_count") or 1)
            )
        elif module == "D1":
            output_counts[module] = max(
                1, int(plan.get("d1_output_session_count") or 1)
            )
        else:
            output_counts[module] = max(
                1,
                int(request.get("output_session_count") or 5),
            )
    plan["module_output_session_counts"] = output_counts
    plan["operation"] = request["operation"]
    if "SECTOR_PULSE" in request["selected_modules"]:
        sector_source_will_generate = "TDX_SECTOR_MEMBERS" in request["source_modules"]
        pulse_days = plan.get("sector_pulse_sessions", ())
        unavailable_days = set(plan.get("sector_pulse_insufficient_sessions", ()))
        for day in pulse_days:
            day_status = (
                "NOT_COMPUTED"
                if (
                    sector_pair.get("status") != "AVAILABLE"
                    and not sector_source_will_generate
                )
                or day in unavailable_days
                else "NOT_STARTED"
            )
            _unit(
                plan["stage_units"],
                stage="SECTOR_PULSE",
                target_session=date.fromisoformat(day),
                business_table="stock.source_sector_cross_period_pulse_facts",
                status=day_status,
                error_code=(
                    "SECTOR_RAW_INPUT_UNAVAILABLE"
                    if day in unavailable_days
                    else sector_pair.get("reason_code")
                )
                if day_status == "NOT_COMPUTED"
                else None,
                error_message=(
                    "行业与GN概念来源快照对不存在；保留未计算。"
                    if (
                        sector_pair.get("status") != "AVAILABLE"
                        and not sector_source_will_generate
                    )
                    else "目标日QFQ不在已存完整paired capture中；保留未计算。"
                )
                if day_status == "NOT_COMPUTED"
                else None,
            )
        plan["planned_unit_count"] = len(plan["stage_units"])
        if sector_pair.get("status") != "AVAILABLE" and not sector_source_will_generate:
            plan.setdefault("unplanned_producers", []).append(
                {
                    "stage_code": "SECTOR_PULSE",
                    "status": "NOT_COMPUTED",
                    "reason_code": sector_pair.get("reason_code"),
                    "message": "行业与GN概念来源快照对不可用。",
                }
            )
    _cov_wm_by_mod = coverage.get("completed_sessions_by_module")
    if isinstance(_cov_wm_by_mod, Mapping):
        _r03_watermarks = {"completed_sessions_by_module": _cov_wm_by_mod}
    else:
        _r03_watermarks = (
            data_job_pg.read_module_completion_watermarks(
                coordinator.config, cutoff=_plan_cutoff_date, fast_plan_mode=True
            )
            if any(m in request["selected_modules"] for m in _R03_TABLE_BY_MODULE)
            and request["operation"] == "FILL_MISSING"
            else {}
        )
    _wm_by_mod = _r03_watermarks.get("completed_sessions_by_module", {})
    _fep_forced_by_mod: dict[str, set[str]] = (
        {
            str(k): {str(d) for d in v}
            for k, v in (_reuse.get("fep_upstream_recompute_by_module") or {}).items()
            if isinstance(v, (list, tuple, set))
        }
        if _reuse_same_cutoff
        and isinstance(_reuse.get("fep_upstream_recompute_by_module"), Mapping)
        else {}
    )
    if request["operation"] == "FILL_MISSING":
        _core_planned_run_days = (
            set(plan.get("module_output_sessions", {}).get("CORE_PROFILE", ()))
            - set(_wm_by_mod.get("CORE_PROFILE", ()))
        ) | _fep_forced_by_mod.get("CORE_PROFILE", set())
        _cs_seed_d0_planned_run_days = (
            (
                set(plan.get("module_output_sessions", {}).get("CROSS_SECTION", ()))
                - set(_wm_by_mod.get("CROSS_SECTION", ()))
            )
            | (
                set(plan.get("module_output_sessions", {}).get("D0", ()))
                - set(_wm_by_mod.get("D0", ()))
            )
            | _fep_forced_by_mod.get("CROSS_SECTION", set())
            | _fep_forced_by_mod.get("SEED", set())
            | _fep_forced_by_mod.get("D0", set())
        )
    else:
        _core_planned_run_days = set(
            plan.get("module_output_sessions", {}).get("CORE_PROFILE", ())
        )
        _cs_seed_d0_planned_run_days = set(
            plan.get("module_output_sessions", {}).get("CROSS_SECTION", ())
        ) | set(plan.get("module_output_sessions", {}).get("D0", ()))
    _r03_official_sessions: list[date] = []
    _r03_official_idx: dict[date, int] = {}
    _r03_stale_dq5_days: set[str] = set()
    _r03_stale_bd1_days: set[str] = set()
    if any(m in request["selected_modules"] for m in _R03_TABLE_BY_MODULE):
        try:
            _c_id, _c_rev, _off_sess = _load_official_sessions(
                date.fromisoformat(plan["research_cutoff"])
            )
            _r03_official_sessions = [
                d for d in _off_sess if d <= date.fromisoformat(plan["research_cutoff"])
            ]
            _r03_official_idx = {d: i for i, d in enumerate(_r03_official_sessions)}
        except Exception:
            _r03_official_sessions = []
            _r03_official_idx = {}
        _r03_native_done_set = set(_wm_by_mod.get("R03_SECTOR_NATIVE", ()))
        _r03_native_days_dates = [
            date.fromisoformat(d)
            for d in plan.get("module_output_sessions", {}).get("R03_SECTOR_NATIVE", ())
            if d in _r03_native_done_set
        ]
        if _r03_native_days_dates and request["operation"] == "FILL_MISSING":
            _reused_r03_days = set(_reuse.get("r03_checked_days") or ())
            if _reuse_same_cutoff and set(_r03_native_days_dates).issubset(
                _reused_r03_days
            ):
                _r03_stale_dq5_days = set(_reuse.get("r03_stale_dq5_days") or ())
                _r03_stale_bd1_days = set(_reuse.get("r03_stale_bd1_days") or ())
            else:
                _r03_stale_dq5_days, _r03_stale_bd1_days = (
                    _r03_stale_missing_metric_days(
                        coordinator.config,
                        check_days=_r03_native_days_dates,
                        official_sessions=_r03_official_sessions,
                        official_idx=_r03_official_idx,
                    )
                )
    _core_completed_watermarks = set(
        _r03_watermarks.get("completed_sessions_by_module", {}).get("CORE_PROFILE", ())
    )
    _r03_native_triggered_days: set[str] = set()
    _r03_rotation_triggered = False
    for r03_mod, r03_table in _R03_TABLE_BY_MODULE.items():
        if r03_mod in request["selected_modules"]:
            sector_source_will_generate = (
                "TDX_SECTOR_MEMBERS" in request["source_modules"]
            )
            r03_completed_sessions = set(
                _r03_watermarks.get("completed_sessions_by_module", {}).get(r03_mod, ())
            )
            for day in sorted(plan.get("module_output_sessions", {}).get(r03_mod, ())):
                day_d = date.fromisoformat(day)
                d_pos = _r03_official_idx.get(day_d, -1)
                t1_iso = (
                    _r03_official_sessions[d_pos - 1].isoformat()
                    if d_pos >= 1
                    else None
                )
                t3_iso = (
                    _r03_official_sessions[d_pos - 3].isoformat()
                    if d_pos >= 3
                    else None
                )
                dep_changed = False
                if r03_mod == "R03_SECTOR_NATIVE":
                    if any(
                        ep is not None and ep in _core_planned_run_days
                        for ep in (day, t1_iso, t3_iso)
                    ):
                        dep_changed = True
                    elif day in _cs_seed_d0_planned_run_days:
                        dep_changed = True
                    elif (
                        t3_iso is not None
                        and t3_iso in _core_completed_watermarks
                        and day in _r03_stale_dq5_days
                    ):
                        dep_changed = True
                    elif (
                        t1_iso is not None
                        and t1_iso in _core_completed_watermarks
                        and day in _r03_stale_bd1_days
                    ):
                        dep_changed = True
                elif r03_mod in {"R03_SECTOR_OVERLAP", "R03_SECTOR_LOO"}:
                    if (
                        day in _r03_native_triggered_days
                        or day in _core_planned_run_days
                        or day in _cs_seed_d0_planned_run_days
                    ):
                        dep_changed = True
                elif r03_mod == "R03_SECTOR_ROTATION":
                    if (
                        _r03_rotation_triggered
                        or day in _r03_native_triggered_days
                        or (
                            t1_iso is not None
                            and t1_iso in _cs_seed_d0_planned_run_days
                        )
                        or day in _cs_seed_d0_planned_run_days
                    ):
                        dep_changed = True
                if (
                    sector_pair.get("status") != "AVAILABLE"
                    and not sector_source_will_generate
                ) or day in set(plan.get("raw_input_unavailable_sessions", ())):
                    day_status = "NOT_COMPUTED"
                elif (
                    request["operation"] == "FILL_MISSING"
                    and not sector_source_will_generate
                    and day in r03_completed_sessions
                    and not dep_changed
                ):
                    day_status = "NO_CHANGE"
                else:
                    day_status = "NOT_STARTED"
                    if r03_mod == "R03_SECTOR_NATIVE":
                        _r03_native_triggered_days.add(day)
                    elif r03_mod == "R03_SECTOR_ROTATION":
                        _r03_rotation_triggered = True
                _unit(
                    plan["stage_units"],
                    stage=r03_mod,
                    target_session=day_d,
                    business_table=r03_table,
                    status=day_status,
                    error_code=sector_pair.get("reason_code")
                    if day_status == "NOT_COMPUTED"
                    else None,
                    error_message="行业与GN概念来源快照对不可用；保留未计算。"
                    if day_status == "NOT_COMPUTED"
                    else None,
                )
            plan["planned_unit_count"] = len(plan["stage_units"])
    if "SECTOR_FOLLOWUP" in request["selected_modules"]:
        due_by_session = plan.get("sector_followup_due_targets", {})
        insufficient = set(plan.get("sector_followup_insufficient_sessions", ()))
        for day in plan.get("sector_followup_sessions", ()):
            due = due_by_session.get(day, {})
            status = (
                "NOT_COMPUTED"
                if day in insufficient
                else "NOT_STARTED"
                if due
                else "NOT_DUE"
            )
            for table in _STAGE_TABLES["SECTOR_FOLLOWUP"]:
                _unit(
                    plan["stage_units"],
                    stage="SECTOR_FOLLOWUP",
                    target_session=date.fromisoformat(day),
                    business_table=table,
                    status=status,
                    error_code=(
                        "FOLLOWUP_RAW_INPUT_UNAVAILABLE"
                        if day in insufficient
                        else None
                        if due
                        else "FOLLOWUP_NOT_DUE"
                    ),
                    error_message=None
                    if due and day not in insufficient
                    else "后继会话没有绑定到同一完整paired capture；保留未计算。"
                    if day in insufficient
                    else "研究截止内尚无到期后继会话；不读取截止后的行情。",
                )
    if "FORWARD_PATH" in request["selected_modules"]:
        official_through_cutoff = _load_calendar(
            date.fromisoformat(plan["research_cutoff"])
        )[3]
        cutoff_date = date.fromisoformat(plan["research_cutoff"])
        eligible_cutoff = tuple(s for s in official_through_cutoff if s <= cutoff_date)
        fp_completed_sessions = set(
            coverage.get("module_completed_sessions", {}).get("FORWARD_PATH", ())
        )
        reused_fp_complete = (
            _reuse.get("fp_complete_by_day") if _reuse_same_cutoff else None
        )
        fp_day_infos: list[
            tuple[str, date, list[int], str, str | None, str | None]
        ] = []
        fp_batch_need: dict[date, tuple[int, ...]] = {}
        for day_text in plan.get("module_output_sessions", {}).get("FORWARD_PATH", ()):
            day_date = date.fromisoformat(day_text)
            idx = eligible_cutoff.index(day_date) if day_date in eligible_cutoff else -1
            due_horizons = [
                h
                for h in (1, 3, 5, 10, 20)
                if idx >= 0 and idx + h < len(eligible_cutoff)
            ]
            t1_session = (
                eligible_cutoff[idx + 1]
                if idx >= 0 and idx + 1 < len(eligible_cutoff)
                else None
            )
            status, error_code, error_message = _forward_path_dependency_status(
                due_horizons,
                t1_seed_available=(
                    t1_session is not None
                    and forward_path_seed_availability.get(t1_session.isoformat())
                    is True
                ),
            )
            if (
                status == "NOT_STARTED"
                and request["operation"] == "FILL_MISSING"
                and day_text in fp_completed_sessions
            ):
                if not isinstance(reused_fp_complete, Mapping) or (
                    day_date not in reused_fp_complete
                ):
                    fp_batch_need[day_date] = tuple(due_horizons)
            fp_day_infos.append(
                (
                    day_text,
                    day_date,
                    due_horizons,
                    status,
                    error_code,
                    error_message,
                )
            )
        fp_batch_res: dict[date, bool] = {}
        if fp_batch_need:
            fp_batch_res = data_job_pg.read_forward_path_due_complete_batch(
                coordinator.config,
                due_horizons_by_session=fp_batch_need,
                research_cutoff=cutoff_date,
            )
        for (
            day_text,
            day_date,
            due_horizons,
            status,
            error_code,
            error_message,
        ) in fp_day_infos:
            if (
                status == "NOT_STARTED"
                and request["operation"] == "FILL_MISSING"
                and day_text in fp_completed_sessions
                and day_text not in _fep_forced_by_mod.get("FORWARD_PATH", set())
            ):
                is_fp_done = (
                    bool(reused_fp_complete[day_date])
                    if isinstance(reused_fp_complete, Mapping)
                    and day_date in reused_fp_complete
                    else bool(fp_batch_res.get(day_date, False))
                )
                if is_fp_done:
                    status = "NO_CHANGE"
            _unit(
                plan["stage_units"],
                stage="FORWARD_PATH",
                target_session=day_date,
                business_table="stock.source_forward_path_facts",
                status=status,
                error_code=error_code,
                error_message=error_message,
            )
    if "COHORT_STATS" in request["selected_modules"]:
        cs_completed_sessions = set(
            coverage.get("module_completed_sessions", {}).get("COHORT_STATS", ())
        )
        fp_pending_sessions = {
            u["target_session"].isoformat()
            for u in plan["stage_units"]
            if u.get("stage_code") == "FORWARD_PATH"
            and u.get("status") == "NOT_STARTED"
            and isinstance(u.get("target_session"), date)
        }
        for day_text in plan.get("module_output_sessions", {}).get("COHORT_STATS", ()):
            day_date = date.fromisoformat(day_text)
            cs_status = (
                "NO_CHANGE"
                if request["operation"] == "FILL_MISSING"
                and day_text in cs_completed_sessions
                and not fp_pending_sessions
                and day_text not in _fep_forced_by_mod.get("COHORT_STATS", set())
                and (
                    _reuse_same_cutoff
                    or data_job_pg.read_cohort_stats_complete(
                        coordinator.config,
                        target_session=day_date,
                        research_cutoff=_plan_cutoff_date,
                    )
                )
                else "NOT_STARTED"
            )
            _unit(
                plan["stage_units"],
                stage="COHORT_STATS",
                target_session=day_date,
                business_table="stock.source_cohort_group_stats",
                status=cs_status,
            )
    d2_planned_run_sessions: set[str] = set()
    if "D2_LIFECYCLE" in request["selected_modules"]:
        d2_wm = _r03_watermarks
        if not d2_wm and request["operation"] == "FILL_MISSING":
            d2_wm = data_job_pg.read_module_completion_watermarks(
                coordinator.config, cutoff=date.fromisoformat(plan["research_cutoff"])
            )
        d2_completed_sessions = set(
            coverage.get("module_completed_sessions", {}).get("D2_LIFECYCLE", ())
        ) | set(d2_wm.get("completed_sessions_by_module", {}).get("D2_LIFECYCLE", ()))
        d2_upstream_planned_days = (
            _core_planned_run_days
            | _cs_seed_d0_planned_run_days
            | _r03_native_triggered_days
        )
        prior_d2_needs_run = False
        for day_text in sorted(
            plan.get("module_output_sessions", {}).get("D2_LIFECYCLE", ())
        ):
            if (
                request["operation"] == "FILL_MISSING"
                and day_text in d2_completed_sessions
                and not prior_d2_needs_run
                and day_text not in d2_upstream_planned_days
            ):
                day_status = "NO_CHANGE"
            else:
                day_status = "NOT_STARTED"
                prior_d2_needs_run = True
                d2_planned_run_sessions.add(day_text)
            for d2_tbl in (
                "stock.d2_episode_day_states",
                "stock.d2_primary_episode_day_facts",
                "stock.stock_risk_day_facts",
                "stock.stock_priority_day_facts",
                "stock.stock_radar_day_events",
                "stock.stock_near_miss_day_facts",
                "stock.d0_parent_scenario_detail_facts",
            ):
                _unit(
                    plan["stage_units"],
                    stage="D2_LIFECYCLE",
                    target_session=date.fromisoformat(day_text),
                    business_table=d2_tbl,
                    status=day_status,
                )
    r03_native_planned_run_sessions: set[str] = {
        u["target_session"].isoformat()
        for u in plan["stage_units"]
        if u.get("stage_code") == "R03_SECTOR_NATIVE"
        and u.get("status") == "NOT_STARTED"
        and isinstance(u.get("target_session"), date)
    }
    r03_rotation_planned_run_sessions: set[str] = {
        u["target_session"].isoformat()
        for u in plan["stage_units"]
        if u.get("stage_code") == "R03_SECTOR_ROTATION"
        and u.get("status") == "NOT_STARTED"
        and isinstance(u.get("target_session"), date)
    }
    r05_maturity_scope: dict[str, Any] = {}
    r05_calendar_revision: str | None = None
    if request["operation"] == "FILL_MISSING" and {
        "FORMAL_BENCHMARK_M5",
        "FORMAL_STRUCTURE_EVENTS",
    } & set(request["selected_modules"]):
        try:
            cutoff_d = date.fromisoformat(plan["research_cutoff"])
            _calendar_id, _single_year_rev, official_sessions = _load_official_sessions(
                cutoff_d
            )
            _, _, r05_calendar_revision, _ = _load_calendar(cutoff_d)
            requested_t0 = tuple(
                date.fromisoformat(value)
                for module in (
                    "FORMAL_BENCHMARK_M5",
                    "FORMAL_STRUCTURE_EVENTS",
                )
                if module in request["selected_modules"]
                for value in plan.get("module_output_sessions", {}).get(module, ())
            )
            reused_r05 = (
                _reuse.get("r05_maturity_scope")
                if _reuse_same_cutoff
                and isinstance(_reuse.get("r05_maturity_scope"), Mapping)
                and _reuse["r05_maturity_scope"].get("status") == "AVAILABLE"
                else None
            )
            if reused_r05 is not None and all(
                d.isoformat() in reused_r05.get("by_session", {}) for d in requested_t0
            ):
                r05_maturity_scope = dict(reused_r05)
            else:
                r05_maturity_scope = data_job_pg.read_formal_maturation_work_scope(
                    coordinator.config,
                    cutoff=cutoff_d,
                    official_sessions=tuple(
                        session for session in official_sessions if session <= cutoff_d
                    ),
                    target_sessions=tuple(sorted(set(requested_t0))),
                    lightweight_plan=True,
                    calendar_revision=r05_calendar_revision,
                )
            if r05_maturity_scope.get("status") == "AVAILABLE":
                work_by_module = {
                    "FORMAL_BENCHMARK_M5": set(
                        r05_maturity_scope.get("formal_benchmark_m5_work_sessions", ())
                    ),
                    "FORMAL_STRUCTURE_EVENTS": set(
                        r05_maturity_scope.get(
                            "formal_structure_events_work_sessions", ()
                        )
                    ),
                }
                for module, work_days in work_by_module.items():
                    if module not in request["selected_modules"]:
                        continue
                    planned = set(
                        plan.get("module_output_sessions", {}).get(module, ())
                    )
                    planned.update(day.isoformat() for day in work_days)
                    plan.setdefault("module_output_sessions", {})[module] = sorted(
                        planned
                    )
            else:
                r05_maturity_scope = {
                    "status": "NOT_COMPUTED",
                    "reason_code": "FORMAL_MATURITY_SCOPE_UNAVAILABLE",
                }
        except Exception as error:  # noqa: BLE001 - preserve per-module blocker.
            r05_maturity_scope = {
                "status": "NOT_COMPUTED",
                "reason_code": str(
                    getattr(error, "code", "FORMAL_MATURITY_SCOPE_UNAVAILABLE")
                ),
            }
    plan["formal_maturation_scope"] = r05_maturity_scope

    from stock_a.storage.postgres.formal_cohort import FORMAL_SECTOR_RULES

    cohort_planned_run_sessions: set[str] = set()
    _d2_cohort_rules = {
        "STOCK_WARM",
        "STOCK_CONFIRMED",
        "STOCK_D0_STRONG_PULLBACK",
        "STOCK_D0_TREND_CONTINUE",
    }
    _seed_d0_cohort_rules = {
        "STOCK_SEED",
        "STOCK_D0_LAUNCH_CONFIRM",
        "STOCK_D0_RECOVERY_TURN",
    }
    _r03_native_cohort_rules = set(FORMAL_SECTOR_RULES[:3])
    _r03_rotation_cohort_rules = set(FORMAL_SECTOR_RULES[3:])
    for r05_mod, r05_tables in (
        ("FORMAL_FOCUS", ("stock.formal_focus_episode_day_facts",)),
        (
            "FORMAL_COHORT",
            (
                "stock.formal_cohort_evaluations",
                "stock.formal_cohort_event_subrows",
                "stock.formal_research_observations",
            ),
        ),
        (
            "FORMAL_BENCHMARK_M5",
            (
                "stock.formal_forward_benchmark_members",
                "stock.formal_forward_target_outcomes",
                "stock.formal_forward_benchmarks",
                "stock.formal_m5_matched_controls",
                "stock.formal_m5_control_outcomes",
            ),
        ),
        ("FORMAL_STRUCTURE_EVENTS", ("stock.formal_structure_first_events",)),
    ):
        if r05_mod not in request["selected_modules"]:
            continue
        if r05_mod == "FORMAL_COHORT":
            from stock_a.storage.postgres.formal_cohort import (
                read_formal_cohort_rule_completion_statuses,
            )

            cohort_completed_wm = set(_wm_by_mod.get("FORMAL_COHORT", ()))
            cohort_rule_needs_run: set[str] = set()
            for day_text in sorted(
                plan.get("module_output_sessions", {}).get(r05_mod, ())
            ):
                day = date.fromisoformat(day_text)
                fast_all_rules_done = (
                    request["operation"] == "FILL_MISSING"
                    and day_text in cohort_completed_wm
                )
                rule_statuses = (
                    {
                        r_id: ("AVAILABLE", None)
                        for r_id in request["formal_cohort_rule_ids"]
                    }
                    if fast_all_rules_done
                    else (
                        read_formal_cohort_rule_completion_statuses(
                            coordinator.config,
                            target_session=day,
                            rule_ids=request["formal_cohort_rule_ids"],
                            time_lane="H",
                        )
                        if request["operation"] == "FILL_MISSING"
                        else {}
                    )
                )
                for rule_id in request["formal_cohort_rule_ids"]:
                    upstream_changed = (
                        rule_id in cohort_rule_needs_run
                        or (
                            day_text in d2_planned_run_sessions
                            and rule_id in _d2_cohort_rules
                        )
                        or (
                            day_text in _cs_seed_d0_planned_run_days
                            and rule_id in _seed_d0_cohort_rules
                        )
                        or (
                            day_text in r03_native_planned_run_sessions
                            and rule_id in _r03_native_cohort_rules
                        )
                        or (
                            day_text in r03_rotation_planned_run_sessions
                            and rule_id in _r03_rotation_cohort_rules
                        )
                    )
                    rule_status = (
                        "NO_CHANGE"
                        if request["operation"] == "FILL_MISSING"
                        and not upstream_changed
                        and rule_statuses.get(rule_id, (None, None))[0] == "AVAILABLE"
                        else "NOT_STARTED"
                    )
                    if rule_status == "NOT_STARTED":
                        cohort_rule_needs_run.add(rule_id)
                        cohort_planned_run_sessions.add(day_text)
                    _append_formal_cohort_rule_units(
                        plan["stage_units"],
                        target_session=day,
                        rule_id=rule_id,
                        tables=r05_tables,
                        status=rule_status,
                    )
            continue
        maturity_scope_available = (
            r05_mod not in {"FORMAL_BENCHMARK_M5", "FORMAL_STRUCTURE_EVENTS"}
            or request["operation"] != "FILL_MISSING"
            or r05_maturity_scope.get("status") == "AVAILABLE"
        )
        planned_mod_sessions = set(
            plan.get("module_output_sessions", {}).get(r05_mod, ())
        )
        r05_completed = set()
        if r05_mod == "FORMAL_BENCHMARK_M5":
            # 普通计划阶段直接复用增量成熟范围判据，不再逐日调用 read_formal_benchmarks_and_m5 拉取全明细行。
            bm_invalidated_days = d2_planned_run_sessions | cohort_planned_run_sessions
            for candidate_day, state in r05_maturity_scope.get(
                "by_session", {}
            ).items():
                if (
                    candidate_day not in planned_mod_sessions
                    or candidate_day in bm_invalidated_days
                    or state.get("formal_benchmark_m5_complete") is not True
                ):
                    continue
                r05_completed.add(candidate_day)
        elif r05_mod == "FORMAL_STRUCTURE_EVENTS":
            # 普通计划阶段直接复用增量成熟范围判据，不再逐日调用 read_formal_structure_complete_rows 拉取全明细行。
            se_direct_invalidated = (
                d2_planned_run_sessions | cohort_planned_run_sessions
            )
            min_d2_run_day = (
                min(d2_planned_run_sessions) if d2_planned_run_sessions else None
            )
            if r05_calendar_revision is not None:
                for candidate_day, state in r05_maturity_scope.get(
                    "by_session", {}
                ).items():
                    due_horizons = tuple(state.get("due_horizons") or ())
                    if (
                        candidate_day not in planned_mod_sessions
                        or candidate_day in se_direct_invalidated
                        or (
                            min_d2_run_day is not None
                            and candidate_day <= min_d2_run_day
                        )
                        or state.get("formal_structure_events_complete") is not True
                        or not due_horizons
                    ):
                        continue
                    r05_completed.add(candidate_day)
        elif r05_mod == "FORMAL_FOCUS" and request["operation"] == "FILL_MISSING":
            focus_completed_wm = set(_wm_by_mod.get("FORMAL_FOCUS", ()))
            prior_focus_needs_run = False
            for candidate_day in sorted(
                plan.get("module_output_sessions", {}).get(r05_mod, ())
            ):
                if prior_focus_needs_run or candidate_day in d2_planned_run_sessions:
                    prior_focus_needs_run = True
                    continue
                if candidate_day in focus_completed_wm:
                    r05_completed.add(candidate_day)
                else:
                    prior_focus_needs_run = True
        for day_text in plan.get("module_output_sessions", {}).get(r05_mod, ()):
            maturity_day = r05_maturity_scope.get("by_session", {}).get(day_text, {})
            day_status = (
                "NOT_COMPUTED"
                if not maturity_scope_available
                else "NOT_DUE"
                if request["operation"] == "FILL_MISSING"
                and r05_mod == "FORMAL_STRUCTURE_EVENTS"
                and not maturity_day.get("due_horizons")
                else "NO_CHANGE"
                if request["operation"] == "FILL_MISSING" and day_text in r05_completed
                else "NOT_STARTED"
            )
            for r05_tbl in r05_tables:
                _unit(
                    plan["stage_units"],
                    stage=r05_mod,
                    target_session=date.fromisoformat(day_text),
                    business_table=r05_tbl,
                    status=day_status,
                    error_code=(
                        r05_maturity_scope.get("reason_code")
                        or "FORMAL_MATURITY_SCOPE_UNAVAILABLE"
                    )
                    if day_status == "NOT_COMPUTED"
                    else "FORMAL_STRUCTURE_EVENTS_NOT_DUE"
                    if day_status == "NOT_DUE"
                    else None,
                    error_message=(
                        "正式R05上游成熟度范围无法独立核验；保留未计算。"
                        if day_status == "NOT_COMPUTED"
                        else "截止日内没有到期的官方结构观察期限。"
                        if day_status == "NOT_DUE"
                        else None
                    ),
                )
    if (
        request["operation"] == "FILL_MISSING"
        and "BAOSTOCK_MARKET_INDICES" in request["source_modules"]
    ):
        idx_units = [
            u
            for u in plan["stage_units"]
            if u.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
            and u.get("status") == "NOT_STARTED"
        ]
        if idx_units:
            idx_sessions = _resolve_authorized_source_window(
                plan, module_code="BAOSTOCK_MARKET_INDICES"
            )
            reused_idx_checked = set(_reuse.get("index_checked_sessions") or ())
            if (
                idx_sessions
                and _reuse_same_cutoff
                and set(idx_sessions).issubset(reused_idx_checked)
            ):
                idx_missing_set = set(_reuse.get("missing_index_days") or ())
                idx_complete = not any(
                    d.isoformat() in idx_missing_set for d in idx_sessions
                )
            else:
                idx_complete = bool(
                    idx_sessions
                    and _check_baostock_market_indices_complete(
                        coordinator.config, sessions=idx_sessions
                    )
                )
            if idx_complete:
                for u in idx_units:
                    u["status"] = "NO_CHANGE"
    if (
        request["operation"] == "FILL_MISSING"
        and "BAOSTOCK_UNIVERSE" in request["source_modules"]
    ):
        univ_units = [
            u
            for u in plan["stage_units"]
            if u.get("stage_code") == "SOURCE_BAOSTOCK_UNIVERSE"
            and u.get("status") == "NOT_STARTED"
        ]
        if univ_units:
            dir_sessions = _resolve_authorized_source_window(
                plan, module_code="BAOSTOCK_UNIVERSE"
            )
            check_dir_sessions = dir_sessions or (
                date.fromisoformat(plan["target_session"]),
            )
            reused_univ_checked = set(_reuse.get("univ_checked_sessions") or ())
            if (
                _reuse_same_cutoff
                and isinstance(_reuse.get("univ_check"), Mapping)
                and set(check_dir_sessions).issubset(reused_univ_checked)
            ):
                univ_status = dict(_reuse["univ_check"])
            else:
                univ_status = _check_baostock_universe_complete(
                    coordinator.config,
                    sessions=check_dir_sessions,
                    cutoff=_plan_cutoff_date,
                )
            dir_complete_by_day = univ_status.get("directory_complete_by_day", {})
            for u in univ_units:
                tbl = u.get("business_table")
                u_sess = u.get("target_session")
                u_iso = (
                    u_sess.isoformat()
                    if isinstance(u_sess, date)
                    else str(u_sess or "")
                )
                if (
                    tbl == "stock.source_baostock_stock_basic"
                    and univ_status["basic_complete"]
                    and univ_status.get("display_names_complete", True)
                ) or (
                    tbl == "stock.source_baostock_session_directory"
                    and (
                        univ_status["directory_complete"]
                        or dir_complete_by_day.get(u_iso) is True
                    )
                ):
                    u["status"] = "NO_CHANGE"
    if (
        request["operation"] == "FILL_MISSING"
        and "TDX_SECTOR_MEMBERS" in request["source_modules"]
    ):
        tdx_units = [
            u
            for u in plan["stage_units"]
            if u.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
            and u.get("status") == "NOT_STARTED"
        ]
        tdx_target_d = date.fromisoformat(plan["target_session"])
        if (
            _reuse_same_cutoff
            and _reuse.get("tdx_target") == tdx_target_d
            and "tdx_needed" in _reuse
        ):
            tdx_complete = not bool(_reuse.get("tdx_needed"))
        else:
            tdx_complete = bool(
                tdx_units
                and _check_tdx_sector_members_complete(
                    coordinator.config,
                    target_session=tdx_target_d,
                    cutoff=_plan_cutoff_date,
                    sector_pair=sector_pair,
                    preloaded_watermarks=coverage,
                )
            )
        if tdx_units and tdx_complete:
            for u in tdx_units:
                u["status"] = "NO_CHANGE"
    if (
        request["operation"] == "FILL_MISSING"
        and "BAOSTOCK_PRICES" in request["source_modules"]
    ):
        price_units = [
            u
            for u in plan["stage_units"]
            if u.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
            and u.get("status") == "NOT_STARTED"
        ]
        if price_units:
            price_days_needed = tuple(
                date.fromisoformat(d) if isinstance(d, str) else d
                for d in (
                    plan.get("baostock_price_output_sessions")
                    if plan.get("baostock_price_output_sessions") is not None
                    else plan.get("raw_history_sessions", ())
                )
            )
            if price_days_needed:
                reused_px_checked = set(_reuse.get("px_checked_sessions") or ())
                if (
                    _reuse_same_cutoff
                    and isinstance(_reuse.get("px_window_check"), Mapping)
                    and set(price_days_needed).issubset(reused_px_checked)
                ):
                    px_check = dict(_reuse["px_window_check"])
                else:
                    px_check = _check_baostock_prices_window_complete(
                        coordinator.config,
                        sessions=price_days_needed,
                        cutoff=_plan_cutoff_date,
                        preloaded_price_versions=coverage.get(
                            "price_coordinate_versions"
                        ),
                    )
                by_day = px_check.get("session_complete_by_day", {})
                scope_summary = plan.get("daily_scope_summary")
                scope_already_checked_exdiv = (
                    isinstance(scope_summary, Mapping)
                    and "pending_exdiv_sessions" in scope_summary
                )
                pending_exdiv_set = {
                    str(d)
                    for d in (
                        scope_summary.get("pending_exdiv_sessions")
                        if isinstance(scope_summary, Mapping)
                        else ()
                    )
                    or ()
                }
                if (
                    not pending_exdiv_set
                    and not scope_already_checked_exdiv
                    and px_check["complete"]
                ):
                    from stock_a.application.data_jobs_exdiv import (
                        detect_pending_exdiv_sessions_for_scope,
                    )

                    p_days, _ = detect_pending_exdiv_sessions_for_scope(
                        coordinator.config, sessions=price_days_needed
                    )
                    pending_exdiv_set = set(p_days)
                if pending_exdiv_set and px_check["complete"]:
                    plan["_pending_exdiv_rebase_only"] = True
                for u in price_units:
                    u_sess = u.get("target_session")
                    u_iso = (
                        u_sess.isoformat()
                        if isinstance(u_sess, date)
                        else str(u_sess or "")
                    )
                    if u_iso in pending_exdiv_set:
                        continue
                    if px_check["complete"] or by_day.get(u_iso) is True:
                        u["status"] = "NO_CHANGE"
    if request["operation"] == "FILL_MISSING" and not bool(
        request.get("replace_known_incomplete_observation_successors")
    ):
        prices_pending = any(
            u.get("stage_code") == "SOURCE_BAOSTOCK_PRICES"
            and u.get("status") == "NOT_STARTED"
            for u in plan["stage_units"]
        )
        tdx_pending = any(
            u.get("stage_code") == "SOURCE_SECTOR_MEMBERS"
            and u.get("status") == "NOT_STARTED"
            for u in plan["stage_units"]
        )
        idx_pending = any(
            u.get("stage_code") == "SOURCE_BAOSTOCK_MARKET_INDICES"
            and u.get("status") == "NOT_STARTED"
            for u in plan["stage_units"]
        )
        if not prices_pending:
            completed_by_mod = coverage.get("module_completed_sessions", {})
            watermarks = (
                _cov_wm_by_mod
                if isinstance(_cov_wm_by_mod, Mapping)
                else data_job_pg.read_module_completion_watermarks(
                    coordinator.config,
                    cutoff=_plan_cutoff_date,
                    fast_plan_mode=True,
                ).get("completed_sessions_by_module", {})
            )
            _scope_summary_cp = plan.get("daily_scope_summary")
            _auto_sched_by_mod = (
                _scope_summary_cp.get("module_sessions")
                if isinstance(_scope_summary_cp, Mapping)
                else None
            ) or {}
            _apply_fill_missing_completed_no_change(
                plan["stage_units"],
                completed_by_mod=completed_by_mod,
                watermarks=watermarks,
                fep_forced_by_mod=_fep_forced_by_mod,
                auto_sched_by_mod=_auto_sched_by_mod,
                tdx_pending=tdx_pending,
                idx_pending=idx_pending,
            )
        else:
            plan["_fill_missing_prices_pending_at_plan"] = True
    if "FEP_BASELINE" in request["selected_modules"]:
        fep_days = plan.get("module_output_sessions", {}).get("FEP_BASELINE", ())
        if fep_days:
            fep_target_dates = tuple(date.fromisoformat(d) for d in fep_days)
            fep_status = "NOT_STARTED"
            if request["operation"] == "FILL_MISSING":
                # C1: 计划阶段严禁调用 prepare_fep_baseline 重算完整统计，
                # 统一复用轻量只读完整性核验 inspect_fep_baseline_scope_completeness。
                from stock_a.storage.postgres.fep_baseline import (
                    inspect_fep_baseline_scope_completeness,
                )

                fep_rules = (
                    "LAUNCH_CONFIRM",
                    "RECOVERY_TURN",
                    "s1",
                    "s2",
                    "seed",
                )
                fep_horizons = (1, 3, 5)
                try:
                    if (
                        _reuse_same_cutoff
                        and isinstance(_reuse.get("fep_scope_check"), Mapping)
                        and tuple(sorted(set(fep_target_dates)))
                        == tuple(sorted(set(_reuse.get("fep_checked_sessions") or ())))
                    ):
                        scope_check = dict(_reuse["fep_scope_check"])
                    else:
                        scope_check = inspect_fep_baseline_scope_completeness(
                            coordinator.config,
                            research_cutoff=_plan_cutoff_date,
                            target_sessions=fep_target_dates,
                            rule_ids=fep_rules,
                            horizons=fep_horizons,
                            lightweight=True,
                        )
                    if scope_check.get("is_complete") and not any(
                        u.get("status") == "NOT_STARTED"
                        and u.get("stage_code")
                        in {
                            "CORE_PROFILE",
                            "CROSS_SECTION",
                            "STATIC_RESEARCH",
                            "D0_D1",
                            "FOCUS_RESEARCH_CONTEXT",
                            "FORWARD_PATH",
                            "MARKET_BREADTH",
                        }
                        for u in plan["stage_units"]
                    ):
                        fep_status = "NO_CHANGE"
                except Exception:  # noqa: BLE001 - 上游未就绪或冲突时交由执行阶段按真实依赖处理。
                    fep_status = "NOT_STARTED"
            _unit(
                plan["stage_units"],
                stage="FEP_BASELINE",
                target_session=date.fromisoformat(fep_days[-1]),
                business_table="stock.source_fep_baseline_facts",
                status=fep_status,
            )
    if "OBSERVATION_SEGMENTS" in request["selected_modules"]:
        seg_days = plan.get("module_output_sessions", {}).get(
            "OBSERVATION_SEGMENTS", ()
        )
        for day_text in seg_days:
            _unit(
                plan["stage_units"],
                stage="OBSERVATION_SEGMENTS",
                target_session=date.fromisoformat(day_text),
                business_table="stock.source_research_observation_segment_days",
                status="NOT_STARTED",
            )
    if "RPS_PULSE_GROUPS" in request["selected_modules"]:
        from stock_a.storage.postgres.source_rps_pulse_groups import (
            inspect_rps_pulse_groups_day_completeness,
        )

        rps_days = plan.get("module_output_sessions", {}).get("RPS_PULSE_GROUPS", ())
        rps_cutoff = date.fromisoformat(plan["research_cutoff"])
        _, _, _, rps_official = _load_calendar(rps_cutoff)
        rps_pos = {d: i for i, d in enumerate(rps_official)}
        upstream_pending_days: set[date] = {
            u["target_session"]
            for u in plan.get("stage_units", ())
            if u.get("status") == "NOT_STARTED"
            and u.get("stage_code")
            in {
                "CORE_PROFILE",
                "CROSS_SECTION",
                "STATIC_RESEARCH",
                "D0_D1",
                "D0",
                "D1",
                "FOCUS_FORMAL",
                "FOCUS_RESEARCH_CONTEXT",
                "SECTOR_PULSE",
                "SECTOR_TRANSITION",
                "SOURCE_BAOSTOCK_PRICES",
                "SOURCE_SECTOR_MEMBERS",
            }
            and isinstance(u.get("target_session"), date)
        }
        ep_caps_plan = plan.get("endpoint_capture_ids_by_session") or {}
        rps_completed_wm = set(_wm_by_mod.get("RPS_PULSE_GROUPS", ()))
        for day_text in rps_days:
            day_obj = date.fromisoformat(day_text)
            prev_obj = (
                rps_official[rps_pos[day_obj] - 1]
                if day_obj in rps_pos and rps_pos[day_obj] > 0
                else None
            )
            rps_status = "NOT_STARTED"
            upstream_dirty = day_obj in upstream_pending_days or (
                prev_obj is not None and prev_obj in upstream_pending_days
            )
            if request["operation"] == "FILL_MISSING" and not upstream_dirty:
                if day_text in rps_completed_wm:
                    rps_status = "NO_CHANGE"
                else:
                    day_qfq_cap = (
                        int(ep_caps_plan[day_text])
                        if day_text in ep_caps_plan
                        else None
                    )
                    try:
                        rps_check = inspect_rps_pulse_groups_day_completeness(
                            coordinator.config,
                            target_session=day_obj,
                            research_cutoff=rps_cutoff,
                            source_capture_id=day_qfq_cap,
                        )
                        if rps_check.get("is_complete"):
                            rps_status = "NO_CHANGE"
                    except Exception:  # noqa: BLE001 - 上游异常时交执行阶段按真实依赖处理。
                        rps_status = "NOT_STARTED"
            _unit(
                plan["stage_units"],
                stage="RPS_PULSE_GROUPS",
                target_session=day_obj,
                business_table="stock.source_rps_pulse_t0_change_facts",
                status=rps_status,
            )
    if "SECTOR_TRANSITION" in request["selected_modules"]:
        sector_source_will_generate = "TDX_SECTOR_MEMBERS" in request["source_modules"]
        unavailable = set(plan.get("sector_transition_insufficient_sessions", ()))
        for day in plan.get("sector_transition_sessions", ()):
            status = (
                "NOT_COMPUTED"
                if day in unavailable
                or (
                    sector_pair.get("status") != "AVAILABLE"
                    and not sector_source_will_generate
                )
                else "NOT_STARTED"
            )
            _unit(
                plan["stage_units"],
                stage="SECTOR_TRANSITION",
                target_session=date.fromisoformat(day),
                business_table="stock.source_sector_pulse_adjacent_transitions",
                status=status,
                error_code=(
                    "SECTOR_TRANSITION_INPUT_UNAVAILABLE"
                    if status == "NOT_COMPUTED"
                    else None
                ),
                error_message=(
                    "精确前序QFQ捕获或行业/GN快照输入不可用；相邻变化保留未计算。"
                    if status == "NOT_COMPUTED"
                    else None
                ),
            )
    if request["daily_mode"] == "FULL_THREE_LAYERS" or (
        request["mode"] == "INITIALIZE"
        and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
    ):
        for table, label, message in _UNCOORDINATED_RESEARCH_CONSUMERS:
            plan.setdefault("unplanned_producers", []).append(
                {
                    "stage_code": label,
                    "business_table": f"stock.{table}",
                    "status": "SKIPPED_NOT_IMPLEMENTED",
                    "reason_code": "PRODUCER_NOT_IN_JOB_COORDINATOR",
                    "message": message,
                }
            )
    if (
        request["mode"] == "INITIALIZE"
        and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
    ):
        target_sessions = tuple(plan.get("raw_history_sessions", ()))
        reset_preview = business_reset_pg.preview_business_fact_reset(
            coordinator.config,
            target_sessions=target_sessions,
            source_modules=tuple(request["source_modules"]),
            history_session_count=int(plan["history_session_count"]),
            module_output_session_counts=output_counts,
        )
        reset_preview.update(
            {
                "source_ready": False,
                "sources_ready": False,
                "source_preflight_status": "REQUIRED_BEFORE_DELETE",
                "source_preflight_required_before_delete": True,
                "source_preflight_message": "任务启动后将先验证BaoStock双坐标价格来源及TDX行业/GN成员来源；任一必需来源不完整时保留现有事实，不执行清理。",
                "irreversible_warning": "业务事实清理提交后不能直接撤销；只有删除前的全部来源与窗口预检通过才会清理。",
            }
        )
        plan["reset_preview"] = reset_preview
        plan["reset_preview_fingerprint"] = reset_preview["reset_preview_fingerprint"]
        if reset_preview.get("complete") is not True:
            plan["executable"] = False
            plan["status"] = "RESET_PREVIEW_INCOMPLETE"
            plan.setdefault("blocked_reasons", []).append(
                "RESET_PREVIEW_OR_DATABASE_IDENTITY_INCOMPLETE"
            )
        reset_target = date.fromisoformat(plan["target_session"])
        for row in reset_preview["affected_tables"]:
            _unit(
                plan["stage_units"],
                stage="BUSINESS_RESET",
                target_session=reset_target,
                business_table=row["table"],
            )
        if not coordinator.execution_authorized:
            plan["executable"] = False
            plan["status"] = "BLOCKED_NOT_AUTHORIZED"
            plan["blocked_reasons"] = list(
                dict.fromkeys(
                    [
                        *plan.get("blocked_reasons", ()),
                        "DATA_EXECUTION_NOT_AUTHORIZED",
                    ]
                )
            )
    if request["operation"] in _CLEANUP_OPERATIONS:
        derived_mods = list(request["base_modules"]) + list(request["research_modules"])
        if len(derived_mods) == 1 and not request["source_modules"]:
            cleanup_module = derived_mods[0]
            cleanup_days = plan.get("module_output_sessions", {}).get(
                cleanup_module, []
            )
            plan["cleanup_preview"] = data_job_pg.preview_derived_cleanup(
                coordinator.config,
                module_code=cleanup_module,
                target_sessions=tuple(date.fromisoformat(day) for day in cleanup_days),
                cutoff=coordinator.research_cutoff,
                formal_cohort_rule_ids=(
                    request.get("formal_cohort_rule_ids")
                    if cleanup_module == "FORMAL_COHORT"
                    else None
                ),
            )
            plan["cleanup_preview"]["module_label"] = _MODULES[cleanup_module][1]
        else:
            plan["cleanup_preview"] = {
                "complete": False,
                "reason": "ONLY_SINGLE_DERIVED_MODULE_ALLOWED",
                "raw_rows_untouched": True,
            }
        if plan["cleanup_preview"].get("complete") is not True:
            plan["executable"] = False
            plan["status"] = "CLEANUP_SCOPE_UNAVAILABLE"
            plan["blocked_reasons"] = list(
                dict.fromkeys(
                    [
                        *plan.get("blocked_reasons", ()),
                        "CLEANUP_SCOPE_UNAVAILABLE",
                    ]
                )
            )
    cache_settings = coordinator.read_source_cache_settings()
    plan["source_cache"] = cache_settings
    pending_external_source = any(
        u.get("stage_code")
        in {
            "SOURCE_BAOSTOCK_PRICES",
            "SOURCE_BAOSTOCK_UNIVERSE",
            "SOURCE_BAOSTOCK_MARKET_INDICES",
            "SOURCE_SECTOR_MEMBERS",
        }
        and u.get("status") == "NOT_STARTED"
        for u in plan.get("stage_units", ())
    )
    if (
        pending_external_source
        and cache_settings.get("source") != "DISABLED_BY_OVERRIDE"
        and not bool((cache_settings.get("validation") or {}).get("valid"))
    ):
        plan["executable"] = False
        plan["blocked_reasons"] = list(
            dict.fromkeys(
                [
                    *plan.get("blocked_reasons", ()),
                    "SOURCE_CACHE_UNAVAILABLE",
                ]
            )
        )
        if plan.get("status") in {"READY", "READY_WITH_INCOMPLETE_UNITS"}:
            plan["status"] = "BLOCKED_SOURCE_CACHE_UNAVAILABLE"

    # 最终写入门统一兜底：未获执行授权或存在任何阻断原因时，绝不允许被预览覆盖为可执行
    final_units = plan.get("stage_units") or ()
    plan["planned_unit_count"] = len(final_units)
    plan["planned_stage_summary"] = _summarize_planned_stages(final_units)
    if plan.get("operation") == "RECOMPUTE" and not plan.get(
        "include_downstream", False
    ):
        plan["unplanned_invalidation_warning"] = _preview_unplanned_r03_invalidation(
            coordinator.config,
            cutoff=date.fromisoformat(plan["research_cutoff"]),
            planned_modules={
                *request.get("base_modules", ()),
                *request.get("research_modules", ()),
            },
            module_output_sessions=plan.get("module_output_sessions") or {},
        )
    else:
        plan["unplanned_invalidation_warning"] = None
    if not coordinator.execution_authorized:
        plan["executable"] = False
        plan["blocked_reasons"] = list(
            dict.fromkeys(
                [
                    *plan.get("blocked_reasons", ()),
                    "DATA_EXECUTION_NOT_AUTHORIZED",
                ]
            )
        )
        if plan.get("status") in {"READY", "READY_WITH_INCOMPLETE_UNITS"}:
            plan["status"] = "BLOCKED_NOT_AUTHORIZED"
    elif plan.get("blocked_reasons"):
        plan["executable"] = False
    # 两类汇总摘要，供前端首屏清晰展示
    base_sessions_planned = list(plan.get("baostock_price_output_sessions") or ())
    raw_warmup_all = list(plan.get("raw_history_sessions") or ())
    warmup_earlier = [
        s
        for s in raw_warmup_all
        if not base_sessions_planned or s < base_sessions_planned[0]
    ]
    biz_sessions_union = sorted(
        {
            d
            for mod in (*request["base_modules"], *request["research_modules"])
            for d in plan.get("module_output_sessions", {}).get(mod, ())
        }
    )
    source_stage_codes = {
        "SOURCE_BAOSTOCK_PRICES",
        "SOURCE_BAOSTOCK_UNIVERSE",
        "SOURCE_BAOSTOCK_MARKET_INDICES",
        "SOURCE_SECTOR_MEMBERS",
    }
    base_units = [
        u for u in plan["stage_units"] if u.get("stage_code") in source_stage_codes
    ]
    biz_units = [
        u
        for u in plan["stage_units"]
        if u.get("stage_code") not in source_stage_codes
        and u.get("stage_code") != "BUSINESS_RESET"
    ]
    plan["two_layer_summary"] = {
        "base": {
            "requested_session_count": int(plan.get("history_session_count") or 0),
            "start_session": base_sessions_planned[0]
            if base_sessions_planned
            else None,
            "end_session": base_sessions_planned[-1] if base_sessions_planned else None,
            "planned_units": len(base_units),
            "pending_units": sum(
                1 for u in base_units if u.get("status") == "NOT_STARTED"
            ),
            "no_change_units": sum(
                1 for u in base_units if u.get("status") == "NO_CHANGE"
            ),
            "warmup_earlier_sessions": warmup_earlier,
            "missing_price_sessions": list(plan.get("missing_raw_sessions") or ()),
        },
        "business": {
            "requested_session_count": (
                int(request["business_output_session_count"])
                if request.get("business_output_session_count") is not None
                else len(biz_sessions_union)
            ),
            "start_session": biz_sessions_union[0] if biz_sessions_union else None,
            "end_session": biz_sessions_union[-1] if biz_sessions_union else None,
            "planned_sessions_count": len(biz_sessions_union),
            "planned_units": len(biz_units),
            "pending_units": sum(
                1 for u in biz_units if u.get("status") == "NOT_STARTED"
            ),
            "no_change_units": sum(
                1 for u in biz_units if u.get("status") == "NO_CHANGE"
            ),
            "not_due_units": sum(1 for u in biz_units if u.get("status") == "NOT_DUE"),
            "not_computed_units": sum(
                1 for u in biz_units if u.get("status") == "NOT_COMPUTED"
            ),
        },
    }
    plan["planned_unit_count"] = len(plan["stage_units"])
    plan["source_io_attempted"] = False
    plan["database_write_attempted"] = False
    return plan
