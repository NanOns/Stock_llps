"""动态补算单元构造、历史 R03 快照绑定恢复与断点续跑计划同步（M01/S10）。

从 application/data_jobs.py 按真实职责迁出，保持唯一实现：
1. 共享 _unit / _append_formal_cohort_rule_units / _apply_dynamic_recompute_units_to_plan；
2. 历史已完成与上游失效 R03 TDX 快照绑定读取与恢复；
3. sync_plan_with_persisted_progress（S10）：复用正常动态单元构造恢复规则键、module_output_sessions
   与已重开开放单元，不再手工拼接裸进度行。
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from typing import Any
from uuid import UUID

from stock_a.application.data_jobs_errors import (
    DataJobError,
    _COMPLETED_PROGRESS_STATUSES,
    _DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD,
    _R03_TABLE_BY_MODULE,
    _STAGE_ORDER,
    _STAGE_TABLES,
)
from stock_a.storage.postgres import data_jobs as data_job_pg


def _unit(
    units: list[dict[str, Any]],
    *,
    stage: str,
    target_session: date,
    business_table: str,
    status: str = "NOT_STARTED",
    error_code: str | None = None,
    error_message: str | None = None,
    source_capture_id: int | None = None,
    price_coordinates: Sequence[str] | None = None,
) -> None:
    units.append(
        {
            "stage_order": _STAGE_ORDER[stage],
            "stage_code": stage,
            "target_session": target_session,
            "business_table": business_table,
            "planned_units": 1,
            "status": status,
            "error_code": error_code,
            "error_message": error_message,
            "source_capture_id": source_capture_id,
            "price_coordinates": list(price_coordinates or ()),
        }
    )


def _append_formal_cohort_rule_units(
    units: list[dict[str, Any]],
    *,
    target_session: date,
    rule_id: str,
    tables: Sequence[str] | None = None,
    status: str = "NOT_STARTED",
) -> list[dict[str, Any]]:
    """正常计划与动态补算共享的 FORMAL_COHORT 规则单元构造函数（统一业务键与字段）。"""
    created: list[dict[str, Any]] = []
    for tbl in tables or _STAGE_TABLES["FORMAL_COHORT"]:
        _unit(
            units,
            stage="FORMAL_COHORT",
            target_session=target_session,
            business_table=tbl,
            status=status,
        )
        rule_unit = units[-1]
        rule_unit["stage_code"] = f"FORMAL_COHORT:{rule_id}"
        rule_unit["formal_cohort_rule_id"] = rule_id
        created.append(rule_unit)
    return created


def _dynamic_recompute_progress_tables(
    stage_code: str,
    module_code: str,
) -> tuple[str, ...]:
    """返回与正常计划及执行器一致的标准进度业务表清单（不混入无进度子表或跨模块表）。"""
    if stage_code == "D0_D1":
        if module_code == "D0":
            return (
                "stock.source_d0_launch_day_facts",
                "stock.source_research_enrollments",
            )
        if module_code == "D1":
            return (
                "stock.source_d1_structure_day_facts",
                "stock.source_d1_material_anchor_day_facts",
                "stock.source_d1_anchor_day_observations",
            )
    if stage_code == "MARKET_INDICES_ENV":
        return ("stock.source_market_environment_day_facts",)
    if stage_code in _R03_TABLE_BY_MODULE:
        return (_R03_TABLE_BY_MODULE[stage_code],)
    return tuple(_STAGE_TABLES.get(stage_code, ()))


def _apply_dynamic_recompute_units_to_plan(
    plan: dict[str, Any],
    *,
    recompute_sessions_by_table: Mapping[str, Sequence[str]],
    base_modules: set[str],
    research_modules: set[str],
    cohort_rule_ids_by_session: Mapping[str, Sequence[str]] | None = None,
) -> tuple[list[dict[str, Any]], list[date], dict[tuple[str, str, str], set[str]]]:
    """将价格变化/换基失效返回的表级重算日期按现役正常计划契约合并到 plan['stage_units']。

    - 复用正常 FORMAL_COHORT:{rule_id} + formal_cohort_rule_id 构造契约，正确复位已有 NO_CHANGE/完成任务并补充新任务；
    - 复用正常 R03/D0_D1/MARKET_INDICES_ENV 等标准业务表映射，同一模块同一业务日多个子表失效仅登记一次；
    - 返回 (需注册或复位的 PG 进度单元列表, 全部动态重算日期列表, 按 (stage_code, mod_code, layer) 归并的重算日期)。
    """
    from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

    # N06：SOURCE_ONLY 或纯来源初始化模式允许在来源事务内完成必要物理删除与旧进度失效，
    # 但绝不擅自扩大为全套研究计划，留待后续正常 FILL/日更按当前键核验补齐。
    if plan.get("daily_mode") == "SOURCE_ONLY" or (
        plan.get("mode") in ("INITIALIZE", "SOURCE_INIT")
        and not base_modules
        and not research_modules
        and not plan.get("base_modules")
        and not plan.get("research_modules")
    ):
        return [], [], {}

    stage_units_list = list(plan.get("stage_units", ()))

    def _unit_session_date(value: Any) -> date | None:
        if isinstance(value, date):
            return value
        if isinstance(value, str) and value:
            return date.fromisoformat(value)
        return None

    unit_index_by_key: dict[tuple[str, date, str], int] = {
        (
            str(u["stage_code"]),
            sess_d,
            str(u["business_table"]),
        ): idx
        for idx, u in enumerate(stage_units_list)
        if isinstance(u, Mapping)
        and (sess_d := _unit_session_date(u.get("target_session"))) is not None
    }
    mod_out_map = dict(plan.get("module_output_sessions") or {})
    dyn_units_to_register: list[dict[str, Any]] = []
    extra_days_by_stage_mod: dict[tuple[str, str, str], set[str]] = {}
    for tbl_name, day_isos in recompute_sessions_by_table.items():
        mapping_entry = _DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD.get(tbl_name)
        if mapping_entry is None:
            continue
        extra_days_by_stage_mod.setdefault(mapping_entry, set()).update(
            str(d) for d in day_isos
        )

    plan_cohort_rules_raw = plan.get("formal_cohort_rule_ids")
    default_cohort_rules = tuple(
        sorted(
            {
                str(r)
                for r in (
                    plan_cohort_rules_raw
                    if isinstance(plan_cohort_rules_raw, Sequence)
                    and not isinstance(plan_cohort_rules_raw, (str, bytes))
                    and plan_cohort_rules_raw
                    else ALL_FORMAL_COHORT_RULES
                )
                if str(r) in ALL_FORMAL_COHORT_RULES
            }
        )
    )

    for (
        st_code,
        mod_code,
        mod_layer,
    ), d_isos in extra_days_by_stage_mod.items():
        if not d_isos:
            continue
        if mod_layer == "LIMIT_SPECIALTY":
            tables_for_stage = _dynamic_recompute_progress_tables(st_code, mod_code)
            for d_iso in sorted(d_isos):
                d_obj = date.fromisoformat(d_iso)
                for b_tbl in tables_for_stage:
                    uk = (st_code, d_obj, b_tbl)
                    if uk in unit_index_by_key:
                        idx = unit_index_by_key[uk]
                        existing_u = dict(stage_units_list[idx])
                        # Q02：不依赖内存旧 status（同任务已完成单元在内存可能仍为 NOT_STARTED 或 PG 已同事务失效为 NOT_COMPUTED），
                        # 凡进入失效报告的受影响专题单元均须复位为 NOT_STARTED 并交 PG register_dynamic_progress_units 同步（PG 侧保护 RUNNING）。
                        existing_u["status"] = "NOT_STARTED"
                        existing_u["error_code"] = None
                        existing_u["error_message"] = None
                        stage_units_list[idx] = existing_u
                        dyn_units_to_register.append(existing_u)
                    else:
                        _unit(
                            stage_units_list,
                            stage=st_code,
                            target_session=d_obj,
                            business_table=b_tbl,
                            status="NOT_STARTED",
                        )
                        new_u = stage_units_list[-1]
                        unit_index_by_key[uk] = len(stage_units_list) - 1
                        dyn_units_to_register.append(new_u)
            continue
        if mod_layer == "BASE":
            base_modules.add(mod_code)
        else:
            research_modules.add(mod_code)
        merged_mod_days = sorted(set(mod_out_map.get(mod_code, ())) | d_isos)
        mod_out_map[mod_code] = merged_mod_days
        if mod_code == "CORE_PROFILE":
            plan["profile_output_sessions"] = sorted(
                set(plan.get("profile_output_sessions", ())) | d_isos
            )
        elif mod_code == "D0":
            plan["d0_output_sessions"] = sorted(
                set(plan.get("d0_output_sessions", ())) | d_isos
            )
        elif mod_code == "D1":
            plan["d1_output_sessions"] = sorted(
                set(plan.get("d1_output_sessions", ())) | d_isos
            )
        elif mod_code == "SECTOR_PULSE":
            plan["sector_pulse_sessions"] = sorted(
                set(plan.get("sector_pulse_sessions", ())) | d_isos
            )
        elif mod_code == "SECTOR_FOLLOWUP":
            plan["sector_followup_sessions"] = sorted(
                set(plan.get("sector_followup_sessions", ())) | d_isos
            )

        if st_code == "FORMAL_COHORT":
            cohort_tables = _STAGE_TABLES["FORMAL_COHORT"]
            for d_iso in sorted(d_isos):
                d_obj = date.fromisoformat(d_iso)
                override_rules = (
                    cohort_rule_ids_by_session.get(d_iso)
                    if isinstance(cohort_rule_ids_by_session, Mapping)
                    else None
                )
                if override_rules:
                    rules_for_day = tuple(
                        sorted(
                            {
                                str(r)
                                for r in override_rules
                                if str(r) in ALL_FORMAL_COHORT_RULES
                            }
                        )
                    )
                else:
                    existing_day_rules = {
                        str(
                            u.get("formal_cohort_rule_id")
                            or str(u.get("stage_code", "")).removeprefix(
                                "FORMAL_COHORT:"
                            )
                        )
                        for u in stage_units_list
                        if isinstance(u, Mapping)
                        and _unit_session_date(u.get("target_session")) == d_obj
                        and str(u.get("stage_code", "")).startswith("FORMAL_COHORT:")
                    }
                    rules_for_day = tuple(
                        sorted(
                            (set(default_cohort_rules) | existing_day_rules)
                            & set(ALL_FORMAL_COHORT_RULES)
                        )
                    )
                for rule_id in rules_for_day:
                    rule_stage_code = f"FORMAL_COHORT:{rule_id}"
                    for b_tbl in cohort_tables:
                        uk = (rule_stage_code, d_obj, b_tbl)
                        if uk in unit_index_by_key:
                            idx = unit_index_by_key[uk]
                            existing_u = dict(stage_units_list[idx])
                            existing_u["formal_cohort_rule_id"] = rule_id
                            if existing_u.get("status") != "NOT_STARTED":
                                existing_u["status"] = "NOT_STARTED"
                                existing_u["error_code"] = None
                                existing_u["error_message"] = None
                                stage_units_list[idx] = existing_u
                                dyn_units_to_register.append(existing_u)
                            else:
                                stage_units_list[idx] = existing_u
                        else:
                            created_units = _append_formal_cohort_rule_units(
                                stage_units_list,
                                target_session=d_obj,
                                rule_id=rule_id,
                                tables=(b_tbl,),
                                status="NOT_STARTED",
                            )
                            new_u = created_units[0]
                            unit_index_by_key[uk] = len(stage_units_list) - 1
                            dyn_units_to_register.append(new_u)
            continue

        tables_for_stage = _dynamic_recompute_progress_tables(st_code, mod_code)
        for d_iso in sorted(d_isos):
            d_obj = date.fromisoformat(d_iso)
            for b_tbl in tables_for_stage:
                uk = (st_code, d_obj, b_tbl)
                if uk in unit_index_by_key:
                    idx = unit_index_by_key[uk]
                    existing_u = dict(stage_units_list[idx])
                    if existing_u.get("status") != "NOT_STARTED":
                        existing_u["status"] = "NOT_STARTED"
                        existing_u["error_code"] = None
                        existing_u["error_message"] = None
                        stage_units_list[idx] = existing_u
                        dyn_units_to_register.append(existing_u)
                else:
                    _unit(
                        stage_units_list,
                        stage=st_code,
                        target_session=d_obj,
                        business_table=b_tbl,
                        status="NOT_STARTED",
                    )
                    new_u = stage_units_list[-1]
                    unit_index_by_key[uk] = len(stage_units_list) - 1
                    dyn_units_to_register.append(new_u)

    plan["module_output_sessions"] = mod_out_map
    plan["stage_units"] = stage_units_list
    plan["planned_unit_count"] = len(stage_units_list)
    all_dyn_days = sorted(
        {
            date.fromisoformat(d_iso)
            for d_set in extra_days_by_stage_mod.values()
            for d_iso in d_set
        }
    )
    return dyn_units_to_register, all_dyn_days, extra_days_by_stage_mod


def _is_verified_completed_progress_row(row: Mapping[str, Any]) -> bool:
    """复用现有正式完成条件判定历史进度行是否有效完成，排除仅计划性质的 NO_CHANGE。"""
    status = str(row.get("status") or "")
    if status not in _COMPLETED_PROGRESS_STATUSES:
        return False
    completed_at = row.get("completed_at")
    if not isinstance(completed_at, datetime):
        return False
    expected_rows = row.get("expected_rows")
    verified_rows = row.get("verified_rows")
    if (
        type(expected_rows) is not int
        or type(verified_rows) is not int
        or expected_rows < 0
        or verified_rows != expected_rows
    ):
        return False
    return True


def _valid_snapshot_pair_ids(value: Any) -> dict[str, int] | None:
    """校验并返回合法、互异、正整数的行业/概念快照 ID 配对。"""
    if not isinstance(value, Mapping) or set(value) != {"INDUSTRY", "CONCEPT"}:
        return None
    ind_id = value.get("INDUSTRY")
    con_id = value.get("CONCEPT")
    if (
        type(ind_id) is not int
        or type(con_id) is not int
        or ind_id <= 0
        or con_id <= 0
        or ind_id == con_id
    ):
        return None
    return {"INDUSTRY": ind_id, "CONCEPT": con_id}


def _reduce_completed_r03_snapshot_binding_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    exclude_job_id: Any = None,
    allowed_tables: frozenset[str] | set[str] | None = None,
) -> tuple[dict[str, dict[str, int]], dict[str, str]]:
    """从候选进度记录中严格归约每个历史研究日已有效完成的唯一合法 R03 成员快照原绑定。

    规则：
    1) 复用现有正式完成条件：status 属于 COMPLETED / ALREADY_COMPLETE / NO_CHANGE，
       且具备实际完成时间 completed_at、expected_rows >= 0 且 verified_rows == expected_rows；
       严禁采纳仅计划性质的 NO_CHANGE（completed_at/expected_rows/verified_rows 为空）
       及未有效完成的进度（RUNNING / FAILED / INTERRUPTED / INCOMPLETE / NOT_COMPUTED / CLEARED 等）；
    2) 排除当前运行任务自身（exclude_job_id）；
    3) 按 (target_session, business_table) 以实际完成时间 completed_at 取最新一条有效已完成进度行，
       严禁在最新有效完成行缺少合法配对快照时静默退回更老记录；
    4) 校验行业/概念快照 ID 互异为正整数，且在提供来源元数据时确认来源类别与 observed_at 同次观察一致；
    5) 同日多张 R03 业务表最新有效已完成绑定若不一致，标记冲突而不盲选。
    """
    valid_tables = (
        frozenset(allowed_tables)
        if allowed_tables is not None
        else frozenset(_R03_TABLE_BY_MODULE.values())
    )
    excl_job_str = str(exclude_job_id) if exclude_job_id is not None else None
    latest_by_day_table: dict[
        tuple[str, str], tuple[tuple[Any, ...], Mapping[str, Any]]
    ] = {}

    for seq_idx, row in enumerate(rows):
        if not isinstance(row, Mapping):
            continue
        if not _is_verified_completed_progress_row(row):
            continue
        row_job_id = row.get("job_id")
        if (
            excl_job_str is not None
            and row_job_id is not None
            and str(row_job_id) == excl_job_str
        ):
            continue
        b_tbl = str(row.get("business_table") or "")
        if b_tbl not in valid_tables:
            continue
        ts_raw = row.get("target_session")
        if isinstance(ts_raw, date):
            day_iso = ts_raw.isoformat()
        elif isinstance(ts_raw, str) and ts_raw:
            day_iso = ts_raw
        else:
            continue
        completed_at = row["completed_at"]
        assert isinstance(completed_at, datetime)
        completed_ts = completed_at.timestamp()
        updated_at = row.get("updated_at")
        updated_ts = (
            updated_at.timestamp()
            if isinstance(updated_at, datetime)
            else float(updated_at)
            if isinstance(updated_at, (int, float))
            else float("-inf")
        )
        rank_key = (
            completed_ts,
            updated_ts,
            str(row_job_id or ""),
            -seq_idx,
        )
        dt_key = (day_iso, b_tbl)
        prev = latest_by_day_table.get(dt_key)
        if prev is None or rank_key > prev[0]:
            latest_by_day_table[dt_key] = (rank_key, row)

    pairs_by_day: dict[str, set[tuple[int, int]]] = {}
    invalid_days: set[str] = set()
    for (day_iso, _b_tbl), (_rk, row) in latest_by_day_table.items():
        ind_id = row.get("industry_snapshot_id")
        con_id = row.get("concept_snapshot_id")
        if (
            type(ind_id) is not int
            or type(con_id) is not int
            or ind_id <= 0
            or con_id <= 0
            or ind_id == con_id
        ):
            invalid_days.add(day_iso)
            continue
        has_meta = any(
            k in row
            for k in (
                "industry_source_kind",
                "concept_source_kind",
                "industry_observed_at",
                "concept_observed_at",
            )
        )
        if has_meta:
            ind_kind = row.get("industry_source_kind")
            con_kind = row.get("concept_source_kind")
            ind_obs = row.get("industry_observed_at")
            con_obs = row.get("concept_observed_at")
            if (
                ind_kind != "TDX_TDXHY_CFG"
                or con_kind != "TDX_INFOHARBOR_BLOCK_DAT"
                or ind_obs is None
                or con_obs is None
                or ind_obs != con_obs
            ):
                invalid_days.add(day_iso)
                continue
        pairs_by_day.setdefault(day_iso, set()).add((ind_id, con_id))

    bindings: dict[str, dict[str, int]] = {}
    errors: dict[str, str] = {}
    for day_iso in sorted(set(pairs_by_day) | invalid_days):
        if day_iso in invalid_days:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
            continue
        day_pairs = pairs_by_day.get(day_iso, set())
        if len(day_pairs) == 1:
            ind_id, con_id = next(iter(day_pairs))
            bindings[day_iso] = {"INDUSTRY": ind_id, "CONCEPT": con_id}
        elif len(day_pairs) > 1:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
    return bindings, errors


def _read_completed_r03_historical_snapshot_bindings_in_cursor(
    cursor: Any,
    *,
    cutoff: date,
    exclude_job_id: Any = None,
) -> tuple[dict[str, dict[str, int]], dict[str, str]]:
    """在失效前只读查询截止日内各历史研究日已有效完成的 R03 成员快照原绑定。"""
    cursor.execute(
        """SELECT p.target_session,
                  p.business_table,
                  p.job_id,
                  p.status,
                  p.completed_at,
                  p.expected_rows,
                  p.verified_rows,
                  p.industry_snapshot_id,
                  p.concept_snapshot_id,
                  ind_s.source_kind AS industry_source_kind,
                  con_s.source_kind AS concept_source_kind,
                  ind_s.observed_at AS industry_observed_at,
                  con_s.observed_at AS concept_observed_at,
                  COALESCE(p.updated_at, j.updated_at) AS updated_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id = p.job_id
           LEFT JOIN stock.tdx_sector_source_snapshots ind_s
             ON ind_s.snapshot_id = p.industry_snapshot_id
           LEFT JOIN stock.tdx_sector_source_snapshots con_s
             ON con_s.snapshot_id = p.concept_snapshot_id
           WHERE p.target_session <= %s
             AND p.business_table = ANY(%s::text[])
             AND p.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
             AND NOT (
                 p.status = 'NO_CHANGE'
                 AND p.completed_at IS NULL
                 AND p.expected_rows IS NULL
             )
             AND p.completed_at IS NOT NULL
             AND p.expected_rows IS NOT NULL
             AND p.verified_rows IS NOT NULL
             AND p.expected_rows >= 0
             AND p.verified_rows = p.expected_rows
             AND (%s::uuid IS NULL OR p.job_id <> %s)
           ORDER BY p.target_session,
                    p.business_table,
                    p.completed_at DESC,
                    COALESCE(p.updated_at, j.updated_at) DESC,
                    p.job_id DESC""",
        (
            cutoff,
            list(_R03_TABLE_BY_MODULE.values()),
            exclude_job_id,
            exclude_job_id,
        ),
    )
    cols = (
        "target_session",
        "business_table",
        "job_id",
        "status",
        "completed_at",
        "expected_rows",
        "verified_rows",
        "industry_snapshot_id",
        "concept_snapshot_id",
        "industry_source_kind",
        "concept_source_kind",
        "industry_observed_at",
        "concept_observed_at",
        "updated_at",
    )
    rows = [dict(zip(cols, raw, strict=True)) for raw in cursor.fetchall()]
    return _reduce_completed_r03_snapshot_binding_rows(
        rows, exclude_job_id=exclude_job_id
    )


def _read_completed_r03_historical_snapshot_bindings(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    exclude_job_id: Any = None,
) -> tuple[dict[str, dict[str, int]], dict[str, str]]:
    """通过独立只读事务在失效前捕获历史研究日已有效完成的 R03 成员快照原绑定。"""
    from stock_a.storage.postgres import source_raw as _sr_snap

    with _sr_snap._transaction(
        config,
        write=False,
        statement_timeout_ms=10000,
    ) as (_conn_sn, cur_sn, _):
        return _read_completed_r03_historical_snapshot_bindings_in_cursor(
            cur_sn,
            cutoff=cutoff,
            exclude_job_id=exclude_job_id,
        )


def _reduce_upstream_invalidated_r03_snapshot_binding_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    candidate_days: Sequence[date] | None = None,
    allowed_tables: Sequence[str] | None = None,
    exclude_job_id: Any = None,
) -> tuple[list[date], dict[str, dict[str, int]], dict[str, str]]:
    """从被 UPSTREAM_SOURCE_CHANGED 失效的历史 R03 进度行中恢复中断前原绑定。

    - 仅识别 status='NOT_COMPUTED' 且 error_code='UPSTREAM_SOURCE_CHANGED' 的历史 R03 行；
    - 仅作用于 candidate_days 指定的待补算历史日（若传入）；
    - 严禁使用失效操作覆盖后的 updated_at 或 job_id 冒充原有效完成顺序：
      * 仅当同一 (target_session, business_table) 下全部候选行都具备真实原 completed_at 时，
        才按真实 completed_at 选出最新完成记录（并列不同绑定则标冲突）；
      * 当候选行缺少真实 completed_at（PG 失效已清空）时，仅当该 (target_session, business_table)
        下全部候选行合法且一致指向唯一快照对时才保留原绑定；若混杂非法/缺失记录或存在多个不同快照对，
        诚实标为 UNVERIFIED / CONFLICT。
    """
    valid_tables = (
        frozenset(allowed_tables)
        if allowed_tables is not None
        else frozenset(_R03_TABLE_BY_MODULE.values())
    )
    cand_iso = (
        frozenset(d.isoformat() for d in candidate_days if isinstance(d, date))
        if candidate_days is not None
        else None
    )
    excl_job_str = str(exclude_job_id) if exclude_job_id is not None else None
    rows_by_day_table: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    recovery_day_isos: set[str] = set()

    for row in rows:
        if not isinstance(row, Mapping):
            continue
        if (
            row.get("status") != "NOT_COMPUTED"
            or row.get("error_code") != "UPSTREAM_SOURCE_CHANGED"
        ):
            continue
        row_job_id = row.get("job_id")
        if (
            excl_job_str is not None
            and row_job_id is not None
            and str(row_job_id) == excl_job_str
        ):
            continue
        b_tbl = str(row.get("business_table") or "")
        if b_tbl not in valid_tables:
            continue
        ts_raw = row.get("target_session")
        if isinstance(ts_raw, date):
            day_iso = ts_raw.isoformat()
        elif isinstance(ts_raw, str) and ts_raw:
            day_iso = ts_raw
        else:
            continue
        if cand_iso is not None and day_iso not in cand_iso:
            continue
        recovery_day_isos.add(day_iso)
        rows_by_day_table.setdefault((day_iso, b_tbl), []).append(row)

    def _extract_valid_pair(row: Mapping[str, Any]) -> tuple[int, int] | None:
        ind_id = row.get("industry_snapshot_id")
        con_id = row.get("concept_snapshot_id")
        if (
            type(ind_id) is not int
            or type(con_id) is not int
            or ind_id <= 0
            or con_id <= 0
            or ind_id == con_id
        ):
            return None
        has_meta = any(
            k in row
            for k in (
                "industry_source_kind",
                "concept_source_kind",
                "industry_observed_at",
                "concept_observed_at",
            )
        )
        if has_meta:
            ind_kind = row.get("industry_source_kind")
            con_kind = row.get("concept_source_kind")
            ind_obs = row.get("industry_observed_at")
            con_obs = row.get("concept_observed_at")
            if (
                ind_kind != "TDX_TDXHY_CFG"
                or con_kind != "TDX_INFOHARBOR_BLOCK_DAT"
                or ind_obs is None
                or con_obs is None
                or ind_obs != con_obs
            ):
                return None
        return (ind_id, con_id)

    pairs_by_day: dict[str, set[tuple[int, int]]] = {}
    invalid_days: set[str] = set()
    conflict_days: set[str] = set()
    for (day_iso, _b_tbl), tbl_rows in rows_by_day_table.items():
        if all(isinstance(r.get("completed_at"), datetime) for r in tbl_rows):
            max_comp = max(r["completed_at"].timestamp() for r in tbl_rows)
            selected_rows = [
                r for r in tbl_rows if r["completed_at"].timestamp() == max_comp
            ]
        else:
            # 缺少真实原完成时间时，绝不用失效操作更新后的 updated_at 排序冒充原完成顺序
            selected_rows = tbl_rows

        tbl_pairs: set[tuple[int, int]] = set()
        tbl_invalid = False
        for row in selected_rows:
            pair = _extract_valid_pair(row)
            if pair is None:
                tbl_invalid = True
                break
            tbl_pairs.add(pair)
        if tbl_invalid:
            invalid_days.add(day_iso)
            continue
        if len(tbl_pairs) > 1:
            conflict_days.add(day_iso)
            continue
        if len(tbl_pairs) == 1:
            pairs_by_day.setdefault(day_iso, set()).update(tbl_pairs)

    bindings: dict[str, dict[str, int]] = {}
    errors: dict[str, str] = {}
    for day_iso in sorted(recovery_day_isos):
        if day_iso in invalid_days:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
            continue
        if day_iso in conflict_days:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
            continue
        day_pairs = pairs_by_day.get(day_iso, set())
        if len(day_pairs) == 1:
            ind_id, con_id = next(iter(day_pairs))
            bindings[day_iso] = {"INDUSTRY": ind_id, "CONCEPT": con_id}
        elif len(day_pairs) > 1:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
        else:
            errors[day_iso] = "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
    recovery_days = [date.fromisoformat(d) for d in sorted(recovery_day_isos)]
    return recovery_days, bindings, errors


def _read_persisted_upstream_invalidated_r03_snapshot_bindings_in_cursor(
    cursor: Any,
    *,
    cutoff: date,
    candidate_days: Sequence[date],
    exclude_job_id: Any = None,
) -> tuple[list[date], dict[str, dict[str, int]], dict[str, str]]:
    """只读恢复因除权换基中途退出而残留的 UPSTREAM_SOURCE_CHANGED 历史 R03 原绑定。"""
    cand_list = sorted(
        {d for d in candidate_days if isinstance(d, date) and d <= cutoff}
    )
    if not cand_list:
        return [], {}, {}
    cursor.execute(
        """SELECT p.target_session,
                  p.business_table,
                  p.job_id,
                  p.status,
                  p.error_code,
                  p.completed_at,
                  p.industry_snapshot_id,
                  p.concept_snapshot_id,
                  ind_s.source_kind AS industry_source_kind,
                  con_s.source_kind AS concept_source_kind,
                  ind_s.observed_at AS industry_observed_at,
                  con_s.observed_at AS concept_observed_at
           FROM stock.data_job_progress p
           JOIN stock.data_jobs j ON j.job_id = p.job_id
           LEFT JOIN stock.tdx_sector_source_snapshots ind_s
             ON ind_s.snapshot_id = p.industry_snapshot_id
           LEFT JOIN stock.tdx_sector_source_snapshots con_s
             ON con_s.snapshot_id = p.concept_snapshot_id
           WHERE p.target_session = ANY(%s)
             AND p.business_table = ANY(%s::text[])
             AND p.status = 'NOT_COMPUTED'
             AND p.error_code = 'UPSTREAM_SOURCE_CHANGED'
             AND (%s::uuid IS NULL OR p.job_id <> %s)
           ORDER BY p.target_session,
                    p.business_table,
                    p.job_id""",
        (
            cand_list,
            list(_R03_TABLE_BY_MODULE.values()),
            exclude_job_id,
            exclude_job_id,
        ),
    )
    cols = (
        "target_session",
        "business_table",
        "job_id",
        "status",
        "error_code",
        "completed_at",
        "industry_snapshot_id",
        "concept_snapshot_id",
        "industry_source_kind",
        "concept_source_kind",
        "industry_observed_at",
        "concept_observed_at",
    )
    inv_rows = [dict(zip(cols, raw, strict=True)) for raw in cursor.fetchall()]
    recovery_days, inv_bindings, inv_errors = (
        _reduce_upstream_invalidated_r03_snapshot_binding_rows(
            inv_rows,
            candidate_days=cand_list,
            exclude_job_id=exclude_job_id,
        )
    )
    if not recovery_days:
        return [], {}, {}

    # 同步读取截止日内其他仍处于有效完成状态的历史 R03 原绑定（供 t-1 / t-3 端点与同日未失效表核对）
    comp_bindings, comp_errors = (
        _read_completed_r03_historical_snapshot_bindings_in_cursor(
            cursor,
            cutoff=cutoff,
            exclude_job_id=exclude_job_id,
        )
    )
    merged_bindings: dict[str, dict[str, int]] = dict(comp_bindings)
    merged_errors: dict[str, str] = dict(comp_errors)
    for rec_day in recovery_days:
        day_iso = rec_day.isoformat()
        if day_iso in inv_errors:
            merged_bindings.pop(day_iso, None)
            merged_errors[day_iso] = inv_errors[day_iso]
        elif day_iso in inv_bindings:
            comp_pair = comp_bindings.get(day_iso)
            if day_iso in comp_errors:
                merged_bindings.pop(day_iso, None)
                merged_errors[day_iso] = comp_errors[day_iso]
            elif comp_pair is not None and comp_pair != inv_bindings[day_iso]:
                merged_bindings.pop(day_iso, None)
                merged_errors[day_iso] = (
                    "DYNAMIC_R03_HISTORICAL_SNAPSHOT_BINDING_CONFLICT"
                )
            else:
                merged_bindings[day_iso] = dict(inv_bindings[day_iso])
                merged_errors.pop(day_iso, None)
    return recovery_days, merged_bindings, merged_errors


def _restore_persisted_dynamic_historical_r03_snapshot_bindings(
    config: Mapping[str, Any],
    plan: dict[str, Any],
    *,
    exclude_job_id: Any = None,
) -> dict[str, Any]:
    """重新建立计划时，从 PG 持久化失效记录恢复中断前历史 R03 成员快照原绑定。

    - 不影响 RESET_ALL_BUSINESS_FACTS、首次 NON_PIT 初始化与当日目标会话生产；
    - 仅当存在早于 target_session 的待补算 R03 单元，且 PG 中存在 UPSTREAM_SOURCE_CHANGED 失效记录时生效。
    """
    if (
        not isinstance(plan, dict)
        or plan.get("initialization_mode") == "RESET_ALL_BUSINESS_FACTS"
        or plan.get("status")
        in {"NOT_INITIALIZED", "NO_CHANGE", "BLOCKED_NOT_AUTHORIZED"}
    ):
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    target_raw = plan.get("target_session")
    cutoff_raw = plan.get("research_cutoff")
    try:
        target_day = (
            target_raw
            if isinstance(target_raw, date)
            else date.fromisoformat(str(target_raw))
        )
        cutoff_day = (
            cutoff_raw
            if isinstance(cutoff_raw, date)
            else date.fromisoformat(str(cutoff_raw))
        )
    except (TypeError, ValueError):
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    candidate_days: set[date] = set()
    for unit in plan.get("stage_units", ()):
        if (
            not isinstance(unit, Mapping)
            or unit.get("stage_code") not in _R03_TABLE_BY_MODULE
            or unit.get("status") != "NOT_STARTED"
        ):
            continue
        u_sess = unit.get("target_session")
        u_day = (
            u_sess
            if isinstance(u_sess, date)
            else (
                date.fromisoformat(u_sess)
                if isinstance(u_sess, str) and u_sess
                else None
            )
        )
        if u_day is not None and u_day < target_day:
            candidate_days.add(u_day)
    if not candidate_days:
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    from stock_a.storage.postgres import source_raw as _sr_snap

    with _sr_snap._transaction(
        config,
        write=False,
        statement_timeout_ms=10000,
    ) as (_conn_rec, cur_rec, _):
        recovery_days, rec_bindings, rec_errors = (
            _read_persisted_upstream_invalidated_r03_snapshot_bindings_in_cursor(
                cur_rec,
                cutoff=cutoff_day,
                candidate_days=sorted(candidate_days),
                exclude_job_id=exclude_job_id,
            )
        )
    if not recovery_days:
        return {
            "protected_sessions": [],
            "verified_sessions": [],
            "missing_sessions": {},
        }
    return _apply_dynamic_historical_r03_snapshot_bindings(
        plan,
        dynamic_r03_days=recovery_days,
        historical_completed_bindings=rec_bindings,
        historical_binding_errors=rec_errors,
    )


def _apply_dynamic_historical_r03_snapshot_bindings(
    plan: dict[str, Any],
    *,
    dynamic_r03_days: Sequence[date],
    historical_completed_bindings: Mapping[str, Mapping[str, int]],
    historical_binding_errors: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """委托 data_jobs_exdiv 为动态历史 R03 补算路径写入已验证原绑定。"""
    from stock_a.application.data_jobs_exdiv import (
        apply_dynamic_historical_r03_snapshot_bindings_impl,
    )

    return apply_dynamic_historical_r03_snapshot_bindings_impl(
        plan,
        dynamic_r03_days=dynamic_r03_days,
        historical_completed_bindings=historical_completed_bindings,
        historical_binding_errors=historical_binding_errors,
    )


def _resolve_protected_dynamic_historical_snapshot_pair(
    plan: Mapping[str, Any],
    day_text: str,
) -> tuple[bool, dict[str, int] | None]:
    """若 day_text 属于动态历史保护日，仅返回已验证历史原绑定，缺证或冲突时直接抛 DataJobError。"""
    dyn_hist_days = plan.get("_dynamic_historical_r03_sessions")
    is_dynamic_historical = (
        isinstance(dyn_hist_days, (set, frozenset, list, tuple))
        and day_text in dyn_hist_days
    )
    if not is_dynamic_historical:
        return False, None
    verified_map = plan.get("_dynamic_historical_r03_verified_snapshots")
    bound_pair = (
        _valid_snapshot_pair_ids(verified_map.get(day_text))
        if isinstance(verified_map, Mapping)
        else None
    )
    if bound_pair is None:
        err_map = plan.get("_dynamic_historical_r03_snapshot_errors")
        err_code = (
            str(err_map.get(day_text))
            if isinstance(err_map, Mapping) and err_map.get(day_text)
            else "DYNAMIC_R03_HISTORICAL_SNAPSHOT_UNVERIFIED"
        )
        raise DataJobError(
            err_code,
            f"动态历史R03研究日({day_text})无法确认已有效完成的原绑定TDX行业/概念成员快照，拒绝以未完成进度或本次新快照替代。",
            status=409,
        )
    return True, dict(bound_pair)


def _resolve_day_sector_snapshots_for_execution(
    plan: Mapping[str, Any],
    *,
    day_key: str,
    fallback_snapshot_ids: Mapping[str, int] | None,
    fallback_resolver: Callable[[], dict[str, int]],
) -> dict[str, int]:
    """按日期解析业务执行所需板块成员快照，严禁动态历史保护日回退本次新快照。"""
    is_protected, bound_pair = _resolve_protected_dynamic_historical_snapshot_pair(
        plan, day_key
    )
    if is_protected:
        assert bound_pair is not None
        return dict(bound_pair)
    snap_by_day = plan.get("sector_snapshot_ids_by_session")
    if isinstance(snap_by_day, Mapping) and day_key in snap_by_day:
        return dict(snap_by_day[day_key])
    return (
        dict(fallback_snapshot_ids)
        if fallback_snapshot_ids is not None
        else fallback_resolver()
    )


def _resolve_sector_transition_snapshots_for_execution(
    plan: Mapping[str, Any],
    *,
    target_text: str,
    previous_text: str,
    stored_prev_snapshots: Mapping[str, int] | None,
    fallback_snapshot_ids: Mapping[str, int] | None,
    fallback_resolver: Callable[[], dict[str, int]],
) -> tuple[dict[str, int], dict[str, int]]:
    """解析 SECTOR_TRANSITION 的目标日与前一日成员快照，严禁受保护历史日回退新快照。"""
    target_snapshots = _resolve_day_sector_snapshots_for_execution(
        plan,
        day_key=target_text,
        fallback_snapshot_ids=fallback_snapshot_ids,
        fallback_resolver=fallback_resolver,
    )
    if stored_prev_snapshots is not None:
        prev_snapshots = dict(stored_prev_snapshots)
    else:
        is_prev_protected, prev_bound = (
            _resolve_protected_dynamic_historical_snapshot_pair(plan, previous_text)
        )
        if is_prev_protected:
            assert prev_bound is not None
            prev_snapshots = dict(prev_bound)
        else:
            explicit_snap_map = plan.get("sector_snapshot_ids_by_session")
            if (
                isinstance(explicit_snap_map, Mapping)
                and previous_text in explicit_snap_map
            ):
                prev_snapshots = dict(explicit_snap_map[previous_text])
            else:
                prev_snapshots = dict(target_snapshots)
    return target_snapshots, prev_snapshots


def _update_plan_sector_snapshots_after_membership_stage(
    plan: dict[str, Any],
    *,
    snapshot_ids: Mapping[str, int],
    units: Sequence[Mapping[str, Any]],
    stored_prev_snaps: Mapping[date, Mapping[str, int]],
) -> None:
    """在板块成员阶段完成后更新计划默认快照映射，同时保护已确认历史绑定及缺证保护日不被覆盖。"""
    plan["sector_snapshot_ids"] = dict(snapshot_ids)
    snap_by_day = plan.get("sector_snapshot_ids_by_session")
    if not isinstance(snap_by_day, dict):
        return
    protected_days = {
        str(x) for x in (plan.get("_dynamic_historical_r03_sessions") or ()) if x
    }
    verified_map = plan.get("_dynamic_historical_r03_verified_snapshots")
    verified_days = (
        {
            str(k): valid_p
            for k, v in verified_map.items()
            if (valid_p := _valid_snapshot_pair_ids(v)) is not None
        }
        if isinstance(verified_map, Mapping)
        else {}
    )

    stored_by_iso = {
        (d.isoformat() if isinstance(d, date) else str(d)): valid_p
        for d, v in (stored_prev_snaps or {}).items()
        if (valid_p := _valid_snapshot_pair_ids(v)) is not None
    }
    target_day_key = plan.get("target_session")

    def _assign_if_unprotected(day_key: str) -> None:
        if not day_key:
            return
        if day_key in protected_days:
            if day_key in verified_days:
                snap_by_day[day_key] = dict(verified_days[day_key])
            else:
                snap_by_day.pop(day_key, None)
            return
        if day_key in verified_days:
            snap_by_day[day_key] = dict(verified_days[day_key])
            return
        if (
            isinstance(target_day_key, str)
            and target_day_key
            and day_key < target_day_key
            and day_key in stored_by_iso
        ):
            snap_by_day[day_key] = dict(stored_by_iso[day_key])
            return
        snap_by_day[day_key] = dict(snapshot_ids)

    if isinstance(target_day_key, str) and target_day_key:
        _assign_if_unprotected(target_day_key)
    for unit in units:
        u_day = unit.get("target_session")
        u_day_key = u_day.isoformat() if isinstance(u_day, date) else str(u_day or "")
        if u_day_key:
            _assign_if_unprotected(u_day_key)
    transition_pairs = plan.get("sector_transition_pairs")
    if isinstance(transition_pairs, Mapping):
        for prev_text in transition_pairs.values():
            if not isinstance(prev_text, str) or not prev_text:
                continue
            prev_day = date.fromisoformat(prev_text)
            if prev_day not in stored_prev_snaps:
                _assign_if_unprotected(prev_text)


def _resolve_r03_session_snapshots_for_execution(
    plan: Mapping[str, Any],
    *,
    day_text: str,
    t1_day: date | None,
    t3_day: date | None,
    fallback_snapshot_ids: Mapping[str, int] | None,
    fallback_resolver: Callable[[], dict[str, int]],
) -> tuple[dict[str, int], dict[str, dict[str, int] | None]]:
    """在 R03 实际执行入口解析主日与 t-1/t-3 端点成员快照。

    - 动态历史补算路径（day_text 属于 plan['_dynamic_historical_r03_sessions']）：
      仅允许使用经前置有效完成进度验证的原绑定快照，严禁回退至 fallback_snapshot_ids 或本次新快照；
      无法确认合法原绑定时抛出 DataJobError 诚实披露缺证。
      t-1 / t-3 端点同样只使用已验证历史原绑定，缺失时传 None。
    - 正常 NON_PIT 初始化与常规当日执行路径：
      完全保留既有解析与回退规则不变。
    """
    is_dynamic_historical, bound_pair = (
        _resolve_protected_dynamic_historical_snapshot_pair(plan, day_text)
    )
    if is_dynamic_historical:
        assert bound_pair is not None
        verified_map = plan.get("_dynamic_historical_r03_verified_snapshots")

        def _verified_ep(ep_day: date | None) -> dict[str, int] | None:
            if ep_day is None or not isinstance(verified_map, Mapping):
                return None
            return _valid_snapshot_pair_ids(verified_map.get(ep_day.isoformat()))

        snaps_for_endpoints: dict[str, dict[str, int] | None] = {
            "t": dict(bound_pair),
            "t1": _verified_ep(t1_day),
            "t3": _verified_ep(t3_day),
        }
        return dict(bound_pair), snaps_for_endpoints

    snap_by_day = plan.get("sector_snapshot_ids_by_session")
    if isinstance(snap_by_day, Mapping) and day_text in snap_by_day:
        resolved_snapshots = dict(snap_by_day[day_text])
    else:
        resolved_snapshots = (
            dict(fallback_snapshot_ids)
            if fallback_snapshot_ids is not None
            else fallback_resolver()
        )
    if isinstance(snap_by_day, Mapping):
        snaps_for_endpoints = {
            "t": resolved_snapshots,
            "t1": (
                snap_by_day.get(t1_day.isoformat())
                if t1_day is not None and t1_day.isoformat() in snap_by_day
                else None
            ),
            "t3": (
                snap_by_day.get(t3_day.isoformat())
                if t3_day is not None and t3_day.isoformat() in snap_by_day
                else None
            ),
        }
    else:
        snaps_for_endpoints = {
            "t": resolved_snapshots,
            "t1": resolved_snapshots,
            "t3": resolved_snapshots,
        }
    return resolved_snapshots, snaps_for_endpoints


def _is_persisted_progress_row_closed(row: Mapping[str, Any]) -> bool:
    """判定 PG 持久进度行是否已合法闭合，不因 verified_at 单字段替代完整核验。"""
    status = str(row.get("status") or "")
    if status in {"NOT_DUE", "SKIPPED_BY_USER", "SKIPPED_NOT_IMPLEMENTED"}:
        return True
    verified_at = row.get("verified_at")
    completed_at = row.get("completed_at")
    if status == "CLEARED":
        return verified_at is not None and completed_at is not None
    if status in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}:
        if verified_at is None or completed_at is None:
            return False
        verified_rows = row.get("verified_rows")
        if type(verified_rows) is not int or verified_rows < 0:
            return False
        expected_rows = row.get("expected_rows")
        if expected_rows is not None and (
            type(expected_rows) is not int
            or expected_rows < 0
            or verified_rows != expected_rows
        ):
            return False
        return True
    return False


def sync_plan_with_persisted_progress(
    config: Mapping[str, Any],
    *,
    job_id: UUID,
    plan: Mapping[str, Any],
) -> dict[str, Any]:
    """S10/F02：断点续跑前将 PG 已核验落盘的完成单元与动态开放单元同步回内存 plan（纯只读）。

    1. 已核验闭合单元（跳过态，或同时满足 verified_at/completed_at/行数核验）同步为闭合态；
    2. 原 plan 中为完成态、但在 PG 中因动态失效重开（NOT_STARTED/INCOMPLETE/FAILED/INTERRUPTED）的单元复位为 NOT_STARTED；
    3. 缺失于原 plan 的动态开放业务单元复用 _apply_dynamic_recompute_units_to_plan 恢复真实规则键（如 formal_cohort_rule_id）、
       module_output_sessions 及模块集合；
    4. 保持 PG 中独立有效的已完成兄弟键不被误重开，不重复登记已存在的开放键，仅将 PG 缺失的必需动态单元输出到
       updated_plan['_pending_dynamic_progress_units'] 供续跑 Coordinator 在执行前落库；
    5. 同步恢复动态日期所需的价格捕获映射、画像窗口及历史 R03 快照绑定，不扩正式输出范围；
    6. 仅当 SOURCE_BAOSTOCK_PRICES 对应日期在 PG 中已闭合且双坐标台账均 COMPLETE 无脏边时，才从 baostock_price_output_sessions 剔除。
    """
    resumed = data_job_pg.read_job(config, job_id=job_id)
    open_statuses = {"NOT_STARTED", "INCOMPLETE", "FAILED", "INTERRUPTED"}
    persisted_progress = (
        resumed.get("progress", ()) if isinstance(resumed, Mapping) else ()
    )
    persisted_closed_map: dict[tuple[str, date, str], str] = {}
    persisted_open_rows: dict[tuple[str, date, str], Mapping[str, Any]] = {}
    persisted_status_by_key: dict[tuple[str, date, str], str] = {}
    for p_unit in persisted_progress:
        if not isinstance(p_unit, Mapping):
            continue
        p_status = str(p_unit.get("status") or "")
        p_sess = p_unit.get("target_session")
        if isinstance(p_sess, str):
            p_sess = date.fromisoformat(p_sess)
        if not isinstance(p_sess, date):
            continue
        p_key = (
            str(p_unit.get("stage_code") or ""),
            p_sess,
            str(p_unit.get("business_table") or ""),
        )
        persisted_status_by_key[p_key] = p_status
        if _is_persisted_progress_row_closed(p_unit):
            persisted_closed_map[p_key] = p_status
        elif p_status in open_statuses or (
            p_status == "NOT_COMPUTED"
            and str(p_unit.get("error_code") or "") == "UPSTREAM_SOURCE_CHANGED"
        ):
            persisted_open_rows[p_key] = p_unit
    if not persisted_closed_map and not persisted_open_rows:
        cleaned = dict(plan)
        cleaned.pop("_pending_dynamic_progress_units", None)
        return cleaned

    updated_plan: dict[str, Any] = dict(plan)
    updated_plan.pop("_pending_dynamic_progress_units", None)
    synced_units: list[Any] = []
    seen_keys: set[tuple[str, date, str]] = set()
    for unit in plan.get("stage_units", ()):
        if isinstance(unit, Mapping):
            u_sess = unit.get("target_session")
            if isinstance(u_sess, str):
                u_sess = date.fromisoformat(u_sess)
            u_key = (
                str(unit.get("stage_code") or ""),
                u_sess,
                str(unit.get("business_table") or ""),
            )
            if isinstance(u_sess, date):
                seen_keys.add(u_key)
            closed_st = persisted_closed_map.get(u_key)
            if closed_st is not None and unit.get("status") in open_statuses:
                updated_unit = dict(unit)
                updated_unit["status"] = closed_st
                synced_units.append(updated_unit)
                continue
            if u_key in persisted_open_rows and unit.get("status") not in open_statuses:
                # PG 侧已因动态失效重开，必须复位原 plan 中的完成态单元
                reopened_unit = dict(unit)
                reopened_unit["status"] = "NOT_STARTED"
                reopened_unit["error_code"] = None
                reopened_unit["error_message"] = None
                if u_key[0].startswith("FORMAL_COHORT:"):
                    reopened_unit["formal_cohort_rule_id"] = u_key[0].removeprefix(
                        "FORMAL_COHORT:"
                    )
                synced_units.append(reopened_unit)
                continue
        synced_units.append(unit)
    updated_plan["stage_units"] = synced_units

    # S10/F02：对缺失于原 plan 或已重开的动态开放单元，统一复用 _apply_dynamic_recompute_units_to_plan 恢复完整可执行结构
    recompute_by_table: dict[str, set[str]] = {}
    cohort_rules_by_session: dict[str, set[str]] = {}
    unmapped_open_source_units: list[
        tuple[tuple[str, date, str], Mapping[str, Any]]
    ] = []
    for p_key, p_unit in persisted_open_rows.items():
        st_code, sess_d, b_tbl = p_key
        sess_iso = sess_d.isoformat()
        if st_code.startswith("FORMAL_COHORT:"):
            rule_id = st_code.removeprefix("FORMAL_COHORT:").strip()
            if rule_id:
                cohort_rules_by_session.setdefault(sess_iso, set()).add(rule_id)
            recompute_by_table.setdefault(b_tbl, set()).add(sess_iso)
            continue
        if b_tbl in _DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD:
            recompute_by_table.setdefault(b_tbl, set()).add(sess_iso)
            continue
        if p_key not in seen_keys:
            unmapped_open_source_units.append((p_key, p_unit))

    def _unit_key_of(u: Mapping[str, Any]) -> tuple[str, date, str] | None:
        u_sess = u.get("target_session")
        if isinstance(u_sess, str) and u_sess:
            u_sess = date.fromisoformat(u_sess)
        if not isinstance(u_sess, date):
            return None
        return (
            str(u.get("stage_code") or ""),
            u_sess,
            str(u.get("business_table") or ""),
        )

    pending_dynamic_progress_units: list[dict[str, Any]] = []
    all_dyn_days: list[date] = []
    extra_days_by_stage_mod: dict[tuple[str, str, str], set[str]] = {}
    if recompute_by_table:
        base_mods = set(updated_plan.get("base_modules") or ())
        research_mods = set(updated_plan.get("research_modules") or ())
        _dyn_units_to_register, all_dyn_days, extra_days_by_stage_mod = (
            _apply_dynamic_recompute_units_to_plan(
                updated_plan,
                recompute_sessions_by_table={
                    tbl: sorted(days) for tbl, days in recompute_by_table.items()
                },
                base_modules=base_mods,
                research_modules=research_mods,
                cohort_rule_ids_by_session={
                    day_iso: sorted(rules)
                    for day_iso, rules in cohort_rules_by_session.items()
                }
                or None,
            )
        )
        updated_plan["base_modules"] = sorted(base_mods)
        updated_plan["research_modules"] = sorted(research_mods)

    # 保护 PG 中独立有效的已完成兄弟键，禁止被动态补齐误重开
    protected_units: list[Any] = []
    for u in updated_plan.get("stage_units", ()):
        if isinstance(u, Mapping):
            uk = _unit_key_of(u)
            if (
                uk is not None
                and uk in persisted_closed_map
                and uk not in persisted_open_rows
                and u.get("status") in open_statuses
            ):
                restored_u = dict(u)
                restored_u["status"] = persisted_closed_map[uk]
                protected_units.append(restored_u)
                continue
        protected_units.append(u)
    updated_plan["stage_units"] = protected_units
    updated_plan["planned_unit_count"] = len(protected_units)

    if unmapped_open_source_units:
        stage_units_list = list(updated_plan.get("stage_units") or ())
        for (st_code, sess_d, b_tbl), _p_unit in unmapped_open_source_units:
            _unit(
                stage_units_list,
                stage=st_code,
                target_session=sess_d,
                business_table=b_tbl,
                status="NOT_STARTED",
            )
        updated_plan["stage_units"] = stage_units_list
        updated_plan["planned_unit_count"] = len(stage_units_list)

    # G03：按最终实际待执行键与 PG 持久进度键比较，确保已存在于内存但尚未在 PG 登记的
    # NOT_STARTED / 开放待执行单元不被遗漏，同时保护合法完成单元与 RUNNING 单元并确保重复恢复幂等。
    seen_pending_keys: set[tuple[str, date, str]] = set()
    for final_u in updated_plan.get("stage_units", ()):
        if not isinstance(final_u, Mapping):
            continue
        if final_u.get("status") not in open_statuses:
            continue
        uk = _unit_key_of(final_u)
        if uk is None or uk in seen_pending_keys:
            continue
        if (
            uk in persisted_open_rows
            or uk in persisted_closed_map
            or persisted_status_by_key.get(uk) == "RUNNING"
        ):
            continue
        seen_pending_keys.add(uk)
        pending_dynamic_progress_units.append(dict(final_u))

    if pending_dynamic_progress_units:
        updated_plan["_pending_dynamic_progress_units"] = pending_dynamic_progress_units

    # F02：同步动态日期所需的价格捕获映射与画像窗口依赖（仅补缺，不扩正式输出范围）
    if all_dyn_days:
        raw_cutoff = updated_plan.get("research_cutoff")
        cutoff_d = (
            raw_cutoff
            if isinstance(raw_cutoff, date)
            else (
                date.fromisoformat(raw_cutoff)
                if isinstance(raw_cutoff, str) and raw_cutoff
                else None
            )
        )
        existing_ep_by_sess = dict(
            updated_plan.get("endpoint_capture_ids_by_session") or {}
        )
        missing_ep_days = [
            d for d in all_dyn_days if d.isoformat() not in existing_ep_by_sess
        ]
        if missing_ep_days and cutoff_d is not None:
            from stock_a.application.data_jobs_price_stage import (
                _check_baostock_prices_window_complete,
            )

            dyn_px = _check_baostock_prices_window_complete(
                config,
                sessions=missing_ep_days,
                cutoff=cutoff_d,
            )
            existing_ep_by_coord = {
                str(ck): dict(smap)
                for ck, smap in (
                    updated_plan.get("endpoint_capture_ids_by_session_coordinate") or {}
                ).items()
                if isinstance(smap, Mapping)
            }
            for ck, smap in dyn_px[
                "endpoint_capture_ids_by_session_coordinate"
            ].items():
                coord_bucket = existing_ep_by_coord.setdefault(str(ck), {})
                for s_iso, cap_val in smap.items():
                    coord_bucket.setdefault(s_iso, cap_val)
            updated_plan["endpoint_capture_ids_by_session_coordinate"] = (
                existing_ep_by_coord
            )
            for s_iso, cap_val in dyn_px["endpoint_capture_ids_by_session"].items():
                existing_ep_by_sess.setdefault(s_iso, cap_val)
            updated_plan["endpoint_capture_ids_by_session"] = existing_ep_by_sess

        # H02/I01：复用现役官方日历加载与正常生产窗口算法，补齐 CORE_PROFILE / D0(含STATIC_RESEARCH与D0_D1) / D1 动态日期历史窗口，
        # 不再依赖正常计划未提供的 official_sessions 字段，且严禁改变原算法窗口语义（不收窄 D1 窗口）。
        dyn_profile_days = set(
            extra_days_by_stage_mod.get(("CORE_PROFILE", "CORE_PROFILE", "BASE"), ())
        )
        dyn_d0_days = set(
            extra_days_by_stage_mod.get(("D0_D1", "D0", "RESEARCH"), ())
        ) | set(extra_days_by_stage_mod.get(("STATIC_RESEARCH", "D0", "RESEARCH"), ()))
        dyn_d1_days = set(extra_days_by_stage_mod.get(("D0_D1", "D1", "RESEARCH"), ()))
        dyn_focus_formal_days = set(
            extra_days_by_stage_mod.get(
                ("FOCUS_FORMAL", "FOCUS_FORMAL", "RESEARCH"), ()
            )
        )
        prof_win_map = dict(
            updated_plan.get("profile_history_session_counts_by_session") or {}
        )
        d0_win_map = dict(
            updated_plan.get("d0_profile_history_session_counts_by_session") or {}
        )
        d1_win_map = dict(
            updated_plan.get("d1_history_session_counts_by_session") or {}
        )
        base_prof_win = int(updated_plan.get("profile_history_session_count") or 0)
        raw_d1_win = updated_plan.get("d1_calculation_session_count")
        base_d1_win = (
            max(2, raw_d1_win) if type(raw_d1_win) is int and raw_d1_win > 0 else 0
        )
        prof_need_isos = (
            {d for d in (dyn_profile_days | dyn_d0_days) if d not in prof_win_map}
            if base_prof_win > 0
            else set()
        )
        d0_need_isos = (
            {d for d in dyn_d0_days if d not in d0_win_map}
            if base_prof_win > 0
            else set()
        )
        d1_need_isos = (
            {d for d in (dyn_d1_days | dyn_focus_formal_days) if d not in d1_win_map}
            if base_d1_win > 0
            else set()
        )
        all_win_need_isos = prof_need_isos | d0_need_isos | d1_need_isos
        if all_win_need_isos:
            from stock_a.application.data_jobs_planning import (
                _load_official_sessions,
                recent_official_sessions,
            )

            raw_target = updated_plan.get("target_session")
            target_d = (
                raw_target
                if isinstance(raw_target, date)
                else (
                    date.fromisoformat(raw_target)
                    if isinstance(raw_target, str) and raw_target
                    else None
                )
            )
            cal_anchor_day = (
                cutoff_d
                or target_d
                or max(date.fromisoformat(d) for d in all_win_need_isos)
            )
            _cal_id, _cal_rev, official_sessions = _load_official_sessions(
                cal_anchor_day
            )
            eligible_official = tuple(
                s for s in official_sessions if cutoff_d is None or s <= cutoff_d
            )
            changed_prof_win = False
            changed_d0_win = False
            changed_d1_win = False
            if base_prof_win > 0 and (prof_need_isos or d0_need_isos):
                for d_iso in sorted(prof_need_isos | d0_need_isos):
                    d_obj = date.fromisoformat(d_iso)
                    avail_cal = sum(1 for s in eligible_official if s <= d_obj)
                    if avail_cal <= 0:
                        continue
                    eff_prof_win = len(
                        recent_official_sessions(
                            eligible_official,
                            through=d_obj,
                            count=min(base_prof_win, avail_cal),
                        )
                    )
                    if d_iso in prof_need_isos:
                        prof_win_map[d_iso] = eff_prof_win
                        changed_prof_win = True
                    if d_iso in d0_need_isos:
                        d0_win_map[d_iso] = eff_prof_win
                        changed_d0_win = True
            if base_d1_win > 0 and d1_need_isos:
                for d_iso in sorted(d1_need_isos):
                    d_obj = date.fromisoformat(d_iso)
                    try:
                        d1_sess = recent_official_sessions(
                            eligible_official,
                            through=d_obj,
                            count=base_d1_win,
                        )
                    except DataJobError:
                        # 严禁改变 D1 原算法窗口语义：官方日历不足时绝不收窄 D1 窗口
                        continue
                    d1_win_map[d_iso] = len(d1_sess)
                    changed_d1_win = True
            if changed_prof_win:
                updated_plan["profile_history_session_counts_by_session"] = prof_win_map
            if changed_d0_win:
                updated_plan["d0_profile_history_session_counts_by_session"] = (
                    d0_win_map
                )
            if changed_d1_win:
                updated_plan["d1_history_session_counts_by_session"] = d1_win_map

    # 若动态恢复包含历史 R03 研究日，同步恢复原历史已完成快照绑定（避免退回当日快照）
    r03_tables = set(_R03_TABLE_BY_MODULE.values())
    dyn_r03_days = sorted(
        {
            date.fromisoformat(d_iso)
            for tbl, days in recompute_by_table.items()
            if tbl in r03_tables
            for d_iso in days
        }
    )
    if dyn_r03_days:
        _restore_persisted_dynamic_historical_r03_snapshot_bindings(
            config,
            updated_plan,
            exclude_job_id=job_id,
        )

    # 同步剔除已闭合的前段价格日期：仅当该日在 PG 进度闭合、不在开放集合、且双坐标台账均 COMPLETE 无脏边时才剔除
    raw_price_out = updated_plan.get("baostock_price_output_sessions")
    if isinstance(raw_price_out, (list, tuple)) and raw_price_out:
        open_price_days = {
            k[1].isoformat()
            for k in persisted_open_rows
            if k[0] == "SOURCE_BAOSTOCK_PRICES"
        }
        candidate_closed_price_days = {
            k[1]
            for k in persisted_closed_map
            if k[0] == "SOURCE_BAOSTOCK_PRICES"
            and k[1].isoformat() not in open_price_days
        }
        if candidate_closed_price_days:
            from stock_a.storage.postgres import completeness_ledger

            cand_list = sorted(candidate_closed_price_days)
            raw_ledger = completeness_ledger.read_source_session_completeness(
                config, source_domain="BAOSTOCK_RAW", sessions=cand_list
            )
            qfq_ledger = completeness_ledger.read_source_session_completeness(
                config, source_domain="BAOSTOCK_QFQ", sessions=cand_list
            )
            verified_closed_price_isos = {
                d.isoformat()
                for d in cand_list
                if (raw_ledger.get(d) or {}).get("completeness_status") == "COMPLETE"
                and (qfq_ledger.get(d) or {}).get("completeness_status") == "COMPLETE"
                and (qfq_ledger.get(d) or {}).get("exdiv_check_status") == "CLEAN"
            }
            if verified_closed_price_isos:
                from stock_a.storage.postgres import (
                    baostock_adjust_factors as _rec_factor_pg,
                )

                remaining_price_out = [
                    d for d in raw_price_out if str(d) not in verified_closed_price_isos
                ]
                if not remaining_price_out and (
                    _rec_factor_pg.has_unreconciled_adjust_factors(config)
                    or updated_plan.get("operation") != "FILL_MISSING"
                ):
                    remaining_price_out = [raw_price_out[-1]]
                updated_plan["baostock_price_output_sessions"] = remaining_price_out
    return updated_plan
