"""数据初始化与手动日更的纯规划、自动日更范围计算与计划补全（M01）。

从 application/data_jobs.py 按真实职责迁出，保持唯一实现：
1. _request_fields / build_data_job_plan / 窗口与模块规划辅助；
2. compute_auto_daily_scope（原 DataJobCoordinator._compute_auto_daily_scope）；
3. complete_plan（原 DataJobCoordinator._complete_plan）。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
import hashlib
import json
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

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
    _R03_UPSTREAM_INVALIDATION_TRIGGERS,
    _STAGE_LABELS,
    _STAGE_ORDER,
    _STAGE_TABLES,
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
    _selected_source_modules,
)
from stock_a.research.entry import _load_calendar
from stock_a.research.entry_context.sessions import CORE_MAX_ACTUAL_LOOKBACK
from stock_a.storage.postgres import data_jobs as data_job_pg
from stock_a.storage.postgres.source_raw import has_applied_migration


def _summarize_planned_stages(
    units: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """按执行顺序汇总计划 stage_units 的各阶段单元数及覆盖日期范围。"""
    stage_summary_map: dict[str, dict[str, Any]] = {}
    for item in units:
        st_code = str(item.get("stage_code") or "")
        st_sess = str(item.get("target_session") or "")
        entry = stage_summary_map.get(st_code)
        if entry is None:
            entry = {
                "stage_code": st_code,
                "stage_label": _STAGE_LABELS.get(st_code, st_code),
                "unit_count": 0,
                "session_start": st_sess or None,
                "session_end": st_sess or None,
            }
            stage_summary_map[st_code] = entry
        entry["unit_count"] += 1
        if st_sess:
            if entry["session_start"] is None or st_sess < entry["session_start"]:
                entry["session_start"] = st_sess
            if entry["session_end"] is None or st_sess > entry["session_end"]:
                entry["session_end"] = st_sess
    return list(stage_summary_map.values())


def resolve_downstream_modules(selected_modules: Sequence[str]) -> tuple[str, ...]:
    """按真实业务依赖图推导选定模块之外的全部必要传递下游模块（按模块定义顺序返回）。"""
    initial = {code for code in selected_modules if code in _MODULES}
    visited = set(initial)
    queue = list(initial)
    while queue:
        cur = queue.pop(0)
        for nxt in _MODULE_DIRECT_DOWNSTREAM.get(cur, ()):
            if nxt in _MODULES and nxt not in visited:
                visited.add(nxt)
                queue.append(nxt)
    added = visited - initial
    return tuple(code for code in _MODULE_ORDER if code in added)


def _preview_unplanned_r03_invalidation(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    planned_modules: set[str],
    module_output_sessions: Mapping[str, Sequence[str]],
) -> dict[str, Any] | None:
    """复用 _resolve_r03_upstream_cascade_plan 预览关闭下游联动时仍将失效且不在本次重算内的真实 R03 范围。"""
    trigger_modules = [
        mod
        for mod in _R03_UPSTREAM_INVALIDATION_TRIGGERS
        if mod in planned_modules and module_output_sessions.get(mod)
    ]
    if not trigger_modules:
        return None
    from stock_a.storage.postgres import source_raw as _sr_inv

    sector_sessions: set[date] = set()
    market_sessions: set[date] = set()
    counts_by_table: dict[str, int] = {}
    env_sessions: list[date] = []
    formal_breadth_existing_days: list[date] = []
    with _sr_inv._transaction(config, write=False, statement_timeout_ms=15000) as (
        _conn,
        cursor,
        _,
    ):
        for up_mod in trigger_modules:
            versions = [
                {"target_session": date.fromisoformat(str(day_text)), "version_key": {}}
                for day_text in module_output_sessions.get(up_mod, ())
            ]
            if not versions:
                continue
            r03_plan = data_job_pg._resolve_r03_upstream_cascade_plan(
                cursor,
                module_code=up_mod,
                versions=versions,
                cutoff=cutoff,
            )
            sector_sessions.update(r03_plan.get("sector_sessions") or ())
            market_sessions.update(r03_plan.get("market_sessions") or ())
            for tbl, cnt in (r03_plan.get("counts_by_table") or {}).items():
                counts_by_table[tbl] = max(counts_by_table.get(tbl, 0), int(cnt))
        if market_sessions:
            cursor.execute(
                """SELECT DISTINCT trade_date
                   FROM stock.r03_formal_market_breadth_facts
                   WHERE trade_date = ANY(%s)
                   ORDER BY trade_date""",
                (sorted(market_sessions),),
            )
            formal_breadth_existing_days = [
                row[0] for row in cursor.fetchall() if type(row[0]) is date
            ]
            counts_by_table["stock.r03_formal_market_breadth_facts"] = len(
                formal_breadth_existing_days
            )
            if formal_breadth_existing_days:
                cursor.execute(
                    """SELECT DISTINCT target_session
                       FROM stock.source_market_environment_day_facts
                       WHERE target_session >= %s AND target_session <= %s
                       ORDER BY target_session""",
                    (min(formal_breadth_existing_days), cutoff),
                )
                env_sessions = [
                    row[0] for row in cursor.fetchall() if type(row[0]) is date
                ]
                if env_sessions:
                    counts_by_table["stock.source_market_environment_day_facts"] = len(
                        env_sessions
                    )

    if not sector_sessions and not market_sessions:
        return None

    module_specs: tuple[tuple[str, set[date], tuple[str, ...]], ...] = (
        (
            "MARKET_BREADTH",
            market_sessions,
            ("stock.r03_formal_market_breadth_facts",),
        ),
        (
            "MARKET_INDICES_ENV",
            set(env_sessions),
            ("stock.source_market_environment_day_facts",),
        ),
        (
            "R03_SECTOR_NATIVE",
            sector_sessions,
            ("stock.r03_sector_native_day_facts",),
        ),
        (
            "R03_SECTOR_ROTATION",
            sector_sessions,
            (
                "stock.r03_sector_rotation_board_day_facts",
                "stock.r03_sector_rotation_day_states",
                "stock.r03_sector_rotation_episodes",
                "stock.r03_sector_rotation_basket_members",
            ),
        ),
        (
            "R03_SECTOR_OVERLAP",
            sector_sessions,
            (
                "stock.r03_sector_overlap_clusters",
                "stock.r03_sector_overlap_board_facts",
                "stock.r03_sector_overlap_pair_facts",
            ),
        ),
        (
            "R03_SECTOR_LOO",
            sector_sessions,
            (
                "stock.r03_sector_loo_support_facts",
                "stock.r03_sector_loo_candidate_facts",
            ),
        ),
    )

    affected_modules: list[dict[str, Any]] = []
    total_existing_rows = 0
    for mod_code, aff_days, tables in module_specs:
        if not aff_days:
            continue
        planned_days = (
            {
                date.fromisoformat(str(d))
                for d in module_output_sessions.get(mod_code, ())
            }
            if mod_code in planned_modules
            else set()
        )
        uncovered = sorted(aff_days - planned_days)
        if not uncovered:
            continue
        row_count = sum(int(counts_by_table.get(tbl, 0)) for tbl in tables)
        total_existing_rows += row_count
        affected_modules.append(
            {
                "module_code": mod_code,
                "module_label": _MODULES[mod_code][1],
                "uncovered_sessions": [d.isoformat() for d in uncovered],
                "session_start": uncovered[0].isoformat(),
                "session_end": uncovered[-1].isoformat(),
                "session_count": len(uncovered),
                "existing_row_count": row_count,
            }
        )

    if not affected_modules:
        return None

    trigger_labels = [_MODULES[m][1] for m in trigger_modules]
    parts = [
        (
            f"{item['module_label']}（{item['session_start']}~{item['session_end']}，"
            f"共{item['session_count']}日"
            + (
                f"，已存{item['existing_row_count']}行"
                if item["existing_row_count"] > 0
                else "，当前无已存行"
            )
            + "）"
        )
        for item in affected_modules
    ]
    if total_existing_rows > 0:
        summary = (
            f"当前已关闭自动下游联动，但重算 {'、'.join(trigger_labels)} 仍会触发 R03 上游级联失效，"
            f"以下不在本次重算计划内的模块对应日期事实将被失效/删除（共涉及已存 {total_existing_rows} 行），"
            f"执行后需后续补算：{'；'.join(parts)}。"
        )
    else:
        summary = (
            f"当前已关闭自动下游联动；重算 {'、'.join(trigger_labels)} 会触发 R03 上游级联失效检查，"
            f"涉及以下不在本次重算计划内的模块日期范围（当前库中对应范围暂无已存事实）：{'；'.join(parts)}。"
        )
    return {
        "has_unplanned_invalidation": True,
        "trigger_modules": trigger_modules,
        "trigger_module_labels": trigger_labels,
        "affected_modules": affected_modules,
        "total_existing_rows": total_existing_rows,
        "summary": summary,
    }


def _positive_integer(value: Any, name: str, *, allow_zero: bool = False) -> int:
    minimum = 0 if allow_zero else 1
    if type(value) is not int or not minimum <= value <= _MAX_SESSION_COUNT:
        raise DataJobError(
            "DATA_JOB_INPUT_INVALID",
            f"{name}必须是{minimum}至{_MAX_SESSION_COUNT}之间的整数。",
        )
    return value


def _request_fields(body: Any) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise DataJobError("DATA_JOB_INPUT_INVALID", "任务参数必须是JSON对象。")
    allowed = {
        "mode",
        "target_session",
        "history_session_count",
        "business_output_session_count",
        "profile_history_session_count",
        "d1_history_session_count",
        "d0_output_session_count",
        "d1_output_session_count",
        "source_modules",
        "base_modules",
        "research_modules",
        "module_output_session_counts",
        "output_session_count",
        "operation",
        "initialization_mode",
        "daily_mode",
        "observation_rule_ids",
        "formal_cohort_rule_ids",
        "replace_known_incomplete_observation_successors",
        "reset_confirmed",
        "reset_preview_fingerprint",
        "sector_snapshot_ids_by_session",
        "include_downstream",
        "force_probe",
        "confirm_large_invalidation",
        "large_invalidation_fingerprint",
    }
    if set(body) - allowed:
        raise DataJobError("DATA_JOB_INPUT_INVALID", "任务参数包含未登记字段。")
    mode = body.get("mode")
    if mode not in {"INITIALIZE", "MANUAL_DAILY"}:
        raise DataJobError(
            "DATA_JOB_MODE_INVALID", "任务模式须为INITIALIZE或MANUAL_DAILY。"
        )
    has_module_selection = any(
        key in body for key in ("source_modules", "base_modules", "research_modules")
    )
    has_legacy_d0_d1 = any(
        key in body for key in ("d0_output_session_count", "d1_output_session_count")
    )
    simplified_init = (
        mode == "INITIALIZE"
        and not has_module_selection
        and ("business_output_session_count" in body or not has_legacy_d0_d1)
    )
    simplified_daily = (
        mode == "MANUAL_DAILY"
        and not has_module_selection
        and not has_legacy_d0_d1
        and body.get("daily_mode") in (None, "FULL_THREE_LAYERS")
    )
    initialization_mode = body.get("initialization_mode", "REUSE_RAW")
    daily_mode = body.get(
        "daily_mode",
        "FULL_THREE_LAYERS" if simplified_daily else "CUSTOM",
    )
    if mode == "INITIALIZE":
        if initialization_mode not in {"REUSE_RAW", "RESET_ALL_BUSINESS_FACTS"}:
            raise DataJobError(
                "DATA_JOB_INITIALIZATION_MODE_INVALID", "初始化方式无效。"
            )
        if daily_mode != "CUSTOM":
            raise DataJobError(
                "DATA_JOB_DAILY_MODE_INVALID", "初始化任务不能使用日更预设。"
            )
    elif initialization_mode != "REUSE_RAW" or daily_mode not in {
        "FULL_THREE_LAYERS",
        "SOURCE_ONLY",
        "CUSTOM",
    }:
        raise DataJobError("DATA_JOB_DAILY_MODE_INVALID", "手动日更方式无效。")
    operation = body.get("operation", "FILL_MISSING")
    if operation not in _OPERATIONS:
        raise DataJobError("DATA_JOB_OPERATION_INVALID", "任务执行方式无效。")
    if simplified_daily and operation != "FILL_MISSING":
        raise DataJobError(
            "DATA_JOB_DAILY_OPERATION_INVALID",
            "正式一键日更仅支持自动补齐缺口（FILL_MISSING），不允许清理或整库重算。",
        )

    include_downstream = body.get("include_downstream", False)
    if type(include_downstream) is not bool:
        raise DataJobError(
            "DATA_JOB_INPUT_INVALID", "include_downstream 必须是布尔值。"
        )
    requested_modules: list[str] = []
    auto_included_downstream: list[str] = []
    business_output_session_count: int | None = None
    if simplified_init:
        history_count = _positive_integer(
            body.get("history_session_count"),
            "history_session_count",
            allow_zero=True,
        )
        if history_count > _MAX_PRICE_HISTORY_SESSIONS:
            raise DataJobError(
                "DATA_JOB_HISTORY_WINDOW_INVALID",
                f"基础数据会话数必须不超过{_MAX_PRICE_HISTORY_SESSIONS}。",
            )
        business_output_session_count = _positive_integer(
            body.get("business_output_session_count", 0),
            "business_output_session_count",
            allow_zero=True,
        )
        if history_count == 0 and business_output_session_count == 0:
            raise DataJobError(
                "DATA_JOB_SCOPE_EMPTY",
                "基础数据会话数与系统业务数据会话数不能同时为0。",
            )
        if (
            history_count > 0
            and business_output_session_count > 0
            and history_count <= business_output_session_count
        ):
            raise DataJobError(
                "DATA_JOB_SCOPE_NM_INVALID",
                "基础数据会话数N与系统业务数据会话数M同时大于0时，必须满足N>M。",
            )
        if operation in _CLEANUP_OPERATIONS:
            raise DataJobError(
                "DATA_JOB_CLEANUP_SCOPE_INVALID",
                "普通初始化菜单不支持批量清除系统业务数据；请使用“重新计算系统业务数据”或内部单模块精确维护接口。",
            )
        elif operation == "RECOMPUTE":
            if business_output_session_count <= 0:
                raise DataJobError(
                    "DATA_JOB_RECOMPUTE_SCOPE_INVALID",
                    "重新计算系统业务数据时，系统业务数据会话数必须大于0。",
                )
            selections = {
                "source": [],
                "base": list(_ALL_BASE_MODULES),
                "research": list(_ALL_RESEARCH_MODULES),
            }
            history_count = 0
        else:
            selections = {
                "source": list(_ALL_SOURCE_MODULES_ORDERED)
                if history_count > 0
                else [],
                "base": list(_ALL_BASE_MODULES)
                if business_output_session_count > 0
                else [],
                "research": (
                    list(_ALL_RESEARCH_MODULES)
                    if business_output_session_count > 0
                    else []
                ),
            }
        modules = {value for values in selections.values() for value in values}
        counts = {
            mod: business_output_session_count
            for mod in (*selections["base"], *selections["research"])
        }
        legacy = False
    elif simplified_daily:
        selections = {
            "source": list(_ALL_SOURCE_MODULES_ORDERED),
            "base": list(_ALL_BASE_MODULES),
            "research": list(_ALL_RESEARCH_MODULES),
        }
        modules = {value for values in selections.values() for value in values}
        counts = {}
        legacy = False
    else:
        source_modules = body.get("source_modules")
        base_modules = body.get("base_modules")
        research_modules = body.get("research_modules")
        selections = {
            "source": list(source_modules)
            if isinstance(source_modules, list)
            else ([] if source_modules is None else source_modules),
            "base": list(base_modules)
            if isinstance(base_modules, list)
            else ([] if base_modules is None else base_modules),
            "research": list(research_modules)
            if isinstance(research_modules, list)
            else ([] if research_modules is None else research_modules),
        }
        if any(
            not isinstance(values, list)
            or any(
                not isinstance(value, str) or value not in _MODULES for value in values
            )
            or len(values) != len(set(values))
            for values in selections.values()
        ):
            raise DataJobError("DATA_JOB_MODULE_INVALID", "任务模块选择无效。")
        modules = {value for values in selections.values() for value in values}
        for layer, values in selections.items():
            expected_layer = {
                "source": "SOURCE",
                "base": "BASE",
                "research": "RESEARCH",
            }[layer]
            if any(_MODULES[value][0] != expected_layer for value in values):
                raise DataJobError(
                    "DATA_JOB_MODULE_LAYER_INVALID", "模块被放入错误的数据层。"
                )
        counts = body.get("module_output_session_counts", {})
        if not isinstance(counts, dict) or any(
            not isinstance(key, str)
            or key not in modules
            or type(value) is not int
            or not 1 <= value <= _MAX_SESSION_COUNT
            for key, value in counts.items()
        ):
            raise DataJobError(
                "DATA_JOB_OUTPUT_COUNT_INVALID", "模块输出会话配置无效。"
            )
        if operation in _CLEANUP_OPERATIONS and (
            selections["source"]
            or len(selections["base"]) + len(selections["research"]) != 1
        ):
            raise DataJobError(
                "DATA_JOB_CLEANUP_SCOPE_INVALID",
                "派生清理只允许单个基础或研究模块，不能包含基础来源。",
            )
        legacy = not has_module_selection
        if legacy:
            # BIZ08请求保持兼容；新界面始终显式发送两类范围或模块列表。
            selections = {
                "source": ["BAOSTOCK_PRICES", "TDX_SECTOR_MEMBERS"],
                "base": ["CORE_PROFILE", "MARKET_BREADTH", "MARKET_PARTICIPATION"],
                "research": [],
            }
            if body.get("d0_output_session_count", 0):
                selections["research"].append("D0")
            if body.get("d1_output_session_count", 0):
                selections["research"].append("D1")
            modules = {value for values in selections.values() for value in values}
            counts = {}
        if not modules:
            raise DataJobError(
                "DATA_JOB_MODULE_SELECTION_EMPTY", "至少选择一个实际模块。"
            )
        requested_modules = [code for code in _MODULE_ORDER if code in modules]
        if has_module_selection and include_downstream:
            auto_included_downstream = list(
                resolve_downstream_modules(requested_modules)
            )
            for code in auto_included_downstream:
                layer = _MODULES[code][0]
                if layer == "BASE" and code not in selections["base"]:
                    selections["base"].append(code)
                elif layer == "RESEARCH" and code not in selections["research"]:
                    selections["research"].append(code)
            selections["base"] = [
                code for code in _MODULE_ORDER if code in set(selections["base"])
            ]
            selections["research"] = [
                code for code in _MODULE_ORDER if code in set(selections["research"])
            ]
            modules = {value for values in selections.values() for value in values}
    observation_rule_ids = body.get("observation_rule_ids")
    if observation_rule_ids is not None:
        from stock_a.storage.postgres.research_facts import RULES

        if (
            not isinstance(observation_rule_ids, list)
            or not observation_rule_ids
            or any(
                not isinstance(rule_id, str) or rule_id not in RULES
                for rule_id in observation_rule_ids
            )
            or len(observation_rule_ids) != len(set(observation_rule_ids))
            or "OBSERVATION_SEGMENTS" not in modules
        ):
            raise DataJobError(
                "DATA_JOB_OBSERVATION_RULE_SCOPE_INVALID",
                "观察段规则过滤必须是现行登记规则的非空唯一子集。",
            )
        observation_rule_ids = sorted(observation_rule_ids)
    formal_cohort_rule_ids = body.get("formal_cohort_rule_ids")
    if formal_cohort_rule_ids is not None:
        from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

        if (
            not isinstance(formal_cohort_rule_ids, list)
            or not formal_cohort_rule_ids
            or any(
                not isinstance(rule_id, str) or rule_id not in ALL_FORMAL_COHORT_RULES
                for rule_id in formal_cohort_rule_ids
            )
            or len(formal_cohort_rule_ids) != len(set(formal_cohort_rule_ids))
            or "FORMAL_COHORT" not in modules
        ):
            raise DataJobError(
                "DATA_JOB_FORMAL_COHORT_RULE_SCOPE_INVALID",
                "正式Cohort规则过滤必须是现行登记规则的非空唯一子集。",
            )
        formal_cohort_rule_ids = sorted(formal_cohort_rule_ids)
    elif "FORMAL_COHORT" in modules:
        from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

        formal_cohort_rule_ids = sorted(ALL_FORMAL_COHORT_RULES)
    replace_known_incomplete = body.get(
        "replace_known_incomplete_observation_successors", False
    )
    if type(replace_known_incomplete) is not bool:
        raise DataJobError(
            "DATA_JOB_OBSERVATION_REPAIR_SCOPE_INVALID",
            "观察段陈旧后继修复范围必须是布尔值。",
        )
    if replace_known_incomplete and (
        mode != "MANUAL_DAILY"
        or daily_mode != "CUSTOM"
        or selections["source"]
        or selections["base"]
        or selections["research"] != ["OBSERVATION_SEGMENTS"]
        or operation != "FILL_MISSING"
        or counts.get("OBSERVATION_SEGMENTS") != 1
        or observation_rule_ids is None
        or len(observation_rule_ids) != 1
    ):
        raise DataJobError(
            "DATA_JOB_OBSERVATION_REPAIR_SCOPE_INVALID",
            "陈旧观察后继修复仅允许单会话、单规则观察段FILL_MISSING任务。",
        )
    profile_history_count = body.get("profile_history_session_count")
    if profile_history_count is not None:
        profile_history_count = _positive_integer(
            profile_history_count, "profile_history_session_count"
        )
    elif legacy and mode == "INITIALIZE":
        # BIZ08/BIZ09请求曾把Raw历史数同时作为Profile窗口；旧请求仍按原语义解析。
        profile_history_count = body.get("history_session_count")
    d1_history_count = body.get("d1_history_session_count")
    if d1_history_count is not None:
        d1_history_count = _positive_integer(
            d1_history_count, "d1_history_session_count"
        )
        if d1_history_count < 2 or d1_history_count > 60:
            raise DataJobError(
                "DATA_JOB_D1_WINDOW_INVALID", "D1历史窗口须为2至60个官方会话。"
            )
    if mode == "INITIALIZE" and initialization_mode == "RESET_ALL_BUSINESS_FACTS":
        if not {"BAOSTOCK_PRICES", "TDX_SECTOR_MEMBERS"}.issubset(
            set(selections["source"])
        ):
            raise DataJobError(
                "DATA_JOB_RESET_SOURCE_SELECTION_INVALID",
                "清空全部业务事实后重建必须包含BaoStock价格与行业/GN成员来源。",
            )
    if mode == "MANUAL_DAILY" and daily_mode == "SOURCE_ONLY":
        if (
            selections["base"]
            or selections["research"]
            or not selections["source"]
            or not set(selections["source"]).issubset(_ALL_SOURCE_MODULES)
        ):
            raise DataJobError(
                "DATA_JOB_SOURCE_ONLY_SCOPE_INVALID",
                "SOURCE_ONLY只允许BaoStock价格、证券主资料/名录、参考指数和/或TDX行业成员来源，不得选择基础画像或研究模块。",
            )
    if mode == "MANUAL_DAILY" and daily_mode == "FULL_THREE_LAYERS":
        required_sources = set(_ALL_SOURCE_MODULES)
        required_base = {
            code
            for code, (layer, _label, implemented, available) in _MODULES.items()
            if layer == "BASE" and implemented and available
        }
        required_research = {
            code
            for code, (layer, _label, implemented, available) in _MODULES.items()
            if layer == "RESEARCH" and implemented and available
        }
        if (
            not required_sources.issubset(set(selections["source"]))
            or set(selections["base"]) != required_base
            or set(selections["research"]) != required_research
        ):
            raise DataJobError(
                "DATA_JOB_FULL_THREE_LAYERS_SCOPE_INVALID",
                "完整三层日更必须选择全部现役基础画像与研究模块，以及BaoStock价格/主资料名录/参考指数和TDX行业/GN成员来源。",
            )
    reuse_raw_recompute = (
        mode == "INITIALIZE"
        and operation == "RECOMPUTE"
        and not selections["source"]
        and bool(selections["base"] or selections["research"])
    )
    if mode == "INITIALIZE" and not simplified_init:
        history_count = _positive_integer(
            body.get("history_session_count"),
            "history_session_count",
            allow_zero=reuse_raw_recompute,
        )
        if history_count > _MAX_PRICE_HISTORY_SESSIONS:
            raise DataJobError(
                "DATA_JOB_HISTORY_WINDOW_INVALID",
                f"初始化历史会话数必须不超过{_MAX_PRICE_HISTORY_SESSIONS}。",
            )
    resolved_history_count = (
        history_count if simplified_init else body.get("history_session_count")
    )
    return {
        "mode": mode,
        "target_session": body.get("target_session"),
        "history_session_count": resolved_history_count,
        "business_output_session_count": business_output_session_count,
        "simplified_init": simplified_init,
        "reuse_raw_recompute": reuse_raw_recompute,
        "include_downstream": include_downstream,
        "requested_modules": requested_modules
        or [code for code in _MODULE_ORDER if code in modules],
        "auto_included_downstream_modules": auto_included_downstream,
        "simplified_daily": simplified_daily,
        "profile_history_session_count": profile_history_count,
        "d1_history_session_count": d1_history_count,
        "d0_output_session_count": body.get("d0_output_session_count", 0),
        "d1_output_session_count": body.get("d1_output_session_count", 0),
        "source_modules": selections["source"],
        "base_modules": selections["base"],
        "research_modules": selections["research"],
        "selected_modules": sorted(modules),
        "module_output_session_counts": counts,
        "output_session_count": body.get("output_session_count"),
        "operation": operation,
        "initialization_mode": initialization_mode,
        "daily_mode": daily_mode,
        "observation_rule_ids": observation_rule_ids,
        "formal_cohort_rule_ids": formal_cohort_rule_ids,
        "replace_known_incomplete_observation_successors": replace_known_incomplete,
        "reset_confirmed": body.get("reset_confirmed") is True,
        "reset_preview_fingerprint": body.get("reset_preview_fingerprint"),
        "confirm_large_invalidation": body.get("confirm_large_invalidation") is True,
        "large_invalidation_fingerprint": (
            str(body.get("large_invalidation_fingerprint")).strip()
            if isinstance(body.get("large_invalidation_fingerprint"), str)
            and str(body.get("large_invalidation_fingerprint")).strip()
            else None
        ),
        "has_module_selection": has_module_selection
        or simplified_init
        or simplified_daily,
        "legacy_request": legacy,
        "sector_snapshot_ids_by_session": (
            body.get("sector_snapshot_ids_by_session")
            if isinstance(body.get("sector_snapshot_ids_by_session"), Mapping)
            else None
        ),
    }


def _parse_session(value: Any) -> date:
    if not isinstance(value, str):
        raise DataJobError("DATA_JOB_TARGET_INVALID", "目标会话必须是YYYY-MM-DD日期。")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as error:
        raise DataJobError(
            "DATA_JOB_TARGET_INVALID", "目标会话必须是YYYY-MM-DD有效日期。"
        ) from error
    if parsed.isoformat() != value:
        raise DataJobError("DATA_JOB_TARGET_INVALID", "目标会话日期格式无效。")
    return parsed


def _load_official_sessions(target: date) -> tuple[str, str, tuple[date, ...]]:
    try:
        payload, _metadata, _revision_chain, sessions = _load_calendar(target)
    except Exception as error:
        raise DataJobError(
            "OFFICIAL_CALENDAR_UNAVAILABLE",
            "没有已核验官方日历覆盖所选目标会话。",
            status=503,
        ) from error
    calendar_id = payload.get("calendar_id")
    calendar_revision = payload.get("revision")
    if not isinstance(calendar_id, str) or not isinstance(calendar_revision, str):
        raise DataJobError(
            "OFFICIAL_CALENDAR_INVALID", "官方日历身份或修订缺失。", status=503
        )
    return calendar_id, calendar_revision, tuple(sessions)


def recent_official_sessions(
    official_sessions: Sequence[date], *, through: date, count: int
) -> tuple[date, ...]:
    """按正式日历选择最近N个会话，不用自然日偏移推算交易日。"""
    if (
        type(through) is not date
        or type(count) is not int
        or count < 0
        or any(type(session) is not date for session in official_sessions)
        or tuple(sorted(set(official_sessions))) != tuple(official_sessions)
    ):
        raise DataJobError("OFFICIAL_SESSION_WINDOW_INVALID", "官方会话窗口参数无效。")
    if count == 0:
        return ()
    eligible = tuple(session for session in official_sessions if session <= through)
    if len(eligible) < count:
        raise DataJobError(
            "OFFICIAL_SESSION_WINDOW_INSUFFICIENT",
            "已核验官方日历会话不足以形成请求窗口。",
        )
    return eligible[-count:]


def select_session_windows(
    official_sessions: Sequence[date],
    *,
    through: date,
    raw_history_count: int,
    d0_output_count: int,
    d1_output_count: int,
) -> dict[str, tuple[date, ...]]:
    """分别解析Raw、D0、D1最近官方会话窗口，所有窗口使用同一官方日历。"""
    raw_count = _positive_integer(raw_history_count, "raw_history_count")
    d0_count = _positive_integer(d0_output_count, "d0_output_count", allow_zero=True)
    d1_count = _positive_integer(d1_output_count, "d1_output_count", allow_zero=True)
    return {
        "raw": recent_official_sessions(
            official_sessions, through=through, count=raw_count
        ),
        "d0": recent_official_sessions(
            official_sessions, through=through, count=d0_count
        ),
        "d1": recent_official_sessions(
            official_sessions, through=through, count=d1_count
        ),
    }


def _module_output_sessions(
    *,
    module: str,
    requested_count: int,
    sessions: Sequence[date],
    target: date,
    operation: str,
    raw_coverage: Mapping[str, Any],
) -> tuple[date, ...]:
    requested = _positive_integer(requested_count, f"{module}输出会话数")
    chosen = recent_official_sessions(sessions, through=target, count=requested)
    # FILL_MISSING候选不能按日期水位先行剔除。是否可跳过由任务完整请求键、
    # 来源包/捕获、算法/窗口身份以及实际PG表读回共同决定。
    return chosen


def _forward_path_dependency_status(
    due_horizons: Sequence[int], *, t1_seed_available: bool
) -> tuple[str, str | None, str | None]:
    if not due_horizons:
        return (
            "NOT_DUE",
            "FORWARD_PATH_NOT_DUE",
            "研究截止内尚无到期Forward后继会话。",
        )
    if not t1_seed_available:
        return (
            "NOT_COMPUTED",
            "FORWARD_T1_SEED_UNAVAILABLE",
            "T+1官方会话的精确Seed事实未在本任务计划或已存结果中闭合；保留未计算，可补齐依赖后重试。",
        )
    return "NOT_STARTED", None, None


def _price_coordinate_versions(
    raw_coverage: Mapping[str, Any], *, cutoff: date
) -> tuple[dict[str, dict[str, Mapping[str, Any]]], str]:
    """按session×坐标读取PG paired capture；TDX package和进程内票据不能回退充数。"""
    if "price_coordinate_versions" not in raw_coverage:
        return {}, "WAITING_FOR_SOURCE_CAPTURE_READER"
    rows = raw_coverage.get("price_coordinate_versions")
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
    versions: dict[str, dict[str, Mapping[str, Any]]] = {}
    seen_coordinates: set[tuple[str, str]] = set()
    for item in rows:
        if not isinstance(item, Mapping):
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        session_text = item.get("session_date")
        capture_id = item.get("source_capture_id")
        coordinate = item.get("price_coordinate")
        if (
            not isinstance(session_text, str)
            or capture_id is not None
            and (type(capture_id) is not int or capture_id <= 0)
            or coordinate not in {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}
        ):
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        try:
            session = date.fromisoformat(session_text)
        except ValueError:
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        if session.isoformat() != session_text or session > cutoff:
            return {}, "PRICE_COORDINATE_COVERAGE_INVALID"
        key = (session_text, coordinate)
        if key in seen_coordinates:
            return {}, "PRICE_COORDINATE_COVERAGE_DUPLICATE"
        seen_coordinates.add(key)
        by_coordinate = versions.setdefault(session_text, {})
        if (
            item.get("coverage_status") == "COMPLETE"
            and type(item.get("row_count")) is int
            and item.get("row_count", -1) >= 0
            and type(item.get("expected_row_count")) is int
            and item.get("expected_row_count", -1) >= 0
            and item.get("row_count") == item.get("expected_row_count")
        ):
            by_coordinate[coordinate] = item
    return versions, str(
        raw_coverage.get("price_coordinate_reader_status", "AVAILABLE")
    )


def _apply_fill_missing_completed_no_change(
    stage_units: Sequence[dict[str, Any]],
    *,
    completed_by_mod: Mapping[str, Sequence[str]],
    watermarks: Mapping[str, Sequence[str]],
    fep_forced_by_mod: Mapping[str, set[str]],
    auto_sched_by_mod: Mapping[str, Sequence[str]],
    tdx_pending: bool,
    idx_pending: bool,
) -> list[dict[str, Any]]:
    """在 FILL_MISSING 且上游无实际变更时，按依赖顺序将已有完整水位线的待执行单元标为 NO_CHANGE。"""
    completed_sets: dict[str, set[str]] = {}
    for mod in (
        "PRICE_LIMITS",
        "LIMIT_UP_LADDER",
        "MARKET_INDICES_ENV",
        "MARKET_BREADTH",
        "CORE_PROFILE",
        "CROSS_SECTION",
        "SECTOR_PULSE",
        "OBSERVATION_SEGMENTS",
        "MARKET_PARTICIPATION",
        "SEED",
        "D0",
        "D1",
        "FOCUS_FORMAL",
        "FOCUS_RESEARCH_CONTEXT",
    ):
        completed_sets[mod] = set(completed_by_mod.get(mod, ())) | set(
            watermarks.get(mod, ())
        )

    def _unit_day_iso(u: Mapping[str, Any]) -> str:
        ts = u.get("target_session")
        return ts.isoformat() if isinstance(ts, date) else str(ts or "")

    def _can_skip(mod_key: str, day_iso: str) -> bool:
        return (
            bool(day_iso)
            and day_iso not in fep_forced_by_mod.get(mod_key, set())
            and day_iso not in (auto_sched_by_mod.get(mod_key) or ())
            and day_iso in completed_sets.get(mod_key, set())
        )

    marked: list[dict[str, Any]] = []

    tier1_stages = {
        "PRICE_LIMITS",
        "LIMIT_UP_LADDER",
        "MARKET_BREADTH",
        "CORE_PROFILE",
        "CROSS_SECTION",
        "OBSERVATION_SEGMENTS",
    }
    for u in stage_units:
        if u.get("status") != "NOT_STARTED":
            continue
        stage = str(u.get("stage_code") or "")
        day_iso = _unit_day_iso(u)
        mod_key: str | None = None
        if stage in tier1_stages:
            mod_key = stage
        elif stage == "MARKET_INDICES_ENV" and not idx_pending:
            mod_key = "MARKET_INDICES_ENV"
        elif stage == "SECTOR_PULSE" and not tdx_pending:
            mod_key = "SECTOR_PULSE"
        if mod_key is not None and _can_skip(mod_key, day_iso):
            u["status"] = "NO_CHANGE"
            marked.append(u)

    def _pending_days_for(stage_codes: set[str]) -> set[str]:
        return {
            _unit_day_iso(u)
            for u in stage_units
            if u.get("status") == "NOT_STARTED"
            and str(u.get("stage_code") or "") in stage_codes
        }

    core_pending_days = _pending_days_for({"CORE_PROFILE"})
    cs_pending_days = _pending_days_for({"CROSS_SECTION"})
    mb_pending_days = _pending_days_for({"MARKET_BREADTH"})

    for u in stage_units:
        if u.get("status") != "NOT_STARTED":
            continue
        stage = str(u.get("stage_code") or "")
        day_iso = _unit_day_iso(u)
        tbl = str(u.get("business_table") or "")
        mod_key = None
        if stage == "MARKET_PARTICIPATION":
            if day_iso not in core_pending_days and day_iso not in mb_pending_days:
                mod_key = "MARKET_PARTICIPATION"
        elif stage == "STATIC_RESEARCH":
            if day_iso not in core_pending_days and day_iso not in cs_pending_days:
                mod_key = "SEED" if tbl == "stock.source_pool_seed_day_facts" else "D0"
        elif stage == "D0_D1":
            if day_iso not in core_pending_days and day_iso not in cs_pending_days:
                mod_key = (
                    "D1"
                    if tbl
                    in {
                        "stock.source_d1_structure_day_facts",
                        "stock.source_d1_material_anchor_day_facts",
                        "stock.source_d1_anchor_day_observations",
                    }
                    else "D0"
                )
        if mod_key is not None and _can_skip(mod_key, day_iso):
            u["status"] = "NO_CHANGE"
            marked.append(u)

    d0_d1_pending_days = _pending_days_for({"STATIC_RESEARCH", "D0_D1"})

    for u in stage_units:
        if u.get("status") != "NOT_STARTED":
            continue
        stage = str(u.get("stage_code") or "")
        if stage not in {"FOCUS_FORMAL", "FOCUS_RESEARCH_CONTEXT"}:
            continue
        day_iso = _unit_day_iso(u)
        if (
            day_iso not in core_pending_days
            and day_iso not in cs_pending_days
            and day_iso not in d0_d1_pending_days
            and _can_skip(stage, day_iso)
        ):
            u["status"] = "NO_CHANGE"
            marked.append(u)

    return marked


def build_data_job_plan(
    body: Any,
    *,
    cutoff: date,
    raw_coverage: Mapping[str, Any],
    execution_authorized: bool,
    sector_pair: Mapping[str, Any] | None = None,
    _forward_path_seed_availability_out: dict[str, bool] | None = None,
    auto_daily_scope: Mapping[str, Any] | None = None,
    fundamental_source_authorized: bool = False,
    valuation_source_authorized: bool = False,
    specialty_ready: bool = False,
) -> dict[str, Any]:
    from datetime import datetime

    """按官方日历、BaoStock坐标捕获和截止日生成不写数据的任务计划。"""
    request = _request_fields(body)
    sector_pair = sector_pair if isinstance(sector_pair, Mapping) else {}
    if type(cutoff) is not date:
        raise DataJobError("DATA_JOB_CUTOFF_REQUIRED", "服务必须绑定明确研究截止日。")
    mode = request["mode"]
    latest_raw = raw_coverage.get("last_stored_session")
    raw_history_count = request["history_session_count"]
    profile_history = request["profile_history_session_count"]
    retrying_daily = mode == "MANUAL_DAILY" and request["target_session"] is not None
    if mode == "INITIALIZE":
        allow_zero_raw = bool(
            request.get("simplified_init") or request.get("reuse_raw_recompute")
        )
        raw_history_count = _positive_integer(
            raw_history_count,
            "history_session_count",
            allow_zero=allow_zero_raw,
        )
        if profile_history is None:
            biz_span = int(
                request.get("business_output_session_count")
                or request.get("output_session_count")
                or 1
            )
            stored_raw_count = int(raw_coverage.get("stored_session_count") or 0)
            stored_profile = raw_coverage.get("current_profile_history_session_count")
            # 闭合月趋势需覆盖至少 4 个完整自然闭合月 + 当前月，推荐 120 个官方会话（不低于 CORE_MAX_ACTUAL_LOOKBACK）
            recommended_profile_lookback = max(CORE_MAX_ACTUAL_LOOKBACK, 120)
            desired_profile_lookback = (
                max(recommended_profile_lookback, stored_profile)
                if type(stored_profile) is int and stored_profile > 0
                else recommended_profile_lookback
            )
            if raw_history_count > 0:
                available_base = (
                    max(raw_history_count, stored_raw_count)
                    if allow_zero_raw
                    else raw_history_count
                )
            else:
                available_base = stored_raw_count
            usable_for_earliest = max(1, available_base - max(0, biz_span - 1))
            profile_history = min(desired_profile_lookback, usable_for_earliest)
        profile_history = _positive_integer(
            profile_history, "profile_history_session_count"
        )
        if not allow_zero_raw and profile_history > raw_history_count:
            raise DataJobError(
                "DATA_JOB_HISTORY_WINDOW_INVALID",
                "Profile历史窗口不能超过用户显式选择的价格来源会话数。",
            )
    else:
        needs_profile_window = bool(
            {"CORE_PROFILE", "MARKET_PARTICIPATION", "D0", "FOCUS_FORMAL"}
            & set(request["selected_modules"])
        )
        if profile_history is None:
            stored_profile = raw_coverage.get("current_profile_history_session_count")
            if needs_profile_window:
                recommended_profile_lookback = max(CORE_MAX_ACTUAL_LOOKBACK, 120)
                profile_history = (
                    max(recommended_profile_lookback, stored_profile)
                    if type(stored_profile) is int and stored_profile > 0
                    else recommended_profile_lookback
                )
            elif type(stored_profile) is int and stored_profile > 0:
                profile_history = stored_profile
            else:
                profile_history = 1
        profile_history = _positive_integer(
            profile_history, "profile_history_session_count"
        )

    output_counts = request["module_output_session_counts"]
    default_output_count = request["output_session_count"]
    if default_output_count is not None:
        default_output_count = _positive_integer(
            default_output_count, "output_session_count"
        )
    selected_modules = set(request["selected_modules"])
    output_count_fallback = (
        default_output_count if default_output_count is not None else 5
    )
    if request["legacy_request"]:
        d0_requested = _positive_integer(
            request["d0_output_session_count"],
            "d0_output_session_count",
            allow_zero=True,
        )
        d1_requested = _positive_integer(
            request["d1_output_session_count"],
            "d1_output_session_count",
            allow_zero=True,
        )
    else:
        d0_requested = output_counts.get(
            "D0", output_count_fallback if "D0" in selected_modules else 0
        )
        d1_requested = output_counts.get(
            "D1", output_count_fallback if "D1" in selected_modules else 0
        )
        d0_requested = _positive_integer(d0_requested, "D0输出会话数", allow_zero=True)
        d1_requested = _positive_integer(d1_requested, "D1输出会话数", allow_zero=True)
    selected_source_modules = set(request["source_modules"])
    selected_base_modules = set(request["base_modules"])
    selected_research_modules = set(request["research_modules"])
    operation = request["operation"]
    reset_preflight_required = (
        mode == "INITIALIZE"
        and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
    )
    capture_versions, price_reader_status = _price_coordinate_versions(
        raw_coverage, cutoff=cutoff
    )
    if (
        mode == "INITIALIZE"
        and request["initialization_mode"] == "RESET_ALL_BUSINESS_FACTS"
    ):
        # 重置预览不能把随后会删除的PG捕获事实当成可复用版本。
        capture_versions = {}
    if mode == "INITIALIZE":
        calendar_id, calendar_revision, all_sessions = _load_official_sessions(cutoff)
        target = (
            _parse_session(request["target_session"])
            if request["target_session"] is not None
            else max((day for day in all_sessions if day <= cutoff), default=None)
        )
        if target is None:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "OFFICIAL_CALENDAR_UNAVAILABLE",
                ["NO_OFFICIAL_SESSION_THROUGH_CUTOFF"],
            )
        if target > cutoff:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "BLOCKED_NOT_AUTHORIZED",
                ["TARGET_AFTER_RESEARCH_CUTOFF"],
                target_session=target.isoformat(),
            )
        if target not in all_sessions:
            raise DataJobError(
                "DATA_JOB_TARGET_NOT_TRADING_SESSION",
                "目标日期不是官方交易会话。",
            )
        eligible = tuple(day for day in all_sessions if day <= target and day <= cutoff)
        daily_sessions = ()
    else:
        calendar_id, calendar_revision, all_sessions = _load_official_sessions(cutoff)
        if retrying_daily:
            target = _parse_session(request["target_session"])
            if target > cutoff:
                return _blocked_plan(
                    mode,
                    cutoff,
                    raw_coverage,
                    "BLOCKED_NOT_AUTHORIZED",
                    ["TARGET_AFTER_RESEARCH_CUTOFF"],
                    target_session=target.isoformat(),
                    calendar_id=calendar_id,
                    calendar_revision=calendar_revision,
                )
            if target not in all_sessions:
                raise DataJobError(
                    "DATA_JOB_TARGET_NOT_TRADING_SESSION",
                    "待恢复任务的目标日期不是官方交易会话。",
                )
            eligible = tuple(
                day for day in all_sessions if day <= target and day <= cutoff
            )
            daily_sessions = ()
        else:
            eligible = tuple(day for day in all_sessions if day <= cutoff)
            if not eligible:
                return _blocked_plan(
                    mode,
                    cutoff,
                    raw_coverage,
                    "OFFICIAL_CALENDAR_UNAVAILABLE",
                    ["NO_OFFICIAL_SESSION_THROUGH_CUTOFF"],
                    target_session=None,
                    calendar_id=calendar_id,
                    calendar_revision=calendar_revision,
                )
            if request["legacy_request"]:
                last_completed = raw_coverage.get("last_completed_research_session")
                last = (
                    _parse_session(last_completed)
                    if last_completed
                    else _parse_session(latest_raw)
                    if latest_raw
                    else None
                )
                daily_sessions = tuple(
                    day for day in eligible if last is None or day > last
                )
                if not daily_sessions:
                    if operation in {"RECOMPUTE", *_CLEANUP_OPERATIONS}:
                        daily_sessions = (eligible[-1],)
                    else:
                        return _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "BLOCKED_NOT_AUTHORIZED",
                            ["NO_AUTHORIZED_NEW_OFFICIAL_SESSION"],
                            target_session=None,
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                target = daily_sessions[-1]
            else:
                # 新版自动断档或逐模块水位决定补算日期；全局研究水位不能遮住落后的单域。
                target = eligible[-1]
                daily_sessions = (target,)
                if isinstance(auto_daily_scope, Mapping):
                    scope_kind = auto_daily_scope.get("kind")
                    if scope_kind == "NOT_INITIALIZED":
                        blocked = _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "NOT_INITIALIZED",
                            ["INITIALIZATION_REQUIRED"],
                            target_session=target.isoformat(),
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                        blocked["daily_scope_summary"] = dict(auto_daily_scope)
                        return blocked
                    if scope_kind == "NO_CHANGE":
                        no_change_plan = _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "NO_CHANGE",
                            [],
                            target_session=target.isoformat(),
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                        no_change_plan["executable"] = False
                        no_change_plan["daily_scope_summary"] = dict(auto_daily_scope)
                        no_change_plan["stage_units"] = []
                        no_change_plan["planned_unit_count"] = 0
                        return no_change_plan
                    if scope_kind == "MATURATION_CHECK_UNAVAILABLE":
                        blocked = _blocked_plan(
                            mode,
                            cutoff,
                            raw_coverage,
                            "BLOCKED_INPUT_UNAVAILABLE",
                            ["MATURATION_SCOPE_CHECK_UNAVAILABLE"],
                            target_session=target.isoformat(),
                            calendar_id=calendar_id,
                            calendar_revision=calendar_revision,
                        )
                        mat_err = auto_daily_scope.get("maturation_check_error")
                        if mat_err:
                            blocked["reason"] = str(mat_err)
                        blocked["daily_scope_summary"] = dict(auto_daily_scope)
                        return blocked

    use_auto_daily = (
        mode == "MANUAL_DAILY"
        and isinstance(auto_daily_scope, Mapping)
        and auto_daily_scope.get("kind") in {"CONTINUOUS_DAILY", "GAP_BACKFILL"}
    )
    if use_auto_daily:
        baostock_output_sessions = tuple(
            date.fromisoformat(d) if isinstance(d, str) else d
            for d in auto_daily_scope.get("baostock_price_sessions", ())
        )
        raw_request_count = len(baostock_output_sessions)
        raw_history_count = raw_request_count
    else:
        raw_request_count = (
            raw_history_count
            if mode == "INITIALIZE"
            else _positive_integer(
                output_counts.get("BAOSTOCK_PRICES", 1),
                "BaoStock价格输出会话数",
            )
        )
        if mode == "MANUAL_DAILY":
            raw_history_count = raw_request_count
        if (
            mode == "INITIALIZE"
            and raw_request_count > 0
            and len(eligible) < raw_request_count
        ):
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "HISTORY_INSUFFICIENT",
                ["OFFICIAL_CALENDAR_WINDOW_TOO_SHORT"],
                target_session=target.isoformat(),
                requested_history_session_count=raw_request_count,
                official_sessions_available=len(eligible),
                calendar_id=calendar_id,
                calendar_revision=calendar_revision,
            )
        baostock_output_sessions = (
            recent_official_sessions(eligible, through=target, count=raw_request_count)
            if "BAOSTOCK_PRICES" in selected_source_modules and raw_request_count > 0
            else ()
        )
    if mode == "INITIALIZE":
        requested_target_count = raw_request_count
        if requested_target_count > 0 and len(eligible) < requested_target_count:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "HISTORY_INSUFFICIENT",
                ["OFFICIAL_CALENDAR_WINDOW_TOO_SHORT"],
                target_session=target.isoformat(),
                requested_history_session_count=requested_target_count,
                official_sessions_available=len(eligible),
                calendar_id=calendar_id,
                calendar_revision=calendar_revision,
            )
        if requested_target_count > 0:
            windows = select_session_windows(
                eligible,
                through=target,
                raw_history_count=requested_target_count,
                d0_output_count=d0_requested,
                d1_output_count=d1_requested,
            )
            raw_window = (
                windows["raw"] if "BAOSTOCK_PRICES" in selected_source_modules else ()
            )
        else:
            windows = {
                "raw": (),
                "d0": recent_official_sessions(
                    eligible, through=target, count=d0_requested
                ),
                "d1": recent_official_sessions(
                    eligible, through=target, count=d1_requested
                ),
            }
            raw_window = ()
        d0_count = d0_requested
        d1_count = d1_requested
    else:
        if (
            request["profile_history_session_count"] is None
            and len(eligible) > 0
            and profile_history > len(eligible)
        ):
            profile_history = len(eligible)
        if len(eligible) < profile_history:
            return _blocked_plan(
                mode,
                cutoff,
                raw_coverage,
                "HISTORY_INSUFFICIENT",
                ["OFFICIAL_CALENDAR_WINDOW_TOO_SHORT"],
                target_session=target.isoformat(),
                requested_history_session_count=profile_history,
                official_sessions_available=len(eligible),
                calendar_id=calendar_id,
                calendar_revision=calendar_revision,
            )
        raw_window = (
            baostock_output_sessions
            if use_auto_daily
            else recent_official_sessions(
                eligible, through=target, count=raw_request_count
            )
            if "BAOSTOCK_PRICES" in selected_source_modules and raw_request_count > 0
            else ()
        )
        d0_count = (
            len(daily_sessions)
            if request["legacy_request"] and not retrying_daily
            else d0_requested
        )
        d1_count = (
            len(daily_sessions)
            if request["legacy_request"] and not retrying_daily
            else d1_requested
        )

    if d0_count > len(eligible) or d1_count > len(eligible):
        return _blocked_plan(
            mode,
            cutoff,
            raw_coverage,
            "HISTORY_INSUFFICIENT",
            ["REQUESTED_OUTPUT_SESSION_COUNT_EXCEEDS_CALENDAR"],
            target_session=target.isoformat(),
            requested_history_session_count=profile_history,
            official_sessions_available=len(eligible),
            d0_output_session_count=d0_count,
            d1_output_session_count=d1_count,
            calendar_id=calendar_id,
            calendar_revision=calendar_revision,
        )

    module_counts = request["module_output_session_counts"]
    module_output_sessions: dict[str, tuple[date, ...]] = {}
    if use_auto_daily:
        auto_mod_map = auto_daily_scope.get("module_sessions", {})
        for module in sorted(selected_base_modules | selected_research_modules):
            days_list = auto_mod_map.get(module, ())
            module_output_sessions[module] = tuple(
                sorted(
                    {
                        date.fromisoformat(d) if isinstance(d, str) else d
                        for d in days_list
                    }
                )
            )
    else:
        for module in sorted(selected_base_modules | selected_research_modules):
            if module == "D0":
                count = d0_count
            elif module == "D1":
                count = d1_count
            else:
                fallback = (
                    output_count_fallback
                    if module
                    in {
                        "CORE_PROFILE",
                        "CROSS_SECTION",
                        "PRICE_LIMITS",
                        "LIMIT_UP_LADDER",
                        "MARKET_BREADTH",
                        "MARKET_PARTICIPATION",
                        "MARKET_INDICES_ENV",
                        "SECTOR_PULSE",
                        "SECTOR_TRANSITION",
                        "SECTOR_FOLLOWUP",
                        "R03_SECTOR_NATIVE",
                        "R03_SECTOR_ROTATION",
                        "R03_SECTOR_OVERLAP",
                        "R03_SECTOR_LOO",
                        "FOCUS_FORMAL",
                        "D2_LIFECYCLE",
                        "D0",
                        "D1",
                        "FORWARD_PATH",
                        "COHORT_STATS",
                        "FORMAL_FOCUS",
                        "FORMAL_COHORT",
                        "FORMAL_BENCHMARK_M5",
                        "FORMAL_STRUCTURE_EVENTS",
                        "FEP_BASELINE",
                        "OBSERVATION_SEGMENTS",
                        "RPS_PULSE_GROUPS",
                    }
                    else 5
                )
                count = module_counts.get(module, default_output_count or fallback)
            if count == 0:
                module_output_sessions[module] = ()
                continue
            module_output_sessions[module] = _module_output_sessions(
                module=module,
                requested_count=count,
                sessions=eligible,
                target=target,
                operation=operation,
                raw_coverage=raw_coverage,
            )

    sector_followup_due: dict[str, dict[int, date]] = {}
    if "SECTOR_FOLLOWUP" in selected_research_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for t0 in module_output_sessions.get("SECTOR_FOLLOWUP", ()):
            index = official_through_cutoff.index(t0)
            due = {}
            for horizon in (1, 3, 5, 10, 20):
                endpoint_index = index + horizon
                if endpoint_index < len(official_through_cutoff):
                    due[horizon] = official_through_cutoff[endpoint_index]
            sector_followup_due[t0.isoformat()] = due

    sector_transition_pairs: dict[str, str | None] = {}
    if "SECTOR_TRANSITION" in selected_research_modules:
        transition_targets = module_output_sessions.get("SECTOR_TRANSITION", ())
        if not transition_targets and not use_auto_daily:
            transition_targets = module_output_sessions.get("SECTOR_PULSE", ())
        for target_day in transition_targets:
            previous = tuple(session for session in eligible if session < target_day)
            sector_transition_pairs[target_day.isoformat()] = (
                previous[-1].isoformat() if previous else None
            )

    # A05：R03 板块输出日需要官方 t-1 / t-3 端点的 CORE_PROFILE（以及 Rotation 所需 t-1 的
    # CROSS_SECTION / D0 Seed），仅在合法可用基础日范围内做最小前序依赖预热，保持用户业务输出日不变。
    r03_warmup_mods = selected_research_modules & {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }
    r03_warmup_only_profile_days: set[date] = set()
    available_raw_sessions_for_warmup: set[date] = set(raw_window) | {
        date.fromisoformat(s)
        for s, versions in capture_versions.items()
        if {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}.issubset(versions)
    }
    if r03_warmup_mods and operation != "CLEAR_DERIVED":
        r03_t1_warmup: set[date] = set()
        r03_t3_warmup: set[date] = set()
        for r03_mod in r03_warmup_mods:
            for r03_day in module_output_sessions.get(r03_mod, ()):
                if r03_day in eligible:
                    r03_idx = eligible.index(r03_day)
                    if (
                        r03_idx >= 1
                        and r03_idx >= CORE_MAX_ACTUAL_LOOKBACK
                        and eligible[r03_idx - 1] in available_raw_sessions_for_warmup
                    ):
                        r03_t1_warmup.add(eligible[r03_idx - 1])
                    if (
                        r03_idx >= 3
                        and r03_idx - 2 >= CORE_MAX_ACTUAL_LOOKBACK
                        and eligible[r03_idx - 3] in available_raw_sessions_for_warmup
                    ):
                        r03_t3_warmup.add(eligible[r03_idx - 3])
        if "CORE_PROFILE" in selected_base_modules:
            orig_cp = set(module_output_sessions.get("CORE_PROFILE", ()))
            extra_cp = (r03_t1_warmup | r03_t3_warmup) - orig_cp
            if extra_cp:
                r03_warmup_only_profile_days = extra_cp
                module_output_sessions["CORE_PROFILE"] = tuple(
                    sorted(orig_cp | extra_cp)
                )
                # CORE_PROFILE 在带显式研究总体捕获下强制依赖同日 CROSS_SECTION，
                # 必须同步将预热日并入 CROSS_SECTION，避免全新 INITIALIZE (N>M) 报 PROFILE_CROSS_SECTION_SCOPE_NOT_FOUND
                if "CROSS_SECTION" in selected_base_modules:
                    orig_cs_for_cp = set(
                        module_output_sessions.get("CROSS_SECTION", ())
                    )
                    if extra_cp - orig_cs_for_cp:
                        module_output_sessions["CROSS_SECTION"] = tuple(
                            sorted(orig_cs_for_cp | extra_cp)
                        )
        if "R03_SECTOR_ROTATION" in r03_warmup_mods and r03_t1_warmup:
            if "CROSS_SECTION" in selected_base_modules:
                orig_cs = set(module_output_sessions.get("CROSS_SECTION", ()))
                if r03_t1_warmup - orig_cs:
                    module_output_sessions["CROSS_SECTION"] = tuple(
                        sorted(orig_cs | r03_t1_warmup)
                    )
            if "D0" in selected_research_modules:
                orig_d0 = set(module_output_sessions.get("D0", ()))
                if r03_t1_warmup - orig_d0:
                    module_output_sessions["D0"] = tuple(
                        sorted(orig_d0 | r03_t1_warmup)
                    )

    d0_sessions = module_output_sessions.get("D0", ())
    d1_sessions = module_output_sessions.get("D1", ())
    if request["legacy_request"] and mode == "MANUAL_DAILY" and not retrying_daily:
        d0_sessions = daily_sessions if d0_count else ()
        d1_sessions = daily_sessions if d1_count else ()
        module_output_sessions["D0"] = d0_sessions
        module_output_sessions["D1"] = d1_sessions
    focus_sessions = (
        module_output_sessions.get("FOCUS_FORMAL", ())
        if not request["legacy_request"]
        else d0_sessions
    )
    profile_dates = (
        tuple(sorted(module_output_sessions.get("CORE_PROFILE", ())))
        if not request["legacy_request"]
        else tuple(
            sorted(
                set(d0_sessions)
                | set(d1_sessions)
                | ({target} if mode == "INITIALIZE" else set())
            )
        )
    )
    market_sessions = (
        tuple(sorted(module_output_sessions.get("MARKET_BREADTH", ())))
        if not request["legacy_request"]
        else raw_window
        if mode == "INITIALIZE"
        else daily_sessions
    )
    participation_sessions = (
        tuple(sorted(module_output_sessions.get("MARKET_PARTICIPATION", ())))
        if not request["legacy_request"]
        else profile_dates
    )

    if (
        request["profile_history_session_count"] is None
        and (
            mode == "MANUAL_DAILY" or (mode == "INITIALIZE" and raw_history_count == 0)
        )
        and selected_modules
        & {"CORE_PROFILE", "MARKET_PARTICIPATION", "D0", "FOCUS_FORMAL"}
    ):
        # 未显式指定画像窗口时，按最早实际正式画像输出日，从PG真实paired capture和本次待采日
        # 自动确定合法窗口上限（保留基础覆盖限制，不触发额外采集，且不被旧 70/73 锁死）。
        formal_profile_days = set(profile_dates) - set(r03_warmup_only_profile_days)
        profile_target_days = tuple(
            sorted(
                formal_profile_days
                | set(d0_sessions)
                | set(focus_sessions)
                | set(participation_sessions)
            )
        )
        paired_capture_sessions = {
            date.fromisoformat(session_text)
            for session_text, versions in capture_versions.items()
            if {"RAW_UNADJUSTED", "FORWARD_ADJUSTED"}.issubset(versions)
        }
        if "BAOSTOCK_PRICES" in selected_source_modules:
            paired_capture_sessions.update(baostock_output_sessions)
        if profile_target_days:
            available_windows = [
                sum(session <= day for session in paired_capture_sessions)
                for day in profile_target_days
            ]
            minimum_available_window = min(available_windows)
            if minimum_available_window > 0:
                profile_history = min(profile_history, minimum_available_window)

    stored_d1_window = raw_coverage.get("current_d1_history_session_count")
    d1_window_ambiguous = raw_coverage.get("d1_history_window_ambiguous") is True
    current_d1_window = request["d1_history_session_count"]
    if current_d1_window is None:
        current_d1_window = stored_d1_window
    if current_d1_window is None and not d1_window_ambiguous:
        from stock_a.application.source_research_day import (
            D1_DEFAULT_HISTORY_SESSION_COUNT,
        )

        current_d1_window = D1_DEFAULT_HISTORY_SESSION_COUNT
    required_raw_sessions: set[date] = set(raw_window)
    profile_inputs: dict[date, tuple[date, ...]] = {}
    d0_inputs: dict[date, tuple[date, ...]] = {}
    d0_profile_inputs: dict[date, tuple[date, ...]] = {}
    market_inputs: dict[date, tuple[date, ...]] = {}
    d1_inputs: dict[date, tuple[date, ...]] = {}
    for day in profile_dates:
        try:
            eff_prof_hist = profile_history
            if day in r03_warmup_only_profile_days:
                avail_upto = sum(
                    1
                    for s in eligible
                    if s <= day and s in available_raw_sessions_for_warmup
                )
                if avail_upto > 0:
                    eff_prof_hist = min(profile_history, avail_upto)
            profile_inputs[day] = recent_official_sessions(
                eligible, through=day, count=eff_prof_hist
            )
            required_raw_sessions.update(profile_inputs[day])
        except DataJobError:
            profile_inputs[day] = ()
    for day in market_sessions:
        try:
            market_inputs[day] = recent_official_sessions(
                eligible, through=day, count=5
            )
            required_raw_sessions.update(market_inputs[day])
        except DataJobError:
            market_inputs[day] = ()
    for day in d0_sessions:
        previous = tuple(session for session in eligible if session < day)
        if previous:
            d0_inputs[day] = (previous[-1], day)
            required_raw_sessions.update(d0_inputs[day])
            if day in r03_warmup_only_profile_days and profile_inputs.get(day):
                d0_profile_inputs[day] = profile_inputs[day]
                required_raw_sessions.update(d0_profile_inputs[day])
            else:
                try:
                    d0_profile_inputs[day] = recent_official_sessions(
                        eligible, through=day, count=profile_history
                    )
                    required_raw_sessions.update(d0_profile_inputs[day])
                except DataJobError:
                    d0_profile_inputs[day] = profile_inputs.get(day, ())
                    required_raw_sessions.update(d0_profile_inputs[day])
        else:
            d0_inputs[day] = ()
    if d1_sessions and current_d1_window is not None:
        for day in d1_sessions:
            try:
                d1_inputs[day] = recent_official_sessions(
                    eligible, through=day, count=max(2, current_d1_window)
                )
                required_raw_sessions.update(d1_inputs[day])
            except DataJobError:
                d1_inputs[day] = ()
    if "SECTOR_PULSE" in selected_research_modules:
        required_raw_sessions.update(module_output_sessions.get("SECTOR_PULSE", ()))
    if "FOCUS_FORMAL" in selected_research_modules:
        required_raw_sessions.update(module_output_sessions.get("FOCUS_FORMAL", ()))
    if "D2_LIFECYCLE" in selected_research_modules:
        required_raw_sessions.update(module_output_sessions.get("D2_LIFECYCLE", ()))
    if "SECTOR_TRANSITION" in selected_research_modules:
        eligible_pos_trans = {session: idx for idx, session in enumerate(eligible)}
        for target_text, previous_text in sector_transition_pairs.items():
            target_day_t = date.fromisoformat(target_text)
            required_raw_sessions.add(target_day_t)
            if previous_text is not None:
                prev_day_t = date.fromisoformat(previous_text)
                required_raw_sessions.add(prev_day_t)
                prev_idx_t = eligible_pos_trans.get(prev_day_t)
                if prev_idx_t is not None:
                    required_raw_sessions.update(
                        eligible[max(0, prev_idx_t - 23) : prev_idx_t + 1]
                    )
    if "SECTOR_FOLLOWUP" in selected_research_modules:
        for t0_text, due_targets in sector_followup_due.items():
            required_raw_sessions.add(date.fromisoformat(t0_text))
            required_raw_sessions.update(due_targets.values())
    if "MARKET_PARTICIPATION" in selected_base_modules:
        required_raw_sessions.update(
            module_output_sessions.get("MARKET_PARTICIPATION", ())
        )
    # 派生模块仍需从PG已存Raw输入绑定唯一paired capture；仅显式选择来源层
    # 时才允许发起来源请求。Forward还需加入截止内实际到期的端点会话。
    for module in (
        "PRICE_LIMITS",
        "LIMIT_UP_LADDER",
        "CROSS_SECTION",
        "MARKET_INDICES_ENV",
        "FORWARD_PATH",
        "COHORT_STATS",
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "FORMAL_BENCHMARK_M5",
        "FORMAL_STRUCTURE_EVENTS",
        "FEP_BASELINE",
        "OBSERVATION_SEGMENTS",
        "RPS_PULSE_GROUPS",
    ):
        required_raw_sessions.update(module_output_sessions.get(module, ()))
    if "RPS_PULSE_GROUPS" in selected_research_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for rps_day in module_output_sessions.get("RPS_PULSE_GROUPS", ()):
            if rps_day in official_through_cutoff:
                rps_idx = official_through_cutoff.index(rps_day)
                if rps_idx > 0:
                    required_raw_sessions.add(official_through_cutoff[rps_idx - 1])
    # C03：单选 CROSS_SECTION 时自动纳入最多 24 个官方会话预热（覆盖 rps20_delta3 = target - 23）
    if "CROSS_SECTION" in selected_base_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for cs_day in module_output_sessions.get("CROSS_SECTION", ()):
            if cs_day in official_through_cutoff:
                cs_idx = official_through_cutoff.index(cs_day)
                required_raw_sessions.update(
                    official_through_cutoff[max(0, cs_idx - 23) : cs_idx + 1]
                )
    if "FORWARD_PATH" in selected_research_modules:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for target_day in module_output_sessions.get("FORWARD_PATH", ()):
            target_index = official_through_cutoff.index(target_day)
            for horizon in (1, 3, 5, 10, 20):
                endpoint_index = target_index + horizon
                if endpoint_index < len(official_through_cutoff):
                    required_raw_sessions.add(official_through_cutoff[endpoint_index])
    r03_plan_mods = selected_research_modules & {
        "R03_SECTOR_NATIVE",
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
    }
    if r03_plan_mods:
        official_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        for r03_mod in r03_plan_mods:
            for target_day in module_output_sessions.get(r03_mod, ()):
                required_raw_sessions.add(target_day)
                if target_day in official_through_cutoff:
                    t_idx = official_through_cutoff.index(target_day)
                    if t_idx >= 1:
                        required_raw_sessions.add(official_through_cutoff[t_idx - 1])
                    if t_idx >= 3:
                        required_raw_sessions.add(official_through_cutoff[t_idx - 3])
    raw_window = tuple(sorted(required_raw_sessions))
    if operation == "CLEAR_DERIVED":
        raw_window = ()

    price_coordinates = ("RAW_UNADJUSTED", "FORWARD_ADJUSTED")
    price_capture_inputs: list[dict[str, Any]] = []
    raw_window_sessions = {session.isoformat() for session in raw_window}
    for session_text, by_coordinate in sorted(capture_versions.items()):
        if session_text not in raw_window_sessions:
            continue
        for coordinate in price_coordinates:
            version = by_coordinate.get(coordinate)
            if version is not None:
                price_capture_inputs.append(
                    {
                        "session_date": session_text,
                        "source_capture_id": version["source_capture_id"],
                        "price_coordinate": coordinate,
                    }
                )
    stored_price_sessions = {
        session_text
        for session_text, versions in capture_versions.items()
        if all(coordinate in versions for coordinate in price_coordinates)
    }
    missing_price_inputs: list[dict[str, str]] = []
    for day in raw_window:
        session_text = day.isoformat()
        by_coordinate = capture_versions.get(session_text, {})
        missing_coordinates = [
            coordinate
            for coordinate in price_coordinates
            if coordinate not in by_coordinate
        ]
        if missing_coordinates:
            missing_price_inputs.extend(
                {
                    "session_date": session_text,
                    "price_coordinate": coordinate,
                }
                for coordinate in missing_coordinates
            )
    selected_window_capture_ids = {
        item["source_capture_id"]
        for item in price_capture_inputs
        if item["session_date"] in raw_window_sessions
        and type(item["source_capture_id"]) is int
        and item["source_capture_id"] > 0
    }
    has_any_captured_facts = any(
        any(coordinate in by_coordinate for coordinate in price_coordinates)
        for session_text, by_coordinate in capture_versions.items()
        if session_text in raw_window_sessions
    )
    endpoint_capture_ids_by_session: dict[str, int] = {}
    endpoint_capture_ids_by_coordinate: dict[str, dict[str, int]] = {
        coordinate: {} for coordinate in price_coordinates
    }
    for day in raw_window:
        day_text = day.isoformat()
        by_coord = capture_versions.get(day_text, {})
        for coordinate in price_coordinates:
            version = by_coord.get(coordinate)
            capture_id = version.get("source_capture_id") if version else None
            if type(capture_id) is int and capture_id > 0:
                endpoint_capture_ids_by_coordinate[coordinate][day_text] = capture_id
        qfq_capture_id = endpoint_capture_ids_by_coordinate["FORWARD_ADJUSTED"].get(
            day_text
        )
        if qfq_capture_id is not None:
            # 历史 R03/Profile 默认所需坐标是 QFQ；未复权消费者从坐标映射单独取 RAW。
            endpoint_capture_ids_by_session[day_text] = qfq_capture_id
    has_capture_split = any(
        by_coordinate.get("RAW_UNADJUSTED", {}).get("source_capture_id")
        != by_coordinate.get("FORWARD_ADJUSTED", {}).get("source_capture_id")
        for session_text, by_coordinate in capture_versions.items()
        if session_text in raw_window_sessions
        and all(coordinate in by_coordinate for coordinate in price_coordinates)
    )
    price_capture_window_status = (
        "NO_CAPTURE_YET"
        if not has_any_captured_facts
        else "PER_SESSION_COORDINATE_CAPTURES"
        if (
            len(selected_window_capture_ids) > 1
            or has_capture_split
            or any(
                by_coordinate.get(coordinate, {}).get("source_capture_id") is None
                for session_text, by_coordinate in capture_versions.items()
                if session_text in raw_window_sessions
                for coordinate in price_coordinates
                if coordinate in by_coordinate
            )
        )
        and not missing_price_inputs
        else "PAIRED_CAPTURE_ID_AVAILABLE"
        if not missing_price_inputs
        else "PAIRED_CAPTURE_INCOMPLETE"
    )
    endpoint_capture_ids_by_session_coordinate = endpoint_capture_ids_by_coordinate
    missing_raw = sorted({item["session_date"] for item in missing_price_inputs})
    source_will_fill_prices = "BAOSTOCK_PRICES" in selected_source_modules
    fillable_price_sessions = {day.isoformat() for day in baostock_output_sessions}
    raw_input_unavailable = {
        session
        for session in missing_raw
        if not source_will_fill_prices or session not in fillable_price_sessions
    }
    d0_insufficient = [
        day.isoformat()
        for day in d0_sessions
        if not d0_inputs.get(day)
        or (
            not source_will_fill_prices
            and any(
                session.isoformat() in raw_input_unavailable
                for session in (
                    *d0_inputs.get(day, ()),
                    *d0_profile_inputs.get(day, ()),
                )
            )
        )
    ]
    d1_insufficient = [
        day.isoformat()
        for day in d1_sessions
        if current_d1_window is None
        or len(d1_inputs.get(day, ())) < max(2, current_d1_window)
        or (
            not source_will_fill_prices
            and any(
                item.isoformat() in raw_input_unavailable
                for item in d1_inputs.get(day, ())
            )
        )
    ]
    profile_window_by_date = {
        day: len(profile_inputs.get(day, ())) for day in profile_dates
    }
    profile_insufficient = [
        day.isoformat()
        for day in profile_dates
        if profile_window_by_date.get(day, 0)
        < min(CORE_MAX_ACTUAL_LOOKBACK, profile_history)
        or (
            not source_will_fill_prices
            and any(
                item.isoformat() in raw_input_unavailable
                for item in profile_inputs.get(day, ())
            )
        )
    ]
    completed_sessions_by_module = raw_coverage.get("module_completed_sessions", {})
    if not isinstance(completed_sessions_by_module, Mapping):
        completed_sessions_by_module = {}

    def _module_completed_for_session(module: str, session: date) -> bool:
        completed_list = completed_sessions_by_module.get(module, ())
        return isinstance(completed_list, Sequence) and session.isoformat() in set(
            completed_list
        )

    planned_profile_ready = {
        item.isoformat()
        for item in profile_dates
        if item.isoformat() not in profile_insufficient
    }
    stored_profile_ready = {
        day.isoformat()
        for day in set(d0_sessions) | set(focus_sessions) | set(participation_sessions)
        if _module_completed_for_session("CORE_PROFILE", day)
    }
    profile_ready_sessions = planned_profile_ready | stored_profile_ready
    sector_pulse_insufficient = {
        day.isoformat()
        for day in module_output_sessions.get("SECTOR_PULSE", ())
        if not source_will_fill_prices and day.isoformat() in raw_input_unavailable
    }
    d0_ready_sessions = {
        day.isoformat() for day in d0_sessions if day.isoformat() not in d0_insufficient
    } | {
        day.isoformat()
        for day in focus_sessions
        if _module_completed_for_session("D0", day)
    }
    planned_breadth_ready = {
        day.isoformat()
        for day in market_sessions
        if len(market_inputs.get(day, ())) == 5
        and (
            source_will_fill_prices
            or not any(
                item.isoformat() in raw_input_unavailable
                for item in market_inputs.get(day, ())
            )
        )
        and operation != "CLEAR_DERIVED"
    }
    stored_breadth_ready = {
        day.isoformat()
        for day in participation_sessions
        if _module_completed_for_session("MARKET_BREADTH", day)
    }
    breadth_ready_sessions = planned_breadth_ready | stored_breadth_ready
    if "D0" in selected_research_modules:
        profile_insufficient.extend(
            day.isoformat()
            for day in d0_sessions
            if day.isoformat() not in profile_ready_sessions
        )
    if "FOCUS_FORMAL" in selected_research_modules:
        profile_insufficient.extend(
            day.isoformat()
            for day in focus_sessions
            if day.isoformat() not in profile_ready_sessions
        )
    profile_insufficient = sorted(set(profile_insufficient))
    eligible_index = {session: idx for idx, session in enumerate(eligible)}
    sector_transition_insufficient: set[str] = set()
    for target_text, previous_text in sector_transition_pairs.items():
        if previous_text is None:
            sector_transition_insufficient.add(target_text)
            continue
        prev_idx_t = eligible_index.get(date.fromisoformat(previous_text), -1)
        target_idx_t = eligible_index.get(date.fromisoformat(target_text), -1)
        if prev_idx_t < 23 or target_idx_t <= prev_idx_t:
            sector_transition_insufficient.add(target_text)
            continue
        trans_required_window = eligible[prev_idx_t - 23 : target_idx_t + 1]
        if any(
            day_req.isoformat() in raw_input_unavailable
            for day_req in trans_required_window
        ):
            sector_transition_insufficient.add(target_text)
    planned_seed_sessions = {
        day
        for day in d0_sessions
        if day.isoformat() not in d0_insufficient
        and day.isoformat() not in profile_insufficient
    }

    def seed_available(session: date) -> bool:
        if session in planned_seed_sessions:
            return True
        return _module_completed_for_session("SEED", session)

    forward_path_sessions = module_output_sessions.get("FORWARD_PATH", ())
    if _forward_path_seed_availability_out is not None and forward_path_sessions:
        sessions_through_cutoff = tuple(
            session for session in all_sessions if session <= cutoff
        )
        session_indexes = {
            session: index for index, session in enumerate(sessions_through_cutoff)
        }
        for target_session in forward_path_sessions:
            index = session_indexes.get(target_session)
            if index is None or index + 1 >= len(sessions_through_cutoff):
                continue
            t1_session = sessions_through_cutoff[index + 1]
            _forward_path_seed_availability_out[t1_session.isoformat()] = (
                seed_available(t1_session)
            )

    sector_pulse_insufficient = sorted(
        {
            *sector_pulse_insufficient,
            *(
                day.isoformat()
                for day in module_output_sessions.get("SECTOR_PULSE", ())
                if not seed_available(day)
            ),
        }
    )
    focus_insufficient = {
        day.isoformat()
        for day in focus_sessions
        if day.isoformat() in d0_insufficient
        or day.isoformat() in profile_insufficient
        or day.isoformat() not in d0_ready_sessions
    }
    market_insufficient = {
        day.isoformat()
        for day in market_sessions
        if len(market_inputs.get(day, ())) < 5
        or (
            not source_will_fill_prices
            and any(
                item.isoformat() in raw_input_unavailable
                for item in market_inputs.get(day, ())
            )
        )
    }
    market_participation_insufficient = {
        day.isoformat()
        for day in participation_sessions
        if day.isoformat() in profile_insufficient
        or day.isoformat() in market_insufficient
        or day.isoformat() not in profile_ready_sessions
        or day.isoformat() not in breadth_ready_sessions
        or (not source_will_fill_prices and day.isoformat() in raw_input_unavailable)
    }
    sector_followup_insufficient = {
        t0
        for t0, due in sector_followup_due.items()
        if not source_will_fill_prices
        and any(
            session.isoformat() in raw_input_unavailable
            for session in (date.fromisoformat(t0), *due.values())
        )
    }
    units: list[dict[str, Any]] = []
    planned_valuation_days: set[date] = set()
    if use_auto_daily and "BAOSTOCK_PRICES" in selected_source_modules:
        valuation_day = auto_daily_scope.get("valuation_pending_session")
        if isinstance(valuation_day, str):
            val_day_obj = date.fromisoformat(valuation_day)
            planned_valuation_days.add(val_day_obj)
            _unit(
                units,
                stage="FUND_VALUATION",
                target_session=val_day_obj,
                business_table="stock.fund_valuation_day",
            )
    if (
        fundamental_source_authorized
        and operation == "FILL_MISSING"
        and selected_source_modules & {"BAOSTOCK_PRICES", "BAOSTOCK_UNIVERSE"}
        and (
            not use_auto_daily
            or auto_daily_scope.get("fundamental_due_checks") != 0
            or auto_daily_scope.get("basic_needed")
        )
    ):
        _unit(
            units,
            stage="FUND_QUARTER",
            target_session=target,
            business_table="stock.fund_quarter_check",
        )
    if (
        specialty_ready
        and operation in {"FILL_MISSING", "RECOMPUTE"}
        and (
            (use_auto_daily and auto_daily_scope.get("fund_change_pending"))
            or (not use_auto_daily and profile_history > 0)
        )
    ):
        _unit(
            units,
            stage="FUND_CHANGE",
            target_session=target,
            business_table="stock.fund_change_fact",
        )
    if "BAOSTOCK_PRICES" in selected_source_modules:
        for day in baostock_output_sessions:
            versions = capture_versions.get(day.isoformat(), {})
            paired_capture_id = None
            if all(coordinate in versions for coordinate in price_coordinates):
                capture_ids = {
                    versions[coordinate].get("source_capture_id")
                    for coordinate in price_coordinates
                    if type(versions[coordinate].get("source_capture_id")) is int
                    and versions[coordinate]["source_capture_id"] > 0
                }
                if len(capture_ids) == 1 and all(
                    type(versions[coordinate].get("source_capture_id")) is int
                    and versions[coordinate]["source_capture_id"] > 0
                    for coordinate in price_coordinates
                ):
                    paired_capture_id = next(iter(capture_ids))
            waiting_for_reader = price_reader_status != "AVAILABLE"
            _unit(
                units,
                stage="SOURCE_BAOSTOCK_PRICES",
                target_session=day,
                business_table="stock.source_raw_daily",
                status="NOT_COMPUTED" if waiting_for_reader else "NOT_STARTED",
                error_code=(
                    (
                        "SOURCE_CAPTURE_READER_NOT_CONNECTED"
                        if price_reader_status.startswith("WAITING")
                        else "PRICE_COORDINATE_COVERAGE_UNAVAILABLE"
                    )
                    if waiting_for_reader
                    else None
                ),
                error_message=(
                    (
                        "尚无BaoStock价格capture只读覆盖读取器；等待接通后再确认可复用输入。"
                        if price_reader_status.startswith("WAITING")
                        else "BaoStock价格capture只读覆盖读取无效或未通过；保留未计算状态。"
                    )
                    if waiting_for_reader
                    else None
                ),
                source_capture_id=paired_capture_id,
                price_coordinates=price_coordinates,
            )
            if (
                valuation_source_authorized
                and "RAW_UNADJUSTED" in price_coordinates
                and day not in planned_valuation_days
            ):
                planned_valuation_days.add(day)
                _unit(
                    units,
                    stage="FUND_VALUATION",
                    target_session=day,
                    business_table="stock.fund_valuation_day",
                )
    if "TDX_SECTOR_MEMBERS" in selected_source_modules:
        if not use_auto_daily or bool(
            isinstance(auto_daily_scope, Mapping)
            and auto_daily_scope.get("tdx_needed", True)
        ):
            for table in _STAGE_TABLES["SOURCE_SECTOR_MEMBERS"]:
                _unit(
                    units,
                    stage="SOURCE_SECTOR_MEMBERS",
                    target_session=target,
                    business_table=table,
                )
    if "BAOSTOCK_UNIVERSE" in selected_source_modules:
        basic_unit_needed = True
        if use_auto_daily and isinstance(auto_daily_scope, Mapping):
            basic_unit_needed = bool(auto_daily_scope.get("basic_needed", False))
            universe_output_sessions = tuple(
                date.fromisoformat(d) if isinstance(d, str) else d
                for d in auto_daily_scope.get("universe_sessions", ())
            )
        elif raw_window:
            universe_output_sessions = tuple(raw_window)
        elif mode == "INITIALIZE":
            universe_output_sessions = tuple(windows["raw"])
        else:
            univ_count = _positive_integer(
                output_counts.get("BAOSTOCK_UNIVERSE", 1),
                "BaoStock名录输出会话数",
            )
            universe_output_sessions = tuple(
                recent_official_sessions(eligible, through=target, count=univ_count)
            )
        if basic_unit_needed:
            _unit(
                units,
                stage="SOURCE_BAOSTOCK_UNIVERSE",
                target_session=target,
                business_table="stock.source_baostock_stock_basic",
            )
        for day in universe_output_sessions:
            _unit(
                units,
                stage="SOURCE_BAOSTOCK_UNIVERSE",
                target_session=day,
                business_table="stock.source_baostock_session_directory",
            )
    else:
        universe_output_sessions = ()
    if "BAOSTOCK_MARKET_INDICES" in selected_source_modules:
        if use_auto_daily and isinstance(auto_daily_scope, Mapping):
            index_output_sessions = tuple(
                date.fromisoformat(d) if isinstance(d, str) else d
                for d in auto_daily_scope.get("index_sessions", ())
            )
        elif raw_window:
            index_output_sessions = tuple(raw_window)
        elif mode == "INITIALIZE":
            index_output_sessions = tuple(windows["raw"])
        else:
            index_output_sessions = (target,)
        if not use_auto_daily or index_output_sessions:
            for table in _STAGE_TABLES["SOURCE_BAOSTOCK_MARKET_INDICES"]:
                _unit(
                    units,
                    stage="SOURCE_BAOSTOCK_MARKET_INDICES",
                    target_session=target,
                    business_table=table,
                )
    else:
        index_output_sessions = ()
    for day in module_output_sessions.get("PRICE_LIMITS", ()):
        _unit(
            units,
            stage="PRICE_LIMITS",
            target_session=date.fromisoformat(day) if isinstance(day, str) else day,
            business_table="stock.source_price_limit_day_facts",
            status="NOT_STARTED",
        )
    planned_ladder_days = module_output_sessions.get("LIMIT_UP_LADDER", ())
    for day in planned_ladder_days:
        day_obj = date.fromisoformat(day) if isinstance(day, str) else day
        _unit(
            units,
            stage="LIMIT_UP_LADDER",
            target_session=day_obj,
            business_table="stock.source_limit_up_streak_day_facts",
        )
    limit_output_days = {
        date.fromisoformat(day) if isinstance(day, str) else day
        for day in planned_ladder_days
    }
    limit_birth_only_days: set[date] = set()
    limit_outcome_only_days: set[date] = set()
    limit_commonality_days: set[date] = set()
    if use_auto_daily:
        limit_output_days.update(
            date.fromisoformat(day)
            for day in auto_daily_scope.get("limit_research_only_sessions", ())
        )
        limit_outcome_only_days.update(
            date.fromisoformat(day)
            for day in auto_daily_scope.get("limit_outcome_only_sessions", ())
        )
        limit_birth_only_days.update(
            date.fromisoformat(day)
            for day in auto_daily_scope.get("limit_birth_only_sessions", ())
        )
        limit_commonality_days.update(
            date.fromisoformat(day)
            for day in auto_daily_scope.get("limit_commonality_only_sessions", ())
        )
        limit_outcome_only_days -= limit_output_days
        limit_birth_only_days -= limit_output_days | limit_outcome_only_days
    for day_obj in sorted(limit_birth_only_days) if specialty_ready else ():
        _unit(
            units,
            stage="LIMIT_RESEARCH_EVENTS",
            target_session=day_obj,
            business_table=_LIMIT_RESEARCH_STAGE_TABLES["LIMIT_RESEARCH_EVENTS"],
        )
    for day_obj in sorted(limit_outcome_only_days) if specialty_ready else ():
        _unit(
            units,
            stage="LIMIT_RESEARCH_OUTCOME",
            target_session=day_obj,
            business_table=_LIMIT_RESEARCH_STAGE_TABLES["LIMIT_RESEARCH_OUTCOME"],
        )
    for day_obj in sorted(limit_output_days) if specialty_ready else ():
        for stage, table in _LIMIT_RESEARCH_STAGE_TABLES.items():
            _unit(units, stage=stage, target_session=day_obj, business_table=table)
    # 0132 市场共性独立注册：仅当存在共性独立补缺日时注册（0131 未部署时 auto_daily_scope 为空，绝不注册伪单元）
    for day_obj in sorted(limit_commonality_days) if specialty_ready else ():
        _unit(
            units,
            stage="LIMIT_COMMONALITY",
            target_session=day_obj,
            business_table="stock.limit_board_commonality_day",
        )
    for day in module_output_sessions.get("CROSS_SECTION", ()):
        day_obj = date.fromisoformat(day) if isinstance(day, str) else day
        for table in _STAGE_TABLES["CROSS_SECTION"]:
            _unit(
                units,
                stage="CROSS_SECTION",
                target_session=day_obj,
                business_table=table,
                status="NOT_STARTED",
            )
    for day in module_output_sessions.get("MARKET_INDICES_ENV", ()):
        day_obj = date.fromisoformat(day) if isinstance(day, str) else day
        for table in _STAGE_TABLES["MARKET_INDICES_ENV"]:
            _unit(
                units,
                stage="MARKET_INDICES_ENV",
                target_session=day_obj,
                business_table=table,
                status="NOT_STARTED",
            )
    for day in market_sessions:
        status = (
            "NOT_COMPUTED" if day.isoformat() in market_insufficient else "NOT_STARTED"
        )
        for table in _STAGE_TABLES["MARKET_BREADTH"]:
            _unit(
                units,
                stage="MARKET_BREADTH",
                target_session=day,
                business_table=table,
                status=status,
                error_code="MARKET_BREADTH_HISTORY_INSUFFICIENT"
                if status == "NOT_COMPUTED"
                else None,
                error_message="市场宽度要求的前序官方Raw会话不在本任务范围内。"
                if status == "NOT_COMPUTED"
                else None,
            )
    for day in profile_dates:
        status = (
            "NOT_COMPUTED" if day.isoformat() in profile_insufficient else "NOT_STARTED"
        )
        _unit(
            units,
            stage="CORE_PROFILE",
            target_session=day,
            business_table="stock.source_symbol_price_profiles",
            status=status,
            error_code="PROFILE_HISTORY_INSUFFICIENT"
            if status == "NOT_COMPUTED"
            else None,
            error_message="请求的历史窗口不在本任务Raw范围内，保留未计算状态。"
            if status == "NOT_COMPUTED"
            else None,
        )
    for day in participation_sessions:
        status = (
            "NOT_COMPUTED"
            if day.isoformat() in market_participation_insufficient
            else "NOT_STARTED"
        )
        for table in _STAGE_TABLES["MARKET_PARTICIPATION"]:
            _unit(
                units,
                stage="MARKET_PARTICIPATION",
                target_session=day,
                business_table=table,
                status=status,
                error_code="MARKET_PARTICIPATION_INPUT_UNAVAILABLE"
                if status == "NOT_COMPUTED"
                else None,
                error_message="市场宽度或该日Core/Profile窗口未闭合。"
                if status == "NOT_COMPUTED"
                else None,
            )
    for day in d0_sessions:
        insufficient_output = day.isoformat() in d0_insufficient
        insufficient_profile = day.isoformat() in profile_insufficient
        status = (
            "NOT_COMPUTED"
            if insufficient_output or insufficient_profile
            else "NOT_STARTED"
        )
        code = (
            "D0_OUTPUT_HISTORY_INSUFFICIENT"
            if insufficient_output
            else "PROFILE_HISTORY_INSUFFICIENT"
            if insufficient_profile
            else None
        )
        message = (
            "输出目标日或其前一官方会话不在本任务Raw范围内。"
            if insufficient_output
            else "静态研究所需Core/Profile历史窗口不可用。"
            if insufficient_profile
            else None
        )
        for table in _STAGE_TABLES["STATIC_RESEARCH"]:
            _unit(
                units,
                stage="STATIC_RESEARCH",
                target_session=day,
                business_table=table,
                status=status,
                error_code=code,
                error_message=message,
            )
    for day in d0_sessions:
        status = "NOT_COMPUTED" if day.isoformat() in d0_insufficient else "NOT_STARTED"
        for table in (
            "stock.source_d0_launch_day_facts",
            "stock.source_research_enrollments",
        ):
            _unit(
                units,
                stage="D0_D1",
                target_session=day,
                business_table=table,
                status=status,
                error_code="D0_OUTPUT_HISTORY_INSUFFICIENT"
                if status == "NOT_COMPUTED"
                else None,
                error_message="输出目标日或其前一官方会话不在本任务Raw范围内。"
                if status == "NOT_COMPUTED"
                else None,
            )
    for day in focus_sessions:
        formal_status = (
            "NOT_COMPUTED" if day.isoformat() in focus_insufficient else "NOT_STARTED"
        )
        rules_status = (
            "NOT_COMPUTED"
            if day.isoformat() in focus_insufficient
            or day.isoformat() in d1_insufficient
            else "NOT_STARTED"
        )
        t0_status = (
            "NOT_COMPUTED"
            if day.isoformat() in focus_insufficient
            or (
                sector_pair.get("status") != "AVAILABLE"
                and "TDX_SECTOR_MEMBERS" not in selected_source_modules
            )
            else "NOT_STARTED"
        )
        _unit(
            units,
            stage="FOCUS_FORMAL",
            target_session=day,
            business_table="stock.source_d0_formal_admission_day_facts",
            status=formal_status,
            error_code="FORMAL_ADMISSION_INPUT_INSUFFICIENT"
            if formal_status == "NOT_COMPUTED"
            else None,
            error_message="D0或Core/Profile前置事实未闭合，正式Focus准入保留未计算。"
            if formal_status == "NOT_COMPUTED"
            else None,
        )
        _unit(
            units,
            stage="FOCUS_RESEARCH_CONTEXT",
            target_session=day,
            business_table="stock.source_rule_evaluations",
            status=rules_status,
            error_code=(
                "FROZEN_RULE_INPUTS_UNAVAILABLE"
                if rules_status == "NOT_COMPUTED"
                else None
            ),
            error_message=(
                "冻结规则所需的D0/Seed/Profile或D1 QFQ输入不可用；不补造规则值。"
                if rules_status == "NOT_COMPUTED"
                else None
            ),
        )
        _unit(
            units,
            stage="FOCUS_RESEARCH_CONTEXT",
            target_session=day,
            business_table="stock.source_t0_early_observation_facts",
            status=t0_status,
            error_code=(
                "T0_EARLY_INPUTS_UNAVAILABLE" if t0_status == "NOT_COMPUTED" else None
            ),
            error_message=(
                "T0观察所需的D0/Profile输入或行业/GN快照对不可用；保留未计算。"
                if t0_status == "NOT_COMPUTED"
                else None
            ),
        )
    for day in d1_sessions:
        status = "NOT_COMPUTED" if day.isoformat() in d1_insufficient else "NOT_STARTED"
        for table in (
            "stock.source_d1_structure_day_facts",
            "stock.source_d1_material_anchor_day_facts",
        ):
            _unit(
                units,
                stage="D0_D1",
                target_session=day,
                business_table=table,
                status=status,
                error_code="D1_HISTORY_WINDOW_UNAVAILABLE"
                if status == "NOT_COMPUTED"
                else None,
                error_message="现行D1算法窗口不在本任务Raw范围内或窗口配置不唯一。"
                if status == "NOT_COMPUTED"
                else None,
            )
    if d0_count == 0 and request["legacy_request"]:
        for stage, table in (
            ("STATIC_RESEARCH", "stock.source_d0_scenario_day_facts"),
            ("STATIC_RESEARCH", "stock.source_pool_seed_day_facts"),
            ("D0_D1", "stock.source_d0_launch_day_facts"),
            ("D0_D1", "stock.source_research_enrollments"),
            ("FOCUS_RESEARCH_CONTEXT", "stock.source_rule_evaluations"),
        ):
            _unit(
                units,
                stage=stage,
                target_session=target,
                business_table=table,
                status="SKIPPED_BY_USER",
                error_code="SKIPPED_BY_USER",
                error_message="用户关闭D0输出。",
            )
        _unit(
            units,
            stage="FOCUS_FORMAL",
            target_session=target,
            business_table="stock.source_d0_formal_admission_day_facts",
            status="SKIPPED_BY_USER",
            error_code="SKIPPED_BY_USER",
            error_message="用户关闭D0输出，正式Focus准入随之跳过。",
        )
        _unit(
            units,
            stage="FOCUS_RESEARCH_CONTEXT",
            target_session=target,
            business_table="stock.source_t0_early_observation_facts",
            status="SKIPPED_BY_USER",
            error_code="SKIPPED_BY_USER",
            error_message="用户关闭D0输出，T0早期观察随之跳过。",
        )
    if d1_count == 0 and request["legacy_request"]:
        for table in (
            "stock.source_d1_structure_day_facts",
            "stock.source_d1_material_anchor_day_facts",
        ):
            _unit(
                units,
                stage="D0_D1",
                target_session=target,
                business_table=table,
                status="SKIPPED_BY_USER",
                error_code="SKIPPED_BY_USER",
                error_message="用户关闭D1输出。",
            )

    from stock_a.application.data_jobs_exdiv import (
        mark_completed_history_units_no_change,
    )

    # 仅以本次实际缺失且将由 BAOSTOCK_PRICES 新采集的价格会话作为价格变动下界；
    # 已完整落库的历史价格会话不得阻断已完成历史业务单元的 NO_CHANGE 复用（B01）。
    actual_fillable_price_sessions = (
        fillable_price_sessions & set(missing_raw) if source_will_fill_prices else set()
    )
    mark_completed_history_units_no_change(
        units,
        operation=operation,
        source_will_fill_prices=bool(actual_fillable_price_sessions),
        fillable_price_sessions=actual_fillable_price_sessions,
        replace_known_incomplete_observation_successors=bool(
            request.get("replace_known_incomplete_observation_successors")
        ),
        module_completed_fn=_module_completed_for_session,
        auto_daily_scope=(
            auto_daily_scope
            if use_auto_daily and isinstance(auto_daily_scope, Mapping)
            else None
        ),
    )

    if operation in _CLEANUP_OPERATIONS:
        for unit in units:
            unit["status"] = "NOT_STARTED"
            unit["error_code"] = None
            unit["error_message"] = None

    blockers: list[str] = []
    source_io_required = bool(selected_source_modules & _ALL_SOURCE_MODULES)
    price_reader_required = (
        bool(raw_window) or "BAOSTOCK_PRICES" in selected_source_modules
    ) and not reset_preflight_required
    if not execution_authorized and source_io_required:
        blockers.append("DATA_EXECUTION_NOT_AUTHORIZED")
    if d1_sessions and current_d1_window is None:
        blockers.append(
            "D1_HISTORY_WINDOW_AMBIGUOUS"
            if d1_window_ambiguous
            else "D1_HISTORY_WINDOW_NOT_ESTABLISHED"
        )
    if any(item["status"] == "NOT_COMPUTED" for item in units):
        blockers.append("HISTORY_INSUFFICIENT_FOR_SOME_OUTPUT_DATES")
    if price_reader_required and price_reader_status != "AVAILABLE":
        blockers.append("SOURCE_CAPTURE_READER_NOT_CONNECTED")

    executable = (execution_authorized or not source_io_required) and (
        not price_reader_required or price_reader_status == "AVAILABLE"
    )
    if not executable:
        status = (
            "WAITING_FOR_SOURCE_READER"
            if price_reader_required and price_reader_status != "AVAILABLE"
            else "BLOCKED_NOT_AUTHORIZED"
        )
    elif any(item["status"] == "NOT_COMPUTED" for item in units):
        status = "READY_WITH_INCOMPLETE_UNITS"
    elif missing_raw:
        status = "READY_SOURCE_CHECK_REQUIRED"
    else:
        status = "READY"

    return {
        "mode": mode,
        "status": status,
        "executable": executable,
        "blocked_reasons": blockers,
        "target_session": target.isoformat(),
        "research_cutoff": cutoff.isoformat(),
        "history_session_count": raw_request_count,
        "business_output_session_count": request.get("business_output_session_count"),
        "simplified_init": bool(request.get("simplified_init")),
        "reuse_raw_recompute": bool(request.get("reuse_raw_recompute")),
        "include_downstream": bool(request.get("include_downstream")),
        "requested_modules": list(request.get("requested_modules") or ()),
        "auto_included_downstream_modules": list(
            request.get("auto_included_downstream_modules") or ()
        ),
        "planned_unit_count": len(units),
        "planned_stage_summary": _summarize_planned_stages(units),
        "simplified_daily": bool(request.get("simplified_daily")),
        "daily_scope_summary": (
            dict(auto_daily_scope) if isinstance(auto_daily_scope, Mapping) else None
        ),
        "profile_history_session_count": profile_history,
        "d0_output_session_count": d0_count,
        "d1_output_session_count": d1_count,
        "d1_calculation_session_count": current_d1_window,
        "calendar_id": calendar_id,
        "calendar_revision": calendar_revision,
        "raw_history_sessions": [day.isoformat() for day in raw_window],
        "baostock_price_output_sessions": [
            day.isoformat() for day in baostock_output_sessions
        ],
        "price_coordinates": list(price_coordinates),
        "price_capture_inputs": price_capture_inputs,
        "price_capture_reader_status": (
            "RESET_PREFLIGHT_REQUIRED"
            if reset_preflight_required
            else price_reader_status
        ),
        "missing_price_inputs": missing_price_inputs,
        "raw_history_session_count_available": len(raw_window),
        "raw_history_sessions_in_pg": len(raw_window) - len(missing_raw),
        "missing_raw_sessions": missing_raw,
        "source_capture_preview": {
            "status": (
                "RESET_PREFLIGHT_REQUIRED"
                if reset_preflight_required
                else price_reader_status
            ),
            "versions": price_capture_inputs,
            "window_status": price_capture_window_status,
            "source_capture_id": (
                next(iter(selected_window_capture_ids))
                if len(selected_window_capture_ids) == 1
                else None
            ),
            "identity_fields": ["source_capture_id", "price_coordinate"],
        },
        "d0_output_sessions": [day.isoformat() for day in d0_sessions],
        "d1_output_sessions": [day.isoformat() for day in d1_sessions],
        "profile_output_sessions": [day.isoformat() for day in profile_dates],
        "profile_history_session_counts_by_session": {
            day.isoformat(): len(
                profile_inputs.get(day, ()) or d0_profile_inputs.get(day, ())
            )
            for day in sorted(set(profile_dates) | set(d0_sessions))
        },
        "d0_profile_history_session_counts_by_session": {
            day.isoformat(): len(d0_profile_inputs.get(day, ())) for day in d0_sessions
        },
        "d1_history_session_counts_by_session": {
            day.isoformat(): len(d1_inputs.get(day, ())) for day in d1_sessions
        },
        "market_participation_sessions": [
            day.isoformat() for day in participation_sessions
        ],
        "market_breadth_sessions": [day.isoformat() for day in market_sessions],
        "sector_pulse_sessions": [
            day.isoformat() for day in module_output_sessions.get("SECTOR_PULSE", ())
        ],
        "sector_transition_pairs": sector_transition_pairs,
        "sector_transition_sessions": sorted(sector_transition_pairs),
        "sector_transition_insufficient_sessions": sorted(
            sector_transition_insufficient
        ),
        "sector_followup_sessions": [
            day.isoformat() for day in module_output_sessions.get("SECTOR_FOLLOWUP", ())
        ],
        "sector_followup_due_targets": {
            t0: {
                str(horizon): endpoint.isoformat() for horizon, endpoint in due.items()
            }
            for t0, due in sector_followup_due.items()
        },
        "sector_pulse_insufficient_sessions": sorted(sector_pulse_insufficient),
        "sector_followup_insufficient_sessions": sorted(sector_followup_insufficient),
        "ordered_sessions": [day.isoformat() for day in eligible],
        "allow_revision": operation in {"RECOMPUTE", "CLEAR_AND_REGENERATE"},
        "module_output_sessions": {
            **{
                module: [day.isoformat() for day in sessions]
                for module, sessions in module_output_sessions.items()
            },
            **(
                {
                    "BAOSTOCK_PRICES": [
                        day.isoformat() for day in baostock_output_sessions
                    ]
                }
                if "BAOSTOCK_PRICES" in selected_source_modules
                else {}
            ),
            **(
                {
                    "BAOSTOCK_UNIVERSE": [
                        day.isoformat() for day in universe_output_sessions
                    ]
                }
                if "BAOSTOCK_UNIVERSE" in selected_source_modules
                else {}
            ),
            **(
                {
                    "BAOSTOCK_MARKET_INDICES": [
                        day.isoformat() for day in index_output_sessions
                    ]
                }
                if "BAOSTOCK_MARKET_INDICES" in selected_source_modules
                else {}
            ),
            **(
                {
                    "TDX_SECTOR_MEMBERS": (
                        [target.isoformat()]
                        if not use_auto_daily
                        or bool(
                            isinstance(auto_daily_scope, Mapping)
                            and auto_daily_scope.get("tdx_needed", True)
                        )
                        else []
                    )
                }
                if "TDX_SECTOR_MEMBERS" in selected_source_modules
                else {}
            ),
        },
        "market_breadth_insufficient_history_sessions": sorted(market_insufficient),
        "market_participation_insufficient_sessions": sorted(
            market_participation_insufficient
        ),
        "unplanned_producers": [],
        "d0_insufficient_previous_sessions": d0_insufficient,
        "d1_insufficient_history_sessions": d1_insufficient,
        "profile_insufficient_history_sessions": profile_insufficient,
        "source_coverage": {
            "status": "RESET_SOURCE_PREFLIGHT_REQUIRED"
            if reset_preflight_required
            else "PG_PRICE_CAPTURE_REUSE_AVAILABLE"
            if price_capture_inputs and not missing_price_inputs
            else "WAITING_FOR_SOURCE_CAPTURE_READER"
            if price_reader_required and price_reader_status != "AVAILABLE"
            else "NOT_EXECUTED_DATA_FREEZE"
            if source_io_required and not execution_authorized
            else "NOT_CHECKED_NO_NETWORK"
            if source_io_required
            else "PG_PRICE_INPUT_UNAVAILABLE"
            if missing_price_inputs
            else "NO_SOURCE_IO_REQUIRED",
            "verified_external_sessions": None,
            "source_request_performed": False,
            "pg_closed_raw_session_count": raw_coverage.get("stored_session_count", 0),
            "pg_first_session": raw_coverage.get("first_stored_session"),
            "pg_last_session": raw_coverage.get("last_stored_session"),
            "price_coordinate_reader_status": (
                "RESET_PREFLIGHT_REQUIRED"
                if reset_preflight_required
                else price_reader_status
            ),
            "price_capture_version_count": len(price_capture_inputs),
        },
        "stage_units": units,
        "endpoint_capture_ids_by_session": endpoint_capture_ids_by_session,
        "endpoint_capture_ids_by_session_coordinate": (
            endpoint_capture_ids_by_session_coordinate
        ),
        "sector_snapshot_ids_by_session": (
            {
                str(k): {
                    "INDUSTRY": int(v["INDUSTRY"]),
                    "CONCEPT": int(v["CONCEPT"]),
                }
                for k, v in request["sector_snapshot_ids_by_session"].items()
                if isinstance(v, Mapping)
                and type(v.get("INDUSTRY")) is int
                and type(v.get("CONCEPT")) is int
            }
            if request.get("sector_snapshot_ids_by_session")
            else dict(sector_pair.get("snapshot_ids_by_session") or {})
        ),
        "database_write_attempted": False,
        "source_io_attempted": False,
    }


def _blocked_plan(
    mode: str,
    cutoff: date,
    raw_coverage: Mapping[str, Any],
    status: str,
    reasons: list[str],
    **extra: Any,
) -> dict[str, Any]:
    price_versions, price_reader_status = _price_coordinate_versions(
        raw_coverage, cutoff=cutoff
    )
    price_capture_inputs = [
        {
            "session_date": session_text,
            "source_capture_id": version["source_capture_id"],
            "price_coordinate": coordinate,
        }
        for session_text, versions in sorted(price_versions.items())
        for coordinate, version in sorted(versions.items())
    ]
    return {
        "mode": mode,
        "status": status,
        "executable": False,
        "blocked_reasons": reasons,
        "research_cutoff": cutoff.isoformat(),
        "source_coverage": {
            "status": "WAITING_FOR_SOURCE_CAPTURE_READER"
            if price_reader_status != "AVAILABLE"
            else "NOT_CHECKED_NO_NETWORK",
            "verified_external_sessions": None,
            "source_request_performed": False,
            "pg_closed_raw_session_count": raw_coverage.get("stored_session_count", 0),
            "pg_first_session": raw_coverage.get("first_stored_session"),
            "pg_last_session": raw_coverage.get("last_stored_session"),
            "price_coordinate_reader_status": price_reader_status,
            "price_capture_version_count": len(price_capture_inputs),
        },
        "price_coordinates": ["RAW_UNADJUSTED", "FORWARD_ADJUSTED"],
        "price_capture_inputs": price_capture_inputs,
        "source_capture_preview": {
            "status": price_reader_status,
            "versions": price_capture_inputs,
            "identity_fields": ["source_capture_id", "price_coordinate"],
        },
        "stage_units": [],
        "planned_unit_count": 0,
        "database_write_attempted": False,
        "source_io_attempted": False,
        **extra,
    }


def _canonical_observation_rule_ids(plan: Mapping[str, Any]) -> list[str] | None:
    if "OBSERVATION_SEGMENTS" not in plan.get("selected_modules", ()):
        return None
    from stock_a.storage.postgres.research_facts import RULES

    raw = plan.get("observation_rule_ids")
    if raw is None:
        return sorted(RULES)
    normalized = sorted({str(item) for item in raw})
    if set(normalized) == set(RULES):
        return sorted(RULES)
    return normalized


def _canonical_formal_cohort_rule_ids(plan: Mapping[str, Any]) -> list[str] | None:
    if "FORMAL_COHORT" not in plan.get("selected_modules", ()):
        return None
    from stock_a.storage.postgres.formal_cohort import ALL_FORMAL_COHORT_RULES

    raw = plan.get("formal_cohort_rule_ids")
    return sorted(ALL_FORMAL_COHORT_RULES) if raw is None else sorted(set(raw))


def _job_request_key(plan: Mapping[str, Any]) -> str:
    raw_snapshots = plan.get("sector_snapshot_ids_by_session")
    canonical_snapshots = (
        {
            str(sess): {str(k): v for k, v in sorted(val.items())}
            if isinstance(val, Mapping)
            else val
            for sess, val in sorted(raw_snapshots.items())
        }
        if isinstance(raw_snapshots, Mapping)
        else None
    )
    raw_mod_sessions = plan.get("module_output_sessions")
    canonical_mod_sessions = (
        {
            str(mod): sorted(
                d.isoformat() if isinstance(d, date) else str(d) for d in (days or ())
            )
            for mod, days in sorted(raw_mod_sessions.items())
        }
        if isinstance(raw_mod_sessions, Mapping)
        else None
    )
    canonical_stage_unit_keys = sorted(
        {
            (
                str(unit.get("stage_code") or ""),
                (
                    unit["target_session"].isoformat()
                    if isinstance(unit.get("target_session"), date)
                    else str(unit.get("target_session") or "")
                ),
                str(unit.get("business_table") or ""),
            )
            for unit in plan.get("stage_units", ())
            if isinstance(unit, Mapping)
        }
    )
    identity = {
        "mode": plan["mode"],
        "target_session": plan["target_session"],
        "history_session_count": plan["history_session_count"],
        "profile_history_session_count": plan.get("profile_history_session_count"),
        "d1_calculation_session_count": plan.get("d1_calculation_session_count"),
        "d0_output_session_count": plan["d0_output_session_count"],
        "d1_output_session_count": plan["d1_output_session_count"],
        "calendar_id": plan["calendar_id"],
        "calendar_revision": plan["calendar_revision"],
        "research_cutoff": plan["research_cutoff"],
        "selected_modules": plan.get("selected_modules", []),
        "module_output_session_counts": plan.get("module_output_session_counts", {}),
        "baostock_price_output_sessions": sorted(
            d.isoformat() if isinstance(d, date) else str(d)
            for d in (plan.get("baostock_price_output_sessions") or ())
        ),
        "module_output_sessions": canonical_mod_sessions,
        "stage_unit_keys": canonical_stage_unit_keys,
        "observation_rule_ids": _canonical_observation_rule_ids(plan),
        "formal_cohort_rule_ids": _canonical_formal_cohort_rule_ids(plan),
        "replace_known_incomplete_observation_successors": bool(
            plan.get("replace_known_incomplete_observation_successors", False)
        ),
        "operation": plan.get("operation", "FILL_MISSING"),
        "initialization_mode": plan.get("initialization_mode", "REUSE_RAW"),
        "daily_mode": plan.get("daily_mode", "CUSTOM"),
        "reset_preview_fingerprint": plan.get("reset_preview_fingerprint"),
        "sector_snapshot_ids": plan.get("sector_snapshot_ids"),
        "sector_snapshot_ids_by_session": canonical_snapshots,
        "cleanup_preview_key": plan.get("cleanup_preview", {}).get("preview_key"),
    }
    canonical = json.dumps(
        identity, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
