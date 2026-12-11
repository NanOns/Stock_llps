"""Raw/QFQ 价格变化与除权换基下游派生精准失效（TASK_EXDIV_R2 E03/E04/E08）。

从 storage/postgres/data_jobs.py 按真实职责拆出，保持原入口薄委托与 100% 签名兼容：
1. 仅当调用方提供已实证纯比例分类（pure_proportional_ex_div_events_by_symbol）且无
   non_proportional_symbols、无 raw_changed_sessions 时才启用收敛模式 ex_dividend_targeted；
2. 支持每股独立除权边界及同股多事件分段，跨界 Formal/Forward/共享基准/M5 对照组全部按
   (source_symbol, event_session) 精确构造跨界 (t0_session, horizon) 并批量集合删除；
3. 共享基准清理严格使用 DDL 证实的 (t0_session, benchmark_kind, benchmark_ref_id, horizon)
   与 (t0_session, target_key, horizon, benchmark_kind)，不连带无关基准、不删冻结成员；
4. 所有受影响表统一基于 RETURNING 实际删行日期标记 recompute_sessions_by_table，补齐
   stock.source_d1_anchor_day_observations 统计，并对跨界删行级联失效下游 COHORT/FEP 统计。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
import hashlib
import json
from typing import Any
from uuid import UUID


def compute_large_invalidation_fingerprint(
    *,
    cutoff: date,
    affected_sessions: Sequence[date] | set[date],
    affected_tables: Sequence[str] | set[str],
    changed_symbols: Sequence[str] | set[str] = (),
    deleted_days_by_table: Mapping[str, Sequence[date] | set[date]] | None = None,
    affected_modules: Sequence[str] | set[str] = (),
) -> str:
    """生成大范围历史物理清空确认指纹，绑定截止日、拟删历史日、受影响表/模块、逐表实际删除日期与变更证券集合。"""
    payload: dict[str, Any] = {
        "cutoff": cutoff.isoformat(),
        "sessions": sorted(
            {d.isoformat() for d in affected_sessions if type(d) is date}
        ),
        "tables": sorted({str(t).strip() for t in affected_tables if str(t).strip()}),
        "symbols": sorted(
            {str(s).strip().upper() for s in changed_symbols if str(s).strip()}
        ),
    }
    if deleted_days_by_table:
        payload["table_sessions"] = {
            str(tbl).strip(): sorted({d.isoformat() for d in days if type(d) is date})
            for tbl, days in sorted(deleted_days_by_table.items())
            if str(tbl).strip() and any(type(d) is date for d in days)
        }
    if affected_modules:
        payload["modules"] = sorted(
            {str(m).strip().upper() for m in affected_modules if str(m).strip()}
        )
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"invfp:{digest}"


_SOURCE_DELETION_ANCHOR_SQL = """(
    (stage_code = 'SOURCE_BAOSTOCK_PRICES'
     AND business_table = 'stock.source_raw_daily')
    OR (stage_code = 'SOURCE_BAOSTOCK_UNIVERSE'
        AND business_table IN (
            'stock.source_baostock_stock_basic',
            'stock.source_baostock_session_directory'
        ))
    OR (stage_code = 'SOURCE_BAOSTOCK_MARKET_INDICES'
        AND business_table = 'stock.source_market_index_daily')
)"""

# 仅在合法计划无任何来源锚点的纯业务/派生任务中回退复用（均不使用 followup_target_sessions 正常语义）。
_BUSINESS_ONLY_FALLBACK_ANCHOR_SQL = """(
    stage_code IN (
        'PRICE_LIMITS',
        'LIMIT_UP_LADDER',
        'FORMAL_BENCHMARK_M5',
        'LIMIT_RESEARCH_EVENTS'
    )
    OR LEFT(stage_code, 14) = 'FORMAL_COHORT:'
)"""

_ANCHORED_SOURCE_MODULES = frozenset(
    {
        "BAOSTOCK_PRICES",
        "BAOSTOCK_UNIVERSE",
        "BAOSTOCK_MARKET_INDICES",
    }
)
_CLEANUP_OPERATIONS = frozenset({"CLEAR_ONLY", "CLEAR_AND_REGENERATE"})


_OPEN_PROGRESS_STATUSES = frozenset(
    {"NOT_STARTED", "RUNNING", "FAILED", "INTERRUPTED", "INCOMPLETE"}
)
_UNCLOSED_JOB_HEAD_STATUSES = frozenset(
    {"FAILED", "INTERRUPTED", "INCOMPLETE", "BLOCKED"}
)
_BUSINESS_ONLY_FALLBACK_STAGES = frozenset(
    {
        "PRICE_LIMITS",
        "LIMIT_UP_LADDER",
        "FORMAL_BENCHMARK_M5",
        "LIMIT_RESEARCH_EVENTS",
    }
)
_NON_LEDGER_PROGRESS_STAGE_PREFIXES = ("LIMIT_RESEARCH_",)


def _is_source_deletion_anchor_row(stage_code: str, business_table: str) -> bool:
    """与 _SOURCE_DELETION_ANCHOR_SQL 保持逐项一致的 Python 谓词。"""
    if (
        stage_code == "SOURCE_BAOSTOCK_PRICES"
        and business_table == "stock.source_raw_daily"
    ):
        return True
    if stage_code == "SOURCE_BAOSTOCK_UNIVERSE" and business_table in {
        "stock.source_baostock_stock_basic",
        "stock.source_baostock_session_directory",
    }:
        return True
    if (
        stage_code == "SOURCE_BAOSTOCK_MARKET_INDICES"
        and business_table == "stock.source_market_index_daily"
    ):
        return True
    return False


def _is_business_only_fallback_anchor_row(stage_code: str) -> bool:
    """与 _BUSINESS_ONLY_FALLBACK_ANCHOR_SQL 保持逐项一致的 Python 谓词。"""
    return stage_code in _BUSINESS_ONLY_FALLBACK_STAGES or stage_code.startswith(
        "FORMAL_COHORT:"
    )


def _source_domains_for_progress_row(
    stage_code: str, business_table: str
) -> tuple[str, ...]:
    if stage_code == "SOURCE_BAOSTOCK_PRICES":
        return ("BAOSTOCK_RAW", "BAOSTOCK_QFQ")
    if stage_code == "SOURCE_BAOSTOCK_UNIVERSE":
        if business_table == "stock.source_baostock_stock_basic":
            return ("BAOSTOCK_STOCK_BASIC",)
        if business_table == "stock.source_baostock_session_directory":
            return ("BAOSTOCK_UNIVERSE",)
        return ("BAOSTOCK_UNIVERSE", "BAOSTOCK_STOCK_BASIC")
    if stage_code == "SOURCE_BAOSTOCK_MARKET_INDICES":
        return ("BAOSTOCK_MARKET_INDICES",)
    if stage_code == "SOURCE_SECTOR_MEMBERS":
        return ("TDX_SECTOR_MEMBERS",)
    return ()


_COHORT_STATS_REQUIRED_SCOPES = (
    "LAUNCH_CONFIRM",
    "RECOVERY_TURN",
    "s1",
    "s2",
    "seed",
)


def _is_legitimate_not_due_at_cutoff(
    *,
    module_code: str,
    scope_key: str,
    target_session: date,
    cutoff: date,
    official_sessions: Sequence[date] | None,
    invalidated_reason: str | None,
) -> bool:
    """I02：复用 completeness_ledger 权威适用期限与 compute_verified_due_cutoff_for_horizons 核验合法 NOT_DUE。

    1. 仅限 completeness_ledger.DUE_CUTOFF_APPLICABLE_HORIZONS 中的到期水位模块，且 invalidated_reason 必须为空；
    2. 结合各模块真实 scope_key（FORWARD_PATH 的 DEFAULT / H:{h}、FEP_BASELINE 的 5 段 T0 / EQUAL_DATE 键等）
       解析真实适用期限与最早到期基准日（EQUAL_DATE 区间以区间起始日判断，避免起日已到期却误放行 NOT_DUE）；
    3. 直接调用 completeness_ledger.compute_verified_due_cutoff_for_horizons 核验，官方日历不可用或日期不在官方日历时保守返回 False。
    """
    from . import completeness_ledger

    norm_mod = str(module_code or "").strip().upper()
    norm_scope = str(scope_key or "").strip()
    base_horizons = completeness_ledger.DUE_CUTOFF_APPLICABLE_HORIZONS.get(norm_mod)
    if not base_horizons:
        return False
    if str(invalidated_reason or "").strip():
        return False
    horizons: tuple[int, ...] = base_horizons
    base_day = target_session
    if norm_mod == "FORWARD_PATH":
        if norm_scope.startswith("H:"):
            try:
                parsed_h = int(norm_scope.removeprefix("H:").strip())
            except ValueError:
                return False
            if parsed_h not in base_horizons:
                return False
            horizons = (parsed_h,)
        elif norm_scope != "DEFAULT":
            return False
    elif norm_mod == "FEP_BASELINE":
        parts = norm_scope.split(":")
        if len(parts) < 5:
            return False
        kind, span_part = parts[0], parts[1]
        try:
            parsed_h = int(parts[4])
        except ValueError:
            return False
        if parsed_h not in base_horizons:
            return False
        horizons = (parsed_h,)
        if kind == "T0":
            try:
                t0_d = date.fromisoformat(span_part)
            except ValueError:
                return False
            if t0_d != target_session:
                return False
            base_day = t0_d
        elif kind == "EQUAL_DATE" and ".." in span_part:
            start_s, end_s = span_part.split("..", 1)
            try:
                start_d = date.fromisoformat(start_s)
                end_d = date.fromisoformat(end_s)
            except ValueError:
                return False
            if start_d > end_d or end_d != target_session:
                return False
            # EQUAL_DATE 区间只要起始 T0 到期即存在已到期样本，绝不能整体视为合法 NOT_DUE
            base_day = start_d
        else:
            return False
    elif norm_scope != "DEFAULT":
        return False

    if base_day > cutoff:
        return True
    if not official_sessions:
        return False
    eligible_cal = sorted({s for s in official_sessions if type(s) is date})
    if not eligible_cal:
        return False
    cutoff_candidates = [s for s in eligible_cal if s <= cutoff]
    if not cutoff_candidates:
        return False
    effective_cutoff = cutoff_candidates[-1]
    if effective_cutoff < base_day:
        return True
    due_cutoff, has_holes, _ = (
        completeness_ledger.compute_verified_due_cutoff_for_horizons(
            t0_session=base_day,
            research_cutoff=effective_cutoff,
            official_sessions=eligible_cal,
            applicable_horizons=horizons,
            completed_horizons=(),
        )
    )
    return due_cutoff is None and not has_holes


def _is_ledger_entry_recovered(
    entry: tuple[str, str | None] | None,
    *,
    module_code: str,
    scope_key: str,
    target_session: date,
    cutoff: date,
    official_sessions: Sequence[date] | None,
) -> bool:
    """核验单条模块台账记录在当前 cutoff 下是否已真实恢复（COMPLETE 或合法 NOT_DUE）。"""
    if entry is None:
        return False
    status, invalidated_reason = entry
    if status == "COMPLETE":
        return not str(invalidated_reason or "").strip()
    if status == "NOT_DUE":
        return _is_legitimate_not_due_at_cutoff(
            module_code=module_code,
            scope_key=scope_key,
            target_session=target_session,
            cutoff=cutoff,
            official_sessions=official_sessions,
            invalidated_reason=invalidated_reason,
        )
    return False


def _collect_prior_unclosed_daily_deleted_sessions_in_cursor(
    cursor: Any,
    *,
    current_job_id: UUID,
    cutoff: date,
) -> tuple[set[date], bool]:
    """S02/F03/H03：跨自然日/交易日截止（research_cutoff）连续累计仍未闭合恢复的历史已提交物理清理日。

    约束：
    1. 逐旧任务选择唯一有效锚点：有来源锚只用来源锚，绝不混用业务 fallback 行；仅确属合法无来源的
       纯业务-only 任务才使用 fallback 锚点；来源捕获头字段绝不作为锚点证据；
    2. 不只按任务头状态筛选：头 COMPLETED 但存在真实开放/重开进度行或有效锚点含未恢复删除日的旧任务均纳入核查；
       同时真实已闭合的独立历史任务直接排除，不永久累计无关旧任务；
    3. 严禁通过整任务来源域或整任务全部选中模块扩大单个历史删除日的恢复要求：
       按该日真实失效/受影响进度表、日期、模块、规则键（含全库 UPSTREAM_SOURCE_CHANGED 进度证据）
       以及两张完成度台账的实际状态核验；
    4. 区分当前 cutoff 下的合法 NOT_DUE 与已到期实际未完成，保证真正已恢复日期不继续占用 15 日额度，
       同时绝不提前释放真正未恢复日期；
    5. 仅当相关未闭合/涉删旧任务的有效完成锚点缺失证据（NULL）或应有来源锚缺失时标 reliable=False，
       禁止用全历史任意 STALE 行攀扯无关任务。
    """
    from . import completeness_ledger
    from .formal_cohort import ALL_FORMAL_COHORT_RULES

    cursor.execute(
        """SELECT mode, created_at
           FROM stock.data_jobs
           WHERE job_id = %s""",
        (current_job_id,),
    )
    cur_job_meta = cursor.fetchone()
    if cur_job_meta is None or str(cur_job_meta[0] or "") != "MANUAL_DAILY":
        return set(), True
    cur_created_at = cur_job_meta[1]

    cursor.execute(
        f"""SELECT j.job_id,
                   j.research_cutoff,
                   j.status,
                   j.mode,
                   j.initialization_mode,
                   j.daily_mode,
                   j.operation,
                   j.selected_modules,
                   j.planned_units
            FROM stock.data_jobs j
            WHERE j.mode = 'MANUAL_DAILY'
              AND j.job_id <> %s
              AND j.created_at <= %s
              AND (
                  j.status IN ('FAILED', 'INTERRUPTED', 'INCOMPLETE', 'BLOCKED')
                  OR EXISTS (
                      SELECT 1
                      FROM stock.data_job_progress op
                      WHERE op.job_id = j.job_id
                        AND op.status IN (
                            'NOT_STARTED', 'RUNNING', 'FAILED', 'INTERRUPTED', 'INCOMPLETE'
                        )
                  )
                  OR EXISTS (
                      SELECT 1
                      FROM stock.data_job_progress dp
                      WHERE dp.job_id = j.job_id
                        AND dp.followup_target_sessions IS NOT NULL
                        AND cardinality(dp.followup_target_sessions) > 0
                        AND ({_SOURCE_DELETION_ANCHOR_SQL} OR {_BUSINESS_ONLY_FALLBACK_ANCHOR_SQL})
                  )
              )""",
        (current_job_id, cur_created_at),
    )
    prior_jobs = cursor.fetchall()
    if not prior_jobs:
        return set(), True

    prior_job_ids = [row[0] for row in prior_jobs]
    cursor.execute(
        """SELECT job_id, stage_code, target_session, business_table, status,
                  followup_target_sessions, updated_at
           FROM stock.data_job_progress
           WHERE job_id = ANY(%s::uuid[])""",
        (prior_job_ids,),
    )
    rows_by_job: dict[Any, list[tuple[str, Any, str, str, Any, Any]]] = {}
    for (
        jid,
        st_code,
        tgt_sess,
        b_tbl,
        p_status,
        p_days,
        p_updated_at,
    ) in cursor.fetchall():
        rows_by_job.setdefault(jid, []).append(
            (
                str(st_code or ""),
                tgt_sess,
                str(b_tbl or ""),
                str(p_status or ""),
                p_days,
                p_updated_at,
            )
        )

    derived_modules = set(completeness_ledger.DERIVED_MODULE_REQUIRED_TABLES.keys())
    table_to_derived_module: dict[str, str] = {}
    for (
        mod_code,
        req_tables,
    ) in completeness_ledger.DERIVED_MODULE_REQUIRED_TABLES.items():
        for tbl_name in req_tables:
            table_to_derived_module.setdefault(tbl_name, mod_code)

    def _accumulate_derived_requirement(
        *,
        st_code: str,
        tgt_sess: date,
        b_tbl: str,
        exact_map: dict[date, set[tuple[str, str]]],
        prefix_map: dict[date, set[tuple[str, str]]],
        strict_all_map: dict[date, set[str]],
    ) -> None:
        if st_code.startswith("FORMAL_COHORT:"):
            rule_id = st_code.removeprefix("FORMAL_COHORT:").strip()
            if rule_id:
                exact_map.setdefault(tgt_sess, set()).add(("FORMAL_COHORT", rule_id))
            else:
                for req_rule in ALL_FORMAL_COHORT_RULES:
                    exact_map.setdefault(tgt_sess, set()).add(
                        ("FORMAL_COHORT", req_rule)
                    )
                strict_all_map.setdefault(tgt_sess, set()).add("FORMAL_COHORT")
            return
        mod_code = (
            st_code
            if st_code in derived_modules
            else table_to_derived_module.get(b_tbl)
        )
        if mod_code is None:
            return
        if mod_code == "MARKET_BREADTH":
            if b_tbl == "stock.r03_formal_market_breadth_facts":
                exact_map.setdefault(tgt_sess, set()).add(
                    ("MARKET_BREADTH", "FORMAL_R03")
                )
            else:
                exact_map.setdefault(tgt_sess, set()).add(("MARKET_BREADTH", "SOURCE"))
        elif mod_code == "FOCUS_RESEARCH_CONTEXT":
            if b_tbl == "stock.source_t0_early_observation_facts":
                exact_map.setdefault(tgt_sess, set()).add(
                    ("FOCUS_RESEARCH_CONTEXT", "EARLY")
                )
            else:
                prefix_map.setdefault(tgt_sess, set()).add(
                    ("FOCUS_RESEARCH_CONTEXT", "RULE:")
                )
        elif mod_code == "COHORT_STATS":
            for req_rule in _COHORT_STATS_REQUIRED_SCOPES:
                exact_map.setdefault(tgt_sess, set()).add(("COHORT_STATS", req_rule))
            strict_all_map.setdefault(tgt_sess, set()).add("COHORT_STATS")
        elif mod_code == "FORWARD_PATH":
            exact_map.setdefault(tgt_sess, set()).add(("FORWARD_PATH", "DEFAULT"))
            strict_all_map.setdefault(tgt_sess, set()).add("FORWARD_PATH")
        elif mod_code == "FORMAL_COHORT":
            for req_rule in ALL_FORMAL_COHORT_RULES:
                exact_map.setdefault(tgt_sess, set()).add(("FORMAL_COHORT", req_rule))
            strict_all_map.setdefault(tgt_sess, set()).add("FORMAL_COHORT")
        elif mod_code == "FEP_BASELINE":
            strict_all_map.setdefault(tgt_sess, set()).add("FEP_BASELINE")
        else:
            exact_map.setdefault(tgt_sess, set()).add((mod_code, "DEFAULT"))

    # 每个 (旧任务, 历史删除日) 的真实恢复需求集合：
    # (d, req_sources, anchor_source_domains, req_exact, req_prefix, req_strict_all, non_ledger_tables_ts)
    recovery_checks: list[
        tuple[
            date,
            set[str],
            set[str],
            set[tuple[str, str]],
            set[tuple[str, str]],
            set[str],
            dict[str, Any],
        ]
    ] = []
    all_candidate_days: set[date] = set()
    prior_reliable = True

    for (
        prev_jid,
        prev_cutoff,
        prev_status,
        prev_mode,
        prev_init_mode,
        prev_daily_mode,
        prev_operation,
        prev_selected_modules,
        prev_planned_units,
    ) in prior_jobs:
        job_rows = rows_by_job.get(prev_jid, [])
        actual_progress_count = len(job_rows)
        has_open_progress = any(
            r_status in _OPEN_PROGRESS_STATUSES for _, _, _, r_status, _, _ in job_rows
        )
        job_is_unclosed = (
            str(prev_status or "") in _UNCLOSED_JOB_HEAD_STATUSES or has_open_progress
        )

        source_anchor_rows = [
            row for row in job_rows if _is_source_deletion_anchor_row(row[0], row[2])
        ]
        fallback_anchor_rows = [
            row for row in job_rows if _is_business_only_fallback_anchor_row(row[0])
        ]

        if source_anchor_rows:
            anchor_rows = source_anchor_rows
        else:
            selected_set = {str(m) for m in (prev_selected_modules or ()) if m}
            has_selected_source = bool(selected_set & _ANCHORED_SOURCE_MODULES)
            expected_source_anchor = (
                str(prev_daily_mode or "") == "SOURCE_ONLY"
                or (
                    str(prev_mode or "") == "INITIALIZE"
                    and str(prev_init_mode or "") != "REUSE_RAW"
                    and has_selected_source
                )
                or (
                    str(prev_mode or "") == "MANUAL_DAILY"
                    and str(prev_daily_mode or "") != "FULL_THREE_LAYERS"
                    and str(prev_operation or "") not in _CLEANUP_OPERATIONS
                    and has_selected_source
                )
            )
            if (
                actual_progress_count < int(prev_planned_units or 0)
                or expected_source_anchor
            ):
                if job_is_unclosed:
                    prior_reliable = False
                continue
            anchor_rows = fallback_anchor_rows

        job_deleted_days: set[date] = set()
        anchor_sources_by_day: dict[date, set[str]] = {}
        job_null_completed_anchor = False
        for a_stage, _, a_tbl, a_status, a_days, _ in anchor_rows:
            if a_days is None:
                if a_status in {"COMPLETED", "NO_CHANGE"}:
                    job_null_completed_anchor = True
                continue
            row_src_doms = (
                _source_domains_for_progress_row(a_stage, a_tbl)
                if _is_source_deletion_anchor_row(a_stage, a_tbl)
                else ()
            )
            for d in a_days:
                if type(d) is date and d != cutoff:
                    job_deleted_days.add(d)
                    if row_src_doms:
                        anchor_sources_by_day.setdefault(d, set()).update(row_src_doms)

        if job_null_completed_anchor and (
            job_is_unclosed or bool(job_deleted_days) or prev_cutoff == cutoff
        ):
            prior_reliable = False

        if not job_deleted_days:
            continue

        day_sources: dict[date, set[str]] = {}
        day_exact_mods: dict[date, set[tuple[str, str]]] = {}
        day_prefix_mods: dict[date, set[tuple[str, str]]] = {}
        day_strict_all_mods: dict[date, set[str]] = {}
        day_non_ledger_tables: dict[date, dict[str, Any]] = {}

        for st_code, tgt_sess, b_tbl, r_status, _, r_updated_at in job_rows:
            if type(tgt_sess) is not date or tgt_sess not in job_deleted_days:
                continue
            if r_status in {"SKIPPED_BY_USER", "SKIPPED_NOT_IMPLEMENTED"}:
                continue
            src_doms = _source_domains_for_progress_row(st_code, b_tbl)
            if src_doms:
                day_sources.setdefault(tgt_sess, set()).update(src_doms)
                continue
            if st_code.startswith(_NON_LEDGER_PROGRESS_STAGE_PREFIXES):
                if r_status in _OPEN_PROGRESS_STATUSES or r_status == "NOT_COMPUTED":
                    tbl_map = day_non_ledger_tables.setdefault(tgt_sess, {})
                    prev_ts = tbl_map.get(b_tbl)
                    if prev_ts is None or (
                        r_updated_at is not None and r_updated_at > prev_ts
                    ):
                        tbl_map[b_tbl] = r_updated_at
                continue
            _accumulate_derived_requirement(
                st_code=st_code,
                tgt_sess=tgt_sess,
                b_tbl=b_tbl,
                exact_map=day_exact_mods,
                prefix_map=day_prefix_mods,
                strict_all_map=day_strict_all_mods,
            )

        for d in job_deleted_days:
            all_candidate_days.add(d)
            recovery_checks.append(
                (
                    d,
                    set(day_sources.get(d, ())),
                    set(anchor_sources_by_day.get(d, ())),
                    set(day_exact_mods.get(d, ())),
                    set(day_prefix_mods.get(d, ())),
                    set(day_strict_all_mods.get(d, ())),
                    dict(day_non_ledger_tables.get(d, {})),
                )
            )

    if not all_candidate_days:
        return set(), prior_reliable

    ordered_candidates = sorted(all_candidate_days)

    # H03：读取候选历史日上全库真实因上游变更失效（UPSTREAM_SOURCE_CHANGED）的进度表，
    # 精准识别该日实际失效的表/模块/规则键，不再用旧任务全部 selected_modules 扩大恢复要求。
    cursor.execute(
        """SELECT stage_code, target_session, business_table, status, error_code,
                  updated_at, completed_at
           FROM stock.data_job_progress
           WHERE target_session = ANY(%s::date[])
             AND (
                 (status = 'NOT_COMPUTED' AND error_code = 'UPSTREAM_SOURCE_CHANGED')
                 OR (
                     LEFT(stage_code, 15) = 'LIMIT_RESEARCH_'
                     AND status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE', 'NOT_DUE')
                     AND completed_at IS NOT NULL
                 )
             )""",
        (ordered_candidates,),
    )
    inval_exact_by_day: dict[date, set[tuple[str, str]]] = {}
    inval_prefix_by_day: dict[date, set[tuple[str, str]]] = {}
    inval_strict_all_by_day: dict[date, set[str]] = {}
    inval_non_ledger_ts_by_day: dict[date, dict[str, Any]] = {}
    closed_non_ledger_ts_by_day: dict[date, dict[str, Any]] = {}
    for (
        st_code,
        tgt_sess,
        b_tbl,
        r_status,
        r_err,
        r_updated_at,
        r_completed_at,
    ) in cursor.fetchall():
        if type(tgt_sess) is not date:
            continue
        norm_st = str(st_code or "")
        norm_tbl = str(b_tbl or "")
        if str(r_status or "") == "NOT_COMPUTED" and str(r_err or "") == (
            "UPSTREAM_SOURCE_CHANGED"
        ):
            if norm_st.startswith(_NON_LEDGER_PROGRESS_STAGE_PREFIXES):
                tbl_map = inval_non_ledger_ts_by_day.setdefault(tgt_sess, {})
                prev_ts = tbl_map.get(norm_tbl)
                if prev_ts is None or (
                    r_updated_at is not None and r_updated_at > prev_ts
                ):
                    tbl_map[norm_tbl] = r_updated_at
            else:
                _accumulate_derived_requirement(
                    st_code=norm_st,
                    tgt_sess=tgt_sess,
                    b_tbl=norm_tbl,
                    exact_map=inval_exact_by_day,
                    prefix_map=inval_prefix_by_day,
                    strict_all_map=inval_strict_all_by_day,
                )
        elif norm_st.startswith(_NON_LEDGER_PROGRESS_STAGE_PREFIXES) and (
            r_completed_at is not None
        ):
            tbl_map = closed_non_ledger_ts_by_day.setdefault(tgt_sess, {})
            prev_ts = tbl_map.get(norm_tbl)
            if prev_ts is None or (
                r_completed_at is not None and r_completed_at > prev_ts
            ):
                tbl_map[norm_tbl] = r_completed_at

    cursor.execute(
        """SELECT source_domain, session_date, completeness_status, exdiv_check_status
           FROM stock.source_session_completeness
           WHERE session_date = ANY(%s::date[])""",
        (ordered_candidates,),
    )
    source_ledger: dict[tuple[str, date], tuple[str, str]] = {}
    for dom, sess, st, ex_st in cursor.fetchall():
        if type(sess) is not date:
            continue
        dom_s = str(dom)
        source_ledger[(dom_s, sess)] = (str(st or ""), str(ex_st or ""))

    cursor.execute(
        """SELECT module_code, scope_key, target_session, completeness_status, invalidated_reason
           FROM stock.module_session_completeness
           WHERE target_session = ANY(%s::date[])""",
        (ordered_candidates,),
    )
    module_exact_ledger: dict[tuple[str, str, date], tuple[str, str | None]] = {}
    module_scopes_by_mod_day: dict[
        tuple[str, date], dict[str, tuple[str, str | None]]
    ] = {}
    module_entries_by_day: dict[date, list[tuple[str, str, str, str | None]]] = {}
    has_any_not_due = False
    for mod_code, scope_key, sess, st, inv_reason in cursor.fetchall():
        if type(sess) is not date:
            continue
        norm_mod = str(mod_code or "")
        norm_scope = str(scope_key or "")
        norm_st = str(st or "")
        norm_reason = str(inv_reason) if inv_reason is not None else None
        if norm_st == "NOT_DUE":
            has_any_not_due = True
        entry = (norm_st, norm_reason)
        module_exact_ledger[(norm_mod, norm_scope, sess)] = entry
        module_scopes_by_mod_day.setdefault((norm_mod, sess), {})[norm_scope] = entry
        module_entries_by_day.setdefault(sess, []).append(
            (norm_mod, norm_scope, norm_st, norm_reason)
        )

    # 核查覆盖候选日的跨日/同日 FEP_BASELINE 非 COMPLETE 台账键（区分合法 NOT_DUE 与实际未完成）
    cursor.execute(
        """SELECT scope_key, target_session, completeness_status, invalidated_reason
           FROM stock.module_session_completeness
           WHERE module_code = 'FEP_BASELINE'
             AND target_session >= %s
             AND completeness_status <> 'COMPLETE'""",
        (ordered_candidates[0],),
    )
    raw_fep_non_complete = cursor.fetchall()
    if any(str(row[2] or "") == "NOT_DUE" for row in raw_fep_non_complete):
        has_any_not_due = True

    official_sessions_for_due: tuple[date, ...] | None = None
    if has_any_not_due:
        try:
            from stock_a.application.data_jobs_planning import _load_official_sessions

            cal_anchor = max(cutoff, ordered_candidates[-1])
            _, _, official_sessions_for_due = _load_official_sessions(cal_anchor)
        except Exception:  # noqa: BLE001 - 官方日历不可用时保守不放行 NOT_DUE
            official_sessions_for_due = None

    fep_covering_unclosed_days: set[date] = set()
    fep_upstream_unclosed_days: set[date] = set()
    for raw_scope, t_day, fep_st, fep_reason in raw_fep_non_complete:
        if type(t_day) is not date:
            continue
        scope_text = str(raw_scope or "")
        norm_fep_reason = str(fep_reason) if fep_reason is not None else None
        if _is_ledger_entry_recovered(
            (str(fep_st or ""), norm_fep_reason),
            module_code="FEP_BASELINE",
            scope_key=scope_text,
            target_session=t_day,
            cutoff=cutoff,
            official_sessions=official_sessions_for_due,
        ):
            continue
        is_upstream_fep = str(norm_fep_reason or "").strip() == (
            "UPSTREAM_SOURCE_CHANGED"
        )
        parts = scope_text.split(":")
        if len(parts) >= 2 and parts[0] == "EQUAL_DATE" and ".." in parts[1]:
            start_s, end_s = parts[1].split("..", 1)
            try:
                s_d = date.fromisoformat(start_s)
                e_d = date.fromisoformat(end_s)
            except ValueError:
                continue
            for cand_d in ordered_candidates:
                if s_d <= cand_d <= e_d:
                    fep_covering_unclosed_days.add(cand_d)
                    if is_upstream_fep:
                        fep_upstream_unclosed_days.add(cand_d)
        elif t_day in all_candidate_days:
            fep_covering_unclosed_days.add(t_day)
            if is_upstream_fep:
                fep_upstream_unclosed_days.add(t_day)

    def _source_entry_ok(src_dom: str, src_entry: tuple[str, str] | None) -> bool:
        if src_entry is None:
            return False
        src_st, src_exdiv = src_entry
        return src_st == "COMPLETE" and (
            src_dom != "BAOSTOCK_QFQ" or src_exdiv == "CLEAN"
        )

    still_unclosed_days: set[date] = set()
    for (
        d,
        req_sources,
        day_anchor_sources,
        req_exact,
        req_prefix,
        req_strict_all,
        job_non_ledger_tables,
    ) in recovery_checks:
        if d in still_unclosed_days:
            continue

        # 合并该历史日全库真实 UPSTREAM_SOURCE_CHANGED 失效表/模块/规则键要求
        eff_exact = set(req_exact) | set(inval_exact_by_day.get(d, ()))
        eff_prefix = set(req_prefix) | set(inval_prefix_by_day.get(d, ()))
        eff_strict_all = set(req_strict_all) | set(inval_strict_all_by_day.get(d, ()))
        eff_non_ledger: dict[str, Any] = dict(job_non_ledger_tables)
        for nl_tbl, nl_ts in inval_non_ledger_ts_by_day.get(d, {}).items():
            prev_ts = eff_non_ledger.get(nl_tbl)
            if prev_ts is None or (nl_ts is not None and nl_ts > prev_ts):
                eff_non_ledger[nl_tbl] = nl_ts

        # 1. 非台账涨停专题（LIMIT_RESEARCH_*）核验：若存在未闭合失效表且无更晚有效闭合记录，判定未恢复
        if eff_non_ledger:
            closed_nl_map = closed_non_ledger_ts_by_day.get(d, {})
            non_ledger_unclosed = False
            for nl_tbl, inv_ts in eff_non_ledger.items():
                closed_ts = closed_nl_map.get(nl_tbl)
                if closed_ts is None or (inv_ts is not None and closed_ts <= inv_ts):
                    non_ledger_unclosed = True
                    break
            if non_ledger_unclosed:
                still_unclosed_days.add(d)
                continue

        # 2. 来源域核验（I02）：仅核该日实际涉删来源锚点或明确来源进度行要求的必需来源域，
        #    不因同日其他无关来源域已登记但未完成而锁死恢复；必需来源域缺失或未 COMPLETE/CLEAN 则未恢复。
        effective_req_sources = set(req_sources) | set(day_anchor_sources)
        if effective_req_sources:
            sources_ok = all(
                _source_entry_ok(src_dom, source_ledger.get((src_dom, d)))
                for src_dom in effective_req_sources
            )
            if not sources_ok:
                still_unclosed_days.add(d)
                continue

        # 3. 按真实受影响表/日期/模块/规则键及可核验 UPSTREAM_SOURCE_CHANGED 失效证据限定派生恢复范围（I02）：
        #    - 移除对候选日全部台账行及无关跨期 FEP 的一刀切否决；
        #    - 有证受影响台账行（含 UPSTREAM_SOURCE_CHANGED 未恢复行与覆盖候选日的受影响 FEP）仍须全部恢复；
        #    - 缺失具体派生失效证据时保守核验该日非空台账无未恢复项，绝不空台账提前释放或用任意 COMPLETE 放行。
        day_entries = module_entries_by_day.get(d, [])
        upstream_stale_unclosed = any(
            str(inv_r or "").strip() == "UPSTREAM_SOURCE_CHANGED"
            and not _is_ledger_entry_recovered(
                (st, inv_r),
                module_code=mc,
                scope_key=sk,
                target_session=d,
                cutoff=cutoff,
                official_sessions=official_sessions_for_due,
            )
            for mc, sk, st, inv_r in day_entries
        )
        if upstream_stale_unclosed or d in fep_upstream_unclosed_days:
            still_unclosed_days.add(d)
            continue

        if eff_exact or eff_prefix or eff_strict_all:
            modules_ok = True
            for mod_code, scope_key in eff_exact:
                if not _is_ledger_entry_recovered(
                    module_exact_ledger.get((mod_code, scope_key, d)),
                    module_code=mod_code,
                    scope_key=scope_key,
                    target_session=d,
                    cutoff=cutoff,
                    official_sessions=official_sessions_for_due,
                ):
                    modules_ok = False
                    break
                if mod_code == "FORMAL_COHORT":
                    lane_prefix = f"{scope_key}:"
                    day_mod_scopes = module_scopes_by_mod_day.get((mod_code, d), {})
                    if any(
                        sk.startswith(lane_prefix)
                        and not _is_ledger_entry_recovered(
                            entry,
                            module_code=mod_code,
                            scope_key=sk,
                            target_session=d,
                            cutoff=cutoff,
                            official_sessions=official_sessions_for_due,
                        )
                        for sk, entry in day_mod_scopes.items()
                    ):
                        modules_ok = False
                        break
            if modules_ok:
                for mod_code, sk_prefix in eff_prefix:
                    day_mod_scopes = module_scopes_by_mod_day.get((mod_code, d), {})
                    matched_items = [
                        (sk, entry)
                        for sk, entry in day_mod_scopes.items()
                        if sk.startswith(sk_prefix)
                    ]
                    if not matched_items or any(
                        not _is_ledger_entry_recovered(
                            entry,
                            module_code=mod_code,
                            scope_key=sk,
                            target_session=d,
                            cutoff=cutoff,
                            official_sessions=official_sessions_for_due,
                        )
                        for sk, entry in matched_items
                    ):
                        modules_ok = False
                        break
            if modules_ok:
                for mod_code in eff_strict_all:
                    if mod_code == "FEP_BASELINE":
                        if d in fep_covering_unclosed_days:
                            modules_ok = False
                            break
                        day_mod_scopes = module_scopes_by_mod_day.get((mod_code, d), {})
                        has_recovered_fep = any(
                            _is_ledger_entry_recovered(
                                entry,
                                module_code=mod_code,
                                scope_key=sk,
                                target_session=d,
                                cutoff=cutoff,
                                official_sessions=official_sessions_for_due,
                            )
                            for sk, entry in day_mod_scopes.items()
                        )
                        if not has_recovered_fep:
                            cursor.execute(
                                """SELECT scope_key, target_session,
                                          completeness_status, invalidated_reason
                                   FROM stock.module_session_completeness
                                   WHERE module_code = 'FEP_BASELINE'
                                     AND scope_key LIKE 'EQUAL_DATE:%%'
                                     AND target_session >= %s
                                     AND completeness_status IN ('COMPLETE', 'NOT_DUE')""",
                                (d,),
                            )
                            for f_sk, f_td, f_st, f_rsn in cursor.fetchall():
                                if type(f_td) is not date:
                                    continue
                                f_sk_s = str(f_sk or "")
                                f_parts = f_sk_s.split(":")
                                if (
                                    len(f_parts) < 5
                                    or f_parts[0] != "EQUAL_DATE"
                                    or ".." not in f_parts[1]
                                ):
                                    continue
                                s_str, e_str = f_parts[1].split("..", 1)
                                try:
                                    s_d = date.fromisoformat(s_str)
                                    e_d = date.fromisoformat(e_str)
                                except ValueError:
                                    continue
                                if not (s_d <= d <= e_d):
                                    continue
                                if _is_ledger_entry_recovered(
                                    (
                                        str(f_st or ""),
                                        str(f_rsn) if f_rsn is not None else None,
                                    ),
                                    module_code="FEP_BASELINE",
                                    scope_key=f_sk_s,
                                    target_session=f_td,
                                    cutoff=cutoff,
                                    official_sessions=official_sessions_for_due,
                                ):
                                    has_recovered_fep = True
                                    break
                        if not has_recovered_fep:
                            modules_ok = False
                            break
                    else:
                        day_mod_scopes = module_scopes_by_mod_day.get((mod_code, d), {})
                        if not day_mod_scopes or any(
                            not _is_ledger_entry_recovered(
                                entry,
                                module_code=mod_code,
                                scope_key=sk,
                                target_session=d,
                                cutoff=cutoff,
                                official_sessions=official_sessions_for_due,
                            )
                            for sk, entry in day_mod_scopes.items()
                        ):
                            modules_ok = False
                            break
            if not modules_ok:
                still_unclosed_days.add(d)
                continue
        elif not eff_non_ledger:
            # 该历史日无具体失效派生表/模块证据（如纯来源清理或首删未登记派生进度）：
            # 保守核验该日非空台账全部已恢复且无覆盖未恢复 FEP，绝不空台账提前释放或以任意单条 COMPLETE 放行。
            if (
                not day_entries
                or d in fep_covering_unclosed_days
                or any(
                    not _is_ledger_entry_recovered(
                        (st, inv_r),
                        module_code=mc,
                        scope_key=sk,
                        target_session=d,
                        cutoff=cutoff,
                        official_sessions=official_sessions_for_due,
                    )
                    for mc, sk, st, inv_r in day_entries
                )
            ):
                still_unclosed_days.add(d)
                continue

    return still_unclosed_days, prior_reliable


def _read_job_prior_deleted_sessions_in_cursor(
    cursor: Any,
    *,
    current_job_id: UUID | None,
    cutoff: date,
    prior_deleted_sessions: Sequence[date] | set[date] | None = None,
    require_source_anchor: bool = False,
) -> tuple[set[date], bool, bool]:
    """读取同任务及关联未闭合恢复已提交物理清理的去重历史业务日集合（复用既有 data_job_progress，支持跨重启/跨截止恢复）。

    返回 (已清理历史日集合, 进度锚点行是否存在, 恢复证据是否可靠)。
    """
    prior_set: set[date] = {
        d for d in (prior_deleted_sessions or ()) if type(d) is date and d != cutoff
    }
    if current_job_id is None:
        return prior_set, False, True
    cursor.execute(
        f"""SELECT followup_target_sessions, status
            FROM stock.data_job_progress
            WHERE job_id = %s
              AND {_SOURCE_DELETION_ANCHOR_SQL}
            ORDER BY target_session
            FOR UPDATE""",
        (current_job_id,),
    )
    rows = cursor.fetchall()
    if not rows:
        if require_source_anchor:
            # 来源阶段本身触发失效却缺失三类来源进度锚点，属于异常缺证，绝不静默放行
            return prior_set, False, False
        # 复用持久化任务请求与进度总数区分「合法无来源的纯业务/派生补算」与「异常丢失来源锚点」；
        # 严禁以 stock.data_jobs.source_capture_id IS NOT NULL 代替计划证据（派生单元正常完成会绑定已有历史捕获）。
        cursor.execute(
            """SELECT mode, initialization_mode, daily_mode, operation,
                      selected_modules, planned_units
               FROM stock.data_jobs
               WHERE job_id = %s""",
            (current_job_id,),
        )
        job_row = cursor.fetchone()
        cursor.execute(
            "SELECT count(*) FROM stock.data_job_progress WHERE job_id = %s",
            (current_job_id,),
        )
        actual_progress_count = int(cursor.fetchone()[0] or 0)
        if job_row is not None:
            (
                job_mode,
                init_mode,
                daily_mode,
                operation,
                selected_modules,
                planned_units,
            ) = job_row
            selected_set = {str(m) for m in (selected_modules or ()) if m}
            has_selected_source = bool(selected_set & _ANCHORED_SOURCE_MODULES)
            expected_source_anchor = (
                str(daily_mode or "") == "SOURCE_ONLY"
                or (
                    str(job_mode or "") == "INITIALIZE"
                    and str(init_mode or "") != "REUSE_RAW"
                    and has_selected_source
                )
                or (
                    str(job_mode or "") == "MANUAL_DAILY"
                    and str(daily_mode or "") != "FULL_THREE_LAYERS"
                    and str(operation or "") not in _CLEANUP_OPERATIONS
                    and has_selected_source
                )
            )
            if (
                actual_progress_count < int(planned_units or 0)
                or expected_source_anchor
            ):
                return prior_set, False, False
            cursor.execute(
                f"""SELECT followup_target_sessions, status
                    FROM stock.data_job_progress
                    WHERE job_id = %s
                      AND {_BUSINESS_ONLY_FALLBACK_ANCHOR_SQL}
                    ORDER BY stage_order, target_session
                    FOR UPDATE""",
                (current_job_id,),
            )
            fallback_rows = cursor.fetchall()
            if fallback_rows:
                evidence_reliable = True
                for persisted, row_status in fallback_rows:
                    if persisted is None:
                        if str(row_status or "") in {"COMPLETED", "NO_CHANGE"}:
                            evidence_reliable = False
                        continue
                    for d in persisted:
                        if type(d) is date and d != cutoff:
                            prior_set.add(d)
                unclosed_days, unclosed_reliable = (
                    _collect_prior_unclosed_daily_deleted_sessions_in_cursor(
                        cursor,
                        current_job_id=current_job_id,
                        cutoff=cutoff,
                    )
                )
                prior_set.update(unclosed_days)
                if not unclosed_reliable:
                    evidence_reliable = False
                return prior_set, True, evidence_reliable
        unclosed_days, unclosed_reliable = (
            _collect_prior_unclosed_daily_deleted_sessions_in_cursor(
                cursor,
                current_job_id=current_job_id,
                cutoff=cutoff,
            )
        )
        prior_set.update(unclosed_days)
        return prior_set, False, (actual_progress_count == 0 and unclosed_reliable)
    evidence_reliable = True
    for persisted, row_status in rows:
        if persisted is None:
            # 已由本任务执行并提交完成的来源单元若缺失累计数组（NULL），不能当作确证零删除
            if str(row_status or "") in {"COMPLETED", "NO_CHANGE"}:
                evidence_reliable = False
            continue
        for d in persisted:
            if type(d) is date and d != cutoff:
                prior_set.add(d)
    unclosed_days, unclosed_reliable = (
        _collect_prior_unclosed_daily_deleted_sessions_in_cursor(
            cursor,
            current_job_id=current_job_id,
            cutoff=cutoff,
        )
    )
    prior_set.update(unclosed_days)
    if not unclosed_reliable:
        evidence_reliable = False
    return prior_set, True, evidence_reliable


def _record_job_deleted_sessions_in_cursor(
    cursor: Any,
    *,
    current_job_id: UUID | None,
    cumulative_days: set[date],
    has_progress_anchor: bool,
    prior_evidence_reliable: bool = True,
) -> None:
    """同事务将整任务累计已提交清理的去重历史日持久化至既有 data_job_progress，供跨批/跨进程重启重建。

    严格区分三态：
    - NULL（已完成旧来源单元缺证）：绝不通过 COALESCE 转换为空数组或伪造历史删除日期；
    - ARRAY[]::date[]（确证零历史删除）：仅在前序证据可靠时初始化；
    - 非空 date[]（已知累计删除日期）：只增不减，仅写入非缺证锚点行。
    """
    if current_job_id is None or not has_progress_anchor:
        return
    ordered = sorted(cumulative_days)
    if not prior_evidence_reliable and not ordered:
        # 前序已完成来源单元已缺证且本次 DELETE 0 行（无新的历史删除）：
        # 绝不消除前序证据缺失，也不得将缺证转换为已证零删除。
        return
    cursor.execute(
        f"""SELECT EXISTS (
                SELECT 1 FROM stock.data_job_progress
                WHERE job_id = %s AND {_SOURCE_DELETION_ANCHOR_SQL}
            )""",
        (current_job_id,),
    )
    has_source_anchor = bool(cursor.fetchone()[0])
    anchor_sql = (
        _SOURCE_DELETION_ANCHOR_SQL
        if has_source_anchor
        else _BUSINESS_ONLY_FALLBACK_ANCHOR_SQL
    )
    cursor.execute(
        f"""UPDATE stock.data_job_progress
            SET followup_target_sessions = (
                    SELECT ARRAY(
                        SELECT DISTINCT d
                        FROM unnest(
                            COALESCE(followup_target_sessions, ARRAY[]::date[]) || %s::date[]
                        ) AS u(d)
                        ORDER BY d
                    )
                ),
                updated_at = clock_timestamp()
            WHERE job_id = %s
              AND {anchor_sql}
              AND NOT (
                  status IN ('COMPLETED', 'NO_CHANGE')
                  AND followup_target_sessions IS NULL
              )""",
        (ordered, current_job_id),
    )


class LargeInvalidationConfirmationRequiredError(RuntimeError):
    """大范围历史下游清空触发安全熔断保护，需用户核对范围与确认指纹后方可继续。"""

    def __init__(
        self,
        message: str,
        *,
        affected_day_count: int,
        first_session: date,
        last_session: date,
        sample_symbols: Sequence[str] = (),
        ex_dividend_targeted: bool = False,
        confirmation_fingerprint: str = "",
        affected_sessions: Sequence[date] = (),
        affected_tables: Sequence[str] = (),
        prior_deleted_sessions: Sequence[date] = (),
        evidence_uncertain: bool = False,
    ) -> None:
        super().__init__(message)
        self.affected_day_count = int(affected_day_count)
        self.first_session = first_session
        self.last_session = last_session
        self.sample_symbols = tuple(sample_symbols)
        self.ex_dividend_targeted = bool(ex_dividend_targeted)
        self.confirmation_fingerprint = str(confirmation_fingerprint or "")
        self.affected_sessions = tuple(sorted(set(affected_sessions)))
        self.affected_tables = tuple(sorted(set(affected_tables)))
        self.prior_deleted_sessions = tuple(sorted(set(prior_deleted_sessions)))
        self.evidence_uncertain = bool(evidence_uncertain)


_LIMIT_TABLE_TO_STAGE_MOD: dict[str, set[str]] = {
    "stock.limit_research_event": {"LIMIT_RESEARCH_EVENTS"},
    "stock.limit_research_coverage_day": {"LIMIT_RESEARCH_EVENTS"},
    "stock.limit_research_coverage_board_day": {"LIMIT_RESEARCH_EVENTS"},
    "stock.limit_tracking_day": {"LIMIT_RESEARCH_DAY"},
    "stock.limit_event_observation": {"LIMIT_RESEARCH_DAY"},
    "stock.limit_stock_day": {"LIMIT_RESEARCH_DAY"},
    "stock.limit_stock_board_change": {"LIMIT_RESEARCH_DAY"},
    "stock.limit_research_outcome": {"LIMIT_RESEARCH_OUTCOME"},
}

_LIMIT_TABLE_TO_PROGRESS_TABLE: dict[str, str] = {
    "stock.limit_research_event": "stock.limit_research_event",
    "stock.limit_research_coverage_day": "stock.limit_research_event",
    "stock.limit_research_coverage_board_day": "stock.limit_research_event",
    "stock.limit_tracking_day": "stock.limit_tracking_day",
    "stock.limit_event_observation": "stock.limit_tracking_day",
    "stock.limit_stock_day": "stock.limit_tracking_day",
    "stock.limit_stock_board_change": "stock.limit_tracking_day",
    "stock.limit_research_outcome": "stock.limit_research_outcome",
}


def finalize_limit_invalidation_in_cursor(
    cursor: Any,
    *,
    limit_reports: Sequence[Mapping[str, Any] | None],
    cutoff: date,
    current_job_id: UUID | None = None,
    changed_symbols: Sequence[str] | set[str] = (),
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
    prior_deleted_sessions: Sequence[date] | set[date] | None = None,
    reason_message: str = "上游来源或依赖事实发生业务变化，涨停专题派生结果已失效。",
    require_source_anchor: bool = False,
) -> dict[str, Any]:
    """在原写事务内统一处理仅有涨停专题依赖失效的物理删除报告、熔断保护、跨批累计与旧进度失效。

    - 复用同一套安全熔断、确认指纹与跨批累计逻辑，不虚构股票价格变化或无关核心清理；
    - 物理子表统一映射到现役 _LIMIT_RESEARCH_STAGE_TABLES 进度业务表（event/tracking_day/outcome）；
    - 本次 0 删除不计累计、不覆盖前序缺证锚点。
    """
    deleted_by_table: dict[str, int] = {}
    physical_deleted_days_by_table: dict[str, set[date]] = {}
    affected_by_table_sessions: dict[str, set[date]] = {}
    recompute_sessions_by_table: dict[str, set[date]] = {}

    for rep in limit_reports:
        if not isinstance(rep, Mapping):
            continue
        del_counts = rep.get("deleted_by_table") or {}
        del_days_map = rep.get("deleted_days_by_table") or {}
        inv_days_map = rep.get("invalidated_days_by_table") or {}
        for tbl in set(del_counts) | set(del_days_map) | set(inv_days_map):
            tbl_name = str(tbl)
            cnt = int(del_counts.get(tbl, 0) or 0)
            d_days = {d for d in (del_days_map.get(tbl) or ()) if type(d) is date}
            i_days = {
                d for d in (inv_days_map.get(tbl) or ()) if type(d) is date
            } | d_days
            if cnt > 0:
                deleted_by_table[tbl_name] = deleted_by_table.get(tbl_name, 0) + cnt
            if d_days:
                physical_deleted_days_by_table.setdefault(tbl_name, set()).update(
                    d_days
                )
            if i_days:
                affected_by_table_sessions.setdefault(tbl_name, set()).update(i_days)
                valid_rec = {d for d in i_days if d <= cutoff}
                if valid_rec:
                    recompute_sessions_by_table.setdefault(tbl_name, set()).update(
                        valid_rec
                    )

    symbol_list = sorted({str(s).strip().upper() for s in (changed_symbols or ()) if s})
    guard_active = (
        max_unconfirmed_invalidation_days is not None
        and max_unconfirmed_invalidation_days > 0
    )
    confirmed_fp = (
        str(confirmed_invalidation_fingerprint).strip()
        if isinstance(confirmed_invalidation_fingerprint, str)
        and confirmed_invalidation_fingerprint.strip()
        else None
    )

    actual_deleted_hist_days: set[date] = set()
    actual_deleted_tables: set[str] = set()
    actual_deleted_days_by_table: dict[str, set[date]] = {}
    actual_deleted_modules: set[str] = set()
    for tbl, days_set in physical_deleted_days_by_table.items():
        if deleted_by_table.get(tbl, 0) > 0:
            hist_for_tbl = {d for d in days_set if type(d) is date and d != cutoff}
            if hist_for_tbl:
                actual_deleted_hist_days.update(hist_for_tbl)
                actual_deleted_tables.add(tbl)
                actual_deleted_days_by_table[tbl] = hist_for_tbl
                actual_deleted_modules.update(_LIMIT_TABLE_TO_STAGE_MOD.get(tbl, ()))

    prior_hist_days: set[date] = set()
    has_progress_anchor = False
    prior_evidence_reliable = True
    if guard_active or actual_deleted_hist_days or current_job_id is not None:
        prior_hist_days, has_progress_anchor, prior_evidence_reliable = (
            _read_job_prior_deleted_sessions_in_cursor(
                cursor,
                current_job_id=current_job_id,
                cutoff=cutoff,
                prior_deleted_sessions=prior_deleted_sessions,
                require_source_anchor=require_source_anchor,
            )
        )

    if guard_active and actual_deleted_hist_days:
        cumulative_days = sorted(prior_hist_days | actual_deleted_hist_days)
        must_confirm = not prior_evidence_reliable or len(cumulative_days) >= int(
            max_unconfirmed_invalidation_days or 0
        )
        if must_confirm:
            fp = compute_large_invalidation_fingerprint(
                cutoff=cutoff,
                affected_sessions=cumulative_days,
                affected_tables=actual_deleted_tables,
                changed_symbols=symbol_list,
                deleted_days_by_table=actual_deleted_days_by_table,
                affected_modules=actual_deleted_modules,
            )
            if confirmed_fp is None or confirmed_fp != fp:
                sample_syms = symbol_list[:6]
                sym_note = (
                    f"（涉及证券/指数 {len(symbol_list)} 个，样例：{', '.join(sample_syms)}）"
                    if sample_syms
                    else ""
                )
                prior_note = (
                    f"（其中本任务前序批次已提交清理 {len(prior_hist_days)} 天）"
                    if prior_hist_days
                    else ""
                )
                uncertain_note = (
                    "（跨进程重启恢复证据不足以精确重建此前已执行清理集合，须重新核准剩余范围）"
                    if not prior_evidence_reliable
                    else ""
                )
                mismatch_note = (
                    "（提供的确认指纹与当前事务内实际拟删除范围/对象不一致，须按最新范围重新确认）"
                    if confirmed_fp is not None and confirmed_fp != fp
                    else ""
                )
                raise LargeInvalidationConfirmationRequiredError(
                    f"安全熔断保护：本次上游变更整任务累计拟物理清空 {len(cumulative_days)} 个已存在历史交易日"
                    f"（{cumulative_days[0].isoformat()} ～ {cumulative_days[-1].isoformat()}，涉及 {len(actual_deleted_tables)} 张派生表）"
                    f"{sym_note}{prior_note}{uncertain_note}{mismatch_note}，"
                    f"已超过免确认阈值（{max_unconfirmed_invalidation_days} 天）。"
                    f"已回滚本批写入并保留原有历史数据，请核实后确认是否继续。[确认指纹: {fp}]",
                    affected_day_count=len(cumulative_days),
                    first_session=cumulative_days[0],
                    last_session=cumulative_days[-1],
                    sample_symbols=sample_syms,
                    ex_dividend_targeted=False,
                    confirmation_fingerprint=fp,
                    affected_sessions=cumulative_days,
                    affected_tables=sorted(actual_deleted_tables),
                    prior_deleted_sessions=sorted(prior_hist_days),
                    evidence_uncertain=not prior_evidence_reliable,
                )

    cumulative_deleted_hist_days = prior_hist_days | actual_deleted_hist_days
    if actual_deleted_hist_days or (has_progress_anchor and prior_evidence_reliable):
        _record_job_deleted_sessions_in_cursor(
            cursor,
            current_job_id=current_job_id,
            cumulative_days=cumulative_deleted_hist_days,
            has_progress_anchor=has_progress_anchor,
            prior_evidence_reliable=prior_evidence_reliable,
        )

    _all_inval_table_days: dict[str, set[date]] = {}
    for src_map in (
        affected_by_table_sessions,
        physical_deleted_days_by_table,
        recompute_sessions_by_table,
    ):
        for tbl, days_set in src_map.items():
            if days_set:
                _all_inval_table_days.setdefault(tbl, set()).update(days_set)

    progress_days_by_table: dict[str, set[date]] = {}
    for tbl, days_set in _all_inval_table_days.items():
        if not days_set:
            continue
        progress_tbl = _LIMIT_TABLE_TO_PROGRESS_TABLE.get(tbl, tbl)
        progress_days_by_table.setdefault(progress_tbl, set()).update(days_set)

    invalidated_job_ids: set[Any] = set()
    current_job_progress_invalidated = False
    for progress_tbl, days_set in progress_days_by_table.items():
        # Q02：同事务失效其它任务与当前任务中已完成的受影响单元（WHERE 限定已完成状态，绝不重置 RUNNING 单元），
        # 确保即使失效事务提交后在 Coordinator 消费报告前中断，PG 进度也不继续假报完成。
        cursor.execute(
            """UPDATE stock.data_job_progress AS p
               SET status='NOT_COMPUTED', completed_units=0, expected_rows=NULL,
                   verified_rows=NULL, inserted_rows=0, updated_rows=0,
                   quality_status=NULL, error_code='UPSTREAM_SOURCE_CHANGED',
                   error_message=%s,
                   deleted_rows=0, updated_at=clock_timestamp(),
                   completed_at=NULL, verified_at=NULL
               WHERE p.business_table=%s
                 AND p.target_session = ANY(%s::date[])
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
               RETURNING p.job_id, p.target_session""",
            (
                reason_message,
                progress_tbl,
                sorted(days_set),
            ),
        )
        for jid_v, ts_v in cursor.fetchall():
            if current_job_id is not None and jid_v == current_job_id:
                current_job_progress_invalidated = True
            else:
                invalidated_job_ids.add(jid_v)
            if type(ts_v) is date and ts_v <= cutoff:
                recompute_sessions_by_table.setdefault(progress_tbl, set()).add(ts_v)

    if current_job_progress_invalidated and current_job_id is not None:
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET completed_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                          'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                   ),
                   updated_at=clock_timestamp()
               WHERE job_id=%s""",
            (current_job_id,),
        )

    for jid in invalidated_job_ids:
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET status='INCOMPLETE',
                   completed_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                          'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                   ),
                   last_error_code='UPSTREAM_SOURCE_CHANGED',
                   last_error_message=%s,
                   updated_at=clock_timestamp(), completed_at=clock_timestamp()
               WHERE job_id=%s AND status IN ('COMPLETED','NO_CHANGE')""",
            (reason_message, jid),
        )

    return {
        "deleted_by_table": deleted_by_table,
        "cleared_settlement_by_table": {},
        "invalidated_tables": sorted(_all_inval_table_days),
        "invalidated_sessions": sorted(
            {d.isoformat() for days in _all_inval_table_days.values() for d in days}
        ),
        "invalidated_sessions_by_table": {
            tbl: sorted(d.isoformat() for d in days)
            for tbl, days in sorted(_all_inval_table_days.items())
            if days
        },
        "actual_deleted_days_by_table": {
            tbl: sorted(d.isoformat() for d in days)
            for tbl, days in sorted(physical_deleted_days_by_table.items())
            if days
        },
        "recompute_sessions_by_table": {
            tbl: sorted(d.isoformat() for d in days)
            for tbl, days in sorted(recompute_sessions_by_table.items())
            if days
        },
        "ex_dividend_targeted": False,
        "actual_deleted_historical_sessions": sorted(
            d.isoformat() for d in actual_deleted_hist_days
        ),
        "cumulative_deleted_historical_sessions": sorted(
            d.isoformat() for d in cumulative_deleted_hist_days
        ),
    }


def invalidate_derived_for_raw_price_changes_in_cursor(
    cursor: Any,
    *,
    changed_sessions: Sequence[date],
    raw_changed_sessions: Sequence[date] | None = None,
    changed_symbols: Sequence[str] | None = None,
    cutoff: date,
    current_job_id: UUID | None = None,
    preserve_frozen_t0_before: date | None = None,
    preserve_frozen_evidence_before: date | None = None,
    pure_proportional_ex_div_events_by_symbol: (
        Mapping[str, Sequence[date]] | None
    ) = None,
    non_proportional_symbols: Sequence[str] | None = None,
    true_non_proportional_symbols: Sequence[str] | None = None,
    non_proportional_changed_sessions: Sequence[date] | None = None,
    max_unconfirmed_invalidation_days: int | None = None,
    confirmed_invalidation_fingerprint: str | None = None,
    prior_deleted_sessions: Sequence[date] | set[date] | None = None,
    physical_retention_mode: bool = False,
    limit_qfq_changed_keys: Sequence[tuple[str, date]] | None = None,
    limit_profile_qfq_changed_keys: Sequence[tuple[str, date]] | None = None,
    limit_raw_changed_keys: Sequence[tuple[str, date]] | None = None,
    limit_activity_changed_keys: Sequence[tuple[str, date]] | None = None,
    limit_identity_periods: Sequence[tuple[str, date | None]] | None = None,
    limit_directory_sessions: Sequence[date] | None = None,
) -> dict[str, Any]:
    """在既有PG写事务cursor内执行Raw/QFQ价格变化后的下游派生事实与任务进度失效。

    C01 双域分离原则：
    - preserve_frozen_t0_before 仅在全批严格纯比例（ex_dividend_targeted=True）时用于收窄常规历史失效边界；
    - 非纯比例或混合批次绝不用 preserve_frozen_t0_before 截断受真实修订/舍入影响的非冻结历史
      D0/D1/D2/R03/Formal 计算事实；
    - preserve_frozen_evidence_before 仅保护早于该边界的冻结 T0 出生/成员/篮子原证据，不截断计算结果失效；
    - 混合批次分别归集严格纯比例股（>= ev_day + 跨界 Forward/基准/M5）与非纯比例股（实际变化日），去重合并。
    """
    # E03：严禁以本次研究 cutoff 截断实际已存受影响变化日；
    # 物理删除、有效性失效与安全熔断覆盖全部实际受影响已存事实，仅本次重算范围受 cutoff 限制。
    changed_set = {d for d in changed_sessions if type(d) is date}
    if not changed_set:
        return {
            "deleted_by_table": {},
            "invalidated_tables": [],
            "invalidated_sessions": [],
            "recompute_sessions_by_table": {},
            "ex_dividend_targeted": False,
        }
    raw_changed_set = {
        d
        for d in (
            raw_changed_sessions
            if raw_changed_sessions is not None
            else changed_sessions
        )
        if type(d) is date
    }
    symbol_list = sorted({str(s).strip().upper() for s in (changed_symbols or ()) if s})
    preserve_cutoff = (
        preserve_frozen_t0_before if type(preserve_frozen_t0_before) is date else None
    )
    frozen_evidence_cutoff = (
        preserve_frozen_evidence_before
        if type(preserve_frozen_evidence_before) is date
        else None
    )

    pure_events_by_sym: dict[str, tuple[date, ...]] = {}
    if isinstance(pure_proportional_ex_div_events_by_symbol, Mapping):
        for raw_sym, raw_evs in pure_proportional_ex_div_events_by_symbol.items():
            sym_u = str(raw_sym).strip().upper()
            if not sym_u:
                continue
            evs = tuple(sorted({d for d in (raw_evs or ()) if type(d) is date}))
            if evs:
                pure_events_by_sym[sym_u] = evs

    non_pure_sym_set = {
        str(s).strip().upper() for s in (non_proportional_symbols or ()) if s
    }
    non_pure_changed_set = {
        d for d in (non_proportional_changed_sessions or ()) if type(d) is date
    }

    # C01：严格要求全批均为严格纯比例实证且无非纯比例/无 RAW 变化时才启用收敛模式；
    ex_dividend_targeted = (
        preserve_cutoff is not None
        and not raw_changed_set
        and bool(symbol_list)
        and bool(pure_events_by_sym)
        and not non_pure_sym_set
        and set(symbol_list).issubset(set(pure_events_by_sym.keys()))
    )
    # 混合批次：既有严格纯比例股又有非纯比例股，分别归集真实影响域后再去重合并
    is_mixed_rebase_batch = (
        not ex_dividend_targeted
        and not raw_changed_set
        and bool(pure_events_by_sym)
        and bool(non_pure_sym_set)
    )
    # 常规业务计算截断边界仅在全批严格纯比例时生效；非纯比例/混合批次绝不截断非冻结历史业务失效
    effective_business_preserve = preserve_cutoff if ex_dividend_targeted else None
    # 冻结出生/成员/篮子原证据保护边界（纯比例模式取 preserve_cutoff，误差相容模式可取 frozen_evidence_cutoff）
    effective_frozen_evidence = (
        preserve_cutoff if ex_dividend_targeted else frozen_evidence_cutoff
    )

    ex_div_from_days: set[date] = set()
    all_pure_event_days = {ev for evs in pure_events_by_sym.values() for ev in evs}
    if ex_dividend_targeted:
        earliest_pure_ev = min(all_pure_event_days)
        effective_preserve = (
            min(preserve_cutoff, earliest_pure_ev)
            if preserve_cutoff is not None
            else earliest_pure_ev
        )
        ex_div_from_days = {
            d for d in changed_set if d >= effective_preserve
        } | all_pure_event_days
    elif is_mixed_rebase_batch:
        earliest_pure_ev = min(all_pure_event_days)
        pure_from_days = {
            d for d in changed_set if d >= earliest_pure_ev
        } | all_pure_event_days
        # 混合批次：非纯比例股用其真实变化日期，严格纯比例股仅用 >= 事件日，绝不把纯比例无关历史卷入
        changed_set = non_pure_changed_set | pure_from_days
        if not changed_set:
            changed_set = pure_from_days
    elif non_pure_changed_set:
        changed_set = non_pure_changed_set

    # 混合批次下，对严格早于 earliest_pure_ev 的单股过滤表仅作用于非纯比例股，保护纯比例股无关历史
    early_non_pure_symbols = (
        sorted(non_pure_sym_set) if is_mixed_rebase_batch else symbol_list
    )
    true_non_prop_list = sorted(
        {
            str(s).strip().upper()
            for s in (true_non_proportional_symbols or ())
            if isinstance(s, str) and s.strip()
        }
    )
    earliest_pure_ev_opt = min(all_pure_event_days) if all_pure_event_days else None

    from stock_a.application.data_jobs import _load_official_sessions
    from stock_a.storage.postgres.data_jobs import (
        _cascade_invalidate_market_environment_for_formal_breadth,
        _resolve_r03_upstream_cascade_plan,
        apply_r03_upstream_cascade_invalidation,
    )
    from stock_a.storage.postgres.research_facts import (
        _invalidate_downstream_stats_in_cursor,
    )

    # E03：仅凭已存派生业务键上界与官方日历确定偏移定位范围，不读取 cutoff 之外的真实行情表，
    # 不提升本次合法研究计算 cutoff；若已存受影响日期超出官方日历导致无法安全定位，直接抛错拒绝来源写入。
    cursor.execute(
        """SELECT max(d) FROM (
               SELECT max(target_session) AS d FROM stock.source_symbol_price_profiles
               UNION ALL
               SELECT max(target_session) AS d FROM stock.source_cross_section_endpoints
               UNION ALL
               SELECT max(target_session) AS d FROM stock.source_d1_structure_day_facts
               UNION ALL
               SELECT max(target_session) AS d FROM stock.source_market_breadth_days
               UNION ALL
               SELECT max(trade_date) AS d FROM stock.r03_formal_market_breadth_facts
               UNION ALL
               SELECT max(session_date) AS d FROM stock.d2_episode_day_states
               UNION ALL
               SELECT max(target_session) AS d FROM stock.formal_cohort_evaluations
               UNION ALL
               SELECT max(t0_session) AS d FROM stock.formal_research_observations
           ) stored_max"""
    )
    max_stored_row = cursor.fetchone()
    max_stored_derived = (
        max_stored_row[0]
        if max_stored_row is not None and type(max_stored_row[0]) is date
        else None
    )
    calendar_ceiling = max(
        d for d in (cutoff, max(changed_set), max_stored_derived) if type(d) is date
    )
    _cal_id, _cal_rev, official_sessions = _load_official_sessions(calendar_ceiling)
    sess_index = {d: idx for idx, d in enumerate(official_sessions)}

    def _window_forward(base_days: set[date], max_offset: int) -> set[date]:
        out: set[date] = set()
        for base in base_days:
            out.add(base)
            idx = sess_index.get(base)
            if idx is None:
                continue
            for off in range(1, max_offset + 1):
                if idx + off < len(official_sessions):
                    cand = official_sessions[idx + off]
                    if cand <= calendar_ceiling:
                        out.add(cand)
        return out

    price_limit_sessions = _window_forward(raw_changed_set, 1)
    streak_min_day = min(raw_changed_set) if raw_changed_set else None
    market_scope_base_days = ex_div_from_days if ex_dividend_targeted else changed_set
    breadth_sessions: set[date] = set()
    for base in market_scope_base_days:
        breadth_sessions.add(base)
        idx = sess_index.get(base)
        if idx is not None:
            for off in (1, 3, 4):
                if idx + off < len(official_sessions):
                    cand = official_sessions[idx + off]
                    if cand <= calendar_ceiling:
                        breadth_sessions.add(cand)

    changed_sorted = sorted(changed_set)
    market_scope_sorted = sorted(market_scope_base_days)
    cs_candidates = sorted(_window_forward(market_scope_base_days, 23))

    # P0-B（Codex P0-2 + R4-五）：在写锁事务内读取本任务累计已清理历史日并前置探测拟物理删除的历史业务日；
    # 阈值仅针对实际拟物理删除的已存在历史日（< cutoff），普通新增缺口（0 拟删）绝不误触发。
    guard_active = (
        max_unconfirmed_invalidation_days is not None
        and max_unconfirmed_invalidation_days > 0
    )
    confirmed_fp = (
        str(confirmed_invalidation_fingerprint).strip()
        if isinstance(confirmed_invalidation_fingerprint, str)
        and confirmed_invalidation_fingerprint.strip()
        else None
    )
    prior_hist_days, has_progress_anchor, prior_evidence_reliable = (
        _read_job_prior_deleted_sessions_in_cursor(
            cursor,
            current_job_id=current_job_id,
            cutoff=cutoff,
            prior_deleted_sessions=prior_deleted_sessions,
            require_source_anchor=True,
        )
    )

    def _raise_if_large_invalidation_blocked(
        *,
        candidate_hist_days: set[date],
        candidate_tables: set[str],
        candidate_days_by_table: Mapping[str, set[date]] | None = None,
        candidate_modules: set[str] | None = None,
    ) -> None:
        if not guard_active or not candidate_hist_days:
            return
        cumulative_days = sorted(prior_hist_days | candidate_hist_days)
        must_confirm = not prior_evidence_reliable or len(cumulative_days) >= int(
            max_unconfirmed_invalidation_days or 0
        )
        if not must_confirm:
            return
        fp = compute_large_invalidation_fingerprint(
            cutoff=cutoff,
            affected_sessions=cumulative_days,
            affected_tables=candidate_tables,
            changed_symbols=symbol_list,
            deleted_days_by_table=candidate_days_by_table,
            affected_modules=candidate_modules or (),
        )
        if confirmed_fp is not None and confirmed_fp == fp:
            return
        sample_syms = symbol_list[:6]
        sym_note = (
            f"（涉及股票 {len(symbol_list)} 只，样例：{', '.join(sample_syms)}）"
            if sample_syms
            else ""
        )
        prior_note = (
            f"（其中本任务前序批次已提交清理 {len(prior_hist_days)} 天）"
            if prior_hist_days
            else ""
        )
        uncertain_note = (
            "（跨进程重启恢复证据不足以精确重建此前已执行清理集合，须重新核准剩余范围）"
            if not prior_evidence_reliable
            else ""
        )
        mismatch_note = (
            "（提供的确认指纹与当前事务内实际拟删除范围/对象不一致，须按最新范围重新确认）"
            if confirmed_fp is not None and confirmed_fp != fp
            else ""
        )
        raise LargeInvalidationConfirmationRequiredError(
            f"安全熔断保护：本次价格变更/除权换基整任务累计拟物理清空 {len(cumulative_days)} 个已存在历史交易日"
            f"（{cumulative_days[0].isoformat()} ～ {cumulative_days[-1].isoformat()}，涉及 {len(candidate_tables)} 张派生表）"
            f"{sym_note}{prior_note}{uncertain_note}{mismatch_note}，"
            f"已超过免确认阈值（{max_unconfirmed_invalidation_days} 天）。"
            f"已回滚本批写入并保留原有历史数据，请核实后确认是否继续。[确认指纹: {fp}]",
            affected_day_count=len(cumulative_days),
            first_session=cumulative_days[0],
            last_session=cumulative_days[-1],
            sample_symbols=sample_syms,
            ex_dividend_targeted=ex_dividend_targeted,
            confirmation_fingerprint=fp,
            affected_sessions=cumulative_days,
            affected_tables=sorted(candidate_tables),
            prior_deleted_sessions=sorted(prior_hist_days),
            evidence_uncertain=not prior_evidence_reliable,
        )

    # TASK-04：统一使用后置基于 RETURNING 的唯一精确范围与确认指纹；
    # 取消删除前仅探测部分派生表并抛出不同指纹的逻辑，彻底消除前后两套不可同时满足的确认指纹死循环。
    # 本函数位于单个 PG 写事务内：若后置精确重验触发熔断，抛出异常自动原子回滚本批价格写入与全部物理删除。

    # 用户最高权威决定：系统数据删除仅保留唯一物理删除路径，禁止逻辑删除/物理保留旧行模式。
    if physical_retention_mode:
        raise ValueError(
            "SYSTEM_POLICY_PHYSICAL_DELETE_ONLY: 系统仅保留物理删除模式，不支持逻辑删除或物理保留旧行模式。"
        )

    # N05：在任何主线 DELETE（尤其是 formal_forward_benchmark_members）执行前，
    # 先依据尚存固定行业篮子成员精确定位受影响的涨停专题 (limit_event_id, horizon)。
    prelocated_limit_price_outcomes: tuple[tuple[int, int], ...] = ()
    prelocated_limit_identity_outcomes: tuple[tuple[int, int], ...] = ()
    if limit_qfq_changed_keys or limit_identity_periods:
        from stock_a.storage.postgres.limit_research import (
            limit_schema_ready_in_cursor,
            locate_limit_basket_outcome_keys_in_cursor,
        )

        if limit_schema_ready_in_cursor(cursor):
            if limit_qfq_changed_keys:
                prelocated_limit_price_outcomes = (
                    locate_limit_basket_outcome_keys_in_cursor(
                        cursor, changed=limit_qfq_changed_keys
                    )
                )
            if limit_identity_periods:
                prelocated_limit_identity_outcomes = (
                    locate_limit_basket_outcome_keys_in_cursor(
                        cursor, identity_periods=limit_identity_periods
                    )
                )

    deleted_by_table: dict[str, int] = {}
    cleared_settlement_by_table: dict[str, int] = {}
    physical_deleted_days_by_table: dict[str, set[date]] = {}
    affected_by_table_sessions: dict[str, set[date]] = {}
    recompute_sessions_by_table: dict[str, set[date]] = {}

    def _mark(
        tbl: str,
        days: Sequence[date] | set[date],
        count: int = 0,
        *,
        actual_deleted_days: Sequence[date] | set[date] | None = None,
        is_physical_delete: bool = True,
    ) -> None:
        """分离登记真实物理删除日、全部有效性失效日（不截断 cutoff）与本次合法重算日（仅 <= cutoff）。"""
        cnt_int = int(count or 0)
        if cnt_int > 0:
            if is_physical_delete:
                deleted_by_table[tbl] = deleted_by_table.get(tbl, 0) + cnt_int
                phys_src = (
                    actual_deleted_days if actual_deleted_days is not None else days
                )
                phys_days = {d for d in phys_src if type(d) is date}
                if phys_days:
                    physical_deleted_days_by_table.setdefault(tbl, set()).update(
                        phys_days
                    )
            else:
                cleared_settlement_by_table[tbl] = (
                    cleared_settlement_by_table.get(tbl, 0) + cnt_int
                )

        # E04：纯比例定向模式下，若某表在候选日实际影响行为 0，不向 affected/recompute 注入幽灵历史日；
        # 非纯比例模式保留候选日登记，确保新增合法股原无行/合法零证明仍可失效旧台账与进度（保护 8120025）。
        if ex_dividend_targeted:
            eff_days = (
                actual_deleted_days
                if actual_deleted_days is not None
                else (days if cnt_int > 0 else ())
            )
            if eff_days:
                bucket = affected_by_table_sessions.setdefault(tbl, set())
                rec_bucket = recompute_sessions_by_table.setdefault(tbl, set())
                for d in eff_days:
                    if type(d) is date:
                        bucket.add(d)
                        if d <= cutoff:
                            rec_bucket.add(d)
            return

        bucket = affected_by_table_sessions.setdefault(tbl, set())
        for d in days:
            if type(d) is date:
                bucket.add(d)
        if actual_deleted_days is not None:
            for d in actual_deleted_days:
                if type(d) is date:
                    bucket.add(d)
            rec_bucket = recompute_sessions_by_table.setdefault(tbl, set())
            for d in actual_deleted_days:
                if type(d) is date and d <= cutoff:
                    rec_bucket.add(d)
        elif cnt_int > 0:
            rec_bucket = recompute_sessions_by_table.setdefault(tbl, set())
            for d in days:
                if type(d) is date and d <= cutoff:
                    rec_bucket.add(d)

    min_changed = min(changed_sorted)
    max_changed = max(changed_sorted)
    if ex_dividend_targeted:
        profile_sessions = set(ex_div_from_days)
        if cs_candidates:
            cursor.execute(
                """SELECT target_session
                   FROM stock.source_cross_section_day_facts
                   WHERE target_session = ANY(%s::date[])
                   UNION
                   SELECT DISTINCT target_session
                   FROM stock.source_cross_section_endpoints
                   WHERE target_session >= %s
                     AND endpoint_date = ANY(%s::date[])""",
                (cs_candidates, preserve_cutoff, market_scope_sorted),
            )
            cs_sessions = {row[0] for row in cursor.fetchall()} | ex_div_from_days
        else:
            cs_sessions = set(ex_div_from_days)
        profile_sessions = profile_sessions | cs_sessions
    else:
        cursor.execute(
            """SELECT DISTINCT target_session
               FROM stock.source_symbol_price_profiles
               WHERE target_session >= %s
                 AND history_window_start <= %s
                 AND history_window_end >= %s
                 AND EXISTS (
                     SELECT 1 FROM unnest(%s::date[]) AS ch(d)
                     WHERE history_window_start <= ch.d AND ch.d <= history_window_end
                 )""",
            (
                min_changed,
                max_changed,
                min_changed,
                changed_sorted,
            ),
        )
        profile_sessions = {row[0] for row in cursor.fetchall()} | changed_set

        cursor.execute(
            """SELECT target_session
               FROM stock.source_cross_section_day_facts
               WHERE target_session = ANY(%s::date[])
               UNION
               SELECT DISTINCT target_session
               FROM stock.source_cross_section_endpoints
               WHERE endpoint_date = ANY(%s::date[])""",
            (cs_candidates, changed_sorted),
        )
        cs_sessions = {row[0] for row in cursor.fetchall()} | changed_set
        profile_sessions = profile_sessions | cs_sessions

    d1_scan_min = (
        max(min_changed, effective_business_preserve)
        if effective_business_preserve is not None
        else min_changed
    )
    d1_candidate_days = [
        d for d in official_sessions if d1_scan_min <= d <= calendar_ceiling
    ]
    d1_sessions = set(profile_sessions) | set(cs_sessions)
    if d1_candidate_days:
        d1_ref_days = market_scope_sorted if ex_dividend_targeted else changed_sorted
        cursor.execute(
            """SELECT s.d, COALESCE(f.d1_history_session_count, 20)
               FROM unnest(%s::date[]) AS s(d)
               JOIN LATERAL (
                   SELECT d1_history_session_count
                   FROM stock.source_d1_structure_day_facts
                   WHERE target_session = s.d
                   LIMIT 1
               ) f ON TRUE""",
            (d1_candidate_days,),
        )
        for d1_day, d1_win in cursor.fetchall():
            d1_idx = sess_index.get(d1_day)
            if d1_idx is None:
                continue
            win_start_idx = max(0, d1_idx - int(d1_win) + 1)
            win_start = official_sessions[win_start_idx]
            if any(win_start <= ch <= d1_day for ch in d1_ref_days):
                d1_sessions.add(d1_day)

    d0_focus_sessions = set(profile_sessions) | set(cs_sessions)
    participation_sessions = set(profile_sessions) | set(breadth_sessions)

    limit_pl_deleted_days: set[date] = set()
    if raw_changed_set and streak_min_day is not None:
        # 连板天数为跨日递推状态机：仅凭已存业务键清理 >= streak_min_day 的全部已存行（含晚于 cutoff），不读截止外行情。
        cursor.execute(
            """DELETE FROM stock.source_limit_up_streak_day_facts
               WHERE target_session >= %s
                 AND (%s::text[] IS NULL OR source_symbol = ANY(%s::text[]))
               RETURNING target_session""",
            (streak_min_day, symbol_list or None, symbol_list or None),
        )
        streak_rows = cursor.fetchall()
        streak_days = {row[0] for row in streak_rows if type(row[0]) is date}
        if streak_days:
            limit_pl_deleted_days.update(streak_days)
        _mark(
            "stock.source_limit_up_streak_day_facts",
            streak_days | raw_changed_set,
            len(streak_rows),
            actual_deleted_days=streak_days,
        )
        pl_target_days = set(price_limit_sessions)
        max_raw_day = max(raw_changed_set)
        if max_raw_day >= calendar_ceiling or cutoff in raw_changed_set:
            cursor.execute(
                """SELECT min(target_session)
                   FROM stock.source_price_limit_day_facts
                   WHERE target_session > %s""",
                (max_raw_day,),
            )
            next_pl_row = cursor.fetchone()
            if next_pl_row is not None and type(next_pl_row[0]) is date:
                pl_target_days.add(next_pl_row[0])
        pl_list = sorted(pl_target_days)
        cursor.execute(
            """DELETE FROM stock.source_price_limit_day_facts
               WHERE target_session = ANY(%s::date[])
                 AND (%s::text[] IS NULL OR source_symbol = ANY(%s::text[]))
               RETURNING target_session""",
            (pl_list, symbol_list or None, symbol_list or None),
        )
        pl_rows = cursor.fetchall()
        pl_days = {row[0] for row in pl_rows if type(row[0]) is date}
        if pl_days:
            limit_pl_deleted_days.update(pl_days)
        _mark(
            "stock.source_price_limit_day_facts",
            pl_days | pl_target_days,
            len(pl_rows),
            actual_deleted_days=pl_days,
        )

    cs_list = sorted(cs_sessions)
    if cs_list:
        cursor.execute(
            """WITH del AS (
                   DELETE FROM stock.source_cross_section_endpoints
                   WHERE target_session = ANY(%s::date[])
                   RETURNING target_session
               )
               SELECT target_session, count(*)::bigint FROM del GROUP BY target_session""",
            (cs_list,),
        )
        cse_agg = cursor.fetchall()
        cse_days = {row[0] for row in cse_agg if type(row[0]) is date}
        _mark(
            "stock.source_cross_section_endpoints",
            cse_days | cs_sessions,
            sum(int(row[1]) for row in cse_agg),
            actual_deleted_days=cse_days,
        )
        csd_days: set[date] = set()
        csd_deleted_total = 0
        for cs_day in cs_list:
            cursor.execute(
                """DELETE FROM stock.source_cross_section_day_facts
                   WHERE target_session = %s""",
                (cs_day,),
            )
            if cursor.rowcount:
                csd_days.add(cs_day)
                csd_deleted_total += int(cursor.rowcount)
        _mark(
            "stock.source_cross_section_day_facts",
            csd_days | cs_sessions,
            csd_deleted_total,
            actual_deleted_days=csd_days,
        )

    br_list = sorted(breadth_sessions)
    if br_list:
        cursor.execute(
            """DELETE FROM stock.source_market_breadth_change_days
               WHERE target_session = ANY(%s::date[])
                  OR before_session = ANY(%s::date[])
               RETURNING target_session""",
            (br_list, br_list),
        )
        mbc_rows = cursor.fetchall()
        mbc_days = {row[0] for row in mbc_rows if type(row[0]) is date}
        _mark(
            "stock.source_market_breadth_change_days",
            breadth_sessions,
            len(mbc_rows),
            actual_deleted_days=mbc_days,
        )
        cursor.execute(
            """DELETE FROM stock.source_market_breadth_symbols s
               USING stock.source_market_breadth_days d
               WHERE s.breadth_day_id = d.id AND d.target_session = ANY(%s::date[])
               RETURNING d.target_session""",
            (br_list,),
        )
        mbs_rows = cursor.fetchall()
        mbs_days = {row[0] for row in mbs_rows if type(row[0]) is date}
        _mark(
            "stock.source_market_breadth_symbols",
            breadth_sessions,
            len(mbs_rows),
            actual_deleted_days=mbs_days,
        )
        cursor.execute(
            """DELETE FROM stock.source_market_breadth_days
               WHERE target_session = ANY(%s::date[])
               RETURNING target_session""",
            (br_list,),
        )
        bd_rows = cursor.fetchall()
        bd_days = {row[0] for row in bd_rows if type(row[0]) is date}
        _mark(
            "stock.source_market_breadth_days",
            bd_days | breadth_sessions,
            len(bd_rows),
            actual_deleted_days=bd_days,
        )
        cursor.execute(
            """DELETE FROM stock.r03_formal_market_breadth_facts
               WHERE trade_date = ANY(%s::date[])
               RETURNING trade_date""",
            (br_list,),
        )
        formal_br_rows = cursor.fetchall()
        formal_br_days = sorted(
            {row[0] for row in formal_br_rows if type(row[0]) is date}
        )
        _mark(
            "stock.r03_formal_market_breadth_facts",
            set(formal_br_days) | breadth_sessions,
            len(formal_br_rows),
            actual_deleted_days=formal_br_days,
        )
        if formal_br_days:
            env_del, _env_inv, deleted_env_days = (
                _cascade_invalidate_market_environment_for_formal_breadth(
                    cursor,
                    deleted_formal_sessions=formal_br_days,
                    cutoff=cutoff,
                    current_job_id=current_job_id,
                    error_code="UPSTREAM_SOURCE_CHANGED",
                    return_sessions=True,
                )
            )
            if env_del:
                _mark(
                    "stock.source_market_environment_day_facts",
                    deleted_env_days,
                    env_del,
                    actual_deleted_days=deleted_env_days,
                )

    part_list = sorted(participation_sessions)
    if part_list:
        cursor.execute(
            """DELETE FROM stock.source_market_participation_unknown_reasons r
               USING stock.source_market_participation_days d
               WHERE r.participation_day_id = d.id AND d.target_session = ANY(%s::date[])""",
            (part_list,),
        )
        cursor.execute(
            """DELETE FROM stock.source_market_participation_days
               WHERE target_session = ANY(%s::date[])
               RETURNING target_session""",
            (part_list,),
        )
        part_rows = cursor.fetchall()
        part_days = {row[0] for row in part_rows if type(row[0]) is date}
        _mark(
            "stock.source_market_participation_days",
            part_days | participation_sessions,
            len(part_rows),
            actual_deleted_days=part_days,
        )

    if effective_business_preserve is not None:
        d0_focus_sessions = {
            d for d in d0_focus_sessions if d >= effective_business_preserve
        }
        d1_sessions = {d for d in d1_sessions if d >= effective_business_preserve}
        if effective_business_preserve <= calendar_ceiling:
            d0_focus_sessions.add(effective_business_preserve)
            d1_sessions.add(effective_business_preserve)
    d0_list = sorted(d0_focus_sessions)
    d1_list = sorted(d1_sessions)

    def _delete_unprotected_rule_evaluations_by_days(
        days: Sequence[date],
    ) -> tuple[int, set[date]]:
        """按单交易日分批删除未被保护外键引用的规则评估行，避免跨多日单句外键检查超时。"""
        total_deleted = 0
        deleted_days: set[date] = set()
        cs_set = set(cs_list)
        for day in days:
            if day in cs_set or not symbol_list:
                cursor.execute(
                    """DELETE FROM stock.source_rule_evaluations r
                       WHERE r.target_session = %s
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_enrollments e
                             WHERE e.rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_enrollments e
                             WHERE e.previous_rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_t0_early_observation_facts t
                             WHERE t.rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_observation_segment_days s
                             WHERE s.anchor_rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_observation_segment_days s
                             WHERE s.evidence_rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_rps_pulse_t0_change_facts p
                             WHERE p.rule_fact_id = r.id
                         )""",
                    (day,),
                )
            else:
                cursor.execute(
                    """DELETE FROM stock.source_rule_evaluations r
                       WHERE r.target_session = %s
                         AND r.source_symbol = ANY(%s::text[])
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_enrollments e
                             WHERE e.rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_enrollments e
                             WHERE e.previous_rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_t0_early_observation_facts t
                             WHERE t.rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_observation_segment_days s
                             WHERE s.anchor_rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_research_observation_segment_days s
                             WHERE s.evidence_rule_fact_id = r.id
                         )
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.source_rps_pulse_t0_change_facts p
                             WHERE p.rule_fact_id = r.id
                         )""",
                    (day, symbol_list),
                )
            if cursor.rowcount:
                total_deleted += int(cursor.rowcount)
                deleted_days.add(day)
        return total_deleted, deleted_days

    if d0_list:
        d0_adm_deleted = 0
        d0_adm_days: set[date] = set()
        for d0_day in d0_list:
            cursor.execute(
                """DELETE FROM stock.source_d0_formal_admission_day_facts
                   WHERE target_session = %s
                     AND (
                         target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR source_symbol = ANY(%s::text[])
                     )""",
                (d0_day, cs_list, symbol_list or None, symbol_list or None),
            )
            if cursor.rowcount:
                d0_adm_deleted += int(cursor.rowcount)
                d0_adm_days.add(d0_day)
        _mark(
            "stock.source_d0_formal_admission_day_facts",
            d0_focus_sessions,
            d0_adm_deleted,
            actual_deleted_days=d0_adm_days,
        )
        re_deleted, re_deleted_days = _delete_unprotected_rule_evaluations_by_days(
            d0_list
        )
        _mark(
            "stock.source_rule_evaluations",
            d0_focus_sessions,
            re_deleted,
            actual_deleted_days=re_deleted_days,
        )

    if d1_list:
        d1_ma_deleted = 0
        d1_ma_days: set[date] = set()
        d1_struct_deleted = 0
        d1_struct_days: set[date] = set()
        d1_obs_deleted = 0
        d1_obs_days: set[date] = set()
        for d1_day in d1_list:
            d1_syms_for_day = (
                early_non_pure_symbols
                if (
                    is_mixed_rebase_batch
                    and earliest_pure_ev_opt is not None
                    and d1_day < earliest_pure_ev_opt
                )
                else symbol_list
            )
            cursor.execute(
                """DELETE FROM stock.source_d1_material_anchor_day_facts a
                   USING stock.source_d1_structure_day_facts d
                   WHERE a.d1_structure_id = d.id AND d.target_session = %s
                     AND (
                         d.target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR d.source_symbol = ANY(%s::text[])
                     )""",
                (d1_day, cs_list, d1_syms_for_day or None, d1_syms_for_day or None),
            )
            if cursor.rowcount:
                d1_ma_deleted += int(cursor.rowcount)
                d1_ma_days.add(d1_day)
            cursor.execute(
                """DELETE FROM stock.source_d1_structure_day_facts
                   WHERE target_session = %s
                     AND (
                         target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR source_symbol = ANY(%s::text[])
                     )""",
                (d1_day, cs_list, d1_syms_for_day or None, d1_syms_for_day or None),
            )
            if cursor.rowcount:
                d1_struct_deleted += int(cursor.rowcount)
                d1_struct_days.add(d1_day)
            cursor.execute(
                """DELETE FROM stock.source_d1_anchor_day_observations
                   WHERE target_session = %s
                     AND (
                         target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR source_symbol = ANY(%s::text[])
                     )""",
                (d1_day, cs_list, d1_syms_for_day or None, d1_syms_for_day or None),
            )
            if cursor.rowcount:
                d1_obs_deleted += int(cursor.rowcount)
                d1_obs_days.add(d1_day)
        _mark(
            "stock.source_d1_material_anchor_day_facts",
            d1_sessions,
            d1_ma_deleted,
            actual_deleted_days=d1_ma_days,
        )
        _mark(
            "stock.source_d1_structure_day_facts",
            d1_sessions,
            d1_struct_deleted,
            actual_deleted_days=d1_struct_days,
        )
        # E04：补齐 source_d1_anchor_day_observations 删除统计与重算日期标记
        _mark(
            "stock.source_d1_anchor_day_observations",
            d1_sessions,
            d1_obs_deleted,
            actual_deleted_days=d1_obs_days,
        )
        cursor.execute(
            """DELETE FROM stock.source_d1_anchors a
               WHERE a.created_session = ANY(%s::date[])
                 AND (
                     %s::date IS NULL
                     OR a.created_session >= %s
                     OR (%s::text[] IS NOT NULL AND a.source_symbol = ANY(%s::text[]))
                 )
                 AND NOT EXISTS (
                     SELECT 1 FROM stock.source_d1_anchor_day_observations o
                     WHERE o.anchor_id = a.id
                 )""",
            (
                d1_list,
                effective_frozen_evidence,
                effective_frozen_evidence,
                true_non_prop_list or None,
                true_non_prop_list or None,
            ),
        )

    r04_affected = sorted(set(d0_list) | set(d1_list))
    if effective_business_preserve is not None:
        r04_affected = [d for d in r04_affected if d >= effective_business_preserve]
        if effective_business_preserve <= calendar_ceiling:
            r04_affected = sorted(set(r04_affected) | {effective_business_preserve})
    if r04_affected:
        r04_min_day = min(r04_affected)
        cursor.execute(
            """SELECT DISTINCT session_date FROM stock.d2_episode_day_states
               WHERE session_date >= %s""",
            (r04_min_day,),
        )
        d2_existing_days = {row[0] for row in cursor.fetchall()}
        r04_max_day = max(d2_existing_days | set(r04_affected) | {cutoff})
        d2_del_days = sorted(d2_existing_days | set(r04_affected))
        for tbl, date_col in (
            ("stock.d0_parent_scenario_detail_facts", "target_session"),
            ("stock.stock_near_miss_day_facts", "target_session"),
            ("stock.stock_radar_day_events", "target_session"),
            ("stock.stock_priority_day_facts", "target_session"),
            ("stock.stock_risk_day_facts", "target_session"),
            ("stock.d2_primary_episode_day_facts", "session_date"),
            ("stock.d2_episode_day_states", "session_date"),
            ("stock.d2_parent_peak_events", "peak_session"),
        ):
            cursor.execute(
                f"DELETE FROM {tbl} WHERE {date_col} >= %s AND {date_col} <= %s RETURNING {date_col}",
                (r04_min_day, r04_max_day),
            )
            del_rows_d2 = cursor.fetchall()
            del_days_d2 = {row[0] for row in del_rows_d2 if type(row[0]) is date}
            _mark(
                tbl,
                d2_del_days if tbl != "stock.d2_parent_peak_events" else del_days_d2,
                len(del_rows_d2),
                actual_deleted_days=del_days_d2,
            )
        cursor.execute(
            """DELETE FROM stock.source_d0_formal_admission_day_facts
               WHERE target_session >= %s AND target_session <= %s
                 AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
               RETURNING target_session""",
            (r04_min_day, r04_max_day),
        )
        d0_adm_r04_rows = cursor.fetchall()
        d0_adm_r04_days = {r[0] for r in d0_adm_r04_rows if type(r[0]) is date}
        if d0_adm_r04_rows or d2_del_days:
            _mark(
                "stock.source_d0_formal_admission_day_facts",
                d0_adm_r04_days | set(d2_del_days),
                len(d0_adm_r04_rows),
                actual_deleted_days=d0_adm_r04_days,
            )
        cursor.execute(
            """DELETE FROM stock.formal_focus_episode_day_facts
               WHERE target_session=ANY(%s::date[])
               RETURNING target_session""",
            (d2_del_days,),
        )
        ff_rows = cursor.fetchall()
        _mark(
            "stock.formal_focus_episode_day_facts",
            d2_del_days,
            len(ff_rows),
            actual_deleted_days={r[0] for r in ff_rows if type(r[0]) is date},
        )
        cursor.execute(
            """DELETE FROM stock.source_d0_scenario_day_facts
               WHERE target_session >= %s AND target_session <= %s
                 AND scenario IN ('STRONG_PULLBACK', 'TREND_CONTINUE')
               RETURNING target_session""",
            (r04_min_day, r04_max_day),
        )
        d0_scen_r04_rows = cursor.fetchall()
        d0_scen_r04_days = {r[0] for r in d0_scen_r04_rows if type(r[0]) is date}
        if d0_scen_r04_rows or d2_del_days:
            _mark(
                "stock.source_d0_scenario_day_facts",
                d0_scen_r04_days | set(d2_del_days),
                len(d0_scen_r04_rows),
                actual_deleted_days=d0_scen_r04_days,
            )
        cursor.execute(
            """DELETE FROM stock.d2_episodes e
               WHERE e.birth_session >= %s AND e.birth_session <= %s
                 AND (
                     %s::date IS NULL
                     OR e.birth_session >= %s
                     OR (
                         %s::text[] IS NOT NULL
                         AND e.entity_type = 'STOCK'
                         AND e.entity_id = ANY(%s::text[])
                     )
                 )
                 AND NOT EXISTS (
                     SELECT 1 FROM stock.d2_episode_day_states s
                     WHERE s.episode_id = e.episode_id
                 )
               RETURNING e.birth_session""",
            (
                r04_min_day,
                r04_max_day,
                effective_frozen_evidence,
                effective_frozen_evidence,
                true_non_prop_list or None,
                true_non_prop_list or None,
            ),
        )
        d2_ep_rows = cursor.fetchall()
        if d2_ep_rows:
            d2_ep_days = {r[0] for r in d2_ep_rows if type(r[0]) is date}
            _mark(
                "stock.d2_episodes",
                d2_ep_days,
                len(d2_ep_rows),
                actual_deleted_days=d2_ep_days,
            )

    if d0_list:
        cursor.execute(
            """WITH RECURSIVE seed_enrollments AS (
                   SELECT e.id, d.target_session
                   FROM stock.source_research_enrollments e
                   JOIN stock.source_d0_launch_day_facts d
                     ON (e.d0_fact_id = d.id OR e.adjacent_d0_fact_id = d.id)
                   WHERE d.target_session = ANY(%s::date[])
                     AND (
                         d.target_session = ANY(%s::date[])
                         OR %s::date IS NULL
                         OR d.target_session >= %s
                         OR (%s::text[] IS NOT NULL AND d.source_symbol = ANY(%s::text[]))
                     )
                     AND (
                         d.target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR d.source_symbol = ANY(%s::text[])
                     )
                   UNION
                   SELECT child.id, parent.target_session
                   FROM stock.source_research_enrollments child
                   JOIN seed_enrollments parent
                     ON child.parent_enrollment_id = parent.id
               )
               SELECT id, target_session FROM seed_enrollments""",
            (
                d0_list,
                cs_list,
                effective_frozen_evidence,
                effective_frozen_evidence,
                true_non_prop_list or None,
                true_non_prop_list or None,
                cs_list,
                symbol_list or None,
                symbol_list or None,
            ),
        )
        enr_seed_rows = cursor.fetchall()
        enrollment_ids = sorted({int(row[0]) for row in enr_seed_rows})
        enrollment_seed_days = {row[1] for row in enr_seed_rows if type(row[1]) is date}
        if enrollment_ids:
            cursor.execute(
                """DELETE FROM stock.source_rps_pulse_t0_change_facts
                   WHERE enrollment_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (enrollment_ids,),
            )
            rps_t0_rows = cursor.fetchall()
            _mark(
                "stock.source_rps_pulse_t0_change_facts",
                d0_focus_sessions,
                len(rps_t0_rows),
                actual_deleted_days={r[0] for r in rps_t0_rows if type(r[0]) is date},
            )
            cursor.execute(
                """DELETE FROM stock.source_research_observation_segment_days
                   WHERE source_enrollment_id = ANY(%s::bigint[])
                      OR parent_enrollment_id = ANY(%s::bigint[])
                      OR linked_enrollment_id = ANY(%s::bigint[])
                   RETURNING observation_session""",
                (enrollment_ids, enrollment_ids, enrollment_ids),
            )
            seg_rows = cursor.fetchall()
            _mark(
                "stock.source_research_observation_segment_days",
                d0_focus_sessions,
                len(seg_rows),
                actual_deleted_days={r[0] for r in seg_rows if type(r[0]) is date},
            )
            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts
                   WHERE enrollment_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (enrollment_ids,),
            )
            early_rows = cursor.fetchall()
            _mark(
                "stock.source_t0_early_observation_facts",
                d0_focus_sessions,
                len(early_rows),
                actual_deleted_days={r[0] for r in early_rows if type(r[0]) is date},
            )
            cursor.execute(
                """DELETE FROM stock.source_research_enrollments
                   WHERE id = ANY(%s::bigint[])""",
                (enrollment_ids,),
            )
            enr_del_cnt = int(cursor.rowcount or 0)
            _mark(
                "stock.source_research_enrollments",
                d0_focus_sessions,
                enr_del_cnt,
                actual_deleted_days=enrollment_seed_days if enr_del_cnt else (),
            )
        cursor.execute(
            """SELECT d.id
               FROM stock.source_d0_launch_day_facts d
               WHERE d.target_session = ANY(%s::date[])
                 AND (
                     d.target_session = ANY(%s::date[])
                     OR %s::text[] IS NULL
                     OR d.source_symbol = ANY(%s::text[])
                 )""",
            (d0_list, cs_list, symbol_list or None, symbol_list or None),
        )
        d0_fact_ids = [int(row[0]) for row in cursor.fetchall()]
        early_d0_rows: list[Any] = []
        if d0_fact_ids:
            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts
                   WHERE d0_fact_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (d0_fact_ids,),
            )
            early_d0_rows = cursor.fetchall()
        _mark(
            "stock.source_t0_early_observation_facts",
            d0_focus_sessions,
            len(early_d0_rows),
            actual_deleted_days={r[0] for r in early_d0_rows if type(r[0]) is date},
        )
        re2_deleted, re2_deleted_days = _delete_unprotected_rule_evaluations_by_days(
            d0_list
        )
        if re2_deleted:
            _mark(
                "stock.source_rule_evaluations",
                d0_focus_sessions,
                re2_deleted,
                actual_deleted_days=re2_deleted_days,
            )
        d0l_deleted = 0
        d0l_deleted_days: set[date] = set()
        for d0_day in d0_list:
            cursor.execute(
                """DELETE FROM stock.source_d0_launch_day_facts d
                   WHERE d.target_session = %s
                     AND (
                         d.target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR d.source_symbol = ANY(%s::text[])
                     )
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.source_research_enrollments e
                         WHERE e.d0_fact_id = d.id
                     )
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.source_research_enrollments e
                         WHERE e.adjacent_d0_fact_id = d.id
                     )""",
                (d0_day, cs_list, symbol_list or None, symbol_list or None),
            )
            if cursor.rowcount:
                d0l_deleted += int(cursor.rowcount)
                d0l_deleted_days.add(d0_day)
        _mark(
            "stock.source_d0_launch_day_facts",
            d0_focus_sessions,
            d0l_deleted,
            actual_deleted_days=d0l_deleted_days,
        )
        cursor.execute(
            """SELECT s.id
               FROM stock.source_pool_seed_day_facts s
               WHERE s.target_session = ANY(%s::date[])
                 AND (
                     s.target_session = ANY(%s::date[])
                     OR %s::text[] IS NULL
                     OR s.source_symbol = ANY(%s::text[])
                 )""",
            (d0_list, cs_list, symbol_list or None, symbol_list or None),
        )
        seed_ids = [int(row[0]) for row in cursor.fetchall()]
        if seed_ids:
            cursor.execute(
                """DELETE FROM stock.source_rps_pulse_t0_change_facts
                   WHERE previous_seed_fact_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (seed_ids,),
            )
            rps_seed_rows = cursor.fetchall()
            cursor.execute(
                """DELETE FROM stock.source_t0_early_observation_facts
                   WHERE seed_fact_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (seed_ids,),
            )
            early_seed_rows = cursor.fetchall()
            cursor.execute(
                """DELETE FROM stock.source_d0_formal_admission_day_facts
                   WHERE seed_fact_id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (seed_ids,),
            )
            adm_seed_rows = cursor.fetchall()
            cursor.execute(
                """DELETE FROM stock.source_pool_seed_day_facts
                   WHERE id = ANY(%s::bigint[])
                   RETURNING target_session""",
                (seed_ids,),
            )
            seed_del_rows = cursor.fetchall()
        else:
            rps_seed_rows = []
            early_seed_rows = []
            adm_seed_rows = []
            seed_del_rows = []
        _mark(
            "stock.source_rps_pulse_t0_change_facts",
            d0_focus_sessions,
            len(rps_seed_rows),
            actual_deleted_days={r[0] for r in rps_seed_rows if type(r[0]) is date},
        )
        _mark(
            "stock.source_t0_early_observation_facts",
            d0_focus_sessions,
            len(early_seed_rows),
            actual_deleted_days={r[0] for r in early_seed_rows if type(r[0]) is date},
        )
        _mark(
            "stock.source_d0_formal_admission_day_facts",
            d0_focus_sessions,
            len(adm_seed_rows),
            actual_deleted_days={r[0] for r in adm_seed_rows if type(r[0]) is date},
        )
        _mark(
            "stock.source_pool_seed_day_facts",
            d0_focus_sessions,
            len(seed_del_rows),
            actual_deleted_days={r[0] for r in seed_del_rows if type(r[0]) is date},
        )
        pulse_cand_days = (
            {r[0] for r in seed_del_rows if type(r[0]) is date}
            if ex_dividend_targeted
            else set(d0_focus_sessions)
        )
        if pulse_cand_days:
            cursor.execute(
                """SELECT DISTINCT target_session
                   FROM stock.source_sector_cross_period_pulse_facts
                   WHERE target_session = ANY(%s::date[])""",
                (sorted(pulse_cand_days),),
            )
            pulse_affected_days = {
                r[0] for r in cursor.fetchall() if type(r[0]) is date
            }
            if pulse_affected_days:
                _mark(
                    "stock.source_sector_cross_period_pulse_facts",
                    pulse_affected_days,
                    0,
                    actual_deleted_days=pulse_affected_days,
                )
        d0s_del_total = 0
        d0s_del_days: set[date] = set()
        for d0_day in d0_list:
            cursor.execute(
                """DELETE FROM stock.source_d0_scenario_day_facts
                   WHERE target_session = %s
                     AND (
                         target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR source_symbol = ANY(%s::text[])
                     )""",
                (d0_day, cs_list, symbol_list or None, symbol_list or None),
            )
            if cursor.rowcount:
                d0s_del_total += int(cursor.rowcount)
                d0s_del_days.add(d0_day)
        _mark(
            "stock.source_d0_scenario_day_facts",
            d0_focus_sessions,
            d0s_del_total,
            actual_deleted_days=d0s_del_days,
        )

    prof_list = sorted(profile_sessions)
    if prof_list:
        prof_days: set[date] = set()
        prof_deleted_total = 0
        for prof_day in prof_list:
            prof_syms_for_day = (
                early_non_pure_symbols
                if (
                    is_mixed_rebase_batch
                    and earliest_pure_ev_opt is not None
                    and prof_day < earliest_pure_ev_opt
                )
                else symbol_list
            )
            cursor.execute(
                """DELETE FROM stock.source_symbol_price_profiles
                   WHERE target_session = %s
                     AND (
                         target_session = ANY(%s::date[])
                         OR %s::text[] IS NULL
                         OR source_symbol = ANY(%s::text[])
                     )""",
                (
                    prof_day,
                    cs_list,
                    prof_syms_for_day or None,
                    prof_syms_for_day or None,
                ),
            )
            if cursor.rowcount:
                prof_days.add(prof_day)
                prof_deleted_total += int(cursor.rowcount)
        _mark(
            "stock.source_symbol_price_profiles",
            prof_days | profile_sessions,
            prof_deleted_total,
            actual_deleted_days=prof_days,
        )

    # E08 & C01：Formal T0 与跨除权日前瞻/共享基准/M5 对照组精准失效
    downstream_stats_pairs: set[tuple[date, int]] = set()
    if changed_set:
        first_changed_session = (
            effective_business_preserve
            if effective_business_preserve is not None
            else min(changed_set)
        )
        cursor.execute(
            """SELECT target_session FROM stock.formal_cohort_evaluations
               WHERE target_session >= %s
               UNION SELECT target_session FROM stock.formal_cohort_event_subrows
               WHERE target_session >= %s
               UNION SELECT t0_session FROM stock.formal_research_observations
               WHERE t0_session >= %s
               UNION SELECT t0_session FROM stock.formal_forward_benchmark_members
               WHERE t0_session >= %s
               UNION SELECT t0_session FROM stock.formal_forward_target_outcomes
               WHERE t0_session >= %s
               UNION SELECT t0_session FROM stock.formal_forward_benchmarks
               WHERE t0_session >= %s
               UNION SELECT t0_session FROM stock.formal_m5_matched_controls
               WHERE t0_session >= %s
               UNION SELECT t0_session FROM stock.formal_structure_first_events
               WHERE t0_session >= %s
               UNION SELECT ob.t0_session FROM stock.formal_m5_control_outcomes o
               JOIN stock.formal_research_observations ob ON ob.id=o.observation_id
               WHERE ob.t0_session >= %s
               ORDER BY 1""",
            (first_changed_session,) * 9,
        )
        full_t0_seed = (
            {d for d in changed_set if d >= first_changed_session}
            if effective_business_preserve is not None
            else set(changed_set)
        )
        t0_changed = sorted(full_t0_seed | {row[0] for row in cursor.fetchall()})
        cursor.execute(
            """SELECT DISTINCT target_session
               FROM stock.data_job_progress
               WHERE target_session >= %s
                 AND business_table=ANY(%s::text[])
                 AND status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
               ORDER BY target_session""",
            (
                first_changed_session,
                [
                    "stock.formal_cohort_evaluations",
                    "stock.formal_cohort_event_subrows",
                    "stock.formal_research_observations",
                    "stock.formal_forward_benchmark_members",
                    "stock.formal_forward_target_outcomes",
                    "stock.formal_forward_benchmarks",
                    "stock.formal_m5_matched_controls",
                    "stock.formal_m5_control_outcomes",
                    "stock.formal_structure_first_events",
                ],
            ),
        )
        t0_changed = sorted(set(t0_changed) | {row[0] for row in cursor.fetchall()})
        t0_changed_set = set(t0_changed)
        cursor.execute(
            """SELECT DISTINCT id,t0_session
               FROM stock.formal_research_observations
               WHERE t0_session=ANY(%s::date[]) ORDER BY t0_session,id""",
            (t0_changed,),
        )
        changed_t0_observations = cursor.fetchall()
        observation_ids_by_t0: dict[date, list[int]] = {}
        for observation_id, t0_session in changed_t0_observations:
            observation_ids_by_t0.setdefault(t0_session, []).append(int(observation_id))

        for t0_session in t0_changed:
            in_frozen_window = (
                effective_frozen_evidence is not None
                and t0_session < effective_frozen_evidence
            )
            preserve_birth_only = in_frozen_window and not true_non_prop_list
            partial_preserve_birth = in_frozen_window and bool(true_non_prop_list)
            observation_ids = observation_ids_by_t0.get(t0_session, [])
            if observation_ids:
                obs_del_tables: list[tuple[str, str]] = [
                    (
                        "stock.formal_structure_first_events",
                        "DELETE FROM stock.formal_structure_first_events WHERE observation_id=ANY(%s::bigint[])",
                    ),
                    (
                        "stock.formal_m5_control_outcomes",
                        "DELETE FROM stock.formal_m5_control_outcomes WHERE observation_id=ANY(%s::bigint[])",
                    ),
                    (
                        "stock.formal_forward_target_outcomes",
                        "DELETE FROM stock.formal_forward_target_outcomes WHERE observation_id=ANY(%s::bigint[])",
                    ),
                ]
                if not preserve_birth_only and not partial_preserve_birth:
                    obs_del_tables.insert(
                        2,
                        (
                            "stock.formal_m5_matched_controls",
                            """DELETE FROM stock.formal_m5_matched_controls mc
                               USING stock.formal_research_observations o
                               WHERE mc.observation_id = o.id
                                 AND mc.observation_id = ANY(%s::bigint[])
                                 AND o.time_lane = 'H'""",
                        ),
                    )
                for table, query in obs_del_tables:
                    cursor.execute(query, (observation_ids,))
                    _mark(
                        table,
                        [t0_session],
                        cursor.rowcount,
                        actual_deleted_days=[t0_session] if cursor.rowcount else [],
                    )
                if partial_preserve_birth:
                    # G02：仅删除观察主体本身属于真实非比例修订股且为可重算 H 通道的 M5 对照组，
                    # 严禁按 mc.control_symbol 删除未受损目标股固定对照组中的单个成员（避免制造坏组触发全组重选）。
                    # 受影响目标股的 M5 收益已由上方 formal_m5_control_outcomes 精准失效，按一致 QFQ 重算。
                    cursor.execute(
                        """DELETE FROM stock.formal_m5_matched_controls mc
                           USING stock.formal_research_observations o
                           WHERE mc.observation_id = o.id
                             AND mc.observation_id = ANY(%s::bigint[])
                             AND o.time_lane = 'H'
                             AND (
                                 o.source_symbol = ANY(%s::text[])
                                 OR (o.entity_type = 'STOCK' AND o.entity_id = ANY(%s::text[]))
                             )""",
                        (observation_ids, true_non_prop_list, true_non_prop_list),
                    )
                    _mark(
                        "stock.formal_m5_matched_controls",
                        [t0_session],
                        cursor.rowcount,
                        actual_deleted_days=[t0_session] if cursor.rowcount else [],
                    )
            cursor.execute(
                """DELETE FROM stock.formal_cohort_event_subrows
                   WHERE target_session=%s RETURNING target_session""",
                (t0_session,),
            )
            cursor.fetchall()
            _mark(
                "stock.formal_cohort_event_subrows",
                [t0_session],
                cursor.rowcount,
                actual_deleted_days=[t0_session] if cursor.rowcount else [],
            )
            cursor.execute(
                """DELETE FROM stock.formal_cohort_evaluations
                   WHERE target_session=%s
                   RETURNING rule_id, entity_type, entity_id""",
                (t0_session,),
            )
            deleted_raw_eval_rows = cursor.fetchall()
            _mark(
                "stock.formal_cohort_evaluations",
                [t0_session],
                len(deleted_raw_eval_rows),
                actual_deleted_days=[t0_session] if deleted_raw_eval_rows else [],
            )
            deleted_raw_stock_pairs = [
                (str(row[0]), str(row[2]))
                for row in deleted_raw_eval_rows
                if str(row[1]) == "STOCK"
            ]
            if deleted_raw_stock_pairs:
                from stock_a.storage.postgres.formal_cohort import (
                    invalidate_prior_m5_clean_outcomes_in_cursor,
                )

                prior_clean_deleted = invalidate_prior_m5_clean_outcomes_in_cursor(
                    cursor,
                    changed_session=t0_session,
                    rule_entity_pairs=deleted_raw_stock_pairs,
                )
                for prior_t0, deleted_cnt in prior_clean_deleted.items():
                    _mark(
                        "stock.formal_m5_control_outcomes",
                        [prior_t0],
                        deleted_cnt,
                        actual_deleted_days=[prior_t0] if deleted_cnt else [],
                    )
            if partial_preserve_birth:
                # G01/G02：混合批次下仅删除真实非比例修订股可重算 H 通道观察，
                # 严禁删除真实实时/迟采 L/LATE 出生观察，同时保护无关股与严格纯比例股真实 T0 身份。
                cursor.execute(
                    """DELETE FROM stock.formal_research_observations
                       WHERE t0_session=%s
                         AND time_lane='H'
                         AND (
                             source_symbol = ANY(%s::text[])
                             OR (entity_type = 'STOCK' AND entity_id = ANY(%s::text[]))
                         )
                       RETURNING t0_session""",
                    (t0_session, true_non_prop_list, true_non_prop_list),
                )
                cursor.fetchall()
                _mark(
                    "stock.formal_research_observations",
                    [t0_session],
                    cursor.rowcount,
                    actual_deleted_days=[t0_session] if cursor.rowcount else [],
                )
            elif not preserve_birth_only:
                cursor.execute(
                    """DELETE FROM stock.formal_research_observations
                       WHERE t0_session=%s AND time_lane='H' RETURNING t0_session""",
                    (t0_session,),
                )
                cursor.fetchall()
                _mark(
                    "stock.formal_research_observations",
                    [t0_session],
                    cursor.rowcount,
                    actual_deleted_days=[t0_session] if cursor.rowcount else [],
                )
            if preserve_birth_only or partial_preserve_birth:
                from stock_a.storage.postgres.formal_due_completion import (
                    INVALIDATE_BENCHMARK_VALUES,
                )

                cursor.execute(
                    INVALIDATE_BENCHMARK_VALUES
                    + " WHERE b.t0_session=%s AND b.outcome_quality<>'NOT_DUE'",
                    (t0_session,),
                )
                _mark(
                    "stock.formal_forward_benchmarks",
                    [t0_session],
                    cursor.rowcount,
                    actual_deleted_days=[t0_session] if cursor.rowcount else [],
                    is_physical_delete=False,
                )
            else:
                cursor.execute(
                    """DELETE FROM stock.formal_forward_benchmarks
                       WHERE t0_session=%s""",
                    (t0_session,),
                )
                _mark(
                    "stock.formal_forward_benchmarks",
                    [t0_session],
                    cursor.rowcount,
                    actual_deleted_days=[t0_session] if cursor.rowcount else [],
                )
            if not preserve_birth_only and not partial_preserve_birth:
                # G02：冻结窗口内及存在 L/LATE 真实冻结观察时保护全部共享基准及板块/轮动 SELF_BASKET 的完整冻结成员与固定权重；
                # 严禁按成分股 source_symbol 挖删 SELF_BASKET 单行成员破坏板块/轮动固定篮子。
                cursor.execute(
                    """DELETE FROM stock.formal_forward_benchmark_members
                       WHERE t0_session=%s
                         AND NOT EXISTS (
                             SELECT 1 FROM stock.formal_research_observations o
                             WHERE o.t0_session=%s AND o.time_lane IN ('L','LATE')
                         )""",
                    (t0_session, t0_session),
                )
                _mark(
                    "stock.formal_forward_benchmark_members",
                    [t0_session],
                    cursor.rowcount,
                    actual_deleted_days=[t0_session] if cursor.rowcount else [],
                )

        if ex_dividend_targeted or is_mixed_rebase_batch:
            # E08：按每股真实事件边界构造严格纯比例股跨界 (sym, t0_session, horizon) 精确集合，
            # 批量清理自身目标、M5 对照组及所有包含除权股的共享基准篮子（按 benchmark_kind 精准键），
            # 严禁删冻结成员/冻结观测/未到期 NOT_DUE/严格早于事件日的成熟结果。
            cross_triples: set[tuple[str, date, int]] = set()
            for sym_u, ev_days in pure_events_by_sym.items():
                for ev_day in ev_days:
                    ev_idx = sess_index.get(ev_day)
                    if ev_idx is None:
                        continue
                    for offset in range(1, 21):
                        t0_idx = ev_idx - offset
                        if t0_idx < 0:
                            break
                        t0_day = official_sessions[t0_idx]
                        if t0_day in t0_changed_set:
                            continue
                        for h_cand in (1, 3, 5, 10, 20):
                            if h_cand < offset:
                                continue
                            ep_idx = t0_idx + h_cand
                            if (
                                ep_idx < len(official_sessions)
                                and official_sessions[ep_idx] <= calendar_ceiling
                            ):
                                cross_triples.add((sym_u, t0_day, h_cand))

            if cross_triples:
                sorted_triples = sorted(cross_triples)
                p_syms = [t[0] for t in sorted_triples]
                p_t0s = [t[1] for t in sorted_triples]
                p_hs = [t[2] for t in sorted_triples]

                # 1) 目标股自身 formal_forward_target_outcomes（批量 JOIN，无逐条查询）
                cursor.execute(
                    """WITH pairs(sym, t0_session, horizon) AS (
                           SELECT * FROM unnest(%s::text[], %s::date[], %s::smallint[])
                       ),
                       target_obs AS (
                           SELECT DISTINCT o.id AS observation_id, p.horizon
                           FROM pairs p
                           JOIN stock.formal_research_observations o
                             ON o.t0_session = p.t0_session
                            AND o.source_symbol = p.sym
                       )
                       DELETE FROM stock.formal_forward_target_outcomes f
                       USING target_obs t
                       WHERE f.observation_id = t.observation_id
                         AND f.horizon = t.horizon
                       RETURNING f.t0_session, f.horizon""",
                    (p_syms, p_t0s, p_hs),
                )
                fto_del = cursor.fetchall()
                if fto_del:
                    fto_days = {r[0] for r in fto_del if type(r[0]) is date}
                    _mark(
                        "stock.formal_forward_target_outcomes",
                        fto_days,
                        len(fto_del),
                        actual_deleted_days=fto_days,
                    )
                    downstream_stats_pairs.update(
                        (r[0], int(r[1])) for r in fto_del if type(r[0]) is date
                    )

                # 2) 目标股自身 formal_structure_first_events
                cursor.execute(
                    """WITH pairs(sym, t0_session, horizon) AS (
                           SELECT * FROM unnest(%s::text[], %s::date[], %s::smallint[])
                       ),
                       target_obs AS (
                           SELECT DISTINCT o.id AS observation_id, p.horizon
                           FROM pairs p
                           JOIN stock.formal_research_observations o
                             ON o.t0_session = p.t0_session
                            AND o.source_symbol = p.sym
                       )
                       DELETE FROM stock.formal_structure_first_events s
                       USING target_obs t
                       WHERE s.observation_id = t.observation_id
                         AND s.horizon = t.horizon
                       RETURNING s.t0_session, s.horizon""",
                    (p_syms, p_t0s, p_hs),
                )
                fsf_del = cursor.fetchall()
                if fsf_del:
                    fsf_days = {r[0] for r in fsf_del if type(r[0]) is date}
                    _mark(
                        "stock.formal_structure_first_events",
                        fsf_days,
                        len(fsf_del),
                        actual_deleted_days=fsf_days,
                    )
                    downstream_stats_pairs.update(
                        (r[0], int(r[1])) for r in fsf_del if type(r[0]) is date
                    )

                # 3) 自身与他股 M5 对照组 formal_m5_control_outcomes（不删冻结 formal_m5_matched_controls）
                cursor.execute(
                    """WITH pairs(sym, t0_session, horizon) AS (
                           SELECT * FROM unnest(%s::text[], %s::date[], %s::smallint[])
                       ),
                       m5_obs AS (
                           SELECT DISTINCT o.id AS observation_id, o.t0_session, p.horizon
                           FROM pairs p
                           JOIN stock.formal_research_observations o
                             ON o.t0_session = p.t0_session
                            AND o.source_symbol = p.sym
                           UNION
                           SELECT DISTINCT mc.observation_id, mc.t0_session, p.horizon
                           FROM pairs p
                           JOIN stock.formal_m5_matched_controls mc
                             ON mc.t0_session = p.t0_session
                            AND mc.control_symbol = p.sym
                       )
                       DELETE FROM stock.formal_m5_control_outcomes co
                       USING m5_obs mo
                       WHERE co.observation_id = mo.observation_id
                         AND co.horizon = mo.horizon
                       RETURNING mo.t0_session, co.horizon""",
                    (p_syms, p_t0s, p_hs),
                )
                m5_del = cursor.fetchall()
                if m5_del:
                    m5_days = {r[0] for r in m5_del if type(r[0]) is date}
                    _mark(
                        "stock.formal_m5_control_outcomes",
                        m5_days,
                        len(m5_del),
                        actual_deleted_days=m5_days,
                    )
                    downstream_stats_pairs.update(
                        (r[0], int(r[1])) for r in m5_del if type(r[0]) is date
                    )

                # 4) 共享基准篮子（MARKET / PRIMARY_INDUSTRY / SUPPORT_CONCEPT / SELF_BASKET）
                #    + 除权股自身目标基准：仅清空结算字段并标 BENCHMARK_INPUT_RESTATED，保留原冻结篮子引用与 NOT_DUE。
                from stock_a.storage.postgres.formal_due_completion import (
                    INVALIDATE_BENCHMARK_VALUES,
                )

                cursor.execute(
                    """WITH pairs(sym, t0_session, horizon) AS (
                           SELECT * FROM unnest(%s::text[], %s::date[], %s::smallint[])
                       ),
                       affected_baskets AS (
                           SELECT DISTINCT m.t0_session, m.benchmark_kind, m.benchmark_ref_id, p.horizon
                           FROM pairs p
                           JOIN stock.formal_forward_benchmark_members m
                             ON m.t0_session = p.t0_session
                            AND m.source_symbol = p.sym
                       ),
                       self_targets AS (
                           SELECT DISTINCT o.t0_session, ('OBS:' || o.id::text) AS target_key, p.horizon
                           FROM pairs p
                           JOIN stock.formal_research_observations o
                             ON o.t0_session = p.t0_session
                            AND o.source_symbol = p.sym
                       )
                       """
                    + INVALIDATE_BENCHMARK_VALUES
                    + """ WHERE b.outcome_quality <> 'NOT_DUE'
                         AND (
                             EXISTS (
                                 SELECT 1 FROM affected_baskets ab
                                 WHERE b.t0_session = ab.t0_session
                                   AND b.benchmark_kind = ab.benchmark_kind
                                   AND b.benchmark_ref_id = ab.benchmark_ref_id
                                   AND b.horizon = ab.horizon
                             )
                             OR EXISTS (
                                 SELECT 1 FROM self_targets st
                                 WHERE b.t0_session = st.t0_session
                                   AND b.target_key = st.target_key
                                   AND b.horizon = st.horizon
                             )
                         )
                       RETURNING b.t0_session, b.horizon""",
                    (p_syms, p_t0s, p_hs),
                )
                ffb_del = cursor.fetchall()
                if ffb_del:
                    ffb_days = {r[0] for r in ffb_del if type(r[0]) is date}
                    _mark(
                        "stock.formal_forward_benchmarks",
                        ffb_days,
                        len(ffb_del),
                        actual_deleted_days=ffb_days,
                        is_physical_delete=False,
                    )
                    downstream_stats_pairs.update(
                        (r[0], int(r[1])) for r in ffb_del if type(r[0]) is date
                    )
        if not ex_dividend_targeted:
            horizon_by_t0: dict[date, set[int]] = {}
            t0_for_endpoint_only: dict[date, set[int]] = {}
            non_pure_fwd_days = (
                sorted(non_pure_changed_set)
                if is_mixed_rebase_batch
                else changed_sorted
            )
            for changed_day in non_pure_fwd_days:
                endpoint_index = sess_index.get(changed_day)
                if endpoint_index is None:
                    continue
                if (
                    effective_business_preserve is not None
                    and changed_day < effective_business_preserve
                ):
                    if changed_day not in t0_changed_set:
                        for h_cand in (1, 3, 5, 10, 20):
                            if endpoint_index + h_cand < len(official_sessions):
                                ep_d = official_sessions[endpoint_index + h_cand]
                                if ep_d <= calendar_ceiling:
                                    t0_for_endpoint_only.setdefault(
                                        changed_day, set()
                                    ).add(h_cand)
                                    horizon_by_t0.setdefault(changed_day, set()).add(
                                        h_cand
                                    )
                for offset in range(1, 21):
                    t0_index = endpoint_index - offset
                    if t0_index < 0:
                        break
                    t0_session = official_sessions[t0_index]
                    if t0_session in t0_changed_set:
                        continue
                    horizon = offset
                    t0_for_endpoint_only.setdefault(t0_session, set()).add(horizon)
                    horizon_by_t0.setdefault(t0_session, set()).update(
                        candidate
                        for candidate in (1, 3, 5, 10, 20)
                        if candidate >= offset
                    )

            for t0_session, horizons_at_t0 in horizon_by_t0.items():
                horizons = sorted(horizons_at_t0)
                endpoint_horizons = sorted(t0_for_endpoint_only.get(t0_session, set()))
                cursor.execute(
                    """SELECT id FROM stock.formal_research_observations
                       WHERE t0_session=%s ORDER BY id""",
                    (t0_session,),
                )
                observation_ids = [int(row[0]) for row in cursor.fetchall()]
                if not observation_ids:
                    continue
                if endpoint_horizons:
                    cursor.execute(
                        """DELETE FROM stock.formal_forward_target_outcomes
                           WHERE observation_id=ANY(%s::bigint[])
                             AND horizon=ANY(%s::smallint[])
                           RETURNING horizon""",
                        (observation_ids, endpoint_horizons),
                    )
                    fto_np_rows = cursor.fetchall()
                    _mark(
                        "stock.formal_forward_target_outcomes",
                        [t0_session],
                        len(fto_np_rows),
                        actual_deleted_days=[t0_session] if fto_np_rows else [],
                    )
                    for (h_val,) in fto_np_rows:
                        downstream_stats_pairs.add((t0_session, int(h_val)))
                    cursor.execute(
                        """DELETE FROM stock.formal_m5_control_outcomes
                           WHERE observation_id=ANY(%s::bigint[])
                             AND horizon=ANY(%s::smallint[])
                           RETURNING horizon""",
                        (observation_ids, endpoint_horizons),
                    )
                    m5_np_rows = cursor.fetchall()
                    _mark(
                        "stock.formal_m5_control_outcomes",
                        [t0_session],
                        len(m5_np_rows),
                        actual_deleted_days=[t0_session] if m5_np_rows else [],
                    )
                    for (h_val,) in m5_np_rows:
                        downstream_stats_pairs.add((t0_session, int(h_val)))
                target_keys = [
                    f"OBS:{observation_id}" for observation_id in observation_ids
                ]
                from stock_a.storage.postgres.formal_due_completion import (
                    INVALIDATE_BENCHMARK_VALUES,
                )

                cursor.execute(
                    INVALIDATE_BENCHMARK_VALUES
                    + """ WHERE b.t0_session=%s AND b.target_key=ANY(%s::text[])
                      AND b.horizon=ANY(%s::smallint[]) AND b.outcome_quality<>'NOT_DUE'
                      RETURNING b.horizon""",
                    (t0_session, target_keys, horizons),
                )
                ffb_np_rows = cursor.fetchall()
                _mark(
                    "stock.formal_forward_benchmarks",
                    [t0_session],
                    len(ffb_np_rows),
                    actual_deleted_days=[t0_session] if ffb_np_rows else [],
                    is_physical_delete=False,
                )
                for (h_val,) in ffb_np_rows:
                    downstream_stats_pairs.add((t0_session, int(h_val)))
                cursor.execute(
                    """DELETE FROM stock.formal_structure_first_events
                       WHERE observation_id=ANY(%s::bigint[])
                         AND horizon=ANY(%s::smallint[])
                       RETURNING horizon""",
                    (observation_ids, horizons),
                )
                fsf_np_rows = cursor.fetchall()
                _mark(
                    "stock.formal_structure_first_events",
                    [t0_session],
                    len(fsf_np_rows),
                    actual_deleted_days=[t0_session] if fsf_np_rows else [],
                )
                for (h_val,) in fsf_np_rows:
                    downstream_stats_pairs.add((t0_session, int(h_val)))

    if symbol_list:
        fwd_rows: list[Any] = []
        fwd_existing_pairs: set[tuple[date, int]] = set()
        if ex_dividend_targeted or is_mixed_rebase_batch:
            ev_pair_syms: list[str] = []
            ev_pair_days: list[date] = []
            for sym_u, evs in sorted(pure_events_by_sym.items()):
                for ev_d in evs:
                    ev_pair_syms.append(sym_u)
                    ev_pair_days.append(ev_d)
            if ev_pair_syms:
                cursor.execute(
                    """WITH ev_pairs(sym, ev_day) AS (
                           SELECT * FROM unnest(%s::text[], %s::date[])
                       )
                       DELETE FROM stock.source_forward_path_facts f
                       USING ev_pairs ep
                       WHERE f.source_symbol = ep.sym
                         AND f.target_session <= ep.ev_day
                         AND ep.ev_day <= f.endpoint_session
                       RETURNING f.target_session, f.horizon""",
                    (ev_pair_syms, ev_pair_days),
                )
                fwd_rows.extend(cursor.fetchall())
        if not ex_dividend_targeted:
            fwd_non_pure_syms = (
                sorted(non_pure_sym_set) if is_mixed_rebase_batch else symbol_list
            )
            fwd_non_pure_days = (
                sorted(non_pure_changed_set)
                if is_mixed_rebase_batch
                else changed_sorted
            )
            if fwd_non_pure_syms and fwd_non_pure_days:
                cursor.execute(
                    """DELETE FROM stock.source_forward_path_facts f
                       WHERE f.source_symbol = ANY(%s::text[])
                         AND EXISTS (
                             SELECT 1
                             FROM unnest(%s::date[]) AS ch(d)
                             WHERE f.target_session <= ch.d
                               AND ch.d <= f.endpoint_session
                         )
                       RETURNING f.target_session, f.horizon""",
                    (fwd_non_pure_syms, fwd_non_pure_days),
                )
                fwd_rows.extend(cursor.fetchall())
                fwd_candidate_t0s: set[date] = set(fwd_non_pure_days)
                for ch_d in fwd_non_pure_days:
                    ch_idx = sess_index.get(ch_d)
                    if ch_idx is None:
                        continue
                    for off in range(1, 21):
                        if ch_idx - off >= 0:
                            fwd_candidate_t0s.add(official_sessions[ch_idx - off])
                if fwd_candidate_t0s:
                    cursor.execute(
                        """SELECT DISTINCT f.target_session, f.horizon
                           FROM stock.source_forward_path_facts f
                           WHERE f.target_session = ANY(%s::date[])
                             AND EXISTS (
                                 SELECT 1
                                 FROM unnest(%s::date[]) AS ch(d)
                                 WHERE f.target_session <= ch.d
                                   AND ch.d <= f.endpoint_session
                             )""",
                        (sorted(fwd_candidate_t0s), fwd_non_pure_days),
                    )
                    fwd_existing_pairs = {
                        (row[0], int(row[1]))
                        for row in cursor.fetchall()
                        if type(row[0]) is date
                    }
        fwd_deleted_pairs = {(r[0], int(r[1])) for r in fwd_rows if type(r[0]) is date}
        all_fwd_pairs = fwd_deleted_pairs | fwd_existing_pairs
        if all_fwd_pairs:
            fwd_affected_days = {p[0] for p in all_fwd_pairs}
            fwd_deleted_days = {p[0] for p in fwd_deleted_pairs}
            _mark(
                "stock.source_forward_path_facts",
                fwd_affected_days,
                len(fwd_rows),
                actual_deleted_days=fwd_deleted_days,
            )
            downstream_stats_pairs.update(all_fwd_pairs)

        # 精确处理变化日之前已冻结板块脉冲的 SECTOR_FOLLOWUP 跨期结果（含板块固定成员匹配与晚于 cutoff 的已存端点）
        # 按真实 (t0_session, board_kind, horizon_sessions) 精确清理 Cohort group/reason，不误伤无关板块/期限。
        sf_affected_triples: set[tuple[date, str, int]] = set()
        sf_deleted_cnt = 0
        if ex_dividend_targeted or is_mixed_rebase_batch:
            sf_ev_syms: list[str] = []
            sf_ev_days: list[date] = []
            for sym_u, evs in sorted(pure_events_by_sym.items()):
                for ev_d in evs:
                    sf_ev_syms.append(sym_u)
                    sf_ev_days.append(ev_d)
            if sf_ev_syms:
                cursor.execute(
                    """WITH ev_pairs(sym, ev_day) AS (
                           SELECT * FROM unnest(%s::text[], %s::date[])
                       )
                       DELETE FROM stock.source_sector_pulse_followup_facts f
                       USING stock.source_sector_cross_period_pulse_facts p,
                             stock.tdx_sector_members m,
                             ev_pairs ep
                       WHERE f.pulse_fact_id = p.id
                         AND m.catalog_id = p.catalog_id
                         AND m.source_symbol = ep.sym
                         AND p.target_session <= ep.ev_day
                         AND ep.ev_day <= f.target_session
                       RETURNING p.target_session, p.board_kind, f.horizon_sessions""",
                    (sf_ev_syms, sf_ev_days),
                )
                sf_rows_p = cursor.fetchall()
                sf_deleted_cnt += len(sf_rows_p)
                sf_affected_triples.update(
                    (r[0], str(r[1]), int(r[2]))
                    for r in sf_rows_p
                    if type(r[0]) is date
                )
        if not ex_dividend_targeted:
            sf_non_pure_syms = (
                sorted(non_pure_sym_set) if is_mixed_rebase_batch else symbol_list
            )
            sf_non_pure_days = (
                sorted(non_pure_changed_set)
                if is_mixed_rebase_batch
                else changed_sorted
            )
            if sf_non_pure_days:
                if sf_non_pure_syms:
                    cursor.execute(
                        """DELETE FROM stock.source_sector_pulse_followup_facts f
                           USING stock.source_sector_cross_period_pulse_facts p
                           WHERE f.pulse_fact_id = p.id
                             AND EXISTS (
                                 SELECT 1
                                 FROM stock.tdx_sector_members m
                                 WHERE m.catalog_id = p.catalog_id
                                   AND m.source_symbol = ANY(%s::text[])
                             )
                             AND EXISTS (
                                 SELECT 1
                                 FROM unnest(%s::date[]) AS ch(d)
                                 WHERE p.target_session <= ch.d
                                   AND ch.d <= f.target_session
                             )
                           RETURNING p.target_session, p.board_kind, f.horizon_sessions""",
                        (sf_non_pure_syms, sf_non_pure_days),
                    )
                else:
                    cursor.execute(
                        """DELETE FROM stock.source_sector_pulse_followup_facts f
                           USING stock.source_sector_cross_period_pulse_facts p
                           WHERE f.pulse_fact_id = p.id
                             AND EXISTS (
                                 SELECT 1
                                 FROM unnest(%s::date[]) AS ch(d)
                                 WHERE p.target_session <= ch.d
                                   AND ch.d <= f.target_session
                             )
                           RETURNING p.target_session, p.board_kind, f.horizon_sessions""",
                        (sf_non_pure_days,),
                    )
                sf_rows_np = cursor.fetchall()
                sf_deleted_cnt += len(sf_rows_np)
                sf_affected_triples.update(
                    (r[0], str(r[1]), int(r[2]))
                    for r in sf_rows_np
                    if type(r[0]) is date
                )
        if sf_affected_triples:
            sf_sorted_triples = sorted(sf_affected_triples)
            sf_t0_list = sorted({t[0] for t in sf_sorted_triples})
            sf_tri_t0s = [t[0] for t in sf_sorted_triples]
            sf_tri_kinds = [t[1] for t in sf_sorted_triples]
            sf_tri_hs = [t[2] for t in sf_sorted_triples]
            _mark(
                "stock.source_sector_pulse_followup_facts",
                sf_t0_list,
                sf_deleted_cnt,
                actual_deleted_days=sf_t0_list,
            )
            cursor.execute(
                """WITH aff(t0_day, b_kind, h_sess) AS (
                       SELECT * FROM unnest(%s::date[], %s::text[], %s::smallint[])
                   )
                   DELETE FROM stock.source_sector_pulse_cohort_reason_facts r
                   USING stock.source_sector_pulse_cohort_group_facts g, aff
                   WHERE r.cohort_group_fact_id = g.id
                     AND g.t0_session = aff.t0_day
                     AND g.board_kind = aff.b_kind
                     AND g.horizon_sessions = aff.h_sess
                   RETURNING g.t0_session""",
                (sf_tri_t0s, sf_tri_kinds, sf_tri_hs),
            )
            sf_cr_rows = cursor.fetchall()
            if sf_cr_rows:
                sf_cr_days = {r[0] for r in sf_cr_rows if type(r[0]) is date}
                _mark(
                    "stock.source_sector_pulse_cohort_reason_facts",
                    sf_cr_days,
                    len(sf_cr_rows),
                    actual_deleted_days=sf_cr_days,
                )
            cursor.execute(
                """WITH aff(t0_day, b_kind, h_sess) AS (
                       SELECT * FROM unnest(%s::date[], %s::text[], %s::smallint[])
                   )
                   DELETE FROM stock.source_sector_pulse_cohort_group_facts g
                   USING aff
                   WHERE g.t0_session = aff.t0_day
                     AND g.board_kind = aff.b_kind
                     AND g.horizon_sessions = aff.h_sess
                   RETURNING g.t0_session""",
                (sf_tri_t0s, sf_tri_kinds, sf_tri_hs),
            )
            sf_cg_rows = cursor.fetchall()
            if sf_cg_rows:
                sf_cg_days = {r[0] for r in sf_cg_rows if type(r[0]) is date}
                _mark(
                    "stock.source_sector_pulse_cohort_group_facts",
                    sf_cg_days,
                    len(sf_cg_rows),
                    actual_deleted_days=sf_cg_days,
                )

    for fwd_t0, fwd_h in sorted(downstream_stats_pairs):
        _invalidate_downstream_stats_in_cursor(
            cursor,
            target_session=fwd_t0,
            horizon=int(fwd_h),
            invalidate_s2_t1=(int(fwd_h) == 1),
        )

    fep_upstream_invalidated_days: set[date] = set()
    for up_tbl in (
        "stock.source_market_breadth_days",
        "stock.source_rule_evaluations",
        "stock.source_research_enrollments",
    ):
        fep_upstream_invalidated_days.update(
            affected_by_table_sessions.get(up_tbl, set())
        )
    for up_day in sorted(fep_upstream_invalidated_days):
        _invalidate_downstream_stats_in_cursor(
            cursor,
            target_session=up_day,
            fep_only=True,
        )

    r03_versions: list[tuple[str, list[dict[str, Any]]]] = []
    # 纯比例定向模式下仅对实际删除了 Profile/CrossSection 行的日期触发 R03 级联（含晚于 cutoff 的已存日期）
    r03_prof_days = (
        sorted(affected_by_table_sessions.get("stock.source_symbol_price_profiles", ()))
        if ex_dividend_targeted
        else prof_list
    )
    r03_cs_days = (
        sorted(
            affected_by_table_sessions.get("stock.source_cross_section_day_facts", ())
        )
        if ex_dividend_targeted
        else cs_list
    )
    if r03_prof_days:
        r03_versions.append(
            (
                "CORE_PROFILE",
                [{"target_session": d, "version_key": {}} for d in r03_prof_days],
            )
        )
    if r03_cs_days:
        r03_versions.append(
            (
                "CROSS_SECTION",
                [{"target_session": d, "version_key": {}} for d in r03_cs_days],
            )
        )
    r03_invalidated_job_ids: set[Any] = set()
    for r03_mod, versions_arg in r03_versions:
        r03_plan = _resolve_r03_upstream_cascade_plan(
            cursor,
            module_code=r03_mod,
            versions=versions_arg,
            cutoff=cutoff,
            preserve_frozen_t0_before=effective_business_preserve,
            scan_ceiling=calendar_ceiling,
        )
        if (
            r03_plan["sector_sessions"]
            or r03_plan["rotation_episode_cutoffs"]
            or r03_plan["market_sessions"]
        ):
            cnts, _sess_set, inv_rows, sess_by_tbl = (
                apply_r03_upstream_cascade_invalidation(
                    cursor,
                    r03_plan=r03_plan,
                    cutoff=cutoff,
                    current_job_id=current_job_id,
                    error_code="UPSTREAM_SOURCE_CHANGED",
                    error_message="上游Raw/QFQ价格或捕获发生业务变化，R03后继需重算。",
                    preserve_frozen_t0_before=effective_business_preserve,
                    preserve_frozen_evidence_before=effective_frozen_evidence,
                    return_sessions_by_table=True,
                )
            )
            for k, v in cnts.items():
                if v:
                    deleted_by_table[k] = deleted_by_table.get(k, 0) + int(v)
            for k, d_set in sess_by_tbl.items():
                all_days = {d for d in d_set if type(d) is date}
                if not all_days:
                    continue
                affected_by_table_sessions.setdefault(k, set()).update(all_days)
                if cnts.get(k, 0) > 0:
                    physical_deleted_days_by_table.setdefault(k, set()).update(all_days)
                valid_recompute_days = {d for d in all_days if d <= cutoff}
                if valid_recompute_days:
                    recompute_sessions_by_table.setdefault(k, set()).update(
                        valid_recompute_days
                    )
            for jid, _tbl in inv_rows:
                r03_invalidated_job_ids.add(jid)

    from stock_a.storage.postgres import completeness_ledger
    from stock_a.storage.postgres.data_jobs import _MODULE_PROGRESS_TABLES

    _source_mods = frozenset(
        {
            "BAOSTOCK_PRICES",
            "BAOSTOCK_UNIVERSE",
            "BAOSTOCK_MARKET_INDICES",
            "TDX_SECTOR_MEMBERS",
        }
    )
    _tbl_to_mods: dict[str, set[str]] = {}
    for mod_code, tbl_set in _MODULE_PROGRESS_TABLES.items():
        if mod_code in _source_mods:
            continue
        for tbl_name in tbl_set:
            _tbl_to_mods.setdefault(tbl_name, set()).add(mod_code)

    # M02/M03/N01/N05/N06/N07：在同一来源写事务内接通涨停专题依赖物理删除，并纳入统一安全熔断、跨批累计与进度失效。
    has_limit_work = bool(
        limit_qfq_changed_keys
        or limit_profile_qfq_changed_keys
        or limit_raw_changed_keys
        or limit_activity_changed_keys
        or limit_identity_periods
        or limit_directory_sessions
        or limit_pl_deleted_days
        or prelocated_limit_price_outcomes
        or prelocated_limit_identity_outcomes
    )
    if has_limit_work:
        from stock_a.storage.postgres.limit_research import (
            invalidate_limit_day_dependencies,
            invalidate_limit_directory_session,
            invalidate_limit_identity_revisions,
            invalidate_limit_price_revisions,
            limit_schema_ready_in_cursor,
        )

        if limit_schema_ready_in_cursor(cursor):

            def _absorb_limit_report(rep: Mapping[str, Any] | None) -> None:
                if not isinstance(rep, Mapping):
                    return
                del_counts = rep.get("deleted_by_table") or {}
                del_days_map = rep.get("deleted_days_by_table") or {}
                inv_days_map = rep.get("invalidated_days_by_table") or {}
                all_tbls = set(del_counts) | set(del_days_map) | set(inv_days_map)
                for tbl in all_tbls:
                    cnt = int(del_counts.get(tbl, 0) or 0)
                    d_days = {
                        d for d in (del_days_map.get(tbl) or ()) if type(d) is date
                    }
                    i_days = {
                        d for d in (inv_days_map.get(tbl) or ()) if type(d) is date
                    } | d_days
                    if cnt > 0:
                        deleted_by_table[tbl] = deleted_by_table.get(tbl, 0) + cnt
                    if d_days:
                        physical_deleted_days_by_table.setdefault(tbl, set()).update(
                            d_days
                        )
                    if i_days:
                        affected_by_table_sessions.setdefault(tbl, set()).update(i_days)
                        valid_rec = {d for d in i_days if d <= cutoff}
                        if valid_rec:
                            recompute_sessions_by_table.setdefault(tbl, set()).update(
                                valid_rec
                            )

            if (
                limit_qfq_changed_keys
                or limit_profile_qfq_changed_keys
                or limit_raw_changed_keys
                or limit_activity_changed_keys
                or prelocated_limit_price_outcomes
            ):
                _absorb_limit_report(
                    invalidate_limit_price_revisions(
                        cursor,
                        changed=limit_qfq_changed_keys or (),
                        raw_changed=limit_raw_changed_keys or (),
                        activity_changed=limit_activity_changed_keys or (),
                        profile_changed=limit_profile_qfq_changed_keys or (),
                        prelocated_outcome_keys=prelocated_limit_price_outcomes,
                    )
                )
            if limit_identity_periods or prelocated_limit_identity_outcomes:
                _absorb_limit_report(
                    invalidate_limit_identity_revisions(
                        cursor,
                        periods=limit_identity_periods or (),
                        prelocated_outcome_keys=prelocated_limit_identity_outcomes,
                    )
                )
            for dir_day in sorted(
                {d for d in (limit_directory_sessions or ()) if type(d) is date}
            ):
                _absorb_limit_report(
                    invalidate_limit_directory_session(cursor, session=dir_day)
                )
            for pl_day in sorted(limit_pl_deleted_days):
                _absorb_limit_report(
                    invalidate_limit_day_dependencies(
                        cursor,
                        session=pl_day,
                        cutoff=None,
                        relimit_symbols=symbol_list or None,
                    )
                )

    # 后置精确核验（D02）：严格基于 RETURNING 真实物理删除日（physical_deleted_days_by_table，不截断 cutoff）重验；
    # 任何非当期 cutoff 的已存历史/晚存业务日（d != cutoff）均计入累计物理删除范围；真实 DELETE 0 行绝不计入；
    # 若超限或确认指纹不匹配，抛出异常触发整笔 PG 事务（含源写入与本次删除）原子回滚。
    actual_deleted_hist_days: set[date] = set()
    actual_deleted_tables: set[str] = set()
    actual_deleted_days_by_table: dict[str, set[date]] = {}
    actual_deleted_modules: set[str] = set()
    for tbl, days_set in physical_deleted_days_by_table.items():
        if deleted_by_table.get(tbl, 0) > 0:
            hist_for_tbl = {d for d in days_set if type(d) is date and d != cutoff}
            if hist_for_tbl:
                actual_deleted_hist_days.update(hist_for_tbl)
                actual_deleted_tables.add(tbl)
                actual_deleted_days_by_table[tbl] = hist_for_tbl
                actual_deleted_modules.update(
                    _tbl_to_mods.get(tbl, ()) or _LIMIT_TABLE_TO_STAGE_MOD.get(tbl, ())
                )
    if guard_active and actual_deleted_hist_days:
        _raise_if_large_invalidation_blocked(
            candidate_hist_days=actual_deleted_hist_days,
            candidate_tables=actual_deleted_tables,
            candidate_days_by_table=actual_deleted_days_by_table,
            candidate_modules=actual_deleted_modules,
        )

    cumulative_deleted_hist_days = prior_hist_days | actual_deleted_hist_days
    _record_job_deleted_sessions_in_cursor(
        cursor,
        current_job_id=current_job_id,
        cumulative_days=cumulative_deleted_hist_days,
        has_progress_anchor=has_progress_anchor,
        prior_evidence_reliable=prior_evidence_reliable,
    )

    invalidated_job_ids: set[Any] = set(r03_invalidated_job_ids)
    _all_inval_table_days: dict[str, set[date]] = {}
    for src_map in (
        affected_by_table_sessions,
        physical_deleted_days_by_table,
        recompute_sessions_by_table,
    ):
        for tbl, days_set in src_map.items():
            if days_set:
                _all_inval_table_days.setdefault(tbl, set()).update(days_set)
    completeness_ledger.invalidate_derived_tables_completeness_in_cursor(
        cursor,
        sessions_by_table=_all_inval_table_days,
        table_to_modules=_tbl_to_mods,
        status="STALE",
        invalidated_reason="UPSTREAM_SOURCE_CHANGED",
    )
    if downstream_stats_pairs:
        for fwd_t0, fwd_h in sorted(downstream_stats_pairs):
            for sk in (f"H:{int(fwd_h)}", "DEFAULT"):
                completeness_ledger.invalidate_module_session_completeness_in_cursor(
                    cursor,
                    module_code="FORWARD_PATH",
                    target_sessions=(fwd_t0,),
                    status="STALE",
                    scope_key=sk,
                    invalidated_reason="UPSTREAM_SOURCE_CHANGED",
                )
        completeness_ledger.invalidate_fep_covering_sessions_in_cursor(
            cursor,
            target_sessions=sorted({p[0] for p in downstream_stats_pairs}),
            status="STALE",
            invalidated_reason="UPSTREAM_SOURCE_CHANGED",
        )
    _progress_inval_table_days: dict[str, set[date]] = {}
    for tbl, days_set in _all_inval_table_days.items():
        if not days_set:
            continue
        progress_tbl = _LIMIT_TABLE_TO_PROGRESS_TABLE.get(tbl, tbl)
        _progress_inval_table_days.setdefault(progress_tbl, set()).update(days_set)
    current_job_progress_invalidated = False
    for tbl, days_set in _progress_inval_table_days.items():
        cursor.execute(
            """UPDATE stock.data_job_progress AS p
               SET status='NOT_COMPUTED', completed_units=0, expected_rows=NULL,
                   verified_rows=NULL, inserted_rows=0, updated_rows=0,
                   quality_status=NULL, error_code='UPSTREAM_SOURCE_CHANGED',
                   error_message='上游Raw/QFQ价格或捕获发生业务变化，下游派生结果已失效。',
                   deleted_rows=0, updated_at=clock_timestamp(),
                   completed_at=NULL, verified_at=NULL
               WHERE p.business_table=%s
                 AND p.target_session = ANY(%s::date[])
                 AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE')
               RETURNING p.job_id, p.target_session""",
            (tbl, sorted(days_set)),
        )
        for jid_v, ts_v in cursor.fetchall():
            if current_job_id is not None and jid_v == current_job_id:
                current_job_progress_invalidated = True
            else:
                invalidated_job_ids.add(jid_v)
            if type(ts_v) is date and ts_v <= cutoff:
                recompute_sessions_by_table.setdefault(tbl, set()).add(ts_v)

    if current_job_progress_invalidated and current_job_id is not None:
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET completed_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                          'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                   ),
                   updated_at=clock_timestamp()
               WHERE job_id=%s""",
            (current_job_id,),
        )

    for jid in invalidated_job_ids:
        cursor.execute(
            """UPDATE stock.data_jobs j
               SET status='INCOMPLETE',
                   completed_units=(
                       SELECT count(*) FROM stock.data_job_progress p
                       WHERE p.job_id=j.job_id
                         AND p.status IN ('COMPLETED','ALREADY_COMPLETE','NO_CHANGE','CLEARED',
                                          'SKIPPED_BY_USER','SKIPPED_NOT_IMPLEMENTED')
                   ),
                   last_error_code='UPSTREAM_SOURCE_CHANGED',
                   last_error_message='上游Raw/QFQ价格或捕获发生业务变化，下游任务进度失效。',
                   updated_at=clock_timestamp(), completed_at=clock_timestamp()
               WHERE job_id=%s AND status IN ('COMPLETED','NO_CHANGE')""",
            (jid,),
        )

    return {
        "deleted_by_table": deleted_by_table,
        "cleared_settlement_by_table": cleared_settlement_by_table,
        "invalidated_tables": sorted(_all_inval_table_days),
        "invalidated_sessions": sorted(
            {d.isoformat() for days in _all_inval_table_days.values() for d in days}
        ),
        "invalidated_sessions_by_table": {
            tbl: sorted(d.isoformat() for d in days)
            for tbl, days in sorted(_all_inval_table_days.items())
            if days
        },
        "actual_deleted_days_by_table": {
            tbl: sorted(d.isoformat() for d in days)
            for tbl, days in sorted(physical_deleted_days_by_table.items())
            if days
        },
        "recompute_sessions_by_table": {
            tbl: sorted(d.isoformat() for d in days)
            for tbl, days in sorted(recompute_sessions_by_table.items())
            if days
        },
        "ex_dividend_targeted": ex_dividend_targeted,
        "preserve_frozen_t0_before": (
            effective_business_preserve.isoformat()
            if effective_business_preserve is not None
            else None
        ),
        "preserve_frozen_evidence_before": (
            effective_frozen_evidence.isoformat()
            if effective_frozen_evidence is not None
            else None
        ),
        "actual_deleted_historical_sessions": sorted(
            d.isoformat() for d in actual_deleted_hist_days
        ),
        "cumulative_deleted_historical_sessions": sorted(
            d.isoformat() for d in cumulative_deleted_hist_days
        ),
    }
