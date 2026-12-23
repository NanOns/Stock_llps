"""数据作业共享异常类型、错误脱敏、可恢复分类与只读错误摘要（M01/S03）。

集中管理应用层与 BaoStock 采集层共用的错误原语，保持唯一实现：
1. DataJobError：数据作业唯一应用异常；
2. sanitize_error_text：统一脱敏口令、令牌与私密连接串；
3. classify_baostock_batch_exception：精确区分合同/SQL/配置不可恢复、传输/分页可恢复与未知兜底；
4. classify_baostock_retry_error：Coordinator 任务级重试/熔断/黑名单分类；
5. build_job_error_summary：基于现役任务状态与阶段进度只读生成结构化错误摘要。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import re
from typing import Any

from stock_a.domain import ContractError
from stock_a.sources.baostock.daily import BaoStockResponseContractError


class DataJobError(Exception):
    """数据作业参数、授权或状态冲突异常。"""

    def __init__(self, code: str, message: str, *, status: int = 400):
        self.code = code
        self.status = status
        super().__init__(message)


_SENSITIVE_KV_RE = re.compile(
    r"(?i)(password|passwd|pwd|token|secret|api_key)\s*[=:]\s*[^\s,;'\"]+"
)
_PG_URL_CRED_RE = re.compile(r"postgresql://[^@\s]+@")

# BaoStockResponseContractError 中明确属于传输/分页中断的可恢复错误码前缀或集合
_RETRYABLE_BAOSTOCK_CONTRACT_ERROR_CODES = frozenset(
    {
        "BAOSTOCK_QUERY_FAILED",
        "BAOSTOCK_SDK_ITERATION_FAILED",
        "BAOSTOCK_SDK_NEXT_PAGE_FAILED",
        "BAOSTOCK_SDK_PAGE_TRUNCATED",
        "BAOSTOCK_SDK_TRUNCATED_PAGE",
        "BAOSTOCK_PAGINATION_TRUNCATED",
        "BAOSTOCK_LOGIN_FAILED",
        "BAOSTOCK_TIMEOUT",
        "BAOSTOCK_NETWORK_ERROR",
        "BAOSTOCK_SOURCE_UNAVAILABLE",
    }
)
_RETRYABLE_BAOSTOCK_CONTRACT_ERROR_PREFIXES = (
    "BAOSTOCK_NETWORK_",
    "BAOSTOCK_TIMEOUT_",
    "BAOSTOCK_SDK_ITERATION_",
    "BAOSTOCK_SDK_NEXT_PAGE_",
    "BAOSTOCK_SDK_TRUNCATED",
    "BAOSTOCK_PAGINATION_",
)

_PG_NON_RETRYABLE_TYPE_TOKENS = (
    "undefinedcolumn",
    "undefinedtable",
    "checkviolation",
    "uniqueviolation",
    "foreignkeyviolation",
    "syntaxerror",
    "programmingerror",
    "dataerror",
    "integrityerror",
)

_TRANSPORT_MESSAGE_KEYWORDS = (
    "timed out",
    "timeout",
    "连接超时",
    "网络",
    "socket",
    "10002007",
    "connection reset",
    "temporarily unavailable",
    "eof",
    "next_page",
)


def sanitize_error_text(raw: Any, *, max_len: int = 240) -> str:
    """精炼并脱敏错误文本，避免泄露口令、令牌或私密连接串。"""
    text = str(raw or "").strip()
    if not text:
        return ""
    text = _SENSITIVE_KV_RE.sub(r"\1=***", text)
    text = _PG_URL_CRED_RE.sub("postgresql://***@", text)
    return text[:max_len]


def extract_error_code(error: BaseException, fallback: str | None = None) -> str:
    """安全提取异常错误码：忽略空串与 None，避免 str(None) 产生字面 'None'。"""
    raw = getattr(error, "code", None)
    if isinstance(raw, str):
        stripped = raw.strip()
        if stripped:
            return stripped
    elif raw is not None:
        text = str(raw).strip()
        if text:
            return text
    return fallback if fallback is not None else type(error).__name__


def is_retryable_baostock_contract_error(error: BaoStockResponseContractError) -> bool:
    """按实际错误码判断 BaoStockResponseContractError 是否属于可恢复的传输/分页类错误。"""
    code_u = extract_error_code(error, "").upper()
    if not code_u:
        return False
    if code_u in _RETRYABLE_BAOSTOCK_CONTRACT_ERROR_CODES:
        return True
    return code_u.startswith(_RETRYABLE_BAOSTOCK_CONTRACT_ERROR_PREFIXES)


def classify_baostock_batch_exception(error: Exception) -> tuple[str, str, bool]:
    """S03/S05：按可恢复网络/分页、合同/SQL/配置不可恢复、未知客户端异常三类精确归类。

    返回 (status_code, original_error_code, retryable)。
    """
    orig_code = extract_error_code(error)
    err_type = type(error).__name__
    msg_l = str(error or "").lower()

    # 1. BaoStockResponseContractError 按真实错误码区分传输/分页可恢复 vs 真正合同错误
    if isinstance(error, BaoStockResponseContractError):
        if is_retryable_baostock_contract_error(error):
            return ("TRANSPORT_EXCEPTION", orig_code, True)
        return (orig_code, orig_code, False)

    # 2. 合同、参数、SQL、配置等确定性不可恢复错误：绝不吞为 CLIENT_EXCEPTION，绝不盲目重试
    non_retryable_types = (
        ContractError,
        DataJobError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        SyntaxError,
    )
    is_pg_error = "psycopg" in type(error).__module__.lower() or any(
        tok in err_type.lower() for tok in _PG_NON_RETRYABLE_TYPE_TOKENS
    )
    if isinstance(error, non_retryable_types) or is_pg_error:
        return (orig_code, orig_code, False)

    # 3. 明确可恢复的传输/连接/超时/分页异常：允许按现役有界策略重试
    is_transport = isinstance(
        error,
        (
            TimeoutError,
            ConnectionError,
            BrokenPipeError,
            ConnectionResetError,
            OSError,
        ),
    ) or any(kw in msg_l for kw in _TRANSPORT_MESSAGE_KEYWORDS)
    if is_transport:
        return ("TRANSPORT_EXCEPTION", orig_code, True)

    # 4. 真正未知客户端异常：保留原错误码与异常类型，使用兜底码但标记不可盲目重试
    return ("CLIENT_EXCEPTION", orig_code, False)


def classify_baostock_retry_error(
    error_code: str, error_message: str
) -> tuple[str, str]:
    """分类任务异常：BLACKLIST_STOP（风控长停）、TRANSIENT_RETRY（可延时续跑）、FATAL（立即失败）。"""
    code_u = str(error_code or "").upper()
    msg_l = str(error_message or "").lower()
    if "10001011" in msg_l or "10001011" in code_u or "黑名单" in error_message:
        return (
            "BLACKLIST_STOP",
            "BaoStock 触发风控黑名单限制（10001011），已立即长停保护；请勿短时间重复请求，建议间隔数小时或次日再试。",
        )
    deterministic_fatal_prefixes = (
        "BLOCKED_",
        "NOT_AUTHORIZED",
        "DATA_JOB_",
        "LARGE_INVALIDATION_CONFIRMATION_REQUIRED",
        "CONTRACT_ERROR",
        "CONTRACTERROR",
        "VALUEERROR",
        "TYPEERROR",
        "KEYERROR",
        "ATTRIBUTEERROR",
        "SYNTAXERROR",
        "PROGRAMMINGERROR",
        "INTEGRITYERROR",
        "UNDEFINEDCOLUMN",
        "UNDEFINEDTABLE",
        "CHECKVIOLATION",
        "UNIQUEVIOLATION",
        "FOREIGNKEYVIOLATION",
        "BAOSTOCK_TARGET_BASIC_MISMATCH",
        "RESET_BAOSTOCK_TARGET_BASIC_MISMATCH",
        "BAOSTOCK_BASIC_",
        "BAOSTOCK_TARGET_",
        "BAOSTOCK_BOARD_IDENTITY_",
        "BAOSTOCK_SECURITY_TYPE_",
        "BAOSTOCK_UNIVERSE_INVALID",
        "BAOSTOCK_IDENTITY_UNIVERSE_INCOMPLETE",
        "BAOSTOCK_IDENTITY_CLOCK_INVALID",
        "BAOSTOCK_STOCK_BASIC_RESPONSE_",
        "BAOSTOCK_STOCK_BASIC_DUPLICATE_",
        "BAOSTOCK_STOCK_BASIC_NAME_",
        "BAOSTOCK_STOCK_BASIC_TYPE_",
        "BAOSTOCK_STOCK_BASIC_STATUS_",
        "BAOSTOCK_STOCK_BASIC_DATE_",
        "BAOSTOCK_REQUEST_CLOCK_INVALID",
        "CAPTURE_REQUEST_READBACK_MISMATCH",
    )
    if code_u.startswith(deterministic_fatal_prefixes) or (
        code_u.startswith("EX_DIVIDEND_")
        and not any(
            kw in msg_l
            for kw in (
                "timed out",
                "timeout",
                "连接超时",
                "网络",
                "socket",
                "10002007",
                "connection reset",
                "temporarily unavailable",
            )
        )
    ):
        return ("FATAL", error_message)
    transient_codes = (
        "BAOSTOCK_NETWORK",
        "BAOSTOCK_TIMEOUT",
        "BAOSTOCK_QUERY",
        "BAOSTOCK_LOGIN",
        "BAOSTOCK_SOURCE_UNAVAILABLE",
        "BAOSTOCK_RATE_LIMIT",
        "BAOSTOCK_SDK_ITERATION",
        "BAOSTOCK_SDK_NEXT_PAGE",
        "BAOSTOCK_SDK_TRUNCATED",
        "BAOSTOCK_PAGINATION",
        "TRANSPORT_EXCEPTION",
        "TIMEOUTERROR",
        "CONNECTIONERROR",
        "BROKENPIPEERROR",
        "CONNECTIONRESETERROR",
        "OSERROR",
    )
    transient_keywords = (
        "timed out",
        "timeout",
        "连接超时",
        "网络",
        "socket",
        "10002007",
        "服务器",
        "接收数据异常",
        "connection reset",
        "temporarily unavailable",
    )
    if any(code_u.startswith(p) for p in transient_codes) or any(
        kw in msg_l for kw in transient_keywords
    ):
        return ("TRANSIENT_RETRY", error_message)
    return ("FATAL", error_message)


def build_job_error_summary(
    task: Mapping[str, Any],
    *,
    unit_counts: Mapping[str, Any],
    stage_summary: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """S03/S04：基于现役任务状态与阶段进度只读生成结构化错误诊断摘要，不新增表列。"""
    job_status = str(task.get("status") or "").upper()
    err_code = str(task.get("last_error_code") or "").strip()
    err_msg = sanitize_error_text(task.get("last_error_message") or "", max_len=1000)
    _transient_recompute_codes = (
        "UPSTREAM_RECOMPUTED",
        "UPSTREAM_SOURCE_CHANGED",
    )
    _contract_not_computed_codes = ("SECTOR_TRANSITION_SNAPSHOT_INCOMPARABLE",)
    failed_stages: list[dict[str, Any]] = []
    completed_stages = 0
    for st in stage_summary:
        f_cnt = int(st.get("failed") or 0)
        inc_cnt = int(st.get("incomplete") or 0)
        tot = int(st.get("total") or 0)
        done = int(st.get("succeeded") or 0) + int(st.get("not_due") or 0)
        first_err_text = sanitize_error_text(st.get("first_error") or "", max_len=300)
        is_running_recompute_marker = (
            job_status == "RUNNING"
            and f_cnt == 0
            and inc_cnt > 0
            and any(
                f"[{code}]" in first_err_text for code in _transient_recompute_codes
            )
        )
        if (f_cnt > 0 or inc_cnt > 0) and not is_running_recompute_marker:
            failed_stages.append(
                {
                    "stage_code": st.get("stage_code"),
                    "stage_label": st.get("stage_label") or st.get("stage_code"),
                    "failed_count": f_cnt,
                    "incomplete_count": inc_cnt,
                    "first_session": st.get("first_session"),
                    "last_session": st.get("last_session"),
                    "first_error": first_err_text or None,
                }
            )
        elif tot > 0 and done >= tot:
            completed_stages += 1

    has_error = bool(err_code or err_msg or failed_stages) or job_status in {
        "FAILED",
        "INCOMPLETE",
        "BLOCKED",
        "INTERRUPTED",
    }
    if not has_error:
        return {
            "has_error": False,
            "category": "NONE",
            "retryable": False,
            "error_code": None,
            "message": None,
            "action_hint": None,
            "failed_stages": [],
            "completed_summary": (
                f"已完成 {completed_stages}/{len(stage_summary)} 个阶段"
                if stage_summary
                else None
            ),
        }

    effective_code = err_code
    effective_msg = err_msg
    if not effective_msg and failed_stages:
        first_stage_err = next(
            (s["first_error"] for s in failed_stages if s.get("first_error")), ""
        )
        effective_msg = first_stage_err or ""

    err_kind, _ = classify_baostock_retry_error(effective_code, effective_msg)
    code_u = effective_code.upper()

    def _has_any_code(text: str, codes: tuple[str, ...]) -> bool:
        return any(f"[{code}]" in text or code in text for code in codes)

    has_any_real_failure = any(
        int(s.get("failed_count") or 0) > 0 for s in failed_stages
    )
    all_stage_errors_contract_not_computed = bool(failed_stages) and all(
        int(s.get("failed_count") or 0) == 0
        and bool(s.get("first_error"))
        and _has_any_code(str(s.get("first_error")), _contract_not_computed_codes)
        for s in failed_stages
    )
    is_contract_not_computed_only = (
        not has_any_real_failure
        and job_status not in {"FAILED", "BLOCKED", "INTERRUPTED"}
        and (
            (
                code_u in _contract_not_computed_codes
                and (not failed_stages or all_stage_errors_contract_not_computed)
            )
            or (not err_code and all_stage_errors_contract_not_computed)
        )
    )

    if (
        code_u == "LARGE_INVALIDATION_CONFIRMATION_REQUIRED"
        or "LARGE_INVALIDATION_CONFIRMATION_REQUIRED" in effective_msg
    ):
        category = "CONFIRMATION_REQUIRED"
        retryable = True
        action_hint = "触发大范围历史清空安全熔断：请核对受影响日期与对象范围，确认无异常后点击确认按钮继续，或在排查后重新运行。"
    elif err_kind == "BLACKLIST_STOP":
        category = "RATE_LIMIT_OR_RISK"
        retryable = False
        action_hint = "BaoStock 触发风控限流/黑名单保护：请勿短时间重复重试，建议间隔数小时或次日再试。"
    elif job_status == "INTERRUPTED":
        category = "RETRYABLE_INTERRUPTED"
        retryable = True
        action_hint = "任务曾因进程中断停止：已提交合法来源与研究均已保留，可直接再次点击日更/初始化从真实缺口续跑。"
    elif err_kind == "TRANSIENT_RETRY" or code_u in {
        "BAOSTOCK_RETRY_EXHAUSTED",
        "TRANSPORT_EXCEPTION",
    }:
        category = "RETRYABLE_NETWORK"
        retryable = True
        action_hint = "外部来源网络/分页临时异常：已提交的前序阶段不会重做，排查网络后可直接再次点击日更从断点续跑。"
    elif job_status == "BLOCKED" or code_u.startswith(("BLOCKED_", "NOT_AUTHORIZED")):
        category = "BLOCKED_AUTHORIZATION"
        retryable = False
        action_hint = (
            "当前受权限或前置依赖阻断：请按说明开启对应授权或补齐前置条件后再运行。"
        )
    elif is_contract_not_computed_only:
        if not effective_code:
            effective_code = "SECTOR_TRANSITION_SNAPSHOT_INCOMPARABLE"
        category = "CONTRACT_NOT_COMPUTED"
        retryable = False
        action_hint = "相邻两日 TDX 行业/GN 成员快照不同，依合同该日相邻变化诚实保留未计算（NOT_COMPUTED），不属于程序或配置故障，无需重试；其余阶段不受影响。"
    elif (
        (job_status == "INCOMPLETE" and not err_code)
        or code_u in _transient_recompute_codes
        or any(f"[{code}]" in effective_msg for code in _transient_recompute_codes)
    ):
        category = "PARTIAL_INCOMPLETE"
        retryable = True
        action_hint = "上游已修订或部分阶段依赖未闭合，独立已完成阶段已保留；补齐前置或直接再次点击日更即可仅补剩余缺口。"
    else:
        category = "CONTRACT_OR_CONFIG"
        retryable = False
        action_hint = "数据合同、SQL 或配置类不可恢复错误：已提交合法历史受保护，不建议盲目重试，请根据错误码排查修复后再运行。"

    done_units = int(unit_counts.get("succeeded") or 0) + int(
        unit_counts.get("not_due") or 0
    )
    total_units = int(unit_counts.get("total") or 0)
    return {
        "has_error": True,
        "category": category,
        "retryable": retryable,
        "error_code": effective_code or None,
        "message": effective_msg or None,
        "action_hint": action_hint,
        "failed_stages": failed_stages[:8],
        "completed_summary": (
            f"已闭合 {completed_stages}/{len(stage_summary)} 个阶段（{done_units}/{total_units} 单元）"
        ),
    }


# --- 共享数据作业阶段/模块常量（唯一权威定义，供规划/恢复/来源/协调器共用） ---

_MAX_SESSION_COUNT = 32767
_MAX_PRICE_HISTORY_SESSIONS = 250
_BAOSTOCK_KNOWN_SECURITY_TYPES = frozenset({"1", "2", "3", "4", "5"})
_BAOSTOCK_SOURCE_BOARDS = frozenset(
    {"MAIN_BOARD", "GEM", "STAR_BOARD", "BEIJING_BOARD"}
)
_BAOSTOCK_SYMBOL_RE = re.compile(r"^(SH|SZ|BJ)\.[0-9]{6}$")
_LIMIT_RESEARCH_STAGE_TABLES = {
    "LIMIT_RESEARCH_EVENTS": "stock.limit_research_event",
    "LIMIT_RESEARCH_DAY": "stock.limit_tracking_day",
    "LIMIT_RESEARCH_OUTCOME": "stock.limit_research_outcome",
}

_STAGE_TABLES = {
    **{stage: (table,) for stage, table in _LIMIT_RESEARCH_STAGE_TABLES.items()},
    "LIMIT_COMMONALITY": ("stock.limit_board_commonality_day",),
    "FUND_QUARTER": ("stock.fund_quarter_check",),
    "FUND_CHANGE": ("stock.fund_change_fact",),
    "FUND_VALUATION": ("stock.fund_valuation_day",),
    "SOURCE_BAOSTOCK_PRICES": ("stock.source_raw_daily",),
    "SOURCE_BAOSTOCK_UNIVERSE": (
        "stock.source_baostock_stock_basic",
        "stock.source_baostock_session_directory",
    ),
    "SOURCE_BAOSTOCK_MARKET_INDICES": ("stock.source_market_index_daily",),
    "SOURCE_SECTOR_MEMBERS": (
        "stock.tdx_sector_source_snapshots",
        "stock.tdx_sector_catalog",
        "stock.tdx_sector_members",
    ),
    "CORE_PROFILE": ("stock.source_symbol_price_profiles",),
    "CROSS_SECTION": (
        "stock.source_cross_section_day_facts",
        "stock.source_cross_section_endpoints",
    ),
    "PRICE_LIMITS": ("stock.source_price_limit_day_facts",),
    "LIMIT_UP_LADDER": ("stock.source_limit_up_streak_day_facts",),
    "MARKET_BREADTH": (
        "stock.source_market_breadth_days",
        "stock.source_market_breadth_symbols",
        "stock.source_market_breadth_change_days",
        "stock.r03_formal_market_breadth_facts",
    ),
    "MARKET_PARTICIPATION": (
        "stock.source_market_participation_days",
        "stock.source_market_participation_unknown_reasons",
    ),
    "MARKET_INDICES_ENV": (
        "stock.source_market_index_day_facts",
        "stock.source_market_environment_day_facts",
    ),
    "STATIC_RESEARCH": (
        "stock.source_d0_scenario_day_facts",
        "stock.source_pool_seed_day_facts",
    ),
    "D0_D1": (
        "stock.source_d0_launch_day_facts",
        "stock.source_d1_structure_day_facts",
        "stock.source_d1_material_anchor_day_facts",
        "stock.source_d1_anchor_day_observations",
        "stock.source_research_enrollments",
    ),
    "FOCUS_FORMAL": ("stock.source_d0_formal_admission_day_facts",),
    "D2_LIFECYCLE": (
        "stock.d2_episode_day_states",
        "stock.d2_primary_episode_day_facts",
        "stock.stock_risk_day_facts",
        "stock.stock_priority_day_facts",
        "stock.stock_radar_day_events",
        "stock.stock_near_miss_day_facts",
        "stock.d0_parent_scenario_detail_facts",
    ),
    "FOCUS_RESEARCH_CONTEXT": (
        "stock.source_rule_evaluations",
        "stock.source_t0_early_observation_facts",
    ),
    "SECTOR_PULSE": ("stock.source_sector_cross_period_pulse_facts",),
    "SECTOR_TRANSITION": ("stock.source_sector_pulse_adjacent_transitions",),
    "SECTOR_FOLLOWUP": (
        "stock.source_sector_pulse_followup_facts",
        "stock.source_sector_pulse_cohort_group_facts",
        "stock.source_sector_pulse_cohort_reason_facts",
    ),
    "FORWARD_PATH": ("stock.source_forward_path_facts",),
    "COHORT_STATS": ("stock.source_cohort_group_stats",),
    "FORMAL_FOCUS": ("stock.formal_focus_episode_day_facts",),
    "FORMAL_COHORT": (
        "stock.formal_cohort_evaluations",
        "stock.formal_cohort_event_subrows",
        "stock.formal_research_observations",
    ),
    "FORMAL_BENCHMARK_M5": (
        "stock.formal_forward_benchmark_members",
        "stock.formal_forward_target_outcomes",
        "stock.formal_forward_benchmarks",
        "stock.formal_m5_matched_controls",
        "stock.formal_m5_control_outcomes",
    ),
    "FORMAL_STRUCTURE_EVENTS": ("stock.formal_structure_first_events",),
    "FEP_BASELINE": ("stock.source_fep_baseline_facts",),
    "OBSERVATION_SEGMENTS": ("stock.source_research_observation_segment_days",),
    "RPS_PULSE_GROUPS": ("stock.source_rps_pulse_t0_change_facts",),
}
_R03_TABLE_BY_MODULE: dict[str, str] = {
    "R03_SECTOR_NATIVE": "stock.r03_sector_native_day_facts",
    "R03_SECTOR_ROTATION": "stock.r03_sector_rotation_board_day_facts",
    "R03_SECTOR_OVERLAP": "stock.r03_sector_overlap_clusters",
    "R03_SECTOR_LOO": "stock.r03_sector_loo_support_facts",
}
from stock_a.application.data_jobs_exdiv import _DYNAMIC_RECOMPUTE_TABLE_TO_STAGE_MOD

_STAGE_ORDER = {
    "BUSINESS_RESET": 1,
    "SOURCE_BAOSTOCK_PRICES": 1,
    "SOURCE_BAOSTOCK_UNIVERSE": 1,
    "SOURCE_BAOSTOCK_MARKET_INDICES": 1,
    "FUND_QUARTER": 2,
    "FUND_CHANGE": 2,
    "FUND_VALUATION": 2,
    "SOURCE_SECTOR_MEMBERS": 2,
    "PRICE_LIMITS": 2,
    "LIMIT_UP_LADDER": 3,
    "LIMIT_RESEARCH_EVENTS": 3,
    "LIMIT_RESEARCH_DAY": 3,
    "LIMIT_RESEARCH_OUTCOME": 3,
    "LIMIT_COMMONALITY": 3,
    "CROSS_SECTION": 3,
    "MARKET_BREADTH": 3,
    "CORE_PROFILE": 4,
    "MARKET_PARTICIPATION": 5,
    "MARKET_INDICES_ENV": 6,
    "D0_D1": 6,
    "STATIC_RESEARCH": 7,
    "FOCUS_FORMAL": 8,
    "FOCUS_RESEARCH_CONTEXT": 8,
    "SECTOR_PULSE": 9,
    "R03_SECTOR_NATIVE": 9,
    "SECTOR_TRANSITION": 10,
    "R03_SECTOR_ROTATION": 10,
    "R03_SECTOR_OVERLAP": 10,
    "SECTOR_FOLLOWUP": 11,
    "R03_SECTOR_LOO": 11,
    "D2_LIFECYCLE": 12,
    "FORWARD_PATH": 12,
    "COHORT_STATS": 13,
    "FORMAL_FOCUS": 14,
    "FORMAL_COHORT": 15,
    "FORMAL_BENCHMARK_M5": 16,
    "FORMAL_STRUCTURE_EVENTS": 17,
    "FEP_BASELINE": 18,
    "OBSERVATION_SEGMENTS": 19,
    "RPS_PULSE_GROUPS": 20,
}
_RAW_JOB_SCOPE = "STOCK_A_R08_BIZ08_DATA_JOB_RAW_IMPORT_R1"

_MODULES = {
    "BAOSTOCK_PRICES": ("SOURCE", "BaoStock股票日线价格", True, True),
    "BAOSTOCK_UNIVERSE": ("SOURCE", "BaoStock证券主资料与逐日名录", True, True),
    "BAOSTOCK_MARKET_INDICES": ("SOURCE", "BaoStock通用参考指数日线", True, True),
    "TDX_SECTOR_MEMBERS": ("SOURCE", "行业与GN概念成员来源", True, True),
    "CORE_PROFILE": ("BASE", "Core / Profile", True, True),
    "CROSS_SECTION": ("BASE", "全市场横截面10因子", True, True),
    "PRICE_LIMITS": ("BASE", "涨跌停限价", True, True),
    "LIMIT_UP_LADDER": ("BASE", "连板梯队", True, True),
    "MARKET_BREADTH": ("BASE", "市场宽度", True, True),
    "MARKET_PARTICIPATION": ("BASE", "成交参与", True, True),
    "MARKET_INDICES_ENV": ("BASE", "参考指数因子与市场复合环境", True, True),
    "D0": ("RESEARCH", "D0 / Seed研究", True, True),
    "D1": ("RESEARCH", "D1结构与材料变化", True, True),
    "FOCUS_FORMAL": ("RESEARCH", "Focus正式准入", True, True),
    "SECTOR_PULSE": ("RESEARCH", "行业 / GN概念PULSE", True, True),
    "SECTOR_TRANSITION": ("RESEARCH", "行业 / GN概念相邻变化", True, True),
    "SECTOR_FOLLOWUP": ("RESEARCH", "板块跨日跟踪", True, True),
    "R03_SECTOR_NATIVE": ("RESEARCH", "R03正式板块Native与资格", True, True),
    "R03_SECTOR_ROTATION": ("RESEARCH", "R03正式Rotation生命周期", True, True),
    "R03_SECTOR_OVERLAP": ("RESEARCH", "R03正式Overlap簇与代表", True, True),
    "R03_SECTOR_LOO": ("RESEARCH", "R03正式LOO与支持板块", True, True),
    "D2_LIFECYCLE": ("RESEARCH", "R04正式D2生命周期与风险排序", True, True),
    "FORWARD_PATH": ("RESEARCH", "Forward路径", True, True),
    "COHORT_STATS": ("RESEARCH", "Cohort分组统计", True, True),
    "FORMAL_FOCUS": ("RESEARCH", "R05正式Focus自动跟踪", True, True),
    "FORMAL_COHORT": ("RESEARCH", "R05正式13规则Cohort与T0登记", True, True),
    "FORMAL_BENCHMARK_M5": ("RESEARCH", "R05固定基准与M5对照", True, True),
    "FORMAL_STRUCTURE_EVENTS": ("RESEARCH", "R05原T0结构首事件", True, True),
    "FEP_BASELINE": ("RESEARCH", "FEP条件基线", True, True),
    "OBSERVATION_SEGMENTS": ("RESEARCH", "观察持续分段", True, True),
    "RPS_PULSE_GROUPS": ("RESEARCH", "RPS位次变化×板块PULSE分组", True, True),
}
_ALL_SOURCE_MODULES = frozenset(
    {
        "BAOSTOCK_PRICES",
        "BAOSTOCK_UNIVERSE",
        "BAOSTOCK_MARKET_INDICES",
        "TDX_SECTOR_MEMBERS",
    }
)
_ALL_BASE_MODULES = tuple(
    code
    for code, (layer, _label, impl, avail) in _MODULES.items()
    if layer == "BASE" and impl and avail
)
_ALL_RESEARCH_MODULES = tuple(
    code
    for code, (layer, _label, impl, avail) in _MODULES.items()
    if layer == "RESEARCH" and impl and avail
)
_ALL_SOURCE_MODULES_ORDERED = tuple(
    code
    for code, (layer, _label, impl, avail) in _MODULES.items()
    if layer == "SOURCE" and impl and avail
)
_MODULE_ORDER = tuple(_MODULES.keys())
_MODULE_DIRECT_DOWNSTREAM: dict[str, tuple[str, ...]] = {
    "PRICE_LIMITS": ("LIMIT_UP_LADDER", "CROSS_SECTION", "D0", "D1"),
    "LIMIT_UP_LADDER": ("MARKET_BREADTH", "D0"),
    "MARKET_BREADTH": ("MARKET_INDICES_ENV", "R03_SECTOR_NATIVE"),
    "MARKET_INDICES_ENV": ("R03_SECTOR_NATIVE", "D2_LIFECYCLE"),
    "CROSS_SECTION": (
        "CORE_PROFILE",
        "D0",
        "D1",
        "FOCUS_FORMAL",
        "SECTOR_PULSE",
        "R03_SECTOR_NATIVE",
        "D2_LIFECYCLE",
        "RPS_PULSE_GROUPS",
    ),
    "CORE_PROFILE": (
        "MARKET_BREADTH",
        "MARKET_PARTICIPATION",
        "D0",
        "D1",
        "FOCUS_FORMAL",
        "R03_SECTOR_NATIVE",
        "D2_LIFECYCLE",
    ),
    "MARKET_PARTICIPATION": (),
    "D0": (
        "D1",
        "FOCUS_FORMAL",
        "R03_SECTOR_NATIVE",
        "D2_LIFECYCLE",
        "FORWARD_PATH",
        "COHORT_STATS",
        "FORMAL_COHORT",
        "OBSERVATION_SEGMENTS",
        "RPS_PULSE_GROUPS",
    ),
    "D1": (
        "FOCUS_FORMAL",
        "D2_LIFECYCLE",
        "FORMAL_COHORT",
        "FORMAL_STRUCTURE_EVENTS",
        "OBSERVATION_SEGMENTS",
    ),
    "FOCUS_FORMAL": (
        "D2_LIFECYCLE",
        "COHORT_STATS",
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "OBSERVATION_SEGMENTS",
        "RPS_PULSE_GROUPS",
    ),
    "SECTOR_PULSE": (
        "FOCUS_FORMAL",
        "SECTOR_TRANSITION",
        "SECTOR_FOLLOWUP",
        "RPS_PULSE_GROUPS",
    ),
    "SECTOR_TRANSITION": ("FOCUS_FORMAL", "SECTOR_FOLLOWUP"),
    "SECTOR_FOLLOWUP": (),
    "R03_SECTOR_NATIVE": (
        "R03_SECTOR_ROTATION",
        "R03_SECTOR_OVERLAP",
        "R03_SECTOR_LOO",
        "D2_LIFECYCLE",
    ),
    "R03_SECTOR_ROTATION": ("R03_SECTOR_OVERLAP", "R03_SECTOR_LOO", "D2_LIFECYCLE"),
    "R03_SECTOR_OVERLAP": ("R03_SECTOR_LOO",),
    "R03_SECTOR_LOO": (
        "D2_LIFECYCLE",
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "FORMAL_BENCHMARK_M5",
    ),
    "D2_LIFECYCLE": (
        "FORMAL_FOCUS",
        "FORMAL_COHORT",
        "FORMAL_STRUCTURE_EVENTS",
        "FEP_BASELINE",
        "OBSERVATION_SEGMENTS",
    ),
    "FORWARD_PATH": ("COHORT_STATS", "FEP_BASELINE"),
    "COHORT_STATS": ("FEP_BASELINE",),
    "FORMAL_FOCUS": (),
    "FORMAL_COHORT": ("FORMAL_BENCHMARK_M5", "FORMAL_STRUCTURE_EVENTS"),
    "FORMAL_BENCHMARK_M5": (),
    "FORMAL_STRUCTURE_EVENTS": (),
    "FEP_BASELINE": (),
    "OBSERVATION_SEGMENTS": (),
    "RPS_PULSE_GROUPS": (),
}

_R03_UPSTREAM_INVALIDATION_TRIGGERS: tuple[str, ...] = (
    "CROSS_SECTION",
    "CORE_PROFILE",
    "D0",
)

_STAGE_LABELS: dict[str, str] = {
    "BUSINESS_RESET": "清理业务事实",
    "SOURCE_RAW": "BaoStock股票日线价格",
    "SOURCE_BAOSTOCK": "BaoStock股票日线价格",
    "SOURCE_BAOSTOCK_PRICES": "BaoStock股票日线价格",
    "SOURCE_BAOSTOCK_UNIVERSE": "BaoStock证券主资料与逐日名录",
    "SOURCE_BAOSTOCK_MARKET_INDICES": "BaoStock通用参考指数日线",
    "FUND_QUARTER": "季频财务检查",
    "FUND_CHANGE": "共享经营变化",
    "FUND_VALUATION": "RAW3 日频估值",
    "SOURCE_SECTOR_MEMBERS": "TDX行业 / GN概念成员快照",
    "CORE_PROFILE": "Core / Profile基础画像",
    "CROSS_SECTION": "全市场横截面10因子",
    "PRICE_LIMITS": "涨跌停限价",
    "LIMIT_UP_LADDER": "连板梯队",
    "LIMIT_RESEARCH_EVENTS": "涨停专题出生",
    "LIMIT_RESEARCH_DAY": "涨停专题活动观察",
    "LIMIT_RESEARCH_OUTCOME": "涨停专题期限结果",
    "LIMIT_COMMONALITY": "涨停市场共性聚合",
    "MARKET_BREADTH": "市场宽度",
    "MARKET_PARTICIPATION": "成交参与",
    "MARKET_INDICES_ENV": "参考指数因子与市场复合环境",
    "STATIC_RESEARCH": "D0场景与Seed池",
    "D0_D1": "D0启动与D1结构材料",
    "FOCUS_FORMAL": "Focus正式准入",
    "FOCUS_RESEARCH_CONTEXT": "冻结规则与T0早期板内观察",
    "SECTOR_PULSE": "行业 / 概念PULSE",
    "SECTOR_TRANSITION": "行业 / 概念相邻变化",
    "SECTOR_FOLLOWUP": "板块跨日跟踪",
    "R03_SECTOR_NATIVE": "R03正式板块Native与资格",
    "R03_SECTOR_ROTATION": "R03正式Rotation生命周期",
    "R03_SECTOR_OVERLAP": "R03正式Overlap簇与代表",
    "R03_SECTOR_LOO": "R03正式LOO与支持板块",
    "D2_LIFECYCLE": "D2生命周期、风险排序与雷达",
    "FORWARD_PATH": "Forward路径",
    "COHORT_STATS": "Cohort分组统计",
    "FORMAL_FOCUS": "R05正式Focus自动跟踪",
    "FORMAL_COHORT": "R05正式13规则Cohort与T0登记",
    "FORMAL_BENCHMARK_M5": "R05固定基准与M5对照",
    "FORMAL_STRUCTURE_EVENTS": "R05原T0结构首事件",
    "FEP_BASELINE": "FEP条件基线",
    "OBSERVATION_SEGMENTS": "观察持续分段",
    "RPS_PULSE_GROUPS": "RPS位次变化×板块PULSE分组",
}
_UNCOORDINATED_RESEARCH_CONSUMERS: tuple[tuple[str, str, str], ...] = ()
_CLEANUP_OPERATIONS = {"CLEAR_DERIVED", "CLEAR_AND_REGENERATE"}
_OPERATIONS = {
    "FILL_MISSING",
    "RECOMPUTE",
    "CLEAR_DERIVED",
    "CLEAR_AND_REGENERATE",
}

_COMPLETED_PROGRESS_STATUSES = frozenset({"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"})
