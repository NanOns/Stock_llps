"""Phase 4 字段级决策时点 `decision_at` 波段白名单合同（单一真相，零导入期磁盘 I/O）。

严格对齐 TDD §8.1 与 G5 硬红线：
1. 三个合法决策时点：
   - `EOD_1720`（T 日 17:20 盘后核心）：仅消费纯 W1 字段，物理禁止读取 18:00 复探 RRG、
     行业双轨列、温度计及全部 W2/W4/W3 字段；
   - `EVENING_2110`（T 日 21:10 晚间深度）：允许消费 W1 + 18:00 RRG/基础温度计 + W2 资金/龙虎/大宗
     + W4 财报/筹码/五灯，物理禁止读取所有受次晨 W3 覆写或依赖 W3 的列
     （`score_flow / composite_score / composite_rank / partial_composite_score / score_tier /
       score_coverage_mask / is_margin_eligible / thermometer_full / margin*`）；
     晚间无 W3 综合分只能通过显式虚拟字段 `evening_3d_composite_score` 由回测引擎现场三维合成；
   - `NEXT_OPEN_0905`（T+1 09:05 盘前全维）：允许消费 W1–W4 + W3 全维字段。
2. 全部决策时点物理永久排除本地 TDX GN 字段（`gn_code / gn_name / tdx_gn* / observed_date`），
   且对未登记的未知字段一律 Fail-Closed 拒绝，杜绝旁路偷读。
3. 消费历史仅存日级 `ann_date` 而无分钟级波段戳的 W4 财报/公告/筹码字段（及聚合了 W4 的综合评分列）时，
   自动标注 `NON_PIT_WAVE_APPROX` 并列明触发字段。
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_EOD_1720,
    DECISION_AT_EVENING_2110,
    DECISION_AT_NEXT_OPEN_0905,
    ENTRY_TIMING_T1_CLOSE,
    ENTRY_TIMING_T1_OPEN,
    ENTRY_TIMING_T2_OPEN,
    PIT_WAVE_TAG_APPROX,
    PIT_WAVE_TAG_STRICT,
    VALID_DECISION_AT,
    VALID_ENTRY_TIMINGS,
)

# 晚间无 W3 三维现场合成虚拟字段名（供 EVENING_2110 安全使用，禁止读落盘 partial_composite_score）
VIRTUAL_EVENING_3D_COMPOSITE_FIELD: str = "evening_3d_composite_score"

DECISION_AT_ORDER: dict[str, int] = {
    DECISION_AT_EOD_1720: 1,
    DECISION_AT_EVENING_2110: 2,
    DECISION_AT_NEXT_OPEN_0905: 3,
}

# 入口时点相对决策日 T 的交易日偏移与价格点语义（仅允许 T+1 及以后）
ENTRY_TIMING_SPEC: dict[str, tuple[int, str]] = {
    ENTRY_TIMING_T1_OPEN: (1, "OPEN"),
    ENTRY_TIMING_T1_CLOSE: (1, "CLOSE"),
    ENTRY_TIMING_T2_OPEN: (2, "OPEN"),
}

# ---------- 各波段首次可见字段精确分组（两两互斥，覆盖全湖正式派生表） ----------

# 1) 纯 W1（17:20 盘后核心：价格双管道、基础估值、限价四态、申万 PIT 基础指标与 17:20 锁死基础榜）
W1_PURE_FIELDS: frozenset[str] = frozenset(
    {
        # daily_cross_section 基础身份与行情/估值/RPS/量价原语
        "trade_date",
        "ts_code",
        "bar_state",
        "is_research_universe",
        "is_bj",
        "is_st",
        "is_delisting_period",
        "sw_l1_code",
        "sw_l2_code",
        "sw_l3_code",
        "raw_close",
        "pct_chg",
        "raw_amount",
        "up_limit",
        "down_limit",
        "turnover_rate",
        "turnover_rate_f",
        "turnover_pct60",
        "total_mv",
        "circ_mv",
        "pe_ttm",
        "pb",
        "ps_ttm",
        "dv_ttm",
        "pe_ttm_pct5y",
        "pb_pct5y",
        "dv_ttm_pct5y",
        "rps5",
        "rps5_chg1",
        "rps5_chg3",
        "rps20",
        "rps20_chg1",
        "rps20_chg3",
        "rps60",
        "rps120",
        "ma_bull",
        "bias20_atr",
        "ma20_slope_atr",
        "amount_ratio20",
        "clv",
        "pos60",
        "dist_to_high20",
        "volatility20",
        "sw_l2_rs20_pct",
        "tech_risk_flags",
        "tech_risk_valid_mask",
        "score_momentum_w1",
        "score_safety_tech",
        "score_price_base",
        "score_price_base_rank",
        "exclusion_reason",
        # price_features_by_sym 纯 W1 列
        "is_intraday_suspend",
        "missing_cumsum",
        "adj_factor",
        "raw_open",
        "raw_high",
        "raw_low",
        "raw_pre_close",
        "raw_vol",
        "hfq_open",
        "hfq_high",
        "hfq_low",
        "hfq_close",
        "hfq_ma5",
        "hfq_ma10",
        "hfq_ma20",
        "hfq_ma60",
        "hfq_ma120",
        "hfq_ma250",
        "hfq_atr20",
        "hfq_prior_high20",
        "hfq_prior_low20",
        "ret1",
        "ret3",
        "ret5",
        "ret20",
        "ret60",
        "amount_ma20",
        "range_ratio20",
        # limit_events / limit_daily_status 纯 W1 列
        "board_group",
        "limit_regime_status",
        "limit_reason",
        "is_limit_up",
        "is_limit_down",
        "is_broken_limit_up",
        "is_one_word_up",
        "streak_days",
        "streak_status",
        "prior_pattern",
        "pre_ret5",
        "pre_pos20",
        # sector_daily_metrics 纯 W1（无 18:00 指数依赖）基础列
        "sector_level",
        "sector_code",
        "sector_name",
        "member_count",
        "active_count",
        "suspended_count",
        "missing_count",
        "conflict_count",
        "coverage_ratio",
        "rs5_pct",
        "rs20_pct",
        "breadth",
        "ma20_width",
        "top1_amount_concentration",
        "limit_up_count",
        "limit_up_count_ex_st",
        "expected_limit_up",
        "excess_limit_up",
        "expected_limit_up_ex_st",
        "excess_limit_up_ex_st",
        "commonality_lift",
        "commonality_lift_ex_st",
        "evolution_status",
        "evolution_continued",
        "evolution_added",
        "evolution_left",
        "evolution_migrated_in",
        "evolution_migrated_out",
        "evolution_streak_days",
        "evolution_continued_ex_st",
        "evolution_added_ex_st",
        "evolution_left_ex_st",
        "evolution_migrated_in_ex_st",
        "evolution_migrated_out_ex_st",
        "evolution_streak_days_ex_st",
    }
)

# 2) 18:00 指数复探后可见：行业净值(依赖399317.SZ门控)、RRG轮动、行业基础强弱分与盘后基础温度计（EOD_1720 物理禁止）
INDEX_1800_FIELDS: frozenset[str] = frozenset(
    {
        "sector_index_val",
        "rs_raw",
        "rs_momentum_raw",
        "rs_ratio",
        "rs_momentum",
        "rrg_quadrant",
        "rrg_prev_quadrant",
        "rrg_quadrant_streak",
        "sector_price_strength",
        "sector_score_coverage_mask",
        "sw_l2_price_strength",
        "sw_l2_rrg_quadrant",
        "sw_l2_rs_ratio",
        "sw_l2_rs_momentum",
        "regime_period",
        "thermometer_eod",
        "eod_dim_coverage",
        "eod_ready",
        "mkt02_breadth_delta3",
        "market_env_label",
        "raw_env_label",
        "env_display_status",
        "trend_axis",
        "breadth_axis",
        "participation_axis",
        "pressure_axis",
        "hsgt_channel_closed",
        "hsgt_status",
        "pct_sample_count",
        "warmup_status",
        "raw_hs300_trend",
        "raw_style_scissor",
        "raw_amount_ma20_yuan",
        "raw_advance_ratio",
        "raw_seal_rate",
        "raw_max_streak",
        "max_streak_is_lower_bound",
        "raw_hsgt_net_m",
        "pct_trend_scissor",
        "pct_amount_ma20",
        "pct_advance_ratio",
        "pct_limit_heat",
        "pct_hsgt_net",
        "change_summary",
    }
)

# 3) W2（20:30–21:05 晚间主力资金、龙虎榜、大宗与 M4 行业聚合回填列，EOD_1720 物理禁止）
W2_FLOW_FIELDS: frozenset[str] = frozenset(
    {
        "moneyflow_net_yuan",
        "moneyflow_net_ratio",
        "moneyflow_covered_amount",
        "median_pe_ttm_pct5y",
        "flow_5d_ratio",
        "flow_20d_ratio",
        "sector_strength_score",
        "sw_l2_strength_score",
        "score_momentum",
    }
)

# 4) W4（21:00 财报/公告/筹码/基本面五灯/三正向，EOD_1720 物理禁止；历史仅日级 ann_date，触发 NON_PIT_WAVE_APPROX）
W4_FUND_CHIPS_FIELDS: frozenset[str] = frozenset(
    {
        "f_score",
        "sue",
        "sloan_accrual",
        "risk_flags",
        "risk_valid_mask",
        "positive_flags",
        "positive_valid_mask",
        "score_safety",
        "score_safety_known",
        "score_safety_min",
        "score_safety_max",
        "unknown_risk_count",
        "safety_eval_status",
        "score_fundamental",
        "fundamental_applicable_group",
        "score_fundamental_group_pct",
        VIRTUAL_EVENING_3D_COMPOSITE_FIELD,
    }
)

# 5) W3（次交易日 09:05 两融及受 W3 覆写/依赖的全维评分列，EOD_1720 与 EVENING_2110 物理禁止）
W3_NEXT_OPEN_FIELDS: frozenset[str] = frozenset(
    {
        "margin_net_buy_ratio",
        "is_margin_eligible",
        "score_flow",
        "composite_score",
        "composite_rank",
        "partial_composite_score",
        "score_tier",
        "score_coverage_mask",
        "thermometer_full",
        "full_dim_coverage",
        "full_ready",
        "raw_margin_delta_rzye",
        "pct_margin_delta",
        "rzye",
        "rzmre",
        "rzche",
        "rqye",
        "rzrqye",
    }
)

# 凡依赖 W4 日级公告/财报/筹码事实的字段（含综合主榜与晚间三维合成），历史回测自动标 NON_PIT_WAVE_APPROX
W4_APPROX_TRIGGER_FIELDS: frozenset[str] = W4_FUND_CHIPS_FIELDS | frozenset(
    {
        "composite_score",
        "composite_rank",
        "partial_composite_score",
        "score_tier",
        "score_coverage_mask",
    }
)

# 全波段永久物理禁用字段（本地 TDX GN 仅当日展示，严禁进入一切因子与回测路径）
FORBIDDEN_TDX_GN_EXACT_FIELDS: frozenset[str] = frozenset(
    {
        "gn_code",
        "gn_name",
        "observed_date",
        "tdx_gn_today_only",
    }
)
FORBIDDEN_TDX_GN_PREFIXES: tuple[str, ...] = ("tdx_gn", "gn_")

# 各波段累计白名单（严格递增，Fail-Closed）
DECISION_AT_ALLOWED_FIELDS: dict[str, frozenset[str]] = {
    DECISION_AT_EOD_1720: W1_PURE_FIELDS,
    DECISION_AT_EVENING_2110: (
        W1_PURE_FIELDS | INDEX_1800_FIELDS | W2_FLOW_FIELDS | W4_FUND_CHIPS_FIELDS
    ),
    DECISION_AT_NEXT_OPEN_0905: (
        W1_PURE_FIELDS
        | INDEX_1800_FIELDS
        | W2_FLOW_FIELDS
        | W4_FUND_CHIPS_FIELDS
        | W3_NEXT_OPEN_FIELDS
    ),
}

# 字段 -> 最早合法决策时点映射表
FIELD_EARLIEST_DECISION_AT: dict[str, str] = {}
for _f in W1_PURE_FIELDS:
    FIELD_EARLIEST_DECISION_AT[_f] = DECISION_AT_EOD_1720
for _f in INDEX_1800_FIELDS | W2_FLOW_FIELDS | W4_FUND_CHIPS_FIELDS:
    FIELD_EARLIEST_DECISION_AT[_f] = DECISION_AT_EVENING_2110
for _f in W3_NEXT_OPEN_FIELDS:
    FIELD_EARLIEST_DECISION_AT[_f] = DECISION_AT_NEXT_OPEN_0905

# 模块加载期轻量纯内存不变量守卫：保证五个波段字段分组两两严格互斥
assert len(W1_PURE_FIELDS) + len(INDEX_1800_FIELDS) + len(W2_FLOW_FIELDS) + len(
    W4_FUND_CHIPS_FIELDS
) + len(W3_NEXT_OPEN_FIELDS) == len(FIELD_EARLIEST_DECISION_AT), (
    "decision_contract 波段字段分组存在重叠定义，请检查单一真相表"
)


class DecisionAtViolationError(ValueError):
    """字段级 decision_at 波段白名单或 TDX GN 物理排除违例错误。"""

    def __init__(
        self,
        message: str,
        *,
        code: str,
        decision_at: str,
        violating_fields: tuple[str, ...] = (),
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.decision_at = decision_at
        self.violating_fields = violating_fields


@dataclass(frozen=True)
class DecisionContractValidation:
    """字段级决策时点校验结果与诚实 PIT 波段标注。"""

    decision_at: str
    entry_timing: str
    entry_session_offset: int
    entry_price_point: str
    validated_fields: tuple[str, ...]
    uses_virtual_evening_3d: bool
    pit_wave_tag: str  # STRICT_WAVE_PIT / NON_PIT_WAVE_APPROX
    approx_trigger_fields: tuple[str, ...]

    def to_metadata(self) -> dict[str, object]:
        return {
            "decision_at": self.decision_at,
            "entry_timing": self.entry_timing,
            "entry_session_offset": self.entry_session_offset,
            "entry_price_point": self.entry_price_point,
            "validated_fields": list(self.validated_fields),
            "uses_virtual_evening_3d": self.uses_virtual_evening_3d,
            "pit_wave_tag": self.pit_wave_tag,
            "approx_trigger_fields": list(self.approx_trigger_fields),
        }


def is_forbidden_tdx_gn_field(field_name: str) -> bool:
    """判定字段是否属于物理禁用的本地 TDX GN 概念字段。"""
    low = str(field_name or "").strip().lower()
    if low in FORBIDDEN_TDX_GN_EXACT_FIELDS:
        return True
    return any(low.startswith(prefix) for prefix in FORBIDDEN_TDX_GN_PREFIXES)


def normalize_decision_at(decision_at: str) -> str:
    """规范化并强校验决策时点枚举。"""
    key = str(decision_at or "").strip().upper()
    if key not in VALID_DECISION_AT:
        raise DecisionAtViolationError(
            f"不支持的决策时点 decision_at={decision_at!r}，仅允许 {sorted(VALID_DECISION_AT)}",
            code="INVALID_DECISION_AT",
            decision_at=str(decision_at),
        )
    return key


def normalize_entry_timing(entry_timing: str | None) -> str:
    """规范化并强校验首个可交易入口点（严禁 T0 当日盘后/收盘偷价）。"""
    key = (
        ENTRY_TIMING_T1_OPEN
        if entry_timing is None or not str(entry_timing).strip()
        else str(entry_timing).strip().upper()
    )
    if key not in VALID_ENTRY_TIMINGS:
        raise DecisionAtViolationError(
            f"不支持的可交易入口时点 entry_timing={entry_timing!r}，仅允许 {sorted(VALID_ENTRY_TIMINGS)}",
            code="INVALID_ENTRY_TIMING",
            decision_at="",
        )
    return key


def is_decision_at_at_least(actual: str, required: str) -> bool:
    """校验实际决策时点是否不早于模板/策略要求的最低决策时点。"""
    act = normalize_decision_at(actual)
    req = normalize_decision_at(required)
    return DECISION_AT_ORDER[act] >= DECISION_AT_ORDER[req]


def validate_decision_at_fields(
    decision_at: str,
    fields: Iterable[str],
    *,
    entry_timing: str | None = None,
    min_required_decision_at: str | None = None,
) -> DecisionContractValidation:
    """对全部消费字段执行物理白名单校验（Fail-Closed，严禁越波段偷读与 TDX GN 混入）。"""
    eff_dec = normalize_decision_at(decision_at)
    eff_entry = normalize_entry_timing(entry_timing)

    if min_required_decision_at is not None:
        req_dec = normalize_decision_at(min_required_decision_at)
        if DECISION_AT_ORDER[eff_dec] < DECISION_AT_ORDER[req_dec]:
            raise DecisionAtViolationError(
                f"策略/模板锁定最低决策时点为 {req_dec}，禁止在更早波段 {eff_dec} 下运行",
                code="DECISION_AT_TOO_EARLY",
                decision_at=eff_dec,
            )

    cleaned = tuple(sorted({str(f).strip() for f in fields if str(f).strip()}))
    allowed = DECISION_AT_ALLOWED_FIELDS[eff_dec]

    tdx_bad: list[str] = []
    wave_leak_bad: list[str] = []
    unknown_bad: list[str] = []

    for fld in cleaned:
        if is_forbidden_tdx_gn_field(fld):
            tdx_bad.append(fld)
            continue
        if fld in allowed:
            continue
        if fld in FIELD_EARLIEST_DECISION_AT:
            wave_leak_bad.append(fld)
        else:
            unknown_bad.append(fld)

    if tdx_bad:
        raise DecisionAtViolationError(
            f"本地 TDX GN 字段 {tdx_bad} 在全部因子与回测路径物理排除",
            code="TDX_GN_FORBIDDEN_IN_BACKTEST",
            decision_at=eff_dec,
            violating_fields=tuple(tdx_bad),
        )
    if wave_leak_bad:
        detail = ", ".join(
            f"{f}(最早可用={FIELD_EARLIEST_DECISION_AT[f]})" for f in wave_leak_bad
        )
        raise DecisionAtViolationError(
            f"决策时点 {eff_dec} 物理禁止读取晚波段字段：{detail}",
            code="DECISION_AT_WAVE_LEAKAGE",
            decision_at=eff_dec,
            violating_fields=tuple(wave_leak_bad),
        )
    if unknown_bad:
        raise DecisionAtViolationError(
            f"决策时点 {eff_dec} 拒绝未登记于字段级波段白名单的未知字段：{unknown_bad}",
            code="DECISION_AT_UNKNOWN_FIELD",
            decision_at=eff_dec,
            violating_fields=tuple(unknown_bad),
        )

    approx_fields = tuple(sorted(f for f in cleaned if f in W4_APPROX_TRIGGER_FIELDS))
    pit_tag = PIT_WAVE_TAG_APPROX if approx_fields else PIT_WAVE_TAG_STRICT
    offset, point = ENTRY_TIMING_SPEC[eff_entry]

    return DecisionContractValidation(
        decision_at=eff_dec,
        entry_timing=eff_entry,
        entry_session_offset=offset,
        entry_price_point=point,
        validated_fields=cleaned,
        uses_virtual_evening_3d=(VIRTUAL_EVENING_3D_COMPOSITE_FIELD in cleaned),
        pit_wave_tag=pit_tag,
        approx_trigger_fields=approx_fields,
    )


def get_allowed_fields_for_decision_at(decision_at: str) -> frozenset[str]:
    """返回指定决策时点下物理允许消费的全部白名单字段集合。"""
    return DECISION_AT_ALLOWED_FIELDS[normalize_decision_at(decision_at)]


__all__ = [
    "DECISION_AT_ALLOWED_FIELDS",
    "DECISION_AT_ORDER",
    "DecisionAtViolationError",
    "DecisionContractValidation",
    "ENTRY_TIMING_SPEC",
    "FIELD_EARLIEST_DECISION_AT",
    "FORBIDDEN_TDX_GN_EXACT_FIELDS",
    "FORBIDDEN_TDX_GN_PREFIXES",
    "INDEX_1800_FIELDS",
    "VIRTUAL_EVENING_3D_COMPOSITE_FIELD",
    "W1_PURE_FIELDS",
    "W2_FLOW_FIELDS",
    "W3_NEXT_OPEN_FIELDS",
    "W4_APPROX_TRIGGER_FIELDS",
    "W4_FUND_CHIPS_FIELDS",
    "get_allowed_fields_for_decision_at",
    "is_decision_at_at_least",
    "is_forbidden_tdx_gn_field",
    "normalize_decision_at",
    "normalize_entry_timing",
    "validate_decision_at_fields",
]
