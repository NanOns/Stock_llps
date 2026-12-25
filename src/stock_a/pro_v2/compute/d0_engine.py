"""Tushare Pro V2 工作项 15：D0 四场景、父峰竞争与三层资格纯计算引擎（无 I/O）。

严格对齐现役旧核（d0_launch_raw / d0_pb_continue / d0_price_facts / admission）数学合同与
Pro V2 静态 HFQ 坐标契约（零未来缩放）：
- LAUNCH_CONFIRM：严格前 20 官方会话 PHC20/PHH20/AMR20 + ret1>0 + CLV>=0.60 + 排冲高回落，冻结 T0_PHC20；
- RECOVERY_TURN：R5 vs R20 竞争（两真取 R20，R20 未知绝不降级 R5）+ 5 项动量/量能/均线偏离条件；
- STRONG_PULLBACK：逐 t-1 合法 FORMAL 父 episode 与冻结 PeakEvent 评估 13 项谓词，多父 OR 归约（TRUE>UNKNOWN>FALSE）；
- TREND_CONTINUE：8 项谓词，依赖原始 LOO 板块确认（严禁读当日板块 D2），无旧锚且证不适用时允许 T0_MA20_FALLBACK；
- 三层资格严格分离：raw_state / formal_state / today_applied（今日应用门留在 D2 P16，不回写原始场景）。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, localcontext
from fractions import Fraction
import math
from typing import Any, Mapping, Sequence

from stock_a.pro_v2.compute.thresholds import (
    D0_CONT_AMR_MAX,
    D0_CONT_AMR_MIN,
    D0_CONT_CLV_MIN,
    D0_CONT_RPS20_MIN,
    D0_DAMAGE_CLOSE_MA20_MAX,
    D0_LAUNCH_AMR_MIN,
    D0_LAUNCH_CLV_MIN,
    D0_LIQ20_THRESHOLD_CNY,
    D0_PB_CLV_MIN,
    D0_PB_CONTRACTION_MAX,
    D0_PB_DRAWDOWN_MAX,
    D0_PB_DRAWDOWN_MIN,
    D0_PB_MA10_TOLERANCE,
    D0_PB_MA20_CONTROL_MIN,
    D0_PB_OLS_R2_MIN,
    D0_RECOVERY_AMR_MIN,
    D0_RECOVERY_CLOSE_MA20_MIN,
    D0_RECOVERY_CLV_MIN,
    D0_SEVERE_DROP_FLOOR_RET1,
    D0_SEVERE_DROP_RET1_MAX,
)

D0_ENGINE_CONTRACT = "PRO_V2_D0_ENGINE_R1"
D0_SCENARIOS: tuple[str, ...] = (
    "LAUNCH_CONFIRM",
    "STRONG_PULLBACK",
    "RECOVERY_TURN",
    "TREND_CONTINUE",
)

# 冻结精确分数阈值统一引用 thresholds.py 单一真相
_LAUNCH_CLV_MIN = D0_LAUNCH_CLV_MIN
_LAUNCH_AMR_MIN = D0_LAUNCH_AMR_MIN
_RECOVERY_CLV_MIN = D0_RECOVERY_CLV_MIN
_RECOVERY_AMR_MIN = D0_RECOVERY_AMR_MIN
_RECOVERY_CLOSE_MA20_MIN = D0_RECOVERY_CLOSE_MA20_MIN
_DAMAGE_CLOSE_MA20_MAX = D0_DAMAGE_CLOSE_MA20_MAX
_SEVERE_DROP_RET1_MAX = D0_SEVERE_DROP_RET1_MAX
_SEVERE_DROP_FLOOR_RET1 = D0_SEVERE_DROP_FLOOR_RET1
_LIQ20_THRESHOLD_CNY = D0_LIQ20_THRESHOLD_CNY
_PB_DRAWDOWN_MIN = D0_PB_DRAWDOWN_MIN
_PB_DRAWDOWN_MAX = D0_PB_DRAWDOWN_MAX
_PB_MA20_CONTROL_MIN = D0_PB_MA20_CONTROL_MIN
_PB_OLS_R2_MIN = D0_PB_OLS_R2_MIN
_PB_CONTRACTION_MAX = D0_PB_CONTRACTION_MAX
_PB_CLV_MIN = D0_PB_CLV_MIN
_PB_MA10_TOLERANCE = D0_PB_MA10_TOLERANCE
_CONT_RPS20_MIN = D0_CONT_RPS20_MIN
_CONT_AMR_MIN = D0_CONT_AMR_MIN
_CONT_AMR_MAX = D0_CONT_AMR_MAX
_CONT_CLV_MIN = D0_CONT_CLV_MIN


def to_fraction(
    val: Any, *, positive: bool = False, nonnegative: bool = False
) -> Fraction | None:
    """将有限标量无损转为 Fraction；None/NaN/Inf/bool 或违反符号约束返回 None。"""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, Fraction):
        out = val
    elif isinstance(val, int):
        out = Fraction(val)
    elif isinstance(val, Decimal):
        if not val.is_finite():
            return None
        out = Fraction(val)
    elif isinstance(val, float):
        if not math.isfinite(val):
            return None
        try:
            out = Fraction(Decimal(str(val)))
        except (InvalidOperation, ValueError):
            return None
    else:
        try:
            dec = Decimal(str(val).strip())
            if not dec.is_finite():
                return None
            out = Fraction(dec)
        except (InvalidOperation, ValueError):
            return None
    if positive and out <= 0:
        return None
    if nonnegative and out < 0:
        return None
    return out


def tri_not(state: str) -> str:
    if state == "TRUE":
        return "FALSE"
    if state == "FALSE":
        return "TRUE"
    return "UNKNOWN"


def tri_and(states: Sequence[str]) -> str:
    if any(s == "FALSE" for s in states):
        return "FALSE"
    if all(s == "TRUE" for s in states):
        return "TRUE"
    return "UNKNOWN"


def tri_or(states: Sequence[str]) -> str:
    if any(s == "TRUE" for s in states):
        return "TRUE"
    if all(s == "FALSE" for s in states):
        return "FALSE"
    return "UNKNOWN"


def tri_from_bool(val: bool | None) -> str:
    if val is True:
        return "TRUE"
    if val is False:
        return "FALSE"
    return "UNKNOWN"


@dataclass(frozen=True)
class D0BarRow:
    """单只股票在单个官方交易日的规范行情输入（静态 HFQ + RAW 成交额）。"""

    trade_date: date
    ordinal: int
    bar_state: str  # ACTUAL / SUSPENDED / DATA_MISSING / PRE_LISTING / POST_DELISTING / UNKNOWN
    hfq_open: Fraction | None
    hfq_high: Fraction | None
    hfq_low: Fraction | None
    hfq_close: Fraction | None
    raw_amount: Fraction | None
    adj_factor: Fraction | None = None

    @property
    def is_valid_actual_ohlc(self) -> bool:
        if self.bar_state != "ACTUAL":
            return False
        o, h, l, c = self.hfq_open, self.hfq_high, self.hfq_low, self.hfq_close
        if o is None or h is None or l is None or c is None:
            return False
        if min(o, h, l, c) <= 0:
            return False
        return l <= min(o, c) <= max(o, c) <= h

    @property
    def is_valid_actual_close(self) -> bool:
        return (
            self.bar_state == "ACTUAL"
            and self.hfq_close is not None
            and self.hfq_close > 0
        )


@dataclass(frozen=True)
class D0PredicateResult:
    """单个谓词的三态判定与可核验输入证据。"""

    state: str  # TRUE / FALSE / UNKNOWN
    reason_code: str
    value: Fraction | None = None
    threshold: Fraction | None = None
    operator: str | None = None
    soft_kind: str | None = None


@dataclass(frozen=True)
class D0FrozenLine:
    """正式准入事件的冻结失效线（从 t+1 起生效，静态 HFQ 坐标永不缩放）。"""

    value: Fraction
    coordinate_id: str  # "STATIC_HFQ"
    source_ref: (
        str  # T0_PHC20 / T0_MA20 / T0_MA5 / PRIOR_SUPPORT_LOWER / T0_MA20_FALLBACK
    )
    window_ref: str
    effective_ordinal: int


@dataclass(frozen=True)
class D0AdmittedEvent:
    """P14 正式准入事件（尚未经 P16 同日退出应用门裁决）。"""

    event_id: str
    ts_code: str
    trade_date: date
    session_ordinal: int
    scenario: str
    failure_line: D0FrozenLine
    linked_anchor_id: str | None
    prior_episode_id: str | None
    evidence_ref: str


@dataclass(frozen=True)
class D0AdmissionResult:
    """三层资格记录：raw_state / formal_state / status / event（today_applied 留 D2）。"""

    raw_state: str  # TRUE / FALSE / UNKNOWN
    formal_state: str  # TRUE / FALSE / UNKNOWN / NOT_ENABLED_IN_SCOPE
    status: str  # READY / BLOCKED / NOT_READY / NOT_REQUIRED / DIAGNOSTIC
    reason: str
    event: D0AdmittedEvent | None


@dataclass(frozen=True)
class PeakEvent:
    """父 FORMAL episode 的冻结峰值事件；今日新峰仅从 t+1 起供 STRONG_PULLBACK 使用。"""

    peak_event_id: str
    ts_code: str
    parent_episode_id: str
    peak_date: date
    peak_ordinal: int
    peak_seq: int
    peak_high: Fraction
    peak_close: Fraction
    coordinate_id: str
    created_from: str  # BIRTH_INITIAL / NEW_HIGH


@dataclass(frozen=True)
class FormalParentContext:
    """t-1 合法 FORMAL 父 episode 及其冻结峰与关联旧支撑锚上下文。"""

    episode_id: str
    ts_code: str
    scenario: str
    birth_ordinal: int
    prior_peak: PeakEvent | None
    support_anchor_id: str | None
    support_lower: Fraction | None
    support_valid_state: str  # TRUE / FALSE / UNKNOWN / NOT_APPLICABLE


@dataclass(frozen=True)
class D0ScenarioResult:
    """单场景完整评估结果（保留原始谓词明细、逐父明细与全部正式准入事件）。"""

    scenario: str
    raw_state: str  # TRUE / FALSE / UNKNOWN
    main_reason: str
    predicates: dict[str, D0PredicateResult]
    admissions: tuple[D0AdmissionResult, ...]
    admitted_events: tuple[D0AdmittedEvent, ...]
    parent_details: tuple[dict[str, Any], ...] = ()
    extra: dict[str, Any] | None = None


def make_peak_event_id(
    *,
    parent_episode_id: str,
    peak_ordinal: int,
    peak_high: Fraction,
    peak_close: Fraction,
    coordinate_id: str = "STATIC_HFQ",
) -> str:
    return repr(
        (
            D0_ENGINE_CONTRACT,
            "PEAK_EVENT",
            parent_episode_id,
            peak_ordinal,
            peak_high,
            peak_close,
            coordinate_id,
        )
    )


def create_birth_peak_event(
    *,
    ts_code: str,
    parent_episode_id: str,
    birth_date: date,
    birth_ordinal: int,
    high: Fraction,
    close: Fraction,
    coordinate_id: str = "STATIC_HFQ",
) -> PeakEvent:
    if high <= 0 or close <= 0 or close > high:
        raise ValueError("出生峰值 OHLC 非法")
    peak_id = make_peak_event_id(
        parent_episode_id=parent_episode_id,
        peak_ordinal=birth_ordinal,
        peak_high=high,
        peak_close=close,
        coordinate_id=coordinate_id,
    )
    return PeakEvent(
        peak_event_id=peak_id,
        ts_code=ts_code,
        parent_episode_id=parent_episode_id,
        peak_date=birth_date,
        peak_ordinal=birth_ordinal,
        peak_seq=1,
        peak_high=high,
        peak_close=close,
        coordinate_id=coordinate_id,
        created_from="BIRTH_INITIAL",
    )


def evaluate_new_peak_event(
    *,
    ts_code: str,
    parent_episode_id: str,
    prior_peak: PeakEvent,
    bar: D0BarRow,
    coordinate_id: str = "STATIC_HFQ",
) -> PeakEvent | None:
    """严格创新高（H > prior_peak.peak_high，同高取最早）生成新 PeakEvent。"""
    if prior_peak.parent_episode_id != parent_episode_id:
        raise ValueError("旧峰值与父 episode 不匹配")
    if bar.ordinal <= prior_peak.peak_ordinal:
        raise ValueError("新峰会话序号必须严格晚于旧峰")
    if prior_peak.coordinate_id != coordinate_id:
        return None
    if not bar.is_valid_actual_ohlc:
        return None
    assert bar.hfq_high is not None and bar.hfq_close is not None
    if bar.hfq_high <= prior_peak.peak_high:
        return None
    peak_id = make_peak_event_id(
        parent_episode_id=parent_episode_id,
        peak_ordinal=bar.ordinal,
        peak_high=bar.hfq_high,
        peak_close=bar.hfq_close,
        coordinate_id=coordinate_id,
    )
    return PeakEvent(
        peak_event_id=peak_id,
        ts_code=ts_code,
        parent_episode_id=parent_episode_id,
        peak_date=bar.trade_date,
        peak_ordinal=bar.ordinal,
        peak_seq=prior_peak.peak_seq + 1,
        peak_high=bar.hfq_high,
        peak_close=bar.hfq_close,
        coordinate_id=coordinate_id,
        created_from="NEW_HIGH",
    )


# ---------- D0 共享辅助原语 ----------


def _validate_strict_window(
    bars: Sequence[D0BarRow], target_date: date, min_len: int
) -> tuple[bool, str | None]:
    if not bars or bars[-1].trade_date != target_date:
        return False, "OFFICIAL_WINDOW_INVALID"
    ordinals = [b.ordinal for b in bars]
    if ordinals != list(range(ordinals[0], ordinals[0] + len(ordinals))):
        return False, "OFFICIAL_WINDOW_NON_CONTIGUOUS"
    if len(bars) < min_len:
        return False, "OFFICIAL_WINDOW_LEFT_TRUNCATED"
    return True, None


def _strict_ma(
    bars: Sequence[D0BarRow], end_idx: int, period: int
) -> tuple[Fraction | None, str | None]:
    if end_idx < period - 1:
        return None, "OFFICIAL_WINDOW_LEFT_TRUNCATED"
    window = bars[end_idx - period + 1 : end_idx + 1]
    for b in window:
        if not b.is_valid_actual_close:
            return None, f"BAR_STATE_{b.bar_state}"
    return sum(
        (b.hfq_close for b in window if b.hfq_close is not None), Fraction(0)
    ) / period, None


def _strict_amr20(
    bars: Sequence[D0BarRow], end_idx: int
) -> tuple[Fraction | None, str | None]:
    if end_idx < 20:
        return None, "OFFICIAL_WINDOW_LEFT_TRUNCATED"
    window = bars[end_idx - 20 : end_idx + 1]
    amounts: list[Fraction] = []
    for b in window:
        if b.bar_state != "ACTUAL" or b.raw_amount is None or b.raw_amount < 0:
            return None, f"RAW_AMOUNT_UNAVAILABLE_{b.bar_state}"
        amounts.append(b.raw_amount)
    prior_mean = sum(amounts[:-1], Fraction(0)) / 20
    if prior_mean <= 0:
        return None, "AMOUNT_MEAN_DENOMINATOR_ZERO"
    return amounts[-1] / prior_mean, None


def compute_d0_first_day_damage(
    bars: Sequence[D0BarRow], target_date: date
) -> tuple[str, str, Fraction | None]:
    """严格 20 官方会话（t-19..t）计算 C / MA20 < 97/100。"""
    ok, err = _validate_strict_window(bars, target_date, 20)
    if not ok:
        return "UNKNOWN", err or "OFFICIAL_WINDOW_INVALID", None
    window = bars[-20:]
    closes: list[Fraction] = []
    for b in window:
        if not b.is_valid_actual_close:
            return "UNKNOWN", f"BAR_STATE_{b.bar_state}", None
        assert b.hfq_close is not None
        closes.append(b.hfq_close)
    ma20 = sum(closes, Fraction(0)) / 20
    ratio = closes[-1] / ma20
    damaged = ratio < _DAMAGE_CLOSE_MA20_MAX
    return (
        "TRUE" if damaged else "FALSE",
        "DAMAGE_THRESHOLD_TRUE" if damaged else "DAMAGE_THRESHOLD_FALSE",
        ratio,
    )


def compute_d0_liq20(
    bars: Sequence[D0BarRow],
    target_date: date,
    *,
    threshold_cny: Fraction = _LIQ20_THRESHOLD_CNY,
) -> tuple[str, str, Fraction | None]:
    """严格前 20 官方会话（t-20..t-1）RAW CNY 成交额中位数 >= 20,000,000。"""
    ok, err = _validate_strict_window(bars, target_date, 21)
    if not ok:
        return "UNKNOWN", err or "OFFICIAL_WINDOW_INVALID", None
    prior_20 = bars[-21:-1]
    amounts: list[Fraction] = []
    for b in prior_20:
        if b.bar_state != "ACTUAL" or b.raw_amount is None or b.raw_amount < 0:
            return "UNKNOWN", f"RAW_AMOUNT_UNAVAILABLE_{b.bar_state}", None
        amounts.append(b.raw_amount)
    ordered = sorted(amounts)
    median_cny = (ordered[9] + ordered[10]) / 2
    passed = median_cny >= threshold_cny
    return (
        "TRUE" if passed else "FALSE",
        "LIQ20_THRESHOLD_TRUE" if passed else "LIQ20_THRESHOLD_FALSE",
        median_cny,
    )


def compute_d0_prior5_below(
    bars: Sequence[D0BarRow], target_date: date
) -> tuple[str, str, int | None]:
    """严格前 24 官方会话（t-24..t-1），统计 t-5..t-1 各自 C[k] <= 自身 MA20[k] 天数（>=2 为 TRUE）。"""
    ok, err = _validate_strict_window(bars, target_date, 25)
    if not ok:
        return "UNKNOWN", err or "OFFICIAL_WINDOW_INVALID", None
    prior_24 = bars[-25:-1]
    closes: list[Fraction] = []
    for b in prior_24:
        if not b.is_valid_actual_close:
            return "UNKNOWN", f"BAR_STATE_{b.bar_state}", None
        assert b.hfq_close is not None
        closes.append(b.hfq_close)
    below_count = 0
    for idx in range(19, 24):
        ma20_k = sum(closes[idx - 19 : idx + 1], Fraction(0)) / 20
        if closes[idx] <= ma20_k:
            below_count += 1
    passed = below_count >= 2
    return (
        "TRUE" if passed else "FALSE",
        "PRIOR5_BELOW_TRUE" if passed else "PRIOR5_BELOW_FALSE",
        below_count,
    )


def compute_d0_severe_drop(
    bars: Sequence[D0BarRow], target_date: date
) -> tuple[str, str, Fraction | None]:
    """ret1 <= -0.08 OR logret1 <= -max(-ln(0.96), 2 * prior_sigma20)；ret1 > 0 直接排除。"""
    ok, err = _validate_strict_window(bars, target_date, 2)
    if not ok:
        return "UNKNOWN", err or "OFFICIAL_WINDOW_INVALID", None
    prev_bar, curr_bar = bars[-2], bars[-1]
    if not prev_bar.is_valid_actual_close:
        return "UNKNOWN", f"PREV_BAR_STATE_{prev_bar.bar_state}", None
    if not curr_bar.is_valid_actual_close:
        return "UNKNOWN", f"CURR_BAR_STATE_{curr_bar.bar_state}", None
    assert prev_bar.hfq_close is not None and curr_bar.hfq_close is not None
    ret1 = curr_bar.hfq_close / prev_bar.hfq_close - 1
    if ret1 <= _SEVERE_DROP_RET1_MAX:
        return "TRUE", "SEVERE_DROP_RET1_TRUE", ret1
    # P1-25：floor_bound = -ln(0.96) 对应 ret1 = -0.04；凡 ret1 > -0.04（含 ret1 == 0 平盘与上涨）
    # 数学上恒有 logret1 > ln(0.96) >= -max(-ln(0.96), 2*sigma20)，无需前 20 日波动率即可确证 FALSE
    if ret1 >= 0:
        return "FALSE", "SEVERE_DROP_EXCLUDED_BY_NON_NEGATIVE_RET1", ret1
    if ret1 > _SEVERE_DROP_FLOOR_RET1:
        return "FALSE", "SEVERE_DROP_EXCLUDED_BY_FLOOR_RET1", ret1
    if len(bars) < 22:
        return "UNKNOWN", "OFFICIAL_WINDOW_LEFT_TRUNCATED", ret1
    prior_21 = bars[-22:-1]
    prior_closes: list[Fraction] = []
    for b in prior_21:
        if not b.is_valid_actual_close:
            return "UNKNOWN", f"BAR_STATE_{b.bar_state}", ret1
        assert b.hfq_close is not None
        prior_closes.append(b.hfq_close)
    with localcontext() as ctx:
        ctx.prec = 34
        logret1 = (
            (
                Decimal(curr_bar.hfq_close.numerator)
                / Decimal(curr_bar.hfq_close.denominator)
            )
            / (
                Decimal(prev_bar.hfq_close.numerator)
                / Decimal(prev_bar.hfq_close.denominator)
            )
        ).ln()
        prior_logrets = [
            (
                (Decimal(c1.numerator) / Decimal(c1.denominator))
                / (Decimal(c0.numerator) / Decimal(c0.denominator))
            ).ln()
            for c0, c1 in zip(prior_closes, prior_closes[1:])
        ]
        mean_lr = sum(prior_logrets, Decimal(0)) / Decimal(20)
        variance = sum(
            ((lr - mean_lr) ** 2 for lr in prior_logrets), Decimal(0)
        ) / Decimal(19)
        sigma20 = variance.sqrt()
        floor_bound = -Decimal("0.96").ln()
        threshold = -max(floor_bound, Decimal(2) * sigma20)
        triggered = logret1 <= threshold
    return (
        "TRUE" if triggered else "FALSE",
        "SEVERE_DROP_LOGRET_SIGMA_TRUE" if triggered else "SEVERE_DROP_FALSE",
        ret1,
    )


def compute_ols_log20(
    closes: Sequence[Fraction],
) -> tuple[Fraction | None, Fraction | None, str | None]:
    """对连续 20 个正收盘价的 ln(close) 做 OLS 拟合，返回 (slope, r2, err)。"""
    if len(closes) != 20 or any(c <= 0 for c in closes):
        return None, None, "OLS_WINDOW_INVALID"
    if len(set(closes)) == 1:
        return Fraction(0), None, "OLS_SST_ZERO"
    with localcontext() as ctx:
        ctx.prec = 50
        ys = [(Decimal(c.numerator) / Decimal(c.denominator)).ln() for c in closes]
        y_mean = sum(ys, Decimal(0)) / Decimal(20)
        x_mean = Decimal("9.5")
        sxx = Decimal(665)
        sxy = sum(
            ((Decimal(idx) - x_mean) * (y - y_mean) for idx, y in enumerate(ys)),
            Decimal(0),
        )
        sst = sum(((y - y_mean) ** 2 for y in ys), Decimal(0))
        slope = sxy / sxx
        if sst == 0:
            return Fraction(slope), None, "OLS_SST_ZERO"
        ssr = (sxy * sxy) / sxx
        r2 = ssr / sst
        if r2 < 0:
            r2 = Decimal(0)
        elif r2 > 1:
            r2 = Decimal(1)
        return Fraction(slope), Fraction(r2), None


# ---------- P14 正式事件准入（三层资格分离） ----------


def admit_d0_event(
    *,
    ts_code: str,
    trade_date: date,
    ordinal: int,
    next_ordinal: int,
    scenario: str,
    raw_state: str,
    common_gates: Sequence[str],  # 每个元素为 TRUE / FALSE / UNKNOWN
    close: Fraction | None,
    phc20: Fraction | None = None,
    ma5: Fraction | None = None,
    ma20: Fraction | None = None,
    r5_state: str = "UNKNOWN",
    r20_state: str = "UNKNOWN",
    prior_episode_id: str | None = None,
    prior_episode_valid: str = "UNKNOWN",
    support_anchor_id: str | None = None,
    support_lower: Fraction | None = None,
    support_valid_state: str = "UNKNOWN",
    evidence_ref: str,
    window_ref: str,
    coordinate_id: str = "STATIC_HFQ",
    role: str = "FORMAL",
) -> D0AdmissionResult:
    """按 P14 合同执行正式准入；同日退出应用门留在 D2 P16，不回写原始场景。"""
    if scenario not in D0_SCENARIOS or role not in {"FORMAL", "DIAGNOSTIC"}:
        raise ValueError(f"场景或角色未注册: {scenario!r}, {role!r}")
    if (
        type(ordinal) is not int
        or ordinal < 0
        or type(next_ordinal) is not int
        or next_ordinal != ordinal + 1
        or not all((ts_code, coordinate_id, evidence_ref, window_ref))
    ):
        raise ValueError("缺少精确业务/官方日历绑定")

    if role == "DIAGNOSTIC":
        return D0AdmissionResult(
            raw_state, "NOT_ENABLED_IN_SCOPE", "DIAGNOSTIC", "ROLE_DIAGNOSTIC", None
        )
    if raw_state == "FALSE":
        return D0AdmissionResult(raw_state, "FALSE", "NOT_REQUIRED", "RAW_FALSE", None)
    if raw_state != "TRUE":
        return D0AdmissionResult(raw_state, "UNKNOWN", "NOT_READY", "RAW_UNKNOWN", None)

    if not common_gates:
        return D0AdmissionResult(
            raw_state, "UNKNOWN", "NOT_READY", "COMMON_ADMISSION_NOT_READY", None
        )
    if any(g == "FALSE" for g in common_gates):
        return D0AdmissionResult(
            raw_state, "FALSE", "BLOCKED", "COMMON_ADMISSION_FALSE", None
        )
    if any(g != "TRUE" for g in common_gates):
        return D0AdmissionResult(
            raw_state, "UNKNOWN", "NOT_READY", "COMMON_ADMISSION_NOT_READY", None
        )

    line: Fraction | None = None
    source: str | None = None
    anchor: str | None = None

    if scenario == "LAUNCH_CONFIRM":
        line = phc20 if (phc20 is not None and phc20 > 0) else None
        source = "T0_PHC20"
    elif scenario == "RECOVERY_TURN":
        if r20_state == "UNKNOWN":
            return D0AdmissionResult(
                raw_state, "UNKNOWN", "NOT_READY", "R20_PRIORITY_UNRESOLVED", None
            )
        if r20_state == "TRUE":
            line = ma20 if (ma20 is not None and ma20 > 0) else None
            source = "T0_MA20"
        elif r5_state == "TRUE":
            line = ma5 if (ma5 is not None and ma5 > 0) else None
            source = "T0_MA5"
        else:
            return D0AdmissionResult(
                raw_state, "UNKNOWN", "NOT_READY", "RECOVERY_TRIGGER_NOT_READY", None
            )
    else:
        if not prior_episode_id or prior_episode_valid != "TRUE":
            return D0AdmissionResult(
                raw_state, "UNKNOWN", "NOT_READY", "PRIOR_EPISODE_REQUIRED", None
            )
        if support_anchor_id:
            if support_valid_state != "TRUE":
                return D0AdmissionResult(
                    raw_state, "UNKNOWN", "NOT_READY", "PRIOR_SUPPORT_NOT_READY", None
                )
            line = (
                support_lower
                if (support_lower is not None and support_lower > 0)
                else None
            )
            anchor = support_anchor_id
            source = "PRIOR_SUPPORT_LOWER"
        elif scenario == "TREND_CONTINUE" and support_valid_state == "NOT_APPLICABLE":
            line = ma20 if (ma20 is not None and ma20 > 0) else None
            source = "T0_MA20_FALLBACK"
        else:
            return D0AdmissionResult(
                raw_state,
                "UNKNOWN",
                "NOT_READY",
                "PRIOR_SUPPORT_REQUIRED_OR_ABSENCE_UNPROVEN",
                None,
            )

    if close is None or close <= 0 or line is None or source is None:
        return D0AdmissionResult(
            raw_state, "UNKNOWN", "NOT_READY", "FAILURE_LINE_INPUT_UNKNOWN", None
        )
    if close <= line:
        return D0AdmissionResult(
            raw_state, "UNKNOWN", "NOT_READY", "BIRTH_NOT_ABOVE_FAILURE_LINE", None
        )

    frozen = D0FrozenLine(
        value=line,
        coordinate_id=coordinate_id,
        source_ref=source,
        window_ref=window_ref,
        effective_ordinal=next_ordinal,
    )
    event_id = repr(
        (
            D0_ENGINE_CONTRACT,
            ts_code,
            ordinal,
            scenario,
            line,
            coordinate_id,
            source,
            window_ref,
            anchor,
            prior_episode_id,
            evidence_ref,
        )
    )
    event = D0AdmittedEvent(
        event_id=event_id,
        ts_code=ts_code,
        trade_date=trade_date,
        session_ordinal=ordinal,
        scenario=scenario,
        failure_line=frozen,
        linked_anchor_id=anchor,
        prior_episode_id=prior_episode_id,
        evidence_ref=evidence_ref,
    )
    return D0AdmissionResult(raw_state, "TRUE", "READY", "ADMITTED", event)


def failure_line_breached(
    *,
    close: Fraction | None,
    line_value: Fraction | None,
    ordinal: int,
    effective_ordinal: int,
) -> str:
    """冻结失效线等号破线判定（仅在 ordinal >= effective_ordinal 生效）。"""
    if ordinal < effective_ordinal:
        return "FALSE"
    if close is None or close <= 0 or line_value is None or line_value <= 0:
        return "UNKNOWN"
    return "TRUE" if close <= line_value else "FALSE"


# ---------- 四场景评估函数 ----------


def evaluate_launch_confirm(
    *,
    ts_code: str,
    target_date: date,
    bars: Sequence[D0BarRow],
    common_gates: Sequence[str],
    evidence_ref_prefix: str = "LAUNCH",
    role: str = "FORMAL",
) -> D0ScenarioResult:
    """评估 D0 LAUNCH_CONFIRM（严格前 20 官方会话）与正式准入。"""
    ok, win_err = _validate_strict_window(bars, target_date, 21)
    predicates: dict[str, D0PredicateResult] = {}
    phc20_val: Fraction | None = None
    close_val: Fraction | None = None

    if not ok:
        reason = win_err or "OFFICIAL_WINDOW_INVALID"
        for key in (
            "close_above_phc20",
            "positive_ret1",
            "clv_at_least_060",
            "amr20_mean_prior_at_least_120",
            "not_phh20_shadow_rejection",
        ):
            predicates[key] = D0PredicateResult("UNKNOWN", reason)
        curr_ord = bars[-1].ordinal if bars else 0
        win_ref = f"{target_date.isoformat()}:LAUNCH_INVALID"
    else:
        win = bars[-21:]
        prior = win[:20]
        curr = win[-1]
        prev = win[-2]
        curr_ord = curr.ordinal
        win_ref = f"{win[0].trade_date.isoformat()}..{target_date.isoformat()}:LAUNCH"
        close_val = curr.hfq_close if curr.is_valid_actual_close else None

        # 1. close > PHC20
        prior_close_err = next(
            (f"BAR_STATE_{b.bar_state}" for b in prior if not b.is_valid_actual_close),
            None,
        )
        if prior_close_err:
            predicates["close_above_phc20"] = D0PredicateResult(
                "UNKNOWN", prior_close_err
            )
        elif close_val is None:
            predicates["close_above_phc20"] = D0PredicateResult(
                "UNKNOWN", f"BAR_STATE_{curr.bar_state}"
            )
        else:
            phc20_val = max(b.hfq_close for b in prior if b.hfq_close is not None)
            passed = close_val > phc20_val
            predicates["close_above_phc20"] = D0PredicateResult(
                "TRUE" if passed else "FALSE",
                "C_ABOVE_PHC20_TRUE" if passed else "C_ABOVE_PHC20_FALSE",
                value=close_val,
                threshold=phc20_val,
                operator=">",
                soft_kind="breakout_price",
            )

        # 2. ret1 > 0
        if not prev.is_valid_actual_close:
            predicates["positive_ret1"] = D0PredicateResult(
                "UNKNOWN", f"BAR_STATE_{prev.bar_state}"
            )
        elif close_val is None:
            predicates["positive_ret1"] = D0PredicateResult(
                "UNKNOWN", f"BAR_STATE_{curr.bar_state}"
            )
        else:
            assert prev.hfq_close is not None
            ret1 = close_val / prev.hfq_close - 1
            passed = ret1 > 0
            predicates["positive_ret1"] = D0PredicateResult(
                "TRUE" if passed else "FALSE",
                "RET1_POSITIVE_TRUE" if passed else "RET1_POSITIVE_FALSE",
                value=ret1,
                threshold=Fraction(0),
                operator=">",
            )

        # 3. CLV >= 0.60
        if not curr.is_valid_actual_ohlc:
            predicates["clv_at_least_060"] = D0PredicateResult(
                "UNKNOWN", f"BAR_STATE_{curr.bar_state}"
            )
        else:
            assert (
                curr.hfq_high is not None
                and curr.hfq_low is not None
                and curr.hfq_close is not None
            )
            if curr.hfq_high == curr.hfq_low:
                predicates["clv_at_least_060"] = D0PredicateResult(
                    "UNKNOWN", "CLV_RANGE_ZERO"
                )
            else:
                clv = (curr.hfq_close - curr.hfq_low) / (curr.hfq_high - curr.hfq_low)
                passed = clv >= _LAUNCH_CLV_MIN
                predicates["clv_at_least_060"] = D0PredicateResult(
                    "TRUE" if passed else "FALSE",
                    "CLV_AT_LEAST_060_TRUE" if passed else "CLV_AT_LEAST_060_FALSE",
                    value=clv,
                    threshold=_LAUNCH_CLV_MIN,
                    operator=">=",
                    soft_kind="clv",
                )

        # 4. AMR20 >= 1.20
        amr, amr_err = _strict_amr20(win, 20)
        if amr is None:
            predicates["amr20_mean_prior_at_least_120"] = D0PredicateResult(
                "UNKNOWN", amr_err or "AMR20_UNKNOWN"
            )
        else:
            passed = amr >= _LAUNCH_AMR_MIN
            predicates["amr20_mean_prior_at_least_120"] = D0PredicateResult(
                "TRUE" if passed else "FALSE",
                "AMR20_MEAN_PRIOR_AT_LEAST_120_TRUE"
                if passed
                else "AMR20_MEAN_PRIOR_AT_LEAST_120_FALSE",
                value=amr,
                threshold=_LAUNCH_AMR_MIN,
                operator=">=",
                soft_kind="amr_lower",
            )

        # 5. NOT(H > PHH20 AND C <= PHH20)
        prior_ohlc_err = next(
            (f"BAR_STATE_{b.bar_state}" for b in prior if not b.is_valid_actual_ohlc),
            None,
        )
        if prior_ohlc_err:
            predicates["not_phh20_shadow_rejection"] = D0PredicateResult(
                "UNKNOWN", prior_ohlc_err
            )
        elif not curr.is_valid_actual_ohlc:
            predicates["not_phh20_shadow_rejection"] = D0PredicateResult(
                "UNKNOWN", f"BAR_STATE_{curr.bar_state}"
            )
        else:
            phh20 = max(b.hfq_high for b in prior if b.hfq_high is not None)
            assert curr.hfq_high is not None and curr.hfq_close is not None
            rejected = curr.hfq_high > phh20 and curr.hfq_close <= phh20
            st = "FALSE" if rejected else "TRUE"
            predicates["not_phh20_shadow_rejection"] = D0PredicateResult(
                st,
                "PHH20_SHADOW_REJECTION_TRUE"
                if st == "TRUE"
                else "PHH20_SHADOW_REJECTION_FALSE",
            )

    raw_state = tri_and([p.state for p in predicates.values()])
    if raw_state == "FALSE":
        fkey = next(k for k, v in predicates.items() if v.state == "FALSE")
        main_reason = f"KNOWN_FALSE:{fkey}"
    elif raw_state == "UNKNOWN":
        ukey = next(k for k, v in predicates.items() if v.state == "UNKNOWN")
        main_reason = f"UNKNOWN:{ukey}:{predicates[ukey].reason_code}"
    else:
        main_reason = "ALL_FIVE_PREDICATES_TRUE"

    adm = admit_d0_event(
        ts_code=ts_code,
        trade_date=target_date,
        ordinal=curr_ord,
        next_ordinal=curr_ord + 1,
        scenario="LAUNCH_CONFIRM",
        raw_state=raw_state,
        common_gates=common_gates,
        close=close_val,
        phc20=phc20_val,
        evidence_ref=f"{evidence_ref_prefix}:{ts_code}:{target_date.isoformat()}",
        window_ref=win_ref,
        role=role,
    )
    return D0ScenarioResult(
        scenario="LAUNCH_CONFIRM",
        raw_state=raw_state,
        main_reason=main_reason,
        predicates=predicates,
        admissions=(adm,),
        admitted_events=(adm.event,) if adm.event is not None else (),
        extra={"phc20": phc20_val},
    )


def evaluate_recovery_turn(
    *,
    ts_code: str,
    target_date: date,
    bars: Sequence[D0BarRow],
    rps5_delta3: Fraction | None,
    common_gates: Sequence[str],
    evidence_ref_prefix: str = "RECOVERY",
    role: str = "FORMAL",
) -> D0ScenarioResult:
    """评估 D0 RECOVERY_TURN（R5/R20 竞争 + 5 项动量/量能条件）与正式准入。"""
    ok, win_err = _validate_strict_window(bars, target_date, 1)
    if not ok:
        # P0-17a：单股缺行/断档严禁 ValueError 炸穿全市场，优雅降级单股 UNKNOWN
        reason = win_err or "OFFICIAL_WINDOW_INVALID"
        unk_preds = {
            k: D0PredicateResult("UNKNOWN", reason)
            for k in (
                "trigger",
                "positive_ret1",
                "clv",
                "rps5_delta3",
                "amr",
                "close_ma20",
            )
        }
        curr_ord = bars[-1].ordinal if bars else 0
        adm = admit_d0_event(
            ts_code=ts_code,
            trade_date=target_date,
            ordinal=curr_ord,
            next_ordinal=curr_ord + 1,
            scenario="RECOVERY_TURN",
            raw_state="UNKNOWN",
            common_gates=common_gates,
            close=None,
            evidence_ref=f"{evidence_ref_prefix}:{ts_code}:{target_date.isoformat()}",
            window_ref=f"{target_date.isoformat()}:RECOVERY_INVALID",
            role=role,
        )
        return D0ScenarioResult(
            scenario="RECOVERY_TURN",
            raw_state="UNKNOWN",
            main_reason=f"UNKNOWN:{reason}",
            predicates=unk_preds,
            admissions=(adm,),
            admitted_events=(),
            extra={
                "r5_state": "UNKNOWN",
                "r20_state": "UNKNOWN",
                "prior5_below": None,
                "ma5": None,
                "ma20": None,
            },
        )

    n = len(bars)
    curr = bars[-1]
    prev = bars[-2] if n >= 2 else None
    close_val = curr.hfq_close if curr.is_valid_actual_close else None
    prev_close = (
        prev.hfq_close if (prev is not None and prev.is_valid_actual_close) else None
    )

    ma5, _ = _strict_ma(bars, n - 1, 5)
    prev_ma5, _ = _strict_ma(bars, n - 2, 5) if n >= 2 else (None, "TRUNCATED")
    ma20, _ = _strict_ma(bars, n - 1, 20)
    prev_ma20, _ = _strict_ma(bars, n - 2, 20) if n >= 2 else (None, "TRUNCATED")
    ma20_m3, _ = _strict_ma(bars, n - 4, 20) if n >= 4 else (None, "TRUNCATED")

    prior5_state, _, below_cnt = compute_d0_prior5_below(bars, target_date)

    # R5: C[t-1] <= MA5[t-1] AND C[t] > MA5[t]
    if all(v is not None for v in (prev_close, prev_ma5, close_val, ma5)):
        assert (
            prev_close is not None
            and prev_ma5 is not None
            and close_val is not None
            and ma5 is not None
        )
        r5_state = "TRUE" if (prev_close <= prev_ma5 and close_val > ma5) else "FALSE"
    else:
        r5_state = "UNKNOWN"

    # R20: (C[t-1]<=MA20[t-1] AND C[t]>MA20[t]) AND prior5_below>=2 AND MA20[t]>=MA20[t-3]
    if all(v is not None for v in (prev_close, prev_ma20, close_val, ma20)):
        assert (
            prev_close is not None
            and prev_ma20 is not None
            and close_val is not None
            and ma20 is not None
        )
        r20_cross = (
            "TRUE" if (prev_close <= prev_ma20 and close_val > ma20) else "FALSE"
        )
    else:
        r20_cross = "UNKNOWN"
    r20_slope = (
        ("TRUE" if ma20 >= ma20_m3 else "FALSE")
        if (ma20 is not None and ma20_m3 is not None)
        else "UNKNOWN"
    )
    r20_state = tri_and((r20_cross, prior5_state, r20_slope))
    trigger_state = tri_or((r5_state, r20_state))

    # positive_ret1
    if close_val is not None and prev_close is not None:
        ret1_state = "TRUE" if close_val > prev_close else "FALSE"
        ret1_val = close_val / prev_close - 1
    else:
        ret1_state = "UNKNOWN"
        ret1_val = None

    # clv >= 0.55
    if curr.is_valid_actual_ohlc and curr.hfq_high != curr.hfq_low:
        assert (
            curr.hfq_close is not None
            and curr.hfq_low is not None
            and curr.hfq_high is not None
        )
        clv_val: Fraction | None = (curr.hfq_close - curr.hfq_low) / (
            curr.hfq_high - curr.hfq_low
        )
        clv_state = "TRUE" if clv_val >= _RECOVERY_CLV_MIN else "FALSE"
    else:
        clv_val = None
        clv_state = "UNKNOWN"

    # rps5_delta3 > 0
    if rps5_delta3 is not None:
        d3_state = "TRUE" if rps5_delta3 > 0 else "FALSE"
    else:
        d3_state = "UNKNOWN"

    # amr >= 1.05
    amr_val, _ = _strict_amr20(bars, n - 1)
    if amr_val is not None:
        amr_state = "TRUE" if amr_val >= _RECOVERY_AMR_MIN else "FALSE"
    else:
        amr_state = "UNKNOWN"

    # close / ma20 >= 0.98
    if close_val is not None and ma20 is not None and ma20 > 0:
        c_ma20 = close_val / ma20
        c_ma20_state = "TRUE" if c_ma20 >= _RECOVERY_CLOSE_MA20_MIN else "FALSE"
    else:
        c_ma20 = None
        c_ma20_state = "UNKNOWN"

    predicates = {
        "trigger": D0PredicateResult(
            trigger_state, f"RECOVERY_TRIGGER_{trigger_state}"
        ),
        "positive_ret1": D0PredicateResult(
            ret1_state,
            f"POSITIVE_RET1_{ret1_state}",
            value=ret1_val,
            threshold=Fraction(0),
            operator=">",
        ),
        "clv": D0PredicateResult(
            clv_state,
            f"CLV_{clv_state}",
            value=clv_val,
            threshold=_RECOVERY_CLV_MIN,
            operator=">=",
            soft_kind="clv",
        ),
        "rps5_delta3": D0PredicateResult(
            d3_state,
            f"RPS5_DELTA3_{d3_state}",
            value=rps5_delta3,
            threshold=Fraction(0),
            operator=">",
            soft_kind="rps_pp",
        ),
        "amr": D0PredicateResult(
            amr_state,
            f"AMR_{amr_state}",
            value=amr_val,
            threshold=_RECOVERY_AMR_MIN,
            operator=">=",
            soft_kind="amr_lower",
        ),
        "close_ma20": D0PredicateResult(
            c_ma20_state,
            f"CLOSE_MA20_{c_ma20_state}",
            value=c_ma20,
            threshold=_RECOVERY_CLOSE_MA20_MIN,
            operator=">=",
        ),
    }
    raw_state = tri_and([p.state for p in predicates.values()])
    if raw_state == "TRUE":
        main_reason = "ALL_PREDICATES_TRUE"
    else:
        first_k = next(k for k, v in predicates.items() if v.state == raw_state)
        main_reason = f"{raw_state}:{first_k}"

    adm = admit_d0_event(
        ts_code=ts_code,
        trade_date=target_date,
        ordinal=curr.ordinal,
        next_ordinal=curr.ordinal + 1,
        scenario="RECOVERY_TURN",
        raw_state=raw_state,
        common_gates=common_gates,
        close=close_val,
        ma5=ma5,
        ma20=ma20,
        r5_state=r5_state,
        r20_state=r20_state,
        evidence_ref=f"{evidence_ref_prefix}:{ts_code}:{target_date.isoformat()}",
        window_ref=f"{bars[0].trade_date.isoformat()}..{target_date.isoformat()}:RECOVERY",
        role=role,
    )
    return D0ScenarioResult(
        scenario="RECOVERY_TURN",
        raw_state=raw_state,
        main_reason=main_reason,
        predicates=predicates,
        admissions=(adm,),
        admitted_events=(adm.event,) if adm.event is not None else (),
        extra={
            "r5_state": r5_state,
            "r20_state": r20_state,
            "prior5_below": below_cnt,
            "ma5": ma5,
            "ma20": ma20,
        },
    )


def _reduce_parent_raws(
    raw_pairs: Sequence[tuple[str, str]],
    *,
    empty_reason: str,
    prior_lineage_unknown: bool,
) -> tuple[str, str]:
    if not raw_pairs:
        if prior_lineage_unknown:
            return "UNKNOWN", "PRIOR_PARENT_LINEAGE_UNKNOWN"
        return "FALSE", empty_reason
    if any(st == "TRUE" for st, _ in raw_pairs):
        return "TRUE", "PARENT_MATCH_TRUE"
    unk = next(((st, rc) for st, rc in raw_pairs if st == "UNKNOWN"), None)
    if unk is not None:
        return "UNKNOWN", unk[1]
    if prior_lineage_unknown:
        return "UNKNOWN", "PRIOR_PARENT_LINEAGE_UNKNOWN"
    return "FALSE", raw_pairs[0][1]


def evaluate_strong_pullback(
    *,
    ts_code: str,
    target_date: date,
    bars: Sequence[D0BarRow],
    parents: Sequence[FormalParentContext],
    prior_lineage_unknown: bool,
    common_gates: Sequence[str],
    evidence_ref_prefix: str = "PULLBACK",
    coordinate_id: str = "STATIC_HFQ",
    role: str = "FORMAL",
) -> D0ScenarioResult:
    """逐父评估 STRONG_PULLBACK（13 项谓词）并绑定旧 support 锚执行正式准入。"""
    ok, win_err = _validate_strict_window(bars, target_date, 1)
    if not ok:
        # P0-17a：单股缺行/断档优雅降级单股 UNKNOWN，严禁炸穿全市场
        reason = win_err or "OFFICIAL_WINDOW_INVALID"
        curr_ord = bars[-1].ordinal if bars else 0
        adm = admit_d0_event(
            ts_code=ts_code,
            trade_date=target_date,
            ordinal=curr_ord,
            next_ordinal=curr_ord + 1,
            scenario="STRONG_PULLBACK",
            raw_state="UNKNOWN",
            common_gates=common_gates,
            close=None,
            evidence_ref=f"{evidence_ref_prefix}:{ts_code}:{target_date.isoformat()}",
            window_ref=f"{target_date.isoformat()}:PB_INVALID",
            coordinate_id=coordinate_id,
            role=role,
        )
        return D0ScenarioResult(
            scenario="STRONG_PULLBACK",
            raw_state="UNKNOWN",
            main_reason=f"UNKNOWN:{reason}",
            predicates={},
            admissions=(adm,),
            admitted_events=(),
        )

    n = len(bars)
    i = n - 1
    curr = bars[i]
    prev = bars[i - 1] if i >= 1 else None
    ord_to_idx = {b.ordinal: idx for idx, b in enumerate(bars)}
    close_val = curr.hfq_close if curr.is_valid_actual_close else None

    # 证券级复用特征：t-1 OLS20、MA5[t]/MA5[t-1]、MA10[t-1]、PHH20[t]
    ols_slope: Fraction | None = None
    ols_r2: Fraction | None = None
    if i >= 20 and all(bars[j].is_valid_actual_close for j in range(i - 20, i)):
        ols_closes = [
            bars[j].hfq_close for j in range(i - 20, i) if bars[j].hfq_close is not None
        ]
        ols_slope, ols_r2, ols_err = compute_ols_log20(ols_closes)
        if ols_r2 is None or ols_slope is None:
            ols_state = "UNKNOWN"
            ols_reason = ols_err or "OLS_R2_UNKNOWN"
        else:
            ols_ok = ols_slope > 0 and ols_r2 >= _PB_OLS_R2_MIN
            ols_state = "TRUE" if ols_ok else "FALSE"
            ols_reason = "OLS_TREND_TRUE" if ols_ok else "OLS_TREND_FALSE"
    else:
        ols_state = "UNKNOWN"
        ols_reason = (
            "OFFICIAL_WINDOW_LEFT_TRUNCATED"
            if i < 20
            else "STRICT_OLS_WINDOW_UNAVAILABLE"
        )

    ma5_cur, _ = _strict_ma(bars, i, 5)
    ma5_prev, _ = _strict_ma(bars, i - 1, 5) if i >= 1 else (None, "TRUNCATED")
    ma10_prev, _ = _strict_ma(bars, i - 1, 10) if i >= 1 else (None, "TRUNCATED")
    if i >= 20 and all(bars[j].is_valid_actual_ohlc for j in range(i - 20, i)):
        phh20_cur: Fraction | None = max(
            bars[j].hfq_high for j in range(i - 20, i) if bars[j].hfq_high is not None
        )
    else:
        phh20_cur = None

    if not parents:
        raw_sum, sum_reason = _reduce_parent_raws(
            (),
            empty_reason="NO_ELIGIBLE_FORMAL_PARENT",
            prior_lineage_unknown=prior_lineage_unknown,
        )
        adm = admit_d0_event(
            ts_code=ts_code,
            trade_date=target_date,
            ordinal=curr.ordinal,
            next_ordinal=curr.ordinal + 1,
            scenario="STRONG_PULLBACK",
            raw_state=raw_sum,
            common_gates=common_gates,
            close=close_val,
            evidence_ref=f"{evidence_ref_prefix}:{ts_code}:NO_PARENT",
            window_ref=f"{bars[0].trade_date.isoformat()}..{target_date.isoformat()}:PB_NO_PARENT",
            coordinate_id=coordinate_id,
            role=role,
        )
        return D0ScenarioResult(
            scenario="STRONG_PULLBACK",
            raw_state=raw_sum,
            main_reason=sum_reason,
            predicates={},
            admissions=(adm,),
            admitted_events=(adm.event,) if adm.event is not None else (),
        )

    parent_details: list[dict[str, Any]] = []
    raw_pairs: list[tuple[str, str]] = []
    admissions: list[D0AdmissionResult] = []
    admitted: list[D0AdmittedEvent] = []
    first_preds: dict[str, D0PredicateResult] = {}

    for parent in parents:
        peak = parent.prior_peak
        if peak is None:
            adm = admit_d0_event(
                ts_code=ts_code,
                trade_date=target_date,
                ordinal=curr.ordinal,
                next_ordinal=curr.ordinal + 1,
                scenario="STRONG_PULLBACK",
                raw_state="UNKNOWN",
                common_gates=common_gates,
                close=close_val,
                prior_episode_id=parent.episode_id,
                prior_episode_valid="TRUE",
                support_anchor_id=parent.support_anchor_id,
                support_lower=parent.support_lower,
                support_valid_state=parent.support_valid_state,
                evidence_ref=f"{evidence_ref_prefix}:{parent.episode_id}:NO_PEAK",
                window_ref=f"{bars[0].trade_date.isoformat()}..{target_date.isoformat()}:PB_NO_PEAK",
                coordinate_id=coordinate_id,
                role=role,
            )
            admissions.append(adm)
            raw_pairs.append(("UNKNOWN", "PRIOR_PEAK_MISSING"))
            parent_details.append(
                {
                    "parent_episode_id": parent.episode_id,
                    "peak_event_id": None,
                    "raw_state": "UNKNOWN",
                    "reason_code": "PRIOR_PEAK_MISSING",
                    "predicates": {},
                    "admission": adm,
                }
            )
            continue

        b_ord = parent.birth_ordinal
        h_ord = peak.peak_ordinal
        p_ord = h_ord + 1
        birth_age = curr.ordinal - b_ord
        peak_age = curr.ordinal - h_ord

        # 1-2. 窗口年龄门
        birth_age_st = "TRUE" if (1 <= birth_age <= 20) else "FALSE"
        peak_age_st = (
            "TRUE" if (2 <= peak_age <= 10 and h_ord <= curr.ordinal - 2) else "FALSE"
        )

        peak_comp = bool(peak.coordinate_id) and peak.coordinate_id == coordinate_id

        # 3. H_i <= peak_high
        if not peak_comp:
            no_nh_st = "UNKNOWN"
        elif not curr.is_valid_actual_ohlc:
            no_nh_st = "UNKNOWN"
        else:
            assert curr.hfq_high is not None
            no_nh_st = "FALSE" if curr.hfq_high > peak.peak_high else "TRUE"

        # 4. drawdown in [0.03, 0.12]
        depth_val: Fraction | None = None
        if not peak_comp or close_val is None:
            dd_st = "UNKNOWN"
        else:
            depth_val = Fraction(1) - close_val / peak.peak_high
            dd_st = (
                "TRUE"
                if (_PB_DRAWDOWN_MIN <= depth_val <= _PB_DRAWDOWN_MAX)
                else "FALSE"
            )

        # 5. prev_close < peak_close
        if not peak_comp or prev is None or not prev.is_valid_actual_close:
            prev_below_st = "UNKNOWN"
        else:
            assert prev.hfq_close is not None
            prev_below_st = "TRUE" if prev.hfq_close < peak.peak_close else "FALSE"

        # 6. [p..i] 每日 C / MA20 >= 0.97
        p_idx = ord_to_idx.get(p_ord)
        if p_idx is None:
            ma20_ctrl_st = "UNKNOWN"
        else:
            ctrl_states: list[str] = []
            for j in range(p_idx, i + 1):
                ma20_j, _ = _strict_ma(bars, j, 20)
                if not bars[j].is_valid_actual_close or ma20_j is None or ma20_j <= 0:
                    ctrl_states.append("UNKNOWN")
                else:
                    assert bars[j].hfq_close is not None
                    ctrl_states.append(
                        "TRUE"
                        if (bars[j].hfq_close / ma20_j >= _PB_MA20_CONTROL_MIN)
                        else "FALSE"
                    )
            ma20_ctrl_st = tri_and(ctrl_states) if ctrl_states else "UNKNOWN"

        # 7. 缩量与确认放量
        h_idx = ord_to_idx.get(h_ord)
        amt_ratio_val: Fraction | None = None
        confirm_ratio_val: Fraction | None = None
        if h_idx is not None and p_idx is not None and h_idx >= 4 and p_idx <= i - 1:
            base_bars = bars[h_idx - 4 : h_idx + 1]
            pull_bars = bars[p_idx:i]
            if (
                all(
                    b.bar_state == "ACTUAL"
                    and b.raw_amount is not None
                    and b.raw_amount >= 0
                    for b in base_bars
                )
                and all(
                    b.bar_state == "ACTUAL"
                    and b.raw_amount is not None
                    and b.raw_amount >= 0
                    for b in pull_bars
                )
                and curr.bar_state == "ACTUAL"
                and curr.raw_amount is not None
                and curr.raw_amount >= 0
            ):
                base_mean = (
                    sum(
                        (b.raw_amount for b in base_bars if b.raw_amount is not None),
                        Fraction(0),
                    )
                    / 5
                )
                pull_mean = sum(
                    (b.raw_amount for b in pull_bars if b.raw_amount is not None),
                    Fraction(0),
                ) / len(pull_bars)
                if base_mean > 0:
                    amt_ratio_val = pull_mean / base_mean
                    contr_st = (
                        "TRUE" if amt_ratio_val <= _PB_CONTRACTION_MAX else "FALSE"
                    )
                else:
                    contr_st = "UNKNOWN"
                if pull_mean > 0:
                    confirm_ratio_val = curr.raw_amount / pull_mean
                    conf_amt_st = "TRUE" if curr.raw_amount >= pull_mean else "FALSE"
                else:
                    conf_amt_st = "UNKNOWN"
            else:
                contr_st = "UNKNOWN"
                conf_amt_st = "UNKNOWN"
        else:
            contr_st = "UNKNOWN"
            conf_amt_st = "UNKNOWN"

        # 8. C >= prev C
        if close_val is None or prev is None or not prev.is_valid_actual_close:
            c_ge_prev_st = "UNKNOWN"
        else:
            assert prev.hfq_close is not None
            c_ge_prev_st = "TRUE" if close_val >= prev.hfq_close else "FALSE"

        # 9. CLV >= 0.55
        clv_val: Fraction | None = None
        if not curr.is_valid_actual_ohlc or curr.hfq_high == curr.hfq_low:
            clv_st = "UNKNOWN"
        else:
            assert (
                curr.hfq_close is not None
                and curr.hfq_low is not None
                and curr.hfq_high is not None
            )
            clv_val = (curr.hfq_close - curr.hfq_low) / (curr.hfq_high - curr.hfq_low)
            clv_st = "TRUE" if clv_val >= _PB_CLV_MIN else "FALSE"

        # 10. reclaim MA5 OR retest prev MA10
        if (
            prev is None
            or not prev.is_valid_actual_close
            or close_val is None
            or ma5_prev is None
            or ma5_cur is None
        ):
            reclaim_ma5_st = "UNKNOWN"
        else:
            assert prev.hfq_close is not None
            reclaim_ma5_st = (
                "TRUE"
                if (prev.hfq_close <= ma5_prev and close_val > ma5_cur)
                else "FALSE"
            )
        if not curr.is_valid_actual_ohlc or ma10_prev is None:
            ma10_test_st = "UNKNOWN"
        else:
            assert curr.hfq_low is not None and curr.hfq_close is not None
            ma10_test_st = (
                "TRUE"
                if (
                    curr.hfq_low <= _PB_MA10_TOLERANCE * ma10_prev
                    and curr.hfq_close >= ma10_prev
                )
                else "FALSE"
            )
        trig_st = tri_or((reclaim_ma5_st, ma10_test_st))

        # 11. 无冲高回落
        if not curr.is_valid_actual_ohlc or phh20_cur is None:
            no_sh_st = "UNKNOWN"
        else:
            assert curr.hfq_high is not None and curr.hfq_close is not None
            no_sh_st = (
                "FALSE"
                if (curr.hfq_high > phh20_cur and curr.hfq_close <= phh20_cur)
                else "TRUE"
            )

        p_preds = {
            "birth_age": D0PredicateResult(
                birth_age_st, f"BIRTH_AGE_{birth_age_st}", value=Fraction(birth_age)
            ),
            "peak_age": D0PredicateResult(
                peak_age_st, f"PEAK_AGE_{peak_age_st}", value=Fraction(peak_age)
            ),
            "no_new_high": D0PredicateResult(
                no_nh_st,
                "RESET_NEW_HIGH" if no_nh_st == "FALSE" else f"NO_NEW_HIGH_{no_nh_st}",
            ),
            "drawdown": D0PredicateResult(
                dd_st,
                f"DRAWDOWN_{dd_st}",
                value=depth_val,
                threshold=_PB_DRAWDOWN_MIN
                if (depth_val is not None and depth_val < _PB_DRAWDOWN_MIN)
                else _PB_DRAWDOWN_MAX,
                operator=">="
                if (depth_val is not None and depth_val < _PB_DRAWDOWN_MIN)
                else "<=",
                soft_kind="pb_drawdown_lower"
                if (depth_val is not None and depth_val < _PB_DRAWDOWN_MIN)
                else "pb_drawdown_upper",
            ),
            "previous_below_peak_close": D0PredicateResult(
                prev_below_st, f"PREV_BELOW_PEAK_{prev_below_st}"
            ),
            "ma20_control": D0PredicateResult(
                ma20_ctrl_st, f"MA20_CONTROL_{ma20_ctrl_st}"
            ),
            "prior_ols": D0PredicateResult(
                ols_state,
                ols_reason,
                value=ols_r2,
                threshold=_PB_OLS_R2_MIN,
                operator=">=",
            ),
            "contraction": D0PredicateResult(
                contr_st,
                f"CONTRACTION_{contr_st}",
                value=amt_ratio_val,
                threshold=_PB_CONTRACTION_MAX,
                operator="<=",
                soft_kind="pb_contraction",
            ),
            "confirmation_amount": D0PredicateResult(
                conf_amt_st,
                f"CONFIRM_AMT_{conf_amt_st}",
                value=confirm_ratio_val,
                threshold=Fraction(1),
                operator=">=",
            ),
            "close_ge_prev": D0PredicateResult(
                c_ge_prev_st, f"CLOSE_GE_PREV_{c_ge_prev_st}"
            ),
            "clv": D0PredicateResult(
                clv_st,
                f"CLV_{clv_st}",
                value=clv_val,
                threshold=_PB_CLV_MIN,
                operator=">=",
                soft_kind="clv",
            ),
            "reclaim_or_ma10": D0PredicateResult(trig_st, f"RECLAIM_OR_MA10_{trig_st}"),
            "no_shadow_rejection": D0PredicateResult(
                no_sh_st, f"NO_SHADOW_REJECTION_{no_sh_st}"
            ),
        }
        if not first_preds:
            first_preds = p_preds

        raw_comb = tri_and([v.state for v in p_preds.values()])
        if no_nh_st == "FALSE":
            reason_code = "RESET_NEW_HIGH"
            raw_comb = "FALSE"
        elif raw_comb == "TRUE":
            reason_code = "STRONG_PULLBACK_RAW_TRUE"
        elif raw_comb == "FALSE":
            reason_code = "STRONG_PULLBACK_RAW_FALSE"
        else:
            reason_code = next(
                (v.reason_code for v in p_preds.values() if v.state == "UNKNOWN"),
                "PB_INPUT_UNKNOWN",
            )

        adm = admit_d0_event(
            ts_code=ts_code,
            trade_date=target_date,
            ordinal=curr.ordinal,
            next_ordinal=curr.ordinal + 1,
            scenario="STRONG_PULLBACK",
            raw_state=raw_comb,
            common_gates=common_gates,
            close=close_val,
            prior_episode_id=parent.episode_id,
            prior_episode_valid="TRUE",
            support_anchor_id=parent.support_anchor_id,
            support_lower=parent.support_lower,
            support_valid_state=parent.support_valid_state,
            evidence_ref=f"{evidence_ref_prefix}:{parent.episode_id}:{peak.peak_event_id}",
            window_ref=f"{bars[0].trade_date.isoformat()}..{target_date.isoformat()}:PB_P{parent.birth_ordinal}_H{peak.peak_ordinal}",
            coordinate_id=coordinate_id,
            role=role,
        )
        admissions.append(adm)
        if adm.event is not None:
            admitted.append(adm.event)
        raw_pairs.append((raw_comb, reason_code))
        parent_details.append(
            {
                "parent_episode_id": parent.episode_id,
                "peak_event_id": peak.peak_event_id,
                "peak_ordinal": peak.peak_ordinal,
                "raw_state": raw_comb,
                "reason_code": reason_code,
                "predicates": p_preds,
                "admission": adm,
            }
        )

    raw_sum, sum_reason = _reduce_parent_raws(
        raw_pairs,
        empty_reason="NO_ELIGIBLE_FORMAL_PARENT",
        prior_lineage_unknown=prior_lineage_unknown,
    )
    # P2-11：多父评估时不机械保留首父，按 TRUE > UNKNOWN > 最少失败谓词数（最接近通过）选代表性 predicates
    best_preds: dict[str, D0PredicateResult] = first_preds
    if parent_details:

        def _parent_rank_key(det: Mapping[str, Any]) -> tuple[int, int]:
            st = str(det.get("raw_state") or "FALSE")
            preds_m = det.get("predicates") or {}
            fail_cnt = sum(1 for v in preds_m.values() if v.state != "TRUE")
            if st == "TRUE":
                return (0, fail_cnt)
            if st == "UNKNOWN":
                return (1, fail_cnt)
            return (2, fail_cnt)

        best_det = min(parent_details, key=_parent_rank_key)
        best_preds = best_det.get("predicates") or first_preds

    return D0ScenarioResult(
        scenario="STRONG_PULLBACK",
        raw_state=raw_sum,
        main_reason=sum_reason,
        predicates=best_preds,
        admissions=tuple(admissions),
        admitted_events=tuple(admitted),
        parent_details=tuple(parent_details),
    )


def evaluate_trend_continue(
    *,
    ts_code: str,
    target_date: date,
    bars: Sequence[D0BarRow],
    parents: Sequence[FormalParentContext],
    prior_lineage_unknown: bool,
    common_gates: Sequence[str],
    core_ma_slope20_atr: Fraction | None,
    core_prior_high20: Fraction | None,
    rps20: Fraction | None,
    loo_confirmed_raw_states: Sequence[str]
    | None,  # 严禁传当日板块 D2，仅传原始 LOO 确认三态
    evidence_ref_prefix: str = "CONTINUE",
    coordinate_id: str = "STATIC_HFQ",
    role: str = "FORMAL",
) -> D0ScenarioResult:
    """逐父评估 TREND_CONTINUE（8 项谓词 + 原始 LOO 确认）与正式准入。"""
    ok, win_err = _validate_strict_window(bars, target_date, 1)
    if not ok:
        # P0-17a：单股缺行/断档优雅降级单股 UNKNOWN，严禁炸穿全市场
        reason = win_err or "OFFICIAL_WINDOW_INVALID"
        unk_preds = {
            k: D0PredicateResult("UNKNOWN", reason)
            for k in (
                "ma_alignment",
                "core_ma_slope20_atr",
                "rps20",
                "positive_ret1",
                "above_core_prior_high20",
                "clv",
                "amr20_band",
                "loo_confirmed_raw",
            )
        }
        curr_ord = bars[-1].ordinal if bars else 0
        adm = admit_d0_event(
            ts_code=ts_code,
            trade_date=target_date,
            ordinal=curr_ord,
            next_ordinal=curr_ord + 1,
            scenario="TREND_CONTINUE",
            raw_state="UNKNOWN",
            common_gates=common_gates,
            close=None,
            evidence_ref=f"{evidence_ref_prefix}:{ts_code}:{target_date.isoformat()}",
            window_ref=f"{target_date.isoformat()}:CONTINUE_INVALID",
            coordinate_id=coordinate_id,
            role=role,
        )
        return D0ScenarioResult(
            scenario="TREND_CONTINUE",
            raw_state="UNKNOWN",
            main_reason=f"UNKNOWN:{reason}",
            predicates=unk_preds,
            admissions=(adm,),
            admitted_events=(),
        )

    n = len(bars)
    i = n - 1
    curr = bars[i]
    prev = bars[i - 1] if i >= 1 else None
    close_val = curr.hfq_close if curr.is_valid_actual_close else None

    ma5_cur, _ = _strict_ma(bars, i, 5)
    ma20_cur, _ = _strict_ma(bars, i, 20)
    amr20_cur, _ = _strict_amr20(bars, i)

    # 1. C >= MA5 >= MA20
    if close_val is None or ma5_cur is None or ma20_cur is None:
        ma_align_st = "UNKNOWN"
    else:
        ma_align_st = "TRUE" if (close_val >= ma5_cur >= ma20_cur) else "FALSE"

    # 2. core_ma_slope20_atr > 0
    slope_st = (
        "UNKNOWN"
        if core_ma_slope20_atr is None
        else ("TRUE" if core_ma_slope20_atr > 0 else "FALSE")
    )

    # 3. RPS20 >= 70
    rps_st = (
        "UNKNOWN"
        if rps20 is None
        else ("TRUE" if rps20 >= _CONT_RPS20_MIN else "FALSE")
    )

    # 4. ret1 > 0
    if close_val is None or prev is None or not prev.is_valid_actual_close:
        ret1_st = "UNKNOWN"
    else:
        assert prev.hfq_close is not None
        ret1_st = "TRUE" if close_val > prev.hfq_close else "FALSE"

    # 5. C > core_prior_high20
    if close_val is None or core_prior_high20 is None or core_prior_high20 <= 0:
        ph20_st = "UNKNOWN"
    else:
        ph20_st = "TRUE" if close_val > core_prior_high20 else "FALSE"

    # 6. CLV >= 0.55
    clv_val: Fraction | None = None
    if not curr.is_valid_actual_ohlc or curr.hfq_high == curr.hfq_low:
        clv_st = "UNKNOWN"
    else:
        assert (
            curr.hfq_close is not None
            and curr.hfq_low is not None
            and curr.hfq_high is not None
        )
        clv_val = (curr.hfq_close - curr.hfq_low) / (curr.hfq_high - curr.hfq_low)
        clv_st = "TRUE" if clv_val >= _CONT_CLV_MIN else "FALSE"

    # 7. 0.8 <= amr20 <= 2.5
    if amr20_cur is None:
        amr_st = "UNKNOWN"
    else:
        amr_st = "TRUE" if (_CONT_AMR_MIN <= amr20_cur <= _CONT_AMR_MAX) else "FALSE"

    # 8. ANY(loo_confirmed_raw == TRUE)
    if loo_confirmed_raw_states is None:
        loo_st = "UNKNOWN"
    elif not loo_confirmed_raw_states:
        loo_st = "FALSE"
    else:
        loo_st = tri_or(loo_confirmed_raw_states)

    predicates = {
        "ma_alignment": D0PredicateResult(ma_align_st, f"MA_ALIGN_{ma_align_st}"),
        "core_ma_slope20_atr": D0PredicateResult(
            slope_st,
            f"MA_SLOPE20_ATR_{slope_st}",
            value=core_ma_slope20_atr,
            threshold=Fraction(0),
            operator=">",
        ),
        "rps20": D0PredicateResult(
            rps_st,
            f"RPS20_{rps_st}",
            value=rps20,
            threshold=_CONT_RPS20_MIN,
            operator=">=",
            soft_kind="rps_pp",
        ),
        "positive_ret1": D0PredicateResult(ret1_st, f"RET1_{ret1_st}"),
        "above_core_prior_high20": D0PredicateResult(
            ph20_st,
            f"ABOVE_PH20_{ph20_st}",
            value=close_val,
            threshold=core_prior_high20,
            operator=">",
            soft_kind="breakout_price",
        ),
        "clv": D0PredicateResult(
            clv_st,
            f"CLV_{clv_st}",
            value=clv_val,
            threshold=_CONT_CLV_MIN,
            operator=">=",
            soft_kind="clv",
        ),
        "amr20_band": D0PredicateResult(
            amr_st,
            f"AMR20_BAND_{amr_st}",
            value=amr20_cur,
            threshold=_CONT_AMR_MIN
            if (amr20_cur is not None and amr20_cur < _CONT_AMR_MIN)
            else _CONT_AMR_MAX,
            operator=">="
            if (amr20_cur is not None and amr20_cur < _CONT_AMR_MIN)
            else "<=",
            soft_kind="amr_lower"
            if (amr20_cur is not None and amr20_cur < _CONT_AMR_MIN)
            else "amr_upper",
        ),
        "loo_confirmed_raw": D0PredicateResult(loo_st, f"LOO_CONFIRMED_RAW_{loo_st}"),
    }
    base_raw = tri_and([p.state for p in predicates.values()])

    if not parents:
        # P1-25：严格遵守 Kleene AND：当 8 项基本谓词已证 FALSE 时，FALSE AND UNKNOWN == FALSE
        if base_raw == "FALSE":
            raw_sum, sum_reason = "FALSE", "TREND_CONTINUE_RAW_FALSE"
        else:
            raw_sum, sum_reason = _reduce_parent_raws(
                (),
                empty_reason="NO_ELIGIBLE_FORMAL_PARENT",
                prior_lineage_unknown=prior_lineage_unknown,
            )
        adm = admit_d0_event(
            ts_code=ts_code,
            trade_date=target_date,
            ordinal=curr.ordinal,
            next_ordinal=curr.ordinal + 1,
            scenario="TREND_CONTINUE",
            raw_state=raw_sum,
            common_gates=common_gates,
            close=close_val,
            ma20=ma20_cur,
            evidence_ref=f"{evidence_ref_prefix}:{ts_code}:NO_PARENT",
            window_ref=f"{bars[0].trade_date.isoformat()}..{target_date.isoformat()}:CONTINUE_NO_PARENT",
            coordinate_id=coordinate_id,
            role=role,
        )
        return D0ScenarioResult(
            scenario="TREND_CONTINUE",
            raw_state=raw_sum,
            main_reason=sum_reason,
            predicates=predicates,
            admissions=(adm,),
            admitted_events=(adm.event,) if adm.event is not None else (),
        )

    if base_raw == "TRUE":
        rc = "TREND_CONTINUE_RAW_TRUE"
    elif base_raw == "FALSE":
        rc = "TREND_CONTINUE_RAW_FALSE"
    else:
        rc = next(
            (v.reason_code for v in predicates.values() if v.state == "UNKNOWN"),
            "CONTINUE_INPUT_UNKNOWN",
        )

    admissions: list[D0AdmissionResult] = []
    admitted: list[D0AdmittedEvent] = []
    raw_pairs: list[tuple[str, str]] = []
    parent_details: list[dict[str, Any]] = []
    for parent in parents:
        adm = admit_d0_event(
            ts_code=ts_code,
            trade_date=target_date,
            ordinal=curr.ordinal,
            next_ordinal=curr.ordinal + 1,
            scenario="TREND_CONTINUE",
            raw_state=base_raw,
            common_gates=common_gates,
            close=close_val,
            ma20=ma20_cur,
            prior_episode_id=parent.episode_id,
            prior_episode_valid="TRUE",
            support_anchor_id=parent.support_anchor_id,
            support_lower=parent.support_lower,
            support_valid_state=parent.support_valid_state,
            evidence_ref=f"{evidence_ref_prefix}:{parent.episode_id}",
            window_ref=f"{bars[0].trade_date.isoformat()}..{target_date.isoformat()}:CONTINUE_P{parent.birth_ordinal}",
            coordinate_id=coordinate_id,
            role=role,
        )
        admissions.append(adm)
        if adm.event is not None:
            admitted.append(adm.event)
        raw_pairs.append((base_raw, rc))
        parent_details.append(
            {
                "parent_episode_id": parent.episode_id,
                "raw_state": base_raw,
                "reason_code": rc,
                "predicates": predicates,
                "admission": adm,
            }
        )

    if base_raw == "FALSE":
        raw_sum, sum_reason = "FALSE", "TREND_CONTINUE_RAW_FALSE"
    else:
        raw_sum, sum_reason = _reduce_parent_raws(
            raw_pairs,
            empty_reason="NO_ELIGIBLE_FORMAL_PARENT",
            prior_lineage_unknown=prior_lineage_unknown,
        )
    return D0ScenarioResult(
        scenario="TREND_CONTINUE",
        raw_state=raw_sum,
        main_reason=sum_reason,
        predicates=predicates,
        admissions=tuple(admissions),
        admitted_events=tuple(admitted),
        parent_details=tuple(parent_details),
    )


__all__ = [
    "D0_ENGINE_CONTRACT",
    "D0_SCENARIOS",
    "D0AdmittedEvent",
    "D0AdmissionResult",
    "D0BarRow",
    "D0FrozenLine",
    "D0PredicateResult",
    "D0ScenarioResult",
    "FormalParentContext",
    "PeakEvent",
    "admit_d0_event",
    "compute_d0_first_day_damage",
    "compute_d0_liq20",
    "compute_d0_prior5_below",
    "compute_d0_severe_drop",
    "compute_ols_log20",
    "create_birth_peak_event",
    "evaluate_launch_confirm",
    "evaluate_new_peak_event",
    "evaluate_recovery_turn",
    "evaluate_strong_pullback",
    "evaluate_trend_continue",
    "failure_line_breached",
    "to_fraction",
    "tri_and",
    "tri_from_bool",
    "tri_not",
    "tri_or",
]
