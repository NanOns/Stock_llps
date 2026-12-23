"""P17股票单体研究风险（R2）；五维有限域归并 + 单列非加权暴露标签，不反向影响P16。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from itertools import product

from stock_a.domain import ContractError, FieldValue, exact_number, unknown
from stock_a.research.facts import Fact, boolean, capability, enum

CONTRACT_R1 = "STOCK_A_STOCK_RISK_COMPOSITION_R1"
CONTRACT = "STOCK_A_STOCK_RISK_COMPOSITION_R2"
LEVELS = ("LOW", "MEDIUM", "HIGH", "EXTREME")
ACUTE_LEVELS = ("NONE", "MODERATE", "SEVERE")
ACUTE_REASON_ENUM = (
    "CLOSE_LIMIT_DOWN",
    "SEVERE_SINGLE_DAY_DROP",
    "ONE_WORD_OPEN_SEVERE_DROP",
    "ONE_WORD_OPEN_DIVERGENCE",
    "LIMIT_UP_FAIL_DUMP",
    "HIGH_VOLUME_BEAR_BAR",
    "BREAK_MA20_ON_VOLUME",
)
EXPOSURE_FLAG_ENUM = (
    "ST_WARNING",
    "PENNY_STOCK_BELOW_150",
    "LOW_LIQUIDITY_20D",
    "RESUMED_FROM_SUSPENSION",
    "IPO_NO_PRICE_LIMIT",
    "UNFILLED_GAP_DOWN",
)
EXPOSURE_QUALITIES = ("OBSERVED", "PARTIAL_UNKNOWN", "UNKNOWN")

_MAIN_DROP_THRESHOLD = Fraction(-7, 100)
_WIDE_DROP_THRESHOLD = Fraction(-10, 100)
_OW_SEVERE_DROP_THRESHOLD = Fraction(-3, 100)
_OW_AMP_THRESHOLD = Fraction(10, 100)
_OW_CLV_THRESHOLD = Fraction(30, 100)
_LIMIT_FAIL_CLV_THRESHOLD = Fraction(25, 100)
_LIMIT_FAIL_PULLBACK_THRESHOLD = Fraction(7, 100)
_HV_POS60_THRESHOLD = Fraction(70, 100)
_HV_AR5_THRESHOLD = Fraction(2, 1)
_HV_DROP_THRESHOLD = Fraction(-4, 100)
_HV_CLV_THRESHOLD = Fraction(25, 100)
_MA20_BREAK_DROP_THRESHOLD = Fraction(-3, 100)
_MA20_BREAK_AR5_THRESHOLD = Fraction(3, 2)
_MA20_BREAK_CLV_THRESHOLD = Fraction(30, 100)
_GAP_DOWN_THRESHOLD = Fraction(-4, 100)
_PENNY_PRICE_THRESHOLD = Fraction(150, 100)
_LOW_LIQUIDITY_CNY_THRESHOLD = Fraction(20_000_000, 1)


def _tri_and(*vals: bool | None) -> bool | None:
    if any(v is False for v in vals):
        return False
    if all(v is True for v in vals):
        return True
    return None


def _tri_or(*vals: bool | None) -> bool | None:
    if any(v is True for v in vals):
        return True
    if all(v is False for v in vals):
        return False
    return None


def _exact_observed_fraction(
    field: FieldValue | None, *, positive: bool = False, nonnegative: bool = False
) -> Fraction | None:
    if field is None:
        return None
    if not isinstance(field, FieldValue):
        raise ContractError("输入必须显式携带字段质量")
    if field.quality != "OBSERVED":
        return None
    val = exact_number(field.value)
    if positive and val <= 0:
        raise ValueError("正值输入必须大于0")
    if nonnegative and val < 0:
        raise ValueError("非负输入不能小于0")
    return val


@dataclass(frozen=True)
class AcuteShockAssessment:
    """P17 第五维：当日急性量价冲击的三态评估结果（携带合法可行值集合与已证/可能子因）。"""

    entity_id: str
    session: date
    coordinate_id: str
    source_ref: str
    field: FieldValue
    possible_values: tuple[str, ...]
    confirmed_reasons: tuple[str, ...]
    possible_reasons: tuple[str, ...]
    raw_source_ref: str | None = None
    qfq_source_ref: str | None = None

    def validate(self, entity_id: str, session: date, coordinate_id: str) -> None:
        if (
            not isinstance(self.field, FieldValue)
            or type(self.session) is not date
            or not all(
                isinstance(x, str) and x
                for x in (self.entity_id, self.coordinate_id, self.source_ref)
            )
            or (self.entity_id, self.session, self.coordinate_id)
            != (entity_id, session, coordinate_id)
        ):
            raise ValueError("急性冲击事实实体/日期/坐标/来源绑定不一致")
        if not self.possible_values:
            raise ValueError("急性冲击可行值集合不能为空")
        ordered_possible = tuple(x for x in ACUTE_LEVELS if x in self.possible_values)
        if len(ordered_possible) != len(self.possible_values) or (
            ordered_possible != self.possible_values
        ):
            raise ValueError("急性冲击可行值集合必须按有序合同域去重排列")
        if any(r not in ACUTE_REASON_ENUM for r in self.confirmed_reasons) or any(
            r not in ACUTE_REASON_ENUM for r in self.possible_reasons
        ):
            raise ValueError("急性冲击子因包含未注册枚举")
        if not set(self.confirmed_reasons).issubset(set(self.possible_reasons)):
            raise ValueError("已证急性子因必须是可能子因的子集")
        if self.field.quality == "OBSERVED":
            if (
                not isinstance(self.field.value, str)
                or self.field.value not in ACUTE_LEVELS
                or self.possible_values != (self.field.value,)
            ):
                raise ValueError("已证急性冲击值与可行集合不一致")
        elif self.field.quality == "NOT_APPLICABLE":
            if self.field.value is not None or self.possible_values != ("NONE",):
                raise ValueError("不适用急性冲击必须值为None且仅按NONE参与归并")
        elif self.field.quality == "UNKNOWN_DATA":
            if self.field.value is not None or len(self.possible_values) < 2:
                raise ValueError("未知急性冲击必须值为None且至少有两个可行档位")
        else:
            raise ValueError(f"非法的急性冲击质量: {self.field.quality}")


@dataclass(frozen=True)
class ExposureAssessment:
    """单列非加权风险暴露标签评估（严格区分已证无标签、部分未知与全部未知）。"""

    confirmed_flags: tuple[str, ...]
    unknown_flags: tuple[str, ...]
    quality: str  # OBSERVED / PARTIAL_UNKNOWN / UNKNOWN

    def __post_init__(self) -> None:
        if self.quality not in EXPOSURE_QUALITIES:
            raise ValueError(f"非法的暴露评估质量: {self.quality}")
        if any(f not in EXPOSURE_FLAG_ENUM for f in self.confirmed_flags) or any(
            f not in EXPOSURE_FLAG_ENUM for f in self.unknown_flags
        ):
            raise ValueError("暴露标签包含未注册枚举")
        if set(self.confirmed_flags) & set(self.unknown_flags):
            raise ValueError("同一暴露标签不能同时为已证与未知")


@dataclass(frozen=True)
class RiskResult:
    level: FieldValue
    possible_levels: tuple[str, ...]
    lower_bound: str
    upper_bound: str
    primary_reason: str | None
    primary_reason_candidates: tuple[str, ...]
    confirmed_reasons: tuple[str, ...]
    possible_reasons: tuple[str, ...]
    structure_na: bool
    support_na: bool
    known_inputs: int
    applicable_inputs: int
    contract: str = CONTRACT
    acute_shock_na: bool = False
    acute_shock_possible: tuple[str, ...] = ("NONE",)
    acute_shock_confirmed_reasons: tuple[str, ...] = ()
    acute_shock_possible_reasons: tuple[str, ...] = ()


def make_acute_shock_assessment(
    *,
    entity_id: str,
    session: date,
    coordinate_id: str,
    source_ref: str,
    field: FieldValue,
    possible_values: tuple[str, ...] | None = None,
    confirmed_reasons: tuple[str, ...] = (),
    possible_reasons: tuple[str, ...] = (),
    raw_source_ref: str | None = None,
    qfq_source_ref: str | None = None,
) -> AcuteShockAssessment:
    """构造经校验的 AcuteShockAssessment（适用于测试、适配或外包络传递）。"""
    if possible_values is None:
        if field.quality == "OBSERVED" and isinstance(field.value, str):
            resolved_possible: tuple[str, ...] = (field.value,)
        elif field.quality == "NOT_APPLICABLE":
            resolved_possible = ("NONE",)
        else:
            resolved_possible = ACUTE_LEVELS
    else:
        resolved_possible = tuple(x for x in ACUTE_LEVELS if x in possible_values)
    res = AcuteShockAssessment(
        entity_id=entity_id,
        session=session,
        coordinate_id=coordinate_id,
        source_ref=source_ref,
        field=field,
        possible_values=resolved_possible,
        confirmed_reasons=tuple(
            r for r in ACUTE_REASON_ENUM if r in set(confirmed_reasons)
        ),
        possible_reasons=tuple(
            r
            for r in ACUTE_REASON_ENUM
            if r in set(possible_reasons) or r in set(confirmed_reasons)
        ),
        raw_source_ref=raw_source_ref,
        qfq_source_ref=qfq_source_ref,
    )
    res.validate(entity_id, session, coordinate_id)
    return res


def evaluate_acute_shock(
    *,
    entity_id: str,
    session: date,
    coordinate_id: str,
    raw_source_ref: str,
    qfq_source_ref: str,
    limit_pct: FieldValue,
    raw_tradestatus: FieldValue,
    raw_open: FieldValue,
    raw_high: FieldValue,
    raw_low: FieldValue,
    raw_close: FieldValue,
    raw_preclose: FieldValue,
    limit_status: str | None,
    limit_quality: str | None,
    close_limit_up: str | None,
    close_limit_down: str | None,
    touched_limit_up: str | None,
    prev_session_exists: bool,
    prev_one_word_limit_up: str | None,
    prev_streak_status: str | None,
    prev_exact_streak: int | None,
    prev_lower_bound_streak: int | None,
    pos60: FieldValue,
    amount_ratio5: FieldValue,
    curr_qfq_close: FieldValue,
    curr_ma20: FieldValue,
    prev_tradestatus: FieldValue,
    prev_qfq_close: FieldValue,
    prev_ma20: FieldValue,
    prev_raw_high: FieldValue | None = None,
    prev_raw_low: FieldValue | None = None,
    raw_volume: FieldValue | None = None,
    raw_amount: FieldValue | None = None,
) -> AcuteShockAssessment:
    """按 R2 合同在子谓词层严格执行三态归并，输出当日急性量价冲击评估（纯函数、零 I/O）。"""
    if not raw_source_ref or not qfq_source_ref:
        raise ValueError("评估急性冲击必须分别绑定 RAW 与 QFQ 真实来源引用")
    composite_ref = f"ACUTE[{raw_source_ref}|{qfq_source_ref}]"

    # 1. 已证停牌与交易状态枚举校验（严禁凭缺行或未知 tradestatus 推停牌）
    if raw_tradestatus.quality == "OBSERVED":
        if raw_tradestatus.value is None or str(raw_tradestatus.value) not in {
            "0",
            "1",
        }:
            raise ValueError(f"当日交易状态枚举非法: {raw_tradestatus.value!r}")
        ts_val: str | None = str(raw_tradestatus.value)
    else:
        ts_val = None
    confirmed_suspended = ts_val == "0" or limit_status == "NA_SUSPENDED"
    if ts_val == "1" and limit_status == "NA_SUSPENDED":
        raise ValueError("当日交易状态正常却标 NA_SUSPENDED，来源事实矛盾")
    if confirmed_suspended:
        return make_acute_shock_assessment(
            entity_id=entity_id,
            session=session,
            coordinate_id=coordinate_id,
            source_ref=composite_ref,
            field=FieldValue(None, "NOT_APPLICABLE", "CONFIRMED_SUSPENSION"),
            possible_values=("NONE",),
            confirmed_reasons=(),
            possible_reasons=(),
            raw_source_ref=raw_source_ref,
            qfq_source_ref=qfq_source_ref,
        )

    # 2. 校验当日未复权 OHLC 合法性（非法 OHLC 直接拒绝，不伪装 UNKNOWN）
    r_open = _exact_observed_fraction(raw_open, positive=True)
    r_high = _exact_observed_fraction(raw_high, positive=True)
    r_low = _exact_observed_fraction(raw_low, positive=True)
    r_close = _exact_observed_fraction(raw_close, positive=True)
    r_pre = _exact_observed_fraction(raw_preclose, positive=True)
    if (
        r_high is not None
        and r_low is not None
        and (
            r_low > r_high
            or (r_open is not None and not (r_low <= r_open <= r_high))
            or (r_close is not None and not (r_low <= r_close <= r_high))
        )
    ):
        raise ValueError("当日未复权 OHLC 违反 L<=min(O,C)<=max(O,C)<=H 合同约束")

    # 3. 共享精确基础指标（均严格 Fraction 计算，零浮点误差）
    ret1_raw: Fraction | None = (
        (r_close - r_pre) / r_pre
        if (r_close is not None and r_pre is not None)
        else None
    )
    amp_pct: Fraction | None = (
        (r_high - r_low) / r_pre
        if (r_high is not None and r_low is not None and r_pre is not None)
        else None
    )
    clv_raw: Fraction | None = (
        (r_close - r_low) / (r_high - r_low)
        if (
            r_high is not None
            and r_low is not None
            and r_close is not None
            and r_high > r_low
        )
        else None
    )
    pullback_from_high: Fraction | None = (
        Fraction(1, 1) - r_close / r_high
        if (r_high is not None and r_close is not None)
        else None
    )

    ret1_lt_0: bool | None = (ret1_raw < 0) if ret1_raw is not None else None
    ret1_le_neg3: bool | None = (
        (ret1_raw <= _OW_SEVERE_DROP_THRESHOLD) if ret1_raw is not None else None
    )
    ret1_le_neg4: bool | None = (
        (ret1_raw <= _HV_DROP_THRESHOLD) if ret1_raw is not None else None
    )
    amp_ge_10: bool | None = (
        (amp_pct >= _OW_AMP_THRESHOLD) if amp_pct is not None else None
    )
    clv_le_25: bool | None = (
        (clv_raw <= _LIMIT_FAIL_CLV_THRESHOLD) if clv_raw is not None else None
    )
    clv_le_30: bool | None = (
        (clv_raw <= _OW_CLV_THRESHOLD) if clv_raw is not None else None
    )
    pullback_ge_7: bool | None = (
        (pullback_from_high >= _LIMIT_FAIL_PULLBACK_THRESHOLD)
        if pullback_from_high is not None
        else None
    )

    # 当日限价子项三态：严格要求已证合法质量，严禁把 UNKNOWN/NA 当未封板
    no_limit_today = limit_status == "NA_NO_PRICE_LIMIT"
    limit_verified = limit_status == "ASSESSABLE" and limit_quality in {
        "VERIFIED_RAW_NON_PIT",
        "OBSERVED",
    }
    if no_limit_today:
        today_close_limit_down: bool | None = False
        today_not_limit_up: bool | None = False
        today_touched_up: bool | None = False
    elif limit_verified:
        today_close_limit_down = (
            True
            if close_limit_down == "TRUE"
            else False
            if close_limit_down == "FALSE"
            else None
        )
        today_not_limit_up = (
            True
            if close_limit_up == "FALSE"
            else False
            if close_limit_up == "TRUE"
            else None
        )
        today_touched_up = (
            True
            if touched_limit_up == "TRUE"
            else False
            if touched_limit_up == "FALSE"
            else None
        )
    else:
        today_close_limit_down = None
        today_not_limit_up = None
        today_touched_up = None

    # 4. S2 共享前日条件：连板后昨日一字涨停（精确区分 EXACT / LOWER_BOUND_ONLY / NA_RESET / UNKNOWN）
    prev_ts_val = (
        str(prev_tradestatus.value) if prev_tradestatus.quality == "OBSERVED" else None
    )
    if not prev_session_exists:
        prev_ow_ge2: bool | None = None
    else:
        prev_ow: bool | None = (
            True
            if prev_one_word_limit_up == "TRUE"
            else False
            if prev_one_word_limit_up in {"FALSE", "NA"}
            else None
        )
        if prev_ow is None:
            # 数学严格证伪：昨日已证停牌，或昨日合法未复权 H > L，则必然不可能是一字涨停（O=H=L=C）
            if prev_ts_val == "0":
                prev_ow = False
            else:
                p_h = _exact_observed_fraction(prev_raw_high, positive=True)
                p_l = _exact_observed_fraction(prev_raw_low, positive=True)
                if p_h is not None and p_l is not None:
                    if p_l > p_h:
                        raise ValueError("前一会话未复权 OHLC 违反 L<=H 合同约束")
                    if p_h > p_l:
                        prev_ow = False
        if prev_streak_status == "EXACT" and prev_exact_streak is not None:
            prev_ge2: bool | None = prev_exact_streak >= 2
        elif (
            prev_streak_status == "LOWER_BOUND_ONLY"
            and prev_lower_bound_streak is not None
        ):
            prev_ge2 = True if prev_lower_bound_streak >= 2 else None
        elif prev_streak_status == "NA_RESET":
            prev_ge2 = False
        else:
            prev_ge2 = None
        prev_ow_ge2 = _tri_and(prev_ow, prev_ge2)

    # 5. 三项重度子因（H）
    # H1: 收盘跌停
    h_limit_down = today_close_limit_down

    # H2: 单日极端重挫（按法定 limit_pct 动态分档：<=10% 涨跌幅板为 <=-7%，>10% 涨跌幅板及无涨跌幅日为 <=-10%；
    # 若 limit_pct 缺失但已有合法 ret1_raw，按 [-10%, -7%] 区间严格三态包络判定，避免无谓 UNKNOWN 扩散）
    lim_pct_val = _exact_observed_fraction(limit_pct, positive=True)
    if ret1_raw is None:
        h_drop: bool | None = None
    elif no_limit_today:
        h_drop = ret1_raw <= _WIDE_DROP_THRESHOLD
    elif lim_pct_val is not None:
        drop_thr = (
            _MAIN_DROP_THRESHOLD
            if lim_pct_val <= Fraction(10, 100)
            else _WIDE_DROP_THRESHOLD
        )
        h_drop = ret1_raw <= drop_thr
    elif ret1_raw <= _WIDE_DROP_THRESHOLD:
        h_drop = True
    elif ret1_raw > _MAIN_DROP_THRESHOLD:
        h_drop = False
    else:
        h_drop = None

    # H3: 连板后昨日一字涨停、今日开板大幅收阴
    h_ow_severe = _tri_and(
        prev_ow_ge2,
        today_not_limit_up,
        _tri_or(ret1_le_neg3, _tri_and(ret1_lt_0, amp_ge_10)),
    )

    # 6. 四项中度子因（M）
    # M1: 连板后昨日一字涨停、今日开板大分歧
    m_ow_div = _tri_and(
        prev_ow_ge2,
        today_not_limit_up,
        _tri_or(ret1_lt_0, _tri_and(clv_le_30, amp_ge_10)),
    )

    # M2: 炸板大幅回落
    m_limit_fail = _tri_and(
        today_touched_up,
        today_not_limit_up,
        _tri_or(ret1_lt_0, _tri_and(clv_le_25, pullback_ge_7)),
    )

    # M3: 高位放巨量长阴
    pos60_val = _exact_observed_fraction(pos60)
    ar5_val = _exact_observed_fraction(amount_ratio5, nonnegative=True)
    pos60_ge_70: bool | None = (
        (pos60_val >= _HV_POS60_THRESHOLD) if pos60_val is not None else None
    )
    ar5_ge_20: bool | None = (
        (ar5_val >= _HV_AR5_THRESHOLD) if ar5_val is not None else None
    )
    ar5_ge_15: bool | None = (
        (ar5_val >= _MA20_BREAK_AR5_THRESHOLD) if ar5_val is not None else None
    )
    m_hv_bear = _tri_and(pos60_ge_70, ar5_ge_20, ret1_le_neg4, clv_le_25)

    # M4: 放量长阴首次跌破 MA20（各自日内同坐标严格比对，且前官方会话必须已证正常交易）
    curr_qfq_val = _exact_observed_fraction(curr_qfq_close, positive=True)
    curr_ma20_val = _exact_observed_fraction(curr_ma20, positive=True)
    curr_lt_ma20: bool | None = (
        (curr_qfq_val < curr_ma20_val)
        if (curr_qfq_val is not None and curr_ma20_val is not None)
        else None
    )
    if not prev_session_exists or prev_ts_val != "1":
        # 前一日停牌/缺失/交易状态未知均不能把前态当已证正常站上 MA20
        prev_ge_ma20: bool | None = None
    else:
        prev_qfq_val = _exact_observed_fraction(prev_qfq_close, positive=True)
        prev_ma20_val = _exact_observed_fraction(prev_ma20, positive=True)
        prev_ge_ma20 = (
            (prev_qfq_val >= prev_ma20_val)
            if (prev_qfq_val is not None and prev_ma20_val is not None)
            else None
        )
    m_break_ma20 = _tri_and(
        prev_ge_ma20, curr_lt_ma20, ret1_le_neg3, ar5_ge_15, clv_le_30
    )

    # 7. 子谓词三态外包络归并 + 交易状态未知分支真实三态逻辑
    sub_results = {
        "CLOSE_LIMIT_DOWN": h_limit_down,
        "SEVERE_SINGLE_DAY_DROP": h_drop,
        "ONE_WORD_OPEN_SEVERE_DROP": h_ow_severe,
        "ONE_WORD_OPEN_DIVERGENCE": m_ow_div,
        "LIMIT_UP_FAIL_DUMP": m_limit_fail,
        "HIGH_VOLUME_BEAR_BAR": m_hv_bear,
        "BREAK_MA20_ON_VOLUME": m_break_ma20,
    }

    h_state = _tri_or(h_limit_down, h_drop, h_ow_severe)
    m_state = _tri_or(m_ow_div, m_limit_fail, m_hv_bear, m_break_ma20)

    if h_state is True:
        trading_possible: tuple[str, ...] = ("SEVERE",)
    elif h_state is False and m_state is True:
        trading_possible = ("MODERATE",)
    elif h_state is False and m_state is False:
        trading_possible = ("NONE",)
    elif h_state is False and m_state is None:
        trading_possible = ("NONE", "MODERATE")
    elif h_state is None and m_state is True:
        trading_possible = ("MODERATE", "SEVERE")
    else:
        trading_possible = ACUTE_LEVELS

    r_vol = _exact_observed_fraction(raw_volume, nonnegative=True)
    r_amt = _exact_observed_fraction(raw_amount, nonnegative=True)
    if ts_val == "1":
        trade_applicability_known = True
    else:
        # 交易状态本身未知：严格基于同日合法交易/行情证据判断是否已排除停牌，
        # 绝不将未知自动判为停牌(NOT_APPLICABLE)或无证据强判为正常交易。
        has_positive_activity = (r_vol is not None and r_vol > 0) or (
            r_amt is not None and r_amt > 0
        )
        has_intraday_spread = (
            r_high is not None
            and r_low is not None
            and r_high > r_low
            and r_vol != 0
            and r_amt != 0
        )
        trade_applicability_known = (
            limit_verified
            or no_limit_today
            or has_positive_activity
            or has_intraday_spread
        )

    possible_reasons = tuple(
        r for r in ACUTE_REASON_ENUM if sub_results[r] in (True, None)
    )
    if trade_applicability_known:
        possible = trading_possible
        confirmed = tuple(r for r in ACUTE_REASON_ENUM if sub_results[r] is True)
        if len(possible) == 1:
            a_field = FieldValue(possible[0])
        else:
            a_field = unknown("ACUTE_SHOCK_COMPLETION_AMBIGUOUS")
    else:
        # 无法排除停牌(贡献 NONE 且零急性触发)与正常交易(贡献 trading_possible)两种世界分支，
        # 合法可能域严格取两分支并集：
        # - 若正常交易下也确定无冲击(trading_possible == ("NONE",))，则两分支一致收敛为 OBSERVED("NONE")，不扩大无关 UNKNOWN；
        # - 否则停牌分支无法排除，输出精确并集并标 UNKNOWN_DATA，已证急性子因降为可能子因（独立于 A 的重度/极高风险仍由 compose 保留）。
        possible = tuple(
            x for x in ACUTE_LEVELS if x == "NONE" or x in trading_possible
        )
        if len(possible) == 1:
            confirmed = ()
            a_field = FieldValue(possible[0])
        else:
            confirmed = ()
            a_field = unknown("ACUTE_SHOCK_TRADE_STATUS_UNKNOWN")

    return make_acute_shock_assessment(
        entity_id=entity_id,
        session=session,
        coordinate_id=coordinate_id,
        source_ref=composite_ref,
        field=a_field,
        possible_values=possible,
        confirmed_reasons=confirmed,
        possible_reasons=possible_reasons,
        raw_source_ref=raw_source_ref,
        qfq_source_ref=qfq_source_ref,
    )


def evaluate_exposure_flags(
    *,
    raw_is_st: FieldValue,
    raw_tradestatus: FieldValue,
    prev_session_exists: bool,
    prev_tradestatus: FieldValue,
    raw_open: FieldValue,
    raw_high: FieldValue,
    raw_close: FieldValue,
    raw_preclose: FieldValue,
    prior20_amount_mean: FieldValue,
    limit_status: str | None,
) -> ExposureAssessment:
    """评估 6 项单列非加权暴露标签（严禁将空集合与缺输入混同）。"""
    checks: dict[str, bool | None] = {}

    # 1. ST 风险警示
    if raw_is_st.quality == "OBSERVED" and raw_is_st.value is not None:
        checks["ST_WARNING"] = str(raw_is_st.value) == "1"
    else:
        checks["ST_WARNING"] = None

    # 2. 低价暴露（未复权收盘 < 1.50 元）
    r_close = _exact_observed_fraction(raw_close, positive=True)
    checks["PENNY_STOCK_BELOW_150"] = (
        (r_close < _PENNY_PRICE_THRESHOLD) if r_close is not None else None
    )

    # 3. 低流动性（20日均成交额 < 20,000,000 元，严格元单位）
    amt20 = _exact_observed_fraction(prior20_amount_mean, nonnegative=True)
    checks["LOW_LIQUIDITY_20D"] = (
        (amt20 < _LOW_LIQUIDITY_CNY_THRESHOLD) if amt20 is not None else None
    )

    # 4. 复牌首日（前一官方会话已证停牌且今日已证正常交易；缺行情不等于停牌）
    curr_ts = (
        str(raw_tradestatus.value) if raw_tradestatus.quality == "OBSERVED" else None
    )
    prev_ts = (
        str(prev_tradestatus.value) if prev_tradestatus.quality == "OBSERVED" else None
    )
    if curr_ts == "0":
        checks["RESUMED_FROM_SUSPENSION"] = False
    elif curr_ts == "1":
        if not prev_session_exists:
            checks["RESUMED_FROM_SUSPENSION"] = None
        elif prev_ts == "0":
            checks["RESUMED_FROM_SUSPENSION"] = True
        elif prev_ts == "1":
            checks["RESUMED_FROM_SUSPENSION"] = False
        else:
            checks["RESUMED_FROM_SUSPENSION"] = None
    else:
        checks["RESUMED_FROM_SUSPENSION"] = None

    # 5. 新股无涨跌幅限制（严格读现役 limit_status，不自行推断 IPO 天数）
    if limit_status == "NA_NO_PRICE_LIMIT":
        checks["IPO_NO_PRICE_LIMIT"] = True
    elif limit_status in {"ASSESSABLE", "NA_SUSPENDED"}:
        checks["IPO_NO_PRICE_LIMIT"] = False
    else:
        checks["IPO_NO_PRICE_LIMIT"] = None

    # 6. 大幅向下跳空未补缺（停牌日不触发；除权参考价缺失则 UNKNOWN）
    if curr_ts == "0" or limit_status == "NA_SUSPENDED":
        checks["UNFILLED_GAP_DOWN"] = False
    else:
        r_open = _exact_observed_fraction(raw_open, positive=True)
        r_high = _exact_observed_fraction(raw_high, positive=True)
        r_pre = _exact_observed_fraction(raw_preclose, positive=True)
        gap_le_neg4 = (
            ((r_open - r_pre) / r_pre <= _GAP_DOWN_THRESHOLD)
            if (r_open is not None and r_pre is not None)
            else None
        )
        unfilled = (
            (r_high < r_pre) if (r_high is not None and r_pre is not None) else None
        )
        ret1_le_neg4 = (
            ((r_close - r_pre) / r_pre <= _GAP_DOWN_THRESHOLD)
            if (r_close is not None and r_pre is not None)
            else None
        )
        checks["UNFILLED_GAP_DOWN"] = _tri_and(gap_le_neg4, unfilled, ret1_le_neg4)

    confirmed = tuple(k for k in EXPOSURE_FLAG_ENUM if checks[k] is True)
    unk = tuple(k for k in EXPOSURE_FLAG_ENUM if checks[k] is None)
    if not unk:
        quality = "OBSERVED"
    elif len(unk) == len(EXPOSURE_FLAG_ENUM):
        quality = "UNKNOWN"
    else:
        quality = "PARTIAL_UNKNOWN"
    return ExposureAssessment(
        confirmed_flags=confirmed,
        unknown_flags=unk,
        quality=quality,
    )


def _rules(p: bool, e: str, i: bool, w: bool, a: str):
    mod_count = int(e == "MEDIUM") + int(bool(w)) + int(a == "MODERATE")
    checks = (
        (i, "EXTREME", "CURRENT_EPISODE_INVALIDATED"),
        (e == "EXTREME", "EXTREME", "EXTREME_EXTENSION"),
        (
            p and (e == "HIGH" or w or a == "SEVERE"),
            "EXTREME",
            "DAMAGE_WITH_SECOND_WARNING",
        ),
        (
            a == "SEVERE" and (e == "HIGH" or w),
            "EXTREME",
            "ACUTE_SHOCK_WITH_SECOND_WARNING",
        ),
        (e == "HIGH" and w, "EXTREME", "EXTENSION_WITH_SOFT_BREACH"),
        (p, "HIGH", "CORE_PRICE_DAMAGE"),
        (a == "SEVERE", "HIGH", "ACUTE_PRICE_SHOCK"),
        (e == "HIGH", "HIGH", "HIGH_EXTENSION"),
        (mod_count >= 2, "HIGH", "MULTIPLE_MODERATE_WARNINGS"),
        (mod_count >= 1, "MEDIUM", "SINGLE_MODERATE_WARNING"),
    )
    matched = tuple(reason for passed, _, reason in checks if passed)
    for passed, level, reason in checks:
        if passed:
            return level, reason, matched
    return "LOW", "NO_REGISTERED_WARNING", ("NO_REGISTERED_WARNING",)


def compose(
    *,
    entity_id,
    session,
    coordinate_id,
    selected_episode_id,
    structure_applicability,
    support_applicability,
    damage: Fact,
    extension: Fact,
    invalidated: Fact,
    shallow_breach: Fact,
    acute_shock: AcuteShockAssessment,
    capability_state: str,
) -> RiskResult:
    capability(capability_state)
    facts = (damage, extension, invalidated, shallow_breach)
    for fact in facts:
        if not isinstance(fact, Fact):
            raise ValueError("风险输入缺少事实绑定")
        fact.validate(entity_id, session, coordinate_id)
    if not isinstance(acute_shock, AcuteShockAssessment):
        raise ValueError("风险输入必须显式提供 AcuteShockAssessment（禁止缺省为 NONE）")
    acute_shock.validate(entity_id, session, coordinate_id)

    if structure_applicability not in {"ABSENT", "LINKED", "UNKNOWN"}:
        raise ValueError("结构适用性非法")
    if support_applicability not in {"ABSENT", "LINKED", "UNKNOWN"}:
        raise ValueError("关联support适用性非法")
    if structure_applicability == "LINKED":
        if not selected_episode_id or any(
            f.episode_id != selected_episode_id for f in facts[2:]
        ):
            raise ValueError("结构事实不属于所选episode")
        i = boolean(invalidated.field)
        if support_applicability == "ABSENT":
            if shallow_breach.field.quality != "NOT_APPLICABLE":
                raise ValueError("已证无关联support必须明确NA")
            w = False
        elif support_applicability == "UNKNOWN":
            if shallow_breach.field.quality != "UNKNOWN_DATA":
                raise ValueError("关联support适用性未定必须UNKNOWN")
            w = None
        else:
            w = boolean(shallow_breach.field)
    else:
        if selected_episode_id is not None or any(
            f.episode_id is not None for f in facts[2:]
        ):
            raise ValueError("无已选episode时不能绑定其它episode事实")
        expected = (
            "NOT_APPLICABLE" if structure_applicability == "ABSENT" else "UNKNOWN_DATA"
        )
        if support_applicability != structure_applicability:
            raise ValueError("未选定episode不能自证关联support适用性")
        if any(f.field.quality != expected for f in facts[2:]):
            raise ValueError("结构适用性与NA/UNKNOWN不一致")
        i, w = (False, False) if expected == "NOT_APPLICABLE" else (None, None)
    if any(f.field.quality == "NOT_APPLICABLE" for f in facts[:2]):
        raise ValueError("价格损伤与extension是必需适用输入")

    p_val = boolean(damage.field)
    e_val = enum(extension.field, LEVELS)
    p_dom = (False, True) if p_val is None else (p_val,)
    e_dom = LEVELS if e_val is None else (e_val,)
    i_dom = (False, True) if i is None else (i,)
    w_dom = (False, True) if w is None else (w,)
    a_dom = acute_shock.possible_values

    results = tuple(_rules(*row) for row in product(p_dom, e_dom, i_dom, w_dom, a_dom))
    levels = tuple(x for x in LEVELS if any(row[0] == x for row in results))
    primary = tuple(dict.fromkeys(row[1] for row in results))
    all_sets = [set(row[2]) for row in results]
    confirmed = tuple(sorted(set.intersection(*all_sets)))
    possible = tuple(sorted(set.union(*all_sets)))

    acute_na = acute_shock.field.quality == "NOT_APPLICABLE"
    base_applicable = (
        2
        if structure_applicability == "ABSENT"
        else 3
        if support_applicability == "ABSENT"
        else 4
    )
    applicable = base_applicable + (0 if acute_na else 1)
    known = sum(f.field.quality == "OBSERVED" for f in facts) + (
        1 if acute_shock.field.quality == "OBSERVED" else 0
    )
    field = (
        FieldValue(levels[0])
        if len(levels) == 1
        else FieldValue(None, "UNKNOWN_DATA", "RISK_COMPLETION_AMBIGUOUS")
    )
    return RiskResult(
        level=field,
        possible_levels=levels,
        lower_bound=levels[0],
        upper_bound=levels[-1],
        primary_reason=primary[0] if len(primary) == 1 else None,
        primary_reason_candidates=primary,
        confirmed_reasons=confirmed,
        possible_reasons=possible,
        structure_na=(structure_applicability == "ABSENT"),
        support_na=(support_applicability == "ABSENT"),
        known_inputs=known,
        applicable_inputs=applicable,
        contract=CONTRACT,
        acute_shock_na=acute_na,
        acute_shock_possible=acute_shock.possible_values,
        acute_shock_confirmed_reasons=acute_shock.confirmed_reasons,
        acute_shock_possible_reasons=acute_shock.possible_reasons,
    )


def priority_status(
    eligibility: FieldValue, risk: RiskResult, *, other_keys_ready: bool
):
    if type(other_keys_ready) is not bool:
        raise ValueError("排序完整性门必须为bool")
    eligible = boolean(eligibility)
    if eligible is False:
        return "EXCLUDED"
    if eligible is None or risk.level.quality != "OBSERVED" or not other_keys_ready:
        return "UNKNOWN"
    return "RANKABLE"
