"""除权换基前复权纯比例等价实证分类器（纯内存核，零 IO / 零 PG / 不落库）。

设计原则（TASK_EXDIV_R2 E01/E02 & TASK_EXDIV_CLOSE C01）：
1. 仅作本次换基调用的临时范围判别证据，绝不自研复权生产行情、不落库比例表、不建版本层；
2. 全部采用精确 Decimal / Fraction 运算，严格区分三类结果：
   - STRICT_PROPORTIONAL：零误差界（e=0）下所有历史段五价严格满足 p_new = k * p_old（无舍入残差），
     且满足全部键集、旧/新身份、三态、量额换手、累计交集与 RAW3 跳变边界证据；
   - ROUNDING_COMPATIBLE_PROPORTIONAL：仅在由真实保存字段精度（Decimal 负指数半 ULP）推导出的
     误差界内相容，存在舍入残差；未获用户批准舍入级稳定政策前，不自动豁免非冻结精确历史事实；
   - NON_PROPORTIONAL_OR_UNPROVEN：真实非比例修订、缺证、精度未知、新增/缺失 Bar、状态/质量/量额变化等；
3. 覆盖 OHLC + 必选 OBSERVED preclose、日期键集（含过滤前完整响应键集）、实际交易/确认停牌三态、
   ST、质量与量额换手（停牌日亦核对量额换手），并产出每股真实变化日期 actual_changed_dates；
4. 支持每股独立除权边界及同股多事件分段，相邻段按累计交集证明共同因子（防 A∩B≠∅, B∩C≠∅ 而 A∩B∩C=∅）。
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Any

from stock_a.research.d0_price_facts import trade_status_state_from_pg_row

# 逐日必须保持完全一致的 QFQ 状态与质量字段
_INVARIANT_QUALITY_AND_STATUS_KEYS: tuple[str, ...] = (
    "qfq_bar_status",
    "qfq_price_quality",
    "qfq_open_quality",
    "qfq_high_quality",
    "qfq_low_quality",
    "qfq_close_quality",
    "qfq_preclose_quality",
    "qfq_tradestatus_value",
    "qfq_tradestatus_quality",
    "qfq_is_st_value",
    "qfq_is_st_quality",
    "qfq_volume_quality",
    "qfq_volume_unit_status",
    "qfq_amount_quality",
    "qfq_amount_unit_status",
    "qfq_turn_quality",
)

# 实际交易日量额换手精确核对字段（独立于价格比例）
_INVARIANT_NUMERIC_ACTIVITY_KEYS: tuple[str, ...] = (
    "qfq_volume",
    "qfq_amount",
    "qfq_turn_value",
)

# 四价 OHLC 字段及其对应质量字段
_OHLC_PRICE_FIELDS: tuple[tuple[str, str], ...] = (
    ("qfq_open", "qfq_open_quality"),
    ("qfq_high", "qfq_high_quality"),
    ("qfq_low", "qfq_low_quality"),
    ("qfq_close", "qfq_close_quality"),
)


@dataclass(frozen=True)
class RebaseSegmentProof:
    """单个连续事件段内的可行正比例因子区间证明（临时内存结构）。"""

    segment_start: date
    segment_end: date
    k_min: Fraction
    k_max: Fraction
    compared_days: int
    compared_price_points: int
    contains_identity: bool
    is_strict: bool = False
    strict_k: Fraction | None = None


@dataclass(frozen=True)
class SymbolRebaseClassification:
    """单只股票本次换基的实证分类结果（临时内存结构，不落库）。"""

    source_symbol: str
    # "STRICT_PROPORTIONAL" | "ROUNDING_COMPATIBLE_PROPORTIONAL" | "NON_PROPORTIONAL_OR_UNPROVEN"
    category: str
    reason_code: str
    event_sessions: tuple[date, ...]
    earliest_event_session: date | None
    extra_response_dates: tuple[date, ...]
    missing_stored_dates: tuple[date, ...]
    segment_proofs: tuple[RebaseSegmentProof, ...]
    detail: str
    actual_changed_dates: tuple[date, ...] = ()
    non_strict_changed_dates: tuple[date, ...] = ()
    strict_scale_breakpoints: tuple[date, ...] = ()
    strict_scaled_changed_dates: tuple[date, ...] = ()

    @property
    def is_strict_proportional(self) -> bool:
        return self.category == "STRICT_PROPORTIONAL"

    @property
    def is_rounding_compatible(self) -> bool:
        return self.category in (
            "STRICT_PROPORTIONAL",
            "ROUNDING_COMPATIBLE_PROPORTIONAL",
        )

    @property
    def is_pure_proportional(self) -> bool:
        """在未获用户明确批准舍入级稳定政策前，仅严格比例等价可自动豁免非冻结历史精确事实。"""
        return self.category == "STRICT_PROPORTIONAL"

    @property
    def has_strict_segment_convergence(self) -> bool:
        """部分分段严格零误差（e=0）且存在明确比例跳变边界时，可按分段与真实依赖窗口收敛。"""
        return (
            self.category
            in (
                "ROUNDING_COMPATIBLE_PROPORTIONAL",
                "NON_PROPORTIONAL_OR_UNPROVEN",
            )
            and bool(self.strict_scaled_changed_dates)
            and bool(self.strict_scale_breakpoints)
        )


@dataclass(frozen=True)
class BatchRebaseClassification:
    """整批换基股票的实证分类汇总（临时内存结构，不落库）。"""

    pure_proportional_symbols: tuple[str, ...]
    non_proportional_symbols: tuple[str, ...]
    pure_proportional_events_by_symbol: dict[str, tuple[date, ...]]
    non_proportional_reasons_by_symbol: dict[str, str]
    classifications_by_symbol: dict[str, SymbolRebaseClassification]
    extra_response_dates_by_symbol: dict[str, tuple[date, ...]]
    rounding_compatible_symbols: tuple[str, ...] = ()
    rounding_compatible_events_by_symbol: dict[str, tuple[date, ...]] = None  # type: ignore[assignment]
    actual_changed_dates_by_symbol: dict[str, tuple[date, ...]] = None  # type: ignore[assignment]
    segment_proofs_by_symbol: dict[str, tuple[RebaseSegmentProof, ...]] = None  # type: ignore[assignment]
    non_strict_changed_dates_by_symbol: dict[str, tuple[date, ...]] = None  # type: ignore[assignment]
    strict_scale_breakpoints_by_symbol: dict[str, tuple[date, ...]] = None  # type: ignore[assignment]
    strict_scaled_changed_dates_by_symbol: dict[str, tuple[date, ...]] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.rounding_compatible_events_by_symbol is None:
            object.__setattr__(self, "rounding_compatible_events_by_symbol", {})
        if self.actual_changed_dates_by_symbol is None:
            object.__setattr__(self, "actual_changed_dates_by_symbol", {})
        if self.segment_proofs_by_symbol is None:
            object.__setattr__(self, "segment_proofs_by_symbol", {})
        if self.non_strict_changed_dates_by_symbol is None:
            object.__setattr__(self, "non_strict_changed_dates_by_symbol", {})
        if self.strict_scale_breakpoints_by_symbol is None:
            object.__setattr__(self, "strict_scale_breakpoints_by_symbol", {})
        if self.strict_scaled_changed_dates_by_symbol is None:
            object.__setattr__(self, "strict_scaled_changed_dates_by_symbol", {})


def _exact_fraction(value: Any) -> Fraction | None:
    """严格转换 Decimal / Fraction / int / 合法数字字符串为 Fraction，拒绝 float/bool/NaN。"""
    if value is None or isinstance(value, (bool, float)):
        return None
    if isinstance(value, Fraction):
        return value
    if isinstance(value, Decimal):
        return Fraction(value) if value.is_finite() else None
    if isinstance(value, int):
        return Fraction(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            dec = Decimal(text)
        except InvalidOperation:
            return None
        return Fraction(dec) if dec.is_finite() else None
    return None


def _field_half_ulp_error_bound(
    value: Any, *, explicit_decimal_places: int | None = None
) -> Fraction | None:
    """从真实保存字段的小数位数证据推导半 ULP 绝对误差界（绝不默认猜测 1e-4）。

    - 若调用方传入经合同证明的 explicit_decimal_places (>= 1)，返回 1 / (2 * 10**places)；
    - 否则仅从 Decimal / 数字字符串的真实负指数（小数位数 >= 1）推导；
    - 整数、无小数位或不可解析值返回 None（归为精度未知/缺证）。
    """
    if explicit_decimal_places is not None:
        if isinstance(explicit_decimal_places, int) and explicit_decimal_places >= 1:
            return Fraction(1, 2 * (10**explicit_decimal_places))
        return None
    if isinstance(value, Decimal):
        if not value.is_finite():
            return None
        exp = value.as_tuple().exponent
        if isinstance(exp, int) and exp < 0:
            return Fraction(1, 2 * (10 ** (-exp)))
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            dec = Decimal(text)
        except InvalidOperation:
            return None
        if not dec.is_finite():
            return None
        exp = dec.as_tuple().exponent
        if isinstance(exp, int) and exp < 0:
            return Fraction(1, 2 * (10 ** (-exp)))
        return None
    return None


def _norm_status_value(val: Any) -> str | None:
    if val is None:
        return None
    text = str(val).strip()
    return text if text != "" else None


def _qfq_trade_state(row: Mapping[str, Any]) -> str:
    state, _ = trade_status_state_from_pg_row(row, price_coordinate="FORWARD_ADJUSTED")
    return state


def _raw_trade_state(row: Mapping[str, Any]) -> str:
    state, _ = trade_status_state_from_pg_row(row, price_coordinate="RAW_UNADJUSTED")
    return state


def _is_confirmed_suspension(row: Mapping[str, Any]) -> bool:
    return _qfq_trade_state(row) == "CONFIRMED_SUSPENSION"


def _is_confirmed_suspended_nobar(row: Mapping[str, Any]) -> bool:
    """严格判定已存双坐标行是否为经权威目录与合法覆盖核验的停牌 NoBar。"""
    return (
        row.get("bar_status") == "TARGET_MISSING"
        and row.get("qfq_bar_status") == "TARGET_MISSING"
        and _raw_trade_state(row) == "CONFIRMED_SUSPENSION"
        and _qfq_trade_state(row) == "CONFIRMED_SUSPENSION"
    )


def _is_confirmed_raw_trading_bar(row: Mapping[str, Any]) -> bool:
    """严格要求 RAW3 为 TARGET_PRESENT + 已观测正收盘 + 确认交易态，绝不把 UNKNOWN 当成交。"""
    if row.get("bar_status") != "TARGET_PRESENT":
        return False
    if row.get("raw_close_quality") != "OBSERVED":
        return False
    rc = _exact_fraction(row.get("raw_close"))
    if rc is None or rc <= 0:
        return False
    if _raw_trade_state(row) != "ACTUAL":
        return False
    if _qfq_trade_state(row) == "CONFIRMED_SUSPENSION":
        return False
    return True


def extract_raw_ex_dividend_event_sessions(
    stored_rows_by_date: Mapping[date, Mapping[str, Any]],
) -> tuple[date, ...]:
    """从已存 RAW3 历史行提取相邻确认交易日 prev_raw_close != cur_raw_preclose 价格跳变候选边界。

    仅允许跨过已确认停牌日延续 prev_raw_close；遇到未知交易状态或缺失质量行时重置前态，
    避免把无证据缺口或未知状态误连为相邻交易日跳变。候选边界本身不等价于已证明公司行为。
    """
    events: list[date] = []
    prev_raw_close: Fraction | None = None
    for sdate in sorted(stored_rows_by_date):
        row = stored_rows_by_date[sdate]
        if _raw_trade_state(row) == "CONFIRMED_SUSPENSION":
            continue
        if not _is_confirmed_raw_trading_bar(row):
            prev_raw_close = None
            continue
        cur_raw_close = _exact_fraction(row.get("raw_close"))
        if cur_raw_close is None or cur_raw_close <= 0:
            prev_raw_close = None
            continue
        if prev_raw_close is not None:
            if row.get("raw_preclose_quality") == "OBSERVED":
                cur_raw_preclose = _exact_fraction(row.get("raw_preclose"))
                if (
                    cur_raw_preclose is not None
                    and cur_raw_preclose > 0
                    and cur_raw_preclose != prev_raw_close
                ):
                    events.append(sdate)
        prev_raw_close = cur_raw_close
    return tuple(events)


def _row_business_changed(
    old_row: Mapping[str, Any], new_row: Mapping[str, Any]
) -> bool:
    """精确判定单日 QFQ 业务价格、状态、质量或量额换手是否发生实际变化。"""
    for key in _INVARIANT_QUALITY_AND_STATUS_KEYS:
        if _norm_status_value(old_row.get(key)) != _norm_status_value(new_row.get(key)):
            return True
    for num_key in (
        "qfq_open",
        "qfq_high",
        "qfq_low",
        "qfq_close",
        "qfq_preclose",
        *_INVARIANT_NUMERIC_ACTIVITY_KEYS,
    ):
        old_v = old_row.get(num_key)
        new_v = new_row.get(num_key)
        if old_v is None and new_v is None:
            continue
        old_f = _exact_fraction(old_v)
        new_f = _exact_fraction(new_v)
        if old_f is None or new_f is None or old_f != new_f:
            return True
    return False


def _collect_actual_changed_dates(
    stored_rows_by_date: Mapping[date, Mapping[str, Any]],
    new_payload_by_date: Mapping[date, Mapping[str, Any]],
    *,
    extra_dates: Sequence[date],
    missing_dates: Sequence[date],
    preserved_nobar_dates: Collection[date] = (),
) -> tuple[date, ...]:
    """收集该股全部实际发生数值/状态/键集变化的日期，不把未变化日盲目纳入。"""
    preserved_set = set(preserved_nobar_dates)
    changed: set[date] = set(extra_dates) | set(missing_dates)
    all_dates = set(stored_rows_by_date.keys()) | set(new_payload_by_date.keys())
    for sdate in all_dates:
        if sdate in preserved_set:
            continue
        old_r = stored_rows_by_date.get(sdate)
        new_r = new_payload_by_date.get(sdate)
        if old_r is None or new_r is None:
            changed.add(sdate)
        elif _row_business_changed(old_r, new_r):
            changed.add(sdate)
    return tuple(sorted(changed))


def _update_ratio_bounds(
    p_old: Fraction,
    p_new: Fraction,
    e_old: Fraction,
    e_new: Fraction,
    cur_k_min: Fraction | None,
    cur_k_max: Fraction | None,
) -> tuple[Fraction, Fraction] | None:
    """依据 |p_new - k * p_old| <= e_new + k * e_old 更新可行正比例因子区间交集。

    要求 p_old > e_old >= 0 且 p_new > e_new >= 0；若交集为空返回 None。
    """
    if p_old <= e_old or p_new <= e_new or e_old < 0 or e_new < 0:
        return None
    k_lo = (p_new - e_new) / (p_old + e_old)
    k_hi = (p_new + e_new) / (p_old - e_old)
    if k_lo <= 0 or k_hi <= 0 or k_lo > k_hi:
        return None
    next_lo = k_lo if cur_k_min is None else max(cur_k_min, k_lo)
    next_hi = k_hi if cur_k_max is None else min(cur_k_max, k_hi)
    if next_lo > next_hi:
        return None
    return (next_lo, next_hi)


def _validate_row_qfq_identity(
    row: Mapping[str, Any], *, sym: str, sdate: date
) -> bool:
    """校验单行 QFQ 身份字段（adjustflag=2、日期与代码均须匹配）。"""
    return (
        row.get("qfq_adjustflag") in (2, "2")
        and row.get("qfq_response_session_date") == sdate
        and str(row.get("qfq_response_source_code") or "").strip().upper() == sym
    )


def _detect_segment_breakpoints_cumulative(
    segment_bounds_by_idx: Sequence[tuple[int, Fraction, Fraction]],
    raw_events: Sequence[date],
) -> set[date]:
    """按严格累计交集证明连续等价段共同因子（防 A∩B≠∅, B∩C≠∅ 而 A∩B∩C=∅ 漏检）。

    绝不引入未经批准的相对展宽容差或用 union 替代 intersection，确保严格模式与
    半 ULP 区间模式均保持精确数学单调性与 15 日历史保护边界。
    """
    changed_boundaries: set[date] = set()
    if len(segment_bounds_by_idx) <= 1:
        return changed_boundaries
    prev_idx, acc_lo, acc_hi = segment_bounds_by_idx[0]
    for cur_idx, cur_lo, cur_hi in segment_bounds_by_idx[1:]:
        cand_lo = max(acc_lo, cur_lo)
        cand_hi = min(acc_hi, cur_hi)
        if cand_lo <= cand_hi:
            acc_lo, acc_hi = cand_lo, cand_hi
        else:
            for boundary_i in range(prev_idx, cur_idx):
                if boundary_i < len(raw_events):
                    changed_boundaries.add(raw_events[boundary_i])
            acc_lo, acc_hi = cur_lo, cur_hi
        prev_idx = cur_idx
    return changed_boundaries


def classify_symbol_qfq_rebase(
    *,
    source_symbol: str,
    stored_rows_by_date: Mapping[date, Mapping[str, Any]],
    new_payload_by_date: Mapping[date, Mapping[str, Any]],
    response_all_dates: Collection[date],
    detected_event_sessions: Sequence[date],
    official_sessions: Sequence[date] | None = None,
    official_event_sessions: Sequence[date] | None = None,
    raw_changed_for_symbol: bool = False,
    price_error_bound: Fraction | None = None,
    price_decimal_places: int | None = None,
) -> SymbolRebaseClassification:
    """对单只换基股票执行严格比例 / 误差相容 / 非比例三态实证分类（O(D) 线性扫描）。"""
    sym = str(source_symbol).strip().upper()
    stored_dates = set(stored_rows_by_date.keys())
    resp_dates = {d for d in response_all_dates if type(d) is date}
    preserved_nobar_dates = {
        d
        for d in stored_dates
        if d not in resp_dates
        and d not in new_payload_by_date
        and _is_confirmed_suspended_nobar(stored_rows_by_date[d])
    }
    extra_dates = tuple(sorted(resp_dates - stored_dates))
    missing_dates = tuple(sorted(stored_dates - resp_dates - preserved_nobar_dates))
    detected_sorted = tuple(
        sorted({d for d in detected_event_sessions if type(d) is date})
    )
    actual_changed = _collect_actual_changed_dates(
        stored_rows_by_date,
        new_payload_by_date,
        extra_dates=extra_dates,
        missing_dates=missing_dates,
        preserved_nobar_dates=preserved_nobar_dates,
    )

    def _reject(reason_code: str, detail: str) -> SymbolRebaseClassification:
        return SymbolRebaseClassification(
            source_symbol=sym,
            category="NON_PROPORTIONAL_OR_UNPROVEN",
            reason_code=reason_code,
            event_sessions=detected_sorted,
            earliest_event_session=detected_sorted[0] if detected_sorted else None,
            extra_response_dates=extra_dates,
            missing_stored_dates=missing_dates,
            segment_proofs=(),
            detail=detail,
            actual_changed_dates=actual_changed,
            non_strict_changed_dates=actual_changed,
        )

    if raw_changed_for_symbol:
        return _reject(
            "RAW3_CHANGED_IN_BATCH",
            "该股本次日更同时存在 RAW3 未复权数值或键集变化，不得归入纯 QFQ 比例换基。",
        )

    if not stored_dates:
        return _reject(
            "INSUFFICIENT_COMPARISON_EVIDENCE",
            "PG 中无该股已存历史行，缺少旧坐标比对证据。",
        )

    if extra_dates:
        return _reject(
            "RESPONSE_HAS_NEW_UNSTORED_BARS",
            f"规范响应过滤前包含 {len(extra_dates)} 个 PG 原无历史交易日（如 {extra_dates[0].isoformat()}），存在实际补 Bar 风险。",
        )

    if missing_dates:
        return _reject(
            "STORED_DATES_MISSING_IN_RESPONSE",
            f"规范响应缺少 {len(missing_dates)} 个 PG 已存历史交易日（如 {missing_dates[0].isoformat()}）。",
        )

    if set(new_payload_by_date.keys()) != (stored_dates - preserved_nobar_dates):
        return _reject(
            "DATE_SET_CHANGED",
            "待写入新 QFQ 日期键集与 PG 已存历史日期键集不一致。",
        )

    if official_sessions is not None:
        official_set = {d for d in official_sessions if type(d) is date}
        non_official = sorted(d for d in stored_dates if d not in official_set)
        if non_official:
            return _reject(
                "NON_OFFICIAL_SESSION_DATES",
                f"历史键集包含非官方交易日（如 {non_official[0].isoformat()}）。",
            )

    if price_error_bound is not None and price_error_bound < 0:
        return _reject(
            "INSUFFICIENT_PRICE_PRECISION",
            "显式价格误差界不可为负，无法构建可行比例区间。",
        )

    # 提取 RAW3 相邻确认交易日价格跳变候选边界，并合并已核证官方因子事件边界，
    # 核验检测断口确有对应边界支撑；绝不把无证据断口归为合法公司行为。
    raw_events = extract_raw_ex_dividend_event_sessions(stored_rows_by_date)
    official_ev_in_range = tuple(
        sorted(
            {
                d
                for d in (official_event_sessions or ())
                if type(d) is date and d in stored_dates
            }
        )
    )
    candidate_events = tuple(sorted(set(raw_events) | set(official_ev_in_range)))
    candidate_event_set = set(candidate_events)
    if not candidate_events:
        return _reject(
            "UNPROVEN_EX_DIVIDEND_BOUNDARY",
            "已存 RAW3 历史及已核证官方因子事件中均未观测到合法除权候选边界。",
        )
    if detected_sorted:
        unproven_detected = [d for d in detected_sorted if d not in candidate_event_set]
        if unproven_detected:
            return _reject(
                "UNPROVEN_EX_DIVIDEND_BOUNDARY",
                f"检测到无 RAW3 或官方因子事件支撑的断口日 {unproven_detected[0].isoformat()}，坐标断裂不等价于经证明公司行为。",
            )

    sorted_dates = sorted(stored_dates)
    segment_buckets: list[list[date]] = [[] for _ in range(len(candidate_events) + 1)]
    seg_idx = 0
    for sdate in sorted_dates:
        while seg_idx < len(candidate_events) and sdate >= candidate_events[seg_idx]:
            seg_idx += 1
        segment_buckets[seg_idx].append(sdate)

    latest_event = candidate_events[-1]
    segment_proofs: list[RebaseSegmentProof] = []
    segment_proof_indices: list[int] = []
    strict_segment_bounds: list[tuple[int, Fraction, Fraction]] = []
    rounding_segment_bounds: list[tuple[int, Fraction, Fraction]] = []
    all_segments_strict = True
    rounding_precision_unknown_detail: str | None = None
    first_non_prop_reject: tuple[str, str] | None = None
    total_prior_compared_days = 0

    for idx_seg, seg_dates in enumerate(segment_buckets):
        if not seg_dates:
            continue
        is_latest_segment = idx_seg == len(candidate_events)
        strict_k: Fraction | None = None
        seg_strict_ok = True
        seg_non_prop = False
        k_min: Fraction | None = None
        k_max: Fraction | None = None
        seg_ratio_min: Fraction | None = None
        seg_ratio_max: Fraction | None = None
        compared_days = 0
        compared_points = 0
        has_non_suspended_day = False

        for sdate in seg_dates:
            if sdate in preserved_nobar_dates:
                continue
            old_row = stored_rows_by_date[sdate]
            new_row = new_payload_by_date[sdate]

            # 1) 旧行与新行身份一致性核验（绝不跳过旧行身份缺失）
            if not _validate_row_qfq_identity(old_row, sym=sym, sdate=sdate):
                return _reject(
                    "OLD_ROW_IDENTITY_INVALID",
                    f"{sdate.isoformat()} 已存旧行 QFQ 身份字段缺失或不匹配。",
                )
            if not _validate_row_qfq_identity(new_row, sym=sym, sdate=sdate):
                return _reject(
                    "RESPONSE_IDENTITY_INVALID",
                    f"{sdate.isoformat()} 规范响应身份校验未通过。",
                )

            for key in _INVARIANT_QUALITY_AND_STATUS_KEYS:
                if _norm_status_value(old_row.get(key)) != _norm_status_value(
                    new_row.get(key)
                ):
                    return _reject(
                        "STATUS_OR_QUALITY_CHANGED",
                        f"{sdate.isoformat()} 字段 {key} 发生变化（旧={old_row.get(key)!r}，新={new_row.get(key)!r}）。",
                    )

            # 2) 量额换手精确核对（含确认停牌日，绝不跳过有消费者的停牌量额质量变化）
            for num_key in _INVARIANT_NUMERIC_ACTIVITY_KEYS:
                old_v = old_row.get(num_key)
                new_v = new_row.get(num_key)
                if old_v is None and new_v is None:
                    continue
                old_f = _exact_fraction(old_v)
                new_f = _exact_fraction(new_v)
                if old_f is None or new_f is None or old_f != new_f:
                    return _reject(
                        "VOLUME_AMOUNT_OR_TURN_CHANGED",
                        f"{sdate.isoformat()} 字段 {num_key} 发生变化（旧={old_v!r}，新={new_v!r}）。",
                    )

            # 3) 停牌与实际交易三态严格判定（未知交易状态一律不视为实际成交或停牌）
            old_state = _qfq_trade_state(old_row)
            new_state = _qfq_trade_state(new_row)
            if old_state != new_state:
                return _reject(
                    "STATUS_OR_QUALITY_CHANGED",
                    f"{sdate.isoformat()} 交易状态前后不一致（旧={old_state}，新={new_state}）。",
                )
            if old_state == "CONFIRMED_SUSPENSION":
                continue

            has_non_suspended_day = True
            if (
                old_state != "ACTUAL"
                or old_row.get("qfq_bar_status") != "TARGET_PRESENT"
                or old_row.get("qfq_price_quality") != "OBSERVED"
                or old_row.get("qfq_close_quality") != "OBSERVED"
            ):
                return _reject(
                    "INSUFFICIENT_COMPARISON_EVIDENCE",
                    f"{sdate.isoformat()} 非已确认实际交易日或价格质量不完整（state={old_state}）。",
                )

            # 4) 必选五价（OHLC + preclose）均须 OBSERVED；preclose 非 OBSERVED 绝不视为完整证明
            if (
                old_row.get("qfq_preclose_quality") != "OBSERVED"
                or new_row.get("qfq_preclose_quality") != "OBSERVED"
            ):
                return _reject(
                    "INSUFFICIENT_COMPARISON_EVIDENCE",
                    f"{sdate.isoformat()} qfq_preclose 非 OBSERVED，无法作为五价完整证明。",
                )

            def _resolve_pair_errors(
                raw_old_v: Any, raw_new_v: Any
            ) -> tuple[Fraction | None, Fraction | None]:
                if price_error_bound is not None:
                    return price_error_bound, price_error_bound
                e_o = _field_half_ulp_error_bound(
                    raw_old_v, explicit_decimal_places=price_decimal_places
                )
                e_n = _field_half_ulp_error_bound(
                    raw_new_v, explicit_decimal_places=price_decimal_places
                )
                return e_o, e_n

            # 5) 四价 OHLC 逐字段更新严格轨道与字段精度误差界轨道
            for price_key, quality_key in _OHLC_PRICE_FIELDS:
                if (
                    old_row.get(quality_key) != "OBSERVED"
                    or new_row.get(quality_key) != "OBSERVED"
                ):
                    return _reject(
                        "INSUFFICIENT_COMPARISON_EVIDENCE",
                        f"{sdate.isoformat()} 缺少 {price_key} 已观测证据。",
                    )
                raw_old_v = old_row.get(price_key)
                raw_new_v = new_row.get(price_key)
                p_old = _exact_fraction(raw_old_v)
                p_new = _exact_fraction(raw_new_v)
                if p_old is None or p_new is None or p_old <= 0 or p_new <= 0:
                    return _reject(
                        "INSUFFICIENT_PRICE_PRECISION",
                        f"{sdate.isoformat()} {price_key} 非正或精度不可解析。",
                    )
                ratio_exact = p_new / p_old
                if seg_ratio_min is None or ratio_exact < seg_ratio_min:
                    seg_ratio_min = ratio_exact
                if seg_ratio_max is None or ratio_exact > seg_ratio_max:
                    seg_ratio_max = ratio_exact
                if strict_k is None:
                    strict_k = ratio_exact
                elif ratio_exact != strict_k:
                    seg_strict_ok = False

                e_old, e_new = _resolve_pair_errors(raw_old_v, raw_new_v)
                if e_old is None or e_new is None:
                    if rounding_precision_unknown_detail is None:
                        rounding_precision_unknown_detail = (
                            f"{sdate.isoformat()} {price_key} 缺少小数位精度证据，"
                            "无法推导供应方报价误差界。"
                        )
                    if not seg_strict_ok:
                        if is_latest_segment:
                            return _reject(
                                "INSUFFICIENT_PRICE_PRECISION",
                                rounding_precision_unknown_detail,
                            )
                        seg_non_prop = True
                        if first_non_prop_reject is None:
                            first_non_prop_reject = (
                                "INSUFFICIENT_PRICE_PRECISION",
                                rounding_precision_unknown_detail,
                            )
                elif not seg_non_prop:
                    if p_old <= e_old or p_new <= e_new:
                        msg = f"{sdate.isoformat()} {price_key} 数值不大于字段误差界，无法严格证明正比例。"
                        if is_latest_segment:
                            return _reject("INSUFFICIENT_PRICE_PRECISION", msg)
                        seg_non_prop = True
                        seg_strict_ok = False
                        if first_non_prop_reject is None:
                            first_non_prop_reject = (
                                "INSUFFICIENT_PRICE_PRECISION",
                                msg,
                            )
                    else:
                        updated = _update_ratio_bounds(
                            p_old, p_new, e_old, e_new, k_min, k_max
                        )
                        if updated is None:
                            msg = f"{sdate.isoformat()} {price_key} 超出单段单一正比例因子误差界。"
                            if is_latest_segment:
                                return _reject("NON_PROPORTIONAL_RATIO_RESIDUAL", msg)
                            seg_non_prop = True
                            seg_strict_ok = False
                            if first_non_prop_reject is None:
                                first_non_prop_reject = (
                                    "NON_PROPORTIONAL_RATIO_RESIDUAL",
                                    msg,
                                )
                        else:
                            k_min, k_max = updated
                compared_points += 1

            # 6) preclose 按是否跨最新候选边界区分语义（已确认 OBSERVED）
            raw_pc_old = old_row.get("qfq_preclose")
            raw_pc_new = new_row.get("qfq_preclose")
            pc_old = _exact_fraction(raw_pc_old)
            pc_new = _exact_fraction(raw_pc_new)
            if pc_old is None or pc_new is None or pc_old <= 0 or pc_new <= 0:
                return _reject(
                    "INSUFFICIENT_PRICE_PRECISION",
                    f"{sdate.isoformat()} qfq_preclose 非正或精度不可解析。",
                )
            e_pc_old, e_pc_new = _resolve_pair_errors(raw_pc_old, raw_pc_new)
            if sdate == latest_event:
                if pc_new != pc_old:
                    seg_strict_ok = False
                if e_pc_old is None or e_pc_new is None:
                    if rounding_precision_unknown_detail is None:
                        rounding_precision_unknown_detail = (
                            f"{sdate.isoformat()} qfq_preclose 缺少小数位精度证据。"
                        )
                    if not seg_strict_ok:
                        return _reject(
                            "INSUFFICIENT_PRICE_PRECISION",
                            rounding_precision_unknown_detail,
                        )
                else:
                    if pc_old <= e_pc_old or pc_new <= e_pc_new:
                        return _reject(
                            "INSUFFICIENT_PRICE_PRECISION",
                            f"{sdate.isoformat()} qfq_preclose 数值不大于字段误差界。",
                        )
                    if abs(pc_new - pc_old) > (e_pc_old + e_pc_new):
                        return _reject(
                            "NON_PROPORTIONAL_RATIO_RESIDUAL",
                            f"最新边界日 {sdate.isoformat()} qfq_preclose 发生非舍入偏移。",
                        )
            else:
                pc_ratio = pc_new / pc_old
                if seg_ratio_min is None or pc_ratio < seg_ratio_min:
                    seg_ratio_min = pc_ratio
                if seg_ratio_max is None or pc_ratio > seg_ratio_max:
                    seg_ratio_max = pc_ratio
                if strict_k is None:
                    strict_k = pc_ratio
                elif pc_ratio != strict_k:
                    seg_strict_ok = False
                if e_pc_old is None or e_pc_new is None:
                    if rounding_precision_unknown_detail is None:
                        rounding_precision_unknown_detail = (
                            f"{sdate.isoformat()} qfq_preclose 缺少小数位精度证据。"
                        )
                    if not seg_strict_ok:
                        if is_latest_segment:
                            return _reject(
                                "INSUFFICIENT_PRICE_PRECISION",
                                rounding_precision_unknown_detail,
                            )
                        seg_non_prop = True
                        if first_non_prop_reject is None:
                            first_non_prop_reject = (
                                "INSUFFICIENT_PRICE_PRECISION",
                                rounding_precision_unknown_detail,
                            )
                elif not seg_non_prop:
                    if pc_old <= e_pc_old or pc_new <= e_pc_new:
                        msg = f"{sdate.isoformat()} qfq_preclose 数值不大于字段误差界。"
                        if is_latest_segment:
                            return _reject("INSUFFICIENT_PRICE_PRECISION", msg)
                        seg_non_prop = True
                        seg_strict_ok = False
                        if first_non_prop_reject is None:
                            first_non_prop_reject = (
                                "INSUFFICIENT_PRICE_PRECISION",
                                msg,
                            )
                    else:
                        updated = _update_ratio_bounds(
                            pc_old, pc_new, e_pc_old, e_pc_new, k_min, k_max
                        )
                        if updated is None:
                            msg = f"{sdate.isoformat()} qfq_preclose 超出单段单一正比例因子误差界。"
                            if is_latest_segment:
                                return _reject("NON_PROPORTIONAL_RATIO_RESIDUAL", msg)
                            seg_non_prop = True
                            seg_strict_ok = False
                            if first_non_prop_reject is None:
                                first_non_prop_reject = (
                                    "NON_PROPORTIONAL_RATIO_RESIDUAL",
                                    msg,
                                )
                        else:
                            k_min, k_max = updated
                compared_points += 1

            compared_days += 1
            if not is_latest_segment:
                total_prior_compared_days += 1

        if compared_days == 0:
            if is_latest_segment or has_non_suspended_day:
                return _reject(
                    "INSUFFICIENT_COMPARISON_EVIDENCE",
                    "分段缺少有效实际交易日比对证据，无法证明纯比例换基。",
                )
            continue

        if is_latest_segment and (not seg_strict_ok or strict_k != Fraction(1)):
            seg_strict_ok = False

        if seg_non_prop:
            seg_strict_ok = False
            all_segments_strict = False
        elif not seg_strict_ok:
            all_segments_strict = False
            if (
                rounding_precision_unknown_detail is not None
                or k_min is None
                or k_max is None
            ):
                msg = (
                    rounding_precision_unknown_detail
                    or "缺少真实字段小数位精度证据，无法证明舍入误差区间相容。"
                )
                if is_latest_segment:
                    return _reject("INSUFFICIENT_PRICE_PRECISION", msg)
                seg_non_prop = True
                if first_non_prop_reject is None:
                    first_non_prop_reject = ("INSUFFICIENT_PRICE_PRECISION", msg)

        if seg_non_prop:
            eff_k_min = seg_ratio_min if seg_ratio_min is not None else k_min
            eff_k_max = seg_ratio_max if seg_ratio_max is not None else k_max
        else:
            eff_k_min = strict_k if (seg_strict_ok and strict_k is not None) else k_min
            eff_k_max = strict_k if (seg_strict_ok and strict_k is not None) else k_max
        if eff_k_min is None or eff_k_max is None:
            return _reject(
                "INSUFFICIENT_COMPARISON_EVIDENCE",
                "分段未能构建有效可行比例区间。",
            )

        contains_one = eff_k_min <= Fraction(1) <= eff_k_max
        if is_latest_segment and not contains_one:
            return _reject(
                "NON_PROPORTIONAL_RATIO_RESIDUAL",
                f"最新边界 {latest_event.isoformat()} 及之后价格发生非舍入变化（k 不含 1）。",
            )

        if seg_strict_ok and strict_k is not None:
            strict_segment_bounds.append((idx_seg, strict_k, strict_k))
        if k_min is not None and k_max is not None:
            rounding_segment_bounds.append((idx_seg, k_min, k_max))
        else:
            rounding_segment_bounds.append((idx_seg, eff_k_min, eff_k_max))

        segment_proofs.append(
            RebaseSegmentProof(
                segment_start=seg_dates[0],
                segment_end=seg_dates[-1],
                k_min=eff_k_min,
                k_max=eff_k_max,
                compared_days=compared_days,
                compared_price_points=compared_points,
                contains_identity=contains_one,
                is_strict=bool(seg_strict_ok and strict_k is not None),
                strict_k=strict_k if (seg_strict_ok and strict_k is not None) else None,
            )
        )
        segment_proof_indices.append(idx_seg)

    if total_prior_compared_days == 0:
        return _reject(
            "INSUFFICIENT_COMPARISON_EVIDENCE",
            "候选边界之前无有效历史实际交易日比对证据，无法证明纯比例换基。",
        )

    active_bounds = (
        strict_segment_bounds if all_segments_strict else rounding_segment_bounds
    )
    changed_event_boundaries = _detect_segment_breakpoints_cumulative(
        active_bounds,
        candidate_events,
    )
    effective_events = tuple(sorted(changed_event_boundaries | set(detected_sorted)))
    if not effective_events:
        effective_events = (latest_event,)

    # 按逐段严格零误差证据（e=0）拆解：
    # - 严格段内 k != 1 的实际变化日进入 strict_scaled_changed_dates；
    # - 非严格段（含仅半 ULP 相容段）及未被任何已证分段覆盖的实际变化日全部进入 non_strict_changed_dates；
    # - 相邻两段若不共享同一严格 k（包含 非严格→严格、严格 k1→严格 k2、严格→最新 k=1），
    #   其间候选事件边界全部进入 strict_scale_breakpoints（跨该边界的依赖窗口绝不免算）。
    actual_changed_set = set(actual_changed)
    covered_changed: set[date] = set()
    non_strict_changed_set: set[date] = set()
    strict_scaled_changed_set: set[date] = set()
    scale_breakpoints_set: set[date] = set(detected_sorted)

    for sp in segment_proofs:
        seg_ch = {
            d for d in actual_changed_set if sp.segment_start <= d <= sp.segment_end
        }
        covered_changed.update(seg_ch)
        if sp.is_strict and sp.strict_k is not None:
            if sp.strict_k != Fraction(1):
                strict_scaled_changed_set.update(seg_ch)
        else:
            non_strict_changed_set.update(seg_ch)

    # 未被任何已证分段覆盖的实际变化日（例如纯停牌段）保守归入非严格集合
    non_strict_changed_set.update(actual_changed_set - covered_changed)

    for pair_i in range(len(segment_proofs) - 1):
        prev_sp = segment_proofs[pair_i]
        cur_sp = segment_proofs[pair_i + 1]
        prev_bucket_idx = segment_proof_indices[pair_i]
        cur_bucket_idx = segment_proof_indices[pair_i + 1]
        same_strict_k = (
            prev_sp.is_strict
            and cur_sp.is_strict
            and prev_sp.strict_k is not None
            and prev_sp.strict_k == cur_sp.strict_k
        )
        if not same_strict_k:
            for boundary_i in range(prev_bucket_idx, cur_bucket_idx):
                if boundary_i < len(candidate_events):
                    scale_breakpoints_set.add(candidate_events[boundary_i])

    if first_non_prop_reject is not None:
        rej_code, rej_detail = first_non_prop_reject
        # 绝不放宽半 ULP 误差界：整股保持 NON_PROPORTIONAL_OR_UNPROVEN；
        # 仅当最新段严格 k=1 且确实存在经逐日五价实证严格零误差（e=0）的历史分段时，
        # 如实保留分段严格证据，供下游按真实依赖窗口与跳变边界做精确零误差收敛。
        latest_seg_strict_identity = bool(
            segment_proofs
            and segment_proof_indices[-1] == len(candidate_events)
            and segment_proofs[-1].is_strict
            and segment_proofs[-1].strict_k == Fraction(1)
        )
        can_emit_strict_segments = (
            latest_seg_strict_identity
            and bool(strict_scaled_changed_set)
            and bool(scale_breakpoints_set)
        )
        return SymbolRebaseClassification(
            source_symbol=sym,
            category="NON_PROPORTIONAL_OR_UNPROVEN",
            reason_code=rej_code,
            event_sessions=(),
            earliest_event_session=None,
            extra_response_dates=(),
            missing_stored_dates=(),
            segment_proofs=tuple(segment_proofs),
            detail=rej_detail,
            actual_changed_dates=actual_changed,
            non_strict_changed_dates=(
                tuple(sorted(non_strict_changed_set))
                if can_emit_strict_segments
                else actual_changed
            ),
            strict_scale_breakpoints=(
                tuple(sorted(scale_breakpoints_set)) if can_emit_strict_segments else ()
            ),
            strict_scaled_changed_dates=(
                tuple(sorted(strict_scaled_changed_set))
                if can_emit_strict_segments
                else ()
            ),
        )

    if all_segments_strict:
        scale_breakpoints_set.update(effective_events)
        return SymbolRebaseClassification(
            source_symbol=sym,
            category="STRICT_PROPORTIONAL",
            reason_code="PROVED_STRICT_PROPORTIONAL_REBASE",
            event_sessions=effective_events,
            earliest_event_session=effective_events[0],
            extra_response_dates=(),
            missing_stored_dates=(),
            segment_proofs=tuple(segment_proofs),
            detail=(
                f"已实证严格无舍入纯比例换基（事件边界={','.join(d.isoformat() for d in effective_events)}，"
                f"历史比对日数={total_prior_compared_days}，分段数={len(segment_proofs)}）。"
            ),
            actual_changed_dates=actual_changed,
            non_strict_changed_dates=(),
            strict_scale_breakpoints=tuple(sorted(scale_breakpoints_set)),
            strict_scaled_changed_dates=tuple(sorted(strict_scaled_changed_set)),
        )

    return SymbolRebaseClassification(
        source_symbol=sym,
        category="ROUNDING_COMPATIBLE_PROPORTIONAL",
        reason_code="PROVED_ROUNDING_COMPATIBLE_REBASE_POLICY_PENDING",
        event_sessions=effective_events,
        earliest_event_session=effective_events[0],
        extra_response_dates=(),
        missing_stored_dates=(),
        segment_proofs=tuple(segment_proofs),
        detail=(
            f"在字段精度半 ULP 误差界内与纯比例换基相容（事件边界={','.join(d.isoformat() for d in effective_events)}，"
            f"历史比对日数={total_prior_compared_days}，分段数={len(segment_proofs)}，"
            f"严格分段数={sum(1 for sp in segment_proofs if sp.is_strict)}）；"
            "仅严格零误差段内同侧无跨段依赖可按分段收敛，非严格段与跨段边界保持保守重算。"
        ),
        actual_changed_dates=actual_changed,
        non_strict_changed_dates=tuple(sorted(non_strict_changed_set)),
        strict_scale_breakpoints=tuple(sorted(scale_breakpoints_set)),
        strict_scaled_changed_dates=tuple(sorted(strict_scaled_changed_set)),
    )


def classify_batch_qfq_rebase(
    *,
    validated_symbols: Sequence[str],
    stored_rows_by_sym: Mapping[str, Mapping[date, Mapping[str, Any]]],
    new_payload_by_sym: Mapping[str, Mapping[date, Mapping[str, Any]]],
    response_all_dates_by_sym: Mapping[str, Collection[date]],
    detected_events_by_sym: Mapping[str, Sequence[date]],
    official_sessions: Sequence[date] | None = None,
    official_events_by_sym: Mapping[str, Sequence[date]] | None = None,
    raw_changed_symbols: Collection[str] | None = None,
    price_error_bound: Fraction | None = None,
    price_decimal_places: int | None = None,
) -> BatchRebaseClassification:
    """对整批待写换基股票执行三态实证分类汇总。"""
    raw_changed_set = {str(s).strip().upper() for s in (raw_changed_symbols or ()) if s}
    pure_syms: list[str] = []
    rounding_syms: list[str] = []
    non_pure_syms: list[str] = []
    pure_events: dict[str, tuple[date, ...]] = {}
    rounding_events: dict[str, tuple[date, ...]] = {}
    non_pure_reasons: dict[str, str] = {}
    classifications: dict[str, SymbolRebaseClassification] = {}
    extra_dates_by_sym: dict[str, tuple[date, ...]] = {}
    actual_changed_by_sym: dict[str, tuple[date, ...]] = {}
    segment_proofs_by_sym: dict[str, tuple[RebaseSegmentProof, ...]] = {}
    non_strict_changed_by_sym: dict[str, tuple[date, ...]] = {}
    strict_breakpoints_by_sym: dict[str, tuple[date, ...]] = {}
    strict_scaled_changed_by_sym: dict[str, tuple[date, ...]] = {}

    for raw_sym in sorted({str(s).strip().upper() for s in validated_symbols if s}):
        cls_res = classify_symbol_qfq_rebase(
            source_symbol=raw_sym,
            stored_rows_by_date=stored_rows_by_sym.get(raw_sym, {}),
            new_payload_by_date=new_payload_by_sym.get(raw_sym, {}),
            response_all_dates=response_all_dates_by_sym.get(raw_sym, ()),
            detected_event_sessions=detected_events_by_sym.get(raw_sym, ()),
            official_sessions=official_sessions,
            official_event_sessions=(
                official_events_by_sym.get(raw_sym)
                if isinstance(official_events_by_sym, Mapping)
                else None
            ),
            raw_changed_for_symbol=(raw_sym in raw_changed_set),
            price_error_bound=price_error_bound,
            price_decimal_places=price_decimal_places,
        )
        classifications[raw_sym] = cls_res
        if cls_res.extra_response_dates:
            extra_dates_by_sym[raw_sym] = cls_res.extra_response_dates
        if cls_res.actual_changed_dates:
            actual_changed_by_sym[raw_sym] = cls_res.actual_changed_dates
        if cls_res.segment_proofs:
            segment_proofs_by_sym[raw_sym] = cls_res.segment_proofs
        if cls_res.non_strict_changed_dates:
            non_strict_changed_by_sym[raw_sym] = cls_res.non_strict_changed_dates
        if cls_res.strict_scale_breakpoints:
            strict_breakpoints_by_sym[raw_sym] = cls_res.strict_scale_breakpoints
        if cls_res.strict_scaled_changed_dates:
            strict_scaled_changed_by_sym[raw_sym] = cls_res.strict_scaled_changed_dates
        if cls_res.is_strict_proportional:
            pure_syms.append(raw_sym)
            pure_events[raw_sym] = cls_res.event_sessions
        elif cls_res.category == "ROUNDING_COMPATIBLE_PROPORTIONAL":
            rounding_syms.append(raw_sym)
            rounding_events[raw_sym] = cls_res.event_sessions
            non_pure_syms.append(raw_sym)
            non_pure_reasons[raw_sym] = cls_res.reason_code
        else:
            non_pure_syms.append(raw_sym)
            non_pure_reasons[raw_sym] = cls_res.reason_code

    return BatchRebaseClassification(
        pure_proportional_symbols=tuple(pure_syms),
        non_proportional_symbols=tuple(non_pure_syms),
        pure_proportional_events_by_symbol=pure_events,
        non_proportional_reasons_by_symbol=non_pure_reasons,
        classifications_by_symbol=classifications,
        extra_response_dates_by_symbol=extra_dates_by_sym,
        rounding_compatible_symbols=tuple(rounding_syms),
        rounding_compatible_events_by_symbol=rounding_events,
        actual_changed_dates_by_symbol=actual_changed_by_sym,
        segment_proofs_by_symbol=segment_proofs_by_sym,
        non_strict_changed_dates_by_symbol=non_strict_changed_by_sym,
        strict_scale_breakpoints_by_symbol=strict_breakpoints_by_sym,
        strict_scaled_changed_dates_by_symbol=strict_scaled_changed_by_sym,
    )
