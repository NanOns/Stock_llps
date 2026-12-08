"""除权换基前复权纯比例等价实证分类器（纯内存核，零 IO / 零 PG / 不落库）。

设计原则（TASK_EXDIV_R2 E01/E02）：
1. 仅作本次换基调用的临时范围判别证据，绝不自研复权生产行情、不落库比例表、不建版本层；
2. 全部采用精确 Decimal / Fraction 运算，按供应方字段误差界 (e_new + k * e_old) 构造每个正价
   约束的可行正比例因子闭区间 [k_min, k_max]，一次线性遍历求交集；
3. 覆盖 OHLC + preclose、日期键集（含过滤前完整响应键集）、交易/停牌状态、ST、质量与量额换手；
4. 支持每股独立除权边界及同股多事件分段，跨事件边界日 preclose 按原字段衔接语义处理；
5. 无法证明纯比例等价、缺旧证据、存在新增未存 Bar、状态/质量/量额变化、非真实 RAW 除权断口
   或区间交集为空时，一律诚实归入 NON_PROPORTIONAL_OR_UNPROVEN 并附明确原因码。
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Any

from stock_a.research.d0_price_facts import (
    BAOSTOCK_QFQ_ROUNDING_TOLERANCE,
    trade_status_state_from_pg_row,
)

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


@dataclass(frozen=True)
class SymbolRebaseClassification:
    """单只股票本次换基的实证分类结果（临时内存结构，不落库）。"""

    source_symbol: str
    category: str  # "PURE_PROPORTIONAL" | "NON_PROPORTIONAL_OR_UNPROVEN"
    reason_code: str
    event_sessions: tuple[date, ...]
    earliest_event_session: date | None
    extra_response_dates: tuple[date, ...]
    missing_stored_dates: tuple[date, ...]
    segment_proofs: tuple[RebaseSegmentProof, ...]
    detail: str

    @property
    def is_pure_proportional(self) -> bool:
        return self.category == "PURE_PROPORTIONAL"


@dataclass(frozen=True)
class BatchRebaseClassification:
    """整批换基股票的实证分类汇总（临时内存结构，不落库）。"""

    pure_proportional_symbols: tuple[str, ...]
    non_proportional_symbols: tuple[str, ...]
    pure_proportional_events_by_symbol: dict[str, tuple[date, ...]]
    non_proportional_reasons_by_symbol: dict[str, str]
    classifications_by_symbol: dict[str, SymbolRebaseClassification]
    extra_response_dates_by_symbol: dict[str, tuple[date, ...]]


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


def _norm_status_value(val: Any) -> str | None:
    if val is None:
        return None
    text = str(val).strip()
    return text if text != "" else None


def _is_confirmed_suspension(row: Mapping[str, Any]) -> bool:
    state, _ = trade_status_state_from_pg_row(row, price_coordinate="FORWARD_ADJUSTED")
    return state == "CONFIRMED_SUSPENSION"


def _is_actual_raw_bar(row: Mapping[str, Any]) -> bool:
    if row.get("bar_status") != "TARGET_PRESENT":
        return False
    if row.get("raw_close_quality") != "OBSERVED":
        return False
    rc = _exact_fraction(row.get("raw_close"))
    if rc is None or rc <= 0:
        return False
    raw_ts_q = row.get("raw_tradestatus_quality")
    raw_ts_v = _norm_status_value(row.get("raw_tradestatus_value"))
    if raw_ts_q == "OBSERVED" and raw_ts_v == "0":
        return False
    qfq_ts_q = row.get("qfq_tradestatus_quality")
    qfq_ts_v = _norm_status_value(row.get("qfq_tradestatus_value"))
    if qfq_ts_q == "OBSERVED" and qfq_ts_v == "0":
        return False
    return True


def extract_raw_ex_dividend_event_sessions(
    stored_rows_by_date: Mapping[date, Mapping[str, Any]],
) -> tuple[date, ...]:
    """从已存双坐标历史行线性提取全部真实 RAW3 除权事件日（相邻实际交易日 prev_raw_close != cur_raw_preclose）。"""
    events: list[date] = []
    prev_raw_close: Fraction | None = None
    for sdate in sorted(stored_rows_by_date):
        row = stored_rows_by_date[sdate]
        if not _is_actual_raw_bar(row):
            continue
        cur_raw_close = _exact_fraction(row.get("raw_close"))
        if cur_raw_close is None or cur_raw_close <= 0:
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


def classify_symbol_qfq_rebase(
    *,
    source_symbol: str,
    stored_rows_by_date: Mapping[date, Mapping[str, Any]],
    new_payload_by_date: Mapping[date, Mapping[str, Any]],
    response_all_dates: Collection[date],
    detected_event_sessions: Sequence[date],
    official_sessions: Sequence[date] | None = None,
    raw_changed_for_symbol: bool = False,
    price_error_bound: Fraction = BAOSTOCK_QFQ_ROUNDING_TOLERANCE,
) -> SymbolRebaseClassification:
    """对单只换基股票执行纯比例等价实证分类（O(D) 线性扫描）。"""
    sym = str(source_symbol).strip().upper()
    stored_dates = set(stored_rows_by_date.keys())
    resp_dates = {d for d in response_all_dates if type(d) is date}
    extra_dates = tuple(sorted(resp_dates - stored_dates))
    missing_dates = tuple(sorted(stored_dates - resp_dates))
    detected_sorted = tuple(
        sorted({d for d in detected_event_sessions if type(d) is date})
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

    if set(new_payload_by_date.keys()) != stored_dates:
        return _reject(
            "DATE_SET_CHANGED",
            "待写入新 QFQ 日期键集与 PG 已存历史日期键集不一致。",
        )

    # 校验官方会话区间合法性（若提供 official_sessions，历史范围内所有已存日必须位于官方会话内）
    if official_sessions is not None:
        official_set = {d for d in official_sessions if type(d) is date}
        non_official = sorted(d for d in stored_dates if d not in official_set)
        if non_official:
            return _reject(
                "NON_OFFICIAL_SESSION_DATES",
                f"历史键集包含非官方交易日（如 {non_official[0].isoformat()}）。",
            )

    # 提取全部真实 RAW 除权事件日，核验检测断口确有真实除权边界支撑
    raw_events = extract_raw_ex_dividend_event_sessions(stored_rows_by_date)
    raw_event_set = set(raw_events)
    if not raw_events:
        return _reject(
            "UNPROVEN_EX_DIVIDEND_BOUNDARY",
            "已存 RAW3 历史中未观测到 prev_raw_close != cur_raw_preclose 真实除权边界。",
        )
    if detected_sorted:
        unproven_detected = [d for d in detected_sorted if d not in raw_event_set]
        if unproven_detected:
            return _reject(
                "UNPROVEN_EX_DIVIDEND_BOUNDARY",
                f"检测到非真实 RAW 除权断口日 {unproven_detected[0].isoformat()}，坐标断裂不等价于真实除权。",
            )

    if price_error_bound <= 0:
        return _reject(
            "INSUFFICIENT_PRICE_PRECISION",
            "供应方价格误差界未正定，无法构建可行比例区间。",
        )

    # 按真实 RAW 除权边界将全部历史划分为连续段 S_0, S_1, ..., S_m
    sorted_dates = sorted(stored_dates)
    segment_buckets: list[list[date]] = [[] for _ in range(len(raw_events) + 1)]
    seg_idx = 0
    for sdate in sorted_dates:
        while seg_idx < len(raw_events) and sdate >= raw_events[seg_idx]:
            seg_idx += 1
        segment_buckets[seg_idx].append(sdate)

    latest_event = raw_events[-1]
    segment_proofs: list[RebaseSegmentProof] = []
    segment_bounds_by_idx: list[tuple[int, Fraction, Fraction]] = []
    changed_event_boundaries: set[date] = set()
    total_prior_compared_days = 0

    for idx_seg, seg_dates in enumerate(segment_buckets):
        if not seg_dates:
            continue
        is_latest_segment = idx_seg == len(raw_events)
        k_min: Fraction | None = None
        k_max: Fraction | None = None
        compared_days = 0
        compared_points = 0

        for sdate in seg_dates:
            old_row = stored_rows_by_date[sdate]
            new_row = new_payload_by_date[sdate]

            # 1) 身份与质量/状态一致性核验
            if (
                new_row.get("qfq_adjustflag") not in (2, "2")
                or new_row.get("qfq_response_session_date") != sdate
                or str(new_row.get("qfq_response_source_code") or "").strip().upper()
                != sym
            ):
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

            # 2) 停牌日独立放行（不参与正价比例约束，避免除零）
            old_susp = _is_confirmed_suspension(old_row)
            new_susp = _is_confirmed_suspension(new_row)
            if old_susp or new_susp:
                if old_susp != new_susp:
                    return _reject(
                        "STATUS_OR_QUALITY_CHANGED",
                        f"{sdate.isoformat()} 停牌状态前后不一致。",
                    )
                continue

            # 3) 实际交易日校验：非 TARGET_PRESENT 或价格质量非 OBSERVED 一律不盲判纯比例
            if (
                old_row.get("qfq_bar_status") != "TARGET_PRESENT"
                or old_row.get("qfq_price_quality") != "OBSERVED"
                or old_row.get("qfq_close_quality") != "OBSERVED"
            ):
                return _reject(
                    "INSUFFICIENT_COMPARISON_EVIDENCE",
                    f"{sdate.isoformat()} 非完整可比实际交易日。",
                )

            # 4) 量额换手精确核对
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

            # 5) 四价 OHLC 逐字段更新段内可行比例区间交集
            for price_key, quality_key in _OHLC_PRICE_FIELDS:
                if old_row.get(quality_key) != "OBSERVED":
                    return _reject(
                        "INSUFFICIENT_COMPARISON_EVIDENCE",
                        f"{sdate.isoformat()} 缺少 {price_key} 已观测旧证据。",
                    )
                p_old = _exact_fraction(old_row.get(price_key))
                p_new = _exact_fraction(new_row.get(price_key))
                if p_old is None or p_new is None or p_old <= 0 or p_new <= 0:
                    return _reject(
                        "INSUFFICIENT_PRICE_PRECISION",
                        f"{sdate.isoformat()} {price_key} 非正或精度不可解析。",
                    )
                if p_old <= price_error_bound or p_new <= price_error_bound:
                    return _reject(
                        "INSUFFICIENT_PRICE_PRECISION",
                        f"{sdate.isoformat()} {price_key} 数值不大于误差界，无法严格证明正比例。",
                    )
                updated = _update_ratio_bounds(
                    p_old, p_new, price_error_bound, price_error_bound, k_min, k_max
                )
                if updated is None:
                    return _reject(
                        "NON_PROPORTIONAL_RATIO_RESIDUAL",
                        f"{sdate.isoformat()} {price_key} 超出单段单一正比例因子误差界。",
                    )
                k_min, k_max = updated
                compared_points += 1

            # 6) preclose 按是否跨除权事件边界区分语义
            if old_row.get("qfq_preclose_quality") == "OBSERVED":
                pc_old = _exact_fraction(old_row.get("qfq_preclose"))
                pc_new = _exact_fraction(new_row.get("qfq_preclose"))
                if pc_old is None or pc_new is None or pc_old <= 0 or pc_new <= 0:
                    return _reject(
                        "INSUFFICIENT_PRICE_PRECISION",
                        f"{sdate.isoformat()} qfq_preclose 非正或精度不可解析。",
                    )
                if pc_old <= price_error_bound or pc_new <= price_error_bound:
                    return _reject(
                        "INSUFFICIENT_PRICE_PRECISION",
                        f"{sdate.isoformat()} qfq_preclose 数值不大于误差界。",
                    )
                if sdate == latest_event:
                    # 最新除权日当天 preclose 已位于最新基准下，应与旧值同基准（k=1 容差 2*e）
                    if abs(pc_new - pc_old) > price_error_bound * 2:
                        return _reject(
                            "NON_PROPORTIONAL_RATIO_RESIDUAL",
                            f"最新除权边界日 {sdate.isoformat()} qfq_preclose 发生非舍入偏移。",
                        )
                else:
                    # 非最新边界日（含段内普通日及更早除权事件日）纳入当前段比例交集
                    updated = _update_ratio_bounds(
                        pc_old,
                        pc_new,
                        price_error_bound,
                        price_error_bound,
                        k_min,
                        k_max,
                    )
                    if updated is None:
                        return _reject(
                            "NON_PROPORTIONAL_RATIO_RESIDUAL",
                            f"{sdate.isoformat()} qfq_preclose 超出单段单一正比例因子误差界。",
                        )
                    k_min, k_max = updated
                    compared_points += 1

            compared_days += 1
            if not is_latest_segment:
                total_prior_compared_days += 1

        if compared_days == 0 or k_min is None or k_max is None:
            if is_latest_segment:
                return _reject(
                    "INSUFFICIENT_COMPARISON_EVIDENCE",
                    "最新除权边界及之后缺少有效实际交易日比对证据。",
                )
            continue

        contains_one = k_min <= Fraction(1) <= k_max
        if is_latest_segment and not contains_one:
            return _reject(
                "NON_PROPORTIONAL_RATIO_RESIDUAL",
                f"最新除权边界 {latest_event.isoformat()} 及之后价格发生非舍入变化（k 不含 1）。",
            )
        segment_bounds_by_idx.append((idx_seg, k_min, k_max))

        segment_proofs.append(
            RebaseSegmentProof(
                segment_start=seg_dates[0],
                segment_end=seg_dates[-1],
                k_min=k_min,
                k_max=k_max,
                compared_days=compared_days,
                compared_price_points=compared_points,
                contains_identity=contains_one,
            )
        )

    # 仅当相邻有效分段的可行比例因子区间无交集时，才认定两段之间的事件边界发生了本次新换基跳变
    # （避免把早先早已换过基的历史除权日误判为本次新失效边界）
    for pos in range(len(segment_bounds_by_idx) - 1):
        left_idx, left_lo, left_hi = segment_bounds_by_idx[pos]
        right_idx, right_lo, right_hi = segment_bounds_by_idx[pos + 1]
        if max(left_lo, right_lo) > min(left_hi, right_hi):
            for boundary_i in range(left_idx, right_idx):
                if boundary_i < len(raw_events):
                    changed_event_boundaries.add(raw_events[boundary_i])

    if total_prior_compared_days == 0:
        return _reject(
            "INSUFFICIENT_COMPARISON_EVIDENCE",
            "除权边界之前无有效历史实际交易日比对证据，无法证明纯比例换基。",
        )

    effective_events = tuple(sorted(changed_event_boundaries | set(detected_sorted)))
    if not effective_events:
        effective_events = (latest_event,)

    return SymbolRebaseClassification(
        source_symbol=sym,
        category="PURE_PROPORTIONAL",
        reason_code="PROVED_PURE_PROPORTIONAL_REBASE",
        event_sessions=effective_events,
        earliest_event_session=effective_events[0],
        extra_response_dates=(),
        missing_stored_dates=(),
        segment_proofs=tuple(segment_proofs),
        detail=(
            f"已实证纯比例换基（事件边界={','.join(d.isoformat() for d in effective_events)}，"
            f"历史比对日数={total_prior_compared_days}，分段数={len(segment_proofs)}）。"
        ),
    )


def classify_batch_qfq_rebase(
    *,
    validated_symbols: Sequence[str],
    stored_rows_by_sym: Mapping[str, Mapping[date, Mapping[str, Any]]],
    new_payload_by_sym: Mapping[str, Mapping[date, Mapping[str, Any]]],
    response_all_dates_by_sym: Mapping[str, Collection[date]],
    detected_events_by_sym: Mapping[str, Sequence[date]],
    official_sessions: Sequence[date] | None = None,
    raw_changed_symbols: Collection[str] | None = None,
    price_error_bound: Fraction = BAOSTOCK_QFQ_ROUNDING_TOLERANCE,
) -> BatchRebaseClassification:
    """对整批待写换基股票执行纯比例等价实证分类汇总。"""
    raw_changed_set = {str(s).strip().upper() for s in (raw_changed_symbols or ()) if s}
    pure_syms: list[str] = []
    non_pure_syms: list[str] = []
    pure_events: dict[str, tuple[date, ...]] = {}
    non_pure_reasons: dict[str, str] = {}
    classifications: dict[str, SymbolRebaseClassification] = {}
    extra_dates_by_sym: dict[str, tuple[date, ...]] = {}

    for raw_sym in sorted({str(s).strip().upper() for s in validated_symbols if s}):
        cls_res = classify_symbol_qfq_rebase(
            source_symbol=raw_sym,
            stored_rows_by_date=stored_rows_by_sym.get(raw_sym, {}),
            new_payload_by_date=new_payload_by_sym.get(raw_sym, {}),
            response_all_dates=response_all_dates_by_sym.get(raw_sym, ()),
            detected_event_sessions=detected_events_by_sym.get(raw_sym, ()),
            official_sessions=official_sessions,
            raw_changed_for_symbol=(raw_sym in raw_changed_set),
            price_error_bound=price_error_bound,
        )
        classifications[raw_sym] = cls_res
        if cls_res.extra_response_dates:
            extra_dates_by_sym[raw_sym] = cls_res.extra_response_dates
        if cls_res.is_pure_proportional:
            pure_syms.append(raw_sym)
            pure_events[raw_sym] = cls_res.event_sessions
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
    )
