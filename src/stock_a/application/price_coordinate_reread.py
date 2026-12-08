"""绝对价格消费者同坐标核验与供应方新坐标有界重读辅助（TASK_EXDIV_R2 E06/E07 & TASK_EXDIV_CLOSE C03）。

设计边界：
1. 绝不改写 PG 冻结历史出生锚、历史观察、冻结峰或冻结篮子表；
2. 绝不自研复权比例，仅从供应方（BaoStock adjustflag=2）当前已落库的连续 QFQ 行按原公式有界重读；
3. 严格质量门：单字段 *_quality 与总 qfq_price_quality 必须同时 OBSERVED 且为 ACTUAL 交易日；
4. 跨除权换基绝不凭 coordinate_id 字符串相同放行旧数值，必须按原合同公式（MA 按 actual bars 允许跳过
   已确认停牌；PHC20 按严格连续 20 官方会话 max(close)；ATR20 按 Core 合同 21 actual bars）重读或返回 UNKNOWN；
5. 提供单股 O(L) 内存前缀索引 QfqSeriesComparabilityIndex（O(1) 区间查询，无持久缓存）与单股 O(N) 滚动图表指标。
"""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import replace as _dc_replace
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Any

from stock_a.research.d0_price_facts import (
    qfq_pair_economically_comparable,
    qfq_series_comparable_without_rebase,
    qfq_series_economically_comparable,
    trade_status_state_from_pg_row,
)

_EXACT_PHC20_REFS = frozenset({"T0_PHC20"})
_EXACT_MA20_REFS = frozenset({"T0_MA20", "T0_MA20_FALLBACK", "R20_MA20"})
_EXACT_MA5_REFS = frozenset({"T0_MA5", "R5_MA5"})


def _positive_qfq_fraction(
    row: Mapping[str, Any] | None,
    field: str,
    q_field: str,
    *,
    require_actual: bool = True,
) -> Fraction | None:
    """严格质量门：字段质量与总价质量必须同时 OBSERVED，且为 TARGET_PRESENT 实际交易日。"""
    if not isinstance(row, Mapping):
        return None
    if row.get("qfq_bar_status") != "TARGET_PRESENT":
        return None
    if row.get(q_field) != "OBSERVED" or row.get("qfq_price_quality") != "OBSERVED":
        return None
    if require_actual:
        t_state, _ = trade_status_state_from_pg_row(
            row, price_coordinate="FORWARD_ADJUSTED"
        )
        if t_state != "ACTUAL":
            return None
    raw = row.get(field)
    if raw is None or isinstance(raw, (bool, float)):
        return None
    try:
        dec = raw if isinstance(raw, Decimal) else Decimal(str(raw))
        if not dec.is_finite():
            return None
        val = Fraction(dec)
    except Exception:
        return None
    return val if val > 0 else None


def _positive_raw_fraction(
    row: Mapping[str, Any] | None,
    field: str,
    q_field: str,
    *,
    check_total_quality: bool = False,
) -> Fraction | None:
    if not isinstance(row, Mapping):
        return None
    if row.get(q_field) != "OBSERVED":
        return None
    if check_total_quality and row.get("price_quality") != "OBSERVED":
        return None
    raw = row.get(field)
    if raw is None or isinstance(raw, (bool, float)):
        return None
    try:
        dec = raw if isinstance(raw, Decimal) else Decimal(str(raw))
        if not dec.is_finite():
            return None
        val = Fraction(dec)
    except Exception:
        return None
    return val if val > 0 else None


def _row_has_valid_qfq_identity(row: Mapping[str, Any]) -> bool:
    cap_id = row.get("qfq_source_capture_id")
    if type(cap_id) is not int or cap_id <= 0:
        return False
    coord = row.get("qfq_price_coordinate")
    if coord is not None and coord != "FORWARD_ADJUSTED":
        return False
    adj = row.get("qfq_adjustflag")
    if adj is not None and adj not in (2, "2"):
        return False
    return True


class QfqSeriesComparabilityIndex:
    """单股内存前缀索引：一次 O(L) 构造，支持 O(1) 区间经济可比与无换基查询（不持久缓存）。

    与 research.d0_price_facts.qfq_series_economically_comparable /
    qfq_series_comparable_without_rebase 保持 100% 语义一致（停牌可跨、未知缺口拒绝、
    相邻实际日逐对核验）。
    """

    __slots__ = (
        "_n",
        "_is_actual",
        "_actual_prefix",
        "_invalid_prefix",
        "_econ_break_prefix",
        "_rebase_break_prefix",
    )

    def __init__(
        self,
        *,
        sessions: Sequence[date],
        row_map: Mapping[date, Mapping[str, Any]],
    ) -> None:
        n = len(sessions)
        self._n = n
        is_actual = [False] * n
        actual_prefix = [0] * (n + 1)
        invalid_prefix = [0] * (n + 1)
        econ_break_prefix = [0] * (n + 1)
        rebase_break_prefix = [0] * (n + 1)

        prev_actual: Mapping[str, Any] | None = None
        for idx, day in enumerate(sessions):
            item = row_map.get(day)
            invalid_here = 0
            econ_break_here = 0
            rebase_break_here = 0
            actual_here = 0

            if not isinstance(item, Mapping):
                invalid_here = 1
                prev_actual = None
            else:
                trade_state, _ = trade_status_state_from_pg_row(
                    item, price_coordinate="FORWARD_ADJUSTED"
                )
                if trade_state == "CONFIRMED_SUSPENSION":
                    pass
                elif (
                    trade_state != "ACTUAL"
                    or item.get("qfq_bar_status") != "TARGET_PRESENT"
                    or not _row_has_valid_qfq_identity(item)
                ):
                    invalid_here = 1
                    prev_actual = None
                else:
                    is_actual[idx] = True
                    actual_here = 1
                    if prev_actual is not None:
                        if not qfq_pair_economically_comparable(prev_actual, item):
                            econ_break_here = 1
                            rebase_break_here = 1
                        else:
                            prev_rc = _positive_raw_fraction(
                                prev_actual,
                                "raw_close",
                                "raw_close_quality",
                                check_total_quality=True,
                            )
                            cur_rpc = _positive_raw_fraction(
                                item, "raw_preclose", "raw_preclose_quality"
                            )
                            if prev_rc is None or cur_rpc is None or prev_rc != cur_rpc:
                                rebase_break_here = 1
                    prev_actual = item

            actual_prefix[idx + 1] = actual_prefix[idx] + actual_here
            invalid_prefix[idx + 1] = invalid_prefix[idx] + invalid_here
            econ_break_prefix[idx + 1] = econ_break_prefix[idx] + econ_break_here
            rebase_break_prefix[idx + 1] = rebase_break_prefix[idx] + rebase_break_here

        self._is_actual = is_actual
        self._actual_prefix = actual_prefix
        self._invalid_prefix = invalid_prefix
        self._econ_break_prefix = econ_break_prefix
        self._rebase_break_prefix = rebase_break_prefix

    def is_economically_comparable(self, start_idx: int, end_idx: int) -> bool:
        """O(1) 核验闭区间 [start_idx, end_idx] 内所有实际交易日 QFQ 经济连续可比。"""
        if start_idx < 0 or end_idx < 0 or start_idx >= self._n or end_idx >= self._n:
            return False
        lo, hi = (start_idx, end_idx) if start_idx <= end_idx else (end_idx, start_idx)
        if self._invalid_prefix[hi + 1] - self._invalid_prefix[lo] > 0:
            return False
        if self._actual_prefix[hi + 1] - self._actual_prefix[lo] <= 0:
            return False
        # 区间内相邻实际日断口：只统计区间内部第二个及以后实际日产生的断口
        # 若 lo 本身不是第一个实际日，lo 处（或 lo 之后第一个实际日）的断口可能来自 lo 之前的 prev_actual，
        # 因此找到区间内首个实际日 first_act 后，仅检查 (first_act, hi] 内的断口。
        first_act = lo
        while first_act <= hi and not self._is_actual[first_act]:
            first_act += 1
        if first_act > hi:
            return False
        return (
            self._econ_break_prefix[hi + 1] - self._econ_break_prefix[first_act + 1]
        ) == 0

    def is_comparable_without_rebase(self, start_idx: int, end_idx: int) -> bool:
        """O(1) 核验闭区间 [start_idx, end_idx] 内 QFQ 连续可比且全程无除权换基。"""
        if not self.is_economically_comparable(start_idx, end_idx):
            return False
        lo, hi = (start_idx, end_idx) if start_idx <= end_idx else (end_idx, start_idx)
        first_act = lo
        while first_act <= hi and not self._is_actual[first_act]:
            first_act += 1
        if first_act > hi:
            return False
        return (
            self._rebase_break_prefix[hi + 1] - self._rebase_break_prefix[first_act + 1]
        ) == 0


def _resolve_formula_spec(
    *, anchor_kind: str | None, source_ref: str | None
) -> tuple[str, int] | None:
    """按结构化 anchor_kind 或精确白名单 source_ref 解析公式类型，禁止模糊子串匹配。

    返回 (mode, period)：
    - ("PHC20_STRICT_OFFICIAL", 20)：D0 合同 C[t-20..t-1] 严格连续 20 官方会话 max(close)
    - ("MA_ACTUAL_BARS", 20)：Core 合同包含当日向前 20 个实际交易日（允许跳过确认停牌）mean(close)
    - ("MA_ACTUAL_BARS", 5)：Core 合同包含当日向前 5 个实际交易日（允许跳过确认停牌）mean(close)
    """
    kind_s = str(anchor_kind or "").strip().upper()
    ref_s = str(source_ref or "").strip().upper()
    if ref_s in _EXACT_PHC20_REFS:
        return ("PHC20_STRICT_OFFICIAL", 20)
    if kind_s == "DYNAMIC_MA20" or ref_s in _EXACT_MA20_REFS:
        return ("MA_ACTUAL_BARS", 20)
    if kind_s == "DYNAMIC_MA5" or ref_s in _EXACT_MA5_REFS:
        return ("MA_ACTUAL_BARS", 5)
    return None


def _reread_formula_window_value(
    row_map: Mapping[date, Mapping[str, Any]],
    sessions: Sequence[date],
    created_ordinal: int,
    source_ref: str | None,
    *,
    anchor_kind: str | None = None,
) -> Fraction | None:
    """按现役合同原公式从供应方当前一致 QFQ 行重读动态 MA / PHC20 锚值或失效线。"""
    spec = _resolve_formula_spec(anchor_kind=anchor_kind, source_ref=source_ref)
    if spec is None or created_ordinal < 0 or created_ordinal >= len(sessions):
        return None
    mode, period = spec

    if mode == "PHC20_STRICT_OFFICIAL":
        # D0 合同：严格前 20 个连续官方会话（均须为 ACTUAL 且经济连续可比）的 max(qfq_close)
        if created_ordinal < period:
            return None
        win_days = sessions[created_ordinal - period : created_ordinal]
        closes: list[Fraction] = []
        prev_row: Mapping[str, Any] | None = None
        for d in win_days:
            w_row = row_map.get(d)
            if not isinstance(w_row, Mapping):
                return None
            if not _row_has_valid_qfq_identity(w_row):
                return None
            c_val = _positive_qfq_fraction(
                w_row, "qfq_close", "qfq_close_quality", require_actual=True
            )
            if c_val is None:
                return None
            if prev_row is not None and not qfq_pair_economically_comparable(
                prev_row, w_row
            ):
                return None
            closes.append(c_val)
            prev_row = w_row
        return max(closes) if len(closes) == period else None

    # Core 合同：_actual_window（包含 created_ordinal 向前收集 period 个 ACTUAL 交易日，
    # 允许跳过 CONFIRMED_SUSPENSION，遇未知缺口或经济断口立即返回 None）
    cur_row = row_map.get(sessions[created_ordinal])
    if not isinstance(cur_row, Mapping) or not _row_has_valid_qfq_identity(cur_row):
        return None
    cur_close = _positive_qfq_fraction(
        cur_row, "qfq_close", "qfq_close_quality", require_actual=True
    )
    if cur_close is None:
        return None
    closes_rev: list[Fraction] = [cur_close]
    next_actual_row: Mapping[str, Any] = cur_row
    idx = created_ordinal - 1
    while idx >= 0 and len(closes_rev) < period:
        w_row = row_map.get(sessions[idx])
        idx -= 1
        if not isinstance(w_row, Mapping):
            return None
        w_state, _ = trade_status_state_from_pg_row(
            w_row, price_coordinate="FORWARD_ADJUSTED"
        )
        if w_state == "CONFIRMED_SUSPENSION":
            continue
        if w_state != "ACTUAL" or not _row_has_valid_qfq_identity(w_row):
            return None
        if not qfq_pair_economically_comparable(w_row, next_actual_row):
            return None
        c_val = _positive_qfq_fraction(
            w_row, "qfq_close", "qfq_close_quality", require_actual=True
        )
        if c_val is None:
            return None
        closes_rev.append(c_val)
        next_actual_row = w_row
    if len(closes_rev) != period:
        return None
    return sum(closes_rev, Fraction(0)) / period


def resolve_d1_anchor_evaluation_bounds(
    *,
    anchor: Any,
    target_ordinal: int,
    sessions: Sequence[date],
    row_map: Mapping[date, Mapping[str, Any]],
    today_coord: str | None,
    prev_obs: Any | None,
    comp_index: QfqSeriesComparabilityIndex | None = None,
) -> tuple[bool, Any, Any, str]:
    """核验 D1 活跃支撑锚与今日价格是否经济同坐标，并在已证供应方换基时按原公式重读边界。

    返回 (comparable, eval_lower, eval_upper, reason_code)。
    """
    del today_coord, prev_obs
    created_ord = int(anchor.created_ordinal)
    if (
        created_ord < 0
        or target_ordinal < 0
        or created_ord >= len(sessions)
        or target_ordinal >= len(sessions)
        or target_ordinal <= created_ord
    ):
        return False, None, None, "NOT_COMPARABLE_PRICE_COORDINATE"

    created_day = sessions[created_ord]
    target_day = sessions[target_ordinal]

    # 1) 独立验证 [created_day, target_day] 在供应方行上真正经济连续可比（O(1) 前缀索引）
    if comp_index is not None:
        econ_ok = comp_index.is_economically_comparable(created_ord, target_ordinal)
    else:
        econ_ok = qfq_series_economically_comparable(
            row_map,
            created_day,
            target_day,
            official_sessions=sessions,
        )
    if not econ_ok:
        return False, None, None, "NOT_COMPARABLE_PRICE_COORDINATE"

    # 2) 未发生除权换基（含同捕获无除权及合法多捕获无除权）：直接沿用原冻结边界
    if comp_index is not None:
        without_rebase = comp_index.is_comparable_without_rebase(
            created_ord, target_ordinal
        )
    else:
        without_rebase = qfq_series_comparable_without_rebase(
            row_map,
            created_day,
            target_day,
            official_sessions=sessions,
        )
    if without_rebase:
        return True, anchor.lower, anchor.upper, "COMPARABLE"

    # 3) C03：跨除权换基绝不凭 coordinate_id 字符串相同放行旧数值；
    #    必须按结构化原公式从供应方当前一致 QFQ 行重读边界（绝不改写冻结锚点表）
    src_ref = str(getattr(anchor, "source_ref", "") or "")
    anc_kind = str(getattr(anchor, "kind", "") or "")
    rebased_single = _reread_formula_window_value(
        row_map, sessions, created_ord, src_ref, anchor_kind=anc_kind
    )
    if rebased_single is not None:
        return True, rebased_single, rebased_single, "SUPPLIER_REBASED_REREAD"

    # 4) 无法按原公式从供应方新坐标无歧义重读（例如固定区间旧锚）：诚实输出局部 UNKNOWN，绝不混比
    return False, None, None, "REBASED_ANCHOR_BOUNDS_UNAVAILABLE"


def evaluate_d1_support_anchor_observation(
    *,
    anchor: Any,
    target_ordinal: int,
    sessions: Sequence[date],
    row_map: Mapping[date, Mapping[str, Any]],
    today: Any,
    prior_obs: Any | None,
    atr_previous: Any,
    clv: Any,
    actual: Any,
    today_coord: str | None = None,
    prev_obs: Any | None = None,
    comp_index: QfqSeriesComparabilityIndex | None = None,
) -> tuple[bool, Any, Any]:
    """核验同坐标并生成 D1 支撑锚点当日观察结果，返回 (coordinate_comparable, eval_lower, observation)。"""
    from stock_a.domain import FieldValue
    from stock_a.research.structure import SupportObservation, observe_support

    comparable, eval_lower, eval_upper, coord_reason = (
        resolve_d1_anchor_evaluation_bounds(
            anchor=anchor,
            target_ordinal=target_ordinal,
            sessions=sessions,
            row_map=row_map,
            today_coord=today_coord,
            prev_obs=prev_obs,
            comp_index=comp_index,
        )
    )
    if not comparable:
        obs = SupportObservation(
            anchor.anchor_id,
            target_ordinal,
            "UNKNOWN",
            "UNKNOWN",
            "STALE",
            0,
            0,
            prior_obs.test_count if prior_obs else 0,
            0,
            False,
            coord_reason,
        )
        return False, None, obs
    obs = observe_support(
        anchor,
        today=today,
        prior=prior_obs,
        lower=FieldValue(eval_lower),
        upper=FieldValue(eval_upper),
        atr_previous=atr_previous,
        clv=clv,
        actual=actual,
        capability_state="READY",
    )
    return True, eval_lower, obs


def compute_bounded_chart_qfq_indicators_series(
    *,
    sessions: Sequence[date],
    rows_by_session: Mapping[date, Mapping[str, Any]],
    valid_bar_fn: Any,
) -> list[dict[str, Any]]:
    """C03：单股 O(N) 滚动计算同坐标 MA5/10/20/60、ATR20 与 prior_high20（严格对齐 Core 合同）。

    - 严禁逐点复制 sessions[:idx_s+1] 重扫；
    - 严禁在缺 preclose 时将 TR 伪退化为 high - low；ATR20 严格要求连续 21 个经济可比实际交易日
      （20 对相邻 actual bars，使用前一 actual bar 的 qfq_close 与当日 qfq_high/qfq_low 计算 TR）；
    - 允许跳过 CONFIRMED_SUSPENSION；遇到未知缺口或经济断口立即清空滚动窗口；
    - 同时产出 window_matches_endpoint_capture 标志，防止历史输入换基但 endpoint capture_id 未变时误用旧 Profile。
    """
    n = len(sessions)
    results: list[dict[str, Any]] = []
    # 滚动窗口只保存连续经济可比的实际交易日（最多保留 60 根用于 MA60，同时记录前一根的 close 供 ATR20）
    closes_win: deque[Fraction] = deque(maxlen=60)
    highs_win: deque[Fraction | None] = deque(maxlen=21)
    trs_win: deque[Fraction | None] = deque(maxlen=20)
    caps_win: deque[int | None] = deque(maxlen=60)
    prev_actual_row: Mapping[str, Any] | None = None
    prev_actual_close: Fraction | None = None
    prev_actual_ohlc_ok: bool = False

    def _reset_window() -> None:
        nonlocal prev_actual_row, prev_actual_close, prev_actual_ohlc_ok
        closes_win.clear()
        highs_win.clear()
        trs_win.clear()
        caps_win.clear()
        prev_actual_row = None
        prev_actual_close = None
        prev_actual_ohlc_ok = False

    for idx in range(n):
        sess_d = sessions[idx]
        b_row = rows_by_session.get(sess_d)
        if not valid_bar_fn(b_row):
            t_state, _ = trade_status_state_from_pg_row(
                b_row, price_coordinate="FORWARD_ADJUSTED"
            )
            if t_state != "CONFIRMED_SUSPENSION":
                _reset_window()
            results.append(
                {
                    "indicators": {
                        "ma5": None,
                        "ma10": None,
                        "ma20": None,
                        "ma60": None,
                        "atr20": None,
                        "prior_high20": None,
                    },
                    "window_matches_endpoint_capture": False,
                }
            )
            continue

        assert isinstance(b_row, Mapping)
        c_val = _positive_qfq_fraction(
            b_row, "qfq_close", "qfq_close_quality", require_actual=True
        )
        if c_val is None:
            _reset_window()
            results.append(
                {
                    "indicators": {
                        "ma5": None,
                        "ma10": None,
                        "ma20": None,
                        "ma60": None,
                        "atr20": None,
                        "prior_high20": None,
                    },
                    "window_matches_endpoint_capture": False,
                }
            )
            continue

        # 跨经济断口立即重置滚动窗口（允许合法多捕获连续）
        if prev_actual_row is not None and not qfq_pair_economically_comparable(
            prev_actual_row, b_row
        ):
            _reset_window()

        h_val = _positive_qfq_fraction(
            b_row, "qfq_high", "qfq_high_quality", require_actual=True
        )
        l_val = _positive_qfq_fraction(
            b_row, "qfq_low", "qfq_low_quality", require_actual=True
        )
        o_val = _positive_qfq_fraction(
            b_row, "qfq_open", "qfq_open_quality", require_actual=True
        )
        cur_ohlc_ok = (
            o_val is not None
            and h_val is not None
            and l_val is not None
            and h_val >= l_val
        )

        # Core 合同 ATR20：严格使用前一个实际交易日收盘价 prev_actual_close，缺前态或 OHLC 不完整标 None
        if prev_actual_row is not None:
            if (
                cur_ohlc_ok
                and prev_actual_ohlc_ok
                and prev_actual_close is not None
                and h_val is not None
                and l_val is not None
            ):
                tr_val: Fraction | None = max(
                    h_val - l_val,
                    abs(h_val - prev_actual_close),
                    abs(l_val - prev_actual_close),
                )
            else:
                tr_val = None
            trs_win.append(tr_val)

        closes_win.append(c_val)
        highs_win.append(h_val)
        cap_v = b_row.get("qfq_source_capture_id")
        cur_cap = int(cap_v) if type(cap_v) is int and cap_v > 0 else None
        caps_win.append(cur_cap)

        prev_actual_row = b_row
        prev_actual_close = c_val
        prev_actual_ohlc_ok = cur_ohlc_ok

        cnt = len(closes_win)
        closes_list = list(closes_win)
        ma5 = float(sum(closes_list[-5:], Fraction(0)) / 5) if cnt >= 5 else None
        ma10 = float(sum(closes_list[-10:], Fraction(0)) / 10) if cnt >= 10 else None
        ma20 = float(sum(closes_list[-20:], Fraction(0)) / 20) if cnt >= 20 else None
        ma60 = float(sum(closes_list, Fraction(0)) / 60) if cnt >= 60 else None

        # prior_high20：严格前 20 个实际交易日（不含当日）max(qfq_high)
        prior_high20: float | None = None
        if len(highs_win) >= 21:
            prior_20_highs = list(highs_win)[:-1]
            if len(prior_20_highs) == 20 and all(v is not None for v in prior_20_highs):
                prior_high20 = float(max(v for v in prior_20_highs if v is not None))

        # atr20：严格 20 个连续有效 TR 均值（对应 21 个连续经济可比实际日）
        atr20: float | None = None
        if len(trs_win) == 20 and all(v is not None for v in trs_win):
            atr20 = float(sum((v for v in trs_win if v is not None), Fraction(0)) / 20)

        window_same_cap = cur_cap is not None and all(c == cur_cap for c in caps_win)
        results.append(
            {
                "indicators": {
                    "ma5": ma5,
                    "ma10": ma10,
                    "ma20": ma20,
                    "ma60": ma60,
                    "atr20": atr20,
                    "prior_high20": prior_high20,
                },
                "window_matches_endpoint_capture": window_same_cap,
            }
        )

    return results


def select_chart_qfq_profile_point(
    *,
    prof_row: Sequence[Any] | None,
    pt_cap: int | None,
    series_item: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """C03：核验窗口坐标无换基混轴后再决定复用已存 Profile 或输出单股滚动重算指标。"""
    prof_matched = (
        prof_row is not None
        and pt_cap is not None
        and prof_row[1] is not None
        and int(prof_row[1]) == int(pt_cap)
        and bool(series_item and series_item.get("window_matches_endpoint_capture"))
    )
    if prof_matched:
        assert prof_row is not None
        _pd, _pcap, ma5, ma10, ma20, ma60, atr20, ph20 = prof_row
        return {
            "ma5": float(ma5) if ma5 is not None else None,
            "ma10": float(ma10) if ma10 is not None else None,
            "ma20": float(ma20) if ma20 is not None else None,
            "ma60": float(ma60) if ma60 is not None else None,
            "atr20": float(atr20) if atr20 is not None else None,
            "prior_high20": float(ph20) if ph20 is not None else None,
        }
    if series_item is not None:
        return dict(series_item["indicators"])
    return {}


def compute_bounded_chart_qfq_indicators(
    *,
    sessions: Sequence[date],
    idx_s: int,
    rows_by_session: Mapping[date, Mapping[str, Any]],
    valid_bar_fn: Any,
) -> dict[str, float | None]:
    """单点兼容入口（按索引向前有界回溯，不复制完整前缀切片，严格对齐 Core 合同）。"""
    if idx_s < 0 or idx_s >= len(sessions):
        return {
            "ma5": None,
            "ma10": None,
            "ma20": None,
            "ma60": None,
            "atr20": None,
            "prior_high20": None,
        }
    # 向前仅找最多 60 个实际交易日所需起点（跳过确认停牌），不复制完整前缀
    actual_found = 0
    start_idx = idx_s
    for i in range(idx_s, -1, -1):
        start_idx = i
        row = rows_by_session.get(sessions[i])
        if valid_bar_fn(row):
            actual_found += 1
            if actual_found >= 60:
                break
        else:
            t_state, _ = trade_status_state_from_pg_row(
                row, price_coordinate="FORWARD_ADJUSTED"
            )
            if t_state != "CONFIRMED_SUSPENSION":
                break
    sub_series = compute_bounded_chart_qfq_indicators_series(
        sessions=sessions[start_idx : idx_s + 1],
        rows_by_session=rows_by_session,
        valid_bar_fn=valid_bar_fn,
    )
    return sub_series[-1]["indicators"]


def reread_supplier_rebased_failure_line(
    *,
    birth_day: date | None,
    source_ref: str | None,
    target_session: date,
    sessions: Sequence[date],
    session_to_ordinal: Mapping[date, int],
    sym_raw_history: Mapping[date, Mapping[str, Any]],
    rebased_qfq_capture_ids: Sequence[int] | set[int] | frozenset[int],
    coord_proof_sessions: Sequence[date],
) -> Fraction | None:
    """在确认发生合法供应方除权换基时，按现役合同原公式重读供应方同新坐标失效线数值。"""
    if type(birth_day) is not date or not sym_raw_history:
        return None
    b_row = sym_raw_history.get(birth_day)
    if not isinstance(b_row, Mapping):
        return None
    b_cap = b_row.get("qfq_source_capture_id")
    if type(b_cap) is not int or b_cap not in rebased_qfq_capture_ids:
        return None
    b_idx = session_to_ordinal.get(birth_day)
    if b_idx is None:
        return None
    if not qfq_series_economically_comparable(
        sym_raw_history,
        birth_day,
        target_session,
        official_sessions=coord_proof_sessions,
    ):
        return None
    return _reread_formula_window_value(
        sym_raw_history,
        sessions,
        b_idx,
        source_ref,
    )


def reread_supplier_rebased_peak_event(
    *,
    peak: Any,
    peak_day: date | None,
    target_session: date,
    coord_id: str,
    sym_raw_history: Mapping[date, Mapping[str, Any]],
    rebased_qfq_capture_ids: Sequence[int] | set[int] | frozenset[int],
    coord_proof_sessions: Sequence[date],
) -> Any:
    """在确认供应方合法除权换基时，仅在内存中重读冻结峰当日的新坐标 high/close（绝不改写 PG 冻结表）。"""
    if type(peak_day) is not date or not sym_raw_history:
        return peak
    pk_row = sym_raw_history.get(peak_day)
    if not isinstance(pk_row, Mapping):
        return peak
    pk_cap = pk_row.get("qfq_source_capture_id")
    if type(pk_cap) is not int or pk_cap not in rebased_qfq_capture_ids:
        return peak
    if not qfq_series_economically_comparable(
        sym_raw_history,
        peak_day,
        target_session,
        official_sessions=coord_proof_sessions,
    ):
        return peak
    new_high = _positive_qfq_fraction(
        pk_row, "qfq_high", "qfq_high_quality", require_actual=True
    )
    new_close = _positive_qfq_fraction(
        pk_row, "qfq_close", "qfq_close_quality", require_actual=True
    )
    if new_high is None or new_close is None:
        return peak
    return _dc_replace(
        peak,
        peak_high=new_high,
        peak_close=new_close,
        coordinate_id=coord_id,
    )
