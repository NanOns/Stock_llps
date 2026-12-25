"""Pro V2 Core Profile 冻结门控（extension / compression / ma_structure / BaseSeed / PREWATCH / WARM）与板块 Radar 变化事件生成。

严格对齐现役旧核（fields-profile.json / ALG-17 / ALG-19 / ALG-20 / ALG-30 / ALG-32）：
- 全部数值比较使用精确 Fraction 与分支 Kleene 三态逻辑；
- 零导入期磁盘 I/O，全部阈值统一引用 thresholds.py 单一真相。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from fractions import Fraction
from typing import Any

from stock_a.pro_v2.compute.d0_engine import to_fraction, tri_and, tri_or
from stock_a.pro_v2.compute.thresholds import (
    D0_LIQ20_THRESHOLD_CNY,
    PROFILE_ACTIVE_EMERGENCE_MIN_RPS5_D3,
    PROFILE_COMP_ATR_VOL_MAX,
    PROFILE_COMP_EXPANDING_EXTREME_RATIO,
    PROFILE_COMP_EXPANDING_RATIO,
    PROFILE_COMP_RANGE_MAX,
    PROFILE_COMP_STRONG_AMR20_MAX,
    PROFILE_COMP_STRONG_ATR_VOL_MAX,
    PROFILE_COMP_STRONG_RANGE_MAX,
    PROFILE_EXT_EXTREME_BIAS20_ATR,
    PROFILE_EXT_HIGH_BIAS20_ATR,
    PROFILE_EXT_MEDIUM_BIAS20_ATR,
    PROFILE_EXT_STALL_AMR20_MIN,
    PROFILE_EXT_STALL_ATR_MULT,
    PROFILE_SEED_MAX_BIAS20_ATR,
    PROFILE_SEED_S1_MIN_RPS5_D3,
    PROFILE_SEED_S2_MIN_RPS5_D3,
)

_SECTOR_TIER_ORDER: dict[str, int] = {
    "NONE": 0,
    "PREWATCH": 1,
    "WARM": 2,
    "CONFIRMED": 3,
}


def _tri_ge(val: Fraction | None, thr: Fraction) -> str:
    if val is None:
        return "UNKNOWN"
    return "TRUE" if val >= thr else "FALSE"


def _tri_gt(val: Fraction | None, thr: Fraction) -> str:
    if val is None:
        return "UNKNOWN"
    return "TRUE" if val > thr else "FALSE"


def _tri_le(val: Fraction | None, thr: Fraction) -> str:
    if val is None:
        return "UNKNOWN"
    return "TRUE" if val <= thr else "FALSE"


def _tri_lt(val: Fraction | None, thr: Fraction) -> str:
    if val is None:
        return "UNKNOWN"
    return "TRUE" if val < thr else "FALSE"


def classify_profile_extension(
    *,
    bias20_atr: Any,
    ret5: Any = None,
    atr20: Any = None,
    hfq_close: Any = None,
    amount_ratio20: Any = None,
    ret1: Any = None,
) -> str:
    """严格按 PROFILE_EXTENSION_R1（分支 Kleene 三态）计算四档 extension。

    规则（config/contracts/price-profile/fields-profile.json）：
    1. bias20_atr >= 4 -> EXTREME
    2. bias20_atr >= 3 OR (ret5 >= 3 * atr20 / close AND amount_ratio20 >= 2 AND ret1 <= 0) -> HIGH
    3. bias20_atr >= 2 -> MEDIUM
    4. 其余 -> LOW
    高优先分支为 UNKNOWN 时严禁跳向低档，返回 UNKNOWN。
    """
    bias = to_fraction(bias20_atr)
    if bias is None:
        return "UNKNOWN"
    if bias >= PROFILE_EXT_EXTREME_BIAS20_ATR:
        return "EXTREME"
    if bias >= PROFILE_EXT_HIGH_BIAS20_ATR:
        return "HIGH"

    # 分支 2 放量滞涨子支：(ret5 >= 3 * atr20 / close) AND (amount_ratio20 >= 2) AND (ret1 <= 0)
    r5 = to_fraction(ret5)
    a20 = to_fraction(atr20, positive=True)
    c_val = to_fraction(hfq_close, positive=True)
    amr20 = to_fraction(amount_ratio20, nonnegative=True)
    r1 = to_fraction(ret1)

    if r5 is not None and a20 is not None and c_val is not None:
        p_ret5 = "TRUE" if r5 >= (PROFILE_EXT_STALL_ATR_MULT * a20) / c_val else "FALSE"
    else:
        p_ret5 = "UNKNOWN"
    p_amr = _tri_ge(amr20, PROFILE_EXT_STALL_AMR20_MIN)
    p_ret1 = _tri_le(r1, Fraction(0))
    stall_state = tri_and((p_ret5, p_amr, p_ret1))
    if stall_state == "TRUE":
        return "HIGH"
    if stall_state == "UNKNOWN":
        return "UNKNOWN"

    if bias >= PROFILE_EXT_MEDIUM_BIAS20_ATR:
        return "MEDIUM"
    return "LOW"


def classify_profile_compression(
    *,
    range_ratio: Any,
    atr_ratio: Any,
    vol_ratio: Any,
    amount_ratio20: Any,
    liquidity_mean20: Any,
) -> str:
    """严格按 PROFILE_COMPRESSION_R1（分支 Kleene 三态）计算压缩状态。"""
    rr = to_fraction(range_ratio, nonnegative=True)
    ar = to_fraction(atr_ratio, nonnegative=True)
    vr = to_fraction(vol_ratio, nonnegative=True)
    amr20 = to_fraction(amount_ratio20, nonnegative=True)
    liq20 = to_fraction(liquidity_mean20, nonnegative=True)

    b1 = tri_or(
        (
            _tri_ge(ar, PROFILE_COMP_EXPANDING_EXTREME_RATIO),
            _tri_ge(vr, PROFILE_COMP_EXPANDING_EXTREME_RATIO),
        )
    )
    if b1 == "TRUE":
        return "EXPANDING_EXTREME"
    if b1 == "UNKNOWN":
        return "UNKNOWN"

    b2 = tri_or(
        (
            _tri_ge(ar, PROFILE_COMP_EXPANDING_RATIO),
            _tri_ge(vr, PROFILE_COMP_EXPANDING_RATIO),
        )
    )
    if b2 == "TRUE":
        return "EXPANDING"
    if b2 == "UNKNOWN":
        return "UNKNOWN"

    liq_ok = _tri_ge(liq20, D0_LIQ20_THRESHOLD_CNY)
    b3 = tri_and(
        (
            _tri_le(rr, PROFILE_COMP_STRONG_RANGE_MAX),
            _tri_le(ar, PROFILE_COMP_STRONG_ATR_VOL_MAX),
            _tri_le(vr, PROFILE_COMP_STRONG_ATR_VOL_MAX),
            _tri_le(amr20, PROFILE_COMP_STRONG_AMR20_MAX),
            liq_ok,
        )
    )
    if b3 == "TRUE":
        return "COMPRESSING_STRONG"
    if b3 == "UNKNOWN":
        return "UNKNOWN"

    b4 = tri_and(
        (
            _tri_le(rr, PROFILE_COMP_RANGE_MAX),
            _tri_le(ar, PROFILE_COMP_ATR_VOL_MAX),
            _tri_le(vr, PROFILE_COMP_ATR_VOL_MAX),
            liq_ok,
        )
    )
    if b4 == "TRUE":
        return "COMPRESSING"
    if b4 == "UNKNOWN":
        return "UNKNOWN"

    return "NORMAL"


def classify_profile_ma_structure(
    *,
    ma5: Any,
    ma10: Any,
    ma20: Any,
    ma_slope20_atr: Any,
) -> str:
    """严格按 ALG-17 / PROFILE_MA_STRUCTURE_R1 全输入门计算均线结构。"""
    m5 = to_fraction(ma5, positive=True)
    m10 = to_fraction(ma10, positive=True)
    m20 = to_fraction(ma20, positive=True)
    slope = to_fraction(ma_slope20_atr)
    if m5 is None or m10 is None or m20 is None or slope is None:
        return "UNKNOWN"
    if m5 > m10 > m20 and slope > 0:
        return "BULL_ALIGNED"
    if m5 < m10 < m20 and slope < 0:
        return "BEAR_ALIGNED"
    if m5 > m20 and slope >= 0:
        return "BULL_TRANSITION"
    if m5 < m20 and slope <= 0:
        return "BEAR_TRANSITION"
    return "MIXED"


def evaluate_stock_d2_qualifications(
    *,
    univ_gate: str,
    actual_gate: str,
    core_damage_state: str,
    extension: str,
    bias20_atr: Fraction | None,
    liquidity_mean20: Fraction | None,
    rps5_delta3: Fraction | None,
    rps20: Fraction | None,
    curr_close: Fraction | None,
    curr_ma5: Fraction | None,
    curr_ma10: Fraction | None,
    curr_ma20: Fraction | None,
    prev_close: Fraction | None,
    prev_ma20: Fraction | None,
    ma_slope20_atr: Fraction | None,
    range_ratio: Fraction | None,
    atr_ratio: Fraction | None,
    vol_ratio: Fraction | None,
    amount_ratio20: Fraction | None,
) -> dict[str, str]:
    """严格按 ALG-19 BaseSeed / ALG-20 PREWATCH / ALG-30 WARM 冻结合同计算股票三档原始资格。"""
    not_dmg = (
        "TRUE"
        if core_damage_state == "FALSE"
        else "FALSE"
        if core_damage_state == "TRUE"
        else "UNKNOWN"
    )
    not_ext_extreme = (
        "FALSE"
        if extension == "EXTREME"
        else "TRUE"
        if extension in {"LOW", "MEDIUM", "HIGH"}
        else "UNKNOWN"
    )
    liq_gate = _tri_ge(liquidity_mean20, D0_LIQ20_THRESHOLD_CNY)
    seed_safety = tri_and((univ_gate, actual_gate, liq_gate, not_dmg, not_ext_extreme))

    comp = classify_profile_compression(
        range_ratio=range_ratio,
        atr_ratio=atr_ratio,
        vol_ratio=vol_ratio,
        amount_ratio20=amount_ratio20,
        liquidity_mean20=liquidity_mean20,
    )
    ma_struct = classify_profile_ma_structure(
        ma5=curr_ma5,
        ma10=curr_ma10,
        ma20=curr_ma20,
        ma_slope20_atr=ma_slope20_atr,
    )

    bias_lt_3 = _tri_lt(bias20_atr, PROFILE_SEED_MAX_BIAS20_ATR)
    is_comp = (
        "TRUE"
        if comp in {"COMPRESSING", "COMPRESSING_STRONG"}
        else "FALSE"
        if comp != "UNKNOWN"
        else "UNKNOWN"
    )
    is_bull_trans = (
        "TRUE"
        if ma_struct == "BULL_TRANSITION"
        else "FALSE"
        if ma_struct != "UNKNOWN"
        else "UNKNOWN"
    )
    is_bull_struct = (
        "TRUE"
        if ma_struct in {"BULL_TRANSITION", "BULL_ALIGNED"}
        else "FALSE"
        if ma_struct != "UNKNOWN"
        else "UNKNOWN"
    )
    if (
        prev_close is not None
        and prev_ma20 is not None
        and curr_close is not None
        and curr_ma20 is not None
    ):
        cross_ma20 = (
            "TRUE" if (prev_close <= prev_ma20 and curr_close > curr_ma20) else "FALSE"
        )
    else:
        cross_ma20 = "UNKNOWN"

    s1 = tri_and(
        (bias_lt_3, is_comp, _tri_ge(rps5_delta3, PROFILE_SEED_S1_MIN_RPS5_D3))
    )
    s2 = tri_and(
        (
            bias_lt_3,
            _tri_ge(rps5_delta3, PROFILE_SEED_S2_MIN_RPS5_D3),
            tri_or((is_bull_trans, cross_ma20)),
        )
    )
    seed_q = tri_and((seed_safety, tri_or((s1, s2))))

    mandatory_ready = (
        "TRUE"
        if all(
            v is not None
            for v in (
                curr_close,
                curr_ma20,
                ma_slope20_atr,
                bias20_atr,
                rps20,
                rps5_delta3,
            )
        )
        else "UNKNOWN"
    )
    prewatch_q = tri_and((seed_q, mandatory_ready))

    active_emergence = tri_and(
        (
            _tri_ge(rps5_delta3, PROFILE_ACTIVE_EMERGENCE_MIN_RPS5_D3),
            tri_or((is_comp, is_bull_struct)),
        )
    )
    close_gt_ma20 = (
        "TRUE"
        if (curr_close is not None and curr_ma20 is not None and curr_close > curr_ma20)
        else "FALSE"
        if (curr_close is not None and curr_ma20 is not None)
        else "UNKNOWN"
    )
    slope_pos = _tri_gt(ma_slope20_atr, Fraction(0))
    warm_q = tri_and((prewatch_q, active_emergence, close_gt_ma20, slope_pos))

    return {
        "SEED": seed_q,
        "PREWATCH": prewatch_q,
        "WARM": warm_q,
        "active_emergence": active_emergence,
        "compression": comp,
        "ma_structure": ma_struct,
    }


def generate_sector_radar_rows_for_day(
    *,
    trade_date: date,
    curr_rows: Sequence[Mapping[str, Any]],
    prev_by_code: Mapping[str, Mapping[str, Any]],
    is_first_observation: bool,
    target_levels: tuple[str, ...] = ("L2",),
) -> list[dict[str, Any]]:
    """根据相邻官方交易日申万行业资格档位与轮动状态变化生成板块 Radar 事件记录。

    首日观测（is_first_observation=True）绝不伪造自然升级事件。
    返回字段结构直接对齐 stock_radar_events 表与 RadarEventRecord。
    """
    if is_first_observation or not curr_rows:
        return []

    out: list[dict[str, Any]] = []
    # 按 rs5_pct 降序给当日有效板块赋相对排序位
    filtered = [
        r
        for r in curr_rows
        if str(r.get("sector_level") or "") in target_levels and r.get("sector_code")
    ]
    ranked_codes = sorted(
        [r for r in filtered if r.get("rs5_pct") is not None],
        key=lambda r: (-float(r["rs5_pct"]), str(r["sector_code"])),
    )
    rank_map = {str(r["sector_code"]): idx + 1 for idx, r in enumerate(ranked_codes)}

    for r in filtered:
        sc = str(r["sector_code"])
        sn = str(r.get("sector_name") or sc)
        lvl = str(r.get("sector_level") or "L2")
        cur_tier = str(r.get("qual_tier") or "NONE")
        cur_rot = str(r.get("rotation_state") or "NONE")
        prev = prev_by_code.get(sc)
        if prev is None:
            continue
        prev_tier = str(prev.get("qual_tier") or "NONE")
        prev_rot = str(prev.get("rotation_state") or "NONE")

        if cur_tier not in _SECTOR_TIER_ORDER or prev_tier not in _SECTOR_TIER_ORDER:
            continue

        cur_r = _SECTOR_TIER_ORDER[cur_tier]
        prev_r = _SECTOR_TIER_ORDER[prev_tier]
        ev_type: str | None = None
        why = ""
        waiting = ""
        invalid = ""

        # 优先捕捉轮动失效/流出与资格升级/降级真实跃迁
        if cur_rot in {"FAILED", "OUT"} and prev_rot not in {
            "FAILED",
            "OUT",
            "NONE",
            "UNKNOWN",
        }:
            ev_type = "INVALIDATED" if cur_rot == "FAILED" else "EXITED"
            why = f"申万{lvl}「{sn}」R03轮动由 {prev_rot} 转为 {cur_rot}（资格 {cur_tier}）"
            waiting = "等待脉冲归零（rearm_ready）与新轮动形成"
            invalid = "当前轮动周期已终止"
        elif cur_r > prev_r:
            ev_type = "FIRST_ENROLLED" if prev_r == 0 else "UPGRADED"
            why = (
                f"申万{lvl}「{sn}」资格由 {prev_tier} 升至 {cur_tier}（轮动 {cur_rot}）"
            )
            waiting = (
                "关注持续宽度与轮动确认"
                if cur_tier != "CONFIRMED"
                else "维持强势扩散与低集中度"
            )
            invalid = "连续2日资格回落或触发R03 OUT/FAILED"
        elif cur_r < prev_r:
            ev_type = "EXITED" if cur_r == 0 else "WEAKENED"
            why = f"申万{lvl}「{sn}」资格由 {prev_tier} 回落至 {cur_tier}（轮动 {cur_rot}）"
            waiting = "观察宽度与RS5是否止跌修复"
            invalid = "跌破活跃资格或轮动转弱"
        elif (
            cur_rot in {"PULSE", "ACCEPTED", "EXPANDING", "REACCELERATING"}
            and cur_rot != prev_rot
        ):
            ev_type = "UPGRADED"
            why = f"申万{lvl}「{sn}」R03轮动跃迁 {prev_rot} → {cur_rot}（资格 {cur_tier}）"
            waiting = "跟踪冻结篮子收益与三留存指标"
            invalid = "前5日早败或连2日流出（OUT）"

        if ev_type is None:
            continue

        p_rank = rank_map.get(sc)
        p_group = 0 if (cur_r > 0 and p_rank is not None) else 1
        out.append(
            {
                "trade_date": trade_date,
                "entity_type": "SECTOR",
                "entity_id": sc,
                "event_type": ev_type,
                "episode_id": f"SECTOR:{lvl}:{sc}:{trade_date.strftime('%Y%m%d')}",
                "event_id": f"SECTOR_RADAR:{lvl}:{sc}:{trade_date.strftime('%Y%m%d')}:{ev_type}",
                "scenario": f"R03_{cur_rot}",
                "is_primary_event": True,
                "priority_group": p_group,
                "priority_rank": p_rank,
                "why_now": why,
                "waiting_for": waiting,
                "invalid_if": invalid,
                "annotations": ("HAS_SUSPENDED_BIRTH_MEMBER",)
                if bool(r.get("has_suspended_birth_member"))
                else (),
                "risk_level": None,
                "risk_lower_bound": None,
                "risk_upper_bound": None,
                "risk_primary_reason": None,
                "exposure_flags": (),
                "exposure_quality": "OBSERVED",
            }
        )
    return out


__all__ = [
    "classify_profile_compression",
    "classify_profile_extension",
    "classify_profile_ma_structure",
    "evaluate_stock_d2_qualifications",
    "generate_sector_radar_rows_for_day",
]
