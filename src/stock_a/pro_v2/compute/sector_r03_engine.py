"""Tushare Pro V2 申万 PIT 行业 R03 Native、逐股全相关日期真 LOO 与 10 步 Rotation 冻结篮子引擎（工作项 12/13）。

核心合同对齐（TDD §7.2 #4 & research/sector_native.py / sector_rotation.py）：
1. 申万 PIT 区间（in_date <= T <= out_date）独立解析 L1/L2/L3，历史物理排除 TDX GN；
2. 互斥同级行业冲突审计（Overlap 退旧主题，仅保留成员冲突诊断 overlap_conflict_count / overlap_score）；
3. Native 独立原语质量门：成员数 >= 5 且 有效数 >= 5 且 5 * 有效数 >= 4 * 成员数（>= 80%）；
4. Wilson z=1.96 下界采用 Decimal(prec=50) 高精度计算，阈值 0.05，严格三态；
5. 逐股全相关日期真 LOO：在 T / T-1 / T-3 全部相关日期同时剔除目标股，重算中位数、覆盖率、
   集中度、Wilson、跨行业中秩排名与三档资格，下沉 daily_cross_section；
6. R03 冻结篮子 B=M[t0-1]：等权 1/|B|，支持已确认停牌 <= 20 会话 MARKED_ESTIMATE 估价出生与后继
   （20 日可估、21 日不可估、DATA_MISSING 永不估价），严格执行 10 步有序状态机并持久化完整可续算前态。
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from functools import lru_cache
from statistics import median
from typing import Any

import polars as pl

from stock_a.pro_v2.compute.thresholds import (
    SECTOR_ACCEPTED_MIN_BD1,
    SECTOR_CONFIRMED_MAX_TOP1,
    SECTOR_CONFIRMED_MIN_BREADTH,
    SECTOR_CONFIRMED_MIN_MA20_WIDTH,
    SECTOR_CONFIRMED_MIN_RS20_PCT,
    SECTOR_CONFIRMED_MIN_RS5_PCT,
    SECTOR_DIFFUSION_MAX_TOP1,
    SECTOR_DQ5_LOOKBACK_SESSIONS,
    SECTOR_EARLY_FAIL_MAX_BD1,
    SECTOR_EARLY_MAX_TOP1,
    SECTOR_MIN_COVERAGE_DEN,
    SECTOR_MIN_COVERAGE_NUM,
    SECTOR_MIN_MEMBER_COUNT,
    SECTOR_PREWATCH_MIN_DQ5,
    SECTOR_PULSE_MIN_BD1,
    SECTOR_PULSE_MIN_DQ5,
    SECTOR_R03_MAX_SUSPENSION_QUOTE_AGE,
    SECTOR_STRONG_RPS20_THRESHOLD,
    SECTOR_WARM_MIN_BREADTH,
    SECTOR_WARM_MIN_MA20_WIDTH,
    SECTOR_WARM_MIN_RS20_PCT,
    SECTOR_WARM_MIN_RS5_PCT,
    SECTOR_WILSON_THRESHOLD_STR,
    SECTOR_WILSON_Z_STR,
)
from stock_a.pro_v2.lake.schemas import get_open_end_date_sentinel, sanitize_df

MAX_SUSPENSION_QUOTE_AGE = SECTOR_R03_MAX_SUSPENSION_QUOTE_AGE
_WILSON_Z = SECTOR_WILSON_Z_STR
_WILSON_THRESH = Decimal(SECTOR_WILSON_THRESHOLD_STR)
_QUAL_ORDER = {"NONE": 0, "PREWATCH": 1, "WARM": 2, "CONFIRMED": 3}


# ============================================================================
# 基础 Kleene 三态与高精度数学工具
# ============================================================================


def _tri(val: bool | None, reason: str | None = None) -> dict[str, Any]:
    if val is True:
        return {"state": "TRUE", "reason": None}
    if val is False:
        return {"state": "FALSE", "reason": reason}
    return {"state": "UNKNOWN", "reason": reason}


def _tri_and(*items: Mapping[str, Any]) -> dict[str, Any]:
    reasons: list[str] = []
    has_unknown = False
    for it in items:
        st = it["state"]
        if st == "FALSE":
            if it.get("reason"):
                reasons.append(str(it["reason"]))
            return {"state": "FALSE", "reason": ";".join(reasons) or None}
        if st != "TRUE":
            has_unknown = True
            if it.get("reason"):
                reasons.append(str(it["reason"]))
    if has_unknown:
        return {"state": "UNKNOWN", "reason": ";".join(reasons) or None}
    return {"state": "TRUE", "reason": None}


def _tri_or(*items: Mapping[str, Any]) -> dict[str, Any]:
    reasons: list[str] = []
    has_unknown = False
    for it in items:
        st = it["state"]
        if st == "TRUE":
            return {"state": "TRUE", "reason": None}
        if st != "FALSE":
            has_unknown = True
        if it.get("reason"):
            reasons.append(str(it["reason"]))
    if has_unknown:
        return {"state": "UNKNOWN", "reason": ";".join(reasons) or None}
    return {"state": "FALSE", "reason": ";".join(reasons) or None}


@lru_cache(maxsize=65536)
def _wilson_lower_decimal(success: int, total: int, z_str: str = _WILSON_Z) -> Decimal:
    with localcontext() as ctx:
        ctx.prec = 50
        z = Decimal(z_str)
        z2 = z * z
        n_dec = Decimal(total)
        p_dec = Decimal(success) / n_dec
        term = (p_dec * (Decimal(1) - p_dec) / n_dec) + (
            z2 / (Decimal(4) * n_dec * n_dec)
        )
        num = p_dec + (z2 / (Decimal(2) * n_dec)) - z * term.sqrt()
        den = Decimal(1) + (z2 / n_dec)
        return num / den


def compute_wilson_gate(k: int, f: int, u: int) -> tuple[float | None, dict[str, Any]]:
    """高精度 Wilson z=1.96 下界与 0.05 阈值三态判定。"""
    n = k + f + u
    if n <= 0 or k < 0 or f < 0 or u < 0:
        return None, _tri(None, "WILSON_EMPTY_DENOMINATOR")
    lower = _wilson_lower_decimal(k, n)
    upper = _wilson_lower_decimal(k + u, n) if u > 0 else lower
    if lower >= _WILSON_THRESH:
        meets = _tri(True)
    elif upper < _WILSON_THRESH:
        meets = _tri(False, "WILSON_BELOW_0_05")
    else:
        meets = _tri(None, "WILSON_INTERVAL_SPANS_0_05")
    return float(lower), meets


def _midrank_percentile(values: Sequence[float], own: float) -> float | None:
    """与 research/sector_native.py 一致的横截面中秩百分位（0..100，N<2 返回 None）。"""
    m = len(values)
    if m < 2:
        return None
    less = 0
    eq = 0
    for v in values:
        diff = v - own
        if abs(diff) <= 1e-12:
            eq += 1
        elif diff < 0:
            less += 1
    if eq <= 0:
        return None
    return float(100.0 * (less + 0.5 * (eq - 1)) / (m - 1))


def _primitive_gate(known_count: int, n: int) -> bool:
    return (
        n >= SECTOR_MIN_MEMBER_COUNT
        and known_count >= SECTOR_MIN_MEMBER_COUNT
        and (SECTOR_MIN_COVERAGE_DEN * known_count >= SECTOR_MIN_COVERAGE_NUM * n)
    )


def _common_member_delta(
    *,
    members_t: Sequence[str],
    obs_t: Mapping[str, Mapping[str, Any]],
    members_u: Sequence[str],
    obs_u: Mapping[str, Mapping[str, Any]],
    field: str,
    conflict_count_t: int = 0,
    conflict_count_u: int = 0,
    exclude_symbol: str | None = None,
) -> float | None:
    """严格对齐 research/sector_native.py::_common_member_delta：在 M_t ∩ M_u 共同成员交集上重算宽度/MA变化。

    若两端任一端存在同级双行业归属冲突（conflict_count > 0，等价于未映射成员不完整），
    或共同已知样本不满足 >=5 且 >=80% * max(N_t, N_u)，一律返回 None。
    """
    if conflict_count_t > 0 or conflict_count_u > 0:
        return None
    set_t = {m for m in members_t if m != exclude_symbol}
    set_u = {m for m in members_u if m != exclude_symbol}
    n_t = len(set_t)
    n_u = len(set_u)
    if n_t < SECTOR_MIN_MEMBER_COUNT or n_u < SECTOR_MIN_MEMBER_COUNT:
        return None
    common = set_t & set_u
    vals_t: list[Any] = []
    vals_u: list[Any] = []
    for sym in common:
        vt = obs_t.get(sym, {}).get(field)
        vu = obs_u.get(sym, {}).get(field)
        if field == "ret1":
            if vt is not None and vu is not None:
                vals_t.append(float(vt))
                vals_u.append(float(vu))
        elif field == "above_ma20":
            if isinstance(vt, bool) and isinstance(vu, bool):
                vals_t.append(vt)
                vals_u.append(vu)
    common_known = len(vals_t)
    max_n = max(n_t, n_u)
    if (
        common_known < SECTOR_MIN_MEMBER_COUNT
        or SECTOR_MIN_COVERAGE_DEN * common_known < SECTOR_MIN_COVERAGE_NUM * max_n
    ):
        return None
    if field == "ret1":
        rate_t = Fraction(sum(1 for v in vals_t if v > 0.0), common_known)
        rate_u = Fraction(sum(1 for v in vals_u if v > 0.0), common_known)
    else:
        rate_t = Fraction(sum(1 for v in vals_t if v), common_known)
        rate_u = Fraction(sum(1 for v in vals_u if v), common_known)
    return float(rate_t - rate_u)


@dataclass(frozen=True)
class _SectorDisplayState:
    """板块 D2 两日滞后展示成熟度状态（对齐 research/sector_native.py §10.2，供 OUT 与板块 Radar 绑定）。"""

    display_maturity: str  # NONE / PREWATCH / WARM / CONFIRMED / UNKNOWN
    last_known_display: str | None
    downgrade_streak: int
    downgrade_target: str | None
    prewatch_no_improve: int
    prewatch_dq5_base: float | None
    prewatch_exited: bool


def _advance_sector_display_maturity(
    *,
    qual: Mapping[str, Any],
    dq5: float | None,
    prev: _SectorDisplayState | None,
    session_gap: int = 1,
) -> _SectorDisplayState:
    """按 §10.2 推进板块 2 日滞后展示成熟度（升级即时、降级连 2 日、PREWATCH 10 日无改善退出）。"""
    c_st = qual["confirmed_raw"]["state"]
    w_st = qual["warm_raw"]["state"]
    p_st = qual["prewatch_raw"]["state"]
    lower = (
        "CONFIRMED"
        if c_st == "TRUE"
        else "WARM"
        if w_st == "TRUE"
        else "PREWATCH"
        if p_st == "TRUE"
        else "NONE"
    )
    upper = (
        "CONFIRMED"
        if c_st != "FALSE"
        else "WARM"
        if w_st != "FALSE"
        else "PREWATCH"
        if p_st != "FALSE"
        else "NONE"
    )
    eff = lower if lower == upper else "UNKNOWN"

    prev_disp = prev.display_maturity if prev else None
    prev_lks = (
        prev.last_known_display
        if prev and prev.last_known_display in _QUAL_ORDER
        else (prev_disp if prev_disp in _QUAL_ORDER else None)
    )
    prev_dg_streak = prev.downgrade_streak if prev else 0
    prev_dg_target = prev.downgrade_target if prev else None
    prev_pw_age = prev.prewatch_no_improve if prev else 0
    prev_pw_base = prev.prewatch_dq5_base if prev else None
    prev_pw_exited = prev.prewatch_exited if prev else False

    if eff == "UNKNOWN":
        held = prev_disp if prev_disp in _QUAL_ORDER else prev_lks
        return _SectorDisplayState(
            display_maturity=held or "UNKNOWN",
            last_known_display=prev_lks,
            downgrade_streak=0,
            downgrade_target=None,
            prewatch_no_improve=prev_pw_age,
            prewatch_dq5_base=prev_pw_base,
            prewatch_exited=prev_pw_exited,
        )

    pw_exited = False
    if prev_pw_exited and eff == "PREWATCH":
        eff = "NONE"
        pw_exited = True

    gap_after_prev = prev is not None and session_gap > 1
    anchor = prev_disp if prev_disp in _QUAL_ORDER else prev_lks
    if anchor is None or _QUAL_ORDER[eff] >= _QUAL_ORDER[anchor]:
        disp = eff
        dg_streak = 0
        dg_target = None
    else:
        if gap_after_prev or prev_disp == "UNKNOWN":
            disp = anchor
            dg_streak = 0 if gap_after_prev else 1
            dg_target = None if gap_after_prev else eff
        else:
            next_streak = prev_dg_streak + 1
            if next_streak >= 2:
                disp = eff
                dg_streak = 0
                dg_target = None
            else:
                disp = anchor
                dg_streak = next_streak
                dg_target = (
                    eff
                    if prev_dg_target is None
                    else (
                        eff
                        if _QUAL_ORDER[eff] <= _QUAL_ORDER[prev_dg_target]
                        else prev_dg_target
                    )
                )

    pw_age = 0
    pw_base: float | None = None
    if disp == "PREWATCH":
        if prev_disp != "PREWATCH" or prev_pw_base is None:
            pw_base = dq5
            pw_age = 0
        elif dq5 is None or gap_after_prev:
            pw_base = prev_pw_base
            pw_age = prev_pw_age
        elif (dq5 - prev_pw_base) >= 3.0 - 1e-12:
            pw_base = dq5
            pw_age = 0
        else:
            pw_base = prev_pw_base
            pw_age = prev_pw_age + 1
            if pw_age >= 10:
                disp = "NONE"
                pw_age = 0
                pw_base = None
                pw_exited = True

    return _SectorDisplayState(
        display_maturity=disp,
        last_known_display=disp if disp in _QUAL_ORDER else prev_lks,
        downgrade_streak=dg_streak,
        downgrade_target=dg_target,
        prewatch_no_improve=pw_age,
        prewatch_dq5_base=pw_base,
        prewatch_exited=pw_exited,
    )


def _extract_open_sessions(trade_cal_df: pl.DataFrame) -> list[date]:
    if trade_cal_df.is_empty():
        return []
    df = trade_cal_df
    if "exchange" in df.columns:
        sse = df.filter(pl.col("exchange").cast(pl.String) == "SSE")
        if not sse.is_empty():
            df = sse
    if "is_open" in df.columns:
        df = df.filter(pl.col("is_open") == 1)
    return sorted(set(df["trade_date"].drop_nulls().to_list()))


# ============================================================================
# 申万 PIT 区间与冲突审计（Overlap 退旧主题保冲突诊断）
# ============================================================================


@dataclass(frozen=True)
class SectorDayPrimitives:
    """单个行业在单个交易日的 Native 原语快照。"""

    trade_date: date
    sector_level: str
    sector_code: str
    sector_name: str
    members: tuple[str, ...]
    member_count: int
    active_count: int
    safety: dict[str, Any]
    rs5: float | None
    rs20: float | None
    breadth: float | None
    ma20_width: float | None
    top1_concentration: float | None
    wilson_lower: float | None
    wilson_meets: dict[str, Any]
    overlap_conflict_count: int
    overlap_score: float
    median_pe_ttm_pct5y: float | None


def resolve_pit_sector_members_for_day(
    *,
    sw_intervals: Sequence[
        tuple[str, date, date, dict[str, tuple[str | None, str | None]]]
    ],
    trade_date: date,
    sector_level: str,
    allowed_symbols: set[str] | None = None,
) -> tuple[dict[str, tuple[str, list[str]]], set[str], dict[str, int]]:
    """按 in_date <= trade_date <= out_date 严格解析当日申万成员并检出同级双行业冲突。

    返回:
    - sector_map: {sector_code -> (sector_name, sorted_members)}（已隔离冲突股）
    - conflict_symbols: 当日同级命中 >=2 个行业的冲突股票集合
    - conflict_count_by_sector: 每个行业涉及的冲突股票计数（用于 Overlap 冲突审计）
    """
    sym_to_sectors: dict[str, list[tuple[str, str]]] = defaultdict(list)
    sector_names: dict[str, str] = {}

    for sym, in_d, out_d, lvl_map in sw_intervals:
        if not (in_d <= trade_date <= out_d):
            continue
        if allowed_symbols is not None and sym not in allowed_symbols:
            continue
        pair = lvl_map.get(sector_level)
        if pair is None or not pair[0]:
            continue
        sc, sn = pair[0], pair[1] or pair[0]
        sector_names[sc] = sn
        if all(existing_sc != sc for existing_sc, _ in sym_to_sectors[sym]):
            sym_to_sectors[sym].append((sc, sn))

    conflict_symbols: set[str] = set()
    conflict_count_by_sector: dict[str, int] = defaultdict(int)
    sector_members: dict[str, list[str]] = defaultdict(list)

    for sym, pairs in sorted(sym_to_sectors.items()):
        if len(pairs) > 1:
            conflict_symbols.add(sym)
            for sc, _ in pairs:
                conflict_count_by_sector[sc] += 1
            continue
        sc = pairs[0][0]
        sector_members[sc].append(sym)

    # 即使某行业全部成员均冲突，也保留空壳以暴露冲突审计
    for sc in conflict_count_by_sector:
        sector_members.setdefault(sc, [])

    sector_map = {
        sc: (sector_names.get(sc, sc), sorted(mems))
        for sc, mems in sorted(sector_members.items())
    }
    return sector_map, conflict_symbols, dict(conflict_count_by_sector)


def _compute_sector_primitives(
    *,
    trade_date: date,
    sector_level: str,
    sector_code: str,
    sector_name: str,
    members: Sequence[str],
    obs_by_sym: Mapping[str, Mapping[str, Any]],
    conflict_count: int = 0,
    exclude_symbol: str | None = None,
) -> SectorDayPrimitives:
    """计算单行业单日 Native 原语（支持 exclude_symbol 实现精确 LOO）。"""
    eff_members = tuple(m for m in members if m != exclude_symbol)
    n = len(eff_members)
    actual_cnt = 0
    ret1_vals: list[float] = []
    ret5_vals: list[float] = []
    ret20_vals: list[float] = []
    above_ma20_flags: list[bool] = []
    seed_k = 0
    seed_f = 0
    seed_u = 0
    amounts: list[float] = []
    amount_unknown = False
    pe_pcts: list[float] = []

    for sym in eff_members:
        obs = obs_by_sym.get(sym)
        if obs is None:
            seed_u += 1
            amount_unknown = True
            continue
        b_state = obs.get("bar_state")
        if b_state == "ACTUAL":
            actual_cnt += 1
            amt = obs.get("raw_amount")
            if amt is None or float(amt) < 0:
                amount_unknown = True
            else:
                amounts.append(float(amt))
        elif b_state == "SUSPENDED":
            # 停牌无成交记 0 参与集中度，不标 UNKNOWN
            amt = obs.get("raw_amount")
            if amt is not None and float(amt) > 0:
                amount_unknown = True
            else:
                amounts.append(0.0)
        else:
            amount_unknown = True

        r1 = obs.get("ret1")
        if r1 is not None:
            ret1_vals.append(float(r1))
        r5 = obs.get("ret5")
        if r5 is not None:
            ret5_vals.append(float(r5))
        r20 = obs.get("ret20")
        if r20 is not None:
            ret20_vals.append(float(r20))
        abv = obs.get("above_ma20")
        if isinstance(abv, bool):
            above_ma20_flags.append(abv)

        s_flag = obs.get("is_seed")
        if s_flag is True:
            seed_k += 1
        elif s_flag is False:
            seed_f += 1
        else:
            seed_u += 1

        pe_p = obs.get("pe_ttm_pct5y")
        if pe_p is not None:
            pe_pcts.append(float(pe_p))

    # P1-14：双行业冲突未决成员严禁从分母静默剥离以虚抬覆盖率与 Wilson 下界
    total_n = n + conflict_count
    safety = _tri(_primitive_gate(actual_cnt, total_n), "QUOTE_COVERAGE_OR_SIZE_UNMET")
    rs5 = float(median(ret5_vals)) if _primitive_gate(len(ret5_vals), total_n) else None
    rs20 = (
        float(median(ret20_vals)) if _primitive_gate(len(ret20_vals), total_n) else None
    )
    breadth = (
        float(sum(1 for v in ret1_vals if v > 0) / len(ret1_vals))
        if _primitive_gate(len(ret1_vals), total_n)
        else None
    )
    ma20_w = (
        float(sum(1 for f in above_ma20_flags if f) / len(above_ma20_flags))
        if _primitive_gate(len(above_ma20_flags), total_n)
        else None
    )
    wilson_lower, wilson_meets = compute_wilson_gate(
        seed_k, seed_f, seed_u + conflict_count
    )

    top1: float | None = None
    if total_n > 0 and conflict_count == 0 and not amount_unknown and len(amounts) == n:
        tot_amt = sum(amounts)
        if tot_amt > 0:
            top1 = float(max(amounts) / tot_amt)

    overlap_score = (
        float(conflict_count / total_n) if total_n > 0 and conflict_count > 0 else 0.0
    )
    med_pe = float(median(pe_pcts)) if pe_pcts else None

    return SectorDayPrimitives(
        trade_date=trade_date,
        sector_level=sector_level,
        sector_code=sector_code,
        sector_name=sector_name,
        members=eff_members,
        member_count=total_n,
        active_count=actual_cnt,
        safety=safety,
        rs5=rs5,
        rs20=rs20,
        breadth=breadth,
        ma20_width=ma20_w,
        top1_concentration=top1,
        wilson_lower=wilson_lower,
        wilson_meets=wilson_meets,
        overlap_conflict_count=conflict_count,
        overlap_score=overlap_score,
        median_pe_ttm_pct5y=med_pe,
    )


def evaluate_three_tier_qualification(
    *,
    prim: SectorDayPrimitives,
    rs5_pct: float | None,
    rs20_pct: float | None,
    dq5: float | None,
    breadth_delta3: float | None,
    ma20_delta3: float | None,
) -> dict[str, Any]:
    """按 §11.2 精确条件与 Kleene 三态归约三档资格（PREWATCH / WARM / CONFIRMED）。"""

    def ge(val: float | None, thr: float, reason: str) -> dict[str, Any]:
        return (
            _tri(val >= thr - 1e-12, reason) if val is not None else _tri(None, reason)
        )

    def gt(val: float | None, thr: float, reason: str) -> dict[str, Any]:
        return (
            _tri(val > thr + 1e-12, reason) if val is not None else _tri(None, reason)
        )

    def le(val: float | None, thr: float, reason: str) -> dict[str, Any]:
        return (
            _tri(val <= thr + 1e-12, reason) if val is not None else _tri(None, reason)
        )

    prewatch = _tri_and(
        prim.safety,
        ge(dq5, SECTOR_PREWATCH_MIN_DQ5, "DQ5_BELOW_3"),
        _tri_or(
            gt(breadth_delta3, 0.0, "BREADTH_DELTA3_NOT_POSITIVE"),
            gt(ma20_delta3, 0.0, "MA20_DELTA3_NOT_POSITIVE"),
        ),
        prim.wilson_meets,
    )
    warm = _tri_and(
        prim.safety,
        ge(rs5_pct, SECTOR_WARM_MIN_RS5_PCT, "RS5_PCT_BELOW_60"),
        ge(rs20_pct, SECTOR_WARM_MIN_RS20_PCT, "RS20_PCT_BELOW_50"),
        ge(prim.breadth, SECTOR_WARM_MIN_BREADTH, "BREADTH_BELOW_0_50"),
        ge(prim.ma20_width, SECTOR_WARM_MIN_MA20_WIDTH, "MA20_BELOW_0_50"),
        prim.wilson_meets,
    )
    confirmed = _tri_and(
        warm,
        ge(rs5_pct, SECTOR_CONFIRMED_MIN_RS5_PCT, "RS5_PCT_BELOW_70"),
        ge(rs20_pct, SECTOR_CONFIRMED_MIN_RS20_PCT, "RS20_PCT_BELOW_60"),
        ge(prim.breadth, SECTOR_CONFIRMED_MIN_BREADTH, "BREADTH_BELOW_0_55"),
        ge(prim.ma20_width, SECTOR_CONFIRMED_MIN_MA20_WIDTH, "MA20_BELOW_0_55"),
        ge(breadth_delta3, 0.0, "BREADTH_DELTA3_NEGATIVE"),
        ge(ma20_delta3, 0.0, "MA20_DELTA3_NEGATIVE"),
        le(prim.top1_concentration, SECTOR_CONFIRMED_MAX_TOP1, "TOP1_ABOVE_0_50"),
    )

    if confirmed["state"] == "TRUE":
        tier = "CONFIRMED"
    elif warm["state"] == "TRUE":
        tier = "WARM"
    elif prewatch["state"] == "TRUE":
        tier = "PREWATCH"
    elif (
        confirmed["state"] == "FALSE"
        and warm["state"] == "FALSE"
        and prewatch["state"] == "FALSE"
    ):
        tier = "NONE"
    else:
        tier = "UNKNOWN"

    return {
        "prewatch_raw": prewatch,
        "warm_raw": warm,
        "confirmed_raw": confirmed,
        "qual_tier": tier,
    }


# ============================================================================
# 工作项 13：R03 完整冻结篮子 + 10 步 Rotation 状态机（停牌 <= 20 日 MARKED_ESTIMATE）
# ============================================================================


@dataclass(frozen=True)
class FrozenBasketState:
    """R03 单个板块的冻结篮子与状态机完整可续算前态。"""

    event_id: str
    sector_level: str
    sector_code: str
    birth_date: date
    members: tuple[str, ...]
    weights: Mapping[str, float]
    b_prices: Mapping[str, float]  # t0-1 有效价（含 <=20 日停牌估价）
    p_prices: Mapping[str, float]  # t0 有效价（含 <=20 日停牌估价）
    birth_price_sources: Mapping[str, str]  # OBSERVED / MARKED_ESTIMATE
    birth_quote_ages: Mapping[str, int]
    s0_seed: frozenset[str]
    u0_up: frozenset[str]
    h0_strong: frozenset[str]
    s0_known: bool
    u0_known: bool
    h0_known: bool
    has_suspended_birth_member: bool


@dataclass(frozen=True)
class RotationStepState:
    """单日单板块 Rotation 状态机状态。"""

    state: str
    last_known_state: str | None
    eval_age: int
    market_age: int
    accepted_once: bool
    out_neg_streak: int
    prev_mature_true: bool
    rearm_ready: bool
    last_dq5: float | None
    formation_r: float | None
    post_r: float | None
    reason: str | None


def _resolve_effective_quote(
    *,
    sym: str,
    target_date: date,
    sessions: Sequence[date],
    sess_idx: Mapping[date, int],
    obs_by_day_sym: Mapping[date, Mapping[str, Mapping[str, Any]]],
) -> tuple[float | None, str, int]:
    """解析单股在 target_date 的有效报价（停牌 <= 20 会话允许 MARKED_ESTIMATE，DATA_MISSING 永不估价）。

    返回: (price, source_tag, quote_age)
    source_tag in {"OBSERVED", "MARKED_ESTIMATE", "UNAVAILABLE"}
    """
    day_obs = obs_by_day_sym.get(target_date, {}).get(sym)
    if day_obs is None:
        return None, "UNAVAILABLE", 0
    b_state = day_obs.get("bar_state")
    hfq_c = day_obs.get("hfq_close")
    if b_state == "ACTUAL" and hfq_c is not None and float(hfq_c) > 0:
        return float(hfq_c), "OBSERVED", 0
    if b_state != "SUSPENDED":
        return None, "UNAVAILABLE", 0

    t_idx = sess_idx.get(target_date)
    if t_idx is None:
        return None, "UNAVAILABLE", 0
    for age in range(1, MAX_SUSPENSION_QUOTE_AGE + 1):
        prev_idx = t_idx - age
        if prev_idx < 0:
            break
        prev_obs = obs_by_day_sym.get(sessions[prev_idx], {}).get(sym)
        if prev_obs is None:
            return None, "UNAVAILABLE", age
        p_state = prev_obs.get("bar_state")
        if p_state == "SUSPENDED":
            continue
        if (
            p_state == "ACTUAL"
            and prev_obs.get("hfq_close") is not None
            and float(prev_obs["hfq_close"]) > 0
        ):
            return float(prev_obs["hfq_close"]), "MARKED_ESTIMATE", age
        return None, "UNAVAILABLE", age
    return None, "UNAVAILABLE", MAX_SUSPENSION_QUOTE_AGE + 1


def create_r03_frozen_basket(
    *,
    event_id: str,
    sector_level: str,
    sector_code: str,
    t0_date: date,
    t0_minus_1_date: date,
    members_t0_minus_1: Sequence[str],
    sessions: Sequence[date],
    sess_idx: Mapping[date, int],
    obs_by_day_sym: Mapping[date, Mapping[str, Mapping[str, Any]]],
) -> tuple[FrozenBasketState | None, str | None]:
    """冻结 B = M[t0-1]，支持已确认停牌 <= 20 会话 MARKED_ESTIMATE 估价出生。"""
    uniq = tuple(dict.fromkeys(members_t0_minus_1))
    if len(uniq) < 5:
        return None, "BASKET_SIZE_BELOW_5"

    b_prices: dict[str, float] = {}
    p_prices: dict[str, float] = {}
    sources: dict[str, str] = {}
    ages: dict[str, int] = {}
    has_susp_birth = False

    for sym in uniq:
        bp, b_src, b_age = _resolve_effective_quote(
            sym=sym,
            target_date=t0_minus_1_date,
            sessions=sessions,
            sess_idx=sess_idx,
            obs_by_day_sym=obs_by_day_sym,
        )
        pp, p_src, p_age = _resolve_effective_quote(
            sym=sym,
            target_date=t0_date,
            sessions=sessions,
            sess_idx=sess_idx,
            obs_by_day_sym=obs_by_day_sym,
        )
        if bp is None or pp is None:
            return None, "BIRTH_QUOTE_UNAVAILABLE"
        b_prices[sym] = bp
        p_prices[sym] = pp
        if b_src == "MARKED_ESTIMATE" or p_src == "MARKED_ESTIMATE":
            sources[sym] = "MARKED_ESTIMATE"
            ages[sym] = max(b_age, p_age)
            has_susp_birth = True
        else:
            sources[sym] = "OBSERVED"
            ages[sym] = 0

    w = 1.0 / len(uniq)
    weights = {sym: w for sym in uniq}

    obs_t0 = obs_by_day_sym.get(t0_date, {})
    obs_prev = obs_by_day_sym.get(t0_minus_1_date, {})

    # P0-12（用户已拍板 B 类口径）：停牌 <= 20 日估价出生篮子时，S0/U0/H0 动量集合按有效交易成员
    # （剔除已确认 SUSPENDED 停牌成员）计算并保留 has_suspended_birth_member=True，
    # 不因停牌成员缺当日涨跌/RPS 而把整个篮子生来锁死在 UNKNOWN；非停牌成员缺失仍严守 UNKNOWN。
    def _is_confirmed_suspended(
        obs_map: Mapping[str, Mapping[str, Any]], sym_k: str
    ) -> bool:
        return obs_map.get(sym_k, {}).get("bar_state") == "SUSPENDED"

    s0_non_susp = [s for s in uniq if not _is_confirmed_suspended(obs_t0, s)]
    s0_known = bool(s0_non_susp) and all(
        obs_t0.get(sym, {}).get("is_seed") in {True, False} for sym in s0_non_susp
    )
    s0 = frozenset(
        sym for sym in s0_non_susp if obs_t0.get(sym, {}).get("is_seed") is True
    )

    u0_non_susp = [s for s in uniq if not _is_confirmed_suspended(obs_t0, s)]
    u0_known = bool(u0_non_susp) and all(
        obs_t0.get(sym, {}).get("ret1") is not None for sym in u0_non_susp
    )
    u0 = frozenset(
        sym
        for sym in u0_non_susp
        if obs_t0.get(sym, {}).get("ret1") is not None
        and float(obs_t0[sym]["ret1"]) > 0.0
    )

    h0_non_susp = [s for s in uniq if not _is_confirmed_suspended(obs_prev, s)]
    h0_known = bool(h0_non_susp) and all(
        obs_prev.get(sym, {}).get("rps20") is not None for sym in h0_non_susp
    )
    h0 = frozenset(
        sym
        for sym in h0_non_susp
        if obs_prev.get(sym, {}).get("rps20") is not None
        and float(obs_prev[sym]["rps20"]) >= SECTOR_STRONG_RPS20_THRESHOLD - 1e-12
    )

    return (
        FrozenBasketState(
            event_id=event_id,
            sector_level=sector_level,
            sector_code=sector_code,
            birth_date=t0_date,
            members=uniq,
            weights=weights,
            b_prices=b_prices,
            p_prices=p_prices,
            birth_price_sources=sources,
            birth_quote_ages=ages,
            s0_seed=s0,
            u0_up=u0,
            h0_strong=h0,
            s0_known=s0_known,
            u0_known=u0_known,
            h0_known=h0_known,
            has_suspended_birth_member=has_susp_birth,
        ),
        None,
    )


def evaluate_r03_basket_followup(
    *,
    basket: FrozenBasketState,
    u_date: date,
    prev_date: date | None,
    sessions: Sequence[date],
    sess_idx: Mapping[date, int],
    obs_by_day_sym: Mapping[date, Mapping[str, Mapping[str, Any]]],
    breadth_delta1: float | None,
    top1_concentration: float | None,
) -> dict[str, Any]:
    """计算后继日 u 的两重收益（formation_r / post_r）、三留存、diffusion、early 与 mature。"""
    form_acc = 0.0
    post_acc = 0.0
    eff_prices: dict[str, float | None] = {}
    has_unknown_price = False

    for sym in basket.members:
        p_u, _, _ = _resolve_effective_quote(
            sym=sym,
            target_date=u_date,
            sessions=sessions,
            sess_idx=sess_idx,
            obs_by_day_sym=obs_by_day_sym,
        )
        eff_prices[sym] = p_u
        if p_u is None:
            has_unknown_price = True
            continue
        w = basket.weights[sym]
        form_acc += w * (p_u / basket.b_prices[sym] - 1.0)
        post_acc += w * (p_u / basket.p_prices[sym] - 1.0)

    form_r: float | None = None if has_unknown_price else form_acc
    post_r: float | None = None if has_unknown_price else post_acc

    obs_u = obs_by_day_sym.get(u_date, {})
    obs_prev = obs_by_day_sym.get(prev_date, {}) if prev_date is not None else {}

    # Seed 留存
    if not basket.s0_known:
        sr_branch: dict[str, Any] | None = _tri(None, "S0_UNKNOWN")
    elif not basket.s0_seed:
        sr_branch = None  # NA
    else:
        vals = [obs_u.get(s, {}).get("is_seed") for s in basket.s0_seed]
        if any(v not in {True, False} for v in vals):
            sr_branch = _tri(None, "SEED_U_UNKNOWN")
        else:
            sr_val = Fraction(sum(1 for v in vals if v is True), len(basket.s0_seed))
            sr_branch = _tri(sr_val >= Fraction(2, 3), "SEED_RET_BELOW_2_3")

    # Breadth 留存（U0 中 eff_price >= p_j）
    if not basket.u0_known:
        br_branch: dict[str, Any] | None = _tri(None, "U0_UNKNOWN")
    elif not basket.u0_up:
        br_branch = None  # NA
    else:
        if any(eff_prices.get(s) is None for s in basket.u0_up):
            br_branch = _tri(None, "PRICE_U_UNKNOWN")
        else:
            kept = sum(
                1
                for s in basket.u0_up
                if eff_prices[s] >= basket.p_prices[s] - 1e-12  # type: ignore[operator]
            )
            br_val = Fraction(kept, len(basket.u0_up))
            br_branch = _tri(br_val >= Fraction(3, 5), "BREADTH_RET_BELOW_0_6")

    if sr_branch is None and br_branch is None:
        ret_or = _tri(None, "BOTH_RETENTIONS_NA")
    elif sr_branch is None:
        ret_or = br_branch  # type: ignore[assignment]
    elif br_branch is None:
        ret_or = sr_branch
    else:
        ret_or = _tri_or(sr_branch, br_branch)

    early = _tri_and(
        _tri(form_r > 1e-12, "FORM_R_NOT_POS")
        if form_r is not None
        else _tri(None, "FORM_R_UNKNOWN"),
        ret_or,
        _tri(breadth_delta1 >= -1e-12, "BD1_NEG")
        if breadth_delta1 is not None
        else _tri(None, "BD1_UNKNOWN"),
        _tri(top1_concentration <= SECTOR_EARLY_MAX_TOP1 + 1e-12, "TOP1_GT_1_3")
        if top1_concentration is not None
        else _tri(None, "TOP1_UNKNOWN"),
    )

    # Strong 留存（H0 中当前 rps20 >= 80）
    if not basket.h0_known:
        mature = _tri_and(early, _tri(None, "H0_UNKNOWN"))
    elif not basket.h0_strong:
        mature = {"state": "NA", "reason": "H0_EMPTY"}
    else:
        r_vals = [obs_u.get(s, {}).get("rps20") for s in basket.h0_strong]
        if any(v is None for v in r_vals):
            mature = _tri_and(early, _tri(None, "RPS20_U_UNKNOWN"))
        else:
            kept_h = sum(
                1 for v in r_vals if float(v) >= SECTOR_STRONG_RPS20_THRESHOLD - 1e-12
            )
            strong_val = Fraction(kept_h, len(basket.h0_strong))
            mature = _tri_and(
                early,
                _tri(strong_val >= Fraction(3, 4), "STRONG_RET_BELOW_0_75"),
            )

    # Diffusion
    entered = 0
    exited = 0
    diff_unknown = prev_date is None
    if not diff_unknown:
        for sym in basket.members:
            sp = obs_prev.get(sym, {}).get("is_seed")
            su = obs_u.get(sym, {}).get("is_seed")
            if sp not in {True, False} or su not in {True, False}:
                diff_unknown = True
                continue
            if sp is False and su is True:
                entered += 1
            elif sp is True and su is False:
                exited += 1
    if diff_unknown or breadth_delta1 is None or top1_concentration is None:
        diffusion = _tri(None, "DIFFUSION_INPUT_UNKNOWN")
    else:
        diffusion = _tri(
            entered > exited
            and breadth_delta1 > 0.0
            and top1_concentration <= SECTOR_DIFFUSION_MAX_TOP1 + 1e-12,
            "DIFFUSION_UNMET",
        )

    return {
        "formation_r": form_r,
        "post_r": post_r,
        "early": early,
        "mature": mature,
        "diffusion": diffusion,
    }


def step_r03_rotation_10step(
    *,
    prev_step: RotationStepState | None,
    has_active_basket: bool,
    t_minus_1_qual_tier: str | None,
    dq5: float | None,
    breadth_delta1: float | None,
    basket_metrics: Mapping[str, Any] | None,
    session_gap: int = 1,
) -> RotationStepState:
    """严格 10 步 R03 Rotation 状态机（对齐 research/sector_rotation.py §11.3）。"""
    pulse_raw = _tri_and(
        _tri(dq5 >= SECTOR_PULSE_MIN_DQ5 - 1e-12, "DQ5_LT_10")
        if dq5 is not None
        else _tri(None, "DQ5_UNKNOWN"),
        _tri(breadth_delta1 >= SECTOR_PULSE_MIN_BD1 - 1e-12, "BD1_LT_0_05")
        if breadth_delta1 is not None
        else _tri(None, "BD1_UNKNOWN"),
    )

    raw_prev = prev_step.state if prev_step else None
    eff_prev = (
        prev_step.last_known_state
        if prev_step is not None and raw_prev in {"UNKNOWN", "REJECTED"}
        else raw_prev
    )
    prev_market_age = prev_step.market_age if prev_step else 0
    prev_eval_age = prev_step.eval_age if prev_step else 0

    if not has_active_basket:
        armed = (
            prev_step.rearm_ready
            if (prev_step and eff_prev in {"FAILED", "OUT"})
            else True
        )
        if not armed and eff_prev in {"FAILED", "OUT"}:
            if pulse_raw["state"] == "FALSE":
                return RotationStepState(
                    state=str(eff_prev),
                    last_known_state=str(eff_prev),
                    eval_age=prev_eval_age,
                    market_age=prev_market_age + session_gap,
                    accepted_once=bool(prev_step.accepted_once if prev_step else False),
                    out_neg_streak=0,
                    prev_mature_true=False,
                    rearm_ready=True,
                    last_dq5=dq5,
                    formation_r=None,
                    post_r=None,
                    reason="REARMED_BY_FALSE_PULSE",
                )
            return RotationStepState(
                state=str(eff_prev),
                last_known_state=str(eff_prev),
                eval_age=prev_eval_age,
                market_age=prev_market_age + session_gap,
                accepted_once=bool(prev_step.accepted_once if prev_step else False),
                out_neg_streak=0,
                prev_mature_true=False,
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=None,
                post_r=None,
                reason="WAIT_FALSE_PULSE_REARM",
            )

        if pulse_raw["state"] == "TRUE":
            return RotationStepState(
                state="PULSE",
                last_known_state="PULSE",
                eval_age=0,
                market_age=0,
                accepted_once=False,
                out_neg_streak=0,
                prev_mature_true=False,
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=None,
                post_r=None,
                reason=None,
            )
        if eff_prev in {"FAILED", "OUT"}:
            if pulse_raw["state"] == "FALSE":
                return RotationStepState(
                    state=str(eff_prev),
                    last_known_state=str(eff_prev),
                    eval_age=prev_eval_age,
                    market_age=prev_market_age + session_gap,
                    accepted_once=bool(prev_step.accepted_once if prev_step else False),
                    out_neg_streak=0,
                    prev_mature_true=False,
                    rearm_ready=True,
                    last_dq5=dq5,
                    formation_r=None,
                    post_r=None,
                    reason="TERMINATED_ARMED_NO_PULSE",
                )
            return RotationStepState(
                state="UNKNOWN",
                last_known_state=str(eff_prev),
                eval_age=prev_eval_age,
                market_age=prev_market_age + session_gap,
                accepted_once=bool(prev_step.accepted_once if prev_step else False),
                out_neg_streak=0,
                prev_mature_true=False,
                rearm_ready=armed,
                last_dq5=None,
                formation_r=None,
                post_r=None,
                reason=pulse_raw.get("reason"),
            )
        if pulse_raw["state"] == "FALSE":
            return RotationStepState(
                state="NONE",
                last_known_state="NONE",
                eval_age=0,
                market_age=0,
                accepted_once=False,
                out_neg_streak=0,
                prev_mature_true=False,
                rearm_ready=True,
                last_dq5=dq5,
                formation_r=None,
                post_r=None,
                reason=None,
            )
        return RotationStepState(
            state="UNKNOWN",
            last_known_state=eff_prev,
            eval_age=0,
            market_age=(prev_market_age + session_gap) if prev_step else 0,
            accepted_once=False,
            out_neg_streak=0,
            prev_mature_true=False,
            rearm_ready=armed,
            last_dq5=None,
            formation_r=None,
            post_r=None,
            reason=pulse_raw.get("reason"),
        )

    # 活跃篮子推进（10 步有序逻辑）
    assert prev_step is not None
    assert basket_metrics is not None
    prev_state = str(eff_prev)
    prev_was_unknown = raw_prev in {"UNKNOWN", "REJECTED"}
    next_age = prev_eval_age + 1
    next_market_age = prev_market_age + session_gap
    accepted_once = prev_step.accepted_once
    can_cont = not prev_was_unknown and session_gap == 1
    prev_out_streak = prev_step.out_neg_streak if can_cont else 0
    prev_mature_true = prev_step.prev_mature_true if can_cont else False
    prev_dq5 = None if prev_was_unknown else prev_step.last_dq5

    form_r: float | None = basket_metrics["formation_r"]
    post_r: float | None = basket_metrics["post_r"]
    early = basket_metrics["early"]
    mature = basket_metrics["mature"]
    diffusion = basket_metrics["diffusion"]

    def _stale(reason: str) -> RotationStepState:
        return RotationStepState(
            state="UNKNOWN",
            last_known_state=prev_state,
            eval_age=prev_eval_age,
            market_age=next_market_age,
            accepted_once=accepted_once,
            out_neg_streak=0,
            prev_mature_true=prev_mature_true,
            rearm_ready=False,
            last_dq5=prev_dq5,
            formation_r=form_r,
            post_r=post_r,
            reason=reason,
        )

    # Step 2: 后继第 1..5 日早败
    if 1 <= next_age <= 5:
        fail_pred = _tri_and(
            _tri(form_r <= 1e-12, "FORM_R_POS")
            if form_r is not None
            else _tri(None, "FORM_R_UNKNOWN"),
            _tri(breadth_delta1 <= SECTOR_EARLY_FAIL_MAX_BD1 + 1e-12, "BD1_GT_NEG0_05")
            if breadth_delta1 is not None
            else _tri(None, "BD1_UNKNOWN"),
        )
        if fail_pred["state"] == "TRUE":
            return RotationStepState(
                state="FAILED",
                last_known_state="FAILED",
                eval_age=next_age,
                market_age=next_market_age,
                accepted_once=accepted_once,
                out_neg_streak=0,
                prev_mature_true=False,
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=form_r,
                post_r=post_r,
                reason="EARLY_FAILURE_THRESHOLD_HIT",
            )
        if fail_pred["state"] == "UNKNOWN":
            return _stale("FAIL_CHECK_INPUT_UNKNOWN")

    # Step 3: OUT（绑 t-1 WARM/CONFIRMED 且 dq5 < 0 & breadth_delta1 < 0 连续 2 日）
    d2_wc = (
        _tri(True)
        if t_minus_1_qual_tier in {"WARM", "CONFIRMED"}
        else _tri(False, "D2_NOT_WC")
        if t_minus_1_qual_tier in {"NONE", "PREWATCH"}
        else _tri(None, "T_MINUS_1_D2_UNKNOWN")
    )
    out_today = _tri_and(
        d2_wc,
        _tri(dq5 < -1e-12, "DQ5_NON_NEG")
        if dq5 is not None
        else _tri(None, "DQ5_UNKNOWN"),
        _tri(breadth_delta1 < -1e-12, "BD1_NON_NEG")
        if breadth_delta1 is not None
        else _tri(None, "BD1_UNKNOWN"),
    )
    out_streak = prev_out_streak
    if out_today["state"] == "TRUE":
        out_streak = prev_out_streak + 1
        if out_streak >= 2:
            return RotationStepState(
                state="OUT",
                last_known_state="OUT",
                eval_age=next_age,
                market_age=next_market_age,
                accepted_once=accepted_once,
                out_neg_streak=out_streak,
                prev_mature_true=False,
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=form_r,
                post_r=post_r,
                reason="TWO_SESSION_ROTATION_OUT",
            )
    elif out_today["state"] == "FALSE":
        out_streak = 0
    else:
        return _stale(str(out_today.get("reason") or "OUT_INPUT_UNKNOWN"))

    # Step 4: 第 6 日仍未首次接受 -> FAILED（第 5 日可首次接受，第 6 日强制失败）
    if not accepted_once and next_age >= 6:
        return RotationStepState(
            state="FAILED",
            last_known_state="FAILED",
            eval_age=next_age,
            market_age=next_market_age,
            accepted_once=False,
            out_neg_streak=out_streak,
            prev_mature_true=False,
            rearm_ready=False,
            last_dq5=dq5,
            formation_r=form_r,
            post_r=post_r,
            reason="NOT_ACCEPTED_BY_SESSION_6",
        )

    # Step 5: REACCELERATING（不换篮子）
    if (
        not prev_was_unknown
        and prev_state in {"ACCEPTED", "EXPANDING", "REACCELERATING"}
        and prev_mature_true
        and prev_dq5 is not None
        and prev_dq5 <= 1e-12
        and mature["state"] != "NA"
    ):
        reaccel = _tri_and(
            pulse_raw,
            _tri(
                True
                if mature["state"] == "TRUE"
                else False
                if mature["state"] == "FALSE"
                else None,
                "MATURE_NOT_TRUE",
            ),
        )
        if reaccel["state"] == "TRUE":
            return RotationStepState(
                state="REACCELERATING",
                last_known_state="REACCELERATING",
                eval_age=next_age,
                market_age=next_market_age,
                accepted_once=True,
                out_neg_streak=out_streak,
                prev_mature_true=True,
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=form_r,
                post_r=post_r,
                reason=None,
            )
        if reaccel["state"] == "UNKNOWN":
            return _stale("REACCELERATING_INPUT_UNKNOWN")

    # Step 6: EXPANDING
    if (
        next_age >= 2
        and prev_state in {"ACCEPTED", "EXPANDING", "REACCELERATING"}
        and mature["state"] != "NA"
    ):
        exp = _tri_and(
            _tri(
                True
                if mature["state"] == "TRUE"
                else False
                if mature["state"] == "FALSE"
                else None,
                "MATURE_NOT_TRUE",
            ),
            diffusion,
        )
        if exp["state"] == "TRUE":
            return RotationStepState(
                state="EXPANDING",
                last_known_state="EXPANDING",
                eval_age=next_age,
                market_age=next_market_age,
                accepted_once=True,
                out_neg_streak=out_streak,
                prev_mature_true=True,
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=form_r,
                post_r=post_r,
                reason=None,
            )
        if exp["state"] == "UNKNOWN":
            return _stale("EXPANDING_INPUT_UNKNOWN")

    # Step 7: ACCEPTED
    if next_age >= 2:
        acc = _tri_and(
            early,
            _tri(breadth_delta1 >= SECTOR_ACCEPTED_MIN_BD1 - 1e-12, "BD1_LT_NEG0_05")
            if breadth_delta1 is not None
            else _tri(None, "BD1_UNKNOWN"),
        )
        if acc["state"] == "TRUE":
            return RotationStepState(
                state="ACCEPTED",
                last_known_state="ACCEPTED",
                eval_age=next_age,
                market_age=next_market_age,
                accepted_once=True,
                out_neg_streak=out_streak,
                prev_mature_true=(mature["state"] == "TRUE"),
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=form_r,
                post_r=post_r,
                reason=None,
            )
        if acc["state"] == "UNKNOWN":
            return _stale("ACCEPTED_INPUT_UNKNOWN")

    # Step 8: IN
    if next_age >= 1:
        if early["state"] == "TRUE":
            return RotationStepState(
                state="IN",
                last_known_state="IN",
                eval_age=next_age,
                market_age=next_market_age,
                accepted_once=accepted_once,
                out_neg_streak=out_streak,
                prev_mature_true=(mature["state"] == "TRUE"),
                rearm_ready=False,
                last_dq5=dq5,
                formation_r=form_r,
                post_r=post_r,
                reason=None,
            )
        if early["state"] == "UNKNOWN":
            return _stale("IN_INPUT_UNKNOWN")

    # Step 10: 保原态
    return RotationStepState(
        state=prev_state,
        last_known_state=prev_state,
        eval_age=next_age,
        market_age=next_market_age,
        accepted_once=accepted_once,
        out_neg_streak=out_streak,
        prev_mature_true=(mature["state"] == "TRUE"),
        rearm_ready=False,
        last_dq5=dq5,
        formation_r=form_r,
        post_r=post_r,
        reason=None,
    )


def _restore_prior_baskets(
    prior_baskets_df: pl.DataFrame | None,
) -> tuple[
    dict[tuple[str, str], FrozenBasketState],
    dict[tuple[str, str], RotationStepState],
    date | None,
    dict[tuple[str, str], date],
]:
    """从上一快照的 r03_frozen_baskets 按各板块最新记录恢复活跃篮子、Rotation 前态与截止日。"""
    if prior_baskets_df is None or prior_baskets_df.is_empty():
        return {}, {}, None, {}
    global_max_dt: date = prior_baskets_df["trade_date"].max()

    baskets: dict[tuple[str, str], FrozenBasketState] = {}
    steps: dict[tuple[str, str], RotationStepState] = {}
    last_td_by_key: dict[tuple[str, str], date] = {}

    # 按 (sector_level, sector_code) 找各自最新日期及对应 event_id 行集合，同时记录最近非 UNKNOWN/REJECTED 有效状态供旧表回溯
    latest_date_by_key: dict[tuple[str, str], date] = {}
    rows_by_key_dt: dict[tuple[str, str, date], list[dict[str, Any]]] = defaultdict(
        list
    )
    last_valid_state_by_key_eid: dict[tuple[str, str, str], tuple[date, str]] = {}
    for row in prior_baskets_df.iter_rows(named=True):
        lvl = str(row["sector_level"])
        sc = str(row["sector_code"])
        td = row["trade_date"]
        eid_r = str(row["event_id"])
        rs_r = str(row.get("rotation_state") or "NONE")
        k = (lvl, sc)
        if k not in latest_date_by_key or td > latest_date_by_key[k]:
            latest_date_by_key[k] = td
        rows_by_key_dt[(lvl, sc, td)].append(row)
        if rs_r not in {"UNKNOWN", "REJECTED"}:
            ke = (lvl, sc, eid_r)
            prev_v = last_valid_state_by_key_eid.get(ke)
            if prev_v is None or td >= prev_v[0]:
                last_valid_state_by_key_eid[ke] = (td, rs_r)

    for (lvl, sc), sec_max_dt in latest_date_by_key.items():
        rows = rows_by_key_dt[(lvl, sc, sec_max_dt)]
        r0 = rows[0]
        eid = str(r0["event_id"])
        rot_state = str(r0.get("rotation_state") or "NONE")
        is_active = bool(r0.get("is_event_active", False)) and rot_state not in {
            "FAILED",
            "OUT",
        }
        persisted_lks = r0.get("last_known_state")
        if persisted_lks is not None and str(persisted_lks):
            last_known_st: str | None = str(persisted_lks)
        elif rot_state in {"UNKNOWN", "REJECTED"}:
            fb = last_valid_state_by_key_eid.get((lvl, sc, eid))
            last_known_st = fb[1] if fb is not None else rot_state
        else:
            last_known_st = rot_state
        last_td_by_key[(lvl, sc)] = sec_max_dt
        steps[(lvl, sc)] = RotationStepState(
            state=rot_state,
            last_known_state=last_known_st,
            eval_age=int(r0.get("eval_age") or 0),
            market_age=int(r0.get("market_age") or 0),
            accepted_once=bool(r0.get("accepted_once") or False),
            out_neg_streak=int(r0.get("out_neg_streak") or 0),
            prev_mature_true=bool(r0.get("prev_mature_true") or False),
            rearm_ready=bool(r0.get("rearm_ready") or False),
            last_dq5=(
                float(r0["last_dq5"]) if r0.get("last_dq5") is not None else None
            ),
            formation_r=(
                float(r0["seed_benchmark_ret"])
                if r0.get("seed_benchmark_ret") is not None
                else None
            ),
            post_r=(
                float(r0["basket_benchmark_ret"])
                if r0.get("basket_benchmark_ret") is not None
                else None
            ),
            reason=None,
        )
        if not is_active:
            continue
        members = tuple(sorted(str(r["ts_code"]) for r in rows))
        weights = {
            str(r["ts_code"]): float(r.get("weight") or (1.0 / len(members)))
            for r in rows
        }
        b_prices = {
            str(r["ts_code"]): float(r["b_price"])
            for r in rows
            if r.get("b_price") is not None
        }
        p_prices = {
            str(r["ts_code"]): float(r["p_price"])
            for r in rows
            if r.get("p_price") is not None
        }
        if len(b_prices) != len(members) or len(p_prices) != len(members):
            continue
        sources = {
            str(r["ts_code"]): str(r.get("birth_price_source") or "OBSERVED")
            for r in rows
        }
        ages = {str(r["ts_code"]): int(r.get("suspend_quote_age") or 0) for r in rows}
        # 严格还原三留存集合已知态（None 表示出生时该集合存在未知成员）
        s0_known = all(r.get("in_s0_seed") is not None for r in rows)
        u0_known = all(r.get("in_u0_up") is not None for r in rows)
        h0_known = all(r.get("in_h0_strong") is not None for r in rows)
        s0 = frozenset(str(r["ts_code"]) for r in rows if r.get("in_s0_seed") is True)
        u0 = frozenset(str(r["ts_code"]) for r in rows if r.get("in_u0_up") is True)
        h0 = frozenset(str(r["ts_code"]) for r in rows if r.get("in_h0_strong") is True)
        baskets[(lvl, sc)] = FrozenBasketState(
            event_id=eid,
            sector_level=lvl,
            sector_code=sc,
            birth_date=r0["birth_date"],
            members=members,
            weights=weights,
            b_prices=b_prices,
            p_prices=p_prices,
            birth_price_sources=sources,
            birth_quote_ages=ages,
            s0_seed=s0,
            u0_up=u0,
            h0_strong=h0,
            s0_known=s0_known,
            u0_known=u0_known,
            h0_known=h0_known,
            has_suspended_birth_member=any(
                v == "MARKED_ESTIMATE" for v in sources.values()
            ),
        )
    return baskets, steps, global_max_dt, last_td_by_key


# ============================================================================
# 主入口：一次生成 sector_daily_metrics、r03_frozen_baskets 与 stock_loo_df
# ============================================================================


def build_sector_r03_and_loo(
    *,
    price_features_df: pl.DataFrame,
    cross_section_df: pl.DataFrame,
    sw_members_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    limit_commonality_df: pl.DataFrame | None = None,
    prior_baskets_df: pl.DataFrame | None = None,
    sector_levels: Sequence[str] = ("L1", "L2", "L3"),
    target_dates: Sequence[date] | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """执行申万 PIT L1/L2/L3 Native、逐股全相关日期真 LOO 与 R03 10 步 Rotation。

    返回:
    1. sector_daily_metrics_df（对齐 LAKE_TABLE_SCHEMAS['sector_daily_metrics']）
    2. r03_frozen_baskets_df（对齐 LAKE_TABLE_SCHEMAS['r03_frozen_baskets']）
    3. stock_loo_df（columns: trade_date, ts_code, sw_l2_loo_confirmed_raw,
       r03_support_sector_code, r03_support_level, r03_loo_qual_tier）
    """
    loo_schema = {
        "trade_date": pl.Date,
        "ts_code": pl.String,
        "sw_l2_loo_confirmed_raw": pl.Float64,
        "r03_support_sector_code": pl.String,
        "r03_support_level": pl.String,
        "r03_loo_qual_tier": pl.String,
    }
    sessions = _extract_open_sessions(trade_cal_df)
    if (
        price_features_df.is_empty()
        or cross_section_df.is_empty()
        or sw_members_df.is_empty()
        or not sessions
    ):
        return (
            sanitize_df(pl.DataFrame(), "sector_daily_metrics"),
            sanitize_df(pl.DataFrame(), "r03_frozen_baskets"),
            pl.DataFrame(schema=loo_schema),
        )

    sess_idx = {d: i for i, d in enumerate(sessions)}
    target_set = set(target_dates) if target_dates is not None else None

    # 合并 price_features 与 cross_section 构造每日逐股观察字典
    obs_by_day_sym: dict[date, dict[str, dict[str, Any]]] = defaultdict(dict)
    allowed_by_day: dict[date, set[str]] = defaultdict(set)

    pf_cols = [
        c
        for c in (
            "ts_code",
            "trade_date",
            "bar_state",
            "raw_amount",
            "hfq_close",
            "hfq_ma20",
            "ret1",
            "ret5",
            "ret20",
        )
        if c in price_features_df.columns
    ]
    for row in price_features_df.select(pf_cols).iter_rows(named=True):
        td = row["trade_date"]
        sym = str(row["ts_code"])
        hc = row.get("hfq_close")
        hm20 = row.get("hfq_ma20")
        above_ma20 = (
            bool(float(hc) > float(hm20))
            if row.get("bar_state") == "ACTUAL" and hc is not None and hm20 is not None
            else None
        )
        obs_by_day_sym[td][sym] = {
            "bar_state": str(row["bar_state"]) if row.get("bar_state") else None,
            "raw_amount": row.get("raw_amount"),
            "hfq_close": hc,
            "ret1": row.get("ret1"),
            "ret5": row.get("ret5"),
            "ret20": row.get("ret20"),
            "above_ma20": above_ma20,
            "is_seed": None,
            "rps20": None,
            "pe_ttm_pct5y": None,
        }

    cs_cols = [
        c
        for c in (
            "ts_code",
            "trade_date",
            "is_research_universe",
            "is_bj",
            "ma_bull",
            "rps20",
            "pe_ttm_pct5y",
            "exclusion_reason",
            "is_seed",
        )
        if c in cross_section_df.columns
    ]
    for row in cross_section_df.select(cs_cols).iter_rows(named=True):
        td = row["trade_date"]
        sym = str(row["ts_code"])
        if row.get("is_research_universe") is True and row.get("is_bj") is not True:
            allowed_by_day[td].add(sym)
        slot = obs_by_day_sym[td].setdefault(sym, {})
        slot["rps20"] = row.get("rps20")
        slot["pe_ttm_pct5y"] = row.get("pe_ttm_pct5y")
        if "is_seed" in row and row["is_seed"] is not None:
            slot["is_seed"] = bool(row["is_seed"])

    # 解析申万 PIT 区间表
    sw_intervals: list[
        tuple[str, date, date, dict[str, tuple[str | None, str | None]]]
    ] = []
    sw_cols = [
        c
        for c in (
            "ts_code",
            "in_date",
            "out_date",
            "l1_code",
            "l1_name",
            "l2_code",
            "l2_name",
            "l3_code",
            "l3_name",
        )
        if c in sw_members_df.columns
    ]
    open_end_sentinel = get_open_end_date_sentinel()
    for row in sw_members_df.select(sw_cols).iter_rows(named=True):
        in_d = row.get("in_date")
        if in_d is None:
            continue
        out_d = row.get("out_date") or open_end_sentinel
        lvl_map = {
            "L1": (
                str(row["l1_code"]) if row.get("l1_code") else None,
                str(row["l1_name"]) if row.get("l1_name") else None,
            ),
            "L2": (
                str(row["l2_code"]) if row.get("l2_code") else None,
                str(row["l2_name"]) if row.get("l2_name") else None,
            ),
            "L3": (
                str(row["l3_code"]) if row.get("l3_code") else None,
                str(row["l3_name"]) if row.get("l3_name") else None,
            ),
        }
        sw_intervals.append((str(row["ts_code"]), in_d, out_d, lvl_map))

    # 涨停共性映射（可选并入 sector_daily_metrics）
    comm_map: dict[tuple[date, str, str], dict[str, Any]] = {}
    if limit_commonality_df is not None and not limit_commonality_df.is_empty():
        for row in limit_commonality_df.iter_rows(named=True):
            comm_map[
                (row["trade_date"], str(row["sector_level"]), str(row["sector_code"]))
            ] = row

    all_dates = sorted(obs_by_day_sym.keys())

    # 阶段 1：每日每级 Native 原语 + 横截面中秩排名
    prims_by_day_lvl: dict[tuple[date, str], dict[str, SectorDayPrimitives]] = {}
    ranks_by_day_lvl: dict[
        tuple[date, str], dict[str, tuple[float | None, float | None]]
    ] = {}
    sector_members_by_day_lvl: dict[
        tuple[date, str], dict[str, tuple[str, list[str]]]
    ] = {}
    conflict_counts_by_day_lvl: dict[tuple[date, str], dict[str, int]] = {}

    has_univ_col = "is_research_universe" in cross_section_df.columns
    for td in all_dates:
        allowed = allowed_by_day.get(td, set())
        day_obs = obs_by_day_sym[td]
        for lvl in sector_levels:
            sec_map, _, conf_cnt = resolve_pit_sector_members_for_day(
                sw_intervals=sw_intervals,
                trade_date=td,
                sector_level=lvl,
                allowed_symbols=allowed if has_univ_col else None,
            )
            sector_members_by_day_lvl[(td, lvl)] = sec_map
            conflict_counts_by_day_lvl[(td, lvl)] = conf_cnt

            day_prims: dict[str, SectorDayPrimitives] = {}
            for sc, (sn, mems) in sec_map.items():
                day_prims[sc] = _compute_sector_primitives(
                    trade_date=td,
                    sector_level=lvl,
                    sector_code=sc,
                    sector_name=sn,
                    members=mems,
                    obs_by_sym=day_obs,
                    conflict_count=conf_cnt.get(sc, 0),
                )
            prims_by_day_lvl[(td, lvl)] = day_prims

            # P1-14：严格对齐 research/sector_native.py：仅 safety=="TRUE" 的板块纳入排名池并获排位
            rs5_pool = [
                p.rs5
                for p in day_prims.values()
                if p.safety["state"] == "TRUE" and p.rs5 is not None
            ]
            rs20_pool = [
                p.rs20
                for p in day_prims.values()
                if p.safety["state"] == "TRUE" and p.rs20 is not None
            ]
            day_ranks: dict[str, tuple[float | None, float | None]] = {}
            for sc, p in day_prims.items():
                if p.safety["state"] != "TRUE":
                    day_ranks[sc] = (None, None)
                    continue
                r5p = (
                    _midrank_percentile(rs5_pool, p.rs5) if p.rs5 is not None else None
                )
                r20p = (
                    _midrank_percentile(rs20_pool, p.rs20)
                    if p.rs20 is not None
                    else None
                )
                day_ranks[sc] = (r5p, r20p)
            ranks_by_day_lvl[(td, lvl)] = day_ranks

    # 阶段 2：三档资格 + 2 日滞后板块展示成熟度 + R03 10 步 Rotation + 逐股全相关日期真 LOO
    active_baskets, rot_steps, prior_max_dt, last_td_by_key = _restore_prior_baskets(
        prior_baskets_df
    )
    last_idx_by_key: dict[tuple[str, str], int] = {
        k: sess_idx[d] for k, d in last_td_by_key.items() if d in sess_idx
    }
    sector_disp_states: dict[tuple[str, str], _SectorDisplayState] = {}
    sector_disp_last_idx: dict[tuple[str, str], int] = {}
    disp_maturity_history: dict[tuple[date, str, str], str] = {}

    sector_records: list[dict[str, Any]] = []
    basket_records: list[dict[str, Any]] = []
    loo_records: list[dict[str, Any]] = []

    for td in all_dates:
        td_idx = sess_idx.get(td)
        prev1_td = sessions[td_idx - 1] if td_idx is not None and td_idx >= 1 else None
        prev3_td = (
            sessions[td_idx - SECTOR_DQ5_LOOKBACK_SESSIONS]
            if td_idx is not None and td_idx >= SECTOR_DQ5_LOOKBACK_SESSIONS
            else None
        )

        for lvl in sector_levels:
            day_prims = prims_by_day_lvl[(td, lvl)]
            day_ranks = ranks_by_day_lvl[(td, lvl)]
            day_conf = conflict_counts_by_day_lvl[(td, lvl)]
            prev1_prims = prims_by_day_lvl.get((prev1_td, lvl), {}) if prev1_td else {}
            prev1_conf = (
                conflict_counts_by_day_lvl.get((prev1_td, lvl), {}) if prev1_td else {}
            )
            prev3_prims = prims_by_day_lvl.get((prev3_td, lvl), {}) if prev3_td else {}
            prev3_ranks = ranks_by_day_lvl.get((prev3_td, lvl), {}) if prev3_td else {}
            prev3_conf = (
                conflict_counts_by_day_lvl.get((prev3_td, lvl), {}) if prev3_td else {}
            )

            for sc, prim in sorted(day_prims.items()):
                r5p, r20p = day_ranks[sc]
                # P0-09：dq5 严格按 3 官方会话差（rs5_pct(t) - rs5_pct(t-3)）计算，对齐 research/sector_native.py
                p3_r5p = prev3_ranks.get(sc, (None, None))[0]
                dq5 = (
                    (r5p - p3_r5p) if (r5p is not None and p3_r5p is not None) else None
                )

                # P0-09：bd1 / bd3 / md3 严格按 M_t ∩ M_u 共同成员交集重算
                bd1 = (
                    _common_member_delta(
                        members_t=prim.members,
                        obs_t=obs_by_day_sym[td],
                        members_u=prev1_prims[sc].members,
                        obs_u=obs_by_day_sym[prev1_td],
                        field="ret1",
                        conflict_count_t=day_conf.get(sc, 0),
                        conflict_count_u=prev1_conf.get(sc, 0),
                    )
                    if (prev1_td is not None and sc in prev1_prims)
                    else None
                )
                bd3 = (
                    _common_member_delta(
                        members_t=prim.members,
                        obs_t=obs_by_day_sym[td],
                        members_u=prev3_prims[sc].members,
                        obs_u=obs_by_day_sym[prev3_td],
                        field="ret1",
                        conflict_count_t=day_conf.get(sc, 0),
                        conflict_count_u=prev3_conf.get(sc, 0),
                    )
                    if (prev3_td is not None and sc in prev3_prims)
                    else None
                )
                md3 = (
                    _common_member_delta(
                        members_t=prim.members,
                        obs_t=obs_by_day_sym[td],
                        members_u=prev3_prims[sc].members,
                        obs_u=obs_by_day_sym[prev3_td],
                        field="above_ma20",
                        conflict_count_t=day_conf.get(sc, 0),
                        conflict_count_u=prev3_conf.get(sc, 0),
                    )
                    if (prev3_td is not None and sc in prev3_prims)
                    else None
                )

                qual = evaluate_three_tier_qualification(
                    prim=prim,
                    rs5_pct=r5p,
                    rs20_pct=r20p,
                    dq5=dq5,
                    breadth_delta3=bd3,
                    ma20_delta3=md3,
                )
                qual_tier = qual["qual_tier"]

                # P2-08：按 §10.2 维护板块 2 日滞后展示成熟度，供 Rotation OUT 绑定 t-1 已接受态
                key = (lvl, sc)
                prev_disp_idx = sector_disp_last_idx.get(key)
                disp_gap = (
                    max(1, td_idx - prev_disp_idx)
                    if (td_idx is not None and prev_disp_idx is not None)
                    else 1
                )
                cur_disp = _advance_sector_display_maturity(
                    qual=qual,
                    dq5=dq5,
                    prev=sector_disp_states.get(key),
                    session_gap=disp_gap,
                )
                sector_disp_states[key] = cur_disp
                if td_idx is not None:
                    sector_disp_last_idx[key] = td_idx
                disp_maturity_history[(td, lvl, sc)] = cur_disp.display_maturity

                # P0-12 断点续算保护：
                # - 已在 prior_baskets_df 覆盖至 last_td_pre 的板块：td <= last_td_pre 仅回填展示态历史；
                # - 若某板块在 prior_max_dt 之前已终态或停止落盘（last_td_pre < td <= prior_max_dt），
                #   无论 rearm_ready 为 False 还是 True，均须逐日精确回放至 prior_max_dt（含可能的重燃建篮与 market_age 推进），
                #   确保与全量连续运行 100% 逐字段等价；从未入过 prior_baskets_df 的板块在 td <= prior_max_dt 跳过。
                if prior_max_dt is not None and td <= prior_max_dt:
                    last_td_pre = last_td_by_key.get(key)
                    if last_td_pre is None or td <= last_td_pre:
                        continue
                    prev_st_pre = rot_steps.get(key)
                    prev_idx_pre = last_idx_by_key.get(key)
                    gap_pre = (
                        max(1, td_idx - prev_idx_pre)
                        if (td_idx is not None and prev_idx_pre is not None)
                        else 1
                    )
                    t_m1_pre = (
                        disp_maturity_history.get((prev1_td, lvl, sc))
                        if prev1_td is not None
                        else None
                    )
                    cur_bk_pre = active_baskets.get(key)
                    if cur_bk_pre is not None:
                        bm_pre = evaluate_r03_basket_followup(
                            basket=cur_bk_pre,
                            u_date=td,
                            prev_date=prev1_td,
                            sessions=sessions,
                            sess_idx=sess_idx,
                            obs_by_day_sym=obs_by_day_sym,
                            breadth_delta1=bd1,
                            top1_concentration=prim.top1_concentration,
                        )
                        replayed = step_r03_rotation_10step(
                            prev_step=prev_st_pre,
                            has_active_basket=True,
                            t_minus_1_qual_tier=t_m1_pre,
                            dq5=dq5,
                            breadth_delta1=bd1,
                            basket_metrics=bm_pre,
                            session_gap=gap_pre,
                        )
                        if replayed.state in {"FAILED", "OUT"}:
                            active_baskets.pop(key, None)
                    else:
                        replayed = step_r03_rotation_10step(
                            prev_step=prev_st_pre,
                            has_active_basket=False,
                            t_minus_1_qual_tier=t_m1_pre,
                            dq5=dq5,
                            breadth_delta1=bd1,
                            basket_metrics=None,
                            session_gap=gap_pre,
                        )
                        if replayed.state == "PULSE" and prev1_td is not None:
                            prev_mems_p = sector_members_by_day_lvl.get(
                                (prev1_td, lvl), {}
                            ).get(sc, (sc, []))[1]
                            eid_p = f"R03_{lvl}_{sc}_{td.strftime('%Y%m%d')}"
                            nb_p, _ = create_r03_frozen_basket(
                                event_id=eid_p,
                                sector_level=lvl,
                                sector_code=sc,
                                t0_date=td,
                                t0_minus_1_date=prev1_td,
                                members_t0_minus_1=prev_mems_p,
                                sessions=sessions,
                                sess_idx=sess_idx,
                                obs_by_day_sym=obs_by_day_sym,
                            )
                            if nb_p is not None:
                                active_baskets[key] = nb_p
                            else:
                                replayed = RotationStepState(
                                    state="UNKNOWN",
                                    last_known_state=prev_st_pre.last_known_state
                                    if prev_st_pre
                                    else None,
                                    eval_age=prev_st_pre.eval_age if prev_st_pre else 0,
                                    market_age=(prev_st_pre.market_age + gap_pre)
                                    if prev_st_pre
                                    else 0,
                                    accepted_once=bool(
                                        prev_st_pre.accepted_once
                                        if prev_st_pre
                                        else False
                                    ),
                                    out_neg_streak=0,
                                    prev_mature_true=False,
                                    rearm_ready=bool(
                                        prev_st_pre.rearm_ready if prev_st_pre else True
                                    ),
                                    last_dq5=None,
                                    formation_r=None,
                                    post_r=None,
                                    reason="BIRTH_BASKET_CREATION_FAILED",
                                )
                    rot_steps[key] = replayed
                    last_td_by_key[key] = td
                    if td_idx is not None:
                        last_idx_by_key[key] = td_idx
                    continue

                # R03 10 步 Rotation（精确计算真实 session_gap，防止跨缺口误判 OUT / REACCELERATING）
                cur_basket = active_baskets.get(key)
                prev_step = rot_steps.get(key)
                prev_pushed_idx = last_idx_by_key.get(key)
                sess_gap = (
                    max(1, td_idx - prev_pushed_idx)
                    if (td_idx is not None and prev_pushed_idx is not None)
                    else 1
                )
                t_m1_tier = (
                    disp_maturity_history.get((prev1_td, lvl, sc))
                    if prev1_td is not None
                    else None
                )

                if cur_basket is not None:
                    b_metrics = evaluate_r03_basket_followup(
                        basket=cur_basket,
                        u_date=td,
                        prev_date=prev1_td,
                        sessions=sessions,
                        sess_idx=sess_idx,
                        obs_by_day_sym=obs_by_day_sym,
                        breadth_delta1=bd1,
                        top1_concentration=prim.top1_concentration,
                    )
                    next_step = step_r03_rotation_10step(
                        prev_step=prev_step,
                        has_active_basket=True,
                        t_minus_1_qual_tier=t_m1_tier,
                        dq5=dq5,
                        breadth_delta1=bd1,
                        basket_metrics=b_metrics,
                        session_gap=sess_gap,
                    )
                    if next_step.state in {"FAILED", "OUT"}:
                        active_baskets.pop(key, None)
                        emit_basket: FrozenBasketState | None = cur_basket
                        emit_active = False
                    else:
                        emit_basket = cur_basket
                        emit_active = True
                else:
                    next_step = step_r03_rotation_10step(
                        prev_step=prev_step,
                        has_active_basket=False,
                        t_minus_1_qual_tier=t_m1_tier,
                        dq5=dq5,
                        breadth_delta1=bd1,
                        basket_metrics=None,
                        session_gap=sess_gap,
                    )
                    emit_basket = None
                    emit_active = False
                    if next_step.state == "PULSE" and prev1_td is not None:
                        prev_mems = sector_members_by_day_lvl.get(
                            (prev1_td, lvl), {}
                        ).get(sc, (sc, []))[1]
                        eid = f"R03_{lvl}_{sc}_{td.strftime('%Y%m%d')}"
                        new_basket, _ = create_r03_frozen_basket(
                            event_id=eid,
                            sector_level=lvl,
                            sector_code=sc,
                            t0_date=td,
                            t0_minus_1_date=prev1_td,
                            members_t0_minus_1=prev_mems,
                            sessions=sessions,
                            sess_idx=sess_idx,
                            obs_by_day_sym=obs_by_day_sym,
                        )
                        if new_basket is not None:
                            active_baskets[key] = new_basket
                            emit_basket = new_basket
                            emit_active = True
                        else:
                            # P2-08：建篮失败不抹零前态历史计数，亦不强行改写 rearm_ready
                            next_step = RotationStepState(
                                state="UNKNOWN",
                                last_known_state=prev_step.last_known_state
                                if prev_step
                                else None,
                                eval_age=prev_step.eval_age if prev_step else 0,
                                market_age=(prev_step.market_age + sess_gap)
                                if prev_step
                                else 0,
                                accepted_once=bool(
                                    prev_step.accepted_once if prev_step else False
                                ),
                                out_neg_streak=0,
                                prev_mature_true=False,
                                rearm_ready=bool(
                                    prev_step.rearm_ready if prev_step else True
                                ),
                                last_dq5=None,
                                formation_r=None,
                                post_r=None,
                                reason="BIRTH_BASKET_CREATION_FAILED",
                            )

                rot_steps[key] = next_step
                if td_idx is not None:
                    last_idx_by_key[key] = td_idx

                if target_set is None or td in target_set:
                    if emit_basket is not None:
                        for m_sym in emit_basket.members:
                            basket_records.append(
                                {
                                    "trade_date": td,
                                    "event_id": emit_basket.event_id,
                                    "sector_level": lvl,
                                    "sector_code": sc,
                                    "ts_code": m_sym,
                                    "birth_date": emit_basket.birth_date,
                                    "birth_price_source": emit_basket.birth_price_sources[
                                        m_sym
                                    ],
                                    "suspend_quote_age": emit_basket.birth_quote_ages[
                                        m_sym
                                    ],
                                    "weight": emit_basket.weights[m_sym],
                                    "b_price": emit_basket.b_prices[m_sym],
                                    "p_price": emit_basket.p_prices[m_sym],
                                    "in_s0_seed": (m_sym in emit_basket.s0_seed)
                                    if emit_basket.s0_known
                                    else None,
                                    "in_u0_up": (m_sym in emit_basket.u0_up)
                                    if emit_basket.u0_known
                                    else None,
                                    "in_h0_strong": (m_sym in emit_basket.h0_strong)
                                    if emit_basket.h0_known
                                    else None,
                                    "seed_benchmark_ret": next_step.formation_r,
                                    "basket_benchmark_ret": next_step.post_r,
                                    "is_event_active": emit_active,
                                    "rotation_state": next_step.state,
                                    "last_known_state": next_step.last_known_state,
                                    "eval_age": next_step.eval_age,
                                    "market_age": next_step.market_age,
                                    "accepted_once": next_step.accepted_once,
                                    "out_neg_streak": next_step.out_neg_streak,
                                    "prev_mature_true": next_step.prev_mature_true,
                                    "rearm_ready": next_step.rearm_ready,
                                    "last_dq5": next_step.last_dq5,
                                }
                            )

                    cm = comm_map.get((td, lvl, sc), {})
                    sector_records.append(
                        {
                            "trade_date": td,
                            "sector_level": lvl,
                            "sector_code": sc,
                            "sector_name": prim.sector_name,
                            "member_count": prim.member_count,
                            "active_count": prim.active_count,
                            "rs5_pct": r5p,
                            "rs20_pct": r20p,
                            "breadth": prim.breadth,
                            "ma20_width": prim.ma20_width,
                            "top1_concentration": prim.top1_concentration,
                            "wilson_lower": prim.wilson_lower,
                            "qual_tier": qual_tier,
                            "rotation_state": next_step.state,
                            "has_suspended_birth_member": bool(
                                emit_basket.has_suspended_birth_member
                                if emit_basket is not None
                                else False
                            ),
                            "overlap_score": prim.overlap_score,
                            "overlap_conflict_count": prim.overlap_conflict_count,
                            "limit_up_count": cm.get("limit_up_count"),
                            "limit_up_count_ex_st": cm.get("limit_up_count_ex_st"),
                            "expected_limit_up": cm.get("expected_limit_up"),
                            "excess_limit_up": cm.get("excess_limit_up"),
                            "expected_limit_up_ex_st": cm.get(
                                "expected_limit_up_ex_st"
                            ),
                            "excess_limit_up_ex_st": cm.get("excess_limit_up_ex_st"),
                            "commonality_lift": cm.get("commonality_lift"),
                            "commonality_lift_ex_st": cm.get("commonality_lift_ex_st"),
                            "evolution_status": cm.get("evolution_status"),
                            "evolution_continued": cm.get("evolution_continued"),
                            "evolution_added": cm.get("evolution_added"),
                            "evolution_left": cm.get("evolution_left"),
                            "evolution_migrated_in": cm.get("evolution_migrated_in"),
                            "evolution_migrated_out": cm.get("evolution_migrated_out"),
                            "evolution_streak_days": cm.get("evolution_streak_days"),
                            "evolution_continued_ex_st": cm.get(
                                "evolution_continued_ex_st"
                            ),
                            "evolution_added_ex_st": cm.get("evolution_added_ex_st"),
                            "evolution_left_ex_st": cm.get("evolution_left_ex_st"),
                            "evolution_migrated_in_ex_st": cm.get(
                                "evolution_migrated_in_ex_st"
                            ),
                            "evolution_migrated_out_ex_st": cm.get(
                                "evolution_migrated_out_ex_st"
                            ),
                            "evolution_streak_days_ex_st": cm.get(
                                "evolution_streak_days_ex_st"
                            ),
                            "moneyflow_net_yuan": None,
                            "median_pe_ttm_pct5y": prim.median_pe_ttm_pct5y,
                        }
                    )

        # 阶段 3：针对 L2 主战层计算逐股全相关日期（T / T-3）真 LOO（含跨行业调仓剔竞争行业与 safety 过滤）
        if "L2" in sector_levels and (target_set is None or td in target_set):
            l2_prims = prims_by_day_lvl[(td, "L2")]
            l2_mems = sector_members_by_day_lvl[(td, "L2")]
            l2_conf = conflict_counts_by_day_lvl[(td, "L2")]

            p3_l2_prims = prims_by_day_lvl.get((prev3_td, "L2"), {}) if prev3_td else {}
            p3_l2_mems = (
                sector_members_by_day_lvl.get((prev3_td, "L2"), {}) if prev3_td else {}
            )
            p3_l2_conf = (
                conflict_counts_by_day_lvl.get((prev3_td, "L2"), {}) if prev3_td else {}
            )
            # 建立 T-3 反向归属映射，处理跨行业调仓时竞争行业同步剔除 sym
            p3_sym_to_sec: dict[str, str] = {}
            for p3_sc, (_, p3_ms) in p3_l2_mems.items():
                for m_s in p3_ms:
                    p3_sym_to_sec[m_s] = p3_sc

            # 排名池严格仅收录 safety=="TRUE" 的合格竞争行业
            other_rs5_t = {
                sc_i: [
                    p.rs5
                    for sc_j, p in l2_prims.items()
                    if sc_j != sc_i
                    and p.safety["state"] == "TRUE"
                    and p.rs5 is not None
                ]
                for sc_i in l2_prims
            }
            other_rs20_t = {
                sc_i: [
                    p.rs20
                    for sc_j, p in l2_prims.items()
                    if sc_j != sc_i
                    and p.safety["state"] == "TRUE"
                    and p.rs20 is not None
                ]
                for sc_i in l2_prims
            }
            p3_safe_rs5_by_sc = {
                sc_j: p.rs5
                for sc_j, p in p3_l2_prims.items()
                if p.safety["state"] == "TRUE" and p.rs5 is not None
            }

            for sc, (sn, mems) in sorted(l2_mems.items()):
                for sym in mems:
                    # T 日剔除 sym
                    loo_t = _compute_sector_primitives(
                        trade_date=td,
                        sector_level="L2",
                        sector_code=sc,
                        sector_name=sn,
                        members=mems,
                        obs_by_sym=obs_by_day_sym[td],
                        conflict_count=l2_conf.get(sc, 0),
                        exclude_symbol=sym,
                    )
                    if loo_t.safety["state"] == "TRUE":
                        loo_r5p = (
                            _midrank_percentile(
                                other_rs5_t[sc] + [loo_t.rs5], loo_t.rs5
                            )
                            if loo_t.rs5 is not None
                            else None
                        )
                        loo_r20p = (
                            _midrank_percentile(
                                other_rs20_t[sc] + [loo_t.rs20], loo_t.rs20
                            )
                            if loo_t.rs20 is not None
                            else None
                        )
                    else:
                        loo_r5p = None
                        loo_r20p = None

                    # P0-09 & P1-14：T-3 日全相关行业同步剔除 sym 重算 rs5_pct -> dq5（3 会话差）
                    loo_dq5: float | None = None
                    if (
                        prev3_td is not None
                        and sc in p3_l2_mems
                        and loo_r5p is not None
                    ):
                        p3_sn, p3_m = p3_l2_mems[sc]
                        p3_owner = p3_sym_to_sec.get(sym)
                        if p3_owner == sc:
                            loo_p3 = _compute_sector_primitives(
                                trade_date=prev3_td,
                                sector_level="L2",
                                sector_code=sc,
                                sector_name=p3_sn,
                                members=p3_m,
                                obs_by_sym=obs_by_day_sym[prev3_td],
                                conflict_count=p3_l2_conf.get(sc, 0),
                                exclude_symbol=sym,
                            )
                            peer_p3_rs5 = [
                                v for k_j, v in p3_safe_rs5_by_sc.items() if k_j != sc
                            ]
                        elif p3_owner is not None and p3_owner in p3_l2_mems:
                            # 跨行业调仓：T-3 日 sym 属于竞争行业 p3_owner，必须从竞争行业剔除 sym 重算竞争池
                            loo_p3 = p3_l2_prims[sc]
                            comp_sn, comp_m = p3_l2_mems[p3_owner]
                            comp_loo = _compute_sector_primitives(
                                trade_date=prev3_td,
                                sector_level="L2",
                                sector_code=p3_owner,
                                sector_name=comp_sn,
                                members=comp_m,
                                obs_by_sym=obs_by_day_sym[prev3_td],
                                conflict_count=p3_l2_conf.get(p3_owner, 0),
                                exclude_symbol=sym,
                            )
                            peer_p3_rs5 = [
                                v
                                for k_j, v in p3_safe_rs5_by_sc.items()
                                if k_j != sc and k_j != p3_owner
                            ]
                            if (
                                comp_loo.safety["state"] == "TRUE"
                                and comp_loo.rs5 is not None
                            ):
                                peer_p3_rs5.append(comp_loo.rs5)
                        else:
                            loo_p3 = p3_l2_prims[sc]
                            peer_p3_rs5 = [
                                v for k_j, v in p3_safe_rs5_by_sc.items() if k_j != sc
                            ]

                        if loo_p3.safety["state"] == "TRUE" and loo_p3.rs5 is not None:
                            loo_p3_r5p = _midrank_percentile(
                                peer_p3_rs5 + [loo_p3.rs5], loo_p3.rs5
                            )
                            if loo_p3_r5p is not None:
                                loo_dq5 = loo_r5p - loo_p3_r5p

                    # T-3 日在 (M_t \ {sym}) ∩ (M_{t-3} \ {sym}) 共同成员交集上重算 bd3 / md3
                    loo_bd3: float | None = None
                    loo_md3: float | None = None
                    if prev3_td is not None and sc in p3_l2_mems:
                        _, p3_m = p3_l2_mems[sc]
                        loo_bd3 = _common_member_delta(
                            members_t=mems,
                            obs_t=obs_by_day_sym[td],
                            members_u=p3_m,
                            obs_u=obs_by_day_sym[prev3_td],
                            field="ret1",
                            conflict_count_t=l2_conf.get(sc, 0),
                            conflict_count_u=p3_l2_conf.get(sc, 0),
                            exclude_symbol=sym,
                        )
                        loo_md3 = _common_member_delta(
                            members_t=mems,
                            obs_t=obs_by_day_sym[td],
                            members_u=p3_m,
                            obs_u=obs_by_day_sym[prev3_td],
                            field="above_ma20",
                            conflict_count_t=l2_conf.get(sc, 0),
                            conflict_count_u=p3_l2_conf.get(sc, 0),
                            exclude_symbol=sym,
                        )

                    loo_qual = evaluate_three_tier_qualification(
                        prim=loo_t,
                        rs5_pct=loo_r5p,
                        rs20_pct=loo_r20p,
                        dq5=loo_dq5,
                        breadth_delta3=loo_bd3,
                        ma20_delta3=loo_md3,
                    )
                    conf_st = loo_qual["confirmed_raw"]["state"]
                    conf_raw_f = (
                        1.0
                        if conf_st == "TRUE"
                        else 0.0
                        if conf_st == "FALSE"
                        else None
                    )
                    loo_records.append(
                        {
                            "trade_date": td,
                            "ts_code": sym,
                            "sw_l2_loo_confirmed_raw": conf_raw_f,
                            "r03_support_sector_code": sc,
                            "r03_support_level": "L2",
                            "r03_loo_qual_tier": loo_qual["qual_tier"],
                        }
                    )

    sector_df = sanitize_df(
        pl.DataFrame(sector_records, infer_schema_length=None)
        if sector_records
        else pl.DataFrame(),
        "sector_daily_metrics",
    )
    baskets_df = sanitize_df(
        pl.DataFrame(basket_records, infer_schema_length=None)
        if basket_records
        else pl.DataFrame(),
        "r03_frozen_baskets",
    )
    loo_df = (
        pl.DataFrame(loo_records, schema=loo_schema)
        if loo_records
        else pl.DataFrame(schema=loo_schema)
    )
    return sector_df, baskets_df, loo_df


__all__ = [
    "FrozenBasketState",
    "MAX_SUSPENSION_QUOTE_AGE",
    "RotationStepState",
    "SectorDayPrimitives",
    "build_sector_r03_and_loo",
    "compute_wilson_gate",
    "create_r03_frozen_basket",
    "evaluate_r03_basket_followup",
    "evaluate_three_tier_qualification",
    "resolve_pit_sector_members_for_day",
    "step_r03_rotation_10step",
]
