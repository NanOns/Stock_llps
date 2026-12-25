"""Tushare Pro V2 Radar 事件与 Near-Miss 近阈值解释纯计算模块。

从 risk_priority_engine.py 拆出保持单文件职责清晰且远离 3,000 行上限：
- Near-Miss：硬门全通 + 恰 1 个软谓词失败且 distance <= tolerance，精确 Fraction 排序；
- Radar：9 级主展示优先序 + 4 项注记，支持看板独立板块 <= 15、独立个股 <= 30 配额截断。
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date
from fractions import Fraction
from typing import TYPE_CHECKING, Any, Sequence

from stock_a.pro_v2.compute.d0_engine import D0_SCENARIOS
from stock_a.pro_v2.compute.d2_lifecycle_engine import D2EpisodeState
from stock_a.pro_v2.compute.thresholds import (
    OVERVIEW_MAX_RADAR_SECTORS,
    OVERVIEW_MAX_RADAR_STOCKS,
)

if TYPE_CHECKING:
    from stock_a.pro_v2.compute.risk_priority_engine import (
        ExposureResult,
        PriorityResult,
        StockRiskResult,
    )

RADAR_CONTRACT = "PRO_V2_RADAR_EVENTS_R1"
NEAR_MISS_CONTRACT = "PRO_V2_NEAR_MISS_R1"
RISK_LEVELS: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH", "EXTREME")
RISK_RANKS: dict[str, int] = {lvl: idx for idx, lvl in enumerate(RISK_LEVELS)}

RADAR_PRIMARY_PRIORITY: tuple[str, ...] = (
    "INVALIDATED",
    "EXPIRED",
    "EXITED",
    "WEAKENED",
    "UPGRADED",
    "REENTERED",
    "FIRST_ENROLLED",
    "RISK_WORSENED",
    "RISK_IMPROVED",
)
NEAR_MISS_TOLERANCES: dict[str, Fraction] = {
    "clv": Fraction(5, 100),
    "amr_lower": Fraction(1, 10),
    "amr_upper": Fraction(1, 10),
    "rps_pp": Fraction(1, 1),
    "pb_drawdown_lower": Fraction(1, 100),
    "pb_drawdown_upper": Fraction(1, 100),
    "pb_contraction": Fraction(5, 100),
}
BREAKOUT_ATR_TOLERANCE_FACTOR = Fraction(1, 10)


@dataclass(frozen=True)
class RadarEventRecord:
    trade_date: date
    entity_type: str  # STOCK / SECTOR
    entity_id: str
    event_type: str
    episode_id: str | None
    event_id: str | None
    scenario: str
    is_primary_event: bool
    priority_group: int  # 0=RANKABLE, 1=EXCLUDED, 2=UNKNOWN
    priority_rank: int | None
    why_now: str
    waiting_for: str
    invalid_if: str
    annotations: tuple[str, ...]
    risk_level: str | None
    risk_lower_bound: str | None
    risk_upper_bound: str | None
    risk_primary_reason: str | None
    exposure_flags: tuple[str, ...]
    exposure_quality: str
    priority_sort_key: tuple[Any, ...] | None = None


@dataclass(frozen=True)
class SoftPredicateCheck:
    predicate_id: str
    soft_kind: str
    actual: Fraction | None
    threshold: Fraction | None
    operator: str  # ">=", ">", "<=", "<"
    atr_today: Fraction | None = None


@dataclass(frozen=True)
class NearMissPathInput:
    trade_date: date
    ts_code: str
    scenario: str
    path_id: str
    parent_episode_id: str | None
    peak_id: str | None
    common_safety_gates: tuple[str, ...]
    hard_gates: tuple[str, ...]
    raw_matched: str  # TRUE / FALSE / UNKNOWN
    soft_predicates: tuple[SoftPredicateCheck, ...]
    emergence_rank: int | None
    rps5_delta3_pp: Fraction | None


@dataclass(frozen=True)
class NearMissRecord:
    trade_date: date
    ts_code: str
    scenario: str
    path_id: str
    parent_episode_id: str | None
    peak_id: str | None
    failed_predicate_id: str
    soft_kind: str
    actual_value: Fraction
    threshold_value: Fraction
    operator: str
    distance: Fraction
    tolerance: Fraction
    normalized_distance: Fraction
    emergence_rank: int
    rps5_delta3_pp: Fraction | None
    sort_key: tuple[Any, ...]


def evaluate_near_miss_paths(
    paths: Sequence[NearMissPathInput],
) -> list[NearMissRecord]:
    """按 §11.7 评估具名场景路径 Near-Miss：硬门全通、恰 1 个软谓词失败且 distance <= tolerance。"""
    records: list[NearMissRecord] = []
    scen_order = {name: idx for idx, name in enumerate(D0_SCENARIOS)}
    for p in paths:
        if p.scenario not in scen_order or p.raw_matched != "FALSE":
            continue
        if any(g != "TRUE" for g in p.common_safety_gates) or any(
            g != "TRUE" for g in p.hard_gates
        ):
            continue
        deduped: list[SoftPredicateCheck] = []
        seen: set[str] = set()
        for sp in p.soft_predicates:
            if sp.predicate_id not in seen:
                seen.add(sp.predicate_id)
                deduped.append(sp)
        if not deduped:
            continue
        incomplete = False
        failed: list[
            tuple[SoftPredicateCheck, Fraction, Fraction, Fraction, Fraction]
        ] = []
        for sp in deduped:
            if sp.soft_kind in NEAR_MISS_TOLERANCES:
                tol: Fraction | None = NEAR_MISS_TOLERANCES[sp.soft_kind]
            elif sp.soft_kind == "breakout_price":
                tol = (
                    BREAKOUT_ATR_TOLERANCE_FACTOR * sp.atr_today
                    if (sp.atr_today is not None and sp.atr_today > 0)
                    else None
                )
            else:
                raise ValueError(f"未注册软谓词类型: {sp.soft_kind!r}")
            if tol is None or sp.actual is None or sp.threshold is None:
                incomplete = True
                break
            if sp.operator == ">=":
                ok = sp.actual >= sp.threshold
                dist = Fraction(0) if ok else sp.threshold - sp.actual
            elif sp.operator == ">":
                ok = sp.actual > sp.threshold
                dist = Fraction(0) if ok else sp.threshold - sp.actual
            elif sp.operator == "<=":
                ok = sp.actual <= sp.threshold
                dist = Fraction(0) if ok else sp.actual - sp.threshold
            elif sp.operator == "<":
                ok = sp.actual < sp.threshold
                dist = Fraction(0) if ok else sp.actual - sp.threshold
            else:
                raise ValueError(f"不支持比较运算符: {sp.operator!r}")
            if not ok:
                failed.append((sp, sp.actual, sp.threshold, dist, tol))
        if incomplete or len(failed) != 1:
            continue
        sp, act, thr, dist, tol = failed[0]
        if dist > tol:
            continue
        norm_dist = dist / tol
        e_rk = p.emergence_rank if p.emergence_rank is not None else -1
        d3 = p.rps5_delta3_pp if p.rps5_delta3_pp is not None else Fraction(-1000)
        s_key = (
            norm_dist,
            scen_order[p.scenario],
            -e_rk,
            -d3,
            p.ts_code,
            p.parent_episode_id or "",
            p.peak_id or "",
            p.path_id,
        )
        records.append(
            NearMissRecord(
                trade_date=p.trade_date,
                ts_code=p.ts_code,
                scenario=p.scenario,
                path_id=p.path_id,
                parent_episode_id=p.parent_episode_id,
                peak_id=p.peak_id,
                failed_predicate_id=sp.predicate_id,
                soft_kind=sp.soft_kind,
                actual_value=act,
                threshold_value=thr,
                operator=sp.operator,
                distance=dist,
                tolerance=tol,
                normalized_distance=norm_dist,
                emergence_rank=e_rk,
                rps5_delta3_pp=p.rps5_delta3_pp,
                sort_key=s_key,
            )
        )
    records.sort(key=lambda r: r.sort_key)
    return records


def _radar_texts(
    event_type: str,
    scenario: str,
    display_maturity: str,
    curr_risk: StockRiskResult | None,
    prior_risk: StockRiskResult | None,
) -> tuple[str, str, str]:
    if event_type == "INVALIDATED":
        return (
            f"当前episode({scenario})触发冻结失效线或关联支撑硬破坏。",
            "终态已失效，等待后续合法新事件重新入组。",
            "已触发硬失效终态。",
        )
    if event_type == "EXPIRED":
        return (
            f"当前episode({scenario})连续无已证改善达到到期上限。",
            "已到期退出，等待新上升沿或新正式事件重入。",
            "已触发到期退出终态。",
        )
    if event_type == "EXITED":
        return (
            f"当前episode({scenario})连续降级达到退出条件。",
            "已正常退出，等待后续新匹配重新入组。",
            "已触发正常退出终态。",
        )
    if event_type == "WEAKENED":
        return (
            f"当前episode({scenario})成熟度确认下调至{display_maturity}。",
            "等待价格重回均线/支撑或指标恢复改善。",
            "若跌破冻结失效线或继续降级至NONE则退出。",
        )
    if event_type == "UPGRADED":
        return (
            f"当前episode({scenario})成熟度升级至{display_maturity}。",
            "观察量价延续及关联支撑确认/接受。",
            "若跌破冻结失效线或关联支撑硬破坏则失效。",
        )
    if event_type == "REENTERED":
        return (
            f"已证退出后出现新合格信号({scenario})，建立带父谱系的新episode。",
            "等待后续会话量价与结构进一步确认。",
            "若跌破新冻结失效线或关联支撑硬破坏则失效。",
        )
    if event_type == "FIRST_ENROLLED":
        return (
            f"首次由无匹配转为合格({scenario})并建立episode。",
            "等待后续会话推进结构确认与改善验证。",
            "若跌破冻结失效线或持续无改善到期则退出。",
        )
    if event_type == "RISK_WORSENED":
        p_lvl = prior_risk.level if prior_risk else "UNKNOWN"
        c_lvl = curr_risk.level if curr_risk else "UNKNOWN"
        return (
            f"同规则可比条件下风险由{p_lvl}升至{c_lvl}。",
            "等待价格损伤修复或extension回落。",
            "若触发当前episode失效或关联支撑硬破坏则风险升至EXTREME。",
        )
    if event_type == "RISK_IMPROVED":
        p_lvl = prior_risk.level if prior_risk else "UNKNOWN"
        c_lvl = curr_risk.level if curr_risk else "UNKNOWN"
        return (
            f"同规则可比条件下风险由{p_lvl}降至{c_lvl}。",
            "维持当前结构与风险控制。",
            "若再出现价格损伤、高extension或支撑轻破则风险回升。",
        )
    return ("研究状态发生变化。", "继续按日历会话观察。", "若触发失效条件则终止。")


def generate_stock_radar_events_for_day(
    *,
    trade_date: date,
    ts_code: str,
    all_current_states: Sequence[D2EpisodeState],
    primary_state: D2EpisodeState | None,
    prior_primary_id: str | None,
    current_primary_id: str | None,
    current_risk: StockRiskResult,
    prior_risk: StockRiskResult | None,
    exposure: ExposureResult,
    priority_result: PriorityResult,
    priority_rank: int | None,
    is_first_observation: bool,
) -> list[RadarEventRecord]:
    annotations: list[str] = []
    if is_first_observation:
        annotations.append("FIRST_OBSERVED")
    if (
        not is_first_observation
        and prior_primary_id is not None
        and current_primary_id is not None
        and prior_primary_id != current_primary_id
    ):
        annotations.append("SELECTION_CHANGED")
    if (
        not is_first_observation
        and "SELECTION_CHANGED" not in annotations
        and prior_risk is not None
        and prior_risk.quality == "UNKNOWN_DATA"
        and current_risk.quality == "OBSERVED"
    ):
        annotations.append("BECAME_KNOWN")
    ann_tuple = tuple(dict.fromkeys(annotations))

    p_group = (
        0
        if priority_result.status == "RANKABLE"
        else 1
        if priority_result.status == "EXCLUDED"
        else 2
    )
    order_map = {name: idx for idx, name in enumerate(RADAR_PRIMARY_PRIORITY)}
    raw_events: list[RadarEventRecord] = []
    seen: set[tuple[str | None, str]] = set()

    for st in all_current_states:
        trs = list(st.transitions)
        if st.exit_date == trade_date and st.termination_reason in {
            "INVALIDATED",
            "EXPIRED",
            "EXITED",
        }:
            if st.termination_reason not in trs:
                trs.append(st.termination_reason)
        for tr in trs:
            if tr not in order_map:
                continue
            if (
                tr == "FIRST_ENROLLED"
                and is_first_observation
                and st.episode_class != "FORMAL"
            ):
                continue
            key = (st.episode_id, tr)
            if key in seen:
                continue
            seen.add(key)
            why, wait, inv = _radar_texts(
                tr, st.scenario, st.display_maturity, current_risk, prior_risk
            )
            raw_events.append(
                RadarEventRecord(
                    trade_date=trade_date,
                    entity_type="STOCK",
                    entity_id=ts_code,
                    event_type=tr,
                    episode_id=st.episode_id,
                    event_id=st.event_id,
                    scenario=st.scenario,
                    is_primary_event=False,
                    priority_group=p_group,
                    priority_rank=priority_rank,
                    why_now=why,
                    waiting_for=wait,
                    invalid_if=inv,
                    annotations=ann_tuple,
                    risk_level=current_risk.level,
                    risk_lower_bound=current_risk.lower_bound,
                    risk_upper_bound=current_risk.upper_bound,
                    risk_primary_reason=current_risk.primary_reason,
                    exposure_flags=exposure.confirmed_flags,
                    exposure_quality=exposure.quality,
                    priority_sort_key=priority_result.sort_key,
                )
            )

    risk_comp = (
        not is_first_observation
        and "SELECTION_CHANGED" not in ann_tuple
        and prior_risk is not None
        and prior_risk.contract == current_risk.contract
        and prior_risk.quality == "OBSERVED"
        and current_risk.quality == "OBSERVED"
        and prior_risk.level is not None
        and current_risk.level is not None
        and prior_risk.structure_na == current_risk.structure_na
        and prior_risk.support_na == current_risk.support_na
        and prior_risk.acute_shock_na == current_risk.acute_shock_na
    )
    if risk_comp:
        assert (
            prior_risk is not None
            and prior_risk.level is not None
            and current_risk.level is not None
        )
        pr_rk = RISK_RANKS[prior_risk.level]
        cr_rk = RISK_RANKS[current_risk.level]
        r_ev = (
            "RISK_WORSENED"
            if cr_rk > pr_rk
            else "RISK_IMPROVED"
            if cr_rk < pr_rk
            else None
        )
        if r_ev is not None and (current_primary_id, r_ev) not in seen:
            seen.add((current_primary_id, r_ev))
            scen = primary_state.scenario if primary_state else "NONE"
            disp = primary_state.display_maturity if primary_state else "NONE"
            why, wait, inv = _radar_texts(r_ev, scen, disp, current_risk, prior_risk)
            raw_events.append(
                RadarEventRecord(
                    trade_date=trade_date,
                    entity_type="STOCK",
                    entity_id=ts_code,
                    event_type=r_ev,
                    episode_id=current_primary_id,
                    event_id=primary_state.event_id if primary_state else None,
                    scenario=scen,
                    is_primary_event=False,
                    priority_group=p_group,
                    priority_rank=priority_rank,
                    why_now=why,
                    waiting_for=wait,
                    invalid_if=inv,
                    annotations=ann_tuple,
                    risk_level=current_risk.level,
                    risk_lower_bound=current_risk.lower_bound,
                    risk_upper_bound=current_risk.upper_bound,
                    risk_primary_reason=current_risk.primary_reason,
                    exposure_flags=exposure.confirmed_flags,
                    exposure_quality=exposure.quality,
                    priority_sort_key=priority_result.sort_key,
                )
            )

    raw_events.sort(
        key=lambda ev: (
            order_map.get(ev.event_type, len(RADAR_PRIMARY_PRIORITY)),
            ev.priority_group,
            ev.priority_sort_key if ev.priority_sort_key is not None else (),
            ev.entity_id,
            ev.episode_id or "",
            ev.event_id or "",
        )
    )
    return [
        replace(ev, is_primary_event=(idx == 0)) for idx, ev in enumerate(raw_events)
    ]


def cap_radar_board_events(
    events: Sequence[RadarEventRecord],
    *,
    max_sectors: int = OVERVIEW_MAX_RADAR_SECTORS,
    max_stocks: int = OVERVIEW_MAX_RADAR_STOCKS,
) -> tuple[list[RadarEventRecord], list[RadarEventRecord]]:
    """按首页/看板配额严格截断：独立板块 <= 15、独立个股 <= 30（保持主展示优先序）。"""
    order_map = {name: idx for idx, name in enumerate(RADAR_PRIMARY_PRIORITY)}
    sorted_all = sorted(
        events,
        key=lambda ev: (
            order_map.get(ev.event_type, len(RADAR_PRIMARY_PRIORITY)),
            ev.priority_group,
            ev.priority_rank if ev.priority_rank is not None else 10**9,
            ev.entity_id,
        ),
    )
    sec_out: list[RadarEventRecord] = []
    stk_out: list[RadarEventRecord] = []
    seen_sec: set[str] = set()
    seen_stk: set[str] = set()
    for ev in sorted_all:
        if ev.entity_type == "SECTOR":
            if ev.entity_id not in seen_sec and len(seen_sec) < max_sectors:
                seen_sec.add(ev.entity_id)
                sec_out.append(ev)
        else:
            if ev.entity_id not in seen_stk and len(seen_stk) < max_stocks:
                seen_stk.add(ev.entity_id)
                stk_out.append(ev)
    return sec_out, stk_out


__all__ = [
    "BREAKOUT_ATR_TOLERANCE_FACTOR",
    "NEAR_MISS_CONTRACT",
    "NEAR_MISS_TOLERANCES",
    "RADAR_CONTRACT",
    "RADAR_PRIMARY_PRIORITY",
    "RISK_LEVELS",
    "RISK_RANKS",
    "NearMissPathInput",
    "NearMissRecord",
    "RadarEventRecord",
    "SoftPredicateCheck",
    "cap_radar_board_events",
    "evaluate_near_miss_paths",
    "generate_stock_radar_events_for_day",
]
