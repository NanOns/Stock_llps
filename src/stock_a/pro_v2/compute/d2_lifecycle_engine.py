"""Tushare Pro V2 工作项 17：D2 P16 两遍归约与完整可恢复前态引擎（无 I/O）。

严格对齐现役旧核（state.py）12 步行为测试与 Pro V2 B 类改进：
- 严禁接收 P17 风险、Priority 或 Focus 反向输入；
- 完整覆盖第 03 册 12 步行为：前日校验、等号破线、CORE 恢复 vs FORMAL 禁复活（B 类）、
  全天停牌保有效、真缺暂停、新父/资格未知不污染旧 FORMAL、资格上下界、Core 损伤限资格、
  升即时/降连二、第 10 无改善日退出（+3pp 归零）、按最远未成熟期限跟踪、先结旧再应用新；
- 纯 Python 按股两遍归约（Pass 1 旧周期推进 → Pass 2 新事件应用/到期重入）；
- 完整可恢复前态持久化至 d2_episode_state（含父峰 PeakEvent），支持跨年/重启/同日幂等无损续算。
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date
from fractions import Fraction
from itertools import product
import json
from typing import Any, Mapping, Sequence

import polars as pl

from stock_a.pro_v2.compute.d0_engine import (
    D0_SCENARIOS,
    D0AdmittedEvent,
    PeakEvent,
    create_birth_peak_event,
    evaluate_new_peak_event,
    D0BarRow,
    make_peak_event_id,
    to_fraction,
)
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df

D2_REDUCER_CONTRACT = "PRO_V2_D2_REDUCER_R2"
MATURITIES: tuple[str, ...] = ("NONE", "SEED", "PREWATCH", "WARM", "CONFIRMED")
EXTENSIONS: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH", "EXTREME")
BUCKET_MAP: dict[str, int] = {"CONFIRMED": 0, "WARM": 1, "PREWATCH": 2, "SEED": 3}


@dataclass(frozen=True)
class D2Rules:
    version: str = D2_REDUCER_CONTRACT
    downgrade_sessions: int = 2
    expiry_sessions: int = 10
    improvement_pp: Fraction = Fraction(3)
    health_deadband_pp: Fraction = Fraction(3)

    def __post_init__(self) -> None:
        if not self.version:
            raise ValueError("状态规则缺少版本")
        if self.downgrade_sessions <= 0 or self.expiry_sessions <= 0:
            raise ValueError("会话阈值必须为正整数")
        if self.improvement_pp <= 0 or self.health_deadband_pp < 0:
            raise ValueError("改善/健康阈值非法")

    @property
    def identity(self) -> str:
        return repr(
            (
                self.version,
                self.downgrade_sessions,
                self.expiry_sessions,
                self.improvement_pp,
                self.health_deadband_pp,
            )
        )


DEFAULT_D2_RULES = D2Rules()


@dataclass(frozen=True)
class D2DayInput:
    """单个交易日送入 P16 Reducer 的纯净输入（不含 P17 风险/Priority）。"""

    ts_code: str
    entity_type: str  # STOCK / SECTOR
    trade_date: date
    ordinal: int
    qualifications: Mapping[str, str]  # key -> TRUE / FALSE / UNKNOWN
    actual_state: str  # TRUE / FALSE(已证停牌) / UNKNOWN(真缺)
    damage_state: str  # TRUE / FALSE / UNKNOWN / NOT_APPLICABLE
    extension: str  # LOW / MEDIUM / HIGH / EXTREME / UNKNOWN / NOT_APPLICABLE
    metric: Fraction | None  # STOCK=rps5_delta3_pp; SECTOR=dq5
    frozen_failure_state: str  # TRUE / FALSE / UNKNOWN / NOT_APPLICABLE
    linked_hard_breach_state: str  # TRUE / FALSE / UNKNOWN / NOT_APPLICABLE
    followup_complete_state: str  # TRUE / FALSE / UNKNOWN
    prior_mode: str = (
        "PREVIOUS_ACCEPTED"  # FIRST_OBSERVATION / PREVIOUS_ACCEPTED / MODEL_BOUNDARY
    )
    new_event: D0AdmittedEvent | None = None
    exit_in_lineage_today: bool = False
    track_until_date: date | None = None
    input_ref: str = ""


@dataclass(frozen=True)
class D2EpisodeState:
    """单个 Episode 在单个交易日的完整可恢复状态快照。"""

    ts_code: str
    entity_type: str
    trade_date: date
    ordinal: int
    rule_identity: str
    episode_id: str | None
    event_id: str | None
    episode_class: str  # CORE / FORMAL / NONE
    scenario: str
    birth_date: date | None
    birth_ordinal: int | None
    parent_episode_id: str | None
    anchor_price: Fraction | None
    invalidation_line: Fraction | None
    linked_anchor_id: str | None
    exact_maturity: str | None
    lower_bound_maturity: str
    upper_bound_maturity: str
    display_maturity: str
    last_valid_state: str
    effective_eligibility: str  # TRUE / FALSE / UNKNOWN
    effective_bucket: int | None
    validity: str  # VALID / INVALIDATED / UNKNOWN / NOT_APPLICABLE
    freshness: str  # FRESH / STALE
    health_bucket: str  # DAMAGED / EXHAUSTED / IMPROVING / WEAKENING / STABLE / UNKNOWN
    tracking: str  # ACTIVE / PAUSED / FOLLOWUP / CLOSED
    downgrade_target: str | None
    downgrade_streak: int
    no_improve_streak: int
    frozen_improve_baseline: Fraction | None
    last_improve_date: date | None
    last_valid_session: date | None
    interrupted_kind: str  # NONE / SUSPENDED / UNKNOWN_GAP
    exit_date: date | None
    exit_ordinal: int | None
    termination_reason: str | None
    track_until_date: date | None
    reentry_count: int
    reentry_armed: bool
    is_left_censored: bool
    transitions: tuple[str, ...]
    preserved_episode_ids: tuple[str, ...] = ()
    peak: PeakEvent | None = None


def select_maturity_bounds(
    qualifications: Mapping[str, str], entity_type: str
) -> tuple[str | None, str, str]:
    """返回 (exact_maturity | None, lower_bound_maturity, upper_bound_maturity)。"""
    if entity_type not in {"STOCK", "SECTOR"}:
        raise ValueError(f"未注册实体类型: {entity_type!r}")
    required = MATURITIES[1:] if entity_type == "STOCK" else MATURITIES[2:]
    if set(qualifications.keys()) != set(required):
        raise ValueError(
            f"原始资格键集合不匹配: {set(qualifications.keys())} vs {set(required)}"
        )
    lower = max(
        (MATURITIES.index(k) for k, v in qualifications.items() if v == "TRUE"),
        default=0,
    )
    upper = max(
        (MATURITIES.index(k) for k, v in qualifications.items() if v != "FALSE"),
        default=0,
    )
    exact = MATURITIES[lower] if lower == upper else None
    return exact, MATURITIES[lower], MATURITIES[upper]


def evaluate_health_bucket(
    damage_state: str,
    extension: str,
    metric: Fraction | None,
    rules: D2Rules,
    *,
    entity_type: str = "STOCK",
) -> str:
    """有限域完备归并计算健康档位；全部可能完备结果一致才输出确定档位，否则 UNKNOWN。"""
    if metric is not None and not (-100 <= metric <= 100):
        raise ValueError(f"健康指标必须位于 [-100, 100]pp: {metric}")
    deadband = rules.health_deadband_pp
    if entity_type == "SECTOR":
        if metric is None:
            return "UNKNOWN"
        if metric > deadband:
            return "IMPROVING"
        if metric < -deadband:
            return "WEAKENING"
        return "STABLE"

    p_dom = (
        (True,)
        if damage_state == "TRUE"
        else (False,)
        if damage_state == "FALSE"
        else (False, True)
    )
    e_dom = (extension,) if extension in EXTENSIONS else EXTENSIONS
    m_dom = (
        (metric,) if metric is not None else (-deadband - 1, Fraction(0), deadband + 1)
    )

    possible: set[str] = set()
    for p, e, m in product(p_dom, e_dom, m_dom):
        if p:
            possible.add("DAMAGED")
        elif e == "EXTREME":
            possible.add("EXHAUSTED")
        elif m > deadband:
            possible.add("IMPROVING")
        elif m < -deadband:
            possible.add("WEAKENING")
        else:
            possible.add("STABLE")
    return next(iter(possible)) if len(possible) == 1 else "UNKNOWN"


def _base_state(
    day: D2DayInput,
    rules: D2Rules,
    prior: D2EpisodeState | None,
    exact: str | None,
    lower: str,
    upper: str,
    health_bucket: str,
) -> D2EpisodeState:
    return D2EpisodeState(
        ts_code=day.ts_code,
        entity_type=day.entity_type,
        trade_date=day.trade_date,
        ordinal=day.ordinal,
        rule_identity=rules.identity,
        episode_id=prior.episode_id if prior else None,
        event_id=prior.event_id if prior else None,
        episode_class=prior.episode_class if prior else "NONE",
        scenario=prior.scenario if prior else "NONE",
        birth_date=prior.birth_date if prior else None,
        birth_ordinal=prior.birth_ordinal if prior else None,
        parent_episode_id=prior.parent_episode_id if prior else None,
        anchor_price=prior.anchor_price if prior else None,
        invalidation_line=prior.invalidation_line if prior else None,
        linked_anchor_id=prior.linked_anchor_id if prior else None,
        exact_maturity=exact,
        lower_bound_maturity=lower,
        upper_bound_maturity=upper,
        display_maturity=prior.display_maturity if prior else "NONE",
        last_valid_state=prior.last_valid_state if prior else "NONE",
        effective_eligibility="UNKNOWN",
        effective_bucket=None,
        validity="UNKNOWN",
        freshness="STALE",
        health_bucket=health_bucket,
        tracking="PAUSED" if (prior and prior.episode_id) else "CLOSED",
        downgrade_target=None,
        downgrade_streak=0,
        no_improve_streak=prior.no_improve_streak if prior else 0,
        frozen_improve_baseline=prior.frozen_improve_baseline if prior else None,
        last_improve_date=prior.last_improve_date if prior else None,
        last_valid_session=prior.last_valid_session if prior else None,
        interrupted_kind="NONE",
        exit_date=prior.exit_date if prior else None,
        exit_ordinal=prior.exit_ordinal if prior else None,
        termination_reason=prior.termination_reason if prior else None,
        track_until_date=prior.track_until_date if prior else day.track_until_date,
        reentry_count=prior.reentry_count if prior else 0,
        reentry_armed=prior.reentry_armed if prior else False,
        is_left_censored=prior.is_left_censored
        if prior
        else (day.prior_mode == "FIRST_OBSERVATION"),
        transitions=(),
        preserved_episode_ids=prior.preserved_episode_ids if prior else (),
        peak=prior.peak if prior else None,
    )


def reduce_d2_episode(
    prior: D2EpisodeState | None,
    day: D2DayInput,
    *,
    rules: D2Rules = DEFAULT_D2_RULES,
    allow_core_stale_recovery: bool = True,
) -> D2EpisodeState:
    """P16 单 episode 纯 Reducer（12 步行为 + B 类 CORE 死锁修复）。"""
    if day.entity_type not in {"STOCK", "SECTOR"}:
        raise ValueError(f"非法实体类型: {day.entity_type!r}")
    if type(day.ordinal) is not int or day.ordinal < 0:
        raise ValueError("ordinal 必须为非负整数")
    if day.prior_mode not in {
        "FIRST_OBSERVATION",
        "PREVIOUS_ACCEPTED",
        "MODEL_BOUNDARY",
    }:
        raise ValueError(f"非法 prior_mode: {day.prior_mode!r}")
    if (prior is None) != (day.prior_mode == "FIRST_OBSERVATION"):
        raise ValueError("前态缺失与 prior_mode 不一致")
    if prior is not None:
        if (
            prior.ts_code != day.ts_code
            or prior.entity_type != day.entity_type
            or prior.ordinal != day.ordinal - 1
        ):
            raise ValueError(
                "必须使用同实体严格上一市场会话前态；同日 revision 禁读自己"
            )

    boundary = day.prior_mode == "MODEL_BOUNDARY"
    if prior is not None and prior.rule_identity != rules.identity and not boundary:
        raise ValueError("规则版本改变必须显式 MODEL_BOUNDARY")

    exact, lower, upper = select_maturity_bounds(day.qualifications, day.entity_type)
    if day.new_event is not None and day.qualifications.get("CONFIRMED") != "TRUE":
        raise ValueError("已准入新正式事件必须具有 CONFIRMED 原始资格")

    h_bucket = evaluate_health_bucket(
        day.damage_state, day.extension, day.metric, rules, entity_type=day.entity_type
    )
    if day.entity_type == "SECTOR":
        damage = "FALSE"
        ext = "LOW"
    else:
        damage = day.damage_state
        ext = day.extension

    original = prior
    preserved = prior.preserved_episode_ids if prior else ()
    if boundary and prior is not None:
        if prior.episode_id:
            preserved = tuple(dict.fromkeys((*preserved, prior.episode_id)))
        prior = None

    state = _base_state(day, rules, prior, exact, lower, upper, h_bucket)
    state = replace(state, preserved_episode_ids=preserved)
    if boundary and original is not None:
        state = replace(state, parent_episode_id=original.episode_id)

    events: list[str] = ["RULE_CHANGED"] if boundary else []
    if original is None:
        events.append("FIRST_OBSERVED")

    # 1. 活跃旧 episode 先检冻结失效线与关联锚硬破
    terminal = prior is not None and prior.exit_ordinal is not None
    invalidation_unknown = False
    if prior is not None and prior.episode_id is not None and not terminal:
        if prior.episode_class == "CORE":
            line_fail = "FALSE"
            anchor_fail = "FALSE"
        else:
            line_fail = day.frozen_failure_state
            anchor_fail = (
                "FALSE"
                if prior.linked_anchor_id is None
                else day.linked_hard_breach_state
            )
        if line_fail == "TRUE" or anchor_fail == "TRUE":
            return replace(
                state,
                display_maturity="NONE",
                effective_eligibility="FALSE",
                effective_bucket=None,
                validity="INVALIDATED",
                freshness="FRESH",
                health_bucket="DAMAGED",
                tracking="CLOSED"
                if day.followup_complete_state == "TRUE"
                else "FOLLOWUP",
                exit_date=day.trade_date,
                exit_ordinal=day.ordinal,
                termination_reason="INVALIDATED",
                track_until_date=day.track_until_date or state.track_until_date,
                reentry_armed=False,
                transitions=tuple(events + ["INVALIDATED"]),
            )
        invalidation_unknown = (line_fail == "UNKNOWN") or (anchor_fail == "UNKNOWN")

    # 2. 原终态不可复活；仅可随新事件或 CORE 到期重入创建 child
    if terminal:
        assert prior is not None
        state = replace(
            state,
            validity=prior.validity,
            display_maturity="NONE",
            freshness="FRESH",
            effective_eligibility="FALSE",
            effective_bucket=None,
            tracking="CLOSED" if day.followup_complete_state == "TRUE" else "FOLLOWUP",
        )
        if day.actual_state == "TRUE" and exact == "NONE":
            state = replace(state, reentry_armed=True)
        can_enter = (
            day.actual_state == "TRUE"
            and exact not in (None, "NONE")
            and damage == "FALSE"
            and ext in {"LOW", "MEDIUM", "HIGH"}
        )
        fresh_formal = (
            day.new_event is not None and day.new_event.event_id != prior.event_id
        )
        fresh_core = prior.reentry_armed and exact in {"SEED", "PREWATCH", "WARM"}
        if (
            not can_enter
            or not (fresh_formal or fresh_core)
            or day.exit_in_lineage_today
        ):
            return replace(state, transitions=tuple(events + ["TERMINAL_PRESERVED"]))
        events.append("REENTERED")
        state = replace(
            state,
            preserved_episode_ids=tuple(dict.fromkeys((*preserved, prior.episode_id)))
            if prior.episode_id
            else preserved,
            parent_episode_id=prior.episode_id,
            episode_id=None,
            event_id=None,
            episode_class="NONE",
            anchor_price=None,
            invalidation_line=None,
            linked_anchor_id=None,
            exit_date=None,
            exit_ordinal=None,
            termination_reason=None,
            no_improve_streak=0,
            frozen_improve_baseline=None,
            last_improve_date=None,
            reentry_count=prior.reentry_count + 1,
            reentry_armed=False,
            peak=None,
        )
        prior = None

    # 3. 昨日真未知中断处理：FORMAL 永不复活；CORE 在 B 类改进下允许次日数据恢复时解除死锁
    prior_unknown_interrupted = (
        prior is not None
        and prior.episode_id is not None
        and prior.validity != "VALID"
        and prior.interrupted_kind == "UNKNOWN_GAP"
    )
    if prior_unknown_interrupted:
        assert prior is not None
        if prior.episode_class == "FORMAL" or not allow_core_stale_recovery:
            return replace(
                state,
                validity="UNKNOWN",
                freshness="STALE",
                tracking="PAUSED",
                interrupted_kind="UNKNOWN_GAP",
                transitions=tuple(events + ["STALE"]),
            )
        # B 类改进：CORE 无冻结失效线，今日若行情正常可恢复，记 CORE_RECOVERED_FROM_STALE
        if day.actual_state == "TRUE":
            events.append("CORE_RECOVERED_FROM_STALE")
        else:
            return replace(
                state,
                validity="UNKNOWN",
                freshness="STALE",
                tracking="PAUSED",
                interrupted_kind="SUSPENDED"
                if day.actual_state == "FALSE"
                else "UNKNOWN_GAP",
                transitions=tuple(
                    events
                    + (["SUSPENDED_HOLD"] if day.actual_state == "FALSE" else ["STALE"])
                ),
            )

    # 4. 确认停牌保有效（不构成真未知中断）
    if day.actual_state == "FALSE":
        preserved_validity = (
            prior.validity
            if (prior is not None and prior.episode_id is not None)
            else "UNKNOWN"
        )
        return replace(
            state,
            validity=preserved_validity,
            freshness="STALE",
            tracking="PAUSED"
            if (prior is not None and prior.episode_id is not None)
            else "CLOSED",
            interrupted_kind="SUSPENDED",
            transitions=tuple(events + ["SUSPENDED_HOLD"]),
        )

    # 5. 真未知缺失或失效线判定未知 → STALE
    if day.actual_state != "TRUE" or invalidation_unknown:
        return replace(
            state,
            validity="UNKNOWN",
            freshness="STALE",
            interrupted_kind="UNKNOWN_GAP",
            transitions=tuple(events + ["STALE"]),
        )

    # 6. 四维独立：已存活未破线的旧 FORMAL 仅今日资格未知时保留 VALID/FRESH 与 health
    if exact is None:
        if (
            prior is not None
            and prior.episode_id is not None
            and prior.episode_class == "FORMAL"
        ):
            return replace(
                state,
                validity="VALID",
                freshness="FRESH",
                effective_eligibility="UNKNOWN",
                effective_bucket=None,
                tracking="PAUSED",
                last_valid_session=day.trade_date,
                transitions=tuple(
                    events + ["QUALIFICATION_UNKNOWN_VALIDITY_PRESERVED"]
                ),
            )
        return replace(
            state,
            validity="UNKNOWN",
            freshness="STALE",
            interrupted_kind="UNKNOWN_GAP",
            transitions=tuple(events + ["STALE"]),
        )

    # 7. 安全门裁决
    if damage == "TRUE" or ext == "EXTREME":
        safety = "FALSE"
    elif damage == "FALSE" and ext in {"LOW", "MEDIUM", "HIGH"}:
        safety = "TRUE"
    else:
        safety = "UNKNOWN"

    if exact == "NONE":
        elig = "FALSE"
        candidate = "NONE"
    elif safety == "UNKNOWN":
        if (
            prior is not None
            and prior.episode_id is not None
            and prior.episode_class == "FORMAL"
        ):
            return replace(
                state,
                validity="VALID",
                freshness="FRESH",
                effective_eligibility="UNKNOWN",
                effective_bucket=None,
                tracking="PAUSED",
                last_valid_session=day.trade_date,
                transitions=tuple(events + ["SAFETY_UNKNOWN_VALIDITY_PRESERVED"]),
            )
        return replace(
            state,
            validity="UNKNOWN",
            freshness="STALE",
            interrupted_kind="UNKNOWN_GAP",
            transitions=tuple(events + ["STALE"]),
        )
    else:
        elig = safety
        candidate = exact if safety == "TRUE" else "NONE"

    state = replace(
        state,
        effective_eligibility=elig,
        effective_bucket=BUCKET_MAP.get(candidate) if elig == "TRUE" else None,
        freshness="FRESH",
        validity="VALID",
        last_valid_session=day.trade_date,
    )

    # 8. 活跃 episode 上应用新正式事件 → fork 独立 child（先查同日退出阻断）
    if (
        elig == "TRUE"
        and day.new_event is not None
        and state.episode_id is not None
        and day.new_event.event_id != state.event_id
    ):
        if day.exit_in_lineage_today:
            return replace(
                state,
                effective_eligibility="FALSE",
                effective_bucket=None,
                transitions=tuple(events + ["EVENT_APPLICATION_BLOCKED_EXIT_SESSION"]),
            )
        state = replace(
            state,
            parent_episode_id=state.episode_id,
            preserved_episode_ids=tuple(
                dict.fromkeys((*state.preserved_episode_ids, state.episode_id))
            ),
            episode_id=None,
            event_id=None,
            episode_class="NONE",
            display_maturity="NONE",
            no_improve_streak=0,
            frozen_improve_baseline=None,
            last_improve_date=None,
            downgrade_streak=0,
            downgrade_target=None,
            peak=None,
        )
        prior = None
        events.append("FORMAL_EVENT_FORKED")

    # 9. 新入组（无 episode 且今日合格）
    if state.episode_id is None and elig == "TRUE":
        if day.exit_in_lineage_today:
            return replace(
                state,
                effective_eligibility="FALSE",
                effective_bucket=None,
                transitions=tuple(events + ["EVENT_APPLICATION_BLOCKED_EXIT_SESSION"]),
            )
        if (
            day.entity_type == "STOCK"
            and candidate == "CONFIRMED"
            and day.new_event is None
        ):
            raise ValueError("新正式 CONFIRMED 必须绑定已准入事件")
        src_ev = day.new_event
        ev_id = (
            src_ev.event_id
            if src_ev is not None
            else repr(("CORE_ENTRY", day.ts_code, day.ordinal, day.input_ref))
        )
        ep_id = repr(
            (
                D2_REDUCER_CONTRACT,
                rules.identity,
                day.ts_code,
                ev_id,
                state.parent_episode_id,
            )
        )
        state = replace(
            state,
            episode_id=ep_id,
            event_id=ev_id,
            episode_class="FORMAL" if src_ev is not None else "CORE",
            scenario=src_ev.scenario if src_ev is not None else "CORE_EARLY",
            birth_date=day.trade_date,
            birth_ordinal=day.ordinal,
            anchor_price=src_ev.failure_line.value if src_ev is not None else None,
            invalidation_line=src_ev.failure_line.value if src_ev is not None else None,
            linked_anchor_id=src_ev.linked_anchor_id if src_ev is not None else None,
            display_maturity=candidate,
            last_valid_state=candidate,
            no_improve_streak=0,
            frozen_improve_baseline=day.metric,
            tracking="ACTIVE",
        )
        if "REENTERED" not in events:
            events.append(
                "FIRST_ENROLLED" if not boundary else "MODEL_BOUNDARY_ENROLLED"
            )

    if (
        day.entity_type == "STOCK"
        and elig == "TRUE"
        and candidate == "CONFIRMED"
        and state.episode_class != "FORMAL"
    ):
        raise ValueError(
            "CORE 早期 episode 不能直接升为正式 CONFIRMED，应由已准入事件 fork 独立 child"
        )

    # 10. 升即时 / 降连二滞回
    old_disp = prior.display_maturity if prior is not None else state.display_maturity
    old_rank, new_rank = MATURITIES.index(old_disp), MATURITIES.index(candidate)
    display = candidate
    if state.episode_id is not None and new_rank < old_rank:
        cnt = 1
        if (
            prior is not None
            and prior.freshness == "FRESH"
            and prior.downgrade_target is not None
            and new_rank <= MATURITIES.index(prior.downgrade_target)
        ):
            cnt = prior.downgrade_streak + 1
        state = replace(state, downgrade_target=candidate, downgrade_streak=cnt)
        if cnt < rules.downgrade_sessions:
            display = old_disp
            events.append("HYSTERESIS_HOLD")
        else:
            events.append("WEAKENED")
    elif state.episode_id is not None and new_rank > old_rank:
        events.append("UPGRADED")
        state = replace(state, last_improve_date=day.trade_date)

    state = replace(
        state,
        display_maturity=display,
        last_valid_state=display if display != "NONE" else state.last_valid_state,
    )

    # 11. SEED / PREWATCH 连续无改善到期（第 10 无改善日退出，+3pp 归零）
    if (
        state.episode_id is not None
        and display in {"SEED", "PREWATCH"}
        and elig == "TRUE"
    ):
        entered = (
            prior is None
            or prior.display_maturity not in {"SEED", "PREWATCH"}
            or new_rank > old_rank
        )
        if day.metric is None:
            # P1-26：未破线且行情有效的 FORMAL episode 仅缺改善指标 metric 时，严禁摧毁其 validity
            # 或标记 UNKNOWN_GAP 造成次日永久死锁；仅暂停 expiry 与清空降级计数
            if state.episode_class == "FORMAL":
                return replace(
                    state,
                    effective_eligibility="UNKNOWN",
                    effective_bucket=None,
                    validity="VALID",
                    freshness="STALE",
                    tracking="PAUSED",
                    downgrade_streak=0,
                    downgrade_target=None,
                    interrupted_kind="NONE",
                    transitions=tuple(events + ["EXPIRY_PAUSED_UNKNOWN"]),
                )
            return replace(
                state,
                effective_eligibility="UNKNOWN",
                effective_bucket=None,
                validity="UNKNOWN",
                freshness="STALE",
                tracking="PAUSED",
                downgrade_streak=0,
                downgrade_target=None,
                interrupted_kind="UNKNOWN_GAP",
                transitions=tuple(events + ["EXPIRY_PAUSED_UNKNOWN"]),
            )
        baseline = prior.frozen_improve_baseline if prior is not None else None
        improved = (
            baseline is not None and (day.metric - baseline) >= rules.improvement_pp
        )
        if entered or baseline is None or improved:
            state = replace(
                state,
                no_improve_streak=0,
                frozen_improve_baseline=day.metric,
                last_improve_date=day.trade_date
                if improved
                else state.last_improve_date,
            )
            if improved:
                events.append("IMPROVEMENT_RESET")
        else:
            state = replace(
                state,
                no_improve_streak=(prior.no_improve_streak if prior is not None else 0)
                + 1,
            )
        if state.no_improve_streak >= rules.expiry_sessions:
            return replace(
                state,
                display_maturity="NONE",
                effective_eligibility="FALSE",
                effective_bucket=None,
                exit_date=day.trade_date,
                exit_ordinal=day.ordinal,
                termination_reason="EXPIRED",
                track_until_date=day.track_until_date or state.track_until_date,
                reentry_armed=False,
                tracking="CLOSED"
                if day.followup_complete_state == "TRUE"
                else "FOLLOWUP",
                transitions=tuple(events + ["EXPIRED"]),
            )
    elif display not in {"SEED", "PREWATCH"}:
        state = replace(state, no_improve_streak=0, frozen_improve_baseline=None)

    # 12. 降级至 NONE → EXITED
    if state.episode_id is not None and display == "NONE":
        return replace(
            state,
            effective_eligibility="FALSE",
            effective_bucket=None,
            exit_date=day.trade_date,
            exit_ordinal=day.ordinal,
            termination_reason="EXITED",
            track_until_date=day.track_until_date or state.track_until_date,
            reentry_armed=False,
            tracking="CLOSED" if day.followup_complete_state == "TRUE" else "FOLLOWUP",
            transitions=tuple(events + ["EXITED"]),
        )

    state = replace(
        state,
        tracking="ACTIVE"
        if (state.episode_id is not None and elig == "TRUE")
        else "PAUSED"
        if state.episode_id is not None
        else "CLOSED",
    )
    if state.episode_id is None:
        state = replace(state, validity="NOT_APPLICABLE")
    return replace(state, transitions=tuple(events or ["UNCHANGED"]))


def advance_stock_d2_two_pass(
    *,
    prior_states: Sequence[D2EpisodeState],
    base_day: D2DayInput,
    bar: D0BarRow | None,
    admitted_events: Sequence[D0AdmittedEvent],
    line_breached_by_ep: Mapping[str, str],
    anchor_broken_by_ep: Mapping[str, str],
    followup_complete_by_ep: Mapping[str, str] = (),
    track_until_by_ep: Mapping[str, date | None] = (),
    rules: D2Rules = DEFAULT_D2_RULES,
) -> tuple[list[D2EpisodeState], bool]:
    """P16 按股两遍归约：Pass 1a 先推进全部未退出旧 episode 确定今日是否退出；Pass 1b 再推进已终态/空壳防止退出日重入；Pass 2 应用新准入事件。"""
    pass1_states: list[D2EpisodeState] = []
    exit_in_lineage_today = False
    fu_map = (
        followup_complete_by_ep if isinstance(followup_complete_by_ep, Mapping) else {}
    )
    tu_map = track_until_by_ep if isinstance(track_until_by_ep, Mapping) else {}

    def _run_pass1_item(prior: D2EpisodeState, lineage_exited: bool) -> D2EpisodeState:
        ep_id = prior.episode_id or ""
        ep_day = replace(
            base_day,
            prior_mode="PREVIOUS_ACCEPTED",
            new_event=None,
            exit_in_lineage_today=lineage_exited,
            frozen_failure_state=line_breached_by_ep.get(
                ep_id, "NOT_APPLICABLE" if prior.episode_class == "CORE" else "UNKNOWN"
            ),
            linked_hard_breach_state=anchor_broken_by_ep.get(
                ep_id, "NOT_APPLICABLE" if prior.linked_anchor_id is None else "UNKNOWN"
            ),
            followup_complete_state=fu_map.get(ep_id, base_day.followup_complete_state),
            track_until_date=tu_map.get(ep_id, base_day.track_until_date),
        )
        # Pass 1 仅推进既有 episode 且不带 new_event；若 prior 为 CORE、已退出（可能到期重入）或空壳（episode_id is None），
        # 均不得在 Pass 1 无事件升/入 CONFIRMED（新正式 CONFIRMED 统一由 Pass 2 绑定 admitted_events 创建）
        if ep_day.qualifications.get("CONFIRMED") == "TRUE" and (
            prior.episode_id is None
            or prior.episode_class == "CORE"
            or prior.exit_ordinal is not None
        ):
            q_copy = dict(ep_day.qualifications)
            q_copy["CONFIRMED"] = "FALSE"
            ep_day = replace(ep_day, qualifications=q_copy)

        st = reduce_d2_episode(prior, ep_day, rules=rules)
        # 为仍存活的 FORMAL episode 推进冻结峰（今日新峰仅 t+1 起供 STRONG_PULLBACK 使用）
        if (
            st.episode_id is not None
            and st.episode_class == "FORMAL"
            and st.exit_ordinal is None
            and bar is not None
            and bar.is_valid_actual_ohlc
        ):
            if st.peak is not None and bar.ordinal > st.peak.peak_ordinal:
                new_pk = evaluate_new_peak_event(
                    ts_code=st.ts_code,
                    parent_episode_id=st.episode_id,
                    prior_peak=st.peak,
                    bar=bar,
                )
                if new_pk is not None:
                    st = replace(st, peak=new_pk)
        return st

    # P0-17b：Pass 1a 先推进全部活跃未退出旧 episode，确定 exit_in_lineage_today
    active_priors = [
        p for p in prior_states if p.episode_id is not None and p.exit_ordinal is None
    ]
    terminal_or_shell_priors = [
        p for p in prior_states if p.episode_id is None or p.exit_ordinal is not None
    ]
    for prior in active_priors:
        st = _run_pass1_item(prior, False)
        if st.exit_ordinal == base_day.ordinal:
            exit_in_lineage_today = True
        pass1_states.append(st)

    # P0-17b：Pass 1b 将确定后的 exit_in_lineage_today 传入已终态/空壳前态，杜绝同日退出后非法重入
    for prior in terminal_or_shell_priors:
        st = _run_pass1_item(prior, exit_in_lineage_today)
        pass1_states.append(st)

    # Pass 2：应用当日新准入的 FORMAL 事件（若今日谱系已有退出则全部阻止）
    result_states = list(pass1_states)
    existing_event_ids = {s.event_id for s in result_states if s.event_id}
    has_prior_history = bool(prior_states)

    if admitted_events:
        if exit_in_lineage_today:
            # 同日有旧 episode 退出：阻断新事件应用（不改写 Pass 1，且保留阻断标记）
            result_states = [
                replace(
                    s,
                    transitions=tuple(
                        dict.fromkeys(
                            (*s.transitions, "EVENT_APPLICATION_BLOCKED_EXIT_SESSION")
                        )
                    ),
                )
                if s.exit_ordinal == base_day.ordinal
                else s
                for s in result_states
            ]
        else:
            for ev in admitted_events:
                if ev.event_id in existing_event_ids:
                    continue
                parent_ep_id = ev.prior_episode_id
                q_with_conf = dict(base_day.qualifications)
                q_with_conf["CONFIRMED"] = "TRUE"
                ev_day = replace(
                    base_day,
                    prior_mode="FIRST_OBSERVATION",
                    qualifications=q_with_conf,
                    new_event=ev,
                    exit_in_lineage_today=False,
                    frozen_failure_state="NOT_APPLICABLE",
                    linked_hard_breach_state="NOT_APPLICABLE",
                )
                child = reduce_d2_episode(None, ev_day, rules=rules)
                # P0-17b：当日新准入的 FORMAL 事件非左截尾；且已有前态历史或父周期时严禁伪标 FIRST_OBSERVED
                child_transitions = child.transitions
                if has_prior_history or parent_ep_id:
                    filtered_tr = [
                        t for t in child_transitions if t != "FIRST_OBSERVED"
                    ]
                    if parent_ep_id and "FORMAL_EVENT_FORKED" not in filtered_tr:
                        filtered_tr.insert(0, "FORMAL_EVENT_FORKED")
                    child_transitions = tuple(filtered_tr or ["FIRST_ENROLLED"])
                child = replace(
                    child,
                    is_left_censored=False,
                    transitions=child_transitions,
                    track_until_date=tu_map.get(
                        child.episode_id or "", base_day.track_until_date
                    ),
                )
                if parent_ep_id:
                    child = replace(child, parent_episode_id=parent_ep_id)
                if (
                    child.episode_id is not None
                    and bar is not None
                    and bar.is_valid_actual_ohlc
                ):
                    assert bar.hfq_high is not None and bar.hfq_close is not None
                    birth_pk = create_birth_peak_event(
                        ts_code=child.ts_code,
                        parent_episode_id=child.episode_id,
                        birth_date=bar.trade_date,
                        birth_ordinal=bar.ordinal,
                        high=bar.hfq_high,
                        close=bar.hfq_close,
                    )
                    child = replace(child, peak=birth_pk)
                result_states.append(child)
                existing_event_ids.add(ev.event_id)

    # 若既无旧 episode 又无新 FORMAL 事件，则按 FIRST_OBSERVATION 评估是否进入 CORE_EARLY
    if not result_states:
        q_core = dict(base_day.qualifications)
        if q_core.get("CONFIRMED") == "TRUE":
            q_core["CONFIRMED"] = "FALSE"
        first_day = replace(
            base_day,
            prior_mode="FIRST_OBSERVATION",
            qualifications=q_core,
            new_event=None,
            exit_in_lineage_today=False,
            frozen_failure_state="NOT_APPLICABLE",
            linked_hard_breach_state="NOT_APPLICABLE",
        )
        st0 = reduce_d2_episode(None, first_day, rules=rules)
        result_states.append(st0)

    # 去重保护：同一 (trade_date, ts_code) 下每个非空 episode_id 唯一，避免多个空壳前态同日重复产出相同 CORE_ENTRY；
    # 若当日已有任意真实 episode（episode_id is not None），则历史遗留的“从未入组”纯占位空壳
    # （episode_id is None 且 exit_ordinal is None）已被真实周期取代，不得残留污染 select_primary_episode
    # 且必须与 d2_states_to_polars_df 持久化集合严格一致以保证全量与增量续算等价；
    # 仅在全股无任何真实 episode 时保留至多 1 条空壳（优先保留 UNKNOWN 以防丢失三态语义）。
    has_real_episode = any(s.episode_id is not None for s in result_states)
    deduped_states: list[D2EpisodeState] = []
    seen_ep_ids: set[str] = set()
    none_shell_idx: int | None = None
    for s in result_states:
        if s.episode_id is None:
            if has_real_episode and s.exit_ordinal is None:
                continue
            if none_shell_idx is None:
                none_shell_idx = len(deduped_states)
                deduped_states.append(s)
            elif (
                deduped_states[none_shell_idx].effective_eligibility != "UNKNOWN"
                and s.effective_eligibility == "UNKNOWN"
            ):
                deduped_states[none_shell_idx] = s
        elif s.episode_id not in seen_ep_ids:
            seen_ep_ids.add(s.episode_id)
            deduped_states.append(s)

    return deduped_states, exit_in_lineage_today


def select_primary_episode(
    states: Sequence[D2EpisodeState],
) -> tuple[str | None, str, str | None]:
    """唯一主 episode 选择，返回 (episode_id | None, quality: OBSERVED/NOT_APPLICABLE/UNKNOWN_DATA, reason)。"""
    rows = tuple(states)
    if not rows:
        return None, "NOT_APPLICABLE", "NO_APPLICABLE_EPISODE"
    eligible: list[tuple[tuple[Any, ...], D2EpisodeState]] = []
    uncertain: list[tuple[tuple[Any, ...], D2EpisodeState]] = []
    for s in rows:
        if s.episode_id is None:
            if s.effective_eligibility == "UNKNOWN":
                uncertain.append(((-1, -1, -s.ordinal, ""), s))
            continue
        if s.exit_ordinal is not None or s.effective_eligibility == "FALSE":
            continue
        kind_rank = (
            0
            if (s.episode_class == "FORMAL" and s.birth_ordinal == s.ordinal)
            else 1
            if s.episode_class == "FORMAL"
            else 2
        )
        scen_rank = (
            D0_SCENARIOS.index(s.scenario)
            if s.scenario in D0_SCENARIOS
            else len(D0_SCENARIOS)
        )
        b_ord = s.birth_ordinal if s.birth_ordinal is not None else -1
        key = (kind_rank, scen_rank, -b_ord, s.event_id or "")
        if s.effective_eligibility == "TRUE" and s.freshness == "FRESH":
            eligible.append((key, s))
        else:
            uncertain.append((key, s))
    eligible.sort(key=lambda item: item[0])
    if not eligible:
        if uncertain:
            return None, "UNKNOWN_DATA", "PRIMARY_SELECTION_UNKNOWN"
        return None, "NOT_APPLICABLE", "NO_APPLICABLE_EPISODE"
    if any(key < eligible[0][0] for key, _ in uncertain):
        return None, "UNKNOWN_DATA", "HIGHER_PRIMARY_CANDIDATE_UNKNOWN"
    return eligible[0][1].episode_id, "OBSERVED", "PRIMARY_SELECTED"


def _d2_frac_to_str(val: Fraction | None) -> str | None:
    if val is None:
        return None
    return f"{val.numerator}/{val.denominator}"


def _d2_str_to_frac(raw: Any, *, positive: bool = False) -> Fraction | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        out = Fraction(raw.strip())
    except (ValueError, ZeroDivisionError):
        return None
    if positive and out <= 0:
        return None
    return out


def d2_states_to_polars_df(
    states: Sequence[D2EpisodeState],
    primary_ids_by_day_sym: Mapping[tuple[date, str], str | None] = (),
) -> pl.DataFrame:
    """将 D2 Episode 状态序列序列化为 d2_episode_state 表（仅保留真实 episode_id 行）。"""
    rows: list[dict[str, Any]] = []
    p_map = (
        primary_ids_by_day_sym if isinstance(primary_ids_by_day_sym, Mapping) else {}
    )
    for s in states:
        if not s.episode_id:
            continue
        age_sess = (
            (s.ordinal - s.birth_ordinal + 1) if s.birth_ordinal is not None else 0
        )
        is_active = s.exit_ordinal is None and s.tracking in {"ACTIVE", "PAUSED"}
        is_primary = p_map.get((s.trade_date, s.ts_code)) == s.episode_id
        exact_prices = json.dumps(
            {
                "anc": _d2_frac_to_str(s.anchor_price),
                "inv": _d2_frac_to_str(s.invalidation_line),
                "base": _d2_frac_to_str(s.frozen_improve_baseline),
                "pkh": _d2_frac_to_str(s.peak.peak_high)
                if s.peak is not None
                else None,
                "pkc": _d2_frac_to_str(s.peak.peak_close)
                if s.peak is not None
                else None,
            },
            separators=(",", ":"),
        )
        rows.append(
            {
                "trade_date": s.trade_date,
                "ts_code": s.ts_code,
                "episode_id": s.episode_id,
                "parent_episode_id": s.parent_episode_id,
                "event_id": s.event_id,
                "episode_class": s.episode_class,
                "scenario": s.scenario,
                "state": s.display_maturity,
                "exact_maturity": s.exact_maturity,
                "lower_bound_maturity": s.lower_bound_maturity,
                "birth_date": s.birth_date,
                "anchor_price": float(s.anchor_price)
                if s.anchor_price is not None
                else None,
                "invalidation_line": float(s.invalidation_line)
                if s.invalidation_line is not None
                else None,
                "exact_prices_json": exact_prices,
                "age_sessions": age_sess,
                "last_valid_state": s.last_valid_state,
                "health_bucket": s.health_bucket,
                "qual_lower_bound": s.lower_bound_maturity,
                "qual_upper_bound": s.upper_bound_maturity,
                "linked_anchor_id": s.linked_anchor_id,
                "validity": s.validity,
                "freshness": s.freshness,
                "tracking": s.tracking,
                "downgrade_target": s.downgrade_target,
                "downgrade_streak": s.downgrade_streak,
                "no_improve_streak": s.no_improve_streak,
                "frozen_improve_baseline": float(s.frozen_improve_baseline)
                if s.frozen_improve_baseline is not None
                else None,
                "last_improve_date": s.last_improve_date,
                "last_valid_session": s.last_valid_session,
                "interrupted_kind": s.interrupted_kind,
                "termination_reason": s.termination_reason,
                "exit_date": s.exit_date,
                "track_until_date": s.track_until_date,
                "reentry_count": s.reentry_count,
                "reentry_armed": bool(s.reentry_armed),
                "is_left_censored": bool(s.is_left_censored),
                "is_active": bool(is_active),
                "is_primary": bool(is_primary),
                "effective_eligibility": s.effective_eligibility,
                # P0-17b：episode_id 本身为含逗号的 repr 元组，必须用 JSON 数组无损编解码
                "preserved_episode_ids": json.dumps(
                    list(s.preserved_episode_ids), ensure_ascii=False
                ),
                "transitions": ",".join(s.transitions),
                "peak_date": s.peak.peak_date if s.peak is not None else None,
                "peak_high": float(s.peak.peak_high) if s.peak is not None else None,
                "peak_close": float(s.peak.peak_close) if s.peak is not None else None,
                "peak_seq": s.peak.peak_seq if s.peak is not None else None,
            }
        )
    if not rows:
        return create_empty_polars_df("d2_episode_state")
    return sanitize_df(pl.DataFrame(rows, infer_schema_length=None), "d2_episode_state")


def restore_d2_states_from_polars_df(
    df: pl.DataFrame | None,
    date_to_ordinal: Mapping[date, int],
    *,
    rules: D2Rules = DEFAULT_D2_RULES,
) -> dict[str, list[D2EpisodeState]]:
    """从 d2_episode_state 按股最新交易日切片无损恢复每只股票的前态 Episode 列表。"""
    out: dict[str, list[D2EpisodeState]] = {}
    if df is None or df.is_empty():
        return out
    latest_df = df.filter(
        pl.col("trade_date") == pl.col("trade_date").max().over("ts_code")
    )
    for row in latest_df.iter_rows(named=True):
        td = row.get("trade_date")
        if td is None or td not in date_to_ordinal:
            continue
        ts_code = str(row["ts_code"])
        ep_id = str(row["episode_id"])
        b_dt = row.get("birth_date")
        b_ord = date_to_ordinal.get(b_dt) if b_dt is not None else None
        e_dt = row.get("exit_date")
        e_ord = date_to_ordinal.get(e_dt) if e_dt is not None else None

        ep_raw = row.get("exact_prices_json")
        ep_map: dict[str, Any] = {}
        if isinstance(ep_raw, str) and ep_raw.strip():
            try:
                parsed_ep = json.loads(ep_raw)
                if isinstance(parsed_ep, dict):
                    ep_map = parsed_ep
            except json.JSONDecodeError:
                ep_map = {}

        pk: PeakEvent | None = None
        pk_dt = row.get("peak_date")
        pk_h = _d2_str_to_frac(ep_map.get("pkh"), positive=True) or to_fraction(
            row.get("peak_high"), positive=True
        )
        pk_c = _d2_str_to_frac(ep_map.get("pkc"), positive=True) or to_fraction(
            row.get("peak_close"), positive=True
        )
        if (
            pk_dt is not None
            and pk_dt in date_to_ordinal
            and pk_h is not None
            and pk_c is not None
        ):
            pk_ord = date_to_ordinal[pk_dt]
            pk = PeakEvent(
                peak_event_id=make_peak_event_id(
                    parent_episode_id=ep_id,
                    peak_ordinal=pk_ord,
                    peak_high=pk_h,
                    peak_close=pk_c,
                ),
                ts_code=ts_code,
                parent_episode_id=ep_id,
                peak_date=pk_dt,
                peak_ordinal=pk_ord,
                peak_seq=int(row.get("peak_seq") or 1),
                peak_high=pk_h,
                peak_close=pk_c,
                coordinate_id="STATIC_HFQ",
                created_from="BIRTH_INITIAL"
                if int(row.get("peak_seq") or 1) == 1
                else "NEW_HIGH",
            )
        tr_raw = str(row.get("transitions") or "")
        transitions = tuple(x for x in tr_raw.split(",") if x)

        # P0-17b：优先 JSON 数组解码 preserved_episode_ids，杜绝逗号切碎 repr 元组
        pres_raw = str(row.get("preserved_episode_ids") or "").strip()
        preserved_ids: tuple[str, ...] = ()
        if pres_raw:
            try:
                parsed_pres = json.loads(pres_raw)
                if isinstance(parsed_pres, list):
                    preserved_ids = tuple(str(x) for x in parsed_pres if x)
                else:
                    preserved_ids = (pres_raw,)
            except json.JSONDecodeError:
                preserved_ids = tuple(x for x in pres_raw.split(",") if x)

        disp = str(row.get("state") or "NONE")
        exact_mat = row.get("exact_maturity")
        exact_mat_str = str(exact_mat) if exact_mat is not None else None
        persisted_elig = row.get("effective_eligibility")
        if persisted_elig is not None and str(persisted_elig) in {
            "TRUE",
            "FALSE",
            "UNKNOWN",
        }:
            elig = str(persisted_elig)
        else:
            elig = (
                "TRUE"
                if (
                    e_ord is None
                    and disp != "NONE"
                    and str(row.get("tracking") or "") == "ACTIVE"
                )
                else "FALSE"
                if (e_ord is not None or disp == "NONE")
                else "UNKNOWN"
            )
        # P1-24a：effective_bucket 恢复严格优先使用 exact_maturity 而非滞回展示档 display_maturity
        bucket_source = (
            exact_mat_str
            if (exact_mat_str is not None and exact_mat_str in BUCKET_MAP)
            else disp
        )
        st = D2EpisodeState(
            ts_code=ts_code,
            entity_type="STOCK",
            trade_date=td,
            ordinal=date_to_ordinal[td],
            rule_identity=rules.identity,
            episode_id=ep_id,
            event_id=row.get("event_id"),
            episode_class=str(row.get("episode_class") or "CORE"),
            scenario=str(row.get("scenario") or "CORE_EARLY"),
            birth_date=b_dt,
            birth_ordinal=b_ord,
            parent_episode_id=row.get("parent_episode_id"),
            anchor_price=_d2_str_to_frac(ep_map.get("anc"), positive=True)
            or to_fraction(row.get("anchor_price"), positive=True),
            invalidation_line=_d2_str_to_frac(ep_map.get("inv"), positive=True)
            or to_fraction(row.get("invalidation_line"), positive=True),
            linked_anchor_id=row.get("linked_anchor_id"),
            exact_maturity=exact_mat_str,
            lower_bound_maturity=str(row.get("lower_bound_maturity") or "NONE"),
            upper_bound_maturity=str(row.get("qual_upper_bound") or "NONE"),
            display_maturity=disp,
            last_valid_state=str(row.get("last_valid_state") or disp),
            effective_eligibility=elig,
            effective_bucket=BUCKET_MAP.get(bucket_source) if elig == "TRUE" else None,
            validity=str(row.get("validity") or "UNKNOWN"),
            freshness=str(row.get("freshness") or "STALE"),
            health_bucket=str(row.get("health_bucket") or "UNKNOWN"),
            tracking=str(row.get("tracking") or "CLOSED"),
            downgrade_target=row.get("downgrade_target"),
            downgrade_streak=int(row.get("downgrade_streak") or 0),
            no_improve_streak=int(row.get("no_improve_streak") or 0),
            frozen_improve_baseline=_d2_str_to_frac(ep_map.get("base"))
            or to_fraction(row.get("frozen_improve_baseline")),
            last_improve_date=row.get("last_improve_date"),
            last_valid_session=row.get("last_valid_session"),
            interrupted_kind=str(row.get("interrupted_kind") or "NONE"),
            exit_date=e_dt,
            exit_ordinal=e_ord,
            termination_reason=row.get("termination_reason"),
            track_until_date=row.get("track_until_date"),
            reentry_count=int(row.get("reentry_count") or 0),
            reentry_armed=bool(row.get("reentry_armed") or False),
            is_left_censored=bool(row.get("is_left_censored") or False),
            preserved_episode_ids=preserved_ids,
            transitions=transitions,
            peak=pk,
        )
        out.setdefault(ts_code, []).append(st)
    return out


__all__ = [
    "BUCKET_MAP",
    "D2_REDUCER_CONTRACT",
    "DEFAULT_D2_RULES",
    "EXTENSIONS",
    "MATURITIES",
    "D2DayInput",
    "D2EpisodeState",
    "D2Rules",
    "advance_stock_d2_two_pass",
    "d2_states_to_polars_df",
    "evaluate_health_bucket",
    "reduce_d2_episode",
    "restore_d2_states_from_polars_df",
    "select_maturity_bounds",
    "select_primary_episode",
]
