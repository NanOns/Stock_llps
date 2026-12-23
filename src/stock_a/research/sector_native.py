"""R03 正式板块 Native、Wilson 宽度、三档资格、前态健康、LOO、风险与 Priority 纯核算法。

严格遵循 ALG-21/22/23/25/30/31/32 与 §9.2/9.4/9.9/10.2/11.2/11.7：
- 绝不在本模块内执行任何磁盘或网络 I/O；
- 所有三态均显式区分 TRUE / FALSE / UNKNOWN / NA；
- Wilson 区间采用 Decimal 高精度计算，不引入约等于 epsilon。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from functools import lru_cache
import heapq
from statistics import median
from typing import Any

from stock_a.domain.market_presentation import classify_market_breadth


def tri(state: bool | None, reason: str | None = None) -> dict[str, Any]:
    """构造标准三态字典。"""
    if state is True:
        return {"state": "TRUE", "reason": None, "reasons": ()}
    if state is False:
        reasons = (reason,) if reason else ()
        return {"state": "FALSE", "reason": reason, "reasons": reasons}
    eff_reason = reason or "INPUT_UNKNOWN"
    return {"state": "UNKNOWN", "reason": eff_reason, "reasons": (eff_reason,)}


def _collect_item_reasons(item: Mapping[str, Any], default_reason: str) -> list[str]:
    """从三态子项提取全部原因码，兼容仅含 reason 的字典。"""
    raw_reasons = item.get("reasons")
    if isinstance(raw_reasons, (list, tuple)) and raw_reasons:
        return [str(r) for r in raw_reasons if r]
    r = item.get("reason")
    return [str(r or default_reason)]


def tri_and(*items: Mapping[str, Any]) -> dict[str, Any]:
    """Kleene 三态逻辑与：任一 FALSE 支配 UNKNOWN，并收集全部失败/未知原因。"""
    false_reasons: list[str] = []
    unknown_reasons: list[str] = []
    for item in items:
        state = item["state"]
        if state == "FALSE":
            false_reasons.extend(_collect_item_reasons(item, "CONDITION_FALSE"))
        elif state != "TRUE":
            unknown_reasons.extend(_collect_item_reasons(item, "INPUT_UNKNOWN"))
    if false_reasons:
        dedup = tuple(dict.fromkeys(false_reasons))
        return {"state": "FALSE", "reason": dedup[0], "reasons": dedup}
    if unknown_reasons:
        dedup = tuple(dict.fromkeys(unknown_reasons))
        return {"state": "UNKNOWN", "reason": dedup[0], "reasons": dedup}
    return {"state": "TRUE", "reason": None, "reasons": ()}


def tri_or(*items: Mapping[str, Any]) -> dict[str, Any]:
    """Kleene 三态逻辑或：任一 TRUE 支配 UNKNOWN，并收集全部失败/未知原因。"""
    false_reasons: list[str] = []
    unknown_reasons: list[str] = []
    has_true = False
    for item in items:
        state = item["state"]
        if state == "TRUE":
            has_true = True
        elif state == "FALSE":
            false_reasons.extend(_collect_item_reasons(item, "CONDITION_FALSE"))
        else:
            unknown_reasons.extend(_collect_item_reasons(item, "INPUT_UNKNOWN"))
    if has_true:
        return {"state": "TRUE", "reason": None, "reasons": ()}
    if unknown_reasons:
        dedup = tuple(dict.fromkeys(unknown_reasons))
        return {"state": "UNKNOWN", "reason": dedup[0], "reasons": dedup}
    dedup_false = tuple(dict.fromkeys(false_reasons))
    return {
        "state": "FALSE",
        "reason": dedup_false[0] if dedup_false else None,
        "reasons": dedup_false,
    }


def _join_reasons(tri_result: Mapping[str, Any]) -> str | None:
    """将三态结果中的全部原因码以 ';' 去重拼接为可读原因串。"""
    reasons = tri_result.get("reasons")
    if isinstance(reasons, (list, tuple)) and reasons:
        dedup = list(dict.fromkeys(str(r) for r in reasons if r))
        return ";".join(dedup) if dedup else None
    r = tri_result.get("reason")
    return str(r) if r else None


def _to_fraction(value: Any) -> Fraction | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Fraction):
        return value
    if isinstance(value, (int, str, Decimal)):
        try:
            f = Fraction(value)
            return f
        except (ValueError, ZeroDivisionError):
            return None
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        return Fraction(str(value))
    return None


@dataclass(frozen=True)
class MemberSlot:
    """日期有效板块声明成员槽位（保留未映射 slot，同实体别名去重）。"""

    slot_id: str
    entity_id: str | None  # 已映射稳定证券身份，未映射为 None
    symbol: str | None


def normalize_member_slots(slots: Iterable[MemberSlot]) -> tuple[MemberSlot, ...]:
    """按实体身份去重（同实体仅保留一次），未映射 slot 各自保留。"""
    seen_entities: set[str] = set()
    normalized: list[MemberSlot] = []
    for slot in sorted(slots, key=lambda s: (s.entity_id or "", s.slot_id)):
        if slot.entity_id is not None:
            if slot.entity_id in seen_entities:
                continue
            seen_entities.add(slot.entity_id)
        normalized.append(slot)
    return tuple(normalized)


def compute_membership_delta(
    members_t: Sequence[MemberSlot],
    members_u: Sequence[MemberSlot],
) -> dict[str, Any]:
    """比较两日完整成员集合，区分共同成员、加入、退出与未映射槽位。"""
    norm_t = normalize_member_slots(members_t)
    norm_u = normalize_member_slots(members_u)
    map_t = {s.entity_id: s for s in norm_t if s.entity_id is not None}
    map_u = {s.entity_id: s for s in norm_u if s.entity_id is not None}
    unmapped_t = [s.slot_id for s in norm_t if s.entity_id is None]
    unmapped_u = [s.slot_id for s in norm_u if s.entity_id is None]
    common_ids = sorted(set(map_t) & set(map_u))
    joined_ids = sorted(set(map_t) - set(map_u))
    exited_ids = sorted(set(map_u) - set(map_t))
    return {
        "n_t": len(norm_t),
        "n_u": len(norm_u),
        "common_entity_ids": common_ids,
        "joined_entity_ids": joined_ids,
        "exited_entity_ids": exited_ids,
        "unmapped_t": unmapped_t,
        "unmapped_u": unmapped_u,
    }


def _midrank_percentile(values: Sequence[Fraction], own: Fraction) -> Fraction | None:
    """同类型合格全集按中秩计算 0..100 百分位；peer_n < 2 时返回 None。"""
    if len(values) < 2:
        return None
    less = sum(1 for v in values if v < own)
    equal = sum(1 for v in values if v == own)
    return (
        Fraction(100)
        * (Fraction(less) + Fraction(equal - 1, 2))
        / Fraction(len(values) - 1)
    )


@lru_cache(maxsize=65536)
def _wilson_bound_cached(success: int, total: int, z_str: str) -> Decimal:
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


def compute_wilson_interval(
    k: int,
    f: int,
    u: int,
    *,
    threshold: Fraction = Fraction(1, 20),
    z_str: str = "1.96",
) -> dict[str, Any]:
    """计算 ALG-22 Wilson 区间，采用 Decimal 高精度避免浮点误差改变等号边界。"""
    n = k + f + u
    if n <= 0 or k < 0 or f < 0 or u < 0:
        return {
            "n": n,
            "k": k,
            "f": f,
            "u": u,
            "point_value": None,
            "lower": None,
            "upper": None,
            "meets_threshold": tri(None, "WILSON_EMPTY_DENOMINATOR"),
        }

    lower = _wilson_bound_cached(k, n, z_str)
    upper = _wilson_bound_cached(k + u, n, z_str) if u > 0 else lower
    point_value = lower if u == 0 else None
    thresh_dec = Decimal(threshold.numerator) / Decimal(threshold.denominator)

    if lower >= thresh_dec:
        meets = tri(True)
    elif upper < thresh_dec:
        meets = tri(False, "WILSON_BELOW_THRESHOLD")
    else:
        meets = tri(None, "WILSON_INTERVAL_SPANS_THRESHOLD")

    return {
        "n": n,
        "k": k,
        "f": f,
        "u": u,
        "point_value": str(point_value) if point_value is not None else None,
        "lower": str(lower),
        "upper": str(upper),
        "meets_threshold": meets,
    }


def _resolve_concentration_member_amount(
    obs: Mapping[str, Any] | None,
) -> Fraction | None:
    """解析单成员在成交额集中度聚合中的合法金额（仅用于集中度，不写回 Raw 或其他指标）。

    - 正常交易且具备合法非负 raw_amount：返回该精确金额；
    - 已确认当日整日停牌（actual_quote_state == 'CONFIRMED_SUSPENSION'）且无相反成交证据
      （无正/负 raw_amount、无正/负 raw_volume、无 suspension_trade_conflict）：按 0 计入；
    - 停牌与正/负成交冲突、无证缺 Bar、正常交易缺金额或金额非法：返回 None（UNKNOWN）。
    """
    if obs is None:
        return None
    q_state = obs.get("actual_quote_state")
    amt = _to_fraction(obs.get("raw_amount"))
    vol = _to_fraction(obs.get("raw_volume"))
    if q_state == "CONFIRMED_SUSPENSION":
        if obs.get("suspension_trade_conflict") is True:
            return None
        if amt is not None and amt != 0:
            return None
        if vol is not None and vol != 0:
            return None
        return Fraction(0)
    if amt is None or amt < 0:
        return None
    return amt


def compute_concentration(
    members: Sequence[MemberSlot],
    raw_amounts_by_entity: Mapping[str, Any],
) -> dict[str, Any]:
    """按完整 M 的规范 RAW 金额计算 top1 与 top3 集中度；缺一金额 UNKNOWN，全 0 NA。"""
    n = len(members)
    if n == 0:
        return {
            "status": "NA",
            "top1_concentration": None,
            "top3_concentration": None,
            "reason": "EMPTY_BOARD",
        }
    amounts: list[Fraction] = []
    for slot in members:
        if slot.entity_id is None:
            return {
                "status": "UNKNOWN",
                "top1_concentration": None,
                "top3_concentration": None,
                "reason": "UNMAPPED_MEMBER_AMOUNT_UNKNOWN",
            }
        amt = _to_fraction(raw_amounts_by_entity.get(slot.entity_id))
        if amt is None or amt < 0:
            return {
                "status": "UNKNOWN",
                "top1_concentration": None,
                "top3_concentration": None,
                "reason": "MEMBER_RAW_AMOUNT_UNKNOWN",
            }
        amounts.append(amt)

    total = sum(amounts, Fraction(0))
    if total <= 0:
        return {
            "status": "NA",
            "top1_concentration": None,
            "top3_concentration": None,
            "reason": "ZERO_TOTAL_RAW_AMOUNT",
        }
    ordered = sorted(amounts, reverse=True)
    top1 = ordered[0] / total
    top3 = sum(ordered[:3], Fraction(0)) / total
    return {
        "status": "OBSERVED",
        "top1_concentration": top1,
        "top3_concentration": top3,
        "reason": None,
    }


def _endpoint_primitive_gate(
    known_values: Sequence[Fraction], n: int
) -> tuple[bool, str | None]:
    """ALG-21/§11.2 独立原语质量门：至少 5 个已知且 |E_x| / n >= 0.8。"""
    if n < 5:
        return False, "MEMBER_COUNT_BELOW_5"
    if len(known_values) < 5:
        return False, "KNOWN_COUNT_BELOW_5"
    if 5 * len(known_values) < 4 * n:
        return False, "COVERAGE_BELOW_0_8"
    return True, None


def compute_endpoint_board_primitives(
    *,
    board_id: str,
    board_kind: str,
    members: Sequence[MemberSlot],
    observations: Mapping[str, Mapping[str, Any]],
    coordinate_ready: bool,
    membership_complete: bool = True,
) -> dict[str, Any]:
    """计算单日单板块的完整 Native 原语（不含同日 peer 排名与跨日差）。"""
    norm_members = normalize_member_slots(members)
    n = len(norm_members)
    actual_count = 0
    suspended_count = 0
    unknown_quote_count = 0
    isolated_count = 0

    ret1_vals: list[Fraction] = []
    ret5_vals: list[Fraction] = []
    ret20_vals: list[Fraction] = []
    above_ma20_flags: list[bool] = []
    amr20_vals: list[Fraction] = []
    seed_k = 0
    seed_f = 0
    seed_u = 0

    for slot in norm_members:
        obs = observations.get(slot.entity_id) if slot.entity_id is not None else None
        if obs is None:
            unknown_quote_count += 1
            seed_u += 1
            continue

        q_state = obs.get("actual_quote_state")
        if q_state == "TRUE":
            actual_count += 1
        elif q_state in {"CONFIRMED_SUSPENSION", "FALSE"}:
            suspended_count += 1
        elif q_state == "ISOLATED":
            isolated_count += 1
        else:
            unknown_quote_count += 1

        r1 = _to_fraction(obs.get("ret1"))
        if r1 is not None:
            ret1_vals.append(r1)
        r5 = _to_fraction(obs.get("ret5"))
        if r5 is not None:
            ret5_vals.append(r5)
        r20 = _to_fraction(obs.get("ret20"))
        if r20 is not None:
            ret20_vals.append(r20)
        abv = obs.get("above_ma20")
        if isinstance(abv, bool):
            above_ma20_flags.append(abv)
        amr = _to_fraction(obs.get("amr20"))
        if amr is not None:
            amr20_vals.append(amr)

        s_state = obs.get("seed_state")
        if s_state == "TRUE":
            seed_k += 1
        elif s_state == "FALSE":
            seed_f += 1
        else:
            seed_u += 1

    quote_cov = Fraction(actual_count, n) if n > 0 and membership_complete else None
    quote_gate = (
        tri(None, "MEMBERSHIP_INCOMPLETE")
        if not membership_complete
        else tri(
            n >= 5 and actual_count >= 5 and 5 * actual_count >= 4 * n,
            "QUOTE_COVERAGE_OR_SIZE_UNMET",
        )
    )
    safety = tri_and(
        quote_gate,
        tri(coordinate_ready, "COORDINATE_NOT_READY"),
    )

    if not membership_complete:
        rs5_ok, rs5_reason = False, "MEMBERSHIP_INCOMPLETE"
        rs20_ok, rs20_reason = False, "MEMBERSHIP_INCOMPLETE"
        b_ok, b_reason = False, "MEMBERSHIP_INCOMPLETE"
        ma_ok, ma_reason = False, "MEMBERSHIP_INCOMPLETE"
        amr_ok, amr_reason = False, "MEMBERSHIP_INCOMPLETE"
    else:
        rs5_ok, rs5_reason = _endpoint_primitive_gate(ret5_vals, n)
        rs20_ok, rs20_reason = _endpoint_primitive_gate(ret20_vals, n)
        b_ok, b_reason = _endpoint_primitive_gate(ret1_vals, n)
        ma_ok = (
            n >= 5 and len(above_ma20_flags) >= 5 and 5 * len(above_ma20_flags) >= 4 * n
        )
        ma_reason = None if ma_ok else "MA20_GATE_UNMET"
        amr_ok, amr_reason = _endpoint_primitive_gate(amr20_vals, n)

    rs5_val = Fraction(median(ret5_vals)) if rs5_ok else None
    rs20_val = Fraction(median(ret20_vals)) if rs20_ok else None
    breadth_val = (
        Fraction(sum(1 for v in ret1_vals if v > 0), len(ret1_vals)) if b_ok else None
    )
    ma20_val = (
        Fraction(sum(1 for v in above_ma20_flags if v), len(above_ma20_flags))
        if ma_ok
        else None
    )
    amr20_val = Fraction(median(amr20_vals)) if amr_ok else None

    if membership_complete:
        wilson = compute_wilson_interval(
            seed_k, seed_f, seed_u, threshold=Fraction(1, 20)
        )
        raw_amounts = {
            slot.entity_id: _resolve_concentration_member_amount(
                observations.get(slot.entity_id)
            )
            for slot in norm_members
            if slot.entity_id is not None and slot.entity_id in observations
        }
        concentration = compute_concentration(norm_members, raw_amounts)
    else:
        wilson = {
            "n": n,
            "k": seed_k,
            "f": seed_f,
            "u": seed_u,
            "point_value": None,
            "lower": None,
            "upper": None,
            "meets_threshold": tri(None, "MEMBERSHIP_INCOMPLETE"),
        }
        concentration = {
            "status": "UNKNOWN",
            "top1_concentration": None,
            "top3_concentration": None,
            "reason": "MEMBERSHIP_INCOMPLETE",
        }

    unmapped_count = sum(1 for slot in norm_members if slot.entity_id is None)
    return {
        "board_id": board_id,
        "board_kind": board_kind,
        "members": norm_members,
        "membership_complete": membership_complete,
        "unmapped_count": unmapped_count,
        "n": n,
        "actual_quote_count": actual_count,
        "suspended_count": suspended_count,
        "unknown_quote_count": unknown_quote_count,
        "isolated_count": isolated_count,
        "quote_coverage": quote_cov,
        "safety": safety,
        "safety_reason": _join_reasons(safety),
        "rs5": {"value": rs5_val, "known": len(ret5_vals), "reason": rs5_reason},
        "rs5_reason": rs5_reason,
        "rs20": {"value": rs20_val, "known": len(ret20_vals), "reason": rs20_reason},
        "rs20_reason": rs20_reason,
        "breadth": {"value": breadth_val, "known": len(ret1_vals), "reason": b_reason},
        "breadth_reason": b_reason,
        "ma20_width": {
            "value": ma20_val,
            "known": len(above_ma20_flags),
            "reason": ma_reason,
        },
        "ma20_reason": ma_reason,
        "amr20_median": {
            "value": amr20_val,
            "known": len(amr20_vals),
            "reason": amr_reason,
        },
        "amr20_reason": amr_reason,
        "seed_k": seed_k,
        "seed_f": seed_f,
        "seed_u": seed_u,
        "seed_wilson": wilson,
        "concentration": concentration,
        "concentration_status": concentration["status"],
        "concentration_reason": concentration["reason"],
        "observations": observations,
    }


def _midrank_percentile_sorted(
    sorted_values: Sequence[Fraction], own: Fraction
) -> Fraction | None:
    """在已排序全集上按中秩计算 0..100 百分位，与 _midrank_percentile 严格等价。"""
    n = len(sorted_values)
    if n < 2:
        return None
    lo = bisect_left(sorted_values, own)
    hi = bisect_right(sorted_values, own)
    return Fraction(50 * (lo + hi - 1), n - 1)


def _build_sorted_peer_index(
    endpoint_boards: Mapping[Any, Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    """按 board_kind 预排序合格板块的 RS5/RS20 列表，供全量排名与 LOO 增量排名复用。"""
    peer_counts: dict[str, int] = {}
    rs5_by_kind: dict[str, list[Fraction]] = {}
    rs20_by_kind: dict[str, list[Fraction]] = {}
    for board in endpoint_boards.values():
        if board["safety"]["state"] != "TRUE":
            continue
        bk = board["board_kind"]
        peer_counts[bk] = peer_counts.get(bk, 0) + 1
        v5 = board["rs5"]["value"]
        if v5 is not None:
            rs5_by_kind.setdefault(bk, []).append(v5)
        v20 = board["rs20"]["value"]
        if v20 is not None:
            rs20_by_kind.setdefault(bk, []).append(v20)
    index: dict[str, dict[str, Any]] = {}
    for bk, p_cnt in peer_counts.items():
        s5 = sorted(rs5_by_kind.get(bk, ()))
        s20 = sorted(rs20_by_kind.get(bk, ()))
        index[bk] = {
            "peer_count": p_cnt,
            "rs5_sorted": s5,
            "rs5_floats": [float(v) for v in s5],
            "rs20_sorted": s20,
            "rs20_floats": [float(v) for v in s20],
        }
    return index


def _rank_endpoint_subset_incremental(
    *,
    base_prim: Mapping[Any, Mapping[str, Any]],
    base_rank_index: Mapping[str, Mapping[str, Any]],
    updated_prim: Mapping[Any, Mapping[str, Any]],
    target_keys: Iterable[Any],
) -> dict[Any, dict[str, Any]]:
    """LOO 增量排名：仅对 target_keys 精确重算百分位，与全量 rank_endpoint_boards 100% 数学恒等。"""
    rs5_deltas_by_kind: dict[
        str, list[tuple[Fraction | None, float, Fraction | None, float]]
    ] = {}
    rs20_deltas_by_kind: dict[
        str, list[tuple[Fraction | None, float, Fraction | None, float]]
    ] = {}
    peer_delta_by_kind: dict[str, int] = {}
    rs5_delta_by_kind: dict[str, int] = {}
    rs20_delta_by_kind: dict[str, int] = {}

    for uk, new_b in updated_prim.items():
        old_b = base_prim[uk]
        bk = new_b["board_kind"]
        old_safe = old_b["safety"]["state"] == "TRUE"
        new_safe = new_b["safety"]["state"] == "TRUE"
        if old_safe != new_safe:
            peer_delta_by_kind[bk] = peer_delta_by_kind.get(bk, 0) + (
                1 if new_safe else -1
            )
        old_v5 = old_b["rs5"]["value"] if old_safe else None
        new_v5 = new_b["rs5"]["value"] if new_safe else None
        if old_v5 != new_v5:
            rs5_deltas_by_kind.setdefault(bk, []).append(
                (
                    old_v5,
                    float(old_v5) if old_v5 is not None else 0.0,
                    new_v5,
                    float(new_v5) if new_v5 is not None else 0.0,
                )
            )
            if (old_v5 is not None) != (new_v5 is not None):
                rs5_delta_by_kind[bk] = rs5_delta_by_kind.get(bk, 0) + (
                    1 if new_v5 is not None else -1
                )
        old_v20 = old_b["rs20"]["value"] if old_safe else None
        new_v20 = new_b["rs20"]["value"] if new_safe else None
        if old_v20 != new_v20:
            rs20_deltas_by_kind.setdefault(bk, []).append(
                (
                    old_v20,
                    float(old_v20) if old_v20 is not None else 0.0,
                    new_v20,
                    float(new_v20) if new_v20 is not None else 0.0,
                )
            )
            if (old_v20 is not None) != (new_v20 is not None):
                rs20_delta_by_kind[bk] = rs20_delta_by_kind.get(bk, 0) + (
                    1 if new_v20 is not None else -1
                )

    def _inc_pct(
        base_sorted: Sequence[Fraction],
        base_floats: Sequence[float],
        total_n: int,
        own: Fraction | None,
        val_deltas: Sequence[tuple[Fraction | None, float, Fraction | None, float]],
    ) -> Fraction | None:
        if own is None or total_n < 2:
            return None
        own_f = float(own)
        flo = bisect_left(base_floats, own_f)
        fhi = bisect_right(base_floats, own_f)
        less = flo
        equal = 0
        for idx in range(flo, fhi):
            bv = base_sorted[idx]
            if bv < own:
                less += 1
            elif bv == own:
                equal += 1
            else:
                break
        for ov, of, nv, nf in val_deltas:
            if ov is not None:
                if of < own_f:
                    less -= 1
                elif of == own_f:
                    if ov < own:
                        less -= 1
                    elif ov == own:
                        equal -= 1
            if nv is not None:
                if nf < own_f:
                    less += 1
                elif nf == own_f:
                    if nv < own:
                        less += 1
                    elif nv == own:
                        equal += 1
        return Fraction(50 * (2 * less + equal - 1), total_n - 1)

    ranked: dict[Any, dict[str, Any]] = {}
    for bkey in target_keys:
        if bkey in updated_prim:
            board = updated_prim[bkey]
        elif bkey in base_prim:
            board = base_prim[bkey]
        else:
            continue
        copied = dict(board)
        if board["safety"]["state"] != "TRUE":
            copied["rs5_pct"] = None
            copied["rs20_pct"] = None
            copied["peer_count"] = 0
            copied["rs5_peer_count"] = 0
            copied["rs20_peer_count"] = 0
            ranked[bkey] = copied
            continue
        bk = board["board_kind"]
        b_idx = base_rank_index.get(bk)
        base_p = int(b_idx["peer_count"]) if b_idx else 0
        base_s5: Sequence[Fraction] = b_idx["rs5_sorted"] if b_idx else ()
        base_f5: Sequence[float] = b_idx["rs5_floats"] if b_idx else ()
        base_s20: Sequence[Fraction] = b_idx["rs20_sorted"] if b_idx else ()
        base_f20: Sequence[float] = b_idx["rs20_floats"] if b_idx else ()
        eff_peer = base_p + peer_delta_by_kind.get(bk, 0)
        eff_n5 = len(base_s5) + rs5_delta_by_kind.get(bk, 0)
        eff_n20 = len(base_s20) + rs20_delta_by_kind.get(bk, 0)
        copied["rs5_pct"] = _inc_pct(
            base_s5,
            base_f5,
            eff_n5,
            board["rs5"]["value"],
            rs5_deltas_by_kind.get(bk, ()),
        )
        copied["rs20_pct"] = _inc_pct(
            base_s20,
            base_f20,
            eff_n20,
            board["rs20"]["value"],
            rs20_deltas_by_kind.get(bk, ()),
        )
        copied["peer_count"] = eff_peer
        copied["rs5_peer_count"] = eff_n5
        copied["rs20_peer_count"] = eff_n20
        ranked[bkey] = copied
    return ranked


def rank_endpoint_boards(
    endpoint_boards: Mapping[Any, dict[str, Any]],
) -> dict[Any, dict[str, Any]]:
    """对同日同类型合格板块全集独立计算 RS5_pct 与 RS20_pct（ALG-21）。"""
    peer_index = _build_sorted_peer_index(endpoint_boards)

    ranked: dict[Any, dict[str, Any]] = {}
    for board_key, board in endpoint_boards.items():
        copied = dict(board)
        if board["safety"]["state"] != "TRUE":
            copied["rs5_pct"] = None
            copied["rs20_pct"] = None
            copied["peer_count"] = 0
            copied["rs5_peer_count"] = 0
            copied["rs20_peer_count"] = 0
            ranked[board_key] = copied
            continue
        b_idx = peer_index.get(board["board_kind"])
        rs5_sorted: Sequence[Fraction] = b_idx["rs5_sorted"] if b_idx else ()
        rs20_sorted: Sequence[Fraction] = b_idx["rs20_sorted"] if b_idx else ()
        own5 = board["rs5"]["value"]
        own20 = board["rs20"]["value"]
        copied["rs5_pct"] = (
            _midrank_percentile_sorted(rs5_sorted, own5) if own5 is not None else None
        )
        copied["rs20_pct"] = (
            _midrank_percentile_sorted(rs20_sorted, own20)
            if own20 is not None
            else None
        )
        copied["peer_count"] = int(b_idx["peer_count"]) if b_idx else 0
        copied["rs5_peer_count"] = len(rs5_sorted)
        copied["rs20_peer_count"] = len(rs20_sorted)
        ranked[board_key] = copied
    return ranked


def _common_member_delta(
    members_t: Sequence[MemberSlot],
    obs_t: Mapping[str, Mapping[str, Any]],
    members_u: Sequence[MemberSlot],
    obs_u: Mapping[str, Mapping[str, Any]],
    field: str,
    *,
    membership_complete_t: bool = True,
    membership_complete_u: bool = True,
    unmapped_t: int = 0,
    unmapped_u: int = 0,
) -> dict[str, Any]:
    """在 M_t ∩ M_u 且两端 E_x 交集上重算共同成员宽度/MA 变化（ALG-21）。"""
    membership = compute_membership_delta(members_t, members_u)
    eff_unmapped_t = max(unmapped_t, len(membership["unmapped_t"]))
    eff_unmapped_u = max(unmapped_u, len(membership["unmapped_u"]))
    common_ids = membership["common_entity_ids"]
    vals_t: list[Any] = []
    vals_u: list[Any] = []
    for eid in common_ids:
        vt = obs_t.get(eid, {}).get(field)
        vu = obs_u.get(eid, {}).get(field)
        if field == "ret1":
            ft, fu = _to_fraction(vt), _to_fraction(vu)
            if ft is not None and fu is not None:
                vals_t.append(ft)
                vals_u.append(fu)
        elif field == "above_ma20":
            if isinstance(vt, bool) and isinstance(vu, bool):
                vals_t.append(vt)
                vals_u.append(vu)

    common_known_count = len(vals_t)
    if (
        not membership_complete_t
        or not membership_complete_u
        or eff_unmapped_t > 0
        or eff_unmapped_u > 0
    ):
        membership_incomplete = {
            **membership,
            "joined_entity_ids": (),
            "exited_entity_ids": (),
        }
        return {
            "delta": None,
            "common_eval_count": common_known_count,
            "common_known_count": common_known_count,
            "membership_delta": membership_incomplete,
            "membership_delta_status": "UNKNOWN",
            "joined_entity_ids": (),
            "exited_entity_ids": (),
            "reason": "MEMBERSHIP_INCOMPLETE",
        }

    n_t = membership["n_t"]
    n_u = membership["n_u"]
    if (
        n_t < 5
        or n_u < 5
        or common_known_count < 5
        or 5 * common_known_count < 4 * max(n_t, n_u)
    ):
        return {
            "delta": None,
            "common_eval_count": common_known_count,
            "common_known_count": common_known_count,
            "membership_delta": membership,
            "membership_delta_status": "OBSERVED",
            "joined_entity_ids": tuple(membership["joined_entity_ids"]),
            "exited_entity_ids": tuple(membership["exited_entity_ids"]),
            "reason": "COMMON_COVERAGE_UNMET",
        }

    if field == "ret1":
        rate_t = Fraction(sum(1 for v in vals_t if v > 0), len(vals_t))
        rate_u = Fraction(sum(1 for v in vals_u if v > 0), len(vals_u))
    else:
        rate_t = Fraction(sum(1 for v in vals_t if v), len(vals_t))
        rate_u = Fraction(sum(1 for v in vals_u if v), len(vals_u))

    return {
        "delta": rate_t - rate_u,
        "common_eval_count": common_known_count,
        "common_known_count": common_known_count,
        "membership_delta": membership,
        "membership_delta_status": "OBSERVED",
        "joined_entity_ids": tuple(membership["joined_entity_ids"]),
        "exited_entity_ids": tuple(membership["exited_entity_ids"]),
        "reason": None,
    }


def evaluate_sector_raw_qualification(
    native_t: Mapping[str, Any],
    *,
    dq5: Fraction | None,
    breadth_delta3: Fraction | None,
    ma20_delta3: Fraction | None,
) -> dict[str, Any]:
    """按 §11.2 精确条件与 Kleene 三态归约三档 raw 资格。"""
    safety = native_t["safety"]
    rs5_pct = native_t.get("rs5_pct")
    rs20_pct = native_t.get("rs20_pct")
    breadth = native_t["breadth"]["value"]
    ma20 = native_t["ma20_width"]["value"]
    seed_gate = native_t["seed_wilson"]["meets_threshold"]
    top1 = native_t["concentration"].get("top1_concentration")

    def ge(val: Fraction | None, thr: Fraction, reason: str) -> dict[str, Any]:
        return tri(val >= thr, reason) if val is not None else tri(None, reason)

    def gt(val: Fraction | None, thr: Fraction, reason: str) -> dict[str, Any]:
        return tri(val > thr, reason) if val is not None else tri(None, reason)

    def le(val: Fraction | None, thr: Fraction, reason: str) -> dict[str, Any]:
        return tri(val <= thr, reason) if val is not None else tri(None, reason)

    prewatch_raw = tri_and(
        safety,
        ge(dq5, Fraction(3), "DQ5_BELOW_3"),
        tri_or(
            gt(breadth_delta3, Fraction(0), "BREADTH_DELTA3_NOT_POSITIVE"),
            gt(ma20_delta3, Fraction(0), "MA20_DELTA3_NOT_POSITIVE"),
        ),
        seed_gate,
    )
    warm_raw = tri_and(
        safety,
        ge(rs5_pct, Fraction(60), "RS5_PCT_BELOW_60"),
        ge(rs20_pct, Fraction(50), "RS20_PCT_BELOW_50"),
        ge(breadth, Fraction(1, 2), "BREADTH_BELOW_0_50"),
        ge(ma20, Fraction(1, 2), "MA20_BELOW_0_50"),
        seed_gate,
    )
    confirmed_raw = tri_and(
        warm_raw,
        ge(rs5_pct, Fraction(70), "RS5_PCT_BELOW_70"),
        ge(rs20_pct, Fraction(60), "RS20_PCT_BELOW_60"),
        ge(breadth, Fraction(55, 100), "BREADTH_BELOW_0_55"),
        ge(ma20, Fraction(55, 100), "MA20_BELOW_0_55"),
        ge(breadth_delta3, Fraction(0), "BREADTH_DELTA3_NEGATIVE"),
        ge(ma20_delta3, Fraction(0), "MA20_DELTA3_NEGATIVE"),
        le(top1, Fraction(1, 2), "TOP1_CONCENTRATION_ABOVE_0_50"),
    )
    return {
        "safety": safety,
        "prewatch_raw": prewatch_raw,
        "warm_raw": warm_raw,
        "confirmed_raw": confirmed_raw,
    }


_MATURITY_ORDER = {"NONE": 0, "PREWATCH": 1, "WARM": 2, "CONFIRMED": 3}
_VALID_MATURITIES = frozenset(_MATURITY_ORDER)


def advance_sector_maturity_and_health(
    raw_qual: Mapping[str, Mapping[str, Any]],
    *,
    dq5: Fraction | None,
    previous_state: Mapping[str, Any] | None,
    hard_damaged: bool = False,
    previous_session_missing: bool = False,
    prev_trade_date: date | None = None,
    session_gap: int | None = None,
) -> dict[str, Any]:
    """按 §10.2 计算今日有效资格、2日滞后展示成熟、PREWATCH 10日退出与板块 health。"""
    c_state = raw_qual["confirmed_raw"]["state"]
    w_state = raw_qual["warm_raw"]["state"]
    p_state = raw_qual["prewatch_raw"]["state"]

    # 上下界推导
    if c_state == "TRUE":
        lower = "CONFIRMED"
    elif w_state == "TRUE":
        lower = "WARM"
    elif p_state == "TRUE":
        lower = "PREWATCH"
    else:
        lower = "NONE"

    if c_state != "FALSE":
        upper = "CONFIRMED"
    elif w_state != "FALSE":
        upper = "WARM"
    elif p_state != "FALSE":
        upper = "PREWATCH"
    else:
        upper = "NONE"

    effective_maturity = lower if lower == upper else "UNKNOWN"

    # 板块健康：仅用独立 dq5（>3 IMPROVING, <-3 WEAKENING, 其余 STABLE）
    if hard_damaged:
        health = "DAMAGED"
    elif dq5 is None:
        health = "UNKNOWN"
    elif dq5 > Fraction(3):
        health = "IMPROVING"
    elif dq5 < Fraction(-3):
        health = "WEAKENING"
    else:
        health = "STABLE"

    prev_display = previous_state.get("display_maturity") if previous_state else None
    prev_effective = (
        previous_state.get("effective_maturity") if previous_state else None
    )
    prev_display_quality = (
        previous_state.get("display_quality") if previous_state else None
    )
    raw_last_known_display = (
        (
            previous_state.get("last_known_display")
            or previous_state.get("last_known_maturity")
        )
        if previous_state is not None
        else None
    )
    prev_last_known_display = (
        raw_last_known_display
        if raw_last_known_display in _VALID_MATURITIES
        else (prev_display if prev_display in _VALID_MATURITIES else None)
    )

    raw_last_known_effective = (
        (
            previous_state.get("last_known_effective")
            or previous_state.get("last_known_maturity")
        )
        if previous_state is not None
        else None
    )
    prev_last_known_effective = (
        raw_last_known_effective
        if raw_last_known_effective in _VALID_MATURITIES
        else (prev_effective if prev_effective in _VALID_MATURITIES else None)
    )

    _valid_exhaustion = frozenset({"HIGH", "MEDIUM", "LOW"})
    prev_exhaustion_level = "UNKNOWN"
    if previous_state is not None:
        raw_ex = previous_state.get("exhaustion_level")
        raw_prev_ex = previous_state.get("prev_exhaustion_level")
        if raw_ex in _valid_exhaustion:
            prev_exhaustion_level = str(raw_ex)
        elif raw_prev_ex in _valid_exhaustion:
            prev_exhaustion_level = str(raw_prev_ex)

    prev_downgrade_streak = int(
        previous_state.get("downgrade_streak", 0) if previous_state else 0
    )
    prev_downgrade_target = (
        previous_state.get("downgrade_target") if previous_state else None
    )
    prev_prewatch_age = int(
        previous_state.get("prewatch_no_improve_count", 0) if previous_state else 0
    )
    prev_dq5_base = _to_fraction(
        previous_state.get("prewatch_dq5_baseline") if previous_state else None
    )
    prev_prewatch_exited = bool(
        previous_state.get("prewatch_exited", False) if previous_state else False
    )

    if effective_maturity == "UNKNOWN":
        held_display = (
            prev_display
            if prev_display in _VALID_MATURITIES
            else prev_last_known_display
        )
        return {
            "effective_maturity": "UNKNOWN",
            "maturity_lower": lower,
            "maturity_upper": upper,
            "display_maturity": held_display or "UNKNOWN",
            "last_known_display": prev_last_known_display,
            "last_known_effective": prev_last_known_effective,
            "last_known_maturity": prev_last_known_display,
            "display_quality": "STALE" if held_display is not None else "UNKNOWN",
            "downgrade_streak": 0,
            "downgrade_target": None,
            "prewatch_no_improve_count": prev_prewatch_age,
            "prewatch_dq5_baseline": prev_dq5_base,
            "prewatch_exited": prev_prewatch_exited,
            "health": health,
            "prev_trade_date": prev_trade_date,
            "session_gap": session_gap,
            "prev_exhaustion_level": prev_exhaustion_level,
        }

    # 若昨日因 PREWATCH 10日无改善退出且今日仍仅达 PREWATCH，当日不重入
    prewatch_exited = False
    if prev_prewatch_exited and effective_maturity == "PREWATCH":
        effective_maturity = "NONE"
        prewatch_exited = True

    recovered_from_unknown = (
        prev_effective == "UNKNOWN"
        or prev_display_quality == "STALE"
        or prev_display == "UNKNOWN"
    )
    gap_after_prev = previous_state is not None and previous_session_missing
    if prev_display is None or prev_display == "UNKNOWN" or recovered_from_unknown:
        anchor = (
            prev_display
            if prev_display in _VALID_MATURITIES
            else prev_last_known_display
        )
        if (
            anchor is not None
            and _MATURITY_ORDER[effective_maturity] < _MATURITY_ORDER[anchor]
        ):
            display_maturity = anchor
            if gap_after_prev:
                # 中间缺日后恢复，禁止推进 downgrade_streak
                downgrade_streak = 0
                downgrade_target = None
            else:
                # 从 UNKNOWN 恢复后降级重新从 1 计数
                downgrade_streak = 1
                downgrade_target = effective_maturity
            display_quality = "STALE" if previous_session_missing else "OBSERVED"
        else:
            display_maturity = effective_maturity
            downgrade_streak = 0
            downgrade_target = None
            if previous_session_missing:
                display_quality = "STALE"
            elif anchor is not None or prev_last_known_effective is not None:
                display_quality = "OBSERVED"
            else:
                display_quality = "FIRST_OBSERVED"
    elif _MATURITY_ORDER[effective_maturity] > _MATURITY_ORDER[prev_display]:
        display_maturity = effective_maturity
        downgrade_streak = 0
        downgrade_target = None
        display_quality = "STALE" if previous_session_missing else "OBSERVED"
    elif _MATURITY_ORDER[effective_maturity] < _MATURITY_ORDER[prev_display]:
        if gap_after_prev:
            # 中间缺日后恢复，禁止推进 downgrade_streak
            downgrade_streak = 0
            downgrade_target = None
            display_maturity = prev_display
        else:
            if (
                prev_downgrade_streak >= 1
                and prev_downgrade_target in _MATURITY_ORDER
                and _MATURITY_ORDER[effective_maturity]
                <= _MATURITY_ORDER[prev_downgrade_target]
            ):
                downgrade_streak = prev_downgrade_streak + 1
            else:
                downgrade_streak = 1
            if downgrade_streak >= 2:
                display_maturity = effective_maturity
                downgrade_streak = 0
                downgrade_target = None
            else:
                display_maturity = prev_display
                downgrade_target = effective_maturity
        display_quality = "STALE" if previous_session_missing else "OBSERVED"
    else:
        display_maturity = prev_display
        downgrade_streak = 0
        downgrade_target = None
        display_quality = "STALE" if previous_session_missing else "OBSERVED"

    # PREWATCH 10 日无改善（同版 dq5 相对归零基准 < 3pp）退出；dq5 未知或中间缺日时不累加
    prewatch_no_improve_count = 0
    prewatch_dq5_baseline = None
    if display_maturity == "PREWATCH" and not prewatch_exited:
        if prev_display != "PREWATCH" or prev_dq5_base is None:
            prewatch_dq5_baseline = dq5
            prewatch_no_improve_count = 0
        elif dq5 is None or gap_after_prev:
            prewatch_dq5_baseline = prev_dq5_base
            prewatch_no_improve_count = prev_prewatch_age
        elif (dq5 - prev_dq5_base) >= Fraction(3):
            prewatch_dq5_baseline = dq5
            prewatch_no_improve_count = 0
        else:
            prewatch_dq5_baseline = prev_dq5_base
            prewatch_no_improve_count = prev_prewatch_age + 1
            if prewatch_no_improve_count >= 10:
                display_maturity = "NONE"
                effective_maturity = "NONE"
                prewatch_no_improve_count = 0
                prewatch_dq5_baseline = None
                prewatch_exited = True

    return {
        "effective_maturity": effective_maturity,
        "maturity_lower": lower,
        "maturity_upper": upper,
        "display_maturity": display_maturity,
        "last_known_display": display_maturity,
        "last_known_effective": effective_maturity,
        "last_known_maturity": effective_maturity,
        "display_quality": display_quality,
        "downgrade_streak": downgrade_streak,
        "downgrade_target": downgrade_target,
        "prewatch_no_improve_count": prewatch_no_improve_count,
        "prewatch_dq5_baseline": prewatch_dq5_baseline,
        "prewatch_exited": prewatch_exited,
        "health": health,
        "prev_trade_date": prev_trade_date,
        "session_gap": session_gap,
        "prev_exhaustion_level": prev_exhaustion_level,
    }


def compute_sector_exhaustion_risk(
    *,
    rs20_pct: Fraction | None,
    dq5: Fraction | None,
    breadth_delta3: Fraction | None,
) -> dict[str, Any]:
    """按 §9.4 计算板块 exhaustion 风险，完整 Kleene 归约：高优先可能成立且未知时不降判，已排除则继续。"""
    rs20_ge_80 = (
        tri(rs20_pct >= Fraction(80), "RS20_PCT_BELOW_80")
        if rs20_pct is not None
        else tri(None, "RS20_PCT_UNKNOWN")
    )
    high = tri_and(
        rs20_ge_80,
        tri(dq5 <= Fraction(-5), "DQ5_ABOVE_NEG5")
        if dq5 is not None
        else tri(None, "DQ5_UNKNOWN"),
        tri(breadth_delta3 <= Fraction(-5, 100), "BREADTH_DELTA3_ABOVE_NEG0_05")
        if breadth_delta3 is not None
        else tri(None, "BREADTH_DELTA3_UNKNOWN"),
    )
    if high["state"] == "TRUE":
        return {"level": "HIGH", "reason": None}
    if high["state"] == "UNKNOWN":
        return {"level": "UNKNOWN", "reason": high["reason"]}

    med = tri_and(
        rs20_ge_80,
        tri(dq5 < Fraction(0), "DQ5_NON_NEGATIVE")
        if dq5 is not None
        else tri(None, "DQ5_UNKNOWN"),
    )
    if med["state"] == "TRUE":
        return {"level": "MEDIUM", "reason": None}
    if med["state"] == "UNKNOWN":
        return {"level": "UNKNOWN", "reason": med["reason"]}
    return {"level": "LOW", "reason": med.get("reason")}


def _wilson_sort_lower(seed_wilson: Mapping[str, Any] | None) -> Fraction | None:
    """提取 §11.2 板块排序与 LOO 并列次序采用的 Wilson 保守下界（u=0 时恒等于 point_value）。"""
    if not isinstance(seed_wilson, Mapping):
        return None
    lower = _to_fraction(seed_wilson.get("lower"))
    if lower is not None:
        return lower
    return _to_fraction(seed_wilson.get("point_value"))


def compute_sector_emergence(
    *,
    dq5: Fraction | None,
    breadth_delta3: Fraction | None,
    seed_wilson_point: Fraction | None = None,
    seed_wilson_lower: Fraction | None = None,
    seed_wilson_upper: Fraction | None = None,
) -> dict[str, Any]:
    """按 ALG-32 / §11.2 计算板块 emergence 等级（HIGH/MEDIUM/LOW/NONE/UNKNOWN），保留 Wilson 区间阈值判定。"""
    sw_lo = seed_wilson_lower if seed_wilson_lower is not None else seed_wilson_point
    sw_hi = seed_wilson_upper if seed_wilson_upper is not None else seed_wilson_point
    if sw_lo is not None and sw_hi is not None:
        if sw_lo >= Fraction(1, 10):
            sw_tri = tri(True)
        elif sw_hi < Fraction(1, 10):
            sw_tri = tri(False, "SEED_WIDTH_BELOW_0_10")
        else:
            sw_tri = tri(None, "SEED_WIDTH_INTERVAL_SPANS_0_10")
    else:
        sw_tri = tri(None, "SEED_WIDTH_POINT_UNKNOWN")

    high = tri_and(
        tri(dq5 >= Fraction(10), "DQ5_BELOW_10")
        if dq5 is not None
        else tri(None, "DQ5_UNKNOWN"),
        tri(breadth_delta3 >= Fraction(5, 100), "BREADTH_DELTA3_BELOW_0_05")
        if breadth_delta3 is not None
        else tri(None, "BREADTH_DELTA3_UNKNOWN"),
        sw_tri,
    )
    if high["state"] == "TRUE":
        return {"level": "HIGH", "rank": 3, "reason": None}
    if high["state"] == "UNKNOWN":
        return {"level": "UNKNOWN", "rank": None, "reason": high["reason"]}

    med = tri_and(
        tri(dq5 >= Fraction(3), "DQ5_BELOW_3")
        if dq5 is not None
        else tri(None, "DQ5_UNKNOWN"),
        tri(breadth_delta3 > Fraction(0), "BREADTH_DELTA3_NOT_POSITIVE")
        if breadth_delta3 is not None
        else tri(None, "BREADTH_DELTA3_UNKNOWN"),
    )
    if med["state"] == "TRUE":
        return {"level": "MEDIUM", "rank": 2, "reason": None}
    if med["state"] == "UNKNOWN":
        return {"level": "UNKNOWN", "rank": None, "reason": med["reason"]}

    if dq5 is None:
        return {"level": "UNKNOWN", "rank": None, "reason": "DQ5_UNKNOWN"}
    if dq5 > Fraction(0):
        return {"level": "LOW", "rank": 1, "reason": None}
    return {"level": "NONE", "rank": 0, "reason": None}


_EXHAUSTION_RANK = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}


def compute_sector_priority(
    boards: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """按 ALG-32 / §11.2 / §11.7 对板块进行确定性有序 Priority 排序（Wilson 键采用保守下界）。"""
    rankable: list[dict[str, Any]] = []
    non_rankable: list[dict[str, Any]] = []
    for board in boards:
        safety_state = board["raw_qualification"]["safety"]["state"]
        eff_mat = board.get("lifecycle", {}).get("effective_maturity")
        prewatch_exited = bool(board.get("lifecycle", {}).get("prewatch_exited", False))
        if safety_state == "FALSE" or prewatch_exited or eff_mat == "NONE":
            non_rankable.append(
                {
                    "board_kind": board["board_kind"],
                    "board_id": board["board_id"],
                    "priority_status": "EXCLUDED",
                    "reason": (
                        "PREWATCH_EXITED_TODAY"
                        if prewatch_exited
                        else (
                            "EFFECTIVE_MATURITY_NONE"
                            if eff_mat == "NONE"
                            else board["raw_qualification"]["safety"].get("reason")
                        )
                    ),
                    "sort_key": None,
                }
            )
            continue

        emg = board["emergence"]
        exh = board["exhaustion"]
        dq5 = board.get("dq5")
        bd3 = board.get("breadth_delta3")
        md3 = board.get("ma20_delta3")
        sw_lower = _wilson_sort_lower(board.get("seed_wilson"))

        if (
            safety_state != "TRUE"
            or eff_mat == "UNKNOWN"
            or emg["rank"] is None
            or exh["level"] not in _EXHAUSTION_RANK
            or dq5 is None
            or bd3 is None
            or md3 is None
            or sw_lower is None
        ):
            non_rankable.append(
                {
                    "board_kind": board["board_kind"],
                    "board_id": board["board_id"],
                    "priority_status": "UNKNOWN",
                    "reason": "PRIORITY_KEY_INCOMPLETE",
                    "sort_key": None,
                }
            )
            continue

        sort_key = (
            -int(emg["rank"]),
            -dq5,
            -bd3,
            -md3,
            -sw_lower,
            _EXHAUSTION_RANK[exh["level"]],
            (str(board["board_kind"]), str(board["board_id"])),
        )
        rankable.append(
            {
                "board_kind": board["board_kind"],
                "board_id": board["board_id"],
                "priority_status": "RANKABLE",
                "reason": None,
                "sort_key": sort_key,
                "emergence": emg["level"],
                "exhaustion": exh["level"],
                "seed_wilson_sort_lower": sw_lower,
            }
        )

    rankable.sort(key=lambda item: item["sort_key"])
    for idx, item in enumerate(rankable, start=1):
        item["rank_position"] = idx
    return rankable + non_rankable


def _board_key(board: Mapping[str, Any]) -> tuple[str, str]:
    return (str(board["board_kind"]), str(board["board_id"]))


def compute_sector_native_day(
    *,
    boards_t: Sequence[Mapping[str, Any]],
    boards_t1: Mapping[Any, Mapping[str, Any]],
    boards_t3: Mapping[Any, Mapping[str, Any]],
    previous_states: Mapping[Any, Mapping[str, Any]] | None = None,
    prev_trade_date: date | None = None,
    session_gap: int | None = None,
    previous_session_missing: bool = False,
) -> list[dict[str, Any]]:
    """串联 ALG-21/22/23/30/31/32 计算单日全板块正式 Native、资格、前态、风险与 Priority。"""
    ranked_t = rank_endpoint_boards(
        {_board_key(b): compute_endpoint_board_primitives(**b) for b in boards_t}
    )
    ranked_t3 = rank_endpoint_boards(
        {
            _board_key(b): compute_endpoint_board_primitives(**b)
            for b in boards_t3.values()
        }
    )
    t1_by_key = {_board_key(b): b for b in boards_t1.values()}

    results: list[dict[str, Any]] = []
    for bkey, nt in ranked_t.items():
        board_kind, board_id = bkey
        nt3 = ranked_t3.get(bkey)
        nt1 = t1_by_key.get(bkey)
        dq5 = (
            nt["rs5_pct"] - nt3["rs5_pct"]
            if nt["rs5_pct"] is not None
            and nt3 is not None
            and nt3["rs5_pct"] is not None
            else None
        )
        bd3_info = (
            _common_member_delta(
                nt["members"],
                nt["observations"],
                nt3["members"],
                nt3["observations"],
                "ret1",
                membership_complete_t=bool(nt.get("membership_complete", True)),
                membership_complete_u=bool(nt3.get("membership_complete", True)),
            )
            if nt3 is not None
            else {
                "delta": None,
                "common_known_count": None,
                "membership_delta_status": "UNKNOWN",
                "joined_entity_ids": (),
                "exited_entity_ids": (),
                "reason": "PRIOR_T3_MISSING",
            }
        )
        md3_info = (
            _common_member_delta(
                nt["members"],
                nt["observations"],
                nt3["members"],
                nt3["observations"],
                "above_ma20",
                membership_complete_t=bool(nt.get("membership_complete", True)),
                membership_complete_u=bool(nt3.get("membership_complete", True)),
            )
            if nt3 is not None
            else {
                "delta": None,
                "common_known_count": None,
                "membership_delta_status": "UNKNOWN",
                "joined_entity_ids": (),
                "exited_entity_ids": (),
                "reason": "PRIOR_T3_MISSING",
            }
        )
        bd1_info = (
            _common_member_delta(
                nt["members"],
                nt["observations"],
                normalize_member_slots(nt1["members"]),
                nt1["observations"],
                "ret1",
                membership_complete_t=bool(nt.get("membership_complete", True)),
                membership_complete_u=bool(nt1.get("membership_complete", True)),
            )
            if nt1 is not None
            else {
                "delta": None,
                "common_known_count": None,
                "membership_delta_status": "UNKNOWN",
                "joined_entity_ids": (),
                "exited_entity_ids": (),
                "reason": "PRIOR_T1_MISSING",
            }
        )
        raw_qual = evaluate_sector_raw_qualification(
            nt,
            dq5=dq5,
            breadth_delta3=bd3_info["delta"],
            ma20_delta3=md3_info["delta"],
        )
        prev_state = None
        if previous_states:
            prev_state = previous_states.get(bkey) or previous_states.get(board_id)
        lifecycle = advance_sector_maturity_and_health(
            raw_qual,
            dq5=dq5,
            previous_state=prev_state,
            previous_session_missing=previous_session_missing,
            prev_trade_date=prev_trade_date,
            session_gap=session_gap,
        )
        exhaustion = compute_sector_exhaustion_risk(
            rs20_pct=nt["rs20_pct"],
            dq5=dq5,
            breadth_delta3=bd3_info["delta"],
        )
        sw_point = _to_fraction(nt["seed_wilson"].get("point_value"))
        sw_lower = _to_fraction(nt["seed_wilson"].get("lower"))
        sw_upper = _to_fraction(nt["seed_wilson"].get("upper"))
        emergence = compute_sector_emergence(
            dq5=dq5,
            breadth_delta3=bd3_info["delta"],
            seed_wilson_point=sw_point,
            seed_wilson_lower=sw_lower,
            seed_wilson_upper=sw_upper,
        )
        m_delta_status = (
            str(bd3_info.get("membership_delta_status", "UNKNOWN"))
            if nt3 is not None
            else "UNKNOWN"
        )
        joined_count = (
            len(bd3_info.get("joined_entity_ids", ()))
            if m_delta_status == "OBSERVED"
            else None
        )
        exited_count = (
            len(bd3_info.get("exited_entity_ids", ()))
            if m_delta_status == "OBSERVED"
            else None
        )
        prev_exhaustion_level = None
        if prev_state is not None:
            prev_exhaustion_level = prev_state.get("exhaustion_level") or (
                prev_state.get("exhaustion") or {}
            ).get("level")
        results.append(
            {
                **nt,
                "rs5_pct_t3": nt3["rs5_pct"] if nt3 is not None else None,
                "dq5": dq5,
                "breadth_delta1": bd1_info["delta"],
                "breadth_delta3": bd3_info["delta"],
                "ma20_delta3": md3_info["delta"],
                "breadth_delta1_common_count": bd1_info.get("common_known_count"),
                "breadth_delta3_common_count": bd3_info.get("common_known_count"),
                "ma20_delta3_common_count": md3_info.get("common_known_count"),
                "joined_count": joined_count,
                "exited_count": exited_count,
                "membership_delta_status": m_delta_status,
                "prewatch_raw_reason": _join_reasons(raw_qual["prewatch_raw"]),
                "warm_raw_reason": _join_reasons(raw_qual["warm_raw"]),
                "confirmed_raw_reason": _join_reasons(raw_qual["confirmed_raw"]),
                "raw_qualification": raw_qual,
                "lifecycle": lifecycle,
                "exhaustion": exhaustion,
                "exhaustion_reason": exhaustion.get("reason"),
                "emergence": emergence,
                "emergence_reason": emergence.get("reason"),
                "prev_trade_date": prev_trade_date,
                "session_gap": session_gap,
                "prev_exhaustion_level": prev_exhaustion_level,
            }
        )

    priority_map = {
        (p["board_kind"], p["board_id"]): p for p in compute_sector_priority(results)
    }
    for row in results:
        row["priority"] = priority_map[(row["board_kind"], row["board_id"])]
    return results


def _board_has_unmapped_slot(board: Mapping[str, Any]) -> bool:
    return any(s.entity_id is None for s in board["members"])


def _board_unmapped_symbols(board: Mapping[str, Any]) -> tuple[str | None, ...]:
    return tuple(
        (str(s.symbol).strip().upper() if s.symbol else None)
        for s in board["members"]
        if s.entity_id is None
    )


def _loo_slot_blocks_target(
    *,
    target_entity_id: str,
    member_keys: set[tuple[str, str]],
    t_by_key: Mapping[tuple[str, str], Mapping[str, Any]],
    t1_by_key: Mapping[tuple[str, str], Mapping[str, Any]],
    t3_by_key: Mapping[tuple[str, str], Mapping[str, Any]],
    incomplete_keys: set[tuple[str, str]] | None = None,
    unmapped_symbols_by_key: Mapping[tuple[str, str], tuple[str | None, ...]]
    | None = None,
) -> bool:
    """按 §11.2 局部判定未映射/不完整成员是否阻断目标证券的 LOO（保留 ALG-25 同类型全集排名）。

    - 任一同类型板块声明成员总数不完整（membership_complete=False）→ 阻断；
    - 目标所属候选板块在 t/t-1/t-3 存在任意未映射槽位 → 阻断；
    - 非所属同类型板块仅当存在无法排除为目标股的未映射槽位（symbol 为空或等于 target_entity_id）时阻断；
      明确异代码的未映射槽位已由该非所属板块自身分母与覆盖率承接，不全局连坐无关股票。
    """
    target_upper = str(target_entity_id).strip().upper()
    if incomplete_keys is not None and unmapped_symbols_by_key is not None:
        if incomplete_keys:
            return True
        for bkey, syms in unmapped_symbols_by_key.items():
            if not syms:
                continue
            if bkey in member_keys:
                return True
            if any(sym is None or sym == target_upper for sym in syms):
                return True
        return False

    for mapping in (t_by_key, t1_by_key, t3_by_key):
        for bkey, b in mapping.items():
            if not b.get("membership_complete", True):
                return True
            syms = _board_unmapped_symbols(b)
            if not syms:
                continue
            if bkey in member_keys:
                return True
            if any(sym is None or sym == target_upper for sym in syms):
                return True
    return False


def _median_after_drop_sorted(
    sorted_vals: Sequence[Fraction], drop_val: Fraction | None
) -> Fraction:
    """在已排序精确分数序列上 O(1) 计算剔除单个元素后的中位数，与 statistics.median 逐位恒等。"""
    m = len(sorted_vals)
    if drop_val is None:
        mid = m // 2
        if m % 2 == 1:
            return sorted_vals[mid]
        return (sorted_vals[mid - 1] + sorted_vals[mid]) / 2
    mid = m // 2
    if m % 2 == 0:
        if drop_val <= sorted_vals[mid - 1]:
            return sorted_vals[mid]
        return sorted_vals[mid - 1]
    mid_val = sorted_vals[mid]
    if drop_val < mid_val:
        return (mid_val + sorted_vals[mid + 1]) / 2
    if drop_val > mid_val:
        return (sorted_vals[mid - 1] + mid_val) / 2
    return (sorted_vals[mid - 1] + sorted_vals[mid + 1]) / 2


def _build_endpoint_board_loo_state(board: Mapping[str, Any]) -> dict[str, Any]:
    """为单日单板块构建 O(1) LOO 增量剔除预计算状态（每板块仅执行一次）。"""
    norm_members = normalize_member_slots(board["members"])
    observations = board["observations"]
    membership_complete = bool(board.get("membership_complete", True))
    coordinate_ready = bool(board["coordinate_ready"])
    n = len(norm_members)
    unmapped_count = 0
    actual_count = 0
    suspended_count = 0
    unknown_quote_count = 0
    isolated_count = 0
    seed_k = 0
    seed_f = 0
    seed_u = 0
    ret1_known = 0
    ret1_pos = 0
    abv_known = 0
    abv_true = 0
    ret5_vals: list[Fraction] = []
    ret20_vals: list[Fraction] = []
    amr20_vals: list[Fraction] = []
    missing_amount_eids: set[str] = set()
    valid_amount_pairs: list[tuple[Fraction, str]] = []
    total_valid_amount = Fraction(0)
    # per_entity[eid] = (q_bucket, r1_kind, r5_val, r20_val, abv_kind, amr_val, seed_bucket, valid_amt_or_none)
    # q_bucket: 0=actual, 1=suspended, 2=isolated, 3=unknown
    # r1_kind: 0=none, 1=non_pos, 2=pos
    # abv_kind: 0=none, 1=false, 2=true
    # seed_bucket: 0=k, 1=f, 2=u
    per_entity: dict[str, tuple[Any, ...]] = {}

    for slot in norm_members:
        eid = slot.entity_id
        if eid is None:
            unmapped_count += 1
            unknown_quote_count += 1
            seed_u += 1
            continue
        obs = observations.get(eid)
        if obs is None:
            unknown_quote_count += 1
            seed_u += 1
            if membership_complete:
                missing_amount_eids.add(eid)
            per_entity[eid] = (3, 0, None, None, 0, None, 2, None)
            continue

        q_state = obs.get("actual_quote_state")
        if q_state == "TRUE":
            actual_count += 1
            q_bucket = 0
        elif q_state in {"CONFIRMED_SUSPENSION", "FALSE"}:
            suspended_count += 1
            q_bucket = 1
        elif q_state == "ISOLATED":
            isolated_count += 1
            q_bucket = 2
        else:
            unknown_quote_count += 1
            q_bucket = 3

        r1 = _to_fraction(obs.get("ret1"))
        if r1 is not None:
            ret1_known += 1
            if r1 > 0:
                ret1_pos += 1
                r1_kind = 2
            else:
                r1_kind = 1
        else:
            r1_kind = 0

        r5 = _to_fraction(obs.get("ret5"))
        if r5 is not None:
            ret5_vals.append(r5)
        r20 = _to_fraction(obs.get("ret20"))
        if r20 is not None:
            ret20_vals.append(r20)

        abv = obs.get("above_ma20")
        if isinstance(abv, bool):
            abv_known += 1
            if abv:
                abv_true += 1
                abv_kind = 2
            else:
                abv_kind = 1
        else:
            abv_kind = 0

        amr = _to_fraction(obs.get("amr20"))
        if amr is not None:
            amr20_vals.append(amr)

        s_state = obs.get("seed_state")
        if s_state == "TRUE":
            seed_k += 1
            seed_bucket = 0
        elif s_state == "FALSE":
            seed_f += 1
            seed_bucket = 1
        else:
            seed_u += 1
            seed_bucket = 2

        valid_amt: Fraction | None = None
        if membership_complete:
            amt = _resolve_concentration_member_amount(obs)
            if amt is None or amt < 0:
                missing_amount_eids.add(eid)
            else:
                valid_amt = amt
                total_valid_amount += amt
                valid_amount_pairs.append((amt, eid))

        per_entity[eid] = (
            q_bucket,
            r1_kind,
            r5,
            r20,
            abv_kind,
            amr,
            seed_bucket,
            valid_amt,
        )

    ret5_vals.sort()
    ret20_vals.sort()
    amr20_vals.sort()
    top4_amounts = tuple(heapq.nlargest(4, valid_amount_pairs, key=lambda x: x[0]))
    return {
        "board_id": board["board_id"],
        "board_kind": board["board_kind"],
        "membership_complete": membership_complete,
        "coordinate_ready": coordinate_ready,
        "n": n,
        "unmapped_count": unmapped_count,
        "actual_count": actual_count,
        "suspended_count": suspended_count,
        "unknown_quote_count": unknown_quote_count,
        "isolated_count": isolated_count,
        "seed_k": seed_k,
        "seed_f": seed_f,
        "seed_u": seed_u,
        "ret1_known": ret1_known,
        "ret1_pos": ret1_pos,
        "abv_known": abv_known,
        "abv_true": abv_true,
        "ret5_sorted": tuple(ret5_vals),
        "ret20_sorted": tuple(ret20_vals),
        "amr20_sorted": tuple(amr20_vals),
        "missing_amount_eids": frozenset(missing_amount_eids),
        "total_valid_amount": total_valid_amount,
        "top4_amounts": top4_amounts,
        "per_entity": per_entity,
    }


def _compute_endpoint_board_primitives_drop_entity(
    state: Mapping[str, Any], target_entity_id: str
) -> dict[str, Any]:
    """O(1) 增量剔除单只股票后的板块 Native 原语，与 compute_endpoint_board_primitives 逐位恒等。"""
    entry = state["per_entity"].get(target_entity_id)
    membership_complete = state["membership_complete"]
    coordinate_ready = state["coordinate_ready"]
    n = state["n"]
    unmapped_count = state["unmapped_count"]
    actual_count = state["actual_count"]
    suspended_count = state["suspended_count"]
    unknown_quote_count = state["unknown_quote_count"]
    isolated_count = state["isolated_count"]
    seed_k = state["seed_k"]
    seed_f = state["seed_f"]
    seed_u = state["seed_u"]
    ret1_known = state["ret1_known"]
    ret1_pos = state["ret1_pos"]
    abv_known = state["abv_known"]
    abv_true = state["abv_true"]
    drop_r5 = None
    drop_r20 = None
    drop_amr = None
    drop_amt: Fraction | None = None

    if entry is not None:
        (
            q_bucket,
            r1_kind,
            drop_r5,
            drop_r20,
            abv_kind,
            drop_amr,
            seed_bucket,
            drop_amt,
        ) = entry
        n -= 1
        if q_bucket == 0:
            actual_count -= 1
        elif q_bucket == 1:
            suspended_count -= 1
        elif q_bucket == 2:
            isolated_count -= 1
        else:
            unknown_quote_count -= 1
        if r1_kind == 2:
            ret1_known -= 1
            ret1_pos -= 1
        elif r1_kind == 1:
            ret1_known -= 1
        if abv_kind == 2:
            abv_known -= 1
            abv_true -= 1
        elif abv_kind == 1:
            abv_known -= 1
        if seed_bucket == 0:
            seed_k -= 1
        elif seed_bucket == 1:
            seed_f -= 1
        else:
            seed_u -= 1

    ret5_sorted = state["ret5_sorted"]
    ret20_sorted = state["ret20_sorted"]
    amr20_sorted = state["amr20_sorted"]
    ret5_known = len(ret5_sorted) - (1 if drop_r5 is not None else 0)
    ret20_known = len(ret20_sorted) - (1 if drop_r20 is not None else 0)
    amr20_known = len(amr20_sorted) - (1 if drop_amr is not None else 0)

    quote_cov = Fraction(actual_count, n) if n > 0 and membership_complete else None
    quote_gate = (
        tri(None, "MEMBERSHIP_INCOMPLETE")
        if not membership_complete
        else tri(
            n >= 5 and actual_count >= 5 and 5 * actual_count >= 4 * n,
            "QUOTE_COVERAGE_OR_SIZE_UNMET",
        )
    )
    safety = tri_and(
        quote_gate,
        tri(coordinate_ready, "COORDINATE_NOT_READY"),
    )

    def _gate_count(known_cnt: int) -> tuple[bool, str | None]:
        if n < 5:
            return False, "MEMBER_COUNT_BELOW_5"
        if known_cnt < 5:
            return False, "KNOWN_COUNT_BELOW_5"
        if 5 * known_cnt < 4 * n:
            return False, "COVERAGE_BELOW_0_8"
        return True, None

    if not membership_complete:
        rs5_ok, rs5_reason = False, "MEMBERSHIP_INCOMPLETE"
        rs20_ok, rs20_reason = False, "MEMBERSHIP_INCOMPLETE"
        b_ok, b_reason = False, "MEMBERSHIP_INCOMPLETE"
        ma_ok, ma_reason = False, "MEMBERSHIP_INCOMPLETE"
        amr_ok, amr_reason = False, "MEMBERSHIP_INCOMPLETE"
    else:
        rs5_ok, rs5_reason = _gate_count(ret5_known)
        rs20_ok, rs20_reason = _gate_count(ret20_known)
        b_ok, b_reason = _gate_count(ret1_known)
        ma_ok = n >= 5 and abv_known >= 5 and 5 * abv_known >= 4 * n
        ma_reason = None if ma_ok else "MA20_GATE_UNMET"
        amr_ok, amr_reason = _gate_count(amr20_known)

    rs5_val = _median_after_drop_sorted(ret5_sorted, drop_r5) if rs5_ok else None
    rs20_val = _median_after_drop_sorted(ret20_sorted, drop_r20) if rs20_ok else None
    breadth_val = Fraction(ret1_pos, ret1_known) if b_ok else None
    ma20_val = Fraction(abv_true, abv_known) if ma_ok else None
    amr20_val = _median_after_drop_sorted(amr20_sorted, drop_amr) if amr_ok else None

    if membership_complete:
        wilson = compute_wilson_interval(
            seed_k, seed_f, seed_u, threshold=Fraction(1, 20)
        )
        if n == 0:
            concentration = {
                "status": "NA",
                "top1_concentration": None,
                "top3_concentration": None,
                "reason": "EMPTY_BOARD",
            }
        elif unmapped_count > 0:
            concentration = {
                "status": "UNKNOWN",
                "top1_concentration": None,
                "top3_concentration": None,
                "reason": "UNMAPPED_MEMBER_AMOUNT_UNKNOWN",
            }
        else:
            missing_eids = state["missing_amount_eids"]
            rem_missing = len(missing_eids) - (
                1 if target_entity_id in missing_eids else 0
            )
            if rem_missing > 0:
                concentration = {
                    "status": "UNKNOWN",
                    "top1_concentration": None,
                    "top3_concentration": None,
                    "reason": "MEMBER_RAW_AMOUNT_UNKNOWN",
                }
            else:
                new_total = state["total_valid_amount"] - (
                    drop_amt if drop_amt is not None else Fraction(0)
                )
                if new_total <= 0:
                    concentration = {
                        "status": "NA",
                        "top1_concentration": None,
                        "top3_concentration": None,
                        "reason": "ZERO_TOTAL_RAW_AMOUNT",
                    }
                else:
                    rem_top = [
                        amt
                        for amt, eid in state["top4_amounts"]
                        if eid != target_entity_id
                    ]
                    concentration = {
                        "status": "OBSERVED",
                        "top1_concentration": rem_top[0] / new_total,
                        "top3_concentration": sum(rem_top[:3], Fraction(0)) / new_total,
                        "reason": None,
                    }
    else:
        wilson = {
            "n": n,
            "k": seed_k,
            "f": seed_f,
            "u": seed_u,
            "point_value": None,
            "lower": None,
            "upper": None,
            "meets_threshold": tri(None, "MEMBERSHIP_INCOMPLETE"),
        }
        concentration = {
            "status": "UNKNOWN",
            "top1_concentration": None,
            "top3_concentration": None,
            "reason": "MEMBERSHIP_INCOMPLETE",
        }

    return {
        "board_id": state["board_id"],
        "board_kind": state["board_kind"],
        "membership_complete": membership_complete,
        "unmapped_count": unmapped_count,
        "n": n,
        "actual_quote_count": actual_count,
        "suspended_count": suspended_count,
        "unknown_quote_count": unknown_quote_count,
        "isolated_count": isolated_count,
        "quote_coverage": quote_cov,
        "safety": safety,
        "safety_reason": _join_reasons(safety),
        "rs5": {"value": rs5_val, "known": ret5_known, "reason": rs5_reason},
        "rs5_reason": rs5_reason,
        "rs20": {"value": rs20_val, "known": ret20_known, "reason": rs20_reason},
        "rs20_reason": rs20_reason,
        "breadth": {"value": breadth_val, "known": ret1_known, "reason": b_reason},
        "breadth_reason": b_reason,
        "ma20_width": {
            "value": ma20_val,
            "known": abv_known,
            "reason": ma_reason,
        },
        "ma20_reason": ma_reason,
        "amr20_median": {
            "value": amr20_val,
            "known": amr20_known,
            "reason": amr_reason,
        },
        "amr20_reason": amr_reason,
        "seed_k": seed_k,
        "seed_f": seed_f,
        "seed_u": seed_u,
        "seed_wilson": wilson,
        "concentration": concentration,
        "concentration_status": concentration["status"],
        "concentration_reason": concentration["reason"],
    }


def _build_common_delta_loo_state(
    board_t: Mapping[str, Any],
    board_u: Mapping[str, Any],
    *,
    include_ma20: bool,
) -> dict[str, Any]:
    """为固定 (t, u) 板块对预计算共同成员差 O(1) 增量剔除状态。"""
    norm_t = normalize_member_slots(board_t["members"])
    norm_u = normalize_member_slots(board_u["members"])
    obs_t = board_t["observations"]
    obs_u = board_u["observations"]
    t_eids = {s.entity_id for s in norm_t if s.entity_id is not None}
    u_eids = {s.entity_id for s in norm_u if s.entity_id is not None}
    unmapped_t = sum(1 for s in norm_t if s.entity_id is None)
    unmapped_u = sum(1 for s in norm_u if s.entity_id is None)
    common_eids = t_eids & u_eids
    joined_eids = t_eids - u_eids
    exited_eids = u_eids - t_eids

    ret1_known = 0
    ret1_t_pos = 0
    ret1_u_pos = 0
    ret1_pair_by_eid: dict[str, tuple[int, int]] = {}
    abv_known = 0
    abv_t_true = 0
    abv_u_true = 0
    abv_pair_by_eid: dict[str, tuple[int, int]] = {}

    for eid in common_eids:
        ot = obs_t.get(eid)
        ou = obs_u.get(eid)
        if not ot or not ou:
            continue
        ft = _to_fraction(ot.get("ret1"))
        fu = _to_fraction(ou.get("ret1"))
        if ft is not None and fu is not None:
            tp = 1 if ft > 0 else 0
            up = 1 if fu > 0 else 0
            ret1_known += 1
            ret1_t_pos += tp
            ret1_u_pos += up
            ret1_pair_by_eid[eid] = (tp, up)
        if include_ma20:
            vt = ot.get("above_ma20")
            vu = ou.get("above_ma20")
            if isinstance(vt, bool) and isinstance(vu, bool):
                at = 1 if vt else 0
                au = 1 if vu else 0
                abv_known += 1
                abv_t_true += at
                abv_u_true += au
                abv_pair_by_eid[eid] = (at, au)

    return {
        "n_t": len(norm_t),
        "n_u": len(norm_u),
        "unmapped_t": unmapped_t,
        "unmapped_u": unmapped_u,
        "membership_complete_t": bool(board_t.get("membership_complete", True)),
        "membership_complete_u": bool(board_u.get("membership_complete", True)),
        "t_eids": frozenset(t_eids),
        "u_eids": frozenset(u_eids),
        "joined_eids": frozenset(joined_eids),
        "exited_eids": frozenset(exited_eids),
        "joined_count": len(joined_eids),
        "exited_count": len(exited_eids),
        "ret1_known": ret1_known,
        "ret1_t_pos": ret1_t_pos,
        "ret1_u_pos": ret1_u_pos,
        "ret1_pair_by_eid": ret1_pair_by_eid,
        "abv_known": abv_known,
        "abv_t_true": abv_t_true,
        "abv_u_true": abv_u_true,
        "abv_pair_by_eid": abv_pair_by_eid,
    }


def _common_delta_drop_entity(
    cstate: Mapping[str, Any] | None,
    *,
    target_entity_id: str,
    field: str,
    missing_reason: str,
) -> tuple[Fraction | None, int | None, str, int | None, int | None]:
    """O(1) 计算剔除单股后的 (delta, common_known_count, membership_delta_status, joined_count, exited_count)。"""
    if cstate is None:
        return None, None, "UNKNOWN", None, None
    if field == "ret1":
        known = cstate["ret1_known"]
        t_pos = cstate["ret1_t_pos"]
        u_pos = cstate["ret1_u_pos"]
        pair = cstate["ret1_pair_by_eid"].get(target_entity_id)
    else:
        known = cstate["abv_known"]
        t_pos = cstate["abv_t_true"]
        u_pos = cstate["abv_u_true"]
        pair = cstate["abv_pair_by_eid"].get(target_entity_id)
    if pair is not None:
        known -= 1
        t_pos -= pair[0]
        u_pos -= pair[1]

    if (
        not cstate["membership_complete_t"]
        or not cstate["membership_complete_u"]
        or cstate["unmapped_t"] > 0
        or cstate["unmapped_u"] > 0
    ):
        return None, known, "UNKNOWN", None, None

    n_t = cstate["n_t"] - (1 if target_entity_id in cstate["t_eids"] else 0)
    n_u = cstate["n_u"] - (1 if target_entity_id in cstate["u_eids"] else 0)
    joined_cnt = cstate["joined_count"] - (
        1 if target_entity_id in cstate["joined_eids"] else 0
    )
    exited_cnt = cstate["exited_count"] - (
        1 if target_entity_id in cstate["exited_eids"] else 0
    )
    if n_t < 5 or n_u < 5 or known < 5 or 5 * known < 4 * max(n_t, n_u):
        return None, known, "OBSERVED", joined_cnt, exited_cnt
    delta = Fraction(t_pos, known) - Fraction(u_pos, known)
    return delta, known, "OBSERVED", joined_cnt, exited_cnt


def prepare_sector_loo_baseline(
    *,
    boards_t: Sequence[Mapping[str, Any]],
    boards_t1: Mapping[Any, Mapping[str, Any]],
    boards_t3: Mapping[Any, Mapping[str, Any]],
    board_kind: str | None = None,
) -> dict[str, Any]:
    """预计算同类型板块的未剔除基线、O(1) LOO 增量状态与成员倒排索引，供 LOO 批量等价加速复用。"""
    scoped_t = [
        b for b in boards_t if board_kind is None or str(b["board_kind"]) == board_kind
    ]
    scoped_t1 = {
        k: b
        for k, b in boards_t1.items()
        if board_kind is None or str(b["board_kind"]) == board_kind
    }
    scoped_t3 = {
        k: b
        for k, b in boards_t3.items()
        if board_kind is None or str(b["board_kind"]) == board_kind
    }
    t_by_key = {_board_key(b): b for b in scoped_t}
    t1_by_key = {_board_key(b): b for b in scoped_t1.values()}
    t3_by_key = {_board_key(b): b for b in scoped_t3.values()}

    base_prim_t = {
        k: compute_endpoint_board_primitives(**b) for k, b in t_by_key.items()
    }
    base_prim_t3 = {
        k: compute_endpoint_board_primitives(**b) for k, b in t3_by_key.items()
    }
    base_rank_index_t = _build_sorted_peer_index(base_prim_t)
    base_rank_index_t3 = _build_sorted_peer_index(base_prim_t3)

    loo_state_t = {k: _build_endpoint_board_loo_state(b) for k, b in t_by_key.items()}
    loo_state_t3 = {k: _build_endpoint_board_loo_state(b) for k, b in t3_by_key.items()}
    common_t_t3 = {
        k: _build_common_delta_loo_state(b, t3_by_key[k], include_ma20=True)
        for k, b in t_by_key.items()
        if k in t3_by_key
    }
    common_t_t1 = {
        k: _build_common_delta_loo_state(b, t1_by_key[k], include_ma20=False)
        for k, b in t_by_key.items()
        if k in t1_by_key
    }

    entity_to_t_keys_ordered: dict[str, list[tuple[str, str]]] = {}
    for k, b in t_by_key.items():
        seen_in_board: set[str] = set()
        for s in b["members"]:
            if s.entity_id is not None:
                eid = str(s.entity_id)
                if eid not in seen_in_board:
                    seen_in_board.add(eid)
                    entity_to_t_keys_ordered.setdefault(eid, []).append(k)
    entity_to_t_keys = {eid: tuple(ks) for eid, ks in entity_to_t_keys_ordered.items()}

    entity_to_t1_keys: dict[str, set[tuple[str, str]]] = {}
    for k, b in t1_by_key.items():
        for s in b["members"]:
            if s.entity_id is not None:
                entity_to_t1_keys.setdefault(str(s.entity_id), set()).add(k)

    entity_to_t3_keys: dict[str, set[tuple[str, str]]] = {}
    for k, b in t3_by_key.items():
        for s in b["members"]:
            if s.entity_id is not None:
                entity_to_t3_keys.setdefault(str(s.entity_id), set()).add(k)

    incomplete_keys: set[tuple[str, str]] = set()
    unmapped_symbols_by_key: dict[tuple[str, str], list[str | None]] = {}
    for mapping in (t_by_key, t1_by_key, t3_by_key):
        for k, b in mapping.items():
            if not b.get("membership_complete", True):
                incomplete_keys.add(k)
            syms = _board_unmapped_symbols(b)
            if syms:
                unmapped_symbols_by_key.setdefault(k, []).extend(syms)
    unmapped_symbols_frozen = {k: tuple(v) for k, v in unmapped_symbols_by_key.items()}
    t1_norm_members = {
        k: normalize_member_slots(b["members"]) for k, b in t1_by_key.items()
    }

    return {
        "board_kind": board_kind,
        "scoped_t_empty": not scoped_t,
        "t_by_key": t_by_key,
        "t1_by_key": t1_by_key,
        "t3_by_key": t3_by_key,
        "t1_norm_members": t1_norm_members,
        "base_prim_t": base_prim_t,
        "base_prim_t3": base_prim_t3,
        "base_rank_index_t": base_rank_index_t,
        "base_rank_index_t3": base_rank_index_t3,
        "loo_state_t": loo_state_t,
        "loo_state_t3": loo_state_t3,
        "common_t_t3": common_t_t3,
        "common_t_t1": common_t_t1,
        "entity_to_t_keys": entity_to_t_keys,
        "entity_to_t1_keys": entity_to_t1_keys,
        "entity_to_t3_keys": entity_to_t3_keys,
        "incomplete_keys": incomplete_keys,
        "unmapped_symbols_by_key": unmapped_symbols_frozen,
        "has_unmapped_slot": bool(unmapped_symbols_frozen),
        "has_incomplete_membership": bool(incomplete_keys),
    }


def _compute_native_subset_from_ranked(
    *,
    member_keys: set[tuple[str, str]],
    ranked_t: Mapping[tuple[str, str], Mapping[str, Any]],
    ranked_t3: Mapping[tuple[str, str], Mapping[str, Any]],
    t1_by_key: Mapping[tuple[str, str], Mapping[str, Any]],
    t1_norm_members: Mapping[tuple[str, str], tuple[MemberSlot, ...]],
    target_entity_id: str,
    t1_affected_keys: set[tuple[str, str]],
    common_t_t3: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    common_t_t1: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """仅对受影响候选板块计算 Native 衍生字段，与全量 compute_sector_native_day 严格等价。"""
    results: list[dict[str, Any]] = []
    for bkey, nt in ranked_t.items():
        if bkey not in member_keys:
            continue
        nt3 = ranked_t3.get(bkey)
        nt1 = t1_by_key.get(bkey)
        dq5 = (
            nt["rs5_pct"] - nt3["rs5_pct"]
            if nt["rs5_pct"] is not None
            and nt3 is not None
            and nt3["rs5_pct"] is not None
            else None
        )
        if common_t_t3 is not None and common_t_t1 is not None:
            bd3_delta, bd3_known, m_delta_status, joined_count, exited_count = (
                _common_delta_drop_entity(
                    common_t_t3.get(bkey) if nt3 is not None else None,
                    target_entity_id=target_entity_id,
                    field="ret1",
                    missing_reason="PRIOR_T3_MISSING",
                )
            )
            md3_delta, md3_known, _, _, _ = _common_delta_drop_entity(
                common_t_t3.get(bkey) if nt3 is not None else None,
                target_entity_id=target_entity_id,
                field="above_ma20",
                missing_reason="PRIOR_T3_MISSING",
            )
            bd1_delta, bd1_known, _, _, _ = _common_delta_drop_entity(
                common_t_t1.get(bkey) if nt1 is not None else None,
                target_entity_id=target_entity_id,
                field="ret1",
                missing_reason="PRIOR_T1_MISSING",
            )
        else:
            bd3_info = (
                _common_member_delta(
                    nt["members"],
                    nt["observations"],
                    nt3["members"],
                    nt3["observations"],
                    "ret1",
                    membership_complete_t=bool(nt.get("membership_complete", True)),
                    membership_complete_u=bool(nt3.get("membership_complete", True)),
                )
                if nt3 is not None
                else {
                    "delta": None,
                    "common_known_count": None,
                    "membership_delta_status": "UNKNOWN",
                    "joined_entity_ids": (),
                    "exited_entity_ids": (),
                    "reason": "PRIOR_T3_MISSING",
                }
            )
            md3_info = (
                _common_member_delta(
                    nt["members"],
                    nt["observations"],
                    nt3["members"],
                    nt3["observations"],
                    "above_ma20",
                    membership_complete_t=bool(nt.get("membership_complete", True)),
                    membership_complete_u=bool(nt3.get("membership_complete", True)),
                )
                if nt3 is not None
                else {
                    "delta": None,
                    "common_known_count": None,
                    "membership_delta_status": "UNKNOWN",
                    "joined_entity_ids": (),
                    "exited_entity_ids": (),
                    "reason": "PRIOR_T3_MISSING",
                }
            )
            if nt1 is not None:
                if bkey in t1_affected_keys:
                    t1_members = normalize_member_slots(
                        [s for s in nt1["members"] if s.entity_id != target_entity_id]
                    )
                else:
                    t1_members = t1_norm_members[bkey]
                bd1_info = _common_member_delta(
                    nt["members"],
                    nt["observations"],
                    t1_members,
                    nt1["observations"],
                    "ret1",
                    membership_complete_t=bool(nt.get("membership_complete", True)),
                    membership_complete_u=bool(nt1.get("membership_complete", True)),
                )
            else:
                bd1_info = {
                    "delta": None,
                    "common_known_count": None,
                    "membership_delta_status": "UNKNOWN",
                    "joined_entity_ids": (),
                    "exited_entity_ids": (),
                    "reason": "PRIOR_T1_MISSING",
                }
            bd3_delta = bd3_info["delta"]
            bd3_known = bd3_info.get("common_known_count")
            md3_delta = md3_info["delta"]
            md3_known = md3_info.get("common_known_count")
            bd1_delta = bd1_info["delta"]
            bd1_known = bd1_info.get("common_known_count")
            m_delta_status = (
                str(bd3_info.get("membership_delta_status", "UNKNOWN"))
                if nt3 is not None
                else "UNKNOWN"
            )
            joined_count = (
                len(bd3_info.get("joined_entity_ids", ()))
                if m_delta_status == "OBSERVED"
                else None
            )
            exited_count = (
                len(bd3_info.get("exited_entity_ids", ()))
                if m_delta_status == "OBSERVED"
                else None
            )
        raw_qual = evaluate_sector_raw_qualification(
            nt,
            dq5=dq5,
            breadth_delta3=bd3_delta,
            ma20_delta3=md3_delta,
        )
        lifecycle = advance_sector_maturity_and_health(
            raw_qual,
            dq5=dq5,
            previous_state=None,
            previous_session_missing=False,
            prev_trade_date=None,
            session_gap=None,
        )
        exhaustion = compute_sector_exhaustion_risk(
            rs20_pct=nt["rs20_pct"],
            dq5=dq5,
            breadth_delta3=bd3_delta,
        )
        sw_point = _to_fraction(nt["seed_wilson"].get("point_value"))
        sw_lower = _to_fraction(nt["seed_wilson"].get("lower"))
        sw_upper = _to_fraction(nt["seed_wilson"].get("upper"))
        emergence = compute_sector_emergence(
            dq5=dq5,
            breadth_delta3=bd3_delta,
            seed_wilson_point=sw_point,
            seed_wilson_lower=sw_lower,
            seed_wilson_upper=sw_upper,
        )
        results.append(
            {
                **nt,
                "rs5_pct_t3": nt3["rs5_pct"] if nt3 is not None else None,
                "dq5": dq5,
                "breadth_delta1": bd1_delta,
                "breadth_delta3": bd3_delta,
                "ma20_delta3": md3_delta,
                "breadth_delta1_common_count": bd1_known,
                "breadth_delta3_common_count": bd3_known,
                "ma20_delta3_common_count": md3_known,
                "joined_count": joined_count,
                "exited_count": exited_count,
                "membership_delta_status": m_delta_status,
                "prewatch_raw_reason": _join_reasons(raw_qual["prewatch_raw"]),
                "warm_raw_reason": _join_reasons(raw_qual["warm_raw"]),
                "confirmed_raw_reason": _join_reasons(raw_qual["confirmed_raw"]),
                "raw_qualification": raw_qual,
                "lifecycle": lifecycle,
                "exhaustion": exhaustion,
                "exhaustion_reason": exhaustion.get("reason"),
                "emergence": emergence,
                "emergence_reason": emergence.get("reason"),
                "prev_trade_date": None,
                "session_gap": None,
                "prev_exhaustion_level": None,
            }
        )
    priority_map = {
        (p["board_kind"], p["board_id"]): p for p in compute_sector_priority(results)
    }
    for row in results:
        row["priority"] = priority_map[(row["board_kind"], row["board_id"])]
    return results


def compute_sector_loo_and_support(
    *,
    target_entity_id: str,
    boards_t: Sequence[Mapping[str, Any]],
    boards_t1: Mapping[Any, Mapping[str, Any]],
    boards_t3: Mapping[Any, Mapping[str, Any]],
    primary_industry_id: str | None = None,
    board_kind: str | None = None,
    membership_known: bool = True,
    precomputed_baseline: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """ALG-25 LOO：从所有同类型 peer 剔除目标证券后完整重算并确定算法支持板块。"""
    if precomputed_baseline is not None:
        if precomputed_baseline["scoped_t_empty"]:
            return {
                "target_entity_id": target_entity_id,
                "primary_industry_id": primary_industry_id,
                "algorithm_support_board_id": None,
                "support_status": "UNKNOWN",
                "reason": (
                    "LOO_MEMBERSHIP_OR_SLOT_UNKNOWN"
                    if not membership_known
                    else "BOARD_KIND_SOURCE_MISSING"
                ),
                "candidate_count": 0,
                "qualified_candidate_count": 0,
                "loo_boards": [],
            }
        ordered_member_keys = precomputed_baseline["entity_to_t_keys"].get(
            target_entity_id, ()
        )
        member_keys = set(ordered_member_keys)
        if member_keys:
            base_prim_t = precomputed_baseline["base_prim_t"]
            loo_state_t = precomputed_baseline.get("loo_state_t")
            loo_state_t3 = precomputed_baseline.get("loo_state_t3")
            updated_prim_t: dict[tuple[str, str], dict[str, Any]] = {}
            if loo_state_t is not None:
                for k in ordered_member_keys:
                    updated_prim_t[k] = _compute_endpoint_board_primitives_drop_entity(
                        loo_state_t[k], target_entity_id
                    )
            else:
                t_by_key = precomputed_baseline["t_by_key"]
                for k in ordered_member_keys:
                    b = t_by_key[k]
                    slots = [s for s in b["members"] if s.entity_id != target_entity_id]
                    updated_prim_t[k] = compute_endpoint_board_primitives(
                        **{**b, "members": slots}
                    )

            base_prim_t3 = precomputed_baseline["base_prim_t3"]
            t3_affected = precomputed_baseline["entity_to_t3_keys"].get(
                target_entity_id, ()
            )
            updated_prim_t3: dict[tuple[str, str], dict[str, Any]] = {}
            if loo_state_t3 is not None:
                for k in t3_affected:
                    updated_prim_t3[k] = _compute_endpoint_board_primitives_drop_entity(
                        loo_state_t3[k], target_entity_id
                    )
            else:
                t3_by_key = precomputed_baseline["t3_by_key"]
                for k in t3_affected:
                    b = t3_by_key[k]
                    slots = [s for s in b["members"] if s.entity_id != target_entity_id]
                    updated_prim_t3[k] = compute_endpoint_board_primitives(
                        **{**b, "members": slots}
                    )

            ranked_t = _rank_endpoint_subset_incremental(
                base_prim=base_prim_t,
                base_rank_index=precomputed_baseline["base_rank_index_t"],
                updated_prim=updated_prim_t,
                target_keys=ordered_member_keys,
            )
            ranked_t3 = _rank_endpoint_subset_incremental(
                base_prim=base_prim_t3,
                base_rank_index=precomputed_baseline["base_rank_index_t3"],
                updated_prim=updated_prim_t3,
                target_keys=ordered_member_keys,
            )
            recomputed = _compute_native_subset_from_ranked(
                member_keys=member_keys,
                ranked_t=ranked_t,
                ranked_t3=ranked_t3,
                t1_by_key=precomputed_baseline["t1_by_key"],
                t1_norm_members=precomputed_baseline["t1_norm_members"],
                target_entity_id=target_entity_id,
                t1_affected_keys=set(
                    precomputed_baseline["entity_to_t1_keys"].get(target_entity_id, ())
                ),
                common_t_t3=precomputed_baseline.get("common_t_t3"),
                common_t_t1=precomputed_baseline.get("common_t_t1"),
            )
            candidates = [
                {
                    **r,
                    "is_selected_support": False,
                    "breadth_delta3": r.get("breadth_delta3"),
                    "ma20_delta3": r.get("ma20_delta3"),
                    "top1_concentration": r["concentration"].get("top1_concentration"),
                }
                for r in recomputed
            ]
        else:
            candidates = []
        blocked_by_slot = _loo_slot_blocks_target(
            target_entity_id=target_entity_id,
            member_keys=member_keys,
            t_by_key=precomputed_baseline["t_by_key"],
            t1_by_key=precomputed_baseline["t1_by_key"],
            t3_by_key=precomputed_baseline["t3_by_key"],
            incomplete_keys=precomputed_baseline.get("incomplete_keys"),
            unmapped_symbols_by_key=precomputed_baseline.get("unmapped_symbols_by_key"),
        )
    else:
        scoped_t = [
            b
            for b in boards_t
            if board_kind is None or str(b["board_kind"]) == board_kind
        ]
        scoped_t1 = {
            k: b
            for k, b in boards_t1.items()
            if board_kind is None or str(b["board_kind"]) == board_kind
        }
        scoped_t3 = {
            k: b
            for k, b in boards_t3.items()
            if board_kind is None or str(b["board_kind"]) == board_kind
        }
        if not scoped_t:
            return {
                "target_entity_id": target_entity_id,
                "primary_industry_id": primary_industry_id,
                "algorithm_support_board_id": None,
                "support_status": "UNKNOWN",
                "reason": (
                    "LOO_MEMBERSHIP_OR_SLOT_UNKNOWN"
                    if not membership_known
                    else "BOARD_KIND_SOURCE_MISSING"
                ),
                "candidate_count": 0,
                "qualified_candidate_count": 0,
                "loo_boards": [],
            }

        reduced_t = []
        member_keys = set()
        for b in scoped_t:
            slots = [s for s in b["members"] if s.entity_id != target_entity_id]
            if len(slots) != len(b["members"]):
                member_keys.add(_board_key(b))
            reduced_t.append({**b, "members": slots})

        if member_keys:
            reduced_t1 = {
                k: {
                    **b,
                    "members": [
                        s for s in b["members"] if s.entity_id != target_entity_id
                    ],
                }
                for k, b in scoped_t1.items()
            }
            reduced_t3 = {
                k: {
                    **b,
                    "members": [
                        s for s in b["members"] if s.entity_id != target_entity_id
                    ],
                }
                for k, b in scoped_t3.items()
            }
            recomputed = compute_sector_native_day(
                boards_t=reduced_t,
                boards_t1=reduced_t1,
                boards_t3=reduced_t3,
            )
            candidates = [
                {
                    **r,
                    "is_selected_support": False,
                    "breadth_delta3": r.get("breadth_delta3"),
                    "ma20_delta3": r.get("ma20_delta3"),
                    "top1_concentration": r["concentration"].get("top1_concentration"),
                }
                for r in recomputed
                if _board_key(r) in member_keys
            ]
        else:
            candidates = []

        t_by_key = {_board_key(b): b for b in scoped_t}
        t1_by_key = {_board_key(b): b for b in scoped_t1.values()}
        t3_by_key = {_board_key(b): b for b in scoped_t3.values()}
        blocked_by_slot = _loo_slot_blocks_target(
            target_entity_id=target_entity_id,
            member_keys=member_keys,
            t_by_key=t_by_key,
            t1_by_key=t1_by_key,
            t3_by_key=t3_by_key,
        )

    def _qual_bounds(row: Mapping[str, Any]) -> tuple[int, int]:
        rq = row["raw_qualification"]
        c_st = rq["confirmed_raw"]["state"]
        w_st = rq["warm_raw"]["state"]
        p_st = rq["prewatch_raw"]["state"]
        lower = (
            3 if c_st == "TRUE" else 2 if w_st == "TRUE" else 1 if p_st == "TRUE" else 0
        )
        upper = (
            3
            if c_st != "FALSE"
            else 2
            if w_st != "FALSE"
            else 1
            if p_st != "FALSE"
            else 0
        )
        return lower, upper

    qualified_candidates = []
    max_known_lower = 0
    for c in candidates:
        lo, up = _qual_bounds(c)
        if lo > max_known_lower:
            max_known_lower = lo
        if lo == up and lo > 0:
            qualified_candidates.append((lo, c))

    if not membership_known or blocked_by_slot:
        return {
            "target_entity_id": target_entity_id,
            "primary_industry_id": primary_industry_id,
            "algorithm_support_board_id": None,
            "support_status": "UNKNOWN",
            "reason": "LOO_MEMBERSHIP_OR_SLOT_UNKNOWN",
            "candidate_count": len(candidates),
            "qualified_candidate_count": len(qualified_candidates),
            "loo_boards": candidates,
        }

    if not member_keys:
        return {
            "target_entity_id": target_entity_id,
            "primary_industry_id": primary_industry_id,
            "algorithm_support_board_id": None,
            "support_status": "NA",
            "reason": "NO_APPLICABLE_BOARD",
            "candidate_count": 0,
            "qualified_candidate_count": 0,
            "loo_boards": [],
        }

    # 若存在可能达到或超过已知最高档的未知候选，禁止用低档覆盖
    ambiguous_higher = any(
        lo != up and up >= max(1, max_known_lower)
        for lo, up in (_qual_bounds(c) for c in candidates)
    )
    if ambiguous_higher:
        return {
            "target_entity_id": target_entity_id,
            "primary_industry_id": primary_industry_id,
            "algorithm_support_board_id": None,
            "support_status": "UNKNOWN",
            "reason": "LOO_QUALIFICATION_UNKNOWN",
            "candidate_count": len(candidates),
            "qualified_candidate_count": len(qualified_candidates),
            "loo_boards": candidates,
        }

    if not qualified_candidates:
        return {
            "target_entity_id": target_entity_id,
            "primary_industry_id": primary_industry_id,
            "algorithm_support_board_id": None,
            "support_status": "NA",
            "reason": "NO_QUALIFIED_LOO_BOARD",
            "candidate_count": len(candidates),
            "qualified_candidate_count": 0,
            "loo_boards": candidates,
        }

    top_tier = [c for qr, c in qualified_candidates if qr == max_known_lower]
    if len(top_tier) > 1:
        # 多个最高档候选并列时，按 §11.2 改用 Wilson 保守下界排序；若 emergence 或下界仍未知 -> UNKNOWN
        if any(
            c["emergence"]["rank"] is None
            or _wilson_sort_lower(c.get("seed_wilson")) is None
            for c in top_tier
        ):
            return {
                "target_entity_id": target_entity_id,
                "primary_industry_id": primary_industry_id,
                "algorithm_support_board_id": None,
                "support_status": "UNKNOWN",
                "reason": "LOO_TIEBREAK_KEY_UNKNOWN",
                "candidate_count": len(candidates),
                "qualified_candidate_count": len(qualified_candidates),
                "loo_boards": candidates,
            }
        top_tier.sort(
            key=lambda c: (
                -int(c["emergence"]["rank"]),
                -_wilson_sort_lower(c.get("seed_wilson")),  # type: ignore[operator]
                str(c["board_id"]),
            )
        )

    best = top_tier[0]
    best_key = _board_key(best)
    for c in candidates:
        c["is_selected_support"] = _board_key(c) == best_key
    return {
        "target_entity_id": target_entity_id,
        "primary_industry_id": primary_industry_id,
        "algorithm_support_board_id": best["board_id"],
        "support_status": "SELECTED",
        "reason": None,
        "candidate_count": len(candidates),
        "qualified_candidate_count": len(qualified_candidates),
        "loo_boards": candidates,
    }


def compute_market_risk_projection(
    *,
    pressure_axis: Mapping[str, Any] | None,
    breadth_axis: Mapping[str, Any] | None,
    participation_axis: Mapping[str, Any] | None,
    formal_breadth: Mapping[str, Any] | None = None,
    breadth_change: Mapping[str, Any] | None = None,
    environment_display: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """MKT-06 / ALG-31：独立投影市场压力、宽度、参与三轴风险，不合成未采用总分。"""

    def _extract_known_count(axis: Mapping[str, Any]) -> Any:
        if axis.get("known_count") is not None:
            return axis.get("known_count")
        if axis.get("assessable_count") is not None:
            return axis.get("assessable_count")
        return axis.get("n_eligible")

    def _project_axis(name: str, axis: Mapping[str, Any] | None) -> dict[str, Any]:
        if not axis:
            return {"axis": name, "status": "NOT_COMPUTED", "classification": "UNKNOWN"}
        projected: dict[str, Any] = {
            "axis": name,
            "status": axis.get("status", "UNKNOWN"),
            "classification": axis.get("classification", "UNKNOWN"),
            "coverage": axis.get("coverage"),
            "known_count": _extract_known_count(axis),
            "unknown_count": axis.get("unknown_count"),
        }
        if name == "breadth":
            projected["n_t"] = axis.get("n_t")
            projected["n_t3"] = axis.get("n_t3")
            projected["n_common"] = axis.get("n_common")
            projected["n_eligible"] = axis.get("n_eligible")
        return projected

    effective_breadth = formal_breadth if formal_breadth is not None else breadth_axis
    breadth_projected = _project_axis("breadth", effective_breadth)
    if formal_breadth is not None:
        fb_status = formal_breadth.get("status", "UNKNOWN")
        breadth_projected["status"] = fb_status
        if fb_status == "OBSERVED":
            fb_cls = formal_breadth.get("classification")
            if not fb_cls:
                bv = _to_fraction(formal_breadth.get("breadth_value"))
                fb_cls = classify_market_breadth(bv) if bv is not None else "UNKNOWN"
            fb_cov = formal_breadth.get("coverage")
            if fb_cov is None:
                n_common = formal_breadth.get("n_common")
                n_eligible = formal_breadth.get("n_eligible")
                if (
                    n_common is not None
                    and n_eligible is not None
                    and int(n_common) > 0
                ):
                    fb_cov = Fraction(int(n_eligible), int(n_common))
            breadth_projected["classification"] = fb_cls
            breadth_projected["coverage"] = fb_cov
        else:
            breadth_projected["classification"] = "UNKNOWN"
            breadth_projected["coverage"] = None
    breadth_denominators = {
        "n_t": effective_breadth.get("n_t") if effective_breadth else None,
        "n_t3": effective_breadth.get("n_t3") if effective_breadth else None,
        "n_common": effective_breadth.get("n_common") if effective_breadth else None,
        "n_eligible": effective_breadth.get("n_eligible")
        if effective_breadth
        else None,
        "unknown_count": effective_breadth.get("unknown_count")
        if effective_breadth
        else None,
    }
    breadth_change_out = (
        {
            "change_status": breadth_change.get("change_status", "UNKNOWN"),
            "delta": breadth_change.get("delta"),
        }
        if breadth_change is not None and "change_status" in breadth_change
        else {"change_status": "UNKNOWN", "delta": None}
    )
    env_display_status = "UNKNOWN"
    if environment_display is not None:
        env_display_status = str(
            environment_display.get("display_status")
            or environment_display.get("display_quality")
            or environment_display.get("status")
            or "UNKNOWN"
        )

    return {
        "axes": {
            "pressure": _project_axis("pressure", pressure_axis),
            "breadth": breadth_projected,
            "participation": _project_axis("participation", participation_axis),
        },
        "breadth_denominators": breadth_denominators,
        "breadth_change": breadth_change_out,
        "environment_display_status": env_display_status,
        "composite_risk_score": None,
    }
