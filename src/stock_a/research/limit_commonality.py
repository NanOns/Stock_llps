"""涨停主导市场共性发现、制度分层聚合、跨日原子演化与准入去冗余纯核（零 IO / 零 PG）。

严格遵守设计合同（R2 §9–13、§15.3）：
1. 复用 research/limit_research.py 的 TARGET_BOARDS / _classify / LimitDayEvidence，不自造第二套资格或限价规则；
2. 证券板别分层仅含 MAIN_BOARD / GEM / STAR_BOARD，分母外与未分配统一归入唯一 UNKNOWN 桶，同一成员每组日只计一次；
3. 所有比率、期望 E_g、超额 excess_g、倍数 lift_g、窗口合并密度与 Jaccard 均使用 Fraction 精确计算，展示层才四舍五入；
4. 缺名录、缺分母、对账不一致或上一官方会话缺失时保留 UNKNOWN/NULL，绝不填 0 或跨缺日补值；
5. 首版演化仅输出可证原子变化（continued/added/left/net、成员/资格分类与新增聚集事实提示），不自创退潮/高潮阈值状态机。
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Any

from stock_a.research.limit_research import (
    TARGET_BOARDS,
    LimitDayCoverage,
    LimitDayEvidence,
    _TARGET_LEAVES,
    _UNCERTAIN_LEAVES,
    _classify,
)

COMMONALITY_SECURITY_BOARDS = (*TARGET_BOARDS, "UNKNOWN")
COMMONALITY_BOARD_KINDS = ("INDUSTRY", "CONCEPT")
COMMONALITY_WINDOWS = (1, 3, 5, 10, 20, 30)
COMMONALITY_BASELINE_WINDOW = 20
DEFAULT_OVERLAP_JACCARD_THRESHOLD = Fraction(
    4, 5
)  # 0.8（暂定研究调度去冗余参数，非选股阈值）


@dataclass(frozen=True)
class BoardCommonalityRow:
    """单条 stock.limit_board_commonality_day 窄表业务行。"""

    trade_date: date
    board_kind: str
    board_native_id: str
    security_board: str
    member_count: int | None
    assessable_count: int | None
    confirmed_roster_count: int | None
    confirmed_extra_count: int | None
    confirmed_total_count: int | None
    excluded_st_count: int | None
    not_applicable_count: int | None
    unknown_eligibility_count: int | None
    unknown_st_count: int | None
    missing_raw_or_limit_count: int | None
    unknown_limit_count: int | None
    assessment_status: str
    source_time_quality: str
    snapshot_id: int


def aggregate_board_commonality_day(
    *,
    trade_date: date,
    roster: Set[str] | None,
    coverage: LimitDayCoverage,
    evidence_by_symbol: Mapping[str, LimitDayEvidence],
    board_members_by_key: Mapping[tuple[str, str], Set[str]],
    snapshot_id_by_kind: Mapping[str, int],
    source_time_quality_by_kind: Mapping[str, str] | None = None,
) -> list[BoardCommonalityRow]:
    """按当日合法 TDX 板块成员与现役逐股分类，一次生成全部合法行业/GN 组的窄表行。

    不变量：
    - 同一证券在同一 (trade_date, board_kind, board_native_id) 中仅归入一个 security_board 桶；
    - 已知三板别行承载名录内 n_gr / k_gr 与已知板别互斥分类，confirmed_extra_count 固定为 0（名录可枚举时）；
    - 名录外独立确证（即使已知其 board）与无法定位至目标三板别的成员仅落 UNKNOWN 桶一次；
    - 名录不可枚举（roster is None）时，已知板别分母为 NULL，全部已确证 T0 归入 UNKNOWN.confirmed_total_count
      作为确证下界，confirmed_extra_count 保持 NULL。
    """
    quality_by_kind = source_time_quality_by_kind or {}
    extra_confirmed = coverage.extra_confirmed or frozenset()
    confirmed_all = coverage.confirmed

    # 预先缓存每只涉及证券的分类，避免跨多概念板块重复调用 _classify
    classification_cache: dict[str, tuple[str, LimitDayEvidence | None]] = {}

    def _classify_cached(sym: str) -> tuple[str, LimitDayEvidence | None]:
        cached = classification_cache.get(sym)
        if cached is not None:
            return cached
        ev = evidence_by_symbol.get(sym)
        cls = _classify(ev)
        result = (cls, ev)
        classification_cache[sym] = result
        return result

    rows: list[BoardCommonalityRow] = []
    for board_kind, board_native_id in sorted(board_members_by_key.keys()):
        if board_kind not in COMMONALITY_BOARD_KINDS:
            continue
        snap_id = snapshot_id_by_kind.get(board_kind)
        if snap_id is None:
            continue
        time_quality = str(quality_by_kind.get(board_kind) or "NON_PIT")
        if time_quality not in {"NON_PIT", "PIT", "UNKNOWN"}:
            time_quality = "UNKNOWN"
        members = frozenset(board_members_by_key[(board_kind, board_native_id)])

        if roster is None:
            # 名录不可枚举：保确证总数下界与总成员数于 UNKNOWN 桶，绝不造伪分母
            confirmed_in_board = sum(1 for sym in members if sym in confirmed_all)
            for board in TARGET_BOARDS:
                rows.append(
                    BoardCommonalityRow(
                        trade_date=trade_date,
                        board_kind=board_kind,
                        board_native_id=board_native_id,
                        security_board=board,
                        member_count=None,
                        assessable_count=None,
                        confirmed_roster_count=None,
                        confirmed_extra_count=None,
                        confirmed_total_count=None,
                        excluded_st_count=None,
                        not_applicable_count=None,
                        unknown_eligibility_count=None,
                        unknown_st_count=None,
                        missing_raw_or_limit_count=None,
                        unknown_limit_count=None,
                        assessment_status="PARTIAL"
                        if confirmed_in_board > 0
                        else "NOT_COMPUTED",
                        source_time_quality=time_quality,
                        snapshot_id=int(snap_id),
                    )
                )
            rows.append(
                BoardCommonalityRow(
                    trade_date=trade_date,
                    board_kind=board_kind,
                    board_native_id=board_native_id,
                    security_board="UNKNOWN",
                    member_count=len(members),
                    assessable_count=None,
                    confirmed_roster_count=None,
                    confirmed_extra_count=None,
                    confirmed_total_count=confirmed_in_board,
                    excluded_st_count=None,
                    not_applicable_count=None,
                    unknown_eligibility_count=None,
                    unknown_st_count=None,
                    missing_raw_or_limit_count=None,
                    unknown_limit_count=None,
                    assessment_status="PARTIAL",
                    source_time_quality=time_quality,
                    snapshot_id=int(snap_id),
                )
            )
            continue

        # 名录可枚举：每个成员唯一落入三板别或 UNKNOWN 桶
        bucket_members: dict[str, int] = {b: 0 for b in COMMONALITY_SECURITY_BOARDS}
        bucket_counts: dict[str, Counter[str]] = {
            b: Counter() for b in COMMONALITY_SECURITY_BOARDS
        }
        unknown_extra_confirmed = 0

        for sym in members:
            cls, ev = _classify_cached(sym)
            if sym in roster:
                if (
                    cls in _TARGET_LEAVES
                    and ev is not None
                    and ev.board in TARGET_BOARDS
                ):
                    b = str(ev.board)
                    bucket_members[b] += 1
                    bucket_counts[b][cls] += 1
                elif (
                    cls == "unknown_eligibility"
                    and ev is not None
                    and ev.board in TARGET_BOARDS
                    and ev.security_type == "STOCK"
                ):
                    # 已知目标板别与股票类型但上市段未证，归入对应已知板别的 unknown_eligibility
                    b = str(ev.board)
                    bucket_members[b] += 1
                    bucket_counts[b]["unknown_eligibility"] += 1
                else:
                    # 北交所/非股票/板别未知或冲突，统一归入 UNKNOWN 桶一次
                    bucket_members["UNKNOWN"] += 1
                    if cls == "unknown_eligibility":
                        bucket_counts["UNKNOWN"]["unknown_eligibility"] += 1
            else:
                # 名录外成员（含名录外独立确证 T0）：一律仅归入 UNKNOWN 桶一次
                bucket_members["UNKNOWN"] += 1
                if sym in extra_confirmed:
                    unknown_extra_confirmed += 1
                elif cls == "unknown_eligibility":
                    bucket_counts["UNKNOWN"]["unknown_eligibility"] += 1
                elif cls == "excluded_st":
                    bucket_counts["UNKNOWN"]["excluded_st"] += 1
                elif cls == "unknown_st":
                    bucket_counts["UNKNOWN"]["unknown_st"] += 1
                elif cls == "not_applicable":
                    bucket_counts["UNKNOWN"]["not_applicable"] += 1
                elif cls == "missing_raw_or_limit":
                    bucket_counts["UNKNOWN"]["missing_raw_or_limit"] += 1
                elif cls == "unknown_limit":
                    bucket_counts["UNKNOWN"]["unknown_limit"] += 1

        directory_ok = coverage.directory_status == "RECONCILED"
        for board in TARGET_BOARDS:
            c = bucket_counts[board]
            assessable = c["close_limit_up"] + c["close_not_limit_up"]
            confirmed_roster = c["close_limit_up"]
            has_uncertain = any(c[key] > 0 for key in _UNCERTAIN_LEAVES)
            status = "COMPLETE" if (directory_ok and not has_uncertain) else "PARTIAL"
            rows.append(
                BoardCommonalityRow(
                    trade_date=trade_date,
                    board_kind=board_kind,
                    board_native_id=board_native_id,
                    security_board=board,
                    member_count=bucket_members[board],
                    assessable_count=assessable,
                    confirmed_roster_count=confirmed_roster,
                    confirmed_extra_count=0,
                    confirmed_total_count=confirmed_roster,
                    excluded_st_count=c["excluded_st"],
                    not_applicable_count=c["not_applicable"],
                    unknown_eligibility_count=c["unknown_eligibility"],
                    unknown_st_count=c["unknown_st"],
                    missing_raw_or_limit_count=c["missing_raw_or_limit"],
                    unknown_limit_count=c["unknown_limit"],
                    assessment_status=status,
                    source_time_quality=time_quality,
                    snapshot_id=int(snap_id),
                )
            )

        uc = bucket_counts["UNKNOWN"]
        unknown_has_uncertain = any(uc[key] > 0 for key in _UNCERTAIN_LEAVES)
        unknown_status = (
            "COMPLETE"
            if (
                directory_ok
                and not unknown_has_uncertain
                and unknown_extra_confirmed == 0
            )
            else "PARTIAL"
        )
        rows.append(
            BoardCommonalityRow(
                trade_date=trade_date,
                board_kind=board_kind,
                board_native_id=board_native_id,
                security_board="UNKNOWN",
                member_count=bucket_members["UNKNOWN"],
                assessable_count=None,
                confirmed_roster_count=None,
                confirmed_extra_count=unknown_extra_confirmed,
                confirmed_total_count=unknown_extra_confirmed,
                excluded_st_count=uc["excluded_st"],
                not_applicable_count=uc["not_applicable"],
                unknown_eligibility_count=uc["unknown_eligibility"],
                unknown_st_count=uc["unknown_st"],
                missing_raw_or_limit_count=uc["missing_raw_or_limit"],
                unknown_limit_count=uc["unknown_limit"],
                assessment_status=unknown_status,
                source_time_quality=time_quality,
                snapshot_id=int(snap_id),
            )
        )
    return rows


def compute_board_commonality_metrics(
    *,
    bucket_rows: Mapping[str, Mapping[str, Any]],
    market_board_coverage: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, Any]:
    """按 R2 §10.1/§13.3 合同精确计算单个板块单日的聚集密度、期望、超额与倍数。

    参数：
    - bucket_rows: {security_board -> 行字典（含 assessable_count/confirmed_roster_count 等）}
    - market_board_coverage: {board -> {"assessable": N_r, "close_limit_up": K_r}}（来自当日覆盖表）
    """
    unknown_row = bucket_rows.get("UNKNOWN") or {}
    known_rows = {b: bucket_rows.get(b) for b in TARGET_BOARDS}

    # 校验名录内分母三板别是否齐全且非 NULL（绝不把 SQL SUM 吞掉 NULL 后的结果当完整分母）
    roster_denominator_complete = all(
        known_rows[b] is not None
        and known_rows[b].get("assessable_count") is not None
        and known_rows[b].get("confirmed_roster_count") is not None
        for b in TARGET_BOARDS
    )

    confirmed_extra = unknown_row.get("confirmed_extra_count")
    if roster_denominator_complete:
        n_total = sum(int(known_rows[b]["assessable_count"]) for b in TARGET_BOARDS)
        k_roster = sum(
            int(known_rows[b]["confirmed_roster_count"]) for b in TARGET_BOARDS
        )
        extra_val = int(confirmed_extra or 0)
        confirmed_total = k_roster + extra_val
        density = Fraction(k_roster, n_total) if n_total > 0 else None
    else:
        n_total = None
        k_roster = None
        extra_val = None if confirmed_extra is None else int(confirmed_extra)
        # 保已证确证下界（名录不可枚举时在 UNKNOWN.confirmed_total_count，或部分已知层合计）
        if unknown_row.get("confirmed_total_count") is not None:
            confirmed_total = int(unknown_row["confirmed_total_count"]) + sum(
                int(known_rows[b]["confirmed_total_count"])
                for b in TARGET_BOARDS
                if known_rows[b] is not None
                and known_rows[b].get("confirmed_total_count") is not None
            )
        else:
            known_totals = [
                int(known_rows[b]["confirmed_total_count"])
                for b in TARGET_BOARDS
                if known_rows[b] is not None
                and known_rows[b].get("confirmed_total_count") is not None
            ]
            confirmed_total = sum(known_totals) if known_totals else 0
        density = None

    # 计算分制度期望 E_g、excess_g、lift_g，并严格做跨层守恒对账
    reconciliation_ok = True
    reconciliation_errors: list[str] = []
    expected: Fraction | None = None
    excess: Fraction | None = None
    lift: Fraction | None = None

    market_complete = market_board_coverage is not None and all(
        b in market_board_coverage
        and market_board_coverage[b].get("assessable") is not None
        and market_board_coverage[b].get("close_limit_up") is not None
        for b in TARGET_BOARDS
    )

    if roster_denominator_complete and market_complete:
        e_acc = Fraction(0)
        for b in TARGET_BOARDS:
            n_gr = int(known_rows[b]["assessable_count"])
            k_gr = int(known_rows[b]["confirmed_roster_count"])
            n_r = int(market_board_coverage[b]["assessable"])
            k_r = int(market_board_coverage[b]["close_limit_up"])
            if k_gr < 0 or n_gr < 0 or k_gr > n_gr:
                reconciliation_ok = False
                reconciliation_errors.append(f"{b}:k_gr({k_gr})>n_gr({n_gr})")
                continue
            if n_r == 0:
                if n_gr > 0:
                    reconciliation_ok = False
                    reconciliation_errors.append(f"{b}:n_gr({n_gr})>N_r(0)")
                # 已证 N_r=0 且 n_gr=0 期望贡献 0，不计算 0/0
                continue
            if n_gr > n_r or k_gr > k_r:
                reconciliation_ok = False
                reconciliation_errors.append(
                    f"{b}:exceeds_market(n_gr={n_gr},N_r={n_r},k_gr={k_gr},K_r={k_r})"
                )
                continue
            e_acc += Fraction(n_gr * k_r, n_r)
        if reconciliation_ok:
            expected = e_acc
            excess = Fraction(k_roster) - expected
            lift = Fraction(k_roster) / expected if expected > 0 else None
    elif roster_denominator_complete and not market_complete:
        reconciliation_ok = False
        reconciliation_errors.append("MARKET_BOARD_COVERAGE_INCOMPLETE")

    # 汇总未知与成员总数
    member_parts = [
        int(row["member_count"])
        for row in bucket_rows.values()
        if row and row.get("member_count") is not None
    ]
    member_total = sum(member_parts) if member_parts else None

    def _sum_optional(field: str) -> int | None:
        vals = [
            int(row[field])
            for row in bucket_rows.values()
            if row and row.get(field) is not None
        ]
        if not vals:
            return None
        if not roster_denominator_complete:
            return None
        return sum(vals)

    unknown_eligibility = _sum_optional("unknown_eligibility_count")
    unknown_st = _sum_optional("unknown_st_count")
    missing_raw_or_limit = _sum_optional("missing_raw_or_limit_count")
    unknown_limit = _sum_optional("unknown_limit_count")
    excluded_st = _sum_optional("excluded_st_count")
    not_applicable = _sum_optional("not_applicable_count")

    bucket_statuses = [
        str(row.get("assessment_status") or "NOT_COMPUTED")
        for row in bucket_rows.values()
        if row
    ]
    if not bucket_statuses:
        overall_status = "NOT_COMPUTED"
    elif (
        roster_denominator_complete
        and reconciliation_ok
        and all(s == "COMPLETE" for s in bucket_statuses)
    ):
        overall_status = "COMPLETE"
    elif any(s in {"COMPLETE", "PARTIAL"} for s in bucket_statuses):
        overall_status = "PARTIAL"
    else:
        overall_status = "NOT_COMPUTED"

    # 分层明细
    by_board = {}
    for b in COMMONALITY_SECURITY_BOARDS:
        r = bucket_rows.get(b)
        by_board[b] = (
            {
                "member_count": r.get("member_count"),
                "assessable_count": r.get("assessable_count"),
                "confirmed_roster_count": r.get("confirmed_roster_count"),
                "confirmed_extra_count": r.get("confirmed_extra_count"),
                "confirmed_total_count": r.get("confirmed_total_count"),
                "assessment_status": r.get("assessment_status"),
            }
            if r
            else None
        )

    return {
        "member_count": member_total,
        "assessable_count": n_total,
        "confirmed_roster_count": k_roster,
        "confirmed_extra_count": extra_val,
        "confirmed_total_count": confirmed_total,
        "density": density,
        "expected": expected,
        "excess": excess,
        "lift": lift,
        "denominator_complete": roster_denominator_complete and reconciliation_ok,
        "reconciliation_ok": reconciliation_ok,
        "reconciliation_errors": reconciliation_errors,
        "assessment_status": overall_status,
        "excluded_st_count": excluded_st,
        "not_applicable_count": not_applicable,
        "unknown_eligibility_count": unknown_eligibility,
        "unknown_st_count": unknown_st,
        "missing_raw_or_limit_count": missing_raw_or_limit,
        "unknown_limit_count": unknown_limit,
        "by_board": by_board,
    }


def _fraction_median(values: Sequence[Fraction]) -> Fraction | None:
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2


def compute_rolling_commonality_windows(
    *,
    sessions: Sequence[date],
    target_session: date,
    metrics_by_session: Mapping[date, Mapping[str, Any]],
    windows: Sequence[int] = COMMONALITY_WINDOWS,
    baseline_window: int = COMMONALITY_BASELINE_WINDOW,
) -> dict[str, Any]:
    """按官方会话计算 1/3/5/10/20/30 窗口汇总与不含当前日的前 20 日基线（缺日不补 0）。"""
    if target_session not in sessions:
        return {
            "windows": {},
            "baseline_prior_20": {
                "window_sessions": baseline_window,
                "valid_sessions": 0,
                "median_density": None,
                "median_excess": None,
                "coverage_label": f"0/{baseline_window}",
            },
        }
    idx = sessions.index(target_session)

    window_stats: dict[str, dict[str, Any]] = {}
    for w in windows:
        slice_days = sessions[max(0, idx - w + 1) : idx + 1]
        expected_days = len(slice_days)
        valid_denom_days = 0
        valid_confirmed_days = 0
        sum_k = 0
        sum_n = 0
        sum_confirmed_total = 0
        daily_densities: list[Fraction] = []
        daily_excesses: list[Fraction] = []
        for d in slice_days:
            m = metrics_by_session.get(d)
            if not m:
                continue
            if m.get("confirmed_total_count") is not None:
                valid_confirmed_days += 1
                sum_confirmed_total += int(m["confirmed_total_count"])
            if (
                m.get("denominator_complete")
                and m.get("assessable_count") is not None
                and m.get("confirmed_roster_count") is not None
            ):
                valid_denom_days += 1
                n_val = int(m["assessable_count"])
                k_val = int(m["confirmed_roster_count"])
                sum_n += n_val
                sum_k += k_val
                if m.get("density") is not None:
                    daily_densities.append(m["density"])
                if m.get("excess") is not None:
                    daily_excesses.append(m["excess"])
        pooled_density = (
            Fraction(sum_k, sum_n) if (valid_denom_days > 0 and sum_n > 0) else None
        )
        window_status = (
            "COMPLETE"
            if expected_days == w and valid_denom_days == w
            else "PARTIAL"
            if valid_confirmed_days > 0
            else "NOT_COMPUTED"
        )
        window_stats[str(w)] = {
            "window_sessions": w,
            "available_calendar_sessions": expected_days,
            "valid_denominator_sessions": valid_denom_days,
            "valid_confirmed_sessions": valid_confirmed_days,
            "confirmed_events_sum": sum_confirmed_total
            if valid_confirmed_days > 0
            else None,
            "roster_confirmed_sum": sum_k if valid_denom_days > 0 else None,
            "assessable_sum": sum_n if valid_denom_days > 0 else None,
            "pooled_density": pooled_density,
            "median_daily_density": _fraction_median(daily_densities),
            "median_daily_excess": _fraction_median(daily_excesses),
            "status": window_status,
            "coverage_label": f"{valid_denom_days}/{w}",
        }

    # 前 20 会话基线：严格排除当前日 target_session，消除自反馈
    prior_days = sessions[max(0, idx - baseline_window) : idx]
    prior_densities: list[Fraction] = []
    prior_excesses: list[Fraction] = []
    prior_valid = 0
    for d in prior_days:
        m = metrics_by_session.get(d)
        if not m or not m.get("denominator_complete"):
            continue
        prior_valid += 1
        if m.get("density") is not None:
            prior_densities.append(m["density"])
        if m.get("excess") is not None:
            prior_excesses.append(m["excess"])

    return {
        "windows": window_stats,
        "baseline_prior_20": {
            "window_sessions": baseline_window,
            "available_prior_sessions": len(prior_days),
            "valid_sessions": prior_valid,
            "median_density": _fraction_median(prior_densities),
            "median_excess": _fraction_median(prior_excesses),
            "coverage_label": f"{prior_valid}/{baseline_window}",
            "status": (
                "COMPLETE"
                if prior_valid == baseline_window
                else "PARTIAL"
                if prior_valid > 0
                else "NOT_COMPUTED"
            ),
        },
    }


def compute_adjacent_session_evolution(
    *,
    curr_confirmed: Set[str],
    prev_confirmed: Set[str] | None,
    curr_board_members: Set[str] | None = None,
    prev_board_members: Set[str] | None = None,
    curr_evidence_by_symbol: Mapping[str, LimitDayEvidence] | None = None,
    curr_unresolved_identity: Set[str] | None = None,
    curr_snapshot_id: int | None = None,
    prev_snapshot_id: int | None = None,
    curr_status: str = "COMPLETE",
    prev_status: str | None = None,
) -> dict[str, Any]:
    """计算严格相邻官方会话的确定性原子演化（缺前日绝不跨缺口补值，不自创退潮/高潮阈值）。"""
    if prev_confirmed is None or prev_status in {None, "NOT_COMPUTED"}:
        return {
            "status": "UNKNOWN",
            "reason": "PREVIOUS_SESSION_MISSING_OR_NOT_COMPUTED",
            "continued_count": None,
            "added_count": None,
            "left_count": None,
            "net_change": None,
            "continued_symbols": [],
            "added_symbols": [],
            "left_symbols": [],
            "added_existing_member_symbols": [],
            "added_new_member_symbols": [],
            "left_assessed_not_limit_up_symbols": [],
            "left_removed_from_board_symbols": [],
            "left_ineligible_or_suspended_symbols": [],
            "left_unknown_limit_or_eligibility_symbols": [],
            "left_identity_unresolved_symbols": [],
            "snapshot_changed": None,
            "board_members_added_count": None,
            "board_members_removed_count": None,
            "new_cluster_signal": False,
        }

    curr_set = frozenset(curr_confirmed)
    prev_set = frozenset(prev_confirmed)
    continued = sorted(curr_set & prev_set)
    added = sorted(curr_set - prev_set)
    left = sorted(prev_set - curr_set)

    snapshot_changed = (
        curr_snapshot_id is not None
        and prev_snapshot_id is not None
        and curr_snapshot_id != prev_snapshot_id
    )
    members_added_count = (
        len(curr_board_members - prev_board_members)
        if curr_board_members is not None and prev_board_members is not None
        else None
    )
    members_removed_count = (
        len(prev_board_members - curr_board_members)
        if curr_board_members is not None and prev_board_members is not None
        else None
    )

    added_existing: list[str] = []
    added_new_member: list[str] = []
    for sym in added:
        if prev_board_members is not None and sym not in prev_board_members:
            added_new_member.append(sym)
        else:
            added_existing.append(sym)

    unresolved_set = curr_unresolved_identity or frozenset()
    left_not_limit_up: list[str] = []
    left_removed_board: list[str] = []
    left_ineligible: list[str] = []
    left_unknown: list[str] = []
    left_unresolved: list[str] = []

    for sym in left:
        if sym in unresolved_set:
            left_unresolved.append(sym)
            continue
        if curr_board_members is not None and sym not in curr_board_members:
            left_removed_board.append(sym)
            continue
        if curr_evidence_by_symbol is None:
            left_unknown.append(sym)
            continue
        cls = _classify(curr_evidence_by_symbol.get(sym))
        if cls == "close_not_limit_up":
            left_not_limit_up.append(sym)
        elif cls in {"excluded_st", "not_applicable", "excluded_bj", "outside_scope"}:
            left_ineligible.append(sym)
        else:
            left_unknown.append(sym)

    # 新增聚集事实提示：前日 < 2 且当日 >= 2，且非纯成员变更导致的假新增
    both_sufficient = curr_status in {"COMPLETE", "PARTIAL"} and prev_status in {
        "COMPLETE",
        "PARTIAL",
    }
    comparable_curr_count = (
        len(curr_set) - len(added_new_member) if snapshot_changed else len(curr_set)
    )
    new_cluster_signal = bool(
        both_sufficient
        and len(prev_set) < 2
        and len(curr_set) >= 2
        and comparable_curr_count >= 2
    )

    evo_status = (
        "COMPLETE"
        if curr_status == "COMPLETE" and prev_status == "COMPLETE" and not left_unknown
        else "PARTIAL"
    )
    return {
        "status": evo_status,
        "reason": None,
        "continued_count": len(continued),
        "added_count": len(added),
        "left_count": len(left),
        "net_change": len(added) - len(left),
        "continued_symbols": continued,
        "added_symbols": added,
        "left_symbols": left,
        "added_existing_member_symbols": added_existing,
        "added_new_member_symbols": added_new_member,
        "left_assessed_not_limit_up_symbols": left_not_limit_up,
        "left_removed_from_board_symbols": left_removed_board,
        "left_ineligible_or_suspended_symbols": left_ineligible,
        "left_unknown_limit_or_eligibility_symbols": left_unknown,
        "left_identity_unresolved_symbols": left_unresolved,
        "snapshot_changed": snapshot_changed,
        "board_members_added_count": members_added_count,
        "board_members_removed_count": members_removed_count,
        "new_cluster_signal": new_cluster_signal,
    }


def compute_group_overlap(
    left_symbols: Set[str],
    right_symbols: Set[str],
) -> dict[str, Any]:
    """计算两组当日合法 T0 集合的交集、Jaccard 与各自独有样本。"""
    a = frozenset(left_symbols)
    b = frozenset(right_symbols)
    inter = a & b
    union = a | b
    jaccard = Fraction(len(inter), len(union)) if union else None
    return {
        "overlap_count": len(inter),
        "union_count": len(union),
        "jaccard": jaccard,
        "left_unique": sorted(a - b),
        "right_unique": sorted(b - a),
        "shared": sorted(inter),
    }


def deduplicate_theme_candidates_by_overlap(
    ordered_candidates: Sequence[Mapping[str, Any]],
    *,
    jaccard_threshold: Fraction = DEFAULT_OVERLAP_JACCARD_THRESHOLD,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """按 R2 §10.4 在准入前对主题/板块候选做非传递性锚组去冗余。

    不变量：
    - 传入 ordered_candidates 已按确定性优先级排好序；
    - 仅与已保留的锚组直接比较，绝不做传递性合并（A~B 且 B~C 不推 A~C）；
    - 空集合不归并；不同已绑定 theme_id 且存在独立机制/独有异常样本不折叠；
    - 被折叠组保留完整信息（covered_by_anchor_key、jaccard、unique_symbols、reason），不删除全量组或 T0。
    """
    anchors: list[dict[str, Any]] = []
    anchor_sets: list[frozenset[str]] = []
    folded: list[dict[str, Any]] = []

    for raw in ordered_candidates:
        cand = dict(raw)
        stocks = cand.get("stocks") or ()
        sym_set = frozenset(
            str(s.get("source_symbol") or "").strip().upper()
            for s in stocks
            if isinstance(s, Mapping) and str(s.get("source_symbol") or "").strip()
        )
        tkey = str(cand.get("theme_key") or cand.get("name") or "")
        tid = cand.get("theme_id")
        has_independent_mechanism = bool(
            cand.get("has_independent_mechanism")
            or cand.get("has_new_counter")
            or (tid is not None and cand.get("evidence_stock_count", 0) > 0)
        )

        # 空集合不参与集合重叠归并
        if not sym_set:
            anchors.append(cand)
            anchor_sets.append(sym_set)
            continue

        matched_anchor: dict[str, Any] | None = None
        matched_overlap: dict[str, Any] | None = None
        for anchor, a_set in zip(anchors, anchor_sets, strict=True):
            if not a_set:
                continue
            # 已绑定同一 theme_id 直接归并
            if tid is not None and anchor.get("theme_id") == tid:
                matched_anchor = anchor
                matched_overlap = compute_group_overlap(a_set, sym_set)
                break
            ov = compute_group_overlap(a_set, sym_set)
            j = ov["jaccard"]
            if j is None:
                continue
            # 完全相同非空集合：若无独立机制则共用一次研究
            if a_set == sym_set and not has_independent_mechanism:
                matched_anchor = anchor
                matched_overlap = ov
                break
            # 高重叠 J >= threshold 且无独立机制、无独有高辨识度异常样本
            if j >= jaccard_threshold and not has_independent_mechanism:
                unique_syms = set(ov["right_unique"])
                has_unique_abnormal = any(
                    str(s.get("source_symbol") or "").strip().upper() in unique_syms
                    and (
                        int(s.get("streak_count") or 1) >= 2
                        or bool(s.get("has_independent_catalyst"))
                    )
                    for s in stocks
                    if isinstance(s, Mapping)
                )
                if not has_unique_abnormal:
                    matched_anchor = anchor
                    matched_overlap = ov
                    break

        if matched_anchor is not None and matched_overlap is not None:
            anchor_aliases = matched_anchor.setdefault("affiliated_groups", [])
            anchor_aliases.append(
                {
                    "theme_key": tkey,
                    "name": cand.get("name"),
                    "board_kind": cand.get("board_kind"),
                    "board_native_id": cand.get("board_native_id"),
                    "overlap_count": matched_overlap["overlap_count"],
                    "jaccard": float(matched_overlap["jaccard"])
                    if matched_overlap["jaccard"] is not None
                    else None,
                    "unique_symbols": matched_overlap["right_unique"],
                }
            )
            folded.append(
                {
                    "theme_key": tkey,
                    "name": cand.get("name"),
                    "board_kind": cand.get("board_kind"),
                    "board_native_id": cand.get("board_native_id"),
                    "covered_by_anchor_key": matched_anchor.get("theme_key"),
                    "overlap_count": matched_overlap["overlap_count"],
                    "jaccard": float(matched_overlap["jaccard"])
                    if matched_overlap["jaccard"] is not None
                    else None,
                    "unique_symbols": matched_overlap["right_unique"],
                    "not_admitted_reason": (
                        "EXACT_SET_OVERLAP_WITH_ANCHOR"
                        if matched_overlap["jaccard"] == Fraction(1)
                        else "HIGH_OVERLAP_JACCARD_WITH_ANCHOR"
                    ),
                }
            )
        else:
            anchors.append(cand)
            anchor_sets.append(sym_set)

    return anchors, folded


def fraction_to_float(value: Fraction | None, digits: int = 6) -> float | None:
    """仅在接口/展示输出时将精确 Fraction 转为有限浮点。"""
    if value is None:
        return None
    return round(float(value), digits)


def commonality_group_sort_key(item: Mapping[str, Any]) -> tuple[Any, ...]:
    """确定性研究排序：分母完整优先 → 新增聚集 → 超额降序 → 确认数降序 → 密度降序 → 稳定板块键。"""
    denom_ok = 1 if item.get("denominator_complete") else 0
    new_cluster = 1 if item.get("new_cluster_signal") else 0
    excess = item.get("excess")
    excess_val = float(excess) if excess is not None else float("-inf")
    confirmed = int(item.get("confirmed_total_count") or 0)
    density = item.get("density")
    density_val = float(density) if density is not None else -1.0
    return (
        -denom_ok,
        -new_cluster,
        -excess_val,
        -confirmed,
        -density_val,
        str(item.get("board_kind") or ""),
        str(item.get("board_native_id") or ""),
    )
