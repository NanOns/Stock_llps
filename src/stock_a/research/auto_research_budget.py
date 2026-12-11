"""涨停专题与事件催化 Auto 单研究自然日深研预算与有限准入纯核（零 IO / 零 PG）。

设计原则（TASK_DEV_REAL_USE_A01_A05 A05）：
1. 本模块仅提供可调整的运行预算默认值与有限准入排序/去重/校验逻辑，不构成选股条件、
   不修改核心确定性算法或全量涨停样本与量化期限分母；
2. 预算按北京时间单研究自然日（research_date）唯一锚定，跨分页、改变游标/NEW/BACKLOG、
   重复运行或进程重启均不可绕开当日硬上限；
3. 初始默认硬上限（可由 config['research_auto_budget'] 调整）：
   - 市场整体深度复盘：<= 1 份
   - 去重主线/主题：<= 8 条
   - 每条主线深研代表股：<= 3 只
   - 主线外独立催化深研：<= 6 只
   - 深研股票总数（两菜单共享，按 (source_symbol, listing_start) 去重）：<= 30 只
   - 历史重点复核：<= 5 个（涉及主题或个股深研时计入对应总额，不另开额度）
4. 不强制凑数；同股多主题共享一次深研并复用；选中但失败/部分研究可继续同一对象；
   普通未入选样本标为 NOT_SELECTED，不入永久待查积压，不要求生成虚假 NO_FINDING/COMPLETE。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any


@dataclass(frozen=True)
class AutoResearchBudget:
    """单个研究自然日（北京时间）AI 深研硬上限配置（可调整运行预算）。"""

    market_overview_max: int = 1
    themes_max: int = 8
    stocks_per_theme_max: int = 3
    independent_catalyst_stocks_max: int = 6
    total_deep_research_stocks_max: int = 30
    historical_review_max: int = 5

    def to_dict(self) -> dict[str, int]:
        return {
            "market_overview_max": self.market_overview_max,
            "themes_max": self.themes_max,
            "stocks_per_theme_max": self.stocks_per_theme_max,
            "independent_catalyst_stocks_max": self.independent_catalyst_stocks_max,
            "total_deep_research_stocks_max": self.total_deep_research_stocks_max,
            "historical_review_max": self.historical_review_max,
        }


DEFAULT_AUTO_RESEARCH_BUDGET = AutoResearchBudget()


def _positive_int(raw: Any, default: int, *, name: str) -> int:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
        raise ValueError(f"research_auto_budget.{name} 必须为正整数")
    return raw


def load_auto_research_budget(
    config: Mapping[str, Any] | None = None,
) -> AutoResearchBudget:
    """从现役配置槽位读取单日深研预算；未显式配置时使用默认初始硬上限。"""
    raw = config.get("research_auto_budget") if isinstance(config, Mapping) else None
    if not isinstance(raw, Mapping):
        return DEFAULT_AUTO_RESEARCH_BUDGET
    return AutoResearchBudget(
        market_overview_max=_positive_int(
            raw.get("market_overview_max"),
            DEFAULT_AUTO_RESEARCH_BUDGET.market_overview_max,
            name="market_overview_max",
        ),
        themes_max=_positive_int(
            raw.get("themes_max"),
            DEFAULT_AUTO_RESEARCH_BUDGET.themes_max,
            name="themes_max",
        ),
        stocks_per_theme_max=_positive_int(
            raw.get("stocks_per_theme_max"),
            DEFAULT_AUTO_RESEARCH_BUDGET.stocks_per_theme_max,
            name="stocks_per_theme_max",
        ),
        independent_catalyst_stocks_max=_positive_int(
            raw.get("independent_catalyst_stocks_max"),
            DEFAULT_AUTO_RESEARCH_BUDGET.independent_catalyst_stocks_max,
            name="independent_catalyst_stocks_max",
        ),
        total_deep_research_stocks_max=_positive_int(
            raw.get("total_deep_research_stocks_max"),
            DEFAULT_AUTO_RESEARCH_BUDGET.total_deep_research_stocks_max,
            name="total_deep_research_stocks_max",
        ),
        historical_review_max=_positive_int(
            raw.get("historical_review_max"),
            DEFAULT_AUTO_RESEARCH_BUDGET.historical_review_max,
            name="historical_review_max",
        ),
    )


def stock_dedup_key(
    source_symbol: Any,
    listing_start: Any = None,
) -> tuple[str, str]:
    """按规范证券代码与上市段构造跨菜单共享的唯一去重键。"""
    sym = str(source_symbol or "").strip().upper()
    ls = (
        listing_start.isoformat()
        if isinstance(listing_start, date)
        else str(listing_start or "").strip()
    )
    return (sym, ls)


def _num_score(value: Any) -> float:
    if value is None or isinstance(value, bool):
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _sample_rank_key(sample: Mapping[str, Any]) -> tuple[Any, ...]:
    """按实际量化变化、连板辨识度、独立催化及已有缺口优先度排序（不强制凑数）。"""
    status = str(sample.get("review_state") or "")
    # 当日已选中但部分/失败的对象优先续做，不重复扣新额度
    partial_first = 1 if status in {"PARTIAL", "FAILED", "PARTIAL_OR_FAILED"} else 0
    streak = _num_score(sample.get("streak_count"))
    change_score = _num_score(sample.get("change_score"))
    has_ind = 1 if sample.get("has_independent_catalyst") else 0
    ev_id = int(sample.get("limit_event_id") or 0)
    sym = str(sample.get("source_symbol") or "").upper()
    return (-partial_first, -streak, -change_score, -has_ind, ev_id, sym)


def _theme_rank_key(theme: Mapping[str, Any]) -> tuple[Any, ...]:
    partial_first = (
        1
        if str(theme.get("review_state") or "")
        in {"PARTIAL", "FAILED", "PARTIAL_OR_FAILED"}
        else 0
    )
    member_cnt = _num_score(
        theme.get("limit_up_count") or len(theme.get("stocks") or ())
    )
    score = _num_score(theme.get("score") or theme.get("trigger_priority"))
    tid = str(
        theme.get("theme_key") or theme.get("theme_id") or theme.get("name") or ""
    )
    return (-partial_first, -score, -member_cnt, tid)


def select_daily_research_admission(
    *,
    research_date: date,
    budget: AutoResearchBudget = DEFAULT_AUTO_RESEARCH_BUDGET,
    limit_up_samples: Sequence[Mapping[str, Any]] = (),
    theme_candidates: Sequence[Mapping[str, Any]] = (),
    independent_stock_candidates: Sequence[Mapping[str, Any]] = (),
    historical_review_candidates: Sequence[Mapping[str, Any]] = (),
    already_admitted_today: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """在单研究自然日硬上限内生成唯一有限深研准入集合。

    返回结构区分全量确证样本、当日选中深研集合、已核证/复用、已选待查、部分/失败与未入选，
    保留全量样本计数，绝不因超限或未入选丢弃任何确定性涨停事实。
    """
    admitted = (
        already_admitted_today if isinstance(already_admitted_today, Mapping) else {}
    )
    used_market_overview = min(
        budget.market_overview_max,
        max(0, int(admitted.get("market_overview_count") or 0)),
    )
    admitted_theme_keys: list[str] = []
    admitted_theme_set: set[str] = set()
    for raw_tk in admitted.get("theme_keys") or ():
        tk = str(raw_tk).strip()
        if tk and tk not in admitted_theme_set:
            admitted_theme_set.add(tk)
            admitted_theme_keys.append(tk)

    admitted_stock_keys: list[tuple[str, str]] = []
    admitted_stock_set: set[tuple[str, str]] = set()
    for raw_sk in admitted.get("stock_keys") or ():
        if isinstance(raw_sk, (tuple, list)) and len(raw_sk) >= 2:
            sk = stock_dedup_key(raw_sk[0], raw_sk[1])
        else:
            sk = stock_dedup_key(raw_sk, None)
        if sk[0] and sk not in admitted_stock_set:
            admitted_stock_set.add(sk)
            admitted_stock_keys.append(sk)

    admitted_ind_set: set[tuple[str, str]] = set()
    for raw_sk in admitted.get("independent_stock_keys") or ():
        if isinstance(raw_sk, (tuple, list)) and len(raw_sk) >= 2:
            sk = stock_dedup_key(raw_sk[0], raw_sk[1])
        else:
            sk = stock_dedup_key(raw_sk, None)
        if sk[0]:
            admitted_ind_set.add(sk)

    admitted_hist_set: set[str] = {
        str(k).strip()
        for k in (admitted.get("historical_review_keys") or ())
        if str(k).strip()
    }

    # 建立全量样本按去重股键索引（保留全量 420+ 样本用于分母与关联查询）
    samples_by_stock: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for sample in limit_up_samples:
        sk = stock_dedup_key(sample.get("source_symbol"), sample.get("listing_start"))
        if sk[0]:
            samples_by_stock.setdefault(sk, []).append(sample)

    # 1. 市场整体深度复盘（<= 1 份，仅当存在研究候选或尚未完成时安排，不强制凑数）
    has_any_candidates = bool(
        limit_up_samples
        or theme_candidates
        or independent_stock_candidates
        or historical_review_candidates
    )
    market_overview_admitted = (
        1 if (used_market_overview >= 1 or has_any_candidates) else 0
    )

    # 2. 去重主线/主题（<= 8 条）与每条主线代表股（<= 3 只，共享总股数 <= 30）
    selected_themes: list[dict[str, Any]] = []
    theme_stock_members: dict[str, list[tuple[str, str]]] = {}
    stock_linked_themes: dict[tuple[str, str], list[str]] = {}

    # 按优先级排序并去重主题
    ordered_themes = sorted(theme_candidates, key=_theme_rank_key)
    seen_candidate_theme_keys: set[str] = set()
    for theme in ordered_themes:
        tkey = str(
            theme.get("theme_key") or theme.get("theme_id") or theme.get("name") or ""
        ).strip()
        if not tkey or tkey in seen_candidate_theme_keys:
            continue
        seen_candidate_theme_keys.add(tkey)
        is_existing = tkey in admitted_theme_set
        is_hist = bool(theme.get("is_historical_review"))
        if not is_existing:
            if len(admitted_theme_set) >= budget.themes_max:
                continue
            if is_hist and len(admitted_hist_set) >= budget.historical_review_max:
                continue
            admitted_theme_set.add(tkey)
            admitted_theme_keys.append(tkey)
            if is_hist:
                admitted_hist_set.add(f"THEME:{tkey}")

        # 选出该主题内最多 stocks_per_theme_max (3) 只代表股（同股多主题共享，不重复占总股数）
        raw_members = list(theme.get("stocks") or ())
        raw_members.sort(key=_sample_rank_key)
        reps: list[tuple[str, str]] = []
        for member in raw_members:
            if len(reps) >= budget.stocks_per_theme_max:
                break
            sk = stock_dedup_key(
                member.get("source_symbol"), member.get("listing_start")
            )
            if not sk[0] or sk in reps:
                continue
            if sk in admitted_stock_set:
                # 同股多主题：复用已选股票，不重复消耗总股数额度
                reps.append(sk)
                stock_linked_themes.setdefault(sk, []).append(tkey)
                continue
            if len(admitted_stock_set) >= budget.total_deep_research_stocks_max:
                continue
            admitted_stock_set.add(sk)
            admitted_stock_keys.append(sk)
            reps.append(sk)
            stock_linked_themes.setdefault(sk, []).append(tkey)

        theme_stock_members[tkey] = reps
        selected_themes.append(
            {
                "theme_key": tkey,
                "theme_id": theme.get("theme_id"),
                "name": theme.get("name") or tkey,
                "representative_stocks": [
                    {"source_symbol": sk[0], "listing_start": sk[1] or None}
                    for sk in reps
                ],
                "is_historical_review": is_hist,
            }
        )

    # 3. 主线之外独立催化深研（<= 6 只，计入总股数 <= 30，排除已入选主题代表股）
    selected_independent_stocks: list[tuple[str, str]] = []
    ordered_ind = sorted(independent_stock_candidates, key=_sample_rank_key)
    for item in ordered_ind:
        sk = stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
        if not sk[0]:
            continue
        if sk in admitted_stock_set:
            if sk in admitted_ind_set and sk not in selected_independent_stocks:
                selected_independent_stocks.append(sk)
            continue
        if len(admitted_ind_set) >= budget.independent_catalyst_stocks_max:
            break
        if len(admitted_stock_set) >= budget.total_deep_research_stocks_max:
            break
        admitted_stock_set.add(sk)
        admitted_stock_keys.append(sk)
        admitted_ind_set.add(sk)
        selected_independent_stocks.append(sk)

    # 4. 若当日仍有剩余总股数额度且存在未归属主题的高辨识度独立涨停样本，按独立催化限额补选（绝不超 6 / 30）
    if (
        len(admitted_ind_set) < budget.independent_catalyst_stocks_max
        and len(admitted_stock_set) < budget.total_deep_research_stocks_max
    ):
        for sample in sorted(limit_up_samples, key=_sample_rank_key):
            if len(admitted_ind_set) >= budget.independent_catalyst_stocks_max:
                break
            if len(admitted_stock_set) >= budget.total_deep_research_stocks_max:
                break
            if not sample.get("has_independent_catalyst") and not (
                not theme_candidates and _num_score(sample.get("streak_count")) >= 1
            ):
                continue
            sk = stock_dedup_key(
                sample.get("source_symbol"), sample.get("listing_start")
            )
            if not sk[0] or sk in admitted_stock_set:
                continue
            admitted_stock_set.add(sk)
            admitted_stock_keys.append(sk)
            admitted_ind_set.add(sk)
            selected_independent_stocks.append(sk)

    # 5. 历史重点复核（<= 5 个，涉及主题或个股深研时严格计入对应主题/股票总额，不另开额度）
    selected_historical_reviews: list[dict[str, Any]] = []
    ordered_hist = sorted(historical_review_candidates, key=_sample_rank_key)
    for item in ordered_hist:
        kind = str(item.get("kind") or "STOCK").upper()
        if kind == "THEME":
            tkey = str(
                item.get("theme_key") or item.get("theme_id") or item.get("name") or ""
            ).strip()
            hkey = f"THEME:{tkey}"
            if not tkey:
                continue
            already_hist = hkey in admitted_hist_set
            if (
                not already_hist
                and len(admitted_hist_set) >= budget.historical_review_max
            ):
                break
            if tkey not in admitted_theme_set:
                if len(admitted_theme_set) >= budget.themes_max:
                    continue
                admitted_theme_set.add(tkey)
                admitted_theme_keys.append(tkey)
            admitted_hist_set.add(hkey)
            selected_historical_reviews.append({"kind": "THEME", "key": tkey})
        else:
            sk = stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
            hkey = f"STOCK:{sk[0]}:{sk[1]}"
            if not sk[0]:
                continue
            already_hist = hkey in admitted_hist_set
            if (
                not already_hist
                and len(admitted_hist_set) >= budget.historical_review_max
            ):
                break
            if sk not in admitted_stock_set:
                if len(admitted_stock_set) >= budget.total_deep_research_stocks_max:
                    continue
                admitted_stock_set.add(sk)
                admitted_stock_keys.append(sk)
            admitted_hist_set.add(hkey)
            selected_historical_reviews.append(
                {
                    "kind": "STOCK",
                    "source_symbol": sk[0],
                    "listing_start": sk[1] or None,
                }
            )

    # 6. 为全部涨停样本标注诚实状态（SELECTED_PENDING / PARTIAL_OR_FAILED / REVIEWED_OR_REUSED / NOT_SELECTED）
    selected_limit_event_ids: list[int] = []
    item_status_by_event_id: dict[int, str] = {}
    reviewed_count = 0
    selected_pending_count = 0
    partial_or_failed_count = 0
    not_selected_count = 0

    for sample in limit_up_samples:
        ev_id = int(sample.get("limit_event_id") or 0)
        sk = stock_dedup_key(sample.get("source_symbol"), sample.get("listing_start"))
        raw_state = str(sample.get("review_state") or "").upper()
        if raw_state in {"REVIEWED", "REUSED", "REVIEWED_OR_REUSED", "COMPLETE"}:
            status = "REVIEWED_OR_REUSED"
            reviewed_count += 1
        elif sk in admitted_stock_set:
            if raw_state in {"PARTIAL", "FAILED", "PARTIAL_OR_FAILED"}:
                status = "PARTIAL_OR_FAILED"
                partial_or_failed_count += 1
            else:
                status = "SELECTED_PENDING"
                selected_pending_count += 1
            if ev_id > 0:
                selected_limit_event_ids.append(ev_id)
        else:
            status = "NOT_SELECTED"
            not_selected_count += 1
        if ev_id > 0:
            item_status_by_event_id[ev_id] = status

    used = {
        "market_overview": market_overview_admitted,
        "themes": len(admitted_theme_set),
        "independent_catalyst_stocks": len(admitted_ind_set),
        "total_deep_research_stocks": len(admitted_stock_set),
        "historical_reviews": len(admitted_hist_set),
    }
    remaining = {
        "market_overview": max(0, budget.market_overview_max - used["market_overview"]),
        "themes": max(0, budget.themes_max - used["themes"]),
        "independent_catalyst_stocks": max(
            0,
            budget.independent_catalyst_stocks_max
            - used["independent_catalyst_stocks"],
        ),
        "total_deep_research_stocks": max(
            0,
            budget.total_deep_research_stocks_max - used["total_deep_research_stocks"],
        ),
        "historical_reviews": max(
            0, budget.historical_review_max - used["historical_reviews"]
        ),
    }
    return {
        "research_date": research_date.isoformat(),
        "budget_limits": budget.to_dict(),
        "budget_used": used,
        "budget_remaining": remaining,
        "budget_exhausted": remaining["total_deep_research_stocks"] == 0,
        "themes_budget_exhausted": remaining["themes"] == 0,
        "confirmed_total_count": len(limit_up_samples),
        "selected_stock_count": len(admitted_stock_set),
        "selected_theme_count": len(admitted_theme_set),
        "reviewed_or_reused_count": reviewed_count,
        "selected_pending_count": selected_pending_count,
        "partial_or_failed_count": partial_or_failed_count,
        "not_selected_count": not_selected_count,
        "selected_themes": selected_themes,
        "selected_theme_keys": admitted_theme_keys,
        "selected_stock_keys": [
            {"source_symbol": sk[0], "listing_start": sk[1] or None}
            for sk in admitted_stock_keys
        ],
        "selected_independent_stocks": [
            {"source_symbol": sk[0], "listing_start": sk[1] or None}
            for sk in selected_independent_stocks
        ],
        "selected_historical_reviews": selected_historical_reviews,
        "selected_limit_event_ids": selected_limit_event_ids,
        "item_status_by_event_id": item_status_by_event_id,
        "stock_linked_themes": {
            f"{sk[0]}:{sk[1]}": themes for sk, themes in stock_linked_themes.items()
        },
        "budget_policy_note": (
            "按单研究自然日预算硬上限择重点深研（不强制凑数）；"
            "未入选或预算耗尽不等于数据缺失，全量涨停事实与量化期限仍完整保留。"
        ),
    }


def check_theme_submission_budget(
    *,
    theme_id: int,
    existing_today_theme_ids: set[int],
    budget: AutoResearchBudget,
) -> None:
    """校验当日主题深研提交是否超出硬上限；当日已准入主题允许续写/更新。"""
    if theme_id in existing_today_theme_ids:
        return
    if len(existing_today_theme_ids) >= budget.themes_max:
        raise ValueError(
            f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日主题深研已达硬上限（{budget.themes_max} 条），"
            "拒绝新增超限主题深研；已入选主题仍可续写，独立共享事件不受限制。"
        )


def check_stock_submission_budget(
    *,
    stock_key: tuple[str, str],
    existing_today_stock_keys: set[tuple[str, str]],
    budget: AutoResearchBudget,
) -> None:
    """校验当日个股深研提交是否超出总额硬上限；同股多主题/已入选对象共享复用不重复扣额。"""
    if stock_key in existing_today_stock_keys:
        return
    if len(existing_today_stock_keys) >= budget.total_deep_research_stocks_max:
        raise ValueError(
            f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日个股深研已达硬上限（{budget.total_deep_research_stocks_max} 只），"
            "拒绝新增超限个股深研；已入选个股仍可续写，全量涨停与共享事件不受限制。"
        )
