"""涨停专题与事件催化 Auto 单研究自然日深研预算、有限准入与全维度提交校验纯核（零 IO / 零 PG）。

设计原则（TASK_DEV_AUTO_RESEARCH_FINAL_CLOSURE_20261211 B01-B05）：
1. 本模块仅提供可调整的运行预算默认值、有限准入排序/去重逻辑与全维度提交校验，
   不构成选股条件、不修改核心确定性算法或全量涨停样本与量化期限分母；
2. 预算按服务端北京时间单研究自然日（research_date）唯一锚定，准入发生于 AI 深研之前，
   跨分页、改变游标/NEW/BACKLOG、查询旧日期、重复运行或进程重启均不可扩大当日准入范围；
3. 初始默认硬上限（唯一有效配置槽位：config/runtime.defaults.json::research_auto_budget）：
   - 市场整体深度复盘：<= 1 份
   - 去重主线/主题：<= 8 条
   - 每条主线深研代表股：<= 3 只
   - 主线外独立催化深研：<= 6 只
   - 深研股票总数（两菜单共享，按 (source_symbol, listing_start) 去重）：<= 30 只
   - 历史重点复核：<= 5 个（涉及主题或个股深研时计入对应总额，不另开额度）
4. 不强制凑数；同股多主题共享一次深研并复用；失败/部分/未提交仍占用原对象名额；
   普通未入选样本标为 NOT_SELECTED，不入永久待查积压，不要求生成虚假 NO_FINDING/COMPLETE。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any


from stock_a.research.limit_commonality import (
    DEFAULT_OVERLAP_JACCARD_THRESHOLD,
    deduplicate_theme_candidates_by_overlap,
)

DEFAULT_PURE_FINANCE_INDEPENDENT_MAX = (
    2  # 暂定研究调度上限（仅用市场分配后剩余独立额度，不新增配置/预算表）
)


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

_BUDGET_ALLOWED_KEYS = frozenset(
    {
        "market_overview_max",
        "themes_max",
        "stocks_per_theme_max",
        "independent_catalyst_stocks_max",
        "total_deep_research_stocks_max",
        "historical_review_max",
        "note",
    }
)


def _positive_int(raw: Any, default: int, *, name: str) -> int:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
        raise ValueError(f"research_auto_budget.{name} 必须为正整数")
    return raw


def load_auto_research_budget(
    config: Mapping[str, Any] | None = None,
) -> AutoResearchBudget:
    """从现役运行配置槽位读取并校验单日深研预算；缺省时使用默认硬上限。"""
    if config is None or not isinstance(config, Mapping):
        return DEFAULT_AUTO_RESEARCH_BUDGET
    if "research_auto_budget" not in config or config["research_auto_budget"] is None:
        return DEFAULT_AUTO_RESEARCH_BUDGET
    raw = config["research_auto_budget"]
    if not isinstance(raw, Mapping):
        raise ValueError("research_auto_budget 必须为对象")
    unknown = set(raw) - _BUDGET_ALLOWED_KEYS
    if unknown:
        raise ValueError(
            f"research_auto_budget 包含未登记字段：{', '.join(sorted(unknown))}"
        )
    budget = AutoResearchBudget(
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
    if budget.stocks_per_theme_max > budget.total_deep_research_stocks_max:
        raise ValueError(
            "research_auto_budget.stocks_per_theme_max 不得超过 total_deep_research_stocks_max"
        )
    if budget.independent_catalyst_stocks_max > budget.total_deep_research_stocks_max:
        raise ValueError(
            "research_auto_budget.independent_catalyst_stocks_max 不得超过 total_deep_research_stocks_max"
        )
    return budget


def resolve_effective_daily_budget(
    admission_state: Mapping[str, Any] | None,
    configured_budget: AutoResearchBudget,
) -> AutoResearchBudget:
    """解析当日有效预算：已准入时锁定当日首次持久化保存的预算上限，防止事后改配置扩大额度。"""
    if not admission_state or not admission_state.get("admitted"):
        return configured_budget
    persisted = admission_state.get("effective_budget")
    if isinstance(persisted, AutoResearchBudget):
        return persisted
    raw = admission_state.get("budget_limits")
    if isinstance(raw, Mapping):
        try:
            return AutoResearchBudget(
                market_overview_max=_positive_int(
                    raw.get("market_overview_max"),
                    configured_budget.market_overview_max,
                    name="market_overview_max",
                ),
                themes_max=_positive_int(
                    raw.get("themes_max"),
                    configured_budget.themes_max,
                    name="themes_max",
                ),
                stocks_per_theme_max=_positive_int(
                    raw.get("stocks_per_theme_max"),
                    configured_budget.stocks_per_theme_max,
                    name="stocks_per_theme_max",
                ),
                independent_catalyst_stocks_max=_positive_int(
                    raw.get("independent_catalyst_stocks_max"),
                    configured_budget.independent_catalyst_stocks_max,
                    name="independent_catalyst_stocks_max",
                ),
                total_deep_research_stocks_max=_positive_int(
                    raw.get("total_deep_research_stocks_max"),
                    configured_budget.total_deep_research_stocks_max,
                    name="total_deep_research_stocks_max",
                ),
                historical_review_max=_positive_int(
                    raw.get("historical_review_max"),
                    configured_budget.historical_review_max,
                    name="historical_review_max",
                ),
            )
        except ValueError:
            return configured_budget
    return configured_budget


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


def _int_metric(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _sample_rank_key(sample: Mapping[str, Any]) -> tuple[Any, ...]:
    """按真实可供给字段排序：已选未完续做→共享线索→连板辨识度→产业关联→独立催化/新变化→稳定键。"""
    status = str(sample.get("review_state") or "").upper()
    partial_first = 1 if status in {"PARTIAL", "FAILED", "PARTIAL_OR_FAILED"} else 0
    shared_clue = 1 if sample.get("has_shared_theme_evidence") else 0
    streak = _int_metric(sample.get("streak_count"))
    industry_rel = 1 if sample.get("has_industry_relation") else 0
    has_ind = 1 if sample.get("has_independent_catalyst") else 0
    has_change = 1 if sample.get("has_new_change") else 0
    ev_id = _int_metric(sample.get("limit_event_id"))
    sym = str(sample.get("source_symbol") or "").upper()
    return (
        -partial_first,
        -shared_clue,
        -streak,
        -industry_rel,
        -has_ind,
        -has_change,
        ev_id,
        sym,
    )


def _theme_rank_key(theme: Mapping[str, Any]) -> tuple[Any, ...]:
    """按真实可供给字段排序：续做→新反证→新增聚集/真实触发→分母完整→超额→板块涨停数→关联证据→稳定键。"""
    partial_first = (
        1
        if str(theme.get("review_state") or "").upper()
        in {"PARTIAL", "FAILED", "PARTIAL_OR_FAILED"}
        else 0
    )
    has_counter = 1 if theme.get("has_new_counter") else 0
    has_new_cluster = 1 if theme.get("new_cluster_signal") else 0
    has_trigger = (
        1
        if (
            theme.get("has_new_fact")
            or theme.get("time_due")
            or theme.get("condition_pending")
        )
        else 0
    )
    denom_ok = 1 if theme.get("denominator_complete") else 0
    raw_excess = theme.get("excess")
    excess_val = (
        float(raw_excess)
        if raw_excess is not None and not isinstance(raw_excess, bool)
        else float("-inf")
    )
    limit_up_cnt = _int_metric(
        theme.get("limit_up_count")
        if theme.get("limit_up_count") is not None
        else len(theme.get("stocks") or ())
    )
    evidence_cnt = _int_metric(theme.get("evidence_stock_count"))
    tkey = str(
        theme.get("theme_key") or theme.get("theme_id") or theme.get("name") or ""
    )
    return (
        -partial_first,
        -has_counter,
        -has_new_cluster,
        -has_trigger,
        -denom_ok,
        -excess_val,
        -limit_up_cnt,
        -evidence_cnt,
        tkey,
    )


def _normalize_stock_key(raw_sk: Any) -> tuple[str, str]:
    if isinstance(raw_sk, Mapping):
        return stock_dedup_key(raw_sk.get("source_symbol"), raw_sk.get("listing_start"))
    if isinstance(raw_sk, (tuple, list)) and len(raw_sk) >= 2:
        return stock_dedup_key(raw_sk[0], raw_sk[1])
    return stock_dedup_key(raw_sk, None)


def _qualifies_for_independent_admission(
    sample: Mapping[str, Any], *, has_themes: bool
) -> bool:
    """不把无线索普通首板无条件补满独立催化额度。"""
    if sample.get("has_independent_catalyst"):
        return True
    if sample.get("has_new_change"):
        return True
    if _int_metric(sample.get("streak_count")) >= 2:
        return True
    if not has_themes and sample.get("has_industry_relation"):
        return True
    return False


def select_daily_research_admission(
    *,
    research_date: date,
    budget: AutoResearchBudget = DEFAULT_AUTO_RESEARCH_BUDGET,
    limit_up_samples: Sequence[Mapping[str, Any]] = (),
    theme_candidates: Sequence[Mapping[str, Any]] = (),
    independent_stock_candidates: Sequence[Mapping[str, Any]] = (),
    historical_review_candidates: Sequence[Mapping[str, Any]] = (),
    already_admitted_today: Mapping[str, Any] | None = None,
    admitted_stock_states: Mapping[tuple[str, str], str] | None = None,
    has_started: bool = True,
    freeze_admitted_set: bool = False,
) -> dict[str, Any]:
    """在单研究自然日硬上限内生成或增量复用当日唯一有限深研准入集合。

    不变量：
    - 当日已准入的对象（即使失败、部分或未提交）原样保留且继续占额，绝不删除替换；
    - 同日新增候选仅可使用剩余额度，且严格遵守市场/主题/每主题代表股/独立/历史/总去重股全部硬上限；
    - 全量涨停样本与事件数、去重股数分别保留，绝不因超限或未入选丢弃任何确定性涨停事实。
    """
    admitted = (
        already_admitted_today if isinstance(already_admitted_today, Mapping) else {}
    )
    used_market_overview = 1 if admitted.get("market_overview_admitted") else 0
    if (
        not used_market_overview
        and _int_metric(admitted.get("market_overview_count")) > 0
    ):
        used_market_overview = 1

    # 1. 恢复当日已有准入主题及每主题已准入代表股映射（建立 theme_id 与板块反查键以防重复登记）
    admitted_theme_keys: list[str] = []
    admitted_theme_meta: dict[str, dict[str, Any]] = {}
    admitted_theme_key_by_id: dict[int, str] = {}
    admitted_theme_key_by_board: dict[tuple[str, str], str] = {}
    theme_stock_members: dict[str, list[tuple[str, str]]] = {}
    stock_linked_themes: dict[tuple[str, str], list[str]] = {}

    def _register_theme_aliases(tkey: str, meta: Mapping[str, Any]) -> None:
        tid = meta.get("theme_id")
        if tid is not None and not isinstance(tid, bool):
            try:
                admitted_theme_key_by_id.setdefault(int(tid), tkey)
            except (TypeError, ValueError):
                pass
        bkind = meta.get("board_kind")
        bid = meta.get("board_native_id")
        if bkind and bid:
            admitted_theme_key_by_board.setdefault((str(bkind), str(bid)), tkey)

    def _resolve_existing_theme_key(
        raw_tkey: str,
        theme_id: Any = None,
        board_kind: Any = None,
        board_native_id: Any = None,
    ) -> str | None:
        if raw_tkey in admitted_theme_meta:
            return raw_tkey
        if theme_id is not None and not isinstance(theme_id, bool):
            try:
                tid_int = int(theme_id)
            except (TypeError, ValueError):
                tid_int = None
            if tid_int is not None and tid_int in admitted_theme_key_by_id:
                return admitted_theme_key_by_id[tid_int]
        if raw_tkey.startswith("THEME:"):
            suffix = raw_tkey.removeprefix("THEME:")
            if suffix.isdigit() and int(suffix) in admitted_theme_key_by_id:
                return admitted_theme_key_by_id[int(suffix)]
        if board_kind and board_native_id:
            bkey = (str(board_kind), str(board_native_id))
            if bkey in admitted_theme_key_by_board:
                return admitted_theme_key_by_board[bkey]
        return None

    for raw_t in admitted.get("themes") or ():
        if not isinstance(raw_t, Mapping):
            continue
        tkey = str(
            raw_t.get("theme_key") or raw_t.get("theme_id") or raw_t.get("name") or ""
        ).strip()
        if not tkey or tkey in admitted_theme_meta:
            continue
        admitted_theme_keys.append(tkey)
        admitted_theme_meta[tkey] = {
            "theme_key": tkey,
            "theme_id": raw_t.get("theme_id"),
            "name": raw_t.get("name") or raw_t.get("theme_name") or tkey,
            "candidate_kind": raw_t.get("candidate_kind")
            or ("EXISTING_THEME" if raw_t.get("theme_id") else "MARKET_CANDIDATE"),
            "board_kind": raw_t.get("board_kind"),
            "board_native_id": raw_t.get("board_native_id"),
            "is_historical_review": bool(raw_t.get("is_historical_review")),
        }
        _register_theme_aliases(tkey, admitted_theme_meta[tkey])
        theme_stock_members[tkey] = []
    for raw_tk in admitted.get("theme_keys") or ():
        tk = str(raw_tk).strip()
        if tk and tk not in admitted_theme_meta:
            admitted_theme_keys.append(tk)
            admitted_theme_meta[tk] = {
                "theme_key": tk,
                "theme_id": int(tk) if tk.isdigit() else None,
                "name": tk,
                "candidate_kind": "EXISTING_THEME"
                if tk.isdigit()
                else "MARKET_CANDIDATE",
                "board_kind": None,
                "board_native_id": None,
                "is_historical_review": False,
            }
            _register_theme_aliases(tk, admitted_theme_meta[tk])
            theme_stock_members[tk] = []

    admitted_stock_keys: list[tuple[str, str]] = []
    admitted_stock_meta: dict[tuple[str, str], dict[str, Any]] = {}
    admitted_ind_set: set[tuple[str, str]] = set()
    admitted_hist_set: set[str] = {
        str(k).strip()
        for k in (admitted.get("historical_review_keys") or ())
        if str(k).strip()
    }
    for tkey, meta in admitted_theme_meta.items():
        if meta["is_historical_review"]:
            admitted_hist_set.add(f"THEME:{tkey}")

    for raw_s in admitted.get("stocks") or ():
        if not isinstance(raw_s, Mapping):
            continue
        sk = _normalize_stock_key(raw_s)
        if not sk[0] or sk in admitted_stock_meta:
            continue
        role = str(raw_s.get("admission_role") or "THEME_REP").upper()
        is_hist = bool(raw_s.get("is_historical_review")) or role == "HISTORICAL_STOCK"
        admitted_stock_keys.append(sk)
        admitted_stock_meta[sk] = {
            "source_symbol": sk[0],
            "listing_start": sk[1] or None,
            "admission_role": role,
            "is_historical_review": is_hist,
            "primary_limit_event_id": raw_s.get("primary_limit_event_id"),
        }
        if role == "INDEPENDENT":
            admitted_ind_set.add(sk)
        if is_hist:
            admitted_hist_set.add(f"STOCK:{sk[0]}:{sk[1]}")

    for raw_sk in admitted.get("stock_keys") or ():
        sk = _normalize_stock_key(raw_sk)
        if sk[0] and sk not in admitted_stock_meta:
            admitted_stock_keys.append(sk)
            admitted_stock_meta[sk] = {
                "source_symbol": sk[0],
                "listing_start": sk[1] or None,
                "admission_role": "THEME_REP",
                "is_historical_review": False,
                "primary_limit_event_id": None,
            }

    for raw_sk in admitted.get("independent_stock_keys") or ():
        sk = _normalize_stock_key(raw_sk)
        if sk[0]:
            admitted_ind_set.add(sk)
            if sk not in admitted_stock_meta:
                admitted_stock_keys.append(sk)
                admitted_stock_meta[sk] = {
                    "source_symbol": sk[0],
                    "listing_start": sk[1] or None,
                    "admission_role": "INDEPENDENT",
                    "is_historical_review": False,
                    "primary_limit_event_id": None,
                }

    raw_ts_map = admitted.get("theme_stock_members")
    if isinstance(raw_ts_map, Mapping):
        for tkey, raw_members in raw_ts_map.items():
            tk = str(tkey).strip()
            if tk not in theme_stock_members:
                continue
            for raw_m in raw_members or ():
                sk = _normalize_stock_key(raw_m)
                if (
                    sk[0]
                    and sk in admitted_stock_meta
                    and sk not in theme_stock_members[tk]
                ):
                    theme_stock_members[tk].append(sk)
                    stock_linked_themes.setdefault(sk, [])
                    if tk not in stock_linked_themes[sk]:
                        stock_linked_themes[sk].append(tk)

    # 2. 索引全量涨停样本（保留全量 420+ 样本用于分母与事件关联）
    samples_by_stock: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for sample in limit_up_samples:
        sk = stock_dedup_key(sample.get("source_symbol"), sample.get("listing_start"))
        if sk[0]:
            samples_by_stock.setdefault(sk, []).append(sample)

    def _primary_event_id(sk: tuple[str, str], explicit: Any = None) -> int | None:
        if type(explicit) is int and explicit > 0:
            return explicit
        rows = samples_by_stock.get(sk)
        if rows:
            ev = _int_metric(rows[0].get("limit_event_id"))
            return ev if ev > 0 else None
        return None

    # 3. 市场整体深度复盘（<= 1 份，仅当已开始且存在真实候选或此前已准入）
    has_any_candidates = bool(
        limit_up_samples
        or theme_candidates
        or independent_stock_candidates
        or historical_review_candidates
    )
    market_overview_admitted = (
        1
        if (
            used_market_overview >= 1
            or (
                has_started
                and not freeze_admitted_set
                and has_any_candidates
                and budget.market_overview_max >= 1
            )
        )
        else 0
    )

    # 4. 预计算历史复核去重股保留额度 H_reserved（置于主题代表股分配之前，避免 24 代表股挤占历史复核）
    persisted_ind_set = set(admitted_ind_set)
    folded_theme_candidates: list[dict[str, Any]] = []
    existing_pure_fin_used_init = sum(
        1
        for sk in persisted_ind_set
        if admitted_stock_meta.get(sk, {}).get("primary_limit_event_id") is None
        and sk not in samples_by_stock
    )
    finance_allowance_used = existing_pure_fin_used_init
    finance_allowance_cap = min(
        max(0, DEFAULT_PURE_FINANCE_INDEPENDENT_MAX - existing_pure_fin_used_init),
        max(0, budget.independent_catalyst_stocks_max - len(admitted_ind_set)),
        max(0, budget.total_deep_research_stocks_max - len(admitted_stock_meta)),
    )
    if has_started and not freeze_admitted_set:
        ordered_hist = sorted(historical_review_candidates, key=_sample_rank_key)
        h_rem_slots = max(0, budget.historical_review_max - len(admitted_hist_set))
        h_reserved_keys: set[tuple[str, str]] = set()
        for item in ordered_hist:
            if len(h_reserved_keys) >= h_rem_slots:
                break
            if str(item.get("kind") or "STOCK").upper() == "THEME":
                continue
            sk = stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
            hkey = f"STOCK:{sk[0]}:{sk[1]}"
            if (
                sk[0]
                and sk not in admitted_stock_meta
                and hkey not in admitted_hist_set
            ):
                h_reserved_keys.add(sk)

        def _remaining_h_reserved() -> int:
            rem_keys = [sk for sk in h_reserved_keys if sk not in admitted_stock_meta]
            return min(
                len(rem_keys),
                max(
                    0, budget.total_deep_research_stocks_max - len(admitted_stock_meta)
                ),
            )

        # 先规范化既有已准入主题键（确保已准入锚组优先排前且不可撤回），再执行非传递性 Jaccard 去冗余
        normalized_themes: list[dict[str, Any]] = []
        for raw_t in theme_candidates:
            t_copy = dict(raw_t)
            raw_tkey = str(
                t_copy.get("theme_key")
                or (
                    f"THEME:{t_copy['theme_id']}"
                    if t_copy.get("theme_id") is not None
                    else t_copy.get("name") or ""
                )
            ).strip()
            if not raw_tkey:
                continue
            existing_key = _resolve_existing_theme_key(
                raw_tkey,
                theme_id=t_copy.get("theme_id"),
                board_kind=t_copy.get("board_kind"),
                board_native_id=t_copy.get("board_native_id"),
            )
            t_copy["theme_key"] = existing_key or raw_tkey
            t_copy["_already_admitted"] = existing_key is not None
            normalized_themes.append(t_copy)

        ordered_themes_raw = sorted(
            normalized_themes,
            key=lambda x: (
                0 if x.get("_already_admitted") else 1,
                _theme_rank_key(x),
            ),
        )
        ordered_themes, folded_theme_candidates = (
            deduplicate_theme_candidates_by_overlap(
                ordered_themes_raw,
                jaccard_threshold=DEFAULT_OVERLAP_JACCARD_THRESHOLD,
            )
        )
        seen_candidate_theme_keys: set[str] = set()
        for theme in ordered_themes:
            raw_tkey = str(theme.get("theme_key") or "").strip()
            if not raw_tkey:
                continue
            existing_key = _resolve_existing_theme_key(
                raw_tkey,
                theme_id=theme.get("theme_id"),
                board_kind=theme.get("board_kind"),
                board_native_id=theme.get("board_native_id"),
            )
            tkey = existing_key or raw_tkey
            if tkey in seen_candidate_theme_keys:
                continue
            seen_candidate_theme_keys.add(tkey)
            is_existing = existing_key is not None
            is_hist = bool(theme.get("is_historical_review"))
            if not is_existing:
                if len(admitted_theme_meta) >= budget.themes_max:
                    continue
                if is_hist and len(admitted_hist_set) >= budget.historical_review_max:
                    continue
                admitted_theme_keys.append(tkey)
                admitted_theme_meta[tkey] = {
                    "theme_key": tkey,
                    "theme_id": theme.get("theme_id"),
                    "name": theme.get("name") or tkey,
                    "candidate_kind": theme.get("candidate_kind")
                    or (
                        "EXISTING_THEME"
                        if theme.get("theme_id") is not None
                        else "BOARD_CLUSTER"
                        if theme.get("board_native_id")
                        else "MARKET_CANDIDATE"
                    ),
                    "board_kind": theme.get("board_kind"),
                    "board_native_id": theme.get("board_native_id"),
                    "is_historical_review": is_hist,
                    "affiliated_groups": list(theme.get("affiliated_groups") or ()),
                }
                _register_theme_aliases(tkey, admitted_theme_meta[tkey])
                theme_stock_members[tkey] = []
                if is_hist:
                    admitted_hist_set.add(f"THEME:{tkey}")
            else:
                if theme.get("affiliated_groups"):
                    admitted_theme_meta[tkey].setdefault(
                        "affiliated_groups", []
                    ).extend(theme["affiliated_groups"])
                if is_hist and not admitted_theme_meta[tkey]["is_historical_review"]:
                    hkey = f"THEME:{tkey}"
                    if (
                        hkey in admitted_hist_set
                        or len(admitted_hist_set) < budget.historical_review_max
                    ):
                        admitted_theme_meta[tkey]["is_historical_review"] = True
                        admitted_hist_set.add(hkey)

            # 选出该主题内最多 stocks_per_theme_max (3) 只代表股（已有代表股保留，同股多主题共享复用，且不挤占历史复核保留额）
            reps = theme_stock_members.setdefault(tkey, [])
            raw_members = list(theme.get("stocks") or ())
            raw_members.sort(key=_sample_rank_key)
            for member in raw_members:
                if len(reps) >= budget.stocks_per_theme_max:
                    break
                sk = stock_dedup_key(
                    member.get("source_symbol"), member.get("listing_start")
                )
                if not sk[0] or sk in reps:
                    continue
                if sk in admitted_stock_meta:
                    reps.append(sk)
                    stock_linked_themes.setdefault(sk, [])
                    if tkey not in stock_linked_themes[sk]:
                        stock_linked_themes[sk].append(tkey)
                    continue
                reserve_needed = 0 if sk in h_reserved_keys else _remaining_h_reserved()
                if (
                    len(admitted_stock_meta) + reserve_needed
                    >= budget.total_deep_research_stocks_max
                ):
                    continue
                admitted_stock_keys.append(sk)
                admitted_stock_meta[sk] = {
                    "source_symbol": sk[0],
                    "listing_start": sk[1] or None,
                    "admission_role": "THEME_REP",
                    "is_historical_review": False,
                    "primary_limit_event_id": _primary_event_id(
                        sk, member.get("limit_event_id")
                    ),
                }
                reps.append(sk)
                stock_linked_themes.setdefault(sk, [])
                if tkey not in stock_linked_themes[sk]:
                    stock_linked_themes[sk].append(tkey)

        # 核验折叠锚组是否真实准入：若锚组未准入，绝不宣称附属组已被覆盖研究
        for folded_item in folded_theme_candidates:
            anchor_key = str(folded_item.get("covered_by_anchor_key") or "")
            anchor_admitted = anchor_key in admitted_theme_meta
            folded_item["anchor_admitted"] = anchor_admitted
            if not anchor_admitted:
                folded_item["not_admitted_reason"] = "ANCHOR_NOT_ADMITTED_BUDGET_LIMIT"

        h_reserved = _remaining_h_reserved()

        # 6. 主线之外独立深研（<= 6 只，市场驱动优先 → 纯财务辅助最多 2 且仅用剩余额度）
        has_themes = bool(admitted_theme_meta)
        market_ind_candidates: list[Mapping[str, Any]] = []
        pure_finance_candidates: list[Mapping[str, Any]] = []
        seen_ind_merge: set[tuple[str, str]] = set()

        for item in sorted(independent_stock_candidates, key=_sample_rank_key):
            sk = stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
            if not sk[0] or sk in admitted_stock_meta or sk in seen_ind_merge:
                continue
            seen_ind_merge.add(sk)
            is_pure_fin = bool(item.get("is_pure_finance")) or (
                str(item.get("candidate_source") or "").upper() == "PURE_FINANCE"
            )
            if is_pure_fin:
                pure_finance_candidates.append(item)
            else:
                market_ind_candidates.append(item)

        for sample in sorted(limit_up_samples, key=_sample_rank_key):
            if not _qualifies_for_independent_admission(sample, has_themes=has_themes):
                continue
            sk = stock_dedup_key(
                sample.get("source_symbol"), sample.get("listing_start")
            )
            if not sk[0] or sk in admitted_stock_meta or sk in seen_ind_merge:
                continue
            seen_ind_merge.add(sk)
            market_ind_candidates.append(sample)

        # 6a. 先分配市场驱动独立股（含市场+财务重叠股，绝不被纯财务挤占）
        for item in sorted(market_ind_candidates, key=_sample_rank_key):
            sk = stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
            if not sk[0] or sk in admitted_stock_meta:
                continue
            if len(admitted_ind_set) >= budget.independent_catalyst_stocks_max:
                break
            reserve_needed = 0 if sk in h_reserved_keys else _remaining_h_reserved()
            if (
                len(admitted_stock_meta) + reserve_needed
                >= budget.total_deep_research_stocks_max
            ):
                break
            admitted_stock_keys.append(sk)
            admitted_stock_meta[sk] = {
                "source_symbol": sk[0],
                "listing_start": sk[1] or None,
                "admission_role": "INDEPENDENT",
                "is_historical_review": False,
                "primary_limit_event_id": _primary_event_id(
                    sk, item.get("limit_event_id")
                ),
            }
            admitted_ind_set.add(sk)

        # 6b. 再计算纯财务辅助剩余额度（仅对持久化既有来源不明独立股保守计入 F_used，绝不误计本轮 6a 新分配的市场变化股）
        existing_pure_fin_used = existing_pure_fin_used_init
        h_reserved = _remaining_h_reserved()
        finance_allowance_cap = min(
            max(0, DEFAULT_PURE_FINANCE_INDEPENDENT_MAX - existing_pure_fin_used),
            max(0, budget.independent_catalyst_stocks_max - len(admitted_ind_set)),
            max(
                0,
                budget.total_deep_research_stocks_max
                - len(admitted_stock_meta)
                - h_reserved,
            ),
        )
        finance_new_selected = 0
        for item in sorted(pure_finance_candidates, key=_sample_rank_key):
            if finance_new_selected >= finance_allowance_cap:
                break
            sk = stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
            if not sk[0] or sk in admitted_stock_meta:
                continue
            admitted_stock_keys.append(sk)
            admitted_stock_meta[sk] = {
                "source_symbol": sk[0],
                "listing_start": sk[1] or None,
                "admission_role": "INDEPENDENT",
                "is_historical_review": False,
                "primary_limit_event_id": None,
            }
            admitted_ind_set.add(sk)
            finance_new_selected += 1
        finance_allowance_used = existing_pure_fin_used + finance_new_selected

        # 7. 历史重点复核（<= 5 个，计入对应主题/股票总额，不另开额度）
        for item in ordered_hist:
            kind = str(item.get("kind") or "STOCK").upper()
            if kind == "THEME":
                raw_tkey = str(
                    item.get("theme_key")
                    or (
                        f"THEME:{item['theme_id']}"
                        if item.get("theme_id") is not None
                        else item.get("name") or ""
                    )
                ).strip()
                if not raw_tkey:
                    continue
                existing_key = _resolve_existing_theme_key(
                    raw_tkey,
                    theme_id=item.get("theme_id"),
                    board_kind=item.get("board_kind"),
                    board_native_id=item.get("board_native_id"),
                )
                tkey = existing_key or raw_tkey
                hkey = f"THEME:{tkey}"
                already_hist = hkey in admitted_hist_set
                if (
                    not already_hist
                    and len(admitted_hist_set) >= budget.historical_review_max
                ):
                    break
                if existing_key is None:
                    if len(admitted_theme_meta) >= budget.themes_max:
                        continue
                    admitted_theme_keys.append(tkey)
                    admitted_theme_meta[tkey] = {
                        "theme_key": tkey,
                        "theme_id": item.get("theme_id"),
                        "name": item.get("name") or tkey,
                        "candidate_kind": "EXISTING_THEME"
                        if item.get("theme_id") is not None
                        else "MARKET_CANDIDATE",
                        "board_kind": item.get("board_kind"),
                        "board_native_id": item.get("board_native_id"),
                        "is_historical_review": True,
                    }
                    _register_theme_aliases(tkey, admitted_theme_meta[tkey])
                    theme_stock_members[tkey] = []
                else:
                    admitted_theme_meta[tkey]["is_historical_review"] = True
                admitted_hist_set.add(hkey)
            else:
                sk = stock_dedup_key(
                    item.get("source_symbol"), item.get("listing_start")
                )
                hkey = f"STOCK:{sk[0]}:{sk[1]}"
                if not sk[0]:
                    continue
                hist_ev_id = item.get("limit_event_id")
                already_hist = hkey in admitted_hist_set
                if already_hist:
                    # 现役表每股仅保留一个已承诺 primary_limit_event_id：同股已有历史复核承诺时，
                    # 其余未选历史 T0 留在后续自然日推进，不覆盖已承诺 primary 也不假称同时准入。
                    continue
                if len(admitted_hist_set) >= budget.historical_review_max:
                    break
                if sk not in admitted_stock_meta:
                    if (
                        len(admitted_stock_meta)
                        >= budget.total_deep_research_stocks_max
                    ):
                        continue
                    admitted_stock_keys.append(sk)
                    admitted_stock_meta[sk] = {
                        "source_symbol": sk[0],
                        "listing_start": sk[1] or None,
                        "admission_role": "HISTORICAL_STOCK",
                        "is_historical_review": True,
                        "primary_limit_event_id": _primary_event_id(sk, hist_ev_id),
                    }
                    admitted_hist_set.add(hkey)
                else:
                    existing_meta = admitted_stock_meta[sk]
                    existing_primary = existing_meta.get("primary_limit_event_id")
                    already_hist_locked = bool(
                        existing_meta.get("is_historical_review")
                        and existing_primary is not None
                    )
                    # 当日新锚 T0 已天然处于当前锚白名单中；若同股又被选入历史 T0 复核，
                    # 将 primary_limit_event_id 绑定为该历史 T0，使当日新 T0 与已承诺历史 T0 均可独立派发与提交。
                    if hist_ev_id is not None:
                        existing_meta["is_historical_review"] = True
                        if not already_hist_locked:
                            existing_meta["primary_limit_event_id"] = int(hist_ev_id)
                        admitted_hist_set.add(hkey)
                    elif existing_primary is None:
                        existing_meta["is_historical_review"] = True
                        admitted_hist_set.add(hkey)

    # 8. 构建选中主线、独立股与历史复核结构
    selected_themes: list[dict[str, Any]] = []
    for tkey in admitted_theme_keys:
        meta = admitted_theme_meta[tkey]
        reps = theme_stock_members.get(tkey, [])
        selected_themes.append(
            {
                **meta,
                "representative_stocks": [
                    {"source_symbol": sk[0], "listing_start": sk[1] or None}
                    for sk in reps
                ],
            }
        )
    selected_independent_stocks = [
        {"source_symbol": sk[0], "listing_start": sk[1] or None}
        for sk in admitted_stock_keys
        if sk in admitted_ind_set
    ]
    selected_historical_reviews: list[dict[str, Any]] = []
    for hkey in sorted(admitted_hist_set):
        if hkey.startswith("THEME:"):
            selected_historical_reviews.append(
                {"kind": "THEME", "key": hkey.removeprefix("THEME:")}
            )
        elif hkey.startswith("STOCK:"):
            rest = hkey.removeprefix("STOCK:")
            sym, _, ls = rest.partition(":")
            selected_historical_reviews.append(
                {"kind": "STOCK", "source_symbol": sym, "listing_start": ls or None}
            )

    # 9. 为全量涨停样本与去重股票标注诚实状态
    selected_limit_event_ids: list[int] = []
    item_status_by_event_id: dict[int, str] = {}
    reviewed_event_count = 0
    selected_pending_event_count = 0
    partial_or_failed_event_count = 0
    not_selected_event_count = 0

    stock_states: dict[tuple[str, str], str] = {}
    for sample in limit_up_samples:
        ev_id = _int_metric(sample.get("limit_event_id"))
        sk = stock_dedup_key(sample.get("source_symbol"), sample.get("listing_start"))
        raw_state = str(sample.get("review_state") or "").upper()
        if raw_state in {
            "REVIEWED",
            "SHARED_REVIEW",
            "NO_FINDING",
            "REUSED",
            "REVIEWED_OR_REUSED",
            "COMPLETE",
        }:
            status = "REVIEWED_OR_REUSED"
            reviewed_event_count += 1
        elif sk in admitted_stock_meta:
            if raw_state in {"PARTIAL", "FAILED", "PARTIAL_OR_FAILED"}:
                status = "PARTIAL_OR_FAILED"
                partial_or_failed_event_count += 1
            else:
                status = "SELECTED_PENDING"
                selected_pending_event_count += 1
            if ev_id > 0:
                selected_limit_event_ids.append(ev_id)
        else:
            status = "NOT_SELECTED"
            not_selected_event_count += 1
        if ev_id > 0:
            item_status_by_event_id[ev_id] = status
        if sk[0]:
            prev = stock_states.get(sk)
            # 同一股票若存在待查或失败事件，股级状态不冒充全部完成
            rank = {
                "PARTIAL_OR_FAILED": 3,
                "SELECTED_PENDING": 2,
                "REVIEWED_OR_REUSED": 1,
                "NOT_SELECTED": 0,
            }
            if prev is None or rank[status] > rank[prev]:
                stock_states[sk] = status

    # 仅统计已准入个股的股级完成/待查/失败（含非涨停独立/历史股，复用真实公司研究与历史T0处置状态）
    extra_states = admitted_stock_states or {}
    reviewed_stock_count = 0
    selected_pending_stock_count = 0
    partial_or_failed_stock_count = 0
    historical_selected_stock_count = 0
    historical_reviewed_stock_count = 0
    historical_pending_stock_count = 0
    resolved_stock_states: dict[tuple[str, str], str] = {}
    rank_order = {
        "PARTIAL_OR_FAILED": 3,
        "SELECTED_PENDING": 2,
        "REVIEWED_OR_REUSED": 1,
        "NOT_SELECTED": 0,
    }
    for sk in admitted_stock_keys:
        raw_extra = str(extra_states.get(sk) or "").upper()
        valid_extra = (
            raw_extra
            if raw_extra
            in {"REVIEWED_OR_REUSED", "PARTIAL_OR_FAILED", "SELECTED_PENDING"}
            else None
        )
        if sk in stock_states:
            st = stock_states[sk]
            if valid_extra is not None and rank_order[valid_extra] > rank_order[st]:
                st = valid_extra
        else:
            st = valid_extra or "SELECTED_PENDING"
        resolved_stock_states[sk] = st
        if st == "REVIEWED_OR_REUSED":
            reviewed_stock_count += 1
        elif st == "PARTIAL_OR_FAILED":
            partial_or_failed_stock_count += 1
        else:
            selected_pending_stock_count += 1
        if admitted_stock_meta[sk].get("is_historical_review"):
            historical_selected_stock_count += 1
            if st == "REVIEWED_OR_REUSED":
                historical_reviewed_stock_count += 1
            else:
                historical_pending_stock_count += 1

    confirmed_distinct_stock_count = len(samples_by_stock)
    not_selected_stock_count = sum(
        1 for sk in samples_by_stock if sk not in admitted_stock_meta
    )

    used = {
        "market_overview": market_overview_admitted,
        "themes": len(admitted_theme_meta),
        "independent_catalyst_stocks": len(admitted_ind_set),
        "total_deep_research_stocks": len(admitted_stock_meta),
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

    if not has_started:
        admission_status = "NOT_STARTED"
    elif (
        used["market_overview"] == 0
        and used["themes"] == 0
        and used["total_deep_research_stocks"] == 0
    ):
        admission_status = "ADMITTED_ZERO"
    else:
        admission_status = "ADMITTED"

    return {
        "research_date": research_date.isoformat(),
        "admission_status": admission_status,
        "budget_limits": budget.to_dict(),
        "budget_used": used,
        "budget_remaining": remaining,
        "budget_exhausted": remaining["total_deep_research_stocks"] == 0,
        "themes_budget_exhausted": remaining["themes"] == 0,
        "confirmed_total_count": len(limit_up_samples),
        "confirmed_distinct_stock_count": confirmed_distinct_stock_count,
        "selected_stock_count": len(admitted_stock_meta),
        "selected_theme_count": len(admitted_theme_meta),
        "selected_event_count": len(selected_limit_event_ids),
        "reviewed_or_reused_count": reviewed_event_count,
        "reviewed_or_reused_stock_count": reviewed_stock_count,
        "selected_pending_count": selected_pending_event_count,
        "selected_pending_stock_count": selected_pending_stock_count,
        "partial_or_failed_count": partial_or_failed_event_count,
        "partial_or_failed_stock_count": partial_or_failed_stock_count,
        "ai_pending_event_count": selected_pending_event_count
        + partial_or_failed_event_count,
        "ai_pending_stock_count": selected_pending_stock_count
        + partial_or_failed_stock_count,
        "historical_selected_stock_count": historical_selected_stock_count,
        "historical_reviewed_stock_count": historical_reviewed_stock_count,
        "historical_pending_stock_count": historical_pending_stock_count,
        "not_selected_count": not_selected_event_count,
        "not_selected_stock_count": not_selected_stock_count,
        "selected_themes": selected_themes,
        "selected_theme_keys": admitted_theme_keys,
        "selected_stocks": [
            {**admitted_stock_meta[sk], "research_state": resolved_stock_states[sk]}
            for sk in admitted_stock_keys
        ],
        "selected_stock_keys": [
            {"source_symbol": sk[0], "listing_start": sk[1] or None}
            for sk in admitted_stock_keys
        ],
        "selected_independent_stocks": selected_independent_stocks,
        "selected_historical_reviews": selected_historical_reviews,
        "folded_theme_candidates": folded_theme_candidates,
        "finance_allowance_summary": {
            "pure_finance_max": DEFAULT_PURE_FINANCE_INDEPENDENT_MAX,
            "pure_finance_allowance": finance_allowance_cap,
            "pure_finance_selected": finance_allowance_used,
            "pure_finance_remaining": max(
                0,
                min(
                    DEFAULT_PURE_FINANCE_INDEPENDENT_MAX - finance_allowance_used,
                    budget.independent_catalyst_stocks_max - len(admitted_ind_set),
                    budget.total_deep_research_stocks_max - len(admitted_stock_meta),
                ),
            ),
        },
        "selected_limit_event_ids": selected_limit_event_ids,
        "item_status_by_event_id": item_status_by_event_id,
        "stock_linked_themes": {
            f"{sk[0]}:{sk[1]}": themes for sk, themes in stock_linked_themes.items()
        },
        "theme_stock_members": {
            tkey: [
                {"source_symbol": sk[0], "listing_start": sk[1] or None} for sk in reps
            ]
            for tkey, reps in theme_stock_members.items()
        },
        "budget_policy_note": (
            "按服务端北京时间单研究自然日硬上限先准入再深研（不强制凑数）；"
            "未入选（NOT_SELECTED）不入永久待查，全量涨停事实与量化期限完整保留。"
        ),
    }


def validate_daily_submission_budget(
    *,
    kind: str,
    admission_state: Mapping[str, Any] | None,
    budget: AutoResearchBudget,
    theme_id: int | None = None,
    theme_key: str | None = None,
    theme_name: str | None = None,
    stock_key: tuple[str, str] | None = None,
    is_historical_review: bool = False,
    related_theme_key: str | None = None,
    is_new_market_report: bool = False,
) -> str | None:
    """全维度提交校验纯核：在提交前校验当日准入归属、角色与全部预算硬上限。

    kind 取值：'MARKET_OVERVIEW' | 'THEME' | 'STOCK' | 'COVERAGE_THEME' | 'COVERAGE_STOCK'
    返回匹配的准入 theme_key（仅 THEME 时有意义），违规时抛 ValueError。
    """
    if not admission_state or not admission_state.get("admitted"):
        raise ValueError(
            "RESEARCH_ADMISSION_REQUIRED: 当日尚未执行研究准入（admit），"
            "拒绝直接提交深研事实；请先完成当日唯一准入。"
        )
    admitted_themes: dict[str, Mapping[str, Any]] = dict(
        admission_state.get("themes_by_key") or {}
    )
    theme_key_by_id: dict[int, str] = dict(admission_state.get("theme_key_by_id") or {})
    theme_key_by_name: dict[str, str] = dict(
        admission_state.get("theme_key_by_name") or {}
    )
    admitted_stocks: dict[tuple[str, str], Mapping[str, Any]] = dict(
        admission_state.get("stocks_by_key") or {}
    )
    theme_members: dict[str, set[tuple[str, str]]] = {
        k: set(v) for k, v in (admission_state.get("theme_stock_members") or {}).items()
    }
    independent_stocks: set[tuple[str, str]] = {
        sk
        for sk, meta in admitted_stocks.items()
        if str(meta.get("admission_role") or "").upper() == "INDEPENDENT"
    }
    historical_count = sum(
        1 for meta in admitted_themes.values() if meta.get("is_historical_review")
    ) + sum(1 for meta in admitted_stocks.values() if meta.get("is_historical_review"))

    if kind == "MARKET_OVERVIEW":
        if not admission_state.get("market_overview_admitted"):
            raise ValueError(
                "RESEARCH_TARGET_NOT_ADMITTED: 当日未准入市场整体深度复盘，拒绝提交。"
            )
        if budget.market_overview_max < 1:
            raise ValueError(
                "DAILY_RESEARCH_BUDGET_EXCEEDED: 当日市场整体复盘预算上限不足。"
            )
        current_status = str(
            admission_state.get("market_overview_status") or "NOT_SELECTED"
        ).upper()
        if is_new_market_report and current_status == "REVIEWED":
            raise ValueError(
                f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日市场整体复盘已完成（上限 {budget.market_overview_max} 份），"
                "拒绝同日新增第二份市场复盘；仅允许在无新增名额下核实原复盘。"
            )
        return None

    if kind in {"THEME", "COVERAGE_THEME"}:
        matched_key: str | None = None
        norm_tkey = str(theme_key).strip() if theme_key else ""
        if norm_tkey:
            if norm_tkey in admitted_themes:
                matched_key = norm_tkey
            elif (
                theme_id is not None
                and theme_id in theme_key_by_id
                and norm_tkey == f"THEME:{theme_id}"
            ):
                matched_key = theme_key_by_id[theme_id]
            else:
                raise ValueError(
                    "RESEARCH_TARGET_NOT_ADMITTED: 指定的 theme_key 未列入当日已准入研究清单，拒绝提交。"
                )
        elif theme_id is not None and theme_id in theme_key_by_id:
            matched_key = theme_key_by_id[theme_id]
        elif theme_name and theme_name.strip() in theme_key_by_name:
            matched_key = theme_key_by_name[theme_name.strip()]
        if matched_key is None:
            if len(admitted_themes) >= budget.themes_max:
                raise ValueError(
                    f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日主题深研已达硬上限（{budget.themes_max} 条），"
                    "拒绝未准入主题提交。"
                )
            if (
                is_historical_review
                and historical_count >= budget.historical_review_max
            ):
                raise ValueError(
                    f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日历史重点复核已达硬上限（{budget.historical_review_max} 个），"
                    "拒绝未准入历史主题提交。"
                )
            raise ValueError(
                "RESEARCH_TARGET_NOT_ADMITTED: 该主题未列入当日已准入研究清单，拒绝提交。"
            )
        # 严格核对 theme_key 与 theme_id 指向同一已准入主题，禁止借壳绕过准入限制
        if theme_id is not None:
            bound_tid = admitted_themes[matched_key].get("theme_id")
            if bound_tid is not None and int(bound_tid) != int(theme_id):
                raise ValueError(
                    "RESEARCH_TARGET_NOT_ADMITTED: 提交的主题ID与已准入主题键绑定不一致，拒绝绕过准入限制。"
                )
            other_key = theme_key_by_id.get(int(theme_id))
            if other_key is not None and other_key != matched_key:
                raise ValueError(
                    "RESEARCH_TARGET_NOT_ADMITTED: 提交的主题ID已绑定至另一当日准入主题，拒绝越界提交。"
                )
        if len(admitted_themes) > budget.themes_max:
            raise ValueError(
                f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日主题数超出硬上限（{budget.themes_max} 条）。"
            )
        return matched_key

    if kind in {"STOCK", "COVERAGE_STOCK"}:
        if stock_key is None or not stock_key[0]:
            raise ValueError("RESEARCH_TARGET_NOT_ADMITTED: 缺少有效证券去重键。")
        norm_rel_theme = str(related_theme_key).strip() if related_theme_key else None
        if (
            norm_rel_theme
            and norm_rel_theme not in theme_members
            and norm_rel_theme.startswith("THEME:")
        ):
            suffix = norm_rel_theme.removeprefix("THEME:")
            if suffix.isdigit() and int(suffix) in theme_key_by_id:
                norm_rel_theme = theme_key_by_id[int(suffix)]
        meta = admitted_stocks.get(stock_key)
        if meta is None:
            if len(admitted_stocks) >= budget.total_deep_research_stocks_max:
                raise ValueError(
                    f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日深研个股已达总额硬上限（{budget.total_deep_research_stocks_max} 只），"
                    "拒绝未准入个股提交。"
                )
            if norm_rel_theme and norm_rel_theme in theme_members:
                if len(theme_members[norm_rel_theme]) >= budget.stocks_per_theme_max:
                    raise ValueError(
                        f"DAILY_RESEARCH_BUDGET_EXCEEDED: 主线 {norm_rel_theme} 代表股已达上限"
                        f"（{budget.stocks_per_theme_max} 只），拒绝新增第 {budget.stocks_per_theme_max + 1} 只代表股。"
                    )
            if (
                not norm_rel_theme
                and not is_historical_review
                and len(independent_stocks) >= budget.independent_catalyst_stocks_max
            ):
                raise ValueError(
                    f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日主线外独立催化股已达上限"
                    f"（{budget.independent_catalyst_stocks_max} 只），拒绝新增。"
                )
            if (
                is_historical_review
                and historical_count >= budget.historical_review_max
            ):
                raise ValueError(
                    f"DAILY_RESEARCH_BUDGET_EXCEEDED: 当日历史重点复核已达上限"
                    f"（{budget.historical_review_max} 个），拒绝新增。"
                )
            raise ValueError(
                "RESEARCH_TARGET_NOT_ADMITTED: 该证券未列入当日已准入深研清单，"
                "不允许在总上限内提交任意未准入新股。"
            )
        # 校验已准入个股若声明关联主题，不得突破该主题代表股上限或越界绑定
        if norm_rel_theme:
            members = theme_members.get(norm_rel_theme)
            if members is None:
                raise ValueError(
                    f"RESEARCH_TARGET_NOT_ADMITTED: 关联主线 {norm_rel_theme} 未列入当日准入清单。"
                )
            if stock_key not in members:
                if len(members) >= budget.stocks_per_theme_max:
                    raise ValueError(
                        f"DAILY_RESEARCH_BUDGET_EXCEEDED: 主线 {norm_rel_theme} 代表股已达上限"
                        f"（{budget.stocks_per_theme_max} 只），拒绝超额关联。"
                    )
                raise ValueError(
                    f"RESEARCH_TARGET_NOT_ADMITTED: 该证券未作为主线 {norm_rel_theme} 的当日准入代表股。"
                )
        return None

    raise ValueError(f"未知的预算校验对象类型：{kind}")
