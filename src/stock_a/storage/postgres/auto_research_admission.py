"""Auto AI 研究单研究自然日（北京时间）唯一有限准入与轻量全市场聚合子模块。

职责边界：
1. 仅负责全市场轻量候选聚合（复用已有 PG 事实，不逐股 SQL、不即时重算全市场指标）、
   当日唯一准入持久化（先于深研发生，失败/未提交仍占原名额）、
   当日准入读回、市场复盘结果保存及全量确证/选中/待查/未入选的真实统计；
2. 服务端北京时间自然日为唯一预算时钟，不受用户查询历史日期、through 或游标影响；
3. 普通 GET 路径只调用只读函数，绝不暗写；唯一写入入口为 admit_daily_research
   与 submit_research_facts 内的市场复盘/主题 ID 绑定。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
import re
from typing import Any

from stock_a.research.auto_research_budget import (
    AutoResearchBudget,
    load_auto_research_budget,
    resolve_effective_daily_budget,
    select_daily_research_admission,
    stock_dedup_key,
)
from stock_a.sources.baostock.identity import normalize_baostock_symbol

from .source_raw import _transaction

_CHINA_TIME = timezone(timedelta(hours=8))
_SLUG_RE = re.compile(r"[^0-9A-Za-z\u4e00-\u9fff]+")


def _records(cursor: Any) -> list[dict[str, Any]]:
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _listing_key(listing_start: Any) -> str:
    if isinstance(listing_start, date):
        return listing_start.isoformat()
    return str(listing_start or "").strip()


def _candidate_slug(name: str) -> str:
    cleaned = _SLUG_RE.sub("_", name.strip()).strip("_")
    return cleaned[:48] if cleaned else "UNNAMED"


def admission_tables_ready(cursor: Any) -> bool:
    """检查 0129 日级准入表是否已部署，未部署时只读路径优雅降级为 NOT_STARTED。"""
    cursor.execute("SELECT to_regclass('stock.auto_research_admission_day')")
    row = cursor.fetchone()
    return bool(row and row[0] is not None)


def read_daily_admission_state(
    cursor: Any,
    *,
    research_date: date,
) -> dict[str, Any]:
    """只读加载服务端北京时间单研究自然日的唯一准入状态。"""
    empty: dict[str, Any] = {
        "schema_ready": False,
        "admitted": False,
        "research_date": research_date,
        "market_session": None,
        "analysis_cutoff": None,
        "admitted_at": None,
        "market_overview_admitted": False,
        "market_overview_status": "NOT_SELECTED",
        "market_overview_summary": None,
        "market_overview_submitted_at": None,
        "confirmed_t0_total_at_admission": 0,
        "effective_budget": None,
        "budget_limits": None,
        "themes": [],
        "themes_by_key": {},
        "theme_key_by_id": {},
        "theme_key_by_name": {},
        "theme_ids": set(),
        "stocks": [],
        "stocks_by_key": {},
        "stock_key_set": set(),
        "independent_stock_keys": [],
        "historical_review_keys": [],
        "theme_stock_members": {},
        "stock_linked_themes": {},
        "primary_limit_event_ids": set(),
    }
    if not admission_tables_ready(cursor):
        return empty
    empty["schema_ready"] = True

    cursor.execute(
        """
        SELECT research_date, market_session, analysis_cutoff, admitted_at,
               budget_market_overview_max, budget_themes_max,
               budget_stocks_per_theme_max, budget_independent_stocks_max,
               budget_total_stocks_max, budget_historical_review_max,
               market_overview_admitted, market_overview_status,
               market_overview_summary, market_overview_submitted_at,
               confirmed_t0_total
        FROM stock.auto_research_admission_day
        WHERE research_date = %s
        """,
        (research_date,),
    )
    day_row = cursor.fetchone()
    if day_row is None:
        return empty

    (
        res_date,
        market_session,
        analysis_cutoff,
        admitted_at,
        b_mo_max,
        b_themes_max,
        b_per_theme_max,
        b_ind_max,
        b_total_max,
        b_hist_max,
        mo_admitted,
        mo_status,
        mo_summary,
        mo_submitted_at,
        confirmed_t0_at_admit,
    ) = day_row
    persisted_budget = AutoResearchBudget(
        market_overview_max=int(b_mo_max),
        themes_max=int(b_themes_max),
        stocks_per_theme_max=int(b_per_theme_max),
        independent_catalyst_stocks_max=int(b_ind_max),
        total_deep_research_stocks_max=int(b_total_max),
        historical_review_max=int(b_hist_max),
    )

    cursor.execute(
        """
        SELECT theme_key, theme_id, theme_name, candidate_kind,
               board_kind, board_native_id, is_historical_review, admitted_at
        FROM stock.auto_research_admission_theme
        WHERE research_date = %s
        ORDER BY admitted_at, theme_key
        """,
        (research_date,),
    )
    themes = _records(cursor)

    cursor.execute(
        """
        SELECT source_symbol, listing_start, listing_start_key, admission_role,
               is_historical_review, primary_limit_event_id, admitted_at
        FROM stock.auto_research_admission_stock
        WHERE research_date = %s
        ORDER BY admitted_at, source_symbol, listing_start_key
        """,
        (research_date,),
    )
    stocks = _records(cursor)

    cursor.execute(
        """
        SELECT theme_key, source_symbol, listing_start_key
        FROM stock.auto_research_admission_theme_stock
        WHERE research_date = %s
        ORDER BY admitted_at, theme_key, source_symbol, listing_start_key
        """,
        (research_date,),
    )
    links = cursor.fetchall()

    themes_by_key: dict[str, dict[str, Any]] = {}
    theme_key_by_id: dict[int, str] = {}
    theme_key_by_name: dict[str, str] = {}
    theme_ids: set[int] = set()
    hist_keys: list[str] = []
    for item in themes:
        tkey = str(item["theme_key"])
        normalized = {
            "theme_key": tkey,
            "theme_id": item["theme_id"],
            "name": item["theme_name"],
            "candidate_kind": item["candidate_kind"],
            "board_kind": item["board_kind"],
            "board_native_id": item["board_native_id"],
            "is_historical_review": bool(item["is_historical_review"]),
            "admitted_at": item["admitted_at"],
        }
        themes_by_key[tkey] = normalized
        if item["theme_id"] is not None:
            tid = int(item["theme_id"])
            theme_ids.add(tid)
            theme_key_by_id[tid] = tkey
        if item["theme_name"]:
            theme_key_by_name[str(item["theme_name"]).strip()] = tkey
        if item["is_historical_review"]:
            hist_keys.append(f"THEME:{tkey}")

    stocks_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    stock_key_set: set[tuple[str, str]] = set()
    ind_keys: list[tuple[str, str]] = []
    primary_event_ids: set[int] = set()
    normalized_stocks: list[dict[str, Any]] = []
    for item in stocks:
        sk = stock_dedup_key(item["source_symbol"], item["listing_start_key"])
        norm = {
            "source_symbol": sk[0],
            "listing_start": item["listing_start"].isoformat()
            if isinstance(item["listing_start"], date)
            else (sk[1] or None),
            "admission_role": item["admission_role"],
            "is_historical_review": bool(item["is_historical_review"]),
            "primary_limit_event_id": item["primary_limit_event_id"],
            "admitted_at": item["admitted_at"],
        }
        normalized_stocks.append(norm)
        stocks_by_key[sk] = norm
        stock_key_set.add(sk)
        if item["admission_role"] == "INDEPENDENT":
            ind_keys.append(sk)
        if item["is_historical_review"]:
            hist_keys.append(f"STOCK:{sk[0]}:{sk[1]}")
        if item["primary_limit_event_id"] is not None:
            primary_event_ids.add(int(item["primary_limit_event_id"]))

    theme_stock_members: dict[str, list[tuple[str, str]]] = {
        tkey: [] for tkey in themes_by_key
    }
    stock_linked_themes: dict[tuple[str, str], list[str]] = {}
    for tkey, sym, ls_key in links:
        sk = stock_dedup_key(sym, ls_key)
        theme_stock_members.setdefault(str(tkey), []).append(sk)
        stock_linked_themes.setdefault(sk, []).append(str(tkey))

    return {
        "schema_ready": True,
        "admitted": True,
        "research_date": res_date,
        "market_session": market_session,
        "analysis_cutoff": analysis_cutoff,
        "admitted_at": admitted_at,
        "market_overview_admitted": bool(mo_admitted),
        "market_overview_status": str(mo_status or "NOT_SELECTED"),
        "market_overview_summary": mo_summary,
        "market_overview_submitted_at": mo_submitted_at,
        "confirmed_t0_total_at_admission": int(confirmed_t0_at_admit or 0),
        "effective_budget": persisted_budget,
        "budget_limits": persisted_budget.to_dict(),
        "themes": list(themes_by_key.values()),
        "themes_by_key": themes_by_key,
        "theme_key_by_id": theme_key_by_id,
        "theme_key_by_name": theme_key_by_name,
        "theme_ids": theme_ids,
        "stocks": normalized_stocks,
        "stocks_by_key": stocks_by_key,
        "stock_key_set": stock_key_set,
        "independent_stock_keys": ind_keys,
        "historical_review_keys": hist_keys,
        "theme_stock_members": theme_stock_members,
        "stock_linked_themes": stock_linked_themes,
        "primary_limit_event_ids": primary_event_ids,
    }


def _collect_full_limit_up_samples(
    cursor: Any,
    *,
    market_session: date | None,
    cutoff: date,
    clock: datetime,
) -> list[dict[str, Any]]:
    """批量读取当日市场锚全量确证涨停样本（不分页截断），附真实连板/变化/处置状态。"""
    if market_session is None:
        return []
    from .catalysts import _T0_DISPOSITION_VALID

    cursor.execute(
        f"""
        SELECT e.limit_event_id, e.source_symbol, e.listing_start, e.t0_session,
               e.board_at_t0, e.raw_limit_price, e.t0_evidence_quality,
               e.t0_streak_exact, e.t0_streak_lower_bound,
               COALESCE(e.t0_streak_exact, e.t0_streak_lower_bound, 1) AS streak_count,
               COALESCE(s.change_kinds, ARRAY[]::text[]) AS change_kinds,
               latest_a.review_status AS latest_review_status,
               COALESCE(latest_a.is_valid, FALSE) AS latest_review_valid,
               EXISTS (
                   SELECT 1 FROM stock.catalyst_stock_relation r
                   JOIN stock.catalyst_evidence ce
                     ON ce.catalyst_event_id = r.catalyst_event_id
                    AND ce.evidence_id = r.evidence_id
                    AND ce.stance = 'SUPPORT'
                    AND ce.access_status = 'ACCESSED'
                    AND ce.retrieved_at IS NOT NULL AND ce.retrieved_at <= %s
                    AND ce.access_attested_at IS NOT NULL AND ce.access_attested_at <= %s
                    AND ce.accepted_at <= %s
                   JOIN stock.catalyst_event ev
                     ON ev.catalyst_event_id = r.catalyst_event_id
                    AND ev.verification_status = 'VERIFIED'
                    AND ev.verification_at IS NOT NULL AND ev.verification_at <= %s
                    AND ev.accepted_at <= %s
                   WHERE r.source_symbol = e.source_symbol
                     AND e.listing_start IS NOT NULL
                     AND r.listing_start = e.listing_start
                     AND r.confidence = 'VERIFIED'
                     AND r.relation_kind IN ('DIRECT', 'INDIRECT')
                     AND r.updated_at <= %s
                     AND NOT EXISTS (
                         SELECT 1 FROM stock.catalyst_event cev
                         JOIN stock.catalyst_evidence cce
                           ON cce.catalyst_event_id = cev.catalyst_event_id
                         WHERE cev.related_event_id = ev.catalyst_event_id
                           AND cev.relation_type = 'COUNTER'
                           AND cev.verification_status = 'VERIFIED'
                           AND cev.verification_at IS NOT NULL AND cev.verification_at <= %s
                           AND cev.accepted_at <= %s
                           AND cce.access_status = 'ACCESSED'
                           AND cce.stance = 'SUPPORT'
                           AND cce.retrieved_at IS NOT NULL AND cce.retrieved_at <= %s
                           AND cce.access_attested_at IS NOT NULL AND cce.access_attested_at <= %s
                     )
               ) AS has_industry_relation
        FROM stock.limit_research_event e
        JOIN stock.limit_research_coverage_day c
          ON c.trade_date = e.t0_session AND NOT c.needs_refresh
        LEFT JOIN stock.limit_stock_day s
          ON s.trade_date = e.t0_session AND s.source_symbol = e.source_symbol
         AND s.computed_at <= %s
         AND EXISTS (
             SELECT 1 FROM stock.limit_tracking_day td
             WHERE td.trade_date = s.trade_date AND NOT td.needs_refresh
         )
        LEFT JOIN LATERAL (
            SELECT a.review_status,
                   ({_T0_DISPOSITION_VALID}) AS is_valid
            FROM stock.limit_catalyst_assessment a
            CROSS JOIN (SELECT %s::timestamptz AS review_before) review_clock
            WHERE a.limit_event_id = e.limit_event_id AND a.accepted_at <= %s
            ORDER BY a.research_date DESC LIMIT 1
        ) latest_a ON TRUE
        WHERE e.currently_confirmed
          AND e.t0_session = %s
          AND e.t0_session <= %s
          AND c.computed_at <= %s
          AND e.evidence_changed_at <= %s
        ORDER BY e.limit_event_id
        """,
        (
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            clock,
            market_session,
            cutoff,
            clock,
            clock,
        ),
    )
    rows = _records(cursor)
    samples: list[dict[str, Any]] = []
    for row in rows:
        raw_status = str(row.get("latest_review_status") or "").upper()
        if row.get("latest_review_valid"):
            review_state = "REVIEWED_OR_REUSED"
        elif raw_status in {"PARTIAL", "FAILED"}:
            review_state = raw_status
        else:
            review_state = "PENDING"
        change_kinds = list(row.get("change_kinds") or ())
        non_trivial_changes = [
            ck
            for ck in change_kinds
            if ck in {"RE_LIMIT", "SECOND_LAUNCH", "PULLBACK_RECOVER", "LIMIT_DOWN"}
        ]
        samples.append(
            {
                "limit_event_id": int(row["limit_event_id"]),
                "source_symbol": row["source_symbol"],
                "listing_start": row["listing_start"],
                "t0_session": row["t0_session"],
                "board_at_t0": row["board_at_t0"],
                "raw_limit_price": row["raw_limit_price"],
                "t0_evidence_quality": row["t0_evidence_quality"],
                "t0_streak_exact": row.get("t0_streak_exact"),
                "t0_streak_lower_bound": row.get("t0_streak_lower_bound"),
                "streak_count": int(row["streak_count"] or 1),
                "has_industry_relation": bool(row.get("has_industry_relation")),
                "has_new_change": bool(non_trivial_changes),
                "has_shared_theme_evidence": False,
                "has_independent_catalyst": False,
                "review_state": review_state,
            }
        )
    return samples


def _collect_board_cluster_candidates(
    cursor: Any,
    *,
    market_session: date | None,
    clock: datetime,
    samples_by_symbol: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """按日期绑定的 TDX 行业/GN 成员批量聚合当日涨停板块集中度，无已登记主题时提供真实候选。"""
    if market_session is None or not samples_by_symbol:
        return []
    symbols = sorted(samples_by_symbol.keys())
    cursor.execute(
        """
        WITH latest_stage AS (
            SELECT status, expected_rows, verified_rows, updated_at,
                   industry_snapshot_id, concept_snapshot_id
            FROM stock.data_job_progress
            WHERE target_session = %s
              AND business_table = 'stock.r03_sector_native_day_facts'
            ORDER BY updated_at DESC, job_id DESC
            LIMIT 1
        ), ledger_native AS (
            SELECT completeness_status, updated_at,
                   industry_snapshot_id, concept_snapshot_id
            FROM stock.module_session_completeness
            WHERE module_code = 'R03_SECTOR_NATIVE'
              AND scope_key = 'DEFAULT'
              AND target_session = %s
            LIMIT 1
        ), completed_native AS (
            SELECT COALESCE(ln.industry_snapshot_id, ls.industry_snapshot_id) AS industry_snapshot_id,
                   COALESCE(ln.concept_snapshot_id, ls.concept_snapshot_id) AS concept_snapshot_id
            FROM (SELECT 1) _one
            LEFT JOIN ledger_native ln ON TRUE
            LEFT JOIN latest_stage ls ON TRUE
            WHERE (ln.completeness_status = 'COMPLETE' AND ln.updated_at <= %s)
               OR (ln.completeness_status IS NULL
                   AND ls.status IN ('COMPLETED', 'ALREADY_COMPLETE', 'NO_CHANGE')
                   AND ls.expected_rows = ls.verified_rows
                   AND ls.updated_at <= %s)
        ), snaps AS (
            SELECT 'INDUSTRY'::text AS board_kind, industry_snapshot_id AS snapshot_id
            FROM completed_native WHERE industry_snapshot_id IS NOT NULL
            UNION ALL
            SELECT 'CONCEPT'::text AS board_kind, concept_snapshot_id AS snapshot_id
            FROM completed_native WHERE concept_snapshot_id IS NOT NULL
        )
        SELECT c.board_kind, c.board_native_id, c.board_name, m.source_symbol
        FROM snaps s
        JOIN stock.tdx_sector_source_snapshots snap
          ON snap.snapshot_id = s.snapshot_id
         AND snap.observed_at <= %s
        JOIN stock.tdx_sector_catalog c
          ON c.snapshot_id = snap.snapshot_id
         AND c.board_kind = s.board_kind
        JOIN stock.tdx_sector_members m
          ON m.catalog_id = c.id
        WHERE m.source_symbol = ANY(%s::text[])
        ORDER BY c.board_kind, c.board_native_id, m.source_symbol
        """,
        (market_session, market_session, clock, clock, clock, symbols),
    )
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    for board_kind, board_native_id, board_name, sym in cursor.fetchall():
        key = (str(board_kind), str(board_native_id))
        sample = samples_by_symbol.get(str(sym))
        if sample is None:
            continue
        bucket = grouped.setdefault(
            key,
            {
                "theme_key": f"BOARD:{board_kind}:{board_native_id}",
                "theme_id": None,
                "name": str(board_name or board_native_id),
                "candidate_kind": "BOARD_CLUSTER",
                "board_kind": str(board_kind),
                "board_native_id": str(board_native_id),
                "stocks": [],
                "has_new_fact": False,
                "has_new_counter": False,
                "time_due": False,
                "condition_pending": False,
                "evidence_stock_count": 0,
            },
        )
        bucket["stocks"].append(sample)
    # 仅保留真正形成涨停聚集（>=2 只）或含连板股（>=2 板）的板块作为候选，不虚造主题
    candidates: list[dict[str, Any]] = []
    for item in grouped.values():
        member_cnt = len(item["stocks"])
        max_streak = max(
            (int(s.get("streak_count") or 1) for s in item["stocks"]), default=1
        )
        if member_cnt >= 2 or max_streak >= 2:
            item["limit_up_count"] = member_cnt
            candidates.append(item)
    return candidates


def _collect_historical_review_candidates(
    cursor: Any,
    *,
    research_date: date,
    clock: datetime,
) -> list[dict[str, Any]]:
    """仅收集之前日期曾准入但未有效解决（PARTIAL/FAILED/未提交）的对象，不回查历史全量未选样本。"""
    if not admission_tables_ready(cursor):
        return []
    from .catalysts import _COMPANY_COVERAGE_VALID, _T0_DISPOSITION_VALID

    candidates: list[dict[str, Any]] = []
    # 1. 历史已准入但未完成（或 PARTIAL/FAILED）的个股（近 7 自然日内有当前研究价值的缺口）
    # 按 (source_symbol, listing_start_key, COALESCE(primary_limit_event_id, 0)) 去重，防止同股多个未处置独立 T0 被吞
    since_date = research_date - timedelta(days=7)
    cursor.execute(
        f"""
        SELECT DISTINCT ON (s.source_symbol, s.listing_start_key, COALESCE(s.primary_limit_event_id, 0))
               s.source_symbol, s.listing_start, s.primary_limit_event_id,
               s.research_date AS prev_research_date,
               latest_a.review_status AS latest_review_status
        FROM stock.auto_research_admission_stock s
        LEFT JOIN stock.limit_research_event e
          ON e.limit_event_id = s.primary_limit_event_id
         AND e.currently_confirmed
         AND EXISTS (
             SELECT 1 FROM stock.limit_research_coverage_day cov
             WHERE cov.trade_date = e.t0_session AND NOT cov.needs_refresh
         )
        LEFT JOIN LATERAL (
            SELECT a.review_status, ({_T0_DISPOSITION_VALID}) AS is_valid
            FROM stock.limit_catalyst_assessment a
            CROSS JOIN (SELECT %s::timestamptz AS review_before) review_clock
            WHERE e.limit_event_id IS NOT NULL
              AND a.limit_event_id = e.limit_event_id
              AND a.accepted_at <= %s
            ORDER BY a.research_date DESC LIMIT 1
        ) latest_a ON TRUE
        LEFT JOIN LATERAL (
            SELECT r.review_status,
                   (
                       r.review_status IN ('REVIEWED', 'NO_FINDING')
                       AND EXISTS (
                           SELECT 1 FROM stock.catalyst_source_coverage cov
                           WHERE {_COMPANY_COVERAGE_VALID}
                       )
                   ) AS cov_valid
            FROM stock.catalyst_stock_day r
            WHERE r.source_symbol = s.source_symbol
              AND s.listing_start IS NOT NULL
              AND r.listing_start = s.listing_start
              AND r.research_date >= s.research_date
              AND r.accepted_at <= %s
            ORDER BY r.research_date DESC, r.accepted_at DESC LIMIT 1
        ) latest_d ON TRUE
        WHERE s.research_date >= %s AND s.research_date < %s
          AND (
              (e.limit_event_id IS NOT NULL AND NOT COALESCE(latest_a.is_valid, FALSE))
              OR (
                  s.primary_limit_event_id IS NULL
                  AND NOT COALESCE(latest_d.cov_valid, FALSE)
              )
          )
        ORDER BY s.source_symbol, s.listing_start_key, COALESCE(s.primary_limit_event_id, 0), s.research_date DESC
        LIMIT 30
        """,
        (clock, clock, clock, since_date, research_date),
    )
    for sym, listing_start, ev_id, _prev_day, prev_status in cursor.fetchall():
        candidates.append(
            {
                "kind": "STOCK",
                "source_symbol": sym,
                "listing_start": listing_start,
                "limit_event_id": ev_id,
                "review_state": str(prev_status or "PARTIAL").upper(),
            }
        )

    # 2. 近 7 自然日曾准入但当日未提交有效完成记录的历史已绑定主题（不扫全历史未选主题）
    cursor.execute(
        """
        SELECT DISTINCT ON (t.theme_id)
               t.theme_id, t.theme_key, t.theme_name, t.board_kind, t.board_native_id,
               t.research_date AS prev_research_date,
               latest_td.coverage_status
        FROM stock.auto_research_admission_theme t
        LEFT JOIN LATERAL (
            SELECT d.coverage_status, d.state
            FROM stock.catalyst_theme_day d
            WHERE d.theme_id = t.theme_id
              AND d.research_date >= t.research_date
              AND d.accepted_at <= %s
            ORDER BY d.research_date DESC, d.accepted_at DESC
            LIMIT 1
        ) latest_td ON TRUE
        WHERE t.research_date >= %s AND t.research_date < %s
          AND t.theme_id IS NOT NULL
          AND COALESCE(latest_td.coverage_status, 'PARTIAL') <> 'COMPLETE'
          AND COALESCE(latest_td.state, '') NOT IN ('INACTIVE', 'REFUTED')
        ORDER BY t.theme_id, t.research_date DESC
        LIMIT 15
        """,
        (clock, since_date, research_date),
    )
    for tid, tkey, tname, bkind, bid, _prev_day, cov_status in cursor.fetchall():
        candidates.append(
            {
                "kind": "THEME",
                "theme_id": int(tid),
                "theme_key": f"THEME:{int(tid)}",
                "name": str(tname or tkey),
                "board_kind": bkind,
                "board_native_id": bid,
                "review_state": str(cov_status or "PARTIAL").upper(),
            }
        )
    return candidates


def collect_market_admission_candidates(
    cursor: Any,
    *,
    research_date: date,
    cutoff: date,
    clock: datetime,
    market_session: date | None,
    submitted_theme_candidates: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """批量收集全市场轻量候选（涨停全样本、活跃主题、板块聚集、财务/市场独立催化、历史未决复核）。"""
    from .catalysts import (
        _auto_financial_candidates,
        _auto_market_changes,
        _auto_theme_candidates,
    )

    samples = _collect_full_limit_up_samples(
        cursor, market_session=market_session, cutoff=cutoff, clock=clock
    )
    samples_by_symbol: dict[str, dict[str, Any]] = {
        str(item["source_symbol"]): item for item in samples
    }
    samples_by_identity: dict[tuple[str, str], dict[str, Any]] = {
        stock_dedup_key(item.get("source_symbol"), item.get("listing_start")): item
        for item in samples
    }

    # 财务变化与显著市场变化（批量，有界；按真实 (source_symbol, listing_start) 身份合并，不让纯财务先占 seen 或跨上市段污染）
    finance_rows = _auto_financial_candidates(
        cursor, research_date=research_date, through=clock, after=None, limit=60
    )
    change_rows = _auto_market_changes(
        cursor,
        change_session=min(research_date, cutoff),
        clock=clock,
        now=clock,
        after_change_session=None,
        after_change_symbol=None,
        limit=60,
    )

    change_by_identity: dict[tuple[str, str], Mapping[str, Any]] = {}
    for row in change_rows:
        sym = str(row.get("source_symbol") or "")
        ls_val = row.get("listing_start")
        sk = stock_dedup_key(sym, ls_val)
        if not sk[0]:
            continue
        if sk in samples_by_identity:
            samples_by_identity[sk]["has_new_change"] = True
        elif not sk[1] and sym in samples_by_symbol:
            sample_m = samples_by_symbol[sym]
            sample_m["has_new_change"] = True
            sk = stock_dedup_key(sym, sample_m.get("listing_start"))
        change_by_identity.setdefault(sk, row)

    finance_by_identity: dict[tuple[str, str], Mapping[str, Any]] = {}
    for row in finance_rows:
        sym = str(row.get("source_symbol") or "")
        ls_val = row.get("listing_start")
        sk = stock_dedup_key(sym, ls_val)
        if not sk[0]:
            continue
        if sk in samples_by_identity:
            samples_by_identity[sk]["has_independent_catalyst"] = True
        finance_by_identity.setdefault(sk, row)

    independent_candidates: list[dict[str, Any]] = []
    # 先处理全部市场变化身份（含市场变化+财务重叠），再处理纯财务身份
    seen_ind: set[tuple[str, str]] = set()
    for sk, row in change_by_identity.items():
        if sk in seen_ind:
            continue
        seen_ind.add(sk)
        sym = str(row.get("source_symbol") or "")
        sample = samples_by_identity.get(sk)
        has_fin = sk in finance_by_identity
        ls_val = row.get("listing_start") or (
            sample["listing_start"] if sample else None
        )
        independent_candidates.append(
            {
                "source_symbol": sym,
                "listing_start": ls_val,
                "limit_event_id": row.get("latest_t0_event_id")
                or (sample["limit_event_id"] if sample else None),
                "streak_count": sample["streak_count"] if sample else 0,
                "has_independent_catalyst": has_fin,
                "has_new_change": True,
                "is_pure_finance": False,
                "candidate_source": (
                    "MARKET_WITH_FINANCE" if has_fin else "MARKET_CHANGE"
                ),
            }
        )
    for sk, row in finance_by_identity.items():
        if sk in seen_ind:
            continue
        seen_ind.add(sk)
        sym = str(row.get("source_symbol") or "")
        sample = samples_by_identity.get(sk)
        has_market_signal = sample is not None
        independent_candidates.append(
            {
                "source_symbol": sym,
                "listing_start": row.get("listing_start"),
                "limit_event_id": sample["limit_event_id"] if sample else None,
                "streak_count": sample["streak_count"] if sample else 0,
                "has_independent_catalyst": True,
                "has_new_change": True,
                "is_pure_finance": not has_market_signal,
                "candidate_source": (
                    "MARKET_WITH_FINANCE" if has_market_signal else "PURE_FINANCE"
                ),
            }
        )

    # 已有主题候选（按真实触发优先级有界排序，确保高 ID 反证/到期/新事实不被前 120 条无触发候选挤掉）
    raw_themes = _auto_theme_candidates(
        cursor,
        clock=clock,
        market_session=market_session,
        upper_theme_id=None,
        after_theme_id=None,
        limit=120,
        pending_only=False,
        prioritize_triggers=True,
    )
    theme_ids = [int(t["theme_id"]) for t in raw_themes]
    theme_verified_identities: dict[int, set[tuple[str, str]]] = {}
    theme_candidate_identities: dict[int, set[tuple[str, str]]] = {}
    theme_linked_boards: dict[int, set[tuple[str, str]]] = {}
    if theme_ids:
        from .limit_commonality_theme import classify_relation_evidence_tier

        cursor.execute(
            """
            SELECT te.theme_id, te.role, sr.source_symbol, sr.listing_start,
                   sr.relation_kind, sr.confidence,
                   ev.verification_status, ev.verification_at,
                   ce.stance, ce.access_status, ce.retrieved_at, ce.access_attested_at,
                   EXISTS (
                       SELECT 1 FROM stock.catalyst_event cev
                       JOIN stock.catalyst_evidence cce
                         ON cce.catalyst_event_id = cev.catalyst_event_id
                       WHERE cev.related_event_id = ev.catalyst_event_id
                         AND cev.relation_type = 'COUNTER'
                         AND cev.verification_status = 'VERIFIED'
                         AND cev.verification_at IS NOT NULL AND cev.verification_at <= %s
                         AND cev.accepted_at <= %s
                         AND cce.access_status = 'ACCESSED'
                         AND cce.stance = 'SUPPORT'
                         AND cce.retrieved_at IS NOT NULL AND cce.retrieved_at <= %s
                         AND cce.access_attested_at IS NOT NULL AND cce.access_attested_at <= %s
                   ) AS has_verified_counter
            FROM stock.catalyst_theme_event te
            JOIN stock.catalyst_event ev
              ON ev.catalyst_event_id = te.catalyst_event_id
             AND ev.accepted_at <= %s
            JOIN stock.catalyst_stock_relation sr
              ON sr.catalyst_event_id = te.catalyst_event_id
             AND sr.updated_at <= %s
            JOIN stock.catalyst_evidence ce
              ON ce.catalyst_event_id = sr.catalyst_event_id
             AND ce.evidence_id = sr.evidence_id
             AND ce.accepted_at <= %s
            WHERE te.theme_id = ANY(%s::bigint[])
              AND te.linked_at <= %s
            """,
            (
                clock,
                clock,
                clock,
                clock,
                clock,
                clock,
                clock,
                theme_ids,
                clock,
            ),
        )
        disputed_theme_sk: set[tuple[int, tuple[str, str]]] = set()
        for (
            tid,
            te_role,
            sym,
            ls,
            rel_kind,
            confidence,
            ev_verdict,
            ev_ver_at,
            ce_stance,
            ce_access,
            ce_ret,
            ce_att,
            has_counter,
        ) in cursor.fetchall():
            tid_int = int(tid)
            sk = stock_dedup_key(sym, ls)
            if not sk[0] or not sk[1]:
                continue
            tier, _reasons = classify_relation_evidence_tier(
                confidence=confidence,
                relation_kind=rel_kind,
                evidence_stance=ce_stance,
                access_status=ce_access,
                retrieved_at=ce_ret,
                access_attested_at=ce_att,
                event_verification_status=ev_verdict,
                event_verification_at=ev_ver_at,
                theme_event_role=te_role,
                has_verified_counter_event=bool(has_counter),
                clock=clock,
            )
            if tier == "DISPUTED_OR_COUNTER":
                disputed_theme_sk.add((tid_int, sk))
            elif tier == "VERIFIED":
                theme_verified_identities.setdefault(tid_int, set()).add(sk)
            else:
                theme_candidate_identities.setdefault(tid_int, set()).add(sk)
        for tid_int, sk in disputed_theme_sk:
            if tid_int in theme_verified_identities:
                theme_verified_identities[tid_int].discard(sk)
        cursor.execute(
            """
            SELECT theme_id, board_kind, board_native_id
            FROM stock.catalyst_board_relation
            WHERE theme_id = ANY(%s::bigint[]) AND linked_at <= %s
            """,
            (theme_ids, clock),
        )
        for tid, bkind, bid in cursor.fetchall():
            theme_linked_boards.setdefault(int(tid), set()).add((str(bkind), str(bid)))

    from stock_a.research.entry_context.sessions import (
        ResearchEntryError,
        _load_calendar,
    )

    from .limit_commonality import read_commonality_summary_for_auto

    official_sessions: Sequence[date] | None = None
    if market_session is not None:
        try:
            _, _, _, official_sessions = _load_calendar(market_session)
        except ResearchEntryError:
            official_sessions = None

    commonality_summary = read_commonality_summary_for_auto(
        cursor,
        market_session=market_session,
        clock=clock,
        samples_by_symbol=samples_by_symbol,
        sessions=official_sessions,
    )
    if commonality_summary.get("status") == "AVAILABLE":
        board_clusters = [
            g
            for g in commonality_summary.get("groups_all") or ()
            if int(g.get("limit_up_count") or 0) >= 2
            or int(g.get("max_streak") or 0) >= 2
        ]
    else:
        board_clusters = _collect_board_cluster_candidates(
            cursor,
            market_session=market_session,
            clock=clock,
            samples_by_symbol=samples_by_symbol,
        )
    board_cluster_by_key = {
        (item["board_kind"], item["board_native_id"]): item for item in board_clusters
    }
    covered_boards: set[tuple[str, str]] = set()

    theme_candidates: list[dict[str, Any]] = []
    theme_candidate_by_key: dict[str, dict[str, Any]] = {}
    for t in raw_themes:
        tid = int(t["theme_id"])
        member_samples: list[dict[str, Any]] = []
        seen_identities: set[tuple[str, str]] = set()
        # 优先复用严格核证的已证产业关系（按 (source_symbol, listing_start) 隔离不同上市主体）
        ev_identities = theme_verified_identities.get(tid, set())
        cand_identities = theme_candidate_identities.get(tid, set()) - ev_identities
        for sk in sorted(ev_identities):
            sample = samples_by_identity.get(sk)
            if sample is not None and sk not in seen_identities:
                sample["has_shared_theme_evidence"] = True
                member_samples.append(sample)
                seen_identities.add(sk)
        # 事件已核但关系待核的当日涨停可作为研究线索参与样本，但不打已证标签、不计入 evidence_stock_count
        for sk in sorted(cand_identities):
            sample = samples_by_identity.get(sk)
            if sample is not None and sk not in seen_identities:
                member_samples.append(sample)
                seen_identities.add(sk)
        # 再关联该主题绑定的 TDX 板块内当日涨停成员；不因旧板块挂靠屏蔽独立新增聚集异常
        linked_bkeys = theme_linked_boards.get(tid, set())
        best_board_excess: float | None = None
        best_board_denom_complete = False
        best_board_new_cluster = False
        for bkey in linked_bkeys:
            bc = board_cluster_by_key.get(bkey)
            if bc:
                bc_stocks = list(bc.get("stocks") or ())
                bc_sks = {
                    stock_dedup_key(s.get("source_symbol"), s.get("listing_start"))
                    for s in bc_stocks
                }
                has_verified_overlap = bool(ev_identities & bc_sks)
                if bc.get("new_cluster_signal"):
                    best_board_new_cluster = True
                if bc.get("denominator_complete"):
                    best_board_denom_complete = True
                if bc.get("excess") is not None:
                    ex_f = float(bc["excess"])
                    if best_board_excess is None or ex_f > best_board_excess:
                        best_board_excess = ex_f
                for sample in bc_stocks:
                    sk = stock_dedup_key(
                        sample.get("source_symbol"), sample.get("listing_start")
                    )
                    if sk not in seen_identities:
                        member_samples.append(sample)
                        seen_identities.add(sk)
                # 仅当板块无独立新增聚集异常或已有该板块已证公司关系支撑时，才由旧主题覆盖该板块
                if not bc.get("new_cluster_signal") or has_verified_overlap:
                    covered_boards.add(bkey)
        # 严格区分「实质复核触发」与「条件仍待核/常规覆盖缺口」（M06-04）
        has_substantive_trigger = bool(
            t.get("time_due")
            or t.get("new_fact")
            or t.get("new_counter")
            or str(t.get("next_check_status") or "").upper()
            == "OCCURRED_PENDING_REVIEW"
        )
        # 仅当存在实质触发或当日涨停聚集时纳入候选，不把长期未满足条件或每日自动过期的覆盖缺口天天重复塞进复核
        if not has_substantive_trigger and not member_samples:
            continue
        tkey = f"THEME:{tid}"
        cand_obj = {
            "theme_key": tkey,
            "theme_id": tid,
            "name": t["name"],
            "candidate_kind": "EXISTING_THEME",
            "stocks": member_samples,
            "limit_up_count": len(member_samples),
            "evidence_stock_count": len(ev_identities),
            "candidate_clue_stock_count": len(cand_identities),
            "has_new_counter": bool(t.get("new_counter")),
            "has_new_fact": bool(t.get("new_fact")),
            "time_due": bool(t.get("time_due")),
            "condition_pending": bool(t.get("condition_pending")),
            "has_coverage_gap": bool(t.get("has_coverage_gap")),
            "new_cluster_signal": best_board_new_cluster,
            "denominator_complete": best_board_denom_complete,
            "excess": best_board_excess,
            "is_historical_review": bool(
                t.get("research_date")
                and t["research_date"] < research_date
                and has_substantive_trigger
            ),
        }
        theme_candidates.append(cand_obj)
        theme_candidate_by_key[tkey] = cand_obj

    # 未被已有主题覆盖的真实板块涨停聚集作为新主线候选（无已登记 AI 主题时也能形成候选）
    for bkey, bc in board_cluster_by_key.items():
        if bkey not in covered_boards:
            bc_copy = dict(bc)
            theme_candidates.append(bc_copy)
            theme_candidate_by_key[str(bc_copy["theme_key"])] = bc_copy

    # 市场概览阶段可选提交的轻量新主线候选（同键去重、绝不消除程序 excess、假设绝不冒充已证新事实）
    for raw_c in submitted_theme_candidates or ():
        if not isinstance(raw_c, Mapping):
            continue
        name = str(raw_c.get("name") or "").strip()
        if not name or len(name) > 160:
            continue
        raw_bkind = raw_c.get("board_kind")
        raw_bid = raw_c.get("board_native_id")
        has_board_fields = raw_bkind is not None or (
            isinstance(raw_bid, str) and bool(raw_bid.strip())
        )
        if has_board_fields:
            if (
                raw_bkind not in {"INDUSTRY", "CONCEPT"}
                or not isinstance(raw_bid, str)
                or not raw_bid.strip()
            ):
                # 传入非法/不完整板块键直接拒绝，绝不静默降级为 MARKET_CANDIDATE 语义假设
                continue
            bid_clean = raw_bid.strip()
            bc = board_cluster_by_key.get((raw_bkind, bid_clean))
            # 严禁 AI 伪造不存在的板块或把非板块成员塞进 BOARD_CLUSTER：须与程序合法板块真实成员核验
            if bc is None:
                continue
            tkey = f"BOARD:{raw_bkind}:{bid_clean}"
            existing_cand = theme_candidate_by_key.get(tkey)
            if existing_cand is not None:
                # 已存在真实程序 BOARD_CLUSTER：不新建重复候选、不覆写 excess/密度/new_cluster_signal，仅附加轻量待查问题
                if raw_c.get("questions"):
                    existing_cand.setdefault("ai_research_questions", []).extend(
                        [
                            str(q).strip()
                            for q in raw_c.get("questions") or ()
                            if str(q).strip()
                        ][:5]
                    )
                continue
            if (raw_bkind, bid_clean) in covered_boards:
                continue
            bc_copy = dict(bc)
            if raw_c.get("questions"):
                bc_copy["ai_research_questions"] = [
                    str(q).strip()
                    for q in raw_c.get("questions") or ()
                    if str(q).strip()
                ][:5]
            theme_candidates.append(bc_copy)
            theme_candidate_by_key[tkey] = bc_copy
            continue

        # 跨行业语义假设（MARKET_CANDIDATE）：严格同键去重、至少 2 只去重真实当日确证样本、绝不标 has_new_fact=True
        tkey = f"CANDIDATE:{_candidate_slug(name)}"
        if tkey in theme_candidate_by_key:
            continue
        cand_stocks: list[dict[str, Any]] = []
        seen_cand_identities: set[tuple[str, str]] = set()
        for raw_sym in raw_c.get("candidate_symbols") or ():
            norm_sym = normalize_baostock_symbol(raw_sym)
            if not norm_sym or norm_sym not in samples_by_symbol:
                continue
            sample_obj = samples_by_symbol[norm_sym]
            sk = stock_dedup_key(
                sample_obj.get("source_symbol"), sample_obj.get("listing_start")
            )
            if sk not in seen_cand_identities:
                seen_cand_identities.add(sk)
                cand_stocks.append(sample_obj)
        if len(cand_stocks) < 2:
            continue
        cand_obj = {
            "theme_key": tkey,
            "theme_id": None,
            "name": name,
            "candidate_kind": "MARKET_CANDIDATE",
            "board_kind": None,
            "board_native_id": None,
            "stocks": cand_stocks,
            "limit_up_count": len(cand_stocks),
            "evidence_stock_count": 0,
            "is_ai_hypothesis": True,
            "has_new_fact": False,
            "has_new_counter": False,
            "time_due": False,
            "condition_pending": False,
            "is_historical_review": False,
        }
        theme_candidates.append(cand_obj)
        theme_candidate_by_key[tkey] = cand_obj

    historical_candidates = _collect_historical_review_candidates(
        cursor, research_date=research_date, clock=clock
    )
    return {
        "limit_up_samples": samples,
        "theme_candidates": theme_candidates,
        "independent_stock_candidates": independent_candidates,
        "historical_review_candidates": historical_candidates,
        "commonality_summary": {
            k: v for k, v in commonality_summary.items() if k != "groups_all"
        },
        "board_clusters_summary": [
            {
                "board_kind": bc["board_kind"],
                "board_native_id": bc["board_native_id"],
                "board_name": bc["name"],
                "limit_up_count": bc["limit_up_count"],
                "excess": bc.get("excess"),
                "density": bc.get("density"),
                "new_cluster_signal": bool(bc.get("new_cluster_signal")),
            }
            for bc in sorted(
                board_clusters,
                key=lambda x: (
                    -(1 if x.get("new_cluster_signal") else 0),
                    -(
                        float(x["excess"])
                        if x.get("excess") is not None
                        else float("-inf")
                    ),
                    -int(x.get("limit_up_count") or 0),
                    x["theme_key"],
                ),
            )[:12]
        ],
    }


def admit_daily_research(
    config: Mapping[str, Any],
    *,
    cutoff: date,
    submitted_theme_candidates: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """执行服务端北京时间当日唯一研究准入（先于深研落库，幂等不删已准入对象）。"""
    from .catalysts import _market_anchor

    budget = load_auto_research_budget(config)
    now = datetime.now(timezone.utc)
    research_day = now.astimezone(_CHINA_TIME).date()

    with _transaction(config, write=True) as (_, cursor, _):
        if not admission_tables_ready(cursor):
            raise RuntimeError(
                "EXTENSION_SCHEMA_NOT_APPLIED: 迁移 0129（auto_research_admission_day）尚未部署。"
            )
        detected_market_session = _market_anchor(cursor, cutoff=cutoff, clock=now)
        existing = read_daily_admission_state(cursor, research_date=research_day)
        existing_anchor = (
            existing.get("market_session") if existing.get("admitted") else None
        )
        # 相同自然日行情锚不可倒退，且候选收集锚与保存锚严格统一（防止旧 cutoff 候选污染新锚）
        if existing_anchor is not None and (
            detected_market_session is None or detected_market_session < existing_anchor
        ):
            market_session = existing_anchor
        else:
            market_session = detected_market_session
        effective_budget = resolve_effective_daily_budget(existing, budget)
        collected = collect_market_admission_candidates(
            cursor,
            research_date=research_day,
            cutoff=max(cutoff, market_session)
            if market_session is not None
            else cutoff,
            clock=now,
            market_session=market_session,
            submitted_theme_candidates=submitted_theme_candidates,
        )
        selection = select_daily_research_admission(
            research_date=research_day,
            budget=effective_budget,
            limit_up_samples=collected["limit_up_samples"],
            theme_candidates=collected["theme_candidates"],
            independent_stock_candidates=collected["independent_stock_candidates"],
            historical_review_candidates=collected["historical_review_candidates"],
            already_admitted_today=existing if existing["admitted"] else None,
            has_started=True,
        )

        mo_admitted = bool(selection["budget_used"]["market_overview"] >= 1)
        mo_init_status = "SELECTED_PENDING" if mo_admitted else "NOT_SELECTED"
        cursor.execute(
            """
            INSERT INTO stock.auto_research_admission_day (
                research_date, market_session, analysis_cutoff, admitted_at,
                budget_market_overview_max, budget_themes_max,
                budget_stocks_per_theme_max, budget_independent_stocks_max,
                budget_total_stocks_max, budget_historical_review_max,
                market_overview_admitted, market_overview_status, confirmed_t0_total
            )
            VALUES (%s, %s, %s, CURRENT_TIMESTAMP, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (research_date) DO UPDATE SET
                market_session = CASE
                    WHEN EXCLUDED.market_session IS NOT NULL
                         AND (
                             stock.auto_research_admission_day.market_session IS NULL
                             OR EXCLUDED.market_session > stock.auto_research_admission_day.market_session
                         )
                    THEN EXCLUDED.market_session
                    ELSE stock.auto_research_admission_day.market_session
                END,
                confirmed_t0_total = CASE
                    WHEN EXCLUDED.market_session IS NOT NULL
                         AND (
                             stock.auto_research_admission_day.market_session IS NULL
                             OR EXCLUDED.market_session >= stock.auto_research_admission_day.market_session
                         )
                    THEN EXCLUDED.confirmed_t0_total
                    ELSE stock.auto_research_admission_day.confirmed_t0_total
                END,
                market_overview_admitted = stock.auto_research_admission_day.market_overview_admitted
                    OR EXCLUDED.market_overview_admitted,
                market_overview_status = CASE
                    WHEN stock.auto_research_admission_day.market_overview_status = 'NOT_SELECTED'
                         AND EXCLUDED.market_overview_admitted
                    THEN 'SELECTED_PENDING'
                    ELSE stock.auto_research_admission_day.market_overview_status
                END
            """,
            (
                research_day,
                market_session,
                now,
                effective_budget.market_overview_max,
                effective_budget.themes_max,
                effective_budget.stocks_per_theme_max,
                effective_budget.independent_catalyst_stocks_max,
                effective_budget.total_deep_research_stocks_max,
                effective_budget.historical_review_max,
                mo_admitted,
                mo_init_status,
                selection["confirmed_total_count"],
            ),
        )

        for theme in selection["selected_themes"]:
            cursor.execute(
                """
                INSERT INTO stock.auto_research_admission_theme (
                    research_date, theme_key, theme_id, theme_name,
                    candidate_kind, board_kind, board_native_id,
                    is_historical_review, admitted_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (research_date, theme_key) DO UPDATE SET
                    is_historical_review = stock.auto_research_admission_theme.is_historical_review
                        OR EXCLUDED.is_historical_review
                """,
                (
                    research_day,
                    theme["theme_key"],
                    theme.get("theme_id"),
                    theme["name"],
                    theme.get("candidate_kind") or "MARKET_CANDIDATE",
                    theme.get("board_kind"),
                    theme.get("board_native_id"),
                    bool(theme.get("is_historical_review")),
                ),
            )

        for stock in selection["selected_stocks"]:
            ls_raw = stock.get("listing_start")
            ls_date = (
                date.fromisoformat(ls_raw)
                if isinstance(ls_raw, str) and ls_raw
                else ls_raw
                if isinstance(ls_raw, date)
                else None
            )
            ls_key = _listing_key(ls_date)
            cursor.execute(
                """
                INSERT INTO stock.auto_research_admission_stock (
                    research_date, source_symbol, listing_start, listing_start_key,
                    admission_role, is_historical_review, primary_limit_event_id,
                    admitted_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (research_date, source_symbol, listing_start_key) DO UPDATE SET
                    is_historical_review = stock.auto_research_admission_stock.is_historical_review
                        OR EXCLUDED.is_historical_review,
                    primary_limit_event_id = CASE
                        WHEN stock.auto_research_admission_stock.is_historical_review
                             AND stock.auto_research_admission_stock.primary_limit_event_id IS NOT NULL
                        THEN stock.auto_research_admission_stock.primary_limit_event_id
                        WHEN EXCLUDED.is_historical_review
                             AND EXCLUDED.primary_limit_event_id IS NOT NULL
                        THEN EXCLUDED.primary_limit_event_id
                        ELSE COALESCE(
                            stock.auto_research_admission_stock.primary_limit_event_id,
                            EXCLUDED.primary_limit_event_id
                        )
                    END
                """,
                (
                    research_day,
                    stock["source_symbol"],
                    ls_date,
                    ls_key,
                    stock["admission_role"],
                    bool(stock.get("is_historical_review")),
                    stock.get("primary_limit_event_id"),
                ),
            )

        for tkey, members in selection["theme_stock_members"].items():
            for member in members:
                ls_key = _listing_key(member.get("listing_start"))
                cursor.execute(
                    """
                    INSERT INTO stock.auto_research_admission_theme_stock (
                        research_date, theme_key, source_symbol, listing_start_key,
                        admitted_at
                    )
                    VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
                    ON CONFLICT (research_date, theme_key, source_symbol, listing_start_key)
                    DO NOTHING
                    """,
                    (research_day, tkey, member["source_symbol"], ls_key),
                )

    # 独立只读事务读回，确保持久化结果完整一致
    with _transaction(config, write=False) as (_, cursor, _):
        readback = read_daily_admission_state(cursor, research_date=research_day)
        if not readback["admitted"]:
            raise RuntimeError("当日研究准入独立读回失败")
        summary = build_admission_status_summary(
            cursor,
            research_date=research_day,
            market_session=readback["market_session"],
            cutoff=cutoff,
            clock=now,
            budget=budget,
            admission_state=readback,
        )
    fin_summary = selection.get("finance_allowance_summary") or {}
    fin_cap = fin_summary.get("pure_finance_allowance")
    fin_used = fin_summary.get("pure_finance_selected")
    return {
        "stage_code": "CATALYST_RESEARCH_ADMISSION",
        "research_date": research_day,
        "market_session": readback["market_session"],
        "analysis_cutoff": readback["analysis_cutoff"],
        "admitted_at": readback["admitted_at"],
        "admission_status": summary["admission_status"],
        "daily_research_budget": summary,
        "board_clusters_summary": collected["board_clusters_summary"],
        "folded_theme_candidates": selection.get("folded_theme_candidates") or [],
        "affiliated_groups_by_theme": {
            t["theme_key"]: t.get("affiliated_groups") or []
            for t in selection.get("selected_themes") or ()
            if t.get("affiliated_groups")
        },
        "finance_allowance_cap": fin_cap,
        "finance_allowance_used": fin_used,
        "finance_allowance_summary": {
            "pure_finance_max": fin_summary.get("pure_finance_max"),
            "pure_finance_allowance": fin_cap,
            "pure_finance_selected": fin_used,
            "pure_finance_remaining": (
                max(0, int(fin_cap) - int(fin_used))
                if fin_cap is not None and fin_used is not None
                else None
            ),
        },
    }


def bind_admitted_theme_id(
    cursor: Any,
    *,
    research_date: date,
    theme_key: str,
    theme_id: int,
) -> None:
    """新主线候选落库为正式 catalyst_theme 后，严格校验并回填 theme_id 到当日准入记录。"""
    cursor.execute(
        """
        SELECT theme_id
        FROM stock.auto_research_admission_theme
        WHERE research_date = %s AND theme_key = %s
        """,
        (research_date, theme_key),
    )
    row = cursor.fetchone()
    if row is None:
        raise ValueError(
            "RESEARCH_TARGET_NOT_ADMITTED: 目标准入主题键不存在，无法绑定 theme_id。"
        )
    existing_tid = row[0]
    if existing_tid is not None:
        if int(existing_tid) != int(theme_id):
            raise ValueError(
                "RESEARCH_TARGET_NOT_ADMITTED: 该准入主题键已绑定其他 theme_id，拒绝改绑。"
            )
        return
    cursor.execute(
        """
        SELECT theme_key
        FROM stock.auto_research_admission_theme
        WHERE research_date = %s AND theme_id = %s
        """,
        (research_date, theme_id),
    )
    conflict = cursor.fetchone()
    if conflict is not None and str(conflict[0]) != theme_key:
        raise ValueError(
            "RESEARCH_TARGET_NOT_ADMITTED: 该 theme_id 已绑定至当日另一准入主题键，拒绝重复绑定。"
        )
    cursor.execute(
        """
        UPDATE stock.auto_research_admission_theme
        SET theme_id = %s
        WHERE research_date = %s AND theme_key = %s AND theme_id IS NULL
        """,
        (theme_id, research_date, theme_key),
    )


def save_market_overview_result(
    cursor: Any,
    *,
    research_date: date,
    received: datetime,
    item: Mapping[str, Any],
) -> dict[str, Any]:
    """保存当日唯一市场整体复盘摘要与状态，不以主题非空推断市场已完成。"""
    summary = str(item.get("summary") or "").strip()
    if not summary or len(summary) > 4000:
        raise ValueError("市场整体复盘 summary 须为 1-4000 字的非空文本")
    status = str(item.get("status") or "PARTIAL").strip().upper()
    if status not in {"PARTIAL", "FAILED", "REVIEWED"}:
        raise ValueError("市场整体复盘状态须为 PARTIAL、FAILED 或 REVIEWED")
    cursor.execute(
        """
        UPDATE stock.auto_research_admission_day
        SET market_overview_status = %s,
            market_overview_summary = %s,
            market_overview_submitted_at = CURRENT_TIMESTAMP
        WHERE research_date = %s AND market_overview_admitted
        RETURNING market_overview_status, market_overview_submitted_at
        """,
        (status, summary, research_date),
    )
    row = cursor.fetchone()
    if row is None:
        raise ValueError("当日市场整体复盘未准入，无法保存")
    return {
        "research_date": research_date,
        "status": row[0],
        "submitted_at": row[1],
        "summary": summary,
    }


def _collect_admitted_stock_research_details(
    cursor: Any,
    *,
    research_date: date,
    clock: datetime,
    admission_state: Mapping[str, Any],
    market_session: date | None = None,
) -> dict[tuple[str, str], dict[str, Any]]:
    """批量读取当日已准入股票的独立研究维度状态（严格区分公司研究与每个独立 T0 归因，未知上市段不跨主体继承）。"""
    if not admission_state.get("admitted"):
        return {}
    stocks = list(admission_state.get("stocks") or ())
    if not stocks:
        return {}
    from .catalysts import _COMPANY_COVERAGE_VALID, _T0_DISPOSITION_VALID

    effective_session = market_session or admission_state.get("market_session")
    primary_event_ids = sorted(
        {
            int(item["primary_limit_event_id"])
            for item in stocks
            if item.get("primary_limit_event_id") is not None
        }
    )
    t0_state_by_event: dict[int, tuple[str, bool, bool]] = {}
    if primary_event_ids:
        cursor.execute(
            f"""
            SELECT e.limit_event_id,
                   latest_a.review_status,
                   COALESCE(latest_a.is_valid, FALSE) AS is_valid,
                   (e.currently_confirmed AND cov.trade_date IS NOT NULL AND NOT cov.needs_refresh) AS event_active
            FROM stock.limit_research_event e
            LEFT JOIN stock.limit_research_coverage_day cov
              ON cov.trade_date = e.t0_session
            LEFT JOIN LATERAL (
                SELECT a.review_status,
                       ({_T0_DISPOSITION_VALID}) AS is_valid
                FROM stock.limit_catalyst_assessment a
                CROSS JOIN (SELECT %s::timestamptz AS review_before) review_clock
                WHERE a.limit_event_id = e.limit_event_id
                  AND a.accepted_at <= %s
                ORDER BY a.research_date DESC LIMIT 1
            ) latest_a ON TRUE
            WHERE e.limit_event_id = ANY(%s::bigint[])
            """,
            (clock, clock, primary_event_ids),
        )
        for ev_id, r_status, is_valid, ev_active in cursor.fetchall():
            t0_state_by_event[int(ev_id)] = (
                str(r_status or "").upper(),
                bool(is_valid) and bool(ev_active),
                bool(ev_active),
            )

    stock_keys = [
        stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
        for item in stocks
    ]
    syms = [sk[0] for sk in stock_keys]
    ls_keys = [sk[1] for sk in stock_keys]

    # 同步检查当前有效行情锚下的当日合法 T0（避免同日推进锚后旧 primary 完成掩盖新 T0）
    anchor_t0_by_key: dict[tuple[str, str], list[tuple[int, str, bool]]] = {}
    if effective_session is not None and syms:
        cursor.execute(
            f"""
            WITH wanted AS (
                SELECT * FROM unnest(%s::text[], %s::text[]) AS k(source_symbol, listing_start_key)
            )
            SELECT e.source_symbol, COALESCE(e.listing_start::text, '') AS ls_key,
                   e.limit_event_id,
                   latest_a.review_status,
                   COALESCE(latest_a.is_valid, FALSE) AS is_valid
            FROM wanted w
            JOIN stock.limit_research_event e
              ON e.source_symbol = w.source_symbol
             AND w.listing_start_key <> ''
             AND e.listing_start::text = w.listing_start_key
             AND e.t0_session = %s
             AND e.currently_confirmed
            JOIN stock.limit_research_coverage_day cov
              ON cov.trade_date = e.t0_session AND NOT cov.needs_refresh
            LEFT JOIN LATERAL (
                SELECT a.review_status,
                       ({_T0_DISPOSITION_VALID}) AS is_valid
                FROM stock.limit_catalyst_assessment a
                CROSS JOIN (SELECT %s::timestamptz AS review_before) review_clock
                WHERE a.limit_event_id = e.limit_event_id
                  AND a.accepted_at <= %s
                ORDER BY a.research_date DESC LIMIT 1
            ) latest_a ON TRUE
            """,
            (syms, ls_keys, effective_session, clock, clock),
        )
        for sym, ls_k, ev_id, r_status, is_valid in cursor.fetchall():
            sk = stock_dedup_key(sym, ls_k)
            anchor_t0_by_key.setdefault(sk, []).append(
                (int(ev_id), str(r_status or "").upper(), bool(is_valid))
            )

    stock_day_by_key: dict[tuple[str, str], tuple[date | None, str, bool]] = {}
    cursor.execute(
        f"""
        WITH wanted AS (
            SELECT * FROM unnest(%s::text[], %s::text[]) AS k(source_symbol, listing_start_key)
        )
        SELECT w.source_symbol, w.listing_start_key,
               latest_r.research_date AS stock_review_date,
               latest_r.review_status,
               COALESCE(latest_r.cov_valid, FALSE) AS cov_valid
        FROM wanted w
        LEFT JOIN LATERAL (
            SELECT r.research_date,
                   r.review_status,
                   (
                       r.review_status IN ('REVIEWED', 'NO_FINDING')
                       AND EXISTS (
                           SELECT 1 FROM stock.catalyst_source_coverage cov
                           WHERE {_COMPANY_COVERAGE_VALID}
                       )
                   ) AS cov_valid
            FROM stock.catalyst_stock_day r
            WHERE r.source_symbol = w.source_symbol
              AND w.listing_start_key <> ''
              AND r.listing_start::text = w.listing_start_key
              AND r.research_date <= %s
              AND r.accepted_at <= %s
            ORDER BY r.research_date DESC, r.accepted_at DESC
            LIMIT 1
        ) latest_r ON TRUE
        """,
        (syms, ls_keys, research_date, clock),
    )
    for sym, ls_k, rev_date, r_status, cov_valid in cursor.fetchall():
        sk = stock_dedup_key(sym, ls_k)
        stock_day_by_key[sk] = (
            rev_date,
            str(r_status or "").upper(),
            bool(cov_valid),
        )

    details: dict[tuple[str, str], dict[str, Any]] = {}
    for item in stocks:
        sk = stock_dedup_key(item.get("source_symbol"), item.get("listing_start"))
        ev_id = item.get("primary_limit_event_id")
        is_hist = bool(item.get("is_historical_review"))
        sd_info = stock_day_by_key.get(sk)

        company_completed = bool(sk[1] and sd_info is not None and sd_info[2])
        company_date = (
            sd_info[0].isoformat()
            if company_completed and isinstance(sd_info[0], date)
            else None
        )

        # 收集该股所有适用的 T0 事件状态（已承诺 primary T0 + 当前有效行情锚当日 T0）
        tracked_t0_states: list[tuple[str, bool, bool]] = []
        seen_ev_ids: set[int] = set()
        if ev_id is not None:
            ev_int = int(ev_id)
            seen_ev_ids.add(ev_int)
            t0_info = t0_state_by_event.get(ev_int)
            if t0_info is not None:
                tracked_t0_states.append(t0_info)
            else:
                # primary_limit_event_id 存在但事件已失效/不可见：绝不落入公司研究掩盖为已完成
                tracked_t0_states.append(("STALE_OR_INVALID", False, False))
        for a_ev_id, a_status, a_valid in anchor_t0_by_key.get(sk, ()):
            if a_ev_id not in seen_ev_ids:
                seen_ev_ids.add(a_ev_id)
                tracked_t0_states.append((a_status, a_valid, True))

        has_tracked_limit_event = bool(tracked_t0_states)
        limit_completed: bool | None = (
            all(valid and active for _st, valid, active in tracked_t0_states)
            if has_tracked_limit_event
            else None
        )

        if has_tracked_limit_event:
            if limit_completed:
                state = "REVIEWED_OR_REUSED"
            elif any(
                (not active) or (st in {"PARTIAL", "FAILED", "STALE_OR_INVALID"})
                for st, valid, active in tracked_t0_states
                if not (valid and active)
            ):
                state = "PARTIAL_OR_FAILED"
            else:
                state = "SELECTED_PENDING"
        else:
            if company_completed and (sd_info[0] == research_date or is_hist):
                state = "REVIEWED_OR_REUSED"
            else:
                sd_attempted_today = bool(
                    sd_info
                    and sd_info[1]
                    and not sd_info[2]
                    and (
                        sd_info[0] == research_date
                        or sd_info[1] in {"PARTIAL", "FAILED"}
                    )
                )
                state = (
                    "PARTIAL_OR_FAILED" if sd_attempted_today else "SELECTED_PENDING"
                )

        details[sk] = {
            "research_state": state,
            "company_research_completed": company_completed,
            "company_research_date": company_date,
            "limit_attribution_completed": limit_completed,
            "reuse_company_research": bool(
                company_completed and limit_completed is False
            ),
        }
    return details


def _collect_admitted_stock_research_states(
    cursor: Any,
    *,
    research_date: date,
    clock: datetime,
    admission_state: Mapping[str, Any],
) -> dict[tuple[str, str], str]:
    """批量读取当日已准入股票的真实研究完成状态（复用现役 T0 有效处置与公司研究覆盖判据）。"""
    details = _collect_admitted_stock_research_details(
        cursor,
        research_date=research_date,
        clock=clock,
        admission_state=admission_state,
    )
    return {sk: str(info["research_state"]) for sk, info in details.items()}


def build_admission_status_summary(
    cursor: Any,
    *,
    research_date: date,
    market_session: date | None,
    cutoff: date,
    clock: datetime,
    budget: AutoResearchBudget,
    admission_state: Mapping[str, Any],
) -> dict[str, Any]:
    """基于真实当日准入表与全量确证事实派生准确预算与状态摘要（绝不以 min(total,30) 猜测）。"""
    effective_budget = resolve_effective_daily_budget(admission_state, budget)
    samples = _collect_full_limit_up_samples(
        cursor, market_session=market_session, cutoff=cutoff, clock=clock
    )
    admitted_stock_details = _collect_admitted_stock_research_details(
        cursor,
        research_date=research_date,
        clock=clock,
        admission_state=admission_state,
        market_session=market_session,
    )
    admitted_stock_states = {
        sk: str(info["research_state"]) for sk, info in admitted_stock_details.items()
    }
    has_started = bool(admission_state.get("admitted"))
    summary = select_daily_research_admission(
        research_date=research_date,
        budget=effective_budget,
        limit_up_samples=samples,
        already_admitted_today=admission_state if has_started else None,
        admitted_stock_states=admitted_stock_states,
        has_started=has_started,
        freeze_admitted_set=True,
    )
    for stock_item in summary.get("selected_stocks") or ():
        sk = stock_dedup_key(
            stock_item.get("source_symbol"), stock_item.get("listing_start")
        )
        detail = admitted_stock_details.get(sk)
        if detail is not None:
            stock_item["company_research_completed"] = bool(
                detail["company_research_completed"]
            )
            stock_item["company_research_date"] = detail["company_research_date"]
            stock_item["limit_attribution_completed"] = detail[
                "limit_attribution_completed"
            ]
            stock_item["reuse_company_research"] = bool(
                detail["reuse_company_research"]
            )
    summary["market_overview_status"] = str(
        admission_state.get("market_overview_status") or "NOT_SELECTED"
    )
    summary["market_overview_summary"] = admission_state.get("market_overview_summary")
    summary["market_overview_submitted_at"] = admission_state.get(
        "market_overview_submitted_at"
    )
    summary["admission_schema_ready"] = bool(admission_state.get("schema_ready"))
    # 全量未核证统计与 AI 入选待查明确分离（与选择器同一已处置口径）
    reviewed_states = {
        "REVIEWED",
        "SHARED_REVIEW",
        "NO_FINDING",
        "REUSED",
        "REVIEWED_OR_REUSED",
        "COMPLETE",
    }
    unverified_event_count = sum(
        1
        for s in samples
        if str(s.get("review_state") or "").upper() not in reviewed_states
    )
    unverified_stock_count = len(
        {
            stock_dedup_key(s["source_symbol"], s["listing_start"])
            for s in samples
            if str(s.get("review_state") or "").upper() not in reviewed_states
        }
    )
    summary["unverified_event_count"] = unverified_event_count
    summary["unverified_stock_count"] = unverified_stock_count
    return summary
