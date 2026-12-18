"""涨停专题跨行业已证产业主题、未涨停产业同类与财务/竞争解释对照只读模块（M05）。

职责边界：
1. 唯一权威的已证产业关系核证等级与原文时钟合同（与 catalysts.py::_T0_RELATION_VISIBLE 对齐）：
   - 必须同时满足 sr.confidence='VERIFIED'、sr.relation_kind IN ('DIRECT','INDIRECT')、
     sr.updated_at <= clock、ce.stance='SUPPORT'、ce.access_status='ACCESSED'、
     ce.retrieved_at <= clock、ce.access_attested_at <= clock、ce.accepted_at <= clock、
     ev.verification_status='VERIFIED'、ev.verification_at <= clock、ev.accepted_at <= clock、
     te.linked_at <= clock，且不存在时钟内已核反证/争议；
   - 负向关系（direction='NEGATIVE'）完整保留但不称为受益；
   - 未核关系（UNVERIFIED）或未访问原文仅归为待核线索（CANDIDATE_UNVERIFIED），绝不冒充已证。
2. 跨行业产业主题摘要独立于客观共性早退，明确区分真跨行业共同样本（>=2 不同主体且 >=2 不同合法行业）、
   同行业已证、行业映射未知、单股仅证与仅待核/反证线索，支持总数与有界分页。
3. 提供专题内主题下钻（view=theme_members）：支持选定主题当日涨停 T0 与未涨停已证产业同类（可跨板块/跨行业），
   并复用现役六族财务/估值表与事件证据表，输出有界财务对照、竞争解释、反证、验证点与独立 T0 处置状态。
4. 全程只读 PG，不新增表、不写入正式选股/Priority/Focus/Cohort，不以主题证据自动赋值 T0。
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from .limit_eligibility import load_limit_symbol_evidence_in_cursor
from .source_raw import _transaction

_CHINA_TIME = timezone(timedelta(hours=8))

# 唯一已证产业关系与反证排除 SQL 片段（参数绑定由调用方传入同一 clock）
VERIFIED_RELATION_STRICT_COND = """
    sr.confidence = 'VERIFIED'
    AND sr.relation_kind IN ('DIRECT', 'INDIRECT')
    AND sr.updated_at <= %(clock)s
    AND ce.stance = 'SUPPORT'
    AND ce.access_status = 'ACCESSED'
    AND ce.retrieved_at IS NOT NULL
    AND ce.retrieved_at <= %(clock)s
    AND ce.access_attested_at IS NOT NULL
    AND ce.access_attested_at <= %(clock)s
    AND ce.accepted_at <= %(clock)s
    AND ev.verification_status = 'VERIFIED'
    AND ev.verification_at IS NOT NULL
    AND ev.verification_at <= %(clock)s
    AND ev.accepted_at <= %(clock)s
    AND NOT EXISTS (
        SELECT 1
        FROM stock.catalyst_event counter_ev
        JOIN stock.catalyst_evidence counter_ce
          ON counter_ce.catalyst_event_id = counter_ev.catalyst_event_id
        WHERE counter_ev.related_event_id = ev.catalyst_event_id
          AND counter_ev.relation_type = 'COUNTER'
          AND counter_ev.verification_status = 'VERIFIED'
          AND counter_ev.verification_at IS NOT NULL
          AND counter_ev.verification_at <= %(clock)s
          AND counter_ev.accepted_at <= %(clock)s
          AND counter_ce.access_status = 'ACCESSED'
          AND counter_ce.stance = 'SUPPORT'
          AND counter_ce.retrieved_at IS NOT NULL
          AND counter_ce.retrieved_at <= %(clock)s
          AND counter_ce.access_attested_at IS NOT NULL
          AND counter_ce.access_attested_at <= %(clock)s
    )
"""


def _to_float_or_none(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, Decimal):
        return float(val)
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _parse_clock_dt(raw: Any, fallback: datetime | None) -> datetime | None:
    if isinstance(raw, datetime):
        return raw if raw.tzinfo is not None else raw.replace(tzinfo=_CHINA_TIME)
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return fallback
        if text.endswith("Z"):
            text = f"{text[:-1]}+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=_CHINA_TIME)
    if isinstance(fallback, datetime):
        return (
            fallback
            if fallback.tzinfo is not None
            else fallback.replace(tzinfo=_CHINA_TIME)
        )
    return None


def _visible_clock_float(
    sdk_field: str,
    raw_v: Any,
    *,
    issues: Mapping[str, Any],
    clocks: Mapping[str, Any],
    val_avail: datetime | None,
    clock: datetime,
) -> float | None:
    if issues.get(sdk_field) == "PRIOR_RESPONSE_CONFLICT":
        return None
    fc = _parse_clock_dt(clocks.get(sdk_field), val_avail)
    if fc is None or fc > clock:
        return None
    return _to_float_or_none(raw_v)


def classify_relation_evidence_tier(
    *,
    confidence: str | None,
    relation_kind: str | None,
    evidence_stance: str | None,
    access_status: str | None,
    retrieved_at: datetime | None,
    access_attested_at: datetime | None,
    event_verification_status: str | None,
    event_verification_at: datetime | None,
    theme_event_role: str | None,
    has_verified_counter_event: bool,
    clock: datetime,
) -> tuple[str, list[str]]:
    """按唯一合同判定单条公司-事件产业关系的核证层级与缺证原因。

    返回值：(tier, reasons)
    tier ∈ {'VERIFIED', 'DISPUTED_OR_COUNTER', 'CANDIDATE_UNVERIFIED'}
    """
    verdict = str(event_verification_status or "").upper()
    stance = str(evidence_stance or "").upper()
    role = str(theme_event_role or "").upper()
    if (
        (
            verdict == "DISPUTED"
            and event_verification_at is not None
            and event_verification_at <= clock
        )
        or stance == "COUNTER"
        or role == "COUNTER"
        or has_verified_counter_event
    ):
        reasons = []
        if verdict == "DISPUTED":
            reasons.append("EVENT_DISPUTED")
        if stance == "COUNTER" or role == "COUNTER":
            reasons.append("COUNTER_EVIDENCE_OR_ROLE")
        if has_verified_counter_event:
            reasons.append("VERIFIED_COUNTER_EVENT_EXISTS")
        return "DISPUTED_OR_COUNTER", reasons

    reasons = []
    if str(confidence or "").upper() != "VERIFIED":
        reasons.append("RELATION_CONFIDENCE_UNVERIFIED")
    if str(relation_kind or "").upper() not in {"DIRECT", "INDIRECT"}:
        reasons.append("RELATION_KIND_NOT_DIRECT_OR_INDIRECT")
    if stance != "SUPPORT":
        reasons.append("EVIDENCE_STANCE_NOT_SUPPORT")
    if str(access_status or "").upper() != "ACCESSED":
        reasons.append("EVIDENCE_NOT_ACCESSED")
    if retrieved_at is None or retrieved_at > clock:
        reasons.append("EVIDENCE_RETRIEVED_CLOCK_NOT_VISIBLE")
    if access_attested_at is None or access_attested_at > clock:
        reasons.append("EVIDENCE_ATTESTED_CLOCK_NOT_VISIBLE")
    if verdict != "VERIFIED":
        reasons.append("EVENT_NOT_VERIFIED")
    if event_verification_at is None or event_verification_at > clock:
        reasons.append("EVENT_VERIFICATION_CLOCK_NOT_VISIBLE")

    if not reasons:
        return "VERIFIED", []
    return "CANDIDATE_UNVERIFIED", reasons


def _load_symbol_industries_for_session_in_cursor(
    cursor: Any,
    *,
    industry_snapshot_id: int | None,
    symbols: Sequence[str],
) -> dict[str, list[tuple[str, str]]]:
    """按当日已绑定合法 INDUSTRY 快照批量读取证券所属行业（无绑定则返回空，不前填历史）。"""
    clean_syms = sorted({str(s) for s in symbols if s})
    if industry_snapshot_id is None or not clean_syms:
        return {}
    cursor.execute(
        """
        SELECT m.source_symbol, c.board_native_id, c.board_name
        FROM stock.tdx_sector_catalog c
        JOIN stock.tdx_sector_members m ON m.catalog_id = c.id
        WHERE c.snapshot_id = %s
          AND c.board_kind = 'INDUSTRY'
          AND m.source_symbol = ANY(%s::text[])
        ORDER BY m.source_symbol, c.board_native_id
        """,
        (int(industry_snapshot_id), clean_syms),
    )
    out: dict[str, list[tuple[str, str]]] = {}
    for sym, bid, bname in cursor.fetchall():
        out.setdefault(str(sym), []).append((str(bid), str(bname or bid)))
    return out


def _evaluate_cross_industry_status(
    *,
    verified_positive_subjects: set[tuple[str, str]],
    verified_negative_subjects: set[tuple[str, str]],
    candidate_subjects: set[tuple[str, str]],
    disputed_subjects: set[tuple[str, str]],
    industry_snapshot_id: int | None,
    industries_by_symbol: Mapping[str, Sequence[tuple[str, str]]],
) -> dict[str, Any]:
    """严格判定是否构成真跨行业共同样本（单只不称跨行业，缺行业映射不声称跨行业）。"""
    verified_all = verified_positive_subjects | verified_negative_subjects
    verified_count = len(verified_all)
    beneficiary_count = len(verified_positive_subjects)

    if verified_count == 0:
        return {
            "cross_industry_status": "CANDIDATE_OR_DISPUTED_ONLY",
            "is_cross_industry_confirmed": False,
            "distinct_industry_count": None,
            "industry_names": [],
            "industry_mapping_complete": False,
            "status_note": (
                "仅有争议/反证或待核公司关系线索，尚无已核证产业关系样本。"
                if (candidate_subjects or disputed_subjects)
                else "当日无匹配样本。"
            ),
        }

    if verified_count == 1:
        sym = next(iter(verified_all))[0]
        inds = list(industries_by_symbol.get(sym) or ())
        ind_names = sorted({name for _, name in inds})
        return {
            "cross_industry_status": "SINGLE_SUBJECT_ONLY",
            "is_cross_industry_confirmed": False,
            "distinct_industry_count": len({bid for bid, _ in inds})
            if industry_snapshot_id is not None and inds
            else None,
            "industry_names": ind_names,
            "industry_mapping_complete": bool(
                industry_snapshot_id is not None and inds
            ),
            "status_note": "仅 1 只已核证独立主体，不构成共同样本或跨行业共性。",
        }

    if industry_snapshot_id is None:
        return {
            "cross_industry_status": "INDUSTRY_MAPPING_UNKNOWN",
            "is_cross_industry_confirmed": False,
            "distinct_industry_count": None,
            "industry_names": [],
            "industry_mapping_complete": False,
            "status_note": "当日无合法 TDX 行业快照绑定，无法证实跨行业分布。",
        }

    mapped_subjects = 0
    distinct_industry_ids: set[str] = set()
    distinct_industry_names: set[str] = set()
    for sym, _ls in verified_all:
        inds = list(industries_by_symbol.get(sym) or ())
        if inds:
            mapped_subjects += 1
            for bid, bname in inds:
                distinct_industry_ids.add(bid)
                distinct_industry_names.add(bname)

    mapping_complete = mapped_subjects == verified_count
    if len(distinct_industry_ids) >= 2 and beneficiary_count >= 2:
        return {
            "cross_industry_status": "CONFIRMED_CROSS_INDUSTRY",
            "is_cross_industry_confirmed": True,
            "distinct_industry_count": len(distinct_industry_ids),
            "industry_names": sorted(distinct_industry_names),
            "industry_mapping_complete": mapping_complete,
            "status_note": (
                f"已证 {verified_count} 只不同主体分布于 {len(distinct_industry_ids)} 个合法行业（无市场全体分母）。"
            ),
        }
    if len(distinct_industry_ids) >= 2:
        return {
            "cross_industry_status": "CONFIRMED_CROSS_INDUSTRY_MIXED_DIRECTION",
            "is_cross_industry_confirmed": True,
            "distinct_industry_count": len(distinct_industry_ids),
            "industry_names": sorted(distinct_industry_names),
            "industry_mapping_complete": mapping_complete,
            "status_note": (
                f"已证 {verified_count} 只不同主体跨 {len(distinct_industry_ids)} 个行业（含负向暴露样本，方向已分列）。"
            ),
        }
    if mapping_complete and len(distinct_industry_ids) == 1:
        return {
            "cross_industry_status": "SINGLE_INDUSTRY_VERIFIED",
            "is_cross_industry_confirmed": False,
            "distinct_industry_count": 1,
            "industry_names": sorted(distinct_industry_names),
            "industry_mapping_complete": True,
            "status_note": "已证样本均位于同一合法行业，属同行业已证产业主题，非跨行业。",
        }
    return {
        "cross_industry_status": "INDUSTRY_MAPPING_UNKNOWN",
        "is_cross_industry_confirmed": False,
        "distinct_industry_count": len(distinct_industry_ids)
        if distinct_industry_ids
        else None,
        "industry_names": sorted(distinct_industry_names),
        "industry_mapping_complete": False,
        "status_note": "部分已证样本缺少当日合法行业映射，不声称跨行业。",
    }


def read_cross_industry_themes_summary_in_cursor(
    cursor: Any,
    *,
    session: date,
    research_date: date | None,
    clock: datetime,
    industry_snapshot_id: int | None,
    offset: int = 0,
    limit: int = 30,
) -> dict[str, Any]:
    """独立读取当日涨停样本关联的真实产业主题摘要（严格按 M05-01 核证与时钟合同，独立于客观共性早退）。"""
    cursor.execute(
        """
        SELECT t.theme_id, t.name, d.state, d.research_date, d.coverage_status,
               d.counterpoints,
               te.role AS theme_event_role,
               ev.catalyst_event_id, ev.verification_status, ev.verification_at,
               sr.source_symbol, sr.listing_start, sr.relation_kind, sr.direction,
               sr.confidence,
               ce.evidence_id, ce.stance, ce.access_status, ce.retrieved_at, ce.access_attested_at,
               e.limit_event_id,
               EXISTS (
                   SELECT 1
                   FROM stock.catalyst_event cev
                   JOIN stock.catalyst_evidence cce
                     ON cce.catalyst_event_id = cev.catalyst_event_id
                   WHERE cev.related_event_id = ev.catalyst_event_id
                     AND cev.relation_type = 'COUNTER'
                     AND cev.verification_status = 'VERIFIED'
                     AND cev.verification_at IS NOT NULL
                     AND cev.verification_at <= %s
                     AND cev.accepted_at <= %s
                     AND cce.access_status = 'ACCESSED'
                     AND cce.stance = 'SUPPORT'
                     AND cce.retrieved_at IS NOT NULL
                     AND cce.retrieved_at <= %s
                     AND cce.access_attested_at IS NOT NULL
                     AND cce.access_attested_at <= %s
               ) AS has_verified_counter
        FROM stock.catalyst_theme t
        LEFT JOIN LATERAL (
            SELECT day.state, day.research_date, day.coverage_status, day.counterpoints
            FROM stock.catalyst_theme_day day
            WHERE day.theme_id = t.theme_id
              AND (%s::date IS NULL OR day.research_date <= %s)
              AND day.accepted_at <= %s
            ORDER BY day.research_date DESC, day.accepted_at DESC
            LIMIT 1
        ) d ON TRUE
        JOIN stock.catalyst_theme_event te
          ON te.theme_id = t.theme_id
         AND te.linked_at <= %s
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
        JOIN stock.limit_research_event e
          ON e.source_symbol = sr.source_symbol
         AND e.listing_start IS NOT NULL
         AND e.listing_start = sr.listing_start
         AND e.t0_session = %s
         AND e.currently_confirmed
        JOIN stock.limit_research_coverage_day cov
          ON cov.trade_date = e.t0_session AND NOT cov.needs_refresh
        ORDER BY t.theme_id DESC, e.limit_event_id
        """,
        (
            clock,
            clock,
            clock,
            clock,
            research_date,
            research_date,
            clock,
            clock,
            clock,
            clock,
            clock,
            session,
        ),
    )
    rows = cursor.fetchall()
    if not rows:
        return {
            "status": "AVAILABLE",
            "total": 0,
            "offset": offset,
            "limit": limit,
            "has_more": False,
            "items": [],
        }

    all_symbols = sorted({str(r[10]) for r in rows if r[10]})
    industries_by_sym = _load_symbol_industries_for_session_in_cursor(
        cursor,
        industry_snapshot_id=industry_snapshot_id,
        symbols=all_symbols,
    )

    by_theme: dict[int, dict[str, Any]] = {}
    for (
        tid,
        tname,
        state,
        rdate,
        cov_status,
        counterpoints,
        te_role,
        _ev_id,
        ev_verdict,
        ev_ver_at,
        sym,
        ls_val,
        rel_kind,
        direction,
        confidence,
        _evi_id,
        evi_stance,
        evi_access,
        evi_ret,
        evi_att,
        limit_ev_id,
        has_counter,
    ) in rows:
        tid_int = int(tid)
        bucket = by_theme.setdefault(
            tid_int,
            {
                "theme_id": tid_int,
                "name": str(tname),
                "state": state,
                "lifecycle_stage": state,
                "research_date": rdate.isoformat() if isinstance(rdate, date) else None,
                "coverage_status": cov_status,
                "has_counterpoints": bool(counterpoints),
                "verified_pos_subjects": set(),
                "verified_neg_subjects": set(),
                "verified_t0_ids": set(),
                "candidate_subjects": set(),
                "candidate_t0_ids": set(),
                "disputed_subjects": set(),
                "disputed_t0_ids": set(),
            },
        )
        tier, _reasons = classify_relation_evidence_tier(
            confidence=confidence,
            relation_kind=rel_kind,
            evidence_stance=evi_stance,
            access_status=evi_access,
            retrieved_at=evi_ret,
            access_attested_at=evi_att,
            event_verification_status=ev_verdict,
            event_verification_at=ev_ver_at,
            theme_event_role=te_role,
            has_verified_counter_event=bool(has_counter),
            clock=clock,
        )
        subj = (
            str(sym),
            ls_val.isoformat() if isinstance(ls_val, date) else str(ls_val),
        )
        ev_int = int(limit_ev_id)
        if tier == "VERIFIED":
            bucket["verified_t0_ids"].add(ev_int)
            if str(direction or "").upper() == "NEGATIVE":
                bucket["verified_neg_subjects"].add(subj)
            else:
                bucket["verified_pos_subjects"].add(subj)
        elif tier == "DISPUTED_OR_COUNTER":
            bucket["disputed_subjects"].add(subj)
            bucket["disputed_t0_ids"].add(ev_int)
        else:
            bucket["candidate_subjects"].add(subj)
            bucket["candidate_t0_ids"].add(ev_int)

    # 若同一主体在同一主题下既有已证又有反证，归争议优先；已证排除于纯待核
    is_retrospective = research_date is None or research_date > session
    pit_status = (
        "NON_PIT_CURRENT_RELATION" if is_retrospective else "AS_OF_RESEARCH_DATE"
    )

    assembled: list[dict[str, Any]] = []
    for bucket in by_theme.values():
        disputed_subjs = set(bucket["disputed_subjects"])
        v_pos = set(bucket["verified_pos_subjects"]) - disputed_subjs
        v_neg = set(bucket["verified_neg_subjects"]) - disputed_subjs
        v_all = v_pos | v_neg
        cand_only = set(bucket["candidate_subjects"]) - v_all - disputed_subjs
        verified_t0_clean = (
            set(bucket["verified_t0_ids"]) - set(bucket["disputed_t0_ids"])
            if v_all
            else set()
        )

        ci_eval = _evaluate_cross_industry_status(
            verified_positive_subjects=v_pos,
            verified_negative_subjects=v_neg,
            candidate_subjects=cand_only,
            disputed_subjects=disputed_subjs,
            industry_snapshot_id=industry_snapshot_id,
            industries_by_symbol=industries_by_sym,
        )
        assembled.append(
            {
                "theme_id": bucket["theme_id"],
                "name": bucket["name"],
                "state": bucket["state"],
                "lifecycle_stage": bucket["lifecycle_stage"],
                "research_date": bucket["research_date"],
                "coverage_status": bucket["coverage_status"],
                "has_counterpoints": bucket["has_counterpoints"]
                or bool(disputed_subjs),
                "verified_t0_count": len(verified_t0_clean),
                "verified_symbol_count": len(v_all),
                "verified_beneficiary_symbol_count": len(v_pos),
                "verified_negative_symbol_count": len(v_neg),
                "candidate_unverified_symbol_count": len(cand_only),
                "disputed_symbol_count": len(disputed_subjs),
                # 兼容字段：严格仅统计已核证样本，不把未核线索或已争议样本冒充已证数量
                "matched_t0_count": len(verified_t0_clean),
                "matched_symbol_count": len(v_all),
                "cross_industry_status": ci_eval["cross_industry_status"],
                "is_cross_industry_confirmed": ci_eval["is_cross_industry_confirmed"],
                "distinct_industry_count": ci_eval["distinct_industry_count"],
                "industry_names": ci_eval["industry_names"],
                "industry_mapping_complete": ci_eval["industry_mapping_complete"],
                "status_note": ci_eval["status_note"],
                "denominator_note": "SEMANTIC_THEME_NO_MARKET_DENOMINATOR",
                "pit_status": pit_status,
                "pit_note": (
                    "NON_PIT_RETROSPECTIVE_RELATION_ON_PAST_SESSION"
                    if is_retrospective
                    else "RESEARCH_DATE_CLOCK_VISIBLE"
                ),
            }
        )

    assembled.sort(
        key=lambda x: (
            0 if x["is_cross_industry_confirmed"] else 1,
            -int(x["verified_symbol_count"]),
            -int(x["candidate_unverified_symbol_count"]),
            -int(x["theme_id"]),
        )
    )
    total = len(assembled)
    safe_offset = max(0, int(offset))
    safe_limit = max(1, min(100, int(limit)))
    page_items = assembled[safe_offset : safe_offset + safe_limit]
    return {
        "status": "AVAILABLE",
        "total": total,
        "offset": safe_offset,
        "limit": safe_limit,
        "has_more": (safe_offset + len(page_items)) < total,
        "items": page_items,
    }


def _load_bounded_financial_comparison_in_cursor(
    cursor: Any,
    *,
    symbols_with_listing: Sequence[tuple[str, date | None]],
    session: date,
    report_day: date,
    clock: datetime,
) -> dict[str, dict[str, Any]]:
    """有界批量加载选定主题/代表股的真实财务披露与估值对照（严格披露时钟 <= clock 且同上市段，不推断订单/不打分）。"""
    valid_pairs = sorted(
        {
            (str(sym), ls)
            for sym, ls in symbols_with_listing
            if sym and isinstance(ls, date)
        }
    )
    all_syms = sorted({str(sym) for sym, _ls in symbols_with_listing if sym})
    out: dict[str, dict[str, Any]] = {
        sym: {
            "financial_status": "NOT_AVAILABLE",
            "latest_report_end": None,
            "published_date": None,
            "roe_avg": None,
            "np_margin": None,
            "gp_margin": None,
            "yoy_ni": None,
            "yoy_pni": None,
            "yoy_net_profit": None,
            "financial_direction": "UNKNOWN",
            "recent_change_facts": [],
            "valuation_trade_date": None,
            "pe_ttm": None,
            "pb_mrq": None,
            "ps_ttm": None,
            "pcf_ncf_ttm": None,
            "quality_note": "尚无早于分析时点的同上市段可用财务披露或估值。",
        }
        for sym in all_syms
    }
    if not valid_pairs:
        return out

    pair_syms = [p[0] for p in valid_pairs]
    pair_ls = [p[1] for p in valid_pairs]

    # 1. 最新可见盈利季报（严格 listing_start、report_end <= report_day、可用时钟 <= clock、披露日 <= report_day）
    cursor.execute(
        """
        WITH wanted AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, listing_start)
        )
        SELECT DISTINCT ON (p.source_symbol)
               p.source_symbol, p.report_end, p.published_date, p.quality,
               p.roe_avg, p.np_margin, p.gp_margin, p.field_issues,
               p.field_clocks, p.value_available_at
        FROM stock.fund_profit_quarter p
        JOIN wanted w
          ON w.source_symbol = p.source_symbol
         AND w.listing_start = p.listing_start
        WHERE p.report_end <= %s
          AND (p.published_date IS NULL OR p.published_date <= %s)
          AND COALESCE(p.first_observed_at, p.value_available_at) <= %s
        ORDER BY p.source_symbol, p.report_end DESC
        """,
        (pair_syms, pair_ls, report_day, report_day, clock),
    )
    for (
        sym,
        rep_end,
        pub_date,
        quality,
        roe_avg,
        np_margin,
        gp_margin,
        field_issues,
        field_clocks,
        val_avail,
    ) in cursor.fetchall():
        entry = out.get(str(sym))
        if entry is None:
            continue
        issues = field_issues if isinstance(field_issues, Mapping) else {}
        clocks = field_clocks if isinstance(field_clocks, Mapping) else {}
        entry["latest_report_end"] = (
            rep_end.isoformat() if isinstance(rep_end, date) else None
        )
        entry["published_date"] = (
            pub_date.isoformat() if isinstance(pub_date, date) else None
        )
        entry["roe_avg"] = _visible_clock_float(
            "roeAvg",
            roe_avg,
            issues=issues,
            clocks=clocks,
            val_avail=val_avail,
            clock=clock,
        )
        entry["np_margin"] = _visible_clock_float(
            "npMargin",
            np_margin,
            issues=issues,
            clocks=clocks,
            val_avail=val_avail,
            clock=clock,
        )
        entry["gp_margin"] = _visible_clock_float(
            "gpMargin",
            gp_margin,
            issues=issues,
            clocks=clocks,
            val_avail=val_avail,
            clock=clock,
        )
        has_profit_visible = any(
            v is not None
            for v in (entry["roe_avg"], entry["np_margin"], entry["gp_margin"])
        )
        if has_profit_visible:
            entry["financial_status"] = "AVAILABLE" if quality else "PARTIAL"
            entry["quality_note"] = (
                f"报告期 {entry['latest_report_end']}（披露 {entry['published_date'] or '未知'}；质量 {quality}，仅展示原生指标不推断分产品订单）"
            )
        else:
            entry["financial_status"] = "PARTIAL"
            entry["quality_note"] = (
                f"报告期 {entry['latest_report_end']} 盈利指标因披露时钟未到或冲突暂不可见（质量 {quality or 'UNKNOWN'}）。"
            )

    # 2. 最新可见成长季报（同上市段 + 时钟门禁）
    cursor.execute(
        """
        WITH wanted AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, listing_start)
        )
        SELECT DISTINCT ON (g.source_symbol)
               g.source_symbol, g.report_end, g.published_date,
               g.yoy_ni, g.yoy_pni, g.yoy_net_profit,
               g.field_issues, g.field_clocks, g.value_available_at
        FROM stock.fund_growth_quarter g
        JOIN wanted w
          ON w.source_symbol = g.source_symbol
         AND w.listing_start = g.listing_start
        WHERE g.report_end <= %s
          AND (g.published_date IS NULL OR g.published_date <= %s)
          AND COALESCE(g.first_observed_at, g.value_available_at) <= %s
        ORDER BY g.source_symbol, g.report_end DESC
        """,
        (pair_syms, pair_ls, report_day, report_day, clock),
    )
    for (
        sym,
        rep_end,
        pub_date,
        yoy_ni,
        yoy_pni,
        yoy_net_profit,
        field_issues,
        field_clocks,
        val_avail,
    ) in cursor.fetchall():
        entry = out.get(str(sym))
        if entry is None:
            continue
        issues = field_issues if isinstance(field_issues, Mapping) else {}
        clocks = field_clocks if isinstance(field_clocks, Mapping) else {}
        v_ni = _visible_clock_float(
            "YOYNI",
            yoy_ni,
            issues=issues,
            clocks=clocks,
            val_avail=val_avail,
            clock=clock,
        )
        v_pni = _visible_clock_float(
            "YOYPNI",
            yoy_pni,
            issues=issues,
            clocks=clocks,
            val_avail=val_avail,
            clock=clock,
        )
        v_np = _visible_clock_float(
            "YOYNetProfit",
            yoy_net_profit,
            issues=issues,
            clocks=clocks,
            val_avail=val_avail,
            clock=clock,
        )
        if entry["latest_report_end"] is None and isinstance(rep_end, date):
            entry["latest_report_end"] = rep_end.isoformat()
        if entry["published_date"] is None and isinstance(pub_date, date):
            entry["published_date"] = pub_date.isoformat()
        entry["yoy_ni"] = v_ni
        entry["yoy_pni"] = v_pni
        entry["yoy_net_profit"] = v_np
        primary_yoy = (
            v_pni if v_pni is not None else (v_ni if v_ni is not None else v_np)
        )
        if primary_yoy is not None:
            entry["financial_status"] = "AVAILABLE"
            if primary_yoy > 0:
                entry["financial_direction"] = "POSITIVE_YOY"
            elif primary_yoy < 0:
                entry["financial_direction"] = "NEGATIVE_YOY"
            else:
                entry["financial_direction"] = "FLAT_YOY"

    # 3. 最近可比财务变化事实（stock.fund_change_fact，严格 available_at <= clock）
    cursor.execute(
        """
        WITH wanted AS (
            SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, listing_start)
        )
        SELECT f.source_symbol, f.report_end, f.family, f.metric_code,
               f.comparison_kind, f.change_kind, f.delta_value,
               f.native_relative_change, f.quality
        FROM stock.fund_change_fact f
        JOIN wanted w
          ON w.source_symbol = f.source_symbol
         AND w.listing_start = f.listing_start
        WHERE f.report_end <= %s
          AND f.available_at <= %s
        ORDER BY f.source_symbol, f.report_end DESC, f.family, f.metric_code
        """,
        (pair_syms, pair_ls, report_day, clock),
    )
    for (
        sym,
        rep_end,
        family,
        metric_code,
        comp_kind,
        change_kind,
        delta_val,
        rel_chg,
        quality,
    ) in cursor.fetchall():
        entry = out.get(str(sym))
        if entry is None or len(entry["recent_change_facts"]) >= 4:
            continue
        entry["recent_change_facts"].append(
            {
                "report_end": rep_end.isoformat()
                if isinstance(rep_end, date)
                else None,
                "family": str(family),
                "metric_code": str(metric_code),
                "comparison_kind": str(comp_kind),
                "change_kind": str(change_kind),
                "delta_value": _to_float_or_none(delta_val),
                "native_relative_change": _to_float_or_none(rel_chg),
                "quality": str(quality),
            }
        )
        if entry["financial_status"] == "NOT_AVAILABLE":
            entry["financial_status"] = "AVAILABLE"

    # 4. 目标日估值（stock.fund_valuation_day，严格逐字段 observed_at <= clock）
    cursor.execute(
        """
        SELECT v.source_symbol, v.trade_date,
               CASE WHEN v.pe_ttm_observed_at <= %s THEN v.pe_ttm END AS pe_ttm,
               CASE WHEN v.pb_mrq_observed_at <= %s THEN v.pb_mrq END AS pb_mrq,
               CASE WHEN v.ps_ttm_observed_at <= %s THEN v.ps_ttm END AS ps_ttm,
               CASE WHEN v.pcf_ncf_ttm_observed_at <= %s THEN v.pcf_ncf_ttm END AS pcf_ncf_ttm
        FROM stock.fund_valuation_day v
        WHERE v.source_symbol = ANY(%s::text[])
          AND v.trade_date = %s
        """,
        (clock, clock, clock, clock, pair_syms, session),
    )
    for sym, tdate, pe, pb, ps, pcf in cursor.fetchall():
        entry = out.get(str(sym))
        if entry is None:
            continue
        entry["valuation_trade_date"] = (
            tdate.isoformat() if isinstance(tdate, date) else None
        )
        entry["pe_ttm"] = _to_float_or_none(pe)
        entry["pb_mrq"] = _to_float_or_none(pb)
        entry["ps_ttm"] = _to_float_or_none(ps)
        entry["pcf_ncf_ttm"] = _to_float_or_none(pcf)

    return out


def read_limit_commonality_theme_members(
    config: Mapping[str, Any],
    *,
    session: date,
    cutoff: date,
    theme_id: int,
    member_scope: str = "LIMIT_UP",
    offset: int = 0,
    limit: int = 50,
    research_date: date | None = None,
    sessions: Sequence[date] | None = None,
    peer_category: str | None = None,
) -> dict[str, Any]:
    """专题内跨行业已证产业主题下钻：支持当日涨停 T0 与未涨停已证产业同类（可跨板块/跨行业），附财务与证据对照。"""
    from .limit_commonality import (
        _research_day_cutoff_clock,
        resolve_r03_board_snapshots_in_cursor,
    )
    from .limit_commonality_members import (
        _classify_peer_structure_state,
        _load_formal_signals_and_context_batch_in_cursor,
    )

    if session > cutoff:
        raise ValueError("查询日期超过研究截止")
    scope = str(member_scope or "LIMIT_UP").upper()
    if scope not in {"LIMIT_UP", "NON_LIMIT_UP"}:
        raise ValueError("member_scope 仅支持 LIMIT_UP / NON_LIMIT_UP")
    peer_filter = str(peer_category).upper() if peer_category else None
    if peer_filter is not None and peer_filter not in {
        "PEER_WITH_STRUCTURE_SIGNAL",
        "PEER_WITHOUT_STRUCTURE_SIGNAL",
        "PEER_STRUCTURE_INPUT_UNKNOWN",
    }:
        raise ValueError("peer_category 取值无效")

    clock = _research_day_cutoff_clock(research_date)
    report_day = research_date or session
    is_retrospective = research_date is None or research_date > session

    prev_session: date | None = None
    if sessions:
        valid_days = [d for d in sessions if d <= session]
        if len(valid_days) >= 2 and valid_days[-1] == session:
            prev_session = valid_days[-2]

    with _transaction(config, write=False) as (_, cursor, _):
        # 1. 读取主题主信息与最新可见日报（含竞争解释、反证、验证点、覆盖状态）
        cursor.execute(
            """
            SELECT t.theme_id, t.name, t.scope_description, t.aliases, t.first_seen_at,
                   d.research_date, d.state, d.change_kind, d.mechanism, d.assessment,
                   d.counterpoints, d.hypotheses, d.expectation_status,
                   d.expectation_summary, d.next_check_at, d.next_check_session,
                   d.next_check_condition, d.next_check_status, d.coverage_status,
                   d.accepted_at
            FROM stock.catalyst_theme t
            LEFT JOIN LATERAL (
                SELECT * FROM stock.catalyst_theme_day day
                WHERE day.theme_id = t.theme_id
                  AND (%s::date IS NULL OR day.research_date <= %s)
                  AND day.accepted_at <= %s
                ORDER BY day.research_date DESC, day.accepted_at DESC
                LIMIT 1
            ) d ON TRUE
            WHERE t.theme_id = %s
            """,
            (research_date, research_date, clock, int(theme_id)),
        )
        trow = cursor.fetchone()
        if trow is None:
            return {
                "view": "theme_members",
                "status": "NOT_FOUND",
                "target_session": session.isoformat(),
                "research_date": research_date.isoformat() if research_date else None,
                "theme_id": int(theme_id),
                "member_scope": scope,
                "theme": None,
                "events": [],
                "summary": None,
                "total": 0,
                "offset": offset,
                "limit": limit,
                "items": [],
            }

        theme_meta = {
            "theme_id": int(trow[0]),
            "name": str(trow[1]),
            "scope_description": trow[2],
            "aliases": list(trow[3] or ()),
            "first_seen_at": trow[4].isoformat() if trow[4] is not None else None,
            "research_date": trow[5].isoformat() if isinstance(trow[5], date) else None,
            "state": trow[6],
            "change_kind": trow[7],
            "mechanism": trow[8],
            "assessment": trow[9],
            "counterpoints": trow[10],
            "hypotheses": trow[11] if isinstance(trow[11], list) else [],
            "expectation_status": trow[12],
            "expectation_summary": trow[13],
            "next_check_at": trow[14].isoformat() if trow[14] is not None else None,
            "next_check_session": trow[15].isoformat()
            if isinstance(trow[15], date)
            else None,
            "next_check_condition": trow[16],
            "next_check_status": trow[17],
            "coverage_status": trow[18] or "NOT_RESEARCHED",
            "accepted_at": trow[19].isoformat() if trow[19] is not None else None,
            "pit_status": (
                "NON_PIT_CURRENT_RELATION"
                if is_retrospective
                else "AS_OF_RESEARCH_DATE"
            ),
            "denominator_note": "SEMANTIC_THEME_NO_MARKET_DENOMINATOR",
        }

        # 2. 读取该主题关联的真实事件与原文证据（仅限当前 theme_id，绝不混入不相干主题）
        cursor.execute(
            """
            SELECT ev.catalyst_event_id, te.role, te.linked_at,
                   ev.title, ev.source_domain, ev.fact_summary,
                   ev.published_date, ev.published_at,
                   ev.verification_status, ev.verification_at,
                   ce.evidence_id, ce.url, ce.source_name, ce.title AS evidence_title,
                   ce.stance, ce.access_status, ce.retrieved_at, ce.access_attested_at
            FROM stock.catalyst_theme_event te
            JOIN stock.catalyst_event ev
              ON ev.catalyst_event_id = te.catalyst_event_id
             AND ev.accepted_at <= %s
            LEFT JOIN stock.catalyst_evidence ce
              ON ce.catalyst_event_id = ev.catalyst_event_id
             AND ce.accepted_at <= %s
            WHERE te.theme_id = %s
              AND te.linked_at <= %s
            ORDER BY te.linked_at DESC, ev.catalyst_event_id DESC, ce.evidence_id
            LIMIT 80
            """,
            (clock, clock, int(theme_id), clock),
        )
        events_by_id: dict[int, dict[str, Any]] = {}
        for (
            ev_id,
            te_role,
            te_linked,
            ev_title,
            ev_domain,
            ev_summary,
            ev_pub_date,
            ev_pub_at,
            ev_verdict,
            ev_ver_at,
            ce_id,
            ce_url,
            ce_source,
            ce_title,
            ce_stance,
            ce_access,
            ce_ret,
            ce_att,
        ) in cursor.fetchall():
            ev_int = int(ev_id)
            ev_obj = events_by_id.setdefault(
                ev_int,
                {
                    "catalyst_event_id": ev_int,
                    "role": str(te_role),
                    "linked_at": te_linked.isoformat() if te_linked else None,
                    "title": str(ev_title),
                    "source_domain": str(ev_domain),
                    "fact_summary": str(ev_summary),
                    "published_date": ev_pub_date.isoformat()
                    if isinstance(ev_pub_date, date)
                    else None,
                    "published_at": ev_pub_at.isoformat() if ev_pub_at else None,
                    "verification_status": (
                        str(ev_verdict)
                        if (ev_ver_at is not None and ev_ver_at <= clock)
                        else "UNVERIFIED"
                    ),
                    "verification_at": (
                        ev_ver_at.isoformat()
                        if (ev_ver_at is not None and ev_ver_at <= clock)
                        else None
                    ),
                    "evidences": [],
                },
            )
            if ce_id is not None:
                attested_ok = bool(
                    ce_access == "ACCESSED"
                    and ce_ret is not None
                    and ce_ret <= clock
                    and ce_att is not None
                    and ce_att <= clock
                )
                ev_obj["evidences"].append(
                    {
                        "evidence_id": int(ce_id),
                        "url": str(ce_url),
                        "source_name": str(ce_source),
                        "title": str(ce_title),
                        "stance": str(ce_stance),
                        "access_status": "ACCESSED" if attested_ok else "UNVERIFIED",
                        "retrieved_at": ce_ret.isoformat() if attested_ok else None,
                        "access_attested_at": ce_att.isoformat()
                        if attested_ok
                        else None,
                    }
                )
        theme_events = list(events_by_id.values())

        # 3. 读取该主题下全部公司关系（严格仅限当前 theme_id，完整保留方向、机制、原文与核证层级）
        cursor.execute(
            """
            SELECT sr.source_symbol, sr.listing_start, sr.relation_kind, sr.direction,
                   sr.mechanism, sr.confidence, sr.linked_at, sr.updated_at,
                   te.role AS theme_event_role,
                   ev.catalyst_event_id, ev.title AS event_title,
                   ev.verification_status, ev.verification_at,
                   ce.evidence_id, ce.url, ce.source_name, ce.stance,
                   ce.access_status, ce.retrieved_at, ce.access_attested_at,
                   EXISTS (
                       SELECT 1
                       FROM stock.catalyst_event cev
                       JOIN stock.catalyst_evidence cce
                         ON cce.catalyst_event_id = cev.catalyst_event_id
                       WHERE cev.related_event_id = ev.catalyst_event_id
                         AND cev.relation_type = 'COUNTER'
                         AND cev.verification_status = 'VERIFIED'
                         AND cev.verification_at IS NOT NULL
                         AND cev.verification_at <= %s
                         AND cev.accepted_at <= %s
                         AND cce.access_status = 'ACCESSED'
                         AND cce.stance = 'SUPPORT'
                         AND cce.retrieved_at IS NOT NULL
                         AND cce.retrieved_at <= %s
                         AND cce.access_attested_at IS NOT NULL
                         AND cce.access_attested_at <= %s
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
            WHERE te.theme_id = %s
              AND te.linked_at <= %s
            ORDER BY sr.source_symbol, sr.listing_start, sr.updated_at DESC
            """,
            (
                clock,
                clock,
                clock,
                clock,
                clock,
                clock,
                clock,
                int(theme_id),
                clock,
            ),
        )
        raw_rel_rows = cursor.fetchall()

        # 按 (source_symbol, listing_start) 聚合该主题下的关系证据
        rel_by_subject: dict[tuple[str, date], dict[str, Any]] = {}
        for (
            sym,
            ls_val,
            rel_kind,
            direction,
            mechanism,
            confidence,
            linked_at,
            updated_at,
            te_role,
            ev_id,
            ev_title,
            ev_verdict,
            ev_ver_at,
            ce_id,
            ce_url,
            ce_source,
            ce_stance,
            ce_access,
            ce_ret,
            ce_att,
            has_counter,
        ) in raw_rel_rows:
            if not isinstance(ls_val, date):
                continue
            tier, reasons = classify_relation_evidence_tier(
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
            key = (str(sym), ls_val)
            entry = rel_by_subject.setdefault(
                key,
                {
                    "source_symbol": str(sym),
                    "listing_start": ls_val,
                    "tiers": set(),
                    "evidences": [],
                    "directions": set(),
                    "relation_kinds": set(),
                },
            )
            entry["tiers"].add(tier)
            entry["directions"].add(str(direction or "UNKNOWN"))
            entry["relation_kinds"].add(str(rel_kind or "UNKNOWN"))
            attested_ok = bool(
                ce_access == "ACCESSED"
                and ce_ret is not None
                and ce_ret <= clock
                and ce_att is not None
                and ce_att <= clock
            )
            entry["evidences"].append(
                {
                    "catalyst_event_id": int(ev_id),
                    "event_title": str(ev_title),
                    "evidence_id": int(ce_id),
                    "url": str(ce_url),
                    "source_name": str(ce_source),
                    "stance": str(ce_stance),
                    "relation_kind": str(rel_kind),
                    "direction": str(direction),
                    "confidence": str(confidence),
                    "mechanism": str(mechanism),
                    "relation_tier": tier,
                    "unverified_reasons": reasons,
                    "access_status": "ACCESSED" if attested_ok else "UNVERIFIED",
                    "retrieved_at": ce_ret.isoformat() if attested_ok else None,
                    "access_attested_at": ce_att.isoformat() if attested_ok else None,
                    "linked_at": linked_at.isoformat() if linked_at else None,
                    "updated_at": updated_at.isoformat() if updated_at else None,
                }
            )

        # 确定每个主体的有效层级（反证优先于已证，已证优先于待核）
        for entry in rel_by_subject.values():
            tiers = entry["tiers"]
            if "DISPUTED_OR_COUNTER" in tiers:
                entry["effective_tier"] = "DISPUTED_OR_COUNTER"
            elif "VERIFIED" in tiers:
                entry["effective_tier"] = "VERIFIED"
            else:
                entry["effective_tier"] = "CANDIDATE_UNVERIFIED"
            # 选取最具代表性的方向与机制（优先 VERIFIED 证据）
            verified_evs = [
                e for e in entry["evidences"] if e["relation_tier"] == "VERIFIED"
            ]
            primary_ev = verified_evs[0] if verified_evs else entry["evidences"][0]
            entry["primary_relation_kind"] = primary_ev["relation_kind"]
            entry["primary_direction"] = primary_ev["direction"]
            entry["primary_mechanism"] = primary_ev["mechanism"]

        # 4. 读取当日合法确证 T0（按 (source_symbol, listing_start) 精确匹配）
        all_rel_syms = sorted({sym for sym, _ls in rel_by_subject.keys()})
        t0_by_subject: dict[tuple[str, date], dict[str, Any]] = {}
        if all_rel_syms:
            cursor.execute(
                """
                SELECT e.limit_event_id, e.source_symbol, e.listing_start,
                       e.board_at_t0, e.raw_limit_price, e.t0_evidence_quality,
                       e.t0_streak_exact, e.t0_streak_lower_bound,
                       e.birth_platform_breakout, e.birth_trend_acceleration,
                       e.birth_d2_scenario, e.birth_d2_status,
                       e.birth_board_resonance, e.birth_labels_recorded_at,
                       latest_a.review_status AS t0_review_status,
                       latest_a.attribution_grade AS t0_attribution_grade,
                       latest_a.research_date AS t0_assessment_date,
                       latest_a.summary AS t0_assessment_summary,
                       latest_a.counterpoints AS t0_counterpoints
                FROM stock.limit_research_event e
                JOIN stock.limit_research_coverage_day cov
                  ON cov.trade_date = e.t0_session AND NOT cov.needs_refresh
                LEFT JOIN LATERAL (
                    SELECT a.review_status, a.attribution_grade, a.research_date,
                           a.summary, a.counterpoints
                    FROM stock.limit_catalyst_assessment a
                    WHERE a.limit_event_id = e.limit_event_id
                      AND (%s::date IS NULL OR a.research_date <= %s)
                      AND a.accepted_at <= %s
                    ORDER BY a.research_date DESC, a.accepted_at DESC
                    LIMIT 1
                ) latest_a ON TRUE
                WHERE e.t0_session = %s
                  AND e.currently_confirmed
                  AND e.source_symbol = ANY(%s::text[])
                  AND e.listing_start IS NOT NULL
                ORDER BY e.limit_event_id
                """,
                (research_date, research_date, clock, session, all_rel_syms),
            )
            for (
                ev_id,
                sym,
                ls_val,
                board_t0,
                raw_lim_px,
                t0_qual,
                s_exact,
                s_lb,
                b_platform_bo,
                b_trend_acc,
                b_d2_scen,
                b_d2_stat,
                b_board_res,
                b_labels_at,
                t0_rev_st,
                t0_grade,
                t0_rev_day,
                t0_sum,
                t0_cp,
            ) in cursor.fetchall():
                if not isinstance(ls_val, date):
                    continue
                birth_labels: list[str] = []
                if b_platform_bo is True:
                    birth_labels.append("PLATFORM_BREAKOUT")
                if b_trend_acc is True:
                    birth_labels.append("TREND_ACCELERATION")
                if b_d2_stat == "SELECTED" and b_d2_scen:
                    birth_labels.append(f"D2:{b_d2_scen}")
                if b_board_res is True:
                    birth_labels.append("BOARD_RESONANCE")
                t0_by_subject[(str(sym), ls_val)] = {
                    "limit_event_id": int(ev_id),
                    "source_symbol": str(sym),
                    "listing_start": ls_val,
                    "board_at_t0": board_t0,
                    "raw_limit_price": _to_float_or_none(raw_lim_px),
                    "t0_evidence_quality": t0_qual,
                    "t0_streak_exact": int(s_exact) if s_exact is not None else None,
                    "t0_streak_lower_bound": int(s_lb) if s_lb is not None else None,
                    "birth_labels": birth_labels,
                    "birth_labels_recorded_at": b_labels_at.isoformat()
                    if b_labels_at is not None
                    else None,
                    # 独立 T0 处置状态：绝不拿主题证据自动赋值
                    "t0_review_status": str(t0_rev_st) if t0_rev_st else "NOT_ASSESSED",
                    "t0_attribution_grade": str(t0_grade) if t0_grade else "UNKNOWN",
                    "t0_assessment_date": t0_rev_day.isoformat()
                    if isinstance(t0_rev_day, date)
                    else None,
                    "t0_assessment_summary": t0_sum,
                    "t0_counterpoints": t0_cp,
                }

        # 5. 读取当日合法行业快照以计算跨行业状态
        snaps_today = resolve_r03_board_snapshots_in_cursor(cursor, session=session)
        industry_snap_id = snaps_today.get("INDUSTRY")
        industries_by_sym = _load_symbol_industries_for_session_in_cursor(
            cursor,
            industry_snapshot_id=industry_snap_id,
            symbols=all_rel_syms,
        )

        # 统计当日涨停 T0 的跨行业状态
        v_pos_t0: set[tuple[str, str]] = set()
        v_neg_t0: set[tuple[str, str]] = set()
        cand_t0: set[tuple[str, str]] = set()
        disp_t0: set[tuple[str, str]] = set()
        for subj, info in rel_by_subject.items():
            if subj not in t0_by_subject:
                continue
            key_s = (subj[0], subj[1].isoformat())
            tier = info["effective_tier"]
            if tier == "VERIFIED":
                if str(info["primary_direction"]).upper() == "NEGATIVE":
                    v_neg_t0.add(key_s)
                else:
                    v_pos_t0.add(key_s)
            elif tier == "DISPUTED_OR_COUNTER":
                disp_t0.add(key_s)
            else:
                cand_t0.add(key_s)

        ci_eval = _evaluate_cross_industry_status(
            verified_positive_subjects=v_pos_t0,
            verified_negative_subjects=v_neg_t0,
            candidate_subjects=cand_t0,
            disputed_subjects=disp_t0,
            industry_snapshot_id=industry_snap_id,
            industries_by_symbol=industries_by_sym,
        )

        # 6. 读取证券简称与最新公司研究状态（catalyst_stock_day，严格同上市段）
        stock_names: dict[str, str] = {}
        if all_rel_syms:
            cursor.execute(
                """
                SELECT DISTINCT ON (b.source_symbol) b.source_symbol, b.code_name
                FROM stock.source_baostock_stock_basic b
                JOIN stock.source_captures c
                  ON c.capture_id = b.source_capture_id
                WHERE b.source_symbol = ANY(%s::text[])
                  AND c.provider = 'BAOSTOCK'
                  AND c.range_end_session <= %s
                ORDER BY b.source_symbol, b.source_capture_id DESC
                """,
                (all_rel_syms, cutoff),
            )
            for sym, cname in cursor.fetchall():
                stock_names[str(sym)] = str(cname or sym)

        company_review_by_subject: dict[tuple[str, date], dict[str, Any]] = {}
        valid_subjects = sorted(rel_by_subject.keys())
        if valid_subjects:
            cursor.execute(
                """
                WITH wanted AS (
                    SELECT * FROM unnest(%s::text[], %s::date[]) AS k(source_symbol, listing_start)
                )
                SELECT DISTINCT ON (r.source_symbol, r.listing_start)
                       r.source_symbol, r.listing_start, r.research_date,
                       r.review_status, r.summary, r.risk_summary, r.hypotheses
                FROM stock.catalyst_stock_day r
                JOIN wanted w
                  ON w.source_symbol = r.source_symbol
                 AND w.listing_start = r.listing_start
                WHERE (%s::date IS NULL OR r.research_date <= %s)
                  AND r.accepted_at <= %s
                ORDER BY r.source_symbol, r.listing_start, r.research_date DESC, r.accepted_at DESC
                """,
                (
                    [s[0] for s in valid_subjects],
                    [s[1] for s in valid_subjects],
                    research_date,
                    research_date,
                    clock,
                ),
            )
            for sym, ls_val, rdate, rstatus, rsum, rrisk, rhyp in cursor.fetchall():
                if not isinstance(ls_val, date):
                    continue
                company_review_by_subject[(str(sym), ls_val)] = {
                    "research_date": rdate.isoformat()
                    if isinstance(rdate, date)
                    else None,
                    "review_status": str(rstatus),
                    "summary": rsum,
                    "risk_summary": rrisk,
                    "hypotheses": rhyp if isinstance(rhyp, list) else [],
                }

        # 7. 根据 member_scope 构建候选列表（LIMIT_UP vs NON_LIMIT_UP 已证产业同类）
        candidate_subjects: list[tuple[str, date]] = []
        non_limit_candidate_unverified_count = 0
        non_limit_disputed_count = 0
        non_limit_ineligible_count = 0
        non_limit_unknown_eligibility_count = 0
        non_limit_coverage_available: bool | None = None

        if scope == "LIMIT_UP":
            candidate_subjects = [
                subj for subj in valid_subjects if subj in t0_by_subject
            ]
            # 排序：VERIFIED 优先 → DISPUTED → CANDIDATE_UNVERIFIED → 稳定键
            tier_rank = {
                "VERIFIED": 0,
                "DISPUTED_OR_COUNTER": 1,
                "CANDIDATE_UNVERIFIED": 2,
            }
            candidate_subjects.sort(
                key=lambda subj: (
                    tier_rank.get(rel_by_subject[subj]["effective_tier"], 9),
                    0
                    if str(rel_by_subject[subj]["primary_direction"]).upper()
                    != "NEGATIVE"
                    else 1,
                    t0_by_subject[subj]["limit_event_id"],
                )
            )
        else:
            # NON_LIMIT_UP：仅限已证产业关系（VERIFIED）且当日非涨停，且核验当日合法可评估资格（不重算全市场）
            verified_non_t0 = []
            for subj in valid_subjects:
                if subj in t0_by_subject:
                    continue
                tier = rel_by_subject[subj]["effective_tier"]
                if tier == "VERIFIED":
                    verified_non_t0.append(subj)
                elif tier == "DISPUTED_OR_COUNTER":
                    non_limit_disputed_count += 1
                else:
                    non_limit_candidate_unverified_count += 1

            # 复用现役 limit_eligibility 与 _classify 严格三态核验该小集合当日可评估资格与上市段一致性
            if verified_non_t0:
                from stock_a.research.limit_research import _classify

                cursor.execute(
                    """
                    SELECT directory_capture_id, stock_basic_capture_id
                    FROM stock.limit_research_coverage_day
                    WHERE trade_date = %s AND NOT needs_refresh
                    """,
                    (session,),
                )
                cov_row = cursor.fetchone()
                non_limit_coverage_available = cov_row is not None
                if cov_row:
                    ev_map, ls_map, _in_dir = load_limit_symbol_evidence_in_cursor(
                        cursor,
                        session=session,
                        cutoff=cutoff,
                        symbols=[s[0] for s in verified_non_t0],
                        directory_capture_id=cov_row[0],
                        stock_basic_capture_id=cov_row[1],
                    )
                    for subj in verified_non_t0:
                        sym, rel_ls = subj
                        ev_obj = ev_map.get(sym)
                        cur_ls = ls_map.get(sym)
                        if ev_obj is None or cur_ls != rel_ls:
                            non_limit_unknown_eligibility_count += 1
                            continue
                        cls_result = _classify(ev_obj)
                        if cls_result == "close_not_limit_up":
                            candidate_subjects.append(subj)
                        elif cls_result in {
                            "unknown_eligibility",
                            "unknown_st",
                            "missing_raw_or_limit",
                            "unknown_limit",
                        }:
                            non_limit_unknown_eligibility_count += 1
                        else:
                            non_limit_ineligible_count += 1
                else:
                    # 当日无有效涨停覆盖时绝不把未知混作已证非涨停，全部单列未知资格
                    non_limit_unknown_eligibility_count += len(verified_non_t0)

        # 8. 批量加载正式 D0/D1/D2/RPS/LOO/Risk/Priority 信号（复用 members 子模块）
        cand_syms = [s[0] for s in candidate_subjects]
        ls_by_sym = {s[0]: s[1] for s in candidate_subjects}
        ctx_by_sym, module_readiness = _load_formal_signals_and_context_batch_in_cursor(
            cursor,
            session=session,
            prev_session=prev_session,
            cutoff=cutoff,
            symbols=cand_syms,
            listing_start_by_symbol=ls_by_sym,
            board_kind="INDUSTRY",
            board_native_id="",
        )

        # 如在 NON_LIMIT_UP 模式下指定 peer_category 筛选，先精确分类再分页
        peer_category_counts = {
            "PEER_WITH_STRUCTURE_SIGNAL": 0,
            "PEER_WITHOUT_STRUCTURE_SIGNAL": 0,
            "PEER_STRUCTURE_INPUT_UNKNOWN": 0,
        }
        filtered_subjects: list[tuple[str, date]] = []
        for subj in candidate_subjects:
            sym = subj[0]
            ctx = ctx_by_sym.get(sym, {})
            pcat = (
                _classify_peer_structure_state(ctx) if scope == "NON_LIMIT_UP" else None
            )
            if pcat is not None:
                peer_category_counts[pcat] = peer_category_counts.get(pcat, 0) + 1
                if peer_filter is not None and pcat != peer_filter:
                    continue
            filtered_subjects.append(subj)

        total = len(filtered_subjects)
        safe_offset = max(0, int(offset))
        safe_limit = max(1, min(100, int(limit)))
        page_subjects = filtered_subjects[safe_offset : safe_offset + safe_limit]

        # 9. 对当前页有界加载真实财务/估值对照（M05-03：仅 <= 50 股，严格披露时钟与上市段）
        fin_by_sym = _load_bounded_financial_comparison_in_cursor(
            cursor,
            symbols_with_listing=page_subjects,
            session=session,
            report_day=report_day,
            clock=clock,
        )

        items: list[dict[str, Any]] = []
        for subj in page_subjects:
            sym, ls_val = subj
            rel = rel_by_subject[subj]
            t0 = t0_by_subject.get(subj)
            ctx = ctx_by_sym.get(sym, {})
            comp = company_review_by_subject.get(subj)
            fin = fin_by_sym.get(sym, {})
            inds = list(industries_by_sym.get(sym) or ())
            items.append(
                {
                    "source_symbol": sym,
                    "stock_name": stock_names.get(sym, sym),
                    "listing_start": ls_val.isoformat(),
                    "industries": [
                        {"board_native_id": bid, "board_name": bname}
                        for bid, bname in inds
                    ],
                    "relation_tier": rel["effective_tier"],
                    "relation_kind": rel["primary_relation_kind"],
                    "direction": rel["primary_direction"],
                    "mechanism": rel["primary_mechanism"],
                    "relation_evidences": rel["evidences"],
                    "is_limit_up_today": t0 is not None,
                    "limit_event_id": t0["limit_event_id"] if t0 else None,
                    "board_at_t0": t0["board_at_t0"] if t0 else None,
                    "t0_streak_exact": t0["t0_streak_exact"] if t0 else None,
                    "t0_streak_lower_bound": t0["t0_streak_lower_bound"]
                    if t0
                    else None,
                    "t0_review_status": t0["t0_review_status"] if t0 else None,
                    "t0_attribution_grade": t0["t0_attribution_grade"] if t0 else None,
                    "t0_assessment_date": t0["t0_assessment_date"] if t0 else None,
                    "t0_assessment_summary": t0["t0_assessment_summary"]
                    if t0
                    else None,
                    "t0_counterpoints": t0["t0_counterpoints"] if t0 else None,
                    "company_review_status": comp["review_status"]
                    if comp
                    else "NOT_RESEARCHED",
                    "company_review_date": comp["research_date"] if comp else None,
                    "company_review_summary": comp["summary"] if comp else None,
                    "company_risk_summary": comp["risk_summary"] if comp else None,
                    "company_hypotheses": comp["hypotheses"] if comp else [],
                    "peer_category": _classify_peer_structure_state(ctx)
                    if scope == "NON_LIMIT_UP"
                    else None,
                    "d0_state": ctx.get("d0_state", "UNKNOWN"),
                    "d1_state": ctx.get("d1_state", "UNKNOWN"),
                    "d2_state": ctx.get("d2_state", "UNKNOWN"),
                    "rps20": ctx.get("rps20"),
                    "rps_change": ctx.get("rps_change"),
                    "risk_level": ctx.get("risk_level"),
                    "priority_rank": ctx.get("priority_rank"),
                    "loo": ctx.get("loo"),
                    "financial": fin,
                }
            )

        # 汇总当前页财务方向分布（诚实展示差异，绝不把不同方向强归为共同改善）
        fin_directions: dict[str, int] = {}
        for it in items:
            d_code = str(
                (it.get("financial") or {}).get("financial_direction") or "UNKNOWN"
            )
            fin_directions[d_code] = fin_directions.get(d_code, 0) + 1

        response_status = "AVAILABLE"
        non_limit_eligibility_status: str | None = None
        if scope == "NON_LIMIT_UP":
            if non_limit_coverage_available is False:
                response_status = "NOT_COMPUTED"
                non_limit_eligibility_status = "COVERAGE_MISSING"
            elif non_limit_coverage_available is None:
                response_status = "AVAILABLE"
                non_limit_eligibility_status = "NO_VERIFIED_CANDIDATES"
            elif non_limit_unknown_eligibility_count > 0:
                if len(candidate_subjects) == 0 and non_limit_ineligible_count == 0:
                    response_status = "UNKNOWN"
                    non_limit_eligibility_status = "ALL_UNKNOWN"
                else:
                    response_status = "PARTIAL"
                    non_limit_eligibility_status = "PARTIAL_UNKNOWN"
            else:
                response_status = "AVAILABLE"
                non_limit_eligibility_status = "COMPLETE"

        return {
            "view": "theme_members",
            "status": response_status,
            "target_session": session.isoformat(),
            "research_date": research_date.isoformat() if research_date else None,
            "theme_id": int(theme_id),
            "member_scope": scope,
            "peer_category": peer_filter,
            "theme": theme_meta,
            "events": theme_events,
            "summary": {
                "cross_industry_status": ci_eval["cross_industry_status"],
                "is_cross_industry_confirmed": ci_eval["is_cross_industry_confirmed"],
                "distinct_industry_count": ci_eval["distinct_industry_count"],
                "industry_names": ci_eval["industry_names"],
                "status_note": ci_eval["status_note"],
                "verified_t0_beneficiary_count": len(v_pos_t0),
                "verified_t0_negative_count": len(v_neg_t0),
                "candidate_unverified_t0_count": len(cand_t0),
                "disputed_t0_count": len(disp_t0),
                "non_limit_candidate_unverified_excluded_count": non_limit_candidate_unverified_count,
                "non_limit_disputed_excluded_count": non_limit_disputed_count,
                "non_limit_ineligible_excluded_count": non_limit_ineligible_count,
                "non_limit_unknown_eligibility_excluded_count": non_limit_unknown_eligibility_count,
                "non_limit_coverage_available": non_limit_coverage_available,
                "non_limit_eligibility_status": non_limit_eligibility_status,
                "peer_category_counts": peer_category_counts
                if scope == "NON_LIMIT_UP"
                else None,
                "page_financial_directions": fin_directions,
                "module_readiness": module_readiness,
                "policy_note": (
                    "未涨停已证产业同类仅在涨停专题内部观察，绝不写入正式选股/Priority/Focus/Cohort；"
                    "概念标签与未核关系不自动列入已证产业同类；主题证据不自动赋值独立 T0 归因。"
                ),
            },
            "total": total,
            "offset": safe_offset,
            "limit": safe_limit,
            "has_more": (safe_offset + len(items)) < total,
            "items": items,
        }
