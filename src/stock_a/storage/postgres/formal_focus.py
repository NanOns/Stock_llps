"""正式 Focus 每日跟踪队列的 PG 持久化与只读查询（ALG-33 / §11.8）。"""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping, Sequence

from stock_a.research.entry_context.sessions import _load_calendar
from stock_a.research.state import CONTRACT as D2_CONTRACT
from stock_a.research.state import Rules as D2Rules
from stock_a.storage.postgres.data_jobs import (
    check_d2_lifecycle_day_completion_in_cursor,
)
from stock_a.storage.postgres.source_raw import _transaction

_FOCUS_COLUMNS = (
    "target_session",
    "entity_id",
    "source_symbol",
    "identity_quality",
    "episode_id",
    "parent_episode_id",
    "scenario",
    "display_maturity",
    "tracking_status",
    "birth_session",
    "last_verified_event_date",
    "last_verified_event_type",
    "exit_session",
    "exit_reason",
    "linked_anchor_id",
    "failure_level_numerator",
    "failure_level_denominator",
    "risk_tier",
    "is_archived",
    "is_pinned",
    "research_mode",
)


def persist_formal_focus_day_facts(
    config: Mapping[str, Any],
    *,
    target_session: date,
    rows: Sequence[tuple[Any, ...]],
) -> dict[str, Any]:
    """在单事务内按target_session/episode稳定键幂等写入Focus队列。"""
    with _transaction(config, write=True, statement_timeout_ms=90000) as (
        _,
        cursor,
        _,
    ):
        inserted = 0
        seen: set[str] = set()
        if rows:
            placeholders = ", ".join(["%s"] * len(_FOCUS_COLUMNS))
            cols_sql = ", ".join(_FOCUS_COLUMNS)
            updates = ", ".join(
                f"{column}=EXCLUDED.{column}"
                for column in _FOCUS_COLUMNS
                if column
                not in {"target_session", "episode_id", "is_archived", "is_pinned"}
            )
            for row in rows:
                if len(row) != len(_FOCUS_COLUMNS):
                    raise ValueError("正式Focus写入列数不匹配")
                seen.add(str(row[4]))
                cursor.execute(
                    f"""INSERT INTO stock.formal_focus_episode_day_facts ({cols_sql})
                        VALUES ({placeholders})
                        ON CONFLICT (target_session, episode_id) DO UPDATE SET
                        {updates}, updated_at=clock_timestamp()
                        RETURNING id""",
                    row,
                )
            inserted = len(rows)
        if seen:
            cursor.execute(
                """DELETE FROM stock.formal_focus_episode_day_facts
                   WHERE target_session=%s AND NOT (episode_id=ANY(%s))""",
                (target_session, sorted(seen)),
            )
        else:
            cursor.execute(
                "DELETE FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
                (target_session,),
            )
        deleted = cursor.rowcount
        cursor.execute(
            "SELECT episode_id FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
            (target_session,),
        )
        if len(seen) != len(rows) or {str(row[0]) for row in cursor.fetchall()} != seen:
            raise ValueError("正式Focus同事务读回未闭合至实际Episode集合")
        from stock_a.storage.postgres import completeness_ledger

        completeness_ledger.complete_module_write_in_cursor(
            cursor,
            module_code="FORMAL_FOCUS",
            target_session=target_session,
            row_count=len(rows),
            expected_row_count=len(rows),
        )
    return {
        "target_session": target_session.isoformat(),
        "inserted_rows": inserted,
        "deleted_rows": deleted,
        "status": "PERSISTED",
    }


def read_formal_focus_page(
    config: Mapping[str, Any],
    *,
    target_session: date,
    include_exited: bool = False,
    include_archived: bool = False,
    symbol: str | None = None,
    q: str | None = None,
    tracking_status: str | None = None,
    scenario: str | None = None,
    risk_tier: str | None = None,
    dedup_by_stock: bool = False,
    sort_by: str | None = None,
    offset: int = 0,
    limit: int = 30,
) -> dict[str, Any]:
    """按 FOCUS_RECENCY_ORDER_R1 或系统强度指标只读查询正式 Focus 队列（支持多维筛选、个股合并与分面计数）。"""
    if offset < 0 or not 1 <= limit <= 100:
        raise ValueError("正式Focus分页参数无效")
    if sort_by is not None and sort_by not in {"recency", "rps20", "priority_rank"}:
        raise ValueError(f"正式Focus排序字段枚举无效：{sort_by}")
    allowed_statuses = {
        "ACTIVE",
        "PAUSED_UNKNOWN",
        "PAUSED_NOT_QUALIFIED",
        "EXITED",
        "INVALIDATED",
        "EXPIRED",
    }
    if tracking_status is not None and tracking_status not in allowed_statuses:
        raise ValueError(f"正式Focus跟踪状态枚举无效：{tracking_status}")
    allowed_scenarios = {
        "CORE_EARLY",
        "LAUNCH_CONFIRM",
        "RECOVERY_TURN",
        "STRONG_PULLBACK",
        "TREND_CONTINUE",
    }
    if scenario is not None and scenario not in allowed_scenarios:
        raise ValueError(f"正式Focus场景枚举无效：{scenario}")
    allowed_risks = {"LOW", "MEDIUM", "HIGH", "EXTREME", "NONE", "UNKNOWN"}
    if risk_tier is not None and risk_tier not in allowed_risks:
        raise ValueError(f"正式Focus风险等级枚举无效：{risk_tier}")
    keyword = str(q).strip() if q is not None and str(q).strip() else None
    with _transaction(config, write=False, statement_timeout_ms=15000) as (
        _,
        cursor,
        _,
    ):
        calendar_data, _, _, _ = _load_calendar(target_session)
        calendar_id = str(calendar_data.get("calendar_id") or "CN_A_SHARE_OFFICIAL")
        rule_identity = D2Rules(D2_CONTRACT, 2, 10, 3, 3).identity
        d2_completion = check_d2_lifecycle_day_completion_in_cursor(
            cursor,
            target_session=target_session,
            calendar_id=calendar_id,
            rule_identity=rule_identity,
        )
        from stock_a.storage.postgres.completeness_ledger import (
            get_module_session_read_state_in_cursor,
        )

        focus_state = get_module_session_read_state_in_cursor(
            cursor,
            module_code="FORMAL_FOCUS",
            target_session=target_session,
            legacy_readback=True,
        )
        if not d2_completion.get("is_complete") or focus_state["blocked"]:
            return {
                "status": focus_state["status"]
                if focus_state["blocked"]
                else "NOT_COMPUTED",
                "reason_code": d2_completion.get("reason")
                or "D2_LIFECYCLE_NOT_COMPUTED",
                "target_session": target_session.isoformat(),
                "order": "FOCUS_RECENCY_ORDER_R1",
                "total": 0,
                "facets": {},
                "items": [],
                "page": {"offset": offset, "limit": limit, "next_offset": None},
                "non_pit_disclosure": "NON_PIT_RETROSPECTIVE",
            }

        cursor.execute(
            """SELECT p.status,p.expected_rows,p.verified_rows,p.completed_at
               FROM stock.data_job_progress p
               JOIN stock.data_jobs j ON j.job_id=p.job_id
               WHERE p.target_session=%s
                 AND p.business_table='stock.formal_focus_episode_day_facts'
                 AND NOT (p.status='NO_CHANGE' AND p.completed_at IS NULL
                          AND p.expected_rows IS NULL)
               ORDER BY COALESCE(p.updated_at,j.updated_at) DESC,p.job_id DESC
               LIMIT 1""",
            (target_session,),
        )
        progress = cursor.fetchone()
        cursor.execute(
            "SELECT count(*) FROM stock.formal_focus_episode_day_facts WHERE target_session=%s",
            (target_session,),
        )
        stored_count = int(cursor.fetchone()[0] or 0)
        if (
            progress is None
            or progress[0] not in {"COMPLETED", "ALREADY_COMPLETE", "NO_CHANGE"}
            or progress[1] is None
            or progress[2] is None
            or progress[3] is None
            or int(progress[1]) != int(progress[2])
            or stored_count != int(progress[1])
        ):
            return {
                "status": "NOT_COMPUTED",
                "reason_code": "FORMAL_FOCUS_OUTPUT_NOT_COMPLETE",
                "target_session": target_session.isoformat(),
                "order": "FOCUS_RECENCY_ORDER_R1",
                "total": 0,
                "facets": {},
                "items": [],
                "page": {"offset": offset, "limit": limit, "next_offset": None},
                "non_pit_disclosure": "NON_PIT_RETROSPECTIVE",
            }

        # 先统计当前活跃范围的分面计数（帮助前端渲染状态/场景/风险筛选项的真实条数）
        base_where = ["target_session=%s"]
        base_params: list[Any] = [target_session]
        if not include_archived:
            base_where.append("is_archived IS FALSE")
        if not include_exited and tracking_status not in {
            "EXITED",
            "INVALIDATED",
            "EXPIRED",
        }:
            base_where.append("tracking_status=ANY(%s::text[])")
            base_params.append(["ACTIVE", "PAUSED_UNKNOWN", "PAUSED_NOT_QUALIFIED"])
        base_sql = " AND ".join(base_where)
        order_dedup = (
            "cs.rps20 DESC NULLS LAST, p.priority_rank ASC NULLS LAST, d.last_verified_event_date DESC, d.entity_id ASC"
            if sort_by == "rps20"
            else "p.priority_rank ASC NULLS LAST, cs.rps20 DESC NULLS LAST, d.last_verified_event_date DESC, d.entity_id ASC"
            if sort_by == "priority_rank"
            else "d.last_verified_event_date DESC, CASE d.display_maturity WHEN 'CONFIRMED' THEN 0 WHEN 'WARM' THEN 1 ELSE 2 END, d.entity_id ASC, d.episode_id ASC"
        )
        order_raw = (
            "cs.rps20 DESC NULLS LAST, p.priority_rank ASC NULLS LAST, f.last_verified_event_date DESC, f.entity_id ASC"
            if sort_by == "rps20"
            else "p.priority_rank ASC NULLS LAST, cs.rps20 DESC NULLS LAST, f.last_verified_event_date DESC, f.entity_id ASC"
            if sort_by == "priority_rank"
            else "f.last_verified_event_date DESC, f.entity_id ASC, f.episode_id ASC"
        )
        # 按个股优先选取主跟踪周期的通用 CTE（用于按个股去重展示，避免同一只股票因历史多父谱系重复出现）
        dedup_cte = f"""WITH base_rows AS (
            SELECT entity_id, source_symbol, identity_quality, episode_id, parent_episode_id,
                   scenario, display_maturity, tracking_status,
                   birth_session, last_verified_event_date, last_verified_event_type,
                   exit_session, exit_reason, linked_anchor_id,
                   failure_level_numerator, failure_level_denominator,
                   risk_tier, is_archived, is_pinned, research_mode
            FROM stock.formal_focus_episode_day_facts
            WHERE {base_sql}
        ),
        stock_counts AS (
            SELECT source_symbol,
                   count(*) AS episode_count,
                   array_agg(DISTINCT scenario ORDER BY scenario) AS scenarios
            FROM base_rows
            GROUP BY source_symbol
        ),
        dedup_rows AS (
            SELECT DISTINCT ON (b.source_symbol)
                   b.*,
                   sc.episode_count,
                   sc.scenarios
            FROM base_rows b
            JOIN stock_counts sc ON sc.source_symbol = b.source_symbol
            ORDER BY b.source_symbol,
                     CASE b.tracking_status
                       WHEN 'ACTIVE' THEN 0
                       WHEN 'PAUSED_NOT_QUALIFIED' THEN 1
                       WHEN 'PAUSED_UNKNOWN' THEN 2
                       ELSE 3
                     END,
                     CASE b.display_maturity
                       WHEN 'CONFIRMED' THEN 0
                       WHEN 'WARM' THEN 1
                       WHEN 'PREWATCH' THEN 2
                       ELSE 3
                     END,
                     (b.failure_level_numerator IS NULL),
                     b.last_verified_event_date DESC,
                     b.birth_session DESC,
                     b.episode_id ASC
        )"""

        cursor.execute(
            f"SELECT count(*), count(DISTINCT source_symbol) FROM stock.formal_focus_episode_day_facts WHERE {base_sql}",
            tuple(base_params),
        )
        total_episodes_in_scope, total_stocks_in_scope = cursor.fetchone()

        if dedup_by_stock:
            cursor.execute(
                f"{dedup_cte} SELECT tracking_status, count(*) FROM dedup_rows GROUP BY tracking_status",
                tuple(base_params),
            )
            by_status = {str(r[0]): int(r[1]) for r in cursor.fetchall()}
            cursor.execute(
                f"{dedup_cte} SELECT scenario, count(*) FROM dedup_rows GROUP BY scenario",
                tuple(base_params),
            )
            by_scenario = {str(r[0]): int(r[1]) for r in cursor.fetchall()}
            cursor.execute(
                f"{dedup_cte} SELECT risk_tier, count(*) FROM dedup_rows GROUP BY risk_tier",
                tuple(base_params),
            )
            by_risk = {str(r[0] or "UNKNOWN"): int(r[1]) for r in cursor.fetchall()}

            f_where: list[str] = ["1=1"]
            f_params: list[Any] = list(base_params)
            if tracking_status is not None:
                f_where.append("tracking_status=%s")
                f_params.append(tracking_status)
            if scenario is not None:
                f_where.append("scenario=%s")
                f_params.append(scenario)
            if risk_tier is not None:
                f_where.append("risk_tier=%s")
                f_params.append(risk_tier)
            if symbol is not None:
                f_where.append("source_symbol=%s")
                f_params.append(symbol)
            if keyword is not None:
                like_pat = f"%{keyword}%"
                f_where.append(
                    """(
                        source_symbol ILIKE %s
                        OR entity_id ILIKE %s
                        OR EXISTS (
                            SELECT 1 FROM stock.source_baostock_stock_basic sb
                            WHERE sb.source_symbol = dedup_rows.source_symbol
                              AND sb.code_name ILIKE %s
                        )
                    )"""
                )
                f_params.extend([like_pat, like_pat, like_pat])
            f_where_sql = " AND ".join(f_where)
            cursor.execute(
                f"{dedup_cte} SELECT count(*) FROM dedup_rows WHERE {f_where_sql}",
                tuple(f_params),
            )
            total = int(cursor.fetchone()[0] or 0)
            cursor.execute(
                f"""{dedup_cte}
                    SELECT d.entity_id, d.source_symbol, d.identity_quality, d.episode_id, d.parent_episode_id,
                           d.scenario, d.display_maturity, d.tracking_status,
                           d.birth_session, d.last_verified_event_date, d.last_verified_event_type,
                           d.exit_session, d.exit_reason, d.linked_anchor_id,
                           d.failure_level_numerator, d.failure_level_denominator,
                           d.risk_tier, d.is_archived, d.is_pinned, d.research_mode,
                           d.episode_count, d.scenarios,
                           cs.rps20, cs.rps5, p.priority_rank
                    FROM dedup_rows d
                    LEFT JOIN stock.source_cross_section_day_facts cs
                      ON cs.source_symbol = d.source_symbol AND cs.target_session = %s
                    LEFT JOIN stock.stock_priority_day_facts p
                      ON p.source_symbol = d.source_symbol AND p.target_session = %s
                    WHERE {f_where_sql.replace("dedup_rows.", "d.").replace("tracking_status=", "d.tracking_status=").replace("scenario=", "d.scenario=").replace("risk_tier=", "d.risk_tier=").replace("source_symbol=", "d.source_symbol=").replace("source_symbol ILIKE", "d.source_symbol ILIKE").replace("entity_id ILIKE", "d.entity_id ILIKE")}
                    ORDER BY {order_dedup}
                    LIMIT %s OFFSET %s""",
                (
                    *base_params,
                    target_session,
                    target_session,
                    *f_params[len(base_params) :],
                    limit,
                    offset,
                ),
            )
            raw_rows = cursor.fetchall()
        else:
            cursor.execute(
                f"""SELECT tracking_status, count(*)
                    FROM stock.formal_focus_episode_day_facts
                    WHERE {base_sql}
                    GROUP BY tracking_status""",
                tuple(base_params),
            )
            by_status = {str(r[0]): int(r[1]) for r in cursor.fetchall()}
            cursor.execute(
                f"""SELECT scenario, count(*)
                    FROM stock.formal_focus_episode_day_facts
                    WHERE {base_sql}
                    GROUP BY scenario""",
                tuple(base_params),
            )
            by_scenario = {str(r[0]): int(r[1]) for r in cursor.fetchall()}
            cursor.execute(
                f"""SELECT risk_tier, count(*)
                    FROM stock.formal_focus_episode_day_facts
                    WHERE {base_sql}
                    GROUP BY risk_tier""",
                tuple(base_params),
            )
            by_risk = {str(r[0] or "UNKNOWN"): int(r[1]) for r in cursor.fetchall()}

            where_parts = list(base_where)
            params = list(base_params)
            if tracking_status is not None:
                where_parts.append("tracking_status=%s")
                params.append(tracking_status)
            if scenario is not None:
                where_parts.append("scenario=%s")
                params.append(scenario)
            if risk_tier is not None:
                where_parts.append("risk_tier=%s")
                params.append(risk_tier)
            if symbol is not None:
                where_parts.append("source_symbol=%s")
                params.append(symbol)
            if keyword is not None:
                like_pat = f"%{keyword}%"
                where_parts.append(
                    """(
                        source_symbol ILIKE %s
                        OR entity_id ILIKE %s
                        OR EXISTS (
                            SELECT 1 FROM stock.source_baostock_stock_basic sb
                            WHERE sb.source_symbol = formal_focus_episode_day_facts.source_symbol
                              AND sb.code_name ILIKE %s
                        )
                    )"""
                )
                params.extend([like_pat, like_pat, like_pat])
            where_sql = " AND ".join(where_parts)

            cursor.execute(
                f"SELECT count(*) FROM stock.formal_focus_episode_day_facts WHERE {where_sql}",
                tuple(params),
            )
            total = int(cursor.fetchone()[0] or 0)
            cursor.execute(
                f"""SELECT f.entity_id, f.source_symbol, f.identity_quality, f.episode_id, f.parent_episode_id,
                           f.scenario, f.display_maturity, f.tracking_status,
                           f.birth_session, f.last_verified_event_date, f.last_verified_event_type,
                           f.exit_session, f.exit_reason, f.linked_anchor_id,
                           f.failure_level_numerator, f.failure_level_denominator,
                           f.risk_tier, f.is_archived, f.is_pinned, f.research_mode,
                           1 AS episode_count, ARRAY[f.scenario] AS scenarios,
                           cs.rps20, cs.rps5, p.priority_rank
                    FROM stock.formal_focus_episode_day_facts f
                    LEFT JOIN stock.source_cross_section_day_facts cs
                      ON cs.source_symbol = f.source_symbol AND cs.target_session = %s
                    LEFT JOIN stock.stock_priority_day_facts p
                      ON p.source_symbol = f.source_symbol AND p.target_session = %s
                    WHERE {where_sql.replace("formal_focus_episode_day_facts.", "f.").replace("target_session=", "f.target_session=").replace("tracking_status=", "f.tracking_status=").replace("is_archived", "f.is_archived").replace("scenario=", "f.scenario=").replace("risk_tier=", "f.risk_tier=").replace("source_symbol=", "f.source_symbol=").replace("source_symbol ILIKE", "f.source_symbol ILIKE").replace("entity_id ILIKE", "f.entity_id ILIKE")}
                    ORDER BY {order_raw}
                    LIMIT %s OFFSET %s""",
                (target_session, target_session, *params, limit, offset),
            )
            raw_rows = cursor.fetchall()
        symbols = sorted({str(r[1]) for r in raw_rows if r[1]})
        name_map: dict[str, str] = {}
        if symbols:
            cursor.execute(
                """SELECT DISTINCT ON (source_symbol) source_symbol, code_name
                   FROM stock.source_baostock_stock_basic
                   WHERE source_symbol = ANY(%s::text[])
                   ORDER BY source_symbol, id DESC""",
                (symbols,),
            )
            name_map = {str(s): str(n) for s, n in cursor.fetchall() if s and n}
        items = [
            {
                "entity_id": row[0],
                "source_symbol": row[1],
                "stock_name": name_map.get(str(row[1])) if row[1] else None,
                "identity_quality": row[2],
                "episode_id": row[3],
                "parent_episode_id": row[4],
                "scenario": row[5],
                "display_maturity": row[6],
                "tracking_status": row[7],
                "birth_session": row[8].isoformat(),
                "last_verified_event_date": row[9].isoformat(),
                "last_verified_event_type": row[10],
                "exit_session": row[11].isoformat() if row[11] else None,
                "exit_reason": row[12],
                "linked_anchor_id": row[13],
                "failure_level": (
                    {"numerator": str(row[14]), "denominator": str(row[15])}
                    if row[14] is not None and row[15] is not None
                    else None
                ),
                "risk_tier": row[16],
                "is_archived": bool(row[17]),
                "is_pinned": bool(row[18]),
                "research_mode": row[19],
                "episode_count": int(row[20] or 1),
                "scenarios": list(row[21] or ()),
                "rps20": float(row[22]) if row[22] is not None else None,
                "rps5": float(row[23]) if row[23] is not None else None,
                "priority_rank": int(row[24]) if row[24] is not None else None,
            }
            for row in raw_rows
        ]
    return {
        "status": "AVAILABLE",
        "target_session": target_session.isoformat(),
        "order": "FOCUS_RECENCY_ORDER_R1",
        "dedup_by_stock": dedup_by_stock,
        "total": total,
        "facets": {
            "total_episodes": int(total_episodes_in_scope or 0),
            "total_stocks": int(total_stocks_in_scope or 0),
            "by_status": by_status,
            "by_scenario": by_scenario,
            "by_risk": by_risk,
        },
        "items": items,
        "page": {
            "offset": offset,
            "limit": limit,
            "next_offset": offset + limit if offset + limit < total else None,
        },
        "non_pit_disclosure": "NON_PIT_RETROSPECTIVE",
    }
