"""全市场10项横截面因子（无损精确Fraction + 日级共享10端点依据）PG 持久化与只读查询（ALG-09/10/11）。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Any

from stock_a.domain.types import FieldValue, exact_number, unknown
from stock_a.research.cross_section import CROSS_SECTION_CONTRACT_VERSION
from stock_a.storage.postgres.source_raw import RawSourcePgError, _transaction

_FIELD_DB_COLS = (
    ("cross.rps5", "rps5"),
    ("cross.rps20", "rps20"),
    ("cross.rps5_delta1_pp", "rps5_delta1_pp"),
    ("cross.rps5_delta3_pp", "rps5_delta3_pp"),
    ("cross.rps20_delta1_pp", "rps20_delta1_pp"),
    ("cross.rps20_delta3_pp", "rps20_delta3_pp"),
    ("cross.rel_market_1", "rel_market_1"),
    ("cross.rel_market_3", "rel_market_3"),
    ("cross.rel_market_5", "rel_market_5"),
    ("cross.rel_market_20", "rel_market_20"),
)

_ENDPOINT_SPECS = (
    ("rps5_current", "RANK_RPS", 5, 0),
    ("rps5_minus1", "RANK_RPS", 5, 1),
    ("rps5_minus3", "RANK_RPS", 5, 3),
    ("rps20_current", "RANK_RPS", 20, 0),
    ("rps20_minus1", "RANK_RPS", 20, 1),
    ("rps20_minus3", "RANK_RPS", 20, 3),
    ("rel_market_1", "RELATIVE_MARKET", 1, 0),
    ("rel_market_3", "RELATIVE_MARKET", 3, 0),
    ("rel_market_5", "RELATIVE_MARKET", 5, 0),
    ("rel_market_20", "RELATIVE_MARKET", 20, 0),
)


def _to_db_numeric(
    fv: FieldValue, *, scale: int
) -> tuple[Decimal | None, str | None, str, str | None]:
    """同时生成展示/排序用定长 Decimal（带零边界保号）与无损精确有理分数文本。"""
    if fv.quality != "OBSERVED" or fv.value is None:
        return None, None, "UNKNOWN_DATA", fv.reason or "UNKNOWN_DATA"
    frac = exact_number(fv.value)
    exact_text = (
        f"{frac.numerator}/{frac.denominator}"
        if frac.denominator != 1
        else str(frac.numerator)
    )
    quantum = Decimal(10) ** (-scale)
    dec = (Decimal(frac.numerator) / Decimal(frac.denominator)).quantize(quantum)
    exact_sign = 1 if frac > 0 else (-1 if frac < 0 else 0)
    if exact_sign != 0 and dec == 0:
        dec = quantum if exact_sign > 0 else -quantum
    return dec, exact_text, "OBSERVED", None


def _build_endpoint_rows(
    *,
    target_session: date,
    price_capture_id: int | None,
    universe_capture_id: int | None,
    calendar_id: str,
    calendar_revision: str,
    contract_version: str,
    rank_meta: Mapping[str, Any],
    rel_meta: Mapping[str, Any],
) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    for ep_key, ep_kind, period, offset in _ENDPOINT_SPECS:
        info = (
            rank_meta.get(ep_key, {})
            if ep_kind == "RANK_RPS"
            else rel_meta.get(ep_key, {})
        )
        ep_date = info.get("endpoint_date")
        start_date = (
            info.get("return_start_date")
            if ep_kind == "RANK_RPS"
            else info.get("start_session")
        )
        u_id = info.get("universe_id")
        denom = int(info.get("denominator") or 0)
        known = int(info.get("known_count") or 0)
        unk = int(
            info.get("unknown_count")
            if info.get("unknown_count") is not None
            else max(0, denom - known)
        )
        avail = (
            ep_date is not None
            and start_date is not None
            and isinstance(u_id, str)
            and bool(u_id)
        )
        rows.append(
            (
                target_session,
                price_capture_id,
                universe_capture_id,
                calendar_id,
                calendar_revision,
                contract_version,
                ep_key,
                ep_kind,
                period,
                offset,
                "AVAILABLE" if avail else "UNAVAILABLE",
                ep_date if avail else None,
                start_date if avail else None,
                u_id if avail else None,
                denom,
                known,
                unk,
            )
        )
    return rows


def persist_cross_section_day_facts(
    config: Mapping[str, Any],
    *,
    batch_result: Mapping[str, Any],
    price_capture_id: int | None,
    universe_capture_id: int | None,
    universe_version: str | None = None,
    expected_source_symbols: Sequence[str],
    calendar_id: str,
    calendar_revision: str,
    pit_status: str = "NON_PIT_RETROSPECTIVE",
    on_changed_in_tx: Any = None,
) -> dict[str, Any]:
    """在单事务内幂等持久化或替换更新目标日全市场10项横截面因子与日级共享10端点依据。"""
    target_session: date = batch_result["target_date"]
    contract_version = str(
        batch_result.get("contract_version") or CROSS_SECTION_CONTRACT_VERSION
    )
    by_entity: Mapping[str, Mapping[str, FieldValue]] = batch_result["by_entity"]
    rank_meta = batch_result.get("rank_metadata") or {}
    rel_meta = batch_result["relative_metadata"]

    expected_symbols = set(expected_source_symbols)
    if expected_symbols != set(by_entity) or len(expected_symbols) != int(
        batch_result["target_universe_count"]
    ):
        raise ValueError("横截面输出与独立日期有效证券集合不一致")

    rows_to_insert: list[tuple[Any, ...]] = []
    for sym in sorted(by_entity):
        fields = by_entity[sym]
        vals: list[Any] = [
            target_session,
            sym,
            price_capture_id,
            universe_capture_id,
            "FORWARD_ADJUSTED",
            calendar_id,
            calendar_revision,
            contract_version,
            pit_status,
        ]
        exact_vals: list[str | None] = []
        for fid, col in _FIELD_DB_COLS:
            scale = 12 if col.startswith("rel_market_") else 10
            num, exact_text, qual, reason = _to_db_numeric(fields[fid], scale=scale)
            vals.extend((num, qual, reason))
            exact_vals.append(exact_text)
        vals.extend(
            (
                int(batch_result["target_universe_count"]),
                int(batch_result["rps5_known_count"]),
                int(batch_result["rps20_known_count"]),
                rel_meta["rel_market_1"]["start_session"],
                int(rel_meta["rel_market_1"]["denominator"]),
                int(rel_meta["rel_market_1"]["known_count"]),
                rel_meta["rel_market_3"]["start_session"],
                int(rel_meta["rel_market_3"]["denominator"]),
                int(rel_meta["rel_market_3"]["known_count"]),
                rel_meta["rel_market_5"]["start_session"],
                int(rel_meta["rel_market_5"]["denominator"]),
                int(rel_meta["rel_market_5"]["known_count"]),
                rel_meta["rel_market_20"]["start_session"],
                int(rel_meta["rel_market_20"]["denominator"]),
                int(rel_meta["rel_market_20"]["known_count"]),
                *exact_vals,
            )
        )
        rows_to_insert.append(tuple(vals))

    endpoint_rows = _build_endpoint_rows(
        target_session=target_session,
        price_capture_id=price_capture_id,
        universe_capture_id=universe_capture_id,
        calendar_id=calendar_id,
        calendar_revision=calendar_revision,
        contract_version=contract_version,
        rank_meta=rank_meta,
        rel_meta=rel_meta,
    )

    fact_columns = (
        "target_session",
        "source_symbol",
        "price_capture_id",
        "universe_capture_id",
        "price_coordinate",
        "calendar_id",
        "calendar_revision",
        "contract_version",
        "pit_status",
        "rps5",
        "rps5_quality",
        "rps5_reason",
        "rps20",
        "rps20_quality",
        "rps20_reason",
        "rps5_delta1_pp",
        "rps5_delta1_pp_quality",
        "rps5_delta1_pp_reason",
        "rps5_delta3_pp",
        "rps5_delta3_pp_quality",
        "rps5_delta3_pp_reason",
        "rps20_delta1_pp",
        "rps20_delta1_pp_quality",
        "rps20_delta1_pp_reason",
        "rps20_delta3_pp",
        "rps20_delta3_pp_quality",
        "rps20_delta3_pp_reason",
        "rel_market_1",
        "rel_market_1_quality",
        "rel_market_1_reason",
        "rel_market_3",
        "rel_market_3_quality",
        "rel_market_3_reason",
        "rel_market_5",
        "rel_market_5_quality",
        "rel_market_5_reason",
        "rel_market_20",
        "rel_market_20_quality",
        "rel_market_20_reason",
        "target_universe_count",
        "rps5_known_count",
        "rps20_known_count",
        "rel_market_1_start_session",
        "rel_market_1_denominator",
        "rel_market_1_known_count",
        "rel_market_3_start_session",
        "rel_market_3_denominator",
        "rel_market_3_known_count",
        "rel_market_5_start_session",
        "rel_market_5_denominator",
        "rel_market_5_known_count",
        "rel_market_20_start_session",
        "rel_market_20_denominator",
        "rel_market_20_known_count",
        "rps5_exact",
        "rps20_exact",
        "rps5_delta1_pp_exact",
        "rps5_delta3_pp_exact",
        "rps20_delta1_pp_exact",
        "rps20_delta3_pp_exact",
        "rel_market_1_exact",
        "rel_market_3_exact",
        "rel_market_5_exact",
        "rel_market_20_exact",
    )
    ep_columns = (
        "target_session",
        "price_capture_id",
        "universe_capture_id",
        "calendar_id",
        "calendar_revision",
        "contract_version",
        "endpoint_key",
        "endpoint_kind",
        "return_period",
        "offset_sessions",
        "endpoint_status",
        "endpoint_date",
        "return_start_date",
        "universe_id",
        "denominator_count",
        "known_count",
        "unknown_count",
    )

    try:
        with _transaction(config, write=True, statement_timeout_ms=30000) as (
            _,
            cursor,
            _,
        ):
            cursor.execute(
                f"SELECT {', '.join(fact_columns)} FROM stock.source_cross_section_day_facts WHERE target_session = %s",
                (target_session,),
            )
            existing = {r[1]: r for r in cursor.fetchall()}

            cursor.execute(
                f"SELECT {', '.join(ep_columns)} FROM stock.source_cross_section_endpoints WHERE target_session = %s",
                (target_session,),
            )
            existing_eps = {r[6]: r for r in cursor.fetchall()}
            expected = {r[1]: r for r in rows_to_insert}
            expected_eps = {r[6]: r for r in endpoint_rows}

            from stock_a.storage.postgres import completeness_ledger

            if existing == expected and existing_eps == expected_eps:
                completeness_ledger.complete_module_write_in_cursor(
                    cursor,
                    module_code="CROSS_SECTION",
                    target_session=target_session,
                    row_count=len(rows_to_insert),
                    expected_row_count=len(expected_symbols),
                    calendar_revision=calendar_revision,
                )
                return {
                    "status": "NO_CHANGE",
                    "target_session": target_session.isoformat(),
                    "row_count": len(rows_to_insert),
                    "endpoint_count": len(endpoint_rows),
                }

            target_symbols = sorted(expected)
            if target_symbols:
                cursor.execute(
                    """DELETE FROM stock.source_cross_section_day_facts
                       WHERE target_session = %s AND NOT (source_symbol = ANY(%s::text[]))""",
                    (target_session, target_symbols),
                )
            else:
                cursor.execute(
                    "DELETE FROM stock.source_cross_section_day_facts WHERE target_session = %s",
                    (target_session,),
                )

            target_ep_keys = sorted(expected_eps)
            if target_ep_keys:
                cursor.execute(
                    """DELETE FROM stock.source_cross_section_endpoints
                       WHERE target_session = %s AND NOT (endpoint_key = ANY(%s::text[]))""",
                    (target_session, target_ep_keys),
                )
            else:
                cursor.execute(
                    "DELETE FROM stock.source_cross_section_endpoints WHERE target_session = %s",
                    (target_session,),
                )

            placeholders = ", ".join(["%s"] * len(fact_columns))
            fact_updates = ", ".join(
                f"{col} = EXCLUDED.{col}"
                for col in fact_columns
                if col not in ("target_session", "source_symbol")
            )
            cursor.executemany(
                f"""INSERT INTO stock.source_cross_section_day_facts (
                        {", ".join(fact_columns)}
                    ) VALUES ({placeholders})
                    ON CONFLICT (target_session, source_symbol) DO UPDATE SET {fact_updates}""",
                rows_to_insert,
            )

            ep_placeholders = ", ".join(["%s"] * len(ep_columns))
            ep_updates = ", ".join(
                f"{col} = EXCLUDED.{col}"
                for col in ep_columns
                if col not in ("target_session", "endpoint_key")
            )
            cursor.executemany(
                f"""INSERT INTO stock.source_cross_section_endpoints (
                        {", ".join(ep_columns)}
                    ) VALUES ({ep_placeholders})
                    ON CONFLICT (target_session, endpoint_key) DO UPDATE SET {ep_updates}""",
                endpoint_rows,
            )
            cursor.execute(
                f"SELECT {', '.join(fact_columns)} FROM stock.source_cross_section_day_facts WHERE target_session=%s",
                (target_session,),
            )
            actual = {row[1]: row for row in cursor.fetchall()}
            cursor.execute(
                f"SELECT {', '.join(ep_columns)} FROM stock.source_cross_section_endpoints WHERE target_session=%s",
                (target_session,),
            )
            if (
                actual != expected
                or {row[6]: row for row in cursor.fetchall()} != expected_eps
            ):
                raise ValueError("横截面日包写事务独立读回不一致")
            completeness_ledger.complete_module_write_in_cursor(
                cursor,
                module_code="CROSS_SECTION",
                target_session=target_session,
                row_count=len(rows_to_insert),
                expected_row_count=len(expected_symbols),
                calendar_revision=calendar_revision,
            )
            if callable(on_changed_in_tx):
                on_changed_in_tx(cursor)
    except RawSourcePgError as exc:
        if isinstance(exc.__cause__, ValueError):
            raise exc.__cause__ from None
        raise

    return {
        "status": "PERSISTED",
        "target_session": target_session.isoformat(),
        "row_count": len(rows_to_insert),
        "endpoint_count": len(endpoint_rows),
    }


def read_cross_section_day_bundle(
    config: Mapping[str, Any],
    *,
    target_session: date,
    price_capture_id: int | None = None,
    universe_version: str | None = None,
    universe_capture_id: int | None = None,
    calendar_revision: str | None = None,
    contract_version: str = CROSS_SECTION_CONTRACT_VERSION,
) -> dict[str, Any]:
    """只读加载目标日全市场10项无损精确Fraction因子与日级共享10端点真实元数据。"""
    if universe_capture_id is not None and (
        type(universe_capture_id) is not int or universe_capture_id <= 0
    ):
        raise ValueError("CROSS_SECTION_UNIVERSE_CAPTURE_INVALID")

    with _transaction(config, write=False, statement_timeout_ms=45000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres import completeness_ledger

        _cs_state = completeness_ledger.get_module_session_read_state_in_cursor(
            cursor,
            module_code="CROSS_SECTION",
            target_session=target_session,
            legacy_readback=True,
        )
        if _cs_state["blocked"]:
            return {
                "status": _cs_state["status"],
                "reason": "CROSS_SECTION_LEDGER_UNAVAILABLE",
                "target_session": target_session,
                "price_capture_id": None,
                "universe_capture_id": universe_capture_id,
                "calendar_id": None,
                "calendar_revision": calendar_revision,
                "contract_version": contract_version,
                "rank_metadata": {},
                "relative_metadata": {},
                "by_entity": {},
            }
        cursor.execute(
            """SELECT source_symbol,
                      rps5, rps5_exact, rps5_quality, rps5_reason,
                      rps20, rps20_exact, rps20_quality, rps20_reason,
                      rps5_delta1_pp, rps5_delta1_pp_exact, rps5_delta1_pp_quality, rps5_delta1_pp_reason,
                      rps5_delta3_pp, rps5_delta3_pp_exact, rps5_delta3_pp_quality, rps5_delta3_pp_reason,
                      rps20_delta1_pp, rps20_delta1_pp_exact, rps20_delta1_pp_quality, rps20_delta1_pp_reason,
                      rps20_delta3_pp, rps20_delta3_pp_exact, rps20_delta3_pp_quality, rps20_delta3_pp_reason,
                      rel_market_1, rel_market_1_exact, rel_market_1_quality, rel_market_1_reason,
                      rel_market_3, rel_market_3_exact, rel_market_3_quality, rel_market_3_reason,
                      rel_market_5, rel_market_5_exact, rel_market_5_quality, rel_market_5_reason,
                      rel_market_20, rel_market_20_exact, rel_market_20_quality, rel_market_20_reason,
                      price_capture_id, universe_capture_id, calendar_revision, contract_version
               FROM stock.source_cross_section_day_facts
               WHERE target_session = %s
               ORDER BY source_symbol""",
            (target_session,),
        )
        rows = cursor.fetchall()

        cursor.execute(
            """SELECT endpoint_key, endpoint_kind, return_period, offset_sessions,
                      endpoint_status, endpoint_date, return_start_date,
                      universe_id,
                      denominator_count, known_count, unknown_count,
                      calendar_id, universe_capture_id
               FROM stock.source_cross_section_endpoints
               WHERE target_session = %s
               ORDER BY endpoint_key""",
            (target_session,),
        )
        ep_rows = cursor.fetchall()

    by_entity: dict[str, dict[str, FieldValue]] = {}
    observed_price_capture_ids: set[int] = set()
    actual_universe_capture_id: int | None = universe_capture_id
    actual_calendar_revision: str | None = calendar_revision
    actual_contract_version: str = contract_version
    for row in rows:
        sym = str(row[0])
        if row[41] is not None:
            observed_price_capture_ids.add(int(row[41]))
        if actual_universe_capture_id is None and row[42] is not None:
            actual_universe_capture_id = int(row[42])
        if actual_calendar_revision is None and row[43] is not None:
            actual_calendar_revision = str(row[43])
        if row[44] is not None:
            actual_contract_version = str(row[44])
        fields: dict[str, FieldValue] = {}
        for idx, (fid, _) in enumerate(_FIELD_DB_COLS):
            base = 1 + idx * 4
            num_val, exact_val, qual, reason = (
                row[base],
                row[base + 1],
                row[base + 2],
                row[base + 3],
            )
            if qual == "OBSERVED" and (exact_val is not None or num_val is not None):
                frac = (
                    Fraction(str(exact_val))
                    if exact_val is not None
                    else Fraction(num_val)
                )
                fields[fid] = FieldValue(frac)
            else:
                fields[fid] = unknown(str(reason or "UNKNOWN_DATA"))
        by_entity[sym] = fields

    rank_meta: dict[str, dict[str, Any]] = {}
    rel_meta: dict[str, dict[str, Any]] = {}
    calendar_id_val: str | None = None
    universe_capture_id_val: int | None = None
    for er in ep_rows:
        (
            ep_key,
            ep_kind,
            period,
            offset,
            ep_status,
            ep_date,
            start_d,
            u_id,
            denom,
            known,
            unk,
            cal_id,
            u_cap,
        ) = er
        calendar_id_val = str(cal_id)
        universe_capture_id_val = int(u_cap) if u_cap is not None else None
        payload = {
            "endpoint_status": str(ep_status),
            "endpoint_date": ep_date,
            "return_start_date": start_d,
            "start_session": start_d,
            "universe_id": u_id,
            # 单事实迁移后不再存 Universe 多版本修订列；端点 Universe ID
            # 本身即日期有效总体身份，供 Profile 窗口元数据验证使用。
            "universe_revision": str(u_id) if u_id is not None else None,
            "denominator": int(denom),
            "known_count": int(known),
            "unknown_count": int(unk),
            "return_period": int(period),
            "offset_sessions": int(offset),
        }
        if ep_kind == "RANK_RPS":
            rank_meta[str(ep_key)] = payload
        else:
            rel_meta[str(ep_key)] = payload

    # A03：不仅检查 by_entity 非空，必须同时核实日级共享 10 端点（6 RANK + 4 RELATIVE）完整落库
    endpoints_complete = len(rank_meta) == 6 and len(rel_meta) == 4
    if not by_entity:
        bundle_status = "NOT_COMPUTED"
        bundle_reason = "CROSS_SECTION_SCOPE_NOT_COMPUTED"
    elif not endpoints_complete:
        bundle_status = "INCOMPLETE"
        bundle_reason = "CROSS_SECTION_ENDPOINTS_INCOMPLETE"
    else:
        bundle_status = "AVAILABLE"
        bundle_reason = None

    return {
        "status": bundle_status,
        "reason": bundle_reason,
        "target_session": target_session,
        "price_capture_id": (
            next(iter(observed_price_capture_ids))
            if len(observed_price_capture_ids) == 1
            else None
        ),
        "universe_capture_id": actual_universe_capture_id
        if actual_universe_capture_id is not None
        else universe_capture_id_val,
        "calendar_id": calendar_id_val,
        "calendar_revision": actual_calendar_revision,
        "contract_version": actual_contract_version,
        "rank_metadata": rank_meta,
        "relative_metadata": rel_meta,
        "by_entity": by_entity,
    }


def read_cross_section_day_facts(
    config: Mapping[str, Any],
    *,
    target_session: date,
    price_capture_id: int | None = None,
    universe_version: str | None = None,
    universe_capture_id: int | None = None,
    calendar_revision: str | None = None,
    contract_version: str = CROSS_SECTION_CONTRACT_VERSION,
) -> dict[str, dict[str, FieldValue]]:
    """只读加载目标日全市场10项无损精确Fraction横截面因子。"""
    bundle = read_cross_section_day_bundle(
        config,
        target_session=target_session,
        price_capture_id=price_capture_id,
        universe_version=universe_version,
        universe_capture_id=universe_capture_id,
        calendar_revision=calendar_revision,
        contract_version=contract_version,
    )
    return bundle["by_entity"]


def read_cross_section_rel_market_1_bulk(
    config: Mapping[str, Any],
    *,
    sessions: Sequence[date],
    contract_version: str = CROSS_SECTION_CONTRACT_VERSION,
) -> dict[date, dict[str, Any]]:
    """一次性窄 SQL 批量只读加载多日 cross.rel_market_1 与端点完整态，供 D1 跨日复用。"""
    unique_sessions = tuple(sorted(set(sessions)))
    if not unique_sessions:
        return {}

    with _transaction(config, write=False, statement_timeout_ms=60000) as (
        _,
        cursor,
        _,
    ):
        from stock_a.storage.postgres import completeness_ledger

        blocked = completeness_ledger.blocked_module_sessions_in_cursor(
            cursor,
            module_code="CROSS_SECTION",
            sessions=unique_sessions,
            legacy_readback=True,
        )
        cursor.execute(
            """SELECT target_session,
                      count(*) FILTER (WHERE endpoint_kind = 'RANK_RPS')::bigint,
                      count(*) FILTER (WHERE endpoint_kind != 'RANK_RPS')::bigint,
                      max(universe_capture_id)::bigint,
                      max(contract_version)
               FROM stock.source_cross_section_endpoints
               WHERE target_session = ANY(%s::date[])
               GROUP BY target_session""",
            ([day for day in unique_sessions if day not in blocked],),
        )
        ep_by_day: dict[date, tuple[int, int, int | None, str | None]] = {}
        complete_days: list[date] = []
        for s_day, rank_cnt, rel_cnt, u_cap, c_ver in cursor.fetchall():
            r_c = int(rank_cnt or 0)
            l_c = int(rel_cnt or 0)
            u_c = int(u_cap) if u_cap is not None else None
            c_v = str(c_ver) if c_ver is not None else None
            ep_by_day[s_day] = (r_c, l_c, u_c, c_v)
            if r_c == 6 and l_c == 4:
                complete_days.append(s_day)

        rel_by_day: dict[date, dict[str, FieldValue]] = {d: {} for d in complete_days}
        meta_by_day: dict[date, tuple[int | None, str]] = {}
        if complete_days:
            cursor.execute(
                """SELECT target_session,
                          source_symbol,
                          rel_market_1,
                          rel_market_1_exact,
                          rel_market_1_quality,
                          rel_market_1_reason,
                          universe_capture_id,
                          contract_version
                   FROM stock.source_cross_section_day_facts
                   WHERE target_session = ANY(%s::date[])""",
                (complete_days,),
            )
            for (
                s_day,
                sym,
                num_val,
                exact_val,
                qual,
                reason,
                u_cap,
                c_ver,
            ) in cursor.fetchall():
                day_map = rel_by_day.get(s_day)
                if day_map is None:
                    continue
                if s_day not in meta_by_day:
                    meta_by_day[s_day] = (
                        int(u_cap) if u_cap is not None else None,
                        str(c_ver) if c_ver is not None else contract_version,
                    )
                if qual == "OBSERVED" and (
                    exact_val is not None or num_val is not None
                ):
                    frac = (
                        Fraction(str(exact_val))
                        if exact_val is not None
                        else Fraction(num_val)
                    )
                    day_map[str(sym)] = FieldValue(frac)
                else:
                    day_map[str(sym)] = unknown(str(reason or "UNKNOWN_DATA"))

    result: dict[date, dict[str, Any]] = {}
    for s_day in unique_sessions:
        ep = ep_by_day.get(s_day)
        if ep is None:
            if s_day in blocked:
                result[s_day] = {
                    "status": blocked[s_day],
                    "reason": "CROSS_SECTION_LEDGER_UNAVAILABLE",
                    "universe_capture_id": None,
                    "contract_version": contract_version,
                    "rel_market_1_by_symbol": {},
                }
            continue
        r_c, l_c, ep_u_cap, ep_c_ver = ep
        day_rel = rel_by_day.get(s_day) or {}
        u_cap_row, c_ver_row = meta_by_day.get(s_day, (None, contract_version))
        u_cap_final = u_cap_row if u_cap_row is not None else ep_u_cap
        c_ver_final = c_ver_row or ep_c_ver or contract_version
        if not day_rel:
            status = "NOT_COMPUTED"
            reason_val: str | None = "CROSS_SECTION_SCOPE_NOT_COMPUTED"
        elif r_c != 6 or l_c != 4:
            status = "INCOMPLETE"
            reason_val = "CROSS_SECTION_ENDPOINTS_INCOMPLETE"
        else:
            status = "AVAILABLE"
            reason_val = None
        result[s_day] = {
            "status": status,
            "reason": reason_val,
            "universe_capture_id": u_cap_final,
            "contract_version": c_ver_final,
            "rel_market_1_by_symbol": day_rel,
        }
    return result
