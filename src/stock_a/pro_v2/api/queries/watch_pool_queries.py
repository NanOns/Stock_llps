"""观察池（watch_pool / watch_daily_track / watch_notes）与自选股（user_watchlist）查询与持久化服务（工作项 26）。"""

from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import psycopg

from stock_a.pro_v2.api.common import (
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.client.rate_limiter import today_shanghai
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.compute.watch_pool_engine import (
    VALID_ENTRY_SOURCES,
    VALID_STRATEGY_TRACKS,
    compute_watch_daily_track_series,
    evaluate_auto_exit_decision,
    project_watch_record_as_of,
)
from stock_a.pro_v2.config import get_style_scissor_index_codes
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError, _escape_sql_path
from stock_a.pro_v2.scheduler.pg_state import connect_v2, get_active_snapshot

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _to_shanghai_date(ts: datetime) -> date:
    if ts.tzinfo is None:
        return ts.date()
    return ts.astimezone(_SHANGHAI_TZ).date()


def _validate_optional_pos_price(raw: Any, field_name: str) -> float | None:
    if raw is None:
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} 必须为合法正数") from exc
    if not math.isfinite(val) or val <= 0.0:
        raise ValueError(f"{field_name} 必须为有限正数，收到：{raw}")
    return val


def _lookup_symbol_price_on_date(
    ctx: Any, ts_code: str, target_date: date
) -> tuple[float | None, float | None, str | None]:
    """从当前活跃快照查询指定股在 target_date 的 (raw_close, hfq_close, d2_state)。"""
    try:
        with ctx.reader.leased_cursor() as leased:
            pf_src = leased.read_parquet_sql("price_features_by_sym")
            row = leased.cursor.execute(
                f"""
                SELECT bar_state, raw_close, hfq_close
                FROM {pf_src}
                WHERE ts_code = ? AND trade_date = ?
                LIMIT 1
                """,
                [ts_code, target_date],
            ).fetchone()
            raw_c = None
            hfq_c = None
            if row and str(row[0] or "").upper() == "ACTUAL":
                if row[1] is not None:
                    v_raw = float(row[1])
                    if math.isfinite(v_raw) and v_raw > 0:
                        raw_c = v_raw
                if row[2] is not None:
                    v_hfq = float(row[2])
                    if math.isfinite(v_hfq) and v_hfq > 0:
                        hfq_c = v_hfq

            d2_st = None
            if leased.has_table("daily_cross_section"):
                cs_src = leased.read_parquet_sql("daily_cross_section")
                cs_row = leased.cursor.execute(
                    f"""
                    SELECT d2_state
                    FROM {cs_src}
                    WHERE ts_code = ? AND trade_date = ?
                    LIMIT 1
                    """,
                    [ts_code, target_date],
                ).fetchone()
                if cs_row and cs_row[0]:
                    d2_st = str(cs_row[0])
            return raw_c, hfq_c, d2_st
    except LakeUninitializedError:
        return None, None, None


def _lookup_symbol_names(ctx: Any, ts_codes: list[str]) -> dict[str, str]:
    if not ts_codes:
        return {}
    try:
        with ctx.reader.leased_cursor() as leased:
            if not leased.has_table("dims/stock_basic"):
                return {}
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            placeholders = ", ".join(["?"] * len(ts_codes))
            rows = leased.cursor.execute(
                f"SELECT ts_code, name FROM {sb_src} WHERE ts_code IN ({placeholders})",
                ts_codes,
            ).fetchall()
            return {str(r[0]): str(r[1] or "") for r in rows}
    except LakeUninitializedError:
        return {}


def sync_watch_pool_daily_tracks(
    conn: psycopg.Connection[Any],
    *,
    reader: Any,
    as_of_date: date,
    hs300_index_code: str | None = None,
) -> int:
    """盘后自动刷新所有 ACTIVE 观察记录的 watch_daily_track，绝不倒改入池价与入池理由。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT watch_id, ts_code, episode_id, strategy_track, entry_source,
                   strategy_id, entry_date, entry_raw_close, entry_hfq_close,
                   entry_reason, watch_status, d2_state, alert_flags,
                   exit_date, exit_hfq_close, exit_reason, created_at
            FROM stock.watch_pool
            WHERE watch_status IN ('ACTIVE', 'EXITED')
              AND entry_date <= %s
            ORDER BY watch_id ASC
            """,
            (as_of_date,),
        )
        cols = [d.name for d in cur.description]
        records = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

    if not records:
        return 0

    ts_codes = sorted({str(r["ts_code"]) for r in records})
    min_entry = min(r["entry_date"] for r in records)
    large_idx = hs300_index_code or get_style_scissor_index_codes()[0]

    try:
        with reader.leased_cursor() as leased:
            cal_src = leased.read_parquet_sql("dims/trade_cal")
            cal_rows = leased.cursor.execute(
                f"""
                SELECT DISTINCT trade_date
                FROM {cal_src}
                WHERE is_open = 1 AND trade_date >= ? AND trade_date <= ?
                ORDER BY trade_date ASC
                """,
                [min_entry, as_of_date],
            ).fetchall()
            open_dates = [r[0] for r in cal_rows if isinstance(r[0], date)]

            ph = ", ".join(["?"] * len(ts_codes))
            pf_src = leased.read_parquet_sql("price_features_by_sym")
            pf_rows = leased.cursor.execute(
                f"""
                SELECT ts_code, trade_date, bar_state, hfq_close
                FROM {pf_src}
                WHERE ts_code IN ({ph}) AND trade_date >= ? AND trade_date <= ?
                """,
                [*ts_codes, min_entry, as_of_date],
            ).fetchall()
            pf_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
            for sym, td, bs, hfq in pf_rows:
                pf_by_sym.setdefault(str(sym), {})[td] = {
                    "bar_state": bs,
                    "hfq_close": hfq,
                }

            cs_src = leased.read_parquet_sql("daily_cross_section")
            cs_rows = leased.cursor.execute(
                f"""
                SELECT ts_code, trade_date, bar_state, d2_state,
                       risk_flags, risk_valid_mask, moneyflow_net_yuan
                FROM {cs_src}
                WHERE ts_code IN ({ph}) AND trade_date >= ? AND trade_date <= ?
                """,
                [*ts_codes, min_entry, as_of_date],
            ).fetchall()
            cs_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
            for sym, td, bs, d2s, rf, rvm, mf in cs_rows:
                cs_by_sym.setdefault(str(sym), {})[td] = {
                    "bar_state": bs,
                    "d2_state": d2s,
                    "risk_flags": rf,
                    "risk_valid_mask": rvm,
                    "moneyflow_net_yuan": mf,
                }

            # P1-06：读取绑定 episode_id 的精确当日状态（防同股双 Episode 互相串扰误退）
            ep_state_by_key: dict[tuple[str, date, str], str] = {}
            bound_ep_ids = sorted(
                {str(r["episode_id"]) for r in records if r.get("episode_id")}
            )
            if bound_ep_ids and leased.has_table("d2_episode_state"):
                d2_src = leased.read_parquet_sql("d2_episode_state")
                ep_ph = ",".join("?" for _ in bound_ep_ids)
                ep_rows = leased.cursor.execute(
                    f"""
                    SELECT ts_code, trade_date, episode_id, state
                    FROM {d2_src}
                    WHERE ts_code IN ({ph})
                      AND episode_id IN ({ep_ph})
                      AND trade_date >= ? AND trade_date <= ?
                    """,
                    [*ts_codes, *bound_ep_ids, min_entry, as_of_date],
                ).fetchall()
                for sym, td, eid, st_v in ep_rows:
                    if isinstance(td, date) and eid:
                        ep_state_by_key[(str(sym), td, str(eid))] = str(
                            st_v or "NOT_APPLICABLE"
                        )

            # 读取沪深 300 收盘价：优先从统一不可变快照 dims/index_daily 读取，老快照缺该表时再安全回退 raw/index_daily
            hs300_map: dict[date, float] = {}
            if leased.has_table("dims/index_daily"):
                idx_src = leased.read_parquet_sql("dims/index_daily")
                idx_rows = leased.cursor.execute(
                    f"""
                    SELECT trade_date, close
                    FROM {idx_src}
                    WHERE ts_code = ? AND trade_date >= ? AND trade_date <= ?
                    """,
                    [large_idx, min_entry, as_of_date],
                ).fetchall()
                for td, c in idx_rows:
                    if isinstance(td, date) and c is not None:
                        cf = float(c)
                        if math.isfinite(cf) and cf > 0:
                            hs300_map[td] = cf
            else:
                raw_idx_dir = reader.config.raw_root / "index_daily"
                if raw_idx_dir.is_dir():
                    idx_files = sorted(raw_idx_dir.glob("year=*/part.parquet"))
                    if idx_files:
                        idx_glob = _escape_sql_path(raw_idx_dir / "year=*/part.parquet")
                        idx_rows = leased.cursor.execute(
                            f"""
                            SELECT trade_date, close
                            FROM read_parquet('{idx_glob}', hive_partitioning=false, union_by_name=true)
                            WHERE ts_code = ? AND trade_date >= ? AND trade_date <= ?
                            """,
                            [large_idx, min_entry, as_of_date],
                        ).fetchall()
                        for td, c in idx_rows:
                            if isinstance(td, date) and c is not None:
                                cf = float(c)
                                if math.isfinite(cf) and cf > 0:
                                    hs300_map[td] = cf
    except LakeUninitializedError:
        return 0

    upserted = 0
    with conn.cursor() as cur:
        for rec in records:
            sym = str(rec["ts_code"])
            bound_ep = rec.get("episode_id")
            sym_cs_map = cs_by_sym.get(sym, {})
            if bound_ep:
                # 若绑定了具体 episode_id，则当日 d2_state 严格取该绑定 Episode 的状态，绝不读股票主 Episode 串扰
                ep_cs_map: dict[date, dict[str, Any]] = {}
                for td_k, row_v in sym_cs_map.items():
                    ep_st = ep_state_by_key.get((sym, td_k, str(bound_ep)))
                    ep_cs_map[td_k] = {
                        **row_v,
                        "d2_state": ep_st
                        if ep_st is not None
                        else row_v.get("d2_state"),
                    }
                effective_cs_map = ep_cs_map
            else:
                effective_cs_map = sym_cs_map
            tracks = compute_watch_daily_track_series(
                watch_record=rec,
                open_trade_dates=open_dates,
                price_rows_by_date=pf_by_sym.get(sym, {}),
                cs_rows_by_date=effective_cs_map,
                hs300_close_by_date=hs300_map,
                as_of_date=as_of_date,
            )

            # 先判定首个自动退出日（MANUAL 永不自动退出），确保退出日之后行情绝不写入 watch_daily_track
            exit_tr: dict[str, Any] | None = None
            auto_reason: str | None = None
            if rec["watch_status"] == "ACTIVE" and tracks:
                for tr in tracks:
                    should_exit, reason = evaluate_auto_exit_decision(
                        entry_source=str(rec["entry_source"]),
                        strategy_track=str(rec["strategy_track"]),
                        episode_id=rec.get("episode_id"),
                        current_d2_state=tr["d2_state"],
                        trade_date=tr["trade_date"],
                    )
                    if should_exit and reason:
                        exit_tr = tr
                        auto_reason = reason
                        break
            if exit_tr is not None:
                tracks = [t for t in tracks if t["trade_date"] <= exit_tr["trade_date"]]

            for tr in tracks:
                cur.execute(
                    """
                    INSERT INTO stock.watch_daily_track (
                        watch_id, trade_date, holding_sessions, hfq_close,
                        cum_return_hfq, max_gain_hfq, max_drawdown_hfq,
                        excess_return_hs300, d2_state, alert_flags,
                        alert_valid_mask, moneyflow_net_yuan, updated_at
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()
                    )
                    ON CONFLICT (watch_id, trade_date) DO UPDATE SET
                        holding_sessions = EXCLUDED.holding_sessions,
                        hfq_close = EXCLUDED.hfq_close,
                        cum_return_hfq = EXCLUDED.cum_return_hfq,
                        max_gain_hfq = EXCLUDED.max_gain_hfq,
                        max_drawdown_hfq = EXCLUDED.max_drawdown_hfq,
                        excess_return_hs300 = EXCLUDED.excess_return_hs300,
                        d2_state = EXCLUDED.d2_state,
                        alert_flags = EXCLUDED.alert_flags,
                        alert_valid_mask = EXCLUDED.alert_valid_mask,
                        moneyflow_net_yuan = EXCLUDED.moneyflow_net_yuan,
                        updated_at = NOW()
                    """,
                    (
                        tr["watch_id"],
                        tr["trade_date"],
                        tr["holding_sessions"],
                        tr["hfq_close"],
                        tr["cum_return_hfq"],
                        tr["max_gain_hfq"],
                        tr["max_drawdown_hfq"],
                        tr["excess_return_hs300"],
                        tr["d2_state"],
                        tr["alert_flags"],
                        tr["alert_valid_mask"],
                        tr["moneyflow_net_yuan"],
                    ),
                )
                upserted += 1

            # 已 EXITED 的记录幂等清理退出日之后的任何残留轨迹行；ACTIVE 记录更新状态
            if rec["watch_status"] == "EXITED" and rec.get("exit_date") is not None:
                cur.execute(
                    """
                    DELETE FROM stock.watch_daily_track
                    WHERE watch_id = %s AND trade_date > %s
                    """,
                    (rec["watch_id"], rec["exit_date"]),
                )
            elif rec["watch_status"] == "ACTIVE" and tracks:
                latest_tr = tracks[-1]
                if exit_tr is not None and auto_reason:
                    cur.execute(
                        """
                        DELETE FROM stock.watch_daily_track
                        WHERE watch_id = %s AND trade_date > %s
                        """,
                        (rec["watch_id"], exit_tr["trade_date"]),
                    )
                    cur.execute(
                        """
                        UPDATE stock.watch_pool
                        SET watch_status = 'EXITED',
                            exit_date = %s,
                            exit_hfq_close = %s,
                            exit_reason = %s,
                            d2_state = %s,
                            alert_flags = %s,
                            updated_at = NOW()
                        WHERE watch_id = %s AND watch_status = 'ACTIVE'
                        """,
                        (
                            exit_tr["trade_date"],
                            exit_tr["hfq_close"],
                            auto_reason,
                            exit_tr["d2_state"],
                            exit_tr["alert_flags"],
                            rec["watch_id"],
                        ),
                    )
                else:
                    cur.execute(
                        """
                        UPDATE stock.watch_pool
                        SET d2_state = %s,
                            alert_flags = %s,
                            updated_at = NOW()
                        WHERE watch_id = %s AND watch_status = 'ACTIVE'
                        """,
                        (
                            latest_tr["d2_state"],
                            latest_tr["alert_flags"],
                            rec["watch_id"],
                        ),
                    )
    return upserted


def get_watch_pool(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/watch-pool：支持按 trade_date 严格历史截断与按个股合并视图。"""
    req_date = _parse_date_param(query.get("trade_date"), "trade_date")
    status_filter = (query.get("status") or "").strip().upper()
    code_filter = (query.get("ts_code") or "").strip()
    if code_filter:
        code_filter = normalize_ts_code(code_filter)
    include_undone = _parse_bool_param(query.get("include_undone"), False)

    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        as_of = req_date or (
            active.latest_trade_date
            if active and active.latest_trade_date
            else today_shanghai()
        )
        with conn.cursor() as cur:
            sql = """
                SELECT watch_id, ts_code, episode_id, strategy_track, entry_source,
                       strategy_id, entry_date, entry_raw_close, entry_hfq_close,
                       entry_reason, watch_status, d2_state, alert_flags,
                       exit_date, exit_hfq_close, exit_reason, created_at
                FROM stock.watch_pool
                WHERE entry_date <= %s
            """
            params: list[Any] = [as_of]
            if code_filter:
                sql += " AND ts_code = %s"
                params.append(code_filter)
            sql += " ORDER BY entry_date DESC, watch_id DESC"
            cur.execute(sql, params)
            cols = [d.name for d in cur.description]
            raw_records = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

            watch_ids = [int(r["watch_id"]) for r in raw_records]
            notes_by_wid: dict[int, list[dict[str, Any]]] = {}
            tracks_by_wid: dict[int, list[dict[str, Any]]] = {}
            if watch_ids:
                cur.execute(
                    """
                    SELECT note_id, watch_id, note_date, content, created_at
                    FROM stock.watch_notes
                    WHERE watch_id = ANY(%s) AND note_date <= %s
                    ORDER BY note_date DESC, note_id DESC
                    """,
                    (watch_ids, as_of),
                )
                for nid, wid, nd, content, ca in cur.fetchall():
                    notes_by_wid.setdefault(int(wid), []).append(
                        {
                            "note_id": int(nid),
                            "note_date": nd,
                            "content": content,
                            "created_at": ca,
                        }
                    )
                cur.execute(
                    """
                    SELECT watch_id, trade_date, holding_sessions, hfq_close,
                           cum_return_hfq, max_gain_hfq, max_drawdown_hfq,
                           excess_return_hs300, d2_state, alert_flags,
                           alert_valid_mask, moneyflow_net_yuan
                    FROM stock.watch_daily_track
                    WHERE watch_id = ANY(%s) AND trade_date <= %s
                    ORDER BY trade_date ASC
                    """,
                    (watch_ids, as_of),
                )
                t_cols = [d.name for d in cur.description]
                for row in cur.fetchall():
                    d = dict(zip(t_cols, row, strict=True))
                    tracks_by_wid.setdefault(int(d["watch_id"]), []).append(d)

    items: list[dict[str, Any]] = []
    for rec in raw_records:
        wid = int(rec["watch_id"])
        proj = project_watch_record_as_of(
            rec,
            notes=notes_by_wid.get(wid, []),
            tracks=tracks_by_wid.get(wid, []),
            as_of_date=as_of,
            include_undone=include_undone,
        )
        if proj is None:
            continue
        if status_filter and proj["watch_status"] != status_filter:
            continue
        items.append(proj)

    name_map = _lookup_symbol_names(ctx, sorted({it["ts_code"] for it in items}))
    for it in items:
        it["name"] = name_map.get(it["ts_code"], "")

    # 按个股合并展示（每笔入池保持独立收益核算）
    by_sym: dict[str, dict[str, Any]] = {}
    for it in items:
        sym = it["ts_code"]
        grp = by_sym.setdefault(
            sym,
            {
                "ts_code": sym,
                "name": it["name"],
                "active_count": 0,
                "exited_count": 0,
                "entries": [],
            },
        )
        if it["watch_status"] == "ACTIVE":
            grp["active_count"] += 1
        elif it["watch_status"] == "EXITED":
            grp["exited_count"] += 1
        grp["entries"].append(it)

    return build_v2_envelope(
        {
            "as_of_date": as_of.isoformat(),
            "total": len(items),
            "items": items,
            "grouped_by_symbol": list(by_sym.values()),
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=as_of,
    )


def post_watch_pool_entry(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    """POST /api/v2/watch-pool：新增观察池记录，冻结入池价与入池理由，允许同日同股多策略并行。"""
    raw_code = str(body.get("ts_code") or "").strip()
    if not raw_code:
        raise ValueError("ts_code 不能为空")
    ts_code = normalize_ts_code(raw_code)

    entry_source = str(body.get("entry_source") or "MANUAL").strip().upper()
    if entry_source not in VALID_ENTRY_SOURCES:
        raise ValueError(f"非法 entry_source: {entry_source}")

    default_track = "MANUAL_TRACK" if entry_source == "MANUAL" else "D2_SHORT_MID"
    strategy_track = str(body.get("strategy_track") or default_track).strip().upper()
    if strategy_track not in VALID_STRATEGY_TRACKS:
        raise ValueError(f"非法 strategy_track: {strategy_track}")

    strategy_id = str(body.get("strategy_id") or "").strip()
    if entry_source == "FACTOR_SIGNAL" and not strategy_id:
        raise ValueError("FACTOR_SIGNAL 入池必须提供非空 strategy_id")

    entry_reason = str(body.get("entry_reason") or "").strip()
    if entry_source != "MANUAL" and not entry_reason:
        raise ValueError("非 MANUAL 来源入池必须提供非空 entry_reason")

    raw_ep = body.get("episode_id")
    episode_id = (
        str(raw_ep).strip() if raw_ep is not None and str(raw_ep).strip() else None
    )

    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=False) as conn:
        active = get_active_snapshot(conn)
        entry_date = _parse_date_param(body.get("entry_date"), "entry_date") or (
            active.latest_trade_date
            if active and active.latest_trade_date
            else today_shanghai()
        )
        # P1-06：若数据湖已初始化，严格校验 entry_date 为官方开市日且不超过当前快照最新日
        if active is not None and active.latest_trade_date is not None:
            if entry_date > active.latest_trade_date:
                raise ValueError(
                    f"entry_date ({entry_date.isoformat()}) 超过当前快照最新交易日 ({active.latest_trade_date.isoformat()})，禁止未来日入池"
                )
            try:
                with ctx.reader.leased_cursor() as leased:
                    if leased.has_table("dims/trade_cal"):
                        cal_src = leased.read_parquet_sql("dims/trade_cal")
                        is_open_row = leased.cursor.execute(
                            f"SELECT is_open FROM {cal_src} WHERE CAST(trade_date AS DATE) = ? LIMIT 1",
                            [entry_date],
                        ).fetchone()
                        if is_open_row is None or int(is_open_row[0] or 0) != 1:
                            raise ValueError(
                                f"entry_date ({entry_date.isoformat()}) 非官方交易日（休市/周末或超出交易日历范围），禁止正式观察记录入池"
                            )
            except LakeUninitializedError:
                pass
        snap_raw, snap_hfq, snap_d2 = _lookup_symbol_price_on_date(
            ctx, ts_code, entry_date
        )
        # 先校验用户显式传入的价格参数合法性（非正/NaN 一律 400 拒绝），
        # 再以快照真实 ACTUAL 价优先冻结基准价，杜绝手工覆盖失真基准价（P1-06）
        req_raw = (
            _validate_optional_pos_price(body["entry_raw_close"], "entry_raw_close")
            if body.get("entry_raw_close") is not None
            else None
        )
        req_hfq = (
            _validate_optional_pos_price(body["entry_hfq_close"], "entry_hfq_close")
            if body.get("entry_hfq_close") is not None
            else None
        )
        entry_raw_close = snap_raw if snap_raw is not None else req_raw
        entry_hfq_close = snap_hfq if snap_hfq is not None else req_hfq

        d2_state = (
            "NOT_APPLICABLE"
            if (
                entry_source == "MANUAL"
                or strategy_track == "MANUAL_TRACK"
                or not episode_id
            )
            else (snap_d2 or "NOT_APPLICABLE")
        )

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO stock.watch_pool (
                        ts_code, episode_id, strategy_track, entry_source,
                        strategy_id, entry_date, entry_raw_close, entry_hfq_close,
                        entry_reason, watch_status, d2_state, alert_flags
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ACTIVE', %s, 0
                    )
                    RETURNING watch_id, created_at
                    """,
                    (
                        ts_code,
                        episode_id,
                        strategy_track,
                        entry_source,
                        strategy_id,
                        entry_date,
                        entry_raw_close,
                        entry_hfq_close,
                        entry_reason,
                        d2_state,
                    ),
                )
                wid, created_at = cur.fetchone()
                initial_note = str(
                    body.get("note") or body.get("user_note") or ""
                ).strip()
                if initial_note:
                    cur.execute(
                        """
                        INSERT INTO stock.watch_notes (watch_id, note_date, content)
                        VALUES (%s, %s, %s)
                        """,
                        (wid, entry_date, initial_note),
                    )
            conn.commit()
        except psycopg.errors.UniqueViolation as exc:
            conn.rollback()
            raise ValueError("同日同股同策略观察记录已存在，请勿重复入池") from exc

    return build_v2_envelope(
        {
            "watch_id": int(wid),
            "ts_code": ts_code,
            "entry_source": entry_source,
            "strategy_track": strategy_track,
            "strategy_id": strategy_id,
            "entry_date": entry_date.isoformat(),
            "entry_raw_close": entry_raw_close,
            "entry_hfq_close": entry_hfq_close,
            "price_pending": entry_hfq_close is None,
            "entry_reason": entry_reason,
            "watch_status": "ACTIVE",
            "created_at": created_at.isoformat() if created_at else None,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=entry_date,
    )


def post_watch_pool_exit(
    ctx: Any, watch_id: int, body: dict[str, Any]
) -> dict[str, Any]:
    """POST /api/v2/watch-pool/{watch_id}/exit：策略退出归档（保留完整历史，不删除）。"""
    exit_reason = str(body.get("exit_reason") or "").strip()
    if not exit_reason:
        raise ValueError("退出观察池必须提供非空 exit_reason")

    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=False) as conn:
        active = get_active_snapshot(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT watch_id, ts_code, entry_date, watch_status
                FROM stock.watch_pool
                WHERE watch_id = %s
                """,
                (watch_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"观察记录 watch_id={watch_id} 不存在")
            _, ts_code, entry_date, cur_status = row
            if cur_status != "ACTIVE":
                raise ValueError(
                    f"观察记录当前状态为 {cur_status}，仅 ACTIVE 允许执行退出归档"
                )

            exit_date = _parse_date_param(body.get("exit_date"), "exit_date") or (
                active.latest_trade_date
                if active and active.latest_trade_date
                else today_shanghai()
            )
            if exit_date < entry_date:
                raise ValueError(
                    f"exit_date ({exit_date.isoformat()}) 不能早于 entry_date ({entry_date.isoformat()})"
                )

            _, snap_hfq, _ = _lookup_symbol_price_on_date(ctx, str(ts_code), exit_date)
            exit_hfq = (
                _validate_optional_pos_price(body["exit_hfq_close"], "exit_hfq_close")
                if body.get("exit_hfq_close") is not None
                else snap_hfq
            )
            # P1-07：原子 UPDATE ... RETURNING 核验并发状态冲突，0 行命中绝不删轨迹
            cur.execute(
                """
                UPDATE stock.watch_pool
                SET watch_status = 'EXITED',
                    exit_date = %s,
                    exit_hfq_close = %s,
                    exit_reason = %s,
                    updated_at = NOW()
                WHERE watch_id = %s AND watch_status = 'ACTIVE'
                RETURNING watch_id
                """,
                (exit_date, exit_hfq, exit_reason, watch_id),
            )
            if cur.fetchone() is None:
                conn.rollback()
                raise ValueError(
                    f"观察记录 watch_id={watch_id} 状态已被并发修改，拒绝重复退出或清理轨迹"
                )
            cur.execute(
                """
                DELETE FROM stock.watch_daily_track
                WHERE watch_id = %s AND trade_date > %s
                """,
                (watch_id, exit_date),
            )
        conn.commit()

    return build_v2_envelope(
        {
            "watch_id": watch_id,
            "ts_code": str(ts_code),
            "watch_status": "EXITED",
            "exit_date": exit_date.isoformat(),
            "exit_hfq_close": exit_hfq,
            "exit_reason": exit_reason,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=exit_date,
    )


def delete_watch_pool_entry(
    ctx: Any,
    watch_id: int,
    query: dict[str, str],
    *,
    now_shanghai_date: date | None = None,
) -> dict[str, Any]:
    """DELETE /api/v2/watch-pool/{watch_id}?mode=undo：仅限实际创建当日撤销，跨日严禁删除。"""
    mode = str(query.get("mode") or "").strip().lower()
    if mode != "undo":
        raise ValueError(
            "仅支持 mode=undo 执行当日误操作撤销；历史退出请使用 POST .../exit"
        )

    actual_today = now_shanghai_date or today_shanghai()
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=False) as conn:
        active = get_active_snapshot(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT watch_id, ts_code, watch_status, created_at
                FROM stock.watch_pool
                WHERE watch_id = %s
                """,
                (watch_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"观察记录 watch_id={watch_id} 不存在")
            _, ts_code, cur_status, created_at = row
            if cur_status != "ACTIVE":
                raise ValueError(
                    f"仅 ACTIVE 观察记录允许当日撤销，当前状态：{cur_status}"
                )
            created_day = _to_shanghai_date(created_at)
            if created_day != actual_today:
                raise PermissionError(
                    f"跨日拒删：该记录创建于 {created_day.isoformat()}，当前实际操作日为 "
                    f"{actual_today.isoformat()}，不可撤销，请改用退出归档（POST .../exit）"
                )
            cur.execute(
                """
                UPDATE stock.watch_pool
                SET watch_status = 'UNDONE',
                    exit_date = NULL,
                    exit_hfq_close = NULL,
                    exit_reason = NULL,
                    updated_at = NOW()
                WHERE watch_id = %s AND watch_status = 'ACTIVE'
                """,
                (watch_id,),
            )
        conn.commit()

    return build_v2_envelope(
        {
            "watch_id": watch_id,
            "ts_code": str(ts_code),
            "watch_status": "UNDONE",
            "undone_on": actual_today.isoformat(),
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=actual_today,
    )


def get_watch_notes(ctx: Any, watch_id: int, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/watch-pool/{watch_id}/notes：按 trade_date 严格历史截断读取笔记。"""
    req_date = _parse_date_param(query.get("trade_date"), "trade_date")
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        as_of = req_date or (
            active.latest_trade_date
            if active and active.latest_trade_date
            else today_shanghai()
        )
        with conn.cursor() as cur:
            cur.execute(
                "SELECT watch_id FROM stock.watch_pool WHERE watch_id = %s",
                (watch_id,),
            )
            if cur.fetchone() is None:
                raise KeyError(f"观察记录 watch_id={watch_id} 不存在")
            cur.execute(
                """
                SELECT note_id, note_date, content, created_at, updated_at
                FROM stock.watch_notes
                WHERE watch_id = %s AND note_date <= %s
                ORDER BY note_date DESC, note_id DESC
                """,
                (watch_id, as_of),
            )
            notes = [
                {
                    "note_id": int(r[0]),
                    "note_date": r[1].isoformat(),
                    "content": str(r[2]),
                    "created_at": r[3].isoformat() if r[3] else None,
                    "updated_at": r[4].isoformat() if r[4] else None,
                }
                for r in cur.fetchall()
            ]
    return build_v2_envelope(
        {"watch_id": watch_id, "as_of_date": as_of.isoformat(), "notes": notes},
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=as_of,
    )


def post_watch_note(ctx: Any, watch_id: int, body: dict[str, Any]) -> dict[str, Any]:
    """POST /api/v2/watch-pool/{watch_id}/notes：写入日期化复盘笔记（不改原入池理由）。"""
    content = str(body.get("content") or "").strip()
    if not content:
        raise ValueError("复盘笔记正文 content 不能为空")

    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=False) as conn:
        active = get_active_snapshot(conn)
        note_date = _parse_date_param(body.get("note_date"), "note_date") or (
            active.latest_trade_date
            if active and active.latest_trade_date
            else today_shanghai()
        )
        with conn.cursor() as cur:
            cur.execute(
                "SELECT entry_date FROM stock.watch_pool WHERE watch_id = %s",
                (watch_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"观察记录 watch_id={watch_id} 不存在")
            if note_date < row[0]:
                raise ValueError(
                    f"笔记日期 {note_date.isoformat()} 不能早于入池日期 {row[0].isoformat()}"
                )
            cur.execute(
                """
                INSERT INTO stock.watch_notes (watch_id, note_date, content)
                VALUES (%s, %s, %s)
                RETURNING note_id, created_at
                """,
                (watch_id, note_date, content),
            )
            nid, created_at = cur.fetchone()
        conn.commit()

    return build_v2_envelope(
        {
            "note_id": int(nid),
            "watch_id": watch_id,
            "note_date": note_date.isoformat(),
            "content": content,
            "created_at": created_at.isoformat() if created_at else None,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=note_date,
    )


# ---------- 自选股（user_watchlist，与观察池物理分离） ----------


def get_watchlist(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    group_name = (query.get("group_name") or "").strip()
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        with conn.cursor() as cur:
            sql = """
                SELECT ts_code, group_name, sort_order, user_note, source_tag, created_at, updated_at
                FROM stock.user_watchlist
            """
            params: list[Any] = []
            if group_name:
                sql += " WHERE group_name = %s"
                params.append(group_name)
            sql += " ORDER BY group_name ASC, sort_order ASC, ts_code ASC"
            cur.execute(sql, params)
            rows = [
                {
                    "ts_code": str(r[0]),
                    "group_name": str(r[1]),
                    "sort_order": int(r[2]),
                    "user_note": r[3],
                    "source_tag": str(r[4]),
                    "created_at": r[5].isoformat() if r[5] else None,
                    "updated_at": r[6].isoformat() if r[6] else None,
                }
                for r in cur.fetchall()
            ]
    name_map = _lookup_symbol_names(ctx, sorted({r["ts_code"] for r in rows}))
    for r in rows:
        r["name"] = name_map.get(r["ts_code"], "")
    return build_v2_envelope(
        {"total": len(rows), "items": rows},
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
    )


def post_watchlist_item(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    raw_code = str(body.get("ts_code") or "").strip()
    if not raw_code:
        raise ValueError("ts_code 不能为空")
    ts_code = normalize_ts_code(raw_code)
    group_name = str(body.get("group_name") or "默认自选").strip() or "默认自选"
    sort_order = _parse_int_param(
        body.get("sort_order"), 0, min_value=-10000, max_value=100000
    )
    user_note = str(body.get("user_note") or "").strip() or None

    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=False) as conn:
        active = get_active_snapshot(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stock.user_watchlist (
                    ts_code, group_name, sort_order, user_note, source_tag, updated_at
                ) VALUES (%s, %s, %s, %s, 'MANUAL', NOW())
                ON CONFLICT (ts_code, group_name) DO UPDATE SET
                    sort_order = EXCLUDED.sort_order,
                    user_note = EXCLUDED.user_note,
                    updated_at = NOW()
                """,
                (ts_code, group_name, sort_order, user_note),
            )
        conn.commit()
    return build_v2_envelope(
        {
            "ts_code": ts_code,
            "group_name": group_name,
            "sort_order": sort_order,
            "user_note": user_note,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
    )


def delete_watchlist_item(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    raw_code = str(query.get("ts_code") or "").strip()
    if not raw_code:
        raise ValueError("ts_code 不能为空")
    ts_code = normalize_ts_code(raw_code)
    group_name = str(query.get("group_name") or "默认自选").strip() or "默认自选"
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=False) as conn:
        active = get_active_snapshot(conn)
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM stock.user_watchlist WHERE ts_code = %s AND group_name = %s",
                (ts_code, group_name),
            )
            deleted = cur.rowcount
        conn.commit()
    return build_v2_envelope(
        {"ts_code": ts_code, "group_name": group_name, "deleted": int(deleted)},
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
    )


__all__ = [
    "delete_watch_pool_entry",
    "delete_watchlist_item",
    "get_watch_notes",
    "get_watch_pool",
    "get_watchlist",
    "post_watch_note",
    "post_watch_pool_entry",
    "post_watch_pool_exit",
    "post_watchlist_item",
    "sync_watch_pool_daily_tracks",
]
