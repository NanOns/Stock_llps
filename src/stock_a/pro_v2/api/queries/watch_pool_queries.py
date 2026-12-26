"""观察池（watch_pool / watch_daily_track / watch_notes）与自选股（user_watchlist）查询与持久化服务（工作项 26）。"""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import psycopg

from stock_a.pro_v2.api.common import (
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
    build_pit_name_cte,
    pit_display_name_sql,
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
from stock_a.pro_v2.scheduler.pg_state import (
    connect_v2,
    get_active_snapshot,
    resolve_watch_pool_pending_repairs,
)

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _to_shanghai_date(ts: datetime) -> date:
    if ts.tzinfo is None:
        return ts.date()
    return ts.astimezone(_SHANGHAI_TZ).date()


def _validate_optional_pos_price(raw: Any, field_name: str) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise ValueError(f"{field_name} 必须为合法正数，不能为布尔值")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} 必须为合法正数") from exc
    if not math.isfinite(val) or val <= 0.0:
        raise ValueError(f"{field_name} 必须为有限正数，收到：{raw}")
    return val


def _validate_optional_exit_pct(raw: Any, field_name: str) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise ValueError(f"{field_name} 必须为 (-1, 0) 区间内小数，不能为布尔值")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} 必须为 (-1, 0) 区间内小数") from exc
    if not math.isfinite(val) or not (-1.0 < val < 0.0):
        raise ValueError(f"{field_name} 必须在 (-1, 0) 区间内，收到：{raw}")
    return val


def _validate_optional_max_hold(raw: Any) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, (bool, float)):
        raise ValueError("max_hold_sessions 必须为正整数（禁止布尔或浮点截断）")
    if isinstance(raw, str):
        s = raw.strip()
        if not s or not (s.isdigit() or (s.startswith("+") and s[1:].isdigit())):
            raise ValueError(f"max_hold_sessions 必须为正整数，收到：{raw}")
        val = int(s)
    elif isinstance(raw, int):
        val = raw
    else:
        raise ValueError("max_hold_sessions 必须为正整数")
    if val <= 0:
        raise ValueError(f"max_hold_sessions 必须 > 0，收到：{raw}")
    return val


def _lookup_symbol_price_on_date(
    ctx: Any,
    ts_code: str,
    target_date: date,
    *,
    episode_id: str | None = None,
) -> tuple[float | None, float | None, str | None, str | None, bool]:
    """从当前活跃快照查询指定股在 target_date 的 (raw_close, hfq_close, d2_state, bar_state, snapshot_ready)。

    V3.2 已退役 d2_episode_state，d2_state 统一返回 'NOT_APPLICABLE'。
    """
    del episode_id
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
            bar_state = (
                str(row[0] or "").upper() if row and row[0] is not None else None
            )
            if row and bar_state == "ACTUAL":
                if row[1] is not None:
                    v_raw = float(row[1])
                    if math.isfinite(v_raw) and v_raw > 0:
                        raw_c = v_raw
                if row[2] is not None:
                    v_hfq = float(row[2])
                    if math.isfinite(v_hfq) and v_hfq > 0:
                        hfq_c = v_hfq
            return raw_c, hfq_c, "NOT_APPLICABLE", bar_state, True
    except LakeUninitializedError:
        return None, None, None, None, False


def _lookup_latest_actual_hfq_close_on_or_before(
    ctx: Any, ts_code: str, target_date: date
) -> float | None:
    """查询指定股截至 target_date 最近一个 ACTUAL 交易日的静态后复权收盘价（供停牌日退出兜底）。"""
    try:
        with ctx.reader.leased_cursor() as leased:
            if not leased.has_table("price_features_by_sym"):
                return None
            pf_src = leased.read_parquet_sql("price_features_by_sym")
            row = leased.cursor.execute(
                f"""
                SELECT hfq_close
                FROM {pf_src}
                WHERE ts_code = ?
                  AND trade_date <= ?
                  AND UPPER(COALESCE(CAST(bar_state AS VARCHAR), '')) = 'ACTUAL'
                  AND hfq_close IS NOT NULL
                  AND hfq_close > 0
                ORDER BY trade_date DESC
                LIMIT 1
                """,
                [ts_code, target_date],
            ).fetchone()
            if row and row[0] is not None:
                fv = float(row[0])
                if math.isfinite(fv) and fv > 0.0:
                    return fv
            return None
    except LakeUninitializedError:
        return None


def _validate_official_trade_date(
    ctx: Any,
    active: Any,
    target_date: date,
    field_name: str,
) -> None:
    """严格校验 target_date 不得晚于当前快照最新交易日（或空湖时北京时间今日），且为官方开市日。"""
    if active is not None and active.latest_trade_date is not None:
        if target_date > active.latest_trade_date:
            raise ValueError(
                f"{field_name} ({target_date.isoformat()}) 超过当前快照最新交易日 "
                f"({active.latest_trade_date.isoformat()})，禁止未来日操作"
            )
        try:
            with ctx.reader.leased_cursor() as leased:
                if leased.has_table("dims/trade_cal"):
                    cal_src = leased.read_parquet_sql("dims/trade_cal")
                    cal_cols = {
                        str(r[0])
                        for r in leased.cursor.execute(
                            f"DESCRIBE SELECT * FROM {cal_src} LIMIT 0"
                        ).fetchall()
                    }
                    ex_clause = (
                        "AND (exchange IS NULL OR UPPER(CAST(exchange AS VARCHAR)) = 'SSE')"
                        if "exchange" in cal_cols
                        else ""
                    )
                    is_open_row = leased.cursor.execute(
                        f"SELECT is_open FROM {cal_src} "
                        f"WHERE CAST(trade_date AS DATE) = ? {ex_clause} LIMIT 1",
                        [target_date],
                    ).fetchone()
                    if is_open_row is None or int(is_open_row[0] or 0) != 1:
                        raise ValueError(
                            f"{field_name} ({target_date.isoformat()}) 非官方交易日（休市/周末或超出交易日历范围），禁止写入"
                        )
        except LakeUninitializedError:
            pass
    else:
        today = today_shanghai()
        if target_date > today:
            raise ValueError(
                f"{field_name} ({target_date.isoformat()}) 超过当前北京时间日期 "
                f"({today.isoformat()})，禁止未来日操作"
            )


def _lookup_symbol_names(
    ctx: Any, ts_codes: list[str], *, as_of_date: date | None = None
) -> dict[str, str]:
    """按查看交易日 as_of_date 关联 PIT namechange 获取证券简称（缺失回退 stock_basic）。"""
    if not ts_codes:
        return {}
    try:
        with ctx.reader.leased_cursor() as leased:
            if not leased.has_table("dims/stock_basic"):
                return {}
            sb_src = leased.read_parquet_sql("dims/stock_basic")
            placeholders = ", ".join(["?"] * len(ts_codes))
            eff_d = as_of_date or leased.latest_trade_date
            nc_sql_wp, nc_params_wp, is_latest_wp = build_pit_name_cte(leased, eff_d)
            name_expr_wp = pit_display_name_sql(
                "sb.ts_code", "sb.name", is_latest_date=is_latest_wp
            )
            rows = leased.cursor.execute(
                f"""
                WITH {nc_sql_wp}
                SELECT sb.ts_code, {name_expr_wp}
                FROM {sb_src} sb
                LEFT JOIN nc ON CAST(nc.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
                WHERE sb.ts_code IN ({placeholders})
                """,
                [*nc_params_wp, *ts_codes],
            ).fetchall()
            return {str(r[0]): str(r[1] or "") for r in rows}
    except LakeUninitializedError:
        return {}


def _lookup_symbol_meta_and_bar_states(
    ctx: Any,
    ts_codes: list[str],
    *,
    as_of_date: date,
    track_dates: list[date],
) -> tuple[dict[str, tuple[str | None, bool]], dict[tuple[str, date], str]]:
    """一次性从活跃快照查询观察池股 (sw_l1_code, is_bj) 与各日轨 bar_state（零 PG schema 侵入）。"""
    sym_meta: dict[str, tuple[str | None, bool]] = {}
    bar_states: dict[tuple[str, date], str] = {}
    if not ts_codes:
        return sym_meta, bar_states
    try:
        with ctx.reader.leased_cursor() as leased:
            ph_c = ", ".join(["?"] * len(ts_codes))
            if leased.has_table("daily_cross_section"):
                cs_src = leased.read_parquet_sql("daily_cross_section")
                for r in leased.cursor.execute(
                    f"""
                    SELECT CAST(ts_code AS VARCHAR), CAST(sw_l1_code AS VARCHAR), COALESCE(is_bj, FALSE)
                    FROM {cs_src}
                    WHERE trade_date = ? AND CAST(ts_code AS VARCHAR) IN ({ph_c})
                    """,
                    [as_of_date, *ts_codes],
                ).fetchall():
                    sym_meta[str(r[0])] = (
                        str(r[1]) if r[1] is not None else None,
                        bool(r[2]),
                    )
            if track_dates and leased.has_table("price_features_by_sym"):
                pf_src = leased.read_parquet_sql("price_features_by_sym")
                min_td, max_td = min(track_dates), max(track_dates)
                for r in leased.cursor.execute(
                    f"""
                    SELECT CAST(ts_code AS VARCHAR), CAST(trade_date AS DATE), CAST(bar_state AS VARCHAR)
                    FROM {pf_src}
                    WHERE CAST(ts_code AS VARCHAR) IN ({ph_c})
                      AND trade_date BETWEEN ? AND ?
                    """,
                    [*ts_codes, min_td, max_td],
                ).fetchall():
                    if isinstance(r[1], date):
                        bar_states[(str(r[0]), r[1])] = str(r[2] or "DATA_MISSING")
    except LakeUninitializedError:
        pass
    return sym_meta, bar_states


def _load_snapshot_inputs_for_watch_sync(
    *,
    reader: Any,
    ts_codes: list[str],
    min_entry: date,
    as_of_date: date,
    large_idx: str,
) -> tuple[
    list[date],
    dict[str, dict[date, dict[str, Any]]],
    dict[str, dict[date, dict[str, Any]]],
    dict[date, float],
    int,
]:
    """从当前活跃不可变快照只读加载观察池同步所需的日历、价格、双层风控灯与沪深 300 基准。"""
    with reader.leased_cursor() as leased:
        snap_seq = int(leased.snapshot_seq)
        cal_src = leased.read_parquet_sql("dims/trade_cal")
        cal_cols = {
            str(r[0])
            for r in leased.cursor.execute(
                f"DESCRIBE SELECT * FROM {cal_src} LIMIT 0"
            ).fetchall()
        }
        ex_clause = (
            "AND (exchange IS NULL OR UPPER(CAST(exchange AS VARCHAR)) = 'SSE')"
            if "exchange" in cal_cols
            else ""
        )
        cal_rows = leased.cursor.execute(
            f"""
            SELECT DISTINCT trade_date
            FROM {cal_src}
            WHERE is_open = 1 {ex_clause} AND trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC
            """,
            [min_entry, as_of_date],
        ).fetchall()
        open_dates = [r[0] for r in cal_rows if isinstance(r[0], date)]

        ph = ", ".join(["?"] * len(ts_codes))
        pf_src = leased.read_parquet_sql("price_features_by_sym")
        pf_cols = {
            str(r[0])
            for r in leased.cursor.execute(
                f"DESCRIBE SELECT * FROM {pf_src} LIMIT 0"
            ).fetchall()
        }
        ma20_sel = "hfq_ma20" if "hfq_ma20" in pf_cols else "NULL::DOUBLE AS hfq_ma20"
        pf_rows = leased.cursor.execute(
            f"""
            SELECT ts_code, trade_date, bar_state, hfq_close, {ma20_sel}
            FROM {pf_src}
            WHERE ts_code IN ({ph}) AND trade_date >= ? AND trade_date <= ?
            """,
            [*ts_codes, min_entry, as_of_date],
        ).fetchall()
        pf_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
        for sym, td, bs, hfq, ma20 in pf_rows:
            pf_by_sym.setdefault(str(sym), {})[td] = {
                "bar_state": bs,
                "hfq_close": hfq,
                "hfq_ma20": ma20,
            }

        cs_src = leased.read_parquet_sql("daily_cross_section")
        cs_cols = {
            str(r[0])
            for r in leased.cursor.execute(
                f"DESCRIBE SELECT * FROM {cs_src} LIMIT 0"
            ).fetchall()
        }
        has_tech_cols = {"tech_risk_flags", "tech_risk_valid_mask"}.issubset(cs_cols)
        tech_sel = (
            "tech_risk_flags, tech_risk_valid_mask"
            if has_tech_cols
            else "0 AS tech_risk_flags, 0 AS tech_risk_valid_mask"
        )
        cs_rows = leased.cursor.execute(
            f"""
            SELECT ts_code, trade_date, bar_state,
                   risk_flags, risk_valid_mask, {tech_sel}, moneyflow_net_yuan
            FROM {cs_src}
            WHERE ts_code IN ({ph}) AND trade_date >= ? AND trade_date <= ?
            """,
            [*ts_codes, min_entry, as_of_date],
        ).fetchall()
        cs_by_sym: dict[str, dict[date, dict[str, Any]]] = {}
        for sym, td, bs, rf, rvm, trf, trvm, mf in cs_rows:
            cs_by_sym.setdefault(str(sym), {})[td] = {
                "bar_state": bs,
                "risk_flags": rf,
                "risk_valid_mask": rvm,
                "tech_risk_flags": trf,
                "tech_risk_valid_mask": trvm,
                "moneyflow_net_yuan": mf,
            }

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
        # R3-P0-10：严禁回退直读可变 raw/index_daily；快照缺失 dims/index_daily 时诚实置空基准（UNKNOWN/NOT_COMPUTED）
    return open_dates, pf_by_sym, cs_by_sym, hs300_map, snap_seq


# 常规日更与手工退出补轨专用：仅追加未落盘新日轨，SQL 层物理禁止覆写既有历史日轨（R2-P0-09）
_WATCH_TRACK_INSERT_ONLY_SQL = """
    INSERT INTO stock.watch_daily_track (
        watch_id, trade_date, holding_sessions, hfq_close,
        cum_return_hfq, max_gain_hfq, current_drawdown_hfq, max_drawdown_hfq,
        excess_return_hs300, d2_state, alert_flags, alert_valid_mask,
        track_signal_status, moneyflow_net_yuan, synced_snapshot_seq, updated_at
    ) VALUES (
        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()
    )
    ON CONFLICT (watch_id, trade_date) DO NOTHING
"""

# 仅限受控内部纠错入口 repair_watch_pool_history_tracks 使用：允许按授权区间覆盖重算日轨
_WATCH_TRACK_UPSERT_SQL = """
    INSERT INTO stock.watch_daily_track (
        watch_id, trade_date, holding_sessions, hfq_close,
        cum_return_hfq, max_gain_hfq, current_drawdown_hfq, max_drawdown_hfq,
        excess_return_hs300, d2_state, alert_flags, alert_valid_mask,
        track_signal_status, moneyflow_net_yuan, synced_snapshot_seq, updated_at
    ) VALUES (
        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()
    )
    ON CONFLICT (watch_id, trade_date) DO UPDATE SET
        holding_sessions = EXCLUDED.holding_sessions,
        hfq_close = EXCLUDED.hfq_close,
        cum_return_hfq = EXCLUDED.cum_return_hfq,
        max_gain_hfq = EXCLUDED.max_gain_hfq,
        current_drawdown_hfq = EXCLUDED.current_drawdown_hfq,
        max_drawdown_hfq = EXCLUDED.max_drawdown_hfq,
        excess_return_hs300 = EXCLUDED.excess_return_hs300,
        d2_state = EXCLUDED.d2_state,
        alert_flags = EXCLUDED.alert_flags,
        alert_valid_mask = EXCLUDED.alert_valid_mask,
        track_signal_status = EXCLUDED.track_signal_status,
        moneyflow_net_yuan = EXCLUDED.moneyflow_net_yuan,
        synced_snapshot_seq = EXCLUDED.synced_snapshot_seq,
        updated_at = NOW()
"""


def _load_existing_track_frontiers(
    conn: psycopg.Connection[Any],
    watch_ids: Sequence[int],
    entry_hfq_by_id: dict[int, float | None],
    *,
    as_of_date: date | None = None,
) -> dict[int, dict[str, Any]]:
    """读取指定观察记录已落盘的历史日轨边界与连续前态（P1-01 严格隔离当日旧峰值）。

    - `max_date`：全部已落盘日轨的最大日期（含 `== as_of_date`，供判断是否触发同日重算）；
    - `prior_*`：仅从严格早于 `as_of_date` 的冻结历史日轨恢复峰值、最大收益、最大回撤与最后成交日，
      杜绝同日价格修正/重算时复用旧当日轨峰值导致误杀回撤退出或残留过期最大收益；
    - 无 `< as_of_date` 前日轨时，`prior_peak_hfq` 仅从冻结入池价 `entry_hfq_close` 初始化，
      `prior_max_gain_hfq / prior_max_drawdown_hfq / prior_last_actual_td` 均为 None。
    """
    if not watch_ids:
        return {}
    frontiers: dict[int, dict[str, Any]] = {}

    def _init_peak(ehfq: float | None) -> float | None:
        if ehfq is not None and math.isfinite(float(ehfq)) and float(ehfq) > 0:
            return float(ehfq)
        return None

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT watch_id, trade_date, hfq_close, max_gain_hfq, max_drawdown_hfq
            FROM stock.watch_daily_track
            WHERE watch_id = ANY(%s)
            ORDER BY watch_id ASC, trade_date ASC
            """,
            (list(watch_ids),),
        )
        for wid_raw, td, hfq_v, mg_v, mdd_v in cur.fetchall():
            wid = int(wid_raw)
            ehfq = entry_hfq_by_id.get(wid)
            st = frontiers.get(wid)
            if st is None:
                init_p = _init_peak(ehfq)
                st = {
                    "max_date": td,
                    "peak_hfq": init_p,
                    "max_gain_hfq": None,
                    "max_drawdown_hfq": None,
                    "last_actual_td": None,
                    "prior_has_track": False,
                    "prior_peak_hfq": init_p,
                    "prior_max_gain_hfq": None,
                    "prior_max_drawdown_hfq": None,
                    "prior_last_actual_td": None,
                }
                frontiers[wid] = st
            if td > st["max_date"]:
                st["max_date"] = td

            is_strictly_prior = as_of_date is None or td < as_of_date
            if is_strictly_prior:
                st["prior_has_track"] = True

            def _apply_row(prefix: str) -> None:
                pk_k = f"{prefix}peak_hfq"
                mg_k = f"{prefix}max_gain_hfq"
                mdd_k = f"{prefix}max_drawdown_hfq"
                lat_k = f"{prefix}last_actual_td"
                if hfq_v is not None:
                    fv = float(hfq_v)
                    if math.isfinite(fv) and fv > 0:
                        st[lat_k] = td
                        if st[pk_k] is None or fv > st[pk_k]:
                            st[pk_k] = fv
                if mg_v is not None:
                    mgf = float(mg_v)
                    if math.isfinite(mgf):
                        st[mg_k] = mgf if st[mg_k] is None else max(st[mg_k], mgf)
                        if (
                            ehfq is not None
                            and math.isfinite(float(ehfq))
                            and float(ehfq) > 0
                        ):
                            derived_peak = float(ehfq) * (1.0 + mgf)
                            if st[pk_k] is None or derived_peak > st[pk_k]:
                                st[pk_k] = derived_peak
                if mdd_v is not None:
                    mddf = float(mdd_v)
                    if math.isfinite(mddf):
                        st[mdd_k] = mddf if st[mdd_k] is None else min(st[mdd_k], mddf)

            _apply_row("")
            if is_strictly_prior:
                _apply_row("prior_")
    return frontiers


def _sync_watch_pool_master_from_latest_tracks(
    conn: psycopg.Connection[Any],
    watch_ids: Sequence[int],
) -> int:
    """按 PG 中现存最新合法日轨回写 watch_pool 主表警报掩码、信号态与同步快照序号（不改退出/入池事实）。"""
    ids = sorted({int(w) for w in watch_ids})
    if not ids:
        return 0
    updated = 0
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT watch_id, watch_status, exit_date
            FROM stock.watch_pool
            WHERE watch_id = ANY(%s)
            """,
            (ids,),
        )
        rows = cur.fetchall()
        for wid_raw, w_status, exit_d in rows:
            wid = int(wid_raw)
            if str(w_status) == "EXITED" and exit_d is not None:
                cur.execute(
                    """
                    SELECT alert_flags, alert_valid_mask, track_signal_status, synced_snapshot_seq
                    FROM stock.watch_daily_track
                    WHERE watch_id = %s AND trade_date <= %s
                    ORDER BY trade_date DESC
                    LIMIT 1
                    """,
                    (wid, exit_d),
                )
            else:
                cur.execute(
                    """
                    SELECT alert_flags, alert_valid_mask, track_signal_status, synced_snapshot_seq
                    FROM stock.watch_daily_track
                    WHERE watch_id = %s
                    ORDER BY trade_date DESC
                    LIMIT 1
                    """,
                    (wid,),
                )
            tr_row = cur.fetchone()
            if tr_row is not None:
                cur.execute(
                    """
                    UPDATE stock.watch_pool
                    SET alert_flags = %s,
                        alert_valid_mask = %s,
                        track_signal_status = %s,
                        last_synced_snapshot_seq = %s,
                        updated_at = NOW()
                    WHERE watch_id = %s
                    """,
                    (
                        int(tr_row[0] or 0),
                        int(tr_row[1] or 0),
                        str(tr_row[2] or "UNEVALUATED"),
                        int(tr_row[3]) if tr_row[3] is not None else None,
                        wid,
                    ),
                )
            else:
                cur.execute(
                    """
                    UPDATE stock.watch_pool
                    SET alert_flags = 0,
                        alert_valid_mask = 0,
                        track_signal_status = 'UNEVALUATED',
                        last_synced_snapshot_seq = NULL,
                        updated_at = NOW()
                    WHERE watch_id = %s
                    """,
                    (wid,),
                )
            updated += 1
    return updated


def sync_watch_pool_daily_tracks(
    conn: psycopg.Connection[Any],
    *,
    reader: Any,
    as_of_date: date,
    hs300_index_code: str | None = None,
    watch_ids: Sequence[int] | None = None,
) -> int:
    """常规盘后/入池后实时批量同步 ACTIVE 观察记录日轨（R2-P0-09 历史日轨物理隔离）。

    铁律：
    - 仅面向 watch_status='ACTIVE' 加 FOR UPDATE 行锁；
    - 对已落盘历史日轨（trade_date <= max_existing_date）绝对冻结，绝不覆写、绝不重判历史退出、
      绝不穿越删除已展示给用户的历史日轨；
    - 仅从 max_existing_date 之后的未落盘新交易日追加写入（SQL 层以 ON CONFLICT DO NOTHING 兜底）；
    - 如需修正历史补缺影响的旧日轨，必须走受控内部入口 repair_watch_pool_history_tracks。
    """
    id_filter = [int(w) for w in watch_ids] if watch_ids is not None else None
    if id_filter is not None and not id_filter:
        return 0
    with conn.cursor() as cur:
        sql = """
            SELECT watch_id, ts_code, episode_id, strategy_track, entry_source,
                   strategy_id, entry_date, entry_raw_close, entry_hfq_close,
                   entry_reason, watch_status, d2_state, alert_flags,
                   alert_valid_mask, track_signal_status, exit_date,
                   exit_hfq_close, exit_reason, exit_triggers_summary,
                   stop_loss_pct, max_drawdown_exit_pct, exit_on_ma20_break,
                   max_hold_sessions, last_synced_snapshot_seq, created_at
            FROM stock.watch_pool
            WHERE watch_status = 'ACTIVE'
              AND entry_date <= %s
        """
        params: list[Any] = [as_of_date]
        if id_filter is not None:
            sql += " AND watch_id = ANY(%s)"
            params.append(id_filter)
        sql += " ORDER BY watch_id ASC FOR UPDATE"
        cur.execute(sql, tuple(params))
        cols = [d.name for d in cur.description]
        records = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

    if not records:
        return 0

    entry_hfq_map = {int(r["watch_id"]): r.get("entry_hfq_close") for r in records}
    existing_frontiers = _load_existing_track_frontiers(
        conn,
        [int(r["watch_id"]) for r in records],
        entry_hfq_map,
        as_of_date=as_of_date,
    )

    # R3-P0-06d：当日五波段递进（snapshot_seq 推进）亦须纳入刷新当日观察池日轨，历史日严格冻结
    active_snap_obj = get_active_snapshot(conn)
    active_seq_now = active_snap_obj.snapshot_seq if active_snap_obj else None
    pending_records = [
        r
        for r in records
        if (
            int(r["watch_id"]) not in existing_frontiers
            or existing_frontiers[int(r["watch_id"])]["max_date"] < as_of_date
            or (
                active_seq_now is not None
                and existing_frontiers[int(r["watch_id"])]["max_date"] == as_of_date
                and (
                    r.get("last_synced_snapshot_seq") is None
                    or int(r["last_synced_snapshot_seq"]) < int(active_seq_now)
                )
            )
        )
    ]
    if not pending_records:
        return 0

    ts_codes = sorted({str(r["ts_code"]) for r in pending_records})
    min_entry = min(r["entry_date"] for r in pending_records)
    large_idx = hs300_index_code or get_style_scissor_index_codes()[0]

    try:
        open_dates, pf_by_sym, cs_by_sym, hs300_map, snap_seq = (
            _load_snapshot_inputs_for_watch_sync(
                reader=reader,
                ts_codes=ts_codes,
                min_entry=min_entry,
                as_of_date=as_of_date,
                large_idx=large_idx,
            )
        )
    except LakeUninitializedError:
        return 0

    batch_hist_track_params: list[tuple[Any, ...]] = []
    batch_today_track_params: list[tuple[Any, ...]] = []
    exit_updates: list[tuple[Any, ...]] = []
    active_updates: list[tuple[Any, ...]] = []

    for rec in pending_records:
        wid = int(rec["watch_id"])
        sym = str(rec["ts_code"])
        frontier = existing_frontiers.get(wid)
        # 当日已落盘但 snapshot_seq 落后（如 W1 -> W2/W4 -> W3）：回退 1 日重算当日 as_of_date（严禁改动 < as_of_date 历史日）
        is_same_day_wave_refresh = (
            frontier is not None
            and frontier["max_date"] == as_of_date
            and (
                rec.get("last_synced_snapshot_seq") is None
                or int(rec["last_synced_snapshot_seq"]) < int(snap_seq)
            )
        )
        eff_start_after = (
            (as_of_date - timedelta(days=1))
            if is_same_day_wave_refresh
            else (frontier["max_date"] if frontier is not None else None)
        )
        # P1-01：同日刷新严格从 < as_of_date 的冻结历史轨恢复峰值/最大收益/最大回撤/最后成交日，严禁复用当日旧峰值
        init_peak = (
            frontier["prior_peak_hfq"]
            if (frontier is not None and is_same_day_wave_refresh)
            else (frontier["peak_hfq"] if frontier is not None else None)
        )
        init_max_gain = (
            frontier["prior_max_gain_hfq"]
            if (frontier is not None and is_same_day_wave_refresh)
            else (frontier["max_gain_hfq"] if frontier is not None else None)
        )
        init_max_dd = (
            frontier["prior_max_drawdown_hfq"]
            if (frontier is not None and is_same_day_wave_refresh)
            else (frontier["max_drawdown_hfq"] if frontier is not None else None)
        )
        init_last_act = (
            frontier["prior_last_actual_td"]
            if (frontier is not None and is_same_day_wave_refresh)
            else (frontier["last_actual_td"] if frontier is not None else None)
        )
        tracks = compute_watch_daily_track_series(
            watch_record=rec,
            open_trade_dates=open_dates,
            price_rows_by_date=pf_by_sym.get(sym, {}),
            cs_rows_by_date=cs_by_sym.get(sym, {}),
            hs300_close_by_date=hs300_map,
            as_of_date=as_of_date,
            snapshot_seq=snap_seq,
            start_after_date=eff_start_after,
            initial_running_peak_hfq=init_peak,
            initial_max_gain_hfq=init_max_gain,
            initial_max_drawdown_hfq=init_max_dd,
            initial_last_actual_trade_date=init_last_act,
        )
        if not tracks:
            continue

        # 仅对未落盘的新交易日轨判定自动退出（绝不回溯历史日轨穿越改写退出！）
        exit_tr: dict[str, Any] | None = None
        auto_reason: str | None = None
        triggered_rules: list[str] = []
        for tr in tracks:
            should_exit, reason, rules = evaluate_auto_exit_decision(
                entry_source=str(rec["entry_source"]),
                strategy_track=str(rec["strategy_track"]),
                trade_date=tr["trade_date"],
                holding_sessions=int(tr["holding_sessions"]),
                bar_state=str(tr["bar_state"]),
                cur_hfq_close=tr["hfq_close"],
                hfq_ma20=tr["hfq_ma20"],
                cum_return_hfq=tr["cum_return_hfq"],
                current_drawdown_hfq=tr["current_drawdown_hfq"],
                stop_loss_pct=rec.get("stop_loss_pct"),
                max_drawdown_exit_pct=rec.get("max_drawdown_exit_pct"),
                exit_on_ma20_break=bool(rec.get("exit_on_ma20_break")),
                max_hold_sessions=rec.get("max_hold_sessions"),
                tech_ma20_broken=tr.get("tech_ma20_broken"),
                last_actual_trade_date=tr.get("last_actual_trade_date"),
            )
            if should_exit and reason:
                exit_tr = tr
                auto_reason = reason
                triggered_rules = rules
                break

        if exit_tr is not None:
            tracks = [t for t in tracks if t["trade_date"] <= exit_tr["trade_date"]]
            # 退出当日终日轨强制标记 STOP_TRIGGERED，次日起停止写入
            tracks[-1]["track_signal_status"] = "STOP_TRIGGERED"

        for tr in tracks:
            row_tup = (
                tr["watch_id"],
                tr["trade_date"],
                tr["holding_sessions"],
                tr["hfq_close"],
                tr["cum_return_hfq"],
                tr["max_gain_hfq"],
                tr["current_drawdown_hfq"],
                tr["max_drawdown_hfq"],
                tr["excess_return_hs300"],
                tr["d2_state"],
                tr["alert_flags"],
                tr["alert_valid_mask"],
                tr["track_signal_status"],
                tr["moneyflow_net_yuan"],
                tr["synced_snapshot_seq"],
            )
            if tr["trade_date"] == as_of_date:
                batch_today_track_params.append(row_tup)
            else:
                batch_hist_track_params.append(row_tup)

        latest_tr = tracks[-1]
        if exit_tr is not None and auto_reason:
            # TDD §3.3 边界 3：停牌到期退出时 exit_hfq_close = NULL（绝不伪造当日收盘价）
            eff_exit_hfq = exit_tr["hfq_close"]
            exit_updates.append(
                (
                    exit_tr["trade_date"],
                    eff_exit_hfq,
                    auto_reason,
                    ",".join(triggered_rules) if triggered_rules else None,
                    "NOT_APPLICABLE",
                    exit_tr["alert_flags"],
                    exit_tr["alert_valid_mask"],
                    "STOP_TRIGGERED",
                    snap_seq,
                    rec["watch_id"],
                )
            )
        else:
            active_updates.append(
                (
                    "NOT_APPLICABLE",
                    latest_tr["alert_flags"],
                    latest_tr["alert_valid_mask"],
                    latest_tr["track_signal_status"],
                    snap_seq,
                    rec["watch_id"],
                )
            )

    with conn.cursor() as cur:
        if batch_hist_track_params:
            cur.executemany(_WATCH_TRACK_INSERT_ONLY_SQL, batch_hist_track_params)
        if batch_today_track_params:
            # R3-P0-06d：仅对当日 as_of_date 允许随 snapshot_seq 递增执行幂等刷新（历史日仍严格 DO NOTHING）
            cur.executemany(_WATCH_TRACK_UPSERT_SQL, batch_today_track_params)
        if exit_updates:
            cur.executemany(
                """
                UPDATE stock.watch_pool
                SET watch_status = 'EXITED',
                    exit_date = %s,
                    exit_hfq_close = %s,
                    exit_reason = %s,
                    exit_triggers_summary = %s,
                    d2_state = %s,
                    alert_flags = %s,
                    alert_valid_mask = %s,
                    track_signal_status = %s,
                    last_synced_snapshot_seq = %s,
                    updated_at = NOW()
                WHERE watch_id = %s AND watch_status = 'ACTIVE'
                """,
                exit_updates,
            )
        if active_updates:
            cur.executemany(
                """
                UPDATE stock.watch_pool
                SET d2_state = %s,
                    alert_flags = %s,
                    alert_valid_mask = %s,
                    track_signal_status = %s,
                    last_synced_snapshot_seq = %s,
                    updated_at = NOW()
                WHERE watch_id = %s AND watch_status = 'ACTIVE'
                """,
                active_updates,
            )
    return len(batch_hist_track_params) + len(batch_today_track_params)


def repair_watch_pool_history_tracks(
    conn: psycopg.Connection[Any],
    *,
    reader: Any,
    as_of_date: date,
    authorized_reason: str,
    watch_ids: Sequence[int] | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    include_exited: bool = True,
    hs300_index_code: str | None = None,
) -> dict[str, Any]:
    """受控内部历史观察池日轨纠错入口（仅限授权 Service/CLI 显式调用，不占 HTTP 端点，与实时日更物理分离）。

    红线：严禁篡改入池冻结价、入池理由或推翻已归档退出事实；仅在授权范围内重算落盘日轨指标与掩码。
    """
    reason_clean = str(authorized_reason or "").strip()
    if not reason_clean:
        raise ValueError("历史观察池纠错必须提供非空 authorized_reason 审计原因")
    if start_date is not None and end_date is not None and end_date < start_date:
        raise ValueError("历史纠错区间 end_date 不能早于 start_date")
    id_filter = [int(w) for w in watch_ids] if watch_ids is not None else None
    if id_filter is not None and not id_filter:
        return {"repaired_watch_count": 0, "upserted_track_rows": 0}

    statuses = ("ACTIVE", "EXITED") if include_exited else ("ACTIVE",)
    with conn.cursor() as cur:
        sql = """
            SELECT watch_id, ts_code, episode_id, strategy_track, entry_source,
                   strategy_id, entry_date, entry_raw_close, entry_hfq_close,
                   entry_reason, watch_status, d2_state, alert_flags,
                   alert_valid_mask, track_signal_status, exit_date,
                   exit_hfq_close, exit_reason, exit_triggers_summary,
                   stop_loss_pct, max_drawdown_exit_pct, exit_on_ma20_break,
                   max_hold_sessions, last_synced_snapshot_seq, created_at
            FROM stock.watch_pool
            WHERE watch_status = ANY(%s)
              AND entry_date <= %s
        """
        params: list[Any] = [list(statuses), as_of_date]
        if id_filter is not None:
            sql += " AND watch_id = ANY(%s)"
            params.append(id_filter)
        sql += " ORDER BY watch_id ASC FOR UPDATE"
        cur.execute(sql, tuple(params))
        cols = [d.name for d in cur.description]
        records = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

    if not records:
        resolved_queue_cnt = 0
        if id_filter is None and include_exited:
            eff_resolve_end = (
                min(end_date, as_of_date) if end_date is not None else as_of_date
            )
            resolved_queue_cnt = resolve_watch_pool_pending_repairs(
                conn,
                resolved_reason=reason_clean,
                start_date=start_date,
                end_date=eff_resolve_end,
            )
        return {
            "repaired_watch_count": 0,
            "upserted_track_rows": 0,
            "updated_master_count": 0,
            "resolved_queue_count": resolved_queue_cnt,
            "authorized_reason": reason_clean,
        }

    ts_codes = sorted({str(r["ts_code"]) for r in records})
    min_entry = min(r["entry_date"] for r in records)
    large_idx = hs300_index_code or get_style_scissor_index_codes()[0]
    open_dates, pf_by_sym, cs_by_sym, hs300_map, snap_seq = (
        _load_snapshot_inputs_for_watch_sync(
            reader=reader,
            ts_codes=ts_codes,
            min_entry=min_entry,
            as_of_date=as_of_date,
            large_idx=large_idx,
        )
    )

    batch_params: list[tuple[Any, ...]] = []
    repaired_ids: set[int] = set()
    for rec in records:
        sym = str(rec["ts_code"])
        tracks = compute_watch_daily_track_series(
            watch_record=rec,
            open_trade_dates=open_dates,
            price_rows_by_date=pf_by_sym.get(sym, {}),
            cs_rows_by_date=cs_by_sym.get(sym, {}),
            hs300_close_by_date=hs300_map,
            as_of_date=as_of_date,
            snapshot_seq=snap_seq,
        )
        if (
            rec["watch_status"] == "EXITED"
            and rec.get("exit_date") is not None
            and tracks
        ):
            if tracks[-1]["trade_date"] == rec["exit_date"] and rec.get(
                "exit_triggers_summary"
            ):
                tracks[-1]["track_signal_status"] = "STOP_TRIGGERED"
        for tr in tracks:
            td = tr["trade_date"]
            if start_date is not None and td < start_date:
                continue
            if end_date is not None and td > end_date:
                continue
            repaired_ids.add(int(rec["watch_id"]))
            batch_params.append(
                (
                    tr["watch_id"],
                    tr["trade_date"],
                    tr["holding_sessions"],
                    tr["hfq_close"],
                    tr["cum_return_hfq"],
                    tr["max_gain_hfq"],
                    tr["current_drawdown_hfq"],
                    tr["max_drawdown_hfq"],
                    tr["excess_return_hs300"],
                    tr["d2_state"],
                    tr["alert_flags"],
                    tr["alert_valid_mask"],
                    tr["track_signal_status"],
                    tr["moneyflow_net_yuan"],
                    tr["synced_snapshot_seq"],
                )
            )
    if batch_params:
        with conn.cursor() as cur:
            cur.executemany(_WATCH_TRACK_UPSERT_SQL, batch_params)
    # R2-P0-09 + 域 1 P1-02：回写主表最新掩码；仅在全量覆盖（未按 watch_ids 过滤且含 EXITED）时关闭队列，
    # 且关闭上界严格钳位至 min(end_date, as_of_date)，杜绝局部纠错误关未修队列！
    updated_master_cnt = _sync_watch_pool_master_from_latest_tracks(
        conn, sorted(repaired_ids)
    )
    resolved_queue_cnt = 0
    if id_filter is None and include_exited:
        eff_resolve_end = (
            min(end_date, as_of_date) if end_date is not None else as_of_date
        )
        resolved_queue_cnt = resolve_watch_pool_pending_repairs(
            conn,
            resolved_reason=reason_clean,
            start_date=start_date,
            end_date=eff_resolve_end,
        )
    return {
        "repaired_watch_count": len(repaired_ids),
        "upserted_track_rows": len(batch_params),
        "updated_master_count": updated_master_cnt,
        "resolved_queue_count": resolved_queue_cnt,
        "synced_snapshot_seq": snap_seq,
        "authorized_reason": reason_clean,
    }


def get_watch_pool(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/watch-pool：支持按 trade_date 严格纯日轨历史截断与按个股合并视图。"""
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
                       alert_valid_mask, track_signal_status, exit_date,
                       exit_hfq_close, exit_reason, exit_triggers_summary,
                       stop_loss_pct, max_drawdown_exit_pct, exit_on_ma20_break,
                       max_hold_sessions, last_synced_snapshot_seq, created_at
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
                           cum_return_hfq, max_gain_hfq, current_drawdown_hfq,
                           max_drawdown_hfq, excess_return_hs300, d2_state,
                           alert_flags, alert_valid_mask, track_signal_status,
                           moneyflow_net_yuan, synced_snapshot_seq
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

    all_codes_for_meta = sorted({str(r["ts_code"]) for r in raw_records})
    all_track_dates = [
        tr["trade_date"]
        for tlist in tracks_by_wid.values()
        for tr in tlist
        if isinstance(tr.get("trade_date"), date)
    ]
    sym_meta, bar_state_map = _lookup_symbol_meta_and_bar_states(
        ctx, all_codes_for_meta, as_of_date=as_of, track_dates=all_track_dates
    )
    items: list[dict[str, Any]] = []
    for rec in raw_records:
        wid = int(rec["watch_id"])
        sym = str(rec["ts_code"])
        enriched_tracks = [
            {
                **tr,
                "bar_state": bar_state_map.get(
                    (sym, tr["trade_date"]),
                    "ACTUAL" if tr.get("hfq_close") is not None else "DATA_MISSING",
                ),
            }
            for tr in tracks_by_wid.get(wid, [])
        ]
        proj = project_watch_record_as_of(
            rec,
            notes=notes_by_wid.get(wid, []),
            tracks=enriched_tracks,
            as_of_date=as_of,
            include_undone=include_undone,
        )
        if proj is None:
            continue
        if status_filter and proj["watch_status"] != status_filter:
            continue
        items.append(proj)

    name_map = _lookup_symbol_names(
        ctx, sorted({it["ts_code"] for it in items}), as_of_date=as_of
    )
    from stock_a.pro_v2.compute.chips_lights_engine import decode_watch_alert_summary

    for it in items:
        it["name"] = name_map.get(it["ts_code"], "")
        sw_l1_v, is_bj_v = sym_meta.get(
            it["ts_code"], (None, str(it["ts_code"]).endswith(".BJ"))
        )
        it["alerts_decoded"] = decode_watch_alert_summary(
            alert_flags=it.get("alert_flags"),
            alert_valid_mask=it.get("alert_valid_mask"),
            sw_l1_code=sw_l1_v,
            is_bj=is_bj_v,
        )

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
            "total_count": len(items),
            "items": items,
            "grouped_by_symbol": list(by_sym.values()),
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=as_of,
        schema_contract_version=active.schema_contract_version if active else None,
    )


def post_watch_pool_entry(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    """POST /api/v2/watch-pool：新增观察池记录，冻结入池价与入池理由，支持退出配置与可选幂等键。"""
    raw_code = str(body.get("ts_code") or "").strip()
    if not raw_code:
        raise ValueError("ts_code 不能为空")
    ts_code = normalize_ts_code(raw_code)

    entry_source = str(body.get("entry_source") or "MANUAL").strip().upper()
    if entry_source not in VALID_ENTRY_SOURCES:
        raise ValueError(f"非法 entry_source: {entry_source}")

    default_track = "MANUAL_TRACK" if entry_source == "MANUAL" else "SWING_TRACK"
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
    raw_idem = body.get("request_idempotency_key")
    req_idem = (
        str(raw_idem).strip()
        if raw_idem is not None and str(raw_idem).strip()
        else None
    )

    stop_loss_pct = _validate_optional_exit_pct(
        body.get("stop_loss_pct"), "stop_loss_pct"
    )
    max_drawdown_exit_pct = _validate_optional_exit_pct(
        body.get("max_drawdown_exit_pct"), "max_drawdown_exit_pct"
    )
    exit_on_ma20_break = bool(body.get("exit_on_ma20_break", False))
    max_hold_sessions = _validate_optional_max_hold(body.get("max_hold_sessions"))

    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=False) as conn:
        active = get_active_snapshot(conn)
        if req_idem is not None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT watch_id, ts_code, entry_source, strategy_track, strategy_id,
                           entry_date, entry_raw_close, entry_hfq_close, entry_reason,
                           watch_status, track_signal_status, created_at
                    FROM stock.watch_pool
                    WHERE request_idempotency_key = %s
                    """,
                    (req_idem,),
                )
                ex = cur.fetchone()
                if ex is not None:
                    return build_v2_envelope(
                        {
                            "watch_id": int(ex[0]),
                            "ts_code": str(ex[1]),
                            "entry_source": str(ex[2]),
                            "strategy_track": str(ex[3]),
                            "strategy_id": str(ex[4]),
                            "entry_date": ex[5].isoformat(),
                            "entry_raw_close": ex[6],
                            "entry_hfq_close": ex[7],
                            "price_pending": ex[7] is None,
                            "entry_reason": str(ex[8]),
                            "watch_status": str(ex[9]),
                            "d2_state": "NOT_APPLICABLE",
                            "track_signal_status": str(ex[10]),
                            "idempotent_replay": True,
                            "created_at": ex[11].isoformat() if ex[11] else None,
                        },
                        snapshot_seq=active.snapshot_seq if active else 0,
                        trade_date=ex[5],
                        schema_contract_version=active.schema_contract_version
                        if active
                        else None,
                    )

        entry_date = _parse_date_param(body.get("entry_date"), "entry_date") or (
            active.latest_trade_date
            if active and active.latest_trade_date
            else today_shanghai()
        )
        _validate_official_trade_date(ctx, active, entry_date, "entry_date")

        snap_raw, snap_hfq, _snap_d2, _bar_st, snapshot_ready = (
            _lookup_symbol_price_on_date(
                ctx, ts_code, entry_date, episode_id=episode_id
            )
        )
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
        if (
            snapshot_ready
            and snap_hfq is None
            and (req_raw is not None or req_hfq is not None)
        ):
            raise ValueError(
                f"{ts_code} 在 {entry_date.isoformat()} 停牌或无有效 ACTUAL 收盘价，"
                "禁止手工传入伪造入池基准价；请留空以待定观察入池"
            )
        entry_raw_close = snap_raw if snap_raw is not None else req_raw
        entry_hfq_close = snap_hfq if snap_hfq is not None else req_hfq

        final_watch_status = "ACTIVE"
        final_signal_status = "UNEVALUATED"
        synced_tracks = 0
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO stock.watch_pool (
                        ts_code, episode_id, strategy_track, entry_source,
                        strategy_id, entry_date, entry_raw_close, entry_hfq_close,
                        entry_reason, watch_status, d2_state, alert_flags,
                        alert_valid_mask, track_signal_status, request_idempotency_key,
                        stop_loss_pct, max_drawdown_exit_pct, exit_on_ma20_break,
                        max_hold_sessions
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ACTIVE', 'NOT_APPLICABLE',
                        0, 0, 'UNEVALUATED', %s, %s, %s, %s, %s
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
                        req_idem,
                        stop_loss_pct,
                        max_drawdown_exit_pct,
                        exit_on_ma20_break,
                        max_hold_sessions,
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
            if active is not None and active.latest_trade_date is not None:
                synced_tracks = sync_watch_pool_daily_tracks(
                    conn,
                    reader=ctx.reader,
                    as_of_date=active.latest_trade_date,
                    watch_ids=[int(wid)],
                )
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT watch_status, track_signal_status FROM stock.watch_pool WHERE watch_id = %s",
                        (int(wid),),
                    )
                    st_row = cur.fetchone()
                    if st_row is not None:
                        final_watch_status = str(st_row[0])
                        final_signal_status = str(st_row[1])
            conn.commit()
        except psycopg.errors.UniqueViolation as exc:
            conn.rollback()
            # R2-P1-17 + 域 1 P2-01：严格仅命中 uq_watch_pool_req_idem 并发冲突才执行幂等重放，其余冲突拒绝误重放
            constraint_name = str(
                getattr(getattr(exc, "diag", None), "constraint_name", "") or ""
            )
            if req_idem is not None and constraint_name == "uq_watch_pool_req_idem":
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT watch_id, ts_code, entry_source, strategy_track, strategy_id,
                               entry_date, entry_raw_close, entry_hfq_close, entry_reason,
                               watch_status, track_signal_status, created_at
                        FROM stock.watch_pool
                        WHERE request_idempotency_key = %s
                        """,
                        (req_idem,),
                    )
                    ex_after = cur.fetchone()
                if ex_after is not None:
                    return build_v2_envelope(
                        {
                            "watch_id": int(ex_after[0]),
                            "ts_code": str(ex_after[1]),
                            "entry_source": str(ex_after[2]),
                            "strategy_track": str(ex_after[3]),
                            "strategy_id": str(ex_after[4]),
                            "entry_date": ex_after[5].isoformat(),
                            "entry_raw_close": ex_after[6],
                            "entry_hfq_close": ex_after[7],
                            "price_pending": ex_after[7] is None,
                            "entry_reason": str(ex_after[8]),
                            "watch_status": str(ex_after[9]),
                            "d2_state": "NOT_APPLICABLE",
                            "track_signal_status": str(ex_after[10]),
                            "idempotent_replay": True,
                            "created_at": ex_after[11].isoformat()
                            if ex_after[11]
                            else None,
                        },
                        snapshot_seq=active.snapshot_seq if active else 0,
                        trade_date=ex_after[5],
                        schema_contract_version=active.schema_contract_version
                        if active
                        else None,
                    )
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
            "watch_status": final_watch_status,
            "d2_state": "NOT_APPLICABLE",
            "track_signal_status": final_signal_status,
            "track_count": synced_tracks,
            "created_at": created_at.isoformat() if created_at else None,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=entry_date,
        schema_contract_version=active.schema_contract_version if active else None,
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
                SELECT watch_id, ts_code, episode_id, strategy_track, entry_source,
                       strategy_id, entry_date, entry_raw_close, entry_hfq_close,
                       entry_reason, watch_status, d2_state, alert_flags,
                       alert_valid_mask, track_signal_status, exit_date,
                       exit_hfq_close, exit_reason, exit_triggers_summary,
                       stop_loss_pct, max_drawdown_exit_pct, exit_on_ma20_break,
                       max_hold_sessions, last_synced_snapshot_seq, created_at
                FROM stock.watch_pool
                WHERE watch_id = %s
                FOR UPDATE
                """,
                (watch_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"观察记录 watch_id={watch_id} 不存在")
            cols = [d.name for d in cur.description]
            rec = dict(zip(cols, row, strict=True))
            ts_code = str(rec["ts_code"])
            entry_date = rec["entry_date"]
            cur_status = str(rec["watch_status"])
            if cur_status != "ACTIVE":
                raise ValueError(
                    f"观察记录当前状态为 {cur_status}，仅 ACTIVE 允许执行退出归档"
                )

            exit_date = _parse_date_param(body.get("exit_date"), "exit_date") or (
                active.latest_trade_date
                if active and active.latest_trade_date
                else today_shanghai()
            )
            # P0-28：退出日严禁超快照最新交易日、严禁非官方开市日（周末/休市）
            _validate_official_trade_date(ctx, active, exit_date, "exit_date")
            if exit_date < entry_date:
                raise ValueError(
                    f"exit_date ({exit_date.isoformat()}) 不能早于 entry_date ({entry_date.isoformat()})"
                )

            req_exit_hfq = (
                _validate_optional_pos_price(body["exit_hfq_close"], "exit_hfq_close")
                if body.get("exit_hfq_close") is not None
                else None
            )
            _, snap_hfq, _, _, snapshot_ready = _lookup_symbol_price_on_date(
                ctx, str(ts_code), exit_date
            )
            # R2-P1-18（对齐 TDD §3.3 边界 3）：快照存在真价时权威快照价优先；
            # 停牌/无有效 ACTUAL 价时手工退出与自动退出统一置 exit_hfq_close = NULL，绝不把上日旧价冒充当日退出价
            if snap_hfq is not None:
                exit_hfq = snap_hfq
            elif snapshot_ready:
                if req_exit_hfq is not None:
                    raise ValueError(
                        f"{ts_code} 在 {exit_date.isoformat()} 停牌或无有效 ACTUAL 收盘价，"
                        "禁止手工传入伪造退出价；请留空（停牌退出按合同记录 exit_hfq_close=NULL）"
                    )
                exit_hfq = None
            else:
                exit_hfq = req_exit_hfq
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
            # 1) 截断 > exit_date 的未来日轨
            cur.execute(
                """
                DELETE FROM stock.watch_daily_track
                WHERE watch_id = %s AND trade_date > %s
                """,
                (watch_id, exit_date),
            )

        # 2) R2-P1-18：若 exit_date 日轨尚未同步，沿已有日轨前态补齐至 exit_date（DO NOTHING 绝不覆写历史日轨）
        if active is not None and getattr(ctx, "reader", None) is not None:
            ex_frontiers = _load_existing_track_frontiers(
                conn, [watch_id], {watch_id: rec.get("entry_hfq_close")}
            )
            fr = ex_frontiers.get(watch_id)
            if fr is None or fr["max_date"] < exit_date:
                large_idx = get_style_scissor_index_codes()[0]
                try:
                    open_dates, pf_by_sym, cs_by_sym, hs300_map, snap_seq = (
                        _load_snapshot_inputs_for_watch_sync(
                            reader=ctx.reader,
                            ts_codes=[ts_code],
                            min_entry=entry_date,
                            as_of_date=exit_date,
                            large_idx=large_idx,
                        )
                    )
                    rec_exited = dict(rec)
                    rec_exited["watch_status"] = "EXITED"
                    rec_exited["exit_date"] = exit_date
                    missing_tracks = compute_watch_daily_track_series(
                        watch_record=rec_exited,
                        open_trade_dates=open_dates,
                        price_rows_by_date=pf_by_sym.get(ts_code, {}),
                        cs_rows_by_date=cs_by_sym.get(ts_code, {}),
                        hs300_close_by_date=hs300_map,
                        as_of_date=exit_date,
                        snapshot_seq=snap_seq,
                        start_after_date=fr["max_date"] if fr is not None else None,
                        initial_running_peak_hfq=fr["peak_hfq"]
                        if fr is not None
                        else None,
                        initial_max_gain_hfq=fr["max_gain_hfq"]
                        if fr is not None
                        else None,
                        initial_max_drawdown_hfq=fr["max_drawdown_hfq"]
                        if fr is not None
                        else None,
                        initial_last_actual_trade_date=fr["last_actual_td"]
                        if fr is not None
                        else None,
                    )
                    if missing_tracks:
                        with conn.cursor() as cur2:
                            cur2.executemany(
                                _WATCH_TRACK_INSERT_ONLY_SQL,
                                [
                                    (
                                        tr["watch_id"],
                                        tr["trade_date"],
                                        tr["holding_sessions"],
                                        tr["hfq_close"],
                                        tr["cum_return_hfq"],
                                        tr["max_gain_hfq"],
                                        tr["current_drawdown_hfq"],
                                        tr["max_drawdown_hfq"],
                                        tr["excess_return_hs300"],
                                        tr["d2_state"],
                                        tr["alert_flags"],
                                        tr["alert_valid_mask"],
                                        tr["track_signal_status"],
                                        tr["moneyflow_net_yuan"],
                                        tr["synced_snapshot_seq"],
                                    )
                                    for tr in missing_tracks
                                ],
                            )
                except LakeUninitializedError:
                    pass

        # 3) R2-P1-18：同步按 <= exit_date 最新日轨回写 watch_pool 主表掩码、信号态与快照序号，彻底清除未来残留脏警报
        _sync_watch_pool_master_from_latest_tracks(conn, [watch_id])
        with conn.cursor() as cur3:
            cur3.execute(
                """
                SELECT alert_flags, alert_valid_mask, track_signal_status, last_synced_snapshot_seq
                FROM stock.watch_pool
                WHERE watch_id = %s
                """,
                (watch_id,),
            )
            m_row = cur3.fetchone()
        conn.commit()

    return build_v2_envelope(
        {
            "watch_id": watch_id,
            "ts_code": str(ts_code),
            "watch_status": "EXITED",
            "exit_date": exit_date.isoformat(),
            "exit_hfq_close": exit_hfq,
            "exit_reason": exit_reason,
            "alert_flags": int(m_row[0] or 0) if m_row is not None else 0,
            "alert_valid_mask": int(m_row[1] or 0) if m_row is not None else 0,
            "track_signal_status": str(m_row[2])
            if m_row is not None
            else "UNEVALUATED",
            "last_synced_snapshot_seq": int(m_row[3])
            if (m_row is not None and m_row[3] is not None)
            else None,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=exit_date,
        schema_contract_version=active.schema_contract_version if active else None,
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
                FOR UPDATE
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
                RETURNING watch_id
                """,
                (watch_id,),
            )
            if cur.fetchone() is None:
                raise PermissionError(
                    f"撤销失败：watch_id={watch_id} 状态已发生并发变更，请刷新后重试"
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
        schema_contract_version=active.schema_contract_version if active else None,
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
                "SELECT watch_id, watch_status FROM stock.watch_pool WHERE watch_id = %s",
                (watch_id,),
            )
            wp_row = cur.fetchone()
            if wp_row is None:
                raise KeyError(f"观察记录 watch_id={watch_id} 不存在")
            if str(wp_row[1] or "").upper() == "UNDONE":
                raise KeyError(f"观察记录 watch_id={watch_id} 已撤销")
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
        schema_contract_version=active.schema_contract_version if active else None,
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
        max_note_date = (
            active.latest_trade_date
            if active is not None and active.latest_trade_date is not None
            else today_shanghai()
        )
        if note_date > max_note_date:
            raise ValueError(
                f"笔记日期 ({note_date.isoformat()}) 超过当前最新可用日 "
                f"({max_note_date.isoformat()})，禁止写入未来日期复盘笔记"
            )
        with conn.cursor() as cur:
            cur.execute(
                "SELECT entry_date, watch_status FROM stock.watch_pool WHERE watch_id = %s",
                (watch_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"观察记录 watch_id={watch_id} 不存在")
            entry_d, w_status = row
            if str(w_status or "").upper() == "UNDONE":
                raise ValueError("已撤销（UNDONE）的观察记录禁止写入复盘笔记")
            if note_date < entry_d:
                raise ValueError(
                    f"笔记日期 {note_date.isoformat()} 不能早于入池日期 {entry_d.isoformat()}"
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
        schema_contract_version=active.schema_contract_version if active else None,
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
    groups = sorted({r["group_name"] for r in rows})
    for r in rows:
        r["name"] = name_map.get(r["ts_code"], "")
    return build_v2_envelope(
        {
            "total": len(rows),
            "total_count": len(rows),
            "groups": groups,
            "items": rows,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
        schema_contract_version=active.schema_contract_version if active else None,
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
        schema_contract_version=active.schema_contract_version if active else None,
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
        schema_contract_version=active.schema_contract_version if active else None,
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
    "repair_watch_pool_history_tracks",
    "sync_watch_pool_daily_tracks",
]
