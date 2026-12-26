"""目录、波段状态、初始化、任务审计与环境/血缘诊断查询模块（V3.2 契约对齐）。"""

from __future__ import annotations

import os
import shutil
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from stock_a.pro_v2.api.common import (
    _clean_num,
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.client.rate_limiter import today_shanghai
from stock_a.pro_v2.client.tushare_market_fetcher import normalize_ts_code
from stock_a.pro_v2.compute.thresholds import LIMIT_ACTIVE_OBSERVATION_SESSIONS
from stock_a.pro_v2.config import PRO_V2_TARGET_DB
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError
from stock_a.pro_v2.lake.schemas import CURRENT_SCHEMA_CONTRACT_VERSION
from stock_a.pro_v2.scheduler.pg_state import (
    connect_v2,
    get_active_snapshot,
    list_job_runs,
    list_missing_wave_sources,
    list_pending_watch_pool_repairs,
    list_wave_source_statuses_for_date,
    list_wave_watermarks_for_date,
)
from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import W4_STOCK_SOURCES


def _dir_disk_stats(root: Path) -> tuple[int, int]:
    """统计目录内真实文件总字节数与文件数（仅遍历现存普通文件，目录缺失返 0, 0）。"""
    if not root.is_dir():
        return 0, 0
    total_bytes = 0
    file_count = 0
    stack: list[Path] = [root]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            total_bytes += int(
                                entry.stat(follow_symlinks=False).st_size
                            )
                            file_count += 1
                    except OSError:
                        continue
        except OSError:
            continue
    return total_bytes, file_count


def _sse_filter_sql(cursor: Any, cal_src: str) -> str:
    cal_cols = {
        str(c[0])
        for c in cursor.execute(f"DESCRIBE SELECT * FROM {cal_src}").fetchall()
    }
    if "exchange" in cal_cols:
        return "AND UPPER(COALESCE(CAST(exchange AS VARCHAR), 'SSE')) = 'SSE'"
    return ""


def get_catalog(ctx: Any) -> dict[str, Any]:
    try:
        with ctx.reader.leased_cursor() as leased:
            cs_src = leased.read_parquet_sql("daily_cross_section")
            rows = leased.cursor.execute(
                f"""
                SELECT
                    trade_date,
                    COUNT(*) AS total_count,
                    SUM(CASE WHEN bar_state = 'ACTUAL' THEN 1 ELSE 0 END) AS actual_count,
                    SUM(CASE WHEN is_research_universe THEN 1 ELSE 0 END) AS universe_count
                FROM {cs_src}
                WHERE (? IS NULL OR trade_date <= ?)
                GROUP BY trade_date
                HAVING SUM(CASE WHEN bar_state = 'ACTUAL' THEN 1 ELSE 0 END) > 0
                ORDER BY trade_date ASC
                """,
                [leased.latest_trade_date, leased.latest_trade_date],
            ).fetchall()

            # P1-11：严禁吞没日历查询异常；仅当 dims/trade_cal 物理不存在时标记 MISSING
            cal_open_dates: list[date] = []
            calendar_status = "READY"
            if not leased.has_table("dims/trade_cal"):
                calendar_status = "MISSING"
            elif rows:
                cal_src = leased.read_parquet_sql("dims/trade_cal")
                exch_sql = _sse_filter_sql(leased.cursor, cal_src)
                first_d = rows[0][0]
                last_d = rows[-1][0]
                cal_rows = leased.cursor.execute(
                    f"""
                    SELECT DISTINCT CAST(trade_date AS DATE) AS td
                    FROM {cal_src}
                    WHERE is_open = 1 {exch_sql}
                      AND CAST(trade_date AS DATE) >= ?
                      AND CAST(trade_date AS DATE) <= ?
                    ORDER BY td ASC
                    """,
                    [first_d, last_d],
                ).fetchall()
                cal_open_dates = [r[0] for r in cal_rows if isinstance(r[0], date)]

            # 联合 PG wave_source_status 精确区分价格就绪（daily+adj）与核心研究全就绪（+daily_basic）
            w1_status_by_day: dict[str, dict[str, str]] = {}
            with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as pg_conn:
                with pg_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT trade_date, source_name, status
                        FROM stock.wave_source_status
                        WHERE wave_code = 'W1'
                          AND source_name IN ('daily', 'adj_factor', 'daily_basic')
                        """
                    )
                    for td_v, s_name, st_v in cur.fetchall():
                        d_iso = (
                            td_v.isoformat() if isinstance(td_v, date) else str(td_v)
                        )
                        w1_status_by_day.setdefault(d_iso, {})[str(s_name)] = str(st_v)

            dates = [
                r[0].isoformat() if isinstance(r[0], date) else str(r[0]) for r in rows
            ]
            date_set = set(dates)
            gap_dates = [
                d.isoformat() for d in cal_open_dates if d.isoformat() not in date_set
            ]
            versions = []
            core_ready_dates: list[str] = []
            for d, r in zip(dates, rows, strict=True):
                day_src = w1_status_by_day.get(d, {})
                daily_st = day_src.get("daily")
                adj_st = day_src.get("adj_factor")
                basic_st = day_src.get("daily_basic")
                if day_src:
                    price_ready = daily_st == "READY" and adj_st == "READY"
                    core_ready = price_ready and basic_st == "READY"
                    raw_cov = (
                        "COMPLETE"
                        if daily_st == "READY"
                        else ("PARTIAL" if int(r[2]) > 0 else "EMPTY")
                    )
                    qfq_cov = (
                        "COMPLETE"
                        if price_ready
                        else ("PARTIAL" if int(r[2]) > 0 else "EMPTY")
                    )
                    missing_w1 = [
                        s
                        for s in ("daily", "adj_factor", "daily_basic")
                        if day_src.get(s) != "READY"
                    ]
                else:
                    price_ready = int(r[2]) > 0
                    core_ready = False
                    raw_cov = "PARTIAL" if int(r[2]) > 0 else "EMPTY"
                    qfq_cov = "PARTIAL" if int(r[2]) > 0 else "EMPTY"
                    missing_w1 = ["daily", "adj_factor", "daily_basic"]
                if core_ready:
                    core_ready_dates.append(d)
                versions.append(
                    {
                        "session_date": d,
                        "total_count": int(r[1]),
                        "actual_count": int(r[2]),
                        "universe_count": int(r[3]),
                        "price_ready": price_ready,
                        "core_ready": core_ready,
                        "raw_coverage_status": raw_cov,
                        "qfq_coverage_status": qfq_cov,
                        "missing_w1_sources": missing_w1,
                    }
                )
            latest_td = (
                dates[-1]
                if dates
                else (
                    leased.latest_trade_date.isoformat()
                    if leased.latest_trade_date
                    else None
                )
            )
            return build_v2_envelope(
                {
                    "initialized": True,
                    "state": "READY" if dates else "EMPTY_SNAPSHOT",
                    "engine": "PRO_V2",
                    "database": PRO_V2_TARGET_DB,
                    "calendar_status": calendar_status,
                    "latest_trade_date": latest_td,
                    "dates": dates,
                    "core_ready_dates": core_ready_dates,
                    "gap_dates": gap_dates,
                    "versions": versions,
                    "snapshot_dir": leased.snapshot_dir,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=latest_td,
                schema_contract_version=getattr(
                    leased, "schema_contract_version", None
                ),
            )
    except LakeUninitializedError:
        return build_v2_envelope(
            {
                "initialized": False,
                "state": "LAKE_UNINITIALIZED",
                "engine": "PRO_V2",
                "database": PRO_V2_TARGET_DB,
                "calendar_status": "MISSING",
                "latest_trade_date": None,
                "dates": [],
                "core_ready_dates": [],
                "gap_dates": [],
                "versions": [],
                "message": "数据湖尚未初始化，请前往「数据初始化」完成首次冷启动。",
            },
            snapshot_seq=0,
            trade_date=None,
            schema_contract_version=None,
        )


def _resolve_day_status(
    waves: list[dict[str, Any]],
    sources: list[dict[str, Any]],
    *,
    pledge_recent_ready: bool = False,
) -> tuple[str, list[str]]:
    """闭合 P1-11 / R2-P1-21：综合 W0–W4 波段水印与逐源状态（含 W4 按股域完整性）判定日级总态。"""
    wave_map = {str(w["wave_code"]): str(w["status"]) for w in waves}
    wave_obj_map = {str(w["wave_code"]): w for w in waves}
    w0_pre = wave_map.get("W0_PREOPEN")
    w0_eod = wave_map.get("W0_EOD_VERIFY")
    w1_st = wave_map.get("W1")
    w2_st = wave_map.get("W2")
    w3_st = wave_map.get("W3")
    w4_st = wave_map.get("W4")

    done_statuses = {"READY", "LEGALLY_EMPTY"}
    w4_cov_val = (wave_obj_map.get("W4") or {}).get("w4_coverage_ratio")
    w4_sources_map = {
        str(s.get("source_name") or ""): str(s.get("status") or "")
        for s in sources
        if str(s.get("wave_code") or "") == "W4"
    }

    # R2-P1-21：双重防线——即便历史旧水印误将 W4 标 READY，只要存在 W4 源记录且缺失任意按股域
    # （三大财报 / fina_indicator / top10_floatholders / pledge_stat / disclosure_date）或覆盖率 < 1，绝不标 ALL_READY
    w4_stock_complete = True
    if w4_cov_val is not None and float(w4_cov_val) < 1.0 - 1e-9:
        w4_stock_complete = False
    elif w4_sources_map:
        for req_stock in W4_STOCK_SOURCES:
            st_s = w4_sources_map.get(req_stock)
            if st_s in done_statuses:
                continue
            if req_stock == "pledge_stat" and pledge_recent_ready:
                continue
            w4_stock_complete = False
            break

    w4_effective_ready = (w4_st == "READY") and w4_stock_complete

    missing_waves: list[str] = []
    for req_w in ("W0_EOD_VERIFY", "W1", "W2", "W3", "W4"):
        if req_w == "W4":
            if not w4_effective_ready:
                missing_waves.append("W4")
        elif wave_map.get(req_w) != "READY":
            missing_waves.append(req_w)
    if w0_pre is not None and w0_pre != "READY":
        missing_waves.insert(0, "W0_PREOPEN")

    # 仅在 W0_PREOPEN/W0_EOD_VERIFY/W4 存在明确失败/截断时阻断虚标，允许正常盘后分波推进
    hard_failed_waves = [
        wc
        for wc in ("W0_PREOPEN", "W0_EOD_VERIFY", "W1", "W2", "W3", "W4")
        if wave_map.get(wc) == "FAILED"
    ]
    failed_sources = [
        s for s in sources if str(s.get("status") or "") in {"FAILED", "TRUNCATED"}
    ]

    if w1_st is None:
        return "NOT_COMPUTED", missing_waves
    if w1_st != "READY":
        return w1_st, missing_waves

    w0_ok = (w0_eod == "READY") and (w0_pre is None or w0_pre == "READY")
    if (
        w1_st == "READY"
        and w2_st == "READY"
        and w3_st == "READY"
        and w4_effective_ready
        and w0_ok
        and not hard_failed_waves
        and not failed_sources
    ):
        return "ALL_READY", missing_waves
    if w0_eod == "FAILED" or w0_pre == "FAILED":
        return "PARTIAL", missing_waves
    if w1_st == "READY" and w2_st == "READY":
        return "SENTIMENT_READY", missing_waves
    return "CORE_READY", missing_waves


def get_status(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    req_date = _parse_date_param(query.get("trade_date"), "trade_date")
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        recent_runs = list_job_runs(conn, limit=5)
        running_job_status: str | None = None
        for r in recent_runs:
            st = str(r.get("status") or "")
            if st in {"RUNNING", "VERIFYING_GATE"}:
                running_job_status = st
                break
        if active is None:
            return build_v2_envelope(
                {
                    "initialized": False,
                    "state": "LAKE_UNINITIALIZED",
                    "day_status": "LAKE_UNINITIALIZED",
                    "missing_waves": [],
                    "waves": [],
                    "sources": [],
                    "running_async": ctx.orchestrator.is_running_async(),
                    "running_job_status": running_job_status,
                },
                snapshot_seq=0,
                trade_date=None,
                schema_contract_version=None,
            )
        eff_date = req_date or active.latest_trade_date
        if eff_date is None:
            return build_v2_envelope(
                {
                    "initialized": True,
                    "state": "EMPTY_SNAPSHOT",
                    "day_status": "EMPTY_SNAPSHOT",
                    "missing_waves": [],
                    "waves": [],
                    "sources": [],
                    "running_async": ctx.orchestrator.is_running_async(),
                    "running_job_status": running_job_status,
                },
                snapshot_seq=active.snapshot_seq,
                trade_date=None,
                schema_contract_version=active.schema_contract_version,
            )
        # 严格按所请求的历史日/目标日查询，绝不拿今日状态冒充历史日
        waves = list_wave_watermarks_for_date(conn, trade_date=eff_date)
        sources = list_wave_source_statuses_for_date(conn, trade_date=eff_date)
        pledge_recent_ready = False
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status
                FROM stock.wave_source_status
                WHERE wave_code = 'W4'
                  AND source_name = 'pledge_stat'
                  AND trade_date BETWEEN %s AND %s
                ORDER BY trade_date DESC
                LIMIT 1
                """,
                (eff_date - timedelta(days=10), eff_date),
            )
            plg_r = cur.fetchone()
            pledge_recent_ready = bool(
                plg_r is not None and str(plg_r[0]) in {"READY", "LEGALLY_EMPTY"}
            )
        day_status, missing_waves = _resolve_day_status(
            waves, sources, pledge_recent_ready=pledge_recent_ready
        )
        return build_v2_envelope(
            {
                "initialized": True,
                "state": "READY",
                "day_status": day_status,
                "missing_waves": missing_waves,
                "is_historical_view": (
                    active.latest_trade_date is not None
                    and eff_date < active.latest_trade_date
                ),
                "latest_trade_date": (
                    active.latest_trade_date.isoformat()
                    if active.latest_trade_date
                    else None
                ),
                "waves": waves,
                "sources": sources,
                "running_async": ctx.orchestrator.is_running_async(),
                "running_job_status": running_job_status,
            },
            snapshot_seq=active.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=active.schema_contract_version,
        )


def get_initialize_status(ctx: Any) -> dict[str, Any]:
    """GET /api/v2/initialize/status：统一经 build_v2_envelope 返回含 state 的初始化状态（闭合 R2-P2-23）。"""
    raw_st = dict(ctx.orchestrator.get_initialize_status())
    initialized = bool(raw_st.get("initialized"))
    latest_td = raw_st.get("latest_trade_date")
    state_val = raw_st.get("state") or (
        "LAKE_UNINITIALIZED"
        if not initialized
        else ("READY" if latest_td is not None else "EMPTY_SNAPSHOT")
    )
    raw_st["state"] = state_val
    raw_st["expected_schema_contract_version"] = CURRENT_SCHEMA_CONTRACT_VERSION
    return build_v2_envelope(
        raw_st,
        snapshot_seq=int(raw_st.get("snapshot_seq") or 0),
        trade_date=raw_st.get("trade_date") or latest_td,
        schema_contract_version=raw_st.get("schema_contract_version"),
    )


def post_initialize_run(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    from stock_a.pro_v2.client.pilot_drill import has_verified_stage2_in_pg
    from stock_a.pro_v2.scheduler.stage3_init_pipeline import PILOT_MAX_SYMBOLS

    today = today_shanghai()
    end_d = _parse_date_param(body.get("end_date"), "end_date") or today
    start_d = _parse_date_param(body.get("start_date"), "start_date") or (
        end_d - timedelta(days=90)
    )
    raw_codes = body.get("ts_codes")
    ts_codes = (
        [str(c).strip() for c in raw_codes if str(c).strip()]
        if isinstance(raw_codes, list) and raw_codes
        else None
    )
    sync = _parse_bool_param(body.get("sync"), False)
    user_confirmed_g3 = _parse_bool_param(body.get("user_confirmed_g3"), False)
    stage2_verified = False
    is_large_pool = (ts_codes is None) or (len(ts_codes) > PILOT_MAX_SYMBOLS)
    is_long_window = (end_d - start_d).days > 120
    if is_long_window and is_large_pool:
        with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
            stage2_verified = has_verified_stage2_in_pg(conn)
        if not (user_confirmed_g3 and stage2_verified):
            raise ValueError(
                "G3_USER_CONFIRMATION_REQUIRED: 普通初始化入口禁止绕过 G3 门禁直接发起超过 120 自然日的大池历史拉取"
                "（需先通过落库 STAGE2_SHORT_WINDOW 的 Stage 2 实测并经用户显式授权 user_confirmed_g3=True）"
            )

    raw_kind = str(body.get("job_kind_override") or "").strip().upper()
    if raw_kind and raw_kind not in {"MINIMAL_INIT", "FULL_INIT"}:
        raise ValueError(
            f"PROTECTED_JOB_KIND_FORBIDDEN: HTTP 初始化入口禁止自报受保护的任务类型 '{raw_kind}'"
            "（STAGE2_SHORT_WINDOW / PILOT_50_DRILL 须经官方质量门禁控制器执行，STAGE3_FULL_HISTORY 由 G3 双门禁自动升级）"
        )
    if is_long_window and is_large_pool and user_confirmed_g3 and stage2_verified:
        job_kind_override: str | None = "STAGE3_FULL_HISTORY"
    else:
        job_kind_override = (
            raw_kind if raw_kind in {"MINIMAL_INIT", "FULL_INIT"} else None
        )

    default_overwrite = bool(
        is_long_window and is_large_pool and user_confirmed_g3 and stage2_verified
    )
    allow_overwrite_active = _parse_bool_param(
        body.get("allow_overwrite_active"), default_overwrite
    )

    kwargs = {
        "start_date": start_d,
        "end_date": end_d,
        "ts_codes": ts_codes,
        "fetch_sw_industry": _parse_bool_param(body.get("fetch_sw_industry"), False),
        "include_extended_waves": _parse_bool_param(
            body.get("include_extended_waves"), False
        ),
        "include_stock_domains": _parse_bool_param(
            body.get("include_stock_domains"), False
        ),
        "allow_overwrite_active": allow_overwrite_active,
        "user_confirmed_g3": user_confirmed_g3,
        "stage2_verified": stage2_verified,
        "job_kind_override": job_kind_override,
    }
    if sync:
        res = ctx.orchestrator.run_minimal_init(**kwargs)
        with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
            active_after = get_active_snapshot(conn)
        return build_v2_envelope(
            {
                "job_run_id": res.job_run_id,
                "job_kind": res.job_kind,
                "status": res.status,
                "processed_dates": [d.isoformat() for d in res.processed_dates],
                "snapshot_dir": res.snapshot_dir,
                "missing_sources": list(res.missing_sources),
                "elapsed_ms": res.elapsed_ms,
                "summary": res.summary,
            },
            snapshot_seq=res.snapshot_seq or 0,
            trade_date=res.processed_dates[-1] if res.processed_dates else end_d,
            schema_contract_version=(
                active_after.schema_contract_version if active_after else None
            ),
        )
    async_res = ctx.orchestrator.start_async(mode="INITIALIZE", kwargs=kwargs)
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
    return build_v2_envelope(
        async_res,
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else end_d,
        schema_contract_version=active.schema_contract_version if active else None,
    )


def get_jobs_runs(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    limit = _parse_int_param(query.get("limit"), 30, min_value=1, max_value=200)
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        runs = list_job_runs(conn, limit=limit)
    return build_v2_envelope(
        {
            "runs": runs,
            "total_count": len(runs),
            "running_async": ctx.orchestrator.is_running_async(),
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
        schema_contract_version=active.schema_contract_version if active else None,
    )


def post_jobs_trigger(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    today_bj = today_shanghai()
    end_d = (
        _parse_date_param(
            body.get("target_end_date") or body.get("end_date"), "target_end_date"
        )
        or today_bj
    )
    # R3-P0-07：入口强制校验 target_end_date <= 北京时间今日 + >120 日 G3 双门禁
    if end_d > today_bj:
        raise ValueError(
            f"FUTURE_DATE_NOT_ALLOWED: target_end_date ({end_d.isoformat()}) "
            f"超过当前北京时间日期 ({today_bj.isoformat()})，拒绝采集未来日期"
        )
    user_confirmed_g3 = _parse_bool_param(body.get("user_confirmed_g3"), False)
    stage2_verified = _parse_bool_param(body.get("stage2_verified"), False)
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn_chk:
        active_chk = get_active_snapshot(conn_chk)
        if (
            active_chk is not None
            and active_chk.latest_trade_date is not None
            and end_d > active_chk.latest_trade_date
            and (end_d - active_chk.latest_trade_date).days > 120
        ):
            from stock_a.pro_v2.client.pilot_drill import has_verified_stage2_in_pg

            if (not user_confirmed_g3) or (not has_verified_stage2_in_pg(conn_chk)):
                raise ValueError(
                    f"G3_CONFIRMATION_REQUIRED: 补日跨度 {(end_d - active_chk.latest_trade_date).days} 自然日 (>120)，"
                    "必须先通过 Stage 2 V3.0 门禁并在请求体显式传入 user_confirmed_g3=true"
                )
    raw_codes = body.get("ts_codes")
    ts_codes = (
        [str(c).strip() for c in raw_codes if str(c).strip()]
        if isinstance(raw_codes, list) and raw_codes
        else None
    )
    sync = _parse_bool_param(body.get("sync"), False)
    include_extended_waves = _parse_bool_param(body.get("include_extended_waves"), True)
    kwargs: dict[str, Any] = {
        "target_end_date": end_d,
        "ts_codes": ts_codes,
        "include_extended_waves": include_extended_waves,
        "user_confirmed_g3": user_confirmed_g3,
        "stage2_verified": stage2_verified,
    }
    if (
        "include_stock_domains" in body
        and body.get("include_stock_domains") is not None
    ):
        kwargs["include_stock_domains"] = _parse_bool_param(
            body.get("include_stock_domains"), include_extended_waves
        )
    if (
        "daily_stock_batch_size" in body
        and body.get("daily_stock_batch_size") is not None
    ):
        kwargs["daily_stock_batch_size"] = _parse_int_param(
            body.get("daily_stock_batch_size"), 50, min_value=1, max_value=500
        )
    if sync:
        res = ctx.orchestrator.run_daily_catchup(**kwargs)
        with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
            active_after = get_active_snapshot(conn)
        return build_v2_envelope(
            {
                "job_run_id": res.job_run_id,
                "status": res.status,
                "processed_dates": [d.isoformat() for d in res.processed_dates],
                "snapshot_dir": res.snapshot_dir,
                "missing_sources": list(res.missing_sources),
                "elapsed_ms": res.elapsed_ms,
                "summary": res.summary,
            },
            snapshot_seq=res.snapshot_seq or 0,
            trade_date=res.processed_dates[-1] if res.processed_dates else end_d,
            schema_contract_version=(
                active_after.schema_contract_version if active_after else None
            ),
        )
    async_res = ctx.orchestrator.start_async(mode="DAILY_CATCHUP", kwargs=kwargs)
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
    return build_v2_envelope(
        async_res,
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else end_d,
        schema_contract_version=active.schema_contract_version if active else None,
    )


def get_jobs_plan(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    end_d = (
        _parse_date_param(
            query.get("target_end_date") or query.get("end_date"), "target_end_date"
        )
        or today_shanghai()
    )
    include_ext = _parse_bool_param(query.get("include_extended_waves"), True)
    plan = dict(
        ctx.orchestrator.plan_daily_catchup(
            target_end_date=end_d, include_extended_waves=include_ext
        )
    )
    # R2-P2-23：直接复用 plan_daily_catchup 单次 PG 连接取回的快照信封元数据，避免二次建连握手
    snap_seq = plan.pop("_snapshot_seq", None)
    schema_ver = plan.pop("_schema_contract_version", None)
    if snap_seq is None:
        with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
            active = get_active_snapshot(conn)
        snap_seq = active.snapshot_seq if active else 0
        schema_ver = active.schema_contract_version if active else None
    return build_v2_envelope(
        plan,
        snapshot_seq=int(snap_seq or 0),
        trade_date=end_d,
        schema_contract_version=schema_ver,
    )


def post_jobs_cancel(ctx: Any) -> dict[str, Any]:
    res = ctx.orchestrator.request_cancel()
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
    return build_v2_envelope(
        res,
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
        schema_contract_version=active.schema_contract_version if active else None,
    )


def post_jobs_recover(ctx: Any) -> dict[str, Any]:
    recovered = ctx.orchestrator.recover_interrupted_jobs()
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
    return build_v2_envelope(
        {
            "recovered_count": int(recovered),
            "message": (
                f"已完成跨重启任务扫描，收敛 {recovered} 条残留 RUNNING / VERIFYING_GATE 记录"
            ),
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
        schema_contract_version=active.schema_contract_version if active else None,
    )


def _count_immature_limit_events(ctx: Any) -> dict[str, Any]:
    """基于活跃快照 dims/trade_cal(SSE) 与 limit_events 统计未满 30 个官方交易日的涨停出生事件数（P2-19）。"""
    try:
        with ctx.reader.leased_cursor() as leased:
            eff_latest = leased.latest_trade_date
            if (
                eff_latest is None
                or not leased.has_table("limit_events")
                or not leased.has_table("dims/trade_cal")
            ):
                return {
                    "count": 0,
                    "horizon_sessions": LIMIT_ACTIVE_OBSERVATION_SESSIONS,
                    "cutoff_birth_date": None,
                    "status": "NO_DATA",
                }
            cal_src = leased.read_parquet_sql("dims/trade_cal")
            ev_src = leased.read_parquet_sql("limit_events")
            exch_sql = _sse_filter_sql(leased.cursor, cal_src)
            cal_rows = leased.cursor.execute(
                f"""
                SELECT DISTINCT CAST(trade_date AS DATE) AS td
                FROM {cal_src}
                WHERE is_open = 1 {exch_sql} AND CAST(trade_date AS DATE) <= ?
                ORDER BY td DESC
                LIMIT ?
                """,
                [eff_latest, LIMIT_ACTIVE_OBSERVATION_SESSIONS],
            ).fetchall()
            recent_sessions = [r[0] for r in cal_rows if isinstance(r[0], date)]
            if not recent_sessions:
                return {
                    "count": 0,
                    "horizon_sessions": LIMIT_ACTIVE_OBSERVATION_SESSIONS,
                    "cutoff_birth_date": None,
                    "status": "CALENDAR_EMPTY",
                }
            cutoff_d = min(recent_sessions)
            cnt_row = leased.cursor.execute(
                f"""
                SELECT COUNT(*), COUNT(DISTINCT trade_date)
                FROM {ev_src}
                WHERE is_limit_up = TRUE
                  AND CAST(trade_date AS DATE) >= ?
                  AND CAST(trade_date AS DATE) <= ?
                """,
                [cutoff_d, eff_latest],
            ).fetchone()
            return {
                "count": int(cnt_row[0] or 0) if cnt_row else 0,
                "immature_session_count": int(cnt_row[1] or 0) if cnt_row else 0,
                "horizon_sessions": LIMIT_ACTIVE_OBSERVATION_SESSIONS,
                "cutoff_birth_date": cutoff_d.isoformat(),
                "latest_trade_date": eff_latest.isoformat(),
                "status": "READY",
            }
    except LakeUninitializedError:
        return {
            "count": 0,
            "horizon_sessions": LIMIT_ACTIVE_OBSERVATION_SESSIONS,
            "cutoff_birth_date": None,
            "status": "LAKE_UNINITIALIZED",
        }


def get_diagnostics(ctx: Any) -> dict[str, Any]:
    """GET /api/v2/diagnostics（闭合 P2-19：补齐契约版本、磁盘空间、活跃快照块占用与未成熟路径日历计数）。"""
    from stock_a.pro_v2.client.pilot_drill import has_verified_stage2_in_pg

    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        missing = list_missing_wave_sources(conn)
        runs = list_job_runs(conn, limit=10)
        stage2_verified = has_verified_stage2_in_pg(conn)

    lake_root = Path(ctx.config.lake_root)
    disk_probe_dir = lake_root
    while not disk_probe_dir.exists() and disk_probe_dir.parent != disk_probe_dir:
        disk_probe_dir = disk_probe_dir.parent
    disk_usage: dict[str, int | None] = {
        "total_bytes": None,
        "used_bytes": None,
        "free_bytes": None,
    }
    try:
        du = shutil.disk_usage(disk_probe_dir)
        disk_usage = {
            "total_bytes": int(du.total),
            "used_bytes": int(du.used),
            "free_bytes": int(du.free),
        }
    except OSError:
        pass

    active_snap_bytes = 0
    active_snap_files = 0
    if active is not None:
        snap_path = Path(ctx.config.snapshots_root) / active.active_snapshot_dir
        active_snap_bytes, active_snap_files = _dir_disk_stats(snap_path)

    immature_info = _count_immature_limit_events(ctx)

    return build_v2_envelope(
        {
            "database": PRO_V2_TARGET_DB,
            "lake_root": str(ctx.config.lake_root),
            "work_root": str(ctx.config.work_root),
            "initialized": active is not None,
            "stage2_verified": bool(stage2_verified),
            "active_snapshot_dir": active.active_snapshot_dir if active else None,
            "active_snapshot_disk_bytes": active_snap_bytes,
            "active_snapshot_file_count": active_snap_files,
            "disk_usage": disk_usage,
            "immature_limit_events_count": immature_info["count"],
            "immature_limit_paths": immature_info,
            "latest_trade_date": (
                active.latest_trade_date.isoformat()
                if active and active.latest_trade_date
                else None
            ),
            "missing_source_count": len(missing),
            "missing_sources": [
                {
                    "trade_date": m["trade_date"].isoformat(),
                    "wave_code": m["wave_code"],
                    "source_name": m["source_name"],
                    "status": m["status"],
                    "missing_summary": m["missing_summary"],
                }
                for m in missing[:30]
            ],
            "recent_runs": runs,
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
        schema_contract_version=active.schema_contract_version if active else None,
    )


def get_diagnostics_lineage(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    """GET /api/v2/diagnostics/lineage（TDD §6 族 12 新增端点）：基于落盘质量证据输出数据血缘与核验摘要。"""
    req_date = _parse_date_param(query.get("trade_date"), "trade_date")
    raw_sym = (query.get("ts_code") or "").strip()
    ts_code = normalize_ts_code(raw_sym) if raw_sym else None

    with ctx.reader.leased_cursor() as leased:
        eff_date = req_date or leased.latest_trade_date
        if eff_date is None:
            raise LakeUninitializedError("当前快照暂无交易日数据")

        domain_coverage: list[dict[str, Any]] = []
        watch_repair_pending_ranges: list[dict[str, Any]] = []
        with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
            sources = list_wave_source_statuses_for_date(conn, trade_date=eff_date)
            for s in sources:
                domain_coverage.append(
                    {
                        "kind": "WAVE_SOURCE",
                        "wave_code": s["wave_code"],
                        "source_name": s["source_name"],
                        "status": s["status"],
                        "actual_count": int(s["actual_count"]),
                        "expected_count": int(s["expected_count"]),
                        "missing_summary": s["missing_summary"],
                    }
                )
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT watch_id, ts_code, entry_date, watch_status,
                           last_synced_snapshot_seq, entry_hfq_close
                    FROM stock.watch_pool
                    WHERE watch_status = 'ACTIVE'
                      AND entry_date <= %s
                      AND (
                          last_synced_snapshot_seq IS NULL
                          OR last_synced_snapshot_seq < %s
                          OR entry_hfq_close IS NULL
                      )
                    ORDER BY entry_date ASC, watch_id ASC
                    LIMIT 50
                    """,
                    (eff_date, leased.snapshot_seq),
                )
                for wid, sym, ed, wst, seq_v, ehfq in cur.fetchall():
                    reasons: list[str] = []
                    if ehfq is None:
                        reasons.append("ENTRY_PRICE_PENDING")
                    if seq_v is None or int(seq_v) < leased.snapshot_seq:
                        reasons.append("SNAPSHOT_SYNC_BEHIND")
                    watch_repair_pending_ranges.append(
                        {
                            "kind": "WATCH_SYNC_BEHIND",
                            "watch_id": int(wid),
                            "ts_code": str(sym),
                            "start_date": ed.isoformat()
                            if isinstance(ed, date)
                            else str(ed),
                            "end_date": eff_date.isoformat(),
                            "watch_status": str(wst),
                            "last_synced_snapshot_seq": int(seq_v)
                            if seq_v is not None
                            else None,
                            "reasons": reasons,
                        }
                    )
            # R2-P0-09：合并输出历史补缺真实持久化的观察池待纠错区间队列
            for q_item in list_pending_watch_pool_repairs(conn, limit=50):
                watch_repair_pending_ranges.append(
                    {
                        "kind": "BACKFILL_HISTORY_REPAIR",
                        "repair_id": q_item["repair_id"],
                        "start_date": q_item["start_date"],
                        "end_date": q_item["end_date"],
                        "source_job_run_id": q_item["source_job_run_id"],
                        "snapshot_seq": q_item["snapshot_seq"],
                        "affected_watch_count": q_item["affected_watch_count"],
                        "reasons": ["HISTORICAL_BACKFILL_ISOLATED"],
                        "reason_detail": q_item["reason"],
                    }
                )

        # 检查核心派生表当日覆盖行数
        for tbl, date_col in (
            ("price_features_by_sym", "trade_date"),
            ("daily_cross_section", "trade_date"),
            ("sector_daily_metrics", "trade_date"),
            ("limit_events", "trade_date"),
            ("limit_daily_status", "trade_date"),
            ("market_thermometer", "trade_date"),
        ):
            if not leased.has_table(tbl):
                domain_coverage.append(
                    {
                        "kind": "DERIVED_TABLE",
                        "table_name": tbl,
                        "status": "TABLE_MISSING",
                        "row_count": 0,
                    }
                )
                continue
            t_src = leased.read_parquet_sql(tbl)
            cnt = int(
                leased.cursor.execute(
                    f"SELECT COUNT(*) FROM {t_src} WHERE {date_col} = ?",
                    [eff_date],
                ).fetchone()[0]
            )
            domain_coverage.append(
                {
                    "kind": "DERIVED_TABLE",
                    "table_name": tbl,
                    "status": "READY" if cnt > 0 else "LEGALLY_EMPTY",
                    "row_count": cnt,
                }
            )

        unit_checks: list[dict[str, Any]] = []
        universe_exclusion_breakdown: list[dict[str, Any]] = []
        score_tier_counts: dict[str, int] = {}
        symbol_lineage: dict[str, Any] | None = None

        if leased.has_table("daily_cross_section"):
            cs_src = leased.read_parquet_sql("daily_cross_section")
            cs_cols = {
                str(c[0])
                for c in leased.cursor.execute(
                    f"DESCRIBE SELECT * FROM {cs_src}"
                ).fetchall()
            }
            # 1) 研究池落选与状态分布
            for r in leased.cursor.execute(
                f"""
                SELECT is_research_universe, CAST(bar_state AS VARCHAR),
                       COALESCE(CAST(exclusion_reason AS VARCHAR), '—') AS reason,
                       COUNT(*) AS cnt
                FROM {cs_src}
                WHERE trade_date = ?
                GROUP BY 1, 2, 3
                ORDER BY cnt DESC, 1 DESC, 2 ASC, 3 ASC
                LIMIT 50
                """,
                [eff_date],
            ).fetchall():
                universe_exclusion_breakdown.append(
                    {
                        "is_research_universe": bool(r[0])
                        if r[0] is not None
                        else None,
                        "bar_state": str(r[1]) if r[1] is not None else "UNKNOWN",
                        "exclusion_reason": str(r[2]),
                        "count": int(r[3]),
                    }
                )

            # 2) score_tier 分布
            if "score_tier" in cs_cols:
                for r in leased.cursor.execute(
                    f"""
                    SELECT COALESCE(CAST(score_tier AS VARCHAR), 'UNSCORED') AS tier, COUNT(*)
                    FROM {cs_src}
                    WHERE trade_date = ?
                    GROUP BY 1
                    ORDER BY 1 ASC
                    """,
                    [eff_date],
                ).fetchall():
                    score_tier_counts[str(r[0])] = int(r[1])

            # 3) 物理单位与值域自检（基于落盘真实数据；闭合 R2-P1-23：收紧 pct_chg 100× 百分比尺度拦截）
            clv_expr = (
                "SUM(CASE WHEN cs.clv IS NOT NULL AND (cs.clv < -1e-9 OR cs.clv > 1.0 + 1e-9) THEN 1 ELSE 0 END)"
                if "clv" in cs_cols
                else "0"
            )
            pos60_expr = (
                "SUM(CASE WHEN cs.pos60 IS NOT NULL AND (cs.pos60 < -1e-9 OR cs.pos60 > 1.0 + 1e-9) THEN 1 ELSE 0 END)"
                if "pos60" in cs_cols
                else "0"
            )
            comp_expr = (
                "SUM(CASE WHEN cs.composite_score IS NOT NULL AND (cs.composite_score < -1e-9 OR cs.composite_score > 100.0 + 1e-9) THEN 1 ELSE 0 END)"
                if "composite_score" in cs_cols
                else "0"
            )
            if leased.has_table("limit_daily_status"):
                lds_src = leased.read_parquet_sql("limit_daily_status")
                lds_join_sql = (
                    f"LEFT JOIN (SELECT ts_code, CAST(limit_regime_status AS VARCHAR) AS lrs "
                    f"FROM {lds_src} WHERE trade_date = ? "
                    f"QUALIFY ROW_NUMBER() OVER (PARTITION BY ts_code ORDER BY "
                    f"CASE WHEN CAST(limit_regime_status AS VARCHAR) = 'NO_LIMIT_REGIME' THEN 0 ELSE 1 END, "
                    f"CAST(limit_regime_status AS VARCHAR)) = 1) lds ON cs.ts_code = lds.ts_code"
                )
                lds_params: list[Any] = [eff_date]
                non_nolimit_cond = "(lds.lrs IS NULL OR lds.lrs <> 'NO_LIMIT_REGIME')"
                regime_source = "limit_daily_status"
            elif leased.has_table("dims/stock_basic"):
                sb_chk_src = leased.read_parquet_sql("dims/stock_basic")
                lds_join_sql = (
                    f"LEFT JOIN (SELECT ts_code, list_date FROM {sb_chk_src} "
                    f"QUALIFY ROW_NUMBER() OVER (PARTITION BY ts_code ORDER BY list_date DESC NULLS LAST) = 1) sb_chk "
                    f"ON cs.ts_code = sb_chk.ts_code"
                )
                lds_params = []
                # 兜底老快照无 limit_daily_status 时用 20 自然日覆盖长假+上市前 5 交易日无涨跌幅窗口
                non_nolimit_cond = "(sb_chk.list_date IS NULL OR CAST(cs.trade_date AS DATE) > sb_chk.list_date + INTERVAL 20 DAY)"
                regime_source = "stock_basic_calendar_approx"
            else:
                lds_join_sql = ""
                lds_params = []
                non_nolimit_cond = "TRUE"
                regime_source = "none"

            chk = leased.cursor.execute(
                f"""
                SELECT
                    COUNT(*) AS total_rows,
                    SUM(CASE WHEN cs.raw_amount IS NOT NULL AND cs.raw_amount < 0 THEN 1 ELSE 0 END) AS neg_amt,
                    SUM(CASE WHEN cs.pct_chg IS NOT NULL AND ABS(cs.pct_chg) > 20.0 THEN 1 ELSE 0 END) AS extreme_over_2000,
                    SUM(CASE WHEN cs.pct_chg IS NOT NULL AND {non_nolimit_cond} AND ABS(cs.pct_chg) > 0.35 THEN 1 ELSE 0 END) AS non_nolimit_over_35,
                    MEDIAN(ABS(cs.pct_chg)) FILTER (WHERE cs.pct_chg IS NOT NULL) AS med_abs_pct,
                    {clv_expr} AS clv_oob,
                    {pos60_expr} AS pos60_oob,
                    {comp_expr} AS score_oob
                FROM {cs_src} cs
                {lds_join_sql}
                WHERE cs.trade_date = ?
                """,
                [*lds_params, eff_date],
            ).fetchone()
            tot_r = int(chk[0] or 0) if chk else 0
            ext_over_2000 = int(chk[2] or 0) if chk else 0
            non_nl_over_35 = int(chk[3] or 0) if chk else 0
            med_abs_pct = _clean_num(chk[4]) if chk else None
            med_scale_fail = med_abs_pct is not None and med_abs_pct > 0.30
            pct_violations = max(
                non_nl_over_35 + ext_over_2000,
                1 if med_scale_fail else 0,
            )
            unit_checks.extend(
                [
                    {
                        "check_id": "raw_amount_non_negative_yuan",
                        "status": "PASS" if (chk and int(chk[1] or 0) == 0) else "FAIL",
                        "checked_rows": tot_r,
                        "violation_count": int(chk[1] or 0) if chk else 0,
                        "unit": "yuan",
                    },
                    {
                        "check_id": "pct_chg_ratio_scale",
                        "status": "PASS" if pct_violations == 0 else "FAIL",
                        "checked_rows": tot_r,
                        "violation_count": pct_violations,
                        "median_abs_pct_chg": med_abs_pct,
                        "non_nolimit_over_35pct_count": non_nl_over_35,
                        "extreme_over_2000pct_count": ext_over_2000,
                        "median_scale_violation": med_scale_fail,
                        "regime_source": regime_source,
                        "unit": "ratio",
                    },
                    {
                        "check_id": "clv_unit_interval_0_1",
                        "status": "PASS" if (chk and int(chk[5] or 0) == 0) else "FAIL",
                        "checked_rows": tot_r,
                        "violation_count": int(chk[5] or 0) if chk else 0,
                        "unit": "ratio_0_1",
                    },
                    {
                        "check_id": "pos60_unit_interval_0_1",
                        "status": "PASS" if (chk and int(chk[6] or 0) == 0) else "FAIL",
                        "checked_rows": tot_r,
                        "violation_count": int(chk[6] or 0) if chk else 0,
                        "unit": "ratio_0_1",
                    },
                    {
                        "check_id": "composite_score_bounds_0_100",
                        "status": "PASS" if (chk and int(chk[7] or 0) == 0) else "FAIL",
                        "checked_rows": tot_r,
                        "violation_count": int(chk[7] or 0) if chk else 0,
                        "unit": "score_0_100",
                    },
                ]
            )

            # 4) 可选单股血缘透视
            if ts_code is not None:
                sym_extra = [
                    c if c in cs_cols else f"NULL AS {c}"
                    for c in (
                        "score_tier",
                        "score_coverage_mask",
                        "unknown_risk_count",
                        "safety_eval_status",
                        "score_price_base",
                        "composite_score",
                        "fundamental_applicable_group",
                        "sw_l1_code",
                        "sw_l2_code",
                    )
                ]
                s_row = leased.cursor.execute(
                    f"""
                    SELECT bar_state, is_research_universe, is_st, exclusion_reason,
                           {", ".join(sym_extra)}
                    FROM {cs_src}
                    WHERE trade_date = ? AND ts_code = ?
                    LIMIT 1
                    """,
                    [eff_date, ts_code],
                ).fetchone()
                symbol_lineage = (
                    {
                        "ts_code": ts_code,
                        "present_in_cross_section": True,
                        "bar_state": str(s_row[0]) if s_row[0] is not None else None,
                        "is_research_universe": bool(s_row[1])
                        if s_row[1] is not None
                        else None,
                        "is_st": bool(s_row[2]) if s_row[2] is not None else None,
                        "exclusion_reason": str(s_row[3])
                        if s_row[3] is not None
                        else None,
                        "score_tier": str(s_row[4]) if s_row[4] is not None else None,
                        "score_coverage_mask": int(s_row[5])
                        if s_row[5] is not None
                        else None,
                        "unknown_risk_count": int(s_row[6])
                        if s_row[6] is not None
                        else None,
                        "safety_eval_status": str(s_row[7])
                        if s_row[7] is not None
                        else None,
                        "score_price_base": _clean_num(s_row[8]),
                        "composite_score": _clean_num(s_row[9]),
                        "fundamental_applicable_group": str(s_row[10])
                        if s_row[10] is not None
                        else None,
                        "sw_l1_code": str(s_row[11]) if s_row[11] is not None else None,
                        "sw_l2_code": str(s_row[12]) if s_row[12] is not None else None,
                    }
                    if s_row is not None
                    else {
                        "ts_code": ts_code,
                        "present_in_cross_section": False,
                    }
                )

        payload: dict[str, Any] = {
            "state": "READY",
            "domain_coverage": domain_coverage,
            "unit_checks": unit_checks,
            "universe_exclusion_breakdown": universe_exclusion_breakdown,
            "score_tier_counts": score_tier_counts,
            "watch_repair_pending_ranges": watch_repair_pending_ranges,
        }
        if ts_code is not None:
            payload["symbol_lineage"] = symbol_lineage

        return build_v2_envelope(
            payload,
            snapshot_seq=leased.snapshot_seq,
            trade_date=eff_date,
            schema_contract_version=getattr(leased, "schema_contract_version", None),
        )
