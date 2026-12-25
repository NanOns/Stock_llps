"""目录、波段状态、初始化、任务审计与诊断查询模块。"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

from stock_a.pro_v2.api.common import (
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.client.rate_limiter import today_shanghai
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError
from stock_a.pro_v2.config import PRO_V2_TARGET_DB
from stock_a.pro_v2.scheduler.pg_state import (
    connect_v2,
    get_active_snapshot,
    list_job_runs,
    list_missing_wave_sources,
    list_wave_source_statuses_for_date,
    list_wave_watermarks_for_date,
)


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
            cal_src = leased.read_parquet_sql("dims/trade_cal")
            cal_open_dates: list[date] = []
            try:
                if rows:
                    first_d = rows[0][0]
                    last_d = rows[-1][0]
                    cal_rows = leased.cursor.execute(
                        f"""
                        SELECT trade_date
                        FROM {cal_src}
                        WHERE is_open = 1 AND trade_date >= ? AND trade_date <= ?
                        ORDER BY trade_date ASC
                        """,
                        [first_d, last_d],
                    ).fetchall()
                    cal_open_dates = [r[0] for r in cal_rows if isinstance(r[0], date)]
            except Exception:
                cal_open_dates = []

            # P1-01：联合 PG wave_source_status 精确区分价格就绪（daily+adj）与核心研究全就绪（+daily_basic）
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
                    "latest_trade_date": latest_td,
                    "dates": dates,
                    "core_ready_dates": core_ready_dates,
                    "gap_dates": gap_dates,
                    "versions": versions,
                    "snapshot_dir": leased.snapshot_dir,
                },
                snapshot_seq=leased.snapshot_seq,
                trade_date=latest_td,
            )
    except LakeUninitializedError:
        return build_v2_envelope(
            {
                "initialized": False,
                "state": "LAKE_UNINITIALIZED",
                "engine": "PRO_V2",
                "database": PRO_V2_TARGET_DB,
                "latest_trade_date": None,
                "dates": [],
                "core_ready_dates": [],
                "versions": [],
                "message": "数据湖尚未初始化，请前往「数据初始化」完成首次冷启动。",
            },
            snapshot_seq=0,
            trade_date=None,
        )


def get_status(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    req_date = _parse_date_param(query.get("trade_date"), "trade_date")
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        if active is None:
            return build_v2_envelope(
                {
                    "initialized": False,
                    "state": "LAKE_UNINITIALIZED",
                    "day_status": "LAKE_UNINITIALIZED",
                    "waves": [],
                    "sources": [],
                    "running_async": ctx.orchestrator.is_running_async(),
                },
                snapshot_seq=0,
                trade_date=None,
            )
        eff_date = req_date or active.latest_trade_date
        if eff_date is None:
            return build_v2_envelope(
                {
                    "initialized": True,
                    "state": "EMPTY_SNAPSHOT",
                    "day_status": "EMPTY_SNAPSHOT",
                    "waves": [],
                    "sources": [],
                    "running_async": ctx.orchestrator.is_running_async(),
                },
                snapshot_seq=active.snapshot_seq,
                trade_date=None,
            )
        # 严格按所请求的历史日/目标日查询，绝不拿今日状态冒充历史日
        waves = list_wave_watermarks_for_date(conn, trade_date=eff_date)
        sources = list_wave_source_statuses_for_date(conn, trade_date=eff_date)
        wave_map = {w["wave_code"]: w["status"] for w in waves}
        w1_st = wave_map.get("W1")
        w2_st = wave_map.get("W2")
        w3_st = wave_map.get("W3")
        if w1_st is None:
            day_status = "NOT_COMPUTED"
        elif w1_st == "READY" and w2_st == "READY" and w3_st == "READY":
            day_status = "ALL_READY"
        elif w1_st == "READY" and w2_st == "READY":
            day_status = "SENTIMENT_READY"
        elif w1_st == "READY":
            day_status = "CORE_READY"
        else:
            day_status = w1_st
        return build_v2_envelope(
            {
                "initialized": True,
                "state": "READY",
                "day_status": day_status,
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
            },
            snapshot_seq=active.snapshot_seq,
            trade_date=eff_date,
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
    # P2-05：防传入大列表 ts_codes（> PILOT_MAX_SYMBOLS）绕过 ts_codes is None 逃逸 G3 门禁！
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
    # 安全防线：严禁外部 HTTP 请求自报受保护阶段任务类型（防小列表伪造 STAGE2_SHORT_WINDOW 绕过 G3 质量门禁）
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

    # 当 Stage 3 已合法通过双门禁授权时默认允许覆盖 Stage 2 活跃湖，避免 ACTIVE_LAKE_PROTECTED 死锁（P0-26）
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
        from stock_a.pro_v2.lake.schemas import CURRENT_SCHEMA_CONTRACT_VERSION

        res = ctx.orchestrator.run_minimal_init(**kwargs)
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
            schema_contract_version=CURRENT_SCHEMA_CONTRACT_VERSION,
        )
    return ctx.orchestrator.start_async(mode="INITIALIZE", kwargs=kwargs)


def get_jobs_runs(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    limit = _parse_int_param(query.get("limit"), 30, min_value=1, max_value=200)
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        runs = list_job_runs(conn, limit=limit)
    return build_v2_envelope(
        {
            "runs": runs,
            "running_async": ctx.orchestrator.is_running_async(),
        },
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=active.latest_trade_date if active else None,
    )


def post_jobs_trigger(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    end_d = (
        _parse_date_param(
            body.get("target_end_date") or body.get("end_date"), "target_end_date"
        )
        or today_shanghai()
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
    }
    if "include_stock_domains" in body:
        kwargs["include_stock_domains"] = _parse_bool_param(
            body.get("include_stock_domains"), include_extended_waves
        )
    if sync:
        res = ctx.orchestrator.run_daily_catchup(**kwargs)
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
        )
    return ctx.orchestrator.start_async(mode="DAILY_CATCHUP", kwargs=kwargs)


def get_jobs_plan(ctx: Any, query: dict[str, str]) -> dict[str, Any]:
    end_d = (
        _parse_date_param(
            query.get("target_end_date") or query.get("end_date"), "target_end_date"
        )
        or today_shanghai()
    )
    plan = ctx.orchestrator.plan_daily_catchup(target_end_date=end_d)
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
    return build_v2_envelope(
        plan,
        snapshot_seq=active.snapshot_seq if active else 0,
        trade_date=end_d,
    )


def post_jobs_cancel(ctx: Any) -> dict[str, Any]:
    return ctx.orchestrator.request_cancel()


def post_jobs_recover(ctx: Any) -> dict[str, Any]:
    recovered = ctx.orchestrator.recover_interrupted_jobs()
    return {
        "ok": True,
        "recovered_count": recovered,
        "message": f"已完成跨重启任务扫描，收敛 {recovered} 条残留 RUNNING 记录",
    }


def get_diagnostics(ctx: Any) -> dict[str, Any]:
    with connect_v2(config=ctx.config, dsn=ctx.dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        missing = list_missing_wave_sources(conn)
        runs = list_job_runs(conn, limit=5)
    return build_v2_envelope(
        {
            "database": PRO_V2_TARGET_DB,
            "lake_root": str(ctx.config.lake_root),
            "work_root": str(ctx.config.work_root),
            "initialized": active is not None,
            "active_snapshot_dir": active.active_snapshot_dir if active else None,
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
    )
