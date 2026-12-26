"""异步量化研究任务队列与多方案 A/B 对比查询/装配层。"""

from __future__ import annotations

from dataclasses import asdict
from datetime import date
from typing import Any

import polars as pl

from stock_a.pro_v2.api.common import (
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
)
from stock_a.pro_v2.api.queries.factor_backtest_queries import (
    Phase4RequestError,
    _BorrowedReader,
    _engine,
    _map,
    _neutralize,
    _nonempty,
    _origin,
    _portfolio,
    _require_registered_factor,
    _required_id,
    _wave,
    attach_portfolio_performance,
    signal_fields,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope, sanitize_json_value
from stock_a.pro_v2.backtest.async_runner import ResearchJobContext
from stock_a.pro_v2.backtest.performance import compare_equity_curves
from stock_a.pro_v2.backtest.portfolio_sim import evaluate_portfolio_snapshot
from stock_a.pro_v2.compute.backtest_engine import run_signal_stats_from_snapshot
from stock_a.pro_v2.compute.thresholds import (
    ASYNC_RESEARCH_MAX_COMPARE_JOBS,
    PORTFOLIO_DOUBLE_COST_MULTIPLIER,
)
from stock_a.pro_v2.factors.protocol import PANEL_KEYS
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_EOD_1720,
    DECISION_AT_EVENING_2110,
    RESEARCH_JOB_STATUS_SUCCEEDED,
    RESEARCH_JOB_TYPE_PORTFOLIO_SIM,
    RESEARCH_JOB_TYPE_SIGNAL_STATS,
    SIGNAL_EVENT_TYPE_SECTOR_INDEX,
    SIGNAL_EVENT_TYPE_STOCK,
)


def _resolve_snapshot_date(snapshot: Any, raw: Any, name: str) -> date:
    day = _parse_date_param(raw, name) or snapshot.latest_trade_date
    if (
        day is None
        or snapshot.latest_trade_date is None
        or day > snapshot.latest_trade_date
    ):
        raise ValueError(f"{name} 须在锁定快照覆盖范围内")
    return day


def _prepare_backtest_source(
    ctx: Any,
    job_ctx: ResearchJobContext,
    body: dict[str, Any],
    *,
    mode: str,
    start: date,
    end: date,
    wave: str,
) -> tuple[str, dict[str, Any], Any]:
    kind = _nonempty(body, "source_kind")
    allowed = {
        "SIGNAL_STATS": {"FILTER", "TEMPLATE", "FACTOR", "SECTOR_RRG"},
        "PORTFOLIO_SIM": {"FILTER", "TEMPLATE", "FACTOR"},
    }
    if mode not in allowed or kind not in allowed[mode]:
        raise Phase4RequestError(
            "UNSUPPORTED_MODE_SOURCE_COMBINATION", "该回测模式不支持所选信号来源"
        )
    source = {
        "FILTER": ("filter_spec",),
        "TEMPLATE": ("template_id", "template_params"),
        "FACTOR": ("factor_id", "params", "neutralize", "top_k"),
        "SECTOR_RRG": ("sector_level", "from_quadrants", "to_quadrants"),
    }
    for other, keys in source.items():
        if other != kind and any(body.get(key) is not None for key in keys):
            raise Phase4RequestError(
                "MIXED_BACKTEST_SOURCES", "一次回测只能选择一种信号来源"
            )
    request = {k: body[k] for k in source[kind] if body.get(k) is not None}
    if kind in {"FILTER", "TEMPLATE", "FACTOR"} and source[kind][0] not in request:
        raise Phase4RequestError(
            "MISSING_BACKTEST_SOURCE", "缺少所选信号来源的必要配置"
        )

    panel = None
    if kind == "FACTOR":
        factor_id = _nonempty(body, "factor_id")
        engine = _engine(ctx)
        _require_registered_factor(engine, factor_id)
        job_ctx.report_progress(25, f"正在计算因子面板：{factor_id}")
        panel = engine.evaluate_snapshot(
            job_ctx.snapshot,
            factor_id,
            as_of_date=end,
            sample_origin=_origin(ctx),
            decision_at=wave,
            params=_map(body.get("params"), "params"),
            neutralize=_neutralize(body),
            top_k=None,
            strict_pit=_parse_bool_param(body.get("strict_pit"), False),
            cache=True,
        )
        job_ctx.check_alive()
        required = engine.projected_columns(
            factor_id, wave, neutralize=_neutralize(body)
        )
        declared = sorted(
            {field for cols in required.values() for field in cols} - set(PANEL_KEYS)
        )
        events = panel.events.filter(
            (pl.col("trade_date") >= start) & (pl.col("trade_date") <= end)
        )
        if body.get("top_k") is not None:
            events = events.filter(pl.col("factor_rank") <= _required_id(body, "top_k"))
        request = {"events": events, "declared_fields": declared}
    return kind, request, panel


def make_portfolio_sim_handler(ctx: Any):
    """构造无 10s 超时截断的长周期 PORTFOLIO_SIM 异步处理器（含机构级绩效与可选双倍摩擦对照）。"""

    def _handler(job_ctx: ResearchJobContext) -> tuple[dict[str, Any], dict[str, Any]]:
        body = dict(job_ctx.request)
        snap = job_ctx.snapshot
        end = _resolve_snapshot_date(snap, body.get("end_date"), "end_date")
        start = _parse_date_param(body.get("start_date"), "start_date", required=True)
        assert start is not None
        as_of = _resolve_snapshot_date(
            snap, body.get("as_of_date") or end, "as_of_date"
        )
        if not start <= end <= as_of:
            raise ValueError("回测日期须满足起始日 ≤ 信号截止日 ≤ 结算截止日")
        job_ctx.bind_dates(start, end, as_of)

        kind_raw = _nonempty(body, "source_kind")
        default_wave = (
            DECISION_AT_EVENING_2110
            if kind_raw in {"TEMPLATE", "SECTOR_RRG"}
            else DECISION_AT_EOD_1720
        )
        wave = _wave(body, default_wave)
        kind, request, panel = _prepare_backtest_source(
            ctx, job_ctx, body, mode="PORTFOLIO_SIM", start=start, end=end, wave=wave
        )
        strict = _parse_bool_param(body.get("strict_pit"), False)
        options = _portfolio(
            {
                **_map(body.get("portfolio"), "portfolio"),
                "strict_pit": strict,
                **(
                    {"entry_timing": body["entry_timing"]}
                    if body.get("entry_timing")
                    else {}
                ),
            },
            wave,
        )
        benchmark_code = body.get("benchmark_index_code")
        job_ctx.report_progress(45, "正在执行 15 项裁判组合撮合与四日权责记账")
        result = evaluate_portfolio_snapshot(
            snap,
            regime=ctx.config.regime_calendar,
            options=options,
            start_date=start,
            end_date=as_of,
            decision_end_date=end,
            sample_origin=_origin(ctx),
            benchmark_index_code=benchmark_code,
            timeout_sec=None,
            real_lake_root=_engine(ctx).lake_root,
            **request,
        )
        job_ctx.check_alive()
        job_ctx.report_progress(72, "正在计算机构级绩效指标与行业归因")
        performance = attach_portfolio_performance(
            snap,
            result,
            initial_cash=options.initial_cash,
            start_date=start,
            end_date=as_of,
            benchmark_index_code=benchmark_code,
            guard=None,
        )
        job_ctx.check_alive()

        double_cost_block: dict[str, Any] | None = None
        if _parse_bool_param(body.get("run_double_cost"), False):
            job_ctx.report_progress(85, "正在运行 2x 双倍摩擦成本压测对照")
            double_opts = _portfolio(
                {
                    **_map(body.get("portfolio"), "portfolio"),
                    "strict_pit": strict,
                    "cost_multiplier": PORTFOLIO_DOUBLE_COST_MULTIPLIER,
                    **(
                        {"entry_timing": body["entry_timing"]}
                        if body.get("entry_timing")
                        else {}
                    ),
                },
                wave,
            )
            double_res = evaluate_portfolio_snapshot(
                snap,
                regime=ctx.config.regime_calendar,
                options=double_opts,
                start_date=start,
                end_date=as_of,
                decision_end_date=end,
                sample_origin=_origin(ctx),
                benchmark_index_code=benchmark_code,
                timeout_sec=None,
                real_lake_root=_engine(ctx).lake_root,
                **request,
            )
            double_perf = attach_portfolio_performance(
                snap,
                double_res,
                initial_cash=double_opts.initial_cash,
                start_date=start,
                end_date=as_of,
                benchmark_index_code=benchmark_code,
                guard=None,
            )
            double_cost_block = sanitize_json_value(
                {
                    "cost_multiplier": PORTFOLIO_DOUBLE_COST_MULTIPLIER,
                    "cost_summary": double_res.cost_summary,
                    "statistics": double_res.statistics,
                    "performance_summary": double_perf["summary"],
                }
            )

        sig_state = result.signal_state
        if panel is not None and panel.signal_state != "READY":
            sig_state = panel.signal_state

        payload = sanitize_json_value(
            {
                **asdict(result),
                "cost_summary": result.cost_summary,
                "performance": performance,
                "double_cost_stress": double_cost_block,
                "mode": "PORTFOLIO_SIM",
                "source_kind": kind,
                **signal_fields(_engine(ctx), sig_state, panel),
            }
        )
        summary = sanitize_json_value(
            {
                **performance["summary"],
                "signal_state": payload["signal_state"],
                "corporate_action_mode": result.corporate_action_mode,
                "promotion_eligible": result.promotion_eligible,
                "date_equal_return": result.statistics.get("date_equal_return"),
                "statistics_status": result.statistics.get("status"),
                "total_cost_yuan": float(result.cost_summary["total"]),
                "double_cost_total_return": (
                    double_cost_block["performance_summary"].get("total_return")
                    if double_cost_block
                    else None
                ),
            }
        )
        return summary, payload

    return _handler


def make_signal_stats_handler(ctx: Any):
    """构造无 10s 超时截断的长周期 SIGNAL_STATS 异步处理器。"""

    def _handler(job_ctx: ResearchJobContext) -> tuple[dict[str, Any], dict[str, Any]]:
        body = dict(job_ctx.request)
        snap = job_ctx.snapshot
        end = _resolve_snapshot_date(snap, body.get("end_date"), "end_date")
        start = _parse_date_param(body.get("start_date"), "start_date", required=True)
        assert start is not None
        as_of = _resolve_snapshot_date(
            snap, body.get("as_of_date") or end, "as_of_date"
        )
        if not start <= end <= as_of:
            raise ValueError("回测日期须满足起始日 ≤ 信号截止日 ≤ 结算截止日")
        job_ctx.bind_dates(start, end, as_of)

        kind_raw = _nonempty(body, "source_kind")
        default_wave = (
            DECISION_AT_EVENING_2110
            if kind_raw in {"TEMPLATE", "SECTOR_RRG"}
            else DECISION_AT_EOD_1720
        )
        wave = _wave(body, default_wave)
        kind, request, panel = _prepare_backtest_source(
            ctx, job_ctx, body, mode="SIGNAL_STATS", start=start, end=end, wave=wave
        )
        strict = _parse_bool_param(body.get("strict_pit"), False)
        if "events" in request:
            ev_df = request.pop("events")
            if (
                not strict
                and "available_at" in ev_df.columns
                and ev_df["available_at"].null_count() > 0
            ):
                ev_df = ev_df.select(["trade_date", "ts_code"])
            request["events_df"] = ev_df
        event_type = (
            SIGNAL_EVENT_TYPE_SECTOR_INDEX
            if kind == "SECTOR_RRG"
            else SIGNAL_EVENT_TYPE_STOCK
        )
        job_ctx.report_progress(55, "正在执行全区间多持有期条件事件统计")
        stats_payload = run_signal_stats_from_snapshot(
            reader=_BorrowedReader(snap),
            event_type=event_type,
            decision_at=wave,
            start_date=start,
            end_date=end,
            as_of_date=as_of,
            strict_pit=strict,
            benchmark_index_code=body.get("benchmark_index_code"),
            timeout_sec=None,
            **{
                key: body[key]
                for key in ("entry_timing", "horizons", "include_event_details")
                if key in body
            },
            **request,
        )
        job_ctx.check_alive()
        sig_state = stats_payload["state"]
        if panel is not None and panel.signal_state != "READY":
            sig_state = panel.signal_state
        payload = sanitize_json_value(
            {
                **stats_payload,
                "mode": "SIGNAL_STATS",
                "source_kind": kind,
                **signal_fields(_engine(ctx), sig_state, panel),
            }
        )
        denom = stats_payload.get("denominators") or {}
        summary = sanitize_json_value(
            {
                "signal_state": payload["signal_state"],
                "itt_total_events": denom.get("itt_total_events", 0),
                "tradable_events": denom.get("tradable_events", 0),
                "blocked_open_limit_up_events": denom.get(
                    "blocked_open_limit_up_events", 0
                ),
            }
        )
        return summary, payload

    return _handler


def register_default_research_handlers(ctx: Any) -> None:
    """将当前阶段已就绪的异步任务处理器注册到上下文 runner。"""
    runner = ctx.research_runner
    runner.register_handler(
        RESEARCH_JOB_TYPE_PORTFOLIO_SIM, make_portfolio_sim_handler(ctx)
    )
    runner.register_handler(
        RESEARCH_JOB_TYPE_SIGNAL_STATS, make_signal_stats_handler(ctx)
    )


def post_research_job(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    job_type = _nonempty(body, "job_type")
    if job_type not in ctx.research_runner.registered_job_types:
        raise Phase4RequestError(
            "RESEARCH_JOB_TYPE_NOT_ENABLED",
            f"任务类型 {job_type} 暂未启用（已支持：{', '.join(ctx.research_runner.registered_job_types)}）",
            status=422,
        )
    req = _map(body.get("request"), "request")
    if not req:
        raise ValueError("缺少任务请求配置 request")
    if job_type in (RESEARCH_JOB_TYPE_PORTFOLIO_SIM, RESEARCH_JOB_TYPE_SIGNAL_STATS):
        kind_check = _nonempty(req, "source_kind")
        allowed = {
            RESEARCH_JOB_TYPE_SIGNAL_STATS: {
                "FILTER",
                "TEMPLATE",
                "FACTOR",
                "SECTOR_RRG",
            },
            RESEARCH_JOB_TYPE_PORTFOLIO_SIM: {"FILTER", "TEMPLATE", "FACTOR"},
        }
        if kind_check not in allowed[job_type]:
            raise Phase4RequestError(
                "UNSUPPORTED_MODE_SOURCE_COMBINATION", "该回测模式不支持所选信号来源"
            )
    raw_title = body.get("title")
    title = (
        str(raw_title).strip()
        if isinstance(raw_title, str) and raw_title.strip()
        else f"{job_type} 研究任务"
    )
    start = _parse_date_param(req.get("start_date"), "start_date")
    end = _parse_date_param(req.get("end_date"), "end_date")
    as_of = _parse_date_param(req.get("as_of_date"), "as_of_date")
    raw_wave = body.get("decision_at") or req.get("decision_at")
    decision_at = _wave({"decision_at": raw_wave}) if raw_wave else None
    strategy_id = (
        _required_id(body, "strategy_id")
        if body.get("strategy_id") is not None
        else None
    )
    factor_id = body.get("factor_id") or req.get("factor_id")
    if factor_id is not None:
        factor_id = str(factor_id).strip() or None
    record = ctx.research_runner.submit(
        job_type=job_type,
        title=title,
        request_payload=req,
        strategy_id=strategy_id,
        factor_id=factor_id,
        decision_at=decision_at,
        start_date=start,
        end_date=end,
        as_of_date=as_of,
        note=str(body.get("note") or ""),
    )
    return build_v2_envelope({"job": record}, state="READY")


def get_research_jobs(ctx: Any, query: dict[str, Any]) -> dict[str, Any]:
    page = _parse_int_param(query.get("page"), 1, min_value=1, max_value=1000)
    page_size = _parse_int_param(query.get("page_size"), 20, min_value=1, max_value=100)
    strategy_id_raw = query.get("strategy_id")
    strategy_id = (
        _parse_int_param(strategy_id_raw, 0, min_value=1, max_value=10**12)
        if strategy_id_raw not in (None, "")
        else None
    )
    listing = ctx.research_job_store.list_jobs(
        job_type=query.get("job_type") or None,
        status=query.get("status") or None,
        factor_id=query.get("factor_id") or None,
        strategy_id=strategy_id,
        starred_only=_parse_bool_param(query.get("starred_only"), False),
        page=page,
        page_size=page_size,
    )
    return build_v2_envelope(
        {
            **listing,
            "registered_job_types": list(ctx.research_runner.registered_job_types),
        },
        state="READY",
    )


def get_research_job_detail(
    ctx: Any, job_id: str, query: dict[str, Any]
) -> dict[str, Any]:
    include_result = _parse_bool_param(query.get("include_result"), True)
    job = ctx.research_job_store.get_job(job_id, include_result=include_result)
    return build_v2_envelope({"job": job}, state="READY")


def post_research_job_cancel(ctx: Any, job_id: str) -> dict[str, Any]:
    job = ctx.research_runner.cancel(job_id)
    return build_v2_envelope({"job": job}, state="READY")


def patch_research_job(ctx: Any, job_id: str, body: dict[str, Any]) -> dict[str, Any]:
    job = ctx.research_job_store.update_job_meta(
        job_id,
        title=body.get("title") if "title" in body else None,
        is_starred=body.get("is_starred") if "is_starred" in body else None,
        note=body.get("note") if "note" in body else None,
    )
    return build_v2_envelope({"job": job}, state="READY")


def delete_research_job(ctx: Any, job_id: str) -> dict[str, Any]:
    ctx.research_job_store.delete_job(job_id)
    return build_v2_envelope({"deleted": True, "job_id": job_id}, state="READY")


def post_research_jobs_compare(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    raw_ids = body.get("job_ids")
    if not isinstance(raw_ids, list) or not (
        2 <= len(raw_ids) <= ASYNC_RESEARCH_MAX_COMPARE_JOBS
    ):
        raise ValueError(
            f"job_ids 须为包含 2 至 {ASYNC_RESEARCH_MAX_COMPARE_JOBS} 个任务 UUID 的列表"
        )
    if len(set(str(x).strip() for x in raw_ids)) != len(raw_ids):
        raise ValueError("job_ids 不能包含重复任务")

    items: list[dict[str, Any]] = []
    for raw_id in raw_ids:
        job = ctx.research_job_store.get_job(str(raw_id), include_result=True)
        if job["status"] != RESEARCH_JOB_STATUS_SUCCEEDED:
            raise Phase4RequestError(
                "COMPARE_JOB_NOT_SUCCEEDED",
                f"任务 {job['job_id']} 状态为 {job['status']}，仅已完成任务可参与对比",
                status=422,
            )
        result = job.get("result_json") or {}
        perf = result.get("performance") or {}
        curve = perf.get("equity_curve") or []
        if not curve:
            raise Phase4RequestError(
                "COMPARE_JOB_MISSING_EQUITY_CURVE",
                f"任务 {job['job_id']} 不包含日频组合净值曲线，无法参与策略 A/B 对比",
                status=422,
            )
        items.append(
            {
                "job_id": job["job_id"],
                "title": job["title"],
                "job_type": job["job_type"],
                "decision_at": job.get("decision_at"),
                "summary": perf.get("summary") or job.get("summary_json") or {},
                "equity_curve": curve,
            }
        )

    comparison = compare_equity_curves(items)
    return build_v2_envelope({"comparison": comparison}, state="READY")


__all__ = [
    "delete_research_job",
    "get_research_job_detail",
    "get_research_jobs",
    "patch_research_job",
    "post_research_job",
    "post_research_job_cancel",
    "post_research_jobs_compare",
    "register_default_research_handlers",
]
