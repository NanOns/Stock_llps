"""工作项 35。原生因子查询、研究动作与有界回测编排。"""

from __future__ import annotations

import json
import math
from bisect import bisect_left
from contextlib import contextmanager
from dataclasses import asdict
from datetime import date
from typing import Any

import polars as pl

from stock_a.pro_v2.api.common import (
    _parse_bool_param,
    _parse_date_param,
    _parse_int_param,
)
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.backtest.experiment_store import (
    ExperimentStore,
    HoldoutSpec,
    ResearchConflict,
    ResearchIdentity,
)
from stock_a.pro_v2.backtest.performance import compute_portfolio_performance
from stock_a.pro_v2.backtest.portfolio_sim import (
    PortfolioOptions,
    PortfolioResult,
    _timed_snapshot_call,
    evaluate_portfolio_snapshot,
)
from stock_a.pro_v2.backtest.research_pipeline import (
    ResearchVariant,
    StudyOptions,
    push_shadow_watch,
    run_research,
)
from stock_a.pro_v2.compute.backtest_engine import (
    _DeadlineGuard,
    _extract_sse_open_sessions,
    _read_leased_table,
    run_signal_stats_from_snapshot,
)
from stock_a.pro_v2.compute.decision_contract import normalize_decision_at
from stock_a.pro_v2.factors.engine import FactorEngine
from stock_a.pro_v2.factors.neutralizer import NeutralizeSpec
from stock_a.pro_v2.factors.plugins.core5 import COMPOSITE
from stock_a.pro_v2.factors.protocol import PANEL_KEYS, FactorPanelResult
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_EOD_1720,
    DECISION_AT_EVENING_2110,
    SIGNAL_EVENT_TYPE_SECTOR_INDEX,
    SIGNAL_EVENT_TYPE_STOCK,
)


class Phase4RequestError(Exception):
    def __init__(self, code: str, message: str, *, status: int = 422) -> None:
        self.code = code
        self.status = status
        super().__init__(message)


class _BorrowedReader:
    def __init__(self, lease: Any) -> None:
        self.lease = lease

    @contextmanager
    def leased_cursor(self):
        yield self.lease


def _map(data: Any, label: str) -> dict[str, Any]:
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise Phase4RequestError("INVALID_PARAM_TYPE", f"{label} 必须为对象")
    return data


def _neutralize(body: dict[str, Any]) -> NeutralizeSpec | None:
    options = body.get("neutralize")
    return (
        _build(NeutralizeSpec, _map(options, "neutralize"))
        if options is not None
        else None
    )


def _build(factory: Any, values: dict[str, Any]) -> Any:
    try:
        return factory(**values)
    except TypeError as exc:
        raise ValueError(f"{factory.__name__} 参数缺失、含未知字段或类型非法") from exc


def _nonempty(body: dict[str, Any], key: str) -> str:
    val = body.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"缺少必填参数 {key}")
    return val.strip()


def _required_id(body: dict[str, Any], key: str) -> int:
    if type(body.get(key)) is not int or body[key] <= 0:
        raise ValueError(f"{key} 必须为正整数")
    return body[key]


def _http_budget(body: dict[str, Any]) -> _DeadlineGuard:
    raw = body.get("timeout_sec", 10.0)
    if (
        isinstance(raw, bool)
        or not isinstance(raw, int | float)
        or not math.isfinite(raw)
        or not 0 < raw <= 10
    ):
        raise Phase4RequestError(
            "INTERACTIVE_TIMEOUT_INVALID", "交互时限必须大于零且不超过 10 秒"
        )
    return _DeadlineGuard(raw)


def _engine(ctx: Any) -> FactorEngine:
    return ctx.factor_engine


def _origin(ctx: Any) -> str:
    # 来源由服务上下文绑定，HTTP 请求无权重新声明。
    return ctx.factor_sample_origin


def _wave(body: dict[str, Any], default: str = DECISION_AT_EOD_1720) -> str:
    return normalize_decision_at(body.get("decision_at") or default)


def _input_date(lease: Any, raw: Any, name: str = "trade_date") -> date:
    day = _parse_date_param(raw, name) or lease.latest_trade_date
    if day is None or lease.latest_trade_date is None or day > lease.latest_trade_date:
        raise ValueError(f"{name} 须在固定快照覆盖范围内")
    return day


def _expected_snapshot(body: dict[str, Any], lease: Any) -> None:
    expected = body.get("snapshot_seq")
    if (
        expected is not None
        and _required_id(body, "snapshot_seq") != lease.snapshot_seq
    ):
        raise ResearchConflict("SNAPSHOT_MISMATCH_CONFLICT")


def factor_panel(
    ctx: Any,
    lease: Any,
    body: dict[str, Any],
    factor_id: str,
    day: date,
    guard: _DeadlineGuard,
) -> FactorPanelResult:
    top_k = body.get("top_k")
    return _timed_snapshot_call(
        lease,
        guard,
        lambda: _engine(ctx).evaluate_snapshot(
            lease,
            factor_id,
            as_of_date=day,
            sample_origin=_origin(ctx),
            decision_at=_wave(body),
            params=_map(body.get("params"), "params"),
            neutralize=_neutralize(body),
            top_k=None if top_k is None else _required_id(body, "top_k"),
            strict_pit=_parse_bool_param(body.get("strict_pit"), False),
            cache=False,
        ),
    )


_STATE = {
    "READY": ("READY", None),
    "WARMUP_NOT_READY": ("PARTIAL_WARMUP", "FACTOR_WARMUP_SESSIONS_INSUFFICIENT"),
    "INSUFFICIENT_INPUT": ("UNKNOWN", "FACTOR_INPUT_INCOMPLETE"),
    "WAIT_SOURCE_READY": ("WAIT_SOURCE_READY", "FACTOR_SOURCE_NOT_READY"),
    "LEGALLY_EMPTY": ("LEGALLY_EMPTY", "NO_ELIGIBLE_SIGNAL"),
}


def _require_registered_factor(engine: FactorEngine, factor_id: str) -> None:
    if factor_id not in engine.registry.factor_ids:
        raise Phase4RequestError(
            "FACTOR_NOT_FOUND", f"未注册的因子标识：{factor_id}", status=404
        )


def signal_fields(
    engine: FactorEngine, signal_state: str, panel: FactorPanelResult | None = None
) -> dict[str, Any]:
    state, reason = _STATE.get(signal_state, ("UNKNOWN", str(signal_state)))
    normalized_signal = (
        "INSUFFICIENT_INPUT" if signal_state == "WAIT_SOURCE_READY" else signal_state
    )
    missing = []
    if panel is not None and normalized_signal == "WARMUP_NOT_READY":
        missing = [
            f"{node.spec.factor_id}:{panel.available_sessions}/{node.spec.warmup_sessions}"
            for node in engine.registry.order(panel.factor_id)
            if node.spec.warmup_sessions > panel.available_sessions
        ]
    return {
        "state": state,
        "signal_state": normalized_signal,
        "state_reason": reason,
        "warmup_detail": {
            "required_sessions": panel.required_sessions if panel else None,
            "available_sessions": panel.available_sessions if panel else None,
            "missing_reasons": missing,
        },
    }


def _envelope(
    ctx: Any,
    lease: Any,
    day: date,
    data: dict[str, Any],
    state: str,
    panel: FactorPanelResult | None = None,
) -> dict[str, Any]:
    return build_v2_envelope(
        {**data, **signal_fields(_engine(ctx), state, panel)},
        snapshot_seq=lease.snapshot_seq,
        trade_date=day,
        schema_contract_version=lease.schema_contract_version,
    )


def _ledger(
    ctx: Any, factor_id: str | None, page: int, page_size: int
) -> dict[str, Any]:
    return ctx.experiment_store.read_ledger(
        factor_id=factor_id, page=page, page_size=page_size
    )


def get_factors(ctx: Any, query: dict[str, Any]) -> dict[str, Any]:
    requested = query.get("factor_id")
    engine = _engine(ctx)
    registry = engine.registry
    selected = requested or COMPOSITE
    _require_registered_factor(engine, selected)
    page = _parse_int_param(query.get("page"), 1, min_value=1, max_value=1000)
    page_size = _parse_int_param(query.get("page_size"), 50, min_value=1, max_value=200)
    guard = _http_budget(query)
    with ctx.reader.leased_cursor() as lease:
        day = _input_date(lease, query.get("trade_date"))
        ledger = _ledger(ctx, requested, page, page_size)
        states = ledger.pop("states")
        eval_query = dict(query)
        active_state = states.get(selected) or {}
        if "params" not in eval_query and active_state.get(
            "active_params_canonical_json"
        ):
            eval_query["params"] = json.loads(
                active_state["active_params_canonical_json"]
            )
        panel = factor_panel(ctx, lease, eval_query, selected, day, guard)
        catalog = []
        for key in (requested,) if requested else registry.factor_ids:
            spec = registry.order(key)[-1].spec
            state = states.get(key, {})
            catalog.append(
                {
                    **asdict(spec),
                    "minimum_decision_at": registry.minimum_decision_at(key),
                    "current_stage": state.get("current_stage", spec.default_stage),
                    "active_version": state.get("active_version"),
                    "active_decision_at": state.get("decision_at"),
                    "shadow_experiment_id": state.get("shadow_experiment_id"),
                }
            )
        answer = _envelope(
            ctx,
            lease,
            day,
            {
                **ledger,
                "page": page,
                "page_size": page_size,
                "factors": catalog,
                "coverage_factor_id": selected,
                "coverage": dict(panel.coverage),
                "pit_wave_tag": panel.pit_wave_tag,
            },
            panel.signal_state,
            panel,
        )
    guard.check("factor_release")
    return answer


def _study_options(body: dict[str, Any]) -> StudyOptions:
    raw = _map(body.get("study"), "study")
    portfolio = _portfolio(_map(raw.get("portfolio"), "portfolio"), _wave(body))
    variants = raw.get("variants") or []
    if not isinstance(variants, list):
        raise Phase4RequestError("INVALID_PARAM_TYPE", "variants 必须为列表")
    return _build(
        StudyOptions,
        {
            **raw,
            "portfolio": portfolio,
            "start_date": _parse_date_param(
                raw.get("start_date"), "start_date", required=True
            ),
            "variants": tuple(
                _build(ResearchVariant, _map(item, "variant")) for item in variants
            ),
        },
    )


def _portfolio(raw: dict[str, Any], wave: str) -> PortfolioOptions:
    return _build(
        PortfolioOptions,
        {
            "initial_cash": 100_000.0,
            "horizon": 5,
            "corporate_action_mode": "SIMPLIFIED_EX_DATE_APPROX",
            "strict_pit": False,
            **raw,
            "decision_at": wave,
        },
    )


def _plan(body: dict[str, Any]) -> HoldoutSpec:
    raw = _map(body.get("plan"), "plan")
    dates = (
        "train_end_date",
        "validation_start_date",
        "validation_end_date",
        "oos_settlement_cutoff_date",
    )
    return _build(
        HoldoutSpec,
        {
            **raw,
            **{
                name: _parse_date_param(raw.get(name), name, required=True)
                for name in dates
            },
        },
    )


def post_factors(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    action, factor_id = _nonempty(body, "action"), _nonempty(body, "factor_id")
    engine = _engine(ctx)
    _require_registered_factor(engine, factor_id)
    if action == "evaluate":
        guard = _http_budget(body)
        with ctx.reader.leased_cursor() as lease:
            _expected_snapshot(body, lease)
            day = _input_date(lease, body.get("trade_date"))
            panel = factor_panel(ctx, lease, body, factor_id, day, guard)
            events = panel.events.filter(pl.col("trade_date") == day)
            if body.get("top_k") is not None:
                events = events.filter(pl.col("factor_rank") <= body["top_k"])
            response = _envelope(
                ctx,
                lease,
                day,
                {
                    "factor_id": factor_id,
                    "decision_at": panel.decision_at,
                    "coverage": dict(panel.coverage),
                    "pit_wave_tag": panel.pit_wave_tag,
                    "pit_rejections": dict(panel.pit_rejections),
                    "events": events.to_dicts(),
                    "style_diagnostics": panel.style_diagnostics.get(day),
                },
                panel.signal_state,
                panel,
            )
        guard.check("factor_release")
        return response

    identity = ResearchIdentity.from_registry(
        engine.registry,
        factor_id,
        _wave(body),
        params=_map(body.get("params"), "params"),
        neutralize=_neutralize(body),
    )
    store: ExperimentStore = ctx.experiment_store
    if action == "register_plan":
        return build_v2_envelope(
            {"plan_id": store.register_plan(identity, _plan(body))}
        )
    if action == "run_pipeline":
        run = run_research(
            ctx.reader,
            store,
            engine,
            factor_id=factor_id,
            plan_id=_required_id(body, "plan_id"),
            options=_study_options(body),
            regime=ctx.config.regime_calendar,
            sample_origin=_origin(ctx),
            params=_map(body.get("params"), "params"),
            neutralize=_neutralize(body),
            expected_snapshot_seq=_required_id(body, "snapshot_seq")
            if body.get("snapshot_seq") is not None
            else None,
        )
        return build_v2_envelope(
            asdict(run), state="NO_CHANGE" if run.status == "NO_CHANGE" else "READY"
        )
    if action == "push_shadow_watch":
        trade_date = _parse_date_param(
            body.get("trade_date"), "trade_date", required=True
        )
        result = push_shadow_watch(
            ctx.reader,
            store,
            engine,
            factor_id=factor_id,
            trade_date=trade_date,
            expected_shadow_experiment_id=_required_id(body, "experiment_id"),
            expected_snapshot_seq=_required_id(body, "snapshot_seq")
            if body.get("snapshot_seq") is not None
            else None,
        )
        return build_v2_envelope(
            asdict(result), snapshot_seq=result.snapshot_seq, trade_date=trade_date
        )
    if action == "promote":
        store.promote(
            identity,
            _required_id(body, "experiment_id"),
            confirm_promote=body.get("confirm_promote") is True,
            promoted_note=_nonempty(body, "promoted_note"),
        )
        return build_v2_envelope(
            {"factor_id": factor_id, "current_stage": "PRODUCTION"}
        )
    if action == "retire":
        changed = store.retire(factor_id, identity=identity)
        return build_v2_envelope(
            {"factor_id": factor_id, "current_stage": "RETIRED"},
            state="READY" if changed else "NO_CHANGE",
        )
    raise Phase4RequestError("UNSUPPORTED_FACTOR_ACTION", "未知因子动作")


def attach_portfolio_performance(
    lease: Any,
    result: PortfolioResult,
    *,
    initial_cash: float,
    start_date: date,
    end_date: date,
    benchmark_index_code: str | None = None,
    guard: _DeadlineGuard | None = None,
) -> dict[str, Any]:
    """基于已锁定快照的最小投影读取基准/日历/行业并计算机构级组合绩效与归因。"""

    def _read(
        table: str, cols: tuple[str, ...], where: str = "", params: tuple[Any, ...] = ()
    ) -> pl.DataFrame | None:
        if guard is not None:
            return _timed_snapshot_call(
                lease,
                guard,
                lambda: _read_leased_table(
                    lease,
                    table,
                    projected_columns=cols,
                    where_sql=where,
                    params=params,
                ),
            )
        return _read_leased_table(
            lease,
            table,
            projected_columns=cols,
            where_sql=where,
            params=params,
        )

    cal_df = _read(
        "dims/trade_cal",
        ("exchange", "is_open", "trade_date"),
        "exchange = ?",
        ("SSE",),
    )
    sessions = _extract_sse_open_sessions(cal_df) if cal_df is not None else ()

    bench_series: dict[date, float] | None = None
    prev_bench_close: float | None = None
    if benchmark_index_code and lease.has_table("dims/index_daily"):
        left_day = (
            sessions[max(0, bisect_left(sessions, start_date) - 1)]
            if sessions
            else start_date
        )
        idx_df = _read(
            "dims/index_daily",
            ("trade_date", "ts_code", "close"),
            "ts_code = ? AND trade_date BETWEEN ? AND ?",
            (benchmark_index_code, left_day, end_date),
        )
        if idx_df is not None and idx_df.height > 0:
            first_day = result.days[0].trade_date if result.days else start_date
            bench_series = {}
            for d, close in idx_df.select("trade_date", "close").iter_rows():
                if d is None or close is None:
                    continue
                fval = float(close)
                if d < first_day:
                    prev_bench_close = fval
                else:
                    bench_series[d] = fval

    ind_map: dict[tuple[date, str], str] = {}
    if result.positions and lease.has_table("daily_cross_section"):
        dec_dates = [p.decision_date for p in result.positions]
        min_d, max_d = min(dec_dates), max(dec_dates)
        sec_df = _read(
            "daily_cross_section",
            ("trade_date", "ts_code", "sw_l1_code"),
            "trade_date BETWEEN ? AND ?",
            (min_d, max_d),
        )
        if sec_df is not None and sec_df.height > 0:
            for d, sym, sw1 in sec_df.select(
                "trade_date", "ts_code", "sw_l1_code"
            ).iter_rows():
                if d is not None and sym and sw1:
                    ind_map[(d, str(sym))] = str(sw1)

    return compute_portfolio_performance(
        initial_cash=initial_cash,
        days=result.days,
        executions=result.executions,
        positions=result.positions,
        benchmark_series=bench_series,
        prev_benchmark_close=prev_bench_close,
        benchmark_code=benchmark_index_code,
        industry_by_symbol_date=ind_map,
        sessions=sessions,
    )


def post_backtest_run(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    mode, kind = _nonempty(body, "mode"), _nonempty(body, "source_kind")
    allowed = {
        "SIGNAL_STATS": {"FILTER", "TEMPLATE", "FACTOR", "SECTOR_RRG"},
        "PORTFOLIO_SIM": {"FILTER", "TEMPLATE", "FACTOR"},
    }
    if mode not in allowed or kind not in allowed[mode]:
        raise Phase4RequestError(
            "UNSUPPORTED_MODE_SOURCE_COMBINATION", "该回测模式不支持所选信号来源"
        )
    guard = _http_budget(body)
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

    with ctx.reader.leased_cursor() as lease:
        _expected_snapshot(body, lease)
        end = _input_date(lease, body.get("end_date"), "end_date")
        start = _parse_date_param(body.get("start_date"), "start_date", required=True)
        as_of = _input_date(lease, body.get("as_of_date") or end, "as_of_date")
        if not start <= end <= as_of:
            raise ValueError("回测日期须满足起始日 ≤ 信号截止日 ≤ 结算截止日")
        default_wave = (
            DECISION_AT_EVENING_2110
            if kind in {"TEMPLATE", "SECTOR_RRG"}
            else DECISION_AT_EOD_1720
        )
        wave = _wave(body, default_wave)
        panel = None
        if kind == "FACTOR":
            factor_id = _nonempty(body, "factor_id")
            _require_registered_factor(_engine(ctx), factor_id)
            request = {}
            panel = factor_panel(
                ctx,
                lease,
                {**body, "decision_at": wave, "top_k": None},
                factor_id,
                end,
                guard,
            )
            required = _engine(ctx).projected_columns(
                factor_id, wave, neutralize=_neutralize(body)
            )
            declared = sorted(
                {field for cols in required.values() for field in cols}
                - set(PANEL_KEYS)
            )
            events = panel.events.filter(
                (pl.col("trade_date") >= start) & (pl.col("trade_date") <= end)
            )
            if body.get("top_k") is not None:
                events = events.filter(
                    pl.col("factor_rank") <= _required_id(body, "top_k")
                )
            request = {"events": events, "declared_fields": declared}
        strict = _parse_bool_param(body.get("strict_pit"), False)
        if mode == "PORTFOLIO_SIM":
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
            result = evaluate_portfolio_snapshot(
                lease,
                regime=ctx.config.regime_calendar,
                options=options,
                start_date=start,
                end_date=as_of,
                decision_end_date=end,
                sample_origin=_origin(ctx),
                benchmark_index_code=body.get("benchmark_index_code"),
                timeout_sec=guard.remaining(),
                real_lake_root=_engine(ctx).lake_root,
                **request,
            )
            performance = attach_portfolio_performance(
                lease,
                result,
                initial_cash=options.initial_cash,
                start_date=start,
                end_date=as_of,
                benchmark_index_code=body.get("benchmark_index_code"),
                guard=guard,
            )
            payload = {
                **asdict(result),
                "cost_summary": result.cost_summary,
                "performance": performance,
            }
            signal_state = result.signal_state
        else:
            if "events" in request:
                ev_df = request.pop("events")
                if (
                    not strict
                    and "available_at" in ev_df.columns
                    and (ev_df["available_at"].null_count() > 0)
                ):
                    # 近似研究路径不填补虚假可见时间；去掉空证据列让 SIGNAL_STATS 诚实标 UNVERIFIED_RESEARCH_PATH
                    ev_df = ev_df.select(["trade_date", "ts_code"])
                request["events_df"] = ev_df
            event_type = (
                SIGNAL_EVENT_TYPE_SECTOR_INDEX
                if kind == "SECTOR_RRG"
                else SIGNAL_EVENT_TYPE_STOCK
            )

            def run_stats() -> dict[str, Any]:
                return run_signal_stats_from_snapshot(
                    reader=_BorrowedReader(lease),
                    event_type=event_type,
                    decision_at=wave,
                    start_date=start,
                    end_date=end,
                    as_of_date=as_of,
                    strict_pit=strict,
                    benchmark_index_code=body.get("benchmark_index_code"),
                    timeout_sec=guard.remaining(),
                    **{
                        key: body[key]
                        for key in ("entry_timing", "horizons", "include_event_details")
                        if key in body
                    },
                    **request,
                )

            payload = _timed_snapshot_call(lease, guard, run_stats)
            signal_state = payload["state"]
        if panel is not None and panel.signal_state != "READY":
            signal_state = panel.signal_state
        answer = _envelope(
            ctx,
            lease,
            as_of,
            {**payload, "mode": mode, "source_kind": kind},
            signal_state,
            panel,
        )
    guard.check("backtest_release")
    return answer
