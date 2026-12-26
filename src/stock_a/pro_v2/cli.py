"""Stock A Pro V2 正式批跑命令行入口（工作项 35）。

承担五年全历史因子计算、大样本批量回测与完整七步研究流水线，
显式绑定 `snapshot_seq` 与 `oos_settlement_cutoff_date`，与 10 秒交互 HTTP API 物理分离，
并与 API 共享唯一的数据库事务晋级闸门。
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from stock_a.pro_v2.api.common import _parse_date_param
from stock_a.pro_v2.api.queries.factor_backtest_queries import (
    Phase4RequestError,
    _require_registered_factor,
    signal_fields,
)
from stock_a.pro_v2.api.serializers import dumps_strict_json
from stock_a.pro_v2.backtest.experiment_store import (
    ExperimentStore,
    HoldoutSpec,
    ResearchConflict,
    ResearchIdentity,
)
from stock_a.pro_v2.backtest.portfolio_sim import (
    PortfolioOptions,
    PortfolioSimTimeoutError,
    evaluate_portfolio_snapshot,
)
from stock_a.pro_v2.backtest.research_pipeline import (
    ResearchVariant,
    StudyOptions,
    push_shadow_watch,
    run_research,
)
from stock_a.pro_v2.compute.backtest_engine import (
    SignalStatsTimeoutError,
    run_signal_stats_from_snapshot,
)
from stock_a.pro_v2.compute.decision_contract import (
    DecisionAtViolationError,
    normalize_decision_at,
)
from stock_a.pro_v2.config import (
    ProV2Config,
    load_dev_server_binding,
    load_pro_v2_config,
)
from stock_a.pro_v2.factors.engine import FactorEngine
from stock_a.pro_v2.factors.neutralizer import NeutralizeSpec
from stock_a.pro_v2.factors.protocol import PANEL_KEYS
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader
from stock_a.pro_v2.lake.schemas import (
    DECISION_AT_EOD_1720,
    DECISION_AT_EVENING_2110,
    FACTOR_SAMPLE_ORIGINS,
    SAMPLE_ORIGIN_REAL_LAKE,
    SIGNAL_EVENT_TYPE_SECTOR_INDEX,
    SIGNAL_EVENT_TYPE_STOCK,
)

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_PARAM_ERROR = 2
EXIT_CONFLICT = 3
EXIT_TIMEOUT = 4


class _BorrowedReader:
    def __init__(self, lease: Any) -> None:
        self.lease = lease

    @contextmanager
    def leased_cursor(self):
        yield self.lease


def _load_json_object(raw: str | None, label: str) -> dict[str, Any]:
    if raw is None or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise Phase4RequestError(
            "INVALID_JSON_PARAM", f"{label} 不是合法 JSON：{exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise Phase4RequestError("INVALID_PARAM_TYPE", f"{label} 必须为 JSON 对象")
    return parsed


def _parse_neutralize(raw: str | None) -> NeutralizeSpec | None:
    if raw is None or not raw.strip():
        return None
    data = _load_json_object(raw, "--neutralize-json")
    try:
        return NeutralizeSpec(**data)
    except TypeError as exc:
        raise Phase4RequestError(
            "INVALID_NEUTRALIZE_SPEC", f"中性化参数无效：{exc}"
        ) from exc


def _parse_sample_origin(raw: str) -> str:
    origin = raw.strip().upper()
    if origin not in FACTOR_SAMPLE_ORIGINS:
        raise Phase4RequestError(
            "INVALID_SAMPLE_ORIGIN",
            f"不支持的样本来源 {raw!r}，允许值：{sorted(FACTOR_SAMPLE_ORIGINS)}",
        )
    return origin


def _build_runtime(
    args: argparse.Namespace,
) -> tuple[ProV2Config, DuckDBReader, FactorEngine, ExperimentStore]:
    cfg = load_pro_v2_config(
        ensure_lake_dirs=(args.lake_root is None),
        validate_volume=(args.lake_root is None),
    )
    if args.lake_root:
        override_root = Path(args.lake_root).resolve()
        if (
            override_root != cfg.lake_root.resolve()
            and getattr(args, "sample_origin", None) == SAMPLE_ORIGIN_REAL_LAKE
        ):
            raise Phase4RequestError(
                "SYNTHETIC_LAKE_REQUIRES_EXPLICIT_ORIGIN",
                "使用非默认 --lake-root 目录时禁止默认标注 REAL_LAKE，请显式指定 --sample-origin SYNTHETIC_TEST",
            )
        cfg = replace(cfg, lake_root=override_root)
    dsn = args.dsn or None
    reader = DuckDBReader(config=cfg, dsn=dsn)
    engine = FactorEngine(lake_root=cfg.lake_root)
    store = ExperimentStore(config=cfg, dsn=dsn)
    return cfg, reader, engine, store


def _assert_snapshot_seq(lease: Any, expected_seq: int | None) -> None:
    if expected_seq is not None and lease.snapshot_seq != expected_seq:
        raise ResearchConflict(
            "SNAPSHOT_MISMATCH_CONFLICT",
            reasons=(
                f"期望快照序号 {expected_seq}，实际锁定快照序号 {lease.snapshot_seq}",
            ),
        )


def _verify_plan_cutoff(
    store: ExperimentStore,
    plan_id: int,
    expected_cutoff: date,
) -> None:
    with store.transaction() as cur:
        cur.execute(
            "SELECT oos_settlement_cutoff_date FROM stock.factor_holdout_plans WHERE plan_id = %s",
            (plan_id,),
        )
        row = cur.fetchone()
    if row is None:
        raise ResearchConflict(
            "RESEARCH_RECORD_NOT_FOUND", reasons=(f"未找到留出计划 {plan_id}",)
        )
    actual_cutoff = row["oos_settlement_cutoff_date"]
    if actual_cutoff != expected_cutoff:
        raise ResearchConflict(
            "OOS_CUTOFF_MISMATCH_CONFLICT",
            reasons=(
                f"计划 {plan_id} 登记结算截止为 {actual_cutoff}，与显式绑定参数 {expected_cutoff} 不一致",
            ),
        )


def _cmd_factors(args: argparse.Namespace) -> dict[str, Any]:
    _cfg, reader, engine, store = _build_runtime(args)
    if not args.factor_id:
        states = store.read_ledger()["states"]
        items = []
        for fid in engine.registry.factor_ids:
            spec = engine.registry.order(fid)[-1].spec
            st = states.get(fid, {})
            items.append(
                {
                    **asdict(spec),
                    "minimum_decision_at": engine.registry.minimum_decision_at(fid),
                    "current_stage": st.get("current_stage", spec.default_stage),
                    "active_version": st.get("active_version"),
                    "shadow_experiment_id": st.get("shadow_experiment_id"),
                }
            )
        return {"ok": True, "command": "factors", "factors": items}

    _require_registered_factor(engine, args.factor_id)
    wave = normalize_decision_at(
        args.decision_at or engine.registry.minimum_decision_at(args.factor_id)
    )
    params = _load_json_object(args.params_json, "--params-json")
    neutralize = _parse_neutralize(args.neutralize_json)
    origin = _parse_sample_origin(args.sample_origin)

    with reader.leased_cursor() as lease:
        _assert_snapshot_seq(lease, args.snapshot_seq)
        day = (
            _parse_date_param(args.as_of_date, "as_of_date") or lease.latest_trade_date
        )
        if day is None:
            raise ValueError("当前锁定快照无可用交易日")
        panel = engine.evaluate_snapshot(
            lease,
            args.factor_id,
            as_of_date=day,
            sample_origin=origin,
            decision_at=wave,
            params=params,
            neutralize=neutralize,
            top_k=args.top_k,
            strict_pit=args.strict_pit,
            cache=False,
        )
        events_df = panel.events
        if args.top_k is not None:
            events_df = events_df.filter(pl.col("factor_rank") <= args.top_k)
        result: dict[str, Any] = {
            "ok": True,
            "command": "factors",
            "factor_id": args.factor_id,
            "snapshot_seq": lease.snapshot_seq,
            "schema_contract_version": lease.schema_contract_version,
            "as_of_date": day,
            "decision_at": panel.decision_at,
            "sample_origin": origin,
            "pit_wave_tag": panel.pit_wave_tag,
            "coverage": dict(panel.coverage),
            "pit_rejections": dict(panel.pit_rejections),
            "event_count": events_df.height,
            **signal_fields(engine, panel.signal_state, panel),
        }
        if args.include_events:
            result["events"] = events_df.filter(pl.col("trade_date") == day).to_dicts()
        return result


def _cmd_backtest(args: argparse.Namespace) -> dict[str, Any]:
    cfg, reader, engine, _store = _build_runtime(args)
    mode = args.mode.strip().upper()
    kind = args.source_kind.strip().upper()
    allowed = {
        "SIGNAL_STATS": {"FILTER", "TEMPLATE", "FACTOR", "SECTOR_RRG"},
        "PORTFOLIO_SIM": {"FILTER", "TEMPLATE", "FACTOR"},
    }
    if mode not in allowed or kind not in allowed[mode]:
        raise Phase4RequestError(
            "UNSUPPORTED_MODE_SOURCE_COMBINATION", "该回测模式不支持所选信号来源"
        )
    origin = _parse_sample_origin(args.sample_origin)
    start = _parse_date_param(args.start_date, "start_date", required=True)
    assert start is not None

    with reader.leased_cursor() as lease:
        _assert_snapshot_seq(lease, args.snapshot_seq)
        end = _parse_date_param(args.end_date, "end_date") or lease.latest_trade_date
        as_of = _parse_date_param(args.as_of_date, "as_of_date") or end
        if end is None or as_of is None or not start <= end <= as_of:
            raise ValueError("回测日期须满足 start_date <= end_date <= as_of_date")
        default_wave = (
            DECISION_AT_EVENING_2110
            if kind in {"TEMPLATE", "SECTOR_RRG"}
            else DECISION_AT_EOD_1720
        )
        wave = normalize_decision_at(args.decision_at or default_wave)

        panel = None
        req: dict[str, Any] = {}
        if kind == "FACTOR":
            if not args.factor_id:
                raise Phase4RequestError("MISSING_BACKTEST_SOURCE", "缺少 --factor-id")
            _require_registered_factor(engine, args.factor_id)
            params = _load_json_object(args.params_json, "--params-json")
            neutralize = _parse_neutralize(args.neutralize_json)
            panel = engine.evaluate_snapshot(
                lease,
                args.factor_id,
                as_of_date=end,
                sample_origin=origin,
                decision_at=wave,
                params=params,
                neutralize=neutralize,
                top_k=None,
                strict_pit=args.strict_pit,
                cache=False,
            )
            required = engine.projected_columns(
                args.factor_id, wave, neutralize=neutralize
            )
            declared = sorted(
                {field for cols in required.values() for field in cols}
                - set(PANEL_KEYS)
            )
            events = panel.events.filter(
                (pl.col("trade_date") >= start) & (pl.col("trade_date") <= end)
            )
            if args.top_k is not None:
                events = events.filter(pl.col("factor_rank") <= args.top_k)
            req = {"events": events, "declared_fields": declared}
        elif kind == "TEMPLATE":
            if not args.template_id:
                raise Phase4RequestError(
                    "MISSING_BACKTEST_SOURCE", "缺少 --template-id"
                )
            req = {
                "template_id": args.template_id,
                "template_params": _load_json_object(
                    args.template_params_json, "--template-params-json"
                )
                or None,
            }
        elif kind == "FILTER":
            spec = _load_json_object(args.filter_json, "--filter-json")
            if not spec:
                raise Phase4RequestError(
                    "MISSING_BACKTEST_SOURCE", "缺少 --filter-json"
                )
            req = {"filter_spec": spec}
        else:
            req = {
                "sector_level": args.sector_level,
                "from_quadrants": tuple(args.from_quadrants.split(","))
                if args.from_quadrants
                else None,
                "to_quadrants": tuple(args.to_quadrants.split(","))
                if args.to_quadrants
                else None,
            }
            req = {k: v for k, v in req.items() if v is not None}

        if mode == "PORTFOLIO_SIM":
            p_raw = _load_json_object(args.portfolio_json, "--portfolio-json")
            if args.entry_timing:
                p_raw["entry_timing"] = args.entry_timing
            options = PortfolioOptions(
                **{
                    "initial_cash": 100_000.0,
                    "horizon": 5,
                    "corporate_action_mode": "SIMPLIFIED_EX_DATE_APPROX",
                    "strict_pit": args.strict_pit,
                    **p_raw,
                    "decision_at": wave,
                }
            )
            res = evaluate_portfolio_snapshot(
                lease,
                regime=cfg.regime_calendar,
                options=options,
                start_date=start,
                end_date=as_of,
                decision_end_date=end,
                sample_origin=origin,
                benchmark_index_code=args.benchmark_index_code,
                timeout_sec=args.timeout_sec,
                real_lake_root=engine.lake_root,
                **req,
            )
            payload = {**asdict(res), "cost_summary": res.cost_summary}
            sig_state = res.signal_state
        else:
            if "events" in req:
                ev_df = req.pop("events")
                if (
                    not args.strict_pit
                    and "available_at" in ev_df.columns
                    and (ev_df["available_at"].null_count() > 0)
                ):
                    ev_df = ev_df.select(["trade_date", "ts_code"])
                req["events_df"] = ev_df
            event_type = (
                SIGNAL_EVENT_TYPE_SECTOR_INDEX
                if kind == "SECTOR_RRG"
                else SIGNAL_EVENT_TYPE_STOCK
            )
            extra_kw: dict[str, Any] = {}
            if args.entry_timing:
                extra_kw["entry_timing"] = args.entry_timing
            if args.horizons:
                extra_kw["horizons"] = tuple(
                    int(x.strip()) for x in args.horizons.split(",") if x.strip()
                )
            payload = run_signal_stats_from_snapshot(
                reader=_BorrowedReader(lease),
                event_type=event_type,
                decision_at=wave,
                start_date=start,
                end_date=end,
                as_of_date=as_of,
                strict_pit=args.strict_pit,
                benchmark_index_code=args.benchmark_index_code,
                timeout_sec=args.timeout_sec,
                **extra_kw,
                **req,
            )
            sig_state = payload["state"]

        if panel is not None and panel.signal_state != "READY":
            sig_state = panel.signal_state
        return {
            "ok": True,
            "command": "backtest",
            "mode": mode,
            "source_kind": kind,
            "snapshot_seq": lease.snapshot_seq,
            "schema_contract_version": lease.schema_contract_version,
            "trade_date": as_of,
            "sample_origin": origin,
            **payload,
            **signal_fields(engine, sig_state, panel),
        }


def _cmd_register_plan(args: argparse.Namespace) -> dict[str, Any]:
    _cfg, _reader, engine, store = _build_runtime(args)
    _require_registered_factor(engine, args.factor_id)
    wave = normalize_decision_at(
        args.decision_at or engine.registry.minimum_decision_at(args.factor_id)
    )
    params = _load_json_object(args.params_json, "--params-json")
    neutralize = _parse_neutralize(args.neutralize_json)
    identity = ResearchIdentity.from_registry(
        engine.registry, args.factor_id, wave, params=params, neutralize=neutralize
    )
    train_end = _parse_date_param(args.train_end_date, "train_end_date", required=True)
    val_start = _parse_date_param(
        args.validation_start_date, "validation_start_date", required=True
    )
    val_end = _parse_date_param(
        args.validation_end_date, "validation_end_date", required=True
    )
    cutoff = _parse_date_param(
        args.oos_settlement_cutoff_date, "oos_settlement_cutoff_date", required=True
    )
    assert train_end and val_start and val_end and cutoff
    plan = HoldoutSpec(
        objective_key=args.objective_key.strip(),
        train_end_date=train_end,
        validation_start_date=val_start,
        validation_end_date=val_end,
        oos_settlement_cutoff_date=cutoff,
        planned_trial_budget=args.planned_trial_budget,
    )
    plan_id = store.register_plan(identity, plan)
    return {
        "ok": True,
        "command": "register-plan",
        "factor_id": args.factor_id,
        "plan_id": plan_id,
        "oos_settlement_cutoff_date": cutoff,
    }


def _cmd_research(args: argparse.Namespace) -> dict[str, Any]:
    cfg, reader, engine, store = _build_runtime(args)
    _require_registered_factor(engine, args.factor_id)
    origin = _parse_sample_origin(args.sample_origin)
    cutoff = _parse_date_param(
        args.oos_settlement_cutoff_date, "oos_settlement_cutoff_date", required=True
    )
    start = _parse_date_param(args.start_date, "start_date", required=True)
    assert cutoff and start
    _verify_plan_cutoff(store, args.plan_id, cutoff)

    wave = normalize_decision_at(
        args.decision_at or engine.registry.minimum_decision_at(args.factor_id)
    )
    params = _load_json_object(args.params_json, "--params-json")
    neutralize = _parse_neutralize(args.neutralize_json)
    study_raw = _load_json_object(args.study_json, "--study-json")
    portfolio_raw = _load_json_object(args.portfolio_json, "--portfolio-json")
    portfolio = PortfolioOptions(
        **{
            "initial_cash": 100_000.0,
            "horizon": 5,
            "corporate_action_mode": "SIMPLIFIED_EX_DATE_APPROX",
            "strict_pit": args.strict_pit,
            **portfolio_raw,
            "decision_at": wave,
        }
    )
    variants = tuple(
        ResearchVariant(**item) for item in (study_raw.pop("variants", None) or [])
    )
    options = StudyOptions(
        **{
            **study_raw,
            "start_date": start,
            "portfolio": portfolio,
            "variants": variants,
        }
    )
    run = run_research(
        reader,
        store,
        engine,
        factor_id=args.factor_id,
        plan_id=args.plan_id,
        options=options,
        regime=cfg.regime_calendar,
        sample_origin=origin,
        params=params,
        neutralize=neutralize,
        expected_snapshot_seq=args.snapshot_seq,
    )
    return {
        "ok": True,
        "command": "research",
        "snapshot_seq": args.snapshot_seq,
        "oos_settlement_cutoff_date": cutoff,
        **asdict(run),
    }


def _cmd_push_shadow(args: argparse.Namespace) -> dict[str, Any]:
    _cfg, reader, engine, store = _build_runtime(args)
    _require_registered_factor(engine, args.factor_id)
    trade_date = _parse_date_param(args.trade_date, "trade_date", required=True)
    assert trade_date is not None
    res = push_shadow_watch(
        reader,
        store,
        engine,
        factor_id=args.factor_id,
        trade_date=trade_date,
        expected_shadow_experiment_id=args.experiment_id,
        expected_snapshot_seq=args.snapshot_seq,
    )
    return {"ok": True, "command": "push-shadow", **asdict(res)}


def _cmd_promote(args: argparse.Namespace) -> dict[str, Any]:
    _cfg, _reader, engine, store = _build_runtime(args)
    _require_registered_factor(engine, args.factor_id)
    wave = normalize_decision_at(
        args.decision_at or engine.registry.minimum_decision_at(args.factor_id)
    )
    params = _load_json_object(args.params_json, "--params-json")
    neutralize = _parse_neutralize(args.neutralize_json)
    identity = ResearchIdentity.from_registry(
        engine.registry, args.factor_id, wave, params=params, neutralize=neutralize
    )
    store.promote(
        identity,
        args.experiment_id,
        confirm_promote=bool(args.confirm_promote),
        promoted_note=args.promoted_note,
    )
    return {
        "ok": True,
        "command": "promote",
        "factor_id": args.factor_id,
        "experiment_id": args.experiment_id,
        "current_stage": "PRODUCTION",
    }


def _cmd_retire(args: argparse.Namespace) -> dict[str, Any]:
    _cfg, _reader, engine, store = _build_runtime(args)
    _require_registered_factor(engine, args.factor_id)
    wave = normalize_decision_at(
        args.decision_at or engine.registry.minimum_decision_at(args.factor_id)
    )
    params = _load_json_object(args.params_json, "--params-json")
    neutralize = _parse_neutralize(args.neutralize_json)
    identity = ResearchIdentity.from_registry(
        engine.registry, args.factor_id, wave, params=params, neutralize=neutralize
    )
    changed = store.retire(args.factor_id, identity=identity)
    return {
        "ok": True,
        "command": "retire",
        "factor_id": args.factor_id,
        "current_stage": "RETIRED",
        "state": "READY" if changed else "NO_CHANGE",
    }


def _cmd_doctor(args: argparse.Namespace) -> dict[str, Any]:
    """零 PG/网络 I/O 的配置、合同、迁移目录与前端产物结构诊断。"""
    cfg = load_pro_v2_config(
        ensure_lake_dirs=False,
        validate_volume=(args.lake_root is None),
    )
    if args.lake_root:
        cfg = replace(cfg, lake_root=Path(args.lake_root).resolve())
    dev_host, dev_port = load_dev_server_binding()
    mig_dir = cfg.workspace_root / "migrations_v2"
    mig_files = (
        sorted(p.name for p in mig_dir.glob("*.sql")) if mig_dir.is_dir() else []
    )
    dist_index = cfg.workspace_root / "frontend" / "dist" / "index.html"
    return {
        "ok": True,
        "command": "doctor",
        "workspace_root": str(cfg.workspace_root),
        "config_root": str(cfg.config_root),
        "lake_root": str(cfg.lake_root),
        "work_root": str(cfg.work_root),
        "dev_server": {"host": dev_host, "port": dev_port},
        "postgresql": {
            "host": cfg.postgresql.host,
            "port": cfg.postgresql.port,
            "database": cfg.postgresql.database,
            "business_schema": cfg.postgresql.business_schema,
            "business_login": cfg.postgresql.business_login,
        },
        "migrations_v2": {
            "directory_exists": mig_dir.is_dir(),
            "count": len(mig_files),
            "latest": mig_files[-1] if mig_files else None,
        },
        "frontend_dist_ready": dist_index.is_file(),
        "primary_index_code": cfg.primary_index_code,
        "core_index_count": len(cfg.core_index_codes),
        "formal_research_start": cfg.regime_calendar.formal_research_start,
    }


def _cmd_serve(args: argparse.Namespace) -> int:
    """启动本地 FastAPI/Uvicorn 研究终端服务（仅限配置绑定的 127.0.0.1:28766）。"""
    if args.output:
        raise Phase4RequestError(
            "CLI_SERVE_PARAM_UNSUPPORTED", "serve 子命令不支持 --output 参数"
        )
    if args.lake_root:
        raise Phase4RequestError(
            "CLI_SERVE_PARAM_UNSUPPORTED",
            "serve 子命令不支持 --lake-root 临时覆盖，请统一使用正式运行配置",
        )
    if args.reload and args.dsn:
        raise Phase4RequestError(
            "CLI_SERVE_PARAM_UNSUPPORTED",
            "serve --reload 热更新模式不支持同时传 --dsn（请改用环境变量 STOCK_A_V2_PG_DSN）",
        )
    from stock_a.pro_v2.api.server import run_pro_v2_server

    return run_pro_v2_server(
        host=args.host,
        port=args.port,
        dsn=args.dsn or None,
        ensure_migrations=not args.skip_migrations,
        reload=bool(args.reload),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stock-a",
        description=(
            "Stock A Pro V2 唯一正式命令行入口（本地服务启动、结构诊断、离线因子计算、大样本回测、七步防泄漏研究流水线与唯一晋级闸门）"
        ),
    )
    parser.add_argument("--dsn", default=None, help="可选 PostgreSQL stock_a_v2 连接串")
    parser.add_argument("--lake-root", default=None, help="可选数据湖根目录覆盖")
    parser.add_argument("--output", default=None, help="可选结果 JSON 输出路径")
    sub = parser.add_subparsers(dest="command", required=True, help="子命令")

    p_doc = sub.add_parser(
        "doctor", help="检查配置、同卷约束、迁移目录与前端构建状态（不连库不联网）"
    )
    p_doc.set_defaults(handler=_cmd_doctor)

    p_srv = sub.add_parser(
        "serve", help="启动本地 FastAPI/Uvicorn 研究终端服务（127.0.0.1:28766）"
    )
    p_srv.add_argument(
        "--host", default=None, help="绑定地址（须与运行配置一致，默认 127.0.0.1）"
    )
    p_srv.add_argument(
        "--port",
        type=int,
        default=None,
        help="绑定端口（须与运行配置一致，默认 28766）",
    )
    p_srv.add_argument(
        "--skip-migrations", action="store_true", help="跳过启动时增量迁移检查"
    )
    p_srv.add_argument(
        "--reload",
        action="store_true",
        help="开启开发期热更新（监听 src/stock_a/pro_v2/）",
    )
    p_srv.set_defaults(handler=_cmd_serve)

    p_fac = sub.add_parser("factors", help="列出原生因子目录或离线计算指定因子")
    p_fac.add_argument(
        "--factor-id", default=None, help="指定因子 ID（留空列出全部目录）"
    )
    p_fac.add_argument("--as-of-date", default=None, help="评估截止日 YYYY-MM-DD")
    p_fac.add_argument("--decision-at", default=None, help="决策时点波段")
    p_fac.add_argument(
        "--snapshot-seq", type=int, default=None, help="显式绑定快照序号"
    )
    p_fac.add_argument("--params-json", default=None, help="因子参数 JSON 对象")
    p_fac.add_argument("--neutralize-json", default=None, help="截面中性化 JSON 对象")
    p_fac.add_argument("--top-k", type=int, default=None, help="可选截断前 K 名")
    p_fac.add_argument(
        "--strict-pit", action="store_true", help="启用严格波段 PIT 核验"
    )
    p_fac.add_argument(
        "--include-events", action="store_true", help="输出截止日事件明细"
    )
    p_fac.add_argument(
        "--sample-origin",
        default=SAMPLE_ORIGIN_REAL_LAKE,
        help="样本来源（默认 REAL_LAKE）",
    )
    p_fac.set_defaults(handler=_cmd_factors)

    p_bt = sub.add_parser("backtest", help="无 10s 交互限流的离线大样本回测")
    p_bt.add_argument("--mode", required=True, help="SIGNAL_STATS 或 PORTFOLIO_SIM")
    p_bt.add_argument(
        "--source-kind", required=True, help="FILTER / TEMPLATE / FACTOR / SECTOR_RRG"
    )
    p_bt.add_argument("--start-date", required=True, help="信号起始日 YYYY-MM-DD")
    p_bt.add_argument("--end-date", default=None, help="信号截止日 YYYY-MM-DD")
    p_bt.add_argument("--as-of-date", default=None, help="结算截止日 YYYY-MM-DD")
    p_bt.add_argument("--snapshot-seq", type=int, default=None, help="显式绑定快照序号")
    p_bt.add_argument("--decision-at", default=None, help="决策时点波段")
    p_bt.add_argument("--entry-timing", default=None, help="入场时机（如 T1_OPEN）")
    p_bt.add_argument("--strict-pit", action="store_true", help="启用严格波段 PIT")
    p_bt.add_argument("--benchmark-index-code", default=None, help="宽基基准指数代码")
    p_bt.add_argument(
        "--timeout-sec",
        type=float,
        default=None,
        help="可选离线超时秒数（默认不设 10s 交互硬顶）",
    )
    p_bt.add_argument("--factor-id", default=None, help="FACTOR 模式因子 ID")
    p_bt.add_argument("--params-json", default=None, help="因子参数 JSON 对象")
    p_bt.add_argument("--neutralize-json", default=None, help="截面中性化 JSON 对象")
    p_bt.add_argument("--top-k", type=int, default=None, help="因子前 K 名截断")
    p_bt.add_argument("--template-id", default=None, help="TEMPLATE 模式模板 ID")
    p_bt.add_argument("--template-params-json", default=None, help="模板参数 JSON 对象")
    p_bt.add_argument("--filter-json", default=None, help="FILTER 模式筛选表达式 JSON")
    p_bt.add_argument("--sector-level", default=None, help="SECTOR_RRG 行业级别")
    p_bt.add_argument(
        "--from-quadrants", default=None, help="SECTOR_RRG 起始象限（逗号分隔）"
    )
    p_bt.add_argument(
        "--to-quadrants", default=None, help="SECTOR_RRG 目标象限（逗号分隔）"
    )
    p_bt.add_argument("--portfolio-json", default=None, help="组合模拟配置 JSON 对象")
    p_bt.add_argument(
        "--horizons", default=None, help="SIGNAL_STATS 评估窗口（逗号分隔）"
    )
    p_bt.add_argument(
        "--sample-origin",
        default=SAMPLE_ORIGIN_REAL_LAKE,
        help="样本来源（默认 REAL_LAKE）",
    )
    p_bt.set_defaults(handler=_cmd_backtest)

    p_plan = sub.add_parser("register-plan", help="预登记不可覆写的留出验证计划")
    p_plan.add_argument("--factor-id", required=True, help="已注册因子 ID")
    p_plan.add_argument("--decision-at", default=None, help="决策时点波段")
    p_plan.add_argument("--objective-key", required=True, help="研究目标作用域键")
    p_plan.add_argument("--train-end-date", required=True, help="训练截止日 YYYY-MM-DD")
    p_plan.add_argument(
        "--validation-start-date", required=True, help="留出验证起始日 YYYY-MM-DD"
    )
    p_plan.add_argument(
        "--validation-end-date", required=True, help="留出验证决策截止日 YYYY-MM-DD"
    )
    p_plan.add_argument(
        "--oos-settlement-cutoff-date",
        required=True,
        help="留出最终结算截止日 YYYY-MM-DD",
    )
    p_plan.add_argument(
        "--planned-trial-budget", type=int, default=1, help="计划试验总预算（默认 1）"
    )
    p_plan.add_argument("--params-json", default=None, help="因子参数 JSON 对象")
    p_plan.add_argument("--neutralize-json", default=None, help="截面中性化 JSON 对象")
    p_plan.set_defaults(handler=_cmd_register_plan)

    p_res = sub.add_parser("research", help="绑定快照与结算截止运行完整七步研究流水线")
    p_res.add_argument("--factor-id", required=True, help="已注册因子 ID")
    p_res.add_argument("--plan-id", type=int, required=True, help="预登记留出计划 ID")
    p_res.add_argument("--start-date", required=True, help="研究起始日 YYYY-MM-DD")
    p_res.add_argument("--decision-at", default=None, help="决策时点波段")
    p_res.add_argument(
        "--snapshot-seq", type=int, required=True, help="显式绑定不可变快照序号"
    )
    p_res.add_argument(
        "--oos-settlement-cutoff-date",
        required=True,
        help="显式绑定留出结算截止日（须与计划一致）",
    )
    p_res.add_argument("--portfolio-json", default=None, help="组合回测参数 JSON 对象")
    p_res.add_argument("--study-json", default=None, help="研究配置 JSON 对象")
    p_res.add_argument("--params-json", default=None, help="因子参数 JSON 对象")
    p_res.add_argument("--neutralize-json", default=None, help="截面中性化 JSON 对象")
    p_res.add_argument("--strict-pit", action="store_true", help="启用严格波段 PIT")
    p_res.add_argument(
        "--sample-origin",
        default=SAMPLE_ORIGIN_REAL_LAKE,
        help="样本来源（默认 REAL_LAKE）",
    )
    p_res.set_defaults(handler=_cmd_research)

    p_sh = sub.add_parser("push-shadow", help="锁快照租约与行锁原子推送影子观察池")
    p_sh.add_argument("--factor-id", required=True, help="已注册因子 ID")
    p_sh.add_argument("--trade-date", required=True, help="目标交易日 YYYY-MM-DD")
    p_sh.add_argument(
        "--experiment-id", type=int, required=True, help="当前影子证据 experiment_id"
    )
    p_sh.add_argument("--snapshot-seq", type=int, default=None, help="显式绑定快照序号")
    p_sh.set_defaults(handler=_cmd_push_shadow)

    p_pro = sub.add_parser(
        "promote", help="通过与 API 共享的唯一事务闸门晋级 PRODUCTION"
    )
    p_pro.add_argument("--factor-id", required=True, help="已注册因子 ID")
    p_pro.add_argument(
        "--experiment-id", type=int, required=True, help="待晋级影子试验 experiment_id"
    )
    p_pro.add_argument("--decision-at", default=None, help="决策时点波段")
    p_pro.add_argument(
        "--confirm-promote", action="store_true", help="显式人工确认晋级 PRODUCTION"
    )
    p_pro.add_argument("--promoted-note", required=True, help="晋级留痕说明")
    p_pro.add_argument("--params-json", default=None, help="因子参数 JSON 对象")
    p_pro.add_argument("--neutralize-json", default=None, help="截面中性化 JSON 对象")
    p_pro.set_defaults(handler=_cmd_promote)

    p_ret = sub.add_parser("retire", help="将因子切换至 RETIRED 阶段")
    p_ret.add_argument("--factor-id", required=True, help="已注册因子 ID")
    p_ret.add_argument("--decision-at", default=None, help="决策时点波段")
    p_ret.add_argument("--params-json", default=None, help="因子参数 JSON 对象")
    p_ret.add_argument("--neutralize-json", default=None, help="截面中性化 JSON 对象")
    p_ret.set_defaults(handler=_cmd_retire)

    return parser


def _json_text(payload: Any) -> str:
    return dumps_strict_json(payload).decode("utf-8")


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        payload = args.handler(args)
    except (Phase4RequestError, DecisionAtViolationError, ValueError) as exc:
        code = getattr(exc, "code", "CLI_PARAM_INVALID")
        sys.stderr.write(
            _json_text({"ok": False, "code": code, "message": str(exc)}) + "\n"
        )
        return EXIT_PARAM_ERROR
    except ResearchConflict as exc:
        sys.stderr.write(
            _json_text(
                {
                    "ok": False,
                    "code": exc.code,
                    "message": str(exc),
                    "reasons": list(exc.reasons),
                }
            )
            + "\n"
        )
        return EXIT_CONFLICT
    except (PortfolioSimTimeoutError, SignalStatsTimeoutError) as exc:
        sys.stderr.write(
            _json_text({"ok": False, "code": "BACKTEST_TIMEOUT", "message": str(exc)})
            + "\n"
        )
        return EXIT_TIMEOUT
    except Exception as exc:  # noqa: BLE001
        sys.stderr.write(
            _json_text(
                {
                    "ok": False,
                    "code": "CLI_RUNTIME_ERROR",
                    "message": f"{type(exc).__name__}: {exc}",
                }
            )
            + "\n"
        )
        return EXIT_ERROR

    if isinstance(payload, int) and not isinstance(payload, bool):
        return payload

    text = _json_text(payload)
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text + "\n", encoding="utf-8")
    sys.stdout.write(text + "\n")
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
