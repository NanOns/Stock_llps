"""实战策略方案库 CRUD 与锁定单一快照推送观察池查询层。"""

from __future__ import annotations

from datetime import date
from typing import Any

from stock_a.pro_v2.api.common import _parse_bool_param, _parse_date_param
from stock_a.pro_v2.api.queries import watch_pool_queries
from stock_a.pro_v2.api.serializers import build_v2_envelope
from stock_a.pro_v2.backtest.strategy_engine import validate_strategy_config
from stock_a.pro_v2.config import _load_market_reference_indices_json


def _enabled_benchmark_indices(ctx: Any) -> list[dict[str, str]]:
    doc = _load_market_reference_indices_json(ctx.config.config_root)
    return [
        {
            "ts_code": str(item["ts_code"]),
            "name": str(item.get("name") or item["ts_code"]),
            "role": str(item.get("role") or ""),
        }
        for item in doc.get("indices", [])
        if item.get("enabled") and isinstance(item.get("ts_code"), str)
    ]


def get_strategies(ctx: Any, query: dict[str, Any]) -> dict[str, Any]:
    starred_only = _parse_bool_param(query.get("starred_only"), False)
    items = ctx.strategy_store.list_strategies(starred_only=starred_only)
    return build_v2_envelope(
        {
            "items": items,
            "total": len(items),
            "benchmark_indices": _enabled_benchmark_indices(ctx),
        },
        state="READY",
    )


def get_strategy_detail(ctx: Any, strategy_id: int) -> dict[str, Any]:
    item = ctx.strategy_store.get_strategy(strategy_id)
    return build_v2_envelope({"strategy": item}, state="READY")


def post_validate_strategy(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    raw_cfg = body.get("config") if "config" in body else body
    cfg, meta = validate_strategy_config(raw_cfg, factor_engine=ctx.factor_engine)
    return build_v2_envelope(
        {"valid": True, "config": cfg.to_dict(), **meta}, state="READY"
    )


def post_create_strategy(ctx: Any, body: dict[str, Any]) -> dict[str, Any]:
    item = ctx.strategy_store.create_strategy(body, factor_engine=ctx.factor_engine)
    return build_v2_envelope({"strategy": item}, state="READY")


def put_update_strategy(
    ctx: Any, strategy_id: int, body: dict[str, Any]
) -> dict[str, Any]:
    item = ctx.strategy_store.update_strategy(
        strategy_id, body, factor_engine=ctx.factor_engine
    )
    return build_v2_envelope({"strategy": item}, state="READY")


def delete_strategy(ctx: Any, strategy_id: int) -> dict[str, Any]:
    ctx.strategy_store.delete_strategy(strategy_id)
    return build_v2_envelope(
        {"deleted": True, "strategy_id": strategy_id}, state="READY"
    )


def post_push_strategy_to_watch_pool(
    ctx: Any, strategy_id: int, body: dict[str, Any]
) -> dict[str, Any]:
    """锁定单一快照评估策略最新交易日 Top-K 命中，并将候选幂等送入观察池。"""
    record = ctx.strategy_store.get_strategy(strategy_id)
    cfg, _ = validate_strategy_config(
        record["config_json"], factor_engine=ctx.factor_engine
    )
    top_k = int(body.get("top_k") or cfg.ranking["entry_top_k"])
    if top_k <= 0 or top_k > 50:
        raise ValueError("推送观察池的 top_k 必须在 [1, 50]")
    track_raw = str(body.get("strategy_track") or "SWING_TRACK").strip().upper()
    from stock_a.pro_v2.compute.watch_pool_engine import VALID_STRATEGY_TRACKS

    track = track_raw if track_raw in VALID_STRATEGY_TRACKS else "SWING_TRACK"

    with ctx.reader.leased_cursor() as snap:
        day: date | None = (
            _parse_date_param(body.get("trade_date"), "trade_date")
            or snap.latest_trade_date
        )
        if (
            day is None
            or snap.latest_trade_date is None
            or day > snap.latest_trade_date
        ):
            raise ValueError("trade_date 须在锁定快照覆盖范围内")

        # 复用策略过滤+排序链路，仅评估单日命中候选（不重复造第二套选股筛选实现）
        from stock_a.pro_v2.compute.backtest_engine import _read_leased_table
        from stock_a.pro_v2.compute.limit_commonality_engine import resolve_board_group
        from stock_a.pro_v2.compute.signal_templates import (
            RESONANCE_TEMPLATES,
            compile_filter_kleene_expr,
            ensure_virtual_evening_3d_column,
            evaluate_resonance_template_with_tri_state,
            extract_filter_fields,
        )
        from stock_a.pro_v2.factors.neutralizer import NeutralizeSpec
        from stock_a.pro_v2.factors.protocol import PANEL_KEYS
        from stock_a.pro_v2.lake.schemas import LAKE_TABLE_SCHEMAS
        import polars as pl

        u = cfg.universe
        rk = cfg.ranking
        sec_cols = {
            "trade_date",
            "ts_code",
            "bar_state",
            "is_research_universe",
            "is_st",
            "is_delisting_period",
            "circ_mv",
            "raw_amount",
            "raw_close",
            "sw_l1_code",
        }
        if u["exclude_any_fund_risk"]:
            sec_cols.update({"risk_flags", "risk_valid_mask"})
        if u["exclude_any_tech_risk"]:
            sec_cols.update({"tech_risk_flags", "tech_risk_valid_mask"})
        if u["filter_spec"]:
            sec_cols |= extract_filter_fields(u["filter_spec"])
        if u["template_id"]:
            sec_cols |= set(RESONANCE_TEMPLATES[u["template_id"]].required_fields)
        if rk["factor_id"] is None:
            sec_cols.add(rk["fallback_sort_field"])
        uses_v3d = "evening_3d_composite_score" in sec_cols
        if uses_v3d:
            sec_cols.discard("evening_3d_composite_score")
            sec_cols.update(
                {"score_momentum", "score_safety", "score_fundamental_group_pct"}
            )
        sec_schema = set(LAKE_TABLE_SCHEMAS["daily_cross_section"].names)
        df = _read_leased_table(
            snap,
            "daily_cross_section",
            projected_columns=tuple(sorted(sec_cols & sec_schema)),
            where_sql="trade_date = ?",
            params=(day,),
        )
        if df is None or df.height == 0:
            return build_v2_envelope(
                {
                    "strategy_id": strategy_id,
                    "trade_date": day.isoformat(),
                    "pushed": [],
                    "skipped": [],
                },
                snapshot_seq=snap.snapshot_seq,
                trade_date=day,
                state="LEGALLY_EMPTY",
            )
        if uses_v3d:
            df = ensure_virtual_evening_3d_column(df)
        cand = df.filter(
            pl.col("is_research_universe").eq(True) & (pl.col("bar_state") == "ACTUAL")
        )
        if u["exclude_st"]:
            cand = cand.filter(pl.col("is_st").eq(False))
        if u["exclude_delisting_period"]:
            cand = cand.filter(pl.col("is_delisting_period").eq(False))
        if u["min_circ_mv"] is not None:
            cand = cand.filter(pl.col("circ_mv") >= float(u["min_circ_mv"]))
        if u["max_circ_mv"] is not None:
            cand = cand.filter(pl.col("circ_mv") <= float(u["max_circ_mv"]))
        if u["min_amount"] is not None:
            cand = cand.filter(pl.col("raw_amount") >= float(u["min_amount"]))
        if u["exclude_any_fund_risk"]:
            cand = cand.filter(
                (
                    pl.col("risk_flags").cast(pl.UInt8)
                    & pl.col("risk_valid_mask").cast(pl.UInt8)
                )
                == 0
            )
        if u["exclude_any_tech_risk"]:
            cand = cand.filter(
                (
                    pl.col("tech_risk_flags").cast(pl.UInt8)
                    & pl.col("tech_risk_valid_mask").cast(pl.UInt8)
                )
                == 0
            )
        board_map = {"MAIN_BOARD": "MAIN", "CHINEXT": "CHINEXT", "STAR_BOARD": "STAR"}
        allowed_b = set(u["boards"])
        if allowed_b != {"MAIN", "CHINEXT", "STAR"} and cand.height > 0:
            keep = [
                s
                for s in cand["ts_code"].to_list()
                if board_map.get(resolve_board_group(str(s))) in allowed_b
            ]
            cand = cand.filter(pl.col("ts_code").is_in(keep))
        if u["template_id"] and cand.height > 0:
            tr = evaluate_resonance_template_with_tri_state(
                cand, RESONANCE_TEMPLATES[u["template_id"]], u["template_params"]
            )
            cand = cand.join(
                tr.triggered_df.select(PANEL_KEYS), on=PANEL_KEYS, how="inner"
            )
        if u["filter_spec"] and cand.height > 0:
            cand = cand.filter(
                compile_filter_kleene_expr(u["filter_spec"], cand.schema).eq(True)
            )

        if rk["factor_id"] is not None:
            fid = rk["factor_id"]
            spec = ctx.factor_engine.registry.order(fid)[-1].spec
            neut = NeutralizeSpec(**rk["neutralize"]) if rk["neutralize"] else None
            pres = ctx.factor_engine.evaluate_snapshot(
                snap,
                fid,
                as_of_date=day,
                sample_origin=ctx.factor_sample_origin,
                decision_at=cfg.decision_at,
                params=rk["factor_params"],
                neutralize=neut,
                strict_pit=False,
                cache=True,
            )
            sc = pres.panel.filter(pl.col("trade_date") == day).select(
                "ts_code",
                (pl.col("factor_value").cast(pl.Float64) * float(spec.direction)).alias(
                    "_score"
                ),
            )
            cand = cand.join(sc, on="ts_code", how="inner")
            desc = True
        else:
            cand = cand.with_columns(
                pl.col(rk["fallback_sort_field"]).cast(pl.Float64).alias("_score")
            )
            desc = bool(rk["sort_descending"])

        cand = cand.filter(pl.col("_score").is_finite()).sort(
            ["_score", "ts_code"], descending=[desc, False]
        )
        picks = cand.head(top_k).select("ts_code", "_score").iter_rows()
        pick_list = [(str(sym), float(sc)) for sym, sc in picks]
        snap_seq = snap.snapshot_seq

    pushed: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for sym, sc in pick_list:
        sl_pct = cfg.risk["stop_loss_pct"]
        tr_pct = cfg.risk["trailing_stop_pct"]
        req = {
            "ts_code": sym,
            "entry_date": day.isoformat(),
            "entry_source": "FACTOR_SIGNAL" if cfg.ranking["factor_id"] else "MANUAL",
            "strategy_track": track,
            "strategy_id": f"strategy_{strategy_id}",
            "entry_reason": (
                f"策略[{record['name']}] #{strategy_id} (wave={cfg.decision_at}, score={sc:.4f})"
            ),
            "stop_loss_pct": (-float(sl_pct) if sl_pct is not None else None),
            "max_drawdown_exit_pct": (-float(tr_pct) if tr_pct is not None else None),
            "exit_on_ma20_break": cfg.risk["ma_exit"] == "MA20",
            "max_hold_sessions": cfg.risk["max_hold_days"],
            "request_idempotency_key": f"strategy-{strategy_id}-{day.isoformat()}-{sym}-{cfg.config_hash[:12]}",
        }
        try:
            res = watch_pool_queries.post_watch_pool_entry(ctx, req)
            pushed.append(
                {"ts_code": sym, "score": sc, "watch_id": res.get("watch_id")}
            )
        except Exception as exc:
            skipped.append({"ts_code": sym, "score": sc, "reason": str(exc)})

    return build_v2_envelope(
        {
            "strategy_id": strategy_id,
            "strategy_name": record["name"],
            "trade_date": day.isoformat(),
            "pushed_count": len(pushed),
            "pushed": pushed,
            "skipped": skipped,
        },
        snapshot_seq=snap_seq,
        trade_date=day,
        state="READY" if pushed else "LEGALLY_EMPTY",
    )


__all__ = [
    "delete_strategy",
    "get_strategies",
    "get_strategy_detail",
    "post_create_strategy",
    "post_push_strategy_to_watch_pool",
    "post_validate_strategy",
    "put_update_strategy",
]
