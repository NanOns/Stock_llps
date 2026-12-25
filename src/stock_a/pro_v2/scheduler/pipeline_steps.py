"""WaveOrchestrator 下游计算流水线步骤（涨停/申万R03/D0-D2/Risk-Priority）。"""

from __future__ import annotations

from datetime import date
from typing import Any

import polars as pl

from stock_a.pro_v2.compute.limit_commonality_engine import (
    build_limit_events_and_coverage,
    compute_sector_limit_commonality_and_evolution,
    refresh_limit_events_maturity,
)
from stock_a.pro_v2.compute.risk_priority_engine import (
    run_d0_d1_d2_risk_priority_pipeline,
)
from stock_a.pro_v2.compute.sector_r03_engine import build_sector_r03_and_loo
from stock_a.pro_v2.lake.schemas import sanitize_df
from stock_a.pro_v2.scheduler.m4_materializer import (
    backfill_sector_daily_metrics_m4,
    materialize_m4_domain,
)


def run_limit_and_sector_pipeline(
    orch: Any,
    *,
    price_features_df: pl.DataFrame,
    cross_section_df: pl.DataFrame,
    extended_cs_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    sw_members_df: pl.DataFrame,
    stk_limit_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    as_of_date: date,
    prior_baskets_df: pl.DataFrame | None,
    prior_unmatured_events_df: pl.DataFrame | None = None,
    prior_touched_full_events_df: pl.DataFrame | None = None,
    prior_d1_anchors_df: pl.DataFrame | None = None,
    prior_d2_states_df: pl.DataFrame | None = None,
    prior_cross_section_df: pl.DataFrame | None = None,
    target_dates: list[date] | None,
    daily_df: pl.DataFrame | None = None,
    daily_basic_df: pl.DataFrame | None = None,
    warmup_start: date | None = None,
    include_empty_m4: bool = False,
    include_empty_full_history_details: bool = False,
    top_inst_tier_status: str = "READY",
    source_ready_flags: dict[str, bool] | None = None,
    top_inst_missing_dates: set[date] | None = None,
    ready_dates_by_source: dict[str, set[date]] | None = None,
    hk_closed_dates: set[date] | None = None,
) -> tuple[
    pl.DataFrame,
    pl.DataFrame,
    pl.DataFrame,
    pl.DataFrame,
    pl.DataFrame,
    pl.DataFrame,
    pl.DataFrame,
    pl.DataFrame,
    pl.DataFrame,
    dict[str, pl.DataFrame],
]:
    """统一执行工作项 10-25：涨停/共性/R03/LOO + D0/D1/D2/风险/Priority/Radar/Near-Miss + M4全域物化，并回填日截面。"""
    daily_states, limit_events, limit_cov = build_limit_events_and_coverage(
        price_features_df=price_features_df,
        stock_basic_df=stock_basic_df,
        trade_cal_df=trade_cal_df,
        cross_section_df=extended_cs_df,
        stk_limit_df=stk_limit_df,
        regime_calendar=orch.config.regime_calendar,
        as_of_date=as_of_date,
    )
    comm_df = compute_sector_limit_commonality_and_evolution(
        daily_limit_states_df=daily_states,
        limit_events_df=limit_events,
        limit_board_coverage_df=limit_cov,
        stock_basic_df=stock_basic_df,
        cross_section_df=extended_cs_df,
        sw_members_df=sw_members_df,
        trade_cal_df=trade_cal_df,
    )
    sector_metrics, r03_baskets, stock_loo = build_sector_r03_and_loo(
        price_features_df=price_features_df,
        cross_section_df=extended_cs_df,
        sw_members_df=sw_members_df,
        trade_cal_df=trade_cal_df,
        limit_commonality_df=comm_df,
        prior_baskets_df=prior_baskets_df,
        target_dates=target_dates,
    )

    # 回填 daily_cross_section 的涨跌停价与 LOO 字段
    cs = cross_section_df
    if not cs.is_empty():
        if not daily_states.is_empty():
            lim_cols = daily_states.select(
                [
                    pl.col("trade_date"),
                    pl.col("ts_code").cast(pl.String),
                    pl.col("up_limit").alias("_up_limit"),
                    pl.col("down_limit").alias("_down_limit"),
                ]
            )
            cs = (
                cs.with_columns(pl.col("ts_code").cast(pl.String))
                .join(lim_cols, on=["trade_date", "ts_code"], how="left")
                .with_columns(
                    [
                        pl.coalesce(["_up_limit", "up_limit"]).alias("up_limit"),
                        pl.coalesce(["_down_limit", "down_limit"]).alias("down_limit"),
                    ]
                )
                .drop(["_up_limit", "_down_limit"])
            )
        if not stock_loo.is_empty():
            loo_cols = stock_loo.select(
                [
                    pl.col("trade_date"),
                    pl.col("ts_code").cast(pl.String),
                    pl.col("sw_l2_loo_confirmed_raw").alias("_loo_conf"),
                    pl.col("r03_support_sector_code").alias("_r03_sec"),
                    pl.col("r03_support_level").alias("_r03_lvl"),
                    pl.col("r03_loo_qual_tier").alias("_r03_tier"),
                ]
            )
            cs = (
                cs.with_columns(pl.col("ts_code").cast(pl.String))
                .join(loo_cols, on=["trade_date", "ts_code"], how="left")
                .with_columns(
                    [
                        pl.coalesce(["_loo_conf", "sw_l2_loo_confirmed_raw"]).alias(
                            "sw_l2_loo_confirmed_raw"
                        ),
                        pl.coalesce(["_r03_sec", "r03_support_sector_code"]).alias(
                            "r03_support_sector_code"
                        ),
                        pl.coalesce(["_r03_lvl", "r03_support_level"]).alias(
                            "r03_support_level"
                        ),
                        pl.coalesce(["_r03_tier", "r03_loo_qual_tier"]).alias(
                            "r03_loo_qual_tier"
                        ),
                    ]
                )
                .drop(["_loo_conf", "_r03_sec", "_r03_lvl", "_r03_tier"])
            )
        cs = sanitize_df(cs, "daily_cross_section")

    # 串接工作项 15-18：D0 -> D1 -> D2 -> 五维风险/Priority/Radar(含板块)/Near-Miss，并回填日截面
    (
        cs,
        d1_anchors_df,
        d2_states_df,
        radar_events_df,
        near_miss_df,
    ) = run_d0_d1_d2_risk_priority_pipeline(
        price_features_df=price_features_df,
        cross_section_df=cs,
        extended_cs_df=extended_cs_df,
        daily_limit_states_df=daily_states,
        stock_loo_df=stock_loo,
        trade_cal_df=trade_cal_df,
        sector_metrics_df=sector_metrics,
        prior_d1_anchors_df=prior_d1_anchors_df,
        prior_d2_states_df=prior_d2_states_df,
        prior_cross_section_df=prior_cross_section_df,
        target_dates=target_dates,
    )

    full_cs_enriched = cs
    full_limit_events = limit_events
    full_limit_cov = limit_cov

    if target_dates is not None:
        t_list = list(target_dates)
        if not cs.is_empty():
            cs = sanitize_df(
                cs.filter(pl.col("trade_date").is_in(t_list)),
                "daily_cross_section",
            )
        if not d2_states_df.is_empty():
            d2_states_df = sanitize_df(
                d2_states_df.filter(pl.col("trade_date").is_in(t_list)),
                "d2_episode_state",
            )
        if not radar_events_df.is_empty():
            radar_events_df = sanitize_df(
                radar_events_df.filter(pl.col("trade_date").is_in(t_list)),
                "stock_radar_events",
            )
        if not near_miss_df.is_empty():
            near_miss_df = sanitize_df(
                near_miss_df.filter(pl.col("trade_date").is_in(t_list)),
                "stock_near_miss",
            )
        if not limit_events.is_empty():
            limit_events = sanitize_df(
                limit_events.filter(pl.col("trade_date").is_in(t_list)),
                "limit_events",
            )
        # 合并刷新后的历史未成熟涨停事件（仅补写新成熟期限，冻结出生事实），
        # 并用同日完整历史事件底表兜底保留跌停/炸板/已成熟事件，避免 UPSERT_DATES 整日抹除
        if (
            prior_unmatured_events_df is not None
            and not prior_unmatured_events_df.is_empty()
        ):
            refreshed_hist = refresh_limit_events_maturity(
                existing_events_df=prior_unmatured_events_df,
                price_features_df=price_features_df,
                trade_cal_df=trade_cal_df,
                as_of_date=as_of_date,
                dirty_dates=t_list,
                daily_limit_states_df=daily_states,
            )
            hist_parts: list[pl.DataFrame] = []
            if (
                prior_touched_full_events_df is not None
                and not prior_touched_full_events_df.is_empty()
            ):
                hist_parts.append(prior_touched_full_events_df)
            if not refreshed_hist.is_empty():
                hist_parts.append(refreshed_hist)
            if hist_parts:
                hist_parts.append(limit_events)
                limit_events = sanitize_df(
                    pl.concat(hist_parts, how="vertical_relaxed").unique(
                        subset=["trade_date", "ts_code"],
                        keep="last",
                        maintain_order=True,
                    ),
                    "limit_events",
                )
        if not limit_cov.is_empty():
            limit_cov = sanitize_df(
                limit_cov.filter(pl.col("trade_date").is_in(t_list)),
                "limit_board_coverage_day",
            )

    # 串接工作项 20-25：M4 全域流式物化（使用完整预热窗口计算温度计 250 日分位，按 target_dates 落盘）
    eff_warmup = warmup_start
    if eff_warmup is None:
        if (
            not price_features_df.is_empty()
            and "trade_date" in price_features_df.columns
        ):
            min_d = price_features_df["trade_date"].min()
            eff_warmup = min_d if isinstance(min_d, date) else as_of_date
        else:
            eff_warmup = as_of_date
    cs, m4_payloads = materialize_m4_domain(
        raw_root=orch.config.raw_root,
        price_features_df=price_features_df,
        full_cross_section_df=full_cs_enriched,
        target_cross_section_df=cs,
        full_limit_events_df=full_limit_events,
        full_limit_states_df=daily_states,
        full_limit_coverage_df=full_limit_cov,
        extended_cs_df=extended_cs_df,
        stock_basic_df=stock_basic_df,
        trade_cal_df=trade_cal_df,
        daily_df=daily_df if daily_df is not None else pl.DataFrame(),
        daily_basic_df=daily_basic_df,
        as_of_date=as_of_date,
        warmup_start=eff_warmup,
        target_dates=target_dates,
        include_empty_tables=include_empty_m4,
        include_empty_full_history_details=include_empty_full_history_details,
        top_inst_tier_status=top_inst_tier_status,
        source_ready_flags=source_ready_flags,
        top_inst_missing_dates=top_inst_missing_dates,
        ready_dates_by_source=ready_dates_by_source,
        hk_closed_dates=hk_closed_dates,
    )

    # P0-29：用已回填 M4 资金流与估值分位的正式研究池日截面回填 sector_daily_metrics
    sector_metrics = backfill_sector_daily_metrics_m4(sector_metrics, cs)

    return (
        cs,
        limit_events,
        limit_cov,
        sector_metrics,
        r03_baskets,
        d1_anchors_df,
        d2_states_df,
        radar_events_df,
        near_miss_df,
        m4_payloads,
    )
