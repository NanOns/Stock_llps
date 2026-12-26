"""Pro V2（V3.2 现代架构）线性 5 步纯向量化计算 DAG（TDD §5.1）。

无环 5 步拓扑：
- Step 1（上游提供或外部调用）：价格双管道 + BIT 5 年估值分位 + 横截面骨架 + 规范申万 PIT 映射；
- Step 2：涨停四态 + 连板 + 6 列 `limit_daily_status` + 19 列极轻 `limit_events` + 行业分制度涨停共性与演化；
- Step 3：申万 PIT 五分母 + L1/L2 全历史项目自定义 RRG + L3 基础指标（11 列恒 NULL）+ W1 `sector_price_strength`；
- Step 4：M4 向量化增量物化 + 双轨温度计全历史重算 + 个股资金/两融/五灯三正向回填 + 行业资金覆盖回填与 `sector_strength_score` 结算；
- Step 5：五维量价风控灯 + 四维连续评分 + W1 固定基础榜 + 次晨 W3 四维全齐主榜。

另提供 `run_step4_and_step5_from_parent` 支持 W2/W4/W3 局部重算直接从父快照直读 Step 1–3 表，
严禁依赖已释放内存变量。
"""

from __future__ import annotations

import gc
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from stock_a.pro_v2.compute._common import (
    SwPitMembershipResult,
    resolve_sw_pit_membership,
)
from stock_a.pro_v2.compute.limit_commonality_engine import (
    build_limit_events_and_coverage,
    compute_sector_limit_commonality_and_evolution,
    extract_limit_daily_status,
)
from stock_a.pro_v2.compute.rolling_percentiles import (
    VALUATION_WINDOW_ACTUAL,
    compute_valuation_pct5y_df,
    compute_valuation_pct5y_single_date_streaming,
)
from stock_a.pro_v2.compute.scoring_engine import compute_cross_section_scores
from stock_a.pro_v2.compute.sector_rrg_engine import (
    compute_sector_daily_metrics,
    compute_sector_daily_metrics_incremental,
)
from stock_a.pro_v2.compute.thermometer_engine import compute_daily_market_aggregates
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df
from stock_a.pro_v2.scheduler.m4_materializer import (
    backfill_sector_daily_metrics_m4,
    materialize_m4_domain,
    read_raw_domain,
)


@dataclass(frozen=True)
class V3PipelineOutputs:
    """V3.2 线性 5 步 DAG 的强类型规范产出集合（零 5 张退役旧表）。"""

    daily_cross_section: pl.DataFrame
    limit_events: pl.DataFrame
    limit_daily_status: pl.DataFrame
    limit_board_coverage_day: pl.DataFrame
    sector_daily_metrics: pl.DataFrame
    m4_payloads: dict[str, pl.DataFrame]


def _read_snapshot_table_for_dates(
    snapshot_dir: Path,
    table_name: str,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    columns: Sequence[str] | None = None,
) -> pl.DataFrame:
    """从父快照安全读取指定表（R2-P0-07 同步兼容单文件 <table>.parquet 与年分区目录），供 W2/W4/W3 局部重算复用 Step 1–3 表。"""
    files: list[Path] = []
    tdir = snapshot_dir / table_name
    if tdir.is_dir():
        files = sorted(tdir.glob("year=*/part.parquet"))
        if not files:
            single = tdir / "part.parquet"
            if single.is_file():
                files = [single]
    if not files:
        single_pq = snapshot_dir / f"{table_name}.parquet"
        if single_pq.is_file():
            files = [single_pq]
    if not files:
        return create_empty_polars_df(table_name)

    selected: list[Path] = []
    for p in files:
        y_tag = p.parent.name
        if y_tag.startswith("year="):
            try:
                y_num = int(y_tag[5:])
                if start_date is not None and y_num < start_date.year:
                    continue
                if end_date is not None and y_num > end_date.year:
                    continue
            except ValueError:
                pass
        selected.append(p)
    if not selected:
        return create_empty_polars_df(table_name)

    frames: list[pl.DataFrame] = []
    for p in selected:
        if columns is not None:
            lf = pl.scan_parquet(p, hive_partitioning=False)
            avail = set(lf.collect_schema().names())
            keep = [c for c in columns if c in avail]
            if not keep:
                continue
            lf = lf.select(keep)
            if "trade_date" in keep:
                if start_date is not None:
                    lf = lf.filter(pl.col("trade_date") >= start_date)
                if end_date is not None:
                    lf = lf.filter(pl.col("trade_date") <= end_date)
            f_df = lf.collect()
        else:
            f_df = pl.read_parquet(p)
            if "trade_date" in f_df.columns:
                if start_date is not None:
                    f_df = f_df.filter(pl.col("trade_date") >= start_date)
                if end_date is not None:
                    f_df = f_df.filter(pl.col("trade_date") <= end_date)
        if not f_df.is_empty():
            frames.append(f_df)
    if not frames:
        return create_empty_polars_df(table_name)
    return pl.concat(frames, how="vertical_relaxed")


def _compute_streaming_parent_daily_aggregates(
    *,
    parent_snapshot_dir: Path,
    trade_cal_df: pl.DataFrame,
    as_of_date: date,
) -> tuple[dict[date, dict[str, Any]], list[date]]:
    """按年流式聚合父快照极窄列计算每日市场温度计聚合基数（域2 P1-1：严禁全表同驻 4 张 825 万行宽表）。"""
    cs_dir = parent_snapshot_dir / "daily_cross_section"
    yr_files = sorted(cs_dir.glob("year=*/part.parquet")) if cs_dir.is_dir() else []
    years: list[int] = []
    for p in yr_files:
        tag = p.parent.name
        if tag.startswith("year=") and tag[5:].isdigit():
            yv = int(tag[5:])
            if 1990 <= yv <= as_of_date.year:
                years.append(yv)
    years = sorted(set(years))
    if not years:
        return {}, []

    cal_sse = trade_cal_df
    if "exchange" in cal_sse.columns:
        sse_sub = cal_sse.filter(
            pl.col("exchange").is_null()
            | (
                pl.col("exchange").cast(pl.String, strict=False).str.to_uppercase()
                == "SSE"
            )
        )
        if not sse_sub.is_empty():
            cal_sse = sse_sub
    all_open_dates = (
        cal_sse.filter(pl.col("is_open") == 1)
        .select(pl.col("trade_date").cast(pl.Date))
        .unique()
        .sort("trade_date")["trade_date"]
        .to_list()
    )

    cs_narrow_cols = (
        "trade_date",
        "ts_code",
        "bar_state",
        "is_research_universe",
        "is_bj",
        "is_delisting_period",
        "pct_chg",
        "raw_amount",
        "amount_ratio20",
    )
    pf_narrow_cols = ("trade_date", "ts_code", "bar_state", "amount_ratio20")

    lc_full = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "limit_board_coverage_day",
        end_date=as_of_date,
    )
    all_agg: dict[date, dict[str, Any]] = {}
    observed_dates: list[date] = []
    prev_tail_cs: pl.DataFrame | None = None
    prev_tail_dates: list[date] = []

    for yr in years:
        y_start = date(yr, 1, 1)
        y_end = min(date(yr, 12, 31), as_of_date)
        cs_yr = _read_snapshot_table_for_dates(
            parent_snapshot_dir,
            "daily_cross_section",
            start_date=y_start,
            end_date=y_end,
            columns=cs_narrow_cols,
        )
        if cs_yr.is_empty():
            continue
        yr_min_d = cs_yr["trade_date"].min()
        yr_max_d = cs_yr["trade_date"].max()
        if not isinstance(yr_min_d, date) or not isinstance(yr_max_d, date):
            continue
        yr_open_dates = [
            d for d in all_open_dates if yr_min_d <= d <= min(yr_max_d, as_of_date)
        ]
        if not yr_open_dates:
            yr_open_dates = sorted(cs_yr["trade_date"].unique().to_list())
        observed_dates.extend(yr_open_dates)

        pf_yr = _read_snapshot_table_for_dates(
            parent_snapshot_dir,
            "price_features_by_sym",
            start_date=y_start,
            end_date=y_end,
            columns=pf_narrow_cols,
        )
        lds_yr = _read_snapshot_table_for_dates(
            parent_snapshot_dir,
            "limit_daily_status",
            start_date=y_start,
            end_date=y_end,
        )
        le_yr = _read_snapshot_table_for_dates(
            parent_snapshot_dir,
            "limit_events",
            start_date=y_start,
            end_date=y_end,
        )
        lc_yr = (
            lc_full.filter(
                (pl.col("trade_date") >= y_start) & (pl.col("trade_date") <= y_end)
            )
            if not lc_full.is_empty()
            else lc_full
        )

        if prev_tail_cs is not None and not prev_tail_cs.is_empty():
            cs_in = pl.concat([prev_tail_cs, cs_yr], how="diagonal_relaxed")
            open_in = prev_tail_dates + yr_open_dates
        else:
            cs_in = cs_yr
            open_in = yr_open_dates

        yr_agg = compute_daily_market_aggregates(
            daily_cross_section_df=cs_in,
            limit_events_df=le_yr if not le_yr.is_empty() else None,
            daily_limit_states_df=lds_yr if not lds_yr.is_empty() else None,
            limit_board_coverage_df=lc_yr if not lc_yr.is_empty() else None,
            price_features_df=pf_yr if not pf_yr.is_empty() else None,
            open_trade_dates=open_in,
        )
        for td_y in yr_open_dates:
            if td_y in yr_agg:
                all_agg[td_y] = yr_agg[td_y]

        last3 = yr_open_dates[-3:]
        prev_tail_dates = list(last3)
        prev_tail_cs = cs_yr.filter(pl.col("trade_date").is_in(last3))
        del cs_yr, pf_yr, lds_yr, le_yr, lc_yr, cs_in
        gc.collect()

    return all_agg, sorted(set(observed_dates))


def _resolve_wave_ready_dates(
    ready_dates_by_source: dict[str, set[date]] | None,
    source_name: str,
) -> set[date] | None:
    if ready_dates_by_source is None:
        return None
    if source_name not in ready_dates_by_source:
        return None
    return set(ready_dates_by_source[source_name])


def run_v3_linear_dag_pipeline(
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
    sw_classify_df: pl.DataFrame | None = None,
    index_daily_df: pl.DataFrame | None = None,
    sw_pit_result: SwPitMembershipResult | None = None,
    target_dates: list[date] | None = None,
    daily_df: pl.DataFrame | None = None,
    daily_basic_df: pl.DataFrame | None = None,
    warmup_start: date | None = None,
    include_empty_m4: bool = False,
    include_empty_full_history_details: bool = False,
    top_inst_tier_status: str = "READY",
    source_ready_flags: dict[str, bool] | None = None,
    top_inst_missing_dates: set[date] | None = None,
    ready_dates_by_source: dict[str, set[date]] | None = None,
    failed_dates_by_source: dict[str, set[date]] | None = None,
    hk_closed_dates: set[date] | None = None,
    changed_w4_symbols: set[str] | None = None,
    changed_w4_symbols_by_table: dict[str, set[str] | None] | None = None,
    parent_snapshot_dir: Path | None = None,
    thermometer_full_history: bool = True,
    thermometer_hist_cs_df: pl.DataFrame | None = None,
    thermometer_hist_pf_df: pl.DataFrame | None = None,
    thermometer_hist_limit_events_df: pl.DataFrame | None = None,
    thermometer_hist_limit_states_df: pl.DataFrame | None = None,
    thermometer_hist_limit_cov_df: pl.DataFrame | None = None,
    sector_hist_cs_df: pl.DataFrame | None = None,
    sector_hist_pf_df: pl.DataFrame | None = None,
    parent_sector_metrics_df: pl.DataFrame | None = None,
    parent_thermometer_df: pl.DataFrame | None = None,
    thermometer_recompute_from_date: date | None = None,
    w4_table_modes_out: dict[str, str] | None = None,
) -> V3PipelineOutputs:
    """执行 V3.2 线性 5 步纯向量化计算 DAG（Step 2 → Step 3 → Step 4 → Step 5，消费 Step 1 产物）。

    特点：
    - 彻底移除 7 个退役旧模块与 5 张退役旧表（零 `d0/d1/d2/r03/radar/near_miss`）；
    - 新增 6 列 `limit_daily_status` 与 19 列极轻 `limit_events`（取消跨年远期回写）；
    - L1/L2 RRG 与市场温度计支持叠加父快照轻量历史行从权威起点直推，消除任何截窗尾差；
    - Step 5 严格遵守 W1 17:20 基础榜锁死与次晨 W3 `margin_detail` 闸门。
    """
    raw_root: Path = orch.config.raw_root
    eff_index_daily = (
        index_daily_df
        if index_daily_df is not None
        else read_raw_domain(
            raw_root, "index_daily", date_col="trade_date", end_date=as_of_date
        )
    )

    # 若上游未透传规范申万 PIT 映射，统一由 _common.resolve_sw_pit_membership 计算一次供 Step 2/3 共用
    eff_sw_pit = sw_pit_result
    if eff_sw_pit is None and not extended_cs_df.is_empty():
        eff_sw_pit = resolve_sw_pit_membership(
            extended_cs_df.select(["trade_date", "ts_code"]),
            sw_members_df,
            open_end_date=orch.config.regime_calendar.open_end_date,
        )

    # =========================================================================
    # Step 2：涨停四态 + 连板 + 6 列 limit_daily_status + 19 列 limit_events + 行业共性
    # =========================================================================
    daily_states, limit_events, limit_cov = build_limit_events_and_coverage(
        price_features_df=price_features_df,
        stock_basic_df=stock_basic_df,
        trade_cal_df=trade_cal_df,
        cross_section_df=extended_cs_df,
        stk_limit_df=stk_limit_df,
        regime_calendar=orch.config.regime_calendar,
        as_of_date=as_of_date,
    )
    limit_daily_status_full = extract_limit_daily_status(daily_states)

    # R2-P2-10：截窗增量时从父快照 sector_daily_metrics 读取截窗首日前一个官方交易日的行业演化连板状态，
    # 衔接传入 prior_streak_map 以消除大行业 evolution_streak_days 退化为 NULL
    prior_streak_map: (
        dict[tuple[str, str], tuple[date, int | None, int | None]] | None
    ) = None
    if parent_snapshot_dir is not None and not daily_states.is_empty():
        ds_min_d = daily_states["trade_date"].min()
        if isinstance(ds_min_d, date):
            open_list_p = (
                trade_cal_df.filter(
                    (pl.col("is_open") == 1)
                    & (
                        pl.col("exchange").is_null()
                        | (
                            pl.col("exchange")
                            .cast(pl.String, strict=False)
                            .str.to_uppercase()
                            == "SSE"
                        )
                    )
                )["trade_date"]
                .drop_nulls()
                .unique()
                .sort()
                .to_list()
                if (
                    trade_cal_df is not None
                    and not trade_cal_df.is_empty()
                    and "trade_date" in trade_cal_df.columns
                )
                else []
            )
            prev_ds_dates = [
                d for d in open_list_p if isinstance(d, date) and d < ds_min_d
            ]
            if prev_ds_dates:
                prev_ds_d = prev_ds_dates[-1]
                sec_dir = parent_snapshot_dir / "sector_daily_metrics"
                sec_files: list[Path] = []
                if sec_dir.is_dir():
                    sec_files = sorted(
                        sec_dir.glob(f"year={prev_ds_d.year}/part.parquet")
                    )
                    if not sec_files and (sec_dir / "part.parquet").is_file():
                        sec_files = [sec_dir / "part.parquet"]
                elif (parent_snapshot_dir / "sector_daily_metrics.parquet").is_file():
                    sec_files = [parent_snapshot_dir / "sector_daily_metrics.parquet"]
                if sec_files:
                    p_sec = (
                        pl.scan_parquet(sec_files, hive_partitioning=False)
                        .filter(pl.col("trade_date").cast(pl.Date) == prev_ds_d)
                        .select(
                            [
                                pl.col("sector_level").cast(pl.String),
                                pl.col("sector_code").cast(pl.String),
                                pl.col("trade_date").cast(pl.Date),
                                pl.col("evolution_streak_days").cast(pl.Int32),
                                pl.col("evolution_streak_days_ex_st").cast(pl.Int32),
                            ]
                        )
                        .collect()
                    )
                    if not p_sec.is_empty():
                        prior_streak_map = {
                            (str(lvl_v), str(sc_v)): (
                                td_v,
                                int(st_v) if st_v is not None else None,
                                int(st_ex_v) if st_ex_v is not None else None,
                            )
                            for lvl_v, sc_v, td_v, st_v, st_ex_v in p_sec.iter_rows()
                        }

    comm_df = compute_sector_limit_commonality_and_evolution(
        daily_limit_states_df=daily_states,
        limit_events_df=limit_events,
        limit_board_coverage_df=limit_cov,
        stock_basic_df=stock_basic_df,
        cross_section_df=extended_cs_df,
        sw_members_df=sw_members_df,
        trade_cal_df=trade_cal_df,
        sw_pit_result=eff_sw_pit,
        prior_streak_map=prior_streak_map,
    )

    # 将当日涨跌停价写回 daily_cross_section（直接覆盖，不靠 coalesce 留脏旧值）
    cs_full = cross_section_df
    if not cs_full.is_empty() and not daily_states.is_empty():
        lim_px = daily_states.select(
            [
                pl.col("trade_date").cast(pl.Date),
                pl.col("ts_code").cast(pl.String),
                pl.col("up_limit").cast(pl.Float64).alias("_up_limit"),
                pl.col("down_limit").cast(pl.Float64).alias("_down_limit"),
            ]
        ).unique(subset=["trade_date", "ts_code"], keep="last")
        cs_full = (
            cs_full.with_columns(
                [
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("ts_code").cast(pl.String),
                ]
            )
            .join(lim_px, on=["trade_date", "ts_code"], how="left")
            .with_columns(
                [
                    pl.col("_up_limit").alias("up_limit"),
                    pl.col("_down_limit").alias("down_limit"),
                ]
            )
            .drop(["_up_limit", "_down_limit"])
        )

    # =========================================================================
    # Step 3：申万 PIT 五分母 + L1/L2 全历史自定义 RRG + L3 基础指标（11 列恒 NULL）
    # =========================================================================
    # R2-P1-11：日更模式优先消费父快照 ~24.7 万行 L1/L2 行业历史直推 RRG，彻底废除重载 825 万行个股宽表！
    if parent_sector_metrics_df is not None and not parent_sector_metrics_df.is_empty():
        rrg_new_min = (
            min(target_dates)
            if target_dates
            else (
                extended_cs_df["trade_date"].min()
                if not extended_cs_df.is_empty()
                else None
            )
        )
        if isinstance(rrg_new_min, date):
            rrg_cs_new = extended_cs_df.filter(pl.col("trade_date") >= rrg_new_min)
            rrg_pf_new = (
                price_features_df.filter(pl.col("trade_date") >= rrg_new_min)
                if not price_features_df.is_empty()
                else price_features_df
            )
            rrg_sw_pit_new = (
                SwPitMembershipResult(
                    resolved_df=eff_sw_pit.resolved_df.filter(
                        pl.col("trade_date") >= rrg_new_min
                    ),
                    conflicts_df=eff_sw_pit.conflicts_df.filter(
                        pl.col("trade_date") >= rrg_new_min
                    ),
                )
                if eff_sw_pit is not None
                else None
            )
        else:
            rrg_cs_new = extended_cs_df
            rrg_pf_new = price_features_df
            rrg_sw_pit_new = eff_sw_pit

        def _load_missing_hist_cs(miss_dates: list[date]) -> pl.DataFrame:
            if parent_snapshot_dir is None or not miss_dates:
                return pl.DataFrame()
            d_min = min(miss_dates)
            d_max = max(miss_dates)
            df_m = _read_snapshot_table_for_dates(
                parent_snapshot_dir,
                "daily_cross_section",
                start_date=d_min,
                end_date=d_max,
            )
            if df_m.is_empty():
                return df_m
            keep = [
                c
                for c in (
                    "trade_date",
                    "ts_code",
                    "bar_state",
                    "is_research_universe",
                    "is_bj",
                    "pct_chg",
                    "raw_amount",
                )
                if c in df_m.columns
            ]
            return df_m.select(keep).filter(pl.col("trade_date").is_in(miss_dates))

        sector_metrics_full = compute_sector_daily_metrics_incremental(
            parent_sector_metrics_df=parent_sector_metrics_df,
            cross_section_df=rrg_cs_new,
            price_features_df=rrg_pf_new,
            sw_members_df=sw_members_df,
            sw_classify_df=sw_classify_df,
            trade_cal_df=trade_cal_df,
            index_daily_df=eff_index_daily,
            limit_commonality_df=comm_df,
            sw_pit_result=rrg_sw_pit_new,
            open_end_date=orch.config.regime_calendar.open_end_date,
            target_dates=target_dates,
            missing_hist_cs_loader=(
                _load_missing_hist_cs if parent_snapshot_dir is not None else None
            ),
        )
    else:
        rrg_cs_in = extended_cs_df
        rrg_pf_in = price_features_df
        rrg_sw_pit = eff_sw_pit
        if sector_hist_cs_df is not None and not sector_hist_cs_df.is_empty():
            cur_min_d = (
                extended_cs_df["trade_date"].min()
                if not extended_cs_df.is_empty()
                else None
            )
            hist_part = (
                sector_hist_cs_df.filter(pl.col("trade_date") < cur_min_d)
                if isinstance(cur_min_d, date)
                else sector_hist_cs_df
            )
            if not hist_part.is_empty():
                rrg_cs_in = pl.concat(
                    [hist_part, extended_cs_df], how="diagonal_relaxed"
                )
                rrg_sw_pit = None  # 合并历史后重新解析完整时间跨度 PIT 成员
        if sector_hist_pf_df is not None and not sector_hist_pf_df.is_empty():
            cur_pf_min = (
                price_features_df["trade_date"].min()
                if not price_features_df.is_empty()
                else None
            )
            hist_pf = (
                sector_hist_pf_df.filter(pl.col("trade_date") < cur_pf_min)
                if isinstance(cur_pf_min, date)
                else sector_hist_pf_df
            )
            if not hist_pf.is_empty():
                rrg_pf_in = pl.concat(
                    [hist_pf, price_features_df], how="diagonal_relaxed"
                )

        sector_metrics_full = compute_sector_daily_metrics(
            cross_section_df=rrg_cs_in,
            price_features_df=rrg_pf_in,
            sw_members_df=sw_members_df,
            sw_classify_df=sw_classify_df,
            trade_cal_df=trade_cal_df,
            index_daily_df=eff_index_daily,
            limit_commonality_df=comm_df,
            sw_pit_result=rrg_sw_pit,
            open_end_date=orch.config.regime_calendar.open_end_date,
        )

    # 按 target_dates 切片本轮需落盘的增量集
    if target_dates is not None:
        t_list = sorted(target_dates)
        cs_target = (
            cs_full.filter(pl.col("trade_date").is_in(t_list))
            if not cs_full.is_empty()
            else cs_full
        )
        limit_events_out = (
            sanitize_df(
                limit_events.filter(pl.col("trade_date").is_in(t_list)),
                "limit_events",
            )
            if not limit_events.is_empty()
            else create_empty_polars_df("limit_events")
        )
        limit_daily_status_out = (
            sanitize_df(
                limit_daily_status_full.filter(pl.col("trade_date").is_in(t_list)),
                "limit_daily_status",
            )
            if not limit_daily_status_full.is_empty()
            else create_empty_polars_df("limit_daily_status")
        )
        limit_cov_out = (
            sanitize_df(
                limit_cov.filter(pl.col("trade_date").is_in(t_list)),
                "limit_board_coverage_day",
            )
            if not limit_cov.is_empty()
            else create_empty_polars_df("limit_board_coverage_day")
        )
        sector_metrics_target = (
            sector_metrics_full.filter(pl.col("trade_date").is_in(t_list))
            if not sector_metrics_full.is_empty()
            else sector_metrics_full
        )
    else:
        cs_target = cs_full
        limit_events_out = sanitize_df(limit_events, "limit_events")
        limit_daily_status_out = sanitize_df(
            limit_daily_status_full, "limit_daily_status"
        )
        limit_cov_out = sanitize_df(limit_cov, "limit_board_coverage_day")
        sector_metrics_target = sector_metrics_full

    # =========================================================================
    # Step 4：M4 向量化增量物化 + 双轨温度计全历史重算 + 行业资金覆盖回填
    # =========================================================================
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

    # 温度计全历史直推拼接（若上游传入父快照更早历史日聚合行）
    def _concat_before(
        hist_df: pl.DataFrame | None, cur_df: pl.DataFrame
    ) -> pl.DataFrame:
        if hist_df is None or hist_df.is_empty():
            return cur_df
        if cur_df.is_empty():
            return hist_df
        min_cur = cur_df["trade_date"].min()
        if isinstance(min_cur, date):
            h_f = hist_df.filter(pl.col("trade_date") < min_cur)
            if not h_f.is_empty():
                return pl.concat([h_f, cur_df], how="diagonal_relaxed")
        return cur_df

    thermo_cs_in = _concat_before(thermometer_hist_cs_df, cs_full)
    thermo_pf_in = _concat_before(thermometer_hist_pf_df, price_features_df)
    thermo_le_in = _concat_before(thermometer_hist_limit_events_df, limit_events)
    thermo_ls_in = _concat_before(thermometer_hist_limit_states_df, daily_states)
    thermo_lc_in = _concat_before(thermometer_hist_limit_cov_df, limit_cov)

    cs_after_m4, m4_payloads = materialize_m4_domain(
        raw_root=raw_root,
        price_features_df=thermo_pf_in,
        full_cross_section_df=thermo_cs_in,
        target_cross_section_df=cs_target,
        full_limit_events_df=thermo_le_in,
        full_limit_states_df=thermo_ls_in,
        full_limit_coverage_df=thermo_lc_in,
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
        failed_dates_by_source=failed_dates_by_source,
        hk_closed_dates=hk_closed_dates,
        changed_w4_symbols=changed_w4_symbols,
        changed_w4_symbols_by_table=changed_w4_symbols_by_table,
        parent_snapshot_dir=parent_snapshot_dir,
        thermometer_full_history=thermometer_full_history,
        parent_thermometer_df=parent_thermometer_df,
        thermometer_recompute_from_date=thermometer_recompute_from_date,
        w4_table_modes_out=w4_table_modes_out,
    )

    mf_failed_dates = (
        failed_dates_by_source.get("moneyflow") if failed_dates_by_source else None
    )
    sector_metrics_out = backfill_sector_daily_metrics_m4(
        sector_metrics_target,
        cs_after_m4,
        moneyflow_failed_dates=mf_failed_dates,
    )

    # =========================================================================
    # Step 5：五维量价风控灯 + 四维连续评分 + W1 固定基础榜 + W3 全维主榜
    # =========================================================================
    fe_for_scoring = m4_payloads.get("symbol_details/forecast_express")
    if fe_for_scoring is None and parent_snapshot_dir is not None:
        fe_for_scoring = _read_snapshot_table_for_dates(
            parent_snapshot_dir, "symbol_details/forecast_express"
        )

    w2_ready_dates = _resolve_wave_ready_dates(ready_dates_by_source, "moneyflow")
    w3_ready_dates = _resolve_wave_ready_dates(ready_dates_by_source, "margin_detail")

    cs_scored = compute_cross_section_scores(
        cross_section_df=cs_after_m4,
        price_features_df=price_features_df,
        limit_daily_status_df=limit_daily_status_full,
        sector_metrics_df=sector_metrics_out,
        forecast_express_df=fe_for_scoring,
        w2_ready_dates=w2_ready_dates,
        w3_ready_dates=w3_ready_dates,
        target_dates=set(target_dates) if target_dates is not None else None,
    )

    return V3PipelineOutputs(
        daily_cross_section=cs_scored,
        limit_events=limit_events_out,
        limit_daily_status=limit_daily_status_out,
        limit_board_coverage_day=limit_cov_out,
        sector_daily_metrics=sector_metrics_out,
        m4_payloads=m4_payloads,
    )


def run_step4_and_step5_from_parent(
    orch: Any,
    *,
    parent_snapshot_dir: Path,
    target_dates: list[date],
    as_of_date: date,
    stock_basic_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    daily_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None = None,
    top_inst_tier_status: str = "READY",
    source_ready_flags: dict[str, bool] | None = None,
    top_inst_missing_dates: set[date] | None = None,
    ready_dates_by_source: dict[str, set[date]] | None = None,
    failed_dates_by_source: dict[str, set[date]] | None = None,
    hk_closed_dates: set[date] | None = None,
    changed_w4_symbols: set[str] | None = None,
    changed_w4_symbols_by_table: dict[str, set[str] | None] | None = None,
    rebuild_thermometer_full: bool = False,
    w4_table_modes_out: dict[str, str] | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame, dict[str, pl.DataFrame]]:
    """W2/W4/W3 局部重算入口（TDD §5.1 契约）：直接从父快照直读 Step 1–3 表并执行 Step 4–5。

    严禁依赖已释放内存变量；返回 `(daily_cross_section, sector_daily_metrics, m4_payloads)`。
    """
    if not target_dates:
        return (
            create_empty_polars_df("daily_cross_section"),
            create_empty_polars_df("sector_daily_metrics"),
            {},
        )
    ordered_targets = sorted(set(target_dates))
    t_min = ordered_targets[0]
    t_max = ordered_targets[-1]

    # R3-P1-15：当目标日跨度 >180 天（如补早年单日 margin/hsgt）时，按不连续区间分窗读并去重合并，严禁整段加载 5 年 5 张宽表！
    def _read_table_for_target_windows(tbl_name: str) -> pl.DataFrame:
        if (t_max - t_min).days <= 180 or len(ordered_targets) > 120:
            return _read_snapshot_table_for_dates(
                parent_snapshot_dir,
                tbl_name,
                start_date=t_min - timedelta(days=120),
                end_date=as_of_date,
            )
        # 合并相距 <=120 天的目标日为连续读窗（确保每目标日均有完整 120 日前窗）
        windows: list[tuple[date, date]] = []
        for d_cur in ordered_targets:
            ws = d_cur - timedelta(days=120)
            we = d_cur
            if windows and ws <= windows[-1][1]:
                windows[-1] = (windows[-1][0], max(windows[-1][1], we))
            else:
                windows.append((ws, we))
        parts: list[pl.DataFrame] = []
        for ws, we in windows:
            p = _read_snapshot_table_for_dates(
                parent_snapshot_dir, tbl_name, start_date=ws, end_date=we
            )
            if not p.is_empty():
                parts.append(p)
        if not parts:
            return create_empty_polars_df(tbl_name)
        merged_p = pl.concat(parts, how="diagonal_relaxed")
        u_keys = [
            k
            for k in (
                "trade_date",
                "ts_code",
                "board_group",
                "sector_level",
                "sector_code",
            )
            if k in merged_p.columns
        ]
        return merged_p.unique(subset=u_keys, keep="last") if u_keys else merged_p

    pf_df = _read_table_for_target_windows("price_features_by_sym")
    cs_hist = _read_table_for_target_windows("daily_cross_section")
    lds_df = _read_table_for_target_windows("limit_daily_status")
    sec_df = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "sector_daily_metrics",
        start_date=t_min,
        end_date=t_max,
    ).filter(pl.col("trade_date").is_in(ordered_targets))
    le_df = _read_table_for_target_windows("limit_events")
    lc_df = _read_table_for_target_windows("limit_board_coverage_day")

    cs_target = cs_hist.filter(pl.col("trade_date").is_in(ordered_targets))
    eff_warmup = t_min - timedelta(days=60)

    # 域2 P1-1：rebuild_thermometer_full=True 时优先轻量复用父快照 market_thermometer（W1 未变），
    # 缺失父温度计时再按年流式聚合极窄列，彻底消除 825 万行宽表同驻 OOM 风险
    parent_thermo_df: pl.DataFrame | None = None
    precomputed_thermo_agg: dict[date, dict[str, Any]] | None = None
    thermo_open_override: list[date] | None = None
    if rebuild_thermometer_full:
        p_thermo_pq = parent_snapshot_dir / "market_thermometer.parquet"
        if p_thermo_pq.is_file():
            try:
                p_th = pl.read_parquet(p_thermo_pq)
                if not p_th.is_empty():
                    parent_thermo_df = p_th
            except Exception:
                parent_thermo_df = None
        if parent_thermo_df is None:
            precomputed_thermo_agg, thermo_open_override = (
                _compute_streaming_parent_daily_aggregates(
                    parent_snapshot_dir=parent_snapshot_dir,
                    trade_cal_df=trade_cal_df,
                    as_of_date=as_of_date,
                )
            )
            if not precomputed_thermo_agg:
                precomputed_thermo_agg = None
                thermo_open_override = None

    cs_after_m4, m4_payloads = materialize_m4_domain(
        raw_root=orch.config.raw_root,
        price_features_df=pf_df,
        full_cross_section_df=cs_hist,
        target_cross_section_df=cs_target,
        full_limit_events_df=le_df,
        full_limit_states_df=lds_df,
        full_limit_coverage_df=lc_df,
        extended_cs_df=cs_hist,
        stock_basic_df=stock_basic_df,
        trade_cal_df=trade_cal_df,
        daily_df=daily_df,
        daily_basic_df=daily_basic_df,
        as_of_date=as_of_date,
        warmup_start=eff_warmup,
        target_dates=ordered_targets,
        include_empty_tables=False,
        include_empty_full_history_details=False,
        top_inst_tier_status=top_inst_tier_status,
        source_ready_flags=source_ready_flags,
        top_inst_missing_dates=top_inst_missing_dates,
        ready_dates_by_source=ready_dates_by_source,
        failed_dates_by_source=failed_dates_by_source,
        hk_closed_dates=hk_closed_dates,
        changed_w4_symbols=changed_w4_symbols,
        changed_w4_symbols_by_table=changed_w4_symbols_by_table,
        parent_snapshot_dir=parent_snapshot_dir,
        thermometer_full_history=rebuild_thermometer_full,
        skip_thermometer=(not rebuild_thermometer_full),
        parent_thermometer_df=parent_thermo_df,
        thermometer_recompute_from_date=(
            t_min if parent_thermo_df is not None else None
        ),
        precomputed_daily_aggregates=precomputed_thermo_agg,
        thermometer_open_dates_override=thermo_open_override,
        w4_table_modes_out=w4_table_modes_out,
    )

    mf_failed_dates = (
        failed_dates_by_source.get("moneyflow") if failed_dates_by_source else None
    )
    sec_out = backfill_sector_daily_metrics_m4(
        sec_df, cs_after_m4, moneyflow_failed_dates=mf_failed_dates
    )

    fe_for_scoring = m4_payloads.get("symbol_details/forecast_express")
    if fe_for_scoring is None:
        fe_for_scoring = _read_snapshot_table_for_dates(
            parent_snapshot_dir, "symbol_details/forecast_express"
        )

    w2_ready_dates = _resolve_wave_ready_dates(ready_dates_by_source, "moneyflow")
    w3_ready_dates = _resolve_wave_ready_dates(ready_dates_by_source, "margin_detail")
    cs_scored = compute_cross_section_scores(
        cross_section_df=cs_after_m4,
        price_features_df=pf_df,
        limit_daily_status_df=lds_df,
        sector_metrics_df=sec_out,
        forecast_express_df=fe_for_scoring,
        w2_ready_dates=w2_ready_dates,
        w3_ready_dates=w3_ready_dates,
        target_dates=set(ordered_targets),
    )
    return cs_scored, sec_out, m4_payloads


def _parse_year_partition_num(part_path: Path) -> int | None:
    y_tag = part_path.parent.name
    if y_tag.startswith("year=") and y_tag[5:].isdigit():
        yv = int(y_tag[5:])
        return yv if yv > 0 else None
    return None


def _collect_yearly_parquet_map(root_dir: Path, max_year: int) -> dict[int, Path]:
    out: dict[int, Path] = {}
    if not root_dir.is_dir():
        return out
    for p in sorted(root_dir.glob("year=*/part.parquet")):
        yv = _parse_year_partition_num(p)
        if yv is not None and yv <= max_year:
            out[yv] = p
    return out


def _load_raw_sb_bounds(raw_root: Path) -> pl.DataFrame | None:
    sb_path = raw_root / "stock_basic.parquet"
    if not sb_path.is_file():
        return None
    try:
        sb_schema = pl.scan_parquet(sb_path).collect_schema().names()
        if "ts_code" not in sb_schema:
            return None
        return (
            pl.scan_parquet(sb_path)
            .select(
                [
                    pl.col("ts_code").cast(pl.String).alias("ts_code"),
                    (
                        pl.col("list_date").cast(pl.Date)
                        if "list_date" in sb_schema
                        else pl.lit(None, dtype=pl.Date)
                    ).alias("_sb_list_date"),
                    (
                        pl.col("delist_date").cast(pl.Date)
                        if "delist_date" in sb_schema
                        else pl.lit(None, dtype=pl.Date)
                    ).alias("_sb_delist_date"),
                ]
            )
            .unique(subset=["ts_code"], keep="last")
            .collect()
        )
    except Exception:
        return None


def _load_open_trade_dates_df(
    *,
    trade_cal_df: pl.DataFrame | None,
    raw_root: Path,
    prev_snap_dir: Path | None,
) -> pl.DataFrame | None:
    """加载完整历史官方开市会话集合（P0-06：原层估值补读严禁纳入官方休市日）。"""
    cal_src: pl.DataFrame | None = None
    if (
        trade_cal_df is not None
        and not trade_cal_df.is_empty()
        and {"trade_date", "is_open"}.issubset(set(trade_cal_df.columns))
    ):
        cal_src = trade_cal_df
    else:
        cand_paths: list[Path] = [raw_root / "trade_cal.parquet"]
        if prev_snap_dir is not None:
            cand_paths.append(prev_snap_dir / "dims" / "trade_cal.parquet")
        for cal_p in cand_paths:
            if not cal_p.is_file():
                continue
            try:
                lf_cal = pl.scan_parquet(cal_p)
                cal_cols = set(lf_cal.collect_schema().names())
                if not {"trade_date", "is_open"}.issubset(cal_cols):
                    continue
                sel = ["trade_date", "is_open"] + (
                    ["exchange"] if "exchange" in cal_cols else []
                )
                cal_loaded = lf_cal.select(sel).collect()
                if not cal_loaded.is_empty():
                    cal_src = cal_loaded
                    break
            except Exception:
                continue
    if cal_src is None:
        return None
    df_c = cal_src
    if "exchange" in df_c.columns:
        df_c = df_c.filter(
            pl.col("exchange").is_null()
            | (
                pl.col("exchange").cast(pl.String, strict=False).str.to_uppercase()
                == "SSE"
            )
        )
    return (
        df_c.filter(pl.col("is_open").cast(pl.Int64, strict=False) == 1)
        .select(pl.col("trade_date").cast(pl.Date))
        .drop_nulls()
        .unique()
    )


def _load_raw_valid_actual_year_for_syms(
    *,
    daily_path: Path,
    adj_path: Path | None,
    has_any_raw_adj: bool,
    sb_bounds_df: pl.DataFrame | None,
    sym_list: list[str],
    upper_date_exclusive: date,
    lower_date_inclusive: date | None = None,
    open_dates_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """从原层 raw/daily（及可选 raw/adj_factor、raw/stock_basic、官方开市日历）按证券日去重读取合法 ACTUAL 行。"""
    empty_st = pl.DataFrame(
        schema={"ts_code": pl.String, "trade_date": pl.Date, "bar_state": pl.String}
    )
    if not sym_list:
        return empty_st
    if has_any_raw_adj and adj_path is None:
        return empty_st
    if open_dates_df is not None and open_dates_df.is_empty():
        return empty_st

    d_names = set(
        pl.scan_parquet(daily_path, hive_partitioning=False).collect_schema().names()
    )
    if not {"ts_code", "trade_date"}.issubset(d_names):
        return empty_st
    has_ohlcv = {"open", "high", "low", "close", "vol"}.issubset(d_names)
    sel_cols = ["ts_code", "trade_date"] + (
        ["open", "high", "low", "close", "vol"] if has_ohlcv else []
    )
    lf_d = pl.scan_parquet(daily_path, hive_partitioning=False).select(sel_cols)
    d_cond = (pl.col("trade_date") < upper_date_exclusive) & (
        pl.col("ts_code").cast(pl.String).is_in(sym_list)
    )
    if lower_date_inclusive is not None:
        d_cond = (pl.col("trade_date") >= lower_date_inclusive) & d_cond
    d_df = lf_d.filter(d_cond).collect()
    if d_df.is_empty():
        return empty_st
    d_df = d_df.with_columns(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("trade_date").cast(pl.Date),
        ]
    ).unique(subset=["ts_code", "trade_date"], keep="last")
    if open_dates_df is not None:
        d_df = d_df.join(open_dates_df, on="trade_date", how="semi")
        if d_df.is_empty():
            return empty_st

    if has_ohlcv:
        d_df = d_df.with_columns(
            [
                pl.col(c).cast(pl.Float64)
                for c in ("open", "high", "low", "close", "vol")
            ]
        ).filter(
            pl.col("open").is_finite()
            & pl.col("high").is_finite()
            & pl.col("low").is_finite()
            & pl.col("close").is_finite()
            & (pl.col("open") > 0.0)
            & (pl.col("high") > 0.0)
            & (pl.col("low") > 0.0)
            & (pl.col("close") > 0.0)
            & (pl.col("low") <= pl.col("high"))
            & (pl.col("low") <= pl.col("open"))
            & (pl.col("low") <= pl.col("close"))
            & (pl.col("open") <= pl.col("high"))
            & (pl.col("close") <= pl.col("high"))
            & pl.col("vol").is_finite()
            & (pl.col("vol") > 0.0)
        )
        if d_df.is_empty():
            return empty_st

    if has_any_raw_adj and adj_path is not None:
        a_names = set(
            pl.scan_parquet(adj_path, hive_partitioning=False).collect_schema().names()
        )
        if not {"ts_code", "trade_date", "adj_factor"}.issubset(a_names):
            return empty_st
        a_cond = (pl.col("trade_date") < upper_date_exclusive) & (
            pl.col("ts_code").cast(pl.String).is_in(sym_list)
        )
        if lower_date_inclusive is not None:
            a_cond = (pl.col("trade_date") >= lower_date_inclusive) & a_cond
        a_df = (
            pl.scan_parquet(adj_path, hive_partitioning=False)
            .select(["ts_code", "trade_date", "adj_factor"])
            .filter(a_cond)
            .collect()
            .with_columns(
                [
                    pl.col("ts_code").cast(pl.String),
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("adj_factor").cast(pl.Float64),
                ]
            )
            .filter(pl.col("adj_factor").is_finite() & (pl.col("adj_factor") > 0.0))
            .unique(subset=["ts_code", "trade_date"], keep="last")
        )
        if a_df.is_empty():
            return empty_st
        d_df = d_df.join(a_df, on=["ts_code", "trade_date"], how="inner")
        if has_ohlcv and not d_df.is_empty():
            d_df = d_df.filter(
                (pl.col("open") * pl.col("adj_factor")).is_finite()
                & (pl.col("high") * pl.col("adj_factor")).is_finite()
                & (pl.col("low") * pl.col("adj_factor")).is_finite()
                & (pl.col("close") * pl.col("adj_factor")).is_finite()
            )
        if d_df.is_empty():
            return empty_st

    if sb_bounds_df is not None and not sb_bounds_df.is_empty():
        d_df = d_df.join(sb_bounds_df, on="ts_code", how="left").filter(
            (
                pl.col("_sb_list_date").is_null()
                | (pl.col("trade_date") >= pl.col("_sb_list_date"))
            )
            & (
                pl.col("_sb_delist_date").is_null()
                | (pl.col("trade_date") < pl.col("_sb_delist_date"))
            )
        )
        if d_df.is_empty():
            return empty_st

    return d_df.select(
        [
            pl.col("ts_code").cast(pl.String),
            pl.col("trade_date").cast(pl.Date),
            pl.lit("ACTUAL", dtype=pl.String).alias("bar_state"),
        ]
    ).unique(subset=["ts_code", "trade_date"], keep="last")


def _load_raw_basic_year_for_syms(
    *,
    basic_path: Path,
    sym_list: list[str],
    upper_date_exclusive: date,
    lower_date_inclusive: date | None = None,
) -> pl.DataFrame:
    empty_b = pl.DataFrame(
        schema={
            "ts_code": pl.String,
            "trade_date": pl.Date,
            "pe_ttm": pl.Float64,
            "pb": pl.Float64,
            "dv_ttm": pl.Float64,
        }
    )
    if not sym_list:
        return empty_b
    b_names = set(
        pl.scan_parquet(basic_path, hive_partitioning=False).collect_schema().names()
    )
    if not {"ts_code", "trade_date"}.issubset(b_names):
        return empty_b
    sel_cols = [
        c for c in ("ts_code", "trade_date", "pe_ttm", "pb", "dv_ttm") if c in b_names
    ]
    b_cond = (pl.col("trade_date") < upper_date_exclusive) & (
        pl.col("ts_code").cast(pl.String).is_in(sym_list)
    )
    if lower_date_inclusive is not None:
        b_cond = (pl.col("trade_date") >= lower_date_inclusive) & b_cond
    b_df = (
        pl.scan_parquet(basic_path, hive_partitioning=False)
        .select(sel_cols)
        .filter(b_cond)
        .collect()
    )
    if b_df.is_empty():
        return empty_b
    exprs = [
        pl.col("ts_code").cast(pl.String),
        pl.col("trade_date").cast(pl.Date),
    ]
    for c in ("pe_ttm", "pb", "dv_ttm"):
        exprs.append(
            pl.col(c).cast(pl.Float64)
            if c in b_df.columns
            else pl.lit(None, dtype=pl.Float64).alias(c)
        )
    return b_df.select(exprs).unique(subset=["ts_code", "trade_date"], keep="last")


def patch_incremental_val5y_columns(
    *,
    full_cs_win: pl.DataFrame,
    all_feats: pl.DataFrame,
    raw_root: Path,
    prev_snap_dir: Path | None,
    active_latest_trade_date: date | None,
    dirty_dates_list: list[date],
    val5y_warmup_start: date,
    price_warmup_start: date,
    compute_end_date: date,
    read_raw_yearly_fn: Any,
    trade_cal_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """常规日更 5 年估值分位增量回填（R2-P1-2 / P0-06 消除固定自然日硬截断 + 原层补齐）。

    - 常规单日向前推进（无历史日改写且父快照含 daily_cross_section）：
      按年倒序流式扫描父快照全部可用历史年分区（warmup_start=None）；若部分股票在父快照中
      仍不足前 1,249 根 ACTUAL，仅对这些受影响股票向合法原层（raw/daily + raw/adj_factor +
      raw/daily_basic）按证券日去重补读，直至读足 1,249 根或抵达原层历史起点；
    - 涉及历史补缺日、跨年多日追赶或回退路径：
      val5y_warmup_start 仅用于首批扫描窗口；对在 earliest_dirty 之前仍未满 1,249 根 ACTUAL
      的受影响股票（含同年内父快照未覆盖的早期原层日期与长停牌跨年历史），逐年向合法原层与
      父快照补读并按证券日去重，再送入统一 BIT 核 compute_valuation_pct5y_df。
    """
    if full_cs_win.is_empty() or not dirty_dates_list:
        return full_cs_win

    earliest_dirty = dirty_dates_list[0]
    need_prior_actual = max(0, int(VALUATION_WINDOW_ACTUAL) - 1)
    prev_cs_root = (
        (prev_snap_dir / "daily_cross_section") if prev_snap_dir is not None else None
    )
    use_single_day_fast = (
        len(dirty_dates_list) == 1
        and active_latest_trade_date is not None
        and earliest_dirty > active_latest_trade_date
        and prev_cs_root is not None
        and prev_cs_root.is_dir()
    )

    raw_daily_by_year = _collect_yearly_parquet_map(
        raw_root / "daily", earliest_dirty.year
    )
    raw_adj_by_year = _collect_yearly_parquet_map(
        raw_root / "adj_factor", earliest_dirty.year
    )
    has_any_raw_adj = bool(raw_adj_by_year)
    raw_basic_by_year = _collect_yearly_parquet_map(
        raw_root / "daily_basic", compute_end_date.year
    )
    open_dates_df = _load_open_trade_dates_df(
        trade_cal_df=trade_cal_df, raw_root=raw_root, prev_snap_dir=prev_snap_dir
    )
    sb_bounds_df: pl.DataFrame | None = None

    val_out: pl.DataFrame | None = None
    if use_single_day_fast and prev_cs_root is not None:
        t_single = earliest_dirty
        # P0-06：纳入 <= t_single.year 的全部真实历史年分区（排除 year=0000 占位），绝不按 2,300 自然日截断
        p_cs_files: list[Path] = []
        for p in sorted(prev_cs_root.glob("year=*/part.parquet")):
            yv = _parse_year_partition_num(p)
            if yv is not None and yv <= t_single.year:
                p_cs_files.append(p)
        if p_cs_files:
            cur_day_raw = full_cs_win.filter(pl.col("trade_date") == t_single)
            stream_v5, unfinished_fast_syms = (
                compute_valuation_pct5y_single_date_streaming(
                    cur_day_df=cur_day_raw,
                    year_parquet_files_desc=list(reversed(p_cs_files)),
                    target_date=t_single,
                    warmup_start=None,
                    return_unfinished_syms=True,
                )
            )
            if stream_v5 is not None:
                # P0-06：父快照覆盖不足 1,249 根前序 ACTUAL 时，仅对受影响股票向合法原层补读并按证券日去重
                if unfinished_fast_syms and raw_daily_by_year:
                    if sb_bounds_df is None:
                        sb_bounds_df = _load_raw_sb_bounds(raw_root)
                    v5_cols = [
                        "ts_code",
                        "trade_date",
                        "bar_state",
                        "pe_ttm",
                        "pb",
                        "dv_ttm",
                    ]
                    parent_u_parts: list[pl.DataFrame] = []
                    for p_cs in p_cs_files:
                        p_part = (
                            pl.scan_parquet(p_cs, hive_partitioning=False)
                            .select(v5_cols)
                            .filter(
                                (pl.col("trade_date") < t_single)
                                & pl.col("ts_code")
                                .cast(pl.String)
                                .is_in(unfinished_fast_syms)
                            )
                            .collect()
                        )
                        if not p_part.is_empty():
                            parent_u_parts.append(
                                p_part.with_columns(
                                    [
                                        pl.col("ts_code").cast(pl.String),
                                        pl.col("trade_date").cast(pl.Date),
                                        pl.col("bar_state").cast(pl.String),
                                        pl.col("pe_ttm").cast(pl.Float64),
                                        pl.col("pb").cast(pl.Float64),
                                        pl.col("dv_ttm").cast(pl.Float64),
                                    ]
                                )
                            )
                    parent_u_df = (
                        pl.concat(parent_u_parts, how="vertical_relaxed").unique(
                            subset=["ts_code", "trade_date"], keep="last"
                        )
                        if parent_u_parts
                        else pl.DataFrame(
                            schema={
                                "ts_code": pl.String,
                                "trade_date": pl.Date,
                                "bar_state": pl.String,
                                "pe_ttm": pl.Float64,
                                "pb": pl.Float64,
                                "dv_ttm": pl.Float64,
                            }
                        )
                    )
                    parent_u_keys = parent_u_df.select(["ts_code", "trade_date"])
                    p_cnt_map: dict[str, int] = {
                        str(r[0]): int(r[1])
                        for r in parent_u_df.filter(pl.col("bar_state") == "ACTUAL")
                        .group_by("ts_code")
                        .agg(pl.len().alias("_c"))
                        .iter_rows()
                    }
                    still_need_u: set[str] = {
                        s
                        for s in unfinished_fast_syms
                        if p_cnt_map.get(s, 0) < need_prior_actual
                    }
                    raw_extra_u_parts: list[pl.DataFrame] = []
                    for yv in sorted(raw_daily_by_year, reverse=True):
                        if not still_need_u:
                            break
                        s_batch = sorted(still_need_u)
                        st_raw = _load_raw_valid_actual_year_for_syms(
                            daily_path=raw_daily_by_year[yv],
                            adj_path=raw_adj_by_year.get(yv),
                            has_any_raw_adj=has_any_raw_adj,
                            sb_bounds_df=sb_bounds_df,
                            sym_list=s_batch,
                            upper_date_exclusive=t_single,
                            open_dates_df=open_dates_df,
                        )
                        if st_raw.is_empty():
                            continue
                        if not parent_u_keys.is_empty():
                            st_new = st_raw.join(
                                parent_u_keys,
                                on=["ts_code", "trade_date"],
                                how="anti",
                            )
                        else:
                            st_new = st_raw
                        if st_new.is_empty():
                            continue
                        if yv in raw_basic_by_year:
                            b_raw = _load_raw_basic_year_for_syms(
                                basic_path=raw_basic_by_year[yv],
                                sym_list=s_batch,
                                upper_date_exclusive=t_single,
                            )
                            st_new = st_new.join(
                                b_raw, on=["ts_code", "trade_date"], how="left"
                            )
                        else:
                            st_new = st_new.with_columns(
                                [
                                    pl.lit(None, dtype=pl.Float64).alias("pe_ttm"),
                                    pl.lit(None, dtype=pl.Float64).alias("pb"),
                                    pl.lit(None, dtype=pl.Float64).alias("dv_ttm"),
                                ]
                            )
                        raw_extra_u_parts.append(st_new.select(v5_cols))
                        for s_k, add_c in (
                            st_new.group_by("ts_code")
                            .agg(pl.len().alias("_c"))
                            .iter_rows()
                        ):
                            sk = str(s_k)
                            p_cnt_map[sk] = p_cnt_map.get(sk, 0) + int(add_c)
                            if p_cnt_map[sk] >= need_prior_actual:
                                still_need_u.discard(sk)

                    if raw_extra_u_parts:
                        cur_u_df = (
                            cur_day_raw.select(v5_cols)
                            .with_columns(
                                [
                                    pl.col("ts_code").cast(pl.String),
                                    pl.col("trade_date").cast(pl.Date),
                                    pl.col("bar_state").cast(pl.String),
                                    pl.col("pe_ttm").cast(pl.Float64),
                                    pl.col("pb").cast(pl.Float64),
                                    pl.col("dv_ttm").cast(pl.Float64),
                                ]
                            )
                            .filter(pl.col("ts_code").is_in(unfinished_fast_syms))
                        )
                        panel_u = pl.concat(
                            [*raw_extra_u_parts, parent_u_df, cur_u_df],
                            how="vertical_relaxed",
                        ).unique(subset=["ts_code", "trade_date"], keep="last")
                        recomp_u = (
                            compute_valuation_pct5y_df(panel_u, target_dates=[t_single])
                            .filter(pl.col("trade_date") == t_single)
                            .select(
                                [
                                    pl.col("ts_code").cast(pl.String),
                                    pl.col("trade_date").cast(pl.Date),
                                    pl.col("pe_ttm_pct5y").alias("_u_pe"),
                                    pl.col("pb_pct5y").alias("_u_pb"),
                                    pl.col("dv_ttm_pct5y").alias("_u_dv"),
                                    pl.lit(True).alias("_u_hit"),
                                ]
                            )
                        )
                        stream_v5 = (
                            stream_v5.join(
                                recomp_u, on=["ts_code", "trade_date"], how="left"
                            )
                            .with_columns(
                                [
                                    pl.when(pl.col("_u_hit").fill_null(False))
                                    .then(pl.col("_u_pe"))
                                    .otherwise(pl.col("pe_ttm_pct5y"))
                                    .alias("pe_ttm_pct5y"),
                                    pl.when(pl.col("_u_hit").fill_null(False))
                                    .then(pl.col("_u_pb"))
                                    .otherwise(pl.col("pb_pct5y"))
                                    .alias("pb_pct5y"),
                                    pl.when(pl.col("_u_hit").fill_null(False))
                                    .then(pl.col("_u_dv"))
                                    .otherwise(pl.col("dv_ttm_pct5y"))
                                    .alias("dv_ttm_pct5y"),
                                ]
                            )
                            .drop(["_u_pe", "_u_pb", "_u_dv", "_u_hit"])
                        )

                val_out = stream_v5.select(
                    [
                        "ts_code",
                        "trade_date",
                        pl.col("pe_ttm_pct5y").alias("_v_pe"),
                        pl.col("pb_pct5y").alias("_v_pb"),
                        pl.col("dv_ttm_pct5y").alias("_v_dv"),
                    ]
                )

    if val_out is None:
        if sb_bounds_df is None:
            sb_bounds_df = _load_raw_sb_bounds(raw_root)
        target_syms = (
            full_cs_win.filter(pl.col("trade_date").is_in(dirty_dates_list))["ts_code"]
            .cast(pl.String)
            .drop_nulls()
            .unique()
            .to_list()
        )
        cur_states = all_feats.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                pl.col("bar_state").cast(pl.String),
            ]
        )

        # 收集父快照 price_features_by_sym 全部真实历史年分区（<= earliest_dirty.year）
        prev_pf_root = (
            (prev_snap_dir / "price_features_by_sym")
            if prev_snap_dir is not None
            else None
        )
        pf_files_by_year = (
            _collect_yearly_parquet_map(prev_pf_root, earliest_dirty.year)
            if prev_pf_root is not None
            else {}
        )

        # 1) 首批扫描：[val5y_warmup_start, earliest_dirty) 的历史 bar_state + [val5y_warmup_start, compute_end_date] 的 daily_basic
        prev_states_parts: list[pl.DataFrame] = []
        for yv in sorted(
            y
            for y in pf_files_by_year
            if val5y_warmup_start.year <= y <= earliest_dirty.year
        ):
            part_st = (
                pl.scan_parquet(pf_files_by_year[yv], hive_partitioning=False)
                .select(["ts_code", "trade_date", "bar_state"])
                .filter(
                    (pl.col("trade_date") >= val5y_warmup_start)
                    & (pl.col("trade_date") < earliest_dirty)
                )
                .collect()
            )
            if not part_st.is_empty():
                prev_states_parts.append(part_st)

        # 父快照缺整年分片时，先从合法原层 raw/daily 补回 ACTUAL 状态
        for yv in sorted(
            y
            for y in raw_daily_by_year
            if val5y_warmup_start.year <= y <= earliest_dirty.year
            and y not in pf_files_by_year
        ):
            part_d = _load_raw_valid_actual_year_for_syms(
                daily_path=raw_daily_by_year[yv],
                adj_path=raw_adj_by_year.get(yv),
                has_any_raw_adj=has_any_raw_adj,
                sb_bounds_df=sb_bounds_df,
                sym_list=target_syms,
                upper_date_exclusive=earliest_dirty,
                lower_date_inclusive=val5y_warmup_start,
                open_dates_df=open_dates_df,
            )
            if not part_d.is_empty():
                prev_states_parts.append(part_d)

        base_states = (
            pl.concat(prev_states_parts + [cur_states], how="vertical_relaxed")
            .with_columns(
                [
                    pl.col("ts_code").cast(pl.String),
                    pl.col("trade_date").cast(pl.Date),
                    pl.col("bar_state").cast(pl.String),
                ]
            )
            .unique(subset=["ts_code", "trade_date"], keep="last")
        )

        # 2) P0-06 受影响股票向合法原层与更早年份补满前 1,249 根 ACTUAL（含同年内父快照未覆盖的早期原层日）
        prior_counts_df = (
            base_states.filter(
                (pl.col("trade_date") < earliest_dirty)
                & (pl.col("bar_state") == "ACTUAL")
                & pl.col("ts_code").is_in(target_syms)
            )
            .group_by("ts_code")
            .agg(pl.len().alias("_cnt"))
        )
        cnt_map: dict[str, int] = {
            str(r[0]): int(r[1]) for r in prior_counts_df.iter_rows()
        }
        unfinished_syms: set[str] = {
            s for s in target_syms if cnt_map.get(s, 0) < need_prior_actual
        }

        extra_state_parts: list[pl.DataFrame] = []
        extra_basic_parts: list[pl.DataFrame] = []
        known_keys_df = base_states.select(["ts_code", "trade_date"])
        all_hist_years_desc = sorted(
            (set(pf_files_by_year) | set(raw_daily_by_year)),
            reverse=True,
        )
        for yv in all_hist_years_desc:
            if not unfinished_syms:
                break
            sym_list = sorted(unfinished_syms)
            added_chunks: list[pl.DataFrame] = []
            # a) 对 <= val5y_warmup_start.year 的父快照早年分片补读未扫描部分
            if yv <= val5y_warmup_start.year and yv in pf_files_by_year:
                upper_pf = (
                    val5y_warmup_start
                    if yv == val5y_warmup_start.year
                    else earliest_dirty
                )
                pf_chunk = (
                    pl.scan_parquet(pf_files_by_year[yv], hive_partitioning=False)
                    .select(["ts_code", "trade_date", "bar_state"])
                    .filter(
                        (pl.col("trade_date") < upper_pf)
                        & pl.col("ts_code").cast(pl.String).is_in(sym_list)
                    )
                    .with_columns(
                        [
                            pl.col("ts_code").cast(pl.String),
                            pl.col("trade_date").cast(pl.Date),
                            pl.col("bar_state").cast(pl.String),
                        ]
                    )
                    .collect()
                )
                if not pf_chunk.is_empty():
                    pf_new = pf_chunk.join(
                        known_keys_df, on=["ts_code", "trade_date"], how="anti"
                    )
                    if not pf_new.is_empty():
                        added_chunks.append(pf_new)
                        known_keys_df = pl.concat(
                            [known_keys_df, pf_new.select(["ts_code", "trade_date"])],
                            how="vertical",
                        )

            # b) 对全部存在原层 raw/daily 的年份（含与父快照同年但父快照未覆盖的早期日），补读合法原层 ACTUAL
            if yv in raw_daily_by_year:
                raw_chunk = _load_raw_valid_actual_year_for_syms(
                    daily_path=raw_daily_by_year[yv],
                    adj_path=raw_adj_by_year.get(yv),
                    has_any_raw_adj=has_any_raw_adj,
                    sb_bounds_df=sb_bounds_df,
                    sym_list=sym_list,
                    upper_date_exclusive=earliest_dirty,
                    open_dates_df=open_dates_df,
                )
                if not raw_chunk.is_empty():
                    raw_new = raw_chunk.join(
                        known_keys_df, on=["ts_code", "trade_date"], how="anti"
                    )
                    if not raw_new.is_empty():
                        added_chunks.append(raw_new)
                        known_keys_df = pl.concat(
                            [known_keys_df, raw_new.select(["ts_code", "trade_date"])],
                            how="vertical",
                        )

            if added_chunks:
                st_chunk = pl.concat(added_chunks, how="vertical_relaxed")
                extra_state_parts.append(st_chunk)
                # 同步按未满窗证券定向补读该年对应 raw/daily_basic（当该年早于或跨 val5y_warmup_start）
                if yv <= val5y_warmup_start.year and yv in raw_basic_by_year:
                    upper_b = (
                        val5y_warmup_start
                        if yv == val5y_warmup_start.year
                        else earliest_dirty
                    )
                    b_chunk = _load_raw_basic_year_for_syms(
                        basic_path=raw_basic_by_year[yv],
                        sym_list=sym_list,
                        upper_date_exclusive=upper_b,
                    )
                    if not b_chunk.is_empty():
                        extra_basic_parts.append(b_chunk)
                # 更新未满窗集合
                for s_k, add_c in (
                    st_chunk.filter(pl.col("bar_state") == "ACTUAL")
                    .group_by("ts_code")
                    .agg(pl.len().alias("_c"))
                    .iter_rows()
                ):
                    sk = str(s_k)
                    cnt_map[sk] = cnt_map.get(sk, 0) + int(add_c)
                    if cnt_map[sk] >= need_prior_actual:
                        unfinished_syms.discard(sk)

        basic_5y = read_raw_yearly_fn(
            raw_root,
            "daily_basic",
            start_date=val5y_warmup_start,
            end_date=compute_end_date,
            columns=["ts_code", "trade_date", "pe_ttm", "pb", "dv_ttm"],
        )
        if extra_basic_parts:
            basic_frames = (
                extra_basic_parts + [basic_5y]
                if not basic_5y.is_empty()
                else extra_basic_parts
            )
            basic_5y = pl.concat(basic_frames, how="diagonal_relaxed")
        if basic_5y.is_empty():
            return full_cs_win

        all_states = (
            pl.concat([*extra_state_parts, base_states], how="vertical_relaxed")
            .with_columns(pl.col("ts_code").cast(pl.String))
            .unique(subset=["ts_code", "trade_date"], keep="last")
            if extra_state_parts
            else base_states
        )
        val_cols = [c for c in ("pe_ttm", "pb", "dv_ttm") if c in basic_5y.columns]
        if not val_cols:
            return full_cs_win
        b5_sub = basic_5y.select(
            [
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date").cast(pl.Date),
                *[pl.col(c).cast(pl.Float64) for c in val_cols],
            ]
        ).unique(subset=["ts_code", "trade_date"], keep="last")
        val_panel = all_states.join(b5_sub, on=["ts_code", "trade_date"], how="left")
        val_out = (
            compute_valuation_pct5y_df(val_panel, target_dates=dirty_dates_list)
            .filter(pl.col("trade_date").is_in(dirty_dates_list))
            .select(
                [
                    "ts_code",
                    "trade_date",
                    pl.col("pe_ttm_pct5y").alias("_v_pe"),
                    pl.col("pb_pct5y").alias("_v_pb"),
                    pl.col("dv_ttm_pct5y").alias("_v_dv"),
                ]
            )
        )
        del (
            basic_5y,
            prev_states_parts,
            extra_state_parts,
            extra_basic_parts,
            base_states,
            all_states,
            b5_sub,
            val_panel,
        )

    return (
        full_cs_win.with_columns(pl.col("ts_code").cast(pl.String))
        .join(val_out, on=["ts_code", "trade_date"], how="left")
        .with_columns(
            [
                pl.when(pl.col("trade_date").is_in(dirty_dates_list))
                .then(pl.col("_v_pe"))
                .otherwise(pl.col("pe_ttm_pct5y"))
                .alias("pe_ttm_pct5y"),
                pl.when(pl.col("trade_date").is_in(dirty_dates_list))
                .then(pl.col("_v_pb"))
                .otherwise(pl.col("pb_pct5y"))
                .alias("pb_pct5y"),
                pl.when(pl.col("trade_date").is_in(dirty_dates_list))
                .then(pl.col("_v_dv"))
                .otherwise(pl.col("dv_ttm_pct5y"))
                .alias("dv_ttm_pct5y"),
            ]
        )
        .drop(["_v_pe", "_v_pb", "_v_dv"])
    )


__all__ = [
    "V3PipelineOutputs",
    "run_step4_and_step5_from_parent",
    "run_v3_linear_dag_pipeline",
]
