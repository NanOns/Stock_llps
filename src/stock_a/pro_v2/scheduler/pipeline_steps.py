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
from stock_a.pro_v2.compute.scoring_engine import compute_cross_section_scores
from stock_a.pro_v2.compute.sector_rrg_engine import compute_sector_daily_metrics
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

    frames = [pl.read_parquet(p) for p in selected]
    non_empty = [f for f in frames if not f.is_empty()]
    if not non_empty:
        return create_empty_polars_df(table_name)
    df = pl.concat(non_empty, how="vertical_relaxed")
    if "trade_date" in df.columns:
        if start_date is not None:
            df = df.filter(pl.col("trade_date") >= start_date)
        if end_date is not None:
            df = df.filter(pl.col("trade_date") <= end_date)
    return df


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
    # 若上游提供了父快照历史轻量截面，与本轮合并以支持 L1/L2 RRG 权威起点全历史直推（零冷启动尾差）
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
            rrg_cs_in = pl.concat([hist_part, extended_cs_df], how="diagonal_relaxed")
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
            rrg_pf_in = pl.concat([hist_pf, price_features_df], how="diagonal_relaxed")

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

    # 滚动 20 日资金比与 90 日公告/大宗窗需 120 自然日前缀；若需全历史重算温度计则读全历史轻列
    read_start = None if rebuild_thermometer_full else (t_min - timedelta(days=120))
    pf_df = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "price_features_by_sym",
        start_date=read_start,
        end_date=as_of_date,
    )
    cs_hist = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "daily_cross_section",
        start_date=read_start,
        end_date=as_of_date,
    )
    lds_df = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "limit_daily_status",
        start_date=read_start,
        end_date=as_of_date,
    )
    sec_df = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "sector_daily_metrics",
        start_date=t_min,
        end_date=t_max,
    ).filter(pl.col("trade_date").is_in(ordered_targets))
    le_df = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "limit_events",
        start_date=read_start,
        end_date=as_of_date,
    )
    lc_df = _read_snapshot_table_for_dates(
        parent_snapshot_dir,
        "limit_board_coverage_day",
        start_date=read_start,
        end_date=as_of_date,
    )

    cs_target = cs_hist.filter(pl.col("trade_date").is_in(ordered_targets))
    eff_warmup = (
        cs_hist["trade_date"].min()
        if (rebuild_thermometer_full and not cs_hist.is_empty())
        else (t_min - timedelta(days=60))
    )
    if not isinstance(eff_warmup, date):
        eff_warmup = t_min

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


__all__ = [
    "V3PipelineOutputs",
    "run_step4_and_step5_from_parent",
    "run_v3_linear_dag_pipeline",
]
