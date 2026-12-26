"""Pro V2（V3.2）生产级按股分批 + 按年流式低内存全量计算管线（R2-P0-04 核心下沉）。

将 5,500 股 × 1,500 日（825 万行）从内存多表同驻（Peak RSS 16.76 GB）重构为严格 0-ULP 数学等价的四阶段流式架构：
- Stage A（按股分批，默认每批 1,100 股 × 全历史 = ≤165 万行，及时落年分片并释放）：
  价格双管道 + BIT 5 年估值 + ret120/turnover_pct60 + 申万 PIT + 涨停四态/连板/limit_events/limit_daily_status；
- Stage B（按年流式，每年 ~250 日 × 5,500 股 = ≤137 万行，携带上年末 3 日 RPS / 1 日行业演化 / 3 日 MKT-02 精确前态）：
  横截面骨架 RPS + 行业涨停共性演化 + 行业五分母聚合基数 + 每日市场聚合，同时直落最终
  `price_features_by_sym / limit_events / limit_daily_status / limit_board_coverage_day`；
- Stage C（全局极轻全历史直推，< 0.5 GB）：
  申万 L1/L2 全历史 RRG（~74 万行）+ 双轨市场温度计全历史（1,500 行）+ 8 张 W4 全历史明细表；
- Stage D（按年流式，携带上年末 50 自然日前导衔接滚动 20 日资金与 30 日大宗窗）：
  向量化 M4 回填 + 行业 W2 资金结算 + 五维量价灯与 Numba 原地双榜评分，直落最终
  `daily_cross_section / sector_daily_metrics / symbol_details/{moneyflow_margin,top_list_inst,block_trade}`。

大年分区表直接产出 `prebuilt_table_files` 供 `SnapshotManager.stage_snapshot` 零拷贝硬链迁入 `_staging`，
全程杜绝 825 万行全表重读回内存，确保 5,500×1,500 硬件 PeakWorkingSetSize <= 8 GB、核心纯计算 <= 30s。
"""

from __future__ import annotations

import gc
import math
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from stock_a.pro_v2.client.tushare_market_fetcher import atomic_write_parquet
from stock_a.pro_v2.compute._common import (
    SwPitMembershipResult,
    resolve_sw_pit_membership,
)
from stock_a.pro_v2.compute.core_profile import (
    _attach_namechange_pit,
    build_daily_cross_section,
    compute_symbol_longitudinal_cs_cols,
)
from stock_a.pro_v2.compute.financial_pit_engine import (
    build_forecast_express_history_panel,
    build_fundamentals_pit_history_table,
)
from stock_a.pro_v2.compute.fund_flow_engine import (
    build_block_trade_panel,
    build_top_inst_raw_and_1d_summary,
    compute_moneyflow_and_margin_panel,
)
from stock_a.pro_v2.compute.limit_commonality_engine import (
    build_limit_events_and_coverage,
    compute_sector_limit_commonality_and_evolution,
    extract_limit_daily_status,
)
from stock_a.pro_v2.compute.price_features import (
    build_price_panel,
    compute_price_features_panel,
)
from stock_a.pro_v2.compute.scoring_engine import compute_cross_section_scores
from stock_a.pro_v2.compute.sector_rrg_engine import (
    aggregate_sector_daily_base,
    compute_sector_rrg_from_base,
)
from stock_a.pro_v2.compute.thermometer_engine import (
    compute_daily_market_aggregates,
    compute_market_thermometer_series,
)
from stock_a.pro_v2.config import RegimeCalendarContract
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df
from stock_a.pro_v2.lake.table_registry import (
    TABLE_DATE_COL,
    TABLE_SORT_AND_ROWGROUP,
    YEAR_PARTITIONED_SNAPSHOT_TABLES,
)
from stock_a.pro_v2.scheduler.m4_materializer import (
    _backfill_cross_section_m4_columns,
    _build_dividend_projection,
    _build_simple_detail_projection,
    _extract_sse_calendar,
    _resolve_hk_closed_dates,
    backfill_sector_daily_metrics_m4,
    read_raw_domain,
)

DEFAULT_STREAM_BATCH_SYMS = 1100
DEFAULT_STREAM_ROW_THRESHOLD = 400_000


@dataclass
class StreamingFullPipelineResult:
    """流式低内存全量计算产物：大年分区表走零拷贝预建文件路径，其余轻量表走内存 DataFrame。"""

    prebuilt_table_files: dict[str, Path | dict[int, Path]]
    small_table_payloads: dict[str, pl.DataFrame]
    timings_s: dict[str, float] = field(default_factory=dict)
    row_counts: dict[str, int] = field(default_factory=dict)


def _list_raw_yearly_files(
    raw_root: Path, domain: str, *, start_date: date | None, end_date: date | None
) -> list[Path]:
    dom_dir = raw_root / domain
    if dom_dir.is_dir():
        files = sorted(dom_dir.glob("year=*/part.parquet"))
        if files:
            selected: list[Path] = []
            for p in files:
                y_tag = p.parent.name
                if y_tag.startswith("year="):
                    try:
                        yv = int(y_tag[5:])
                        if start_date is not None and yv < start_date.year:
                            continue
                        if end_date is not None and yv > end_date.year:
                            continue
                    except ValueError:
                        pass
                selected.append(p)
            return selected
        single_in_dir = dom_dir / "part.parquet"
        if single_in_dir.is_file():
            return [single_in_dir]
    single = raw_root / f"{domain}.parquet"
    if single.is_file():
        return [single]
    return []


def _read_raw_yearly_scoped(
    raw_root: Path,
    domain: str,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    ts_codes: list[str] | None = None,
    columns: list[str] | None = None,
) -> pl.DataFrame:
    """按年份分区 + 证券子集 + 日期窗懒扫描谓词下推读取 raw 域，严控单批内存。"""
    files = _list_raw_yearly_files(
        raw_root, domain, start_date=start_date, end_date=end_date
    )
    if not files:
        return pl.DataFrame()
    parts: list[pl.DataFrame] = []
    for p in files:
        lf = pl.scan_parquet(p, hive_partitioning=False)
        schema_names = set(lf.collect_schema().names())
        if columns is not None:
            keep_cols = [c for c in columns if c in schema_names]
            if not keep_cols:
                continue
            lf = lf.select(keep_cols)
        if ts_codes is not None and "ts_code" in schema_names:
            lf = lf.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
        if "trade_date" in schema_names:
            if start_date is not None:
                lf = lf.filter(pl.col("trade_date").cast(pl.Date) >= start_date)
            if end_date is not None:
                lf = lf.filter(pl.col("trade_date").cast(pl.Date) <= end_date)
        df_p = lf.collect()
        if not df_p.is_empty():
            parts.append(df_p)
    if not parts:
        return pl.DataFrame()
    return parts[0] if len(parts) == 1 else pl.concat(parts, how="diagonal_relaxed")


def _write_final_snapshot_part(
    df: pl.DataFrame, table_name: str, dst_path: Path
) -> int:
    """严格对齐 SnapshotManager 规范：sanitize -> 按表排序 -> 按规范 row_group_size zstd 原子落盘。"""
    clean = sanitize_df(df, table_name, strict_columns=True)
    sort_cols, rg_size = TABLE_SORT_AND_ROWGROUP.get(table_name, ((), 25_000))
    if sort_cols and not clean.is_empty():
        clean = clean.sort(list(sort_cols))
    atomic_write_parquet(clean, dst_path, row_group_size=rg_size)
    return clean.height


def _write_table_to_prebuilt(
    df: pl.DataFrame,
    table_name: str,
    final_root: Path,
    prebuilt_out: dict[str, Path | dict[int, Path]],
    *,
    include_empty: bool = False,
) -> int:
    """将整表按其是否年分区规范写入 prebuilt_out（保证 Schema/排序/row_group_size 与 SnapshotManager 100% 一致）。"""
    clean = sanitize_df(df, table_name, strict_columns=True)
    if table_name not in YEAR_PARTITIONED_SNAPSHOT_TABLES:
        if clean.is_empty() and not include_empty:
            return 0
        dst = final_root / f"{table_name}.parquet"
        cnt = _write_final_snapshot_part(clean, table_name, dst)
        prebuilt_out[table_name] = dst
        return cnt

    # 年分区表
    dcol = TABLE_DATE_COL.get(table_name)
    if clean.is_empty():
        if include_empty:
            prebuilt_out[table_name] = {}
        return 0
    if dcol is None or dcol not in clean.columns:
        raise ValueError(f"年分区表 {table_name} 缺少主日期列 {dcol}")
    year_map: dict[int, Path] = {}
    total_rows = 0
    with_y = clean.with_columns(pl.col(dcol).dt.year().alias("_part_year"))
    for (yv,), grp in with_y.group_by("_part_year", maintain_order=True):
        if yv is None:
            raise ValueError(f"年分区表 {table_name} 主日期列 {dcol} 存在 NULL")
        yi = int(yv)
        dst = final_root / table_name / f"year={yi}" / "part.parquet"
        total_rows += _write_final_snapshot_part(
            grp.drop("_part_year"), table_name, dst
        )
        year_map[yi] = dst
    prebuilt_out[table_name] = year_map
    return total_rows


def _write_temp_part(df: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path, compression="lz4")


def _read_temp_parts(parts_dir: Path) -> pl.DataFrame:
    if not parts_dir.is_dir():
        return pl.DataFrame()
    files = sorted(parts_dir.glob("*.parquet"))
    if not files:
        return pl.DataFrame()
    if len(files) == 1:
        return pl.read_parquet(files[0])
    return pl.concat([pl.read_parquet(p) for p in files], how="vertical_relaxed")


def run_streaming_full_init_pipeline(
    *,
    raw_root: Path,
    work_dir: Path,
    cal_df: pl.DataFrame,
    stock_basic_df: pl.DataFrame,
    namechange_df: pl.DataFrame,
    sw_mem_df: pl.DataFrame,
    sw_cls_df: pl.DataFrame,
    regime_calendar: RegimeCalendarContract,
    start_date: date,
    compute_end: date,
    ts_codes: list[str] | None = None,
    batch_syms: int = DEFAULT_STREAM_BATCH_SYMS,
    include_empty_m4: bool = True,
    top_inst_tier_status: str = "READY",
    source_ready_flags: dict[str, bool] | None = None,
    top_inst_missing_dates: set[date] | None = None,
    ready_dates_by_source: dict[str, set[date]] | None = None,
    failed_dates_by_source: dict[str, set[date]] | None = None,
    hk_closed_dates: set[date] | None = None,
    skip_m4: bool = False,
) -> StreamingFullPipelineResult:
    """执行四阶段按股分批 + 按年流式低内存全量计算管线（严格 0-ULP 与全量等价）。"""
    timings: dict[str, float] = {
        "stage_a_price_bit_limit_s": 0.0,
        "stage_b_cs_comm_secbase_s": 0.0,
        "stage_c_rrg_thermo_s": 0.0,
        "stage_c_w4_details_s": 0.0,
        "stage_d_m4_backfill_s": 0.0,
        "stage_d_scoring_s": 0.0,
        "parquet_write_s": 0.0,
        "raw_io_s": 0.0,
    }
    row_counts: dict[str, int] = {}

    stage_a_dir = work_dir / "_stage_a"
    stage_b_dir = work_dir / "_stage_b"
    final_dir = work_dir / "_final"
    stage_a_dir.mkdir(parents=True, exist_ok=True)
    stage_b_dir.mkdir(parents=True, exist_ok=True)
    final_dir.mkdir(parents=True, exist_ok=True)

    full_sse_open_dates, sse_cal_min_date = _extract_sse_calendar(
        cal_df, as_of_date=compute_end
    )
    compute_open_dates = [
        d for d in full_sse_open_dates if start_date <= d <= compute_end
    ]
    if not compute_open_dates:
        return StreamingFullPipelineResult(
            prebuilt_table_files={}, small_table_payloads={}, timings_s=timings
        )
    years = sorted({d.year for d in compute_open_dates})

    # 确定与 build_price_panel 100% 同构的证券全集并按 batch_syms 切批
    sb_codes = (
        stock_basic_df.select(pl.col("ts_code").cast(pl.String))
        .drop_nulls()
        .unique()
        .sort("ts_code")["ts_code"]
        .to_list()
        if not stock_basic_df.is_empty()
        else []
    )
    if ts_codes is not None:
        req_set = set(ts_codes)
        all_codes = sorted(c for c in sb_codes if c in req_set)
    else:
        all_codes = sb_codes

    eff_batch = max(1, int(batch_syms))
    code_batches = [
        all_codes[i : i + eff_batch] for i in range(0, len(all_codes), eff_batch)
    ]

    # =========================================================================
    # Stage A：按股分批纵向全历史（价格双管道 + BIT 5年 + ret120/turn60 + 申万PIT + 涨停连板）
    # =========================================================================
    cov_parts: list[pl.DataFrame] = []
    sw_conflict_parts: list[pl.DataFrame] = []
    has_any_limit_events_by_yr: set[int] = set()

    for b_idx, sub_codes in enumerate(code_batches):
        sb_b = stock_basic_df.filter(pl.col("ts_code").cast(pl.String).is_in(sub_codes))
        # 注意：绝不能把 namechange_df 按 sub_codes 过滤！否则无更名史批次过滤成空表会被 _attach_namechange_pit 误判为缺源 fail-closed！

        t_io = time.perf_counter()
        daily_b = _read_raw_yearly_scoped(
            raw_root,
            "daily",
            start_date=start_date,
            end_date=compute_end,
            ts_codes=sub_codes,
        )
        adj_b = _read_raw_yearly_scoped(
            raw_root,
            "adj_factor",
            start_date=start_date,
            end_date=compute_end,
            ts_codes=sub_codes,
        )
        basic_b = _read_raw_yearly_scoped(
            raw_root,
            "daily_basic",
            start_date=start_date,
            end_date=compute_end,
            ts_codes=sub_codes,
        )
        susp_b = _read_raw_yearly_scoped(
            raw_root,
            "suspend_d",
            start_date=start_date,
            end_date=compute_end,
            ts_codes=sub_codes,
        )
        lim_b = _read_raw_yearly_scoped(
            raw_root,
            "stk_limit",
            start_date=start_date,
            end_date=compute_end,
            ts_codes=sub_codes,
        )
        timings["raw_io_s"] += time.perf_counter() - t_io

        t_c = time.perf_counter()
        base_b = build_price_panel(
            trade_cal_df=cal_df,
            stock_basic_df=sb_b,
            daily_df=daily_b,
            adj_factor_df=adj_b,
            suspend_d_df=susp_b,
            start_date=start_date,
            end_date=compute_end,
            ts_codes=sub_codes,
        )
        del daily_b, adj_b, susp_b
        pf_b = compute_price_features_panel(base_b)
        del base_b

        # 一次性去重 daily_basic，供纵向 BIT 分位与 Stage B 共用，免二次 825 万行哈希去重
        basic_b_dedup: pl.DataFrame | None = None
        if not basic_b.is_empty():
            b_cols = [
                c
                for c in (
                    "turnover_rate",
                    "turnover_rate_f",
                    "total_mv",
                    "circ_mv",
                    "pe_ttm",
                    "pb",
                    "ps_ttm",
                    "dv_ttm",
                )
                if c in basic_b.columns
            ]
            if b_cols:
                basic_b_dedup = basic_b.select(
                    [
                        pl.col("ts_code").cast(pl.String),
                        pl.col("trade_date").cast(pl.Date),
                        *[pl.col(c).cast(pl.Float64) for c in b_cols],
                    ]
                ).unique(subset=["ts_code", "trade_date"], keep="last")

        long_b = compute_symbol_longitudinal_cs_cols(
            price_features_df=pf_b,
            daily_basic_df=basic_b_dedup,
            trade_cal_df=cal_df,
            include_valuation_pct5y=True,
            daily_basic_deduped=True,
        )

        # 单股独立 PIT 元数据（namechange + 申万 PIT）：传完整维表杜绝某批空表触发 fail-closed
        pairs_b = pf_b.select(
            [pl.col("ts_code").cast(pl.String), pl.col("trade_date").cast(pl.Date)]
        )
        nc_pit_b = _attach_namechange_pit(pairs_b, namechange_df)
        sw_pit_b = resolve_sw_pit_membership(
            pairs_b.select(["trade_date", "ts_code"]),
            sw_mem_df,
            open_end_date=regime_calendar.open_end_date,
        )
        if not sw_pit_b.conflicts_df.is_empty():
            sw_conflict_parts.append(sw_pit_b.conflicts_df)

        pit_meta_b = nc_pit_b.with_columns(
            [
                sw_pit_b.resolved_df["sw_l1_code"],
                sw_pit_b.resolved_df["sw_l2_code"],
                sw_pit_b.resolved_df["sw_l3_code"],
            ]
        )

        dls_b, le_b, cov_b = build_limit_events_and_coverage(
            price_features_df=pf_b,
            stock_basic_df=sb_b,
            trade_cal_df=cal_df,
            cross_section_df=pit_meta_b,
            stk_limit_df=lim_b,
            regime_calendar=regime_calendar,
            as_of_date=compute_end,
        )
        del lim_b
        lds_b = extract_limit_daily_status(dls_b)
        if not cov_b.is_empty():
            cov_parts.append(cov_b)

        # 组装 Stage B 轻量增量表（绝不重复复制 pf_b 的 25 列，Stage B 合并复用 pf_yr 零双写）
        cs_extra_b = (
            pit_meta_b.select(
                [
                    "ts_code",
                    "trade_date",
                    "is_st",
                    "is_delisting_period",
                    "sw_l1_code",
                    "sw_l2_code",
                    "sw_l3_code",
                ]
            )
            .join(long_b, on=["ts_code", "trade_date"], how="left")
            .join(
                dls_b.select(
                    [
                        "trade_date",
                        "ts_code",
                        "up_limit",
                        "down_limit",
                        "limit_regime_status",
                    ]
                ),
                on=["ts_code", "trade_date"],
                how="left",
            )
        )
        if basic_b_dedup is not None and not basic_b_dedup.is_empty():
            cs_extra_b = cs_extra_b.join(
                basic_b_dedup, on=["ts_code", "trade_date"], how="left"
            )
        timings["stage_a_price_bit_limit_s"] += time.perf_counter() - t_c
        del (
            long_b,
            pairs_b,
            nc_pit_b,
            sw_pit_b,
            pit_meta_b,
            dls_b,
            basic_b,
            basic_b_dedup,
        )

        # 按年写出临时分片并立即释放本批大表
        t_w = time.perf_counter()
        pf_by_y = pf_b.with_columns(pl.col("trade_date").dt.year().alias("_yr"))
        for (yv,), grp in pf_by_y.group_by("_yr", maintain_order=True):
            _write_temp_part(
                grp.drop("_yr"),
                stage_a_dir / "pf" / f"year={int(yv)}" / f"b{b_idx:03d}.parquet",
            )
        del pf_b, pf_by_y

        cs_ex_by_y = cs_extra_b.with_columns(
            pl.col("trade_date").dt.year().alias("_yr")
        )
        for (yv,), grp in cs_ex_by_y.group_by("_yr", maintain_order=True):
            _write_temp_part(
                grp.drop("_yr"),
                stage_a_dir / "cs_extra" / f"year={int(yv)}" / f"b{b_idx:03d}.parquet",
            )
        del cs_extra_b, cs_ex_by_y

        lds_by_y = lds_b.with_columns(pl.col("trade_date").dt.year().alias("_yr"))
        for (yv,), grp in lds_by_y.group_by("_yr", maintain_order=True):
            _write_temp_part(
                grp.drop("_yr"),
                stage_a_dir / "lds" / f"year={int(yv)}" / f"b{b_idx:03d}.parquet",
            )
        del lds_b, lds_by_y

        if not le_b.is_empty():
            le_by_y = le_b.with_columns(pl.col("trade_date").dt.year().alias("_yr"))
            for (yv,), grp in le_by_y.group_by("_yr", maintain_order=True):
                yi = int(yv)
                has_any_limit_events_by_yr.add(yi)
                _write_temp_part(
                    grp.drop("_yr"),
                    stage_a_dir / "le" / f"year={yi}" / f"b{b_idx:03d}.parquet",
                )
            del le_by_y
        del le_b
        timings["parquet_write_s"] += time.perf_counter() - t_w
        gc.collect()

    # 合并全市场 limit_board_coverage_day（9 个纯线性可加计数列直接按 (trade_date, board_group) 求和，0-ULP 等价）
    if cov_parts:
        sum_cols = (
            "n_total",
            "k_limit_up",
            "n_total_ex_st",
            "k_limit_up_ex_st",
            "st_limit_up_count",
            "excluded_st",
            "touched_not_closed",
            "limit_data_missing",
            "unknown_outside_roster",
        )
        limit_cov_full = sanitize_df(
            pl.concat(cov_parts, how="vertical")
            .group_by(["trade_date", "board_group"])
            .agg([pl.col(c).sum().cast(pl.Int32).alias(c) for c in sum_cols])
            .sort(["trade_date", "board_group"]),
            "limit_board_coverage_day",
        )
    else:
        limit_cov_full = create_empty_polars_df("limit_board_coverage_day")
    del cov_parts

    all_sw_conflicts = (
        pl.concat(sw_conflict_parts, how="vertical").unique()
        if sw_conflict_parts
        else pl.DataFrame(
            schema={
                "trade_date": pl.Date,
                "ts_code": pl.String,
                "sector_level": pl.String,
                "sector_code": pl.String,
            }
        )
    )
    del sw_conflict_parts

    # =========================================================================
    # Stage B：按年流式横截面 + 行业共性演化 + 行业基础聚合 + 每日市场聚合 + 写出前 4 张大表
    # =========================================================================
    prebuilt_files: dict[str, Path | dict[int, Path]] = {}
    pf_final_map: dict[int, Path] = {}
    lds_final_map: dict[int, Path] = {}
    le_final_map: dict[int, Path] = {}

    sec_base_parts: list[pl.DataFrame] = []
    comm_parts: list[pl.DataFrame] = []
    all_mkt_agg: dict[date, dict[str, Any]] = {}

    prev_yr_rps_tail: pl.DataFrame | None = None
    prev_yr_mkt02_tail: pl.DataFrame | None = None
    prev_yr_mkt02_dates: list[date] = []
    prev_yr_comm_dls_tail: pl.DataFrame | None = None
    prev_yr_comm_le_tail: pl.DataFrame | None = None
    prev_yr_comm_cs_tail: pl.DataFrame | None = None
    prev_yr_comm_sw_res_tail: pl.DataFrame | None = None
    prev_yr_comm_sw_conf_tail: pl.DataFrame | None = None
    prev_yr_streak_before_last: (
        dict[tuple[str, str], tuple[date, int | None, int | None]] | None
    ) = None

    for yr in years:
        yr_open_dates = [d for d in compute_open_dates if d.year == yr]
        t_io = time.perf_counter()
        pf_yr = _read_temp_parts(stage_a_dir / "pf" / f"year={yr}")
        cs_ex_yr = _read_temp_parts(stage_a_dir / "cs_extra" / f"year={yr}")
        lds_yr = _read_temp_parts(stage_a_dir / "lds" / f"year={yr}")
        le_yr = (
            _read_temp_parts(stage_a_dir / "le" / f"year={yr}")
            if yr in has_any_limit_events_by_yr
            else create_empty_polars_df("limit_events")
        )
        timings["raw_io_s"] += time.perf_counter() - t_io

        # 直接写盘本年最终年分区表（limit_board_coverage_day 为单文件表，统一经 small_payloads 提交）
        t_w = time.perf_counter()
        if not pf_yr.is_empty():
            p_pf = final_dir / "price_features_by_sym" / f"year={yr}" / "part.parquet"
            row_counts["price_features_by_sym"] = row_counts.get(
                "price_features_by_sym", 0
            ) + _write_final_snapshot_part(pf_yr, "price_features_by_sym", p_pf)
            pf_final_map[yr] = p_pf
        if not lds_yr.is_empty():
            p_lds = final_dir / "limit_daily_status" / f"year={yr}" / "part.parquet"
            row_counts["limit_daily_status"] = row_counts.get(
                "limit_daily_status", 0
            ) + _write_final_snapshot_part(lds_yr, "limit_daily_status", p_lds)
            lds_final_map[yr] = p_lds
        if not le_yr.is_empty():
            p_le = final_dir / "limit_events" / f"year={yr}" / "part.parquet"
            row_counts["limit_events"] = row_counts.get(
                "limit_events", 0
            ) + _write_final_snapshot_part(le_yr, "limit_events", p_le)
            le_final_map[yr] = p_le
        lc_yr = limit_cov_full.filter(pl.col("trade_date").dt.year() == yr)
        timings["parquet_write_s"] += time.perf_counter() - t_w

        # 构造本年 SwPitMembershipResult（复用于行业共性 / 行业基础聚合，零重复扫描 sw_mem_df）
        t_c = time.perf_counter()
        sw_res_yr = cs_ex_yr.select(
            ["trade_date", "ts_code", "sw_l1_code", "sw_l2_code", "sw_l3_code"]
        )
        sw_conf_yr = all_sw_conflicts.filter(pl.col("trade_date").dt.year() == yr)
        sw_pit_yr = SwPitMembershipResult(
            resolved_df=sw_res_yr, conflicts_df=sw_conf_yr
        )

        # 横截面骨架 RPS（复用 Stage A 已算全历史 ret120 / turn60 / val5y / namechange PIT / sw PIT / basic / 涨跌停价）
        cs_in_yr = pf_yr.with_columns(pl.col("ts_code").cast(pl.String)).join(
            cs_ex_yr, on=["ts_code", "trade_date"], how="left"
        )
        cs_yr, _ = build_daily_cross_section(
            price_features_df=cs_in_yr,
            stock_basic_df=stock_basic_df,
            daily_basic_df=None,
            namechange_df=None,
            sw_members_df=sw_mem_df,
            trade_cal_df=cal_df,
            sw_pit_result=sw_pit_yr,
            skip_valuation_pct5y=True,
            return_extended=False,
            skip_ret120_and_turnover_pct60=True,
            prior_rps_lookup=prev_yr_rps_tail,
            skip_namechange_pit=True,
            skip_daily_basic_join=True,
            skip_sw_pit_join=True,
            check_unique_keys=False,
        )

        # 保留本年末最后 3 个官方交易日 RPS 供下一年 rps5_chg1/3 & rps20_chg1/3 零误差衔接
        last3_dates = yr_open_dates[-3:]
        prev_yr_rps_tail = cs_yr.filter(pl.col("trade_date").is_in(last3_dates)).select(
            ["ts_code", "trade_date", "rps5", "rps20"]
        )

        # 行业涨停共性与跨日演化（无缝拼接上年末最后 1 日 + 倒数第 2 日 streak_map，0-ULP 跨年等价）
        dls_min_yr = cs_ex_yr.select(["trade_date", "ts_code", "limit_regime_status"])
        del cs_ex_yr
        cs_min_yr = cs_yr.select(
            ["trade_date", "ts_code", "is_st", "is_delisting_period", "bar_state"]
        )
        if prev_yr_comm_dls_tail is not None and not prev_yr_comm_dls_tail.is_empty():
            comm_dls_in = pl.concat(
                [prev_yr_comm_dls_tail, dls_min_yr], how="vertical_relaxed"
            )
            comm_le_in = (
                pl.concat([prev_yr_comm_le_tail, le_yr], how="vertical_relaxed")
                if (
                    prev_yr_comm_le_tail is not None
                    and not prev_yr_comm_le_tail.is_empty()
                )
                else le_yr
            )
            comm_cs_in = pl.concat(
                [prev_yr_comm_cs_tail, cs_min_yr], how="vertical_relaxed"
            )
            comm_sw_res_in = pl.concat(
                [prev_yr_comm_sw_res_tail, sw_res_yr], how="vertical_relaxed"
            )
            comm_sw_conf_in = (
                pl.concat(
                    [prev_yr_comm_sw_conf_tail, sw_conf_yr], how="vertical_relaxed"
                )
                if (
                    prev_yr_comm_sw_conf_tail is not None
                    and not prev_yr_comm_sw_conf_tail.is_empty()
                )
                else sw_conf_yr
            )
            comm_sw_pit_in = SwPitMembershipResult(
                resolved_df=comm_sw_res_in, conflicts_df=comm_sw_conf_in
            )
            last_prev_d = prev_yr_comm_dls_tail["trade_date"].max()
            comm_lc_in = limit_cov_full.filter(
                (pl.col("trade_date").dt.year() == yr)
                | (pl.col("trade_date") == last_prev_d)
            )
        else:
            comm_dls_in = dls_min_yr
            comm_le_in = le_yr
            comm_cs_in = cs_min_yr
            comm_sw_pit_in = sw_pit_yr
            comm_lc_in = lc_yr

        comm_raw_yr = compute_sector_limit_commonality_and_evolution(
            daily_limit_states_df=comm_dls_in,
            limit_events_df=comm_le_in,
            limit_board_coverage_df=comm_lc_in,
            stock_basic_df=stock_basic_df,
            cross_section_df=comm_cs_in,
            sw_members_df=sw_mem_df,
            trade_cal_df=cal_df,
            sw_pit_result=comm_sw_pit_in,
            prior_streak_map=prev_yr_streak_before_last,
        )
        comm_yr = comm_raw_yr.filter(pl.col("trade_date").dt.year() == yr)
        if not comm_yr.is_empty():
            comm_parts.append(comm_yr)

        # 更新下一年共性演化跨年衔接前态（末日 1 日集合 + 倒数第 2 日 streak）
        last_yr_d = yr_open_dates[-1]
        prev_yr_comm_dls_tail = dls_min_yr.filter(pl.col("trade_date") == last_yr_d)
        prev_yr_comm_le_tail = le_yr.filter(pl.col("trade_date") == last_yr_d)
        prev_yr_comm_cs_tail = cs_min_yr.filter(pl.col("trade_date") == last_yr_d)
        prev_yr_comm_sw_res_tail = sw_res_yr.filter(pl.col("trade_date") == last_yr_d)
        prev_yr_comm_sw_conf_tail = sw_conf_yr.filter(pl.col("trade_date") == last_yr_d)
        if len(yr_open_dates) >= 2:
            prev2_d = yr_open_dates[-2]
            prev2_rows = comm_yr.filter(pl.col("trade_date") == prev2_d).select(
                [
                    "sector_level",
                    "sector_code",
                    "trade_date",
                    "evolution_streak_days",
                    "evolution_streak_days_ex_st",
                ]
            )
            prev_yr_streak_before_last = {
                (str(lv), str(sc)): (
                    td_v,
                    int(sa) if sa is not None else None,
                    int(se) if se is not None else None,
                )
                for lv, sc, td_v, sa, se in prev2_rows.iter_rows()
            }
        else:
            # 极端情形：本年仅 1 天，取上年末 1 日在 comm_raw_yr 中的 streak
            if prev_yr_comm_dls_tail is not None and not comm_raw_yr.is_empty():
                earlier_dates = sorted(
                    d
                    for d in comm_raw_yr["trade_date"].unique().to_list()
                    if d < last_yr_d
                )
                if earlier_dates:
                    p_d = earlier_dates[-1]
                    p_rows = comm_raw_yr.filter(pl.col("trade_date") == p_d).select(
                        [
                            "sector_level",
                            "sector_code",
                            "trade_date",
                            "evolution_streak_days",
                            "evolution_streak_days_ex_st",
                        ]
                    )
                    prev_yr_streak_before_last = {
                        (str(lv), str(sc)): (
                            td_v,
                            int(sa) if sa is not None else None,
                            int(se) if se is not None else None,
                        )
                        for lv, sc, td_v, sa, se in p_rows.iter_rows()
                    }
                else:
                    prev_yr_streak_before_last = None
            else:
                prev_yr_streak_before_last = None

        del dls_min_yr, cs_min_yr, comm_dls_in, comm_le_in, comm_cs_in, comm_raw_yr

        # 本年申万行业五分母与组合日收益聚合基数（~12 万行/年，零后续 825 万行重扫）
        sec_base_yr = aggregate_sector_daily_base(
            cross_section_df=cs_yr,
            price_features_df=pf_yr,
            sw_members_df=sw_mem_df,
            sw_pit_result=sw_pit_yr,
            open_end_date=regime_calendar.open_end_date,
        )
        if not sec_base_yr.is_empty():
            sec_base_parts.append(sec_base_yr)

        # 本年每日市场聚合（无缝衔接上年末 3 日确保年初 mkt02_breadth_delta3 0-ULP 精确）
        cs_for_mkt = cs_yr.select(
            [
                "trade_date",
                "ts_code",
                "bar_state",
                "is_research_universe",
                "is_bj",
                "is_delisting_period",
                "pct_chg",
                "raw_amount",
                "amount_ratio20",
            ]
        )
        if prev_yr_mkt02_tail is not None and not prev_yr_mkt02_tail.is_empty():
            mkt_cs_in = pl.concat(
                [prev_yr_mkt02_tail, cs_for_mkt], how="diagonal_relaxed"
            )
            mkt_open_in = prev_yr_mkt02_dates + yr_open_dates
        else:
            mkt_cs_in = cs_for_mkt
            mkt_open_in = yr_open_dates
        yr_mkt_agg = compute_daily_market_aggregates(
            daily_cross_section_df=mkt_cs_in,
            limit_events_df=le_yr,
            daily_limit_states_df=lds_yr,
            limit_board_coverage_df=lc_yr,
            price_features_df=pf_yr.select(
                ["trade_date", "ts_code", "bar_state", "amount_ratio20"]
            )
            if not pf_yr.is_empty()
            else None,
            open_trade_dates=mkt_open_in,
        )
        for td_y in yr_open_dates:
            if td_y in yr_mkt_agg:
                all_mkt_agg[td_y] = yr_mkt_agg[td_y]
        prev_yr_mkt02_dates = list(last3_dates)
        prev_yr_mkt02_tail = cs_for_mkt.filter(pl.col("trade_date").is_in(last3_dates))
        timings["stage_b_cs_comm_secbase_s"] += time.perf_counter() - t_c

        # 暂存本年 cs_pre_m4（供 Stage D 向量化 M4 回填与 Step 5 双榜评分），释放本年全部宽表
        t_w2 = time.perf_counter()
        _write_temp_part(
            cs_yr, stage_b_dir / "cs_pre_m4" / f"year={yr}" / "part.parquet"
        )
        timings["parquet_write_s"] += time.perf_counter() - t_w2

        del (
            pf_yr,
            cs_in_yr,
            lds_yr,
            le_yr,
            lc_yr,
            cs_yr,
            cs_for_mkt,
            mkt_cs_in,
            sw_res_yr,
            sw_conf_yr,
            sw_pit_yr,
            sec_base_yr,
        )
        gc.collect()

    prebuilt_files["price_features_by_sym"] = pf_final_map
    prebuilt_files["limit_daily_status"] = lds_final_map
    prebuilt_files["limit_events"] = le_final_map

    # =========================================================================
    # Stage C：全局极轻全历史直推（RRG ~74 万行 + 温度计 1,500 行 + 8 张 W4 明细表）
    # =========================================================================
    t_io = time.perf_counter()
    index_daily_df = read_raw_domain(
        raw_root, "index_daily", date_col="trade_date", end_date=compute_end
    )
    hsgt_df = read_raw_domain(
        raw_root, "moneyflow_hsgt", date_col="trade_date", end_date=compute_end
    )
    margin_df = read_raw_domain(
        raw_root, "margin", date_col="trade_date", end_date=compute_end
    )
    if ready_dates_by_source is not None and not margin_df.is_empty():
        m_ready = ready_dates_by_source.get("margin", set())
        margin_df = (
            margin_df.filter(pl.col("trade_date").is_in(sorted(m_ready)))
            if m_ready
            else margin_df.clear()
        )
    timings["raw_io_s"] += time.perf_counter() - t_io

    t_c3 = time.perf_counter()
    sec_base_all = (
        pl.concat(sec_base_parts, how="vertical") if sec_base_parts else pl.DataFrame()
    )
    comm_all = pl.concat(comm_parts, how="vertical") if comm_parts else pl.DataFrame()
    del sec_base_parts, comm_parts

    sector_metrics_pre_m4 = compute_sector_rrg_from_base(
        sector_base_df=sec_base_all,
        trade_cal_df=cal_df,
        index_daily_df=index_daily_df if not index_daily_df.is_empty() else None,
        sw_classify_df=sw_cls_df,
        sw_members_df=sw_mem_df,
        limit_commonality_df=comm_all if not comm_all.is_empty() else None,
    )
    del sec_base_all, comm_all

    eff_hk_closed = _resolve_hk_closed_dates(raw_root, cal_df, hk_closed_dates)
    thermo_df = compute_market_thermometer_series(
        open_trade_dates=compute_open_dates,
        index_daily_df=index_daily_df if not index_daily_df.is_empty() else None,
        daily_cross_section_df=None,
        limit_events_df=None,
        hsgt_df=hsgt_df if not hsgt_df.is_empty() else None,
        margin_df=margin_df if not margin_df.is_empty() else None,
        hk_closed_dates=eff_hk_closed if eff_hk_closed else None,
        precomputed_daily_aggregates=all_mkt_agg,
    )
    del all_mkt_agg, hsgt_df, margin_df
    small_payloads: dict[str, pl.DataFrame] = {
        "limit_board_coverage_day": limit_cov_full,
    }
    row_counts["limit_board_coverage_day"] = limit_cov_full.height
    del limit_cov_full
    if not thermo_df.is_empty() or include_empty_m4:
        small_payloads["market_thermometer"] = sanitize_df(
            thermo_df, "market_thermometer"
        )
        row_counts["market_thermometer"] = thermo_df.height
    del thermo_df
    if not index_daily_df.is_empty() and {"ts_code", "trade_date", "close"}.issubset(
        set(index_daily_df.columns)
    ):
        small_payloads["dims/index_daily"] = (
            index_daily_df.select(["ts_code", "trade_date", "close"])
            .unique(subset=["ts_code", "trade_date"], keep="last")
            .sort(["ts_code", "trade_date"])
        )
    del index_daily_df
    timings["stage_c_rrg_thermo_s"] += time.perf_counter() - t_c3

    # 读取稀疏 W4 财报与筹码全历史源表并物化 8 张 W4 明细表（skip_m4=True 仅作纯核心压测加速开关）
    income_df = pl.DataFrame()
    balancesheet_df = pl.DataFrame()
    cashflow_df = pl.DataFrame()
    fina_indicator_df = pl.DataFrame()
    dividend_df = pl.DataFrame()
    holdernumber_df = pl.DataFrame()
    holdertrade_df = pl.DataFrame()
    pledge_df = pl.DataFrame()
    repurchase_df = pl.DataFrame()
    fe_for_scoring: pl.DataFrame | None = None
    fs_for_ht_df: pl.DataFrame | None = None

    if not skip_m4:
        t_io = time.perf_counter()
        income_df = read_raw_domain(raw_root, "income")
        balancesheet_df = read_raw_domain(raw_root, "balancesheet")
        cashflow_df = read_raw_domain(raw_root, "cashflow")
        fina_indicator_df = read_raw_domain(raw_root, "fina_indicator")
        dividend_df = read_raw_domain(raw_root, "dividend")
        forecast_df = read_raw_domain(raw_root, "forecast")
        express_df = read_raw_domain(raw_root, "express")
        holdernumber_df = read_raw_domain(raw_root, "stk_holdernumber")
        holdertrade_df = read_raw_domain(raw_root, "stk_holdertrade")
        pledge_df = read_raw_domain(raw_root, "pledge_stat")
        repurchase_df = read_raw_domain(raw_root, "repurchase")
        top10_df = read_raw_domain(raw_root, "top10_floatholders")
        timings["raw_io_s"] += time.perf_counter() - t_io

        t_c3b = time.perf_counter()
        # 6.1 fundamentals_pit（持久化原列 + 权威 F-Score 9 分项掩码 / SUE / Sloan，复用预索引避免重复扫盘）
        ready_map_early = source_ready_flags or {}
        div_avail_stream = ready_map_early.get(
            "dividend", dividend_df is not None and not dividend_df.is_empty()
        )
        preindexed_fin_shared = None
        if any(
            not d.is_empty()
            for d in (income_df, balancesheet_df, cashflow_df, fina_indicator_df)
        ):
            from stock_a.pro_v2.compute.financial_pit_engine import (
                build_fundamentals_pit_index,
            )

            preindexed_fin_shared = build_fundamentals_pit_index(
                income_df=income_df,
                balancesheet_df=balancesheet_df,
                cashflow_df=cashflow_df,
                fina_indicator_df=fina_indicator_df,
                dividend_df=dividend_df,
            )
            fund_pit_df = build_fundamentals_pit_history_table(
                as_of_date=compute_end,
                income_df=income_df,
                balancesheet_df=balancesheet_df,
                cashflow_df=cashflow_df,
                fina_indicator_df=fina_indicator_df,
                dividend_df=dividend_df,
                sw_members_df=sw_mem_df,
                dividend_data_available=div_avail_stream,
                preindexed_fin=preindexed_fin_shared,
            )
            if not fund_pit_df.is_empty() or include_empty_m4:
                small_payloads["symbol_details/fundamentals_pit"] = sanitize_df(
                    fund_pit_df, "symbol_details/fundamentals_pit"
                )
            del fund_pit_df
        elif include_empty_m4:
            small_payloads["symbol_details/fundamentals_pit"] = create_empty_polars_df(
                "symbol_details/fundamentals_pit"
            )

        # 6.2 dividend
        div_proj = _build_dividend_projection(dividend_df, as_of_date=compute_end)
        if not div_proj.is_empty() or include_empty_m4:
            small_payloads["symbol_details/dividend"] = div_proj
        del div_proj

        # 6.3 forecast_express（同步留作 Stage D Step 5 业绩催化输入）
        fe_rows = build_forecast_express_history_panel(
            forecast_df, express_df, as_of_date=compute_end
        )
        fe_proj = (
            sanitize_df(
                pl.DataFrame(fe_rows, infer_schema_length=None),
                "symbol_details/forecast_express",
            )
            if fe_rows
            else create_empty_polars_df("symbol_details/forecast_express")
        )
        if not fe_proj.is_empty() or include_empty_m4:
            small_payloads["symbol_details/forecast_express"] = fe_proj
        fe_for_scoring = fe_proj if not fe_proj.is_empty() else None
        del forecast_df, express_df, fe_rows

        # 6.4–6.8 holdernumber / holdertrade / pledge / repurchase / top10
        for tbl_w4, raw_w4, dcol_w4 in (
            ("symbol_details/holdernumber", holdernumber_df, "ann_date"),
            ("symbol_details/holdertrade", holdertrade_df, "ann_date"),
            ("symbol_details/pledge", pledge_df, "end_date"),
            ("symbol_details/repurchase", repurchase_df, "ann_date"),
            ("symbol_details/top10", top10_df, "ann_date"),
        ):
            proj_w4 = _build_simple_detail_projection(
                raw_w4, table_name=tbl_w4, date_col=dcol_w4, as_of_date=compute_end
            )
            if tbl_w4 in YEAR_PARTITIONED_SNAPSHOT_TABLES:
                _write_table_to_prebuilt(
                    proj_w4,
                    tbl_w4,
                    final_dir,
                    prebuilt_files,
                    include_empty=include_empty_m4,
                )
            elif not proj_w4.is_empty() or include_empty_m4:
                small_payloads[tbl_w4] = proj_w4
            del proj_w4
        del top10_df

        # R2-P2-15：仅对 holdertrade 存在缺 change_ratio 的极少数股票一次性懒读全历史 float_share（< 1 MB）
        if not holdertrade_df.is_empty() and "ts_code" in holdertrade_df.columns:
            ht_missing_r = holdertrade_df
            if "change_ratio" in holdertrade_df.columns:
                ht_missing_r = holdertrade_df.filter(
                    pl.col("change_ratio").is_null()
                    | (
                        ~pl.col("change_ratio")
                        .cast(pl.Float64, strict=False)
                        .is_finite()
                    )
                )
            need_fs_codes = sorted(
                set(
                    ht_missing_r["ts_code"]
                    .cast(pl.String)
                    .drop_nulls()
                    .unique()
                    .to_list()
                )
                & set(all_codes)
            )
            if need_fs_codes:
                fs_for_ht_df = _read_raw_yearly_scoped(
                    raw_root,
                    "daily_basic",
                    end_date=compute_end,
                    ts_codes=need_fs_codes,
                    columns=["ts_code", "trade_date", "float_share"],
                )

        # 域2 P1-4：8 张 W4 明细表物化完毕后，立即对 9 张 W4 原始表按消费列精准裁剪，释放 100+ 原始未用财务科目列内存
        def _prune_w4(df_in: pl.DataFrame, keep: tuple[str, ...]) -> pl.DataFrame:
            if df_in.is_empty():
                return df_in
            present = [c for c in keep if c in df_in.columns]
            return df_in.select(present) if present else df_in

        income_df = _prune_w4(
            income_df,
            (
                "ts_code",
                "ann_date",
                "f_ann_date",
                "end_date",
                "report_type",
                "comp_type",
                "update_flag",
                "revenue",
                "oper_cost",
                "n_income",
                "n_income_attr_p",
            ),
        )
        balancesheet_df = _prune_w4(
            balancesheet_df,
            (
                "ts_code",
                "ann_date",
                "f_ann_date",
                "end_date",
                "report_type",
                "comp_type",
                "update_flag",
                "total_assets",
                "total_liab",
                "total_cur_assets",
                "total_cur_liab",
                "total_share",
            ),
        )
        cashflow_df = _prune_w4(
            cashflow_df,
            (
                "ts_code",
                "ann_date",
                "f_ann_date",
                "end_date",
                "report_type",
                "comp_type",
                "update_flag",
                "n_cashflow_act",
                "stot_out_inv_act",
                "n_incr_cash_cash_equ",
            ),
        )
        fina_indicator_df = _prune_w4(
            fina_indicator_df,
            (
                "ts_code",
                "ann_date",
                "end_date",
                "update_flag",
                "roe",
                "debt_to_assets",
                "current_ratio",
                "grossprofit_margin",
                "profit_dedt",
            ),
        )
        dividend_df = _prune_w4(
            dividend_df,
            (
                "ts_code",
                "end_date",
                "ann_date",
                "div_proc",
                "stk_div",
                "stk_bo_rate",
                "stk_co_rate",
                "cash_div",
                "cash_div_tax",
                "record_date",
                "ex_date",
                "pay_date",
                "div_listdate",
                "imp_ann_date",
            ),
        )
        holdernumber_df = _prune_w4(
            holdernumber_df, ("ts_code", "ann_date", "end_date", "holder_num")
        )
        holdertrade_df = _prune_w4(
            holdertrade_df,
            (
                "ts_code",
                "ann_date",
                "holder_name",
                "holder_type",
                "in_de",
                "change_vol",
                "change_ratio",
                "after_share",
                "after_ratio",
                "avg_price",
                "total_share",
                "begin_date",
                "close_date",
            ),
        )
        pledge_df = _prune_w4(pledge_df, ("ts_code", "end_date", "pledge_ratio"))
        repurchase_df = _prune_w4(
            repurchase_df,
            (
                "ts_code",
                "plan_id",
                "ann_date",
                "end_date",
                "proc",
                "exp_date",
                "vol",
                "amount",
                "high_limit",
                "low_limit",
            ),
        )
        timings["stage_c_w4_details_s"] += time.perf_counter() - t_c3b
    gc.collect()

    # =========================================================================
    # Stage D：按年流式向量化 M4 回填 + 行业 W2 资金结算 + Step 5 双榜评分 + 最终 zstd 落盘
    # =========================================================================
    # 一次性构建跨 6 年复用的财报/分红预索引与跨年状态衔接字典（直接复用 Stage C 已建索引，零重复扫盘）
    preindexed_fin_all: Any = preindexed_fin_shared if not skip_m4 else None
    fin_carry_state_all: dict[str, Any] = {}
    if (
        preindexed_fin_all is None
        and not skip_m4
        and any(
            not d.is_empty()
            for d in (income_df, balancesheet_df, cashflow_df, fina_indicator_df)
        )
    ):
        from stock_a.pro_v2.compute.financial_pit_engine import (
            build_fundamentals_pit_index,
        )

        t_fidx = time.perf_counter()
        preindexed_fin_all = build_fundamentals_pit_index(
            income_df=income_df,
            balancesheet_df=balancesheet_df,
            cashflow_df=cashflow_df,
            fina_indicator_df=fina_indicator_df,
            dividend_df=dividend_df,
        )
        timings["stage_d_m4_backfill_s"] += time.perf_counter() - t_fidx
    cs_final_map: dict[int, Path] = {}
    sec_final_map: dict[int, Path] = {}
    mfm_final_map: dict[int, Path] = {}
    tli_final_map: dict[int, Path] = {}
    blk_final_map: dict[int, Path] = {}

    ready_map = source_ready_flags or {}
    failed_map = failed_dates_by_source or {}
    mf_failed_dates = failed_map.get("moneyflow")
    w2_ready_dates = (
        set(ready_dates_by_source["moneyflow"])
        if (ready_dates_by_source is not None and "moneyflow" in ready_dates_by_source)
        else None
    )
    w3_ready_dates = (
        set(ready_dates_by_source["margin_detail"])
        if (
            ready_dates_by_source is not None
            and "margin_detail" in ready_dates_by_source
        )
        else None
    )

    for yr in years:
        yr_open_dates = [d for d in compute_open_dates if d.year == yr]
        yr_start = yr_open_dates[0]
        yr_end = yr_open_dates[-1]
        # 前置 55 自然日足以覆盖年初滚动 20 官方会话资金比 + 30 自然日大宗窗 + 5 日龙虎榜
        yr_win_start = max(start_date, yr_start - timedelta(days=55))

        t_io = time.perf_counter()
        cs_yr = pl.read_parquet(
            stage_b_dir / "cs_pre_m4" / f"year={yr}" / "part.parquet"
        )
        pf_thin_yr = (
            pl.read_parquet(
                pf_final_map[yr],
                columns=[
                    "trade_date",
                    "ts_code",
                    "hfq_close",
                    "hfq_ma20",
                    "amount_ma20",
                ],
            )
            if yr in pf_final_map
            else pl.DataFrame()
        )
        lds_yr = (
            pl.read_parquet(
                lds_final_map[yr],
                columns=[
                    "trade_date",
                    "ts_code",
                    "limit_regime_status",
                    "is_limit_down",
                ],
            )
            if yr in lds_final_map
            else pl.DataFrame()
        )
        timings["raw_io_s"] += time.perf_counter() - t_io

        sec_yr = (
            sector_metrics_pre_m4.filter(pl.col("trade_date").dt.year() == yr)
            if not sector_metrics_pre_m4.is_empty()
            else create_empty_polars_df("sector_daily_metrics")
        )

        if not skip_m4:
            t_io2 = time.perf_counter()
            daily_yr_win = _read_raw_yearly_scoped(
                raw_root,
                "daily",
                start_date=yr_win_start,
                end_date=yr_end,
                columns=["ts_code", "trade_date", "close", "amount"],
            )
            mf_yr_win = read_raw_domain(
                raw_root,
                "moneyflow",
                date_col="trade_date",
                start_date=yr_win_start,
                end_date=yr_end,
            )
            md_yr_win = read_raw_domain(
                raw_root,
                "margin_detail",
                date_col="trade_date",
                start_date=yr_win_start,
                end_date=yr_end,
            )
            if ready_dates_by_source is not None and not md_yr_win.is_empty():
                md_ready = ready_dates_by_source.get("margin_detail", set())
                md_yr_win = (
                    md_yr_win.filter(pl.col("trade_date").is_in(sorted(md_ready)))
                    if md_ready
                    else md_yr_win.clear()
                )
            ti_yr_win = read_raw_domain(
                raw_root,
                "top_inst",
                date_col="trade_date",
                start_date=yr_win_start,
                end_date=yr_end,
            )
            bt_yr_win = read_raw_domain(
                raw_root,
                "block_trade",
                date_col="trade_date",
                start_date=yr_win_start,
                end_date=yr_end,
            )
            timings["raw_io_s"] += time.perf_counter() - t_io2

            t_m4 = time.perf_counter()
            mf_margin_win = compute_moneyflow_and_margin_panel(
                daily_df=daily_yr_win,
                moneyflow_df=mf_yr_win,
                margin_detail_df=md_yr_win,
                stock_basic_df=stock_basic_df,
                as_of_date=yr_end,
            )
            del mf_yr_win, md_yr_win
            top_inst_raw_win, inst_1d_agg_win = build_top_inst_raw_and_1d_summary(
                ti_yr_win,
                as_of_date=yr_end,
                stock_basic_df=stock_basic_df,
                tier_status=top_inst_tier_status,
            )
            del ti_yr_win
            block_full_win = build_block_trade_panel(
                bt_yr_win,
                daily_yr_win,
                as_of_date=yr_end,
                stock_basic_df=stock_basic_df,
            )
            del bt_yr_win

            # 落盘本年 3 张按日大明细表
            t_wm = time.perf_counter()
            mfm_yr = (
                mf_margin_win.filter(pl.col("trade_date").dt.year() == yr)
                if not mf_margin_win.is_empty()
                else create_empty_polars_df("symbol_details/moneyflow_margin")
            )
            if not mfm_yr.is_empty():
                p_mfm = (
                    final_dir
                    / "symbol_details/moneyflow_margin"
                    / f"year={yr}"
                    / "part.parquet"
                )
                _write_final_snapshot_part(
                    mfm_yr, "symbol_details/moneyflow_margin", p_mfm
                )
                mfm_final_map[yr] = p_mfm
            del mfm_yr

            tli_yr = (
                top_inst_raw_win.filter(pl.col("trade_date").dt.year() == yr)
                if not top_inst_raw_win.is_empty()
                else create_empty_polars_df("symbol_details/top_list_inst")
            )
            if not tli_yr.is_empty():
                p_tli = (
                    final_dir
                    / "symbol_details/top_list_inst"
                    / f"year={yr}"
                    / "part.parquet"
                )
                _write_final_snapshot_part(
                    tli_yr, "symbol_details/top_list_inst", p_tli
                )
                tli_final_map[yr] = p_tli
            del tli_yr, top_inst_raw_win

            blk_yr = (
                block_full_win.filter(pl.col("trade_date").dt.year() == yr)
                if not block_full_win.is_empty()
                else create_empty_polars_df("symbol_details/block_trade")
            )
            if not blk_yr.is_empty():
                p_blk = (
                    final_dir
                    / "symbol_details/block_trade"
                    / f"year={yr}"
                    / "part.parquet"
                )
                _write_final_snapshot_part(blk_yr, "symbol_details/block_trade", p_blk)
                blk_final_map[yr] = p_blk
            del blk_yr
            timings["parquet_write_s"] += time.perf_counter() - t_wm

            open_dates_yr_win = [
                d for d in full_sse_open_dates if yr_win_start <= d <= yr_end
            ]
            cs_after_m4_yr = _backfill_cross_section_m4_columns(
                target_cs_df=cs_yr,
                extended_cs_df=cs_yr,
                mf_margin_df=mf_margin_win,
                open_dates=open_dates_yr_win,
                full_sse_open_dates=full_sse_open_dates,
                sse_cal_min_date=sse_cal_min_date,
                daily_df=daily_yr_win,
                daily_basic_df=fs_for_ht_df,
                income_df=income_df,
                balancesheet_df=balancesheet_df,
                cashflow_df=cashflow_df,
                fina_indicator_df=fina_indicator_df,
                dividend_df=dividend_df,
                holdernumber_df=holdernumber_df,
                holdertrade_df=holdertrade_df,
                pledge_df=pledge_df,
                repurchase_df=repurchase_df,
                block_trade_df=block_full_win,
                inst_1d_agg=inst_1d_agg_win,
                as_of_date=compute_end,
                top_inst_tier_status=top_inst_tier_status,
                top_inst_missing_dates=top_inst_missing_dates,
                ready_map=ready_map,
                ready_dates_by_source=ready_dates_by_source,
                failed_dates_by_source=failed_dates_by_source,
                preindexed_fin=preindexed_fin_all,
                fin_carry_state=fin_carry_state_all,
            )
            del daily_yr_win, mf_margin_win, block_full_win, inst_1d_agg_win, cs_yr

            sec_out_yr = backfill_sector_daily_metrics_m4(
                sec_yr,
                cs_after_m4_yr,
                moneyflow_failed_dates=mf_failed_dates,
            )
            timings["stage_d_m4_backfill_s"] += time.perf_counter() - t_m4
        else:
            cs_after_m4_yr = cs_yr
            sec_out_yr = sec_yr

        # Step 5：五维量价风控灯 + 四维评分 + Numba 原地按日排秩双榜
        t_s5 = time.perf_counter()
        cs_scored_yr = compute_cross_section_scores(
            cross_section_df=cs_after_m4_yr,
            price_features_df=pf_thin_yr,
            limit_daily_status_df=lds_yr,
            sector_metrics_df=sec_out_yr,
            forecast_express_df=fe_for_scoring,
            w2_ready_dates=w2_ready_dates,
            w3_ready_dates=w3_ready_dates,
            target_dates=None,
        )
        timings["stage_d_scoring_s"] += time.perf_counter() - t_s5
        del cs_after_m4_yr, pf_thin_yr, lds_yr

        t_w3 = time.perf_counter()
        if not cs_scored_yr.is_empty():
            p_cs = final_dir / "daily_cross_section" / f"year={yr}" / "part.parquet"
            row_counts["daily_cross_section"] = row_counts.get(
                "daily_cross_section", 0
            ) + _write_final_snapshot_part(cs_scored_yr, "daily_cross_section", p_cs)
            cs_final_map[yr] = p_cs
        if not sec_out_yr.is_empty():
            p_sec = final_dir / "sector_daily_metrics" / f"year={yr}" / "part.parquet"
            row_counts["sector_daily_metrics"] = row_counts.get(
                "sector_daily_metrics", 0
            ) + _write_final_snapshot_part(sec_out_yr, "sector_daily_metrics", p_sec)
            sec_final_map[yr] = p_sec
        timings["parquet_write_s"] += time.perf_counter() - t_w3

        del cs_scored_yr, sec_out_yr, sec_yr
        gc.collect()

    del sector_metrics_pre_m4
    prebuilt_files["daily_cross_section"] = cs_final_map
    prebuilt_files["sector_daily_metrics"] = sec_final_map
    if not skip_m4:
        if mfm_final_map or include_empty_m4:
            prebuilt_files["symbol_details/moneyflow_margin"] = mfm_final_map
        if tli_final_map or include_empty_m4:
            prebuilt_files["symbol_details/top_list_inst"] = tli_final_map
        if blk_final_map or include_empty_m4:
            prebuilt_files["symbol_details/block_trade"] = blk_final_map

    return StreamingFullPipelineResult(
        prebuilt_table_files=prebuilt_files,
        small_table_payloads=small_payloads,
        timings_s={k: round(v, 3) for k, v in timings.items()},
        row_counts=row_counts,
    )


__all__ = [
    "DEFAULT_STREAM_BATCH_SYMS",
    "DEFAULT_STREAM_ROW_THRESHOLD",
    "StreamingFullPipelineResult",
    "run_streaming_full_init_pipeline",
]
