"""Pro V2 全域 M4 流式物化器（工作项 25）：财报 PIT、资金筹码五灯三正向、双轨温度计与日截面回填。

职责边界：
- 从 raw/ 读取 M4 各域原始 Parquet（兼容 year=YYYY 分区、bucket=BB 分桶与单文件）；
- 在严格无未来函数（pit_ann_date <= T / trade_date <= T）约束下物化：
  1) symbol_details/moneyflow_margin、top_list_inst、block_trade、top10；
  2) symbol_details/fundamentals_pit、dividend、forecast_express；
  3) symbol_details/holdernumber、holdertrade、pledge、repurchase；
  4) market_thermometer（用完整预热窗口计算 250 日滚动分位，落盘时仅取 target_dates，保证断档/跨年与全量 100% 等价）；
- 逐日严格 PIT 回填 daily_cross_section 的 moneyflow_net_yuan、moneyflow_net_ratio、
  f_score、sue、sloan_accrual、risk_flags、risk_valid_mask、positive_flags、positive_valid_mask。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from stock_a.pro_v2.client.tushare_fin_chip_fetcher import BUCKETED_RAW_DOMAINS
from stock_a.pro_v2.compute.chips_lights_engine import (
    evaluate_symbol_five_lights_and_three_positives,
)
from stock_a.pro_v2.compute.financial_pit_engine import (
    build_forecast_express_panel,
    build_fundamentals_pit_table,
    filter_pit_dividends,
    select_pit_statement_periods,
)
from stock_a.pro_v2.compute.fund_flow_engine import (
    build_block_trade_panel,
    build_top_inst_raw_and_1d_summary,
    compute_moneyflow_and_margin_panel,
)
from stock_a.pro_v2.compute.thermometer_engine import compute_market_thermometer_series
from stock_a.pro_v2.lake.schemas import create_empty_polars_df, sanitize_df


def read_raw_domain(
    raw_root: Path,
    domain: str,
    *,
    date_col: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
) -> pl.DataFrame:
    """统一读取 raw/ 下的单文件、year=YYYY 分区或 bucket=BB 分桶域，无文件时返回空 DataFrame。"""
    single_file = raw_root / f"{domain}.parquet"
    domain_dir = (
        raw_root / BUCKETED_RAW_DOMAINS[domain]
        if domain in BUCKETED_RAW_DOMAINS
        else raw_root / domain
    )
    if not domain_dir.is_dir() and domain in BUCKETED_RAW_DOMAINS:
        domain_dir = raw_root / domain

    files: list[Path] = []
    if domain_dir.is_dir():
        year_files = sorted(domain_dir.glob("year=*/part.parquet"))
        if year_files:
            for p in year_files:
                y_tag = p.parent.name
                if y_tag.startswith("year="):
                    try:
                        y_num = int(y_tag[5:])
                    except ValueError:
                        y_num = None
                    if y_num is not None:
                        if start_date is not None and y_num < start_date.year:
                            continue
                        if end_date is not None and y_num > end_date.year:
                            continue
                files.append(p)
        else:
            bucket_files = sorted(domain_dir.glob("bucket=*/part.parquet"))
            if bucket_files:
                files.extend(bucket_files)
            else:
                files.extend(sorted(domain_dir.glob("*.parquet")))
    elif single_file.is_file():
        files.append(single_file)

    if not files:
        return pl.DataFrame()

    if len(files) == 1:
        df = pl.read_parquet(files[0])
    else:
        try:
            lf = pl.scan_parquet(files, hive_partitioning=False)
            if date_col and date_col in lf.collect_schema().names():
                if start_date is not None:
                    lf = lf.filter(pl.col(date_col) >= start_date)
                if end_date is not None:
                    lf = lf.filter(pl.col(date_col) <= end_date)
            return lf.collect()
        except Exception:
            frames = [pl.read_parquet(p) for p in files]
            df = pl.concat(frames, how="vertical_relaxed")

    if date_col and date_col in df.columns:
        if start_date is not None:
            df = df.filter(pl.col(date_col) >= start_date)
        if end_date is not None:
            df = df.filter(pl.col(date_col) <= end_date)
    return df


def _group_rows_by_ts_code(df: pl.DataFrame | None) -> dict[str, list[dict[str, Any]]]:
    if df is None or df.is_empty() or "ts_code" not in df.columns:
        return {}
    out: dict[str, list[dict[str, Any]]] = {}
    for row in df.to_dicts():
        code = str(row.get("ts_code") or "")
        if code:
            out.setdefault(code, []).append(row)
    return out


def _build_dividend_projection(
    dividend_df: pl.DataFrame | None, *, as_of_date: date
) -> pl.DataFrame:
    pit_rows = filter_pit_dividends(dividend_df, as_of_date=as_of_date)
    if not pit_rows:
        return create_empty_polars_df("symbol_details/dividend")
    norm: list[dict[str, Any]] = []
    for r in pit_rows:
        eff_ann = r.get("ann_date") or r.get("imp_ann_date")
        if eff_ann is None or r.get("end_date") is None or not r.get("ts_code"):
            continue
        norm.append(
            {
                "ts_code": r.get("ts_code"),
                "end_date": r.get("end_date"),
                "ann_date": eff_ann,
                "imp_ann_date": r.get("imp_ann_date"),
                "ex_date": r.get("ex_date"),
                "div_proc": r.get("div_proc"),
                "stk_div": r.get("stk_div"),
                "cash_div_tax": r.get("cash_div_tax"),
            }
        )
    if not norm:
        return create_empty_polars_df("symbol_details/dividend")
    return sanitize_df(
        pl.DataFrame(norm, infer_schema_length=None), "symbol_details/dividend"
    )


def _build_simple_detail_projection(
    raw_df: pl.DataFrame | None,
    *,
    table_name: str,
    date_col: str,
    as_of_date: date,
) -> pl.DataFrame:
    if raw_df is None or raw_df.is_empty():
        return create_empty_polars_df(table_name)
    df = raw_df
    if date_col in df.columns:
        df = df.filter(
            pl.col(date_col).is_not_null() & (pl.col(date_col) <= as_of_date)
        )
    if df.is_empty():
        return create_empty_polars_df(table_name)
    return sanitize_df(df, table_name)


def materialize_m4_domain(
    *,
    raw_root: Path,
    price_features_df: pl.DataFrame,
    full_cross_section_df: pl.DataFrame,
    target_cross_section_df: pl.DataFrame,
    full_limit_events_df: pl.DataFrame,
    extended_cs_df: pl.DataFrame | None = None,
    stock_basic_df: pl.DataFrame,
    trade_cal_df: pl.DataFrame,
    daily_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None,
    as_of_date: date,
    warmup_start: date,
    target_dates: list[date] | None = None,
    include_empty_tables: bool = False,
    top_inst_tier_status: str = "READY",
    source_ready_flags: dict[str, bool] | None = None,
    top_inst_missing_dates: set[date] | None = None,
    ready_dates_by_source: dict[str, set[date]] | None = None,
) -> tuple[pl.DataFrame, dict[str, pl.DataFrame]]:
    """统一物化工作项 20–24 全域表，并逐日严格 PIT 回填 target_cross_section_df。

    参数说明：
    - full_cross_section_df / full_limit_events_df / price_features_df：含完整预热窗口，
      供双轨市场温度计 250 日分位滚动计算，确保增量/断档/跨年与全量计算 100% 等价；
    - target_cross_section_df：本轮需落盘的截面行（全量初始化为全部日期，日更为 dirty_dates）；
    - target_dates：若非空，则时序派生表（market_thermometer 等）仅输出这些日期以适配 UPSERT_DATES。
    """
    ready_map = source_ready_flags or {}

    # 1. 读取 raw/ 中的 M4 原始域
    index_daily_df = read_raw_domain(
        raw_root,
        "index_daily",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )
    moneyflow_df = read_raw_domain(
        raw_root,
        "moneyflow",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )
    hsgt_df = read_raw_domain(
        raw_root,
        "moneyflow_hsgt",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )
    margin_df = read_raw_domain(
        raw_root,
        "margin",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )
    margin_detail_df = read_raw_domain(
        raw_root,
        "margin_detail",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )
    top_inst_df = read_raw_domain(
        raw_root,
        "top_inst",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )
    block_trade_df = read_raw_domain(
        raw_root,
        "block_trade",
        date_col="trade_date",
        start_date=warmup_start,
        end_date=as_of_date,
    )

    # 财报与筹码域（历史纵深长，按 as_of_date 在计算期严格 PIT 过滤）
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

    payloads: dict[str, pl.DataFrame] = {}

    # 2. 资金流与两融明细（symbol_details/moneyflow_margin）
    mf_margin_full = compute_moneyflow_and_margin_panel(
        daily_df=daily_df,
        moneyflow_df=moneyflow_df,
        margin_detail_df=margin_detail_df,
        stock_basic_df=stock_basic_df,
        as_of_date=as_of_date,
    )
    mf_margin_out = (
        mf_margin_full.filter(pl.col("trade_date").is_in(target_dates))
        if (target_dates is not None and not mf_margin_full.is_empty())
        else mf_margin_full
    )
    if not mf_margin_out.is_empty() or include_empty_tables:
        payloads["symbol_details/moneyflow_margin"] = sanitize_df(
            mf_margin_out, "symbol_details/moneyflow_margin"
        )

    # 3. 龙虎榜机构明细与 1D 机构净买入汇总
    top_inst_raw_df, inst_1d_agg = build_top_inst_raw_and_1d_summary(
        top_inst_df,
        as_of_date=as_of_date,
        stock_basic_df=stock_basic_df,
        tier_status=top_inst_tier_status,
    )
    top_inst_out = (
        top_inst_raw_df.filter(pl.col("trade_date").is_in(target_dates))
        if (target_dates is not None and not top_inst_raw_df.is_empty())
        else top_inst_raw_df
    )
    if not top_inst_out.is_empty() or include_empty_tables:
        payloads["symbol_details/top_list_inst"] = sanitize_df(
            top_inst_out, "symbol_details/top_list_inst"
        )

    # 4. 大宗交易明细
    block_full_df = build_block_trade_panel(
        block_trade_df, daily_df, as_of_date=as_of_date
    )
    block_out = (
        block_full_df.filter(pl.col("trade_date").is_in(target_dates))
        if (target_dates is not None and not block_full_df.is_empty())
        else block_full_df
    )
    if not block_out.is_empty() or include_empty_tables:
        payloads["symbol_details/block_trade"] = sanitize_df(
            block_out, "symbol_details/block_trade"
        )

    # 5. 双轨市场温度计（先用完整预热窗口计算 250 日分位，再按 target_dates 截断落盘）
    open_dates: list[date] = []
    if not trade_cal_df.is_empty() and "trade_date" in trade_cal_df.columns:
        cal_open = (
            trade_cal_df.filter(
                (pl.col("is_open") == 1)
                & (pl.col("trade_date") >= warmup_start)
                & (pl.col("trade_date") <= as_of_date)
            )
            .select("trade_date")
            .unique()
            .sort("trade_date")["trade_date"]
            .to_list()
        )
        open_dates = cal_open
    if not open_dates and not full_cross_section_df.is_empty():
        open_dates = sorted(full_cross_section_df["trade_date"].unique().to_list())

    thermo_full = compute_market_thermometer_series(
        open_trade_dates=open_dates,
        index_daily_df=index_daily_df if not index_daily_df.is_empty() else None,
        daily_cross_section_df=full_cross_section_df
        if not full_cross_section_df.is_empty()
        else None,
        limit_events_df=full_limit_events_df
        if not full_limit_events_df.is_empty()
        else None,
        price_features_df=price_features_df
        if not price_features_df.is_empty()
        else None,
        hsgt_df=hsgt_df if not hsgt_df.is_empty() else None,
        margin_df=margin_df if not margin_df.is_empty() else None,
    )
    thermo_out = (
        thermo_full.filter(pl.col("trade_date").is_in(target_dates))
        if (target_dates is not None and not thermo_full.is_empty())
        else thermo_full
    )
    if not thermo_out.is_empty() or include_empty_tables:
        payloads["market_thermometer"] = sanitize_df(thermo_out, "market_thermometer")

    # 同步将指数收盘价投影至不可变快照 dims/index_daily，供观察池等只读消费端在统一快照租约内读取
    if not index_daily_df.is_empty() and {"ts_code", "trade_date", "close"}.issubset(
        set(index_daily_df.columns)
    ):
        payloads["dims/index_daily"] = (
            index_daily_df.select(["ts_code", "trade_date", "close"])
            .unique(subset=["ts_code", "trade_date"], keep="last")
            .sort(["ts_code", "trade_date"])
        )

    # 6. 财报与筹码明细表（按 as_of_date 落盘，API 读时再按请求日 T 严防穿越）
    latest_sw_l1_map: dict[str, str | None] = {}
    if not full_cross_section_df.is_empty():
        latest_cs_rows = (
            full_cross_section_df.sort(["ts_code", "trade_date"])
            .group_by("ts_code")
            .agg(pl.col("sw_l1_code").last().alias("sw_l1_code"))
        )
        for rec in latest_cs_rows.to_dicts():
            code = str(rec.get("ts_code") or "")
            if code:
                latest_sw_l1_map[code] = (
                    str(rec["sw_l1_code"]) if rec.get("sw_l1_code") else None
                )

    has_fin_raw = any(
        not df.is_empty()
        for df in (income_df, balancesheet_df, cashflow_df, fina_indicator_df)
    )
    if has_fin_raw:
        # P0-07：保留每个 (ts_code, end_date, pit_ann_date) 历史公告与修订版本，不覆盖旧版亦不贴回未来复合因子
        from stock_a.pro_v2.compute.financial_pit_engine import (
            build_fundamentals_pit_history_table,
        )

        fund_pit_df = build_fundamentals_pit_history_table(
            as_of_date=as_of_date,
            income_df=income_df,
            balancesheet_df=balancesheet_df,
            cashflow_df=cashflow_df,
            fina_indicator_df=fina_indicator_df,
        )
        if not fund_pit_df.is_empty() or include_empty_tables:
            payloads["symbol_details/fundamentals_pit"] = sanitize_df(
                fund_pit_df, "symbol_details/fundamentals_pit"
            )
    elif include_empty_tables:
        payloads["symbol_details/fundamentals_pit"] = create_empty_polars_df(
            "symbol_details/fundamentals_pit"
        )

    div_proj = _build_dividend_projection(dividend_df, as_of_date=as_of_date)
    if not div_proj.is_empty() or include_empty_tables:
        payloads["symbol_details/dividend"] = div_proj

    fe_rows = build_forecast_express_panel(
        forecast_df, express_df, as_of_date=as_of_date
    )
    fe_proj = (
        sanitize_df(
            pl.DataFrame(fe_rows, infer_schema_length=None),
            "symbol_details/forecast_express",
        )
        if fe_rows
        else create_empty_polars_df("symbol_details/forecast_express")
    )
    if not fe_proj.is_empty() or include_empty_tables:
        payloads["symbol_details/forecast_express"] = fe_proj

    for tbl, raw_df, dcol in (
        ("symbol_details/holdernumber", holdernumber_df, "ann_date"),
        ("symbol_details/holdertrade", holdertrade_df, "ann_date"),
        ("symbol_details/pledge", pledge_df, "end_date"),
        ("symbol_details/repurchase", repurchase_df, "ann_date"),
        ("symbol_details/top10", top10_df, "ann_date"),
    ):
        proj = _build_simple_detail_projection(
            raw_df, table_name=tbl, date_col=dcol, as_of_date=as_of_date
        )
        if not proj.is_empty() or include_empty_tables:
            payloads[tbl] = proj

    # 7. 回填 target_cross_section_df（严格按每个 trade_date 当日 PIT 评估，零未来泄露）
    cs_out = _backfill_cross_section_m4_columns(
        target_cs_df=target_cross_section_df,
        extended_cs_df=extended_cs_df,
        mf_margin_df=mf_margin_full,
        open_dates=open_dates,
        daily_df=daily_df,
        daily_basic_df=daily_basic_df,
        income_df=income_df,
        balancesheet_df=balancesheet_df,
        cashflow_df=cashflow_df,
        fina_indicator_df=fina_indicator_df,
        dividend_df=dividend_df,
        holdernumber_df=holdernumber_df,
        holdertrade_df=holdertrade_df,
        pledge_df=pledge_df,
        repurchase_df=repurchase_df,
        block_trade_df=block_full_df,
        inst_1d_agg=inst_1d_agg,
        as_of_date=as_of_date,
        top_inst_tier_status=top_inst_tier_status,
        top_inst_missing_dates=top_inst_missing_dates,
        ready_map=ready_map,
        ready_dates_by_source=ready_dates_by_source,
    )
    return cs_out, payloads


def _backfill_cross_section_m4_columns(
    *,
    target_cs_df: pl.DataFrame,
    extended_cs_df: pl.DataFrame | None,
    mf_margin_df: pl.DataFrame,
    open_dates: list[date],
    daily_df: pl.DataFrame,
    daily_basic_df: pl.DataFrame | None,
    income_df: pl.DataFrame,
    balancesheet_df: pl.DataFrame,
    cashflow_df: pl.DataFrame,
    fina_indicator_df: pl.DataFrame,
    dividend_df: pl.DataFrame,
    holdernumber_df: pl.DataFrame,
    holdertrade_df: pl.DataFrame,
    pledge_df: pl.DataFrame,
    repurchase_df: pl.DataFrame,
    block_trade_df: pl.DataFrame,
    inst_1d_agg: dict[tuple[str, date], dict[str, Any]],
    as_of_date: date,
    top_inst_tier_status: str,
    top_inst_missing_dates: set[date] | None,
    ready_map: dict[str, bool],
    ready_dates_by_source: dict[str, set[date]] | None = None,
) -> pl.DataFrame:
    """逐日严格 PIT 回填 daily_cross_section 的资金流、财务三维与五灯三正向掩码。"""
    if target_cs_df.is_empty():
        return target_cs_df

    cs = target_cs_df.with_columns(pl.col("ts_code").cast(pl.String))

    # 7.1 资金流列回填（按 (trade_date, ts_code) 精确左连接，无未来信息）
    if not mf_margin_df.is_empty():
        mf_cols = mf_margin_df.select(
            [
                pl.col("trade_date"),
                pl.col("ts_code").cast(pl.String),
                pl.col("moneyflow_net_yuan").alias("_mf_net"),
                pl.col("moneyflow_net_ratio").alias("_mf_ratio"),
            ]
        )
        cs = (
            cs.join(mf_cols, on=["trade_date", "ts_code"], how="left")
            .with_columns(
                [
                    pl.coalesce(["_mf_net", "moneyflow_net_yuan"]).alias(
                        "moneyflow_net_yuan"
                    ),
                    pl.coalesce(["_mf_ratio", "moneyflow_net_ratio"]).alias(
                        "moneyflow_net_ratio"
                    ),
                ]
            )
            .drop(["_mf_net", "_mf_ratio"])
        )

    # 7.2 预分组筹码/大宗/行情/股本，按目标日 td 逐日严格 PIT 评估五灯三正向与 F-Score/SUE/Sloan
    has_fin = any(
        not df.is_empty()
        for df in (income_df, balancesheet_df, cashflow_df, fina_indicator_df)
    )
    has_chip_or_flow = any(
        not df.is_empty()
        for df in (
            holdernumber_df,
            holdertrade_df,
            pledge_df,
            repurchase_df,
            block_trade_df,
        )
    ) or bool(inst_1d_agg)

    if not has_fin and not has_chip_or_flow:
        return sanitize_df(cs, "daily_cross_section")

    pledge_by_sym = _group_rows_by_ts_code(pledge_df)
    ht_by_sym = _group_rows_by_ts_code(holdertrade_df)
    hn_by_sym = _group_rows_by_ts_code(holdernumber_df)
    rep_by_sym = _group_rows_by_ts_code(repurchase_df)
    blk_by_sym = _group_rows_by_ts_code(block_trade_df)

    # 纯 Polars 按股聚合有序 (dates, vals) 索引，彻底消灭整表 daily / daily_basic .to_dicts() 内存峰值
    def _build_sorted_series_by_sym(
        src_df: pl.DataFrame | None, val_col: str
    ) -> dict[str, tuple[list[date], list[float]]]:
        if src_df is None or src_df.is_empty() or val_col not in src_df.columns:
            return {}
        agg = (
            src_df.select(
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date"),
                pl.col(val_col).cast(pl.Float64, strict=False).alias("_v"),
            )
            .filter(
                pl.col("ts_code").is_not_null()
                & (pl.col("ts_code") != "")
                & pl.col("trade_date").is_not_null()
                & pl.col("_v").is_not_null()
                & pl.col("_v").is_finite()
                & (pl.col("_v") > 0)
            )
            .unique(subset=["ts_code", "trade_date"], keep="last")
            .sort(["ts_code", "trade_date"])
            .group_by("ts_code", maintain_order=False)
            .agg(pl.col("trade_date").alias("_dates"), pl.col("_v").alias("_vals"))
        )
        return {
            sym: (ds, vs)
            for sym, ds, vs in zip(
                agg["ts_code"].to_list(),
                agg["_dates"].to_list(),
                agg["_vals"].to_list(),
            )
        }

    close_col = "raw_close" if "raw_close" in daily_df.columns else "close"
    close_sorted_by_sym = _build_sorted_series_by_sym(daily_df, close_col)
    fs_sorted_by_sym = _build_sorted_series_by_sym(daily_basic_df, "float_share")

    ordered_open = sorted(open_dates)
    open_idx = {d: i for i, d in enumerate(ordered_open)}

    # 用 Polars 左连接将 is_delisting_period 挂到目标日截面，零全表 delist_map 字典开销且完整保留三态
    if (
        extended_cs_df is not None
        and not extended_cs_df.is_empty()
        and "is_delisting_period" in extended_cs_df.columns
    ):
        delist_ref = (
            extended_cs_df.select(
                pl.col("trade_date"),
                pl.col("ts_code").cast(pl.String),
                pl.col("is_delisting_period")
                .cast(pl.Boolean, strict=False)
                .alias("_is_delisting_period"),
            )
            .filter(pl.col("_is_delisting_period").is_not_null())
            .unique(subset=["trade_date", "ts_code"], keep="last")
        )
        cs = cs.join(delist_ref, on=["trade_date", "ts_code"], how="left")
    else:
        cs = cs.with_columns(
            pl.lit(None, dtype=pl.Boolean).alias("_is_delisting_period")
        )

    cs_symbols = set(cs["ts_code"].drop_nulls().unique().to_list())
    fin_change_syms_by_date: dict[date, set[str]] = {}
    if has_fin and cs_symbols:
        for fdf in (
            income_df,
            balancesheet_df,
            cashflow_df,
            fina_indicator_df,
            dividend_df,
        ):
            if fdf is None or fdf.is_empty() or "ts_code" not in fdf.columns:
                continue
            date_cols_present = [
                c
                for c in (
                    "f_ann_date",
                    "ann_date",
                    "imp_ann_date",
                    "pit_ann_date",
                    "ex_date",
                )
                if c in fdf.columns
            ]
            if not date_cols_present:
                continue
            sub_fdf = fdf.select(
                [pl.col("ts_code").cast(pl.String), *date_cols_present]
            ).filter(pl.col("ts_code").is_in(cs_symbols))
            if sub_fdf.is_empty():
                continue
            for col_c in date_cols_present:
                pairs = (
                    sub_fdf.select(["ts_code", col_c])
                    .filter(pl.col(col_c).is_not_null())
                    .unique()
                )
                for sym_v, dv in zip(
                    pairs["ts_code"].to_list(), pairs[col_c].to_list()
                ):
                    if isinstance(dv, date):
                        fin_change_syms_by_date.setdefault(dv, set()).add(sym_v)

    cs_dates = sorted(cs["trade_date"].unique().to_list())
    backfill_rows: list[dict[str, Any]] = []

    fin_details: dict[str, dict[str, Any]] = {}
    by_sym_inc: dict[str, dict[date, Any]] = {}
    by_sym_bs: dict[str, dict[date, Any]] = {}
    by_sym_cf: dict[str, dict[date, Any]] = {}
    last_fin_eval_td: date | None = None
    last_sw_l1_map: dict[str, str | None] = {}

    def _slice_fin_df(fdf: pl.DataFrame, syms: set[str]) -> pl.DataFrame:
        if fdf is None or fdf.is_empty() or "ts_code" not in fdf.columns:
            return fdf
        return fdf.filter(pl.col("ts_code").cast(pl.String).is_in(syms))

    # 首次评估前先将财报/分红表按目标股集合裁小，避免无关全市场股票干扰
    inc_scoped = _slice_fin_df(income_df, cs_symbols) if has_fin else income_df
    bs_scoped = (
        _slice_fin_df(balancesheet_df, cs_symbols) if has_fin else balancesheet_df
    )
    cf_scoped = _slice_fin_df(cashflow_df, cs_symbols) if has_fin else cashflow_df
    fi_scoped = (
        _slice_fin_df(fina_indicator_df, cs_symbols) if has_fin else fina_indicator_df
    )
    div_scoped = _slice_fin_df(dividend_df, cs_symbols) if has_fin else dividend_df

    for td in cs_dates:
        day_cs = cs.filter(pl.col("trade_date") == td)
        day_rows = day_cs.select(
            ["ts_code", "is_bj", "is_st", "sw_l1_code", "_is_delisting_period"]
        ).to_dicts()
        sw_l1_map = {
            str(r["ts_code"]): (str(r["sw_l1_code"]) if r.get("sw_l1_code") else None)
            for r in day_rows
        }

        # 按股增量刷新财报 PIT：严格对齐当日 sw_l1_map.keys()（防止未入池股提前混入或离池股残留污染 SUE 缩尾），
        # 并直接复用 build_fundamentals_pit_table 内部已选定的期间字典（消除重复 3 次全表扫描）
        if has_fin:
            day_syms = set(sw_l1_map.keys())
            dropped_syms = set(fin_details.keys()) - day_syms
            for s_drop in dropped_syms:
                fin_details.pop(s_drop, None)
                by_sym_inc.pop(s_drop, None)
                by_sym_bs.pop(s_drop, None)
                by_sym_cf.pop(s_drop, None)

            if last_fin_eval_td is None:
                dirty_fin_syms = day_syms
                is_full_fin = True
            else:
                changed_syms: set[str] = set()
                for ad, syms in fin_change_syms_by_date.items():
                    if last_fin_eval_td < ad <= td:
                        changed_syms.update(syms)
                for sym_k, sw_v in sw_l1_map.items():
                    if sym_k not in last_sw_l1_map or last_sw_l1_map[sym_k] != sw_v:
                        changed_syms.add(sym_k)
                dirty_fin_syms = changed_syms & day_syms
                is_full_fin = False

            if dirty_fin_syms:
                if is_full_fin:
                    _, new_details = build_fundamentals_pit_table(
                        as_of_date=td,
                        income_df=_slice_fin_df(inc_scoped, day_syms),
                        balancesheet_df=_slice_fin_df(bs_scoped, day_syms),
                        cashflow_df=_slice_fin_df(cf_scoped, day_syms),
                        fina_indicator_df=_slice_fin_df(fi_scoped, day_syms),
                        dividend_df=_slice_fin_df(div_scoped, day_syms),
                        sw_l1_by_symbol=sw_l1_map,
                        dividend_data_available=ready_map.get(
                            "dividend", not dividend_df.is_empty()
                        ),
                    )
                    fin_details = new_details
                    by_sym_inc = {
                        s: d.get("_inc_periods", {}) for s, d in new_details.items()
                    }
                    by_sym_bs = {
                        s: d.get("_bs_periods", {}) for s, d in new_details.items()
                    }
                    by_sym_cf = {
                        s: d.get("_cf_periods", {}) for s, d in new_details.items()
                    }
                else:
                    _, partial_details = build_fundamentals_pit_table(
                        as_of_date=td,
                        income_df=_slice_fin_df(inc_scoped, dirty_fin_syms),
                        balancesheet_df=_slice_fin_df(bs_scoped, dirty_fin_syms),
                        cashflow_df=_slice_fin_df(cf_scoped, dirty_fin_syms),
                        fina_indicator_df=_slice_fin_df(fi_scoped, dirty_fin_syms),
                        dividend_df=_slice_fin_df(div_scoped, dirty_fin_syms),
                        sw_l1_by_symbol={s: sw_l1_map.get(s) for s in dirty_fin_syms},
                        dividend_data_available=ready_map.get(
                            "dividend", not dividend_df.is_empty()
                        ),
                    )
                    for s in dirty_fin_syms:
                        if s in partial_details:
                            det_s = partial_details[s]
                            fin_details[s] = det_s
                            by_sym_inc[s] = det_s.get("_inc_periods", {})
                            by_sym_bs[s] = det_s.get("_bs_periods", {})
                            by_sym_cf[s] = det_s.get("_cf_periods", {})
                        else:
                            fin_details.pop(s, None)
                            by_sym_inc.pop(s, None)
                            by_sym_bs.pop(s, None)
                            by_sym_cf.pop(s, None)

            if (dirty_fin_syms or dropped_syms) and not is_full_fin and fin_details:
                from stock_a.pro_v2.compute.financial_pit_engine import (
                    winsorize_sue_cross_section,
                )

                winsorize_sue_cross_section(
                    [
                        fin_details[s]["sue_detail"]
                        for s in sw_l1_map
                        if s in fin_details
                    ]
                )
            last_fin_eval_td = td
            last_sw_l1_map = sw_l1_map

        idx = open_idx.get(td)
        if idx is not None:
            recent_5 = ordered_open[max(0, idx - 4) : idx + 1]
        else:
            recent_5 = [d for d in ordered_open if d <= td][-5:] or [td]

        # P0-08：按当前历史日 td 的真实历史窗口源覆盖计算 source_status 与 top_inst_missing，
        # 绝不拿最终日水印或全表非空兜底套用于历史日（无法证明否定时一律 False -> UNKNOWN）
        if ready_dates_by_source is not None:
            win30_start = td - timedelta(days=30)
            win30_open = [d for d in ordered_open if win30_start <= d <= td]
            bt_ready_dates = ready_dates_by_source.get("block_trade", set())
            bt_day_ready = bool(win30_open) and all(
                d in bt_ready_dates for d in win30_open
            )
            ti_ready_dates = ready_dates_by_source.get("top_inst", set())
            # 仅按当前历史日 td 自己的 recent_5 判定缺口，绝不混入末日全局 top_inst_missing_dates
            td_top_inst_missing = {d for d in recent_5 if d not in ti_ready_dates}
            ht_ready_dates = ready_dates_by_source.get("stk_holdertrade", set())
            rep_ready_dates = ready_dates_by_source.get("repurchase", set())
            hn_ready_dates = ready_dates_by_source.get("stk_holdernumber", set())
            plg_ready_dates = ready_dates_by_source.get("pledge_stat", set())
            # pledge_stat 严格按历史日 td 就绪证据判定，绝不用末日 ready_map 覆盖历史未采日（P0-08）
            day_source_status = {
                "pledge_stat": td in plg_ready_dates,
                "stk_holdertrade": td in ht_ready_dates,
                "block_trade": bt_day_ready,
                "repurchase": td in rep_ready_dates,
                "stk_holdernumber": td in hn_ready_dates,
            }
        else:
            td_top_inst_missing = top_inst_missing_dates
            day_source_status = {
                "pledge_stat": ready_map.get("pledge_stat", False),
                "stk_holdertrade": ready_map.get("stk_holdertrade", False),
                "block_trade": ready_map.get("block_trade", False),
                "repurchase": ready_map.get("repurchase", False),
                "stk_holdernumber": ready_map.get("stk_holdernumber", False),
            }

        for r in day_rows:
            sym = str(r["ts_code"])
            is_bj = bool(r.get("is_bj")) or sym.endswith(".BJ")
            is_st = r.get("is_st")
            sw_l1 = sw_l1_map.get(sym)

            f_score_v = None
            sue_v = None
            sloan_v = None
            det = fin_details.get(sym)
            if det:
                f_score_v = det["f_score_detail"].get("f_score")
                sue_v = det["sue_detail"].get("sue")
                sloan_v = det["sloan_detail"].get("sloan_accrual")

            # P0-12：仅按 bisect 切片 [td - 100d .. td] 供 30/90 日窗口使用，将 O(N×T²) 降至 O(N×T)
            win_lo = td - timedelta(days=100)
            c_pair = close_sorted_by_sym.get(sym)
            if c_pair is not None:
                c_ds, c_vs = c_pair
                i_lo = bisect_left(c_ds, win_lo)
                i_hi = bisect_right(c_ds, td)
                sym_close_pit = {c_ds[k]: c_vs[k] for k in range(i_lo, i_hi)}
            else:
                sym_close_pit = {}

            f_pair = fs_sorted_by_sym.get(sym)
            if f_pair is not None:
                f_ds, f_vs = f_pair
                j_lo = bisect_left(f_ds, win_lo)
                j_hi = bisect_right(f_ds, td)
                sym_fs_pit = {f_ds[k]: f_vs[k] for k in range(j_lo, j_hi)}
            else:
                sym_fs_pit = {}

            lights = evaluate_symbol_five_lights_and_three_positives(
                ts_code=sym,
                as_of_date=td,
                is_bj=is_bj,
                sw_l1_code=sw_l1,
                is_st=bool(is_st) if is_st is not None else None,
                is_delisting_period=r.get("_is_delisting_period"),
                effective_name=None,
                latest_trade_date=as_of_date,
                pledge_rows=pledge_by_sym.get(sym, []),
                holdertrade_rows=ht_by_sym.get(sym, []),
                float_share_by_date=sym_fs_pit,
                block_rows=blk_by_sym.get(sym, []),
                close_by_date=sym_close_pit,
                income_periods=by_sym_inc.get(sym, {}),
                bs_periods=by_sym_bs.get(sym, {}),
                cf_periods=by_sym_cf.get(sym, {}),
                repurchase_rows=rep_by_sym.get(sym, []),
                inst_1d_agg=inst_1d_agg,
                recent_5_trade_dates=recent_5,
                holdernumber_rows=hn_by_sym.get(sym, []),
                source_status=day_source_status,
                top_inst_tier_status=top_inst_tier_status,
                top_inst_missing_dates=td_top_inst_missing,
            )
            backfill_rows.append(
                {
                    "trade_date": td,
                    "ts_code": sym,
                    "_f_score": f_score_v,
                    "_sue": sue_v,
                    "_sloan_accrual": sloan_v,
                    "_risk_flags": lights["risk_flags"],
                    "_risk_valid_mask": lights["risk_valid_mask"],
                    "_positive_flags": lights["positive_flags"],
                    "_positive_valid_mask": lights["positive_valid_mask"],
                }
            )

    if not backfill_rows:
        return sanitize_df(cs.drop("_is_delisting_period"), "daily_cross_section")

    bf_df = pl.DataFrame(
        backfill_rows,
        schema_overrides={
            "trade_date": pl.Date,
            "ts_code": pl.String,
            "_f_score": pl.UInt8,
            "_sue": pl.Float64,
            "_sloan_accrual": pl.Float64,
            "_risk_flags": pl.UInt8,
            "_risk_valid_mask": pl.UInt8,
            "_positive_flags": pl.UInt8,
            "_positive_valid_mask": pl.UInt8,
        },
    )
    cs = (
        cs.join(bf_df, on=["trade_date", "ts_code"], how="left")
        .with_columns(
            [
                pl.coalesce(["_f_score", "f_score"]).alias("f_score"),
                pl.coalesce(["_sue", "sue"]).alias("sue"),
                pl.coalesce(["_sloan_accrual", "sloan_accrual"]).alias("sloan_accrual"),
                pl.coalesce(["_risk_flags", "risk_flags"]).alias("risk_flags"),
                pl.coalesce(["_risk_valid_mask", "risk_valid_mask"]).alias(
                    "risk_valid_mask"
                ),
                pl.coalesce(["_positive_flags", "positive_flags"]).alias(
                    "positive_flags"
                ),
                pl.coalesce(["_positive_valid_mask", "positive_valid_mask"]).alias(
                    "positive_valid_mask"
                ),
            ]
        )
        .drop(
            [
                "_is_delisting_period",
                "_f_score",
                "_sue",
                "_sloan_accrual",
                "_risk_flags",
                "_risk_valid_mask",
                "_positive_flags",
                "_positive_valid_mask",
            ]
        )
    )
    return sanitize_df(cs, "daily_cross_section")


__all__ = [
    "materialize_m4_domain",
    "read_raw_domain",
]
