"""Tushare Pro 2000 积分财报/预告快报/筹码/大宗采集清洗器（接口 #19-#31）与 16 哈希分桶工具。"""

from __future__ import annotations

import zlib
from datetime import date, timedelta
from typing import Any

import polars as pl

from stock_a.pro_v2.client.rate_limiter import today_shanghai
from stock_a.pro_v2.client.rate_limiter import split_date_range
from stock_a.pro_v2.client.tushare_full_fields import (
    BALANCESHEET_FULL_COLS,
    CASHFLOW_FULL_COLS,
    DIVIDEND_FULL_COLS,
    EXPRESS_FULL_COLS,
    FINA_INDICATOR_FULL_COLS,
    INCOME_FULL_COLS,
    STK_HOLDERTRADE_FULL_COLS,
    TUSHARE_32_FULL_FIELD_TUPLES,
    get_full_fields,
)
from stock_a.pro_v2.client.tushare_market_fetcher import (
    TushareProClient,
    _concat_frames,
    _dedup_by_spec,
    _sanitize_raw_floats,
    format_ts_date,
    normalize_ts_code,
    parse_date_columns,
)
from stock_a.pro_v2.lake.schemas import (
    TUSHARE_31_UNIT_SPECS,
    apply_unit_standardization,
    create_empty_polars_df,
)

NUM_HASH_BUCKETS = 16

# 零遗漏全量采集字段常量（统一源自 tushare_full_fields 实测真相，杜绝采集阶段裁剪原始列）
STK_HOLDERTRADE_FIELDS: str = ",".join(STK_HOLDERTRADE_FULL_COLS)
INCOME_FIELDS: str = ",".join(INCOME_FULL_COLS)
BALANCESHEET_FIELDS: str = ",".join(BALANCESHEET_FULL_COLS)
CASHFLOW_FIELDS: str = ",".join(CASHFLOW_FULL_COLS)
FORECAST_FIELDS: str = ",".join(TUSHARE_32_FULL_FIELD_TUPLES["forecast"])
EXPRESS_FIELDS: str = ",".join(EXPRESS_FULL_COLS)
DIVIDEND_FIELDS: str = ",".join(DIVIDEND_FULL_COLS)
REPURCHASE_FIELDS: str = ",".join(TUSHARE_32_FULL_FIELD_TUPLES["repurchase"])
_FIN_STATEMENT_FIELDS_BY_API: dict[str, str] = {
    "income": INCOME_FIELDS,
    "balancesheet": BALANCESHEET_FIELDS,
    "cashflow": CASHFLOW_FIELDS,
}
FINA_INDICATOR_FIELDS: str = ",".join(FINA_INDICATOR_FULL_COLS)

FUNDAMENTAL_RAW_DOMAINS: dict[str, str] = {
    "income": "fundamentals/income",
    "balancesheet": "fundamentals/balancesheet",
    "cashflow": "fundamentals/cashflow",
    "fina_indicator": "fundamentals/fina_indicator",
    "dividend": "fundamentals/dividend",
    "forecast": "fundamentals/forecast",
    "express": "fundamentals/express",
}

CHIP_RAW_DOMAINS: dict[str, str] = {
    "stk_holdernumber": "chips/holdernumber",
    "top10_floatholders": "chips/top10_floatholders",
    "stk_holdertrade": "chips/holdertrade",
    "pledge_stat": "chips/pledge_stat",
    "repurchase": "chips/repurchase",
}

BUCKETED_RAW_DOMAINS: dict[str, str] = {
    **FUNDAMENTAL_RAW_DOMAINS,
    **CHIP_RAW_DOMAINS,
}


def bucket_for_ts_code(ts_code: str, *, num_buckets: int = NUM_HASH_BUCKETS) -> int:
    """对规范 ts_code 计算跨进程确定的 CRC32 哈希分桶编号（0..15）。"""
    canonical = normalize_ts_code(ts_code)
    return int(zlib.crc32(canonical.encode("ascii")) % num_buckets)


def bucket_dir_name(bucket: int) -> str:
    """格式化分桶目录名（bucket=00 .. bucket=15）。"""
    return f"bucket={bucket:02d}"


def _ensure_pit_and_update_flag(
    df: pl.DataFrame, *, use_f_ann_date: bool
) -> pl.DataFrame:
    """补齐 pit_ann_date 与 update_flag 列（P0-05：三表可见日不得早于 ann_date/f_ann_date 中较晚者，
    缺失 update_flag 保留 NULL/UNKNOWN，严禁伪造 '0'）。"""
    if df.is_empty():
        return df
    exprs: list[pl.Expr] = []
    if use_f_ann_date and "f_ann_date" in df.columns and "ann_date" in df.columns:
        exprs.append(
            pl.max_horizontal([pl.col("f_ann_date"), pl.col("ann_date")]).alias(
                "pit_ann_date"
            )
        )
    elif use_f_ann_date and "f_ann_date" in df.columns:
        exprs.append(pl.col("f_ann_date").alias("pit_ann_date"))
    elif "ann_date" in df.columns:
        exprs.append(pl.col("ann_date").alias("pit_ann_date"))
    else:
        exprs.append(pl.lit(None).cast(pl.Date).alias("pit_ann_date"))

    if "update_flag" in df.columns:
        cleaned = pl.col("update_flag").cast(pl.String, strict=False).str.strip_chars()
        exprs.append(
            pl.when(cleaned.is_null() | (cleaned == ""))
            .then(None)
            .otherwise(cleaned)
            .alias("update_flag")
        )
    else:
        exprs.append(pl.lit(None).cast(pl.String).alias("update_flag"))
    return df.with_columns(exprs)


class TushareFinChipFetcher:
    """Tushare Pro 2000 积分财报/预告快报/筹码/大宗采集清洗器（覆盖接口 #19-#31）。"""

    def __init__(self, client: TushareProClient) -> None:
        self.client = client
        self.config = client.config

    # ---------- #19-#21 income / balancesheet / cashflow ----------
    def _fetch_financial_statement(
        self,
        api_name: str,
        *,
        ts_code: str,
        start_date: date | None = None,
        end_date: date | None = None,
        report_type: str = "1",
    ) -> pl.DataFrame:
        s_dt = start_date or self.config.regime_calendar.fundamentals_start
        e_dt = end_date or today_shanghai()
        df = self.client.query_date_range_safe(
            api_name,
            s_dt,
            e_dt,
            fields=get_full_fields(api_name),
            extra_params={
                "ts_code": normalize_ts_code(ts_code),
                "report_type": report_type,
            },
        )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, api_name)
        df = parse_date_columns(df, ("ann_date", "f_ann_date", "end_date"))
        df = _ensure_pit_and_update_flag(df, use_f_ann_date=True)
        return _sanitize_raw_floats(_dedup_by_spec(df, api_name))

    def fetch_income(
        self,
        ts_code: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取合并利润表（report_type=1，去重键含 pit_ann_date 与 update_flag）。"""
        return self._fetch_financial_statement(
            "income", ts_code=ts_code, start_date=start_date, end_date=end_date
        )

    def fetch_balancesheet(
        self,
        ts_code: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取合并资产负债表（report_type=1）。"""
        return self._fetch_financial_statement(
            "balancesheet", ts_code=ts_code, start_date=start_date, end_date=end_date
        )

    def fetch_cashflow(
        self,
        ts_code: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取合并现金流量表（report_type=1，free_cashflow 强转 Float64）。"""
        return self._fetch_financial_statement(
            "cashflow", ts_code=ts_code, start_date=start_date, end_date=end_date
        )

    # ---------- #22 fina_indicator ----------
    def fetch_fina_indicator(
        self,
        ts_code: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """按双时间窗 + >=90% 自动二分拆窗拉取财务指标，仅对显式百分数白名单 / 100.0。"""
        s_dt = start_date or self.config.regime_calendar.fundamentals_start
        e_dt = end_date or today_shanghai()
        code = normalize_ts_code(ts_code)
        limit = TUSHARE_31_UNIT_SPECS["fina_indicator"].row_limit
        # 首次长窗主动一分为二，触及 >=90 行再递归二分防 100 行静默截断
        initial_windows = (
            split_date_range(s_dt, e_dt)
            if (e_dt - s_dt).days > 1460
            else [(s_dt, e_dt)]
        )
        frames: list[pl.DataFrame] = []
        for w_start, w_end in initial_windows:
            part = self.client.query_date_range_safe(
                "fina_indicator",
                w_start,
                w_end,
                fields=get_full_fields("fina_indicator"),
                extra_params={"ts_code": code},
                row_limit=limit,
            )
            if not part.is_empty():
                frames.append(part)
        df = _concat_frames(frames)
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "fina_indicator")
        df = parse_date_columns(df, ("ann_date", "end_date"))
        df = _ensure_pit_and_update_flag(df, use_f_ann_date=False)
        return _sanitize_raw_floats(_dedup_by_spec(df, "fina_indicator"))

    # ---------- #23 dividend ----------
    def fetch_dividend(
        self,
        *,
        ts_code: str | None = None,
        ann_date: date | None = None,
        ex_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取分红送股记录（支持按股、公告日或除权日）。"""
        params: dict[str, Any] = {}
        if ts_code is not None:
            params["ts_code"] = normalize_ts_code(ts_code)
        if ann_date is not None:
            params["ann_date"] = format_ts_date(ann_date)
        if ex_date is not None:
            params["ex_date"] = format_ts_date(ex_date)
        if not params:
            raise ValueError("fetch_dividend 须至少提供 ts_code、ann_date 或 ex_date")
        df = self.client.query_paginated_safe(
            "dividend",
            fields=get_full_fields("dividend"),
            params=params,
        )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "dividend")
        df = parse_date_columns(
            df,
            (
                "end_date",
                "ann_date",
                "imp_ann_date",
                "ex_date",
                "record_date",
                "pay_date",
                "div_listdate",
                "base_date",
            ),
        )
        return _sanitize_raw_floats(_dedup_by_spec(df, "dividend"))

    # ---------- #24 forecast ----------
    def fetch_forecast(
        self,
        *,
        ts_code: str | None = None,
        ann_date: date | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取业绩预告（百分数->小数，万元->元）。"""
        fc_fields = get_full_fields("forecast")
        if ann_date is not None:
            df = self.client.query_paginated_safe(
                "forecast",
                fields=fc_fields,
                params={"ann_date": format_ts_date(ann_date)},
            )
        elif ts_code is not None:
            s_dt = start_date or self.config.regime_calendar.fundamentals_start
            e_dt = end_date or today_shanghai()
            df = self.client.query_date_range_safe(
                "forecast",
                s_dt,
                e_dt,
                fields=fc_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        elif start_date is not None and end_date is not None:
            # Tushare forecast 接口强制要求 ann_date 和 ts_code 至少传其一，
            # 区间扫描须按自然日逐日调用 ann_date 以完整覆盖周末与节假日公告。
            if (end_date - start_date).days > 366:
                raise ValueError(
                    f"fetch_forecast 无 ts_code 按自然日区间扫描跨度不得超过 366 天"
                    f"（当前 {start_date}..{end_date}），历史全量请按 ts_code 分股拉取"
                )
            parts: list[pl.DataFrame] = []
            cur_d = start_date
            while cur_d <= end_date:
                part = self.client.query_paginated_safe(
                    "forecast",
                    fields=fc_fields,
                    params={"ann_date": format_ts_date(cur_d)},
                )
                if not part.is_empty():
                    parts.append(part)
                cur_d += timedelta(days=1)
            df = _concat_frames(parts)
        else:
            raise ValueError("fetch_forecast 须提供 ann_date、ts_code 或日期区间")
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "forecast")
        date_cols = [
            c for c in ("ann_date", "end_date", "first_ann_date") if c in df.columns
        ]
        df = parse_date_columns(df, date_cols)
        df = _ensure_pit_and_update_flag(df, use_f_ann_date=False)
        return _sanitize_raw_floats(_dedup_by_spec(df, "forecast"))

    # ---------- #25 express ----------
    def fetch_express(
        self,
        *,
        ts_code: str | None = None,
        ann_date: date | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取业绩快报（按 ann_date 或 ts_code；无 ts_code 区间扫描按自然日逐日拉取 ann_date；yoy_net_profit 原值保留元金额绝不 /100）。"""
        exp_fields = get_full_fields("express")
        if ann_date is not None:
            df = self.client.query_paginated_safe(
                "express",
                fields=exp_fields,
                params={"ann_date": format_ts_date(ann_date)},
            )
        elif ts_code is not None:
            s_dt = start_date or self.config.regime_calendar.fundamentals_start
            e_dt = end_date or today_shanghai()
            df = self.client.query_date_range_safe(
                "express",
                s_dt,
                e_dt,
                fields=exp_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        elif start_date is not None and end_date is not None:
            # Tushare express 接口按 start_date/end_date 裸拉缺少 ts_code 时存在限流/缺日隐患，
            # 与 fetch_forecast 对齐按自然日逐日调用 ann_date 以完整覆盖周末与节假日公告。
            if (end_date - start_date).days > 366:
                raise ValueError(
                    f"fetch_express 无 ts_code 按自然日区间扫描跨度不得超过 366 天"
                    f"（当前 {start_date}..{end_date}），历史全量请按 ts_code 分股拉取"
                )
            parts: list[pl.DataFrame] = []
            cur_d = start_date
            while cur_d <= end_date:
                part = self.client.query_paginated_safe(
                    "express",
                    fields=exp_fields,
                    params={"ann_date": format_ts_date(cur_d)},
                )
                if not part.is_empty():
                    parts.append(part)
                cur_d += timedelta(days=1)
            df = _concat_frames(parts)
        else:
            raise ValueError("fetch_express 须提供 ann_date、ts_code 或日期区间")
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "express")
        df = parse_date_columns(df, ("ann_date", "end_date"))
        df = _ensure_pit_and_update_flag(df, use_f_ann_date=False)
        return _sanitize_raw_floats(_dedup_by_spec(df, "express"))

    # ---------- #26 stk_holdernumber ----------
    def fetch_stk_holdernumber(
        self,
        *,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取股东人数变化（支持按股或按公告日区间二分拉取）。"""
        s_dt = start_date or self.config.regime_calendar.market_daily_start
        e_dt = end_date or today_shanghai()
        extra = {"ts_code": normalize_ts_code(ts_code)} if ts_code is not None else None
        df = self.client.query_date_range_safe(
            "stk_holdernumber",
            s_dt,
            e_dt,
            fields=get_full_fields("stk_holdernumber"),
            extra_params=extra,
        )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "stk_holdernumber")
        df = parse_date_columns(df, ("ann_date", "end_date"))
        return _sanitize_raw_floats(_dedup_by_spec(df, "stk_holdernumber"))

    # ---------- #27 top10_floatholders ----------
    def fetch_top10_floatholders(
        self,
        ts_code: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """按股拉取前十大流通股东（比例->小数，按 4 键去重）。"""
        s_dt = start_date or self.config.regime_calendar.market_daily_start
        e_dt = end_date or today_shanghai()
        df = self.client.query_date_range_safe(
            "top10_floatholders",
            s_dt,
            e_dt,
            fields=get_full_fields("top10_floatholders"),
            extra_params={"ts_code": normalize_ts_code(ts_code)},
        )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "top10_floatholders")
        df = parse_date_columns(df, ("ann_date", "end_date"))
        return _sanitize_raw_floats(_dedup_by_spec(df, "top10_floatholders"))

    # ---------- #28 stk_holdertrade ----------
    def fetch_stk_holdertrade(
        self,
        *,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取重要股东增减持（显式请求 begin_date/close_date，change_ratio/after_ratio->小数，缺失列强转 Float64）。"""
        s_dt = start_date or self.config.regime_calendar.market_daily_start
        e_dt = end_date or today_shanghai()
        extra = {"ts_code": normalize_ts_code(ts_code)} if ts_code is not None else None
        df = self.client.query_date_range_safe(
            "stk_holdertrade",
            s_dt,
            e_dt,
            fields=get_full_fields("stk_holdertrade"),
            extra_params=extra,
        )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "stk_holdertrade")
        df = parse_date_columns(df, ("ann_date", "begin_date", "close_date"))
        return _sanitize_raw_floats(_dedup_by_spec(df, "stk_holdertrade"))

    # ---------- #29 pledge_stat ----------
    def fetch_pledge_stat(
        self,
        *,
        ts_code: str | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取股权质押统计（万股->股，pledge_ratio->小数）。"""
        params: dict[str, Any] = {}
        if ts_code is not None:
            params["ts_code"] = normalize_ts_code(ts_code)
        if end_date is not None:
            params["end_date"] = format_ts_date(end_date)
        if not params:
            raise ValueError("fetch_pledge_stat 须至少提供 ts_code 或 end_date")
        df = self.client.query_paginated_safe(
            "pledge_stat", fields=get_full_fields("pledge_stat"), params=params
        )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "pledge_stat")
        df = parse_date_columns(df, ("end_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "pledge_stat"))

    # ---------- #30 repurchase ----------
    def fetch_repurchase(
        self,
        *,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取股票回购公告（按季/安全二分或按股拉取）。"""
        s_dt = start_date or self.config.regime_calendar.market_daily_start
        e_dt = end_date or today_shanghai()
        rep_fields = get_full_fields("repurchase")
        if ts_code is not None:
            df = self.client.query_date_range_safe(
                "repurchase",
                s_dt,
                e_dt,
                fields=rep_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        else:
            frames: list[pl.DataFrame] = []
            cursor = s_dt
            while cursor <= e_dt:
                chunk_end = min(e_dt, cursor + timedelta(days=90))
                part = self.client.query_date_range_safe(
                    "repurchase", cursor, chunk_end, fields=rep_fields
                )
                if not part.is_empty():
                    frames.append(part)
                cursor = chunk_end + timedelta(days=1)
            df = _concat_frames(frames)
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "repurchase")
        df = parse_date_columns(df, ("ann_date", "end_date", "exp_date"))
        return _sanitize_raw_floats(_dedup_by_spec(df, "repurchase"))

    # ---------- #31 block_trade ----------
    def fetch_block_trade(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取大宗交易（万股->股, 万元->元；附 row_seq 整日替换，防合法同笔误删）。"""
        limit = TUSHARE_31_UNIT_SPECS["block_trade"].row_limit
        bt_fields = get_full_fields("block_trade")
        if trade_date is not None:
            td_str = format_ts_date(trade_date)
            df = self.client.query_paginated_safe(
                "block_trade",
                fields=bt_fields,
                params={"trade_date": td_str},
                row_limit=limit,
                page_size=800,
            )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "block_trade",
                start_date,
                end_date,
                fields=bt_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
                row_limit=limit,
            )
        elif start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "block_trade",
                start_date,
                end_date,
                fields=bt_fields,
                row_limit=limit,
            )
        else:
            raise ValueError(
                "fetch_block_trade 须提供 trade_date 或 (start_date, end_date)"
            )
        return self.clean_block_trade(df)

    @staticmethod
    def clean_block_trade(raw: pl.DataFrame) -> pl.DataFrame:
        """标准化大宗交易：空表保完整 Schema，单位缩放、按全量内容确定性排序后再赋递增 row_seq。"""
        if raw.is_empty():
            return create_empty_polars_df("symbol_details/block_trade")
        df = apply_unit_standardization(raw, "block_trade")
        df = parse_date_columns(df, ("trade_date",))
        det_sort_cols = [
            c
            for c in (
                "ts_code",
                "trade_date",
                "price",
                "vol",
                "amount",
                "discount_ratio",
                "buyer",
                "seller",
            )
            if c in df.columns
        ]
        if det_sort_cols:
            df = df.sort(det_sort_cols, nulls_last=True)
        df = df.with_columns(
            (pl.int_range(pl.len()).over(["ts_code", "trade_date"]) + 1)
            .cast(pl.Int32)
            .alias("row_seq")
        )
        return _sanitize_raw_floats(_dedup_by_spec(df, "block_trade"))


__all__ = [
    "BALANCESHEET_FIELDS",
    "BUCKETED_RAW_DOMAINS",
    "CASHFLOW_FIELDS",
    "CHIP_RAW_DOMAINS",
    "DIVIDEND_FIELDS",
    "EXPRESS_FIELDS",
    "FINA_INDICATOR_FIELDS",
    "FORECAST_FIELDS",
    "FUNDAMENTAL_RAW_DOMAINS",
    "INCOME_FIELDS",
    "NUM_HASH_BUCKETS",
    "REPURCHASE_FIELDS",
    "STK_HOLDERTRADE_FIELDS",
    "TushareFinChipFetcher",
    "bucket_dir_name",
    "bucket_for_ts_code",
]
