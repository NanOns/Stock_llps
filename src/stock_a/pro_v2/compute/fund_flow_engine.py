"""工作项 22：主力资金、北向双轨、两融、龙虎榜 1D/3D 与大宗交易全链引擎。

严格遵守：
1. 主力资金：元单位（raw 层已标准化一次），当日占比 = 主力净额 / daily.amount（vol==0 或 amount<=0 置 NULL）；
   滚动 5/10/20 日占比 = 区间总净额 / 区间总成交额（严禁对日占比求均值）。
2. 北向双轨：区分政策停披切换日、港股休市停通、真实零与数据缺失四态；仅展示净流入不展示占比。
3. 两融：市场总表强过滤 SSE+SZSE 两所齐备后汇总再差分 Δrzye；个股明细半连接 stock_basic 剔 ETF/.BJ，
   净买 = rzmre - rzche，余额差仅作交叉核验。
4. 龙虎榜：原始层保留全部重复匿名席位 (ts_code, trade_date, reason, side, seq_no) 与完整 board_span (1D/3D/MULTI_DAY/UNKNOWN)；
   1D 汇总层仅取 board_span='1D' 且 exalter=='机构专用' 按 5 键 (ts_code, trade_date, exalter, buy, sell)
   （剔除 side，消除同席位同时上榜买五与卖五的双倍计数）去重汇总；支持单项失权降级；首页 Top 10 与单股 60 日明细同源精确对账。
5. 大宗交易：保留合法同值两笔；整数分精确比较 10 * price_cents <= 9 * close_cents 判 >=10% 深折价。
"""

from __future__ import annotations

import math
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import polars as pl

from stock_a.pro_v2.compute._common import safe_float as _safe_float
from stock_a.pro_v2.config import get_default_regime_calendar
from stock_a.pro_v2.lake.schemas import create_empty_polars_df


def get_hsgt_disclosure_cutoff() -> date:
    """从制度日历合同读取北向日频净买入停披生效日（零硬编码日期）。"""
    return get_default_regime_calendar().hsgt_net_buy_discontinued_effective


_VALID_EXCHANGES_MARGIN = frozenset({"SSE", "SZSE"})
_MAIN_RESEARCH_EXCHANGES = frozenset({"SSE", "SZSE"})


def _to_cents(val: float | None) -> int | None:
    if val is None or val <= 0:
        return None
    return int(
        (Decimal(str(val)) * Decimal("100")).quantize(
            Decimal("1"), rounding=ROUND_HALF_UP
        )
    )


def is_deep_discount_exact(price: float | None, raw_close: float | None) -> bool | None:
    """用整数分精确比较 10 * price <= 9 * raw_close（恰 10% 折价命中，避开浮点误差）。"""
    p_c = _to_cents(price)
    c_c = _to_cents(raw_close)
    if p_c is None or c_c is None:
        return None
    return p_c * 10 <= c_c * 9


def _clean_finite_f64(col_name: str, df: pl.DataFrame) -> pl.Expr:
    if col_name not in df.columns:
        return pl.lit(None, dtype=pl.Float64)
    c = pl.col(col_name).cast(pl.Float64, strict=False)
    return pl.when(c.is_finite()).then(c).otherwise(None)


def compute_moneyflow_and_margin_panel(
    *,
    daily_df: pl.DataFrame | None,
    moneyflow_df: pl.DataFrame | None,
    margin_detail_df: pl.DataFrame | None,
    stock_basic_df: pl.DataFrame | None,
    as_of_date: date,
) -> pl.DataFrame:
    """构建 symbol_details/moneyflow_margin 投影表（纯 Polars 列式实现：主力资金元单位 + 两融剔 ETF/.BJ + 净买=买-还）。"""
    valid_codes_df: pl.DataFrame | None = None
    if stock_basic_df is not None and not stock_basic_df.is_empty():
        sb = stock_basic_df.with_columns(pl.col("ts_code").cast(pl.String))
        cond = (
            pl.col("ts_code").is_not_null()
            & (pl.col("ts_code") != "")
            & ~pl.col("ts_code").str.ends_with(".BJ")
        )
        if "is_bj" in sb.columns:
            cond = cond & ~pl.col("is_bj").fill_null(False).cast(pl.Boolean)
        if "exchange" in sb.columns:
            exch = pl.col("exchange").cast(pl.String).fill_null("")
            cond = cond & ((exch == "") | exch.is_in(list(_MAIN_RESEARCH_EXCHANGES)))
        valid_codes_df = sb.filter(cond).select("ts_code").unique()

    # 1. 清洗 daily (raw_amount, raw_vol)
    daily_clean: pl.DataFrame | None = None
    if daily_df is not None and not daily_df.is_empty():
        amt_col = "raw_amount" if "raw_amount" in daily_df.columns else "amount"
        vol_col = "raw_vol" if "raw_vol" in daily_df.columns else "vol"
        daily_clean = (
            daily_df.select(
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date"),
                _clean_finite_f64(amt_col, daily_df).alias("_amt"),
                _clean_finite_f64(vol_col, daily_df).alias("_vol"),
            )
            .filter(
                pl.col("ts_code").is_not_null()
                & (pl.col("ts_code") != "")
                & pl.col("trade_date").is_not_null()
                & (pl.col("trade_date") <= as_of_date)
            )
            .unique(subset=["ts_code", "trade_date"], keep="last")
        )

    # 2. 计算 moneyflow 主力净额（大单 + 特大单买减卖，元单位）
    mf_clean: pl.DataFrame | None = None
    if moneyflow_df is not None and not moneyflow_df.is_empty():
        b_lg = _clean_finite_f64("buy_lg_amount", moneyflow_df)
        b_elg = _clean_finite_f64("buy_elg_amount", moneyflow_df)
        s_lg = _clean_finite_f64("sell_lg_amount", moneyflow_df)
        s_elg = _clean_finite_f64("sell_elg_amount", moneyflow_df)
        mf = moneyflow_df.select(
            pl.col("ts_code").cast(pl.String),
            pl.col("trade_date"),
            pl.when(
                b_lg.is_not_null()
                & b_elg.is_not_null()
                & s_lg.is_not_null()
                & s_elg.is_not_null()
            )
            .then((b_lg + b_elg) - (s_lg + s_elg))
            .otherwise(None)
            .alias("moneyflow_net_yuan"),
        ).filter(
            pl.col("ts_code").is_not_null()
            & (pl.col("ts_code") != "")
            & pl.col("trade_date").is_not_null()
            & (pl.col("trade_date") <= as_of_date)
        )
        if valid_codes_df is not None:
            mf = mf.join(valid_codes_df, on="ts_code", how="semi")
        mf = mf.unique(subset=["ts_code", "trade_date"], keep="last")
        if daily_clean is not None and not daily_clean.is_empty():
            mf = mf.join(daily_clean, on=["ts_code", "trade_date"], how="left")
            mf = mf.with_columns(
                pl.when(
                    pl.col("moneyflow_net_yuan").is_not_null()
                    & pl.col("_amt").is_not_null()
                    & (pl.col("_amt") > 0)
                    & (pl.col("_vol").is_null() | (pl.col("_vol") > 0))
                )
                .then(pl.col("moneyflow_net_yuan") / pl.col("_amt"))
                .otherwise(None)
                .alias("moneyflow_net_ratio")
            ).drop(["_amt", "_vol"])
        else:
            mf = mf.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("moneyflow_net_ratio")
            )
        if not mf.is_empty():
            mf_clean = mf

    # 3. 清洗 margin_detail（半连接 stock_basic 剔 ETF/.BJ）
    mg_clean: pl.DataFrame | None = None
    if margin_detail_df is not None and not margin_detail_df.is_empty():
        mg = margin_detail_df.select(
            pl.col("ts_code").cast(pl.String),
            pl.col("trade_date"),
            _clean_finite_f64("rzye", margin_detail_df).alias("rzye"),
            _clean_finite_f64("rzmre", margin_detail_df).alias("rzmre"),
            _clean_finite_f64("rzche", margin_detail_df).alias("rzche"),
            _clean_finite_f64("rqye", margin_detail_df).alias("rqye"),
            _clean_finite_f64("rzrqye", margin_detail_df).alias("rzrqye"),
        ).filter(
            pl.col("ts_code").is_not_null()
            & (pl.col("ts_code") != "")
            & pl.col("trade_date").is_not_null()
            & (pl.col("trade_date") <= as_of_date)
        )
        if valid_codes_df is not None:
            mg = mg.join(valid_codes_df, on="ts_code", how="semi")
        mg = mg.unique(subset=["ts_code", "trade_date"], keep="last")
        if not mg.is_empty():
            mg_clean = mg

    if mf_clean is None and mg_clean is None:
        return create_empty_polars_df("symbol_details/moneyflow_margin")

    if mf_clean is not None and mg_clean is not None:
        out = mf_clean.join(
            mg_clean, on=["ts_code", "trade_date"], how="full", coalesce=True
        )
    elif mf_clean is not None:
        out = mf_clean.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias(c)
                for c in ("rzye", "rzmre", "rzche", "rqye", "rzrqye")
            ]
        )
    else:
        assert mg_clean is not None
        out = mg_clean.with_columns(
            [
                pl.lit(None, dtype=pl.Float64).alias("moneyflow_net_yuan"),
                pl.lit(None, dtype=pl.Float64).alias("moneyflow_net_ratio"),
            ]
        )

    return out.select(
        [
            "ts_code",
            "trade_date",
            "moneyflow_net_yuan",
            "moneyflow_net_ratio",
            "rzye",
            "rzmre",
            "rzche",
            "rqye",
            "rzrqye",
        ]
    ).sort(["ts_code", "trade_date"])


def compute_rolling_moneyflow_summary(
    rows: list[dict[str, Any]],
    *,
    windows: tuple[int, ...] = (5, 10, 20),
    official_trade_dates: list[date] | None = None,
) -> dict[str, Any]:
    """计算单股滚动 N 日主力资金汇总：严格按「区间总净额 / 区间总成交额」（严禁对日占比求均值）。

    P1-08：若传入 official_trade_dates，先左连接官方交易日历占位，按最近 w 个官方会话统计，
    严禁在缺日时往前多抓凑满 w 行。
    """
    by_date: dict[Any, dict[str, Any]] = {}
    for r in rows:
        td = r.get("trade_date")
        if td is not None:
            key = td.isoformat() if isinstance(td, date) else str(td)
            by_date[key] = r

    if official_trade_dates:
        ordered_keys = [
            d.isoformat() if isinstance(d, date) else str(d)
            for d in sorted(official_trade_dates)
        ]
        aligned = [by_date.get(k) for k in ordered_keys]
    else:
        ordered = sorted(rows, key=lambda x: str(x["trade_date"]))
        aligned = list(ordered)

    result: dict[str, Any] = {}
    for w in windows:
        tail = aligned[-w:] if len(aligned) >= w else aligned
        valid = [
            r
            for r in tail
            if r is not None
            and _safe_float(r.get("moneyflow_net_yuan")) is not None
            and _safe_float(r.get("raw_amount")) is not None
            and float(r["raw_amount"]) > 0
        ]
        covered = len(valid)
        if covered == 0:
            result[f"w{w}"] = {
                "window_days": w,
                "covered_days": 0,
                "is_full_coverage": False,
                "net_yuan_sum": None,
                "amount_yuan_sum": None,
                "net_ratio": None,
            }
            continue
        net_sum = sum(float(r["moneyflow_net_yuan"]) for r in valid)
        amt_sum = sum(float(r["raw_amount"]) for r in valid)
        result[f"w{w}"] = {
            "window_days": w,
            "covered_days": covered,
            "is_full_coverage": covered == w,
            "net_yuan_sum": net_sum,
            "amount_yuan_sum": amt_sum,
            "net_ratio": (net_sum / amt_sum) if amt_sum > 0 else None,
        }
    return result


def evaluate_hsgt_series(
    hsgt_df: pl.DataFrame | None,
    *,
    open_trade_dates: list[date],
    hk_closed_dates: set[date] | None = None,
    hsgt_cutoff: date | None = None,
) -> list[dict[str, Any]]:
    """北向资金双轨评估：四态分离（政策停披 / 港股停通 / 真实零 / 数据缺失），严禁输出北向成交占比。"""
    cutoff = hsgt_cutoff or get_hsgt_disclosure_cutoff()
    hk_closed = hk_closed_dates or set()
    by_date: dict[date, dict[str, Any]] = {}
    if hsgt_df is not None and not hsgt_df.is_empty():
        for row in hsgt_df.to_dicts():
            td = row.get("trade_date")
            if isinstance(td, date):
                by_date[td] = row

    out: list[dict[str, Any]] = []
    for td in sorted(open_trade_dates):
        if td >= cutoff:
            out.append(
                {
                    "trade_date": td,
                    "status": "POLICY_DISCONTINUED",
                    "hsgt_channel_closed": True,
                    "north_money_m": None,
                    "hgt_m": None,
                    "sgt_m": None,
                    "note": f"{cutoff.isoformat()} 起北向日频净买入停止披露，制度剔除出温度计",
                }
            )
            continue

        row = by_date.get(td)
        if td in hk_closed:
            out.append(
                {
                    "trade_date": td,
                    "status": "CHANNEL_CLOSED",
                    "hsgt_channel_closed": True,
                    "north_money_m": None,
                    "hgt_m": None,
                    "sgt_m": None,
                    "note": "港股休市或沪深股通关闭",
                }
            )
            continue

        if row is None:
            out.append(
                {
                    "trade_date": td,
                    "status": "DATA_MISSING",
                    "hsgt_channel_closed": False,
                    "north_money_m": None,
                    "hgt_m": None,
                    "sgt_m": None,
                    "note": "北向资金数据缺失",
                }
            )
            continue

        north = _safe_float(row.get("north_money"))
        hgt = _safe_float(row.get("hgt"))
        sgt = _safe_float(row.get("sgt"))
        if north is None:
            if hgt is not None and sgt is not None:
                north = hgt + sgt
            else:
                out.append(
                    {
                        "trade_date": td,
                        "status": "DATA_MISSING",
                        "hsgt_channel_closed": False,
                        "north_money_m": None,
                        "hgt_m": hgt,
                        "sgt_m": sgt,
                        "note": "north_money 缺失",
                    }
                )
                continue

        status = "ACTIVE_ZERO" if north == 0.0 else "ACTIVE"
        out.append(
            {
                "trade_date": td,
                "status": status,
                "hsgt_channel_closed": False,
                "north_money_m": north,
                "hgt_m": hgt,
                "sgt_m": sgt,
                "note": "真实零流入" if status == "ACTIVE_ZERO" else "OK",
            }
        )
    return out


def compute_market_margin_delta(
    margin_df: pl.DataFrame | None,
    *,
    open_trade_dates: list[date],
) -> list[dict[str, Any]]:
    """计算市场融资余额日变动 Δrzye（强过滤 SSE+SZSE 两所齐备后先汇总再与前官方交易日差分）。"""
    by_day_ex: dict[date, dict[str, float]] = {}
    if margin_df is not None and not margin_df.is_empty():
        for row in margin_df.to_dicts():
            td = row.get("trade_date")
            ex = str(row.get("exchange_id") or "").strip().upper()
            rzye = _safe_float(row.get("rzye"))
            if (
                isinstance(td, date)
                and ex in _VALID_EXCHANGES_MARGIN
                and rzye is not None
            ):
                by_day_ex.setdefault(td, {})[ex] = rzye

    out: list[dict[str, Any]] = []
    prev_total: float | None = None
    for td in sorted(open_trade_dates):
        ex_map = by_day_ex.get(td, {})
        if _VALID_EXCHANGES_MARGIN.issubset(ex_map.keys()):
            total = ex_map["SSE"] + ex_map["SZSE"]
            delta = (total - prev_total) if prev_total is not None else None
            out.append(
                {
                    "trade_date": td,
                    "sse_rzye": ex_map["SSE"],
                    "szse_rzye": ex_map["SZSE"],
                    "total_rzye": total,
                    "delta_rzye": delta,
                    "status": "READY" if delta is not None else "NO_PREV_DAY",
                }
            )
            prev_total = total
        else:
            missing = sorted(_VALID_EXCHANGES_MARGIN - set(ex_map.keys()))
            out.append(
                {
                    "trade_date": td,
                    "sse_rzye": ex_map.get("SSE"),
                    "szse_rzye": ex_map.get("SZSE"),
                    "total_rzye": None,
                    "delta_rzye": None,
                    "status": f"MISSING_EXCHANGE({','.join(missing)})",
                }
            )
            prev_total = None
    return out


def build_top_inst_raw_and_1d_summary(
    top_inst_df: pl.DataFrame | None,
    *,
    as_of_date: date,
    stock_basic_df: pl.DataFrame | None = None,
    tier_status: str = "READY",
) -> tuple[pl.DataFrame, dict[tuple[str, date], dict[str, Any]]]:
    """构建龙虎榜席位明细投影表（保留重复匿名席位与 MULTI_DAY 语义）与 1D 机构净买入汇总字典。

    - 原始明细层：保留全部记录（主键 (ts_code, trade_date, reason, side, seq_no)），不合并同额匿名席位，
      完整保留 board_span 枚举 (1D / 3D / MULTI_DAY / UNKNOWN)；
    - 1D 汇总层：仅取 board_span == '1D' 且 exalter == '机构专用'，按 5 键
      (ts_code, trade_date, exalter, buy, sell)（剔除 side，消除同席位同时出现在买五/卖五的双计）去重后再汇总净买额；
      非 1D（3D/MULTI_DAY/UNKNOWN）绝不混入当日机构净买；
    - 若 tier_status == 'UNSUPPORTED_TIER'，优雅降级返回空表与失权标记。
    """
    if (
        tier_status == "UNSUPPORTED_TIER"
        or top_inst_df is None
        or top_inst_df.is_empty()
    ):
        return create_empty_polars_df("symbol_details/top_list_inst"), {}

    valid_codes: set[str] | None = None
    if stock_basic_df is not None and not stock_basic_df.is_empty():
        valid_codes = {
            str(r["ts_code"])
            for r in stock_basic_df.to_dicts()
            if r.get("ts_code")
            and not bool(r.get("is_bj"))
            and not str(r["ts_code"]).endswith(".BJ")
        }

    detail_rows: list[dict[str, Any]] = []
    # 1D 机构专用 5 键（剔除 side）去重集合：消除同席位同时上榜买五与卖五的重复累加（P0-19）
    seen_5key: set[tuple[str, date, str, float, float]] = set()
    inst_1d_agg: dict[tuple[str, date], dict[str, Any]] = {}

    for row in top_inst_df.to_dicts():
        code = str(row.get("ts_code") or "")
        td = row.get("trade_date")
        if not code or not isinstance(td, date) or td > as_of_date:
            continue
        if valid_codes is not None and code not in valid_codes:
            continue
        if code.endswith(".BJ"):
            continue

        board_span = str(row.get("board_span") or "UNKNOWN").strip().upper()
        if board_span not in ("1D", "3D", "MULTI_DAY"):
            board_span = "UNKNOWN"
        exalter = str(row.get("exalter") or "").strip()
        side = str(row.get("side") or "").strip()
        reason = str(row.get("reason") or "").strip()
        seq_no = int(row.get("seq_no") or 0)
        buy_v = _safe_float(row.get("buy")) or 0.0
        sell_v = _safe_float(row.get("sell")) or 0.0
        net_v = _safe_float(row.get("net_buy"))
        if net_v is None:
            net_v = buy_v - sell_v

        detail_rows.append(
            {
                "ts_code": code,
                "trade_date": td,
                "board_span": board_span,
                "seq_no": seq_no,
                "exalter": exalter,
                "side": side,
                "buy": buy_v,
                "sell": sell_v,
                "net_buy": net_v,
                "reason": reason,
            }
        )

        # 仅 1D 榜单且 exalter == '机构专用' 纳入当日机构净买汇总（5 键去重，剔除 side）
        if board_span == "1D" and exalter == "机构专用":
            dedup_key = (code, td, exalter, round(buy_v, 4), round(sell_v, 4))
            if dedup_key in seen_5key:
                continue
            seen_5key.add(dedup_key)
            agg = inst_1d_agg.setdefault(
                (code, td),
                {
                    "ts_code": code,
                    "trade_date": td,
                    "inst_buy_1d": 0.0,
                    "inst_sell_1d": 0.0,
                    "inst_net_buy_1d": 0.0,
                    "dedup_seat_count": 0,
                },
            )
            agg["inst_buy_1d"] += buy_v
            agg["inst_sell_1d"] += sell_v
            agg["inst_net_buy_1d"] += buy_v - sell_v
            agg["dedup_seat_count"] += 1

    if not detail_rows:
        return create_empty_polars_df("symbol_details/top_list_inst"), {}
    return pl.DataFrame(detail_rows, infer_schema_length=None), inst_1d_agg


def compute_inst_net_buy_top_n(
    inst_1d_agg: dict[tuple[str, date], dict[str, Any]],
    *,
    trade_date: date,
    name_map: dict[str, str] | None = None,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """生成首页当日龙虎榜 1D 机构净买入 Top N（与单股 60 日明细同源精确对账）。"""
    names = name_map or {}
    day_items = [
        {
            "ts_code": rec["ts_code"],
            "name": names.get(rec["ts_code"], rec["ts_code"]),
            "trade_date": rec["trade_date"],
            "inst_buy_1d": rec["inst_buy_1d"],
            "inst_sell_1d": rec["inst_sell_1d"],
            "inst_net_buy_1d": rec["inst_net_buy_1d"],
            "dedup_seat_count": rec["dedup_seat_count"],
        }
        for (_, td), rec in inst_1d_agg.items()
        if td == trade_date and rec["inst_net_buy_1d"] > 0
    ]
    day_items.sort(key=lambda x: (-x["inst_net_buy_1d"], x["ts_code"]))
    return day_items[:limit]


def build_block_trade_panel(
    block_trade_df: pl.DataFrame | None,
    daily_df: pl.DataFrame | None,
    *,
    as_of_date: date,
    stock_basic_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """构建 symbol_details/block_trade 投影表（纯 Polars 列式实现：保留合法同值两笔，精确计算折价率；半连接过滤非 A 股代码 R2-P2-17）。"""
    if block_trade_df is None or block_trade_df.is_empty():
        return create_empty_polars_df("symbol_details/block_trade")

    row_seq_expr = (
        pl.coalesce(
            [
                pl.col("row_seq").cast(pl.Int64, strict=False),
                pl.int_range(0, pl.len(), dtype=pl.Int64),
            ]
        )
        if "row_seq" in block_trade_df.columns
        else pl.int_range(0, pl.len(), dtype=pl.Int64)
    )
    buyer_expr = (
        pl.col("buyer").cast(pl.String).fill_null("")
        if "buyer" in block_trade_df.columns
        else pl.lit("", dtype=pl.String)
    )
    seller_expr = (
        pl.col("seller").cast(pl.String).fill_null("")
        if "seller" in block_trade_df.columns
        else pl.lit("", dtype=pl.String)
    )

    bt = block_trade_df.select(
        pl.col("ts_code").cast(pl.String),
        pl.col("trade_date"),
        row_seq_expr.alias("row_seq"),
        _clean_finite_f64("price", block_trade_df).alias("price"),
        _clean_finite_f64("vol", block_trade_df).alias("vol"),
        _clean_finite_f64("amount", block_trade_df).alias("amount"),
        buyer_expr.alias("buyer"),
        seller_expr.alias("seller"),
    ).filter(
        pl.col("ts_code").is_not_null()
        & (pl.col("ts_code") != "")
        & pl.col("trade_date").is_not_null()
        & (pl.col("trade_date") <= as_of_date)
    )
    if bt.is_empty():
        return create_empty_polars_df("symbol_details/block_trade")

    # R2-P2-17：半连接 stock_basic 严格过滤可转债（123xxx/127xxx 等）与非 A 股代码
    if (
        stock_basic_df is not None
        and not stock_basic_df.is_empty()
        and "ts_code" in stock_basic_df.columns
    ):
        sb_codes = (
            stock_basic_df.select(pl.col("ts_code").cast(pl.String))
            .filter(pl.col("ts_code").is_not_null() & (pl.col("ts_code") != ""))
            .unique()
        )
        if sb_codes.is_empty():
            return create_empty_polars_df("symbol_details/block_trade")
        bt = bt.join(sb_codes, on="ts_code", how="semi")
        if bt.is_empty():
            return create_empty_polars_df("symbol_details/block_trade")

    if daily_df is not None and not daily_df.is_empty():
        close_col = "raw_close" if "raw_close" in daily_df.columns else "close"
        daily_close = (
            daily_df.select(
                pl.col("ts_code").cast(pl.String),
                pl.col("trade_date"),
                _clean_finite_f64(close_col, daily_df).alias("_raw_c"),
            )
            .filter(
                pl.col("ts_code").is_not_null()
                & (pl.col("ts_code") != "")
                & pl.col("trade_date").is_not_null()
                & (pl.col("trade_date") <= as_of_date)
                & pl.col("_raw_c").is_not_null()
                & (pl.col("_raw_c") > 0)
            )
            .unique(subset=["ts_code", "trade_date"], keep="last")
        )
        bt = bt.join(daily_close, on=["ts_code", "trade_date"], how="left")
        bt = bt.with_columns(
            pl.when(
                pl.col("price").is_not_null()
                & pl.col("_raw_c").is_not_null()
                & (pl.col("_raw_c") > 0)
            )
            .then((pl.col("_raw_c") - pl.col("price")) / pl.col("_raw_c"))
            .otherwise(None)
            .alias("discount_ratio")
        ).drop("_raw_c")
    else:
        bt = bt.with_columns(pl.lit(None, dtype=pl.Float64).alias("discount_ratio"))

    return bt.select(
        [
            "ts_code",
            "trade_date",
            "row_seq",
            "price",
            "vol",
            "amount",
            "discount_ratio",
            "buyer",
            "seller",
        ]
    )
