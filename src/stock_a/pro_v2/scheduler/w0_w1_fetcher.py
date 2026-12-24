"""W0/W1 单日行情与维表采集及逐源状态（wave_source_status）落库模块。"""

from __future__ import annotations

import time
from datetime import date
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.scheduler.pg_state import (
    upsert_wave_source_status,
    upsert_wave_watermark,
)

W1_CORE_SOURCES: tuple[str, ...] = ("daily", "adj_factor", "daily_basic")


def compute_expected_listed_codes(
    stock_basic_df: pl.DataFrame | None,
    trade_date: date,
    *,
    ts_codes: list[str] | None = None,
) -> set[str]:
    """按当日日期有效证据（list_date <= trade_date 且未提前退市）计算当日应有在市证券集合。"""
    if stock_basic_df is None or stock_basic_df.is_empty():
        return set(ts_codes) if ts_codes else set()
    if "ts_code" not in stock_basic_df.columns:
        return set(ts_codes) if ts_codes else set()

    df = stock_basic_df
    if ts_codes is not None:
        df = df.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
    if "list_date" in df.columns:
        df = df.filter(
            pl.col("list_date").is_null() | (pl.col("list_date") <= trade_date)
        )
    if "delist_date" in df.columns:
        # 正式摘牌当日（delist_date == trade_date）已无日线交易，必须严格 > trade_date
        df = df.filter(
            pl.col("delist_date").is_null() | (pl.col("delist_date") > trade_date)
        )
    return {str(c) for c in df["ts_code"].cast(pl.String).drop_nulls().to_list()}


def _evaluate_code_set_coverage(
    actual_codes: set[str],
    expected_codes: set[str],
    *,
    source_name: str,
) -> tuple[str, int, int, str | None]:
    """按精确集合差集核验单源覆盖率（绝不以非空或仅行数相等冒充 READY，P0-02）。"""
    if not expected_codes:
        return (
            "WAIT_SOURCE_READY",
            0,
            len(actual_codes),
            f"缺少当日有效证券名录基线，无法核验 {source_name} 完整覆盖集合",
        )
    if not actual_codes:
        return (
            "WAIT_SOURCE_READY",
            len(expected_codes),
            0,
            f"当日 {source_name} 尚未返回有效数据",
        )
    missing_codes = sorted(expected_codes - actual_codes)
    matched_count = len(expected_codes & actual_codes)
    if missing_codes:
        preview = ", ".join(missing_codes[:5])
        return (
            "TRUNCATED",
            len(expected_codes),
            matched_count,
            f"当日 {source_name} 缺失 {len(missing_codes)}/{len(expected_codes)} 只证券（示例：{preview}）",
        )
    return ("READY", len(expected_codes), matched_count, None)


def _extract_codes(df: pl.DataFrame) -> set[str]:
    if df.is_empty() or "ts_code" not in df.columns:
        return set()
    return {str(c) for c in df["ts_code"].cast(pl.String).drop_nulls().to_list()}


def load_suspended_codes_for_date(raw_root: Any, trade_date: date) -> set[str]:
    """从 raw/suspend_d 读取当日停牌（suspend_type == 'S'）证券集合。"""
    susp_part = raw_root / "suspend_d" / f"year={trade_date.year:04d}" / "part.parquet"
    if not susp_part.is_file():
        return set()
    try:
        s_old = pl.read_parquet(susp_part).filter(pl.col("trade_date") == trade_date)
        if s_old.is_empty():
            return set()
        if "suspend_type" in s_old.columns:
            s_old = s_old.filter(
                pl.col("suspend_type").cast(pl.String).str.to_uppercase() == "S"
            )
        return _extract_codes(s_old)
    except Exception:
        return set()


def compute_expected_trading_codes(
    stock_basic_df: pl.DataFrame | None,
    trade_date: date,
    raw_root: Any,
    *,
    ts_codes: list[str] | None = None,
) -> set[str]:
    """计算指定交易日应有交易的证券代码集合（在市股剔除当日停牌股）。"""
    listed = compute_expected_listed_codes(
        stock_basic_df, trade_date, ts_codes=ts_codes
    )
    if not listed:
        return set()
    suspended = load_suspended_codes_for_date(raw_root, trade_date)
    return listed - suspended


def fetch_and_record_w0_w1_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    fetcher: Any,
    trade_date: date,
    expected_pool: int,
    ts_codes: list[str] | None,
    only_sources: set[str] | None,
    stock_basic_df: pl.DataFrame | None = None,
) -> list[dict[str, Any]]:
    """严格按顺序执行单日采集：W0_EOD_VERIFY（suspend_d）辅助判定停牌 + daily / adj_factor / daily_basic / stk_limit 集合核验。"""
    t_day = time.perf_counter()
    missing: list[dict[str, Any]] = []
    target_sources = (
        only_sources
        if only_sources is not None
        else {"daily", "suspend_d", "adj_factor", "daily_basic", "stk_limit"}
    )

    listed_codes = compute_expected_listed_codes(
        stock_basic_df, trade_date, ts_codes=ts_codes
    )
    fallback_expected = len(listed_codes) if listed_codes else expected_pool

    def _filter_codes(df: pl.DataFrame) -> pl.DataFrame:
        if ts_codes is not None and not df.is_empty() and "ts_code" in df.columns:
            return df.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
        return df

    # 先收集当日已知停牌集合（若本轮采集 suspend_d 则先拉取，否则从 raw 读取已有 suspend_d），用于精确界定 daily 应有交易池
    suspended_codes: set[str] = set()
    suspend_fetched_ok = False
    suspend_row_count = 0
    if "suspend_d" in target_sources and hasattr(fetcher, "fetch_suspend_d"):
        try:
            s_df = _filter_codes(fetcher.fetch_suspend_d(trade_date=trade_date))
            suspend_fetched_ok = True
            if not s_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "suspend_d", s_df)
                suspend_row_count = s_df.height
                if "suspend_type" in s_df.columns:
                    s_only = s_df.filter(
                        pl.col("suspend_type").cast(pl.String).str.to_uppercase() == "S"
                    )
                    suspended_codes = _extract_codes(s_only)
                else:
                    suspended_codes = _extract_codes(s_df)
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W0_EOD_VERIFY",
                    source_name="suspend_d",
                    status="READY",
                    expected_count=0,
                    actual_count=s_df.height,
                )
            else:
                # 合法空日必须显式清空同日旧 suspend_d 残留（P0-03）
                orch.snapshot_manager.merge_df_into_raw(
                    conn,
                    "suspend_d",
                    pl.DataFrame(),
                    clear_dates=[trade_date],
                )
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W0_EOD_VERIFY",
                    source_name="suspend_d",
                    status="LEGALLY_EMPTY",
                    expected_count=0,
                    actual_count=0,
                )
        except Exception as err:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W0_EOD_VERIFY",
                source_name="suspend_d",
                status="FAILED",
                expected_count=0,
                actual_count=0,
                missing_summary=str(err)[:300],
            )
            upsert_wave_watermark(
                conn,
                trade_date=trade_date,
                wave_code="W0_EOD_VERIFY",
                status="FAILED",
                row_count=0,
                detail_note=str(err)[:300],
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W0_EOD_VERIFY",
                    "source_name": "suspend_d",
                    "status": "FAILED",
                }
            )
    else:
        # 从 raw 读取同日已有停牌记录，避免补拉 daily 时误把合法停牌股判缺口
        suspended_codes = load_suspended_codes_for_date(
            orch.config.raw_root, trade_date
        )

    expected_trading_codes = listed_codes - suspended_codes

    # Step 1: 拉取 daily 并按当日应有交易集合核验（不以非空或行数相等冒充 READY）
    daily_ok = False
    daily_count = 0
    if "daily" not in target_sources:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, actual_count FROM stock.wave_source_status "
                "WHERE trade_date = %s AND wave_code = 'W1' AND source_name = 'daily'",
                (trade_date,),
            )
            prev_daily = cur.fetchone()
        if prev_daily is not None:
            daily_ok = str(prev_daily[0]) == "READY"
            daily_count = int(prev_daily[1] or 0)
    if "daily" in target_sources:
        try:
            d_df = _filter_codes(fetcher.fetch_daily(trade_date=trade_date))
            actual_daily_codes = _extract_codes(d_df)
            if not d_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "daily", d_df)
            d_status, d_exp, d_act, d_msg = _evaluate_code_set_coverage(
                actual_daily_codes,
                expected_trading_codes,
                source_name="daily",
            )
            daily_ok = d_status == "READY"
            daily_count = d_act
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="daily",
                status=d_status,
                expected_count=d_exp if listed_codes else fallback_expected,
                actual_count=d_act,
                missing_summary=d_msg,
            )
            if d_status != "READY":
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": "daily",
                        "status": d_status,
                    }
                )
        except Exception as err:
            daily_ok = False
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="daily",
                status="FAILED",
                expected_count=len(expected_trading_codes) or fallback_expected,
                actual_count=0,
                missing_summary=str(err)[:300],
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": "daily",
                    "status": "FAILED",
                }
            )

    if suspend_fetched_ok:
        upsert_wave_watermark(
            conn,
            trade_date=trade_date,
            wave_code="W0_EOD_VERIFY",
            status="READY" if daily_ok else "WAIT_SOURCE_READY",
            row_count=suspend_row_count,
            elapsed_ms=int((time.perf_counter() - t_day) * 1000),
        )

    # Step 3: 拉取 adj_factor 与 daily_basic（按当日应有交易集合精确核对，绝不非空即 READY）
    for src_name, method_name in (
        ("adj_factor", "fetch_adj_factor"),
        ("daily_basic", "fetch_daily_basic"),
    ):
        if src_name not in target_sources:
            continue
        try:
            fn = getattr(fetcher, method_name)
            src_df = _filter_codes(fn(trade_date=trade_date))
            actual_codes = _extract_codes(src_df)
            if not src_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, src_name, src_df)
            # adj_factor 与 daily_basic 至少必须覆盖当日全部非停牌应交易证券集合
            s_status, s_exp, s_act, s_msg = _evaluate_code_set_coverage(
                actual_codes,
                expected_trading_codes,
                source_name=src_name,
            )
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name=src_name,
                status=s_status,
                expected_count=s_exp if listed_codes else fallback_expected,
                actual_count=s_act,
                missing_summary=s_msg,
            )
            if s_status != "READY":
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": src_name,
                        "status": s_status,
                    }
                )
        except Exception as err:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name=src_name,
                status="FAILED",
                expected_count=len(expected_trading_codes) or fallback_expected,
                actual_count=0,
                missing_summary=str(err)[:300],
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": src_name,
                    "status": "FAILED",
                }
            )

    # Step 4: 增量拉取官方涨跌停价 stk_limit（缺股/空/异常一律入库并加入 missing 列表，不静默忽略）
    if "stk_limit" in target_sources and hasattr(fetcher, "fetch_stk_limit"):
        try:
            sl_df = _filter_codes(fetcher.fetch_stk_limit(trade_date=trade_date))
            actual_sl = _extract_codes(sl_df)
            if not sl_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "stk_limit", sl_df)
            sl_status, sl_exp, sl_act, sl_msg = _evaluate_code_set_coverage(
                actual_sl,
                expected_trading_codes,
                source_name="stk_limit",
            )
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="stk_limit",
                status=sl_status,
                expected_count=sl_exp if listed_codes else fallback_expected,
                actual_count=sl_act,
                missing_summary=sl_msg,
            )
            if sl_status != "READY":
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": "stk_limit",
                        "status": sl_status,
                    }
                )
        except Exception as err:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="stk_limit",
                status="FAILED",
                expected_count=len(expected_trading_codes) or fallback_expected,
                actual_count=0,
                missing_summary=str(err)[:300],
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": "stk_limit",
                    "status": "FAILED",
                }
            )

    # 汇总当日 W1 水印：查询当日 W1 核心三源真实状态，绝不虚标 READY
    with conn.cursor() as cur:
        cur.execute(
            "SELECT source_name, status FROM stock.wave_source_status "
            "WHERE trade_date = %s AND wave_code = 'W1'",
            (trade_date,),
        )
        w1_states = {str(r[0]): str(r[1]) for r in cur.fetchall()}

    all_w1_ready = all(w1_states.get(s) == "READY" for s in W1_CORE_SOURCES)
    any_w1_ready = any(w1_states.get(s) == "READY" for s in W1_CORE_SOURCES)
    all_w1_failed = all(w1_states.get(s) == "FAILED" for s in W1_CORE_SOURCES)
    w1_status = (
        "READY"
        if all_w1_ready
        else (
            "PARTIAL"
            if any_w1_ready
            else ("FAILED" if all_w1_failed else "WAIT_SOURCE_READY")
        )
    )
    not_ready_list = [s for s in W1_CORE_SOURCES if w1_states.get(s) != "READY"]
    upsert_wave_watermark(
        conn,
        trade_date=trade_date,
        wave_code="W1",
        status=w1_status,
        row_count=daily_count,
        elapsed_ms=int((time.perf_counter() - t_day) * 1000),
        detail_note=(
            None if all_w1_ready else f"未就绪核心源：{', '.join(not_ready_list)}"
        ),
    )
    return missing
