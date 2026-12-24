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


def fetch_and_record_w0_w1_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    fetcher: Any,
    trade_date: date,
    expected_pool: int,
    ts_codes: list[str] | None,
    only_sources: set[str] | None,
) -> list[dict[str, Any]]:
    """严格按顺序执行单日采集：先取 daily → 再 W0_EOD_VERIFY（suspend_d）→ adj_factor / daily_basic。"""
    t_day = time.perf_counter()
    missing: list[dict[str, Any]] = []
    target_sources = (
        only_sources
        if only_sources is not None
        else {"daily", "suspend_d", "adj_factor", "daily_basic", "stk_limit"}
    )

    def _filter_codes(df: pl.DataFrame) -> pl.DataFrame:
        if ts_codes is not None and not df.is_empty() and "ts_code" in df.columns:
            return df.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
        return df

    # Step 1: 先取 daily；若本轮仅补其他单源，从库内回读已有 daily 状态与行数，防清零或误标 W0_EOD_VERIFY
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
        daily_ok = True
        try:
            d_df = _filter_codes(fetcher.fetch_daily(trade_date=trade_date))
            if d_df.is_empty():
                daily_ok = False
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="daily",
                    status="WAIT_SOURCE_READY",
                    expected_count=expected_pool,
                    actual_count=0,
                    missing_summary="当日 daily 尚未返回有效行情",
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": "daily",
                        "status": "WAIT_SOURCE_READY",
                    }
                )
            else:
                orch.snapshot_manager.merge_df_into_raw(conn, "daily", d_df)
                daily_count = d_df.height
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="daily",
                    status="READY",
                    expected_count=expected_pool,
                    actual_count=daily_count,
                )
        except Exception as err:
            daily_ok = False
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="daily",
                status="FAILED",
                expected_count=expected_pool,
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

    # Step 2: 在 daily 之后执行 W0_EOD_VERIFY（拉取 suspend_d，合法空记 LEGALLY_EMPTY）
    if "suspend_d" in target_sources and hasattr(fetcher, "fetch_suspend_d"):
        try:
            s_df = _filter_codes(fetcher.fetch_suspend_d(trade_date=trade_date))
            if not s_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "suspend_d", s_df)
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
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W0_EOD_VERIFY",
                    source_name="suspend_d",
                    status="LEGALLY_EMPTY",
                    expected_count=0,
                    actual_count=0,
                )
            upsert_wave_watermark(
                conn,
                trade_date=trade_date,
                wave_code="W0_EOD_VERIFY",
                status="READY" if daily_ok else "WAIT_SOURCE_READY",
                row_count=s_df.height,
                elapsed_ms=int((time.perf_counter() - t_day) * 1000),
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

    # Step 3: 拉取 adj_factor 与 daily_basic（独立状态，单项缺失不阻塞另一项，也不虚标 W1=READY）
    for src_name, method_name in (
        ("adj_factor", "fetch_adj_factor"),
        ("daily_basic", "fetch_daily_basic"),
    ):
        if src_name not in target_sources:
            continue
        try:
            fn = getattr(fetcher, method_name)
            src_df = _filter_codes(fn(trade_date=trade_date))
            if src_df.is_empty():
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name=src_name,
                    status="WAIT_SOURCE_READY",
                    expected_count=expected_pool,
                    actual_count=0,
                    missing_summary=f"当日 {src_name} 尚未就绪（返回 0 行）",
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": src_name,
                        "status": "WAIT_SOURCE_READY",
                    }
                )
            else:
                orch.snapshot_manager.merge_df_into_raw(conn, src_name, src_df)
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name=src_name,
                    status="READY",
                    expected_count=expected_pool,
                    actual_count=src_df.height,
                )
        except Exception as err:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name=src_name,
                status="FAILED",
                expected_count=expected_pool,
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

    # Step 4: 增量拉取官方涨跌停价 stk_limit（可选增强源，不阻断 W1_CORE_SOURCES，但异常/缺失如实落库）
    if "stk_limit" in target_sources and hasattr(fetcher, "fetch_stk_limit"):
        try:
            sl_df = _filter_codes(fetcher.fetch_stk_limit(trade_date=trade_date))
            if not sl_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "stk_limit", sl_df)
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="stk_limit",
                    status="READY",
                    expected_count=expected_pool,
                    actual_count=sl_df.height,
                )
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="stk_limit",
                    status="WAIT_SOURCE_READY",
                    expected_count=expected_pool,
                    actual_count=0,
                    missing_summary="当日 stk_limit 尚未就绪（返回 0 行）",
                )
        except Exception as err:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="stk_limit",
                status="FAILED",
                expected_count=expected_pool,
                actual_count=0,
                missing_summary=str(err)[:300],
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
