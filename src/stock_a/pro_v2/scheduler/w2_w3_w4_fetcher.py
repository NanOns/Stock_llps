"""Pro V2 W1 指数复探与 W2 / W3 / W4 多波段逐源采集模块（工作项 27）。

设计纪律：
- 每源独立记录 stock.wave_source_status，严格区分：
  READY / LEGALLY_EMPTY / UNSUPPORTED_TIER / WAIT_SOURCE_READY / FAILED / TRUNCATED；
- 历史单源补缺只补拉缺失源，绝不重复拉取已 READY / LEGALLY_EMPTY 的源；
- W2 资金/榜单/大宗独立点亮，绝不阻塞 W4；
- W4 公告域按自然日扫过周末与长假，且 W4 晚于 W3 时绝不阻塞温度计与 W3；
- 若传入测试用精简 Mock fetcher（未实现某波段方法），优雅跳过以保护 Phase 1–2 既有回归测试。
"""

from __future__ import annotations

import time
from datetime import date, datetime, timedelta, timezone
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.scheduler.pg_state import (
    upsert_wave_source_status,
    upsert_wave_watermark,
)

W1_INDEX_SOURCES: tuple[str, ...] = ("index_daily",)
W2_SOURCES: tuple[str, ...] = (
    "moneyflow",
    "moneyflow_hsgt",
    "top_list",
    "top_inst",
    "block_trade",
)
W3_SOURCES: tuple[str, ...] = ("margin", "margin_detail")
W4_ANN_SOURCES: tuple[str, ...] = (
    "forecast",
    "express",
    "dividend",
    "stk_holdernumber",
    "stk_holdertrade",
    "repurchase",
)

ALL_TRACKED_WAVE_CODES: tuple[str, ...] = (
    "W0_PREOPEN",
    "W0_EOD_VERIFY",
    "W1",
    "W2",
    "W3",
    "W4",
)


def _classify_fetch_exception(exc: Exception) -> tuple[str, str]:
    """区分权限不足（UNSUPPORTED_TIER）、源未就绪（WAIT_SOURCE_READY）与真实失败（FAILED）。"""
    msg = str(exc)
    low = msg.lower()
    if (
        "permission" in low
        or "积分" in msg
        or "无权限" in msg
        or "没有接口访问权限" in msg
        or "tier" in low
    ):
        return "UNSUPPORTED_TIER", f"接口权限不足，已优雅降级：{msg[:180]}"
    if "not ready" in low or "timeout" in low or "频次" in msg or "quota" in low:
        return "WAIT_SOURCE_READY", f"来源暂未就绪或触发限频，待下轮补探：{msg[:180]}"
    return "FAILED", f"采集异常：{type(exc).__name__}: {msg[:180]}"


def _next_probe_time(minutes: int = 30) -> datetime:
    return datetime.now(timezone.utc) + timedelta(minutes=minutes)


def _should_fetch(source_name: str, only_sources: set[str] | None) -> bool:
    return only_sources is None or source_name in only_sources


def _sync_wave_watermark_from_sources(
    conn: psycopg.Connection[Any],
    *,
    trade_date: date,
    wave_code: str,
    elapsed_ms: int,
    detail_prefix: str,
    expected_sources: tuple[str, ...] | None = None,
    include_coverage_ratio: bool = False,
) -> None:
    """回查 stock.wave_source_status 按应有源集合汇总同日同波段状态，杜绝未登记源被漏算（P0-02）。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_name, status, actual_count
            FROM stock.wave_source_status
            WHERE trade_date = %s AND wave_code = %s
            """,
            (trade_date, wave_code),
        )
        rows = cur.fetchall()
    if not rows and not expected_sources:
        return
    status_by_src = {str(src): str(st) for src, st, _ in rows}
    total_rows = sum(max(0, int(cnt or 0)) for _, _, cnt in rows)

    source_universe = (
        tuple(expected_sources)
        if expected_sources
        else tuple(sorted(status_by_src.keys()))
    )
    total_sources = len(source_universe)
    done_statuses = {"READY", "LEGALLY_EMPTY"}
    tier_excluded = {
        s for s in source_universe if status_by_src.get(s) == "UNSUPPORTED_TIER"
    }
    done_count = sum(
        1 for s in source_universe if status_by_src.get(s) in done_statuses
    )
    effective_done = done_count + len(tier_excluded)
    has_failed = any(
        status_by_src.get(s) in {"FAILED", "TRUNCATED"} for s in source_universe
    )

    if done_count == total_sources:
        w_status = "READY"
    elif effective_done > 0:
        # 若存在 UNSUPPORTED_TIER 降级源导致 done_count < total_sources，诚实标 PARTIAL 而非 READY
        w_status = "PARTIAL"
    elif has_failed:
        w_status = "FAILED"
    else:
        w_status = "WAIT_SOURCE_READY"

    tier_note = (
        f"（含 {len(tier_excluded)} 项无权限降级：{', '.join(sorted(tier_excluded))}）"
        if tier_excluded
        else ""
    )
    upsert_wave_watermark(
        conn,
        trade_date=trade_date,
        wave_code=wave_code,
        status=w_status,
        row_count=total_rows,
        w4_coverage_ratio=(
            (done_count / total_sources) if include_coverage_ratio else None
        ),
        elapsed_ms=elapsed_ms,
        detail_note=f"{detail_prefix} {done_count}/{total_sources} 项就绪{tier_note}",
    )


def fetch_w1_index_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    fetcher: Any,
    trade_date: date,
    only_sources: set[str] | None = None,
) -> list[dict[str, Any]]:
    """W1 18:00 基准指数独立补探（不阻断 W1 CORE_READY）。"""
    if not _should_fetch("index_daily", only_sources):
        return []
    if not hasattr(fetcher, "fetch_index_daily"):
        return []

    missing: list[dict[str, Any]] = []
    expected_codes = set(orch.config.core_index_codes or ())
    try:
        idx_df = fetcher.fetch_index_daily(trade_date, trade_date)
        if idx_df is not None and not idx_df.is_empty():
            orch.snapshot_manager.merge_df_into_raw(conn, "index_daily", idx_df)
            actual_codes = (
                {
                    str(c)
                    for c in idx_df["ts_code"].cast(pl.String).drop_nulls().to_list()
                }
                if "ts_code" in idx_df.columns
                else set()
            )
            missing_idx = sorted(expected_codes - actual_codes)
            matched = (
                len(expected_codes & actual_codes) if expected_codes else idx_df.height
            )
            if missing_idx:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="index_daily",
                    status="TRUNCATED",
                    expected_count=len(expected_codes),
                    actual_count=matched,
                    missing_summary=f"基准指数缺 {len(missing_idx)}/{len(expected_codes)} 只：{', '.join(missing_idx[:4])}",
                    next_probe_at=_next_probe_time(30),
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W1",
                        "source_name": "index_daily",
                        "status": "TRUNCATED",
                    }
                )
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W1",
                    source_name="index_daily",
                    status="READY",
                    expected_count=len(expected_codes) or idx_df.height,
                    actual_count=matched,
                )
        else:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="index_daily",
                status="WAIT_SOURCE_READY",
                expected_count=len(expected_codes),
                actual_count=0,
                missing_summary="基准指数当日尚未发布（通常 18:00 后就绪）",
                next_probe_at=_next_probe_time(30),
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": "index_daily",
                    "status": "WAIT_SOURCE_READY",
                }
            )
    except Exception as exc:
        st, summary = _classify_fetch_exception(exc)
        upsert_wave_source_status(
            conn,
            trade_date=trade_date,
            wave_code="W1",
            source_name="index_daily",
            status=st,
            expected_count=len(orch.config.core_index_codes or ()),
            actual_count=0,
            missing_summary=summary,
            next_probe_at=_next_probe_time(30) if st != "UNSUPPORTED_TIER" else None,
        )
        if st != "UNSUPPORTED_TIER":
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": "index_daily",
                    "status": st,
                }
            )
    return missing


def fetch_w2_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    market_fetcher: Any,
    fin_fetcher: Any | None,
    trade_date: date,
    only_sources: set[str] | None = None,
    expected_trading_codes: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Wave 2（20:30 资金/北向/龙虎榜 + 21:05 大宗）：逐源独立落盘与点亮，不阻塞 W4。"""
    t0 = time.perf_counter()
    missing: list[dict[str, Any]] = []
    ready_count = 0
    attempted = 0
    total_rows = 0

    # (source_name, obj, method_name, call_kwargs, empty_is_legal)
    specs: list[tuple[str, Any, str, dict[str, Any], bool]] = [
        (
            "moneyflow",
            market_fetcher,
            "fetch_moneyflow",
            {"trade_date": trade_date},
            False,
        ),
        (
            "moneyflow_hsgt",
            market_fetcher,
            "fetch_moneyflow_hsgt",
            {"start_date": trade_date, "end_date": trade_date},
            True,
        ),
        (
            "top_list",
            market_fetcher,
            "fetch_top_list",
            {"trade_date": trade_date},
            True,
        ),
        (
            "top_inst",
            market_fetcher,
            "fetch_top_inst",
            {"trade_date": trade_date},
            True,
        ),
        (
            "block_trade",
            fin_fetcher or market_fetcher,
            "fetch_block_trade",
            {"trade_date": trade_date},
            True,
        ),
    ]

    for src_name, target_obj, method_name, call_kwargs, empty_is_legal in specs:
        if not _should_fetch(src_name, only_sources):
            continue
        if target_obj is None or not hasattr(target_obj, method_name):
            continue
        attempted += 1
        try:
            df: pl.DataFrame = getattr(target_obj, method_name)(**call_kwargs)
            if df is not None and not df.is_empty():
                if src_name in {"top_inst", "block_trade"}:
                    orch.snapshot_manager.merge_df_into_raw(
                        conn, src_name, df, replace_scope="full_day"
                    )
                else:
                    orch.snapshot_manager.merge_df_into_raw(conn, src_name, df)
                # P0-02/P1-5：moneyflow 按当日应有交易集合核验，绝不非空即 READY
                if (
                    src_name == "moneyflow"
                    and expected_trading_codes
                    and "ts_code" in df.columns
                ):
                    actual_mf = {
                        str(c)
                        for c in df["ts_code"].cast(pl.String).drop_nulls().to_list()
                    }
                    missing_mf = sorted(expected_trading_codes - actual_mf)
                    matched_mf = len(expected_trading_codes & actual_mf)
                    if missing_mf:
                        upsert_wave_source_status(
                            conn,
                            trade_date=trade_date,
                            wave_code="W2",
                            source_name=src_name,
                            status="TRUNCATED",
                            expected_count=len(expected_trading_codes),
                            actual_count=matched_mf,
                            missing_summary=f"当日 moneyflow 缺失 {len(missing_mf)}/{len(expected_trading_codes)} 只证券（示例：{', '.join(missing_mf[:4])}）",
                            next_probe_at=_next_probe_time(30),
                        )
                        missing.append(
                            {
                                "trade_date": trade_date.isoformat(),
                                "wave_code": "W2",
                                "source_name": src_name,
                                "status": "TRUNCATED",
                            }
                        )
                        continue
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W2",
                    source_name=src_name,
                    status="READY",
                    expected_count=(
                        len(expected_trading_codes)
                        if (src_name == "moneyflow" and expected_trading_codes)
                        else df.height
                    ),
                    actual_count=df.height,
                )
                ready_count += 1
                total_rows += df.height
            elif empty_is_legal:
                # 确认完整查询返回合法空日时，必须显式清除同日旧 raw 残留（P0-03）
                if src_name in {"top_inst", "block_trade"}:
                    orch.snapshot_manager.merge_df_into_raw(
                        conn,
                        src_name,
                        pl.DataFrame(),
                        replace_scope="full_day",
                        clear_dates=[trade_date],
                    )
                else:
                    orch.snapshot_manager.merge_df_into_raw(
                        conn,
                        src_name,
                        pl.DataFrame(),
                        clear_dates=[trade_date],
                    )
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W2",
                    source_name=src_name,
                    status="LEGALLY_EMPTY",
                    expected_count=0,
                    actual_count=0,
                    missing_summary="接口正常返回空记录（当日合法空日，已清理旧残留）",
                )
                ready_count += 1
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W2",
                    source_name=src_name,
                    status="WAIT_SOURCE_READY",
                    expected_count=1,
                    actual_count=0,
                    missing_summary=f"{src_name} 当日数据尚未发布，待后续补探",
                    next_probe_at=_next_probe_time(30),
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W2",
                        "source_name": src_name,
                        "status": "WAIT_SOURCE_READY",
                    }
                )
        except Exception as exc:
            st, summary = _classify_fetch_exception(exc)
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W2",
                source_name=src_name,
                status=st,
                expected_count=1,
                actual_count=0,
                missing_summary=summary,
                next_probe_at=_next_probe_time(30)
                if st != "UNSUPPORTED_TIER"
                else None,
            )
            if st != "UNSUPPORTED_TIER":
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W2",
                        "source_name": src_name,
                        "status": st,
                    }
                )

    if attempted > 0:
        _sync_wave_watermark_from_sources(
            conn,
            trade_date=trade_date,
            wave_code="W2",
            elapsed_ms=int((time.perf_counter() - t0) * 1000),
            detail_prefix="W2 汇总",
            expected_sources=W2_SOURCES,
        )
    return missing


def fetch_w3_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    market_fetcher: Any,
    trade_date: date,
    only_sources: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Wave 3（次晨 09:05 两融）：拉取 T 日 margin / margin_detail，独立推进，不被 W4 阻塞。"""
    t0 = time.perf_counter()
    missing: list[dict[str, Any]] = []
    ready_count = 0
    attempted = 0
    total_rows = 0

    for src_name, method_name in (
        ("margin", "fetch_margin"),
        ("margin_detail", "fetch_margin_detail"),
    ):
        if not _should_fetch(src_name, only_sources):
            continue
        if not hasattr(market_fetcher, method_name):
            continue
        attempted += 1
        try:
            df: pl.DataFrame = getattr(market_fetcher, method_name)(
                trade_date=trade_date
            )
            if df is not None and not df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, src_name, df)
                if src_name == "margin" and "exchange_id" in df.columns:
                    expected_ex = {"SSE", "SZSE"}
                    actual_ex = {
                        str(x).strip().upper()
                        for x in df["exchange_id"].drop_nulls().to_list()
                    }
                    missing_ex = sorted(expected_ex - actual_ex)
                    if missing_ex:
                        upsert_wave_source_status(
                            conn,
                            trade_date=trade_date,
                            wave_code="W3",
                            source_name=src_name,
                            status="TRUNCATED",
                            expected_count=2,
                            actual_count=len(expected_ex & actual_ex),
                            missing_summary=f"两融汇总缺交易所：{', '.join(missing_ex)}",
                            next_probe_at=_next_probe_time(60),
                        )
                        missing.append(
                            {
                                "trade_date": trade_date.isoformat(),
                                "wave_code": "W3",
                                "source_name": src_name,
                                "status": "TRUNCATED",
                            }
                        )
                        continue
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W3",
                    source_name=src_name,
                    status="READY",
                    expected_count=2 if src_name == "margin" else df.height,
                    actual_count=df.height,
                )
                ready_count += 1
                total_rows += df.height
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W3",
                    source_name=src_name,
                    status="WAIT_SOURCE_READY",
                    expected_count=1,
                    actual_count=0,
                    missing_summary=f"{src_name} 尚未发布（通常次交易日 09:05 后到达）",
                    next_probe_at=_next_probe_time(60),
                )
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W3",
                        "source_name": src_name,
                        "status": "WAIT_SOURCE_READY",
                    }
                )
        except Exception as exc:
            st, summary = _classify_fetch_exception(exc)
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W3",
                source_name=src_name,
                status=st,
                expected_count=1,
                actual_count=0,
                missing_summary=summary,
                next_probe_at=_next_probe_time(60)
                if st != "UNSUPPORTED_TIER"
                else None,
            )
            if st != "UNSUPPORTED_TIER":
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W3",
                        "source_name": src_name,
                        "status": st,
                    }
                )

    if attempted > 0:
        _sync_wave_watermark_from_sources(
            conn,
            trade_date=trade_date,
            wave_code="W3",
            elapsed_ms=int((time.perf_counter() - t0) * 1000),
            detail_prefix="W3 两融汇总",
            expected_sources=W3_SOURCES,
        )
    return missing


def fetch_w4_for_date_range(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    fin_fetcher: Any | None,
    trade_date: date,
    ann_start_date: date,
    ann_end_date: date,
    only_sources: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Wave 4（21:00 公告域按自然日扫过周末与长假）：支持单源补缺，绝不阻塞温度计。"""
    if fin_fetcher is None:
        return []
    t0 = time.perf_counter()
    missing: list[dict[str, Any]] = []
    ready_count = 0
    attempted = 0
    total_rows = 0

    ann_specs: list[tuple[str, str, dict[str, Any]]] = [
        (
            "forecast",
            "fetch_forecast",
            {"start_date": ann_start_date, "end_date": ann_end_date},
        ),
        (
            "express",
            "fetch_express",
            {"start_date": ann_start_date, "end_date": ann_end_date},
        ),
        (
            "dividend",
            "fetch_dividend",
            {"ann_date": ann_end_date},
        ),
        (
            "stk_holdernumber",
            "fetch_stk_holdernumber",
            {"start_date": ann_start_date, "end_date": ann_end_date},
        ),
        (
            "stk_holdertrade",
            "fetch_stk_holdertrade",
            {"start_date": ann_start_date, "end_date": ann_end_date},
        ),
        (
            "repurchase",
            "fetch_repurchase",
            {"start_date": ann_start_date, "end_date": ann_end_date},
        ),
    ]

    for src_name, method_name, call_kwargs in ann_specs:
        if not _should_fetch(src_name, only_sources):
            continue
        if not hasattr(fin_fetcher, method_name):
            continue
        attempted += 1
        try:
            if src_name == "dividend":
                # dividend 按自然日逐日扫描以完整覆盖周末与长假公告
                div_frames: list[pl.DataFrame] = []
                cur_d = ann_start_date
                while cur_d <= ann_end_date:
                    part = fin_fetcher.fetch_dividend(ann_date=cur_d)
                    if part is not None and not part.is_empty():
                        div_frames.append(part)
                    cur_d += timedelta(days=1)
                df = (
                    pl.concat(div_frames, how="vertical_relaxed")
                    if div_frames
                    else pl.DataFrame()
                )
            else:
                df = getattr(fin_fetcher, method_name)(**call_kwargs)
            if df is not None and not df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, src_name, df)
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W4",
                    source_name=src_name,
                    status="READY",
                    expected_count=df.height,
                    actual_count=df.height,
                )
                ready_count += 1
                total_rows += df.height
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W4",
                    source_name=src_name,
                    status="LEGALLY_EMPTY",
                    expected_count=0,
                    actual_count=0,
                    missing_summary=f"自然日区间 {ann_start_date.isoformat()}..{ann_end_date.isoformat()} 无新增公告",
                )
                ready_count += 1
        except Exception as exc:
            st, summary = _classify_fetch_exception(exc)
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W4",
                source_name=src_name,
                status=st,
                expected_count=1,
                actual_count=0,
                missing_summary=summary,
                next_probe_at=_next_probe_time(60)
                if st != "UNSUPPORTED_TIER"
                else None,
            )
            if st != "UNSUPPORTED_TIER":
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W4",
                        "source_name": src_name,
                        "status": st,
                    }
                )

    if attempted > 0:
        _sync_wave_watermark_from_sources(
            conn,
            trade_date=trade_date,
            wave_code="W4",
            elapsed_ms=int((time.perf_counter() - t0) * 1000),
            detail_prefix=f"W4 公告域({ann_start_date.isoformat()}..{ann_end_date.isoformat()})汇总",
            expected_sources=W4_ANN_SOURCES,
            include_coverage_ratio=True,
        )
    return missing


__all__ = [
    "ALL_TRACKED_WAVE_CODES",
    "W1_INDEX_SOURCES",
    "W2_SOURCES",
    "W3_SOURCES",
    "W4_ANN_SOURCES",
    "fetch_w1_index_for_date",
    "fetch_w2_for_date",
    "fetch_w3_for_date",
    "fetch_w4_for_date_range",
]
