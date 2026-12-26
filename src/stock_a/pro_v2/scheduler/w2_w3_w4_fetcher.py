"""Pro V2 W1 指数复探与 W2 / W3 / W4 多波段逐源采集模块（工作项 27 + P0-25 截止窗门禁硬化）。

设计纪律：
- 每源独立记录 stock.wave_source_status，严格区分：
  READY / LEGALLY_EMPTY / UNSUPPORTED_TIER / WAIT_SOURCE_READY / FAILED / TRUNCATED；
- 北京时间发布截止窗门禁（TDD §5 合同定案）：
  * W1 指数（index_daily）：当日 18:00；
  * W2 资金/北向/龙虎榜（moneyflow / moneyflow_hsgt / top_list / top_inst）：当日 20:30；
  * W2 大宗交易（block_trade）：当日 21:05；
  * W4 公告域（forecast / express / dividend / stk_holdernumber / stk_holdertrade / repurchase / disclosure_date）：当日 21:00；
  * W3 两融（margin / margin_detail）：次交易日 09:05；
  未过截止窗且返回空表时，一律记 WAIT_SOURCE_READY 并严禁清空同日已有数据或焊死 LEGALLY_EMPTY！
- 历史单源补缺只补拉缺失源，绝不重复拉取已 READY / LEGALLY_EMPTY 的源；
- W2 资金/榜单/大宗独立点亮，绝不阻塞 W4；W4 晚于 W3 时绝不阻塞温度计与 W3。
"""

from __future__ import annotations

import time
from datetime import date, datetime, time as dt_time, timedelta, timezone
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.client.rate_limiter import now_shanghai
from stock_a.pro_v2.scheduler.pg_state import (
    upsert_wave_source_status,
    upsert_wave_watermark,
)

_SHANGHAI_TZ = timezone(timedelta(hours=8))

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
# R2-P1-21：W4 按股/披露日历域（缺按股域时绝不标 W4=READY 或 ALL_READY）
W4_STOCK_SOURCES: tuple[str, ...] = (
    "income",
    "balancesheet",
    "cashflow",
    "fina_indicator",
    "top10_floatholders",
    "pledge_stat",
    "disclosure_date",
)
W4_ALL_SOURCES: tuple[str, ...] = (*W4_ANN_SOURCES, *W4_STOCK_SOURCES)

ALL_TRACKED_WAVE_CODES: tuple[str, ...] = (
    "W0_PREOPEN",
    "W0_EOD_VERIFY",
    "W1",
    "W2",
    "W3",
    "W4",
)

# 各数据源官方发布北京时间截止点（时, 分）
SOURCE_RELEASE_CUTOFF_HHMM: dict[str, tuple[int, int]] = {
    "index_daily": (18, 0),
    "moneyflow": (20, 30),
    "moneyflow_hsgt": (20, 30),
    "top_list": (20, 30),
    "top_inst": (20, 30),
    "block_trade": (21, 5),
    "forecast": (21, 0),
    "express": (21, 0),
    "dividend": (21, 0),
    "stk_holdernumber": (21, 0),
    "stk_holdertrade": (21, 0),
    "repurchase": (21, 0),
    "disclosure_date": (21, 0),
    # W3 两融在次交易日 09:05 发布（单独处理日期偏移）
    "margin": (9, 5),
    "margin_detail": (9, 5),
}


def _next_weekday(d: date) -> date:
    """跳过周六/周日返回下一自然工作日（仅在缺少官方交易日历下一开市日时作展示参考）。"""
    nxt = d + timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return nxt


def get_source_release_cutoff_shanghai(
    source_name: str,
    trade_date: date,
    *,
    next_open_date: date | None = None,
) -> datetime:
    """计算指定来源在指定交易日的官方北京时间发布截止时刻（UTC+8）。"""
    hh, mm = SOURCE_RELEASE_CUTOFF_HHMM.get(source_name, (21, 0))
    if source_name in W3_SOURCES:
        release_day = (
            next_open_date if next_open_date is not None else _next_weekday(trade_date)
        )
    else:
        release_day = trade_date
    return datetime.combine(
        release_day, dt_time(hour=hh, minute=mm), tzinfo=_SHANGHAI_TZ
    )


def is_past_release_cutoff(
    source_name: str,
    trade_date: date,
    *,
    now_dt: datetime | None = None,
    next_open_date: date | None = None,
) -> tuple[bool, datetime]:
    """判定当前北京时间是否已超过指定来源的官方发布截止窗。

    返回：(是否已过截止窗, 对应北京时间截止时刻)。
    对 W3 两融而言，官方发布截止窗在“次交易日 09:05”；若调用方未提供官方交易日历
    `next_open_date`（无法排除跨周末或法定长假），按 A09 诚实原则保守返回 `(False, cutoff)`，
    严禁将周六/周日或未知假期误判为“已过发布截止窗”。
    """
    cutoff = get_source_release_cutoff_shanghai(
        source_name, trade_date, next_open_date=next_open_date
    )
    if source_name in W3_SOURCES and next_open_date is None:
        return False, cutoff
    if now_dt is None:
        cur_sh = now_shanghai()
    elif now_dt.tzinfo is None:
        cur_sh = now_dt.replace(tzinfo=_SHANGHAI_TZ)
    else:
        cur_sh = now_dt.astimezone(_SHANGHAI_TZ)
    return cur_sh >= cutoff, cutoff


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


def _next_probe_time(minutes: int = 30, *, now_dt: datetime | None = None) -> datetime:
    base = (
        datetime.now(timezone.utc)
        if now_dt is None
        else (
            now_dt.replace(tzinfo=_SHANGHAI_TZ).astimezone(timezone.utc)
            if now_dt.tzinfo is None
            else now_dt.astimezone(timezone.utc)
        )
    )
    return base + timedelta(minutes=minutes)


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
    """回查 stock.wave_source_status 按应有源集合汇总同日同波段状态，杜绝未登记源被漏算。"""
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


def sync_w4_wave_watermark(
    conn: psycopg.Connection[Any],
    *,
    trade_date: date,
    elapsed_ms: int,
    detail_prefix: str = "W4 全域汇总",
    skip_ann_sources: set[str] | frozenset[str] | tuple[str, ...] = (),
) -> None:
    """R2-P1-21：统一按公告域（6 源）+ 按股域（7 源）汇总 W4 水印，缺按股域时严禁标 READY。

    口径说明：
    - 公告域（W4_ANN_SOURCES）查当日 wave_source_status；
    - 按股域（W4_STOCK_SOURCES）：财报四表、top10_floatholders 与 disclosure_date 查当日记录；
      周频 pledge_stat 若当日无直接记录，按 TDD §4.4 10 自然日有效期回查 [trade_date - 10d, trade_date]
      内最新状态（须确为 READY/LEGALLY_EMPTY 才计入就绪，缺采或 WAIT_SOURCE_READY 一律记未就绪）；
    - 仅当公告域与按股域全部就绪时 W4=READY（coverage=1.0），否则诚实落 PARTIAL / WAIT_SOURCE_READY / FAILED。
    """
    skip_ann = set(skip_ann_sources)
    ann_expected = tuple(s for s in W4_ANN_SOURCES if s not in skip_ann)
    stock_expected = W4_STOCK_SOURCES
    source_universe = (*ann_expected, *stock_expected)
    if not source_universe:
        return

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_name, status, actual_count
            FROM stock.wave_source_status
            WHERE trade_date = %s AND wave_code = 'W4'
            """,
            (trade_date,),
        )
        rows = cur.fetchall()
        status_by_src = {str(src): str(st) for src, st, _ in rows}
        total_rows = sum(max(0, int(cnt or 0)) for _, _, cnt in rows)

        if "pledge_stat" not in status_by_src:
            cur.execute(
                """
                SELECT status
                FROM stock.wave_source_status
                WHERE wave_code = 'W4'
                  AND source_name = 'pledge_stat'
                  AND trade_date BETWEEN %s AND %s
                ORDER BY trade_date DESC
                LIMIT 1
                """,
                (trade_date - timedelta(days=10), trade_date),
            )
            plg_row = cur.fetchone()
            if plg_row is not None:
                status_by_src["pledge_stat"] = str(plg_row[0])

    done_statuses = {"READY", "LEGALLY_EMPTY"}
    ann_done = sum(1 for s in ann_expected if status_by_src.get(s) in done_statuses)
    stock_done = sum(1 for s in stock_expected if status_by_src.get(s) in done_statuses)
    tier_excluded = {
        s for s in source_universe if status_by_src.get(s) == "UNSUPPORTED_TIER"
    }
    done_count = ann_done + stock_done
    total_sources = len(source_universe)
    effective_done = done_count + len(tier_excluded)
    has_failed = any(
        status_by_src.get(s) in {"FAILED", "TRUNCATED"} for s in source_universe
    )

    if done_count == total_sources:
        w_status = "READY"
    elif effective_done > 0:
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
        wave_code="W4",
        status=w_status,
        row_count=total_rows,
        w4_coverage_ratio=done_count / total_sources,
        elapsed_ms=elapsed_ms,
        detail_note=(
            f"{detail_prefix}：公告域 {ann_done}/{len(ann_expected)}、"
            f"按股域 {stock_done}/{len(stock_expected)} 就绪{tier_note}"
        ),
    )


def fetch_w1_index_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    fetcher: Any,
    trade_date: date,
    only_sources: set[str] | None = None,
    now_dt: datetime | None = None,
) -> list[dict[str, Any]]:
    """W1 18:00 基准指数单日独立补探（不阻断 W1 CORE_READY）。"""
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
                    next_probe_at=_next_probe_time(30, now_dt=now_dt),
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
            past_cutoff, cutoff_dt = is_past_release_cutoff(
                "index_daily", trade_date, now_dt=now_dt
            )
            probe_at = (
                _next_probe_time(30, now_dt=now_dt)
                if past_cutoff
                else cutoff_dt.astimezone(timezone.utc)
            )
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="index_daily",
                status="WAIT_SOURCE_READY",
                expected_count=len(expected_codes),
                actual_count=0,
                missing_summary=(
                    "基准指数当日尚未发布（通常 18:00 后就绪）"
                    if not past_cutoff
                    else "基准指数当日接口返回空，待下轮补探"
                ),
                next_probe_at=probe_at,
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
            next_probe_at=(
                _next_probe_time(30, now_dt=now_dt)
                if st != "UNSUPPORTED_TIER"
                else None
            ),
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


def fetch_w1_index_for_date_range(
    orch: Any,
    conn: psycopg.Connection[Any] | None,
    *,
    fetcher: Any,
    open_dates: list[date],
    now_dt: datetime | None = None,
    write_status_to_pg: bool = True,
) -> tuple[pl.DataFrame, list[dict[str, Any]], list[dict[str, Any]]]:
    """按日期区间一次性拉取 8 大基准指数（彻底消除逐日 8×T 次请求放大），并逐日核验覆盖。

    返回：(合并后的 index_daily DataFrame, 逐日 status 记录列表, missing 列表)。
    """
    if not open_dates or not hasattr(fetcher, "fetch_index_daily"):
        return pl.DataFrame(), [], []

    ordered_dates = sorted(set(open_dates))
    start_d, end_d = ordered_dates[0], ordered_dates[-1]
    expected_codes = set(orch.config.core_index_codes or ())
    status_rows: list[dict[str, Any]] = []
    missing: list[dict[str, Any]] = []

    try:
        idx_df = fetcher.fetch_index_daily(start_d, end_d)
    except Exception as exc:
        st, summary = _classify_fetch_exception(exc)
        probe_at = (
            _next_probe_time(30, now_dt=now_dt) if st != "UNSUPPORTED_TIER" else None
        )
        for td in ordered_dates:
            rec = {
                "trade_date": td,
                "wave_code": "W1",
                "source_name": "index_daily",
                "status": st,
                "expected_count": len(expected_codes),
                "actual_count": 0,
                "missing_summary": summary,
                "next_probe_at": probe_at,
            }
            status_rows.append(rec)
            if write_status_to_pg and conn is not None:
                upsert_wave_source_status(conn, **rec)
            if st != "UNSUPPORTED_TIER":
                missing.append(
                    {
                        "trade_date": td.isoformat(),
                        "wave_code": "W1",
                        "source_name": "index_daily",
                        "status": st,
                    }
                )
        return pl.DataFrame(), status_rows, missing

    if idx_df is None:
        idx_df = pl.DataFrame()
    if not idx_df.is_empty() and write_status_to_pg and conn is not None:
        orch.snapshot_manager.merge_df_into_raw(conn, "index_daily", idx_df)

    codes_by_day: dict[date, set[str]] = {}
    if not idx_df.is_empty() and {"trade_date", "ts_code"}.issubset(
        set(idx_df.columns)
    ):
        for td_val, code_val in idx_df.select(["trade_date", "ts_code"]).iter_rows():
            if isinstance(td_val, date) and code_val is not None:
                codes_by_day.setdefault(td_val, set()).add(str(code_val))

    for td in ordered_dates:
        actual_codes = codes_by_day.get(td, set())
        if actual_codes:
            missing_idx = sorted(expected_codes - actual_codes)
            matched = (
                len(expected_codes & actual_codes)
                if expected_codes
                else len(actual_codes)
            )
            if missing_idx:
                rec = {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "index_daily",
                    "status": "TRUNCATED",
                    "expected_count": len(expected_codes),
                    "actual_count": matched,
                    "missing_summary": f"基准指数缺 {len(missing_idx)}/{len(expected_codes)} 只：{', '.join(missing_idx[:4])}",
                    "next_probe_at": _next_probe_time(30, now_dt=now_dt),
                }
                missing.append(
                    {
                        "trade_date": td.isoformat(),
                        "wave_code": "W1",
                        "source_name": "index_daily",
                        "status": "TRUNCATED",
                    }
                )
            else:
                rec = {
                    "trade_date": td,
                    "wave_code": "W1",
                    "source_name": "index_daily",
                    "status": "READY",
                    "expected_count": len(expected_codes) or len(actual_codes),
                    "actual_count": matched,
                    "missing_summary": None,
                    "next_probe_at": None,
                }
        else:
            past_cutoff, cutoff_dt = is_past_release_cutoff(
                "index_daily", td, now_dt=now_dt
            )
            rec = {
                "trade_date": td,
                "wave_code": "W1",
                "source_name": "index_daily",
                "status": "WAIT_SOURCE_READY",
                "expected_count": len(expected_codes),
                "actual_count": 0,
                "missing_summary": (
                    "基准指数当日尚未发布（通常 18:00 后就绪）"
                    if not past_cutoff
                    else "基准指数当日接口返回空，待下轮补探"
                ),
                "next_probe_at": (
                    _next_probe_time(30, now_dt=now_dt)
                    if past_cutoff
                    else cutoff_dt.astimezone(timezone.utc)
                ),
            }
            missing.append(
                {
                    "trade_date": td.isoformat(),
                    "wave_code": "W1",
                    "source_name": "index_daily",
                    "status": "WAIT_SOURCE_READY",
                }
            )
        status_rows.append(rec)
        if write_status_to_pg and conn is not None:
            upsert_wave_source_status(conn, **rec)

    return idx_df, status_rows, missing


def fetch_w2_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    market_fetcher: Any,
    fin_fetcher: Any | None,
    trade_date: date,
    only_sources: set[str] | None = None,
    expected_trading_codes: set[str] | None = None,
    now_dt: datetime | None = None,
    suspend_ready: bool = True,
    listed_codes: set[str] | None = None,
    effective_suspended_codes: set[str] | None = None,
    daily_traded_codes: set[str] | None = None,
    ts_codes: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Wave 2（20:30 资金/北向/龙虎榜 + 21:05 大宗）：带北京时间发布截止窗与 suspend_d 就绪守卫，逐源独立点亮，不阻塞 W4。"""
    from stock_a.pro_v2.scheduler.w0_w1_fetcher import (
        evaluate_daily_coverage_with_suspend_guard,
        load_domain_codes_for_date,
    )

    t0 = time.perf_counter()
    missing: list[dict[str, Any]] = []
    attempted = 0

    eff_listed = (
        set(listed_codes)
        if listed_codes is not None
        else (set(expected_trading_codes) if expected_trading_codes else set())
    )
    if effective_suspended_codes is not None:
        eff_susp = set(effective_suspended_codes)
    elif eff_listed and expected_trading_codes is not None:
        eff_susp = eff_listed - set(expected_trading_codes)
    else:
        eff_susp = set()

    prev_mf_status: str | None = None
    if _should_fetch("moneyflow", only_sources):
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM stock.wave_source_status "
                "WHERE trade_date = %s AND wave_code = 'W2' AND source_name = 'moneyflow'",
                (trade_date,),
            )
            row = cur.fetchone()
            if row:
                prev_mf_status = str(row[0])

    # (source_name, obj, method_name, call_kwargs, empty_is_legal_after_cutoff)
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
        # 若 moneyflow 此前因 suspend_d 未就绪记 WAIT_SOURCE_READY，且当前 suspend_d 已补齐、raw 已有数据：
        # 先本地原地复核，覆盖完整直接翻正为 READY（零浪费重拉 API）
        if (
            src_name == "moneyflow"
            and prev_mf_status == "WAIT_SOURCE_READY"
            and suspend_ready
            and eff_listed
        ):
            cached_mf = load_domain_codes_for_date(
                orch.config.raw_root, "moneyflow", trade_date, ts_codes=ts_codes
            )
            if cached_mf:
                mf_st, mf_exp, mf_act, mf_msg = (
                    evaluate_daily_coverage_with_suspend_guard(
                        actual_codes=cached_mf,
                        listed_codes=eff_listed,
                        effective_suspended_codes=eff_susp,
                        suspend_ready=True,
                        source_name="moneyflow",
                        known_traded_codes=daily_traded_codes,
                    )
                )
                if mf_st == "READY":
                    attempted += 1
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W2",
                        source_name=src_name,
                        status="READY",
                        expected_count=mf_exp,
                        actual_count=mf_act,
                        missing_summary=mf_msg,
                    )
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
                if src_name == "moneyflow" and eff_listed and "ts_code" in df.columns:
                    actual_mf = {
                        str(c)
                        for c in df["ts_code"].cast(pl.String).drop_nulls().to_list()
                    }
                    mf_st, mf_exp, mf_act, mf_msg = (
                        evaluate_daily_coverage_with_suspend_guard(
                            actual_codes=actual_mf,
                            listed_codes=eff_listed,
                            effective_suspended_codes=eff_susp,
                            suspend_ready=suspend_ready,
                            source_name="moneyflow",
                            known_traded_codes=daily_traded_codes,
                        )
                    )
                    if mf_st != "READY":
                        upsert_wave_source_status(
                            conn,
                            trade_date=trade_date,
                            wave_code="W2",
                            source_name=src_name,
                            status=mf_st,
                            expected_count=mf_exp,
                            actual_count=mf_act,
                            missing_summary=mf_msg,
                            next_probe_at=_next_probe_time(30, now_dt=now_dt),
                        )
                        missing.append(
                            {
                                "trade_date": trade_date.isoformat(),
                                "wave_code": "W2",
                                "source_name": src_name,
                                "status": mf_st,
                            }
                        )
                        continue
                # R3-P0-05：当目标日尚未到达法定北京时间发布截止窗时，保留半截数据供预览但绝不焊死 READY
                past_cutoff_nonempty, cutoff_dt_nonempty = is_past_release_cutoff(
                    src_name, trade_date, now_dt=now_dt
                )
                if not past_cutoff_nonempty:
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W2",
                        source_name=src_name,
                        status="WAIT_SOURCE_READY",
                        expected_count=(
                            len(eff_listed - eff_susp)
                            if (src_name == "moneyflow" and eff_listed)
                            else df.height
                        ),
                        actual_count=df.height,
                        missing_summary=(
                            f"{src_name} 尚未到达北京时间发布截止窗"
                            f"（{cutoff_dt_nonempty.strftime('%Y-%m-%d %H:%M')}），暂留预览数据待截止后复拉补全"
                        ),
                        next_probe_at=cutoff_dt_nonempty.astimezone(timezone.utc),
                    )
                    missing.append(
                        {
                            "trade_date": trade_date.isoformat(),
                            "wave_code": "W2",
                            "source_name": src_name,
                            "status": "WAIT_SOURCE_READY",
                        }
                    )
                else:
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W2",
                        source_name=src_name,
                        status="READY",
                        expected_count=(
                            len(eff_listed - eff_susp)
                            if (src_name == "moneyflow" and eff_listed)
                            else df.height
                        ),
                        actual_count=df.height,
                    )
            elif empty_is_legal:
                past_cutoff, cutoff_dt = is_past_release_cutoff(
                    src_name, trade_date, now_dt=now_dt
                )
                if not past_cutoff:
                    # P0-25 门禁：未过官方北京时间发布截止窗，绝不清空同日旧数据、绝不提前焊死 LEGALLY_EMPTY！
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W2",
                        source_name=src_name,
                        status="WAIT_SOURCE_READY",
                        expected_count=0,
                        actual_count=0,
                        missing_summary=(
                            f"{src_name} 尚未到达北京时间发布截止窗"
                            f"（{cutoff_dt.strftime('%Y-%m-%d %H:%M')}），暂不判合法空日"
                        ),
                        next_probe_at=cutoff_dt.astimezone(timezone.utc),
                    )
                    missing.append(
                        {
                            "trade_date": trade_date.isoformat(),
                            "wave_code": "W2",
                            "source_name": src_name,
                            "status": "WAIT_SOURCE_READY",
                        }
                    )
                else:
                    # 确认已过发布截止窗且接口正常返回空，显式清除同日旧 raw 残留并标 LEGALLY_EMPTY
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
                        missing_summary="已过官方发布截止窗且接口正常返回空记录（当日合法空日，已清理旧残留）",
                    )
            else:
                past_cutoff, cutoff_dt = is_past_release_cutoff(
                    src_name, trade_date, now_dt=now_dt
                )
                upsert_wave_source_status(
                    conn,
                    trade_date=trade_date,
                    wave_code="W2",
                    source_name=src_name,
                    status="WAIT_SOURCE_READY",
                    expected_count=1,
                    actual_count=0,
                    missing_summary=f"{src_name} 当日数据尚未发布，待后续补探",
                    next_probe_at=(
                        _next_probe_time(30, now_dt=now_dt)
                        if past_cutoff
                        else cutoff_dt.astimezone(timezone.utc)
                    ),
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
                next_probe_at=(
                    _next_probe_time(30, now_dt=now_dt)
                    if st != "UNSUPPORTED_TIER"
                    else None
                ),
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


def evaluate_w3_source_status(
    source_name: str,
    df: pl.DataFrame | None,
    *,
    trade_date: date,
    now_dt: datetime | None = None,
    next_open_date: date | None = None,
) -> tuple[str, int, int, str | None, datetime | None]:
    """统一日更与初始化的 W3（margin / margin_detail）结算就绪判定（P0-04）。

    合同规则：
    1. 空表：一律 WAIT_SOURCE_READY；
    2. 不完整回包（无论时点）：
       - margin 缺 exchange_id 列或未同时包含 SSE/SZSE -> TRUNCATED；
       - margin_detail 缺有效 ts_code、无目标日记录或全两融金额列全空/非有限 -> TRUNCATED；
    3. 合格非空回包但在官方次交易日北京时间 09:05 前（或缺少官方下一交易日 next_open_date）：
       严禁登记 READY 打开终榜闸门，统一登记 WAIT_SOURCE_READY 并指向截止窗复探；
    4. 仅当已到达次交易日北京时间 09:05（含）且回包完整时，才登记 READY 开放终榜结算。
    """
    past_cutoff, cutoff_dt = is_past_release_cutoff(
        source_name,
        trade_date,
        now_dt=now_dt,
        next_open_date=next_open_date,
    )
    if df is None or df.is_empty():
        if next_open_date is None:
            summary = (
                f"{source_name} 缺少官方下一交易日，保守等待次交易日 09:05 结算截止窗"
            )
            probe_at = _next_probe_time(60, now_dt=now_dt)
        elif not past_cutoff:
            summary = f"{source_name} 尚未到达次交易日发布截止窗（{cutoff_dt.strftime('%Y-%m-%d %H:%M')}）"
            probe_at = cutoff_dt.astimezone(timezone.utc)
        else:
            summary = f"{source_name} 尚未发布（通常次交易日 09:05 后到达）"
            probe_at = _next_probe_time(60, now_dt=now_dt)
        return "WAIT_SOURCE_READY", 1, 0, summary, probe_at

    # 1) 回包完整性核验（不完整回包在任何时点均拒绝开放 READY）
    if source_name == "margin":
        if "exchange_id" not in df.columns:
            return (
                "TRUNCATED",
                2,
                0,
                "两融汇总回包缺少 exchange_id 列，视为不完整回包",
                _next_probe_time(60, now_dt=now_dt),
            )
        expected_ex = {"SSE", "SZSE"}
        actual_ex = {
            str(x).strip().upper()
            for x in df["exchange_id"].drop_nulls().to_list()
            if str(x).strip()
        }
        missing_ex = sorted(expected_ex - actual_ex)
        if missing_ex:
            return (
                "TRUNCATED",
                2,
                len(expected_ex & actual_ex),
                f"两融汇总缺交易所：{', '.join(missing_ex)}",
                _next_probe_time(60, now_dt=now_dt),
            )
    elif source_name == "margin_detail":
        if "ts_code" not in df.columns:
            return (
                "TRUNCATED",
                1,
                0,
                "两融明细回包缺少 ts_code 列，视为不完整回包",
                _next_probe_time(60, now_dt=now_dt),
            )
        valid_codes = [
            str(c).strip()
            for c in df["ts_code"].cast(pl.String).drop_nulls().to_list()
            if str(c).strip()
        ]
        if not valid_codes:
            return (
                "TRUNCATED",
                1,
                0,
                "两融明细回包无有效证券代码，视为不完整回包",
                _next_probe_time(60, now_dt=now_dt),
            )
        if "trade_date" in df.columns:
            day_cnt = int(
                df.filter(
                    pl.col("trade_date").cast(pl.Date, strict=False) == trade_date
                ).height
            )
            if day_cnt == 0:
                return (
                    "TRUNCATED",
                    1,
                    0,
                    f"两融明细回包不含目标交易日 {trade_date.isoformat()} 记录，视为不完整回包",
                    _next_probe_time(60, now_dt=now_dt),
                )
        val_cols_present = [
            c for c in ("rzye", "rzmre", "rzche", "rqye", "rzrqye") if c in df.columns
        ]
        if val_cols_present:
            any_finite = any(
                bool(
                    df[c]
                    .cast(pl.Float64, strict=False)
                    .is_finite()
                    .fill_null(False)
                    .any()
                )
                for c in val_cols_present
            )
            if not any_finite:
                return (
                    "TRUNCATED",
                    df.height,
                    0,
                    "两融明细回包两融金额列全空或非有限，视为不完整回包",
                    _next_probe_time(60, now_dt=now_dt),
                )

    exp_cnt = 2 if source_name == "margin" else df.height
    act_cnt = df.height
    # 2) 官方次交易日北京时间 09:05 结算截止窗门禁（提前非空回包绝不提前打开终榜闸门！）
    if not past_cutoff:
        if next_open_date is None:
            summary = f"{source_name} 缺少官方下一交易日，暂留预览数据待官方日历就绪且过次交易日 09:05 后再开放结算"
            probe_at = _next_probe_time(60, now_dt=now_dt)
        else:
            summary = (
                f"{source_name} 尚未到达次交易日北京时间 09:05 官方结算截止窗"
                f"（{cutoff_dt.strftime('%Y-%m-%d %H:%M')}），暂留预览数据待截止后复拉结算"
            )
            probe_at = cutoff_dt.astimezone(timezone.utc)
        return "WAIT_SOURCE_READY", exp_cnt, act_cnt, summary, probe_at

    return "READY", exp_cnt, act_cnt, None, None


def fetch_w3_for_date(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    market_fetcher: Any,
    trade_date: date,
    only_sources: set[str] | None = None,
    now_dt: datetime | None = None,
    next_open_date: date | None = None,
) -> list[dict[str, Any]]:
    """Wave 3（次交易日 09:05 两融）：拉取 T 日 margin / margin_detail，严守 09:05 截止窗与完整性校验。"""
    t0 = time.perf_counter()
    missing: list[dict[str, Any]] = []
    attempted = 0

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
            st, exp_cnt, act_cnt, summary, probe_at = evaluate_w3_source_status(
                src_name,
                df,
                trade_date=trade_date,
                now_dt=now_dt,
                next_open_date=next_open_date,
            )
            # P0-04：仅当已过次交易日 09:05 截止窗且校验为 READY 时才合并落盘 raw，
            # 严禁将未结算/截断 W3 提前回包写入 raw 污染晚间消费路径
            if st == "READY" and df is not None and not df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, src_name, df)
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W3",
                source_name=src_name,
                status=st,
                expected_count=exp_cnt,
                actual_count=act_cnt,
                missing_summary=summary,
                next_probe_at=probe_at,
            )
            if st != "READY":
                missing.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "wave_code": "W3",
                        "source_name": src_name,
                        "status": st,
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
                next_probe_at=(
                    _next_probe_time(60, now_dt=now_dt)
                    if st != "UNSUPPORTED_TIER"
                    else None
                ),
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
    skip_sources: set[str] | None = None,
    now_dt: datetime | None = None,
    changed_symbols_out: set[str] | None = None,
    changed_symbols_by_source_out: dict[str, set[str]] | None = None,
    empty_source_windows_out: list[tuple[str, date, date]] | None = None,
) -> list[dict[str, Any]]:
    """Wave 4（21:00 公告域按自然日扫过周末与长假）：带北京时间 21:00 截止窗门禁，绝不提前焊死 LEGALLY_EMPTY。"""
    if fin_fetcher is None:
        return []
    t0 = time.perf_counter()
    missing: list[dict[str, Any]] = []
    attempted = 0
    skip_set = set(skip_sources or ())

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
            {},  # 逐自然日循环按 ann_date 拉取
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
        if src_name in skip_set:
            continue
        if not _should_fetch(src_name, only_sources):
            continue
        if not hasattr(fin_fetcher, method_name):
            continue
        attempted += 1
        try:
            if src_name == "dividend":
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
                if "ts_code" in df.columns:
                    syms = {
                        str(c)
                        for c in df["ts_code"]
                        .cast(pl.String)
                        .drop_nulls()
                        .unique()
                        .to_list()
                        if str(c).strip()
                    }
                    if changed_symbols_out is not None:
                        changed_symbols_out.update(syms)
                    if changed_symbols_by_source_out is not None and syms:
                        changed_symbols_by_source_out.setdefault(
                            src_name, set()
                        ).update(syms)
                # R3-P0-05：W4 公告源在法定截止窗（21:00）前即便拉到周末/早间非空公告，也须标 WAIT_SOURCE_READY 防永久漏采晚间正式公告
                past_cutoff_nonempty, cutoff_dt_nonempty = is_past_release_cutoff(
                    src_name, ann_end_date, now_dt=now_dt
                )
                if not past_cutoff_nonempty:
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W4",
                        source_name=src_name,
                        status="WAIT_SOURCE_READY",
                        expected_count=df.height,
                        actual_count=df.height,
                        missing_summary=(
                            f"{src_name} 尚未到达北京时间发布截止窗"
                            f"（{cutoff_dt_nonempty.strftime('%Y-%m-%d %H:%M')}），暂留预览公告待截止后复拉补全"
                        ),
                        next_probe_at=cutoff_dt_nonempty.astimezone(timezone.utc),
                    )
                    missing.append(
                        {
                            "trade_date": trade_date.isoformat(),
                            "wave_code": "W4",
                            "source_name": src_name,
                            "status": "WAIT_SOURCE_READY",
                        }
                    )
                else:
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W4",
                        source_name=src_name,
                        status="READY",
                        expected_count=df.height,
                        actual_count=df.height,
                    )
            else:
                past_cutoff, cutoff_dt = is_past_release_cutoff(
                    src_name, ann_end_date, now_dt=now_dt
                )
                if not past_cutoff:
                    # P0-25 门禁：未过北京时间 21:00 公告截止窗，严禁提前焊死 LEGALLY_EMPTY！
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W4",
                        source_name=src_name,
                        status="WAIT_SOURCE_READY",
                        expected_count=0,
                        actual_count=0,
                        missing_summary=(
                            f"公告域 {src_name} 尚未到达北京时间发布截止窗"
                            f"（{cutoff_dt.strftime('%Y-%m-%d %H:%M')}），暂不判合法空日"
                        ),
                        next_probe_at=cutoff_dt.astimezone(timezone.utc),
                    )
                    missing.append(
                        {
                            "trade_date": trade_date.isoformat(),
                            "wave_code": "W4",
                            "source_name": src_name,
                            "status": "WAIT_SOURCE_READY",
                        }
                    )
                else:
                    # 域2 P2-01：上游确认该自然日区间合法无公告（含撤回）时，清理 raw/ 中该窗口旧行并通知下游精准刷新
                    removed_syms: set[str] = set()
                    if hasattr(orch.snapshot_manager, "clear_raw_bucketed_ann_window"):
                        removed_syms = (
                            orch.snapshot_manager.clear_raw_bucketed_ann_window(
                                conn,
                                src_name,
                                start_date=ann_start_date,
                                end_date=ann_end_date,
                                date_col="ann_date",
                            )
                        )
                    if removed_syms:
                        if changed_symbols_out is not None:
                            changed_symbols_out.update(removed_syms)
                        if changed_symbols_by_source_out is not None:
                            changed_symbols_by_source_out.setdefault(
                                src_name, set()
                            ).update(removed_syms)
                    if empty_source_windows_out is not None:
                        empty_source_windows_out.append(
                            (src_name, ann_start_date, ann_end_date)
                        )
                    upsert_wave_source_status(
                        conn,
                        trade_date=trade_date,
                        wave_code="W4",
                        source_name=src_name,
                        status="LEGALLY_EMPTY",
                        expected_count=0,
                        actual_count=0,
                        missing_summary=(
                            f"已过官方公告截止窗，自然日区间 {ann_start_date.isoformat()}..{ann_end_date.isoformat()} 无新增公告"
                        ),
                    )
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
                next_probe_at=(
                    _next_probe_time(60, now_dt=now_dt)
                    if st != "UNSUPPORTED_TIER"
                    else None
                ),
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
        sync_w4_wave_watermark(
            conn,
            trade_date=trade_date,
            elapsed_ms=int((time.perf_counter() - t0) * 1000),
            detail_prefix=f"W4({ann_start_date.isoformat()}..{ann_end_date.isoformat()})",
            skip_ann_sources=skip_set,
        )
    return missing


__all__ = [
    "ALL_TRACKED_WAVE_CODES",
    "SOURCE_RELEASE_CUTOFF_HHMM",
    "W1_INDEX_SOURCES",
    "W2_SOURCES",
    "W3_SOURCES",
    "W4_ALL_SOURCES",
    "W4_ANN_SOURCES",
    "W4_STOCK_SOURCES",
    "evaluate_w3_source_status",
    "fetch_w1_index_for_date",
    "fetch_w1_index_for_date_range",
    "fetch_w2_for_date",
    "fetch_w3_for_date",
    "fetch_w4_for_date_range",
    "get_source_release_cutoff_shanghai",
    "is_past_release_cutoff",
    "sync_w4_wave_watermark",
]
