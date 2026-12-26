"""W0/W1 单日行情与维表采集及逐源状态（wave_source_status）落库模块。

顺序与独立证券池契约（TDD §5 + P0-27 根因硬化）：
1. 严格先取 daily，再执行 W0_EOD_VERIFY（suspend_d）裁决盘中停复牌（daily vol>0 优先）；
2. 若 suspend_d 失败，绝不把在市停牌股诬判为 daily 缺失（TRUNCATED），而是诚实标 WAIT_SOURCE_READY
   等待 W0_EOD_VERIFY 补齐后自动复核；
3. 各源应有证券池独立核验：
   - daily / daily_basic：当日应交易池 = listed_codes - (raw_suspended_S - daily_vol_pos)；
   - adj_factor / stk_limit：当日全量在市池 listed_codes（含停牌股，防止漏采停牌除权股仍误标 READY）；
4. W1_CORE_SOURCES 包含 ("daily", "adj_factor", "daily_basic", "stk_limit")，4 项全 READY 方可将 W1 水印标 READY。
"""

from __future__ import annotations

import time
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.scheduler.pg_state import (
    upsert_wave_source_status,
    upsert_wave_watermark,
)

W1_CORE_SOURCES: tuple[str, ...] = ("daily", "adj_factor", "daily_basic", "stk_limit")
W0_EOD_SOURCES: tuple[str, ...] = ("suspend_d",)
W0_W1_ALL_CORE_SOURCES: tuple[str, ...] = (*W1_CORE_SOURCES, *W0_EOD_SOURCES)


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
    """按精确集合差集核验单源覆盖率（绝不以非空或仅行数相等冒充 READY）。"""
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


def _extract_daily_traded_codes(df: pl.DataFrame) -> set[str]:
    """提取当日有真实成交（vol > 0）的证券集合，作为盘中复牌裁决的权威优先证据。"""
    if df.is_empty() or "ts_code" not in df.columns:
        return set()
    vol_col = (
        "vol"
        if "vol" in df.columns
        else ("raw_vol" if "raw_vol" in df.columns else None)
    )
    if vol_col is None:
        return _extract_codes(df)
    traded = df.filter(
        pl.col(vol_col).is_not_null()
        & (pl.col(vol_col).cast(pl.Float64, strict=False) > 0.0)
    )
    return _extract_codes(traded)


def _extract_raw_suspended_codes(df: pl.DataFrame) -> set[str]:
    if df.is_empty() or "ts_code" not in df.columns:
        return set()
    if "suspend_type" in df.columns:
        s_only = df.filter(
            pl.col("suspend_type").cast(pl.String).str.to_uppercase() == "S"
        )
        return _extract_codes(s_only)
    return _extract_codes(df)


def load_daily_codes_for_date(
    raw_root: Any,
    trade_date: date,
    *,
    ts_codes: list[str] | None = None,
) -> tuple[set[str], set[str]]:
    """从 raw/daily 读取当日已落盘的 (全量 daily 证券集合, vol>0 有效成交集合)。"""
    daily_part = (
        Path(raw_root) / "daily" / f"year={trade_date.year:04d}" / "part.parquet"
    )
    if not daily_part.is_file():
        return set(), set()
    try:
        d_old = pl.read_parquet(daily_part).filter(pl.col("trade_date") == trade_date)
        if ts_codes is not None and not d_old.is_empty() and "ts_code" in d_old.columns:
            d_old = d_old.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
        return _extract_codes(d_old), _extract_daily_traded_codes(d_old)
    except Exception:
        return set(), set()


def load_domain_codes_for_date(
    raw_root: Any,
    domain: str,
    trade_date: date,
    *,
    ts_codes: list[str] | None = None,
) -> set[str]:
    """从指定年分区 raw/<domain> 读取当日已落盘的证券代码集合。"""
    part = Path(raw_root) / domain / f"year={trade_date.year:04d}" / "part.parquet"
    if not part.is_file():
        return set()
    try:
        df = pl.read_parquet(part).filter(pl.col("trade_date") == trade_date)
        if ts_codes is not None and not df.is_empty() and "ts_code" in df.columns:
            df = df.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
        return _extract_codes(df)
    except Exception:
        return set()


def load_suspended_codes_for_date(
    raw_root: Any,
    trade_date: date,
    *,
    ts_codes: list[str] | None = None,
    daily_traded_codes: set[str] | None = None,
) -> set[str]:
    """从 raw/suspend_d 读取当日停牌（suspend_type == 'S'）证券集合，并按 daily vol>0 优先裁决盘中复牌。"""
    susp_part = (
        Path(raw_root) / "suspend_d" / f"year={trade_date.year:04d}" / "part.parquet"
    )
    if not susp_part.is_file():
        return set()
    try:
        s_old = pl.read_parquet(susp_part).filter(pl.col("trade_date") == trade_date)
        if ts_codes is not None and not s_old.is_empty() and "ts_code" in s_old.columns:
            s_old = s_old.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
        raw_susp = _extract_raw_suspended_codes(s_old)
    except Exception:
        return set()
    if daily_traded_codes is None:
        _, daily_traded_codes = load_daily_codes_for_date(
            raw_root, trade_date, ts_codes=ts_codes
        )
    return raw_susp - daily_traded_codes


def compute_expected_trading_codes(
    stock_basic_df: pl.DataFrame | None,
    trade_date: date,
    raw_root: Any,
    *,
    ts_codes: list[str] | None = None,
) -> set[str]:
    """计算指定交易日应有交易的证券代码集合（在市股剔除经 daily vol>0 裁决后的有效停牌股）。"""
    listed = compute_expected_listed_codes(
        stock_basic_df, trade_date, ts_codes=ts_codes
    )
    if not listed:
        return set()
    suspended = load_suspended_codes_for_date(raw_root, trade_date, ts_codes=ts_codes)
    return listed - suspended


def evaluate_daily_coverage_with_suspend_guard(
    *,
    actual_codes: set[str],
    listed_codes: set[str],
    effective_suspended_codes: set[str],
    suspend_ready: bool,
    source_name: str,
    known_traded_codes: set[str] | None = None,
) -> tuple[str, int, int, str | None]:
    """在考虑 W0_EOD_VERIFY(suspend_d) 是否就绪的前提下，精准评估交易型源（daily/daily_basic）覆盖率。

    - 若 suspend_ready=True：按精确应交易池 listed_codes - effective_suspended_codes 核验；
    - 若 suspend_ready=False（如 suspend_d 临时失败）：
      1) 若 actual_codes 已覆盖全部在市池 listed_codes，则无未出场股，直接 READY；
      2) 若存在已知当日有成交股（known_traded_codes）却在 actual_codes 中缺失，直接抓 TRUNCATED；
      3) 否则剩余未出场在市股无法区分正常停牌与漏采，诚实标 WAIT_SOURCE_READY（严禁诬判 TRUNCATED）。
    """
    if suspend_ready:
        expected_trading = listed_codes - effective_suspended_codes
        return _evaluate_code_set_coverage(
            actual_codes, expected_trading, source_name=source_name
        )

    if not listed_codes:
        return (
            "WAIT_SOURCE_READY",
            0,
            len(actual_codes),
            f"缺少当日有效证券名录基线，无法核验 {source_name} 完整覆盖集合",
        )
    if not actual_codes:
        return (
            "WAIT_SOURCE_READY",
            len(listed_codes),
            0,
            f"当日 {source_name} 尚未返回有效数据",
        )

    missing_from_listed = sorted(listed_codes - actual_codes)
    if not missing_from_listed:
        return ("READY", len(listed_codes), len(listed_codes), None)

    # 若已知某批证券当日在 daily 中有真实成交，却在 daily_basic 中缺失，则确凿为 TRUNCATED
    if known_traded_codes:
        traded_missing = sorted((known_traded_codes & listed_codes) - actual_codes)
        if traded_missing:
            preview = ", ".join(traded_missing[:5])
            return (
                "TRUNCATED",
                len(known_traded_codes & listed_codes),
                len((known_traded_codes & listed_codes) & actual_codes),
                f"当日 {source_name} 缺失 {len(traded_missing)} 只已知已交易证券（示例：{preview}）",
            )

    preview = ", ".join(missing_from_listed[:5])
    return (
        "WAIT_SOURCE_READY",
        len(listed_codes),
        len(listed_codes & actual_codes),
        f"W0_EOD_VERIFY(suspend_d) 未就绪，尚有 {len(missing_from_listed)}/{len(listed_codes)} 只在市股无法区分正常停牌与 {source_name} 缺失（示例：{preview}），待停复牌补齐后复核",
    )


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
    """严格按 TDD §5 顺序执行单日 W0/W1 采集与独立池核验：

    1) 先拉取 daily（保存原始日线并提取 vol>0 有效成交集合）；
    2) 再执行 W0_EOD_VERIFY（suspend_d），以 daily vol>0 优先裁决盘中复牌；
    3) 基于裁决结果核验 daily 覆盖率（suspend_d 失败时诚实标 WAIT_SOURCE_READY 绝不诬判 TRUNCATED）；
    4) 独立按全量在市池 listed_codes 核验 adj_factor 与 stk_limit（含停牌股）；
    5) 独立按应交易池核验 daily_basic；
    6) 按 4 项 W1_CORE_SOURCES 全量核验汇总 W1 水印。
    """
    t_day = time.perf_counter()
    missing: list[dict[str, Any]] = []
    target_sources = (
        set(only_sources) if only_sources is not None else set(W0_W1_ALL_CORE_SOURCES)
    )

    listed_codes = compute_expected_listed_codes(
        stock_basic_df, trade_date, ts_codes=ts_codes
    )
    fallback_expected = len(listed_codes) if listed_codes else expected_pool

    def _filter_codes(df: pl.DataFrame) -> pl.DataFrame:
        if ts_codes is not None and not df.is_empty() and "ts_code" in df.columns:
            return df.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))
        return df

    # 读取当日既有 PG 状态，用于补拉单源（如补拉 suspend_d）后自动复核联动源
    with conn.cursor() as cur:
        cur.execute(
            "SELECT wave_code, source_name, status, actual_count "
            "FROM stock.wave_source_status "
            "WHERE trade_date = %s AND wave_code IN ('W0_EOD_VERIFY', 'W1')",
            (trade_date,),
        )
        prev_states: dict[tuple[str, str], tuple[str, int]] = {
            (str(w), str(s)): (str(st), int(cnt or 0))
            for w, s, st, cnt in cur.fetchall()
        }

    # ---------- Step 1: 先拉取 daily ----------
    daily_fetch_error: Exception | None = None
    actual_daily_codes: set[str] = set()
    daily_traded_codes: set[str] = set()
    daily_ok = False
    daily_count = 0

    if "daily" in target_sources:
        try:
            d_df = _filter_codes(fetcher.fetch_daily(trade_date=trade_date))
            if not d_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "daily", d_df)
            actual_daily_codes = _extract_codes(d_df)
            daily_traded_codes = _extract_daily_traded_codes(d_df)
        except Exception as err:
            daily_fetch_error = err
            daily_ok = False
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="daily",
                status="FAILED",
                expected_count=len(listed_codes) or fallback_expected,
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
    else:
        prev_daily = prev_states.get(("W1", "daily"))
        if prev_daily is not None:
            daily_ok = prev_daily[0] == "READY"
            daily_count = prev_daily[1]
        actual_daily_codes, daily_traded_codes = load_daily_codes_for_date(
            orch.config.raw_root, trade_date, ts_codes=ts_codes
        )

    # ---------- Step 2: 再执行 W0_EOD_VERIFY（suspend_d），以 daily vol>0 优先裁决盘中复牌 ----------
    raw_suspended_codes: set[str] = set()
    effective_suspended_codes: set[str] = set()
    suspend_ready = False
    suspend_fetched_ok = False
    suspend_row_count = 0

    if "suspend_d" in target_sources:
        if hasattr(fetcher, "fetch_suspend_d"):
            try:
                s_df = _filter_codes(fetcher.fetch_suspend_d(trade_date=trade_date))
                suspend_fetched_ok = True
                suspend_ready = True
                if not s_df.is_empty():
                    orch.snapshot_manager.merge_df_into_raw(conn, "suspend_d", s_df)
                    suspend_row_count = s_df.height
                    raw_suspended_codes = _extract_raw_suspended_codes(s_df)
                    effective_suspended_codes = raw_suspended_codes - daily_traded_codes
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
                    # R3-P2-07：盘中 daily 尚未出数/失败/无成交时若拉到空 suspend_d，严禁清空旧记录或焊死 LEGALLY_EMPTY
                    # 注意：Step 2 执行时 Step 2.5 尚未评估 daily_ok，须依据 Step 1 的 daily_fetch_error 与 daily_traded_codes 判定
                    prev_daily_st = (prev_states.get(("W1", "daily")) or ("", 0))[0]
                    daily_has_trades = (
                        daily_fetch_error is None
                        and bool(daily_traded_codes)
                        and (
                            "daily" in target_sources
                            or prev_daily_st in {"", "READY", "WAIT_SOURCE_READY"}
                        )
                    )
                    if not daily_has_trades:
                        suspend_ready = False
                        upsert_wave_source_status(
                            conn,
                            trade_date=trade_date,
                            wave_code="W0_EOD_VERIFY",
                            source_name="suspend_d",
                            status="WAIT_SOURCE_READY",
                            expected_count=0,
                            actual_count=0,
                            missing_summary="daily 尚未就绪或无成交记录，暂不将空 suspend_d 判为合法空日",
                        )
                        missing.append(
                            {
                                "trade_date": trade_date.isoformat(),
                                "wave_code": "W0_EOD_VERIFY",
                                "source_name": "suspend_d",
                                "status": "WAIT_SOURCE_READY",
                            }
                        )
                    else:
                        orch.snapshot_manager.merge_df_into_raw(
                            conn,
                            "suspend_d",
                            pl.DataFrame(),
                            clear_dates=[trade_date],
                        )
                        effective_suspended_codes = set()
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
                suspend_ready = False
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
            suspend_ready = False
            err_msg = "fetcher 缺少 fetch_suspend_d 实现"
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W0_EOD_VERIFY",
                source_name="suspend_d",
                status="FAILED",
                expected_count=0,
                actual_count=0,
                missing_summary=err_msg,
            )
            upsert_wave_watermark(
                conn,
                trade_date=trade_date,
                wave_code="W0_EOD_VERIFY",
                status="FAILED",
                row_count=0,
                detail_note=err_msg,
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
        prev_susp = prev_states.get(("W0_EOD_VERIFY", "suspend_d"))
        if prev_susp is not None and prev_susp[0] in {"READY", "LEGALLY_EMPTY"}:
            suspend_ready = True
            effective_suspended_codes = load_suspended_codes_for_date(
                orch.config.raw_root,
                trade_date,
                ts_codes=ts_codes,
                daily_traded_codes=daily_traded_codes,
            )
        else:
            # 严禁仅凭年分区文件存在就假定历史未登记日“零停牌”，必须有明确 suspend_d READY/LEGALLY_EMPTY 登记
            suspend_ready = False

    # ---------- Step 2.5: 评估并落库 daily 覆盖率（含 suspend_d 补齐后自动复核已落盘 daily） ----------
    need_eval_daily = ("daily" in target_sources and daily_fetch_error is None) or (
        "daily" not in target_sources
        and suspend_fetched_ok
        and bool(actual_daily_codes)
        and (prev_states.get(("W1", "daily")) or ("", 0))[0] == "WAIT_SOURCE_READY"
    )
    if need_eval_daily:
        d_status, d_exp, d_act, d_msg = evaluate_daily_coverage_with_suspend_guard(
            actual_codes=actual_daily_codes,
            listed_codes=listed_codes,
            effective_suspended_codes=effective_suspended_codes,
            suspend_ready=suspend_ready,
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

    if suspend_fetched_ok:
        upsert_wave_watermark(
            conn,
            trade_date=trade_date,
            wave_code="W0_EOD_VERIFY",
            status="READY" if daily_ok else "WAIT_SOURCE_READY",
            row_count=suspend_row_count,
            elapsed_ms=int((time.perf_counter() - t_day) * 1000),
            detail_note=(
                None
                if daily_ok
                else "suspend_d 已采集，等待 daily 覆盖核验通过后完成 W0 闭环"
            ),
        )

    # ---------- Step 3: 独立全量在市池核验 adj_factor（含停牌股，严禁扣减停牌股！） ----------
    if "adj_factor" in target_sources:
        try:
            adj_df = _filter_codes(fetcher.fetch_adj_factor(trade_date=trade_date))
            actual_adj = _extract_codes(adj_df)
            if not adj_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "adj_factor", adj_df)
            s_status, s_exp, s_act, s_msg = _evaluate_code_set_coverage(
                actual_adj,
                listed_codes,
                source_name="adj_factor",
            )
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="adj_factor",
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
                        "source_name": "adj_factor",
                        "status": s_status,
                    }
                )
        except Exception as err:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="adj_factor",
                status="FAILED",
                expected_count=len(listed_codes) or fallback_expected,
                actual_count=0,
                missing_summary=str(err)[:300],
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": "adj_factor",
                    "status": "FAILED",
                }
            )

    # ---------- Step 4: 独立应交易池核验 daily_basic（Tushare 停牌股无 daily_basic） ----------
    if "daily_basic" in target_sources:
        try:
            db_df = _filter_codes(fetcher.fetch_daily_basic(trade_date=trade_date))
            actual_db = _extract_codes(db_df)
            if not db_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, "daily_basic", db_df)
            s_status, s_exp, s_act, s_msg = evaluate_daily_coverage_with_suspend_guard(
                actual_codes=actual_db,
                listed_codes=listed_codes,
                effective_suspended_codes=effective_suspended_codes,
                suspend_ready=suspend_ready,
                source_name="daily_basic",
                known_traded_codes=daily_traded_codes,
            )
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="daily_basic",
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
                        "source_name": "daily_basic",
                        "status": s_status,
                    }
                )
        except Exception as err:
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="daily_basic",
                status="FAILED",
                expected_count=len(listed_codes) or fallback_expected,
                actual_count=0,
                missing_summary=str(err)[:300],
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": "daily_basic",
                    "status": "FAILED",
                }
            )
    elif (
        suspend_fetched_ok
        and (prev_states.get(("W1", "daily_basic")) or ("", 0))[0]
        == "WAIT_SOURCE_READY"
    ):
        # suspend_d 补齐后自动复核已落盘的 daily_basic
        actual_db = load_domain_codes_for_date(
            orch.config.raw_root, "daily_basic", trade_date, ts_codes=ts_codes
        )
        if actual_db:
            s_status, s_exp, s_act, s_msg = evaluate_daily_coverage_with_suspend_guard(
                actual_codes=actual_db,
                listed_codes=listed_codes,
                effective_suspended_codes=effective_suspended_codes,
                suspend_ready=suspend_ready,
                source_name="daily_basic",
                known_traded_codes=daily_traded_codes,
            )
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="daily_basic",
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
                        "source_name": "daily_basic",
                        "status": s_status,
                    }
                )

    # ---------- Step 5: 独立全量在市池核验 stk_limit（含停牌股，且纳入 W1 核心门禁！） ----------
    if "stk_limit" in target_sources:
        if hasattr(fetcher, "fetch_stk_limit"):
            try:
                sl_df = _filter_codes(fetcher.fetch_stk_limit(trade_date=trade_date))
                actual_sl = _extract_codes(sl_df)
                if not sl_df.is_empty():
                    orch.snapshot_manager.merge_df_into_raw(conn, "stk_limit", sl_df)
                sl_status, sl_exp, sl_act, sl_msg = _evaluate_code_set_coverage(
                    actual_sl,
                    listed_codes,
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
                    expected_count=len(listed_codes) or fallback_expected,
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
        else:
            err_msg = "fetcher 缺少 fetch_stk_limit 实现"
            upsert_wave_source_status(
                conn,
                trade_date=trade_date,
                wave_code="W1",
                source_name="stk_limit",
                status="FAILED",
                expected_count=len(listed_codes) or fallback_expected,
                actual_count=0,
                missing_summary=err_msg,
            )
            missing.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "wave_code": "W1",
                    "source_name": "stk_limit",
                    "status": "FAILED",
                }
            )

    # ---------- Step 6: 汇总当日 W1 水印（4 项核心源全 READY 方可标 READY） ----------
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


__all__ = [
    "W0_EOD_SOURCES",
    "W0_W1_ALL_CORE_SOURCES",
    "W1_CORE_SOURCES",
    "compute_expected_listed_codes",
    "compute_expected_trading_codes",
    "evaluate_daily_coverage_with_suspend_guard",
    "fetch_and_record_w0_w1_for_date",
    "load_daily_codes_for_date",
    "load_domain_codes_for_date",
    "load_suspended_codes_for_date",
]
