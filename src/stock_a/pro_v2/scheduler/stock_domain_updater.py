"""W4 按股财报/筹码域固定批次续拉、周六 20% 游标轮询、披露日历与 TDX GN 日更增量模块（P0-25 根因闭合）。

覆盖 TDD §5 要求的 8 大日更增量域（top10_holders 已按合同正式裁撤）：
1. disclosure_date（财报披露日历增量拉取 + 定向驱动新披露股财报更新）
2. income / balancesheet / cashflow / fina_indicator（定向新披露股 + 固定批次续拉 + 周六/每满 7 日 20% 游标轮询）
3. top10_floatholders（随财报披露/游标同步更新）
4. pledge_stat（周频股权质押增量更新 + 实采周截止日 wave_source_status 登记，打通 P0-21）
5. tdx_gn_members（本机只读 TDX 目录当日概念成员同步落盘，缺失安全降级不阻断）

游标持久化完全复用 PG stock.backfill_checkpoint（domain='w4_stock_cursor', batch_window_id='ROTATION_V1'），
不新增冗余表或旁路文件，跨重启零丢失且天然受事务保护。
"""

from __future__ import annotations

import inspect
import math
import threading
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.client.backfill_runner import (
    load_backfill_checkpoints,
    upsert_backfill_checkpoint,
)
from stock_a.pro_v2.client.rate_limiter import TushareDailyQuotaError
from stock_a.pro_v2.client.tushare_market_fetcher import _concat_frames
from stock_a.pro_v2.scheduler.pg_state import upsert_wave_source_status
from stock_a.pro_v2.scheduler.w2_w3_w4_fetcher import (
    is_past_release_cutoff,
    sync_w4_wave_watermark,
)

CURSOR_DOMAIN = "w4_stock_cursor"
CURSOR_BATCH_WINDOW_ID = "ROTATION_V1"

DAILY_ROTATION_STOCK_DOMAINS: tuple[str, ...] = (
    "income",
    "balancesheet",
    "cashflow",
    "fina_indicator",
    "top10_floatholders",
    "pledge_stat",
)

DEFAULT_DAILY_STOCK_BATCH_SIZE = 50
WEEKLY_ROTATION_RATIO = 0.20


def quarter_end_dates_for_window(start_date: date, end_date: date) -> list[date]:
    """生成覆盖 [start_date, end_date] 所需查询的财报季度报告期列表（含上一年度年报与当年各季）。"""
    quarters: list[date] = []
    # 上一年度年报往往在次年 1–4 月披露，因此向前多涵盖 1 年报告期
    for y in range(start_date.year - 1, end_date.year + 1):
        for m, d in ((3, 31), (6, 30), (9, 30), (12, 31)):
            qd = date(y, m, d)
            if qd <= end_date:
                quarters.append(qd)
    return quarters


def _load_cursor_state(
    conn: psycopg.Connection[Any],
    domain_key: str,
) -> tuple[int, date | None, date | None]:
    """读取指定域的游标状态：(cursor_offset, last_daily_run_date, last_weekly_rotation_date)。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT row_count, report_period, source_ann_or_modify_date
            FROM stock.backfill_checkpoint
            WHERE domain = %s AND batch_window_id = %s AND shard_key = %s
            """,
            (CURSOR_DOMAIN, CURSOR_BATCH_WINDOW_ID, domain_key),
        )
        row = cur.fetchone()
    if row is None:
        return 0, None, None
    return max(0, int(row[0] or 0)), row[1], row[2]


def _save_cursor_state(
    conn: psycopg.Connection[Any],
    domain_key: str,
    *,
    next_offset: int,
    last_daily_run_date: date,
    last_weekly_rotation_date: date | None,
) -> None:
    """持久化游标位置至 stock.backfill_checkpoint（status='MERGED'）。"""
    upsert_backfill_checkpoint(
        conn,
        domain=CURSOR_DOMAIN,
        batch_window_id=CURSOR_BATCH_WINDOW_ID,
        shard_key=domain_key,
        status="MERGED",
        inbox_rel_path=None,
        row_count=max(0, int(next_offset)),
        report_period=last_daily_run_date,
        source_ann_or_modify_date=last_weekly_rotation_date,
        error_message=None,
    )


def _should_trigger_weekly_rotation(
    target_date: date,
    prev_anchor_date: date | None,
    last_weekly_date: date | None,
) -> bool:
    """判断是否应触发周六 20% 游标轮询（周六当日 / 断档跨过周六 / 距上次周度轮询 >= 7 自然日）。"""
    if last_weekly_date is not None and last_weekly_date >= target_date:
        return False
    if target_date.weekday() == 5:
        return True
    if last_weekly_date is not None and (target_date - last_weekly_date).days >= 7:
        return True
    if prev_anchor_date is not None and target_date > prev_anchor_date:
        cur_d = prev_anchor_date + timedelta(days=1)
        while cur_d <= target_date:
            if cur_d.weekday() == 5:
                return True
            cur_d += timedelta(days=1)
    return False


def _slice_circular(codes: list[str], offset: int, count: int) -> tuple[list[str], int]:
    """从有序股票列表按游标环形截取 count 只股票并返回 (选中列表, 新游标偏移)。"""
    n = len(codes)
    if n == 0 or count <= 0:
        return [], 0
    take = min(n, count)
    start = offset % n
    if start + take <= n:
        picked = codes[start : start + take]
        next_off = (start + take) % n
    else:
        tail = codes[start:]
        rem = take - len(tail)
        picked = tail + codes[:rem]
        next_off = rem % n
    return picked, next_off


def extract_recently_disclosed_codes(
    raw_root: Path,
    *,
    window_start: date,
    window_end: date,
    valid_codes_set: set[str],
) -> dict[str, date]:
    """从 raw/disclosure_date.parquet 筛选窗口内披露/预计披露/修订的优先证券及最新指纹日。"""
    disc_path = raw_root / "disclosure_date.parquet"
    if not disc_path.is_file():
        return {}
    try:
        df = pl.read_parquet(disc_path)
    except Exception:
        return {}
    if df.is_empty() or "ts_code" not in df.columns:
        return {}

    date_cols = [
        c
        for c in ("actual_date", "pre_date", "modify_date", "ann_date")
        if c in df.columns
    ]
    if not date_cols:
        return {}
    cond = pl.lit(False)
    for col in date_cols:
        cond = cond | (
            pl.col(col).is_not_null()
            & (pl.col(col) >= window_start)
            & (pl.col(col) <= window_end)
        )
    matched = df.filter(cond)
    if matched.is_empty():
        return {}
    fp_by_code: dict[str, date] = {}
    for row in matched.select(["ts_code", *date_cols]).iter_rows(named=True):
        code = str(row["ts_code"] or "")
        if not code or (valid_codes_set and code not in valid_codes_set):
            continue
        best_d: date | None = None
        for col in date_cols:
            dv = row.get(col)
            if isinstance(dv, date) and window_start <= dv <= window_end:
                if best_d is None or dv > best_d:
                    best_d = dv
        if best_d is not None:
            prev_d = fp_by_code.get(code)
            if prev_d is None or best_d > prev_d:
                fp_by_code[code] = best_d
    return fp_by_code


def _load_disclosed_fingerprints(
    conn: psycopg.Connection[Any],
    domain: str,
) -> dict[str, date]:
    """读取单股已采披露指纹（跳过 7 天窗口内已采过的同一份财报披露，复用 backfill_checkpoint）。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT shard_key, source_ann_or_modify_date
            FROM stock.backfill_checkpoint
            WHERE domain = %s AND batch_window_id = 'DISCLOSED_FP_V1'
            """,
            (f"w4_disc_fp_{domain}",),
        )
        return {
            str(r[0]): r[1]
            for r in cur.fetchall()
            if r[0] is not None and isinstance(r[1], date)
        }


def refresh_disclosure_date_for_catchup(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    fetcher: Any,
    target_date: date,
    ts_codes: list[str] | None = None,
    now_dt: datetime | None = None,
) -> list[dict[str, Any]]:
    """日更增量拉取最新财报披露日历（disclosure_date）并登记 wave_source_status。"""
    if fetcher is None or not hasattr(fetcher, "fetch_disclosure_date"):
        return []
    missing: list[dict[str, Any]] = []
    try:
        sig = inspect.signature(fetcher.fetch_disclosure_date)
        frames: list[pl.DataFrame] = []
        # 优先按最新 2 个报告期拉全市场披露日历（2 次请求即可覆盖全市场），若仅支持 ts_code 则降级按股拉
        if "end_date" in sig.parameters:
            recent_quarters = quarter_end_dates_for_window(
                target_date - timedelta(days=180), target_date
            )[-2:]
            for qd in recent_quarters:
                part = fetcher.fetch_disclosure_date(end_date=qd)
                if part is not None and not part.is_empty():
                    frames.append(part)
        elif "ann_date" in sig.parameters:
            part = fetcher.fetch_disclosure_date(ann_date=target_date)
            if part is not None and not part.is_empty():
                frames.append(part)
        elif "ts_code" in sig.parameters and ts_codes:
            for c in ts_codes:
                part = fetcher.fetch_disclosure_date(ts_code=c)
                if part is not None and not part.is_empty():
                    frames.append(part)

        merged = _concat_frames(frames) if frames else pl.DataFrame()
        if (
            ts_codes is not None
            and not merged.is_empty()
            and "ts_code" in merged.columns
        ):
            merged = merged.filter(pl.col("ts_code").cast(pl.String).is_in(ts_codes))

        if not merged.is_empty():
            orch.snapshot_manager.merge_df_into_raw(conn, "disclosure_date", merged)
            # R3-P0-05：截止窗前拉到非空披露日历仍标 WAIT_SOURCE_READY 待截止后补全
            past_cutoff_ne, cutoff_dt_ne = is_past_release_cutoff(
                "disclosure_date", target_date, now_dt=now_dt
            )
            if not past_cutoff_ne:
                upsert_wave_source_status(
                    conn,
                    trade_date=target_date,
                    wave_code="W4",
                    source_name="disclosure_date",
                    status="WAIT_SOURCE_READY",
                    expected_count=merged.height,
                    actual_count=merged.height,
                    missing_summary=f"disclosure_date 尚未到达发布截止窗（{cutoff_dt_ne.strftime('%Y-%m-%d %H:%M')}），待截止后复拉",
                    next_probe_at=cutoff_dt_ne.astimezone(timezone.utc),
                )
                missing.append(
                    {
                        "trade_date": target_date.isoformat(),
                        "wave_code": "W4",
                        "source_name": "disclosure_date",
                        "status": "WAIT_SOURCE_READY",
                    }
                )
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=target_date,
                    wave_code="W4",
                    source_name="disclosure_date",
                    status="READY",
                    expected_count=merged.height,
                    actual_count=merged.height,
                )
        else:
            past_cutoff, cutoff_dt = is_past_release_cutoff(
                "disclosure_date", target_date, now_dt=now_dt
            )
            if not past_cutoff:
                upsert_wave_source_status(
                    conn,
                    trade_date=target_date,
                    wave_code="W4",
                    source_name="disclosure_date",
                    status="WAIT_SOURCE_READY",
                    expected_count=0,
                    actual_count=0,
                    missing_summary=f"disclosure_date 尚未到达发布截止窗（{cutoff_dt.strftime('%Y-%m-%d %H:%M')}）",
                    next_probe_at=cutoff_dt.astimezone(timezone.utc),
                )
                missing.append(
                    {
                        "trade_date": target_date.isoformat(),
                        "wave_code": "W4",
                        "source_name": "disclosure_date",
                        "status": "WAIT_SOURCE_READY",
                    }
                )
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=target_date,
                    wave_code="W4",
                    source_name="disclosure_date",
                    status="LEGALLY_EMPTY",
                    expected_count=0,
                    actual_count=0,
                    missing_summary="当日无新增披露日历更新",
                )
    except Exception as exc:
        upsert_wave_source_status(
            conn,
            trade_date=target_date,
            wave_code="W4",
            source_name="disclosure_date",
            status="FAILED",
            expected_count=1,
            actual_count=0,
            missing_summary=f"disclosure_date 增量拉取异常：{type(exc).__name__}: {str(exc)[:180]}",
        )
        missing.append(
            {
                "trade_date": target_date.isoformat(),
                "wave_code": "W4",
                "source_name": "disclosure_date",
                "status": "FAILED",
            }
        )
    return missing


def compute_pledge_stat_coverage_by_date(
    raw_root: Path,
    *,
    all_codes: Sequence[str],
    window_start: date,
    window_end: date,
    polled_full_pool: bool = False,
) -> tuple[int, dict[date, int], set[date]]:
    """计算 raw/chips/pledge_stat 在 [window_start, window_end] 内各周截止日的非北交去重股覆盖数（单一真相）。

    真实 A 股市场中无股权质押的个股在 Tushare pledge_stat 下正常不返行（下游 evaluate_high_pledge 对无行股
    诚实保持 UNKNOWN、绝不补零）。因此 READY 判定严格区分两种业务态：
    - polled_full_pool=True（全池初始化 SUCCESS 或单轮已扫完整个非北交池）：有有效非北交周报行即 READY；
    - polled_full_pool=False（日更部分批次轮询或初始化部分失败未扫完全池）：仅当 actual_cnt >= non_bj_expected 才 READY，
      否则保持未就绪（WAIT_SOURCE_READY），杜绝部分批次虚标 READY 或 PG 与快照 M4 状态分裂。
    """
    from stock_a.pro_v2.scheduler.m4_materializer import read_raw_domain

    non_bj_pool = {str(c) for c in all_codes if not str(c).endswith(".BJ")}
    non_bj_expected = len(non_bj_pool)
    counts_by_date: dict[date, int] = {}
    fully_ready_dates: set[date] = set()

    plg_raw = read_raw_domain(raw_root, "pledge_stat")
    if not plg_raw.is_empty() and "end_date" in plg_raw.columns:
        plg_non_bj = plg_raw.filter(
            ~pl.col("ts_code").cast(pl.String).str.ends_with(".BJ")
        )
        if non_bj_pool and "ts_code" in plg_non_bj.columns:
            plg_non_bj = plg_non_bj.filter(
                pl.col("ts_code").cast(pl.String).is_in(sorted(non_bj_pool))
            )
        for d_val in plg_non_bj["end_date"].drop_nulls().unique().to_list():
            if isinstance(d_val, date) and window_start <= d_val <= window_end:
                day_df = plg_non_bj.filter(pl.col("end_date") == d_val)
                actual_cnt = (
                    int(day_df["ts_code"].n_unique())
                    if "ts_code" in day_df.columns
                    else int(day_df.height)
                )
                counts_by_date[d_val] = actual_cnt
                if (polled_full_pool and actual_cnt > 0) or (
                    non_bj_expected > 0 and actual_cnt >= non_bj_expected
                ):
                    fully_ready_dates.add(d_val)
    return non_bj_expected, counts_by_date, fully_ready_dates


def register_pledge_stat_readiness_from_raw(
    conn: psycopg.Connection[Any],
    *,
    raw_root: Path,
    all_codes: list[str],
    window_start: date,
    window_end: date,
    polled_full_pool: bool = False,
    published_snapshot_seq: int | None = None,
) -> None:
    """读取 raw/chips/pledge_stat 在窗口内实采周截止日，按非北交口径登记 wave_source_status。

    R3-P0-04 根治：局部日更轮询（polled_full_pool=False）严禁将 PG 中已经 READY 的历史周报日倒灌降级为
    WAIT_SOURCE_READY 或在空表时覆写 LEGALLY_EMPTY；仅在全池轮询完成（polled_full_pool=True）或实际覆盖
    达到全部非北交股时标记 READY。
    """
    from stock_a.pro_v2.scheduler import wave_orchestrator as _wo_mod

    non_bj_expected, counts_by_date, fully_ready_dates = (
        compute_pledge_stat_coverage_by_date(
            raw_root,
            all_codes=all_codes,
            window_start=window_start,
            window_end=window_end,
            polled_full_pool=polled_full_pool,
        )
    )
    existing_ready_dates: set[date] = set()
    if not polled_full_pool:
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT trade_date
                    FROM stock.wave_source_status
                    WHERE wave_code = 'W4'
                      AND source_name = 'pledge_stat'
                      AND status = 'READY'
                      AND trade_date BETWEEN %s AND %s
                    """,
                    (window_start, window_end),
                )
                existing_ready_dates = {
                    r[0] for r in cur.fetchall() if isinstance(r[0], date)
                }
        except Exception:
            existing_ready_dates = set()

    if counts_by_date:
        for p_dt in sorted(counts_by_date):
            if not polled_full_pool and p_dt in existing_ready_dates:
                # 保护既有 READY 历史周报日不被局部 50 股/20% 轮询倒灌降级，引发 365 日全重算雪崩
                continue
            actual_cnt = counts_by_date[p_dt]
            full_covered = p_dt in fully_ready_dates
            _wo_mod.upsert_wave_source_status(
                conn,
                trade_date=p_dt,
                wave_code="W4",
                source_name="pledge_stat",
                status="READY" if full_covered else "WAIT_SOURCE_READY",
                expected_count=non_bj_expected,
                actual_count=actual_cnt,
                missing_summary=(
                    None
                    if full_covered
                    else f"pledge_stat 周报覆盖 {actual_cnt}/{non_bj_expected} 只非北交股，待后续轮询补齐"
                ),
                published_snapshot_seq=(
                    published_snapshot_seq if full_covered else None
                ),
                pending_publish=(
                    (published_snapshot_seq is None) if full_covered else False
                ),
            )
    elif polled_full_pool:
        _wo_mod.upsert_wave_source_status(
            conn,
            trade_date=window_end,
            wave_code="W4",
            source_name="pledge_stat",
            status="LEGALLY_EMPTY",
            expected_count=non_bj_expected,
            actual_count=0,
            missing_summary=f"{window_start.isoformat()}..{window_end.isoformat()} 无质押统计周报记录",
            published_snapshot_seq=published_snapshot_seq,
            pending_publish=(published_snapshot_seq is None),
        )
    elif window_end not in existing_ready_dates:
        _wo_mod.upsert_wave_source_status(
            conn,
            trade_date=window_end,
            wave_code="W4",
            source_name="pledge_stat",
            status="WAIT_SOURCE_READY",
            expected_count=non_bj_expected,
            actual_count=0,
            missing_summary=f"局部质押轮询未覆盖全池（{window_start.isoformat()}..{window_end.isoformat()} 暂未发现记录）",
        )


def run_daily_stock_domains_incremental(
    orch: Any,
    conn: psycopg.Connection[Any],
    *,
    fetcher: Any,
    fin_fetcher: Any | None,
    stock_basic_df: pl.DataFrame,
    target_date: date,
    prev_anchor_date: date | None,
    ts_codes: list[str] | None = None,
    daily_batch_size: int = DEFAULT_DAILY_STOCK_BATCH_SIZE,
    now_dt: datetime | None = None,
    cancel_event: threading.Event | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """执行日更期按股财报/筹码 7 域增量更新（disclosure_date + 财报四表 + top10_floatholders + pledge_stat）。

    策略严格对齐 TDD §5：
    1) 先拉取最新 disclosure_date，筛选近期披露/修订股作为优先更新集；
    2) 常规交易日推进固定小批次（daily_batch_size），周六或距上次周度轮询 >= 7 自然日自动触发 20% 大轮询；
    3) 持久化游标至 stock.backfill_checkpoint，跨重启可续且不重复空转；
    4) 质押更新后按非北交口径登记实采周截止日 wave_source_status，打通 P0-21 覆盖率闭环。
    """
    missing: list[dict[str, Any]] = []
    updated_symbols_set: set[str] = set()
    updated_symbols_by_domain: dict[str, set[str]] = {}
    earliest_effective_date: date | None = None
    meta: dict[str, Any] = {
        "weekly_rotation_triggered": False,
        "priority_disclosed_count": 0,
        "updated_counts": {},
        "updated_symbols": [],
        "updated_symbols_by_domain": {},
        "cancelled": False,
    }

    # 1) 刷新 disclosure_date
    missing.extend(
        refresh_disclosure_date_for_catchup(
            orch,
            conn,
            fetcher=fetcher,
            target_date=target_date,
            ts_codes=ts_codes,
            now_dt=now_dt,
        )
    )
    if fin_fetcher is None:
        return missing, meta

    if stock_basic_df.is_empty() or "ts_code" not in stock_basic_df.columns:
        return missing, meta
    all_codes = sorted(
        {
            str(c)
            for c in stock_basic_df["ts_code"].cast(pl.String).drop_nulls().to_list()
        }
    )
    if ts_codes is not None:
        req_set = set(ts_codes)
        all_codes = [c for c in all_codes if c in req_set]
    if not all_codes:
        return missing, meta
    valid_set = set(all_codes)

    lookback_start = (
        min(prev_anchor_date, target_date - timedelta(days=7))
        if prev_anchor_date is not None
        else target_date - timedelta(days=7)
    )
    priority_fp_map = extract_recently_disclosed_codes(
        orch.config.raw_root,
        window_start=lookback_start,
        window_end=target_date,
        valid_codes_set=valid_set,
    )
    meta["priority_disclosed_count"] = len(priority_fp_map)

    # 预加载当日游标，以首个代表域判断是否触发周六 20% 大轮询
    _, _, sample_last_weekly = _load_cursor_state(conn, DAILY_ROTATION_STOCK_DOMAINS[0])
    weekly_mode = _should_trigger_weekly_rotation(
        target_date, prev_anchor_date, sample_last_weekly
    )
    meta["weekly_rotation_triggered"] = weekly_mode

    f_start = min(
        target_date - timedelta(days=365),
        orch.config.regime_calendar.fundamentals_start,
    )
    chips_start = target_date - timedelta(days=365)

    domain_methods: dict[str, tuple[str, Any]] = {
        "income": (
            "fetch_income",
            lambda c: fin_fetcher.fetch_income(
                c, start_date=f_start, end_date=target_date
            ),
        ),
        "balancesheet": (
            "fetch_balancesheet",
            lambda c: fin_fetcher.fetch_balancesheet(
                c, start_date=f_start, end_date=target_date
            ),
        ),
        "cashflow": (
            "fetch_cashflow",
            lambda c: fin_fetcher.fetch_cashflow(
                c, start_date=f_start, end_date=target_date
            ),
        ),
        "fina_indicator": (
            "fetch_fina_indicator",
            lambda c: fin_fetcher.fetch_fina_indicator(
                c, start_date=f_start, end_date=target_date
            ),
        ),
        "top10_floatholders": (
            "fetch_top10_floatholders",
            lambda c: fin_fetcher.fetch_top10_floatholders(
                c, start_date=chips_start, end_date=target_date
            ),
        ),
        "pledge_stat": (
            "fetch_pledge_stat",
            lambda c: fin_fetcher.fetch_pledge_stat(ts_code=c),
        ),
    }

    quota_hit = False
    for dom in DAILY_ROTATION_STOCK_DOMAINS:
        if cancel_event is not None and cancel_event.is_set():
            meta["cancelled"] = True
            break
        if quota_hit:
            missing.append(
                {
                    "trade_date": target_date.isoformat(),
                    "wave_code": "W4",
                    "source_name": dom,
                    "status": "WAIT_SOURCE_READY",
                }
            )
            continue

        method_name, call_fn = domain_methods[dom]
        if not hasattr(fin_fetcher, method_name):
            continue

        cur_offset, last_daily_d, last_weekly_d = _load_cursor_state(conn, dom)
        dom_weekly = _should_trigger_weekly_rotation(
            target_date, prev_anchor_date, last_weekly_d
        )
        # 过滤 7 天窗口内已经以同指纹日期拉取过的披露优先股，避免连续多日重复拉同一份财报
        if dom == "pledge_stat":
            fresh_priority_codes: dict[str, date] = {}
        else:
            existing_fps = _load_disclosed_fingerprints(conn, dom)
            fresh_priority_codes = {
                c: fp_d
                for c, fp_d in priority_fp_map.items()
                if existing_fps.get(c) is None or fp_d > existing_fps[c]
            }
        # 同一日重跑且未进入周度轮询时，避免同日游标反复空转推进
        if last_daily_d == target_date and not dom_weekly and not fresh_priority_codes:
            meta["updated_counts"][dom] = 0
            continue

        # 质押域仅面向非北交股票轮询；财报域全池轮询
        pool_codes = (
            [c for c in all_codes if not c.endswith(".BJ")]
            if dom == "pledge_stat"
            else all_codes
        )
        if not pool_codes:
            meta["updated_counts"][dom] = 0
            continue

        batch_sz = (
            max(1, math.ceil(len(pool_codes) * WEEKLY_ROTATION_RATIO))
            if dom_weekly
            else min(len(pool_codes), max(1, int(daily_batch_size)))
        )

        rot_codes, next_offset = _slice_circular(pool_codes, cur_offset, batch_sz)
        # R3-P1-14：优先股与常规轮询游标分离顺序（先连续推进轮询股，再处理新披露优先股，防优先股报错错推游标）
        if dom == "pledge_stat":
            target_batch = rot_codes
            priority_only_codes: list[str] = []
        else:
            rot_set_tmp = set(rot_codes)
            priority_only_codes = [
                c for c in sorted(fresh_priority_codes.keys()) if c not in rot_set_tmp
            ]
            target_batch = list(rot_codes) + priority_only_codes

        frames: list[pl.DataFrame] = []
        completed_rot = 0
        completed_priority: list[str] = []
        pulled_codes: list[str] = []
        rot_failed = False
        dom_failed: Exception | None = None
        dom_cancelled = False
        try:
            for c in rot_codes:
                if cancel_event is not None and cancel_event.is_set():
                    dom_cancelled = True
                    meta["cancelled"] = True
                    break
                try:
                    part = call_fn(c)
                except Exception:
                    rot_failed = True
                    raise
                if part is not None and not part.is_empty():
                    frames.append(part)
                pulled_codes.append(c)
                completed_rot += 1
                if c in fresh_priority_codes:
                    completed_priority.append(c)
            if not dom_cancelled and not rot_failed:
                for c in priority_only_codes:
                    if cancel_event is not None and cancel_event.is_set():
                        dom_cancelled = True
                        meta["cancelled"] = True
                        break
                    part = call_fn(c)
                    if part is not None and not part.is_empty():
                        frames.append(part)
                    pulled_codes.append(c)
                    completed_priority.append(c)
        except TushareDailyQuotaError as q_err:
            quota_hit = True
            dom_failed = q_err
            upsert_wave_source_status(
                conn,
                trade_date=target_date,
                wave_code="W4",
                source_name=dom,
                status="WAIT_SOURCE_READY",
                expected_count=len(target_batch),
                actual_count=completed_rot,
                missing_summary=f"{dom} 触发日配额挂起，已保留前 {completed_rot} 股进度：{str(q_err)[:150]}",
            )
            missing.append(
                {
                    "trade_date": target_date.isoformat(),
                    "wave_code": "W4",
                    "source_name": dom,
                    "status": "WAIT_SOURCE_READY",
                }
            )
        except Exception as err:
            dom_failed = err
            upsert_wave_source_status(
                conn,
                trade_date=target_date,
                wave_code="W4",
                source_name=dom,
                status="FAILED",
                expected_count=len(target_batch),
                actual_count=completed_rot,
                missing_summary=f"{dom} 日更增量采集失败：{type(err).__name__}: {str(err)[:160]}",
            )
            missing.append(
                {
                    "trade_date": target_date.isoformat(),
                    "wave_code": "W4",
                    "source_name": dom,
                    "status": "FAILED",
                }
            )

        dom_updated_syms: set[str] = set()
        if frames:
            merged_df = _concat_frames(frames)
            if not merged_df.is_empty():
                orch.snapshot_manager.merge_df_into_raw(conn, dom, merged_df)
                # R3-P0-06a：记录按股域补入的最早生效日（pit_ann_date/ann_date/end_date），驱动向后有界传播重算
                for eff_col in ("pit_ann_date", "f_ann_date", "ann_date", "end_date"):
                    if eff_col in merged_df.columns:
                        d_min_v = (
                            merged_df[eff_col]
                            .cast(pl.Date, strict=False)
                            .drop_nulls()
                            .min()
                        )
                        if isinstance(d_min_v, date):
                            if (
                                earliest_effective_date is None
                                or d_min_v < earliest_effective_date
                            ):
                                earliest_effective_date = d_min_v
                            break
                if "ts_code" in merged_df.columns:
                    dom_updated_syms.update(
                        str(c)
                        for c in merged_df["ts_code"]
                        .cast(pl.String)
                        .drop_nulls()
                        .unique()
                        .to_list()
                        if str(c).strip()
                    )
        if pulled_codes:
            dom_updated_syms.update(pulled_codes)
        if dom_updated_syms:
            updated_symbols_set.update(dom_updated_syms)
            updated_symbols_by_domain.setdefault(dom, set()).update(dom_updated_syms)

        # 持久化本次已拉取的新披露优先股指纹，避免 7 天并集内重复拉取
        for fp_code in completed_priority:
            upsert_backfill_checkpoint(
                conn,
                domain=f"w4_disc_fp_{dom}",
                batch_window_id="DISCLOSED_FP_V1",
                shard_key=fp_code,
                status="MERGED",
                inbox_rel_path=None,
                row_count=1,
                report_period=target_date,
                source_ann_or_modify_date=fresh_priority_codes[fp_code],
                error_message=None,
            )

        if cancel_event is not None and cancel_event.is_set():
            dom_cancelled = True
            meta["cancelled"] = True

        # R3-P1-14：仅推进实际连续完成的轮询步数；失败或取消时绝不写 last_daily_run_date=target_date，避免同日重试被静默跳过
        if completed_rot > 0 or (dom_failed is None and not dom_cancelled):
            adv_offset = (cur_offset + completed_rot) % len(pool_codes)
            _save_cursor_state(
                conn,
                dom,
                next_offset=adv_offset,
                last_daily_run_date=(
                    target_date
                    if (dom_failed is None and not dom_cancelled)
                    else last_daily_d
                ),
                last_weekly_rotation_date=(
                    target_date
                    if (
                        dom_weekly
                        and dom_failed is None
                        and not dom_cancelled
                        and completed_rot >= len(rot_codes)
                    )
                    else last_weekly_d
                ),
            )
        meta["updated_counts"][dom] = completed_rot

        if dom_failed is None and not dom_cancelled:
            if dom == "pledge_stat":
                register_pledge_stat_readiness_from_raw(
                    conn,
                    raw_root=orch.config.raw_root,
                    all_codes=all_codes,
                    window_start=chips_start,
                    window_end=target_date,
                    polled_full_pool=(completed_rot >= len(pool_codes)),
                )
            else:
                upsert_wave_source_status(
                    conn,
                    trade_date=target_date,
                    wave_code="W4",
                    source_name=dom,
                    status="READY",
                    expected_count=len(target_batch),
                    actual_count=len(target_batch),
                    missing_summary=(
                        f"{'周度20%轮询' if dom_weekly else '日更批次'}更新 {len(target_batch)} 股"
                        f"（含新披露优先 {len(fresh_priority_codes)} 股，游标 -> {next_offset}/{len(pool_codes)}）"
                    ),
                )

    meta["updated_symbols"] = sorted(updated_symbols_set)
    meta["updated_symbols_by_domain"] = {
        dom: sorted(syms) for dom, syms in updated_symbols_by_domain.items() if syms
    }
    meta["earliest_effective_date"] = (
        earliest_effective_date.isoformat()
        if earliest_effective_date is not None
        else None
    )
    # R2-P1-21：按股域增量更新完毕后同步按公告域+按股域统一口径刷新当日 W4 水印
    sync_w4_wave_watermark(
        conn,
        trade_date=target_date,
        elapsed_ms=0,
        detail_prefix="W4 按股域增量后汇总",
    )
    return missing, meta


def refresh_tdx_gn_for_date(
    orch: Any,
    conn: psycopg.Connection[Any] | None,
    *,
    fetcher: Any,
    observed_date: date,
    write_status_to_pg: bool = True,
) -> tuple[pl.DataFrame, dict[str, Any] | None]:
    """读取本机只读 TDX GN 概念成员（仅当日有效），写入 raw/tdx_gn_members.parquet 并返回快照载荷。"""
    if fetcher is None or not hasattr(fetcher, "read_tdx_gn_today_only"):
        return pl.DataFrame(), None
    try:
        tdx_df = fetcher.read_tdx_gn_today_only(observed_date=observed_date)
    except Exception as exc:
        rec = {
            "trade_date": observed_date,
            "wave_code": "W1",
            "source_name": "tdx_gn_members",
            "status": "FAILED",
            "expected_count": 0,
            "actual_count": 0,
            "missing_summary": f"TDX GN 解析异常：{type(exc).__name__}: {str(exc)[:180]}",
        }
        if write_status_to_pg and conn is not None:
            upsert_wave_source_status(conn, **rec)
        return pl.DataFrame(), rec

    if tdx_df is not None and not tdx_df.is_empty():
        if write_status_to_pg and conn is not None:
            orch.snapshot_manager.merge_df_into_raw(
                conn,
                "tdx_gn_members",
                tdx_df,
                replace_scope="full_table",
            )
            upsert_wave_source_status(
                conn,
                trade_date=observed_date,
                wave_code="W1",
                source_name="tdx_gn_members",
                status="READY",
                expected_count=tdx_df.height,
                actual_count=tdx_df.height,
            )
        return tdx_df, {
            "trade_date": observed_date,
            "wave_code": "W1",
            "source_name": "tdx_gn_members",
            "status": "READY",
            "expected_count": tdx_df.height,
            "actual_count": tdx_df.height,
            "missing_summary": None,
        }

    rec = {
        "trade_date": observed_date,
        "wave_code": "W1",
        "source_name": "tdx_gn_members",
        "status": "LEGALLY_EMPTY",
        "expected_count": 0,
        "actual_count": 0,
        "missing_summary": "本机未检测到 TDX GN 概念文件或无有效 GN 成员，已安全降级为空表",
    }
    if write_status_to_pg and conn is not None:
        upsert_wave_source_status(conn, **rec)
    return pl.DataFrame(), rec


__all__ = [
    "CURSOR_BATCH_WINDOW_ID",
    "CURSOR_DOMAIN",
    "DAILY_ROTATION_STOCK_DOMAINS",
    "DEFAULT_DAILY_STOCK_BATCH_SIZE",
    "WEEKLY_ROTATION_RATIO",
    "extract_recently_disclosed_codes",
    "quarter_end_dates_for_window",
    "refresh_disclosure_date_for_catchup",
    "refresh_tdx_gn_for_date",
    "register_pledge_stat_readiness_from_raw",
    "run_daily_stock_domains_incremental",
]
