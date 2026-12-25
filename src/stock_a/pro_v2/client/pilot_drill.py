"""Pro V2 工作项 28/29：50 股全波段演练、单源物理自洽校验、真实容量模型校核与 G3 硬门禁分段控制器。

安全边界（AGENTS.md A07 & G3 硬门禁 & P0-26/P1-39/P2-18 根因硬化）：
- 未经用户显式授权（user_confirmed_g3=True）且未在 PG stock.job_runs 实查到
  job_kind='STAGE2_SHORT_WINDOW' AND status='SUCCESS' 证据，Stage 3 全量历史初始化一律硬拒绝执行；
- Stage 2 短窗实测与 50 股小试强制自动执行 verify_tushare_physical_consistency 与下游核心非空门禁，
  任一门禁不通过自动降级 job_runs 为 FAILED 并拒绝签发 stage2_verified=True；
- 彻底移除已取消的 BaoStock 跨源对照（compare_cross_source_ohlc）死代码与过时文案。
"""

from __future__ import annotations

import math
import os
import time
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import psycopg

from stock_a.pro_v2.config import (
    ProV2Config,
    get_default_regime_calendar,
    load_pro_v2_config,
)
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader
from stock_a.pro_v2.scheduler.pg_state import connect_v2, finish_job_run
from stock_a.pro_v2.scheduler.wave_orchestrator import WaveOrchestrator

# Stage 3 重构后（区间拉取 index_daily/hsgt/margin/suspend_d/block_trade/公告域 + 去重 dividend）的真实请求模型常量
PER_SYMBOL_API_CALLS_BASELINE: int = (
    8  # 三表×1 + fina_indicator×2 + 分红×1 + 十大流通×1 + 质押×1（无双倍 dividend）
)
PER_DAY_API_DOMAINS_BASELINE: int = 8  # daily / adj_factor / daily_basic / stk_limit / moneyflow / margin_detail / top_list / top_inst
DIM_STATIC_CALLS_BASELINE: int = (
    172  # trade_cal(1)+stock_basic(1)+namechange(1)+sw_cls(3)+sw_mem(~166)
)
INDEX_RANGE_CALLS_BASELINE: int = (
    8  # 8 大基准指数按区间各 1 次（原逐日 13,568 次已根除）
)
BASELINE_1450_SESSIONS: int = 1450


@dataclass(frozen=True)
class CapacityEstimate:
    market_daily_start: str
    formal_research_start: str
    estimated_sessions: int
    symbol_count: int
    rate_limit_rpm: int
    per_symbol_calls: int
    per_day_calls: int
    range_and_dim_calls: int
    total_calls_lower_bound: int
    ideal_minutes_lower_bound: float
    ideal_hours_lower_bound: float
    delta_vs_1450_sessions: int
    delta_calls_vs_1450: int
    has_1y_preheat_gap_warning: bool
    preheat_note: str


def estimate_full_init_capacity(
    *,
    symbol_count: int = 5500,
    estimated_sessions: int | None = None,
    rate_limit_rpm: int = 180,
    as_of_date: date | None = None,
) -> CapacityEstimate:
    """按 Stage 3 实际区间/分片架构精确估算 5 年全量请求下界（含维表与区间域开销，不再低估 41.7%）。"""
    cal = get_default_regime_calendar()
    mkt_start = cal.market_daily_start
    res_start = cal.formal_research_start
    end_d = as_of_date or date.today()

    if estimated_sessions is None:
        cal_days = max(1, (end_d - mkt_start).days + 1)
        estimated_sessions = int(round(cal_days * (243.0 / 365.25)))
    else:
        cal_days = max(1, int(round(estimated_sessions * (365.25 / 243.0))))

    years_span = max(1, math.ceil(cal_days / 365.25))
    months_span = max(1, math.ceil(cal_days / 31.0))
    biweeks_span = max(1, math.ceil(cal_days / 14.0))
    bimonths_span = max(1, math.ceil(cal_days / 60.0))

    # 区间域与维表真实请求下界：
    # - 静态维表 ~172 + 8 指数区间(8) + hsgt/margin 按年(2*years) + disclosure_date 按季(4*(years+1))
    # - suspend_d 按双月(bimonths) + block_trade 按双周(biweeks) + W4 5 公告域按月(5*months)
    range_and_dim_calls = (
        DIM_STATIC_CALLS_BASELINE
        + INDEX_RANGE_CALLS_BASELINE
        + 2 * years_span
        + 4 * (years_span + 1)
        + bimonths_span
        + biweeks_span
        + 5 * months_span
    )
    per_sym_calls = symbol_count * PER_SYMBOL_API_CALLS_BASELINE
    per_day_calls = estimated_sessions * PER_DAY_API_DOMAINS_BASELINE
    total_calls = per_sym_calls + per_day_calls + range_and_dim_calls
    ideal_min = total_calls / max(1, rate_limit_rpm)
    ideal_hr = ideal_min / 60.0

    delta_sess = estimated_sessions - BASELINE_1450_SESSIONS
    delta_calls = delta_sess * PER_DAY_API_DOMAINS_BASELINE
    has_gap = (res_start - mkt_start).days < 300
    preheat_note = (
        f"当前配置 market_daily_start={mkt_start.isoformat()} 与 formal_research_start={res_start.isoformat()} "
        + (
            "无 1 年前置行情预热窗，研究起点前 250/309 交易日滚动分位与 MA60+250 将自然处于预热期（NULL/诚实未满窗）"
            if has_gap
            else "具备前置行情预热窗"
        )
    )
    return CapacityEstimate(
        market_daily_start=mkt_start.isoformat(),
        formal_research_start=res_start.isoformat(),
        estimated_sessions=estimated_sessions,
        symbol_count=symbol_count,
        rate_limit_rpm=rate_limit_rpm,
        per_symbol_calls=per_sym_calls,
        per_day_calls=per_day_calls,
        range_and_dim_calls=range_and_dim_calls,
        total_calls_lower_bound=total_calls,
        ideal_minutes_lower_bound=round(ideal_min, 2),
        ideal_hours_lower_bound=round(ideal_hr, 2),
        delta_vs_1450_sessions=delta_sess,
        delta_calls_vs_1450=delta_calls,
        has_1y_preheat_gap_warning=has_gap,
        preheat_note=preheat_note,
    )


def has_verified_stage2_in_pg(conn: psycopg.Connection[Any]) -> bool:
    """服务端权威查库核验：stock.job_runs 中是否存在已通过质量门禁的 STAGE2_SHORT_WINDOW SUCCESS 记录。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM stock.job_runs
            WHERE job_kind = 'STAGE2_SHORT_WINDOW'
              AND status = 'SUCCESS'
            LIMIT 1
            """
        )
        return cur.fetchone() is not None


def verify_tushare_physical_consistency(
    daily_df: pl.DataFrame,
    *,
    vwap_rel_tol: float = 0.015,
    pct_abs_tol: float = 0.002,
    sample_limit: int = 10,
) -> dict[str, Any]:
    """Tushare Pro 单源物理自洽校验（验证单位换算与价格口径）：
    1) 均价自洽：low * (1 - tol) <= amount / vol <= high * (1 + tol)（校验 vol 股、amount 元单位零错位）；
    2) 涨跌幅自洽：|(close / pre_close - 1) - pct_chg| <= pct_abs_tol（校验 pct_chg 小数口径）；
    3) 价格顺序自洽：low <= open, close <= high 且全为有限正数。
    """
    if daily_df.is_empty():
        return {
            "ok": False,
            "checked_rows": 0,
            "vwap_violations": 0,
            "pct_chg_violations": 0,
            "ohlc_order_violations": 0,
            "samples": [],
        }

    open_c = "raw_open" if "raw_open" in daily_df.columns else "open"
    high_c = "raw_high" if "raw_high" in daily_df.columns else "high"
    low_c = "raw_low" if "raw_low" in daily_df.columns else "low"
    close_c = "raw_close" if "raw_close" in daily_df.columns else "close"
    pre_c = "raw_pre_close" if "raw_pre_close" in daily_df.columns else "pre_close"
    vol_c = "raw_vol" if "raw_vol" in daily_df.columns else "vol"
    amt_c = "raw_amount" if "raw_amount" in daily_df.columns else "amount"

    checked = 0
    vwap_bad = 0
    pct_bad = 0
    order_bad = 0
    samples: list[dict[str, Any]] = []

    cols = [
        c
        for c in (
            "ts_code",
            "trade_date",
            open_c,
            high_c,
            low_c,
            close_c,
            pre_c,
            vol_c,
            amt_c,
            "pct_chg",
        )
        if c in daily_df.columns
    ]
    for r in daily_df.select(cols).to_dicts():
        o = r.get(open_c)
        h = r.get(high_c)
        lo = r.get(low_c)
        cl = r.get(close_c)
        pc = r.get(pre_c)
        v = r.get(vol_c)
        a = r.get(amt_c)
        pchg = r.get("pct_chg")
        if cl is None or lo is None or h is None:
            continue
        of = float(o) if o is not None else float(cl)
        hf, lof, clf = float(h), float(lo), float(cl)
        checked += 1

        if not (
            all(math.isfinite(x) for x in (of, hf, lof, clf))
            and lof > 0
            and hf >= lof
            and lof <= clf <= hf
            and lof <= of <= hf
        ):
            order_bad += 1
            if len(samples) < sample_limit:
                samples.append(
                    {
                        "kind": "OHLC_ORDER",
                        "ts_code": r.get("ts_code"),
                        "trade_date": str(r.get("trade_date")),
                    }
                )

        if v is not None and a is not None:
            vf, af = float(v), float(a)
            if (
                not (math.isfinite(vf) and math.isfinite(af))
                or vf < 0
                or af < 0
                or (vf == 0 and af > 0)
            ):
                vwap_bad += 1
                if len(samples) < sample_limit:
                    samples.append(
                        {
                            "kind": "VWAP_UNIT",
                            "ts_code": r.get("ts_code"),
                            "trade_date": str(r.get("trade_date")),
                            "vol": vf,
                            "amount": af,
                        }
                    )
            elif vf > 0:
                vwap = af / vf
                if not (
                    math.isfinite(vwap)
                    and math.isfinite(lof)
                    and math.isfinite(hf)
                    and lof * (1.0 - vwap_rel_tol) <= vwap <= hf * (1.0 + vwap_rel_tol)
                ):
                    vwap_bad += 1
                    if len(samples) < sample_limit:
                        samples.append(
                            {
                                "kind": "VWAP_UNIT",
                                "ts_code": r.get("ts_code"),
                                "trade_date": str(r.get("trade_date")),
                                "vwap": round(vwap, 4) if math.isfinite(vwap) else None,
                                "low": lof if math.isfinite(lof) else None,
                                "high": hf if math.isfinite(hf) else None,
                            }
                        )

        if pc is not None and pchg is not None:
            pcf, pchgf = float(pc), float(pchg)
            if (
                not (math.isfinite(pcf) and math.isfinite(pchgf) and math.isfinite(clf))
                or pcf <= 0
            ):
                pct_bad += 1
                if len(samples) < sample_limit:
                    samples.append(
                        {
                            "kind": "PCT_CHG",
                            "ts_code": r.get("ts_code"),
                            "trade_date": str(r.get("trade_date")),
                            "pre_close": pcf if math.isfinite(pcf) else None,
                            "pct_chg": pchgf if math.isfinite(pchgf) else None,
                        }
                    )
            else:
                calc_pct = clf / pcf - 1.0
                if abs(calc_pct - pchgf) > pct_abs_tol:
                    pct_bad += 1
                    if len(samples) < sample_limit:
                        samples.append(
                            {
                                "kind": "PCT_CHG",
                                "ts_code": r.get("ts_code"),
                                "trade_date": str(r.get("trade_date")),
                                "calc": round(calc_pct, 6),
                                "reported": round(pchgf, 6),
                            }
                        )

    return {
        "ok": checked > 0 and vwap_bad == 0 and pct_bad == 0 and order_bad == 0,
        "checked_rows": checked,
        "vwap_violations": vwap_bad,
        "pct_chg_violations": pct_bad,
        "ohlc_order_violations": order_bad,
        "samples": samples,
    }


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for root, _dirs, files in os.walk(path):
        for fn in files:
            try:
                total += (Path(root) / fn).stat().st_size
            except OSError:
                pass
    return total


def _read_raw_daily_for_consistency(
    raw_root: Path, *, start_date: date | None = None, end_date: date | None = None
) -> pl.DataFrame:
    daily_dir = raw_root / "daily"
    if not daily_dir.is_dir():
        return pl.DataFrame()
    files = sorted(daily_dir.glob("year=*/part.parquet"))
    if not files:
        return pl.DataFrame()
    frames = [pl.read_parquet(f) for f in files]
    non_empty = [f for f in frames if not f.is_empty()]
    if not non_empty:
        return pl.DataFrame()
    df = pl.concat(non_empty, how="diagonal_relaxed")
    if "trade_date" in df.columns:
        if start_date is not None:
            df = df.filter(pl.col("trade_date") >= start_date)
        if end_date is not None:
            df = df.filter(pl.col("trade_date") <= end_date)
    return df


def _run_post_init_quality_gate(
    *,
    config: ProV2Config,
    dsn: str | None,
    start_date: date,
    end_date: date,
    include_extended_waves: bool,
    require_downstream_nonempty: bool,
) -> dict[str, Any]:
    """自动执行物理自洽校验 + 独立读回下游核心非空门禁（闭合 P1-39）。"""
    daily_df = _read_raw_daily_for_consistency(
        config.raw_root, start_date=start_date, end_date=end_date
    )
    phys = verify_tushare_physical_consistency(daily_df)

    cs_rows = 0
    sym_cnt = 0
    snap_seq = 0
    risk_evaluated_rows = 0
    risk_exact_rows = 0
    rankable_rows = 0
    d2_non_null_rows = 0
    sector_mf_non_null_rows = 0
    sector_rows = 0
    raw_moneyflow_non_empty = (config.raw_root / "moneyflow").is_dir() and any(
        (config.raw_root / "moneyflow").glob("year=*/part.parquet")
    )

    reader = DuckDBReader(config=config, dsn=dsn)
    try:
        with reader.leased_cursor() as leased:
            snap_seq = leased.snapshot_seq
            if leased.has_table("daily_cross_section"):
                cs_src = leased.read_parquet_sql("daily_cross_section")
                cs_cols = {
                    str(r[0])
                    for r in leased.cursor.execute(
                        f"DESCRIBE SELECT * FROM {cs_src} LIMIT 0"
                    ).fetchall()
                }
                has_cs_td = "trade_date" in cs_cols
                cs_where_sql = (
                    "WHERE trade_date BETWEEN ? AND ?" if has_cs_td else "WHERE 1=1"
                )
                cs_params: list[Any] = [start_date, end_date] if has_cs_td else []
                row = leased.cursor.execute(
                    f"SELECT COUNT(*), COUNT(DISTINCT ts_code) FROM {cs_src} {cs_where_sql}",
                    cs_params,
                ).fetchone()
                cs_rows = int(row[0] or 0)
                sym_cnt = int(row[1] or 0)
                if "risk_level" in cs_cols:
                    risk_exact_rows = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM {cs_src} {cs_where_sql} "
                            "AND risk_level IS NOT NULL "
                            "AND UPPER(CAST(risk_level AS VARCHAR)) NOT IN ('', 'UNKNOWN')",
                            cs_params,
                        ).fetchone()[0]
                        or 0
                    )
                    if "risk_lower_bound" in cs_cols:
                        risk_evaluated_rows = int(
                            leased.cursor.execute(
                                f"SELECT COUNT(*) FROM {cs_src} {cs_where_sql} "
                                "AND ((risk_level IS NOT NULL AND UPPER(CAST(risk_level AS VARCHAR)) <> '') "
                                "OR (risk_lower_bound IS NOT NULL AND UPPER(CAST(risk_lower_bound AS VARCHAR)) <> ''))",
                                cs_params,
                            ).fetchone()[0]
                            or 0
                        )
                    else:
                        risk_evaluated_rows = risk_exact_rows
                if "priority_rank" in cs_cols:
                    rankable_rows = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM {cs_src} {cs_where_sql} "
                            "AND priority_rank IS NOT NULL",
                            cs_params,
                        ).fetchone()[0]
                        or 0
                    )
                if "d2_state" in cs_cols:
                    d2_non_null_rows = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM {cs_src} {cs_where_sql} "
                            "AND d2_state IS NOT NULL AND UPPER(CAST(d2_state AS VARCHAR)) <> ''",
                            cs_params,
                        ).fetchone()[0]
                        or 0
                    )
            if leased.has_table("sector_daily_metrics"):
                sm_src = leased.read_parquet_sql("sector_daily_metrics")
                sm_cols = {
                    str(r[0])
                    for r in leased.cursor.execute(
                        f"DESCRIBE SELECT * FROM {sm_src} LIMIT 0"
                    ).fetchall()
                }
                has_sm_td = "trade_date" in sm_cols
                sm_where_sql = (
                    "WHERE trade_date BETWEEN ? AND ?" if has_sm_td else "WHERE 1=1"
                )
                sm_params: list[Any] = [start_date, end_date] if has_sm_td else []
                sector_rows = int(
                    leased.cursor.execute(
                        f"SELECT COUNT(*) FROM {sm_src} {sm_where_sql}",
                        sm_params,
                    ).fetchone()[0]
                    or 0
                )
                if "moneyflow_net_yuan" in sm_cols:
                    sector_mf_non_null_rows = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM {sm_src} {sm_where_sql} "
                            "AND moneyflow_net_yuan IS NOT NULL",
                            sm_params,
                        ).fetchone()[0]
                        or 0
                    )
    finally:
        reader.close_all()

    gate_failures: list[str] = []
    if not phys["ok"]:
        gate_failures.append(
            f"物理自洽校验未通过（checked={phys['checked_rows']}, vwap={phys['vwap_violations']}, "
            f"pct={phys['pct_chg_violations']}, ohlc={phys['ohlc_order_violations']}）"
        )
    if cs_rows <= 0:
        gate_failures.append("daily_cross_section 读回行数为 0")
    if require_downstream_nonempty:
        if risk_evaluated_rows <= 0:
            gate_failures.append(
                "daily_cross_section 风控评估全空（risk_level 与 risk_lower_bound 均 0 行）"
            )
        if sym_cnt >= 500:
            if risk_exact_rows <= 0:
                gate_failures.append(
                    "全市场 Stage 2 risk_exact_rows == 0（精确风控链路瘫痪）"
                )
            if rankable_rows <= 0:
                gate_failures.append(
                    "全市场 Stage 2 rankable_rows == 0（Priority V1 排序链路瘫痪）"
                )
        if d2_non_null_rows <= 0:
            gate_failures.append("daily_cross_section.d2_state 全空")
        if (
            include_extended_waves
            and raw_moneyflow_non_empty
            and sector_rows > 0
            and sector_mf_non_null_rows <= 0
        ):
            gate_failures.append(
                "sector_daily_metrics.moneyflow_net_yuan 全空（资金流回填失效）"
            )

    return {
        "ok": len(gate_failures) == 0,
        "gate_failures": gate_failures,
        "physical_consistency": phys,
        "snapshot_seq": snap_seq,
        "symbol_count_readback": sym_cnt,
        "cross_section_rows_readback": cs_rows,
        "risk_evaluated_rows": risk_evaluated_rows,
        "risk_exact_rows": risk_exact_rows,
        "rankable_rows": rankable_rows,
        "d2_non_null_rows": d2_non_null_rows,
        "sector_rows": sector_rows,
        "sector_mf_non_null_rows": sector_mf_non_null_rows,
    }


def run_pilot_50_drill(
    *,
    config: ProV2Config | None = None,
    dsn: str | None = None,
    fetcher: Any,
    fin_fetcher: Any | None = None,
    ts_codes: list[str],
    init_start: date,
    init_end: date,
    catchup_end: date | None = None,
    include_extended_waves: bool = True,
    include_stock_domains: bool = True,
) -> dict[str, Any]:
    """工作项 28：50 股全波段小试演练（全 5 波段+按股财报初始化 → 补日 → 自动物理自洽与读回校验）。"""
    cfg = config or load_pro_v2_config(ensure_lake_dirs=True, validate_volume=True)
    orch = WaveOrchestrator(
        config=cfg, dsn=dsn, fetcher=fetcher, fin_fetcher=fin_fetcher
    )

    t_init0 = time.perf_counter()
    init_res = orch.run_minimal_init(
        start_date=init_start,
        end_date=init_end,
        ts_codes=ts_codes,
        fetch_sw_industry=True,
        include_extended_waves=include_extended_waves,
        include_stock_domains=include_stock_domains,
        job_kind_override="PILOT_50_DRILL",
    )
    init_ms = int((time.perf_counter() - t_init0) * 1000)

    catchup_ms = 0
    catchup_status = "SKIPPED"
    catchup_dates: list[str] = []
    if catchup_end is not None and catchup_end > init_end:
        t_c0 = time.perf_counter()
        c_res = orch.run_daily_catchup(
            target_end_date=catchup_end,
            ts_codes=ts_codes,
            include_extended_waves=include_extended_waves,
            include_stock_domains=include_stock_domains,
        )
        catchup_ms = int((time.perf_counter() - t_c0) * 1000)
        catchup_status = c_res.status
        catchup_dates = [d.isoformat() for d in c_res.processed_dates]

    t_r0 = time.perf_counter()
    gate = _run_post_init_quality_gate(
        config=cfg,
        dsn=dsn,
        start_date=init_start,
        end_date=catchup_end or init_end,
        include_extended_waves=include_extended_waves,
        require_downstream_nonempty=False,
    )
    readback_ms = int((time.perf_counter() - t_r0) * 1000)

    raw_bytes = _dir_size_bytes(cfg.raw_root)
    snap_bytes = _dir_size_bytes(cfg.snapshots_root)

    drill_ok = (
        init_res.status == "SUCCESS"
        and (catchup_status in {"SKIPPED", "SUCCESS"})
        and gate["ok"]
    )

    return {
        "ok": drill_ok,
        "symbol_count_requested": len(ts_codes),
        "symbol_count_readback": gate["symbol_count_readback"],
        "cross_section_rows_readback": gate["cross_section_rows_readback"],
        "snapshot_seq": gate["snapshot_seq"],
        "init_status": init_res.status,
        "init_elapsed_ms": init_ms,
        "catchup_status": catchup_status,
        "catchup_dates": catchup_dates,
        "catchup_elapsed_ms": catchup_ms,
        "readback_elapsed_ms": readback_ms,
        "physical_consistency": gate["physical_consistency"],
        "quality_gate": gate,
        "disk_bytes": {
            "raw_bytes": raw_bytes,
            "snapshots_bytes": snap_bytes,
            "total_lake_bytes": raw_bytes + snap_bytes,
        },
        "capacity_estimate": asdict(estimate_full_init_capacity()),
        "sampling_caveat": "小样本 50 股全波段演练仅用于验证流程、单源物理自洽与容量缩放依据，不替代全市场 RPS 横截面排名对账",
    }


class FullInitG3Controller:
    """硬门禁 G3 分段全量初始化控制器（工作项 29 + P0-26/P1-39/P2-18 根因硬化）。

    强制三段推进：
    1) pilot_50（50 股全波段小试 + 单源物理自洽校验）；
    2) short_window_full_pool（全池短窗实测，PG 写入 job_kind='STAGE2_SHORT_WINDOW' 并过物理与下游门禁）；
    3) full_5y_history（服务端强查 PG STAGE2_SHORT_WINDOW SUCCESS + user_confirmed_g3=True，无长锁断点执行）。
    """

    def __init__(
        self, *, config: ProV2Config | None = None, dsn: str | None = None
    ) -> None:
        self.config = config or load_pro_v2_config(
            ensure_lake_dirs=True, validate_volume=True
        )
        self.dsn = dsn

    def plan_g3_stages(self, *, as_of_date: date | None = None) -> dict[str, Any]:
        cap = estimate_full_init_capacity(as_of_date=as_of_date)
        return {
            "gate": "G3",
            "requires_user_confirmation_for_stage3": True,
            "capacity_estimate": asdict(cap),
            "stages": [
                {
                    "stage": 1,
                    "name": "pilot_50",
                    "description": "50 股全波段小试 + Tushare 单源物理自洽与读回校验（工作项 28）",
                    "requires_explicit_g3_auth": False,
                },
                {
                    "stage": 2,
                    "name": "short_window_full_pool",
                    "description": "全池短窗（10–20 交易日）实测真实速率、磁盘块、物理自洽与下游非空门禁（落库 STAGE2_SHORT_WINDOW）",
                    "requires_explicit_g3_auth": False,
                },
                {
                    "stage": 3,
                    "name": "full_5y_history",
                    "description": f"扩展至 {cap.market_daily_start} 起全量历史（预估下界 {cap.total_calls_lower_bound} 次 / {cap.ideal_hours_lower_bound} 小时，无长锁分片断点续传）",
                    "requires_explicit_g3_auth": True,
                },
            ],
        }

    def run_stage2_short_window(
        self,
        *,
        start_date: date,
        end_date: date,
        fetcher: Any | None = None,
        fin_fetcher: Any | None = None,
        include_extended_waves: bool = True,
        include_stock_domains: bool = False,
        allow_overwrite_active: bool = False,
    ) -> dict[str, Any]:
        """执行 Stage 2 全池短窗实测：统一写入 job_kind='STAGE2_SHORT_WINDOW' 并强制通过物理+下游门禁。"""
        if (end_date - start_date).days > 45:
            raise ValueError(
                f"Stage 2 短窗实测区间不得超过 45 自然日（当前 {start_date}..{end_date}）"
            )
        orch = WaveOrchestrator(
            config=self.config, dsn=self.dsn, fetcher=fetcher, fin_fetcher=fin_fetcher
        )
        res = orch.run_minimal_init(
            start_date=start_date,
            end_date=end_date,
            ts_codes=None,
            fetch_sw_industry=True,
            include_extended_waves=include_extended_waves,
            include_stock_domains=include_stock_domains,
            allow_overwrite_active=allow_overwrite_active,
            job_kind_override="STAGE2_SHORT_WINDOW",
        )
        raw_bytes = _dir_size_bytes(self.config.raw_root)
        snap_bytes = _dir_size_bytes(self.config.snapshots_root)

        init_ok = res.status == "SUCCESS" and len(res.missing_sources) == 0
        if init_ok and res.snapshot_seq is not None:
            gate = _run_post_init_quality_gate(
                config=self.config,
                dsn=self.dsn,
                start_date=start_date,
                end_date=end_date,
                include_extended_waves=include_extended_waves,
                require_downstream_nonempty=True,
            )
        else:
            gate = {
                "ok": False,
                "gate_failures": [
                    f"初始化未全部就绪：status={res.status}, missing={len(res.missing_sources)}"
                ],
                "physical_consistency": {"ok": False, "checked_rows": 0},
            }

        stage2_ok = init_ok and gate["ok"]
        final_status = res.status
        # P1-39：若初始化成功但物理自洽或下游核心非空门禁未过，必须将 job_runs 改标 FAILED，杜绝假绿放行 Stage 3！
        if init_ok and not gate["ok"]:
            final_status = "FAILED"
            fail_msg = "; ".join(gate["gate_failures"])[:450]
            with connect_v2(config=self.config, dsn=self.dsn, read_only=False) as conn:
                finish_job_run(
                    conn,
                    job_run_id=res.job_run_id,
                    status="FAILED",
                    elapsed_ms=res.elapsed_ms,
                    snapshot_seq_after=res.snapshot_seq,
                    summary_text=f"Stage 2 质量门禁未通过：{fail_msg}",
                    error_code="STAGE2_QUALITY_GATE_FAILED",
                    error_message=fail_msg,
                )
                conn.commit()

        return {
            "ok": stage2_ok,
            "stage": "short_window_full_pool",
            "stage2_verified": stage2_ok,
            "job_run_id": res.job_run_id,
            "job_kind": res.job_kind,
            "status": final_status,
            "processed_dates_count": len(res.processed_dates),
            "missing_sources_count": len(res.missing_sources),
            "snapshot_seq": res.snapshot_seq,
            "elapsed_ms": res.elapsed_ms,
            "raw_bytes": raw_bytes,
            "snapshots_bytes": snap_bytes,
            "physical_consistency": gate.get("physical_consistency"),
            "quality_gate": gate,
            "summary": res.summary,
        }

    def run_stage3_full_history(
        self,
        *,
        user_confirmed_g3: bool = False,
        stage2_verified: bool = False,
        fetcher: Any | None = None,
        fin_fetcher: Any | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        include_extended_waves: bool = True,
        include_stock_domains: bool = True,
        allow_overwrite_active: bool = True,
        batch_window_id: str | None = None,
    ) -> dict[str, Any]:
        """执行 Stage 3 全量历史初始化（服务端强查 PG STAGE2_SHORT_WINDOW SUCCESS + 用户授权，无长锁断点执行）。"""
        if user_confirmed_g3 is not True:
            raise PermissionError(
                "G3_USER_CONFIRMATION_REQUIRED: 工作项 29 全量 5 年真实历史初始化需耗时 5–6+ 小时并消耗大量 Tushare 配额，"
                "必须先完成 50 股小试与短窗容量测算并经用户明确确认（user_confirmed_g3=True）方可放行。"
            )
        if stage2_verified is not True:
            raise PermissionError(
                "G3_STAGE2_REQUIRED: 必须先通过 Stage 2 全池短窗实测（stage2_verified=True）方可放行 Stage 3 全量历史初始化。"
            )
        # P0-26 根因修复：绝不轻信调用方布尔入参，服务端强制查 PG 核验真实的 STAGE2_SHORT_WINDOW SUCCESS 记录！
        with connect_v2(config=self.config, dsn=self.dsn, read_only=True) as conn:
            pg_stage2_ok = has_verified_stage2_in_pg(conn)
        if not pg_stage2_ok:
            raise PermissionError(
                "G3_STAGE2_REQUIRED: PG stock.job_runs 中未查到状态为 SUCCESS 的 STAGE2_SHORT_WINDOW 记录，"
                "禁止绕过 Stage 2 实测门禁直接启动 Stage 3 全量初始化。"
            )

        cal = get_default_regime_calendar()
        s_d = start_date or cal.market_daily_start
        e_d = end_date or date.today()
        orch = WaveOrchestrator(
            config=self.config, dsn=self.dsn, fetcher=fetcher, fin_fetcher=fin_fetcher
        )
        res = orch.run_minimal_init(
            start_date=s_d,
            end_date=e_d,
            ts_codes=None,
            fetch_sw_industry=True,
            include_extended_waves=include_extended_waves,
            include_stock_domains=include_stock_domains,
            allow_overwrite_active=allow_overwrite_active,
            user_confirmed_g3=True,
            stage2_verified=True,
            job_kind_override="STAGE3_FULL_HISTORY",
            batch_window_id=batch_window_id,
        )
        ok_flag = res.status == "SUCCESS" and len(res.missing_sources) == 0
        return {
            "ok": ok_flag,
            "stage": "full_5y_history",
            "job_run_id": res.job_run_id,
            "job_kind": res.job_kind,
            "status": res.status,
            "processed_dates_count": len(res.processed_dates),
            "missing_sources_count": len(res.missing_sources),
            "snapshot_seq": res.snapshot_seq,
            "elapsed_ms": res.elapsed_ms,
            "summary": res.summary,
        }


__all__ = [
    "CapacityEstimate",
    "FullInitG3Controller",
    "estimate_full_init_capacity",
    "has_verified_stage2_in_pg",
    "run_pilot_50_drill",
    "verify_tushare_physical_consistency",
]
