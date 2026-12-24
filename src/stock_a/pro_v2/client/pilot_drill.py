"""Pro V2 工作项 28/29：50 股全波段演练、同窗跨源对照、容量模型校核与 G3 硬门禁分段控制器。

安全边界（AGENTS.md A07 & G3 硬门禁）：
- 未经用户显式授权（user_confirmed_g3=True），Stage 3（全量 5 年真实历史初始化）一律硬拒绝执行；
- 支持传入合成/Mock fetcher 进行离线全链演练，亦支持获批后无缝切换真实 TushareProClient 执行。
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

from stock_a.pro_v2.config import (
    ProV2Config,
    get_default_regime_calendar,
    load_pro_v2_config,
)
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader
from stock_a.pro_v2.scheduler.wave_orchestrator import WaveOrchestrator

# 31 接口全量初始化请求模型常量（与实施计划 §3.2 对齐）
PER_SYMBOL_API_CALLS_BASELINE: int = (
    8  # 三表×1 + fina_indicator×2 + 分红 + 十大流通 + 质押
)
PER_DAY_API_DOMAINS_BASELINE: int = (
    8  # daily/adj/basic/stk_limit/suspend/moneyflow/top/block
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
    """校核 pro-v2-regime-calendar.json 实际起点与 §3.2 全量请求下界模型（闭合 G-04 校核项）。"""
    cal = get_default_regime_calendar()
    mkt_start = cal.market_daily_start
    res_start = cal.formal_research_start
    end_d = as_of_date or date.today()

    if estimated_sessions is None:
        cal_days = max(1, (end_d - mkt_start).days + 1)
        # 约 243 交易日/自然年
        estimated_sessions = int(round(cal_days * (243.0 / 365.25)))

    per_sym_calls = symbol_count * PER_SYMBOL_API_CALLS_BASELINE
    per_day_calls = estimated_sessions * PER_DAY_API_DOMAINS_BASELINE
    total_calls = per_sym_calls + per_day_calls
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
        total_calls_lower_bound=total_calls,
        ideal_minutes_lower_bound=round(ideal_min, 2),
        ideal_hours_lower_bound=round(ideal_hr, 2),
        delta_vs_1450_sessions=delta_sess,
        delta_calls_vs_1450=delta_calls,
        has_1y_preheat_gap_warning=has_gap,
        preheat_note=preheat_note,
    )


def compare_cross_source_ohlc(
    *,
    bs_df: pl.DataFrame,
    ts_df: pl.DataFrame,
    fields: tuple[str, ...] = ("open", "high", "low", "close", "vol", "amount"),
    abs_tol: float = 1e-4,
    rel_tol: float = 1e-4,
    sample_limit: int = 10,
) -> dict[str, Any]:
    """同窗跨源对照（BaoStock vs Tushare Pro）：逐字段列出原始差与系统偏差摘要。"""
    key_cols = ["ts_code", "trade_date"]
    if bs_df.is_empty() or ts_df.is_empty():
        return {
            "matched_rows": 0,
            "bs_only_rows": bs_df.height,
            "ts_only_rows": ts_df.height,
            "fields": {},
            "has_unexplained_systematic_bias": False,
            "sampling_caveat": "抽样跨源对照仅核验原始行情与复权字段，严禁替代全市场 RPS 横截面排名对账",
        }

    b = bs_df.with_columns(pl.col("ts_code").cast(pl.String))
    t = ts_df.with_columns(pl.col("ts_code").cast(pl.String))

    joined = b.join(t, on=key_cols, how="inner", suffix="_ts")
    bs_only = b.join(t.select(key_cols), on=key_cols, how="anti").height
    ts_only = t.join(b.select(key_cols), on=key_cols, how="anti").height

    field_reports: dict[str, Any] = {}
    systematic_bias = False

    for f in fields:
        if f not in b.columns or f not in t.columns:
            field_reports[f] = {"status": "COLUMN_MISSING"}
            continue
        ts_col = f"{f}_ts"
        diffs: list[float] = []
        mismatches: list[dict[str, Any]] = []
        valid_pairs = 0
        total_mismatch_count = 0
        for row in joined.select([*key_cols, f, ts_col]).to_dicts():
            bv = row.get(f)
            tv = row.get(ts_col)
            if bv is None or tv is None:
                continue
            bf, tf = float(bv), float(tv)
            if not (math.isfinite(bf) and math.isfinite(tf)):
                continue
            valid_pairs += 1
            ad = abs(bf - tf)
            rd = ad / max(abs(bf), abs(tf), 1e-12)
            diffs.append(ad)
            if ad > abs_tol and rd > rel_tol:
                total_mismatch_count += 1
                if len(mismatches) < sample_limit:
                    mismatches.append(
                        {
                            "ts_code": row["ts_code"],
                            "trade_date": (
                                row["trade_date"].isoformat()
                                if isinstance(row["trade_date"], date)
                                else str(row["trade_date"])
                            ),
                            "bs_value": bf,
                            "ts_value": tf,
                            "abs_diff": round(ad, 6),
                            "rel_diff": round(rd, 6),
                        }
                    )
        mismatch_rate = (total_mismatch_count / valid_pairs) if valid_pairs > 0 else 0.0
        if valid_pairs > 0 and mismatch_rate > 0.05:
            systematic_bias = True
        field_reports[f] = {
            "status": "COMPARED",
            "valid_pairs": valid_pairs,
            "mismatch_count": total_mismatch_count,
            "mismatch_rate": round(mismatch_rate, 6),
            "max_abs_diff": round(max(diffs), 6) if diffs else 0.0,
            "mean_abs_diff": round(sum(diffs) / len(diffs), 6) if diffs else 0.0,
            "mismatch_sample_count": len(mismatches),
            "sample_diffs": mismatches,
        }

    return {
        "matched_rows": joined.height,
        "bs_only_rows": bs_only,
        "ts_only_rows": ts_only,
        "fields": field_reports,
        "has_unexplained_systematic_bias": systematic_bias,
        "sampling_caveat": "抽样跨源对照仅核验原始行情与复权字段，严禁替代全市场 RPS 横截面排名对账",
    }


def verify_tushare_physical_consistency(
    daily_df: pl.DataFrame,
    *,
    vwap_rel_tol: float = 0.015,
    pct_abs_tol: float = 0.002,
    sample_limit: int = 10,
) -> dict[str, Any]:
    """Tushare Pro 单源物理自洽校验（替代 BaoStock 跨源对照，验证单位换算与价格口径）：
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
    """工作项 28：50 股全波段小试演练（全 5 波段+按股财报初始化 → 补日 → 读回校验 → 磁盘与耗时统计）。"""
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
            include_extended_waves=True,
        )
        catchup_ms = int((time.perf_counter() - t_c0) * 1000)
        catchup_status = c_res.status
        catchup_dates = [d.isoformat() for d in c_res.processed_dates]

    t_r0 = time.perf_counter()
    reader = DuckDBReader(config=cfg, dsn=dsn)
    try:
        with reader.leased_cursor() as leased:
            cs_src = leased.read_parquet_sql("daily_cross_section")
            row_cnt = int(
                leased.cursor.execute(f"SELECT COUNT(*) FROM {cs_src}").fetchone()[0]
            )
            sym_cnt = int(
                leased.cursor.execute(
                    f"SELECT COUNT(DISTINCT ts_code) FROM {cs_src}"
                ).fetchone()[0]
            )
            snap_seq = leased.snapshot_seq
    finally:
        reader.close_all()
    readback_ms = int((time.perf_counter() - t_r0) * 1000)

    raw_bytes = _dir_size_bytes(cfg.raw_root)
    snap_bytes = _dir_size_bytes(cfg.snapshots_root)

    return {
        "ok": True,
        "symbol_count_requested": len(ts_codes),
        "symbol_count_readback": sym_cnt,
        "cross_section_rows_readback": row_cnt,
        "snapshot_seq": snap_seq,
        "init_status": init_res.status,
        "init_elapsed_ms": init_ms,
        "catchup_status": catchup_status,
        "catchup_dates": catchup_dates,
        "catchup_elapsed_ms": catchup_ms,
        "readback_elapsed_ms": readback_ms,
        "disk_bytes": {
            "raw_bytes": raw_bytes,
            "snapshots_bytes": snap_bytes,
            "total_lake_bytes": raw_bytes + snap_bytes,
        },
        "capacity_estimate": asdict(estimate_full_init_capacity()),
        "sampling_caveat": "小样本 50 股全波段演练仅用于验证流程、字段与容量缩放依据，不替代全市场 RPS 横截面排名对账",
    }


class FullInitG3Controller:
    """硬门禁 G3 分段全量初始化控制器（工作项 29）。

    强制三段推进：
    1) pilot_50（50 股小试）；
    2) short_window_full_pool（全池短窗测速率/磁盘/内存）；
    3) full_5y_history（必须显式传入 user_confirmed_g3=True，否则硬拒绝执行）。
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
                    "description": "50 股全波段小试 + 同窗跨源对照（工作项 28）",
                    "requires_explicit_g3_auth": False,
                },
                {
                    "stage": 2,
                    "name": "short_window_full_pool",
                    "description": "全池短窗（10–20 交易日）实测真实速率、磁盘块与内存峰值",
                    "requires_explicit_g3_auth": False,
                },
                {
                    "stage": 3,
                    "name": "full_5y_history",
                    "description": f"扩展至 {cap.market_daily_start} 起全量历史（预估下界 {cap.ideal_hours_lower_bound} 小时）",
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
    ) -> dict[str, Any]:
        """执行 Stage 2 全池短窗（10–20 交易日）实测，真实记录覆盖、耗时与磁盘体积作为 Stage 3 前置证据。"""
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
        )
        raw_bytes = _dir_size_bytes(self.config.raw_root)
        snap_bytes = _dir_size_bytes(self.config.snapshots_root)
        stage2_ok = res.status == "SUCCESS" and len(res.missing_sources) == 0
        return {
            "ok": stage2_ok,
            "stage": "short_window_full_pool",
            "stage2_verified": stage2_ok,
            "job_run_id": res.job_run_id,
            "status": res.status,
            "processed_dates_count": len(res.processed_dates),
            "missing_sources_count": len(res.missing_sources),
            "snapshot_seq": res.snapshot_seq,
            "elapsed_ms": res.elapsed_ms,
            "raw_bytes": raw_bytes,
            "snapshots_bytes": snap_bytes,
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
        allow_overwrite_active: bool = False,
    ) -> dict[str, Any]:
        """执行 Stage 3 全量历史初始化（未完成 Stage 2 或未显式确认 user_confirmed_g3=True 一律硬拒绝）。"""
        if user_confirmed_g3 is not True:
            raise PermissionError(
                "G3_USER_CONFIRMATION_REQUIRED: 工作项 29 全量 5 年真实历史初始化需耗时 5–6+ 小时并消耗大量 Tushare 配额，"
                "必须先完成 50 股小试与短窗容量测算并经用户明确确认（user_confirmed_g3=True）方可放行。"
            )
        if stage2_verified is not True:
            raise PermissionError(
                "G3_STAGE2_REQUIRED: 必须先通过 Stage 2 全池短窗实测（stage2_verified=True）方可放行 Stage 3 全量历史初始化。"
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
        )
        ok_flag = res.status == "SUCCESS" and len(res.missing_sources) == 0
        return {
            "ok": ok_flag,
            "stage": "full_5y_history",
            "job_run_id": res.job_run_id,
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
    "compare_cross_source_ohlc",
    "estimate_full_init_capacity",
    "run_pilot_50_drill",
    "verify_tushare_physical_consistency",
]
