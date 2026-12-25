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
from stock_a.pro_v2.lake.schemas import (
    CURRENT_SCHEMA_CONTRACT_VERSION,
    LAKE_TABLE_SCHEMAS,
)
from stock_a.pro_v2.lake.snapshot_manager import read_snapshot_manifest
from stock_a.pro_v2.lake.table_registry import V3_RETIRED_BASELINE_TABLES
from stock_a.pro_v2.scheduler.pg_state import (
    connect_v2,
    finish_job_run,
    get_active_snapshot,
)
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


def has_verified_stage2_in_pg(
    conn: psycopg.Connection[Any],
    *,
    required_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION,
) -> bool:
    """服务端权威查库核验：必须存在已过 6 项原子门禁且契约版本匹配的 STAGE2_SHORT_WINDOW SUCCESS 记录。

    严格拒绝：
    - 旧基线 `'v2.7'` 的 `SUCCESS` 记录；
    - 未通过门禁（`gate_verified = FALSE`）或未绑定有效 `snapshot_seq_after` 的记录；
    - 中间态 `'VERIFYING_GATE'` 或 `'RUNNING'` 记录。
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM stock.job_runs
            WHERE job_kind = 'STAGE2_SHORT_WINDOW'
              AND status = 'SUCCESS'
              AND gate_verified = TRUE
              AND schema_contract_version = %s
              AND snapshot_seq_after IS NOT NULL
            LIMIT 1
            """,
            (str(required_contract_version),),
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
    """执行 V3.2 全部 6 项后置质量门禁（TDD §5.3，缺一即 FAILED）：
    1) 原层物理自洽与 adj_factor 正有限 + 在市覆盖差集；
    2) 契约版本 'v3.0'、manifest.json 完备性、26 张正式表哈希齐全与 5 张退役旧表物理不存在；
    3) 应成熟核心域精确双向键集差集（expected - actual == ∅ 且 actual - expected == ∅）；
    4) 未成熟指标诚实态（短窗严禁伪造 RRG 第 74 日前 / MA250 / 5 年估值分位）；
    5) 双榜与位图数学不变量（FULL_4D <-> mask==0xF、ALL_UNKNOWN 不入主榜、零 NaN/Inf、PG 观察池子集）；
    6) 行业五分母守恒（member == active+suspended+missing+conflict）且 L3 全部 11 列恒为 NULL。
    """
    gate_failures: list[str] = []
    gate_details: dict[str, Any] = {}

    # -------------------------------------------------------------------------
    # 门禁 1：原层物理自洽与复权因子正有限
    # -------------------------------------------------------------------------
    daily_df = _read_raw_daily_for_consistency(
        config.raw_root, start_date=start_date, end_date=end_date
    )
    phys = verify_tushare_physical_consistency(daily_df)
    if not phys["ok"]:
        gate_failures.append(
            f"[G1] 原层 daily 物理自洽未通过（checked={phys['checked_rows']}, vwap={phys['vwap_violations']}, "
            f"pct={phys['pct_chg_violations']}, ohlc={phys['ohlc_order_violations']}）"
        )
    adj_dir = config.raw_root / "adj_factor"
    adj_invalid_cnt = 0
    if adj_dir.is_dir():
        adj_files = sorted(adj_dir.glob("year=*/part.parquet"))
        if adj_files:
            adj_df = pl.concat(
                [pl.read_parquet(p) for p in adj_files], how="diagonal_relaxed"
            )
            if "trade_date" in adj_df.columns:
                adj_df = adj_df.filter(
                    (pl.col("trade_date") >= start_date)
                    & (pl.col("trade_date") <= end_date)
                )
            if "adj_factor" in adj_df.columns and not adj_df.is_empty():
                adj_invalid_cnt = int(
                    adj_df.filter(
                        pl.col("adj_factor").is_null()
                        | ~pl.col("adj_factor").cast(pl.Float64).is_finite()
                        | (pl.col("adj_factor").cast(pl.Float64) <= 0.0)
                    ).height
                )
    if adj_invalid_cnt > 0:
        gate_failures.append(
            f"[G1] 原层 adj_factor 存在 {adj_invalid_cnt} 条非正或非有限记录"
        )
    gate_details["gate1_physical"] = {
        "ok": phys["ok"] and adj_invalid_cnt == 0,
        "adj_invalid": adj_invalid_cnt,
    }

    # -------------------------------------------------------------------------
    # 门禁 2：契约版本 'v3.0'、manifest.json、26 张正式表哈希齐全与 5 张退役旧表物理不存在
    # -------------------------------------------------------------------------
    snap_seq = 0
    snap_dir_name = ""
    pg_contract_ver = ""
    manifest_ok = False
    retired_present: list[str] = []
    missing_hashes: list[str] = []
    watch_pool_dirty_bits = 0

    with connect_v2(config=config, dsn=dsn, read_only=True) as conn:
        active = get_active_snapshot(conn)
        if active is None:
            gate_failures.append("[G2] PG stock.active_snapshot 为空")
        else:
            snap_seq = active.snapshot_seq
            snap_dir_name = active.active_snapshot_dir
            pg_contract_ver = active.schema_contract_version
            if pg_contract_ver != CURRENT_SCHEMA_CONTRACT_VERSION:
                gate_failures.append(
                    f"[G2] PG active_snapshot 契约版本为 {pg_contract_ver!r}，要求 {CURRENT_SCHEMA_CONTRACT_VERSION!r}"
                )
            snap_path = config.snapshots_root / snap_dir_name
            manifest = read_snapshot_manifest(snap_path)
            if manifest is None:
                gate_failures.append(f"[G2] 活动快照缺失 manifest.json：{snap_path}")
            else:
                m_ver = str(manifest.get("schema_contract_version") or "")
                hashes = manifest.get("table_schema_hashes") or {}
                if m_ver != CURRENT_SCHEMA_CONTRACT_VERSION:
                    gate_failures.append(
                        f"[G2] manifest.json 契约版本为 {m_ver!r}，要求 {CURRENT_SCHEMA_CONTRACT_VERSION!r}"
                    )
                missing_hashes = sorted(
                    t for t in LAKE_TABLE_SCHEMAS if t not in hashes
                )
                if missing_hashes:
                    gate_failures.append(
                        f"[G2] manifest.json 缺少 {len(missing_hashes)} 张正式表哈希：{missing_hashes[:5]}"
                    )
                for ret_t in V3_RETIRED_BASELINE_TABLES:
                    if (snap_path / ret_t).exists():
                        retired_present.append(ret_t)
                if retired_present:
                    gate_failures.append(
                        f"[G2] 活动快照残留已退役旧表目录：{retired_present}"
                    )
                manifest_ok = (
                    m_ver == CURRENT_SCHEMA_CONTRACT_VERSION
                    and not missing_hashes
                    and not retired_present
                )

        # 门禁 5（PG 观察池侧）：核验 watch_pool 与 watch_daily_track 位图子集不变量
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM stock.watch_pool WHERE (alert_flags & ~alert_valid_mask) <> 0)
                  + (SELECT COUNT(*) FROM stock.watch_daily_track WHERE (alert_flags & ~alert_valid_mask) <> 0)
                """
            )
            watch_pool_dirty_bits = int(cur.fetchone()[0] or 0)
            if watch_pool_dirty_bits > 0:
                gate_failures.append(
                    f"[G5] PG 观察池存在 {watch_pool_dirty_bits} 行违反 (alert_flags & ~alert_valid_mask) == 0"
                )

    gate_details["gate2_manifest"] = {
        "ok": manifest_ok and pg_contract_ver == CURRENT_SCHEMA_CONTRACT_VERSION,
        "pg_contract_version": pg_contract_ver,
        "missing_hashes": missing_hashes,
        "retired_present": retired_present,
    }

    # -------------------------------------------------------------------------
    # 门禁 3 / 4 / 5 / 6：经只读 DuckDB 租约核验核心派生表
    # -------------------------------------------------------------------------
    cs_rows = 0
    sym_cnt = 0
    pf_rows = 0
    lds_rows = 0
    sector_rows = 0
    distinct_days = 0
    g3_diff_count = 0
    g4_premature_violations = 0
    g5_invariant_violations = 0
    g6_sector_violations = 0

    reader = DuckDBReader(config=config, dsn=dsn)
    try:
        with reader.leased_cursor() as leased:
            snap_seq = leased.snapshot_seq
            has_pf = leased.has_table("price_features_by_sym")
            has_cs = leased.has_table("daily_cross_section")
            has_lds = leased.has_table("limit_daily_status")
            has_sm = leased.has_table("sector_daily_metrics")

            if not (has_pf and has_cs and has_lds):
                gate_failures.append(
                    f"[G3] 活动快照缺失核心表（pf={has_pf}, cs={has_cs}, lds={has_lds}）"
                )
            else:
                pf_src = leased.read_parquet_sql("price_features_by_sym")
                cs_src = leased.read_parquet_sql("daily_cross_section")
                lds_src = leased.read_parquet_sql("limit_daily_status")

                # 门禁 3：精确双向键集差集（price_features <-> daily_cross_section <-> limit_daily_status）
                pf_rows = int(
                    leased.cursor.execute(
                        f"SELECT COUNT(*) FROM {pf_src} WHERE trade_date BETWEEN ? AND ?",
                        [start_date, end_date],
                    ).fetchone()[0]
                    or 0
                )
                row_cs = leased.cursor.execute(
                    f"SELECT COUNT(*), COUNT(DISTINCT ts_code), COUNT(DISTINCT trade_date) "
                    f"FROM {cs_src} WHERE trade_date BETWEEN ? AND ?",
                    [start_date, end_date],
                ).fetchone()
                cs_rows = int(row_cs[0] or 0)
                sym_cnt = int(row_cs[1] or 0)
                distinct_days = int(row_cs[2] or 0)

                lds_rows = int(
                    leased.cursor.execute(
                        f"SELECT COUNT(*) FROM {lds_src} WHERE trade_date BETWEEN ? AND ?",
                        [start_date, end_date],
                    ).fetchone()[0]
                    or 0
                )
                if cs_rows <= 0 or pf_rows <= 0:
                    gate_failures.append(
                        f"[G3] 核心派生表读回为空（pf={pf_rows}, cs={cs_rows}, lds={lds_rows}）"
                    )
                else:
                    pf_minus_cs = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM ("
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {pf_src} "
                            f"  WHERE trade_date BETWEEN ? AND ? AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING')"
                            f"  EXCEPT "
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {cs_src} "
                            f"  WHERE trade_date BETWEEN ? AND ?"
                            f")",
                            [start_date, end_date, start_date, end_date],
                        ).fetchone()[0]
                        or 0
                    )
                    cs_minus_pf = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM ("
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {cs_src} "
                            f"  WHERE trade_date BETWEEN ? AND ?"
                            f"  EXCEPT "
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {pf_src} "
                            f"  WHERE trade_date BETWEEN ? AND ?"
                            f")",
                            [start_date, end_date, start_date, end_date],
                        ).fetchone()[0]
                        or 0
                    )
                    lds_minus_pf = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM ("
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {lds_src} "
                            f"  WHERE trade_date BETWEEN ? AND ?"
                            f"  EXCEPT "
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {pf_src} "
                            f"  WHERE trade_date BETWEEN ? AND ?"
                            f")",
                            [start_date, end_date, start_date, end_date],
                        ).fetchone()[0]
                        or 0
                    )
                    pf_minus_lds = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM ("
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {pf_src} "
                            f"  WHERE trade_date BETWEEN ? AND ? AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING')"
                            f"  EXCEPT "
                            f"  SELECT trade_date, CAST(ts_code AS VARCHAR) AS ts_code FROM {lds_src} "
                            f"  WHERE trade_date BETWEEN ? AND ?"
                            f")",
                            [start_date, end_date, start_date, end_date],
                        ).fetchone()[0]
                        or 0
                    )
                    sm_missing_keys = 0
                    sm_extra_keys = 0
                    if has_sm:
                        sm_src_g3 = leased.read_parquet_sql("sector_daily_metrics")
                        cs_sec_union_sql = (
                            f"  SELECT trade_date, 'L1' AS lvl, CAST(sw_l1_code AS VARCHAR) AS sc FROM {cs_src} "
                            f"  WHERE trade_date BETWEEN ? AND ? "
                            f"    AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING') "
                            f"    AND sw_l1_code IS NOT NULL AND CAST(sw_l1_code AS VARCHAR) <> '' "
                            f"  UNION "
                            f"  SELECT trade_date, 'L2' AS lvl, CAST(sw_l2_code AS VARCHAR) AS sc FROM {cs_src} "
                            f"  WHERE trade_date BETWEEN ? AND ? "
                            f"    AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING') "
                            f"    AND sw_l2_code IS NOT NULL AND CAST(sw_l2_code AS VARCHAR) <> '' "
                            f"  UNION "
                            f"  SELECT trade_date, 'L3' AS lvl, CAST(sw_l3_code AS VARCHAR) AS sc FROM {cs_src} "
                            f"  WHERE trade_date BETWEEN ? AND ? "
                            f"    AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING') "
                            f"    AND sw_l3_code IS NOT NULL AND CAST(sw_l3_code AS VARCHAR) <> '' "
                        )
                        sm_missing_keys = int(
                            leased.cursor.execute(
                                f"SELECT COUNT(*) FROM ("
                                f"  ({cs_sec_union_sql}) "
                                f"  EXCEPT "
                                f"  SELECT trade_date, CAST(sector_level AS VARCHAR) AS lvl, CAST(sector_code AS VARCHAR) AS sc FROM {sm_src_g3} "
                                f"  WHERE trade_date BETWEEN ? AND ?"
                                f")",
                                [
                                    start_date,
                                    end_date,
                                    start_date,
                                    end_date,
                                    start_date,
                                    end_date,
                                    start_date,
                                    end_date,
                                ],
                            ).fetchone()[0]
                            or 0
                        )
                        # 反向精确差集（sm - cs_sec）：仅放行纯申万冲突导致的零非冲突成分行业行，拦截一切孤儿/残留多余行业键
                        sm_extra_keys = int(
                            leased.cursor.execute(
                                f"SELECT COUNT(*) FROM ("
                                f"  SELECT trade_date, CAST(sector_level AS VARCHAR) AS lvl, CAST(sector_code AS VARCHAR) AS sc FROM {sm_src_g3} "
                                f"  WHERE trade_date BETWEEN ? AND ? "
                                f"    AND NOT ("
                                f"      COALESCE(active_count, 0) = 0 "
                                f"      AND COALESCE(suspended_count, 0) = 0 "
                                f"      AND COALESCE(missing_count, 0) = 0 "
                                f"      AND COALESCE(conflict_count, 0) > 0"
                                f"    ) "
                                f"  EXCEPT "
                                f"  ({cs_sec_union_sql})"
                                f")",
                                [
                                    start_date,
                                    end_date,
                                    start_date,
                                    end_date,
                                    start_date,
                                    end_date,
                                    start_date,
                                    end_date,
                                ],
                            ).fetchone()[0]
                            or 0
                        )
                    g3_diff_count = (
                        pf_minus_cs
                        + cs_minus_pf
                        + lds_minus_pf
                        + pf_minus_lds
                        + sm_missing_keys
                        + sm_extra_keys
                    )
                    if g3_diff_count > 0:
                        gate_failures.append(
                            f"[G3] 双向键集差集非空（pf-cs={pf_minus_cs}, cs-pf={cs_minus_pf}, "
                            f"lds-pf={lds_minus_pf}, pf-lds={pf_minus_lds}, cs_sec-sm={sm_missing_keys}, sm-cs_sec={sm_extra_keys}）"
                        )

                # 门禁 4：未成熟指标精确诚实态（短窗严禁伪造 MA250 / 5年估值分位 / RRG第74日前）
                if distinct_days > 0 and distinct_days < 250:
                    bad_ma250 = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM {pf_src} WHERE trade_date BETWEEN ? AND ? AND hfq_ma250 IS NOT NULL",
                            [start_date, end_date],
                        ).fetchone()[0]
                        or 0
                    )
                    bad_val5y = int(
                        leased.cursor.execute(
                            f"SELECT COUNT(*) FROM {cs_src} WHERE trade_date BETWEEN ? AND ? "
                            f"AND (pe_ttm_pct5y IS NOT NULL OR pb_pct5y IS NOT NULL OR dv_ttm_pct5y IS NOT NULL)",
                            [start_date, end_date],
                        ).fetchone()[0]
                        or 0
                    )
                    g4_premature_violations += bad_ma250 + bad_val5y
                    if bad_ma250 > 0 or bad_val5y > 0:
                        gate_failures.append(
                            f"[G4] 短窗({distinct_days}日<250)伪造未成熟指标（ma250={bad_ma250}, val5y={bad_val5y}）"
                        )

                # 门禁 5：双榜分离与位图数学不变量（消除 SQL NULL 三值盲区 + 全评分列 NaN/Inf 扫描）
                score_nan_expr = " OR ".join(
                    f"isnan({c}) OR isinf({c})"
                    for c in (
                        "score_momentum_w1",
                        "score_momentum",
                        "score_safety_tech",
                        "score_safety_known",
                        "score_safety_min",
                        "score_safety_max",
                        "score_safety",
                        "score_flow",
                        "score_fundamental",
                        "score_fundamental_group_pct",
                        "score_price_base",
                        "composite_score",
                        "partial_composite_score",
                    )
                )
                inv_row = leased.cursor.execute(
                    f"""
                    SELECT
                        SUM(CASE WHEN (COALESCE(CAST(score_tier AS VARCHAR), '') = 'FULL_4D') <> (COALESCE(score_coverage_mask, 0) = 15) THEN 1 ELSE 0 END),
                        SUM(CASE WHEN COALESCE(CAST(safety_eval_status AS VARCHAR), '') = 'ALL_UNKNOWN' AND (score_safety IS NOT NULL OR composite_score IS NOT NULL) THEN 1 ELSE 0 END),
                        SUM(CASE WHEN (COALESCE(tech_risk_flags, 0) & (~COALESCE(tech_risk_valid_mask, 0) & 255)) <> 0 THEN 1 ELSE 0 END),
                        SUM(CASE WHEN (COALESCE(risk_flags, 0) & (~COALESCE(risk_valid_mask, 0) & 255)) <> 0 THEN 1 ELSE 0 END),
                        SUM(CASE WHEN {score_nan_expr} THEN 1 ELSE 0 END)
                    FROM {cs_src}
                    WHERE trade_date BETWEEN ? AND ?
                    """,
                    [start_date, end_date],
                ).fetchone()
                v_tier, v_allunk, v_tbit, v_fbit, v_nan = [int(x or 0) for x in inv_row]
                g5_invariant_violations = (
                    v_tier + v_allunk + v_tbit + v_fbit + v_nan + watch_pool_dirty_bits
                )
                if v_tier + v_allunk + v_tbit + v_fbit + v_nan > 0:
                    gate_failures.append(
                        f"[G5] 双榜/位图数学不变量违规（tier_mask={v_tier}, all_unk={v_allunk}, tech_bit={v_tbit}, fund_bit={v_fbit}, nan_inf={v_nan}）"
                    )

            # 门禁 6（及门禁 4 RRG 侧）：行业五分母守恒 + L3 11 列恒 NULL + 短窗 RRG 诚实态
            if has_sm:
                sm_src = leased.read_parquet_sql("sector_daily_metrics")
                sector_rows = int(
                    leased.cursor.execute(
                        f"SELECT COUNT(*) FROM {sm_src} WHERE trade_date BETWEEN ? AND ?",
                        [start_date, end_date],
                    ).fetchone()[0]
                    or 0
                )
                if sector_rows > 0:
                    s_inv = leased.cursor.execute(
                        f"""
                        SELECT
                            SUM(CASE WHEN member_count <> (active_count + suspended_count + missing_count + conflict_count) THEN 1 ELSE 0 END),
                            SUM(CASE WHEN member_count > 0 AND ABS(coverage_ratio - (active_count + suspended_count) * 1.0 / member_count) > 1e-9 THEN 1 ELSE 0 END),
                            SUM(CASE WHEN CAST(sector_level AS VARCHAR) = 'L3' AND (
                                sector_index_val IS NOT NULL OR rs_raw IS NOT NULL OR rs_momentum_raw IS NOT NULL
                                OR rs_ratio IS NOT NULL OR rs_momentum IS NOT NULL OR rrg_quadrant IS NOT NULL
                                OR rrg_prev_quadrant IS NOT NULL OR rrg_quadrant_streak IS NOT NULL
                                OR sector_price_strength IS NOT NULL OR sector_strength_score IS NOT NULL
                                OR sector_score_coverage_mask IS NOT NULL
                            ) THEN 1 ELSE 0 END)
                        FROM {sm_src}
                        WHERE trade_date BETWEEN ? AND ?
                        """,
                        [start_date, end_date],
                    ).fetchone()
                    v_sum, v_cov, v_l3 = [int(x or 0) for x in s_inv]
                    g6_sector_violations = v_sum + v_cov + v_l3
                    if g6_sector_violations > 0:
                        gate_failures.append(
                            f"[G6] 行业五分母或 L3 边界违规（denom_sum={v_sum}, cov_ratio={v_cov}, l3_non_null={v_l3}）"
                        )
                    if distinct_days > 0 and distinct_days < 74:
                        bad_rrg = int(
                            leased.cursor.execute(
                                f"SELECT COUNT(*) FROM {sm_src} WHERE trade_date BETWEEN ? AND ? "
                                f"AND (rs_momentum_raw IS NOT NULL OR rs_momentum IS NOT NULL "
                                f"OR (CAST(sector_level AS VARCHAR) IN ('L1', 'L2') AND COALESCE(CAST(rrg_quadrant AS VARCHAR), '') <> 'UNKNOWN'))",
                                [start_date, end_date],
                            ).fetchone()[0]
                            or 0
                        )
                        g4_premature_violations += bad_rrg
                        if bad_rrg > 0:
                            gate_failures.append(
                                f"[G4] 短窗({distinct_days}日<74)伪造未成熟 RRG 动量/象限（{bad_rrg} 行）"
                            )
            elif require_downstream_nonempty:
                gate_failures.append("[G6] 活动快照缺少 sector_daily_metrics")
    finally:
        reader.close_all()

    gate_details["gate3_bidirectional_keys"] = {
        "ok": g3_diff_count == 0 and cs_rows > 0,
        "diff_count": g3_diff_count,
    }
    gate_details["gate4_warmup_honesty"] = {
        "ok": g4_premature_violations == 0,
        "violations": g4_premature_violations,
    }
    gate_details["gate5_score_bitmap_invariants"] = {
        "ok": g5_invariant_violations == 0,
        "violations": g5_invariant_violations,
    }
    gate_details["gate6_sector_denom_l3"] = {
        "ok": g6_sector_violations == 0,
        "violations": g6_sector_violations,
    }

    return {
        "ok": len(gate_failures) == 0,
        "gate_failures": gate_failures,
        "gate_details": gate_details,
        "physical_consistency": phys,
        "snapshot_seq": snap_seq,
        "schema_contract_version": pg_contract_ver,
        "symbol_count_readback": sym_cnt,
        "price_features_rows_readback": pf_rows,
        "cross_section_rows_readback": cs_rows,
        "limit_daily_status_rows_readback": lds_rows,
        "sector_rows": sector_rows,
        "distinct_trade_days": distinct_days,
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
        """执行 Stage 2 全池短窗实测：统一走原子 VERIFYING_GATE → 6 项质量门禁 → SUCCESS/FAILED。"""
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

        # 独立读回 V3 6 项门禁明细（stage3_init_pipeline 已在 VERIFYING_GATE 阶段原子判决并落库终态）
        if res.snapshot_seq is not None:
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

        stage2_ok = (
            res.status == "SUCCESS" and len(res.missing_sources) == 0 and gate["ok"]
        )
        return {
            "ok": stage2_ok,
            "stage": "short_window_full_pool",
            "stage2_verified": stage2_ok,
            "job_run_id": res.job_run_id,
            "job_kind": res.job_kind,
            "status": res.status,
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
