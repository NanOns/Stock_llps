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
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import psycopg
import pyarrow.parquet as pq

from stock_a.pro_v2.compute.core_profile import A_SHARE_CODE_REGEX
from stock_a.pro_v2.compute.thresholds import PLEDGE_MAX_AGE_DAYS
from stock_a.pro_v2.config import (
    ProV2Config,
    get_default_regime_calendar,
    load_pro_v2_config,
)
from stock_a.pro_v2.lake.duckdb_reader import DuckDBReader, _escape_sql_path
from stock_a.pro_v2.lake.schemas import (
    CURRENT_SCHEMA_CONTRACT_VERSION,
    LAKE_TABLE_SCHEMAS,
    SAFETY_EVAL_ALL_VERIFIED,
    SCORE_TIER_FULL_4D,
    VALID_SAFETY_EVAL_STATUSES,
    VALID_SCORE_TIERS,
    compute_all_table_schema_hashes,
    compute_arrow_schema_hash,
)
from stock_a.pro_v2.lake.snapshot_manager import read_snapshot_manifest
from stock_a.pro_v2.lake.table_registry import (
    V3_RETIRED_BASELINE_TABLES,
    YEAR_PARTITIONED_SNAPSHOT_TABLES,
)
from stock_a.pro_v2.scheduler.pg_state import (
    connect_v2,
    finish_job_run,
    get_active_snapshot,
)
from stock_a.pro_v2.scheduler.w0_w1_fetcher import (
    compute_expected_listed_codes,
    load_daily_codes_for_date,
    load_suspended_codes_for_date,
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
    # R3-P1-10：全程 Polars 列式向量计算（严禁对 825 万行整表 .to_dicts() 引发 OOM）
    num_df = daily_df.select(
        [
            pl.col("ts_code").cast(pl.String).alias("_ts"),
            pl.col("trade_date").cast(pl.String).alias("_td"),
            (
                pl.col(open_c).cast(pl.Float64)
                if open_c in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_o"),
            (
                pl.col(high_c).cast(pl.Float64)
                if high_c in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_h"),
            (
                pl.col(low_c).cast(pl.Float64)
                if low_c in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_l"),
            (
                pl.col(close_c).cast(pl.Float64)
                if close_c in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_c"),
            (
                pl.col(pre_c).cast(pl.Float64)
                if pre_c in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_pc"),
            (
                pl.col(vol_c).cast(pl.Float64)
                if vol_c in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_v"),
            (
                pl.col(amt_c).cast(pl.Float64)
                if amt_c in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_a"),
            (
                pl.col("pct_chg").cast(pl.Float64)
                if "pct_chg" in daily_df.columns
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_pct"),
        ]
    ).filter(
        pl.col("_c").is_not_null()
        & pl.col("_l").is_not_null()
        & pl.col("_h").is_not_null()
    )
    checked = int(num_df.height)
    if checked == 0:
        return {
            "ok": False,
            "checked_rows": 0,
            "vwap_violations": 0,
            "pct_chg_violations": 0,
            "ohlc_order_violations": 0,
            "samples": [],
        }

    num_df = num_df.with_columns(pl.coalesce([pl.col("_o"), pl.col("_c")]).alias("_oe"))
    order_bad_expr = ~(
        pl.col("_oe").is_finite()
        & pl.col("_h").is_finite()
        & pl.col("_l").is_finite()
        & pl.col("_c").is_finite()
        & (pl.col("_l") > 0.0)
        & (pl.col("_h") >= pl.col("_l"))
        & (pl.col("_l") <= pl.col("_c"))
        & (pl.col("_c") <= pl.col("_h"))
        & (pl.col("_l") <= pl.col("_oe"))
        & (pl.col("_oe") <= pl.col("_h"))
    )
    vwap_expr = pl.col("_a") / pl.col("_v")
    vwap_bad_expr = (
        pl.col("_v").is_not_null()
        & pl.col("_a").is_not_null()
        & (
            ~pl.col("_v").is_finite()
            | ~pl.col("_a").is_finite()
            | (pl.col("_v") < 0.0)
            | (pl.col("_a") < 0.0)
            | ((pl.col("_v") == 0.0) & (pl.col("_a") > 0.0))
            | (
                (pl.col("_v") > 0.0)
                & ~(
                    vwap_expr.is_finite()
                    & pl.col("_l").is_finite()
                    & pl.col("_h").is_finite()
                    & (vwap_expr >= pl.col("_l") * (1.0 - vwap_rel_tol))
                    & (vwap_expr <= pl.col("_h") * (1.0 + vwap_rel_tol))
                )
            )
        )
    )
    calc_pct_expr = pl.col("_c") / pl.col("_pc") - 1.0
    pct_bad_expr = (
        pl.col("_pc").is_not_null()
        & pl.col("_pct").is_not_null()
        & (
            ~pl.col("_pc").is_finite()
            | ~pl.col("_pct").is_finite()
            | ~pl.col("_c").is_finite()
            | (pl.col("_pc") <= 0.0)
            | ((calc_pct_expr - pl.col("_pct")).abs() > pct_abs_tol)
        )
    )

    counts = num_df.select(
        order_bad_expr.sum().alias("order_bad"),
        vwap_bad_expr.sum().alias("vwap_bad"),
        pct_bad_expr.sum().alias("pct_bad"),
    ).row(0)
    order_bad = int(counts[0] or 0)
    vwap_bad = int(counts[1] or 0)
    pct_bad = int(counts[2] or 0)

    samples: list[dict[str, Any]] = []
    if sample_limit > 0:
        if order_bad > 0 and len(samples) < sample_limit:
            rem = sample_limit - len(samples)
            for row in (
                num_df.filter(order_bad_expr)
                .select(["_ts", "_td"])
                .head(rem)
                .iter_rows(named=True)
            ):
                samples.append(
                    {
                        "kind": "OHLC_ORDER",
                        "ts_code": row["_ts"],
                        "trade_date": row["_td"],
                    }
                )
        if vwap_bad > 0 and len(samples) < sample_limit:
            rem = sample_limit - len(samples)
            for row in (
                num_df.filter(vwap_bad_expr)
                .select(["_ts", "_td", "_v", "_a", "_l", "_h"])
                .head(rem)
                .iter_rows(named=True)
            ):
                vf, af = row["_v"], row["_a"]
                if (
                    vf is not None
                    and af is not None
                    and math.isfinite(vf)
                    and vf > 0.0
                    and math.isfinite(af)
                ):
                    vwap = af / vf
                    samples.append(
                        {
                            "kind": "VWAP_UNIT",
                            "ts_code": row["_ts"],
                            "trade_date": row["_td"],
                            "vwap": round(vwap, 4) if math.isfinite(vwap) else None,
                            "low": row["_l"]
                            if (row["_l"] is not None and math.isfinite(row["_l"]))
                            else None,
                            "high": row["_h"]
                            if (row["_h"] is not None and math.isfinite(row["_h"]))
                            else None,
                        }
                    )
                else:
                    samples.append(
                        {
                            "kind": "VWAP_UNIT",
                            "ts_code": row["_ts"],
                            "trade_date": row["_td"],
                            "vol": vf,
                            "amount": af,
                        }
                    )
        if pct_bad > 0 and len(samples) < sample_limit:
            rem = sample_limit - len(samples)
            for row in (
                num_df.filter(pct_bad_expr)
                .select(["_ts", "_td", "_pc", "_c", "_pct"])
                .head(rem)
                .iter_rows(named=True)
            ):
                pcf, clf, pctf = row["_pc"], row["_c"], row["_pct"]
                if (
                    pcf is not None
                    and clf is not None
                    and pctf is not None
                    and math.isfinite(pcf)
                    and math.isfinite(clf)
                    and math.isfinite(pctf)
                    and pcf > 0.0
                ):
                    samples.append(
                        {
                            "kind": "PCT_CHG",
                            "ts_code": row["_ts"],
                            "trade_date": row["_td"],
                            "calc": round(clf / pcf - 1.0, 6),
                            "reported": round(pctf, 6),
                        }
                    )
                else:
                    samples.append(
                        {
                            "kind": "PCT_CHG",
                            "ts_code": row["_ts"],
                            "trade_date": row["_td"],
                            "pre_close": pcf
                            if (pcf is not None and math.isfinite(pcf))
                            else None,
                            "pct_chg": pctf
                            if (pctf is not None and math.isfinite(pctf))
                            else None,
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


class _StagingGateCursor:
    """直读 _staging 候选快照目录的纯内存 DuckDB 只读游标包装（R2-P0-10 门禁前置专用）。"""

    def __init__(
        self,
        *,
        cursor: duckdb.DuckDBPyConnection,
        snapshot_root: Path,
        snapshot_seq: int,
    ) -> None:
        self.cursor = cursor
        self.snapshot_root = snapshot_root
        self.snapshot_seq = snapshot_seq

    def has_table(self, table_name: str) -> bool:
        if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
            tdir = self.snapshot_root / table_name
            return tdir.is_dir() and any(tdir.glob("year=*/part.parquet"))
        return (self.snapshot_root / f"{table_name}.parquet").is_file()

    def read_parquet_sql(self, table_name: str) -> str:
        if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
            pattern = _escape_sql_path(
                self.snapshot_root / table_name / "year=*" / "part.parquet"
            )
            return f"read_parquet('{pattern}', hive_partitioning=false, union_by_name=true)"
        fpath = _escape_sql_path(self.snapshot_root / f"{table_name}.parquet")
        return f"read_parquet('{fpath}')"


@contextmanager
def _open_gate_cursor(
    *,
    config: ProV2Config,
    dsn: str | None,
    staging_snapshot_dir: Path | None,
    staging_snapshot_seq: int,
) -> Iterator[Any]:
    """按门禁运行模式打开纯内存 _staging 游标或受租约保护的活跃快照只读游标。"""
    if staging_snapshot_dir is not None:
        con = duckdb.connect(":memory:")
        try:
            yield _StagingGateCursor(
                cursor=con,
                snapshot_root=staging_snapshot_dir,
                snapshot_seq=staging_snapshot_seq,
            )
        finally:
            con.close()
        return
    reader = DuckDBReader(config=config, dsn=dsn)
    try:
        with reader.leased_cursor() as leased:
            yield leased
    finally:
        reader.close_all()


def _list_snapshot_table_files(snap_path: Path, table_name: str) -> list[Path]:
    if table_name in YEAR_PARTITIONED_SNAPSHOT_TABLES:
        tdir = snap_path / table_name
        return sorted(tdir.glob("year=*/part.parquet")) if tdir.is_dir() else []
    fpath = snap_path / f"{table_name}.parquet"
    return [fpath] if fpath.is_file() else []


def _raw_domain_has_rows_in_window(
    raw_root: Path,
    sub_rel: str,
    *,
    date_cols: Sequence[str],
    min_date: date | None,
    max_date: date,
) -> bool:
    """检查 raw 子域在指定有效日期窗内是否存在真实可用行（防残留旧行或未来行误放宽 G5 掩码校验）。"""
    target = raw_root / sub_rel
    pfiles: list[Path] = []
    if target.is_file():
        pfiles = [target]
    elif target.is_dir():
        pfiles = sorted(target.glob("*.parquet")) + sorted(
            target.glob("*/part.parquet")
        )
    if not pfiles:
        return False
    for pf in pfiles:
        try:
            meta = pq.read_metadata(pf)
            if meta.num_rows <= 0:
                continue
            names = set(pq.read_schema(pf).names)
            present = [c for c in date_cols if c in names]
            if not present:
                return True
            df_d = pl.read_parquet(pf, columns=present)
            if df_d.is_empty():
                continue
            eff_d = pl.coalesce(
                [pl.col(c).cast(pl.Date, strict=False) for c in present]
            )
            cond = eff_d.is_not_null() & (eff_d <= max_date)
            if min_date is not None:
                cond = cond & (eff_d >= min_date)
            if df_d.filter(cond).height > 0:
                return True
        except OSError:
            continue
    return False


def _run_post_init_quality_gate(
    *,
    config: ProV2Config,
    dsn: str | None,
    start_date: date,
    end_date: date,
    include_extended_waves: bool,
    require_downstream_nonempty: bool,
    staging_snapshot_dir: Path | None = None,
    staging_snapshot_seq: int | None = None,
    expected_contract_version: str = CURRENT_SCHEMA_CONTRACT_VERSION,
    include_stock_domains: bool | None = None,
    ts_codes_subset: Sequence[str] | None = None,
) -> dict[str, Any]:
    """执行 V3.2 全部 6 项后置质量门禁（TDD §5.3 + R2-P0-10/11 加固，缺一即 FAILED）：
    1) 原层物理自洽、adj_factor 正有限与 daily+suspend_d vs stock_basic 在市覆盖精确差集；
    2) 契约版本 'v3.0'、manifest.json 26 表哈希值精确匹配、全 26 表物理 Parquet Schema 核验与 5 张退役旧表物理不存在；
    3) 应成熟核心域精确双向键集差集 + 回查 raw/stock_basic 研究总体边界 + 回查 raw/sw_industry_members PIT 与五分母纯研究池对账；
    4) 未成熟指标诚实态（短窗严禁伪造 RRG 第 74 日前 / MA250 / 5 年估值分位）；
    5) 双榜与位图数学不变量（含 W4 未齐时 BASE_ONLY 与 st_warning 剥离诚实性、按股域未采掩码与 PG 观察池子集）；
    6) 行业五分母守恒（member == active+suspended+missing+conflict）且 L3 全部 11 列恒为 NULL。
    """
    gate_failures: list[str] = []
    gate_details: dict[str, Any] = {}

    # -------------------------------------------------------------------------
    # 门禁 1：原层物理自洽、复权因子正有限与 daily + suspend_d vs stock_basic 在市覆盖差集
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
    adj_missing_required = False
    adj_files = sorted(adj_dir.glob("year=*/part.parquet")) if adj_dir.is_dir() else []
    if not daily_df.is_empty() and not adj_files:
        adj_missing_required = True
        gate_failures.append("[G1] 原层 daily 非空但缺失 raw/adj_factor")
    elif adj_files:
        adj_df = pl.concat(
            [pl.read_parquet(p) for p in adj_files], how="diagonal_relaxed"
        )
        if "trade_date" in adj_df.columns:
            adj_df = adj_df.filter(
                (pl.col("trade_date") >= start_date)
                & (pl.col("trade_date") <= end_date)
            )
        if not daily_df.is_empty() and adj_df.is_empty():
            adj_missing_required = True
            gate_failures.append("[G1] 原层 daily 非空但窗口内 adj_factor 为空")
        elif "adj_factor" in adj_df.columns and not adj_df.is_empty():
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

    # R2-P0-11 & R3-P1-10 [G1]：核对 daily + suspend_d vs raw/stock_basic 应有在市池差集（含必备 trade_cal 与幽灵成交代码）
    g1_missing_listed_cnt = 0
    g1_extra_unlisted_cnt = 0
    g1_listed_checked_days = 0
    raw_sb_path = config.raw_root / "stock_basic.parquet"
    raw_cal_path = config.raw_root / "trade_cal.parquet"
    cal_missing_required = not daily_df.is_empty() and not raw_cal_path.is_file()
    if not daily_df.is_empty() and not raw_sb_path.is_file():
        gate_failures.append("[G1] 原层 daily 非空但缺失 raw/stock_basic.parquet")
    if cal_missing_required:
        gate_failures.append("[G1] 原层 daily 非空但缺失 raw/trade_cal.parquet")
    if raw_sb_path.is_file() and raw_cal_path.is_file():
        raw_sb_df = pl.read_parquet(raw_sb_path)
        raw_cal_df = pl.read_parquet(raw_cal_path)
        open_days_g1: list[date] = []
        if not raw_cal_df.is_empty() and {
            "exchange",
            "trade_date",
            "is_open",
        }.issubset(set(raw_cal_df.columns)):
            open_days_g1 = sorted(
                d
                for d in raw_cal_df.filter(
                    (pl.col("exchange").cast(pl.String) == "SSE")
                    & (pl.col("is_open").cast(pl.Int64) == 1)
                    & (pl.col("trade_date") >= start_date)
                    & (pl.col("trade_date") <= end_date)
                )["trade_date"]
                .drop_nulls()
                .unique()
                .to_list()
                if isinstance(d, date)
            )
        all_sb_codes = (
            {
                str(c)
                for c in raw_sb_df["ts_code"].cast(pl.String).drop_nulls().to_list()
            }
            if ("ts_code" in raw_sb_df.columns and not raw_sb_df.is_empty())
            else set()
        )
        subset_list = list(ts_codes_subset) if ts_codes_subset is not None else None
        if subset_list is not None:
            all_sb_codes = all_sb_codes & set(subset_list)
        if not raw_sb_df.is_empty() and open_days_g1:
            for td_d in open_days_g1:
                exp_listed = compute_expected_listed_codes(
                    raw_sb_df, td_d, ts_codes=subset_list
                )
                _, traded_codes = load_daily_codes_for_date(
                    config.raw_root, td_d, ts_codes=subset_list
                )
                susp_codes = load_suspended_codes_for_date(
                    config.raw_root,
                    td_d,
                    ts_codes=subset_list,
                    daily_traded_codes=traded_codes,
                )
                g1_missing_listed_cnt += len(exp_listed - (traded_codes | susp_codes))
                # R3-P1-10：同时抓出不在当日应有在市集合的幽灵成交代码（含未上市/已退市及名录外代码）
                g1_extra_unlisted_cnt += len(traded_codes - exp_listed)
                g1_listed_checked_days += 1
            if g1_missing_listed_cnt > 0 or g1_extra_unlisted_cnt > 0:
                gate_failures.append(
                    f"[G1] 原层 daily+suspend_d vs stock_basic 在市覆盖差集非空"
                    f"（checked_days={g1_listed_checked_days}, missing_unexplained={g1_missing_listed_cnt}, "
                    f"extra_unlisted={g1_extra_unlisted_cnt}）"
                )
    gate_details["gate1_physical"] = {
        "ok": (
            phys["ok"]
            and not adj_missing_required
            and not cal_missing_required
            and adj_invalid_cnt == 0
            and g1_missing_listed_cnt == 0
            and g1_extra_unlisted_cnt == 0
            and not (not daily_df.is_empty() and not raw_sb_path.is_file())
        ),
        "adj_invalid": adj_invalid_cnt,
        "listed_checked_days": g1_listed_checked_days,
        "missing_unexplained_listed": g1_missing_listed_cnt,
        "extra_unlisted_daily": g1_extra_unlisted_cnt,
    }

    # -------------------------------------------------------------------------
    # 门禁 2：契约版本 'v3.0'、manifest.json 哈希值精确匹配、物理 Parquet Schema 核验与退役表不存在
    # -------------------------------------------------------------------------
    snap_seq = int(staging_snapshot_seq or 0)
    snap_dir_name = (
        staging_snapshot_dir.name if staging_snapshot_dir is not None else ""
    )
    pg_contract_ver = (
        expected_contract_version if staging_snapshot_dir is not None else ""
    )
    snap_path: Path | None = staging_snapshot_dir
    manifest_ok = False
    retired_present: list[str] = []
    missing_hashes: list[str] = []
    mismatched_manifest_hashes: list[str] = []
    mismatched_physical_schemas: list[str] = []
    watch_pool_dirty_bits = 0

    with connect_v2(config=config, dsn=dsn, read_only=True) as conn:
        if snap_path is None:
            active = get_active_snapshot(conn)
            if active is None:
                gate_failures.append("[G2] PG stock.active_snapshot 为空")
            else:
                snap_seq = active.snapshot_seq
                snap_dir_name = active.active_snapshot_dir
                pg_contract_ver = active.schema_contract_version
                snap_path = config.snapshots_root / snap_dir_name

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

    if snap_path is not None:
        if pg_contract_ver != CURRENT_SCHEMA_CONTRACT_VERSION:
            gate_failures.append(
                f"[G2] 契约版本为 {pg_contract_ver!r}，要求 {CURRENT_SCHEMA_CONTRACT_VERSION!r}"
            )
        manifest = read_snapshot_manifest(snap_path)
        if manifest is None:
            gate_failures.append(f"[G2] 快照缺失 manifest.json：{snap_path}")
        else:
            m_ver = str(manifest.get("schema_contract_version") or "")
            hashes = manifest.get("table_schema_hashes") or {}
            expected_hashes = compute_all_table_schema_hashes()
            if m_ver != CURRENT_SCHEMA_CONTRACT_VERSION:
                gate_failures.append(
                    f"[G2] manifest.json 契约版本为 {m_ver!r}，要求 {CURRENT_SCHEMA_CONTRACT_VERSION!r}"
                )
            missing_hashes = sorted(t for t in expected_hashes if t not in hashes)
            if missing_hashes:
                gate_failures.append(
                    f"[G2] manifest.json 缺少 {len(missing_hashes)} 张正式表哈希：{missing_hashes[:5]}"
                )
            # R2-P0-11 [G2]：逐表核验 manifest 哈希值精确等于当前契约计算值
            mismatched_manifest_hashes = sorted(
                t
                for t, exp_h in expected_hashes.items()
                if t in hashes and str(hashes.get(t)) != exp_h
            )
            if mismatched_manifest_hashes:
                gate_failures.append(
                    f"[G2] manifest.json 存在 {len(mismatched_manifest_hashes)} 张表哈希值与当前契约失配："
                    f"{mismatched_manifest_hashes[:5]}"
                )
            # R2-P0-11 [G2]：全 26 表逐物理 Parquet 文件抽检 schema 哈希精确匹配（防 int32 vs uint32 漂移）
            for tbl, exp_h in sorted(expected_hashes.items()):
                pfiles = _list_snapshot_table_files(snap_path, tbl)
                if not pfiles:
                    mismatched_physical_schemas.append(f"{tbl}(MISSING_FILE)")
                    continue
                for pf in pfiles:
                    try:
                        phys_h = compute_arrow_schema_hash(pq.read_schema(pf))
                    except OSError:
                        mismatched_physical_schemas.append(f"{tbl}(READ_ERR)")
                        break
                    if phys_h != exp_h:
                        mismatched_physical_schemas.append(tbl)
                        break
            if mismatched_physical_schemas:
                gate_failures.append(
                    f"[G2] 物理 Parquet Schema 哈希与契约失配（{len(mismatched_physical_schemas)} 表）："
                    f"{mismatched_physical_schemas[:5]}"
                )
            for ret_t in V3_RETIRED_BASELINE_TABLES:
                if (snap_path / ret_t).exists() or (
                    snap_path / f"{ret_t}.parquet"
                ).exists():
                    retired_present.append(ret_t)
            if retired_present:
                gate_failures.append(
                    f"[G2] 快照残留已退役旧表文件/目录：{retired_present}"
                )
            manifest_ok = (
                m_ver == CURRENT_SCHEMA_CONTRACT_VERSION
                and not missing_hashes
                and not mismatched_manifest_hashes
                and not mismatched_physical_schemas
                and not retired_present
            )

    gate_details["gate2_manifest"] = {
        "ok": manifest_ok and pg_contract_ver == CURRENT_SCHEMA_CONTRACT_VERSION,
        "pg_contract_version": pg_contract_ver,
        "missing_hashes": missing_hashes,
        "mismatched_manifest_hashes": mismatched_manifest_hashes,
        "mismatched_physical_schemas": mismatched_physical_schemas,
        "retired_present": retired_present,
    }

    # -------------------------------------------------------------------------
    # 门禁 3 / 4 / 5 / 6：经只读 DuckDB 游标（直读 _staging 或租约读活跃快照）核验核心派生表
    # -------------------------------------------------------------------------
    cs_rows = 0
    sym_cnt = 0
    pf_rows = 0
    lds_rows = 0
    sector_rows = 0
    distinct_days = 0
    g3_diff_count = 0
    g3_universe_violations = 0
    g3_sw_pit_violations = 0
    g4_premature_violations = 0
    g5_invariant_violations = 0
    g6_sector_violations = 0

    with _open_gate_cursor(
        config=config,
        dsn=dsn,
        staging_snapshot_dir=staging_snapshot_dir,
        staging_snapshot_seq=snap_seq,
    ) as leased:
        snap_seq = leased.snapshot_seq
        has_pf = leased.has_table("price_features_by_sym")
        has_cs = leased.has_table("daily_cross_section")
        has_lds = leased.has_table("limit_daily_status")
        has_sm = leased.has_table("sector_daily_metrics")

        if not (has_pf and has_cs and has_lds):
            gate_failures.append(
                f"[G3] 快照缺失核心表（pf={has_pf}, cs={has_cs}, lds={has_lds}）"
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
                        f"    AND COALESCE(is_research_universe, FALSE) = TRUE "
                        f"    AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING') "
                        f"    AND sw_l1_code IS NOT NULL AND CAST(sw_l1_code AS VARCHAR) <> '' "
                        f"  UNION "
                        f"  SELECT trade_date, 'L2' AS lvl, CAST(sw_l2_code AS VARCHAR) AS sc FROM {cs_src} "
                        f"  WHERE trade_date BETWEEN ? AND ? "
                        f"    AND COALESCE(is_research_universe, FALSE) = TRUE "
                        f"    AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING') "
                        f"    AND sw_l2_code IS NOT NULL AND CAST(sw_l2_code AS VARCHAR) <> '' "
                        f"  UNION "
                        f"  SELECT trade_date, 'L3' AS lvl, CAST(sw_l3_code AS VARCHAR) AS sc FROM {cs_src} "
                        f"  WHERE trade_date BETWEEN ? AND ? "
                        f"    AND COALESCE(is_research_universe, FALSE) = TRUE "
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

                # R2-P0-11 [G3]：研究总体边界独立校验（拦 .BJ 混入 + 拦 302xxx 等 SSE/SZSE 非 B 股漏出研究总体）
                uni_row = leased.cursor.execute(
                    f"""
                    SELECT
                        SUM(CASE WHEN (COALESCE(is_bj, FALSE) = TRUE OR CAST(ts_code AS VARCHAR) LIKE '%.BJ')
                                      AND COALESCE(is_research_universe, FALSE) = TRUE THEN 1 ELSE 0 END),
                        SUM(CASE WHEN COALESCE(is_bj, FALSE) = FALSE
                                      AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING')
                                      AND is_delisting_period = FALSE
                                      AND regexp_matches(CAST(ts_code AS VARCHAR), ?)
                                      AND COALESCE(is_research_universe, FALSE) = FALSE THEN 1 ELSE 0 END)
                    FROM {cs_src}
                    WHERE trade_date BETWEEN ? AND ?
                    """,
                    [A_SHARE_CODE_REGEX, start_date, end_date],
                ).fetchone()
                v_bj_in_uni, v_ashare_missed = (
                    int(uni_row[0] or 0),
                    int(uni_row[1] or 0),
                )
                v_raw_sb_missed = 0
                if raw_sb_path.is_file():
                    raw_sb_cols = set(pq.read_schema(raw_sb_path).names)
                    raw_sb_sql = f"read_parquet('{_escape_sql_path(raw_sb_path)}')"
                    exch_cond = (
                        "CAST(sb.exchange AS VARCHAR) IN ('SSE', 'SZSE')"
                        if "exchange" in raw_sb_cols
                        else "(CAST(sb.ts_code AS VARCHAR) LIKE '%.SH' OR CAST(sb.ts_code AS VARCHAR) LIKE '%.SZ')"
                    )
                    v_raw_sb_missed = int(
                        leased.cursor.execute(
                            f"""
                            SELECT COUNT(*)
                            FROM {cs_src} cs
                            JOIN {raw_sb_sql} sb
                              ON CAST(cs.ts_code AS VARCHAR) = CAST(sb.ts_code AS VARCHAR)
                            WHERE cs.trade_date BETWEEN ? AND ?
                              AND {exch_cond}
                              AND CAST(cs.ts_code AS VARCHAR) NOT LIKE '200%'
                              AND CAST(cs.ts_code AS VARCHAR) NOT LIKE '900%'
                              AND CAST(cs.bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING')
                              AND cs.is_delisting_period = FALSE
                              AND COALESCE(cs.is_research_universe, FALSE) = FALSE
                            """,
                            [start_date, end_date],
                        ).fetchone()[0]
                        or 0
                    )
                g3_universe_violations = v_bj_in_uni + v_ashare_missed + v_raw_sb_missed
                if g3_universe_violations > 0:
                    gate_failures.append(
                        f"[G3] 研究总体边界违规（bj_in_universe={v_bj_in_uni}, "
                        f"a_share_missed={v_ashare_missed}, raw_sb_sse_szse_missed={v_raw_sb_missed}）"
                    )

                # R2-P0-11 [G3]：回查 raw/sw_industry_members 与 sector_daily_metrics 纯研究池五分母对账
                raw_sw_path = config.raw_root / "sw_industry_members.parquet"
                snap_sw_path = (
                    snap_path / "dims" / "sw_industry_members.parquet"
                    if snap_path is not None
                    else None
                )
                sw_src_path = (
                    raw_sw_path
                    if raw_sw_path.is_file()
                    else (
                        snap_sw_path
                        if (snap_sw_path is not None and snap_sw_path.is_file())
                        else None
                    )
                )
                if sw_src_path is not None and has_sm:
                    try:
                        sw_num_rows = pq.read_metadata(sw_src_path).num_rows
                    except OSError:
                        sw_num_rows = 0
                    if sw_num_rows > 0:
                        # 域1 P2-03：彻底移除生产函数 resolve_sw_pit_membership 依赖，用独立纯 DuckDB SQL 复算左闭右开 PIT、冲突、跨周末换行业空洞与研究池五分母！
                        sw_cols = set(pq.read_schema(sw_src_path).names)
                        sw_sql = f"read_parquet('{_escape_sql_path(sw_src_path)}')"
                        out_expr = (
                            "CAST(out_date AS DATE)"
                            if "out_date" in sw_cols
                            else "CAST(NULL AS DATE)"
                        )
                        l1_expr = (
                            "NULLIF(TRIM(CAST(l1_code AS VARCHAR)), '')"
                            if "l1_code" in sw_cols
                            else "CAST(NULL AS VARCHAR)"
                        )
                        l2_expr = (
                            "NULLIF(TRIM(CAST(l2_code AS VARCHAR)), '')"
                            if "l2_code" in sw_cols
                            else "CAST(NULL AS VARCHAR)"
                        )
                        l3_expr = (
                            "NULLIF(TRIM(CAST(l3_code AS VARCHAR)), '')"
                            if "l3_code" in sw_cols
                            else "CAST(NULL AS VARCHAR)"
                        )
                        sm_src_chk = leased.read_parquet_sql("sector_daily_metrics")
                        sw_base_cte = f"""
                            WITH cs_uni AS (
                                SELECT
                                    CAST(trade_date AS DATE) AS trade_date,
                                    TRIM(CAST(ts_code AS VARCHAR)) AS ts_code,
                                    NULLIF(TRIM(CAST(sw_l1_code AS VARCHAR)), '') AS sw_l1_code,
                                    NULLIF(TRIM(CAST(sw_l2_code AS VARCHAR)), '') AS sw_l2_code,
                                    NULLIF(TRIM(CAST(sw_l3_code AS VARCHAR)), '') AS sw_l3_code
                                FROM {cs_src}
                                WHERE trade_date BETWEEN ? AND ?
                                  AND COALESCE(is_bj, FALSE) = FALSE
                                  AND CAST(ts_code AS VARCHAR) NOT LIKE '%.BJ'
                                  AND CAST(ts_code AS VARCHAR) NOT LIKE '900%'
                                  AND CAST(ts_code AS VARCHAR) NOT LIKE '200%'
                                  AND COALESCE(is_delisting_period, FALSE) = FALSE
                                  AND (COALESCE(is_research_universe, FALSE) = TRUE OR is_delisting_period IS NULL)
                                  AND CAST(bar_state AS VARCHAR) NOT IN ('PRE_LISTING', 'POST_DELISTING')
                            ),
                            sw_clean AS (
                                SELECT DISTINCT
                                    TRIM(CAST(ts_code AS VARCHAR)) AS ts_code,
                                    CAST(in_date AS DATE) AS in_date,
                                    {out_expr} AS out_date,
                                    {l1_expr} AS l1_code,
                                    {l2_expr} AS l2_code,
                                    {l3_expr} AS l3_code
                                FROM {sw_sql}
                                WHERE ts_code IS NOT NULL
                                  AND TRIM(CAST(ts_code AS VARCHAR)) <> ''
                                  AND in_date IS NOT NULL
                            ),
                            matched AS (
                                SELECT
                                    u.trade_date,
                                    u.ts_code,
                                    m.l1_code,
                                    m.l2_code,
                                    m.l3_code
                                FROM cs_uni u
                                LEFT JOIN sw_clean m
                                  ON u.ts_code = m.ts_code
                                 AND m.in_date <= u.trade_date
                                 AND (m.out_date IS NULL OR u.trade_date < m.out_date)
                            )
                        """
                        v_sw_cs_mismatch = int(
                            leased.cursor.execute(
                                f"""
                                {sw_base_cte},
                                pit_resolved AS (
                                    SELECT
                                        trade_date,
                                        ts_code,
                                        CASE WHEN COUNT(DISTINCT l1_code) = 1 THEN MIN(l1_code) ELSE NULL END AS exp_l1,
                                        CASE WHEN COUNT(DISTINCT l2_code) = 1 THEN MIN(l2_code) ELSE NULL END AS exp_l2,
                                        CASE WHEN COUNT(DISTINCT l3_code) = 1 THEN MIN(l3_code) ELSE NULL END AS exp_l3
                                    FROM matched
                                    GROUP BY trade_date, ts_code
                                )
                                SELECT COUNT(*)
                                FROM cs_uni u
                                LEFT JOIN pit_resolved p
                                  ON u.trade_date = p.trade_date AND u.ts_code = p.ts_code
                                WHERE COALESCE(u.sw_l1_code, '') <> COALESCE(p.exp_l1, '')
                                   OR COALESCE(u.sw_l2_code, '') <> COALESCE(p.exp_l2, '')
                                   OR COALESCE(u.sw_l3_code, '') <> COALESCE(p.exp_l3, '')
                                """,
                                [start_date, end_date],
                            ).fetchone()[0]
                            or 0
                        )
                        # 换行业缝隙检测（覆盖 1 日空洞及跨周末/小长假 <=10 自然日换行业导致当日在市研究股蒸发 sw_l2_code）
                        v_sw_1d_hole = int(
                            leased.cursor.execute(
                                f"""
                                {sw_base_cte},
                                sw_gaps AS (
                                    SELECT ts_code, out_date, next_in
                                    FROM (
                                        SELECT
                                            ts_code,
                                            out_date,
                                            LEAD(in_date) OVER (
                                                PARTITION BY ts_code ORDER BY in_date, out_date
                                            ) AS next_in
                                        FROM sw_clean
                                    )
                                    WHERE out_date IS NOT NULL
                                      AND next_in IS NOT NULL
                                      AND out_date < next_in
                                      AND DATEDIFF('day', out_date, next_in) <= 10
                                )
                                SELECT COUNT(*)
                                FROM (
                                    SELECT DISTINCT u.trade_date, u.ts_code
                                    FROM cs_uni u
                                    JOIN sw_gaps g
                                      ON u.ts_code = g.ts_code
                                     AND u.trade_date >= g.out_date
                                     AND u.trade_date < g.next_in
                                    WHERE u.sw_l2_code IS NULL
                                )
                                """,
                                [start_date, end_date],
                            ).fetchone()[0]
                            or 0
                        )
                        # 独立按研究总体复算每日各行业 member_count（含冲突涉事行业）并与 sector_daily_metrics 全外连接对账
                        v_sm_member_mismatch = int(
                            leased.cursor.execute(
                                f"""
                                {sw_base_cte},
                                exp_mem_long AS (
                                    SELECT trade_date, 'L1' AS sector_level, l1_code AS sector_code, ts_code
                                    FROM matched WHERE l1_code IS NOT NULL
                                    UNION ALL
                                    SELECT trade_date, 'L2' AS sector_level, l2_code AS sector_code, ts_code
                                    FROM matched WHERE l2_code IS NOT NULL
                                    UNION ALL
                                    SELECT trade_date, 'L3' AS sector_level, l3_code AS sector_code, ts_code
                                    FROM matched WHERE l3_code IS NOT NULL
                                ),
                                exp_mem_cnt AS (
                                    SELECT
                                        trade_date,
                                        sector_level,
                                        sector_code,
                                        COUNT(DISTINCT ts_code) AS exp_mc
                                    FROM exp_mem_long
                                    GROUP BY trade_date, sector_level, sector_code
                                ),
                                act_sm AS (
                                    SELECT
                                        CAST(trade_date AS DATE) AS trade_date,
                                        CAST(sector_level AS VARCHAR) AS sector_level,
                                        CAST(sector_code AS VARCHAR) AS sector_code,
                                        member_count
                                    FROM {sm_src_chk}
                                    WHERE trade_date BETWEEN ? AND ?
                                )
                                SELECT COUNT(*)
                                FROM act_sm a
                                FULL OUTER JOIN exp_mem_cnt e
                                  ON a.trade_date = e.trade_date
                                 AND a.sector_level = e.sector_level
                                 AND a.sector_code = e.sector_code
                                WHERE COALESCE(a.member_count, -1) <> COALESCE(e.exp_mc, -1)
                                """,
                                [start_date, end_date, start_date, end_date],
                            ).fetchone()[0]
                            or 0
                        )
                        g3_sw_pit_violations = (
                            v_sw_cs_mismatch + v_sw_1d_hole + v_sm_member_mismatch
                        )
                        if g3_sw_pit_violations > 0:
                            gate_failures.append(
                                f"[G3] 申万行业 PIT 或研究池五分母对账违规"
                                f"（cs_sw_mismatch={v_sw_cs_mismatch}, switch_gap_hole={v_sw_1d_hole}, "
                                f"sector_member_count_mismatch={v_sm_member_mismatch}）"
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

            # 门禁 5：双榜分离、位图数学不变量与 W4 未齐 BASE_ONLY / 掩码诚实性（R2-P0-11 加固）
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
            valid_safety_sql = ", ".join(
                f"'{v}'" for v in sorted(VALID_SAFETY_EVAL_STATUSES)
            )
            valid_tier_sql = ", ".join(f"'{v}'" for v in sorted(VALID_SCORE_TIERS))
            # 27 = 0b11011：剥离 W1 st_warning(bit2=4)，仅看 4 盏 W4 排雷灯(bit0/1/3/4)
            inv_row = leased.cursor.execute(
                f"""
                SELECT
                    SUM(CASE WHEN (COALESCE(CAST(score_tier AS VARCHAR), '') = '{SCORE_TIER_FULL_4D}') <> (COALESCE(score_coverage_mask, 0) = 15) THEN 1 ELSE 0 END),
                    SUM(CASE WHEN COALESCE(CAST(safety_eval_status AS VARCHAR), '') = 'ALL_UNKNOWN' AND (score_safety IS NOT NULL OR composite_score IS NOT NULL) THEN 1 ELSE 0 END),
                    SUM(CASE WHEN (COALESCE(tech_risk_flags, 0) & (~COALESCE(tech_risk_valid_mask, 0) & 255)) <> 0 THEN 1 ELSE 0 END),
                    SUM(CASE WHEN (COALESCE(risk_flags, 0) & (~COALESCE(risk_valid_mask, 0) & 255)) <> 0 THEN 1 ELSE 0 END),
                    SUM(CASE WHEN {score_nan_expr} THEN 1 ELSE 0 END),
                    SUM(CASE WHEN (COALESCE(risk_valid_mask, 0) & 27) = 0
                                  AND (
                                      COALESCE(CAST(safety_eval_status AS VARCHAR), '') = '{SAFETY_EVAL_ALL_VERIFIED}'
                                      OR score_safety IS NOT NULL
                                      OR (COALESCE(score_coverage_mask, 0) & 2) <> 0
                                      OR COALESCE(CAST(score_tier AS VARCHAR), '') = '{SCORE_TIER_FULL_4D}'
                                  ) THEN 1 ELSE 0 END),
                    SUM(CASE WHEN COALESCE(CAST(score_tier AS VARCHAR), '') = '{SCORE_TIER_FULL_4D}'
                                  AND (composite_score IS NULL OR score_safety IS NULL OR score_flow IS NULL) THEN 1 ELSE 0 END),
                    SUM(CASE WHEN COALESCE(tech_risk_valid_mask, 0) = 0 AND score_safety_tech IS NOT NULL THEN 1 ELSE 0 END),
                    SUM(CASE WHEN (safety_eval_status IS NOT NULL AND CAST(safety_eval_status AS VARCHAR) NOT IN ({valid_safety_sql}))
                                  OR (score_tier IS NOT NULL AND CAST(score_tier AS VARCHAR) NOT IN ({valid_tier_sql})) THEN 1 ELSE 0 END)
                FROM {cs_src}
                WHERE trade_date BETWEEN ? AND ?
                """,
                [start_date, end_date],
            ).fetchone()
            (
                v_tier,
                v_allunk,
                v_tbit,
                v_fbit,
                v_nan,
                v_w4_base_only,
                v_full4d_null,
                v_tech_null,
                v_invalid_enum,
            ) = [int(x or 0) for x in inv_row]

            v_unfetched_stock_mask = 0
            if include_stock_domains is False:
                has_raw_pledge = _raw_domain_has_rows_in_window(
                    config.raw_root,
                    "chips/pledge_stat",
                    date_cols=("end_date",),
                    min_date=start_date - timedelta(days=PLEDGE_MAX_AGE_DAYS),
                    max_date=end_date,
                )
                has_raw_income = _raw_domain_has_rows_in_window(
                    config.raw_root,
                    "fundamentals/income",
                    date_cols=("f_ann_date", "ann_date"),
                    min_date=None,
                    max_date=end_date,
                )
                unfetched_bits = (0 if has_raw_pledge else 1) | (
                    0 if has_raw_income else 16
                )
                if unfetched_bits != 0:
                    v_unfetched_stock_mask = int(
                        leased.cursor.execute(
                            f"""
                            SELECT COUNT(*)
                            FROM {cs_src}
                            WHERE trade_date BETWEEN ? AND ?
                              AND (
                                  (COALESCE(risk_valid_mask, 0) & ?) <> 0
                                  OR COALESCE(CAST(safety_eval_status AS VARCHAR), '') = '{SAFETY_EVAL_ALL_VERIFIED}'
                              )
                            """,
                            [start_date, end_date, unfetched_bits],
                        ).fetchone()[0]
                        or 0
                    )

            g5_invariant_violations = (
                v_tier
                + v_allunk
                + v_tbit
                + v_fbit
                + v_nan
                + v_w4_base_only
                + v_full4d_null
                + v_tech_null
                + v_invalid_enum
                + v_unfetched_stock_mask
                + watch_pool_dirty_bits
            )
            if (g5_invariant_violations - watch_pool_dirty_bits) > 0:
                gate_failures.append(
                    f"[G5] 双榜/位图/W4诚实性不变量违规（tier_mask={v_tier}, all_unk={v_allunk}, "
                    f"tech_bit={v_tbit}, fund_bit={v_fbit}, nan_inf={v_nan}, "
                    f"w4_base_only={v_w4_base_only}, full4d_null={v_full4d_null}, "
                    f"tech_zero_nonnull={v_tech_null}, invalid_enum={v_invalid_enum}, "
                    f"unfetched_stock_mask={v_unfetched_stock_mask}）"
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
            gate_failures.append("[G6] 快照缺少 sector_daily_metrics")

    gate_details["gate3_bidirectional_keys"] = {
        "ok": (
            g3_diff_count == 0
            and g3_universe_violations == 0
            and g3_sw_pit_violations == 0
            and cs_rows > 0
        ),
        "diff_count": g3_diff_count,
        "universe_violations": g3_universe_violations,
        "sw_pit_violations": g3_sw_pit_violations,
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

    # R3-P0-03：无后续补日时直接复用 stage3_init_pipeline 在 _staging 原子校验产出的门禁报告，避免双遍扫描
    t_r0 = time.perf_counter()
    if catchup_end is None and init_res.quality_gate is not None:
        gate = init_res.quality_gate
    else:
        gate = _run_post_init_quality_gate(
            config=cfg,
            dsn=dsn,
            start_date=init_start,
            end_date=catchup_end or init_end,
            include_extended_waves=include_extended_waves,
            require_downstream_nonempty=False,
            ts_codes_subset=ts_codes,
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

        # R2-P2-19：直接消费 stage3_init_pipeline 在 _staging 原子校验产出的 quality_gate，消除双遍扫描耗时
        if res.quality_gate is not None:
            gate = res.quality_gate
        elif res.snapshot_seq is not None:
            gate = _run_post_init_quality_gate(
                config=self.config,
                dsn=self.dsn,
                start_date=start_date,
                end_date=end_date,
                include_extended_waves=include_extended_waves,
                require_downstream_nonempty=True,
                include_stock_domains=include_stock_domains,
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
