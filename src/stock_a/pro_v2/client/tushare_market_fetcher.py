"""Tushare Pro 2000 积分原生客户端底座与行情/指数/制度/名录/TDX 采集清洗器（接口 #1-#18）。"""

from __future__ import annotations

import os
import re
import uuid
from collections.abc import Callable, Iterable, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.parquet as pq
import tushare as ts
from tenacity import (
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_incrementing,
)

from stock_a.pro_v2.client.rate_limiter import (
    EXCHANGE_SHARDS,
    TokenBucketRateLimiter,
    should_split_response,
    split_date_range,
)
from stock_a.pro_v2.client.tushare_full_fields import (
    DAILY_BASIC_FULL_COLS,
    DAILY_FULL_COLS,
    DISCLOSURE_DATE_FULL_COLS,
    MARGIN_DETAIL_FULL_COLS,
    STK_LIMIT_FULL_COLS,
    STOCK_BASIC_FULL_COLS,
    TUSHARE_32_FULL_FIELD_TUPLES,
    get_full_fields,
)
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config, load_tushare_token
from stock_a.pro_v2.lake.raw_source_archive import RawSourceCaptureBuffer
from stock_a.pro_v2.lake.schemas import (
    TUSHARE_31_UNIT_SPECS,
    apply_unit_standardization,
    create_empty_polars_df,
    get_open_end_date_sentinel,
    sanitize_df,
)

# 规范证券代码正则：支持标准 6 位后缀、T 前缀 5-6 位退市码以及带/不带点号前缀码（与 normalize_ts_code 100% 同构）
_RE_SUFFIX_CODE = re.compile(r"^(?:T[0-9]{5,6}|[0-9]{6})\.(SH|SZ|BJ)$")
_RE_PREFIX_CODE = re.compile(r"^(SH|SZ|BJ)\.?(T[0-9]{5,6}|[0-9]{6})$")
_RE_PURE_6 = re.compile(r"^[0-9]{6}$")
_RE_NAMECHANGE_VALID_CODE = re.compile(
    r"(?i)^(?:[0-9]{6}\.(?:SH|SZ|BJ)|T[0-9]{5,6}\.(?:SH|SZ|BJ)|(?:SH|SZ|BJ)\.?(?:[0-9]{6}|T[0-9]{5,6}))$"
)
_RE_MARGIN_FALLBACK_STOCK_CODE = re.compile(
    r"^(?:T[0-9]{5,6}|(?:00|30|60|68|43|83|87|92)[0-9]{4})\.(?:SH|SZ|BJ)$"
)
_RE_ST_NAME = re.compile(r"(?i)^(?:\*?ST|S\*?ST|G\*?ST|PT)")
_RE_DELIST_PERIOD_NAME = re.compile(r"(?:退$|^退市)")
_RE_CONCEPT_MEMBER = re.compile(rb"^([012])#([0-9]{6})$")

_TDX_MARKET_SUFFIX: dict[bytes, str] = {b"0": "SZ", b"1": "SH", b"2": "BJ"}

# 通达信 infoharbor_block.dat 中挂在 #GN_ 前缀下的非题材概念板块排除集合
EXCLUDED_NON_CONCEPT_GN_IDS: frozenset[str] = frozenset(
    {"880501", "880502", "880515", "880516", "880524", "880529", "880634"}
)

# 32 接口实测全量字段常量（统一源自 tushare_full_fields，零裁剪留存默认 Y + 默认 N 全部字段）
STOCK_BASIC_FIELDS = ",".join(STOCK_BASIC_FULL_COLS)
DAILY_FIELDS = ",".join(DAILY_FULL_COLS)
DAILY_BASIC_FIELDS = ",".join(DAILY_BASIC_FULL_COLS)
STK_LIMIT_FIELDS = ",".join(STK_LIMIT_FULL_COLS)
MARGIN_DETAIL_FIELDS = ",".join(MARGIN_DETAIL_FULL_COLS)
NAMECHANGE_FIELDS = ",".join(TUSHARE_32_FULL_FIELD_TUPLES["namechange"])
DISCLOSURE_FIELDS = ",".join(DISCLOSURE_DATE_FULL_COLS)
SUSPEND_FIELDS = ",".join(TUSHARE_32_FULL_FIELD_TUPLES["suspend_d"])
TOP_INST_FIELDS = ",".join(TUSHARE_32_FULL_FIELD_TUPLES["top_inst"])
INDEX_MEMBER_FIELDS = ",".join(TUSHARE_32_FULL_FIELD_TUPLES["index_member_all"])


def normalize_ts_code(raw: str) -> str:
    """将前缀码、后缀码、6 位纯码或 T 前缀 7 位退市码统一标准化为后缀式 ts_code。"""
    text = (raw or "").strip().upper()
    if not text:
        raise ValueError("证券代码不能为空")
    if _RE_SUFFIX_CODE.fullmatch(text):
        return text
    prefix_match = _RE_PREFIX_CODE.fullmatch(text)
    if prefix_match:
        market = prefix_match.group(1)
        body = prefix_match.group(2)
        return f"{body}.{market}"
    if _RE_PURE_6.fullmatch(text):
        if text.startswith("6"):
            return f"{text}.SH"
        if text.startswith(("0", "3")):
            return f"{text}.SZ"
        if text.startswith(("4", "8", "92")):
            return f"{text}.BJ"
    raise ValueError(f"无法识别的证券代码格式：{raw}")


def format_ts_date(value: date | str) -> str:
    """将 date 或 ISO 字符串统一格式化为 Tushare 要求的 YYYYMMDD 字符串。"""
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    text = str(value).strip()
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return text.replace("-", "")
    if len(text) == 8 and text.isdigit():
        return text
    raise ValueError(f"非法日期参数：{value}")


def parse_date_expr(col_name: str) -> pl.Expr:
    """将 YYYYMMDD 或 YYYY-MM-DD 字符串安全解析为 Polars Date 列。"""
    cleaned = pl.col(col_name).cast(pl.String, strict=False).str.strip_chars()
    return pl.coalesce(
        [
            cleaned.str.to_date("%Y%m%d", strict=False),
            cleaned.str.to_date("%Y-%m-%d", strict=False),
        ]
    ).alias(col_name)


def parse_date_columns(
    df: pl.DataFrame, cols: Sequence[str], *, strict: bool = True
) -> pl.DataFrame:
    """批量将指定列解析为强类型 pl.Date（兼容已是 pl.Date 的列）。

    strict=True（默认）时，若非空非空串字符串无法解析为合法日期则立即抛 ValueError，
    严禁静默转 NULL 进而被误填为 9999-12-31 哨兵。
    """
    exprs: list[pl.Expr] = []
    checks: list[tuple[str, int]] = []
    for col in cols:
        if col not in df.columns:
            continue
        src_dtype = df.schema[col]
        if isinstance(src_dtype, pl.Date):
            continue
        if strict and df.height > 0:
            if isinstance(src_dtype, (pl.String, pl.Categorical)):
                cleaned = pl.col(col).cast(pl.String, strict=False).str.strip_chars()
                expected = int(
                    df.select((cleaned.is_not_null() & (cleaned != "")).sum()).item()
                )
            else:
                expected = int(df.select(pl.col(col).is_not_null().sum()).item())
            checks.append((col, expected))
        exprs.append(parse_date_expr(col))
    result = df.with_columns(exprs) if exprs else df
    for col, expected in checks:
        actual = int(result.select(pl.col(col).is_not_null().sum()).item())
        if actual < expected:
            raise ValueError(
                f"日期列 {col} 含无法解析的非法日期字符串（有效 {actual}/{expected}）"
            )
    return result


def atomic_write_parquet(
    df: pl.DataFrame,
    output_path: Path,
    *,
    compression: str = "zstd",
    row_group_size: int | None = None,
    retries: int = 4,
) -> Path:
    """通过同目录 .tmp.<uuid> + 退避 os.replace 原子写出 Parquet 文件（Windows 零锁污染）。"""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_name(f".{output_path.name}.tmp.{uuid.uuid4().hex}")
    try:
        table = df.to_arrow()
        pq.write_table(
            table,
            tmp_path,
            compression=compression,
            row_group_size=row_group_size,
        )
        retrying = Retrying(
            stop=stop_after_attempt(max(1, retries)),
            retry=retry_if_exception_type(PermissionError),
            wait=wait_incrementing(start=0.05, increment=0.05),
            reraise=True,
        )
        retrying(os.replace, tmp_path, output_path)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise
    return output_path


def _sanitize_raw_floats(df: pl.DataFrame) -> pl.DataFrame:
    """清洗任意原始表中的浮点 NaN/±Inf 为 None，保障全湖零 NaN/Inf 铁律。"""
    exprs: list[pl.Expr] = []
    for col, dtype in df.schema.items():
        if dtype in (pl.Float32, pl.Float64):
            c = pl.col(col).cast(pl.Float64, strict=False)
            exprs.append(
                pl.when(c.is_nan() | c.is_infinite()).then(None).otherwise(c).alias(col)
            )
    return df.with_columns(exprs) if exprs else df


_FIN_CONFLICT_PRESERVE_APIS: frozenset[str] = frozenset(
    {"income", "balancesheet", "cashflow"}
)


def _dedup_by_spec(df: pl.DataFrame, api_name: str) -> pl.DataFrame:
    """按 TUSHARE_31_UNIT_SPECS.dedup_keys 执行确定性去重（三张正式财报表保留同日数值冲突行防静默吞并）。"""
    if df.is_empty():
        return df
    if api_name in _FIN_CONFLICT_PRESERVE_APIS:
        return df.unique(maintain_order=True)
    spec = TUSHARE_31_UNIT_SPECS[api_name]
    keys = [k for k in spec.dedup_keys if k in df.columns]
    if not keys:
        return df
    return df.unique(subset=keys, keep="last", maintain_order=True)


def _concat_frames(frames: list[pl.DataFrame]) -> pl.DataFrame:
    """安全拼接多个 Polars DataFrame（兼容空列表与列顺序差异）。"""
    non_empty = [f for f in frames if not f.is_empty()]
    if not non_empty:
        return frames[0] if frames else pl.DataFrame()
    return pl.concat(non_empty, how="diagonal_relaxed")


class TushareProClient:
    """Tushare Pro 2000 积分原生调用封装（令牌桶限流 + 三态重试 + 零明文密钥泄露）。"""

    def __init__(
        self,
        *,
        config: ProV2Config | None = None,
        rate_limiter: TokenBucketRateLimiter | None = None,
        pro_api: Any | None = None,
        on_quota_exhausted: Callable[[str, str], None] | None = None,
        capture_raw_source: bool | None = None,
    ) -> None:
        self.config = config or load_pro_v2_config(validate_volume=False)
        default_ledger_path = (
            self.config.inbox_root / "_quota_ledger.json" if pro_api is None else None
        )
        self.rate_limiter = rate_limiter or TokenBucketRateLimiter(
            max_calls_per_minute=self.config.tushare.max_calls_per_minute,
            daily_quota_limit=self.config.tushare.daily_quota_limit,
            ledger_state_path=default_ledger_path,
            minute_cooldown_seconds=float(self.config.tushare.minute_cooldown_seconds),
        )
        self._pro_api = pro_api
        self.on_quota_exhausted = on_quota_exhausted
        should_capture = (
            (pro_api is None)
            if capture_raw_source is None
            else bool(capture_raw_source)
        )
        self._raw_capture: RawSourceCaptureBuffer | None = (
            RawSourceCaptureBuffer(self.config.raw_source_inbox_root)
            if should_capture
            else None
        )

    def flush_raw_source_buffer(self) -> list[Path]:
        """将内存中尚未刷盘的原始 Tushare 响应立即原子写出到 `_inbox/_raw_source/`。"""
        if self._raw_capture is None:
            return []
        return self._raw_capture.flush()

    def _get_api(self) -> Any:
        if self._pro_api is None:
            token = load_tushare_token(self.config.private_root)
            self._pro_api = ts.pro_api(token)
            if hasattr(self._pro_api, "_DataApi__timeout"):
                self._pro_api._DataApi__timeout = self.config.tushare.timeout_seconds
        return self._pro_api

    def query(
        self,
        api_name: str,
        *,
        fields: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> pl.DataFrame:
        """执行单次限流保护的 Tushare 原生接口调用并转为 Polars DataFrame（零损耗自动归档原始响应）。"""
        clean_params = {
            k: v for k, v in (params or {}).items() if v is not None and v != ""
        }

        def _invoke() -> Any:
            api = self._get_api()
            if fields:
                return api.query(api_name, fields=fields, **clean_params)
            return api.query(api_name, **clean_params)

        pdf = self.rate_limiter.execute_with_retry(
            api_name,
            _invoke,
            on_quota_exhausted=self.on_quota_exhausted,
        )
        if pdf is None:
            return pl.DataFrame()
        if isinstance(pdf, pl.DataFrame):
            raw_df = pdf
        elif len(pdf) == 0:
            raw_df = pl.DataFrame({str(c): [] for c in pdf.columns})
        else:
            raw_df = pl.from_pandas(pdf)
        if self._raw_capture is not None and not raw_df.is_empty():
            self._raw_capture.capture(api_name, raw_df)
        return raw_df

    def query_paginated_safe(
        self,
        api_name: str,
        *,
        fields: str | None = None,
        params: dict[str, Any] | None = None,
        row_limit: int | None = None,
        page_size: int | None = None,
        max_pages: int = 30,
        initial_df: pl.DataFrame | None = None,
    ) -> pl.DataFrame:
        """带 >=90% 触顶自动 offset/limit 分页与防丢数/防死循环/首查键包含核验的安全查询器。"""
        limit = row_limit or TUSHARE_31_UNIT_SPECS[api_name].row_limit
        base_params = dict(params or {})
        first = (
            initial_df
            if initial_df is not None
            else self.query(api_name, fields=fields, params=base_params)
        )
        if not should_split_response(first.height, limit):
            return first

        step = page_size or max(500, int(limit * 0.7))
        frames: list[pl.DataFrame] = []
        offset = 0
        seen_fingerprints: set[tuple[int, str, str, str]] = set()
        completed_naturally = False
        for _ in range(max_pages):
            req = dict(base_params)
            req["offset"] = offset
            req["limit"] = step
            page = self.query(api_name, fields=fields, params=req)
            if page.is_empty():
                if not frames:
                    raise RuntimeError(
                        f"{api_name} 首查返回 {first.height} 行但分页第 1 页为空，疑似接口不支持 offset 或静默丢数"
                    )
                completed_naturally = True
                break
            head_sig = str(page.row(0))
            mid_sig = str(page.row(page.height // 2))
            tail_sig = str(page.row(-1))
            fingerprint = (page.height, head_sig, mid_sig, tail_sig)
            if fingerprint in seen_fingerprints:
                raise RuntimeError(
                    f"{api_name} 分页返回重复页（offset={offset}，疑似服务端忽略 offset），中断防死循环"
                )
            seen_fingerprints.add(fingerprint)
            frames.append(page)
            if page.height < step:
                completed_naturally = True
                break
            offset += step
        if not completed_naturally:
            raise RuntimeError(
                f"{api_name} 分页超出最大页数上限 {max_pages}（step={step}），中止防配额失控"
            )
        merged = _concat_frames(frames)
        if merged.height < first.height:
            raise RuntimeError(
                f"{api_name} 分页合并后仅 {merged.height} 行，少于首查 {first.height} 行，拒绝静默丢数"
            )
        spec = TUSHARE_31_UNIT_SPECS[api_name]
        # 将清洗后 dedup_keys 逆映射回原始返回列名（如 trade_date->cal_date, pit_ann_date->f_ann_date/ann_date），
        # 避免因列名尚未清洗导致分页丢键校验退化；若含清洗后才派生的序号键（row_seq/seq_no），回退全量公共列核验
        rev_rename = {new_c: old_c for old_c, new_c in spec.rename_cols.items()}
        check_keys: list[str] = []
        had_derived_missing = False
        for k in spec.dedup_keys:
            if k in first.columns and k in merged.columns:
                if k not in check_keys:
                    check_keys.append(k)
            elif (
                k in rev_rename
                and rev_rename[k] in first.columns
                and rev_rename[k] in merged.columns
            ):
                rk = rev_rename[k]
                if rk not in check_keys:
                    check_keys.append(rk)
            elif k == "pit_ann_date":
                mapped_pit = [
                    c
                    for c in ("f_ann_date", "ann_date")
                    if c in first.columns and c in merged.columns
                ]
                if mapped_pit:
                    for mc in mapped_pit:
                        if mc not in check_keys:
                            check_keys.append(mc)
                else:
                    had_derived_missing = True
            else:
                had_derived_missing = True
        if had_derived_missing or not check_keys:
            common_cols = [c for c in first.columns if c in merged.columns]
            if common_cols:
                check_keys = common_cols
        if check_keys and not first.is_empty():
            first_keys = first.select(check_keys).unique()
            merged_keys = merged.select(check_keys).unique()
            missing_keys = first_keys.join(
                merged_keys, on=check_keys, how="anti", nulls_equal=True
            )
            if not missing_keys.is_empty():
                sample = missing_keys.head(3).to_dicts()
                raise RuntimeError(
                    f"{api_name} 分页合并结果缺失首查业务键（疑似 offset 排序不稳定导致丢旧增新）：{sample}"
                )
        return merged

    def query_date_range_safe(
        self,
        api_name: str,
        start_date: date,
        end_date: date,
        *,
        fields: str | None = None,
        extra_params: dict[str, Any] | None = None,
        row_limit: int | None = None,
    ) -> pl.DataFrame:
        """带 >=90% 行数防截断二分拆片与单日触顶安全分页兜底的日期区间拉取器。"""
        limit = row_limit or TUSHARE_31_UNIT_SPECS[api_name].row_limit
        queue: list[tuple[date, date]] = [(start_date, end_date)]
        frames: list[pl.DataFrame] = []
        while queue:
            s_dt, e_dt = queue.pop(0)
            req = dict(extra_params or {})
            req["start_date"] = format_ts_date(s_dt)
            req["end_date"] = format_ts_date(e_dt)
            part = self.query(api_name, fields=fields, params=req)
            if should_split_response(part.height, limit):
                if s_dt < e_dt:
                    queue = split_date_range(s_dt, e_dt) + queue
                    continue
                # 单日仍触顶：传入首查 part 直接走安全 offset/limit 分页，免重复首查
                part = self.query_paginated_safe(
                    api_name,
                    fields=fields,
                    params=req,
                    row_limit=limit,
                    initial_df=part,
                )
            frames.append(part)
        return _concat_frames(frames)


def build_security_alias_map_df(
    stock_basic_df: pl.DataFrame,
    namechange_df: pl.DataFrame | None = None,
    static_aliases: Sequence[dict[str, Any]] = (),
) -> pl.DataFrame:
    """基于 stock_basic、namechange 与可选静态映射诚实构建 dims/security_alias_map（独立纯函数）。

    防前视红线（域 1 P1-01）：对已在 namechange 中具真实历史更名记录的标的，
    PRIMARY_IDENTITY 主标识行不携带 stock_basic 终态 name（alias_name 置空），
    避免将未来更名/ST 名称倒签为 effective_start=list_date 造成历史查看日前视泄漏。
    """
    rows: list[dict[str, Any]] = []
    open_end_sentinel = get_open_end_date_sentinel()
    nc_codes: set[str] = set()
    if (
        namechange_df is not None
        and not namechange_df.is_empty()
        and "ts_code" in namechange_df.columns
    ):
        nc_codes = {
            str(c)
            for c in namechange_df["ts_code"]
            .cast(pl.String)
            .drop_nulls()
            .unique()
            .to_list()
            if str(c).strip()
        }
    if not stock_basic_df.is_empty():
        for rec in stock_basic_df.select(
            ["ts_code", "symbol", "name", "list_status", "list_date", "delist_date"]
        ).iter_rows(named=True):
            ts_code = str(rec["ts_code"])
            kind = (
                "DELISTED_LEGACY_CODE"
                if ts_code.startswith("T")
                else (
                    "BSE_920_CODE"
                    if ts_code.endswith(".BJ") and ts_code.startswith("920")
                    else "PRIMARY_IDENTITY"
                )
            )
            # 已有 namechange 历史区间记录时，主标识行仅保留代码标识，绝不倒签终态 name
            primary_alias_name = "" if ts_code in nc_codes else str(rec["name"] or "")
            rows.append(
                {
                    "canonical_security_id": f"CN:{ts_code}",
                    "ts_code": ts_code,
                    "alias_code": str(rec["symbol"] or ts_code.split(".")[0]),
                    "alias_name": primary_alias_name,
                    "effective_start": rec["list_date"],
                    "effective_end": rec["delist_date"] or open_end_sentinel,
                    "relation_kind": kind,
                    "ann_date": None,
                }
            )
    if namechange_df is not None and not namechange_df.is_empty():
        has_nc_ann = "ann_date" in namechange_df.columns
        nc_sel_cols = ["ts_code", "name", "start_date", "end_date"] + (
            ["ann_date"] if has_nc_ann else []
        )
        for rec in namechange_df.select(nc_sel_cols).iter_rows(named=True):
            ts_code = str(rec["ts_code"])
            rows.append(
                {
                    "canonical_security_id": f"CN:{ts_code}",
                    "ts_code": ts_code,
                    "alias_code": ts_code.split(".")[0],
                    "alias_name": str(rec["name"] or ""),
                    "effective_start": rec["start_date"],
                    "effective_end": rec["end_date"] or open_end_sentinel,
                    "relation_kind": "HISTORICAL_NAME",
                    "ann_date": rec.get("ann_date") if has_nc_ann else None,
                }
            )
    for item in static_aliases:
        row_item = dict(item)
        row_item.setdefault("ann_date", None)
        rows.append(row_item)
    if not rows:
        return create_empty_polars_df("dims/security_alias_map")
    df = pl.DataFrame(rows)
    df = df.unique(
        subset=[
            "ts_code",
            "alias_code",
            "alias_name",
            "effective_start",
            "relation_kind",
            "ann_date",
        ],
        keep="last",
        maintain_order=True,
    )
    return sanitize_df(df, "dims/security_alias_map").sort(
        ["ts_code", "effective_start"]
    )


class TushareMarketFetcher:
    """Tushare Pro 2000 积分行情/指数/制度/名录/TDX 采集清洗器（覆盖接口 #1-#18）。"""

    def __init__(self, client: TushareProClient) -> None:
        self.client = client
        self.config = client.config

    # ---------- #1 trade_cal ----------
    def fetch_trade_cal(
        self, start_date: date, end_date: date, *, exchange: str = "SSE"
    ) -> pl.DataFrame:
        """拉取官方交易日历，重命名 cal_date -> trade_date 并标准化。"""
        frames: list[pl.DataFrame] = []
        for year in range(start_date.year, end_date.year + 1):
            y_start = max(start_date, date(year, 1, 1))
            y_end = min(end_date, date(year, 12, 31))
            df = self.client.query_date_range_safe(
                "trade_cal",
                y_start,
                y_end,
                extra_params={"exchange": exchange},
            )
            frames.append(df)
        merged = _concat_frames(frames)
        if merged.is_empty():
            return create_empty_polars_df("dims/trade_cal")
        merged = apply_unit_standardization(merged, "trade_cal")
        merged = parse_date_columns(merged, ("trade_date", "pretrade_date"))
        merged = _dedup_by_spec(merged, "trade_cal")
        return sanitize_df(merged, "dims/trade_cal").sort("trade_date")

    # ---------- #32 hk_tradecal ----------
    def fetch_hk_trade_cal(self, start_date: date, end_date: date) -> pl.DataFrame:
        """拉取港股官方交易日历（独立接口 hk_tradecal，单次上限 2,000 行，cal_date -> trade_date）。"""
        frames: list[pl.DataFrame] = []
        cursor = start_date
        while cursor <= end_date:
            # 单次上限 2,000 行，按不超过 1,500 自然日分段请求确保安全留有余量
            chunk_end = min(end_date, cursor + timedelta(days=1499))
            df = self.client.query_date_range_safe(
                "hk_tradecal",
                cursor,
                chunk_end,
                fields=get_full_fields("hk_tradecal"),
            )
            if not df.is_empty():
                frames.append(df)
            cursor = chunk_end + timedelta(days=1)
        merged = _concat_frames(frames)
        if merged.is_empty():
            return create_empty_polars_df("dims/trade_cal")
        merged = apply_unit_standardization(merged, "hk_tradecal")
        merged = parse_date_columns(merged, ("trade_date", "pretrade_date"))
        merged = merged.with_columns(pl.lit("HKEX").alias("exchange"))
        merged = _dedup_by_spec(merged, "hk_tradecal")
        return sanitize_df(merged, "dims/trade_cal").sort("trade_date")

    # ---------- #2 stock_basic & dims/security_alias_map ----------
    def fetch_stock_basic(self) -> pl.DataFrame:
        """按 SSE/SZSE/BSE × L/D/P 分拉合并名录（带 >=90% 触顶自动分页保护），显式传全量 fields，兼容 T 前缀退市码。"""
        frames: list[pl.DataFrame] = []
        for exchange in EXCHANGE_SHARDS:
            for list_status in ("L", "D", "P"):
                df = self.client.query_paginated_safe(
                    "stock_basic",
                    fields=get_full_fields("stock_basic"),
                    params={"exchange": exchange, "list_status": list_status},
                )
                if not df.is_empty():
                    frames.append(df)
        merged = _concat_frames(frames)
        if merged.is_empty():
            return create_empty_polars_df("dims/stock_basic")
        merged = apply_unit_standardization(merged, "stock_basic")
        merged = merged.with_columns(
            pl.col("ts_code")
            .cast(pl.String)
            .map_elements(normalize_ts_code, return_dtype=pl.String)
            .alias("ts_code")
        )
        merged = merged.with_columns(
            pl.col("ts_code").str.ends_with(".BJ").alias("is_bj")
        )
        merged = parse_date_columns(merged, ("list_date", "delist_date"))
        merged = _dedup_by_spec(merged, "stock_basic")
        return sanitize_df(merged, "dims/stock_basic").sort("ts_code")

    def build_security_alias_map(
        self,
        stock_basic_df: pl.DataFrame,
        namechange_df: pl.DataFrame | None = None,
        static_aliases: Sequence[dict[str, Any]] = (),
    ) -> pl.DataFrame:
        """基于 stock_basic、namechange 与可选静态映射诚实构建 dims/security_alias_map。"""
        return build_security_alias_map_df(
            stock_basic_df,
            namechange_df=namechange_df,
            static_aliases=static_aliases,
        )

    # ---------- #3 namechange ----------
    def fetch_namechange(
        self,
        *,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取更名历史，裁剪同日重叠为严格左闭右开区间，分离 is_st 与 is_delisting_period。"""
        if ts_code is not None:
            params: dict[str, Any] = {"ts_code": normalize_ts_code(ts_code)}
            if start_date is not None:
                params["start_date"] = format_ts_date(start_date)
            if end_date is not None:
                params["end_date"] = format_ts_date(end_date)
            raw = self.client.query_paginated_safe(
                "namechange", fields=get_full_fields("namechange"), params=params
            )
        elif start_date is not None and end_date is not None:
            raw = self.client.query_date_range_safe(
                "namechange",
                start_date,
                end_date,
                fields=get_full_fields("namechange"),
            )
        else:
            raw = self.client.query_paginated_safe(
                "namechange", fields=get_full_fields("namechange")
            )
        return self.clean_namechange(raw)

    @staticmethod
    def clean_namechange(raw: pl.DataFrame) -> pl.DataFrame:
        """清洗更名记录：标准化代码、校验坏区间、去重、按闭区间裁剪至 next_start-1d 并判 ST/退市整理。"""
        if raw.is_empty():
            return create_empty_polars_df("dims/namechange")
        df = apply_unit_standardization(raw, "namechange")
        df = parse_date_columns(df, ("start_date", "end_date", "ann_date"))
        if (
            int(
                df.select(
                    (pl.col("ts_code").is_null() | pl.col("start_date").is_null()).sum()
                ).item()
            )
            > 0
        ):
            raise ValueError("namechange 存在缺失 ts_code 或 start_date 的非法记录")
        if "end_date" in df.columns:
            bad_span = df.filter(
                pl.col("end_date").is_not_null()
                & (pl.col("end_date") < pl.col("start_date"))
            )
            if not bad_span.is_empty():
                raise ValueError(
                    f"namechange 存在 end_date < start_date 非法区间：{bad_span.head(3).to_dicts()}"
                )
        # 过滤上游全市场 namechange 混入的非标准早期特殊代码（如 X19363.SH），完整保留 6 位码及 T 前缀 5-6 位退市码
        df = df.filter(
            pl.col("ts_code")
            .cast(pl.String)
            .str.strip_chars()
            .str.contains(_RE_NAMECHANGE_VALID_CODE.pattern)
        )
        if df.is_empty():
            return create_empty_polars_df("dims/namechange")
        df = df.with_columns(
            pl.col("ts_code")
            .cast(pl.String)
            .map_elements(normalize_ts_code, return_dtype=pl.String)
            .alias("ts_code")
        )
        # 同 (ts_code, start_date, ann_date) 去重前按全量内容列稳定排序，彻底消除输入行序依赖
        dedup_sort_cols = [
            c
            for c in (
                "ts_code",
                "start_date",
                "ann_date",
                "end_date",
                "name",
                "change_reason",
            )
            if c in df.columns
        ]
        df = (
            df.sort(dedup_sort_cols, nulls_last=False)
            .unique(
                subset=["ts_code", "start_date", "ann_date"],
                keep="last",
                maintain_order=True,
            )
            .sort(["ts_code", "start_date", "ann_date"], nulls_last=True)
        )
        # 仅允许明确非晚公告（ann_date IS NOT NULL 且 ann_date <= start_date）的后继记录参与闭区间裁剪，
        # 避免晚公告或缺公告证据记录提前截断旧记录 end_date，导致历史日 PIT 空洞或错误展示未证新名
        non_late_starts = (
            df.filter(
                pl.col("ann_date").is_not_null()
                & (pl.col("ann_date") <= pl.col("start_date"))
            )
            .select(["ts_code", pl.col("start_date").alias("_next_start")])
            .unique()
            .sort(["ts_code", "_next_start"])
        )
        df = (
            df.with_columns(
                pl.col("start_date").dt.offset_by("1d").alias("_cur_plus_1d")
            )
            .sort(["ts_code", "_cur_plus_1d", "ann_date"], nulls_last=True)
            .join_asof(
                non_late_starts,
                left_on="_cur_plus_1d",
                right_on="_next_start",
                by="ts_code",
                strategy="forward",
                check_sortedness=False,
            )
            .drop("_cur_plus_1d")
        )
        prev_day_of_next = pl.col("_next_start").dt.offset_by("-1d")
        open_end_sentinel = get_open_end_date_sentinel()
        clipped_end = (
            pl.when(pl.col("_next_start").is_not_null())
            .then(
                pl.when(
                    pl.col("end_date").is_null()
                    | (pl.col("end_date") >= pl.col("_next_start"))
                )
                .then(prev_day_of_next)
                .otherwise(pl.col("end_date"))
            )
            .otherwise(pl.col("end_date").fill_null(open_end_sentinel))
        )
        name_str = pl.col("name").cast(pl.String, strict=False).fill_null("")
        df = df.with_columns(
            [
                clipped_end.alias("end_date"),
                name_str.str.contains(_RE_ST_NAME.pattern).alias("is_st"),
                name_str.str.contains(_RE_DELIST_PERIOD_NAME.pattern).alias(
                    "is_delisting_period"
                ),
            ]
        ).drop("_next_start")
        return sanitize_df(df, "dims/namechange").sort(
            ["ts_code", "start_date", "ann_date"], nulls_last=True
        )

    # ---------- #4 disclosure_date ----------
    def fetch_disclosure_date(
        self,
        *,
        end_date: date | None = None,
        ann_date: date | None = None,
        ts_code: str | None = None,
    ) -> pl.DataFrame:
        """拉取财报预计/实际披露日历（含 modify_date）。"""
        params: dict[str, Any] = {}
        if end_date is not None:
            params["end_date"] = format_ts_date(end_date)
        if ann_date is not None:
            params["ann_date"] = format_ts_date(ann_date)
        if ts_code is not None:
            params["ts_code"] = normalize_ts_code(ts_code)
        df = self.client.query_paginated_safe(
            "disclosure_date",
            fields=get_full_fields("disclosure_date"),
            params=params,
        )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "disclosure_date")
        df = parse_date_columns(
            df, ("ann_date", "end_date", "pre_date", "actual_date", "modify_date")
        )
        return _sanitize_raw_floats(_dedup_by_spec(df, "disclosure_date"))

    # ---------- #5 daily ----------
    def fetch_daily(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取未复权日线行情（vol*100 转股, amount*1000 转元, pct_chg/100 转小数）。"""
        if trade_date is not None:
            td_str = format_ts_date(trade_date)
            limit = TUSHARE_31_UNIT_SPECS["daily"].row_limit
            daily_fields = get_full_fields("daily")
            df = self.client.query(
                "daily", fields=daily_fields, params={"trade_date": td_str}
            )
            if df.height >= 5700 or should_split_response(df.height, limit):
                # 逼近单次上限时优先按 offset/limit 安全分页恢复（复用首查），避免硬崩丢数
                df = self.client.query_paginated_safe(
                    "daily",
                    fields=daily_fields,
                    params={"trade_date": td_str},
                    row_limit=min(limit, 6000),
                    page_size=4000,
                    initial_df=df,
                )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "daily",
                start_date,
                end_date,
                fields=get_full_fields("daily"),
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        else:
            raise ValueError(
                "fetch_daily 须提供 trade_date 或 (ts_code, start_date, end_date)"
            )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "daily")
        df = parse_date_columns(df, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "daily"))

    # ---------- #6 adj_factor ----------
    def fetch_adj_factor(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取官方复权因子。"""
        if trade_date is not None:
            df = self.client.query_paginated_safe(
                "adj_factor", params={"trade_date": format_ts_date(trade_date)}
            )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "adj_factor",
                start_date,
                end_date,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        else:
            raise ValueError(
                "fetch_adj_factor 须提供 trade_date 或 (ts_code, start_date, end_date)"
            )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "adj_factor")
        df = parse_date_columns(df, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "adj_factor"))

    # ---------- #7 daily_basic ----------
    def fetch_daily_basic(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取每日估值/市值/换手指标（万股->股, 万元->元, 百分比->小数）。"""
        db_fields = get_full_fields("daily_basic")
        if trade_date is not None:
            df = self.client.query_paginated_safe(
                "daily_basic",
                fields=db_fields,
                params={"trade_date": format_ts_date(trade_date)},
            )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "daily_basic",
                start_date,
                end_date,
                fields=db_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        else:
            raise ValueError(
                "fetch_daily_basic 须提供 trade_date 或 (ts_code, start_date, end_date)"
            )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "daily_basic")
        df = parse_date_columns(df, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "daily_basic"))

    # ---------- #8 index_daily ----------
    def fetch_index_daily(
        self,
        start_date: date,
        end_date: date,
        *,
        index_codes: Sequence[str] | None = None,
    ) -> pl.DataFrame:
        """拉取核心参考指数日线（默认按配置合同 8 大核心指数逐一拉齐）。"""
        codes = tuple(index_codes or self.config.core_index_codes)
        frames: list[pl.DataFrame] = []
        for idx_code in codes:
            df = self.client.query_date_range_safe(
                "index_daily",
                start_date,
                end_date,
                extra_params={"ts_code": normalize_ts_code(idx_code)},
            )
            if not df.is_empty():
                frames.append(df)
        merged = _concat_frames(frames)
        if merged.is_empty():
            return merged
        merged = apply_unit_standardization(merged, "index_daily")
        merged = parse_date_columns(merged, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(merged, "index_daily"))

    # ---------- #9 stk_limit ----------
    def fetch_stk_limit(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取权威涨跌停价（显式传含 pre_close 的 fields；单日逼近 >=90% 上限自动 offset 分页防截断）。"""
        limit = TUSHARE_31_UNIT_SPECS["stk_limit"].row_limit
        sl_fields = get_full_fields("stk_limit")
        if trade_date is not None:
            td_str = format_ts_date(trade_date)
            df = self.client.query_paginated_safe(
                "stk_limit",
                fields=sl_fields,
                params={"trade_date": td_str},
                row_limit=limit,
                page_size=4000,
            )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "stk_limit",
                start_date,
                end_date,
                fields=sl_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
                row_limit=limit,
            )
        else:
            raise ValueError(
                "fetch_stk_limit 须提供 trade_date 或 (ts_code, start_date, end_date)"
            )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "stk_limit")
        df = parse_date_columns(df, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "stk_limit"))

    # ---------- #10 suspend_d ----------
    def fetch_suspend_d(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取停复牌公告记录（保留 suspend_type IN ('S','R') 与 suspend_timing）。"""
        susp_fields = get_full_fields("suspend_d")
        if trade_date is not None:
            df = self.client.query_paginated_safe(
                "suspend_d",
                fields=susp_fields,
                params={"trade_date": format_ts_date(trade_date)},
            )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "suspend_d",
                start_date,
                end_date,
                fields=susp_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        elif start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "suspend_d",
                start_date,
                end_date,
                fields=susp_fields,
            )
        else:
            raise ValueError(
                "fetch_suspend_d 须提供 trade_date 或 (start_date, end_date)"
            )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "suspend_d")
        df = parse_date_columns(df, ("trade_date",))
        if "suspend_type" in df.columns:
            df = df.filter(pl.col("suspend_type").is_in(["S", "R"]))
        return _sanitize_raw_floats(_dedup_by_spec(df, "suspend_d"))

    # ---------- #11 moneyflow ----------
    def fetch_moneyflow(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取个股资金流向（手->股, 万元->元）。"""
        if trade_date is not None:
            df = self.client.query_paginated_safe(
                "moneyflow", params={"trade_date": format_ts_date(trade_date)}
            )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "moneyflow",
                start_date,
                end_date,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        else:
            raise ValueError(
                "fetch_moneyflow 须提供 trade_date 或 (ts_code, start_date, end_date)"
            )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "moneyflow")
        df = parse_date_columns(df, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "moneyflow"))

    # ---------- #12 moneyflow_hsgt ----------
    def fetch_moneyflow_hsgt(self, start_date: date, end_date: date) -> pl.DataFrame:
        """按 180 天分片拉取沪深港通北向资金（字符串空串强转 Float64，保 300 行上限不截断）。"""
        frames: list[pl.DataFrame] = []
        cursor = start_date
        while cursor <= end_date:
            chunk_end = min(end_date, cursor + timedelta(days=179))
            part = self.client.query_date_range_safe(
                "moneyflow_hsgt", cursor, chunk_end
            )
            if not part.is_empty():
                frames.append(part)
            cursor = chunk_end + timedelta(days=1)
        merged = _concat_frames(frames)
        if merged.is_empty():
            return merged
        merged = apply_unit_standardization(merged, "moneyflow_hsgt")
        merged = parse_date_columns(merged, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(merged, "moneyflow_hsgt")).sort(
            "trade_date"
        )

    # ---------- #13 margin ----------
    def fetch_margin(
        self,
        *,
        trade_date: date | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> pl.DataFrame:
        """拉取全市场融资融券汇总（保留 exchange_id 供温度计过滤 SSE/SZSE）。"""
        if trade_date is not None:
            df = self.client.query_paginated_safe(
                "margin", params={"trade_date": format_ts_date(trade_date)}
            )
        elif start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe("margin", start_date, end_date)
        else:
            raise ValueError("fetch_margin 须提供 trade_date 或 (start_date, end_date)")
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "margin")
        df = parse_date_columns(df, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "margin"))

    # ---------- #14 margin_detail ----------
    def fetch_margin_detail(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        valid_stock_codes: Iterable[str] | None = None,
    ) -> pl.DataFrame:
        """拉取两融个股明细；默认强制半连接 stock_basic 剔除 ETF/基金（未传参时自动读取本地 stock_basic 或按股票号段过滤）。"""
        md_fields = get_full_fields("margin_detail")
        if trade_date is not None:
            df = self.client.query_paginated_safe(
                "margin_detail",
                fields=md_fields,
                params={"trade_date": format_ts_date(trade_date)},
            )
        elif ts_code is not None and start_date is not None and end_date is not None:
            df = self.client.query_date_range_safe(
                "margin_detail",
                start_date,
                end_date,
                fields=md_fields,
                extra_params={"ts_code": normalize_ts_code(ts_code)},
            )
        else:
            raise ValueError(
                "fetch_margin_detail 须提供 trade_date 或 (ts_code, start_date, end_date)"
            )
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "margin_detail")
        df = parse_date_columns(df, ("trade_date",))
        allowed: set[str] | None = None
        if valid_stock_codes is not None:
            allowed = {normalize_ts_code(c) for c in valid_stock_codes}
        else:
            sb_path = self.config.raw_root / "stock_basic.parquet"
            if sb_path.is_file():
                sb_df = pl.read_parquet(sb_path, columns=["ts_code"])
                allowed = {
                    normalize_ts_code(c)
                    for c in sb_df["ts_code"].cast(pl.String).drop_nulls().to_list()
                }
        if allowed is not None:
            df = df.filter(pl.col("ts_code").is_in(sorted(allowed)))
        else:
            # 无 stock_basic 兜底时按 A 股合法号段（含 T 前缀 5-6 位退市码）剔除 ETF/LOF/基金（51/56/58/15/16/18 开头）
            df = df.filter(
                pl.col("ts_code")
                .cast(pl.String)
                .str.contains(_RE_MARGIN_FALLBACK_STOCK_CODE.pattern)
            )
        return _sanitize_raw_floats(_dedup_by_spec(df, "margin_detail"))

    # ---------- #15 top_list ----------
    def fetch_top_list(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
    ) -> pl.DataFrame:
        """拉取龙虎榜每日明细（百分数列转小数，金额原单位为元）。"""
        params: dict[str, Any] = {}
        if trade_date is not None:
            params["trade_date"] = format_ts_date(trade_date)
        if ts_code is not None:
            params["ts_code"] = normalize_ts_code(ts_code)
        if not params:
            raise ValueError("fetch_top_list 须至少提供 trade_date 或 ts_code")
        df = self.client.query_paginated_safe("top_list", params=params)
        if df.is_empty():
            return df
        df = apply_unit_standardization(df, "top_list")
        df = parse_date_columns(df, ("trade_date",))
        return _sanitize_raw_floats(_dedup_by_spec(df, "top_list"))

    # ---------- #16 top_inst ----------
    def fetch_top_inst(
        self,
        *,
        trade_date: date | None = None,
        ts_code: str | None = None,
    ) -> pl.DataFrame:
        """100% Tushare 原生拉取龙虎榜机构明细，标 board_span (1D/3D/MULTI_DAY/UNKNOWN) 并附 seq_no 完整保留多条机构专用。"""
        params: dict[str, Any] = {}
        if trade_date is not None:
            params["trade_date"] = format_ts_date(trade_date)
        if ts_code is not None:
            params["ts_code"] = normalize_ts_code(ts_code)
        if not params:
            raise ValueError("fetch_top_inst 须至少提供 trade_date 或 ts_code")
        df = self.client.query_paginated_safe(
            "top_inst", fields=get_full_fields("top_inst"), params=params
        )
        return self.clean_top_inst(df)

    @staticmethod
    def clean_top_inst(raw: pl.DataFrame) -> pl.DataFrame:
        """标准化 top_inst：区分 1D/3D/MULTI_DAY/UNKNOWN 榜并为同 (ts_code, trade_date, reason, side) 赋予递增 seq_no。"""
        if raw.is_empty():
            return raw
        req_cols = ("ts_code", "trade_date", "reason", "side")
        missing_cols = [c for c in req_cols if c not in raw.columns]
        if missing_cols:
            raise ValueError(f"top_inst 缺少必需列：{missing_cols}")
        df = apply_unit_standardization(raw, "top_inst")
        df = parse_date_columns(df, ("trade_date",))
        side_str = pl.col("side").cast(pl.String, strict=False).str.strip_chars()
        bad_side = df.filter(side_str.is_null() | (side_str == ""))
        if not bad_side.is_empty():
            raise ValueError(
                f"top_inst 存在缺失或空 side 字段的非法记录（禁止静默置空）：{bad_side.height} 行"
            )
        reason_str = (
            pl.col("reason")
            .cast(pl.String, strict=False)
            .fill_null("")
            .str.strip_chars()
        )
        # 先识别非 3 日的其他连续多日榜（如 2D/4D/5D/10D/13D），排除自然日期与“前五个交易日”等背景描述
        is_other_multi = reason_str.str.contains(
            r"连续\s*(?:[24-9]|[1-9][0-9]+|[二两四五六七八九十百]+)\s*个?\s*(?:交易日|日|天)"
            r"|(?:^|[^0-9月\-/前])(?:[24-9]|[1-9][0-9]+)\s*个?\s*(?:交易日|日|天)"
            r"|(?:^|[^前])(?:[二两四五六七八九十百]+\s*(?:[一二三四五六七八九])?\s*个?\s*(?:交易日|日|天))"
        )
        is_3d_exact = reason_str.str.contains(
            r"连续\s*(?:三个|3个?)\s*交易日|连续\s*(?:三|3)\s*[日天]"
            r"|(?:^|[^0-9月\-/一二两四五六七八九十百])(?:三个|3个?)\s*交易日"
            r"|(?:^|[^0-9月\-/一二两四五六七八九十百])(?:三|3)\s*[日天]"
        )
        is_empty_reason = reason_str == ""
        df = df.with_columns(
            [
                pl.when(is_empty_reason)
                .then(pl.lit("UNKNOWN"))
                .when(is_3d_exact)
                .then(pl.lit("3D"))
                .when(is_other_multi)
                .then(pl.lit("MULTI_DAY"))
                .otherwise(pl.lit("1D"))
                .alias("board_span"),
                side_str.alias("side"),
            ]
        )
        # 生成 seq_no 前先执行确定性排序，消除同日重拉行序抖动
        sort_cols = [
            c
            for c in (
                "ts_code",
                "trade_date",
                "reason",
                "side",
                "exalter",
                "buy",
                "sell",
                "net_buy",
            )
            if c in df.columns
        ]
        df = df.sort(sort_cols, nulls_last=True)
        df = df.with_columns(
            (
                pl.int_range(pl.len()).over(["ts_code", "trade_date", "reason", "side"])
                + 1
            )
            .cast(pl.Int32)
            .alias("seq_no")
        )
        return _sanitize_raw_floats(_dedup_by_spec(df, "top_inst"))

    @staticmethod
    def aggregate_top_inst_net_buy_1d(cleaned_df: pl.DataFrame) -> pl.DataFrame:
        """按 TDD §2.2 #16 合同汇总 1D 机构净买：仅取 board_span='1D' 且 exalter=='机构专用'，按 5 键（剔 side）去重后求和。"""
        empty_schema = {
            "ts_code": pl.String,
            "trade_date": pl.Date,
            "inst_buy_1d": pl.Float64,
            "inst_sell_1d": pl.Float64,
            "inst_net_buy_1d": pl.Float64,
            "inst_seat_count_1d": pl.Int32,
        }
        if cleaned_df.is_empty():
            return pl.DataFrame(schema=empty_schema)
        if "exalter" not in cleaned_df.columns:
            raise ValueError("aggregate_top_inst_net_buy_1d 缺少 exalter 席位列")
        only_1d_inst = cleaned_df.filter(
            (pl.col("board_span") == "1D")
            & (
                pl.col("exalter").cast(pl.String, strict=False).str.strip_chars()
                == "机构专用"
            )
        )
        if only_1d_inst.is_empty():
            return pl.DataFrame(schema=empty_schema)
        buy_clean = (
            pl.when(pl.col("buy").cast(pl.Float64, strict=False).is_finite())
            .then(pl.col("buy").cast(pl.Float64, strict=False))
            .otherwise(0.0)
        )
        sell_clean = (
            pl.when(pl.col("sell").cast(pl.Float64, strict=False).is_finite())
            .then(pl.col("sell").cast(pl.Float64, strict=False))
            .otherwise(0.0)
        )
        only_1d_inst = only_1d_inst.with_columns(
            [
                pl.col("exalter")
                .cast(pl.String, strict=False)
                .str.strip_chars()
                .alias("_exalter_k"),
                buy_clean.alias("_buy_val"),
                sell_clean.alias("_sell_val"),
                buy_clean.round(4).alias("_buy_k"),
                sell_clean.round(4).alias("_sell_k"),
            ]
        )
        sort_cols = [
            c
            for c in (
                "ts_code",
                "trade_date",
                "_exalter_k",
                "_buy_k",
                "_sell_k",
                "side",
            )
            if c in only_1d_inst.columns
        ]
        only_1d_inst = only_1d_inst.sort(sort_cols, nulls_last=True)
        deduped = only_1d_inst.unique(
            subset=["ts_code", "trade_date", "_exalter_k", "_buy_k", "_sell_k"],
            keep="first",
            maintain_order=True,
        )
        return (
            deduped.group_by(["ts_code", "trade_date"])
            .agg(
                [
                    pl.col("_buy_val").sum().alias("inst_buy_1d"),
                    pl.col("_sell_val").sum().alias("inst_sell_1d"),
                    (pl.col("_buy_val") - pl.col("_sell_val"))
                    .sum()
                    .alias("inst_net_buy_1d"),
                    pl.len().cast(pl.Int32).alias("inst_seat_count_1d"),
                ]
            )
            .sort(["trade_date", "ts_code"])
        )

    # ---------- #17 index_classify ----------
    def fetch_sw_industry_classify(self, *, src: str = "SW2021") -> pl.DataFrame:
        """拉取申万 2021 一/二/三级行业目录（带 >=90% 触顶自动分页保护）。"""
        frames: list[pl.DataFrame] = []
        for level in ("L1", "L2", "L3"):
            df = self.client.query_paginated_safe(
                "index_classify", params={"src": src, "level": level}
            )
            if not df.is_empty():
                if "src" not in df.columns:
                    df = df.with_columns(pl.lit(src).alias("src"))
                frames.append(df)
        merged = _concat_frames(frames)
        if merged.is_empty():
            return create_empty_polars_df("dims/sw_industry_classify")
        merged = apply_unit_standardization(merged, "index_classify")
        merged = _dedup_by_spec(merged, "index_classify")
        return sanitize_df(merged, "dims/sw_industry_classify").sort(
            ["level", "index_code"]
        )

    # ---------- #18 index_member_all ----------
    def fetch_sw_industry_members(
        self, classify_df: pl.DataFrame | None = None
    ) -> pl.DataFrame:
        """显式分拉 is_new='Y'/'N' 合并申万 PIT 历史成分；触顶 >=90% 按 industry_code->parent_code 自动下钻 L2/L3。"""
        cls_df = (
            classify_df
            if classify_df is not None
            else self.fetch_sw_industry_classify()
        )
        if cls_df.is_empty():
            return create_empty_polars_df("dims/sw_industry_members")
        limit = TUSHARE_31_UNIT_SPECS["index_member_all"].row_limit
        has_industry_code = "industry_code" in cls_df.columns
        select_cols = ["level", "index_code", "parent_code"] + (
            ["industry_code"] if has_industry_code else []
        )
        # Tushare index_classify 中 L2/L3 的 parent_code 指向父级的 industry_code（如 110000），
        # 而 index_member_all 查询参数 l1_code/l2_code/l3_code 接收的是 index_code（如 801010.SI）。
        l1_entries: list[tuple[str, str]] = []
        l2_by_parent: dict[str, list[tuple[str, str]]] = {}
        l3_by_parent: dict[str, list[str]] = {}
        for rec in cls_df.select(select_cols).iter_rows(named=True):
            lvl = str(rec["level"] or "").strip()
            idx_code = str(rec["index_code"] or "").strip()
            ind_code = str(rec.get("industry_code") or "").strip()
            parent = str(rec["parent_code"] or "").strip()
            if lvl == "L1":
                l1_entries.append((idx_code, ind_code))
            elif lvl == "L2":
                l2_by_parent.setdefault(parent, []).append((idx_code, ind_code))
            elif lvl == "L3":
                l3_by_parent.setdefault(parent, []).append(idx_code)

        mem_fields = get_full_fields("index_member_all")
        frames: list[pl.DataFrame] = []
        for l1_index_code, l1_ind_code in l1_entries:
            for is_new in ("Y", "N"):
                part = self.client.query(
                    "index_member_all",
                    fields=mem_fields,
                    params={"l1_code": l1_index_code, "is_new": is_new},
                )
                if not should_split_response(part.height, limit):
                    if not part.is_empty():
                        frames.append(part)
                    continue
                l2_list = (
                    l2_by_parent.get(l1_ind_code) if l1_ind_code else None
                ) or l2_by_parent.get(l1_index_code, [])
                if not l2_list:
                    raise RuntimeError(
                        f"index_member_all L1={l1_index_code}(industry_code={l1_ind_code}) (is_new={is_new}) "
                        f"触顶 {part.height}/{limit} 且无 L2 下钻目录"
                    )
                for l2_index_code, l2_ind_code in l2_list:
                    p2 = self.client.query(
                        "index_member_all",
                        fields=mem_fields,
                        params={"l2_code": l2_index_code, "is_new": is_new},
                    )
                    if not should_split_response(p2.height, limit):
                        if not p2.is_empty():
                            frames.append(p2)
                        continue
                    l3_list = (
                        l3_by_parent.get(l2_ind_code) if l2_ind_code else None
                    ) or l3_by_parent.get(l2_index_code, [])
                    if not l3_list:
                        raise RuntimeError(
                            f"index_member_all L2={l2_index_code}(industry_code={l2_ind_code}) (is_new={is_new}) "
                            f"触顶 {p2.height}/{limit} 且无 L3 下钻目录"
                        )
                    for l3_index_code in l3_list:
                        p3 = self.client.query(
                            "index_member_all",
                            fields=mem_fields,
                            params={"l3_code": l3_index_code, "is_new": is_new},
                        )
                        if should_split_response(p3.height, limit):
                            raise RuntimeError(
                                f"index_member_all L3={l3_index_code} (is_new={is_new}) 仍触顶 {p3.height}/{limit}，存在截断风险"
                            )
                        if not p3.is_empty():
                            frames.append(p3)
        return self.clean_sw_industry_members(_concat_frames(frames))

    @staticmethod
    def clean_sw_industry_members(raw: pl.DataFrame) -> pl.DataFrame:
        """清洗申万历史成分：强校验空键/坏区间/同日多行业冲突、按左闭右开 [in_date, out_date) 收敛哨兵并保留真实交叠供下游冲突隔离。"""
        if raw.is_empty():
            return create_empty_polars_df("dims/sw_industry_members")
        df = apply_unit_standardization(raw, "index_member_all")
        df = parse_date_columns(df, ("in_date", "out_date"))
        if "ts_code" not in df.columns or "in_date" not in df.columns:
            raise ValueError("index_member_all 缺少必需键列 ts_code 或 in_date")
        if (
            int(
                df.select(
                    (pl.col("ts_code").is_null() | pl.col("in_date").is_null()).sum()
                ).item()
            )
            > 0
        ):
            raise ValueError("index_member_all 存在缺失 ts_code 或 in_date 的非法记录")
        if "out_date" in df.columns:
            bad_span = df.filter(
                pl.col("out_date").is_not_null()
                & (pl.col("out_date") < pl.col("in_date"))
            )
            if not bad_span.is_empty():
                raise ValueError(
                    f"index_member_all 存在 out_date < in_date 非法区间：{bad_span.head(3).to_dicts()}"
                )
        df = df.with_columns(
            pl.col("ts_code")
            .cast(pl.String)
            .map_elements(normalize_ts_code, return_dtype=pl.String)
            .alias("ts_code")
        )
        open_end_sentinel = get_open_end_date_sentinel()
        if "out_date" in df.columns:
            df = df.with_columns(
                pl.col("out_date").fill_null(open_end_sentinel).alias("out_date")
            )
        else:
            df = df.with_columns(pl.lit(open_end_sentinel).alias("out_date"))
        if "is_new" in df.columns:
            df = df.with_columns((pl.col("is_new") == "Y").alias("_is_new_rank"))
        else:
            df = df.with_columns(pl.lit(False).alias("_is_new_rank"))

        # 同 (ts_code, in_date) 若指向不同 l1/l2/l3 行业则硬报错（不纳入 is_new/out_date，防漏检双行业冲突）
        conflict_exprs = [
            pl.col(c).n_unique().alias(f"_n_{c}")
            for c in ("l1_code", "l2_code", "l3_code")
            if c in df.columns
        ]
        if conflict_exprs:
            conflicts = (
                df.group_by(["ts_code", "in_date"])
                .agg(conflict_exprs)
                .filter(
                    pl.any_horizontal(
                        [
                            pl.col(f"_n_{c}") > 1
                            for c in ("l1_code", "l2_code", "l3_code")
                            if c in df.columns
                        ]
                    )
                )
            )
            if not conflicts.is_empty():
                sample = conflicts.head(5).to_dicts()
                raise ValueError(
                    f"申万历史成分存在同股同生效日双行业冲突（禁止按输入顺序静默丢弃）：{sample}"
                )

        # 先构造 (col, desc) 对，避免旧 df 列检查导致 by/descending 长度失配崩溃
        sort_specs = [
            (col, desc)
            for col, desc in (
                ("ts_code", False),
                ("in_date", False),
                ("_is_new_rank", True),
                ("out_date", True),
                ("l1_code", False),
                ("l2_code", False),
                ("l3_code", False),
            )
            if col in df.columns
        ]
        df = df.sort(
            [c for c, _ in sort_specs],
            descending=[d for _, d in sort_specs],
            nulls_last=True,
        )
        df = (
            df.unique(subset=["ts_code", "in_date"], keep="first", maintain_order=True)
            .drop("_is_new_rank")
            .sort(["ts_code", "in_date"])
        )
        next_in = pl.col("in_date").shift(-1).over("ts_code")
        # 严格左闭右开 [in_date, out_date)：
        # - 空结束日（已填哨兵 open_end_sentinel）在存在下一生效日时收敛为 next_in，确保无缝衔接；
        # - out_date == next_in 原样保留，消除换行业当日蒸发 1 日的黑洞（R2-P0-01）；
        # - 跨生效日真实脏交叠（next_in < out_date < open_end_sentinel）原样保留，交由 resolve_sw_pit_membership 精确检出冲突隔离。
        df = df.with_columns(
            pl.when(next_in.is_not_null() & (pl.col("out_date") == open_end_sentinel))
            .then(next_in)
            .otherwise(pl.col("out_date"))
            .alias("out_date")
        )
        return sanitize_df(df, "dims/sw_industry_members").sort(["ts_code", "in_date"])

    # ---------- TDX 只读 GN 概念解析（永久只读，缺失降级空表不阻断） ----------
    def read_tdx_gn_today_only(
        self, observed_date: date, *, tdx_root: Path | None = None
    ) -> pl.DataFrame:
        """永久只读解析本机 TDX infoharbor_block.dat 的 GN 概念成员，转为后缀 ts_code；缺失降级 0 行空表。"""
        root = Path(tdx_root or self.config.tdx_root)
        target = root / "T0002" / "hq_cache" / "infoharbor_block.dat"
        if not target.is_file():
            return create_empty_polars_df("tdx_gn_today_only")
        try:
            raw_bytes = target.read_bytes()
        except OSError:
            return create_empty_polars_df("tdx_gn_today_only")
        return parse_tdx_gn_bytes(raw_bytes, observed_date=observed_date)


def parse_tdx_gn_bytes(raw_bytes: bytes, *, observed_date: date) -> pl.DataFrame:
    """纯内存解析 TDX infoharbor_block.dat 字节流，仅抽取合法 GN 概念并转为后缀式 ts_code。"""
    rows: list[dict[str, Any]] = []
    current_gn: tuple[str, str] | None = None
    seen: set[tuple[str, str]] = set()
    for raw_line in raw_bytes.splitlines():
        if not raw_line or b"\x00" in raw_line:
            continue
        if raw_line.startswith(b"#"):
            try:
                fields = raw_line[1:].decode("gb18030", errors="strict").split(",")
            except UnicodeDecodeError:
                current_gn = None
                continue
            if len(fields) >= 3 and fields[0].startswith("GN_"):
                gn_name = fields[0].split("_", 1)[1].strip()
                gn_code = fields[2].strip()
                if (
                    gn_name
                    and gn_code.isdigit()
                    and len(gn_code) == 6
                    and gn_code not in EXCLUDED_NON_CONCEPT_GN_IDS
                ):
                    current_gn = (gn_code, gn_name)
                else:
                    current_gn = None
            else:
                current_gn = None
            continue
        if current_gn is None:
            continue
        gn_code, gn_name = current_gn
        for token in raw_line.split(b","):
            if not token:
                continue
            m = _RE_CONCEPT_MEMBER.fullmatch(token.strip())
            if m is None:
                continue
            suffix = _TDX_MARKET_SUFFIX[m.group(1)]
            code_str = m.group(2).decode("ascii")
            ts_code = f"{code_str}.{suffix}"
            pair = (gn_code, ts_code)
            if pair in seen:
                continue
            seen.add(pair)
            rows.append(
                {
                    "observed_date": observed_date,
                    "gn_code": gn_code,
                    "gn_name": gn_name,
                    "ts_code": ts_code,
                }
            )
    if not rows:
        return create_empty_polars_df("tdx_gn_today_only")
    return sanitize_df(pl.DataFrame(rows), "tdx_gn_today_only").sort(
        ["gn_code", "ts_code"]
    )


__all__ = [
    "EXCLUDED_NON_CONCEPT_GN_IDS",
    "TushareMarketFetcher",
    "TushareProClient",
    "atomic_write_parquet",
    "format_ts_date",
    "normalize_ts_code",
    "parse_date_columns",
    "parse_tdx_gn_bytes",
]
