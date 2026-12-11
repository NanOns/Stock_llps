"""BaoStock 主资料/逐日名录/指数及 TDX 板块成员原始本地缓存（M03/S06）。

从 sources/local_cache.py 按真实职责迁出，保留写前与读时共用校验原语，复用 local_cache_core 唯一配置与原子 IO。
"""

from __future__ import annotations

from datetime import date, datetime
import io
import json
import os
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
import zipfile
import zlib

from stock_a.sources.local_cache_core import (
    _BAOSTOCK_ALL_STOCK_SCHEMA,
    _BAOSTOCK_BASIC_SCHEMA,
    _BAOSTOCK_INDEX_SCHEMA,
    _DATE_RE,
    _OBS_CTX_RE,
    _SYMBOL_RE,
    _TDX_SECTOR_SCHEMA,
    SourceCacheError,
    _atomic_write_bytes,
    _atomic_write_json_gz,
    _equivalent_qfq_observation_contexts,
    _is_valid_tz_iso,
    _list_cached_symbol_files,
    _read_json_gz,
    _register_cached_symbol_file,
    _safe_symbol_token,
    _track_inc,
    _track_phase,
    _validate_iso_date,
    current_observation_date_str,
    resolve_active_cache_root,
)


def _baostock_basic_path(
    root: Path, *, target_symbol: str | None, observation_context: str
) -> Path:
    if not _OBS_CTX_RE.fullmatch(observation_context):
        raise SourceCacheError("SOURCE_CACHE_OBS_INVALID", "主资料观察上下文无效")
    base = root / "baostock" / "stock_basic"
    if target_symbol is None:
        return base / f"stock_basic_all_obs{observation_context}.json.gz"
    sym_tok = _safe_symbol_token(target_symbol)
    return base / f"stock_basic_{sym_tok}_obs{observation_context}.json.gz"


def read_baostock_stock_basic_cache(
    config: Mapping[str, Any] | None,
    *,
    target_symbol: str | None = None,
    required_fields: Sequence[str] = (
        "code",
        "code_name",
        "ipoDate",
        "outDate",
        "type",
        "status",
    ),
    observation_context: str | None = None,
    rows_valid: Callable[[list[dict[str, str]]], bool] | None = None,
) -> dict[str, Any] | None:
    """读取并重验 BaoStock 证券主资料缓存（按真实观察上下文隔离）。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    explicit_obs = observation_context is not None or (
        isinstance(config, Mapping)
        and isinstance(config.get("_source_cache_observation_context"), str)
        and bool(config.get("_source_cache_observation_context", "").strip())
    )
    obs_ctx = observation_context or current_observation_date_str(config)
    obs_candidates = _equivalent_qfq_observation_contexts(
        obs_ctx, explicit=explicit_obs
    )
    for candidate_obs in obs_candidates:
        path = _baostock_basic_path(
            root, target_symbol=target_symbol, observation_context=candidate_obs
        )
        if not path.is_file():
            continue
        payload = _read_json_gz(path)
        validated = _validate_baostock_stock_basic_payload(
            payload,
            target_symbol=target_symbol,
            observation_context=candidate_obs,
            required_fields=required_fields,
            rows_valid=rows_valid,
        )
        if validated is None:
            _track_inc("cache_corrupt", 1)
            continue
        _track_inc("cache_hits", 1)
        return validated
    _track_inc("cache_misses", 1)
    return None


def _validate_baostock_stock_basic_payload(
    payload: Mapping[str, Any] | None,
    *,
    target_symbol: str | None,
    observation_context: str,
    required_fields: Sequence[str] = (
        "code",
        "code_name",
        "ipoDate",
        "outDate",
        "type",
        "status",
    ),
    rows_valid: Callable[[Sequence[dict[str, str]]], bool] | None = None,
) -> dict[str, Any] | None:
    """S06：stock_basic 缓存写前与读时共用校验原语。"""
    if (
        payload is None
        or not isinstance(payload, Mapping)
        or payload.get("cache_schema") != _BAOSTOCK_BASIC_SCHEMA
        or payload.get("source") != "BAOSTOCK"
        or payload.get("api") != "query_stock_basic"
        or payload.get("target_symbol") != target_symbol
        or payload.get("observation_context") != observation_context
        or payload.get("complete") is not True
        or payload.get("query_error_code") != "0"
        or not _is_valid_tz_iso(payload.get("request_started_at"))
        or not _is_valid_tz_iso(payload.get("request_completed_at"))
    ):
        return None
    try:
        started_dt = datetime.fromisoformat(str(payload["request_started_at"]))
        completed_dt = datetime.fromisoformat(str(payload["request_completed_at"]))
    except ValueError:
        return None
    if completed_dt < started_dt:
        return None
    fields = payload.get("response_fields")
    raw_rows = payload.get("raw_row_values")
    if (
        not isinstance(fields, list)
        or not fields
        or len(fields) != len(set(fields))
        or any(not isinstance(f, str) or not f for f in fields)
        or not set(required_fields).issubset(fields)
        or not isinstance(raw_rows, list)
        or not raw_rows
    ):
        return None
    rows: list[dict[str, str]] = []
    for item in raw_rows:
        if (
            not isinstance(item, list)
            or len(item) != len(fields)
            or any(not isinstance(cell, str) for cell in item)
        ):
            return None
        rows.append(dict(zip(fields, item, strict=True)))
    if rows_valid is not None and not rows_valid(rows):
        return None
    return {
        "status": "RESPONSE_RECEIVED",
        "complete": True,
        "query_calls": 0,
        "request_started_at": str(payload["request_started_at"]),
        "request_completed_at": str(payload["request_completed_at"]),
        "response_fields": list(fields),
        "rows": rows,
        "sdk_version": payload.get("sdk_version"),
        "reason": None,
        "from_local_cache": True,
    }


def write_baostock_stock_basic_cache(
    config: Mapping[str, Any] | None,
    *,
    target_symbol: str | None = None,
    response_fields: Sequence[str],
    rows: Sequence[Mapping[str, str]],
    request_started_at: str,
    request_completed_at: str,
    sdk_version: str | None = None,
    observation_context: str | None = None,
) -> Path | None:
    if not response_fields or not rows:
        return None
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    obs_ctx = observation_context or current_observation_date_str(config)
    target = _baostock_basic_path(
        root, target_symbol=target_symbol, observation_context=obs_ctx
    )
    fields_list = [str(f) for f in response_fields]
    if any(not isinstance(row, Mapping) for row in rows):
        return None
    raw_rows = [[str(row.get(f, "")) for f in fields_list] for row in rows]
    payload = {
        "cache_schema": _BAOSTOCK_BASIC_SCHEMA,
        "source": "BAOSTOCK",
        "api": "query_stock_basic",
        "target_symbol": target_symbol,
        "code_param": (
            ""
            if target_symbol is None
            else f"{target_symbol[:2].lower()}.{target_symbol[3:]}"
        ),
        "observation_context": obs_ctx,
        "response_fields": fields_list,
        "query_error_code": "0",
        "complete": True,
        "sdk_version": sdk_version,
        "request_started_at": request_started_at,
        "request_completed_at": request_completed_at,
        "raw_row_values": raw_rows,
    }
    if (
        _validate_baostock_stock_basic_payload(
            payload,
            target_symbol=target_symbol,
            observation_context=obs_ctx,
        )
        is None
    ):
        return None
    _track_phase("CACHE_WRITE")
    _atomic_write_json_gz(target, payload)
    _register_cached_symbol_file(target)
    _track_inc("cache_writes", 1)
    return target


def invalidate_baostock_stock_basic_cache(
    config: Mapping[str, Any] | None,
    *,
    target_symbol: str | None = None,
    observation_context: str | None = None,
) -> int:
    """移除指定观察上下文（及其等价观察上下文）下已失效的 BaoStock 证券主资料缓存。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return 0
    explicit_obs = observation_context is not None or (
        isinstance(config, Mapping)
        and isinstance(config.get("_source_cache_observation_context"), str)
        and bool(config.get("_source_cache_observation_context", "").strip())
    )
    obs_ctx = observation_context or current_observation_date_str(config)
    obs_candidates = _equivalent_qfq_observation_contexts(
        obs_ctx, explicit=explicit_obs
    )
    removed = 0
    for candidate_obs in obs_candidates:
        path = _baostock_basic_path(
            root, target_symbol=target_symbol, observation_context=candidate_obs
        )
        try:
            if path.is_file():
                path.unlink(missing_ok=True)
                removed += 1
        except OSError:
            continue
    return removed


# ---------------------------------------------------------------------------
# 3. BaoStock 逐日在市名录（all_stock）
# ---------------------------------------------------------------------------


def _baostock_all_stock_path(root: Path, *, session_date: str) -> Path:
    _validate_iso_date(session_date)
    return root / "baostock" / "all_stock" / f"all_stock_{session_date}.json.gz"


def read_baostock_all_stock_cache(
    config: Mapping[str, Any] | None,
    *,
    session_date: str,
    required_fields: Sequence[str] = ("code", "tradeStatus", "code_name"),
    rows_valid: Callable[[list[dict[str, str]]], bool] | None = None,
) -> dict[str, Any] | None:
    """读取并重验 BaoStock 逐日名录（query_all_stock）缓存。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    path = _baostock_all_stock_path(root, session_date=session_date)
    if not path.is_file():
        _track_inc("cache_misses", 1)
        return None
    payload = _read_json_gz(path)
    validated = _validate_baostock_all_stock_payload(
        payload,
        session_date=session_date,
        required_fields=required_fields,
        rows_valid=rows_valid,
    )
    if validated is None:
        _track_inc("cache_corrupt", 1)
        _track_inc("cache_misses", 1)
        return None
    _track_inc("cache_hits", 1)
    return validated


def _validate_baostock_all_stock_payload(
    payload: Mapping[str, Any] | None,
    *,
    session_date: str,
    required_fields: Sequence[str] = ("code", "tradeStatus", "code_name"),
    rows_valid: Callable[[Sequence[dict[str, str]]], bool] | None = None,
) -> dict[str, Any] | None:
    """S06：all_stock 逐日名录缓存写前与读时共用校验原语。"""
    if (
        payload is None
        or not isinstance(payload, Mapping)
        or payload.get("cache_schema") != _BAOSTOCK_ALL_STOCK_SCHEMA
        or payload.get("source") != "BAOSTOCK"
        or payload.get("api") != "query_all_stock"
        or payload.get("session_date") != session_date
        or payload.get("complete") is not True
        or payload.get("query_error_code") != "0"
        or not _is_valid_tz_iso(payload.get("request_started_at"))
        or not _is_valid_tz_iso(payload.get("request_completed_at"))
    ):
        return None
    try:
        _validate_iso_date(session_date)
        started_dt = datetime.fromisoformat(str(payload["request_started_at"]))
        completed_dt = datetime.fromisoformat(str(payload["request_completed_at"]))
    except (SourceCacheError, ValueError):
        return None
    if completed_dt < started_dt:
        return None
    fields = payload.get("response_fields")
    raw_rows = payload.get("raw_row_values")
    if (
        not isinstance(fields, list)
        or not fields
        or len(fields) != len(set(fields))
        or any(not isinstance(f, str) or not f for f in fields)
        or not set(required_fields).issubset(fields)
        or not isinstance(raw_rows, list)
        or not raw_rows
    ):
        return None
    rows: list[dict[str, str]] = []
    for item in raw_rows:
        if (
            not isinstance(item, list)
            or len(item) != len(fields)
            or any(not isinstance(cell, str) for cell in item)
        ):
            return None
        rows.append(dict(zip(fields, item, strict=True)))
    if rows_valid is not None and not rows_valid(rows):
        return None
    return {
        "session_date": session_date,
        "response_fields": list(fields),
        "rows": rows,
        "request_started_at": str(payload["request_started_at"]),
        "request_completed_at": str(payload["request_completed_at"]),
        "sdk_version": payload.get("sdk_version"),
        "from_local_cache": True,
    }


def write_baostock_all_stock_cache(
    config: Mapping[str, Any] | None,
    *,
    session_date: str,
    response_fields: Sequence[str],
    rows: Sequence[Mapping[str, str]],
    request_started_at: str,
    request_completed_at: str,
    sdk_version: str | None = None,
) -> Path | None:
    if not response_fields or not rows:
        return None
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    target = _baostock_all_stock_path(root, session_date=session_date)
    fields_list = [str(f) for f in response_fields]
    if any(not isinstance(row, Mapping) for row in rows):
        return None
    raw_rows = [[str(row.get(f, "")) for f in fields_list] for row in rows]
    payload = {
        "cache_schema": _BAOSTOCK_ALL_STOCK_SCHEMA,
        "source": "BAOSTOCK",
        "api": "query_all_stock",
        "session_date": session_date,
        "response_fields": fields_list,
        "query_error_code": "0",
        "complete": True,
        "sdk_version": sdk_version,
        "request_started_at": request_started_at,
        "request_completed_at": request_completed_at,
        "raw_row_values": raw_rows,
    }
    if (
        _validate_baostock_all_stock_payload(
            payload,
            session_date=session_date,
        )
        is None
    ):
        return None
    _track_phase("CACHE_WRITE")
    _atomic_write_json_gz(target, payload)
    _register_cached_symbol_file(target)
    _track_inc("cache_writes", 1)
    return target


# ---------------------------------------------------------------------------
# 4. BaoStock 参考指数日线（index_daily）
# ---------------------------------------------------------------------------


def _baostock_index_path(
    root: Path, *, symbol: str, start_date: str, end_date: str
) -> Path:
    sym_tok = _safe_symbol_token(symbol)
    _validate_iso_date(start_date)
    _validate_iso_date(end_date)
    return (
        root / "baostock" / "index_daily" / f"{sym_tok}_{start_date}_{end_date}.json.gz"
    )


def _validate_baostock_index_payload(
    payload: Mapping[str, Any],
    *,
    symbol: str,
    req_start: str,
    req_end: str,
    required_fields: Sequence[str],
    expected_sessions: Sequence[str] | None = None,
) -> dict[str, Any] | None:
    if (
        payload.get("cache_schema") != _BAOSTOCK_INDEX_SCHEMA
        or payload.get("source") != "BAOSTOCK"
        or payload.get("api") != "query_history_k_data_plus"
        or payload.get("symbol") != symbol
        or payload.get("frequency") != "d"
        or payload.get("adjustflag") != "3"
        or payload.get("complete") is not True
        or payload.get("query_error_code") != "0"
    ):
        return None
    c_start = payload.get("start_date")
    c_end = payload.get("end_date")
    if not isinstance(c_start, str) or not isinstance(c_end, str):
        return None
    try:
        c_start_d = _validate_iso_date(c_start)
        c_end_d = _validate_iso_date(c_end)
        r_start_d = _validate_iso_date(req_start)
        r_end_d = _validate_iso_date(req_end)
    except SourceCacheError:
        return None
    if not (c_start_d <= r_start_d <= r_end_d <= c_end_d):
        return None
    if not _is_valid_tz_iso(payload.get("request_started_at")) or not _is_valid_tz_iso(
        payload.get("request_completed_at")
    ):
        return None
    fields = payload.get("response_fields")
    raw_rows = payload.get("raw_row_values")
    if (
        not isinstance(fields, list)
        or not fields
        or len(fields) != len(set(fields))
        or any(not isinstance(f, str) for f in fields)
        or not set(required_fields).issubset(fields)
        or not isinstance(raw_rows, list)
    ):
        return None
    expected_code = f"{symbol[:2].lower()}.{symbol[3:]}"
    seen_dates: set[str] = set()
    rows: list[dict[str, str]] = []
    for item in raw_rows:
        if (
            not isinstance(item, list)
            or len(item) != len(fields)
            or any(not isinstance(cell, str) for cell in item)
        ):
            return None
        row = dict(zip(fields, item, strict=True))
        row_date = row.get("date", "")
        try:
            parsed_d = _validate_iso_date(row_date)
        except SourceCacheError:
            return None
        if (
            row.get("code", "").lower() != expected_code
            or not (c_start_d <= parsed_d <= c_end_d)
            or row_date in seen_dates
        ):
            return None
        seen_dates.add(row_date)
        if r_start_d <= parsed_d <= r_end_d:
            rows.append(row)
    sliced_dates = {row["date"] for row in rows}
    if not rows or req_end not in sliced_dates:
        return None
    if expected_sessions is not None and not set(expected_sessions).issubset(
        sliced_dates
    ):
        return None
    return {
        "symbol": symbol,
        "response_fields": list(fields),
        "rows": rows,
        "request_started_at": str(payload["request_started_at"]),
        "request_completed_at": str(payload["request_completed_at"]),
        "sdk_version": payload.get("sdk_version"),
        "from_local_cache": True,
        "cache_sliced": (c_start != req_start or c_end != req_end),
    }


def read_baostock_index_daily_cache(
    config: Mapping[str, Any] | None,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    required_fields: Sequence[str] = (
        "date",
        "code",
        "open",
        "high",
        "low",
        "close",
        "preclose",
    ),
    expected_sessions: Sequence[str] | None = None,
) -> dict[str, Any] | None:
    """读取并重验 BaoStock 参考指数日线缓存（支持覆盖窗口安全切片）。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    exact_path = _baostock_index_path(
        root, symbol=symbol, start_date=start_date, end_date=end_date
    )
    saw_corrupt = False
    if exact_path.is_file():
        payload = _read_json_gz(exact_path)
        if payload is not None:
            validated = _validate_baostock_index_payload(
                payload,
                symbol=symbol,
                req_start=start_date,
                req_end=end_date,
                required_fields=required_fields,
                expected_sessions=expected_sessions,
            )
            if validated is not None:
                _track_inc("cache_hits", 1)
                return validated
        saw_corrupt = True

    base_dir = root / "baostock" / "index_daily"
    if base_dir.is_dir():
        sym_tok = _safe_symbol_token(symbol)
        req_s = _validate_iso_date(start_date)
        req_e = _validate_iso_date(end_date)
        candidates: list[tuple[int, Path]] = []
        for fp in _list_cached_symbol_files(base_dir, sym_tok):
            if fp == exact_path or not fp.is_file():
                continue
            parts = fp.name[:-8].split("_")
            if len(parts) < 4:
                continue
            try:
                cs = _validate_iso_date(parts[2])
                ce = _validate_iso_date(parts[3])
            except SourceCacheError:
                continue
            if cs <= req_s and ce >= req_e:
                candidates.append(((ce - cs).days, fp))
        for _span, fp in sorted(candidates, key=lambda item: item[0]):
            payload = _read_json_gz(fp)
            if payload is None:
                saw_corrupt = True
                continue
            validated = _validate_baostock_index_payload(
                payload,
                symbol=symbol,
                req_start=start_date,
                req_end=end_date,
                required_fields=required_fields,
                expected_sessions=expected_sessions,
            )
            if validated is not None:
                _track_inc("cache_hits", 1)
                return validated
            saw_corrupt = True

    if saw_corrupt:
        _track_inc("cache_corrupt", 1)
    _track_inc("cache_misses", 1)
    return None


def write_baostock_index_daily_cache(
    config: Mapping[str, Any] | None,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    query_fields: str,
    response_fields: Sequence[str],
    rows: Sequence[Mapping[str, str]],
    request_started_at: str,
    request_completed_at: str,
    sdk_version: str | None = None,
    required_fields: Sequence[str] = (
        "date",
        "code",
        "open",
        "high",
        "low",
        "close",
        "preclose",
    ),
    expected_sessions: Sequence[str] | None = None,
) -> Path | None:
    if not response_fields or not rows:
        return None
    fields_list = [str(f) for f in response_fields]
    if any(not isinstance(row, Mapping) for row in rows):
        return None
    raw_rows = [[str(row.get(f, "")) for f in fields_list] for row in rows]
    payload = {
        "cache_schema": _BAOSTOCK_INDEX_SCHEMA,
        "source": "BAOSTOCK",
        "api": "query_history_k_data_plus",
        "symbol": symbol,
        "source_code": f"{symbol[:2].lower()}.{symbol[3:]}",
        "start_date": start_date,
        "end_date": end_date,
        "frequency": "d",
        "adjustflag": "3",
        "query_fields": query_fields,
        "response_fields": fields_list,
        "query_error_code": "0",
        "complete": True,
        "sdk_version": sdk_version,
        "request_started_at": request_started_at,
        "request_completed_at": request_completed_at,
        "raw_row_values": raw_rows,
    }
    validated = _validate_baostock_index_payload(
        payload,
        symbol=symbol,
        req_start=start_date,
        req_end=end_date,
        required_fields=required_fields,
        expected_sessions=expected_sessions,
    )
    if validated is None:
        return None
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    target = _baostock_index_path(
        root, symbol=symbol, start_date=start_date, end_date=end_date
    )
    _track_phase("CACHE_WRITE")
    _atomic_write_json_gz(target, payload)
    _register_cached_symbol_file(target)
    _track_inc("cache_writes", 1)
    return target


# ---------------------------------------------------------------------------
# 5. TDX 远端原始成员文件（按真实观察日隔离，保留原观察时钟与原二进制文件）
# ---------------------------------------------------------------------------


def _tdx_sector_dir(root: Path, *, observation_day: str) -> Path:
    _validate_iso_date(observation_day)
    return root / "tdx" / "sector_members" / observation_day


def write_tdx_remote_sector_cache(
    config: Mapping[str, Any] | None,
    *,
    observation_day: str,
    observed_at: datetime,
    remote: Any,
) -> Path | None:
    """保存同次完整 TDX 远端原始文件（tdxhy.cfg / tdxzs.cfg / infoharbor_block.dat / zhb.zip）及来源描述。"""
    if observed_at.tzinfo is None or observed_at.utcoffset() is None:
        raise SourceCacheError(
            "TDX_CACHE_CLOCK_INVALID", "TDX原始缓存观察时钟必须带时区"
        )
    from stock_a.sources.tdx.remote_sector import validate_remote_sector_files

    # 仅缓存完整包含三原件的合法结果，避免半成品混搭
    required_names = ("tdxhy.cfg", "tdxzs.cfg", "infoharbor_block.dat")
    if any(name not in remote.files for name in required_names):
        return None
    validate_remote_sector_files(remote)
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    target_dir = _tdx_sector_dir(root, observation_day=observation_day)
    target_dir.mkdir(parents=True, exist_ok=True)
    _track_phase("CACHE_WRITE")

    files_meta: dict[str, dict[str, Any]] = {}
    for name in required_names:
        evidence = remote.files[name]
        files_meta[name] = {
            "relative_path": evidence.relative_path,
            "absolute_path": evidence.absolute_path,
            "last_write_time_utc": evidence.last_write_time_utc,
            "source_label": evidence.source_label,
            "size_bytes": int(evidence.size_bytes),
            "source_protocol": evidence.source_protocol,
            "source_archive_size_bytes": evidence.source_archive_size_bytes,
        }
    has_archive = remote.archive_raw is not None
    manifest = {
        "cache_schema": _TDX_SECTOR_SCHEMA,
        "source": "TDX_REMOTE_SECTOR",
        "observation_day": observation_day,
        "observed_at": observed_at.isoformat(),
        "host": remote.host,
        "port": 7709,
        "methods": dict(remote.methods),
        "files": files_meta,
        "has_archive": has_archive,
        "archive_size_bytes": remote.archive_size_bytes,
        "archive_member_crc32": remote.archive_member_crc32,
        "missing_files": list(remote.missing_files),
        "source_failures": list(remote.source_failures),
        "candidate_attempts": list(remote.candidate_attempts),
        "candidate_sources": list(remote.candidate_sources),
        "candidate_count": int(remote.candidate_count),
        "skipped_candidate_count": int(remote.skipped_candidate_count),
        "discovery_sources": list(remote.discovery_sources),
        "complete": True,
    }
    # 元数据与所有原件构成一个原子替换单元；旧的分文件缓存不再读取。
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as container:
        container.writestr(
            "manifest.json", json.dumps(manifest, ensure_ascii=False).encode("utf-8")
        )
        for name in required_names:
            container.writestr(name, bytes(remote.files[name].raw))
        if has_archive:
            container.writestr("zhb.zip", bytes(remote.archive_raw))
    data = buffer.getvalue()
    with zipfile.ZipFile(io.BytesIO(data)) as container:
        if container.testzip() is not None:
            raise SourceCacheError("TDX_CACHE_INVALID", "TDX原始缓存容器校验失败")
    container_path = target_dir / "observation.zip"
    _atomic_write_bytes(container_path, data)
    _track_inc("cache_writes", 1)
    return container_path


def read_tdx_remote_sector_cache(
    config: Mapping[str, Any] | None,
    *,
    observation_day: str,
) -> tuple[Any, datetime] | None:
    """读回指定观察日的 TDX 原始文件并重新走完整 validate_remote_sector_files 校验，保留原观察时钟。"""
    from stock_a.sources.tdx import remote_sector as tdx_remote
    from stock_a.sources.tdx.sector_members import SourceFileEvidence

    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    target_dir = _tdx_sector_dir(root, observation_day=observation_day)
    container_path = target_dir / "observation.zip"
    if not container_path.is_file():
        _track_inc("cache_misses", 1)
        return None
    try:
        with zipfile.ZipFile(container_path) as container:
            names = container.namelist()
            if len(names) != len(set(names)):
                raise ValueError("duplicate container entry")
            allowed = {
                "manifest.json",
                "tdxhy.cfg",
                "tdxzs.cfg",
                "infoharbor_block.dat",
                "zhb.zip",
            }
            if not set(names).issubset(allowed):
                raise ValueError("unexpected container entry")
            for entry in container.infolist():
                limit = (
                    1024 * 1024
                    if entry.filename == "manifest.json"
                    else tdx_remote.MAX_REMOTE_ZHB_BYTES
                    if entry.filename == "zhb.zip"
                    else tdx_remote.MAX_REMOTE_BLOCK_FILE_BYTES
                )
                if entry.file_size > limit:
                    raise ValueError("container entry exceeds source limit")
            manifest = json.loads(container.read("manifest.json").decode("utf-8"))
            raw_files = {
                name: container.read(name) for name in names if name != "manifest.json"
            }
    except (
        OSError,
        UnicodeError,
        json.JSONDecodeError,
        zipfile.BadZipFile,
        KeyError,
        ValueError,
        EOFError,
        RuntimeError,
        zlib.error,
    ):
        _track_inc("cache_corrupt", 1)
        _track_inc("cache_misses", 1)
        return None
    if (
        not isinstance(manifest, Mapping)
        or manifest.get("cache_schema") != _TDX_SECTOR_SCHEMA
        or manifest.get("observation_day") != observation_day
        or manifest.get("complete") is not True
        or not _is_valid_tz_iso(manifest.get("observed_at"))
    ):
        _track_inc("cache_corrupt", 1)
        _track_inc("cache_misses", 1)
        return None
    observed_at = datetime.fromisoformat(str(manifest["observed_at"]))
    files_meta = manifest.get("files")
    if not isinstance(files_meta, Mapping):
        _track_inc("cache_corrupt", 1)
        _track_inc("cache_misses", 1)
        return None
    required_names = ("tdxhy.cfg", "tdxzs.cfg", "infoharbor_block.dat")
    files_obj: dict[str, SourceFileEvidence] = {}
    try:
        for name in required_names:
            meta = files_meta.get(name)
            if not isinstance(meta, Mapping) or name not in raw_files:
                raise ValueError(f"missing {name}")
            raw_bytes = raw_files[name]
            if len(raw_bytes) != int(meta.get("size_bytes", -1)):
                raise ValueError(f"size mismatch {name}")
            files_obj[name] = SourceFileEvidence(
                relative_path=str(meta["relative_path"]),
                absolute_path=str(meta.get("absolute_path") or meta["source_label"]),
                raw=raw_bytes,
                size_bytes=len(raw_bytes),
                last_write_time_utc=meta.get("last_write_time_utc"),
                source_label=str(meta["source_label"]),
                source_protocol=str(meta["source_protocol"]),
                source_archive_size_bytes=meta.get("source_archive_size_bytes"),
            )
        archive_raw: bytes | None = None
        if manifest.get("has_archive"):
            if "zhb.zip" not in raw_files:
                raise ValueError("missing zhb.zip")
            archive_raw = raw_files["zhb.zip"]
            if len(archive_raw) != int(manifest.get("archive_size_bytes", -1)):
                raise ValueError("zhb.zip size mismatch")
        # 仅在重建后由本进程重新执行完整的 validate_remote_sector_files 原字节/CRC32/解析校验；
        # 严禁序列化或恢复旧 token。
        rebuilt = tdx_remote.RemoteSectorFiles(
            host=str(manifest["host"]),
            files=files_obj,
            methods={
                str(k): str(v) for k, v in (manifest.get("methods") or {}).items()
            },
            archive_size_bytes=manifest.get("archive_size_bytes"),
            archive_raw=archive_raw,
            archive_member_crc32=manifest.get("archive_member_crc32"),
            missing_files=tuple(manifest.get("missing_files") or ()),
            source_failures=tuple(manifest.get("source_failures") or ()),
            candidate_attempts=tuple(manifest.get("candidate_attempts") or ()),
            candidate_sources=tuple(manifest.get("candidate_sources") or ()),
            candidate_count=int(manifest.get("candidate_count") or 0),
            skipped_candidate_count=int(manifest.get("skipped_candidate_count") or 0),
            discovery_sources=tuple(manifest.get("discovery_sources") or ()),
            _candidate_validation_token=tdx_remote._REMOTE_CANDIDATE_VALIDATION_TOKEN,
        )
        tdx_remote.validate_remote_sector_files(rebuilt)
    except Exception:  # noqa: BLE001
        _track_inc("cache_corrupt", 1)
        _track_inc("cache_misses", 1)
        return None
    _track_inc("cache_hits", 1)
    _track_inc("tdx_cache_hits", 1)
    return rebuilt, observed_at
