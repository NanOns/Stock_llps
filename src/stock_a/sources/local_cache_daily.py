"""BaoStock 行情域（个股日线分段/全市场日K与复权因子快路径）原始本地缓存与维护（M03/S06）。

从 sources/local_cache.py 按真实职责迁出，复用 local_cache_core 中的唯一配置、安全根、
目录索引与原子 IO 原语，不建第二套索引或配置。
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta
import os
from pathlib import Path
import re
import shutil
import threading
from typing import Any, Callable, Iterator, Mapping, Sequence

from stock_a.sources.local_cache_core import (
    _BAOSTOCK_DAILY_SCHEMA,
    _DATE_RE,
    _OBS_CTX_RE,
    _SHANGHAI_TZ,
    _SYMBOL_RE,
    SourceCacheError,
    _atomic_write_json_gz,
    _baostock_daily_dir,
    _equivalent_qfq_observation_contexts,
    _is_valid_tz_iso,
    _list_cached_symbol_files,
    _read_json_gz,
    _register_cached_symbol_file,
    _safe_symbol_token,
    _symbol_bucket_name,
    _track_inc,
    _track_phase,
    _validate_iso_date,
    clear_local_cache_dir_index,
    current_observation_date_str,
    resolve_active_cache_root,
)

# ---------------------------------------------------------------------------
# 1. BaoStock 单证券日线分段原始响应缓存
# ---------------------------------------------------------------------------


def _baostock_daily_path(
    root: Path,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    adjustflag: str,
    observation_context: str | None = None,
) -> Path:
    sym_tok = _safe_symbol_token(symbol)
    bucket = _symbol_bucket_name(sym_tok)
    _validate_iso_date(start_date)
    _validate_iso_date(end_date)
    base = _baostock_daily_dir(root, adjustflag)
    if adjustflag == "2":
        obs = observation_context or ""
        if not _OBS_CTX_RE.fullmatch(obs):
            raise SourceCacheError(
                "SOURCE_CACHE_QFQ_CONTEXT_REQUIRED",
                "前复权缓存必须绑定合法观察上下文。",
            )
        return (
            base
            / f"obs{obs}"
            / bucket
            / f"{sym_tok}_{start_date}_{end_date}_obs{obs}.json.gz"
        )
    return base / bucket / f"{sym_tok}_{start_date}_{end_date}.json.gz"


def _candidate_daily_symbol_files(
    base_dir: Path,
    sym_tok: str,
    *,
    adjustflag: str,
    observation_context: str | None,
    allow_older_qfq_obs: bool,
) -> list[Path]:
    """收集某证券的全部候选缓存文件：优先新二级分桶目录，同时无缝兼容旧平铺根目录。"""
    bucket = _symbol_bucket_name(sym_tok)
    obs_suffix = (
        f"_obs{observation_context}.json.gz"
        if adjustflag == "2" and not allow_older_qfq_obs
        else None
    )
    results: list[Path] = []
    seen: set[str] = set()

    def _collect(directory: Path) -> None:
        for fp in _list_cached_symbol_files(directory, sym_tok, obs_suffix=obs_suffix):
            key = os.path.normcase(str(fp))
            if key not in seen:
                seen.add(key)
                results.append(fp)

    if adjustflag == "2":
        if not allow_older_qfq_obs and observation_context:
            _collect(base_dir / f"obs{observation_context}" / bucket)
        else:
            try:
                with os.scandir(base_dir) as it:
                    for entry in it:
                        if entry.is_dir() and entry.name.startswith("obs"):
                            _collect(Path(entry.path) / bucket)
            except OSError:
                pass
        # 兼容历史平铺在 qfq2/ 根目录的文件
        _collect(base_dir)
    else:
        _collect(base_dir / bucket)
        # 兼容历史平铺在 raw3/ 根目录的文件
        _collect(base_dir)
    return results


def _validate_baostock_daily_payload(
    payload: Mapping[str, Any],
    *,
    symbol: str,
    req_start: str,
    req_end: str,
    adjustflag: str,
    required_fields: Sequence[str],
    observation_context: str | None = None,
) -> dict[str, Any] | None:
    if payload.get("cache_schema") != _BAOSTOCK_DAILY_SCHEMA:
        return None
    if (
        payload.get("source") != "BAOSTOCK"
        or payload.get("api") != "query_history_k_data_plus"
        or payload.get("symbol") != symbol
        or payload.get("frequency") != "d"
        or payload.get("adjustflag") != adjustflag
        or payload.get("complete") is not True
        or payload.get("query_error_code") != "0"
    ):
        return None
    expected_coord = "RAW_UNADJUSTED" if adjustflag == "3" else "FORWARD_ADJUSTED"
    if payload.get("coordinate") != expected_coord:
        return None
    if adjustflag == "2" and payload.get("observation_context") != observation_context:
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
        or any(not isinstance(f, str) for f in fields)
        or len(fields) != len(set(fields))
        or not set(required_fields).issubset(fields)
        or not isinstance(raw_rows, list)
    ):
        return None
    raw_row_clocks = payload.get("row_completed_at_by_date")
    if raw_row_clocks is not None:
        if not isinstance(raw_row_clocks, Mapping):
            return None
        for k, v in raw_row_clocks.items():
            if not isinstance(k, str) or not _is_valid_tz_iso(v):
                return None
            try:
                _validate_iso_date(k)
            except SourceCacheError:
                return None
    expected_source_code = f"{symbol[:2].lower()}.{symbol[3:]}"
    seen_dates: set[str] = set()
    sliced_raw_values: list[list[str]] = []
    sliced_rows: list[dict[str, str]] = []
    sliced_row_clocks: dict[str, str] = {}
    default_completed_at = str(payload["request_completed_at"])
    skipped_unadjusted_in_qfq = 0
    matched_qfq_rows = 0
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
        row_adj = row.get("adjustflag")
        if (
            row.get("code", "").lower() != expected_source_code
            or not (c_start_d <= parsed_d <= c_end_d)
            or row_date in seen_dates
        ):
            return None
        if row_adj != adjustflag:
            # BaoStock 上游偶发在 adjustflag=2 响应中对个别日（如新股上市首日）漏算前复权并原样返回 adjustflag=3：
            # 严禁混入未复权价，仅丢弃该异常行（由下游按 TARGET_MISSING 诚实记缺）；若整响应全为 3 则仍整文件拒收。
            if adjustflag == "2" and row_adj == "3":
                seen_dates.add(row_date)
                skipped_unadjusted_in_qfq += 1
                continue
            return None
        if adjustflag == "2":
            matched_qfq_rows += 1
        seen_dates.add(row_date)
        if r_start_d <= parsed_d <= r_end_d:
            sliced_raw_values.append(list(item))
            sliced_rows.append(row)
            if raw_row_clocks is not None and row_date in raw_row_clocks:
                sliced_row_clocks[row_date] = str(raw_row_clocks[row_date])
            else:
                sliced_row_clocks[row_date] = default_completed_at
    if skipped_unadjusted_in_qfq > 0 and matched_qfq_rows == 0:
        return None
    if raw_row_clocks is not None and not set(raw_row_clocks.keys()).issubset(
        seen_dates
    ):
        return None
    return {
        "status": "RESPONSE_RECEIVED",
        "query_error_code": "0",
        "query_error_message": str(payload.get("query_error_message") or ""),
        "response_fields": list(fields),
        "raw_response_fields": list(fields),
        "rows_seen": len(sliced_raw_values),
        "rows": sliced_rows,
        "raw_row_values": sliced_raw_values,
        "complete": True,
        "adjustflag": adjustflag,
        "coordinate": expected_coord,
        "request_started_at": str(payload["request_started_at"]),
        "request_completed_at": default_completed_at,
        "row_completed_at_by_date": sliced_row_clocks,
        "capture_clock_role": str(
            payload.get("capture_clock_role")
            or "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE"
        ),
        "local_error": None,
        "sdk_version": payload.get("sdk_version"),
        "observation_context": payload.get("observation_context"),
        "from_local_cache": True,
        "cache_sliced": (c_start != req_start or c_end != req_end),
    }


def _resolve_target_dates(
    req_start: str,
    req_end: str,
    required_sessions: Sequence[date] | None = None,
) -> list[date]:
    req_s = _validate_iso_date(req_start)
    req_e = _validate_iso_date(req_end)
    if req_e < req_s:
        return []
    if required_sessions:
        filtered = sorted(
            {
                d
                for d in required_sessions
                if isinstance(d, date) and req_s <= d <= req_e
            }
        )
        if filtered:
            return filtered
    days: list[date] = []
    cur = req_s
    while cur <= req_e:
        days.append(cur)
        cur += timedelta(days=1)
    return days


def merge_baostock_daily_responses(
    segments: Sequence[Mapping[str, Any]],
    *,
    symbol: str,
    req_start: str,
    req_end: str,
    adjustflag: str,
    required_fields: Sequence[str],
) -> dict[str, Any] | None:
    """安全合并多个已校验的 BaoStock 单证券日线片段；重叠日期值不一致直接拒绝。"""
    from stock_a.sources.baostock.financial import (
        VALUATION_FIELDS,
        parse_native_metrics,
    )

    if not segments:
        return None
    req_s = _validate_iso_date(req_start)
    req_e = _validate_iso_date(req_end)
    expected_coord = "RAW_UNADJUSTED" if adjustflag == "3" else "FORWARD_ADJUSTED"
    expected_source_code = f"{symbol[:2].lower()}.{symbol[3:]}"

    common_fields: list[str] | None = None
    started_clocks: list[str] = []
    completed_clocks: list[str] = []
    sdk_version: Any = None
    query_error_message = ""
    capture_clock_role = "CAPTURED_AT_THIS_QUERY_NOT_HISTORICAL_FIRST_AVAILABLE"

    for seg in segments:
        if (
            not isinstance(seg, Mapping)
            or seg.get("complete") is not True
            or seg.get("status") != "RESPONSE_RECEIVED"
            or str(seg.get("query_error_code") or "") != "0"
            or seg.get("adjustflag") != adjustflag
            or seg.get("coordinate") != expected_coord
        ):
            return None
        s_start = seg.get("request_started_at")
        s_comp = seg.get("request_completed_at")
        if not _is_valid_tz_iso(s_start) or not _is_valid_tz_iso(s_comp):
            return None
        started_clocks.append(str(s_start))
        completed_clocks.append(str(s_comp))
        if sdk_version is None and seg.get("sdk_version"):
            sdk_version = seg.get("sdk_version")
        if not query_error_message and seg.get("query_error_message"):
            query_error_message = str(seg.get("query_error_message"))
        if seg.get("capture_clock_role"):
            capture_clock_role = str(seg.get("capture_clock_role"))
        fields = seg.get("response_fields")
        if (
            not isinstance(fields, list)
            or not fields
            or any(not isinstance(f, str) for f in fields)
            or len(fields) != len(set(fields))
            or not set(required_fields).issubset(fields)
        ):
            return None
        if common_fields is None:
            common_fields = [f for f in fields if f not in VALUATION_FIELDS]
        else:
            field_set = set(fields)
            common_fields = [f for f in common_fields if f in field_set]
            if not set(required_fields).issubset(common_fields):
                return None

    assert common_fields is not None
    rows_by_date: dict[str, dict[str, str]] = {}
    row_values_by_date: dict[str, list[str]] = {}
    row_completed_at_by_date: dict[str, str] = {}
    valuations_by_date: dict[str, dict[str, str]] = {}
    valuation_clocks: dict[str, str] = {}
    valuation_field_clocks: dict[str, dict[str, str]] = {}

    for seg in segments:
        seg_rows = seg.get("rows")
        if not isinstance(seg_rows, list):
            return None
        seg_comp = str(seg["request_completed_at"])
        seg_row_clocks = seg.get("row_completed_at_by_date")
        seg_valuations = seg.get("valuation_rows_by_date", {})
        seg_valuation_clocks = seg.get("valuation_completed_at_by_date", {})
        seg_field_clocks = seg.get("valuation_field_completed_at_by_date", {})
        if seg_row_clocks is not None and not isinstance(seg_row_clocks, Mapping):
            return None
        if any(
            not isinstance(mapping, Mapping)
            for mapping in (seg_valuations, seg_valuation_clocks, seg_field_clocks)
        ):
            return None
        for row in seg_rows:
            if not isinstance(row, Mapping):
                return None
            row_date = row.get("date", "")
            try:
                parsed_d = _validate_iso_date(str(row_date))
            except SourceCacheError:
                return None
            row_adj = str(row.get("adjustflag", ""))
            if str(row.get("code", "")).lower() != expected_source_code:
                return None
            if row_adj != adjustflag:
                if adjustflag == "2" and row_adj == "3":
                    continue
                return None
            if not (req_s <= parsed_d <= req_e):
                continue
            row_date_str = str(row_date)
            if seg_row_clocks is not None and row_date_str in seg_row_clocks:
                raw_row_clock = seg_row_clocks[row_date_str]
                if not _is_valid_tz_iso(raw_row_clock):
                    return None
                row_clock = str(raw_row_clock)
            else:
                row_clock = seg_comp
            if adjustflag == "3":
                valuation_row = seg_valuations.get(row_date_str, row)
                if not isinstance(valuation_row, Mapping):
                    return None
                valuation = {
                    field: valuation_row[field]
                    for field in VALUATION_FIELDS
                    if isinstance(valuation_row.get(field), str)
                }
                per_field = seg_field_clocks.get(row_date_str, {})
                if not isinstance(per_field, Mapping):
                    return None
                for field, value in valuation.items():
                    clock = per_field.get(
                        field, seg_valuation_clocks.get(row_date_str, row_clock)
                    )
                    if not _is_valid_tz_iso(clock):
                        continue
                    values = valuations_by_date.setdefault(row_date_str, {})
                    clocks = valuation_field_clocks.setdefault(row_date_str, {})
                    previous = clocks.get(field)
                    _, incoming_issues = parse_native_metrics({field: value}, (field,))
                    _, previous_issues = parse_native_metrics(values, (field,))
                    incoming_bad = incoming_issues.get(field) == "BAD_VALUE"
                    previous_bad = previous_issues.get(field) == "BAD_VALUE"
                    if previous is not None and incoming_bad and not previous_bad:
                        continue
                    if (
                        previous is None
                        or (previous_bad and not incoming_bad)
                        or datetime.fromisoformat(clock)
                        > datetime.fromisoformat(previous)
                    ):
                        values[field] = value
                        clocks[field] = clock
                    elif datetime.fromisoformat(clock) == datetime.fromisoformat(
                        previous
                    ):
                        if values.get(field) != value:
                            values.pop(field, None)
            norm_values: list[str] = []
            norm_row: dict[str, str] = {}
            for f in common_fields:
                cell = row.get(f)
                if not isinstance(cell, str):
                    return None
                norm_values.append(cell)
                norm_row[f] = cell
            prev_row = rows_by_date.get(row_date_str)
            if prev_row is not None:
                if prev_row != norm_row:
                    return None
                # 同一日期重复出现且内容一致时，保留更早的原始捕获时间
                prev_clock = row_completed_at_by_date[row_date_str]
                if datetime.fromisoformat(row_clock) < datetime.fromisoformat(
                    prev_clock
                ):
                    row_completed_at_by_date[row_date_str] = row_clock
                continue
            rows_by_date[row_date_str] = norm_row
            row_values_by_date[row_date_str] = norm_values
            row_completed_at_by_date[row_date_str] = row_clock

    ordered_dates = sorted(rows_by_date.keys())
    merged_rows = [rows_by_date[d] for d in ordered_dates]
    merged_raw_values = [row_values_by_date[d] for d in ordered_dates]
    ordered_row_clocks = {d: row_completed_at_by_date[d] for d in ordered_dates}
    all_completed_clocks = [*completed_clocks, *ordered_row_clocks.values()]
    for day, values in valuations_by_date.items():
        if values:
            valuation_clocks[day] = max(
                (valuation_field_clocks[day][field] for field in values),
                key=datetime.fromisoformat,
            )
    return {
        "status": "RESPONSE_RECEIVED",
        "query_error_code": "0",
        "query_error_message": query_error_message,
        "response_fields": list(common_fields),
        "raw_response_fields": list(common_fields),
        "rows_seen": len(merged_raw_values),
        "rows": merged_rows,
        "raw_row_values": merged_raw_values,
        "complete": True,
        "adjustflag": adjustflag,
        "coordinate": expected_coord,
        "request_started_at": min(started_clocks, key=datetime.fromisoformat),
        "request_completed_at": max(all_completed_clocks, key=datetime.fromisoformat),
        "row_completed_at_by_date": ordered_row_clocks,
        "valuation_rows_by_date": valuations_by_date,
        "valuation_completed_at_by_date": valuation_clocks,
        "valuation_field_completed_at_by_date": valuation_field_clocks,
        "capture_clock_role": capture_clock_role,
        "local_error": None,
        "sdk_version": sdk_version,
        "from_local_cache": all(bool(seg.get("from_local_cache")) for seg in segments),
        "cache_sliced": True,
        "cache_merged_segments": len(segments),
    }


def _scan_valid_baostock_daily_segments(
    root: Path,
    *,
    symbol: str,
    adjustflag: str,
    required_fields: Sequence[str],
    target_dates: Sequence[date],
    observation_context: str | None,
    allow_older_qfq_obs: bool = False,
) -> tuple[list[dict[str, Any]], bool]:
    """扫描并校验单证券全部与目标日期有交集的合法日线缓存片段。"""
    base_dir = _baostock_daily_dir(root, adjustflag)
    if not base_dir.is_dir() or not target_dates:
        return [], False
    sym_tok = _safe_symbol_token(symbol)
    target_set = set(target_dates)
    req_s = target_dates[0]
    req_e = target_dates[-1]
    candidates: list[tuple[str, int, date, date, Path]] = []
    for fp in _candidate_daily_symbol_files(
        base_dir,
        sym_tok,
        adjustflag=adjustflag,
        observation_context=observation_context,
        allow_older_qfq_obs=allow_older_qfq_obs,
    ):
        if not fp.name.endswith(".json.gz") or not fp.is_file():
            continue
        stem = fp.name[:-8]
        parts = stem.split("_")
        if len(parts) < 4:
            continue
        try:
            cs = _validate_iso_date(parts[2])
            ce = _validate_iso_date(parts[3])
        except SourceCacheError:
            continue
        if ce < req_s or cs > req_e:
            continue
        file_obs = ""
        if adjustflag == "2":
            if len(parts) < 5 or not parts[4].startswith("obs"):
                continue
            file_obs = parts[4][3:]
            if not _OBS_CTX_RE.fullmatch(file_obs):
                continue
            if not allow_older_qfq_obs and file_obs != observation_context:
                continue
            if (
                allow_older_qfq_obs
                and observation_context
                and file_obs > observation_context
            ):
                continue
        candidates.append((file_obs, (ce - cs).days, cs, ce, fp))

    # 优先观察上下文最新、覆盖跨度更长的文件
    candidates.sort(key=lambda item: (item[0], item[1], item[3]), reverse=True)
    saw_corrupt = False
    valid_segments: list[dict[str, Any]] = []
    for file_obs, _span, cs, ce, fp in candidates:
        covered = {d for d in target_set if cs <= d <= ce}
        if not covered:
            continue
        payload = _read_json_gz(fp)
        if payload is None:
            saw_corrupt = True
            continue
        validated = _validate_baostock_daily_payload(
            payload,
            symbol=symbol,
            req_start=cs.isoformat(),
            req_end=ce.isoformat(),
            adjustflag=adjustflag,
            required_fields=required_fields,
            observation_context=file_obs if adjustflag == "2" else None,
        )
        if validated is None:
            saw_corrupt = True
            continue
        valid_segments.append(
            {
                "start_date": cs,
                "end_date": ce,
                "covered_dates": covered,
                "observation_context": file_obs if adjustflag == "2" else None,
                "response": validated,
            }
        )
    return valid_segments, saw_corrupt


def _greedy_select_covering_segments(
    segments: Sequence[Mapping[str, Any]],
    target_dates: Sequence[date],
) -> tuple[list[dict[str, Any]], set[date]]:
    """贪心挑选覆盖目标日期最多的合法片段集合。"""
    uncovered = set(target_dates)
    chosen: list[dict[str, Any]] = []
    remaining = list(segments)
    while uncovered and remaining:
        best_idx = -1
        best_gain = 0
        best_key: tuple[str, int] = ("", -1)
        for idx, seg in enumerate(remaining):
            gain = len(seg["covered_dates"] & uncovered)
            if gain <= 0:
                continue
            rank = (str(seg.get("observation_context") or ""), gain)
            if gain > best_gain or (gain == best_gain and rank > best_key):
                best_idx = idx
                best_gain = gain
                best_key = rank
        if best_idx < 0:
            break
        picked = remaining.pop(best_idx)
        chosen.append(dict(picked))
        uncovered -= picked["covered_dates"]
    chosen.sort(key=lambda item: (item["start_date"], item["end_date"]))
    return chosen, uncovered


def read_baostock_daily_cache(
    config: Mapping[str, Any] | None,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    adjustflag: str,
    required_fields: Sequence[str],
    observation_context: str | None = None,
    response_valid: Callable[[Mapping[str, Any]], bool] | None = None,
    required_sessions: Sequence[date] | None = None,
    allow_legacy_qfq_cache: bool = False,
) -> dict[str, Any] | None:
    """读取并重验 BaoStock 单证券日线本地缓存；正式生产路径仅命中未复权(adjustflag=3)。"""
    if str(adjustflag) == "2" and not allow_legacy_qfq_cache:
        # S06：正式前复权由 RAW3 + 官方复权因子本地计算，旧 adjustflag=2 缓存退出生产命中（不删历史文件）。
        return None
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    explicit_obs = observation_context is not None or (
        isinstance(config, Mapping)
        and isinstance(config.get("_source_cache_observation_context"), str)
        and bool(config.get("_source_cache_observation_context", "").strip())
    )
    obs_ctx = (
        observation_context or current_observation_date_str(config)
        if adjustflag == "2"
        else None
    )
    obs_candidates: tuple[str | None, ...] = (
        _equivalent_qfq_observation_contexts(obs_ctx, explicit=explicit_obs)
        if adjustflag == "2" and obs_ctx is not None
        else (None,)
    )
    saw_corrupt = False
    base_dir = _baostock_daily_dir(root, adjustflag)
    for candidate_obs in obs_candidates:
        exact_path = _baostock_daily_path(
            root,
            symbol=symbol,
            start_date=start_date,
            end_date=end_date,
            adjustflag=adjustflag,
            observation_context=candidate_obs,
        )
        if exact_path.is_file():
            payload = _read_json_gz(exact_path)
            if payload is not None:
                validated = _validate_baostock_daily_payload(
                    payload,
                    symbol=symbol,
                    req_start=start_date,
                    req_end=end_date,
                    adjustflag=adjustflag,
                    required_fields=required_fields,
                    observation_context=candidate_obs,
                )
                if validated is not None and (
                    response_valid is None or response_valid(validated)
                ):
                    _track_inc("cache_hits", 1)
                    return validated
            saw_corrupt = True

        # 覆盖窗口安全切片：RAW 允许覆盖窗口切片；QFQ 仅允许同一 observation_context 覆盖窗口切片
        if base_dir.is_dir():
            sym_tok = _safe_symbol_token(symbol)
            obs_suffix = f"_obs{candidate_obs}.json.gz" if adjustflag == "2" else None
            req_s = _validate_iso_date(start_date)
            req_e = _validate_iso_date(end_date)
            candidates: list[tuple[int, Path]] = []
            for fp in _list_cached_symbol_files(
                base_dir, sym_tok, obs_suffix=obs_suffix
            ):
                if fp == exact_path or not fp.is_file():
                    continue
                stem = fp.name[:-8]  # strip .json.gz
                parts = stem.split("_")
                # SH_600000_YYYY-MM-DD_YYYY-MM-DD[_obs...]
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
                validated = _validate_baostock_daily_payload(
                    payload,
                    symbol=symbol,
                    req_start=start_date,
                    req_end=end_date,
                    adjustflag=adjustflag,
                    required_fields=required_fields,
                    observation_context=candidate_obs,
                )
                if validated is not None and (
                    response_valid is None or response_valid(validated)
                ):
                    _track_inc("cache_hits", 1)
                    return validated
                saw_corrupt = True

            # 多段无缝拼接命中：RAW3 跨全部合法片段；QFQ2 严格仅限同一 observation_context
            target_dates = _resolve_target_dates(
                start_date, end_date, required_sessions
            )
            if len(target_dates) >= 2:
                valid_segments, seg_corrupt = _scan_valid_baostock_daily_segments(
                    root,
                    symbol=symbol,
                    adjustflag=adjustflag,
                    required_fields=required_fields,
                    target_dates=target_dates,
                    observation_context=candidate_obs,
                    allow_older_qfq_obs=False,
                )
                saw_corrupt = saw_corrupt or seg_corrupt
                if len(valid_segments) >= 2:
                    chosen, uncovered = _greedy_select_covering_segments(
                        valid_segments, target_dates
                    )
                    if not uncovered and chosen:
                        merged = merge_baostock_daily_responses(
                            [item["response"] for item in chosen],
                            symbol=symbol,
                            req_start=start_date,
                            req_end=end_date,
                            adjustflag=adjustflag,
                            required_fields=required_fields,
                        )
                        if merged is not None and (
                            response_valid is None or response_valid(merged)
                        ):
                            _track_inc("cache_hits", 1)
                            return merged

    if saw_corrupt:
        _track_inc("cache_corrupt", 1)
    _track_inc("cache_misses", 1)
    return None


def plan_baostock_daily_cache_gap_fill(
    config: Mapping[str, Any] | None,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    adjustflag: str,
    required_fields: Sequence[str],
    observation_context: str | None = None,
    required_sessions: Sequence[date] | None = None,
) -> dict[str, Any] | None:
    """为未完全命中的单证券规划局部缺口补拉方案。

    - RAW3：复用所有合法已缓存片段，仅向网络请求最小连续缺口子区间；
    - QFQ2：禁止跨观察日拼接旧 QFQ 前缀；无同观察上下文完整缓存时返回 None，
      由调用方直接走 BaoStock 完整区间查询以保证金融数值正确。
    """
    if adjustflag != "3":
        return None
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    target_dates = _resolve_target_dates(start_date, end_date, required_sessions)
    if len(target_dates) < 2:
        return None
    valid_segments, _saw_corrupt = _scan_valid_baostock_daily_segments(
        root,
        symbol=symbol,
        adjustflag="3",
        required_fields=required_fields,
        target_dates=target_dates,
        observation_context=None,
        allow_older_qfq_obs=False,
    )
    if not valid_segments:
        return None

    chosen, uncovered = _greedy_select_covering_segments(valid_segments, target_dates)
    if not chosen or not uncovered or len(uncovered) >= len(target_dates):
        return None
    missing_sorted = sorted(uncovered)
    gap_start = missing_sorted[0]
    gap_end = missing_sorted[-1]
    gap_sessions = [d for d in target_dates if gap_start <= d <= gap_end]
    if not gap_sessions or len(gap_sessions) >= len(target_dates):
        return None

    # 先验证所选缓存片段自身重叠一致
    merged_cached = merge_baostock_daily_responses(
        [item["response"] for item in chosen],
        symbol=symbol,
        req_start=start_date,
        req_end=end_date,
        adjustflag="3",
        required_fields=required_fields,
    )
    if merged_cached is None:
        return None
    return {
        "mode": "RAW_GAP_FILL",
        "cached_segments": [item["response"] for item in chosen],
        "gap_start": gap_start.isoformat(),
        "gap_end": gap_end.isoformat(),
        "gap_session_count": len(gap_sessions),
    }


def write_baostock_daily_cache(
    config: Mapping[str, Any] | None,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    adjustflag: str,
    query_fields: str,
    required_fields: Sequence[str] | None = None,
    symbol_response: Mapping[str, Any],
    sdk_version: str | None,
    observation_context: str | None = None,
    allow_legacy_qfq_cache: bool = False,
) -> Path | None:
    """仅当单证券日线响应完整合法时，原子写入原始响应缓存文件（正式路径禁止写 adjustflag=2）。"""
    if str(adjustflag) == "2" and not allow_legacy_qfq_cache:
        return None
    if (
        symbol_response.get("complete") is not True
        or symbol_response.get("status") != "RESPONSE_RECEIVED"
        or symbol_response.get("query_error_code") != "0"
    ):
        return None
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    obs_ctx = (
        observation_context or current_observation_date_str(config)
        if adjustflag == "2"
        else None
    )
    target = _baostock_daily_path(
        root,
        symbol=symbol,
        start_date=start_date,
        end_date=end_date,
        adjustflag=adjustflag,
        observation_context=obs_ctx,
    )
    response_fields = list(
        symbol_response.get("raw_response_fields")
        or symbol_response.get("response_fields")
        or ()
    )
    raw_row_values = list(symbol_response.get("raw_row_values") or ())
    payload: dict[str, Any] = {
        "cache_schema": _BAOSTOCK_DAILY_SCHEMA,
        "source": "BAOSTOCK",
        "api": "query_history_k_data_plus",
        "symbol": symbol,
        "source_code": f"{symbol[:2].lower()}.{symbol[3:]}",
        "start_date": start_date,
        "end_date": end_date,
        "frequency": "d",
        "adjustflag": adjustflag,
        "coordinate": "RAW_UNADJUSTED" if adjustflag == "3" else "FORWARD_ADJUSTED",
        "observation_context": obs_ctx,
        "query_fields": query_fields,
        "response_fields": response_fields,
        "query_error_code": str(symbol_response.get("query_error_code") or "0"),
        "query_error_message": str(symbol_response.get("query_error_message") or ""),
        "complete": True,
        "sdk_version": sdk_version,
        "request_started_at": symbol_response.get("request_started_at"),
        "request_completed_at": symbol_response.get("request_completed_at"),
        "capture_clock_role": symbol_response.get("capture_clock_role"),
        "raw_row_values": raw_row_values,
    }
    raw_row_clocks = symbol_response.get("row_completed_at_by_date")
    if raw_row_clocks is not None:
        if not isinstance(raw_row_clocks, Mapping):
            return None
        payload["row_completed_at_by_date"] = {
            str(k): str(v) for k, v in sorted(raw_row_clocks.items())
        }
    req_fields = (
        tuple(required_fields)
        if required_fields is not None
        else tuple(f for f in query_fields.split(",") if f) or tuple(response_fields)
    )
    if (
        _validate_baostock_daily_payload(
            payload,
            symbol=symbol,
            req_start=start_date,
            req_end=end_date,
            adjustflag=adjustflag,
            required_fields=req_fields,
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


# ---------------------------------------------------------------------------
# 1b. BaoStock 按日全市场日线（query_daily_history_k_AStock）与每日复权因子
#     （query_daily_adjust_factor）原始响应缓存
# ---------------------------------------------------------------------------

_BAOSTOCK_MARKET_DAY_K_SCHEMA = "BAOSTOCK_MARKET_DAY_K_RAW_CACHE/R1"
_BAOSTOCK_MARKET_DAY_ADJ_SCHEMA = "BAOSTOCK_MARKET_DAY_ADJUST_FACTOR_RAW_CACHE/R1"
_BAOSTOCK_SYMBOL_ADJ_SCHEMA = "BAOSTOCK_SYMBOL_ADJUST_FACTOR_RAW_CACHE/R1"
_MARKET_DAY_K_REQUIRED_FIELDS = frozenset(
    ("date", "code", "open", "high", "low", "close", "preclose", "adjustflag")
)
_MARKET_DAY_ADJ_REQUIRED_FIELDS = frozenset(
    ("code", "dividOperateDate", "foreAdjustFactor")
)


def _baostock_market_day_path(root: Path, *, kind: str, session_date: str) -> Path:
    day_obj = date.fromisoformat(session_date)
    ym = day_obj.strftime("%Y-%m")
    return root / "baostock" / "market_day" / kind / ym / f"{session_date}.json.gz"


def _validate_baostock_market_day_k_payload(
    payload: Mapping[str, Any],
    *,
    session_date: str,
) -> dict[str, Any] | None:
    """校验按日全市场未复权日线原始缓存载荷的字段、行长、日期、坐标、唯一性与捕获时钟。"""
    if (
        not isinstance(payload, Mapping)
        or payload.get("cache_schema") != _BAOSTOCK_MARKET_DAY_K_SCHEMA
        or payload.get("source") != "BAOSTOCK"
        or payload.get("api") != "query_daily_history_k_AStock"
        or payload.get("session_date") != session_date
        or payload.get("complete") is not True
        or payload.get("query_error_code") != "0"
    ):
        return None
    try:
        _validate_iso_date(session_date)
    except SourceCacheError:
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
        or any(not isinstance(f, str) or not f for f in fields)
        or len(fields) != len(set(fields))
        or not _MARKET_DAY_K_REQUIRED_FIELDS.issubset(fields)
        or not isinstance(raw_rows, list)
        or not raw_rows
    ):
        return None
    field_count = len(fields)
    date_idx = fields.index("date")
    code_idx = fields.index("code")
    adj_idx = fields.index("adjustflag")
    seen_codes: dict[str, list[str]] = {}
    validated_rows: list[list[str]] = []
    for item in raw_rows:
        if (
            not isinstance(item, list)
            or len(item) != field_count
            or any(not isinstance(cell, str) for cell in item)
        ):
            return None
        if item[date_idx] != session_date or item[adj_idx] != "3":
            return None
        code_key = item[code_idx].strip().lower()
        if not code_key:
            return None
        prev_row = seen_codes.get(code_key)
        if prev_row is not None:
            # 同日同证券重复且内容冲突一律拒收
            if prev_row != item:
                return None
            continue
        seen_codes[code_key] = item
        validated_rows.append(list(item))
    if not validated_rows:
        return None
    return {
        "status": "RESPONSE_RECEIVED",
        "complete": True,
        "session_date": session_date,
        "query_error_code": "0",
        "query_error_message": str(payload.get("query_error_message") or ""),
        "response_fields": tuple(fields),
        "raw_row_values": validated_rows,
        "request_started_at": str(payload["request_started_at"]),
        "request_completed_at": str(payload["request_completed_at"]),
        "sdk_version": payload.get("sdk_version"),
        "cache_hit": True,
    }


def _is_market_day_adjust_factor_clock_ready(
    completed_iso: str,
    session_date: str,
    *,
    has_rows: bool = False,
) -> bool:
    """确认按日复权因子捕获完成时刻满足就绪门槛：

    - 非空合法当日按日清单（has_rows=True）：允许当日收盘 15:00 后合法缓存与复用（如 18:00:32 / 18:10）；
    - 空按日清单（has_rows=False）：仍须不早于北京时间 18:30 盘后就绪门槛，绝不将早于 18:30 的空响应缓存为真零事件。
    """
    from stock_a.application.trading_day_resolver import (
        BAOSTOCK_READY_HOUR,
        BAOSTOCK_READY_MINUTE,
        SHANGHAI_TZ,
    )

    try:
        completed_dt = datetime.fromisoformat(completed_iso)
        day = date.fromisoformat(session_date)
    except ValueError:
        return False
    if completed_dt.tzinfo is None:
        return False
    if has_rows:
        ready_dt = datetime(day.year, day.month, day.day, 15, 0, tzinfo=SHANGHAI_TZ)
    else:
        ready_dt = datetime(
            day.year,
            day.month,
            day.day,
            BAOSTOCK_READY_HOUR,
            BAOSTOCK_READY_MINUTE,
            tzinfo=SHANGHAI_TZ,
        )
    return completed_dt.astimezone(SHANGHAI_TZ) >= ready_dt


def _validate_baostock_market_day_adjust_factor_payload(
    payload: Mapping[str, Any],
    *,
    session_date: str,
) -> dict[str, Any] | None:
    """校验按日全市场复权因子原始缓存载荷的字段、数值、重复冲突、除权日期与盘后就绪捕获时钟。"""
    from stock_a.sources.baostock.adjust_factors import (
        BaoAdjustFactorError,
        normalize_daily_adjust_factor_rows,
    )

    if (
        not isinstance(payload, Mapping)
        or payload.get("cache_schema") != _BAOSTOCK_MARKET_DAY_ADJ_SCHEMA
        or payload.get("source") != "BAOSTOCK"
        or payload.get("api") != "query_daily_adjust_factor"
        or payload.get("session_date") != session_date
        or payload.get("complete") is not True
        or payload.get("query_error_code") != "0"
    ):
        return None
    try:
        day_obj = _validate_iso_date(session_date)
    except SourceCacheError:
        return None
    started_raw = payload.get("request_started_at")
    completed_raw = payload.get("request_completed_at")
    if not _is_valid_tz_iso(started_raw) or not _is_valid_tz_iso(completed_raw):
        return None
    try:
        started_dt = datetime.fromisoformat(str(started_raw))
        completed_dt = datetime.fromisoformat(str(completed_raw))
    except ValueError:
        return None
    if completed_dt < started_dt:
        return None
    fields = payload.get("response_fields")
    raw_rows = payload.get("raw_row_values")
    if (
        not isinstance(fields, list)
        or not fields
        or any(not isinstance(f, str) or not f for f in fields)
        or len(fields) != len(set(fields))
        or not _MARKET_DAY_ADJ_REQUIRED_FIELDS.issubset(fields)
        or not isinstance(raw_rows, list)
    ):
        return None
    field_count = len(fields)
    validated_rows: list[list[str]] = []
    for item in raw_rows:
        if (
            not isinstance(item, list)
            or len(item) != field_count
            or any(not isinstance(cell, str) for cell in item)
        ):
            return None
        validated_rows.append(list(item))
    try:
        parsed_day = normalize_daily_adjust_factor_rows(
            fields,
            validated_rows,
            session_date=day_obj,
        )
    except BaoAdjustFactorError:
        return None
    if not _is_market_day_adjust_factor_clock_ready(
        str(completed_raw),
        session_date,
        has_rows=int(parsed_day.get("total_row_count") or 0) > 0,
    ):
        return None
    return {
        "status": "RESPONSE_RECEIVED",
        "complete": True,
        "session_date": session_date,
        "query_error_code": "0",
        "query_error_message": str(payload.get("query_error_message") or ""),
        "response_fields": tuple(fields),
        "raw_row_values": validated_rows,
        "request_started_at": str(started_raw),
        "request_completed_at": str(completed_raw),
        "sdk_version": payload.get("sdk_version"),
        "cache_hit": True,
    }


def read_baostock_market_day_k_cache(
    config: Mapping[str, Any] | None,
    *,
    session_date: str,
) -> dict[str, Any] | None:
    """读取指定交易日全市场未复权日线原始缓存；缺损或损坏返回 None。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    path = _baostock_market_day_path(root, kind="raw3", session_date=session_date)
    if not path.is_file():
        _track_inc("cache_misses", 1)
        return None
    payload = _read_json_gz(path)
    validated = _validate_baostock_market_day_k_payload(
        payload, session_date=session_date
    )
    if validated is None:
        _track_inc("cache_corrupt", 1)
        return None
    _track_inc("cache_hits", 1)
    return validated


def write_baostock_market_day_k_cache(
    config: Mapping[str, Any] | None,
    *,
    session_date: str,
    response: Mapping[str, Any],
    sdk_version: str | None = None,
) -> Path | None:
    """原子写入指定交易日全市场未复权日线原始响应缓存（写入前通过完整结构校验）。"""
    if (
        response.get("complete") is not True
        or response.get("status") != "RESPONSE_RECEIVED"
        or response.get("query_error_code") != "0"
    ):
        return None
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    target = _baostock_market_day_path(root, kind="raw3", session_date=session_date)
    payload: dict[str, Any] = {
        "cache_schema": _BAOSTOCK_MARKET_DAY_K_SCHEMA,
        "source": "BAOSTOCK",
        "api": "query_daily_history_k_AStock",
        "session_date": session_date,
        "query_error_code": "0",
        "query_error_message": str(response.get("query_error_message") or ""),
        "complete": True,
        "sdk_version": sdk_version or response.get("sdk_version"),
        "request_started_at": response.get("request_started_at"),
        "request_completed_at": response.get("request_completed_at"),
        "response_fields": list(response.get("response_fields") or ()),
        "raw_row_values": [list(r) for r in (response.get("raw_row_values") or ())],
    }
    if (
        _validate_baostock_market_day_k_payload(payload, session_date=session_date)
        is None
    ):
        return None
    _track_phase("CACHE_WRITE")
    _atomic_write_json_gz(target, payload)
    _track_inc("cache_writes", 1)
    return target


def read_baostock_market_day_adjust_factor_cache(
    config: Mapping[str, Any] | None,
    *,
    session_date: str,
) -> dict[str, Any] | None:
    """读取指定交易日全市场复权因子原始缓存；缺损或损坏返回 None。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    path = _baostock_market_day_path(
        root, kind="adjust_factor", session_date=session_date
    )
    if not path.is_file():
        _track_inc("cache_misses", 1)
        return None
    payload = _read_json_gz(path)
    validated = _validate_baostock_market_day_adjust_factor_payload(
        payload, session_date=session_date
    )
    if validated is None:
        _track_inc("cache_corrupt", 1)
        return None
    _track_inc("cache_hits", 1)
    return validated


def write_baostock_market_day_adjust_factor_cache(
    config: Mapping[str, Any] | None,
    *,
    session_date: str,
    response: Mapping[str, Any],
    sdk_version: str | None = None,
) -> Path | None:
    """原子写入指定交易日全市场复权因子原始响应缓存（写入前通过完整结构校验）。"""
    if (
        response.get("complete") is not True
        or response.get("status") != "RESPONSE_RECEIVED"
        or response.get("query_error_code") != "0"
    ):
        return None
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    target = _baostock_market_day_path(
        root, kind="adjust_factor", session_date=session_date
    )
    payload: dict[str, Any] = {
        "cache_schema": _BAOSTOCK_MARKET_DAY_ADJ_SCHEMA,
        "source": "BAOSTOCK",
        "api": "query_daily_adjust_factor",
        "session_date": session_date,
        "query_error_code": "0",
        "query_error_message": str(response.get("query_error_message") or ""),
        "complete": True,
        "sdk_version": sdk_version or response.get("sdk_version"),
        "request_started_at": response.get("request_started_at"),
        "request_completed_at": response.get("request_completed_at"),
        "response_fields": list(response.get("response_fields") or ()),
        "raw_row_values": [list(r) for r in (response.get("raw_row_values") or ())],
    }
    if (
        _validate_baostock_market_day_adjust_factor_payload(
            payload, session_date=session_date
        )
        is None
    ):
        return None
    _track_phase("CACHE_WRITE")
    _atomic_write_json_gz(target, payload)
    _track_inc("cache_writes", 1)
    return target


# ---------------------------------------------------------------------------
# 1c. BaoStock 单股完整历史复权因子（query_adjust_factor）原始响应缓存
# ---------------------------------------------------------------------------


def _baostock_symbol_adjust_factor_path(
    root: Path,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    observation_context: str,
) -> Path:
    tok = _safe_symbol_token(symbol)
    bucket = _symbol_bucket_name(tok)
    return (
        root
        / "baostock"
        / "adjust_factor"
        / bucket
        / f"{tok}_{start_date}_{end_date}_obs{observation_context}.json.gz"
    )


def _validate_baostock_symbol_adjust_factor_payload(
    payload: Mapping[str, Any],
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    observation_context: str,
) -> dict[str, Any] | None:
    """校验单股完整历史复权因子原始缓存：严格验收观察基准、范围、代码、正 Decimal 与时钟。"""
    from stock_a.sources.baostock.adjust_factors import (
        BaoAdjustFactorError,
        normalize_symbol_adjust_factor_rows,
    )

    if (
        not isinstance(payload, Mapping)
        or payload.get("cache_schema") != _BAOSTOCK_SYMBOL_ADJ_SCHEMA
        or payload.get("source") != "BAOSTOCK"
        or payload.get("api") != "query_adjust_factor"
        or payload.get("symbol") != symbol
        or payload.get("start_date") != start_date
        or payload.get("end_date") != end_date
        or payload.get("observation_context") != observation_context
        or payload.get("complete") is not True
        or payload.get("query_error_code") != "0"
    ):
        return None
    try:
        start_obj = _validate_iso_date(start_date)
        end_obj = _validate_iso_date(end_date)
        _validate_iso_date(observation_context)
    except SourceCacheError:
        return None
    if start_obj > end_obj:
        return None
    started_raw = payload.get("request_started_at")
    completed_raw = payload.get("request_completed_at")
    if not _is_valid_tz_iso(started_raw) or not _is_valid_tz_iso(completed_raw):
        return None
    try:
        started_dt = datetime.fromisoformat(str(started_raw))
        completed_dt = datetime.fromisoformat(str(completed_raw))
    except ValueError:
        return None
    if completed_dt < started_dt:
        return None
    fields = payload.get("response_fields")
    raw_rows = payload.get("raw_row_values")
    if (
        not isinstance(fields, list)
        or not fields
        or any(not isinstance(f, str) or not f for f in fields)
        or len(fields) != len(set(fields))
        or not _MARKET_DAY_ADJ_REQUIRED_FIELDS.issubset(fields)
        or not isinstance(raw_rows, list)
    ):
        return None
    field_count = len(fields)
    validated_rows: list[list[str]] = []
    for item in raw_rows:
        if (
            not isinstance(item, list)
            or len(item) != field_count
            or any(not isinstance(cell, str) for cell in item)
        ):
            return None
        validated_rows.append(list(item))
    try:
        normalize_symbol_adjust_factor_rows(
            symbol,
            fields,
            validated_rows,
            start_date=start_obj,
            end_date=end_obj,
        )
    except BaoAdjustFactorError:
        return None
    return {
        "status": "RESPONSE_RECEIVED",
        "complete": True,
        "symbol": symbol,
        "source_code": symbol.lower(),
        "start_date": start_date,
        "end_date": end_date,
        "observation_context": observation_context,
        "query_error_code": "0",
        "query_error_message": str(payload.get("query_error_message") or ""),
        "response_fields": tuple(fields),
        "raw_row_values": validated_rows,
        "request_started_at": str(started_raw),
        "request_completed_at": str(completed_raw),
        "sdk_version": payload.get("sdk_version"),
        "cache_hit": True,
    }


def read_baostock_adjust_factor_cache(
    config: Mapping[str, Any] | None,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    observation_context: str,
) -> dict[str, Any] | None:
    """读取并重验指定观察基准下的单股完整历史复权因子原始缓存；旧观察绝不冒充新基准。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return None
    _track_phase("CACHE_READ")
    path = _baostock_symbol_adjust_factor_path(
        root,
        symbol=symbol,
        start_date=start_date,
        end_date=end_date,
        observation_context=observation_context,
    )
    if not path.is_file():
        _track_inc("cache_misses", 1)
        return None
    payload = _read_json_gz(path)
    validated = _validate_baostock_symbol_adjust_factor_payload(
        payload,
        symbol=symbol,
        start_date=start_date,
        end_date=end_date,
        observation_context=observation_context,
    )
    if validated is None:
        _track_inc("cache_corrupt", 1)
        return None
    _track_inc("cache_hits", 1)
    return validated


def write_baostock_adjust_factor_cache(
    config: Mapping[str, Any] | None,
    *,
    symbol: str,
    start_date: str,
    end_date: str,
    observation_context: str,
    response: Mapping[str, Any],
    sdk_version: str | None = None,
) -> Path | None:
    """仅当单股完整历史复权因子响应完整合法时，原子写入原始响应缓存。"""
    if (
        response.get("complete") is not True
        or response.get("status") != "RESPONSE_RECEIVED"
        or response.get("query_error_code") != "0"
    ):
        return None
    root = resolve_active_cache_root(config, create_if_missing=True)
    if root is None:
        return None
    target = _baostock_symbol_adjust_factor_path(
        root,
        symbol=symbol,
        start_date=start_date,
        end_date=end_date,
        observation_context=observation_context,
    )
    payload: dict[str, Any] = {
        "cache_schema": _BAOSTOCK_SYMBOL_ADJ_SCHEMA,
        "source": "BAOSTOCK",
        "api": "query_adjust_factor",
        "symbol": symbol,
        "source_code": symbol.lower(),
        "start_date": start_date,
        "end_date": end_date,
        "observation_context": observation_context,
        "query_error_code": "0",
        "query_error_message": str(response.get("query_error_message") or ""),
        "complete": True,
        "sdk_version": sdk_version or response.get("sdk_version"),
        "request_started_at": response.get("request_started_at"),
        "request_completed_at": response.get("request_completed_at"),
        "response_fields": list(response.get("response_fields") or ()),
        "raw_row_values": [list(r) for r in (response.get("raw_row_values") or ())],
    }
    if (
        _validate_baostock_symbol_adjust_factor_payload(
            payload,
            symbol=symbol,
            start_date=start_date,
            end_date=end_date,
            observation_context=observation_context,
        )
        is None
    ):
        return None
    _track_phase("CACHE_WRITE")
    _atomic_write_json_gz(target, payload)
    _track_inc("cache_writes", 1)
    return target


def _parse_daily_cache_filename(
    filename: str, *, adjustflag: str
) -> tuple[str, date, date, str | None] | None:
    if not filename.endswith(".json.gz"):
        return None
    parts = filename[:-8].split("_")
    if len(parts) < 4:
        return None
    sym_tok = f"{parts[0]}_{parts[1]}"
    if not re.fullmatch(r"(SH|SZ|BJ)_[0-9]{6}", sym_tok):
        return None
    try:
        cs = date.fromisoformat(parts[2])
        ce = date.fromisoformat(parts[3])
    except ValueError:
        return None
    if adjustflag == "2":
        if len(parts) < 5 or not parts[4].startswith("obs"):
            return None
        obs = parts[4][3:]
        if not _OBS_CTX_RE.fullmatch(obs):
            return None
        return sym_tok, cs, ce, obs
    return sym_tok, cs, ce, None


_CACHE_MAINTENANCE_LOCK = threading.Lock()


def _symbol_from_token(sym_tok: str) -> str:
    return f"{sym_tok[:2]}.{sym_tok[3:]}"


def _validated_daily_cache_file(
    fp: Path,
    *,
    sym_tok: str,
    cs: date,
    ce: date,
    adjustflag: str,
    obs: str | None,
) -> dict[str, Any] | None:
    """复用现役 payload 校验合同，核验缓存文件完整性、证券/坐标匹配与声明日期边界。"""
    payload = _read_json_gz(fp)
    if payload is None:
        return None
    if (
        payload.get("start_date") != cs.isoformat()
        or payload.get("end_date") != ce.isoformat()
    ):
        return None
    symbol = _symbol_from_token(sym_tok)
    return _validate_baostock_daily_payload(
        payload,
        symbol=symbol,
        req_start=cs.isoformat(),
        req_end=ce.isoformat(),
        adjustflag=adjustflag,
        required_fields=("date", "code", "adjustflag"),
        observation_context=obs if adjustflag == "2" else None,
    )


def _validated_daily_covers(
    superset_resp: Mapping[str, Any],
    superset_start: date,
    superset_end: date,
    sub_resp: Mapping[str, Any],
    sub_start: date,
    sub_end: date,
) -> bool:
    """严格证明已校验的大区间（或目标）缓存文件在字段、坐标与真实会话行内容上完整覆盖子文件。"""
    if not (superset_start <= sub_start <= sub_end <= superset_end):
        return False
    if superset_resp.get("adjustflag") != sub_resp.get(
        "adjustflag"
    ) or superset_resp.get("coordinate") != sub_resp.get("coordinate"):
        return False
    if superset_resp.get("adjustflag") == "2" and (
        superset_resp.get("observation_context") != sub_resp.get("observation_context")
    ):
        return False
    super_fields = superset_resp.get("response_fields")
    sub_fields = sub_resp.get("response_fields")
    if not isinstance(super_fields, list) or not isinstance(sub_fields, list):
        return False
    if not set(sub_fields).issubset(set(super_fields)):
        return False
    super_rows = superset_resp.get("rows")
    sub_rows = sub_resp.get("rows")
    if not isinstance(super_rows, list) or not isinstance(sub_rows, list):
        return False
    super_by_date: dict[str, Mapping[str, Any]] = {}
    for row in super_rows:
        if not isinstance(row, Mapping):
            return False
        d = row.get("date")
        if not isinstance(d, str):
            return False
        super_by_date[d] = row
    for sub_row in sub_rows:
        if not isinstance(sub_row, Mapping):
            return False
        d = sub_row.get("date")
        if not isinstance(d, str):
            return False
        matched = super_by_date.get(d)
        if matched is None:
            return False
        for field in sub_fields:
            if matched.get(field) != sub_row.get(field):
                return False
    return True


@contextmanager
def _source_cache_maintenance_guard(
    config: Mapping[str, Any] | None,
    root: Path,
    *,
    dry_run: bool,
    operation_label: str,
) -> Iterator[None]:
    """保护来源缓存维护操作，防止与运行中数据任务或进程内并发维护冲突。"""
    del root
    if dry_run:
        yield
        return
    if isinstance(config, Mapping) and "postgresql" in config:
        from stock_a.storage.postgres import data_jobs as data_job_pg

        try:
            running_job = data_job_pg.read_running_job(config)
        except Exception as exc:  # noqa: BLE001
            raise SourceCacheError(
                "SOURCE_CACHE_MAINTENANCE_PG_CHECK_FAILED",
                f"无法核实当前是否有运行中的数据任务，已拒绝{operation_label}：{exc}",
            ) from exc
        if running_job is not None:
            raise SourceCacheError(
                "SOURCE_CACHE_MAINTENANCE_WHILE_RUNNING",
                f"数据任务运行中禁止{operation_label}，请等待当前任务结束后再操作。",
            )
    if not _CACHE_MAINTENANCE_LOCK.acquire(blocking=False):
        raise SourceCacheError(
            "SOURCE_CACHE_MAINTENANCE_BUSY",
            f"已有进行中的来源缓存维护操作，拒绝并发{operation_label}。",
        )
    try:
        yield
    finally:
        _CACHE_MAINTENANCE_LOCK.release()


def reorganize_baostock_daily_cache_buckets(
    config: Mapping[str, Any] | None,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """将历史平铺在 raw3/ 与 qfq2/ 根目录的日线缓存同盘原子归位至二级分桶子目录。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return {
            "status": "SKIPPED_DISABLED",
            "dry_run": dry_run,
            "moved_raw3": 0,
            "moved_qfq2": 0,
            "deduped_existing": 0,
            "skipped_unsafe": 0,
            "failed_ops": 0,
        }
    moved_raw3 = 0
    moved_qfq2 = 0
    deduped = 0
    skipped_unsafe = 0
    failed_ops = 0
    with _source_cache_maintenance_guard(
        config, root, dry_run=dry_run, operation_label="整理来源缓存目录"
    ):
        for adjustflag in ("3", "2"):
            base_dir = _baostock_daily_dir(root, adjustflag)
            if not base_dir.is_dir():
                continue
            try:
                entries = list(os.scandir(base_dir))
            except OSError:
                continue
            for entry in entries:
                if not entry.is_file():
                    continue
                parsed = _parse_daily_cache_filename(entry.name, adjustflag=adjustflag)
                if parsed is None:
                    continue
                sym_tok, cs, ce, obs = parsed
                bucket = _symbol_bucket_name(sym_tok)
                dest_dir = (
                    base_dir / f"obs{obs}" / bucket
                    if adjustflag == "2" and obs
                    else base_dir / bucket
                )
                dest = dest_dir / entry.name
                src = Path(entry.path)
                if dest.exists():
                    # 目标文件存在绝不等于源文件冗余：须证明目标与源均合法且目标完整等价覆盖源。
                    src_val = _validated_daily_cache_file(
                        src,
                        sym_tok=sym_tok,
                        cs=cs,
                        ce=ce,
                        adjustflag=adjustflag,
                        obs=obs,
                    )
                    dest_val = _validated_daily_cache_file(
                        dest,
                        sym_tok=sym_tok,
                        cs=cs,
                        ce=ce,
                        adjustflag=adjustflag,
                        obs=obs,
                    )
                    if (
                        src_val is None
                        or dest_val is None
                        or not _validated_daily_covers(
                            dest_val, cs, ce, src_val, cs, ce
                        )
                    ):
                        skipped_unsafe += 1
                        continue
                    if dry_run:
                        deduped += 1
                        continue
                    try:
                        src.unlink()
                    except OSError:
                        failed_ops += 1
                    else:
                        deduped += 1
                    continue
                if dry_run:
                    if adjustflag == "3":
                        moved_raw3 += 1
                    else:
                        moved_qfq2 += 1
                    continue
                try:
                    dest_dir.mkdir(parents=True, exist_ok=True)
                    os.replace(str(src), str(dest))
                except OSError:
                    failed_ops += 1
                else:
                    if adjustflag == "3":
                        moved_raw3 += 1
                    else:
                        moved_qfq2 += 1
    if not dry_run and (moved_raw3 or moved_qfq2 or deduped):
        clear_local_cache_dir_index()
    return {
        "status": "OK" if failed_ops == 0 else "PARTIAL",
        "dry_run": dry_run,
        "moved_raw3": moved_raw3,
        "moved_qfq2": moved_qfq2,
        "deduped_existing": deduped,
        "skipped_unsafe": skipped_unsafe,
        "failed_ops": failed_ops,
    }


def prune_baostock_daily_cache(
    config: Mapping[str, Any] | None,
    *,
    keep_recent_qfq_obs_count: int = 5,
    prune_covered_raw3: bool = True,
    dry_run: bool = False,
) -> dict[str, Any]:
    """清理过期 QFQ2 观察日目录/文件与被更大区间完全覆盖的冗余 RAW3 切片。"""
    root = resolve_active_cache_root(config, create_if_missing=False)
    if root is None:
        return {
            "status": "SKIPPED_DISABLED",
            "dry_run": dry_run,
            "keep_recent_qfq_obs_count": max(1, int(keep_recent_qfq_obs_count)),
            "removed_qfq_files": 0,
            "removed_raw3_files": 0,
            "removed_adjust_factor_files": 0,
            "freed_bytes": 0,
            "skipped_unsafe": 0,
            "failed_ops": 0,
        }
    keep_n = max(1, int(keep_recent_qfq_obs_count))
    removed_qfq = 0
    removed_raw3 = 0
    removed_adjust_factor = 0
    freed_bytes = 0
    skipped_unsafe = 0
    failed_ops = 0

    with _source_cache_maintenance_guard(
        config, root, dry_run=dry_run, operation_label="清理来源缓存文件"
    ):
        # 1. 清理过期 QFQ2（仅保留最近 keep_n 个观察日）
        qfq_base = _baostock_daily_dir(root, "2")
        if qfq_base.is_dir():
            obs_contexts: set[str] = set()
            obs_dirs: dict[str, Path] = {}
            flat_qfq_files: list[tuple[str, Path]] = []
            try:
                for entry in os.scandir(qfq_base):
                    if entry.is_dir() and entry.name.startswith("obs"):
                        obs_val = entry.name[3:]
                        if _OBS_CTX_RE.fullmatch(obs_val):
                            obs_contexts.add(obs_val)
                            obs_dirs[obs_val] = Path(entry.path)
                    elif entry.is_file():
                        parsed = _parse_daily_cache_filename(entry.name, adjustflag="2")
                        if parsed is not None and parsed[3]:
                            obs_contexts.add(parsed[3])
                            flat_qfq_files.append((parsed[3], Path(entry.path)))
            except OSError:
                pass
            keep_obs = set(sorted(obs_contexts, reverse=True)[:keep_n])
            for obs_val, obs_path in obs_dirs.items():
                if obs_val in keep_obs:
                    continue
                for root_dir, _dirs, files in os.walk(obs_path, topdown=False):
                    for fname in files:
                        fp = Path(root_dir) / fname
                        try:
                            fsize = fp.stat().st_size
                        except OSError:
                            fsize = 0
                        if dry_run:
                            freed_bytes += fsize
                            removed_qfq += 1
                            continue
                        try:
                            fp.unlink()
                        except OSError:
                            failed_ops += 1
                        else:
                            freed_bytes += fsize
                            removed_qfq += 1
                    if not dry_run:
                        try:
                            os.rmdir(root_dir)
                        except OSError:
                            pass
            for obs_val, fp in flat_qfq_files:
                if obs_val in keep_obs:
                    continue
                try:
                    fsize = fp.stat().st_size
                except OSError:
                    fsize = 0
                if dry_run:
                    freed_bytes += fsize
                    removed_qfq += 1
                    continue
                try:
                    fp.unlink()
                except OSError:
                    failed_ops += 1
                else:
                    freed_bytes += fsize
                    removed_qfq += 1

        # 2. 清理已被同一证券更大区间完全覆盖的冗余 RAW3 切片
        raw_base = _baostock_daily_dir(root, "3")
        if prune_covered_raw3 and raw_base.is_dir():
            by_sym: dict[str, list[tuple[date, date, Path]]] = {}
            for root_dir, _dirs, files in os.walk(raw_base):
                for fname in files:
                    parsed = _parse_daily_cache_filename(fname, adjustflag="3")
                    if parsed is None:
                        continue
                    sym_tok, cs, ce, _ = parsed
                    by_sym.setdefault(sym_tok, []).append(
                        (cs, ce, Path(root_dir) / fname)
                    )
            for sym_tok, items in by_sym.items():
                if len(items) <= 1:
                    continue
                # 按跨度降序排列，严格校验双方 payload 合法性、证券/坐标与真实会话行覆盖。
                items.sort(key=lambda x: ((x[1] - x[0]).days, x[1]), reverse=True)
                kept: list[tuple[date, date, dict[str, Any], Path]] = []
                for cs, ce, fp in items:
                    cur_val = _validated_daily_cache_file(
                        fp,
                        sym_tok=sym_tok,
                        cs=cs,
                        ce=ce,
                        adjustflag="3",
                        obs=None,
                    )
                    if cur_val is None:
                        # 无法校验合法性的文件保守保留，既不作为覆盖基准也不盲删。
                        skipped_unsafe += 1
                        continue
                    filename_covered = any(
                        ks <= cs and ce <= ke for ks, ke, _kval, _kfp in kept
                    )
                    strictly_covered = any(
                        _validated_daily_covers(kval, ks, ke, cur_val, cs, ce)
                        for ks, ke, kval, _kfp in kept
                    )
                    if strictly_covered:
                        try:
                            fsize = fp.stat().st_size
                        except OSError:
                            fsize = 0
                        if dry_run:
                            freed_bytes += fsize
                            removed_raw3 += 1
                            continue
                        try:
                            fp.unlink()
                        except OSError:
                            failed_ops += 1
                        else:
                            freed_bytes += fsize
                            removed_raw3 += 1
                    else:
                        if filename_covered:
                            skipped_unsafe += 1
                        kept.append((cs, ce, cur_val, fp))

        # 3. 清理过期单股官方复权因子缓存（仅保留最近 keep_n 个观察日）
        adj_base = root / "baostock" / "adjust_factor"
        if adj_base.is_dir():
            adj_obs_contexts: set[str] = set()
            adj_files: list[tuple[str, Path]] = []
            for root_dir, _dirs, files in os.walk(adj_base):
                for fname in files:
                    if not fname.endswith(".json.gz") or "_obs" not in fname:
                        continue
                    stem = fname[: -len(".json.gz")]
                    obs_val = stem.rsplit("_obs", 1)[-1]
                    if _OBS_CTX_RE.fullmatch(obs_val):
                        adj_obs_contexts.add(obs_val)
                        adj_files.append((obs_val, Path(root_dir) / fname))
            keep_adj_obs = set(sorted(adj_obs_contexts, reverse=True)[:keep_n])
            for obs_val, fp in adj_files:
                if obs_val in keep_adj_obs:
                    continue
                try:
                    fsize = fp.stat().st_size
                except OSError:
                    fsize = 0
                if dry_run:
                    freed_bytes += fsize
                    removed_adjust_factor += 1
                    continue
                try:
                    fp.unlink()
                except OSError:
                    failed_ops += 1
                else:
                    freed_bytes += fsize
                    removed_adjust_factor += 1

    if not dry_run and (removed_qfq or removed_raw3 or removed_adjust_factor):
        clear_local_cache_dir_index()
    return {
        "status": "OK" if failed_ops == 0 else "PARTIAL",
        "dry_run": dry_run,
        "keep_recent_qfq_obs_count": keep_n,
        "removed_qfq_files": removed_qfq,
        "removed_raw3_files": removed_raw3,
        "removed_adjust_factor_files": removed_adjust_factor,
        "freed_bytes": freed_bytes,
        "skipped_unsafe": skipped_unsafe,
        "failed_ops": failed_ops,
    }
