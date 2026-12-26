"""Tushare Pro V2 JSON 安全序列化器（零 NaN/Inf、日期 ISO 化与统一快照信封）。"""

from __future__ import annotations

import json
import math
from datetime import date, datetime
from decimal import Decimal
from typing import Any


def sanitize_json_value(obj: Any) -> Any:
    """递归清洗 NaN/±Inf 为 None，转换 date/datetime/Decimal 为严格 JSON 安全值。"""
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, Decimal):
        if obj.is_nan() or obj.is_infinite():
            return None
        return float(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, date):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {str(k): sanitize_json_value(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [sanitize_json_value(v) for v in obj]
    return str(obj)


def dumps_strict_json(payload: Any) -> bytes:
    """以 allow_nan=False 严格序列化为 UTF-8 JSON 字节流。"""
    cleaned = sanitize_json_value(payload)
    return json.dumps(cleaned, ensure_ascii=False, allow_nan=False).encode("utf-8")


def build_v2_envelope(
    data: dict[str, Any],
    *,
    snapshot_seq: int = 0,
    trade_date: date | str | None = None,
    schema_contract_version: str | None = None,
    state: str | None = None,
) -> dict[str, Any]:
    """为全部 V2 API 响应统一附加 ok、state、snapshot_seq、schema_contract_version 与 trade_date 信封字段。"""
    td_str = (
        trade_date.isoformat()
        if isinstance(trade_date, date)
        else (str(trade_date) if trade_date is not None else None)
    )
    envelope: dict[str, Any] = {
        "ok": True,
        "state": state
        if state is not None
        else str(data.get("state") or data.get("status") or "READY"),
        "snapshot_seq": int(snapshot_seq),
        "trade_date": td_str,
    }
    if schema_contract_version is not None:
        envelope["schema_contract_version"] = str(schema_contract_version)
    envelope.update(data)
    if "state" not in envelope or envelope["state"] is None:
        envelope["state"] = "READY"
    if "schema_contract_version" not in envelope:
        envelope["schema_contract_version"] = None
    return sanitize_json_value(envelope)


__all__ = [
    "build_v2_envelope",
    "dumps_strict_json",
    "sanitize_json_value",
]
