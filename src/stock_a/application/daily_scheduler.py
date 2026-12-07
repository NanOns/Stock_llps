"""盘后数据日更定时自动触发配置持久化与时间窗口判定。

- 配置文件保存于运行数据根 `daily_schedule_settings.json`（不入 Git、不改 PG schema）；
- 默认关闭（enabled=False），默认触发时间为北京时间 18:35（位于 BaoStock 18:30 缓冲门槛之后）；
- 仅在用户显式开启开关且服务具备写授权时，由常驻进程在交易日触发一次自动日更检查。
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
import json
import os
from pathlib import Path
import re
from typing import Any, Mapping
import uuid
from zoneinfo import ZoneInfo

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
_SETTINGS_FILENAME = "daily_schedule_settings.json"
_SETTINGS_SCHEMA = "STOCK-A-DAILY-SCHEDULE-SETTINGS/R1"
_TIME_RE = re.compile(r"^([0-9]{2}):([0-9]{2})$")
DEFAULT_TRIGGER_TIME = "18:35"
_MIN_TRIGGER_HM = (18, 30)


class DailyScheduleError(Exception):
    """定时日更配置或校验错误。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def _settings_file_path(config: Mapping[str, Any] | None) -> Path | None:
    if not isinstance(config, Mapping):
        return None
    paths = config.get("paths")
    if not isinstance(paths, Mapping):
        return None
    raw_runtime = paths.get("runtime_data_root")
    if not isinstance(raw_runtime, str) or not raw_runtime.strip():
        return None
    return Path(raw_runtime.strip()) / _SETTINGS_FILENAME


def parse_trigger_time(value: Any) -> tuple[str, time]:
    """校验并返回合法的北京时间触发时间（HH:MM，须不早于 18:30）。"""
    if not isinstance(value, str):
        raise DailyScheduleError(
            "DAILY_SCHEDULE_TIME_INVALID",
            "触发时间必须是 HH:MM 格式字符串（如 18:35）。",
        )
    text = value.strip()
    m = _TIME_RE.fullmatch(text)
    if not m:
        raise DailyScheduleError(
            "DAILY_SCHEDULE_TIME_INVALID",
            "触发时间格式须为 HH:MM（24 小时制，例如 18:35）。",
        )
    hour = int(m.group(1))
    minute = int(m.group(2))
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise DailyScheduleError(
            "DAILY_SCHEDULE_TIME_INVALID",
            "触发时间超出合法时钟范围（00:00-23:59）。",
        )
    if (hour, minute) < _MIN_TRIGGER_HM:
        raise DailyScheduleError(
            "DAILY_SCHEDULE_TIME_TOO_EARLY",
            "盘后定时日更触发时间不得早于北京时间 18:30（需等待 BaoStock 盘后数据与复权因子入库）。",
        )
    normalized = f"{hour:02d}:{minute:02d}"
    return normalized, time(hour, minute)


def read_daily_schedule_settings(
    config: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """只读读取定时日更持久化配置；文件缺失或损坏时安全回退为默认关闭。"""
    settings_path = _settings_file_path(config)
    default_payload: dict[str, Any] = {
        "schema": _SETTINGS_SCHEMA,
        "enabled": False,
        "trigger_time": DEFAULT_TRIGGER_TIME,
        "timezone": "Asia/Shanghai",
        "updated_at": None,
        "settings_path": str(settings_path) if settings_path is not None else None,
        "source": "DEFAULT",
    }
    if settings_path is None or not settings_path.is_file():
        return default_payload
    try:
        raw = json.loads(settings_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default_payload
    if not isinstance(raw, Mapping):
        return default_payload
    enabled = raw.get("enabled") is True
    try:
        trigger_time, _ = parse_trigger_time(
            raw.get("trigger_time", DEFAULT_TRIGGER_TIME)
        )
    except DailyScheduleError:
        trigger_time = DEFAULT_TRIGGER_TIME
    updated_at = raw.get("updated_at")
    return {
        "schema": _SETTINGS_SCHEMA,
        "enabled": enabled,
        "trigger_time": trigger_time,
        "timezone": "Asia/Shanghai",
        "updated_at": str(updated_at) if isinstance(updated_at, str) else None,
        "settings_path": str(settings_path),
        "source": "PERSISTED",
    }


def save_daily_schedule_settings(
    config: Mapping[str, Any] | None,
    *,
    enabled: bool,
    trigger_time: str | None = None,
) -> dict[str, Any]:
    """校验并原子写入定时日更开关与触发时间配置。"""
    if type(enabled) is not bool:
        raise DailyScheduleError(
            "DAILY_SCHEDULE_ENABLED_INVALID",
            "enabled 必须是布尔值。",
        )
    settings_path = _settings_file_path(config)
    if settings_path is None:
        raise DailyScheduleError(
            "DAILY_SCHEDULE_PATH_UNAVAILABLE",
            "未配置运行数据目录，无法持久化保存定时日更设置。",
        )
    current = read_daily_schedule_settings(config)
    target_time_raw = current["trigger_time"] if trigger_time is None else trigger_time
    normalized_time, _ = parse_trigger_time(target_time_raw)
    updated_at = datetime.now(timezone.utc).isoformat()
    payload = {
        "schema": _SETTINGS_SCHEMA,
        "enabled": enabled,
        "trigger_time": normalized_time,
        "timezone": "Asia/Shanghai",
        "updated_at": updated_at,
    }
    settings_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = settings_path.with_name(f".{settings_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        os.replace(str(tmp_path), str(settings_path))
    except OSError as error:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass
        raise DailyScheduleError(
            "DAILY_SCHEDULE_SAVE_FAILED",
            f"保存定时日更配置失败：{error}",
        ) from error
    return {
        **payload,
        "settings_path": str(settings_path),
        "source": "PERSISTED",
    }


def compute_next_trigger_at(
    *,
    trigger_time: str,
    now_dt: datetime | None = None,
    last_handled_session: str | None = None,
) -> str | None:
    """计算下一次预计触发的北京时间 ISO 字符串（按官方交易日历推进）。"""
    from stock_a.application.trading_day_resolver import _load_sessions_through

    _, target_t = parse_trigger_time(trigger_time)
    now_sh = (
        now_dt.astimezone(_SHANGHAI_TZ)
        if now_dt is not None
        else datetime.now(_SHANGHAI_TZ)
    )
    today = now_sh.date()
    sessions = [
        d for d in _load_sessions_through(today + timedelta(days=30)) if d >= today
    ]
    for session in sessions:
        if last_handled_session == session.isoformat():
            continue
        candidate = datetime.combine(session, target_t, tzinfo=_SHANGHAI_TZ)
        if session > today or candidate >= now_sh:
            return candidate.isoformat()
        # 当日已过触发时间但尚未处理完成，返回当前即将检查的时间（即今天触发点）
        if session == today:
            return candidate.isoformat()
    return None


def is_official_trading_day(target: date) -> bool:
    """判断指定自然日是否为官方交易日。"""
    from stock_a.application.trading_day_resolver import _load_sessions_through

    sessions = _load_sessions_through(target)
    return bool(sessions) and sessions[-1] == target
