"""BaoStock 与 TDX 原始来源本地持久缓存与目录配置校验。

仅缓存用户授权获取的外部来源原始响应/原始文件及必要真实元数据；
不存派生业务事实、不建第二数据库、不写入任何永久只读来源根。
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime, timedelta, timezone
import gzip
import io
import json
import os
from pathlib import Path
import re
import shutil
import threading
from typing import Any, Callable, Iterator, Mapping, Sequence
import uuid
import zipfile
import zlib
from zoneinfo import ZoneInfo

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
_MIN_FREE_BYTES = 50 * 1024 * 1024  # 50 MiB 最低剩余磁盘空间保护
_SETTINGS_FILENAME = "source_cache_settings.json"
_SETTINGS_SCHEMA = "STOCK-A-SOURCE-CACHE-SETTINGS/R1"

_SYMBOL_RE = re.compile(r"^(SH|SZ|BJ)\.([0-9]{6})$")
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_OBS_CTX_RE = re.compile(r"^[0-9A-Za-z_-]{4,40}$")

_BAOSTOCK_DAILY_SCHEMA = "STOCK-A-SOURCE-CACHE-BAOSTOCK-DAILY/R1"
_BAOSTOCK_BASIC_SCHEMA = "STOCK-A-SOURCE-CACHE-BAOSTOCK-BASIC/R1"
_BAOSTOCK_ALL_STOCK_SCHEMA = "STOCK-A-SOURCE-CACHE-BAOSTOCK-ALL-STOCK/R1"
_BAOSTOCK_INDEX_SCHEMA = "STOCK-A-SOURCE-CACHE-BAOSTOCK-INDEX-DAILY/R1"
_TDX_SECTOR_SCHEMA = "STOCK-A-SOURCE-CACHE-TDX-SECTOR/R1"


class SourceCacheError(Exception):
    """本地原始来源缓存配置或I/O错误。"""

    def __init__(
        self, code: str, message: str, *, details: dict[str, Any] | None = None
    ):
        super().__init__(message)
        self.code = code
        self.details = details or {}


class SourceCacheRunTracker:
    """单次任务运行期的线程安全来源复用/缓存/网络计数追踪器（纯内存，不落业务表）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: dict[str, Any] = {
            "pg_reused_units": 0,
            "cache_hits": 0,
            "cache_misses": 0,
            "cache_corrupt": 0,
            "cache_writes": 0,
            "network_calls_succeeded": 0,
            "network_calls_failed": 0,
            "tdx_cache_hits": 0,
            "tdx_network_calls": 0,
            "cache_phase": "IDLE",
        }

    def inc(self, key: str, delta: int = 1) -> None:
        if delta == 0:
            return
        with self._lock:
            self._data[key] = int(self._data.get(key, 0)) + int(delta)

    def set_phase(self, phase: str) -> None:
        with self._lock:
            self._data["cache_phase"] = str(phase)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._data)


_ACTIVE_TRACKER: ContextVar[SourceCacheRunTracker | None] = ContextVar(
    "stock_a_source_cache_tracker", default=None
)

_DIR_SYMBOL_INDEX_LOCK = threading.Lock()
_DIR_SYMBOL_INDEX: dict[str, dict[str, Any]] = {}


def _symbol_token_from_cache_filename(filename: str) -> str | None:
    if not filename.endswith(".json.gz"):
        return None
    parts = filename[:-8].split("_")
    if len(parts) < 4:
        return None
    return f"{parts[0]}_{parts[1]}"


def _list_cached_symbol_files(
    base_dir: Path,
    sym_tok: str,
    *,
    obs_suffix: str | None = None,
) -> list[Path]:
    """按证券代码前缀从目录内存索引读取候选缓存文件，目录 mtime 变化时自动刷新。"""
    try:
        st = base_dir.stat()
    except OSError:
        return []
    dir_key = str(base_dir.resolve())
    mtime_ns = int(getattr(st, "st_mtime_ns", 0))
    with _DIR_SYMBOL_INDEX_LOCK:
        cached = _DIR_SYMBOL_INDEX.get(dir_key)
        if cached is not None and cached.get("mtime_ns") == mtime_ns:
            paths = list(cached["by_symbol"].get(sym_tok, ()))
        else:
            paths = None
    if paths is None:
        by_symbol: dict[str, list[Path]] = {}
        try:
            with os.scandir(base_dir) as it:
                for entry in it:
                    if not entry.is_file():
                        continue
                    tok = _symbol_token_from_cache_filename(entry.name)
                    if tok is None:
                        continue
                    by_symbol.setdefault(tok, []).append(Path(entry.path))
        except OSError:
            return []
        try:
            latest_mtime_ns = int(getattr(base_dir.stat(), "st_mtime_ns", mtime_ns))
        except OSError:
            latest_mtime_ns = mtime_ns
        with _DIR_SYMBOL_INDEX_LOCK:
            _DIR_SYMBOL_INDEX[dir_key] = {
                "mtime_ns": latest_mtime_ns,
                "by_symbol": by_symbol,
            }
            paths = list(by_symbol.get(sym_tok, ()))
    if obs_suffix is not None:
        return [fp for fp in paths if fp.name.endswith(obs_suffix)]
    return paths


def _register_cached_symbol_file(target: Path) -> None:
    """本进程写入缓存文件后增量注册至目录内存索引，避免连续写入触发整目录重扫。"""
    tok = _symbol_token_from_cache_filename(target.name)
    if tok is None:
        return
    base_dir = target.parent
    try:
        dir_key = str(base_dir.resolve())
        mtime_ns = int(getattr(base_dir.stat(), "st_mtime_ns", 0))
    except OSError:
        return
    with _DIR_SYMBOL_INDEX_LOCK:
        cached = _DIR_SYMBOL_INDEX.get(dir_key)
        if cached is None:
            return
        bucket = cached["by_symbol"].setdefault(tok, [])
        if target not in bucket:
            bucket.append(target)
        cached["mtime_ns"] = mtime_ns


def clear_local_cache_dir_index() -> None:
    """清空本地缓存目录内存索引（供测试或外部清理后重置）。"""
    with _DIR_SYMBOL_INDEX_LOCK:
        _DIR_SYMBOL_INDEX.clear()


@contextmanager
def bind_source_cache_tracker(
    tracker: SourceCacheRunTracker | None = None,
) -> Iterator[SourceCacheRunTracker]:
    """为当前任务执行上下文绑定来源缓存统计追踪器。"""
    instance = tracker if tracker is not None else SourceCacheRunTracker()
    token = _ACTIVE_TRACKER.set(instance)
    try:
        yield instance
    finally:
        _ACTIVE_TRACKER.reset(token)


def current_source_cache_tracker() -> SourceCacheRunTracker | None:
    return _ACTIVE_TRACKER.get()


def _track_inc(key: str, delta: int = 1) -> None:
    tracker = _ACTIVE_TRACKER.get()
    if tracker is not None:
        tracker.inc(key, delta)


def _track_phase(phase: str) -> None:
    tracker = _ACTIVE_TRACKER.get()
    if tracker is not None:
        tracker.set_phase(phase)


def current_observation_date_str(config: Mapping[str, Any] | None = None) -> str:
    """获取当前前复权缓存观察交易日（18:30 为界，支持测试隔离注入）。

    绑定到最新已可用官方交易日（周五 18:30 后至下周一 18:30 前均锚定到周五），
    消除周末及节假日跨自然日 00:00 触发的无效 QFQ2 缓存失效。
    """
    if isinstance(config, Mapping):
        override = config.get("_source_cache_observation_context")
        if isinstance(override, str) and _OBS_CTX_RE.fullmatch(override.strip()):
            return override.strip()
    try:
        from stock_a.application.trading_day_resolver import (
            resolve_qfq_observation_session,
        )

        return resolve_qfq_observation_session().isoformat()
    except Exception:  # noqa: BLE001
        return datetime.now(_SHANGHAI_TZ).date().isoformat()


def _equivalent_qfq_observation_contexts(
    obs_ctx: str,
    *,
    explicit: bool,
    now_shanghai: datetime | None = None,
) -> tuple[str, ...]:
    """返回前复权缓存可安全复用的等价观察日列表。

    仅在未显式指定 observation_context 时，允许休市日（周六/周日）及交易日 18:30 复权因子入库前
    复用同一无复权变更窗口内的等价观察日缓存，避免跨午夜 00:00 触发无效全量重下。
    """
    if explicit or not _DATE_RE.fullmatch(obs_ctx):
        return (obs_ctx,)
    try:
        obs_date = date.fromisoformat(obs_ctx)
    except ValueError:
        return (obs_ctx,)
    now_dt = now_shanghai or datetime.now(_SHANGHAI_TZ)
    weekday = obs_date.weekday()
    extras: list[str] = []
    if weekday == 5:  # 周六：可复用周五
        extras.append((obs_date - timedelta(days=1)).isoformat())
    elif weekday == 6:  # 周日：可复用周六、周五
        extras.append((obs_date - timedelta(days=1)).isoformat())
        extras.append((obs_date - timedelta(days=2)).isoformat())
    elif now_dt.date() == obs_date and (now_dt.hour, now_dt.minute) < (18, 30):
        if weekday == 0:  # 周一 18:30 前：可复用周日、周六、周五
            extras.extend(
                [
                    (obs_date - timedelta(days=1)).isoformat(),
                    (obs_date - timedelta(days=2)).isoformat(),
                    (obs_date - timedelta(days=3)).isoformat(),
                ]
            )
        else:  # 周二至周五 18:30 前：可复用前一日
            extras.append((obs_date - timedelta(days=1)).isoformat())
    # 若 obs_ctx 已锚定到交易日（例如周五），同时兼容周末自然日下已写入的旧平铺缓存
    if now_dt.date() > obs_date and (now_dt.date() - obs_date).days <= 3:
        cur_d = now_dt.date()
        while cur_d > obs_date:
            iso = cur_d.isoformat()
            if iso not in extras:
                extras.append(iso)
            cur_d -= timedelta(days=1)
    return (obs_ctx, *extras)


def _normalize_win_path_str(raw: str) -> str:
    return raw.strip().replace("\\", "/")


def _is_subpath_or_same(candidate: Path, forbidden: Path) -> bool:
    try:
        cand_norm = Path(os.path.normcase(os.path.abspath(str(candidate))))
        forb_norm = Path(os.path.normcase(os.path.abspath(str(forbidden))))
        cand_norm.relative_to(forb_norm)
        return True
    except ValueError:
        return False


def _has_symlink_ancestor(path: Path) -> bool:
    cur = path
    visited: set[str] = set()
    while True:
        key = os.path.normcase(str(cur))
        if key in visited:
            break
        visited.add(key)
        try:
            if cur.exists() and cur.is_symlink():
                return True
        except OSError:
            return True
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    return False


def _forbidden_roots(config: Mapping[str, Any] | None) -> list[tuple[str, Path]]:
    roots: list[tuple[str, Path]] = []
    # 动态从系统环境变量读取操作系统保护目录，不硬编码盘符路径
    for label, env_key in (
        ("SYSTEM_ROOT", "SystemRoot"),
        ("SYSTEM_WINDIR", "WINDIR"),
        ("SYSTEM_PROGRAM_FILES", "ProgramFiles"),
        ("SYSTEM_PROGRAM_FILES_X86", "ProgramFiles(x86)"),
    ):
        val = os.environ.get(env_key)
        if isinstance(val, str) and val.strip():
            roots.append((label, Path(val)))
    if isinstance(config, Mapping):
        paths = config.get("paths")
        if isinstance(paths, Mapping):
            for key in (
                "workspace_root",
                "configuration_root",
                "private_configuration_root",
                "release_root",
            ):
                val = paths.get(key)
                if isinstance(val, str) and val.strip():
                    roots.append((f"CONFIG_{key.upper()}", Path(val)))
        pg = config.get("postgresql")
        if isinstance(pg, Mapping):
            for key in (
                "data_directory",
                "wal_directory",
                "log_directory",
                "manual_export_and_backup_directory",
            ):
                val = pg.get(key)
                if isinstance(val, str) and val.strip():
                    pg_path = Path(val)
                    roots.append((f"PG_{key.upper()}", pg_path))
                    if key == "data_directory" and pg_path.parent != pg_path:
                        roots.append(("PG_ROOT", pg_path.parent))
        sp = config.get("source_policy")
        if isinstance(sp, Mapping):
            for idx, item in enumerate(sp.get("configured_tdx_source_roots") or ()):
                if isinstance(item, str) and item.strip():
                    roots.append((f"TDX_SOURCE_ROOT_{idx}", Path(item)))
    return roots


def validate_source_cache_root(
    raw_path: str | None,
    *,
    config: Mapping[str, Any] | None = None,
    create_if_missing: bool = False,
    check_writable: bool = False,
) -> dict[str, Any]:
    """校验本机原始来源缓存目录的绝对路径、安全边界、权限与剩余空间。"""
    if not isinstance(raw_path, str) or not raw_path.strip():
        return {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_EMPTY",
            "message": "尚未配置本地原始来源缓存目录。",
            "path": None,
        }
    text = raw_path.strip()
    if (
        text.startswith("\\\\")
        or text.startswith("//")
        or text.startswith("\\\\?\\")
        or text.startswith("\\\\.\\")
    ):
        return {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_UNC_FORBIDDEN",
            "message": "来源缓存目录必须是本机磁盘绝对路径，禁止使用 UNC 网络路径或设备路径。",
            "path": text,
        }
    if any(part == ".." for part in re.split(r"[\\/]+", text)):
        return {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_TRAVERSAL_FORBIDDEN",
            "message": "来源缓存目录禁止包含路径遍历片段（..）。",
            "path": text,
        }
    if not re.match(r"^[A-Za-z]:[\\/]", text):
        return {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_NOT_ABSOLUTE",
            "message": "来源缓存目录必须是本机 Windows 绝对路径（独立专用目录）。",
            "path": text,
        }
    candidate = Path(text)
    if candidate.parent == candidate:
        return {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_DRIVE_ROOT_FORBIDDEN",
            "message": "禁止直接使用磁盘根目录作为来源缓存目录，请指定独立专用子目录。",
            "path": text,
        }
    if _has_symlink_ancestor(candidate):
        return {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_SYMLINK_FORBIDDEN",
            "message": "来源缓存目录或其父路径包含符号链接，已拒绝防止链接逃逸。",
            "path": text,
        }
    resolved_abs = Path(os.path.abspath(str(candidate)))
    for label, forb in _forbidden_roots(config):
        if _is_subpath_or_same(resolved_abs, forb) or _is_subpath_or_same(
            forb, resolved_abs
        ):
            return {
                "valid": False,
                "code": "SOURCE_CACHE_ROOT_FORBIDDEN_LOCATION",
                "message": f"禁止将只读来源根、数据库、源码或系统目录设为缓存目录（命中保护规则：{label}）。",
                "path": _normalize_win_path_str(str(resolved_abs)),
            }

    if resolved_abs.exists() and not resolved_abs.is_dir():
        return {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_NOT_DIRECTORY",
            "message": "指定路径已存在但不是目录。",
            "path": _normalize_win_path_str(str(resolved_abs)),
        }

    # 找到最近已存在的祖先目录用于核验磁盘空间与只读状态
    probe_dir = resolved_abs
    while not probe_dir.exists():
        parent = probe_dir.parent
        if parent == probe_dir:
            return {
                "valid": False,
                "code": "SOURCE_CACHE_DRIVE_UNAVAILABLE",
                "message": "指定路径所在磁盘不存在或不可访问。",
                "path": _normalize_win_path_str(str(resolved_abs)),
            }
        probe_dir = parent

    try:
        usage = shutil.disk_usage(probe_dir)
    except OSError as error:
        return {
            "valid": False,
            "code": "SOURCE_CACHE_DISK_CHECK_FAILED",
            "message": f"无法检查缓存目录磁盘空间：{error}",
            "path": _normalize_win_path_str(str(resolved_abs)),
        }
    if usage.free < _MIN_FREE_BYTES:
        return {
            "valid": False,
            "code": "SOURCE_CACHE_INSUFFICIENT_DISK_SPACE",
            "message": f"缓存目录所在磁盘剩余空间不足（剩余 {usage.free // (1024 * 1024)} MB，最低要求 50 MB）。",
            "path": _normalize_win_path_str(str(resolved_abs)),
            "free_bytes": int(usage.free),
            "total_bytes": int(usage.total),
        }

    if create_if_missing and not resolved_abs.exists():
        try:
            resolved_abs.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            return {
                "valid": False,
                "code": "SOURCE_CACHE_CREATE_FAILED",
                "message": f"无法创建来源缓存目录：{error}",
                "path": _normalize_win_path_str(str(resolved_abs)),
            }
        if _has_symlink_ancestor(resolved_abs):
            return {
                "valid": False,
                "code": "SOURCE_CACHE_ROOT_SYMLINK_FORBIDDEN",
                "message": "创建后的来源缓存目录命中符号链接逃逸检查。",
                "path": _normalize_win_path_str(str(resolved_abs)),
            }

    writable = False
    if check_writable:
        target_probe = resolved_abs if resolved_abs.exists() else probe_dir
        probe_file = (
            target_probe
            / f".stock_a_write_probe_{os.getpid()}_{uuid.uuid4().hex[:8]}.tmp"
        )
        try:
            with probe_file.open("wb") as stream:
                stream.write(b"ok")
                stream.flush()
            probe_file.unlink(missing_ok=True)
            writable = True
        except OSError as error:
            try:
                probe_file.unlink(missing_ok=True)
            except OSError:
                pass
            return {
                "valid": False,
                "code": "SOURCE_CACHE_NOT_WRITABLE",
                "message": f"来源缓存目录不可写：{error}",
                "path": _normalize_win_path_str(str(resolved_abs)),
                "free_bytes": int(usage.free),
                "total_bytes": int(usage.total),
            }
    else:
        writable = os.access(
            str(resolved_abs if resolved_abs.exists() else probe_dir), os.W_OK
        )

    return {
        "valid": True,
        "code": "OK",
        "message": "来源缓存目录可用。",
        "path": _normalize_win_path_str(str(resolved_abs)),
        "exists": resolved_abs.exists(),
        "writable": bool(writable),
        "free_bytes": int(usage.free),
        "total_bytes": int(usage.total),
    }


def _settings_file_path(config: Mapping[str, Any] | None) -> Path | None:
    if isinstance(config, Mapping):
        explicit = config.get("_source_cache_settings_file")
        if isinstance(explicit, (str, Path)) and str(explicit).strip():
            return Path(str(explicit))
        paths = config.get("paths")
        if isinstance(paths, Mapping):
            rt = paths.get("runtime_data_root")
            if isinstance(rt, str) and rt.strip():
                return Path(rt) / _SETTINGS_FILENAME
    return None


def _default_cache_root(config: Mapping[str, Any] | None) -> str | None:
    if isinstance(config, Mapping):
        paths = config.get("paths")
        if isinstance(paths, Mapping):
            rt = paths.get("runtime_data_root")
            if isinstance(rt, str) and rt.strip():
                return _normalize_win_path_str(str(Path(rt) / "source_cache"))
    return None


def read_source_cache_settings(config: Mapping[str, Any] | None) -> dict[str, Any]:
    """只读解析当前有效的本机原始来源缓存配置（不创建目录，不写文件）。"""
    # 1. 允许测试或内部调用直接注入隔离缓存根（优先级最高，绝不污染正式设置）
    if isinstance(config, Mapping) and "_source_cache_root" in config:
        injected = config.get("_source_cache_root")
        if injected is None or injected == "":
            return {
                "enabled": False,
                "configured": False,
                "source": "DISABLED_BY_OVERRIDE",
                "cache_root": None,
                "default_cache_root": _default_cache_root(config),
                "validation": {
                    "valid": False,
                    "code": "SOURCE_CACHE_DISABLED",
                    "message": "当前运行已显式禁用本地来源缓存。",
                    "path": None,
                },
            }
        val = validate_source_cache_root(
            str(injected), config=config, create_if_missing=False, check_writable=False
        )
        return {
            "enabled": bool(val["valid"]),
            "configured": True,
            "source": "OVERRIDE",
            "cache_root": val.get("path"),
            "default_cache_root": _default_cache_root(config),
            "validation": val,
        }

    # 2. 读取持久化用户配置文件
    settings_path = _settings_file_path(config)
    saved_root: str | None = None
    saved_enabled: bool = True
    saved_updated_at: str | None = None
    settings_error: str | None = None
    if settings_path is not None and settings_path.is_file():
        try:
            payload = json.loads(settings_path.read_text(encoding="utf-8"))
            if (
                isinstance(payload, Mapping)
                and payload.get("schema") == _SETTINGS_SCHEMA
            ):
                raw_root = payload.get("cache_root")
                if isinstance(raw_root, str) and raw_root.strip():
                    saved_root = raw_root.strip()
                if isinstance(payload.get("enabled"), bool):
                    saved_enabled = payload["enabled"]
                if isinstance(payload.get("updated_at"), str):
                    saved_updated_at = payload["updated_at"]
            else:
                settings_error = "SOURCE_CACHE_SETTINGS_CORRUPT"
        except (OSError, UnicodeError, json.JSONDecodeError):
            settings_error = "SOURCE_CACHE_SETTINGS_CORRUPT"

    default_root = _default_cache_root(config)
    if settings_error is not None:
        return {
            "enabled": False,
            "configured": False,
            "source": "SETTINGS_CORRUPT",
            "cache_root": None,
            "default_cache_root": default_root,
            "updated_at": None,
            "validation": {
                "valid": False,
                "code": settings_error,
                "message": "本地来源缓存配置文件损坏，请重新保存合法本机目录。",
                "path": None,
            },
        }

    if saved_root is not None:
        val = validate_source_cache_root(
            saved_root, config=config, create_if_missing=False, check_writable=False
        )
        return {
            "enabled": bool(saved_enabled and val["valid"]),
            "configured": True,
            "source": "USER_SAVED",
            "cache_root": val.get("path"),
            "default_cache_root": default_root,
            "updated_at": saved_updated_at,
            "validation": val,
        }

    if default_root is not None:
        val = validate_source_cache_root(
            default_root, config=config, create_if_missing=False, check_writable=False
        )
        return {
            "enabled": bool(val["valid"]),
            "configured": bool(val["valid"]),
            "source": "DEFAULT_RUNTIME_DATA_ROOT",
            "cache_root": val.get("path"),
            "default_cache_root": default_root,
            "updated_at": None,
            "validation": val,
        }

    return {
        "enabled": False,
        "configured": False,
        "source": "NOT_CONFIGURED",
        "cache_root": None,
        "default_cache_root": None,
        "updated_at": None,
        "validation": {
            "valid": False,
            "code": "SOURCE_CACHE_ROOT_EMPTY",
            "message": "未配置本地原始来源缓存目录且无合法默认目录，请先配置专用本机目录。",
            "path": None,
        },
    }


def save_source_cache_settings(
    config: Mapping[str, Any],
    *,
    cache_root: str,
    enabled: bool = True,
) -> dict[str, Any]:
    """校验并持久化保存本机共享来源缓存目录（不搬移/不删除旧目录文件）。"""
    val = validate_source_cache_root(
        cache_root,
        config=config,
        create_if_missing=True,
        check_writable=True,
    )
    if not val["valid"]:
        raise SourceCacheError(val["code"], val["message"], details=val)
    settings_path = _settings_file_path(config)
    if settings_path is None:
        raise SourceCacheError(
            "SOURCE_CACHE_SETTINGS_PATH_UNAVAILABLE",
            "运行配置缺少 runtime_data_root，无法持久化保存来源缓存设置。",
        )
    settings_path.parent.mkdir(parents=True, exist_ok=True)
    updated_at = datetime.now(timezone.utc).isoformat()
    payload = {
        "schema": _SETTINGS_SCHEMA,
        "cache_root": val["path"],
        "enabled": bool(enabled),
        "updated_at": updated_at,
    }
    _atomic_write_bytes(
        settings_path,
        json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
    )
    return read_source_cache_settings(config)


def resolve_active_cache_root(
    config: Mapping[str, Any] | None, *, create_if_missing: bool = False
) -> Path | None:
    """解析当前有效缓存根目录；配置禁用或非法时返回 None（显式配置非法则抛出错误）。"""
    if config is None:
        return None
    settings = read_source_cache_settings(config)
    if settings.get("source") == "DISABLED_BY_OVERRIDE":
        return None
    val = settings.get("validation") or {}
    if not val.get("valid"):
        if settings.get("configured") or settings.get("source") == "SETTINGS_CORRUPT":
            raise SourceCacheError(
                str(val.get("code") or "SOURCE_CACHE_INVALID"),
                str(val.get("message") or "本地来源缓存目录配置无效"),
                details=dict(val),
            )
        return None
    if not settings.get("enabled"):
        return None
    root_path = Path(str(settings["cache_root"]))
    if create_if_missing:
        check = validate_source_cache_root(
            str(root_path),
            config=config,
            create_if_missing=True,
            check_writable=True,
        )
        if not check["valid"]:
            raise SourceCacheError(check["code"], check["message"], details=check)
    return root_path


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        with tmp.open("wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, target)
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _atomic_write_json_gz(target: Path, payload: Mapping[str, Any]) -> int:
    raw_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )
    compressed = gzip.compress(raw_json, compresslevel=6)
    _atomic_write_bytes(target, compressed)
    return len(compressed)


def _read_json_gz(path: Path) -> dict[str, Any] | None:
    try:
        with gzip.open(path, "rb") as stream:
            data = json.loads(stream.read().decode("utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, EOFError, UnicodeError, json.JSONDecodeError, gzip.BadGzipFile):
        return None


def _safe_symbol_token(symbol: str) -> str:
    match = _SYMBOL_RE.fullmatch(symbol)
    if match is None:
        raise SourceCacheError("SOURCE_CACHE_SYMBOL_INVALID", f"非法证券代码：{symbol}")
    return f"{match.group(1)}_{match.group(2)}"


def _validate_iso_date(text: str) -> date:
    if not isinstance(text, str) or _DATE_RE.fullmatch(text) is None:
        raise SourceCacheError("SOURCE_CACHE_DATE_INVALID", f"非法日期格式：{text}")
    parsed = date.fromisoformat(text)
    if parsed.isoformat() != text:
        raise SourceCacheError("SOURCE_CACHE_DATE_INVALID", f"非规范日期：{text}")
    return parsed


def _is_valid_tz_iso(text: Any) -> bool:
    if not isinstance(text, str) or not text.strip():
        return False
    try:
        dt = datetime.fromisoformat(text)
        return dt.tzinfo is not None and dt.utcoffset() is not None
    except ValueError:
        return False


# ---------------------------------------------------------------------------
# 1. BaoStock 股票日线（raw3 / qfq2 严格分离）
# ---------------------------------------------------------------------------


def _baostock_daily_dir(root: Path, adjustflag: str) -> Path:
    coord_dir = "raw3" if adjustflag == "3" else "qfq2"
    return root / "baostock" / "stock_daily" / coord_dir


def _symbol_bucket_name(sym_tok: str) -> str:
    """将证券代码标识（<交易所>_<6位代码>）映射为二级分桶目录名（<交易所>_<前3位>）。"""
    parts = sym_tok.split("_", 1)
    if len(parts) == 2 and len(parts[1]) >= 3:
        return f"{parts[0]}_{parts[1][:3]}"
    return sym_tok


def baostock_quarter_cache_path(
    config: Mapping[str, Any],
    *,
    symbol: str,
    family: str,
    listing_start: date,
    report_end: date,
    for_write: bool = False,
) -> Path | None:
    """定位已有共享根下的有界财务原始响应槽位。"""
    from stock_a.sources.baostock.financial import FINANCIAL_FAMILIES

    api = FINANCIAL_FAMILIES[family][0]
    token = _safe_symbol_token(symbol)
    root = resolve_active_cache_root(config, create_if_missing=for_write)
    if root is None:
        return None
    target = (
        root
        / "baostock"
        / "stock_financial"
        / api
        / token
        / f"{listing_start.isoformat()}_{report_end.isoformat()}.json.gz"
    )
    if not target.resolve().is_relative_to(root.resolve()):
        raise SourceCacheError(
            "SOURCE_CACHE_PATH_INVALID", "季度缓存路径超出合法共享根"
        )
    return target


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
) -> dict[str, Any] | None:
    """读取并重验 BaoStock 单证券日线本地缓存；支持单文件覆盖切片与同坐标多段无缝拼接。"""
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
) -> Path | None:
    """仅当单证券日线响应完整合法时，原子写入原始响应缓存文件。"""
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
_MARKET_DAY_K_REQUIRED_FIELDS = frozenset(
    ("date", "code", "open", "high", "low", "close", "preclose", "adjustflag")
)
_MARKET_DAY_ADJ_REQUIRED_FIELDS = frozenset(("code", "dividOperateDate"))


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
) -> bool:
    """确认复权因子捕获完成时刻不早于该交易日北京时间盘后就绪门槛（默认 18:30）。"""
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
    """校验按日全市场复权因子原始缓存载荷的字段、行长、证券代码、除权日期与盘后就绪捕获时钟。"""
    from stock_a.sources.baostock.identity import normalize_baostock_symbol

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
        _validate_iso_date(session_date)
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
    if completed_dt < started_dt or not _is_market_day_adjust_factor_clock_ready(
        str(completed_raw), session_date
    ):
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
    code_idx = fields.index("code")
    div_date_idx = fields.index("dividOperateDate")
    validated_rows: list[list[str]] = []
    for item in raw_rows:
        if (
            not isinstance(item, list)
            or len(item) != field_count
            or any(not isinstance(cell, str) for cell in item)
        ):
            return None
        code_val = item[code_idx].strip()
        if not code_val or normalize_baostock_symbol(code_val) is None:
            return None
        div_date_val = item[div_date_idx].strip()
        if not div_date_val or div_date_val != session_date:
            return None
        try:
            _validate_iso_date(div_date_val)
        except SourceCacheError:
            return None
        validated_rows.append(list(item))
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
# 2. BaoStock 证券主资料（stock_basic）
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# 6. 本地原始缓存目录二级分桶整理与过期/冗余碎片清理（安全同盘操作）
# ---------------------------------------------------------------------------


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
            "freed_bytes": 0,
            "skipped_unsafe": 0,
            "failed_ops": 0,
        }
    keep_n = max(1, int(keep_recent_qfq_obs_count))
    removed_qfq = 0
    removed_raw3 = 0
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

    if not dry_run and (removed_qfq or removed_raw3):
        clear_local_cache_dir_index()
    return {
        "status": "OK" if failed_ops == 0 else "PARTIAL",
        "dry_run": dry_run,
        "keep_recent_qfq_obs_count": keep_n,
        "removed_qfq_files": removed_qfq,
        "removed_raw3_files": removed_raw3,
        "freed_bytes": freed_bytes,
        "skipped_unsafe": skipped_unsafe,
        "failed_ops": failed_ops,
    }
