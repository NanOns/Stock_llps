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
