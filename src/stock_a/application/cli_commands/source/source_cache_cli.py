"""本地共享原始来源缓存维护 CLI 子命令。"""

from __future__ import annotations

import argparse

from stock_a.application.cli_commands.common import _emit
from stock_a.application.runtime_config import (
    _EXIT_ARGUMENT,
    _EXIT_OK,
    _EXIT_UNAVAILABLE,
    load_runtime_config,
)
from stock_a.sources import local_cache


def _run_source_cache(args: argparse.Namespace) -> int:
    config, _ = load_runtime_config()
    action = getattr(args, "source_cache_action", None)
    if action == "status":
        settings = local_cache.read_source_cache_settings(config)
        _emit({"ok": True, "action": "status", "source_cache": settings})
        return _EXIT_OK
    if action == "reorganize":
        if not bool(getattr(args, "dry_run", False)):
            _emit(
                {
                    "ok": False,
                    "code": "SOURCE_CACHE_CLI_WRITE_RESTRICTED",
                    "message": (
                        "为确保与运行中数据任务严格互斥，实际缓存归位已统一收口至服务 Coordinator"
                        "（请通过正式页面「数据质量与诊断」或 /api/product/data-jobs/source-cache/reorganize 执行）；"
                        "CLI 仅保留 status 与 --dry-run 只读检查。"
                    ),
                },
                error=True,
            )
            return _EXIT_UNAVAILABLE
        try:
            result = local_cache.reorganize_baostock_daily_cache_buckets(
                config,
                dry_run=True,
            )
        except local_cache.SourceCacheError as error:
            _emit(
                {"ok": False, "code": error.code, "message": str(error)},
                error=True,
            )
            return _EXIT_UNAVAILABLE
        _emit({"ok": True, "action": "reorganize", "result": result})
        return _EXIT_OK
    if action == "prune":
        keep_n = int(getattr(args, "keep_recent_qfq_obs_count", 5))
        if keep_n < 1 or keep_n > 30:
            _emit(
                {
                    "ok": False,
                    "code": "SOURCE_CACHE_ARGUMENT_INVALID",
                    "message": "--keep-recent-qfq-obs-count 须在 1 到 30 之间。",
                },
                error=True,
            )
            return _EXIT_ARGUMENT
        if not bool(getattr(args, "dry_run", False)):
            _emit(
                {
                    "ok": False,
                    "code": "SOURCE_CACHE_CLI_WRITE_RESTRICTED",
                    "message": (
                        "为确保与运行中数据任务严格互斥，实际缓存清理已统一收口至服务 Coordinator"
                        "（请通过正式页面「数据质量与诊断」或 /api/product/data-jobs/source-cache/prune 执行）；"
                        "CLI 仅保留 status 与 --dry-run 只读检查。"
                    ),
                },
                error=True,
            )
            return _EXIT_UNAVAILABLE
        try:
            result = local_cache.prune_baostock_daily_cache(
                config,
                keep_recent_qfq_obs_count=keep_n,
                prune_covered_raw3=not bool(
                    getattr(args, "no_prune_covered_raw3", False)
                ),
                dry_run=True,
            )
        except local_cache.SourceCacheError as error:
            _emit(
                {"ok": False, "code": error.code, "message": str(error)},
                error=True,
            )
            return _EXIT_UNAVAILABLE
        _emit({"ok": True, "action": "prune", "result": result})
        return _EXIT_OK
    _emit(
        {
            "ok": False,
            "code": "SOURCE_CACHE_ACTION_INVALID",
            "message": "请指定有效的 source-cache 子命令（status / reorganize / prune）。",
        },
        error=True,
    )
    return _EXIT_ARGUMENT
