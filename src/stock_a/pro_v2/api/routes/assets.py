"""轻量个人研究资产备份与事务化恢复子路由（第 13 能力族，工作项 36）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Literal

from fastapi import APIRouter, Response
from pydantic import BaseModel, ConfigDict

from stock_a.pro_v2.api.common import strict_json


class AssetsRestoreRequest(BaseModel):
    """POST /api/v2/assets/restore 请求体（也兼容直接顶层传入备份文档对象）。"""

    model_config = ConfigDict(extra="allow")
    backup: dict[str, Any] | None = None
    conflict_mode: Literal["SKIP", "FAIL"] = "SKIP"
    dry_run: bool = False
    verify_checksum: bool = True


def build_assets_routes(get_router: Callable[[], Any]) -> APIRouter:
    """挂载 /assets/backup 与 /assets/restore 两个个人资产端点。"""
    sub = APIRouter()

    @sub.get(
        "/assets/backup",
        tags=["个人资产备份"],
        summary="导出不可再生个人研究资产（自选股/观察池主记录/笔记，排除日轨与Token）",
    )
    def assets_backup() -> Response:
        return strict_json(get_router()._get_assets_backup())

    @sub.post(
        "/assets/restore",
        tags=["个人资产备份"],
        summary="事务化校验并恢复个人研究资产包（支持 dry_run 预览与 SKIP/FAIL 冲突策略）",
    )
    def assets_restore(payload: AssetsRestoreRequest) -> Response:
        return strict_json(
            get_router()._post_assets_restore(payload.model_dump(exclude_unset=True))
        )

    return sub


__all__ = ["AssetsRestoreRequest", "build_assets_routes"]
