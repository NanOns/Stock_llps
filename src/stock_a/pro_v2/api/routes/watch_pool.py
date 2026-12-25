"""观察池（/watch-pool）与自选股（/watchlist）独立子路由（工作项 26）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Query, Response
from pydantic import BaseModel, ConfigDict

from stock_a.pro_v2.api.common import q_dict, strict_json


class WatchPoolCreateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    ts_code: str
    entry_source: str = "MANUAL"
    strategy_track: str | None = None
    strategy_id: str = ""
    episode_id: str | None = None
    entry_date: str | None = None
    entry_raw_close: float | None = None
    entry_hfq_close: float | None = None
    entry_reason: str = ""
    note: str | None = None
    request_idempotency_key: str | None = None
    stop_loss_pct: float | None = None
    max_drawdown_exit_pct: float | None = None
    exit_on_ma20_break: bool = False
    max_hold_sessions: int | None = None


class WatchPoolExitRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    exit_date: str | None = None
    exit_hfq_close: float | None = None
    exit_reason: str


class WatchNoteCreateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    note_date: str | None = None
    content: str


class WatchlistUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    ts_code: str
    group_name: str = "默认自选"
    sort_order: int = 0
    user_note: str | None = None


def build_watch_pool_routes(get_router: Callable[[], Any]) -> APIRouter:
    """挂载 /watch-pool* 与 /watchlist 路由。"""
    sub = APIRouter()

    @sub.get("/watch-pool", tags=["观察池与自选"], summary="按交易日截断查询观察池")
    def list_watch_pool(
        trade_date: str | None = Query(
            default=None, description="查看交易日 YYYY-MM-DD"
        ),
        status: str | None = Query(default=None, description="状态筛选 ACTIVE/EXITED"),
        ts_code: str | None = Query(default=None, description="证券代码"),
        include_undone: str | None = Query(default=None, description="是否包含已撤销"),
    ) -> Response:
        return strict_json(
            get_router()._get_watch_pool(
                q_dict(
                    trade_date=trade_date,
                    status=status,
                    ts_code=ts_code,
                    include_undone=include_undone,
                )
            )
        )

    @sub.post("/watch-pool", tags=["观察池与自选"], summary="新增观察池记录")
    def create_watch_pool(payload: WatchPoolCreateRequest) -> Response:
        return strict_json(
            get_router()._post_watch_pool(payload.model_dump(exclude_unset=True))
        )

    @sub.post(
        "/watch-pool/{watch_id}/exit",
        tags=["观察池与自选"],
        summary="策略退出归档观察记录",
    )
    def exit_watch_pool(watch_id: int, payload: WatchPoolExitRequest) -> Response:
        return strict_json(
            get_router()._post_watch_pool_exit(
                watch_id, payload.model_dump(exclude_unset=True)
            )
        )

    @sub.delete(
        "/watch-pool/{watch_id}",
        tags=["观察池与自选"],
        summary="当日误操作撤销观察记录（跨日拒删）",
    )
    def delete_watch_pool(
        watch_id: int,
        mode: str | None = Query(default=None, description="仅支持 undo"),
    ) -> Response:
        return strict_json(get_router()._delete_watch_pool(watch_id, q_dict(mode=mode)))

    @sub.get(
        "/watch-pool/{watch_id}/notes",
        tags=["观察池与自选"],
        summary="按交易日截断查询观察池笔记",
    )
    def list_watch_notes(
        watch_id: int,
        trade_date: str | None = Query(
            default=None, description="查看交易日 YYYY-MM-DD"
        ),
    ) -> Response:
        return strict_json(
            get_router()._get_watch_notes(watch_id, q_dict(trade_date=trade_date))
        )

    @sub.post(
        "/watch-pool/{watch_id}/notes",
        tags=["观察池与自选"],
        summary="新增日期化复盘笔记",
    )
    def create_watch_note(watch_id: int, payload: WatchNoteCreateRequest) -> Response:
        return strict_json(
            get_router()._post_watch_note(
                watch_id, payload.model_dump(exclude_unset=True)
            )
        )

    @sub.get("/watchlist", tags=["观察池与自选"], summary="查询自选股列表")
    def list_watchlist(
        group_name: str | None = Query(default=None, description="自选分组名"),
    ) -> Response:
        return strict_json(get_router()._get_watchlist(q_dict(group_name=group_name)))

    @sub.post("/watchlist", tags=["观察池与自选"], summary="新增或更新自选股")
    def upsert_watchlist(payload: WatchlistUpsertRequest) -> Response:
        return strict_json(
            get_router()._post_watchlist(payload.model_dump(exclude_unset=True))
        )

    @sub.delete(
        "/watchlist", tags=["观察池与自选"], summary="移出自选股（不影响观察池）"
    )
    def delete_watchlist(
        ts_code: str = Query(description="证券代码"),
        group_name: str | None = Query(default=None, description="自选分组名"),
    ) -> Response:
        return strict_json(
            get_router()._delete_watchlist(
                q_dict(ts_code=ts_code, group_name=group_name)
            )
        )

    return sub
