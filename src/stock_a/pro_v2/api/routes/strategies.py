"""Phase 6 实战选股策略方案库 REST 路由。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Response
from pydantic import BaseModel, ConfigDict

from stock_a.pro_v2.api.common import q_dict, strict_json
from stock_a.pro_v2.api.queries import strategy_queries as queries


class StrategyCreateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    name: str
    description: str = ""
    category_tag: str = "实战选股"
    config: dict[str, Any]
    is_starred: bool = False


class StrategyUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    name: str | None = None
    description: str | None = None
    category_tag: str | None = None
    config: dict[str, Any] | None = None
    is_starred: bool | None = None


class StrategyValidateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    config: dict[str, Any] | None = None


class StrategyPushWatchRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    trade_date: str | None = None
    top_k: int | None = None
    strategy_track: str | None = None


def build_strategies_routes(get_router: Callable[[], Any]) -> APIRouter:
    sub = APIRouter()

    @sub.get("/strategies", tags=["实战策略库"], summary="列出全部已保存实战策略方案")
    def list_strategies(starred_only: str | None = None) -> Response:
        return strict_json(
            queries.get_strategies(get_router(), q_dict(starred_only=starred_only))
        )

    @sub.post(
        "/strategies/validate",
        tags=["实战策略库"],
        summary="校验五段式策略配置与波段白名单",
    )
    def validate_strategy(payload: StrategyValidateRequest) -> Response:
        return strict_json(
            queries.post_validate_strategy(
                get_router(), payload.model_dump(exclude_unset=True)
            )
        )

    @sub.post("/strategies", tags=["实战策略库"], summary="保存新实战选股策略方案")
    def create_strategy(payload: StrategyCreateRequest) -> Response:
        return strict_json(
            queries.post_create_strategy(
                get_router(), payload.model_dump(exclude_unset=True)
            ),
            status_code=201,
        )

    @sub.get(
        "/strategies/{strategy_id}", tags=["实战策略库"], summary="查看单个策略方案详情"
    )
    def get_strategy(strategy_id: int) -> Response:
        return strict_json(queries.get_strategy_detail(get_router(), strategy_id))

    @sub.put("/strategies/{strategy_id}", tags=["实战策略库"], summary="更新策略方案")
    def update_strategy(strategy_id: int, payload: StrategyUpdateRequest) -> Response:
        return strict_json(
            queries.put_update_strategy(
                get_router(), strategy_id, payload.model_dump(exclude_unset=True)
            )
        )

    @sub.delete(
        "/strategies/{strategy_id}", tags=["实战策略库"], summary="删除策略方案"
    )
    def delete_strategy(strategy_id: int) -> Response:
        return strict_json(queries.delete_strategy(get_router(), strategy_id))

    @sub.post(
        "/strategies/{strategy_id}/push-watch-pool",
        tags=["实战策略库"],
        summary="将策略最新日 Top-K 命中一键幂等推送至观察池",
    )
    def push_strategy_watch(
        strategy_id: int, payload: StrategyPushWatchRequest
    ) -> Response:
        return strict_json(
            queries.post_push_strategy_to_watch_pool(
                get_router(), strategy_id, payload.model_dump(exclude_unset=True)
            )
        )

    return sub
