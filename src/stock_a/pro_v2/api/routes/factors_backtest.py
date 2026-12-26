"""工作项 35。因子读取、研究动作与交互回测路由。"""

from collections.abc import Callable
from typing import Any, Literal

from fastapi import APIRouter, Response
from pydantic import BaseModel, ConfigDict

from stock_a.pro_v2.api.common import q_dict, strict_json
from stock_a.pro_v2.api.queries import custom_factor_queries as custom_queries
from stock_a.pro_v2.api.queries import factor_backtest_queries as queries


class CustomFactorValidateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    def_kind: str
    factor_id: str | None = None
    formula_expr: str | None = None
    composite_spec: dict[str, Any] | None = None
    direction: int = 1


class CustomFactorCreateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    factor_id: str
    name_cn: str
    def_kind: str
    group_cn: str | None = None
    description_cn: str = ""
    formula_expr: str | None = None
    composite_spec: dict[str, Any] | None = None
    direction: int = 1


class CustomFactorUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    name_cn: str | None = None
    group_cn: str | None = None
    description_cn: str | None = None
    def_kind: str | None = None
    formula_expr: str | None = None
    composite_spec: dict[str, Any] | None = None
    direction: int | None = None


class FactorRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    action: Literal[
        "evaluate",
        "register_plan",
        "run_pipeline",
        "push_shadow_watch",
        "promote",
        "retire",
    ]
    factor_id: str
    trade_date: str | None = None
    decision_at: str | None = None
    params: dict[str, Any] | None = None
    neutralize: dict[str, Any] | None = None
    snapshot_seq: int | None = None
    experiment_id: int | None = None
    plan_id: int | None = None
    timeout_sec: float | None = None


class BacktestRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    mode: str
    source_kind: str
    start_date: str
    end_date: str | None = None
    as_of_date: str | None = None
    decision_at: str | None = None
    timeout_sec: float | None = None
    snapshot_seq: int | None = None


def build_factors_backtest_routes(get_router: Callable[[], Any]) -> APIRouter:
    sub = APIRouter()

    @sub.get("/factors", tags=["因子与回测"], summary="原生因子目录、覆盖度和试验账本")
    def factors(
        factor_id: str | None = None,
        trade_date: str | None = None,
        decision_at: str | None = None,
        strict_pit: str | None = None,
        timeout_sec: float | None = None,
        page: int = 1,
        page_size: int = 50,
    ) -> Response:
        query: dict[str, Any] = q_dict(
            factor_id=factor_id,
            trade_date=trade_date,
            decision_at=decision_at,
            strict_pit=strict_pit,
            page=str(page),
            page_size=str(page_size),
        )
        if timeout_sec is not None:
            query["timeout_sec"] = timeout_sec
        return strict_json(queries.get_factors(get_router(), query))

    @sub.post("/factors", tags=["因子与回测"], summary="计算因子或执行显式研究动作")
    def factor_action(payload: FactorRequest) -> Response:
        return strict_json(
            queries.post_factors(get_router(), payload.model_dump(exclude_unset=True))
        )

    @sub.post(
        "/backtest/run", tags=["因子与回测"], summary="执行有界信号统计或组合回测"
    )
    def backtest_run(payload: BacktestRequest) -> Response:
        return strict_json(
            queries.post_backtest_run(
                get_router(), payload.model_dump(exclude_unset=True)
            )
        )

    @sub.get(
        "/factors/custom",
        tags=["因子与回测"],
        summary="自定义公式/合成因子列表及 DSL 白名单字段目录",
    )
    def list_custom_factors() -> Response:
        return strict_json(custom_queries.get_custom_factors(get_router()))

    @sub.post(
        "/factors/custom/validate",
        tags=["因子与回测"],
        summary="编译校验自定义因子公式或合成配置（不落库）",
    )
    def validate_custom_factor(payload: CustomFactorValidateRequest) -> Response:
        return strict_json(
            custom_queries.post_validate_custom_factor(
                get_router(), payload.model_dump(exclude_unset=True)
            )
        )

    @sub.post(
        "/factors/custom",
        tags=["因子与回测"],
        summary="保存自定义因子并原子注册至全域因子引擎",
    )
    def create_custom_factor(payload: CustomFactorCreateRequest) -> Response:
        return strict_json(
            custom_queries.post_create_custom_factor(
                get_router(), payload.model_dump(exclude_unset=True)
            ),
            status_code=201,
        )

    @sub.put(
        "/factors/custom/{factor_id}",
        tags=["因子与回测"],
        summary="更新自定义因子定义并刷新注册表",
    )
    def update_custom_factor(
        factor_id: str, payload: CustomFactorUpdateRequest
    ) -> Response:
        return strict_json(
            custom_queries.put_update_custom_factor(
                get_router(), factor_id, payload.model_dump(exclude_unset=True)
            )
        )

    @sub.delete(
        "/factors/custom/{factor_id}",
        tags=["因子与回测"],
        summary="删除未被下游引用的自定义因子",
    )
    def delete_custom_factor(factor_id: str) -> Response:
        return strict_json(custom_queries.delete_custom_factor(get_router(), factor_id))

    return sub
