"""Stock A 本地 FastAPI + Uvicorn 服务入口（127.0.0.1:28766，独立连接 stock_a_v2）。"""

from __future__ import annotations

import argparse
import mimetypes
import os
import socket
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import unquote

import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from starlette.middleware.trustedhost import TrustedHostMiddleware

from stock_a.pro_v2.api.queries.assets_queries import AssetsRestoreConflictError
from stock_a.pro_v2.api.queries.factor_backtest_queries import Phase4RequestError
from stock_a.pro_v2.api.router import ProV2ApiRouter, build_fastapi_router
from stock_a.pro_v2.api.serializers import dumps_strict_json
from stock_a.pro_v2.backtest.experiment_store import ResearchConflict
from stock_a.pro_v2.backtest.portfolio_sim import PortfolioSimTimeoutError
from stock_a.pro_v2.compute.backtest_engine import SignalStatsTimeoutError
from stock_a.pro_v2.compute.decision_contract import DecisionAtViolationError
from stock_a.pro_v2.config import (
    ProV2Config,
    load_dev_server_binding,
    load_pro_v2_config,
)
from stock_a.pro_v2.lake.duckdb_reader import LakeUninitializedError
from stock_a.pro_v2.scheduler.pg_state import apply_migrations


def _get_dev_server_binding() -> tuple[str, int]:
    """延迟加载 DEV 服务绑定地址，消除模块导入期磁盘 I/O（闭合 P1-11）。"""
    return load_dev_server_binding()


_FRONTEND_MIME: dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".json": "application/json; charset=utf-8",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
}


def _json_response(status: int, payload: Any) -> Response:
    return Response(
        content=dumps_strict_json(payload),
        status_code=status,
        media_type="application/json; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


def _read_frontend_dist_asset(
    workspace_root: Path, url_path: str
) -> tuple[bytes, str] | None:
    """安全读取 frontend/dist/ 静态构建产物（防路径穿越与符号链接）。"""
    dist_root = (workspace_root / "frontend" / "dist").resolve(strict=False)
    if not dist_root.is_dir():
        return None
    decoded = unquote(url_path or "/")
    if "\x00" in decoded or "\\" in decoded:
        return None
    rel_str = "index.html" if decoded in ("", "/") else decoded.lstrip("/")
    rel = PurePosixPath(rel_str)
    if rel.is_absolute() or ".." in rel.parts or not rel.parts:
        return None
    cur = dist_root
    for part in rel.parts:
        if part in ("", ".", ".."):
            return None
        cur = cur / part
        if cur.is_symlink():
            return None
    if not cur.is_file():
        return None
    try:
        resolved = cur.resolve(strict=True)
        resolved.relative_to(dist_root)
    except (OSError, ValueError):
        return None
    ctype = _FRONTEND_MIME.get(
        resolved.suffix.lower(),
        mimetypes.guess_type(resolved.name)[0] or "application/octet-stream",
    )
    return resolved.read_bytes(), ctype


def _resolve_spa_or_asset(
    workspace_root: Path, url_path: str
) -> tuple[bytes, str] | None:
    """优先返回精确静态文件；无扩展名的前端路由回退至 index.html。"""
    decoded = unquote(url_path or "/")
    if "\x00" in decoded or "\\" in decoded:
        return None
    rel = (
        PurePosixPath(decoded.lstrip("/"))
        if decoded not in ("", "/")
        else PurePosixPath("index.html")
    )
    if rel.is_absolute() or ".." in rel.parts:
        return None
    exact = _read_frontend_dist_asset(workspace_root, url_path)
    if exact is not None:
        return exact
    if decoded not in ("", "/") and "." in rel.name:
        return None
    return _read_frontend_dist_asset(workspace_root, "/index.html")


def create_pro_v2_app(
    *,
    router: ProV2ApiRouter | None = None,
    config: ProV2Config | None = None,
    dsn: str | None = None,
    ensure_migrations: bool | None = None,
    workspace_root: Path | None = None,
    api_prefix: str = "/api/v2",
) -> FastAPI:
    """构造 Stock A 本地 FastAPI 应用（导入期零 PG/磁盘 I/O，lifespan 内懒初始化）。"""
    state: dict[str, Any] = {"router": router, "owns_router": router is None}

    def _get_router() -> ProV2ApiRouter:
        current = state["router"]
        if current is None:
            cfg = config or load_pro_v2_config(
                ensure_lake_dirs=True, validate_volume=True
            )
            current = ProV2ApiRouter(config=cfg, dsn=dsn)
            state["router"] = current
            state["owns_router"] = True
        return current

    def _get_workspace_root() -> Path:
        if workspace_root is not None:
            return workspace_root
        if state["router"] is not None:
            return state["router"].config.workspace_root
        if config is not None:
            return config.workspace_root
        return _get_router().config.workspace_root

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if state["router"] is None:
            cfg = config or load_pro_v2_config(
                ensure_lake_dirs=True, validate_volume=True
            )
            should_migrate = (
                ensure_migrations
                if ensure_migrations is not None
                else os.environ.get("STOCK_A_V2_SKIP_MIGRATIONS", "").strip() != "1"
            )
            if should_migrate:
                apply_migrations(config=cfg, dsn=dsn)
            state["router"] = ProV2ApiRouter(config=cfg, dsn=dsn)
            state["owns_router"] = True
            if should_migrate:
                state["router"].research_job_store.mark_interrupted_on_startup()
        try:
            yield
        finally:
            if state["owns_router"] and state["router"] is not None:
                state["router"].close()
                state["router"] = None

    api_app = FastAPI(
        title="Stock A · 量化研究终端 API",
        version="2.0.0",
        description="本地个人研究接口（仅限 127.0.0.1 / localhost 访问）。",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=_lifespan,
    )
    api_app.add_middleware(
        TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"]
    )

    # 统一由 FastAPI 接管业务异常，不再在业务方法内层层 try/except 拼状态码
    @api_app.exception_handler(LakeUninitializedError)
    async def _on_uninitialized(
        request: Request, exc: LakeUninitializedError
    ) -> Response:
        # R3-P2-14：写端点遇未初始化返回 HTTP 409 且 ok=False；只读 GET 端点维持 200 供空湖引导页面正常展示
        if request.method.upper() not in ("GET", "HEAD", "OPTIONS"):
            return _json_response(
                409,
                {
                    "ok": False,
                    "code": "LAKE_UNINITIALIZED",
                    "state": "LAKE_UNINITIALIZED",
                    "initialized": False,
                    "snapshot_seq": 0,
                    "schema_contract_version": None,
                    "trade_date": None,
                    "message": str(exc),
                },
            )
        return _json_response(
            200,
            {
                "ok": True,
                "state": "LAKE_UNINITIALIZED",
                "initialized": False,
                "snapshot_seq": 0,
                "schema_contract_version": None,
                "trade_date": None,
                "message": str(exc),
            },
        )

    @api_app.exception_handler(ValueError)
    async def _on_value_error(_request: Request, exc: ValueError) -> Response:
        return _json_response(
            400, {"ok": False, "code": "V2_PARAM_INVALID", "message": str(exc)}
        )

    @api_app.exception_handler(Phase4RequestError)
    @api_app.exception_handler(DecisionAtViolationError)
    async def _on_phase4_param(
        _request: Request, exc: Phase4RequestError | DecisionAtViolationError
    ) -> Response:
        status = exc.status if isinstance(exc, Phase4RequestError) else 422
        return _json_response(
            status, {"ok": False, "code": exc.code, "message": str(exc)}
        )

    @api_app.exception_handler(ResearchConflict)
    async def _on_research_conflict(
        _request: Request, exc: ResearchConflict
    ) -> Response:
        return _json_response(
            409,
            {
                "ok": False,
                "code": exc.code,
                "message": str(exc),
                "reasons": exc.reasons,
            },
        )

    @api_app.exception_handler(AssetsRestoreConflictError)
    async def _on_assets_restore_conflict(
        _request: Request, exc: AssetsRestoreConflictError
    ) -> Response:
        return _json_response(
            409,
            {
                "ok": False,
                "code": exc.code,
                "message": str(exc),
                "conflicts_count": len(exc.conflicts),
                "conflicts": exc.conflicts,
                "summary": exc.summary,
            },
        )

    @api_app.exception_handler(PortfolioSimTimeoutError)
    @api_app.exception_handler(SignalStatsTimeoutError)
    async def _on_backtest_timeout(
        _request: Request, exc: PortfolioSimTimeoutError | SignalStatsTimeoutError
    ) -> Response:
        return _json_response(
            504, {"ok": False, "code": "BACKTEST_TIMEOUT", "message": str(exc)}
        )

    @api_app.exception_handler(KeyError)
    async def _on_key_error(_request: Request, exc: KeyError) -> Response:
        msg = exc.args[0] if exc.args else str(exc)
        return _json_response(
            404, {"ok": False, "code": "V2_NOT_FOUND", "message": str(msg)}
        )

    @api_app.exception_handler(PermissionError)
    async def _on_permission_error(_request: Request, exc: PermissionError) -> Response:
        return _json_response(
            409, {"ok": False, "code": "V2_ACTION_FORBIDDEN", "message": str(exc)}
        )

    @api_app.exception_handler(RequestValidationError)
    async def _on_validation_error(
        _request: Request, exc: RequestValidationError
    ) -> Response:
        return _json_response(
            400,
            {
                "ok": False,
                "code": "V2_BAD_REQUEST",
                "message": f"请求参数格式非法：{exc.errors()[:3]}",
            },
        )

    @api_app.exception_handler(Exception)
    async def _on_server_error(_request: Request, exc: Exception) -> Response:
        return _json_response(
            500,
            {
                "ok": False,
                "code": "V2_SERVER_ERROR",
                "message": f"{type(exc).__name__}: {exc}",
            },
        )

    api_app.include_router(build_fastapi_router(_get_router, prefix=api_prefix))

    @api_app.api_route(
        "/api/{rest:path}",
        methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"],
        include_in_schema=False,
    )
    async def _api_not_found(rest: str) -> Response:
        return _json_response(
            404,
            {
                "ok": False,
                "code": "API_NOT_FOUND",
                "message": f"未找到接口路由：/api/{rest}",
            },
        )

    @api_app.api_route(
        "/{full_path:path}",
        methods=["GET", "HEAD"],
        include_in_schema=False,
    )
    async def _serve_frontend(request: Request, full_path: str) -> Response:
        raw_path = request.scope.get("raw_path", b"").decode("latin-1")
        target_path = raw_path or f"/{full_path}"
        asset = _resolve_spa_or_asset(_get_workspace_root(), target_path)
        if asset is None:
            return _json_response(
                404,
                {
                    "ok": False,
                    "code": "V2_NOT_FOUND",
                    "message": f"未找到页面或静态资源：{target_path}",
                },
            )
        body, content_type = asset
        return Response(
            content=b"" if request.method.upper() == "HEAD" else body,
            status_code=200,
            media_type=content_type,
            headers={"Content-Length": str(len(body)), "Cache-Control": "no-store"},
        )

    return api_app


# 供 `uvicorn stock_a.pro_v2.api.server:app --reload --host 127.0.0.1 --port 28766` 直接加载
app = create_pro_v2_app()


def run_pro_v2_server(
    *,
    host: str | None = None,
    port: int | None = None,
    config: ProV2Config | None = None,
    dsn: str | None = None,
    ensure_migrations: bool = True,
    reload: bool = False,
) -> int:
    """独立启动 Stock A 本地 FastAPI/Uvicorn 服务（127.0.0.1:28766）。"""
    bound_host, bound_port = _get_dev_server_binding()
    eff_host = bound_host if host is None else host
    eff_port = bound_port if port is None else port
    if eff_host != bound_host or type(eff_port) is not int or eff_port != bound_port:
        print(
            f"拒绝启动：DEV 服务只允许绑定 {bound_host}:{bound_port}。",
            file=sys.stderr,
        )
        return 2
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.settimeout(0.2)
        if probe.connect_ex((eff_host, eff_port)) == 0:
            print(f"拒绝启动：{bound_host}:{bound_port} 已有监听者。", file=sys.stderr)
            return 3
    if reload:
        os.environ["STOCK_A_V2_SKIP_MIGRATIONS"] = "0" if ensure_migrations else "1"
        reload_cfg = config or load_pro_v2_config(
            ensure_lake_dirs=False, validate_volume=False
        )
        print(
            f"Stock A 热更新开发服务启动中：http://{eff_host}:{eff_port}/"
            f"（Swagger 文档：http://{eff_host}:{eff_port}/docs ；Ctrl+C 安全停止）",
            flush=True,
        )
        uvicorn.run(
            "stock_a.pro_v2.api.server:app",
            host=eff_host,
            port=eff_port,
            reload=True,
            reload_dirs=[str(reload_cfg.workspace_root / "src" / "stock_a" / "pro_v2")],
            log_level="warning",
        )
        return 0
    cfg = config or load_pro_v2_config(ensure_lake_dirs=True, validate_volume=True)
    if ensure_migrations:
        apply_migrations(config=cfg, dsn=dsn)
    router = ProV2ApiRouter(config=cfg, dsn=dsn)
    asgi_app = create_pro_v2_app(
        router=router, config=cfg, dsn=dsn, ensure_migrations=False
    )
    print(
        f"Stock A 服务已启动：http://{eff_host}:{eff_port}/"
        f"（Swagger 文档：http://{eff_host}:{eff_port}/docs ；目标库：{cfg.postgresql.database}，"
        f"数据湖：{cfg.lake_root}；Ctrl+C 安全停止）",
        flush=True,
    )
    try:
        uvicorn.run(asgi_app, host=eff_host, port=eff_port, log_level="warning")
    except KeyboardInterrupt:
        print("正在停止 Stock A 服务。", flush=True)
    finally:
        router.close()
    return 0


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Stock A 本地 FastAPI/Uvicorn 服务（127.0.0.1:28766）"
    )
    parser.add_argument(
        "--skip-migrations", action="store_true", help="跳过启动时增量迁移检查"
    )
    parser.add_argument(
        "--reload",
        action="store_true",
        help="开启开发期热更新（监听 src/stock_a/pro_v2/）",
    )
    args = parser.parse_args(argv)
    return run_pro_v2_server(
        ensure_migrations=not args.skip_migrations, reload=args.reload
    )


__all__ = ["app", "create_pro_v2_app", "run_pro_v2_server"]

if __name__ == "__main__":
    raise SystemExit(_main())
