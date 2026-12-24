"""Tushare Pro V2 独立本地 FastAPI + Uvicorn 服务入口（127.0.0.1:28766，100% 跳过老库 stock_a）。"""

from __future__ import annotations

import argparse
import mimetypes
import os
import socket
import sys
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import unquote

import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError

from stock_a.pro_v2.api.router import ProV2ApiRouter, register_fastapi_routes
from stock_a.pro_v2.api.serializers import dumps_strict_json
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.scheduler.pg_state import apply_migrations

_HOST = "127.0.0.1"
_PORT = 28766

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

_RESERVED_DOC_PATHS: frozenset[str] = frozenset(
    {"/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"}
)

_MAX_BODY_DEFAULT = 32 * 1024
_MAX_BODY_BY_PATH: dict[str, int] = {
    "/api/v2/backtest/run": 64 * 1024,
    "/api/v2/stocks/screen": 64 * 1024,
    "/api/v2/assets/restore": 2 * 1024 * 1024,
}


class _BodyTooLargeError(Exception):
    """流式请求体累计字节数超出上限。"""


def _json_response(status: int, payload: Any) -> Response:
    return Response(
        content=dumps_strict_json(payload),
        status_code=status,
        media_type="application/json; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


def _is_local_host_allowed(host_header: str, *, allowed_port: int = _PORT) -> bool:
    host_hdr = (host_header or "").strip().lower()
    return host_hdr in {
        "",
        f"{_HOST}:{allowed_port}",
        f"localhost:{allowed_port}",
        _HOST,
        "localhost",
    }


def _read_frontend_dist_asset(
    workspace_root: Path, url_path: str
) -> tuple[bytes, str] | None:
    """安全读取 frontend/dist/ 静态构建产物（严防编码路径穿越、反斜杠与符号链接）。"""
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
    ext = resolved.suffix.lower()
    ctype = _FRONTEND_MIME.get(
        ext, mimetypes.guess_type(resolved.name)[0] or "application/octet-stream"
    )
    return resolved.read_bytes(), ctype


def _resolve_spa_or_asset(
    workspace_root: Path, url_path: str
) -> tuple[bytes, str] | None:
    """优先返回精确静态文件；若为无扩展名 SPA 前端路由则回退至 index.html。"""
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
    # 含扩展名的缺失静态文件（如 /assets/missing.js）必须返回 404，禁把 HTML 当 JS 返回
    if decoded not in ("", "/") and "." in rel.name:
        return None
    return _read_frontend_dist_asset(workspace_root, "/index.html")


class _ProV2GuardMiddleware:
    """纯 ASGI 防护中间件：本机 Host 白名单、有界并发限流、请求体上限与安全错误兜底。"""

    def __init__(
        self,
        app: Any,
        *,
        allowed_port: int = _PORT,
        max_concurrency: int = 8,
    ) -> None:
        self.app = app
        self.allowed_port = allowed_port
        self._sem = threading.BoundedSemaphore(max(1, int(max_concurrency)))

    async def _send_json(
        self, send: Any, method: str, status: int, payload: Any
    ) -> None:
        body = dumps_strict_json(payload)
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json; charset=utf-8"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"cache-control", b"no-store"),
                ],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": b"" if method == "HEAD" else body,
            }
        )

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))
        headers = {
            k.decode("latin-1").lower(): v.decode("latin-1")
            for k, v in scope.get("headers", [])
        }
        if not _is_local_host_allowed(
            headers.get("host", ""), allowed_port=self.allowed_port
        ):
            await self._send_json(
                send,
                method,
                403,
                {
                    "ok": False,
                    "code": "FORBIDDEN_HOST",
                    "message": "仅允许本机 127.0.0.1 / localhost 访问",
                },
            )
            return

        limit = _MAX_BODY_BY_PATH.get(path, _MAX_BODY_DEFAULT)
        raw_len = headers.get("content-length")
        if raw_len is not None and raw_len.strip() != "":
            cleaned = raw_len.strip()
            if not cleaned.isdigit():
                await self._send_json(
                    send,
                    method,
                    400,
                    {
                        "ok": False,
                        "code": "V2_BAD_REQUEST",
                        "message": f"非法 Content-Length 头：{raw_len}",
                    },
                )
                return
            if int(cleaned) > limit:
                await self._send_json(
                    send,
                    method,
                    400,
                    {
                        "ok": False,
                        "code": "V2_BAD_REQUEST",
                        "message": f"请求体大小超出上限（最大 {limit} 字节）",
                    },
                )
                return

        if not self._sem.acquire(blocking=False):
            await self._send_json(
                send,
                method,
                503,
                {
                    "ok": False,
                    "code": "SERVICE_BUSY",
                    "message": "并发请求繁忙，请稍后重试",
                },
            )
            return

        received_bytes = 0
        response_started = False
        body_too_large_msg: str | None = None

        async def _bounded_receive() -> dict[str, Any]:
            nonlocal received_bytes, body_too_large_msg
            message = await receive()
            if message.get("type") == "http.request":
                chunk = message.get("body", b"") or b""
                received_bytes += len(chunk)
                if received_bytes > limit:
                    body_too_large_msg = f"请求体大小超出上限（最大 {limit} 字节）"
                    raise _BodyTooLargeError(body_too_large_msg)
            return message

        async def _tracked_send(message: dict[str, Any]) -> None:
            nonlocal response_started
            if body_too_large_msg is not None:
                return
            if message.get("type") == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, _bounded_receive, _tracked_send)
            if body_too_large_msg is not None and not response_started:
                await self._send_json(
                    send,
                    method,
                    400,
                    {
                        "ok": False,
                        "code": "V2_BAD_REQUEST",
                        "message": body_too_large_msg,
                    },
                )
        except _BodyTooLargeError as err:
            if not response_started:
                await self._send_json(
                    send,
                    method,
                    400,
                    {"ok": False, "code": "V2_BAD_REQUEST", "message": str(err)},
                )
        except Exception as err:
            print(
                f"[ProV2GuardMiddleware] 未捕获异常: {type(err).__name__}: {err}",
                file=sys.stderr,
                flush=True,
            )
            if not response_started:
                await self._send_json(
                    send,
                    method,
                    500,
                    {
                        "ok": False,
                        "code": "V2_SERVER_ERROR",
                        "message": "服务端内部异常，请查看服务日志",
                    },
                )
            else:
                raise
        finally:
            self._sem.release()


def create_pro_v2_app(
    *,
    router: ProV2ApiRouter | None = None,
    config: ProV2Config | None = None,
    dsn: str | None = None,
    ensure_migrations: bool | None = None,
    allowed_port: int = _PORT,
    max_concurrency: int = 8,
    workspace_root: Path | None = None,
) -> FastAPI:
    """构造 Stock A Pro V2 FastAPI 应用（导入期零 PG/磁盘 I/O，生命周期内懒初始化）。"""
    state: dict[str, Any] = {
        "router": router,
        "owns_router": router is None,
    }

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
        try:
            yield
        finally:
            if state["owns_router"] and state["router"] is not None:
                state["router"].close()
                state["router"] = None

    api_app = FastAPI(
        title="Stock A · Tushare Pro V2 API",
        version="2.0.0",
        description="独立新库 stock_a_v2 + Parquet 数据湖本地研究接口（仅限 127.0.0.1 / localhost）。",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=_lifespan,
    )
    api_app.state.v2_state = state

    @api_app.exception_handler(RequestValidationError)
    async def _handle_validation_error(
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

    register_fastapi_routes(api_app, _get_router)

    @api_app.api_route(
        "/api/{rest:path}",
        methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"],
        include_in_schema=False,
    )
    async def _reject_legacy_api(rest: str) -> Response:
        return _json_response(
            404,
            {
                "ok": False,
                "code": "V2_ONLY_MODE_ROUTE_NOT_FOUND",
                "message": f"当前为 Tushare Pro V2 独立运行模式，不提供旧路由：/api/{rest}",
            },
        )

    @api_app.api_route(
        "/{full_path:path}",
        methods=["GET", "HEAD"],
        include_in_schema=False,
    )
    async def _serve_frontend(request: Request, full_path: str) -> Response:
        raw_path = str(request.scope.get("raw_path", b"").decode("latin-1"))
        target_path = raw_path if raw_path else f"/{full_path}"
        if target_path in _RESERVED_DOC_PATHS:
            return _json_response(
                404,
                {
                    "ok": False,
                    "code": "V2_NOT_FOUND",
                    "message": f"资源不存在：{target_path}",
                },
            )
        asset = _resolve_spa_or_asset(_get_workspace_root(), target_path)
        if asset is None:
            return _json_response(
                404,
                {
                    "ok": False,
                    "code": "V2_ONLY_MODE_ROUTE_NOT_FOUND",
                    "message": f"当前为 Tushare Pro V2 独立运行模式，未找到页面或静态资源：{target_path}",
                },
            )
        body, content_type = asset
        return Response(
            content=b"" if request.method.upper() == "HEAD" else body,
            status_code=200,
            media_type=content_type,
            headers={
                "Content-Length": str(len(body)),
                "Cache-Control": "no-store",
            },
        )

    api_app.add_middleware(
        _ProV2GuardMiddleware,
        allowed_port=allowed_port,
        max_concurrency=max_concurrency,
    )
    return api_app


# 供 `uvicorn stock_a.pro_v2.api.server:app --reload --host 127.0.0.1 --port 28766` 直接加载
app = create_pro_v2_app()


def run_pro_v2_server(
    *,
    host: str = _HOST,
    port: int = _PORT,
    config: ProV2Config | None = None,
    dsn: str | None = None,
    ensure_migrations: bool = True,
    reload: bool = False,
) -> int:
    """独立启动 Stock A Tushare Pro V2 本地 FastAPI/Uvicorn 服务（零接触老库 stock_a）。"""
    if host != _HOST or type(port) is not int or port != _PORT:
        print("拒绝启动：DEV 服务只允许绑定 127.0.0.1:28766。", file=sys.stderr)
        return 2
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.settimeout(0.2)
        if probe.connect_ex((host, port)) == 0:
            print("拒绝启动：127.0.0.1:28766 已有监听者。", file=sys.stderr)
            return 3
    if reload:
        os.environ["STOCK_A_V2_SKIP_MIGRATIONS"] = "0" if ensure_migrations else "1"
        reload_cfg = config or load_pro_v2_config(
            ensure_lake_dirs=False, validate_volume=False
        )
        print(
            f"Stock A Tushare Pro V2 热更新开发服务启动中：http://{host}:{port}/"
            f"（Swagger 文档：http://{host}:{port}/docs ；Ctrl+C 安全停止）",
            flush=True,
        )
        uvicorn.run(
            "stock_a.pro_v2.api.server:app",
            host=host,
            port=port,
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
        router=router,
        config=cfg,
        dsn=dsn,
        ensure_migrations=False,
        allowed_port=port,
    )
    print(
        f"Stock A Tushare Pro V2 独立服务已启动：http://{host}:{port}/"
        f"（Swagger 文档：http://{host}:{port}/docs ；目标库：{cfg.postgresql.database}，"
        f"数据湖：{cfg.lake_root}；Ctrl+C 安全停止）",
        flush=True,
    )
    try:
        uvicorn.run(asgi_app, host=host, port=port, log_level="warning")
    except KeyboardInterrupt:
        print("正在停止 Stock A Pro V2 服务。", flush=True)
    finally:
        router.close()
    return 0


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Stock A Tushare Pro V2 独立本地 FastAPI/Uvicorn 服务（127.0.0.1:28766）"
    )
    parser.add_argument(
        "--skip-migrations",
        action="store_true",
        help="跳过启动时增量迁移检查",
    )
    parser.add_argument(
        "--reload",
        action="store_true",
        help="开启开发期热更新（监听 src/stock_a/pro_v2/）",
    )
    args = parser.parse_args(argv)
    return run_pro_v2_server(
        ensure_migrations=not args.skip_migrations,
        reload=args.reload,
    )


__all__ = [
    "app",
    "create_pro_v2_app",
    "run_pro_v2_server",
]

if __name__ == "__main__":
    raise SystemExit(_main())
