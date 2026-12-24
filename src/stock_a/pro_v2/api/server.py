"""Tushare Pro V2 独立本地 HTTP 服务入口（127.0.0.1:28766，100% 跳过老库 stock_a 与旧协调器）。"""

from __future__ import annotations

import argparse
import json
import mimetypes
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from stock_a.pro_v2.api.router import ProV2ApiRouter
from stock_a.pro_v2.api.serializers import dumps_strict_json
from stock_a.pro_v2.config import ProV2Config, load_pro_v2_config
from stock_a.pro_v2.scheduler.pg_state import apply_migrations

_HOST = "127.0.0.1"
_PORT = 28766

_FRONTEND_MIME: dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".json": "application/json; charset=utf-8",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


def _read_frontend_dist_asset(
    workspace_root: Path, url_path: str
) -> tuple[bytes, str] | None:
    """安全读取 frontend/dist/ 静态构建产物（严防路径穿越与符号链接）。"""
    dist_root = (workspace_root / "frontend" / "dist").resolve(strict=False)
    if not dist_root.is_dir():
        return None
    rel_str = "index.html" if url_path in ("", "/") else url_path.lstrip("/")
    rel = PurePosixPath(rel_str)
    if rel.is_absolute() or ".." in rel.parts:
        return None
    cur = dist_root
    for part in rel.parts:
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


_MAX_BODY_DEFAULT = 32 * 1024
_MAX_BODY_BY_PATH: dict[str, int] = {
    "/api/v2/backtest/run": 64 * 1024,
    "/api/v2/stocks/screen": 64 * 1024,
    "/api/v2/assets/restore": 2 * 1024 * 1024,
}


class ProV2HTTPServer(ThreadingHTTPServer):
    """绑定唯一 ProV2ApiRouter 的有界并发本地 HTTP 服务。"""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        router: ProV2ApiRouter,
        *,
        max_concurrency: int = 8,
    ) -> None:
        self.v2_router = router
        self._sem = threading.BoundedSemaphore(max_concurrency)
        super().__init__(server_address, _ProV2RequestHandler)

    def server_close(self) -> None:
        try:
            self.v2_router.close()
        finally:
            super().server_close()


class _ProV2RequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, status: int, payload: Any) -> None:
        raw = dumps_strict_json(payload)
        self._send_bytes(status, raw, "application/json; charset=utf-8")

    def _is_local_host_allowed(self) -> bool:
        host_hdr = (self.headers.get("Host") or "").strip().lower()
        return host_hdr in {
            "",
            f"{_HOST}:{_PORT}",
            f"localhost:{_PORT}",
            _HOST,
            "localhost",
        }

    def _read_json_body(self, path: str) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length")
        if raw_len is None or raw_len.strip() == "":
            length = 0
        else:
            cleaned = raw_len.strip()
            if not cleaned.isdigit():
                raise ValueError(f"非法 Content-Length 头：{raw_len}")
            length = int(cleaned)
        limit = _MAX_BODY_BY_PATH.get(path, _MAX_BODY_DEFAULT)
        if length > limit:
            raise ValueError(f"请求体大小超出上限（最大 {limit} 字节）")
        if length == 0:
            return {}
        data = self.rfile.read(length)
        parsed = json.loads(data.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("请求体必须为 JSON 对象")
        return parsed

    def _dispatch(self, method: str) -> None:
        if not self._is_local_host_allowed():
            self._send_json(
                403,
                {
                    "ok": False,
                    "code": "FORBIDDEN_HOST",
                    "message": "仅允许本机 127.0.0.1 / localhost 访问",
                },
            )
            return
        srv: ProV2HTTPServer = self.server  # type: ignore[assignment]
        if not srv._sem.acquire(blocking=False):
            self._send_json(
                503,
                {
                    "ok": False,
                    "code": "SERVICE_BUSY",
                    "message": "并发请求繁忙，请稍后重试",
                },
            )
            return
        try:
            parsed = urlsplit(self.path)
            if method in {"GET", "HEAD"} and not parsed.path.startswith("/api/"):
                asset = _read_frontend_dist_asset(
                    srv.v2_router.config.workspace_root, parsed.path
                )
                if asset is not None:
                    body, content_type = asset
                    self._send_bytes(200, body, content_type)
                    return
            if parsed.path.startswith("/api/v2/"):
                query = dict(parse_qsl(parsed.query, keep_blank_values=True))
                req_body = (
                    self._read_json_body(parsed.path)
                    if method in {"POST", "PUT", "PATCH"}
                    else None
                )
                status, payload = srv.v2_router.handle(
                    method, parsed.path, query, req_body
                )
                self._send_json(status, payload)
                return
            self._send_json(
                404,
                {
                    "ok": False,
                    "code": "V2_ONLY_MODE_ROUTE_NOT_FOUND",
                    "message": f"当前为 Tushare Pro V2 独立运行模式，不提供旧路由：{parsed.path}",
                },
            )
        except ValueError as err:
            self._send_json(
                400, {"ok": False, "code": "V2_BAD_REQUEST", "message": str(err)}
            )
        except Exception as err:
            self._send_json(
                500,
                {
                    "ok": False,
                    "code": "V2_SERVER_ERROR",
                    "message": f"服务端异常：{err}",
                },
            )
        finally:
            srv._sem.release()

    def do_HEAD(self) -> None:
        self._dispatch("HEAD")

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_POST(self) -> None:
        self._dispatch("POST")

    def do_DELETE(self) -> None:
        self._dispatch("DELETE")


def run_pro_v2_server(
    *,
    host: str = _HOST,
    port: int = _PORT,
    config: ProV2Config | None = None,
    dsn: str | None = None,
    ensure_migrations: bool = True,
) -> int:
    """独立启动 Stock A Tushare Pro V2 本地服务（零接触老库 stock_a）。"""
    if host != _HOST or type(port) is not int or port != _PORT:
        print("拒绝启动：DEV 服务只允许绑定 127.0.0.1:28766。", file=sys.stderr)
        return 2
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.settimeout(0.2)
        if probe.connect_ex((host, port)) == 0:
            print(
                "拒绝启动：127.0.0.1:28766 已有监听者。",
                file=sys.stderr,
            )
            return 3
    cfg = config or load_pro_v2_config(ensure_lake_dirs=True, validate_volume=True)
    if ensure_migrations:
        apply_migrations(config=cfg, dsn=dsn)
    router = ProV2ApiRouter(config=cfg, dsn=dsn)
    server = ProV2HTTPServer((host, port), router)
    print(
        f"Stock A Tushare Pro V2 独立服务已启动：http://{host}:{port}/"
        f"（目标库：{cfg.postgresql.database}，数据湖：{cfg.lake_root}；Ctrl+C 安全停止）",
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        print("正在停止 Stock A Pro V2 服务。", flush=True)
    finally:
        server.shutdown()
        server.server_close()
    return 0


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Stock A Tushare Pro V2 独立本地 HTTP 服务（127.0.0.1:28766）"
    )
    parser.add_argument(
        "--skip-migrations",
        action="store_true",
        help="跳过启动时增量迁移检查",
    )
    args = parser.parse_args(argv)
    return run_pro_v2_server(ensure_migrations=not args.skip_migrations)


if __name__ == "__main__":
    raise SystemExit(_main())
