"""Antigravity Auto 的固定本机 HTTP 客户端。"""

import argparse
from http.client import HTTPConnection, HTTPException
import json
import os
import sys
from typing import Any
from urllib.parse import urlencode

from stock_a.application.cli_commands.common import _emit
from stock_a.application.runtime_config import (
    _EXIT_ARGUMENT,
    _EXIT_ENGINEERING,
    _EXIT_OK,
)


_PATH = "/api/product/research-auto/"
_BODY_LIMIT = 64 * 1024
_RESPONSE_LIMIT = 1024 * 1024
_ALLOWED_PORTS = (28765, 28766)


def _resolve_service_port(explicit_port: int | None) -> int:
    """解析固定本机服务端口（仅允许 28765 生产或 28766 DEV）。"""
    if explicit_port is not None:
        port = explicit_port
    else:
        raw = os.environ.get("STOCK_A_SERVICE_PORT", "28766").strip()
        try:
            port = int(raw)
        except ValueError as error:
            raise ValueError("STOCK_A_SERVICE_PORT 须为有效端口号") from error
    if port not in _ALLOWED_PORTS:
        raise ValueError("仅允许连接固定本机端口 28765（生产）或 28766（DEV）")
    return port


def register_command(commands: Any) -> None:
    command = commands.add_parser("research-auto", help="读取或提交本机事件研究")
    command.add_argument(
        "--port",
        type=int,
        choices=_ALLOWED_PORTS,
        help="本机服务固定端口（28765 生产 / 28766 DEV，默认读取 STOCK_A_SERVICE_PORT 或 28766）",
    )
    actions = command.add_subparsers(dest="action", required=True)
    context = actions.add_parser("context", help="按稳定游标读取涨停样本和主题节点")
    context.add_argument("--upper-limit-event-id", type=int, help="本轮固定样本ID上界")
    context.add_argument(
        "--t0-scope",
        choices=("ALL", "NEW", "BACKLOG"),
        help="当日确证、较早待查或全部样本",
    )
    context.add_argument("--through", help="续页使用首个响应的固定分析时钟")
    context.add_argument("--after-session", help="游标的官方交易日")
    context.add_argument("--after-id", type=int, help="游标的样本ID")
    context.add_argument("--upper-theme-id", type=int, help="本轮固定主题ID上界")
    context.add_argument("--after-theme-id", type=int, help="游标的主题ID")
    context.add_argument("--change-session", help="本轮固定的变化交易日上界")
    context.add_argument("--after-change-session", help="上一页末条变化的交易日")
    context.add_argument("--after-change-symbol", help="上一页的规范来源证券代码")
    context.add_argument("--limit", type=int, default=24, help="单页最大样本数")
    stock = actions.add_parser(
        "stock-context", help="读取单股实际财务、行情和已登记证据"
    )
    stock.add_argument("--symbol", required=True, help="实际来源证券代码")
    stock.add_argument("--market-session", help="已就绪行情交易日，缺少行情锚时可省略")
    stock.add_argument("--research-date", help="研究自然日")
    stock.add_argument("--limit-event-id", type=int, help="下钻指定的独立涨停样本")
    stock.add_argument(
        "--view",
        choices=("RETROSPECTIVE", "AS_KNOWN"),
        help="使用当前复盘或历史当时视角",
    )
    theme = actions.add_parser(
        "theme-context", help="读取已保存主题、竞争解释、节点及原事件"
    )
    theme.add_argument("--theme-id", type=int, required=True, help="实际主题ID")
    theme.add_argument("--research-date", required=True, help="上下文返回的研究自然日")
    theme.add_argument("--timeline-offset", type=int, help="关联事件的下一页起点")
    theme.add_argument("--research-offset", type=int, help="研究日报的下一页起点")
    theme.add_argument("--limit", type=int, default=12, help="每组明细的单页上限")
    candidates = actions.add_parser(
        "event-candidates", help="按游标读取财务候选，或查找已登记公开事件"
    )
    candidates.add_argument("--kind", choices=("FUNDAMENTAL", "PUBLIC_EVENT"))
    candidates.add_argument("--source-domain", help="公开事件来源域")
    candidates.add_argument("--source-native-key", help="公告或原生来源键")
    candidates.add_argument("--url", help="用于查重的公开原文地址")
    candidates.add_argument("--subject", help="事实主体")
    candidates.add_argument("--action", dest="event_action", help="事实动作")
    candidates.add_argument("--object-text", help="事实对象")
    candidates.add_argument("--occurred-date", help="事实发生日期")
    candidates.add_argument("--research-date", help="研究自然日")
    candidates.add_argument("--through", help="本轮固定候选时钟上界")
    candidates.add_argument("--after", help="上一页返回的JSON游标")
    candidates.add_argument("--limit", type=int, default=24, help="单页最大候选数")
    actions.add_parser("admit", help="执行北京时间当日唯一研究准入（先于深研落库）")
    actions.add_parser("submit", help="从标准输入读取UTF-8 JSON并提交")
    actions.add_parser("status", help="读取研究提交与检索覆盖状态")


def run_research_auto(args: argparse.Namespace) -> int:
    path = (
        "/api/product/catalysts/theme"
        if args.action == "theme-context"
        else _PATH + args.action
    )
    headers = {"Accept": "application/json"}
    method = "GET"
    body = None
    read_parameters = {
        "theme-context": (
            "theme_id",
            "research_date",
            "timeline_offset",
            "research_offset",
            "limit",
        ),
        "context": (
            "t0_scope",
            "upper_limit_event_id",
            "through",
            "after_session",
            "after_id",
            "upper_theme_id",
            "after_theme_id",
            "change_session",
            "after_change_session",
            "after_change_symbol",
            "limit",
        ),
        "stock-context": (
            "symbol",
            "market_session",
            "research_date",
            "limit_event_id",
            "view",
        ),
        "event-candidates": (
            "research_date",
            "through",
            "after",
            "limit",
            "kind",
            "source_domain",
            "source_native_key",
            "url",
            "subject",
            "event_action",
            "object_text",
            "occurred_date",
        ),
    }
    if args.action in read_parameters:
        parameters = {
            ("action" if name == "event_action" else name): getattr(args, name)
            for name in read_parameters[args.action]
            if getattr(args, name) is not None
        }
        path += "?" + urlencode(parameters)
    elif args.action in {"admit", "submit"}:
        token = os.environ.get("STOCK_A_RESEARCH_AUTO_TOKEN")
        if not token:
            _emit(
                {
                    "ok": False,
                    "code": "RESEARCH_AUTO_AUTH_REQUIRED",
                    "message": "未配置本机研究写入凭据。",
                },
                error=True,
            )
            return _EXIT_ARGUMENT
        if args.action == "admit":
            body = (
                b"{}" if sys.stdin.isatty() else sys.stdin.buffer.read(_BODY_LIMIT + 1)
            )
            if not body.strip():
                body = b"{}"
            if len(body) > _BODY_LIMIT:
                _emit(
                    {
                        "ok": False,
                        "code": "RESEARCH_AUTO_PAYLOAD_INVALID",
                        "message": "研究准入输入超过批次限制。",
                    },
                    error=True,
                )
                return _EXIT_ARGUMENT
        else:
            body = sys.stdin.buffer.read(_BODY_LIMIT + 1)
            if not body or len(body) > _BODY_LIMIT:
                _emit(
                    {
                        "ok": False,
                        "code": "RESEARCH_AUTO_PAYLOAD_INVALID",
                        "message": "研究输入为空或超过批次限制。",
                    },
                    error=True,
                )
                return _EXIT_ARGUMENT
        headers.update(
            {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        )
        method = "POST"

    try:
        port = _resolve_service_port(getattr(args, "port", None))
    except ValueError as error:
        _emit(
            {
                "ok": False,
                "code": "RESEARCH_AUTO_PORT_INVALID",
                "message": str(error),
            },
            error=True,
        )
        return _EXIT_ARGUMENT
    connection = HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        raw = response.read(_RESPONSE_LIMIT + 1)
        if len(raw) > _RESPONSE_LIMIT:
            raise ValueError("本机服务响应超过客户端限制")
        payload = json.loads(raw.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("本机服务响应格式无效")
        success = response.status == 200 and payload.get("ok") is True
        # 部分成功保留返回的实际键；全批拒绝用退出码提醒调用方。
        if args.action == "submit" and payload.get("submission_status") == "REJECTED":
            success = False
        _emit(payload, error=not success)
        return _EXIT_OK if success else _EXIT_ENGINEERING
    except (OSError, HTTPException, ValueError) as error:
        _emit(
            {
                "ok": False,
                "code": "RESEARCH_AUTO_LOOPBACK_UNAVAILABLE",
                "message": "本机研究服务未返回有效响应，可在服务恢复后重试。",
                "cause_type": type(error).__name__,
            },
            error=True,
        )
        return _EXIT_ENGINEERING
    finally:
        connection.close()
