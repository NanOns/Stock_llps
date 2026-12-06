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


def register_command(commands: Any) -> None:
    command = commands.add_parser("research-auto", help="读取或提交本机事件研究")
    actions = command.add_subparsers(dest="action", required=True)
    context = actions.add_parser("context", help="按稳定游标读取涨停样本和主题节点")
    context.add_argument("--upper-limit-event-id", type=int, help="本轮固定样本ID上界")
    context.add_argument("--after-session", help="游标的官方交易日")
    context.add_argument("--after-id", type=int, help="游标的样本ID")
    context.add_argument("--upper-theme-id", type=int, help="本轮固定主题ID上界")
    context.add_argument("--after-theme-id", type=int, help="游标的主题ID")
    context.add_argument("--change-session", help="本轮固定的变化观察交易日")
    context.add_argument("--after-change-symbol", help="上一页的规范来源证券代码")
    context.add_argument("--limit", type=int, default=24, help="单页最大样本数")
    stock = actions.add_parser(
        "stock-context", help="读取单股实际财务、行情和已登记证据"
    )
    stock.add_argument("--symbol", required=True, help="实际来源证券代码")
    stock.add_argument("--market-session", help="已就绪行情交易日，缺少行情锚时可省略")
    stock.add_argument("--research-date", help="研究自然日")
    candidates = actions.add_parser(
        "event-candidates", help="按业务键游标读取财务变化候选"
    )
    candidates.add_argument("--research-date", help="研究自然日")
    candidates.add_argument("--through", help="本轮固定候选时钟上界")
    candidates.add_argument("--after", help="上一页返回的JSON游标")
    candidates.add_argument("--limit", type=int, default=24, help="单页最大候选数")
    actions.add_parser("submit", help="从标准输入读取UTF-8 JSON并提交")
    actions.add_parser("status", help="读取研究提交与检索覆盖状态")


def run_research_auto(args: argparse.Namespace) -> int:
    path = _PATH + args.action
    headers = {"Accept": "application/json"}
    method = "GET"
    body = None
    read_parameters = {
        "context": (
            "upper_limit_event_id",
            "after_session",
            "after_id",
            "upper_theme_id",
            "after_theme_id",
            "change_session",
            "after_change_symbol",
            "limit",
        ),
        "stock-context": ("symbol", "market_session", "research_date"),
        "event-candidates": ("research_date", "through", "after", "limit"),
    }
    if args.action in read_parameters:
        parameters = {
            name: getattr(args, name)
            for name in read_parameters[args.action]
            if getattr(args, name) is not None
        }
        path += "?" + urlencode(parameters)
    elif args.action == "submit":
        token = os.environ.get("STOCK_A_RESEARCH_AUTO_TOKEN")
        if not token:
            _emit(
                {
                    "ok": False,
                    "code": "RESEARCH_AUTO_AUTH_REQUIRED",
                    "message": "未配置本机研究提交凭据。",
                },
                error=True,
            )
            return _EXIT_ARGUMENT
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

    connection = HTTPConnection("127.0.0.1", 28766, timeout=30)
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
