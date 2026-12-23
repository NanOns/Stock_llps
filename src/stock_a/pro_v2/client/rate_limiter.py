"""Tushare Pro 2000 积分令牌桶限流、日配额账本、三态错误分类与差异化防截断拆片策略。"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta
from enum import Enum
from typing import Any, TypeVar

T = TypeVar("T")

EXCHANGE_SHARDS: tuple[str, ...] = ("SSE", "SZSE", "BSE")
TS_CODE_PREFIX_SHARDS: tuple[str, ...] = (
    "000",
    "001",
    "002",
    "003",
    "300",
    "301",
    "600",
    "601",
    "603",
    "605",
    "688",
    "689",
    "43",
    "83",
    "87",
    "92",
)


class RateLimitState(str, Enum):
    """Tushare 接口错误三态分类（叠加瞬态网络错误）。"""

    OK = "OK"
    NO_PERMISSION = "NO_PERMISSION"
    MINUTE_LIMIT = "MINUTE_LIMIT"
    DAILY_QUOTA_EXHAUSTED = "DAILY_QUOTA_EXHAUSTED"
    TRANSIENT_ERROR = "TRANSIENT_ERROR"


class TushareClientError(RuntimeError):
    """Tushare Pro 客户端基础异常。"""

    def __init__(self, state: RateLimitState, api_name: str, message: str):
        super().__init__(message)
        self.state = state
        self.api_name = api_name


class TusharePermissionError(TushareClientError):
    """无积分或接口权限异常：立即熔断零重试。"""


class TushareMinuteLimitError(TushareClientError):
    """每分钟频控触顶异常：降速并休眠 62s 自动重试。"""


class TushareDailyQuotaError(TushareClientError):
    """单日配额耗尽异常：持久化 checkpoint 优雅挂起待次日续跑。"""


_NO_PERMISSION_KEYWORDS = (
    "没有接口访问权限",
    "您没有访问该接口的权限",
    "抱歉，您没有",
    "积分不足",
    "权限不足",
    "token不对",
    "token无效",
    "invalid token",
    "permission denied",
)
_DAILY_QUOTA_KEYWORDS = (
    "每天最多访问",
    "每日最多访问",
    "当日最多",
    "今日调用次数",
    "每日上限",
    "daily quota",
    "exceeded daily",
)
_MINUTE_LIMIT_KEYWORDS = (
    "每分钟最多访问",
    "每分钟最多",
    "访问过于频繁",
    "频率限制",
    "rate limit",
    "too many requests",
)


def classify_tushare_error(message: str, *, code: int | None = None) -> RateLimitState:
    """精准解析 Tushare 返回报错文本与错误码，区分无权熔断 / 分钟频控 / 日配额耗尽三态。"""
    text = (message or "").strip()
    lowered = text.casefold()
    if any(
        keyword in text or keyword in lowered for keyword in _NO_PERMISSION_KEYWORDS
    ):
        return RateLimitState.NO_PERMISSION
    hit_daily = any(
        keyword in text or keyword in lowered for keyword in _DAILY_QUOTA_KEYWORDS
    )
    hit_minute = any(
        keyword in text or keyword in lowered for keyword in _MINUTE_LIMIT_KEYWORDS
    )
    # 若同时包含“每分钟最多”与“每天最多”的复合说明文案，优先按分钟频控退避重试，避免误挂起整天。
    if hit_minute and hit_daily:
        return RateLimitState.MINUTE_LIMIT
    if hit_daily:
        return RateLimitState.DAILY_QUOTA_EXHAUSTED
    if hit_minute:
        return RateLimitState.MINUTE_LIMIT
    if code == 40203 and "每分钟" not in text and "每天" not in text:
        return RateLimitState.NO_PERMISSION
    if code == 429:
        return RateLimitState.MINUTE_LIMIT
    return RateLimitState.TRANSIENT_ERROR


@dataclass
class DailyQuotaLedger:
    """单日调用配额账本（按交易自然日归集总次数与分接口次数）。"""

    daily_limit: int = 50_000
    ledger_date: date = field(default_factory=date.today)
    total_calls: int = 0
    by_api: dict[str, int] = field(default_factory=dict)
    _lock: threading.Lock = field(
        default_factory=threading.Lock, repr=False, compare=False
    )

    def _roll_if_needed(self, today: date | None = None) -> None:
        current = today or date.today()
        if current != self.ledger_date:
            self.ledger_date = current
            self.total_calls = 0
            self.by_api.clear()

    def reserve(
        self, api_name: str, count: int = 1, *, today: date | None = None
    ) -> int:
        """事前预扣配额；若超单日总上限立即抛出 TushareDailyQuotaError。"""
        if type(count) is not int or count <= 0:
            raise ValueError("count 必须为正整数")
        with self._lock:
            self._roll_if_needed(today)
            if self.total_calls + count > self.daily_limit:
                raise TushareDailyQuotaError(
                    RateLimitState.DAILY_QUOTA_EXHAUSTED,
                    api_name,
                    f"单日配额账本已达上限 ({self.total_calls}/{self.daily_limit})，挂起待次日续跑",
                )
            self.total_calls += count
            self.by_api[api_name] = self.by_api.get(api_name, 0) + count
            return self.total_calls

    def snapshot(self, *, today: date | None = None) -> dict[str, Any]:
        """返回只读配额账本快照（跨日自动滚动清零）。"""
        with self._lock:
            self._roll_if_needed(today)
            return {
                "ledger_date": self.ledger_date.isoformat(),
                "daily_limit": self.daily_limit,
                "total_calls": self.total_calls,
                "remaining": max(0, self.daily_limit - self.total_calls),
                "by_api": dict(self.by_api),
            }


class TokenBucketRateLimiter:
    """线程安全令牌桶（默认 180 次/分）+ 日配额账本 + 三态自适应退避执行器。"""

    def __init__(
        self,
        *,
        max_calls_per_minute: int = 180,
        daily_quota_limit: int = 50_000,
        minute_cooldown_seconds: float = 62.0,
        max_retries: int = 3,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_calls_per_minute <= 0:
            raise ValueError("max_calls_per_minute 必须为正整数")
        self.base_rate_per_sec = max_calls_per_minute / 60.0
        self.current_rate_per_sec = self.base_rate_per_sec
        self.capacity = float(max(1, min(max_calls_per_minute, 30)))
        self.tokens = self.capacity
        self.minute_cooldown_seconds = float(minute_cooldown_seconds)
        self.max_retries = max(0, int(max_retries))
        self._clock = clock_fn
        self._sleep = sleep_fn
        self._last_refill = self._clock()
        self._lock = threading.Lock()
        self.ledger = DailyQuotaLedger(daily_limit=daily_quota_limit)

    def acquire(self, api_name: str) -> None:
        """预扣日配额并等待令牌桶可用令牌。"""
        self.ledger.reserve(api_name)
        while True:
            with self._lock:
                now = self._clock()
                elapsed = max(0.0, now - self._last_refill)
                self.tokens = min(
                    self.capacity, self.tokens + elapsed * self.current_rate_per_sec
                )
                self._last_refill = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                wait_sec = (1.0 - self.tokens) / self.current_rate_per_sec
            self._sleep(wait_sec)

    def throttle_down(self) -> None:
        """命中每分钟频控后将令牌速率温和降速至 75%（下限 30 次/分）。"""
        with self._lock:
            self.current_rate_per_sec = max(0.5, self.current_rate_per_sec * 0.75)
            self.tokens = 0.0

    def execute_with_retry(
        self,
        api_name: str,
        fn: Callable[[], T],
        *,
        on_quota_exhausted: Callable[[str, str], None] | None = None,
    ) -> T:
        """执行单次接口调用并按三态规则处置：无权0重试、分控休眠62s重试、日控回调挂起。"""
        attempt = 0
        while True:
            try:
                self.acquire(api_name)
                return fn()
            except TusharePermissionError:
                raise
            except TushareDailyQuotaError as error:
                if on_quota_exhausted is not None:
                    on_quota_exhausted(api_name, str(error))
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                state = classify_tushare_error(str(exc), code=code)
                if state == RateLimitState.NO_PERMISSION:
                    raise TusharePermissionError(state, api_name, str(exc)) from exc
                if state == RateLimitState.DAILY_QUOTA_EXHAUSTED:
                    if on_quota_exhausted is not None:
                        on_quota_exhausted(api_name, str(exc))
                    raise TushareDailyQuotaError(state, api_name, str(exc)) from exc
                if attempt >= self.max_retries:
                    if state == RateLimitState.MINUTE_LIMIT:
                        raise TushareMinuteLimitError(
                            state, api_name, str(exc)
                        ) from exc
                    raise TushareClientError(state, api_name, str(exc)) from exc
                attempt += 1
                if state == RateLimitState.MINUTE_LIMIT:
                    self.throttle_down()
                    self._sleep(self.minute_cooldown_seconds)
                else:
                    self._sleep(min(30.0, 2.0**attempt))


def split_date_range(start_date: date, end_date: date) -> list[tuple[date, date]]:
    """当区间拉取触及上限 >= 90% 时，二分拆分日期区间防静默截断。"""
    if start_date >= end_date:
        return [(start_date, end_date)]
    span_days = (end_date - start_date).days
    mid = start_date + timedelta(days=span_days // 2)
    return [(start_date, mid), (mid + timedelta(days=1), end_date)]


def should_split_response(
    row_count: int, row_limit: int, *, threshold_ratio: float = 0.90
) -> bool:
    """判断单次返回行数是否逼近接口上限（默认 >= 90% 触发防截断拆片）。"""
    return row_limit > 0 and row_count >= int(row_limit * threshold_ratio)


def plan_shard_strategy(
    api_name: str, *, row_count: int = 0, row_limit: int = 6000
) -> str:
    """返回各接口差异化防截断拆片策略标识。"""
    if api_name == "stock_basic":
        return "EXCHANGE_SHARD"
    if api_name == "index_member_all":
        return "SW_DRILLDOWN_L2_L3"
    if api_name in {"stk_limit", "block_trade"}:
        return (
            "OFFSET_OR_TS_PREFIX"
            if should_split_response(row_count, row_limit)
            else "SINGLE_DAY"
        )
    if should_split_response(row_count, row_limit):
        return "DATE_BISECT"
    return "NONE"
