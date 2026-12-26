"""Tushare Pro 2000 积分令牌桶限流、日配额账本、三态错误分类与差异化防截断拆片策略。"""

from __future__ import annotations

import errno
import json
import os
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Iterator, TypeVar

from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception,
    retry_if_exception_type,
    stop_after_attempt,
    wait_incrementing,
)

if os.name == "nt":
    import msvcrt
else:
    import fcntl

_SHANGHAI_TZ = timezone(timedelta(hours=8))


def now_shanghai() -> datetime:
    """返回北京时间（UTC+8，无夏令时）当前带时区时间。"""
    return datetime.now(_SHANGHAI_TZ)


def today_shanghai() -> date:
    """返回北京时间（UTC+8，无夏令时）当前自然日，避免跨时区环境日期漂移。"""
    return now_shanghai().date()


# 编程/契约异常集合：严禁被网络重试机制吞没或误判为 TRANSIENT_ERROR
_NON_RETRYABLE_PROGRAMMING_ERRORS = (
    KeyError,
    TypeError,
    AttributeError,
    ZeroDivisionError,
    NameError,
    IndexError,
    AssertionError,
    ValueError,
    SyntaxError,
)

T = TypeVar("T")

EXCHANGE_SHARDS: tuple[str, ...] = ("SSE", "SZSE", "BSE")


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
    """单日调用配额账本（按交易自然日归集总次数与分接口次数，默认每 API 每日 100,000 次上限）。"""

    daily_limit: int = 100_000
    api_daily_limits: dict[str, int] = field(default_factory=dict)
    global_daily_limit: int | None = None
    state_path: Path | None = None
    ledger_date: date = field(default_factory=today_shanghai)
    total_calls: int = 0
    by_api: dict[str, int] = field(default_factory=dict)
    _lock: threading.Lock = field(
        default_factory=threading.Lock, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if self.state_path is not None:
            with self._file_lock():
                self._load_state_locked()

    @contextmanager
    def _file_lock(self, *, timeout_seconds: float = 30.0) -> Iterator[None]:
        """跨进程文件互斥锁（固定 1 字节锁文件防无限追加膨胀，抗初始化写字节竞态并带超时保护）。"""
        if self.state_path is None:
            yield
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self.state_path.with_name(f"{self.state_path.name}.lock")
        flags = os.O_CREAT | os.O_RDWR
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        fd = os.open(str(lock_path), flags)
        locked = False
        retryable_errnos = {
            errno.EACCES,
            errno.EAGAIN,
            errno.EDEADLK,
            errno.EPERM,
        }
        retryable_winerrors = {5, 32, 33}
        try:
            if os.name == "nt":
                deadline = time.monotonic() + max(0.1, float(timeout_seconds))
                while True:
                    try:
                        # 纳入带超时重试循环：若并发进程已先持锁并写入首字节，遇瞬态锁冲突重试而不崩溃
                        if os.fstat(fd).st_size == 0:
                            os.lseek(fd, 0, os.SEEK_SET)
                            os.write(fd, b"0")
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                        locked = True
                        break
                    except OSError as err:
                        winerr = getattr(err, "winerror", None)
                        is_transient = (
                            err.errno in retryable_errnos
                            or winerr in retryable_winerrors
                        )
                        if not is_transient:
                            raise
                        if time.monotonic() >= deadline:
                            raise TimeoutError(
                                f"获取配额账本文件锁超时（>{timeout_seconds:.1f}s）：{lock_path}"
                            ) from err
                        time.sleep(0.01)
                # 持锁后若历史遗留锁文件大于 1 字节则安全截回 1 字节
                if os.fstat(fd).st_size > 1:
                    os.ftruncate(fd, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX)
                locked = True
            yield
        finally:
            try:
                if locked:
                    if os.name == "nt":
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                    else:
                        fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _load_state_locked(self, *, target_date: date | None = None) -> bool:
        """从磁盘加载配额账本；返回 True 表示磁盘日期已跨日须写盘清零。"""
        if self.state_path is None or not self.state_path.is_file():
            return False
        raw_text = self.state_path.read_text(encoding="utf-8")
        try:
            payload = json.loads(raw_text)
        except ValueError as err:
            raise RuntimeError(
                f"配额账本文件损坏，拒绝清零放行请求：{self.state_path} ({err})"
            ) from err
        if not isinstance(payload, dict):
            raise RuntimeError(
                f"配额账本格式非法（非 JSON 对象），拒绝清零放行：{self.state_path}"
            )
        saved_date_raw = payload.get("ledger_date")
        check_date = target_date or self.ledger_date
        if not isinstance(saved_date_raw, str):
            raise RuntimeError(
                f"配额账本缺少有效 ledger_date，拒绝清零放行：{self.state_path}"
            )
        if saved_date_raw != check_date.isoformat():
            self.ledger_date = check_date
            self.by_api = {}
            self.total_calls = 0
            return True
        saved_by_api = payload.get("by_api")
        if not isinstance(saved_by_api, dict):
            raise RuntimeError(
                f"配额账本缺少有效 by_api 对象，拒绝清零放行：{self.state_path}"
            )
        parsed_by_api: dict[str, int] = {}
        for k, v in saved_by_api.items():
            if type(v) is not int or v < 0:
                raise RuntimeError(
                    f"配额账本存在非法计数值 ({k}={v!r})，拒绝清零放行：{self.state_path}"
                )
            parsed_by_api[str(k)] = v
        self.ledger_date = check_date
        self.by_api = parsed_by_api
        self.total_calls = sum(parsed_by_api.values())
        return False

    def _save_state_locked(
        self,
        *,
        ledger_date: date | None = None,
        total_calls: int | None = None,
        by_api: dict[str, int] | None = None,
    ) -> None:
        if self.state_path is None:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_name(
            f".{self.state_path.name}.tmp.{uuid.uuid4().hex}"
        )
        eff_date = ledger_date if ledger_date is not None else self.ledger_date
        eff_by_api = by_api if by_api is not None else self.by_api
        eff_total = total_calls if total_calls is not None else self.total_calls
        payload = {
            "ledger_date": eff_date.isoformat(),
            "daily_limit": self.daily_limit,
            "total_calls": eff_total,
            "by_api": eff_by_api,
        }
        try:
            tmp.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            retrying = Retrying(
                retry=retry_if_exception_type(PermissionError),
                stop=stop_after_attempt(6),
                wait=wait_incrementing(start=0.02, increment=0.03),
                reraise=True,
            )
            retrying(os.replace, tmp, self.state_path)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def _roll_if_needed(self, today: date | None = None) -> None:
        current = today or today_shanghai()
        disk_rolled = False
        if self.state_path is not None and self.state_path.is_file():
            disk_rolled = self._load_state_locked(target_date=current)
        if disk_rolled or current != self.ledger_date:
            # 跨日先落盘清零再更新内存状态，确保磁盘与内存日期严格一致
            self._save_state_locked(ledger_date=current, total_calls=0, by_api={})
            self.ledger_date = current
            self.total_calls = 0
            self.by_api.clear()

    def limit_for_api(self, api_name: str) -> int:
        """返回指定接口的单日配额上限（优先接口覆盖值，默认 100,000 次/接口/日）。"""
        return int(self.api_daily_limits.get(api_name, self.daily_limit))

    def reserve(
        self, api_name: str, count: int = 1, *, today: date | None = None
    ) -> int:
        """事前预扣配额；跨进程加锁重读并原子落盘，超限立即抛出 TushareDailyQuotaError。"""
        if type(count) is not int or count <= 0:
            raise ValueError("count 必须为正整数")
        with self._lock, self._file_lock():
            self._roll_if_needed(today)
            api_used = self.by_api.get(api_name, 0)
            api_cap = self.limit_for_api(api_name)
            if api_used + count > api_cap:
                raise TushareDailyQuotaError(
                    RateLimitState.DAILY_QUOTA_EXHAUSTED,
                    api_name,
                    f"接口 {api_name} 单日配额账本已达上限 ({api_used}/{api_cap})，挂起待次日续跑",
                )
            if (
                self.global_daily_limit is not None
                and self.total_calls + count > self.global_daily_limit
            ):
                raise TushareDailyQuotaError(
                    RateLimitState.DAILY_QUOTA_EXHAUSTED,
                    api_name,
                    f"全局单日配额账本已达上限 ({self.total_calls}/{self.global_daily_limit})，挂起待次日续跑",
                )
            new_by_api = dict(self.by_api)
            new_by_api[api_name] = api_used + count
            new_total = self.total_calls + count
            self._save_state_locked(
                ledger_date=self.ledger_date,
                total_calls=new_total,
                by_api=new_by_api,
            )
            self.total_calls = new_total
            self.by_api = new_by_api
            return new_by_api[api_name]

    def snapshot(self, *, today: date | None = None) -> dict[str, Any]:
        """返回严格只读配额账本快照（跨进程加锁只读解析磁盘 JSON；跨日仅内存投影归零，绝不改写磁盘或 self 状态 R2-P2-04）。"""
        cur_day = today or today_shanghai()
        with self._lock, self._file_lock():
            eff_date = self.ledger_date
            eff_total = self.total_calls
            eff_by_api: dict[str, int] = dict(self.by_api)
            if self.state_path is not None and self.state_path.is_file():
                try:
                    raw = json.loads(self.state_path.read_text(encoding="utf-8"))
                    if isinstance(raw, dict):
                        disk_date_s = raw.get("ledger_date")
                        if isinstance(disk_date_s, str):
                            eff_date = date.fromisoformat(disk_date_s)
                        raw_by_api = raw.get("by_api")
                        if isinstance(raw_by_api, dict):
                            eff_by_api = {str(k): int(v) for k, v in raw_by_api.items()}
                        eff_total = int(
                            raw.get("total_calls", sum(eff_by_api.values()))
                        )
                except (OSError, ValueError, TypeError):
                    pass
            if cur_day != eff_date:
                eff_date = cur_day
                eff_total = 0
                eff_by_api = {}
            remaining_by_api = {
                api: max(0, self.limit_for_api(api) - used)
                for api, used in eff_by_api.items()
            }
            return {
                "ledger_date": eff_date.isoformat(),
                "daily_limit": self.daily_limit,
                "per_api_limit": self.daily_limit,
                "global_daily_limit": self.global_daily_limit,
                "total_calls": eff_total,
                "remaining_by_api": remaining_by_api,
                "by_api": eff_by_api,
            }


class TokenBucketRateLimiter:
    """线程安全令牌桶（默认 180 次/分 + 60s 滑动窗硬上限防突发碰线）+ 按接口日配额账本 + 三态退避执行器。"""

    def __init__(
        self,
        *,
        max_calls_per_minute: int = 180,
        daily_quota_limit: int = 100_000,
        api_daily_limits: dict[str, int] | None = None,
        global_daily_limit: int | None = None,
        ledger_state_path: Path | None = None,
        minute_cooldown_seconds: float = 62.0,
        max_retries: int = 3,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_calls_per_minute <= 0:
            raise ValueError("max_calls_per_minute 必须为正整数")
        self.max_calls_per_minute = int(max_calls_per_minute)
        self.base_rate_per_sec = self.max_calls_per_minute / 60.0
        self.current_rate_per_sec = self.base_rate_per_sec
        self.capacity = float(max(1, min(self.max_calls_per_minute, 10)))
        self.tokens = self.capacity
        self.minute_cooldown_seconds = float(minute_cooldown_seconds)
        self.max_retries = max(0, int(max_retries))
        self._clock = clock_fn
        self._sleep = sleep_fn
        self._last_refill = self._clock()
        self._window_timestamps: deque[float] = deque()
        self._consecutive_ok = 0
        self._recovery_step_calls = 20
        self._lock = threading.Lock()
        self.ledger = DailyQuotaLedger(
            daily_limit=daily_quota_limit,
            api_daily_limits=dict(api_daily_limits or {}),
            global_daily_limit=global_daily_limit,
            state_path=ledger_state_path,
        )

    def acquire(self, api_name: str) -> None:
        """预扣按接口日配额，并同时满足令牌桶平滑速率与连续 60s 滑动窗硬上限。"""
        self.ledger.reserve(api_name)
        while True:
            with self._lock:
                now = self._clock()
                elapsed = max(0.0, now - self._last_refill)
                self.tokens = min(
                    self.capacity, self.tokens + elapsed * self.current_rate_per_sec
                )
                self._last_refill = now
                # 清理 60s 滑动窗外历史时间戳（加 1e-9 容差防浮点舍入死循环）
                cutoff = now - 60.0 + 1e-9
                while self._window_timestamps and self._window_timestamps[0] <= cutoff:
                    self._window_timestamps.popleft()
                window_wait = 0.0
                if len(self._window_timestamps) >= self.max_calls_per_minute:
                    window_wait = max(1e-6, self._window_timestamps[0] + 60.0 - now)
                token_wait = (
                    0.0
                    if self.tokens >= 1.0 - 1e-9
                    else max(1e-6, (1.0 - self.tokens) / self.current_rate_per_sec)
                )
                wait_sec = max(window_wait, token_wait)
                if wait_sec <= 0.0:
                    self.tokens = max(0.0, self.tokens - 1.0)
                    self._window_timestamps.append(now)
                    return
            self._sleep(wait_sec)

    def throttle_down(self) -> None:
        """命中每分钟频控后将令牌速率温和降速至 75%（下限 30 次/分），并重置恢复计数。"""
        with self._lock:
            self.current_rate_per_sec = max(0.5, self.current_rate_per_sec * 0.75)
            self.tokens = 0.0
            self._consecutive_ok = 0

    def record_success(self) -> None:
        """降速状态下连续成功达到阈值后温和恢复 10% 速率直至基础上限。"""
        with self._lock:
            if self.current_rate_per_sec >= self.base_rate_per_sec - 1e-12:
                self._consecutive_ok = 0
                return
            self._consecutive_ok += 1
            if self._consecutive_ok >= self._recovery_step_calls:
                self.current_rate_per_sec = min(
                    self.base_rate_per_sec, self.current_rate_per_sec * 1.10
                )
                self._consecutive_ok = 0

    def execute_with_retry(
        self,
        api_name: str,
        fn: Callable[[], T],
        *,
        on_quota_exhausted: Callable[[str, str], None] | None = None,
    ) -> T:
        """基于 tenacity 执行单次接口调用：无权/日控/编程异常 0 重试，分控降速休眠，瞬时错误指数退避。"""

        def _is_retryable(exc: BaseException) -> bool:
            # TusharePermissionError / TushareDailyQuotaError 虽为子类，但严禁重试
            return type(exc) in (TushareMinuteLimitError, TushareClientError)

        def _wait_seconds(retry_state: RetryCallState) -> float:
            outcome = retry_state.outcome
            exc = outcome.exception() if outcome is not None else None
            if isinstance(exc, TushareMinuteLimitError):
                return self.minute_cooldown_seconds
            return min(30.0, 2.0**retry_state.attempt_number)

        def _before_sleep(retry_state: RetryCallState) -> None:
            outcome = retry_state.outcome
            exc = outcome.exception() if outcome is not None else None
            if isinstance(exc, TushareMinuteLimitError):
                self.throttle_down()

        def _attempt() -> T:
            try:
                self.acquire(api_name)
                result = fn()
                self.record_success()
                return result
            except json.JSONDecodeError as error:
                # R3-P1-08：requests/json.JSONDecodeError 是 ValueError 子类，网关返回 502 HTML 页须按瞬时网络错重试
                raise TushareClientError(
                    RateLimitState.TRANSIENT_ERROR, api_name, f"JSON 解码失败：{error}"
                ) from error
            except (TusharePermissionError, *_NON_RETRYABLE_PROGRAMMING_ERRORS):
                raise
            except TushareDailyQuotaError as error:
                if on_quota_exhausted is not None:
                    on_quota_exhausted(api_name, str(error))
                raise
            except (TushareMinuteLimitError, TushareClientError):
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
                if state == RateLimitState.MINUTE_LIMIT:
                    raise TushareMinuteLimitError(state, api_name, str(exc)) from exc
                raise TushareClientError(state, api_name, str(exc)) from exc

        retrying = Retrying(
            stop=stop_after_attempt(self.max_retries + 1),
            retry=retry_if_exception(_is_retryable),
            wait=_wait_seconds,
            before_sleep=_before_sleep,
            sleep=self._sleep,
            reraise=True,
        )
        return retrying(_attempt)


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
    api_name: str,
    *,
    row_count: int = 0,
    row_limit: int = 6000,
    single_date_or_period: bool = False,
) -> str:
    """返回各接口差异化防截断拆片策略标识（无法再缩日期时改走 offset 分页/代码分片防死循环）。"""
    if api_name == "stock_basic":
        return "EXCHANGE_SHARD"
    if api_name == "index_member_all":
        return "SW_DRILLDOWN_L2_L3"
    if api_name in {"stk_limit", "block_trade", "disclosure_date"}:
        return (
            "OFFSET_OR_TS_PREFIX"
            if should_split_response(row_count, row_limit)
            else "SINGLE_DAY"
        )
    if should_split_response(row_count, row_limit):
        return "OFFSET_OR_TS_PREFIX" if single_date_or_period else "DATE_BISECT"
    return "NONE"
