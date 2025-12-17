# rate_limiter.py - 高效的速率限制系统
import asyncio
import time
from collections import deque, defaultdict
from typing import List, Dict, Optional, Tuple
from dataclasses import dataclass, field
import threading


@dataclass
class RateLimitConfig:
    """速率限制配置"""
    rpm_limit: int  # 每分钟请求数
    tpm_limit: int  # 每分钟令牌数
    daily_request_limit: int  # 每日请求数


@dataclass
class SlidingWindowCounter:
    """滑动窗口计数器"""
    window_size: int  # 窗口大小（秒）
    limit: int  # 限制数量
    requests: deque = field(default_factory=deque)  # 请求时间戳队列
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def add_request(self, count: int = 1) -> Tuple[bool, int]:
        """添加请求到窗口，返回 (是否允许, 剩余容量)"""
        async with self.lock:
            now = time.time()
            window_start = now - self.window_size

            # 清理过期的请求
            while self.requests and self.requests[0] < window_start:
                self.requests.popleft()

            # 计算当前窗口内的请求数
            current_count = len(self.requests) + (count - 1)  # count-1 因为我们要添加一个新请求

            if current_count < self.limit:
                # 添加新请求的时间戳
                self.requests.append(now)
                remaining = self.limit - len(self.requests)
                return True, remaining
            else:
                remaining = max(0, self.limit - len(self.requests))
                return False, remaining

    async def get_remaining_capacity(self) -> int:
        """获取剩余容量"""
        async with self.lock:
            now = time.time()
            window_start = now - self.window_size

            # 清理过期的请求
            while self.requests and self.requests[0] < window_start:
                self.requests.popleft()

            return max(0, self.limit - len(self.requests))


class TokenBucket:
    """令牌桶算法实现"""

    def __init__(self, capacity: int, refill_rate: float):
        self.capacity = capacity  # 桶容量
        self.refill_rate = refill_rate  # 每秒补充速率
        self.tokens = capacity  # 当前令牌数
        self.last_refill = time.time()
        self.lock = asyncio.Lock()

    async def consume(self, tokens: int) -> Tuple[bool, int]:
        """消费令牌，返回 (是否成功, 剩余令牌数)"""
        async with self.lock:
            now = time.time()
            # 计算应该补充的令牌数
            time_passed = now - self.last_refill
            tokens_to_add = time_passed * self.refill_rate

            # 更新令牌数，不超过容量
            self.tokens = min(self.capacity, self.tokens + tokens_to_add)
            self.last_refill = now

            if self.tokens >= tokens:
                self.tokens -= tokens
                return True, int(self.tokens)
            else:
                return False, int(self.tokens)

    async def get_available_tokens(self) -> int:
        """获取可用令牌数"""
        async with self.lock:
            now = time.time()
            time_passed = now - self.last_refill
            tokens_to_add = time_passed * self.refill_rate
            return int(min(self.capacity, self.tokens + tokens_to_add))


class DailyCounter:
    """每日计数器"""

    def __init__(self, limit: int):
        self.limit = limit
        self.daily_count = 0
        self.last_reset_date = int(time.time() // 86400)  # 当前日期的天数
        self.lock = asyncio.Lock()

    async def add(self, count: int = 1) -> Tuple[bool, int]:
        """增加计数，返回 (是否允许, 剩余容量)"""
        async with self.lock:
            current_date = int(time.time() // 86400)

            # 如果是新的一天，重置计数器
            if current_date != self.last_reset_date:
                self.daily_count = 0
                self.last_reset_date = current_date

            if self.daily_count + count <= self.limit:
                self.daily_count += count
                remaining = self.limit - self.daily_count
                return True, remaining
            else:
                remaining = max(0, self.limit - self.daily_count)
                return False, remaining

    async def get_remaining(self) -> int:
        """获取剩余容量"""
        async with self.lock:
            current_date = int(time.time() // 86400)
            if current_date != self.last_reset_date:
                return self.limit
            return max(0, self.limit - self.daily_count)


class OptimizedRateLimiter:
    """优化的速率限制器"""

    def __init__(self):
        # 客户端速率限制器存储
        self.rpm_limiters: Dict[str, SlidingWindowCounter] = {}
        self.tpm_buckets: Dict[str, TokenBucket] = {}
        self.daily_counters: Dict[str, DailyCounter] = {}
        self.lock = asyncio.Lock()

        # 全局速率限制器（可选）
        self.global_rpm: Optional[SlidingWindowCounter] = None
        self.global_tpm: Optional[TokenBucket] = None
        self.global_daily: Optional[DailyCounter] = None

        # 性能统计
        self.stats = {
            'total_requests': 0,
            'blocked_requests': 0,
            'rate_limit_errors': 0
        }
        self.stats_lock = threading.Lock()

    def set_global_limits(self, rpm_limit: int, tpm_limit: int, daily_limit: int):
        """设置全局速率限制"""
        self.global_rpm = SlidingWindowCounter(60, rpm_limit)
        self.global_tpm = TokenBucket(tpm_limit, tpm_limit / 60.0)
        self.global_daily = DailyCounter(daily_limit)

    async def _ensure_client_limiters(self, client_id: str, config: RateLimitConfig):
        """确保客户端的速率限制器存在"""
        async with self.lock:
            if client_id not in self.rpm_limiters:
                self.rpm_limiters[client_id] = SlidingWindowCounter(60, config.rpm_limit)
                self.tpm_buckets[client_id] = TokenBucket(config.tpm_limit, config.tpm_limit / 60.0)
                self.daily_counters[client_id] = DailyCounter(config.daily_request_limit)

    async def check_rate_limit(self, client_id: str, config: RateLimitConfig,
                              request_tokens: int = 1, completion_tokens: int = 100) -> Tuple[bool, Dict[str, int]]:
        """
        检查速率限制
        返回: (是否允许, {剩余容量详情})
        """
        await self._ensure_client_limiters(client_id, config)

        total_tokens = request_tokens + completion_tokens

        # 检查客户端级别的限制
        rpm_allowed, rpm_remaining = await self.rpm_limiters[client_id].add_request()
        tpm_allowed, tpm_remaining = await self.tpm_buckets[client_id].consume(total_tokens)
        daily_allowed, daily_remaining = await self.daily_counters[client_id].add()

        # 检查全局级别的限制（如果设置了）
        global_rpm_allowed = True
        global_tpm_allowed = True
        global_daily_allowed = True
        global_rpm_remaining = 0
        global_tpm_remaining = 0
        global_daily_remaining = 0

        if self.global_rpm:
            global_rpm_allowed, global_rpm_remaining = await self.global_rpm.add_request()
        if self.global_tpm:
            global_tpm_allowed, global_tpm_remaining = await self.global_tpm.consume(total_tokens)
        if self.global_daily:
            global_daily_allowed, global_daily_remaining = await self.global_daily.add()

        # 更新统计
        with self.stats_lock:
            self.stats['total_requests'] += 1

        # 判断是否允许请求
        allowed = (rpm_allowed and tpm_allowed and daily_allowed and
                  global_rpm_allowed and global_tpm_allowed and global_daily_allowed)

        if not allowed:
            with self.stats_lock:
                self.stats['blocked_requests'] += 1
                self.stats['rate_limit_errors'] += 1

        return allowed, {
            'rpm_remaining': min(rpm_remaining, global_rpm_remaining) if self.global_rpm else rpm_remaining,
            'tpm_remaining': min(tpm_remaining, global_tpm_remaining) if self.global_tpm else tpm_remaining,
            'daily_remaining': min(daily_remaining, global_daily_remaining) if self.global_daily else daily_remaining,
            'rpm_limit': config.rpm_limit,
            'tpm_limit': config.tpm_limit,
            'daily_limit': config.daily_request_limit
        }

    async def get_client_status(self, client_id: str, config: RateLimitConfig) -> Dict[str, int]:
        """获取客户端的速率限制状态"""
        await self._ensure_client_limiters(client_id, config)

        return {
            'rpm_remaining': await self.rpm_limiters[client_id].get_remaining_capacity(),
            'tpm_remaining': await self.tpm_buckets[client_id].get_available_tokens(),
            'daily_remaining': await self.daily_counters[client_id].get_remaining(),
            'rpm_limit': config.rpm_limit,
            'tpm_limit': config.tpm_limit,
            'daily_limit': config.daily_request_limit
        }

    async def remove_client(self, client_id: str):
        """移除客户端的速率限制器（清理资源）"""
        async with self.lock:
            self.rpm_limiters.pop(client_id, None)
            self.tpm_buckets.pop(client_id, None)
            self.daily_counters.pop(client_id, None)

    def get_stats(self) -> Dict[str, int]:
        """获取性能统计"""
        with self.stats_lock:
            return self.stats.copy()

    async def cleanup_expired_clients(self, max_idle_time: int = 3600):
        """清理长时间未使用的客户端限制器"""
        async with self.lock:
            current_time = time.time()
            clients_to_remove = []

            for client_id in list(self.rpm_limiters.keys()):
                # 检查最后一次使用时间（通过检查请求队列的时间）
                last_activity = 0
                if self.rpm_limiters[client_id].requests:
                    last_activity = self.rpm_limiters[client_id].requests[-1]

                if current_time - last_activity > max_idle_time:
                    clients_to_remove.append(client_id)

            for client_id in clients_to_remove:
                await self.remove_client(client_id)

            if clients_to_remove:
                print(f"🧹 清理了 {len(clients_to_remove)} 个空闲的速率限制器")

    async def check_rate_limit_batch(self, limits: List[Tuple[str, RateLimitConfig, int, int]]) -> List[Tuple[bool, Dict[str, int]]]:
        """批量检查速率限制以提高性能"""
        results = []
        for client_id, config, req_tokens, comp_tokens in limits:
            result = await self.check_rate_limit(client_id, config, req_tokens, comp_tokens)
            results.append(result)
        return results


# 全局速率限制器实例
rate_limiter = OptimizedRateLimiter()