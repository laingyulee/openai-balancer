# circuit_breaker.py - 电路断路器和指数退避实现
import asyncio
import time
import random
from enum import Enum
from typing import Optional, Dict, Any, Callable, Awaitable
from dataclasses import dataclass, field


class CircuitState(Enum):
    CLOSED = "closed"      # 正常状态，请求正常通过
    OPEN = "open"          # 断开状态，请求被阻断
    HALF_OPEN = "half_open" # 半开状态，尝试性通过部分请求


@dataclass
class CircuitBreakerConfig:
    """电路断路器配置"""
    failure_threshold: int = 5  # 失败阈值
    timeout: float = 60.0       # 断开状态超时时间（秒）
    recovery_timeout: float = 30.0  # 断开到半开状态的时间（秒）
    expected_exception: tuple = (Exception,)  # 被认为是失败的异常类型
    name: str = "default_circuit_breaker"


class CircuitBreaker:
    """电路断路器实现"""

    def __init__(self, config: CircuitBreakerConfig = None):
        self.config = config or CircuitBreakerConfig()
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.last_failure_time = 0.0
        self.lock = asyncio.Lock()

        # 统计信息
        self.total_requests = 0
        self.total_successes = 0
        self.total_failures = 0

    async def _check_state(self):
        """检查并可能转换电路状态"""
        async with self.lock:
            if self.state == CircuitState.OPEN:
                # 检查是否超时，需要转换到半开状态
                if time.time() - self.last_failure_time >= self.config.timeout:
                    self.state = CircuitState.HALF_OPEN
            elif self.state == CircuitState.HALF_OPEN:
                # 在半开状态下，如果失败次数超过阈值，重新进入断开状态
                if self.failure_count >= self.config.failure_threshold:
                    self.state = CircuitState.OPEN
                    self.last_failure_time = time.time()

    async def call(self, func: Callable[..., Awaitable], *args, **kwargs) -> Any:
        """执行带有电路断路器保护的函数"""
        await self._check_state()

        async with self.lock:
            self.total_requests += 1

            if self.state == CircuitState.OPEN:
                # 电路处于断开状态，直接抛出异常
                self.total_failures += 1
                raise Exception(f"Circuit breaker is OPEN for {self.config.name}")

            try:
                # 执行函数
                result = await func(*args, **kwargs)

                # 调用成功
                await self._on_success()
                self.total_successes += 1
                return result

            except self.config.expected_exception as e:
                # 调用失败
                await self._on_failure()
                self.total_failures += 1
                raise e

    async def _on_success(self):
        """调用成功时的处理"""
        async with self.lock:
            self.failure_count = 0
            if self.state != CircuitState.CLOSED:
                self.state = CircuitState.CLOSED

    async def _on_failure(self):
        """调用失败时的处理"""
        async with self.lock:
            self.failure_count += 1
            self.last_failure_time = time.time()

            # 如果失败次数超过阈值，进入断开状态
            if self.failure_count >= self.config.failure_threshold:
                self.state = CircuitState.OPEN

    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        return {
            'state': self.state.value,
            'failure_count': self.failure_count,
            'total_requests': self.total_requests,
            'total_successes': self.total_successes,
            'total_failures': self.total_failures,
            'failure_rate': self.total_failures / max(self.total_requests, 1) * 100
        }


class ExponentialBackoff:
    """指数退避实现"""

    def __init__(self, base_delay: float = 0.1, max_delay: float = 60.0, multiplier: float = 2.0, jitter: bool = True):
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.multiplier = multiplier
        self.jitter = jitter

    def calculate_delay(self, attempt: int) -> float:
        """计算退避延迟时间"""
        # 指数增长
        delay = min(self.base_delay * (self.multiplier ** attempt), self.max_delay)

        # 添加随机抖动以避免雷群效应
        if self.jitter:
            delay = delay * (0.5 + random.random() * 0.5)

        return delay

    async def call_with_backoff(self, func: Callable[..., Awaitable], max_attempts: int = 5, *args, **kwargs) -> Any:
        """执行带有指数退避的函数调用"""
        last_exception = None

        for attempt in range(max_attempts):
            try:
                return await func(*args, **kwargs)
            except Exception as e:
                last_exception = e

                if attempt == max_attempts - 1:  # 最后一次尝试
                    break

                delay = self.calculate_delay(attempt)
                await asyncio.sleep(delay)

        raise last_exception


class OptimizedRetryStrategy:
    """优化的重试和断路器策略"""

    def __init__(self, circuit_breaker_config: CircuitBreakerConfig = None, backoff_config: ExponentialBackoff = None):
        self.circuit_breaker = CircuitBreaker(circuit_breaker_config)
        self.backoff = backoff_config or ExponentialBackoff()

    async def execute_with_protection(self, func: Callable[..., Awaitable], *args, **kwargs) -> Any:
        """执行带有电路断路器和指数退避保护的函数"""
        # 使用指数退避调用电路断路器保护的函数
        return await self.backoff.call_with_backoff(
            self.circuit_breaker.call,
            func,
            *args,
            **kwargs
        )

    def get_circuit_breaker_stats(self) -> Dict[str, Any]:
        """获取电路断路器统计信息"""
        return self.circuit_breaker.get_stats()


# 全局实例
default_circuit_breaker = CircuitBreaker()
default_backoff = ExponentialBackoff()
optimized_retry_strategy = OptimizedRetryStrategy()