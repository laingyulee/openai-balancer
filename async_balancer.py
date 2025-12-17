# async_balancer.py
import asyncio
import time
import json
from datetime import datetime
from collections import deque
from typing import List, Dict, Any, Optional, Tuple

import openai
import httpx
from rate_limiter import rate_limiter, RateLimitConfig
from priority_balancer import OptimizedClientSelector
from circuit_breaker import OptimizedRetryStrategy, CircuitBreaker, CircuitBreakerConfig, ExponentialBackoff
from monitoring import monitor
from request_queue import request_processor, RequestPriority


def validate_config_limits(rpm_limit: int, tpm_limit: int, daily_request_limit: int):
    """Validate configuration limits are reasonable"""
    if rpm_limit <= 0 or rpm_limit > 100000:  # Reasonable upper bound
        raise ValueError(f"RPM limit must be between 1 and 100,000, got {rpm_limit}")
    if tpm_limit <= 0 or tpm_limit > 10000000:  # Reasonable upper bound
        raise ValueError(f"TPM limit must be between 1 and 10,000,000, got {tpm_limit}")
    if daily_request_limit <= 0 or daily_request_limit > 100000000:  # Reasonable upper bound
        raise ValueError(f"Daily limit must be between 1 and 100,000,000, got {daily_request_limit}")

# --- 常量配置 ---
RETRY_STATUS_CODES = {429, 500, 502, 503, 504}
AUTH_ERROR_CODE = 401
DEFAULT_OPENAI_BASE_URL = "https://api.openai.com/v1"
TOKENS_PER_CHAR_ESTIMATE = 0.5
DEFAULT_MAX_COMPLETION_TOKENS_ESTIMATE = 100

# Create a shared HTTP transport with connection pooling for all clients
SHARED_TRANSPORT = httpx.AsyncHTTPTransport(
    limits=httpx.Limits(
        max_keepalive_connections=20,
        max_connections=100,
        keepalive_expiry=60.0
    )
)
SHARED_HTTP_CLIENT = httpx.AsyncClient(transport=SHARED_TRANSPORT)

class ClientEntry:
    """
    封装单个OpenAI客户端及其健康状态和限额信息。
    """
    def __init__(self, key_id: str, api_key: str, base_url: str,
                 rpm_limit: int, tpm_limit: int, daily_request_limit: int):
        # Validate configuration limits
        validate_config_limits(rpm_limit, tpm_limit, daily_request_limit)

        # Use shared HTTP client for connection pooling
        self.client = openai.AsyncOpenAI(
            api_key=api_key,
            base_url=base_url,
            http_client=SHARED_HTTP_CLIENT
        )
        self.key_id = key_id # 唯一标识符，方便Web界面管理
        self.key = api_key
        self.lock = asyncio.Lock()

        self.last_used = 0
        self.failed_attempts = 0
        self.is_healthy = True
        self.cool_down_until = 0

        # 使用优化的速率限制配置
        self.rate_config = RateLimitConfig(
            rpm_limit=rpm_limit,
            tpm_limit=tpm_limit,
            daily_request_limit=daily_request_limit
        )

        # 初始化电路断路器
        cb_config = CircuitBreakerConfig(
            failure_threshold=3,
            timeout=30.0,
            name=f"client_{key_id}"
        )
        self.circuit_breaker = CircuitBreaker(cb_config)
        self.backoff = ExponentialBackoff(base_delay=0.5, max_delay=10.0)

        # 保持向后兼容的属性
        self.rpm_limit = rpm_limit
        self.tpm_limit = tpm_limit
        self.daily_request_limit = daily_request_limit

        # Add these attributes for backward compatibility with existing code
        self.current_rpm = 0
        self.current_tpm = 0
        self.current_daily_requests = 0

    async def update_usage(self, request_tokens: int, completion_tokens: int):
        """更新使用统计 - 现在由速率限制器处理"""
        # 这个方法保留是为了向后兼容，但实际逻辑已经移到速率限制器
        # 同时更新旧的属性以保持向后兼容
        self.current_rpm += 1
        self.current_tpm += (request_tokens + completion_tokens)
        self.current_daily_requests += 1

    async def get_remaining_capacity(self, estimated_request_tokens: int = 1, estimated_completion_tokens: int = DEFAULT_MAX_COMPLETION_TOKENS_ESTIMATE) -> Tuple[int, int, int]:
        """获取剩余容量 - 使用优化的速率限制器"""
        status = await rate_limiter.get_client_status(self.key_id, self.rate_config)
        return status['rpm_remaining'], status['tpm_remaining'], status['daily_remaining']

    async def check_rate_limit(self, request_tokens: int = 1, completion_tokens: int = DEFAULT_MAX_COMPLETION_TOKENS_ESTIMATE) -> Tuple[bool, Dict[str, int]]:
        """检查速率限制"""
        return await rate_limiter.check_rate_limit(
            self.key_id,
            self.rate_config,
            request_tokens,
            completion_tokens
        )

    def get_status(self) -> Dict[str, Any]:
        """返回客户端的当前状态，供Web界面显示"""
        return {
            "key_id": self.key_id,
            "api_key_short": f"{self.key[:5]}...",
            "is_healthy": self.is_healthy,
            "failed_attempts": self.failed_attempts,
            "cool_down_remaining_sec": max(0, round(self.cool_down_until - time.time())),
            "rpm_limit": self.rpm_limit,
            "tpm_limit": self.tpm_limit,
            "daily_request_limit": self.daily_request_limit,
            "current_rpm": self.current_rpm,
            "current_tpm": self.current_tpm,
            "current_daily_requests": self.current_daily_requests,
            "last_used": datetime.fromtimestamp(self.last_used).strftime('%Y-%m-%d %H:%M:%S') if self.last_used else "N/A",
            "base_url": str(self.client.base_url)
        }

    def __repr__(self):
        return (f"ClientEntry(id={self.key_id}, key={self.key[:5]}..., healthy={self.is_healthy}, "
                f"failures={self.failed_attempts}, cooldown_until={round(self.cool_down_until - time.time())}s, "
                f"RPM={self.current_rpm}/{self.rpm_limit}, TPM={self.current_tpm}/{self.tpm_limit}, "
                f"Daily={self.current_daily_requests}/{self.daily_request_limit})")

class OpenAILoadBalancer:
    """
    OpenAI API请求的负载均衡器，支持异步、动态限额和智能调度。
    """
    _instance = None
    _initialized = False

    def __new__(cls, *args, **kwargs):
        if not cls._instance:
            cls._instance = super(OpenAILoadBalancer, cls).__new__(cls)
        return cls._instance

    def __init__(self, client_configs: List[Dict[str, Any]] = None, base_url: str = DEFAULT_OPENAI_BASE_URL,
                 max_retries_per_key: int = 2, cool_down_period_sec: int = 30,
                 global_max_attempts: int = 5):
        if self._initialized:
            return

        self.client_entries: Dict[str, ClientEntry] = {} # 字典存储，方便按key_id查找
        self.base_url = base_url
        self.max_retries_per_key = max_retries_per_key
        self.cool_down_period_sec = cool_down_period_sec
        self.global_max_attempts = global_max_attempts
        self.client_lock = asyncio.Lock() # 保护客户端列表和调度逻辑

        # 初始化优化的客户端选择器
        self.client_selector = OptimizedClientSelector()

        if client_configs:
            try:
                loop = asyncio.get_event_loop()
                # Use run_until_complete with the async function properly
                loop.run_until_complete(self._load_clients_from_config(client_configs))
            except RuntimeError:
                # If no event loop, create one temporarily
                import asyncio as async_lib
                loop = async_lib.new_event_loop()
                async_lib.set_event_loop(loop)
                # Use the async_lib reference for run_until_complete
                loop.run_until_complete(self._load_clients_from_config(client_configs))
                # Don't close the loop as it might be used elsewhere

        print(f"✅ 负载均衡器已初始化。")
        self._initialized = True

    async def _load_clients_from_config(self, client_configs: List[Dict[str, Any]]):
        """从配置列表加载或重新加载客户端"""
        async with self.client_lock:
            # 清空现有客户端和选择器
            old_keys = set(self.client_entries.keys())
            self.client_entries.clear()

            # 加载新客户端
            for config in client_configs:
                key_id = config.get("id")
                if not key_id:
                    # 如果没有ID，生成一个简单的哈希作为ID
                    key_id = f"key_{hash(config['api_key'])}"
                # 如果配置中包含base_url，则使用配置中的值，否则使用默认值
                base_url = config.get("base_url", self.base_url)
                client_entry = ClientEntry(
                    key_id=key_id,
                    api_key=config["api_key"],
                    base_url=base_url,
                    rpm_limit=config.get("rpm_limit", 3000),
                    tpm_limit=config.get("tpm_limit", 250000),
                    daily_request_limit=config.get("daily_request_limit", 5000)
                )
                self.client_entries[key_id] = client_entry

            # 更新客户端选择器
            for key_id, client_entry in self.client_entries.items():
                await self.client_selector.add_client(key_id, client_entry)

            # 清理不存在的客户端
            for key in old_keys:
                if key not in self.client_entries:
                    await self.client_selector.remove_client(key)

            print(f"   - 已加载/重新加载 {len(self.client_entries)} 个客户端。")


    # 提供一个用于热更新客户端配置的方法
    async def reload_clients(self, client_configs: List[Dict[str, Any]]):
        """重新加载客户端配置，用于Web界面修改后更新"""
        await self._load_clients_from_config(client_configs)
        print("🔄 负载均衡器客户端配置已更新。")

    def get_all_client_statuses(self) -> List[Dict[str, Any]]:
        """获取所有客户端的实时状态，供Web界面显示"""
        statuses = []
        # 由于ClientEntry内部有asyncio.Lock，不能直接在同步函数中await
        # 因此这里返回一个包含异步任务的列表，让调用者去await
        # 或者在ClientEntry.get_status中不使用lock, 但这样会导致一些状态更新的竞态条件。
        # 简单起见，我们假设web查询时，不严格要求获取到完全原子性的状态快照。
        # 更好的做法是在client_entry.lock内复制状态，或者异步获取
        for key_id, entry in self.client_entries.items():
            statuses.append(entry.get_status())
        return statuses

    async def _estimate_tokens_from_messages(self, messages: List[Dict[str, str]]) -> int:
        total_chars = 0
        for message in messages:
            for value in message.values():
                total_chars += len(value)
        return int(total_chars * TOKENS_PER_CHAR_ESTIMATE)

    async def _get_next_available_client(self, messages: List[Dict[str, str]], max_tokens: Optional[int]) -> Optional[ClientEntry]:
        """使用优化的客户端选择器获取下一个可用客户端"""
        async with self.client_lock:
            # 使用优化的客户端选择器
            result = await self.client_selector.select_best_client(
                self.client_entries,
                messages,
                max_tokens
            )

            if result is None:
                return None

            client_key, client_entry = result
            return client_entry

    async def _mark_client_unhealthy(self, client_entry: ClientEntry, reason: str):
        async with client_entry.lock:
            client_entry.failed_attempts += 1
            print(f"⚠️ 客户端 {client_entry.key_id[:5]}... 失败 {client_entry.failed_attempts} 次 ({reason})。")
            if client_entry.failed_attempts >= self.max_retries_per_key:
                client_entry.is_healthy = False
                client_entry.cool_down_until = time.time() + self.cool_down_period_sec
                print(f"❌ 客户端 {client_entry.key_id[:5]}... 被标记为不健康，进入冷却期 {self.cool_down_period_sec} 秒。")

        # 通知客户端选择器客户端状态已更改
        await self.client_selector.mark_client_failure(client_entry.key_id, client_entry, reason)

    async def chat_completion(self, model: str, messages: List[Dict[str, str]], stream: bool = False, **kwargs: Any) -> Any:
        start_time = time.time()
        attempt = 0
        last_error = None

        # Add correlation ID for better tracing
        correlation_id = f"req_{int(time.time())}_{abs(hash(tuple(str(m) for m in messages)) % 10000)}"

        while attempt < self.global_max_attempts:
            client_entry = await self._get_next_available_client(messages, kwargs.get("max_tokens"))

            if not client_entry:
                log_msg = f"Request {correlation_id}: ⛔️ 当前没有健康的OpenAI客户端可用（尝试 {attempt + 1}/{self.global_max_attempts}）。等待一段时间后重试..."
                print(log_msg)
                await asyncio.sleep(self.cool_down_period_sec / (self.global_max_attempts - attempt if self.global_max_attempts > attempt else 1) or 1)
                attempt += 1
                continue

            client = client_entry.client
            # 获取当前状态用于显示（使用优化的速率限制器）
            status = await rate_limiter.get_client_status(client_entry.key_id, client_entry.rate_config)
            log_msg = f"Request {correlation_id}: ➡️ 尝试 {attempt + 1}/{self.global_max_attempts}: 使用客户端 {client_entry.key_id[:5]}... (当前使用量: RPM:{status['rpm_limit']-status['rpm_remaining']}, TPM:{status['tpm_limit']-status['tpm_remaining']}, Daily:{status['daily_limit']-status['daily_remaining']})"
            print(log_msg)

            try:
                # 使用电路断路器和指数退避来执行请求
                async def make_request():
                    return await client.chat.completions.create(
                        model=model,
                        messages=messages,
                        stream=stream,  # Pass the stream parameter
                        **kwargs
                    )

                # 使用客户端的电路断路器和退避策略
                response = await client_entry.circuit_breaker.call(make_request)

                # Handle both regular and streaming responses
                if stream:
                    # For streaming, return the async iterator directly
                    # We can't measure usage until the stream is consumed
                    return self._wrap_streaming_response(response, client_entry, correlation_id)
                else:
                    # For regular response, update usage and return
                    await rate_limiter.check_rate_limit(
                        client_entry.key_id,
                        client_entry.rate_config,
                        response.usage.prompt_tokens,
                        response.usage.completion_tokens
                    )

                    async with client_entry.lock:
                        client_entry.failed_attempts = 0

                    # 通知客户端选择器客户端成功
                    await self.client_selector.mark_client_success(client_entry.key_id)

                    # 记录成功指标
                    processing_time = time.time() - start_time
                    monitor.record_request_completion(
                        client_id=client_entry.key_id,
                        model=model,
                        tokens_in=response.usage.prompt_tokens,
                        tokens_out=response.usage.completion_tokens,
                        processing_time=processing_time,
                        status='success',
                        correlation_id=correlation_id  # Add correlation ID for tracing
                    )

                    # 添加 meta 信息，方便知道哪个 Key 处理了请求
                    if hasattr(response, 'model_dump'):
                        response_dict = response.model_dump()
                        response_dict['__meta__'] = {'api_key_id': client_entry.key_id, 'api_key_short': client_entry.key[:5], 'correlation_id': correlation_id}
                        return response.__class__(**response_dict)
                    else: # Fallback for older openai library versions
                         setattr(response, '__meta__', {'api_key_id': client_entry.key_id, 'api_key_short': client_entry.key[:5], 'correlation_id': correlation_id})
                         return response
            except openai.APIStatusError as e:
                processing_time = time.time() - start_time
                monitor.record_request_completion(
                    client_id=client_entry.key_id,
                    model=model,
                    tokens_in=0,
                    tokens_out=0,
                    processing_time=processing_time,
                    status='error',
                    error_code=e.status_code,
                    correlation_id=correlation_id  # Add correlation ID for tracing
                )

                log_msg = f"Request {correlation_id}: ❗️ API错误 (状态码: {e.status_code}, 类型: {e.type}) 客户端 {client_entry.key_id[:5]}...: {e.message}"
                print(log_msg)
                if e.status_code in RETRY_STATUS_CODES:
                    await self._mark_client_unhealthy(client_entry, f"状态码 {e.status_code}")
                    await asyncio.sleep(0.5 * attempt)  # Exponential backoff
                elif e.status_code == AUTH_ERROR_CODE:
                    log_msg = f"Request {correlation_id}: 🛑 客户端 {client_entry.key_id[:5]}... 认证失败。此Key可能无效，将永久标记为不健康。"
                    print(log_msg)
                    async with client_entry.lock:
                        client_entry.is_healthy = False
                        client_entry.cool_down_until = float('inf')
                else:
                    log_msg = f"Request {correlation_id}: 🚫 不可重试的API错误 (状态码 {e.status_code})。当前请求中止。"
                    print(log_msg)
                    raise e
            except openai.APIConnectionError as e:
                processing_time = time.time() - start_time
                monitor.record_request_completion(
                    client_id=client_entry.key_id,
                    model=model,
                    tokens_in=0,
                    tokens_out=0,
                    processing_time=processing_time,
                    status='error',
                    error_code=None,
                    correlation_id=correlation_id  # Add correlation ID for tracing
                )

                log_msg = f"Request {correlation_id}: 🔌 API连接错误 客户端 {client_entry.key_id[:5]}...: {e.message}。标记为不健康并重试。"
                print(log_msg)
                await self._mark_client_unhealthy(client_entry, "连接错误")
                await asyncio.sleep(0.5 * attempt)  # Exponential backoff
            except Exception as e:
                processing_time = time.time() - start_time
                monitor.record_request_completion(
                    client_id=client_entry.key_id,
                    model=model,
                    tokens_in=0,
                    tokens_out=0,
                    processing_time=processing_time,
                    status='error',
                    error_code=None,
                    correlation_id=correlation_id  # Add correlation ID for tracing
                )

                log_msg = f"Request {correlation_id}: 🚨 客户端 {client_entry.key_id[:5]}... 发生未知错误: {e}"
                print(log_msg)
                last_error = e
                raise e

            attempt += 1
            await asyncio.sleep(0.1 * attempt)  # Exponential backoff

        # 如果所有尝试都失败，记录最终失败指标
        processing_time = time.time() - start_time
        if client_entry:  # 如果最后还有客户端
            monitor.record_request_completion(
                client_id=client_entry.key_id,
                model=model,
                tokens_in=0,
                tokens_out=0,
                processing_time=processing_time,
                status='error',
                error_code=None,
                correlation_id=correlation_id
            )

        error_msg = f"Request {correlation_id}: 所有 {self.global_max_attempts} 次尝试均失败，无法完成聊天请求。"
        print(error_msg)
        raise Exception(error_msg) from last_error

    def _wrap_streaming_response(self, response, client_entry, correlation_id):
        """Wrapper for streaming response that handles rate limiting and monitoring after stream completion"""
        # Create a generator that processes the stream and measures usage
        async def streaming_generator():
            start_time = time.time()
            total_tokens_in = 0
            total_tokens_out = 0
            first_chunk_time = None
            last_error = None

            try:
                async for chunk in response:
                    if first_chunk_time is None:
                        first_chunk_time = time.time()

                    # Accumulate tokens for rate limiting
                    if hasattr(chunk.choices[0], 'delta') and hasattr(chunk.choices[0].delta, 'content'):
                        content = chunk.choices[0].delta.content
                        if content:
                            total_tokens_out += len(content.encode('utf-8')) // 4  # Rough estimate: 4 bytes per token

                    yield chunk

                # After stream completion, update usage and metrics
                processing_time = time.time() - start_time
                await rate_limiter.check_rate_limit(
                    client_entry.key_id,
                    client_entry.rate_config,
                    total_tokens_in,  # We may not have exact input tokens for streaming
                    total_tokens_out
                )

                async with client_entry.lock:
                    client_entry.failed_attempts = 0

                # 通知客户端选择器客户端成功
                await self.client_selector.mark_client_success(client_entry.key_id)

                # 记录成功指标
                monitor.record_request_completion(
                    client_id=client_entry.key_id,
                    model=chunk.model if hasattr(chunk, 'model') else 'unknown',
                    tokens_in=total_tokens_in,
                    tokens_out=total_tokens_out,
                    processing_time=processing_time,
                    status='success',
                    correlation_id=correlation_id
                )

            except Exception as e:
                last_error = e
                processing_time = time.time() - start_time

                monitor.record_request_completion(
                    client_id=client_entry.key_id,
                    model='unknown',
                    tokens_in=0,
                    tokens_out=0,
                    processing_time=processing_time,
                    status='error',
                    error_code=None,
                    correlation_id=correlation_id
                )
                raise last_error

        return streaming_generator()

    def get_monitoring_stats(self) -> Dict[str, Any]:
        """获取监控统计信息"""
        return monitor.export_all_metrics()

    def get_client_monitoring_stats(self, client_id: str) -> Dict[str, Any]:
        """获取特定客户端的监控统计信息"""
        return monitor.get_metrics(client_id=client_id)

    def get_overall_monitoring_stats(self) -> Dict[str, Any]:
        """获取总体监控统计信息"""
        return monitor.get_overall_stats()

    def get_health_status(self) -> Dict[str, Any]:
        """获取健康状态"""
        return monitor.get_health_status()

    async def submit_chat_completion_to_queue(self, model: str, messages: List[Dict[str, str]],
                                            priority: RequestPriority = RequestPriority.MEDIUM,
                                            timeout: float = 300.0, **kwargs: Any) -> str:
        """将聊天完成请求提交到队列"""
        # 确保请求处理器已启动
        from request_queue import ensure_request_processor_started
        await ensure_request_processor_started()

        # 创建一个包装函数来执行实际的聊天完成
        async def execute_chat_completion():
            return await self.chat_completion(model, messages, **kwargs)

        # 提交到队列
        request_id = await request_processor.request_queue.submit_request_with_kwargs(
            execute_chat_completion,
            priority=priority,
            timeout=timeout,
            submitted_by="api_client",
            correlation_id=f"chat_{int(time.time())}"
        )

        return request_id

    async def get_queued_result(self, request_id: str, timeout: float = 30.0) -> Any:
        """获取队列中请求的结果"""
        from request_queue import ensure_request_processor_started
        await ensure_request_processor_started()
        return await request_processor.request_queue.get_result(request_id, timeout)

    async def get_queue_stats(self) -> Dict[str, Any]:
        """获取队列统计信息"""
        from request_queue import ensure_request_processor_started
        await ensure_request_processor_started()
        return request_processor.get_stats()


# Function to cleanup shared resources on exit
async def cleanup_shared_resources():
    """Cleanup shared HTTP client resources"""
    if 'SHARED_HTTP_CLIENT' in globals():
        await SHARED_HTTP_CLIENT.aclose()


# Graceful shutdown setup
import signal
import atexit

def setup_graceful_shutdown():
    """Setup graceful shutdown handlers"""
    async def shutdown_handler():
        print("🔄 Shutting down OpenAI load balancer gracefully...")
        # Cleanup shared resources
        await cleanup_shared_resources()
        # Perform any other cleanup
        if 'BALANCER' in globals() and BALANCER:
            # Save final metrics or perform cleanup
            pass
        print("✅ Shutdown complete")

    # Register cleanup function
    atexit.register(lambda: asyncio.run(shutdown_handler()) if asyncio.get_event_loop().is_running() else None)


# Call setup function to register shutdown handler
setup_graceful_shutdown()

