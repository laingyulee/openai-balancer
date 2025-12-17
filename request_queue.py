# request_queue.py - 请求队列系统
import asyncio
import time
import uuid
from typing import Dict, List, Optional, Callable, Any, Awaitable
from dataclasses import dataclass, field
from enum import Enum
from asyncio import Queue
import weakref


class RequestPriority(Enum):
    LOWEST = 0
    LOW = 1
    MEDIUM = 2
    HIGH = 3
    HIGHEST = 4


@dataclass
class QueuedRequest:
    """队列中的请求"""
    id: str
    request_func: Callable[..., Awaitable]
    args: tuple
    kwargs: dict
    priority: RequestPriority
    created_at: float
    timeout: float = 300.0  # 5分钟超时
    submitted_by: str = "unknown"
    correlation_id: Optional[str] = None

    def __lt__(self, other):
        """优先级比较，高优先级的请求排在前面"""
        return self.priority.value > other.priority.value


@dataclass
class QueueStats:
    """队列统计信息"""
    queue_size: int
    processing_count: int
    total_requests: int
    completed_requests: int
    failed_requests: int
    avg_queue_time: float
    avg_processing_time: float
    current_processing: int
    max_queue_size: int


class RequestQueue:
    """请求队列系统，用于批量和有序处理请求"""

    def __init__(self, max_concurrent: int = 10, max_queue_size: int = 1000):
        self.max_concurrent = max_concurrent
        self.max_queue_size = max_queue_size

        # 使用优先级队列
        self.request_queue: List[QueuedRequest] = []
        self.processing_requests: Dict[str, asyncio.Task] = {}
        self.results: Dict[str, Any] = {}
        self.errors: Dict[str, Exception] = {}

        # 统计信息
        self.total_requests = 0
        self.completed_requests = 0
        self.failed_requests = 0
        self.queue_times: List[float] = []
        self.processing_times: List[float] = []

        # 控制器
        self.queue_lock = asyncio.Lock()
        self.workers: List[asyncio.Task] = []
        self.running = False
        self.shutdown_event = asyncio.Event()

    async def start(self):
        """启动队列处理器"""
        if self.running:
            return

        self.running = True
        for i in range(min(self.max_concurrent, 5)):  # 启动最多5个工作线程
            worker = asyncio.create_task(self._worker_loop(i))
            self.workers.append(worker)

    async def stop(self):
        """停止队列处理器"""
        if not self.running:
            return

        self.running = False
        self.shutdown_event.set()

        # 等待所有工作完成
        for worker in self.workers:
            try:
                await worker
            except:
                pass

        # 等待当前正在处理的请求完成
        await asyncio.gather(*list(self.processing_requests.values()), return_exceptions=True)

        self.workers.clear()
        self.processing_requests.clear()

    async def submit_request(self, request_func: Callable[..., Awaitable], *args,
                            priority: RequestPriority = RequestPriority.MEDIUM,
                            timeout: float = 300.0, submitted_by: str = "unknown",
                            correlation_id: Optional[str] = None) -> str:
        """提交请求到队列"""
        if not self.running:
            raise RuntimeError("队列未运行")

        request_id = str(uuid.uuid4())
        queued_request = QueuedRequest(
            id=request_id,
            request_func=request_func,
            args=args,
            kwargs={},
            priority=priority,
            created_at=time.time(),
            timeout=timeout,
            submitted_by=submitted_by,
            correlation_id=correlation_id
        )

        async with self.queue_lock:
            if len(self.request_queue) >= self.max_queue_size:
                raise RuntimeError("队列已满")

            # 插入并保持优先级顺序
            self.request_queue.append(queued_request)
            self.request_queue.sort()  # 重新排序以保持优先级
            self.total_requests += 1

        return request_id

    async def submit_request_with_kwargs(self, request_func: Callable[..., Awaitable], *args,
                                        priority: RequestPriority = RequestPriority.MEDIUM,
                                        timeout: float = 300.0, submitted_by: str = "unknown",
                                        correlation_id: Optional[str] = None, **kwargs) -> str:
        """提交带有关键字参数的请求到队列"""
        if not self.running:
            raise RuntimeError("队列未运行")

        request_id = str(uuid.uuid4())
        queued_request = QueuedRequest(
            id=request_id,
            request_func=request_func,
            args=args,
            kwargs=kwargs,
            priority=priority,
            created_at=time.time(),
            timeout=timeout,
            submitted_by=submitted_by,
            correlation_id=correlation_id
        )

        async with self.queue_lock:
            if len(self.request_queue) >= self.max_queue_size:
                raise RuntimeError("队列已满")

            # 插入并保持优先级顺序
            self.request_queue.append(queued_request)
            self.request_queue.sort()  # 重新排序以保持优先级
            self.total_requests += 1

        return request_id

    async def get_result(self, request_id: str, timeout: float = 10.0) -> Any:
        """获取请求结果"""
        start_time = time.time()
        while time.time() - start_time < timeout:
            if request_id in self.results:
                return self.results.pop(request_id)
            elif request_id in self.errors:
                error = self.errors.pop(request_id)
                raise error
            await asyncio.sleep(0.01)
        raise TimeoutError(f"等待请求 {request_id} 结果超时")

    async def cancel_request(self, request_id: str) -> bool:
        """取消请求"""
        async with self.queue_lock:
            # 从队列中移除
            self.request_queue = [req for req in self.request_queue if req.id != request_id]

            # 如果正在处理中，取消任务
            if request_id in self.processing_requests:
                task = self.processing_requests[request_id]
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                del self.processing_requests[request_id]
                return True

        return False

    async def _worker_loop(self, worker_id: int):
        """工作循环"""
        while self.running:
            try:
                request = await self._get_next_request()
                if request is None:
                    # 短暂等待新请求
                    await asyncio.sleep(0.01)
                    continue

                await self._process_request(request)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"工作线程 {worker_id} 发生错误: {e}")

    async def _get_next_request(self) -> Optional[QueuedRequest]:
        """获取下一个要处理的请求"""
        async with self.queue_lock:
            if not self.request_queue:
                return None

            # 检查超时
            current_time = time.time()
            expired_requests = []
            for req in self.request_queue:
                if current_time - req.created_at > req.timeout:
                    expired_requests.append(req)

            for req in expired_requests:
                self.request_queue.remove(req)
                self.failed_requests += 1

            if not self.request_queue:
                return None

            # 取出优先级最高的请求
            request = self.request_queue.pop(0)
            return request

    async def _process_request(self, request: QueuedRequest):
        """处理单个请求"""
        self.processing_requests[request.id] = asyncio.current_task()
        queue_time = time.time() - request.created_at

        try:
            start_processing = time.time()
            result = await request.request_func(*request.args, **request.kwargs)
            processing_time = time.time() - start_processing

            self.results[request.id] = result
            self.completed_requests += 1
            self.queue_times.append(queue_time)
            self.processing_times.append(processing_time)
        except Exception as e:
            self.errors[request.id] = e
            self.failed_requests += 1
        finally:
            if request.id in self.processing_requests:
                del self.processing_requests[request.id]

    def get_stats(self) -> QueueStats:
        """获取队列统计信息"""
        return QueueStats(
            queue_size=len(self.request_queue),
            processing_count=len(self.processing_requests),
            total_requests=self.total_requests,
            completed_requests=self.completed_requests,
            failed_requests=self.failed_requests,
            avg_queue_time=sum(self.queue_times) / len(self.queue_times) if self.queue_times else 0,
            avg_processing_time=sum(self.processing_times) / len(self.processing_times) if self.processing_times else 0,
            current_processing=len([t for t in self.processing_requests.values() if not t.done()]),
            max_queue_size=self.max_queue_size
        )

    def get_queue_status(self) -> Dict[str, Any]:
        """获取队列状态"""
        stats = self.get_stats()
        return {
            'running': self.running,
            'workers': len(self.workers),
            'queue_size': stats.queue_size,
            'processing_count': stats.processing_count,
            'total_requests': stats.total_requests,
            'completed_requests': stats.completed_requests,
            'failed_requests': stats.failed_requests,
            'avg_queue_time': stats.avg_queue_time,
            'avg_processing_time': stats.avg_processing_time,
            'queue_utilization': stats.queue_size / stats.max_queue_size if stats.max_queue_size > 0 else 0
        }


class OptimizedRequestProcessor:
    """优化的请求处理器，使用队列系统"""

    def __init__(self, max_concurrent: int = 10, max_queue_size: int = 1000):
        self.request_queue = RequestQueue(max_concurrent, max_queue_size)

    async def start(self):
        """启动请求处理器"""
        await self.request_queue.start()

    async def stop(self):
        """停止请求处理器"""
        await self.request_queue.stop()

    async def process_request(self, request_func: Callable[..., Awaitable], *args,
                             priority: RequestPriority = RequestPriority.MEDIUM,
                             timeout: float = 300.0,
                             submitted_by: str = "unknown",
                             correlation_id: Optional[str] = None,
                             **kwargs) -> Any:
        """处理请求"""
        request_id = await self.request_queue.submit_request_with_kwargs(
            request_func,
            *args,
            priority=priority,
            timeout=timeout,
            submitted_by=submitted_by,
            correlation_id=correlation_id,
            **kwargs
        )
        return await self.request_queue.get_result(request_id)

    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        return self.request_queue.get_queue_status()


# 全局实例
request_processor = OptimizedRequestProcessor()

# Global flag to track initialization state
_request_processor_initialized = False
_request_processor_lock = asyncio.Lock()

async def ensure_request_processor_started():
    """Ensure the request processor is started"""
    global _request_processor_initialized
    if not _request_processor_initialized:
        async with _request_processor_lock:
            if not _request_processor_initialized:
                await request_processor.start()
                _request_processor_initialized = True