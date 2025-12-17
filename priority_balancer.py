# priority_balancer.py - 优化的优先级负载均衡器
import asyncio
import time
import heapq
from typing import List, Dict, Any, Optional, Tuple, Set
from dataclasses import dataclass, field
from enum import Enum


class PriorityType(Enum):
    HIGHEST = 0
    HIGH = 1
    MEDIUM = 2
    LOW = 3
    LOWEST = 4


@dataclass
class PrioritizedClient:
    """带优先级的客户端条目"""
    priority: int  # 越小优先级越高
    weight: float  # 权重，用于加权轮询
    client_key: str
    client_entry: Any  # ClientEntry 实例
    health_score: float = 1.0  # 健康分数（0-1）
    failure_count: int = 0
    last_used: float = 0.0
    estimated_tokens: int = 0

    def __lt__(self, other):
        """定义优先级队列比较规则"""
        # 首先按健康分数排序（健康分数高优先）
        if self.health_score != other.health_score:
            return self.health_score > other.health_score
        # 然后按权重排序（权重高优先）
        if self.weight != other.weight:
            return self.weight > other.weight
        # 最后按最后使用时间排序（用得少的优先）
        return self.last_used < other.last_used


class OptimizedClientSelector:
    """优化的客户端选择器 - 使用优先级队列和多种策略"""

    def __init__(self):
        self.available_clients: List[PrioritizedClient] = []  # 优先级队列
        self.unhealthy_clients: Dict[str, float] = {}  # {client_key: cooldown_until}
        self.client_weights: Dict[str, float] = {}  # {client_key: weight}
        self.client_stats: Dict[str, Dict[str, Any]] = {}  # 客户端统计
        self.lock = asyncio.Lock()

    def _calculate_health_score(self, client_entry: Any, now: float) -> float:
        """计算客户端健康分数"""
        # 初始分数基于健康状态
        score = 1.0 if client_entry.is_healthy else 0.0

        # 如果在冷却期，分数为0
        if now < client_entry.cool_down_until:
            return 0.0

        # 减少因失败次数导致的分数
        score = max(0, score - (client_entry.failed_attempts * 0.1))

        # 基于使用量调整分数（使用量少的分数更高）
        # 这里使用指数衰减函数确保使用量大的客户端分数降低
        usage_factor = min(1.0, 1.0 - (client_entry.current_rpm / client_entry.rpm_limit) * 0.3)
        score *= usage_factor

        return max(0, min(1, score))  # 限制在0-1范围内

    def _calculate_priority(self, client_entry: Any, health_score: float, now: float) -> int:
        """计算客户端优先级"""
        # 优先级计算考虑健康分数、失败次数、冷却状态等
        if health_score <= 0:
            return PriorityType.LOWEST.value

        # 基础优先级基于健康分数
        base_priority = int((1 - health_score) * 100)

        # 增加失败次数会降低优先级
        failure_penalty = client_entry.failed_attempts * 50

        # 冷却期惩罚
        cooldown_penalty = 0
        if now < client_entry.cool_down_until:
            cooldown_penalty = 100

        # 使用量惩罚（使用量大的优先级低）
        usage_penalty = int(min(50, max(0, (client_entry.current_rpm / max(client_entry.rpm_limit, 1)) * 50)))

        final_priority = base_priority + failure_penalty + cooldown_penalty + usage_penalty
        return final_priority

    def _calculate_weight(self, client_entry: Any) -> float:
        """计算客户端权重 - 基于限制容量"""
        # 权重基于剩余容量，容量大的客户端权重高
        remaining_rpm = client_entry.rpm_limit - client_entry.current_rpm
        remaining_tpm = client_entry.tpm_limit - client_entry.current_tpm
        remaining_daily = client_entry.daily_request_limit - client_entry.current_daily_requests

        # 计算标准化的剩余容量
        rpm_ratio = remaining_rpm / max(client_entry.rpm_limit, 1)
        tpm_ratio = remaining_tpm / max(client_entry.tpm_limit, 1)
        daily_ratio = remaining_daily / max(client_entry.daily_request_limit, 1)

        # 平均剩余容量作为权重
        avg_remaining = (rpm_ratio + tpm_ratio + daily_ratio) / 3.0

        # 基础权重加上剩余容量比例
        base_weight = 1.0
        return base_weight + avg_remaining

    async def update_client_status(self, client_key: str, client_entry: Any, now: float = None):
        """更新客户端状态"""
        if now is None:
            now = time.time()

        async with self.lock:
            # 检查并更新健康状态
            if not client_entry.is_healthy and now > client_entry.cool_down_until:
                client_entry.is_healthy = True
                client_entry.failed_attempts = 0

            # 计算健康分数和优先级
            health_score = self._calculate_health_score(client_entry, now)
            priority = self._calculate_priority(client_entry, health_score, now)
            weight = self._calculate_weight(client_entry)

            # 更新统计
            if client_key not in self.client_stats:
                self.client_stats[client_key] = {
                    'success_count': 0,
                    'failure_count': 0,
                    'total_requests': 0
                }

            # 创建或更新优先级客户端对象
            prioritized_client = PrioritizedClient(
                priority=priority,
                weight=weight,
                client_key=client_key,
                client_entry=client_entry,
                health_score=health_score,
                failure_count=client_entry.failed_attempts,
                last_used=client_entry.last_used
            )

            # 从队列中移除旧的客户端（如果存在）
            self.available_clients = [pc for pc in self.available_clients if pc.client_key != client_key]

            # 如果客户端健康，则添加到可用队列
            if health_score > 0:
                heapq.heappush(self.available_clients, prioritized_client)

    async def add_client(self, client_key: str, client_entry: Any):
        """添加客户端"""
        await self.update_client_status(client_key, client_entry)

    async def remove_client(self, client_key: str):
        """移除客户端"""
        async with self.lock:
            self.available_clients = [pc for pc in self.available_clients if pc.client_key != client_key]
            self.unhealthy_clients.pop(client_key, None)
            self.client_weights.pop(client_key, None)
            self.client_stats.pop(client_key, None)

    async def select_best_client(self, client_entries: Dict[str, Any],
                                messages: List[Dict[str, str]],
                                max_tokens: Optional[int] = None,
                                now: float = None) -> Optional[Tuple[str, Any]]:
        """选择最佳客户端 based on health score, capacity, and usage"""
        if now is None:
            now = time.time()

        # Filter healthy clients directly without using the complex priority queue
        healthy_clients = []
        for client_key, client_entry in client_entries.items():
            health_score = self._calculate_health_score(client_entry, now)
            if health_score > 0:  # Only consider healthy clients
                healthy_clients.append((client_key, client_entry, health_score))

        if not healthy_clients:
            return None

        # Sort by health score, capacity, and least recent usage with a simpler scoring function
        def score_client(item):
            client_key, client_entry, health_score = item
            # Calculate capacity score (higher is better)
            capacity_score = self._calculate_capacity_score(client_entry)
            # Prefer less recently used clients
            usage_score = -client_entry.last_used
            # Weighted scoring
            total_score = (health_score * 0.5 + capacity_score * 0.3 + usage_score * 0.2)
            return total_score

        # Select client with highest score
        best_client_tuple = max(healthy_clients, key=score_client)
        best_key, best_entry, _ = best_client_tuple

        # Update last used time
        best_entry.last_used = now

        return best_key, best_entry

    def _calculate_capacity_score(self, client_entry: Any) -> float:
        """Calculate capacity score based on remaining limits"""
        # Calculate remaining capacity ratios
        rpm_ratio = max(0, client_entry.rpm_limit - client_entry.current_rpm) / max(client_entry.rpm_limit, 1)
        tpm_ratio = max(0, client_entry.tpm_limit - client_entry.current_tpm) / max(client_entry.tpm_limit, 1)
        daily_ratio = max(0, client_entry.daily_request_limit - client_entry.current_daily_requests) / max(client_entry.daily_request_limit, 1)

        # Average remaining capacity as capacity score
        return (rpm_ratio + tpm_ratio + daily_ratio) / 3.0

    async def mark_client_failure(self, client_key: str, client_entry: Any, reason: str = ""):
        """标记客户端失败"""
        async with self.lock:
            # 增加失败次数
            client_entry.failed_attempts += 1

            # 如果失败次数过多，标记为不健康并设置冷却期
            if client_entry.failed_attempts >= getattr(client_entry, 'max_retries', 2):
                client_entry.is_healthy = False
                client_entry.cool_down_until = time.time() + getattr(client_entry, 'cool_down_period', 30)

                # 从可用队列中移除
                self.available_clients = [pc for pc in self.available_clients if pc.client_key != client_key]

    async def mark_client_success(self, client_key: str):
        """标记客户端成功"""
        async with self.lock:
            # 更新统计
            if client_key in self.client_stats:
                self.client_stats[client_key]['success_count'] += 1
                self.client_stats[client_key]['total_requests'] += 1

    async def get_client_stats(self) -> Dict[str, Dict[str, Any]]:
        """获取客户端统计信息"""
        async with self.lock:
            return self.client_stats.copy()