# monitoring.py - 监控和指标收集系统
import asyncio
import time
import platform
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta
import json
import threading
from collections import defaultdict, deque
import statistics


@dataclass
class APIRequestMetrics:
    """API请求指标"""
    timestamp: float
    client_id: str
    model: str
    tokens_in: int
    tokens_out: int
    processing_time: float
    status: str  # success, error, rate_limit, timeout
    error_code: Optional[int] = None
    request_size: int = 0
    correlation_id: Optional[str] = None


@dataclass
class SystemMetrics:
    """系统指标"""
    timestamp: float
    cpu_usage: float
    memory_usage: float
    active_connections: int
    requests_per_second: float
    avg_response_time: float
    error_rate: float


class MetricsCollector:
    """指标收集器"""

    def __init__(self, max_buffer_size: int = 10000, max_clients: int = 1000):
        self.request_buffer: deque = deque(maxlen=max_buffer_size)
        self.system_buffer: deque = deque(maxlen=max_buffer_size)
        self.max_clients = max_clients
        self.lock = threading.Lock()

        # 汇总统计
        self.total_requests = 0
        self.successful_requests = 0
        self.failed_requests = 0
        self.total_tokens_in = 0
        self.total_tokens_out = 0
        self.total_processing_time = 0.0
        self.start_time = time.time()

        # 按客户端统计
        self.client_stats: Dict[str, Dict[str, Any]] = defaultdict(lambda: {
            'requests': 0,
            'successes': 0,
            'failures': 0,
            'tokens_in': 0,
            'tokens_out': 0,
            'processing_time': 0.0
        })

    def record_request(self, request_metrics: APIRequestMetrics):
        """记录请求指标"""
        with self.lock:
            self.request_buffer.append(request_metrics)

            # 更新汇总统计
            self.total_requests += 1
            if request_metrics.status == 'success':
                self.successful_requests += 1
                self.total_tokens_in += request_metrics.tokens_in
                self.total_tokens_out += request_metrics.tokens_out
                self.total_processing_time += request_metrics.processing_time
            else:
                self.failed_requests += 1

            # 更新客户端统计
            stats = self.client_stats[request_metrics.client_id]
            stats['requests'] += 1
            if request_metrics.status == 'success':
                stats['successes'] += 1
                stats['tokens_in'] += request_metrics.tokens_in
                stats['tokens_out'] += request_metrics.tokens_out
                stats['processing_time'] += request_metrics.processing_time
            else:
                stats['failures'] += 1

    def record_system_metrics(self, system_metrics: SystemMetrics):
        """记录系统指标"""
        with self.lock:
            self.system_buffer.append(system_metrics)

    def get_request_metrics(self, client_id: Optional[str] = None,
                           time_window_minutes: int = 60) -> Dict[str, Any]:
        """获取请求指标"""
        end_time = time.time()
        start_time = end_time - (time_window_minutes * 60)

        with self.lock:
            if client_id:
                relevant_requests = [
                    req for req in self.request_buffer
                    if req.client_id == client_id and req.timestamp >= start_time
                ]
            else:
                relevant_requests = [
                    req for req in self.request_buffer
                    if req.timestamp >= start_time
                ]

            if not relevant_requests:
                return {}

            # 计算各种统计值
            total_requests = len(relevant_requests)
            successful_requests = len([req for req in relevant_requests if req.status == 'success'])
            failed_requests = total_requests - successful_requests

            processing_times = [req.processing_time for req in relevant_requests if req.status == 'success']
            tokens_in = sum(req.tokens_in for req in relevant_requests)
            tokens_out = sum(req.tokens_out for req in relevant_requests)
            total_tokens = tokens_in + tokens_out

            # 错误类型统计
            error_codes = defaultdict(int)
            for req in relevant_requests:
                if req.error_code:
                    error_codes[req.error_code] += 1

            return {
                'time_window_minutes': time_window_minutes,
                'total_requests': total_requests,
                'successful_requests': successful_requests,
                'failed_requests': failed_requests,
                'success_rate': successful_requests / total_requests if total_requests > 0 else 0,
                'avg_processing_time': statistics.mean(processing_times) if processing_times else 0,
                'min_processing_time': min(processing_times) if processing_times else 0,
                'max_processing_time': max(processing_times) if processing_times else 0,
                'p95_processing_time': self._calculate_percentile(processing_times, 95) if processing_times else 0,
                'p99_processing_time': self._calculate_percentile(processing_times, 99) if processing_times else 0,
                'tokens_in': tokens_in,
                'tokens_out': tokens_out,
                'total_tokens': total_tokens,
                'avg_tokens_per_request': total_tokens / total_requests if total_requests > 0 else 0,
                'error_codes': dict(error_codes),
                'requests_per_minute': total_requests / time_window_minutes if time_window_minutes > 0 else 0
            }

    def get_system_metrics(self, time_window_minutes: int = 60) -> Dict[str, Any]:
        """获取系统指标"""
        end_time = time.time()
        start_time = end_time - (time_window_minutes * 60)

        with self.lock:
            relevant_metrics = [
                sm for sm in self.system_buffer
                if sm.timestamp >= start_time
            ]

            if not relevant_metrics:
                return {}

            cpu_usage = [sm.cpu_usage for sm in relevant_metrics]
            memory_usage = [sm.memory_usage for sm in relevant_metrics]
            active_connections = [sm.active_connections for sm in relevant_metrics]
            rps_values = [sm.requests_per_second for sm in relevant_metrics]
            avg_response_time = [sm.avg_response_time for sm in relevant_metrics]

            return {
                'time_window_minutes': time_window_minutes,
                'avg_cpu_usage': statistics.mean(cpu_usage) if cpu_usage else 0,
                'max_cpu_usage': max(cpu_usage) if cpu_usage else 0,
                'avg_memory_usage': statistics.mean(memory_usage) if memory_usage else 0,
                'max_memory_usage': max(memory_usage) if memory_usage else 0,
                'avg_active_connections': statistics.mean(active_connections) if active_connections else 0,
                'max_active_connections': max(active_connections) if active_connections else 0,
                'avg_requests_per_second': statistics.mean(rps_values) if rps_values else 0,
                'max_requests_per_second': max(rps_values) if rps_values else 0,
                'avg_response_time': statistics.mean(avg_response_time) if avg_response_time else 0,
                'min_response_time': min(avg_response_time) if avg_response_time else 0,
                'max_response_time': max(avg_response_time) if avg_response_time else 0
            }

    def get_overall_stats(self) -> Dict[str, Any]:
        """获取总体统计"""
        with self.lock:
            runtime = time.time() - self.start_time
            total_requests = self.total_requests
            successful_requests = self.successful_requests
            failed_requests = self.failed_requests

            return {
                'runtime_seconds': runtime,
                'runtime_formatted': self._format_duration(runtime),
                'total_requests': total_requests,
                'successful_requests': successful_requests,
                'failed_requests': failed_requests,
                'success_rate': successful_requests / total_requests if total_requests > 0 else 0,
                'total_tokens_in': self.total_tokens_in,
                'total_tokens_out': self.total_tokens_out,
                'total_tokens': self.total_tokens_in + self.total_tokens_out,
                'avg_processing_time': self.total_processing_time / successful_requests if successful_requests > 0 else 0,
                'requests_per_hour': (total_requests / runtime) * 3600 if runtime > 0 else 0
            }

    def get_client_stats(self) -> Dict[str, Dict[str, Any]]:
        """获取客户端统计"""
        with self.lock:
            result = {}
            for client_id, stats in self.client_stats.items():
                total_requests = stats['requests']
                successes = stats['successes']
                failures = stats['failures']

                result[client_id] = {
                    'total_requests': total_requests,
                    'successful_requests': successes,
                    'failed_requests': failures,
                    'success_rate': successes / total_requests if total_requests > 0 else 0,
                    'tokens_in': stats['tokens_in'],
                    'tokens_out': stats['tokens_out'],
                    'total_tokens': stats['tokens_in'] + stats['tokens_out'],
                    'avg_processing_time': stats['processing_time'] / successes if successes > 0 else 0,
                    'avg_tokens_per_request': (stats['tokens_in'] + stats['tokens_out']) / total_requests if total_requests > 0 else 0
                }
            return result

    def get_health_status(self) -> Dict[str, Any]:
        """获取健康状态"""
        with self.lock:
            # 检查最近的请求成功率
            recent_requests = [
                req for req in list(self.request_buffer)[-100:]  # 检查最近100个请求
                if time.time() - req.timestamp <= 300  # 5分钟内的请求
            ]

            if not recent_requests:
                return {'status': 'unknown', 'reason': 'no recent requests', 'healthy': False}

            recent_successes = len([req for req in recent_requests if req.status == 'success'])
            recent_success_rate = recent_successes / len(recent_requests)

            # 定义健康阈值
            min_success_rate = 0.8

            if recent_success_rate >= min_success_rate:
                status = 'healthy'
                healthy = True
            else:
                status = 'unhealthy'
                healthy = False

            return {
                'status': status,
                'healthy': healthy,
                'recent_success_rate': recent_success_rate,
                'recent_requests_count': len(recent_requests),
                'min_success_rate_threshold': min_success_rate
            }

    def _calculate_percentile(self, data: List[float], percentile: float) -> float:
        """计算百分位数"""
        if not data:
            return 0
        sorted_data = sorted(data)
        index = int(len(sorted_data) * (percentile / 100))
        return sorted_data[min(index, len(sorted_data) - 1)] if sorted_data else 0

    def _format_duration(self, seconds: float) -> str:
        """格式化持续时间"""
        if seconds < 60:
            return f"{seconds:.1f}秒"
        elif seconds < 3600:
            minutes = seconds / 60
            return f"{minutes:.1f}分钟"
        else:
            hours = seconds / 3600
            return f"{hours:.1f}小时"

    def export_metrics(self) -> Dict[str, Any]:
        """导出所有指标"""
        return {
            'timestamp': time.time(),
            'overall_stats': self.get_overall_stats(),
            'request_metrics': self.get_request_metrics(),
            'system_metrics': self.get_system_metrics(),
            'client_stats': self.get_client_stats(),
            'health_status': self.get_health_status()
        }

    def cleanup_old_data(self, max_age_minutes: int = 1440):  # 24 hours default
        """Remove old data to prevent memory bloat"""
        cutoff_time = time.time() - (max_age_minutes * 60)

        with self.lock:
            # Clean request buffer
            old_requests = len(self.request_buffer)
            self.request_buffer = deque(
                [req for req in self.request_buffer if req.timestamp > cutoff_time],
                maxlen=self.request_buffer.maxlen
            )
            requests_removed = old_requests - len(self.request_buffer)

            # Clean system buffer
            old_system_metrics = len(self.system_buffer)
            self.system_buffer = deque(
                [sys for sys in self.system_buffer if sys.timestamp > cutoff_time],
                maxlen=self.system_buffer.maxlen
            )
            system_metrics_removed = old_system_metrics - len(self.system_buffer)

            # Clean client stats if there are too many clients
            if len(self.client_stats) > self.max_clients:
                # Keep only the most recently active clients
                active_clients = set()
                for req in self.request_buffer:
                    active_clients.add(req.client_id)

                clients_before = len(self.client_stats)
                # Keep only active clients or the most recent ones if still too many
                if len(active_clients) <= self.max_clients:
                    self.client_stats = {k: v for k, v in self.client_stats.items() if k in active_clients}
                else:
                    # Keep recent requests' clients
                    recent_clients = [req.client_id for req in list(self.request_buffer)[-self.max_clients:]]
                    self.client_stats = {k: v for k, v in self.client_stats.items() if k in recent_clients}
                clients_removed = clients_before - len(self.client_stats)

            return {
                'requests_removed': requests_removed,
                'system_metrics_removed': system_metrics_removed,
                'clients_removed': clients_removed
            }


def get_safe_system_metrics():
    """安全获取系统指标，避免跨平台兼容性问题"""
    try:
        import psutil
        # 如果有psutil，使用它来安全获取系统信息
        return {
            'cpu_percent': psutil.cpu_percent(interval=0.1),
            'memory_percent': psutil.virtual_memory().percent,
        }
    except ImportError:
        # 如果没有psutil，返回默认值
        return {
            'cpu_percent': 0.0,
            'memory_percent': 0.0,
        }
    except Exception:
        # 如果出现任何错误（如跨平台问题），返回默认值
        return {
            'cpu_percent': 0.0,
            'memory_percent': 0.0,
        }


class PerformanceMonitor:
    """性能监控器 - 包装器类用于简化使用"""

    def __init__(self):
        self.collector = MetricsCollector()
        self.start_time = time.time()

    def record_request_completion(self, client_id: str, model: str,
                                tokens_in: int, tokens_out: int,
                                processing_time: float, status: str = 'success',
                                error_code: Optional[int] = None,
                                request_size: int = 0,
                                correlation_id: Optional[str] = None):
        """记录请求完成"""
        metrics = APIRequestMetrics(
            timestamp=time.time(),
            client_id=client_id,
            model=model,
            tokens_in=tokens_in,
            tokens_out=tokens_out,
            processing_time=processing_time,
            status=status,
            error_code=error_code,
            request_size=request_size,
            correlation_id=correlation_id
        )
        self.collector.record_request(metrics)

    def get_metrics(self, client_id: Optional[str] = None,
                   time_window_minutes: int = 60) -> Dict[str, Any]:
        """获取指标"""
        return self.collector.get_request_metrics(client_id, time_window_minutes)

    def get_overall_stats(self) -> Dict[str, Any]:
        """获取总体统计"""
        return self.collector.get_overall_stats()

    def get_client_stats(self) -> Dict[str, Dict[str, Any]]:
        """获取客户端统计"""
        return self.collector.get_client_stats()

    def get_health_status(self) -> Dict[str, Any]:
        """获取健康状态"""
        return self.collector.get_health_status()

    def export_all_metrics(self) -> Dict[str, Any]:
        """导出所有指标"""
        return self.collector.export_metrics()


# 全局监控实例
monitor = PerformanceMonitor()