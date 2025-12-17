# connection_pool.py - HTTP连接池实现
import asyncio
import aiohttp
from typing import Dict, Optional, Any
from dataclasses import dataclass
import time
import weakref


@dataclass
class PoolConfig:
    """连接池配置"""
    max_connections: int = 10
    max_keepalive_connections: int = 5
    keepalive_expiry: int = 300  # 5分钟
    connect_timeout: int = 10
    read_timeout: int = 60


class HTTPConnectionPool:
    """HTTP连接池管理器"""

    def __init__(self):
        self.session_pools: Dict[str, aiohttp.ClientSession] = {}
        self.pool_configs: Dict[str, PoolConfig] = {}
        self.last_used_time: Dict[str, float] = {}
        self.lock = asyncio.Lock()
        self.cleanup_task: Optional[asyncio.Task] = None

    async def get_session(self, api_key: str, base_url: str, config: Optional[PoolConfig] = None) -> aiohttp.ClientSession:
        """获取API密钥对应的HTTP会话"""
        if config is None:
            config = PoolConfig()

        # 使用base_url+api_key作为唯一标识符
        pool_key = f"{base_url}::{api_key}"

        async with self.lock:
            if pool_key not in self.session_pools:
                # 创建新的连接池
                connector = aiohttp.TCPConnector(
                    limit=config.max_connections,
                    limit_ssl=config.max_connections,
                    ttl_dns_cache=300,
                    use_dns_cache=True,
                    keepalive_timeout=config.keepalive_expiry,
                )

                timeout = aiohttp.ClientTimeout(
                    connect=config.connect_timeout,
                    read=config.read_timeout
                )

                headers = {
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json"
                }

                session = aiohttp.ClientSession(
                    base_url=base_url,
                    connector=connector,
                    timeout=timeout,
                    headers=headers
                )

                self.session_pools[pool_key] = session
                self.pool_configs[pool_key] = config
                self.last_used_time[pool_key] = time.time()

                if self.cleanup_task is None:
                    self.cleanup_task = asyncio.create_task(self._cleanup_loop())

            self.last_used_time[pool_key] = time.time()
            return self.session_pools[pool_key]

    async def close_session(self, pool_key: str):
        """关闭指定的会话"""
        async with self.lock:
            session = self.session_pools.pop(pool_key, None)
            if session:
                await session.close()
                self.pool_configs.pop(pool_key, None)
                self.last_used_time.pop(pool_key, None)

    async def close_all(self):
        """关闭所有会话"""
        async with self.lock:
            tasks = []
            for session in self.session_pools.values():
                tasks.append(session.close())
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self.session_pools.clear()
            self.pool_configs.clear()
            self.last_used_time.clear()

    async def _cleanup_loop(self):
        """清理不活跃的连接池"""
        while True:
            try:
                await asyncio.sleep(60)  # 每分钟检查一次
                await self._cleanup_inactive_pools()
            except asyncio.CancelledError:
                # 任务被取消时，关闭所有连接
                await self.close_all()
                break
            except Exception:
                # 避免异常导致清理任务停止
                continue

    async def _cleanup_inactive_pools(self):
        """清理超过指定时间未使用的连接池"""
        current_time = time.time()
        to_remove = []

        async with self.lock:
            for pool_key, last_used in self.last_used_time.items():
                if current_time - last_used > 600:  # 10分钟未使用
                    to_remove.append(pool_key)

            for pool_key in to_remove:
                await self.close_session(pool_key)

    def get_stats(self) -> Dict[str, Any]:
        """获取连接池统计信息"""
        async with self.lock:
            return {
                'total_pools': len(self.session_pools),
                'active_connections': sum(
                    session.connector.acquired for session in self.session_pools.values()
                ),
                'connection_count_by_pool': {
                    key: session.connector.acquired
                    for key, session in self.session_pools.items()
                }
            }

    def __del__(self):
        if self.cleanup_task:
            self.cleanup_task.cancel()


# 一个全局连接池实例
connection_pool = HTTPConnectionPool()