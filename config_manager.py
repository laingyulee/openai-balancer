# config_manager.py
import asyncio
import json
import os
import threading
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional
from dataclasses import dataclass, asdict
from contextlib import asynccontextmanager
import weakref


@dataclass
class APIKeyConfig:
    id: str
    api_key: str
    base_url: str
    rpm_limit: int
    tpm_limit: int
    daily_request_limit: int


@dataclass
class ServiceAPIKeyConfig:
    id: str
    api_key: str
    name: str
    created_at: str
    enabled: bool = True


class ConfigCache:
    """Thread-safe in-memory configuration cache with periodic persistence."""

    def __init__(self, file_path: str, save_interval: int = 30):
        self.file_path = file_path
        self.save_interval = save_interval
        self._cache: List[Dict[str, Any]] = []
        self._lock = threading.RLock()
        self._dirty = False
        self._last_save: Optional[datetime] = None
        self._save_timer: Optional[threading.Timer] = None
        self._loaded = False

        # Register cleanup callback
        weakref.finalize(self, self._cleanup)

    def _cleanup(self):
        """Cleanup resources when object is destroyed."""
        if self._save_timer:
            self._save_timer.cancel()
        if self._dirty:
            self._save_now()

    def _schedule_save(self):
        """Schedule periodic save if not already scheduled."""
        if self._save_timer:
            self._save_timer.cancel()

        self._save_timer = threading.Timer(self.save_interval, self._periodic_save)
        self._save_timer.daemon = True
        self._save_timer.start()

    def _periodic_save(self):
        """Periodic save callback."""
        with self._lock:
            if self._dirty:
                self._save_now()

        # Schedule next save
        self._schedule_save()

    def _save_now(self):
        """Immediately save cache to file."""
        try:
            with open(self.file_path, 'w', encoding='utf-8') as f:
                json.dump(self._cache, f, indent=4, ensure_ascii=False)
            self._dirty = False
            self._last_save = datetime.now()
        except IOError as e:
            print(f"错误：无法保存 {self.file_path} 文件: {e}")

    def load(self) -> List[Dict[str, Any]]:
        """Load configuration from file into cache."""
        with self._lock:
            if self._loaded:
                return self._cache.copy()

            if not os.path.exists(self.file_path):
                self._cache = []
                self._loaded = True
                return self._cache.copy()

            try:
                with open(self.file_path, 'r', encoding='utf-8') as f:
                    self._cache = json.load(f)
                self._loaded = True
                return self._cache.copy()
            except (json.JSONDecodeError, IOError) as e:
                print(f"警告：无法读取 {self.file_path} 文件: {e}")
                self._cache = []
                self._loaded = True
                return self._cache.copy()

    def save(self, data: List[Dict[str, Any]], immediate: bool = False):
        """Save data to cache and optionally persist to file."""
        with self._lock:
            self._cache = data.copy()
            self._dirty = True

            if immediate:
                self._save_now()
            elif not self._save_timer:
                # Start periodic saving if not already running
                self._schedule_save()

    def get_cache_snapshot(self) -> List[Dict[str, Any]]:
        """Get a snapshot of current cache without loading from file."""
        with self._lock:
            return self._cache.copy()


class AsyncConfigManager:
    """Async configuration manager with optimized caching."""

    def __init__(self, api_keys_file: str = 'api_keys.json',
                 service_keys_file: str = 'service_api_keys.json',
                 cache_ttl: int = 60):
        self.api_keys_file = api_keys_file
        self.service_keys_file = service_keys_file
        self.cache_ttl = cache_ttl

        # Initialize caches
        self.api_keys_cache = ConfigCache(api_keys_file)
        self.service_keys_cache = ConfigCache(service_keys_file)

        # In-memory cache with TTL
        self._api_keys_memory: Optional[List[APIKeyConfig]] = None
        self._service_keys_memory: Optional[List[ServiceAPIKeyConfig]] = None
        self._last_cache_update: Optional[datetime] = None
        self._cache_lock = asyncio.Lock()

    async def _is_cache_valid(self) -> bool:
        """Check if in-memory cache is still valid."""
        if not self._last_cache_update:
            return False
        return (datetime.now() - self._last_cache_update).seconds < self.cache_ttl

    async def _refresh_cache(self):
        """Refresh in-memory cache from file caches."""
        async with self._cache_lock:
            # Refresh API keys
            api_keys_raw = self.api_keys_cache.load()
            self._api_keys_memory = [
                APIKeyConfig(**config) for config in api_keys_raw
            ]

            # Refresh service keys
            service_keys_raw = self.service_keys_cache.load()
            self._service_keys_memory = [
                ServiceAPIKeyConfig(**config) for config in service_keys_raw
            ]

            self._last_cache_update = datetime.now()

    async def get_api_keys(self) -> List[APIKeyConfig]:
        """Get API keys with caching."""
        if not await self._is_cache_valid():
            await self._refresh_cache()

        return self._api_keys_memory.copy() if self._api_keys_memory else []

    async def get_service_keys(self) -> List[ServiceAPIKeyConfig]:
        """Get service keys with caching."""
        if not await self._is_cache_valid():
            await self._refresh_cache()

        return self._service_keys_memory.copy() if self._service_keys_memory else []

    async def save_api_keys(self, configs: List[APIKeyConfig], immediate: bool = False):
        """Save API keys with optimized persistence."""
        # Convert to dict and save
        configs_dict = [asdict(config) for config in configs]
        self.api_keys_cache.save(configs_dict, immediate)

        # Invalidate memory cache
        async with self._cache_lock:
            self._last_cache_update = None

    async def save_service_keys(self, configs: List[ServiceAPIKeyConfig], immediate: bool = False):
        """Save service keys with optimized persistence."""
        # Convert to dict and save
        configs_dict = [asdict(config) for config in configs]
        self.service_keys_cache.save(configs_dict, immediate)

        # Invalidate memory cache
        async with self._cache_lock:
            self._last_cache_update = None

    async def add_api_key(self, config: APIKeyConfig):
        """Add a new API key efficiently."""
        configs = await self.get_api_keys()
        configs.append(config)
        await self.save_api_keys(configs)

    async def update_api_key(self, key_id: str, **kwargs):
        """Update an API key efficiently."""
        configs = await self.get_api_keys()
        found = False

        for config in configs:
            if config.id == key_id:
                for key, value in kwargs.items():
                    if hasattr(config, key):
                        setattr(config, key, value)
                found = True
                break

        if not found:
            raise ValueError(f"API key with id {key_id} not found")

        await self.save_api_keys(configs)

    async def delete_api_key(self, key_id: str):
        """Delete an API key efficiently."""
        configs = await self.get_api_keys()
        initial_len = len(configs)
        configs = [config for config in configs if config.id != key_id]

        if len(configs) == initial_len:
            raise ValueError(f"API key with id {key_id} not found")

        await self.save_api_keys(configs)

    async def add_service_key(self, config: ServiceAPIKeyConfig):
        """Add a new service key efficiently."""
        configs = await self.get_service_keys()
        configs.append(config)
        await self.save_service_keys(configs)

    async def update_service_key(self, key_id: str, **kwargs):
        """Update a service key efficiently."""
        configs = await self.get_service_keys()
        found = False

        for config in configs:
            if config.id == key_id:
                for key, value in kwargs.items():
                    if hasattr(config, key):
                        setattr(config, key, value)
                found = True
                break

        if not found:
            raise ValueError(f"Service key with id {key_id} not found")

        await self.save_service_keys(configs)

    async def delete_service_key(self, key_id: str):
        """Delete a service key efficiently."""
        configs = await self.get_service_keys()
        initial_len = len(configs)
        configs = [config for config in configs if config.id != key_id]

        if len(configs) == initial_len:
            raise ValueError(f"Service key with id {key_id} not found")

        if len(configs) == 0:
            raise ValueError("Cannot delete the last service key")

        await self.save_service_keys(configs)

    async def find_service_key(self, api_key: str) -> Optional[ServiceAPIKeyConfig]:
        """Find service key by API key value."""
        service_keys = await self.get_service_keys()
        for key in service_keys:
            if key.api_key == api_key and key.enabled:
                return key
        return None

    @asynccontextmanager
    async def transaction(self):
        """Context manager for batch operations."""
        # Get current state
        api_keys = await self.get_api_keys()
        service_keys = await self.get_service_keys()

        try:
            yield self
            # Commit changes immediately
            await self.save_api_keys(api_keys, immediate=True)
            await self.save_service_keys(service_keys, immediate=True)
        except Exception:
            # Rollback - reload from cache
            await self._refresh_cache()
            raise

    @asynccontextmanager
    async def batch_update(self):
        """Context manager for batch configuration updates with better resource management."""
        # Snapshot current state
        original_api_keys = await self.get_api_keys()
        original_service_keys = await self.get_service_keys()

        try:
            yield self
            # Commit all changes with single persistence operation
            await self.save_api_keys(self._api_keys_memory, immediate=True)
            await self.save_service_keys(self._service_keys_memory, immediate=True)
        except Exception:
            # Rollback on error using original snapshots
            api_configs = [asdict(config) for config in original_api_keys]
            service_configs = [asdict(config) for config in original_service_keys]
            self.api_keys_cache.save(api_configs, immediate=True)
            self.service_keys_cache.save(service_configs, immediate=True)
            # Refresh in-memory cache to reflect rollback
            await self._refresh_cache()
            raise


# Global instance
config_manager = AsyncConfigManager()