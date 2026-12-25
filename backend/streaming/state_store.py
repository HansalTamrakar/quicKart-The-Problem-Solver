"""Redis-backed (with seamless in-process Redis-compatible fallback) live operational state store."""
from __future__ import annotations

import json
import threading
from collections import defaultdict
from typing import Any, Dict, Optional

from backend.config import REDIS_URL, STATE_MODE


class StateStore:
    """Stores live inventory per store/SKU, rider state, and active orders."""

    def __init__(self, redis_url: str = REDIS_URL, mode: str = STATE_MODE) -> None:
        self._lock = threading.Lock()
        self._hashes: Dict[str, Dict[str, str]] = defaultdict(dict)
        self._kv: Dict[str, str] = {}
        self._redis = None
        self.backend_type = "memory-redis-compat"

        if mode in ("redis", "auto"):
            try:
                import redis

                client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1.0)
                client.ping()
                self._redis = client
                self.backend_type = "redis"
            except Exception:
                self._redis = None
                if mode == "redis":
                    raise

    def hset(self, key: str, field: str, value: Any) -> None:
        s_val = str(value)
        if self._redis is not None:
            self._redis.hset(key, field, s_val)
        with self._lock:
            self._hashes[key][field] = s_val

    def hmset_int(self, key: str, mapping: Dict[str, int]) -> None:
        str_map = {k: str(v) for k, v in mapping.items()}
        if self._redis is not None and str_map:
            self._redis.hset(key, mapping=str_map)
        with self._lock:
            self._hashes[key].update(str_map)

    def hincrby(self, key: str, field: str, delta: int) -> int:
        if self._redis is not None:
            new_val = int(self._redis.hincrby(key, field, delta))
            with self._lock:
                self._hashes[key][field] = str(new_val)
            return new_val
        with self._lock:
            curr = int(self._hashes[key].get(field, "0"))
            nxt = max(0, curr + delta)
            self._hashes[key][field] = str(nxt)
            return nxt

    def hget_int(self, key: str, field: str, default: int = 0) -> int:
        if self._redis is not None:
            val = self._redis.hget(key, field)
            return int(val) if val is not None else default
        with self._lock:
            val = self._hashes[key].get(field)
            return int(val) if val is not None else default

    def hgetall_int(self, key: str) -> Dict[str, int]:
        if self._redis is not None:
            raw = self._redis.hgetall(key)
            return {k: int(v) for k, v in raw.items()}
        with self._lock:
            return {k: int(v) for k, v in self._hashes[key].items()}

    def set_json(self, key: str, payload: Any) -> None:
        raw = json.dumps(payload)
        if self._redis is not None:
            self._redis.set(key, raw)
        with self._lock:
            self._kv[key] = raw

    def get_json(self, key: str, default: Optional[Any] = None) -> Any:
        if self._redis is not None:
            raw = self._redis.get(key)
            return json.loads(raw) if raw else default
        with self._lock:
            raw = self._kv.get(key)
            return json.loads(raw) if raw else default
