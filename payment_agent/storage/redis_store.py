"""
Redis Store - Fast caching and real-time state management.
"""
import json
import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
import structlog

logger = structlog.get_logger(__name__)


class RedisStore:
    """
    Redis-based storage for real-time state and caching.
    
    Features:
    - Real-time metrics caching
    - Session state management
    - Distributed locking
    - Pub/sub for agent coordination
    """
    
    def __init__(self, config):
        self.config = config
        self._client = None
        self._pool = None
        self._is_connected = False
    
    async def connect(self):
        """Establish Redis connection."""
        try:
            import redis.asyncio as redis
            
            self._pool = redis.ConnectionPool.from_url(
                self.config.database.redis_url,
                password=self.config.database.redis_password,
                max_connections=20,
                decode_responses=True
            )
            self._client = redis.Redis(connection_pool=self._pool)
            
            # Test connection
            await self._client.ping()
            self._is_connected = True
            
            logger.info("redis_connected", url=self.config.database.redis_url.split("@")[-1])
            
        except Exception as e:
            logger.error("redis_connection_failed", error=str(e))
            raise
    
    async def disconnect(self):
        """Close Redis connection."""
        if self._client:
            await self._client.close()
            self._is_connected = False
            logger.info("redis_disconnected")
    
    @property
    def is_connected(self) -> bool:
        return self._is_connected
    
    # ==================== Metrics Caching ====================
    
    async def cache_metrics(
        self, 
        path_id: str, 
        metrics: Dict[str, Any],
        ttl_seconds: int = 300
    ):
        """Cache payment path metrics."""
        key = f"metrics:{path_id}"
        metrics["cached_at"] = datetime.utcnow().isoformat()
        await self._client.setex(key, ttl_seconds, json.dumps(metrics))
    
    async def get_cached_metrics(self, path_id: str) -> Optional[Dict[str, Any]]:
        """Get cached metrics for a path."""
        key = f"metrics:{path_id}"
        data = await self._client.get(key)
        return json.loads(data) if data else None
    
    async def cache_global_metrics(self, metrics: Dict[str, Any], ttl_seconds: int = 60):
        """Cache global system metrics."""
        metrics["cached_at"] = datetime.utcnow().isoformat()
        await self._client.setex("metrics:global", ttl_seconds, json.dumps(metrics))
    
    async def get_global_metrics(self) -> Optional[Dict[str, Any]]:
        """Get cached global metrics."""
        data = await self._client.get("metrics:global")
        return json.loads(data) if data else None
    
    # ==================== Agent State Management ====================
    
    async def save_agent_state(self, agent_id: str, state: Dict[str, Any]):
        """Save agent state for recovery."""
        key = f"agent:state:{agent_id}"
        state["saved_at"] = datetime.utcnow().isoformat()
        await self._client.set(key, json.dumps(state))
    
    async def get_agent_state(self, agent_id: str) -> Optional[Dict[str, Any]]:
        """Get saved agent state."""
        key = f"agent:state:{agent_id}"
        data = await self._client.get(key)
        return json.loads(data) if data else None
    
    async def delete_agent_state(self, agent_id: str):
        """Delete agent state."""
        key = f"agent:state:{agent_id}"
        await self._client.delete(key)
    
    # ==================== Active Actions Tracking ====================
    
    async def register_active_action(
        self, 
        action_id: str, 
        action_data: Dict[str, Any],
        ttl_seconds: int = 3600
    ):
        """Register an active action with TTL."""
        key = f"action:active:{action_id}"
        action_data["registered_at"] = datetime.utcnow().isoformat()
        await self._client.setex(key, ttl_seconds, json.dumps(action_data))
        
        # Also add to the active actions set
        await self._client.sadd("actions:active", action_id)
    
    async def get_active_action(self, action_id: str) -> Optional[Dict[str, Any]]:
        """Get active action data."""
        key = f"action:active:{action_id}"
        data = await self._client.get(key)
        return json.loads(data) if data else None
    
    async def get_all_active_actions(self) -> List[Dict[str, Any]]:
        """Get all active actions."""
        action_ids = await self._client.smembers("actions:active")
        actions = []
        
        for action_id in action_ids:
            action = await self.get_active_action(action_id)
            if action:
                actions.append(action)
            else:
                # Clean up expired action from set
                await self._client.srem("actions:active", action_id)
        
        return actions
    
    async def deactivate_action(self, action_id: str):
        """Mark action as inactive."""
        await self._client.delete(f"action:active:{action_id}")
        await self._client.srem("actions:active", action_id)
    
    # ==================== Circuit Breaker State ====================
    
    async def set_circuit_breaker(
        self,
        path_id: str,
        state: str,  # open, closed, half_open
        ttl_seconds: int = 300
    ):
        """Set circuit breaker state with TTL."""
        key = f"circuit_breaker:{path_id}"
        data = {
            "state": state,
            "set_at": datetime.utcnow().isoformat(),
            "expires_at": (datetime.utcnow() + timedelta(seconds=ttl_seconds)).isoformat()
        }
        await self._client.setex(key, ttl_seconds, json.dumps(data))
    
    async def get_circuit_breaker(self, path_id: str) -> Optional[Dict[str, Any]]:
        """Get circuit breaker state."""
        key = f"circuit_breaker:{path_id}"
        data = await self._client.get(key)
        return json.loads(data) if data else None
    
    async def get_all_circuit_breakers(self) -> Dict[str, Dict[str, Any]]:
        """Get all circuit breaker states."""
        pattern = "circuit_breaker:*"
        breakers = {}
        
        async for key in self._client.scan_iter(match=pattern):
            path_id = key.replace("circuit_breaker:", "")
            data = await self._client.get(key)
            if data:
                breakers[path_id] = json.loads(data)
        
        return breakers
    
    # ==================== Rate Limiting ====================
    
    async def check_rate_limit(
        self,
        key: str,
        max_requests: int,
        window_seconds: int
    ) -> bool:
        """
        Check and update rate limit using sliding window.
        Returns True if allowed, False if rate limited.
        """
        redis_key = f"rate_limit:{key}"
        now = datetime.utcnow().timestamp()
        window_start = now - window_seconds
        
        # Use a pipeline for atomic operations
        pipe = self._client.pipeline()
        
        # Remove old entries
        pipe.zremrangebyscore(redis_key, 0, window_start)
        # Count current entries
        pipe.zcard(redis_key)
        # Add current request
        pipe.zadd(redis_key, {str(now): now})
        # Set expiry
        pipe.expire(redis_key, window_seconds)
        
        results = await pipe.execute()
        current_count = results[1]
        
        if current_count >= max_requests:
            # Rate limited - remove the entry we just added
            await self._client.zrem(redis_key, str(now))
            return False
        
        return True
    
    # ==================== Distributed Locking ====================
    
    async def acquire_lock(
        self, 
        lock_name: str, 
        ttl_seconds: int = 30
    ) -> Optional[str]:
        """
        Acquire a distributed lock.
        Returns lock token if acquired, None if lock is held.
        """
        import uuid
        
        lock_key = f"lock:{lock_name}"
        token = str(uuid.uuid4())
        
        acquired = await self._client.set(
            lock_key, 
            token, 
            ex=ttl_seconds, 
            nx=True  # Only set if not exists
        )
        
        return token if acquired else None
    
    async def release_lock(self, lock_name: str, token: str) -> bool:
        """
        Release a distributed lock.
        Only releases if token matches (we own the lock).
        """
        lock_key = f"lock:{lock_name}"
        
        # Use Lua script for atomic check-and-delete
        lua_script = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
            return redis.call("del", KEYS[1])
        else
            return 0
        end
        """
        
        result = await self._client.eval(lua_script, 1, lock_key, token)
        return bool(result)
    
    # ==================== Pub/Sub for Agent Coordination ====================
    
    async def publish_event(self, channel: str, event: Dict[str, Any]):
        """Publish event to a channel."""
        event["published_at"] = datetime.utcnow().isoformat()
        await self._client.publish(channel, json.dumps(event))
    
    async def subscribe(self, channel: str):
        """Subscribe to a channel. Returns async generator."""
        pubsub = self._client.pubsub()
        await pubsub.subscribe(channel)
        
        async for message in pubsub.listen():
            if message["type"] == "message":
                yield json.loads(message["data"])
    
    # ==================== Time Series Data ====================
    
    async def append_time_series(
        self,
        series_name: str,
        value: float,
        timestamp: Optional[datetime] = None,
        max_entries: int = 1000
    ):
        """Append value to a time series."""
        key = f"ts:{series_name}"
        ts = (timestamp or datetime.utcnow()).timestamp()
        
        # Add to sorted set with timestamp as score
        await self._client.zadd(key, {f"{ts}:{value}": ts})
        
        # Trim to max entries
        await self._client.zremrangebyrank(key, 0, -max_entries - 1)
    
    async def get_time_series(
        self,
        series_name: str,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        limit: int = 100
    ) -> List[tuple]:
        """Get time series data as (timestamp, value) tuples."""
        key = f"ts:{series_name}"
        
        min_score = start_time.timestamp() if start_time else "-inf"
        max_score = end_time.timestamp() if end_time else "+inf"
        
        results = await self._client.zrangebyscore(
            key, min_score, max_score, 
            start=0, num=limit,
            withscores=True
        )
        
        data = []
        for entry, score in results:
            _, value = entry.split(":", 1)
            data.append((datetime.fromtimestamp(score), float(value)))
        
        return data
    
    # ==================== Health Check ====================
    
    async def health_check(self) -> Dict[str, Any]:
        """Check Redis health."""
        try:
            start = datetime.utcnow()
            await self._client.ping()
            latency_ms = (datetime.utcnow() - start).total_seconds() * 1000
            
            info = await self._client.info("memory")
            
            return {
                "healthy": True,
                "latency_ms": latency_ms,
                "used_memory_mb": info.get("used_memory", 0) / (1024 * 1024),
                "connected_clients": (await self._client.info("clients")).get("connected_clients", 0)
            }
        except Exception as e:
            return {
                "healthy": False,
                "error": str(e)
            }
