"""
Storage Manager - Unified interface for all storage operations.
"""
import asyncio
from datetime import datetime
from typing import Dict, List, Any, Optional
import structlog

from .redis_store import RedisStore
from .postgres_store import PostgresStore

logger = structlog.get_logger(__name__)


class StorageManager:
    """
    Unified storage manager for the Payment Operations Agent.
    
    Provides a single interface for:
    - Redis: Real-time caching, state management, rate limiting
    - PostgreSQL: Persistent storage, historical data, analytics
    
    Features:
    - Automatic failover handling
    - Connection pooling
    - Health monitoring
    - Batch operations
    """
    
    def __init__(self, config):
        self.config = config
        self.redis = RedisStore(config)
        self.postgres = PostgresStore(config)
        self._is_initialized = False
    
    async def initialize(self):
        """Initialize all storage connections."""
        logger.info("initializing_storage")
        
        errors = []
        
        # Connect to Redis
        try:
            await self.redis.connect()
        except Exception as e:
            errors.append(f"Redis: {e}")
            logger.error("redis_init_failed", error=str(e))
        
        # Connect to PostgreSQL
        try:
            await self.postgres.connect()
        except Exception as e:
            errors.append(f"PostgreSQL: {e}")
            logger.error("postgres_init_failed", error=str(e))
        
        if errors and self.config.environment == "production":
            raise RuntimeError(f"Storage initialization failed: {'; '.join(errors)}")
        
        self._is_initialized = True
        logger.info(
            "storage_initialized",
            redis_connected=self.redis.is_connected,
            postgres_connected=self.postgres.is_connected
        )
    
    async def shutdown(self):
        """Gracefully shutdown all storage connections."""
        logger.info("shutting_down_storage")
        
        await asyncio.gather(
            self.redis.disconnect(),
            self.postgres.disconnect(),
            return_exceptions=True
        )
        
        self._is_initialized = False
        logger.info("storage_shutdown_complete")
    
    @property
    def is_healthy(self) -> bool:
        """Check if storage is healthy."""
        return self.redis.is_connected and self.postgres.is_connected
    
    # ==================== Action Operations ====================
    
    async def save_action(self, action_data: Dict[str, Any]):
        """
        Save action to both Redis (active tracking) and PostgreSQL (persistence).
        """
        action_id = action_data.get("action_id")
        
        # Save to PostgreSQL for persistence
        if self.postgres.is_connected:
            await self.postgres.save_action(action_data)
        
        # Register in Redis for active tracking
        if self.redis.is_connected and action_data.get("execution_status") != "completed":
            ttl = action_data.get("ttl_seconds", 3600)
            await self.redis.register_active_action(action_id, action_data, ttl)
        
        logger.debug("action_saved", action_id=action_id)
    
    async def get_action(self, action_id: str) -> Optional[Dict[str, Any]]:
        """Get action from Redis (active) or PostgreSQL (historical)."""
        # Try Redis first for active actions
        if self.redis.is_connected:
            action = await self.redis.get_active_action(action_id)
            if action:
                return action
        
        # Fall back to PostgreSQL
        if self.postgres.is_connected:
            return await self.postgres.get_action(action_id)
        
        return None
    
    async def get_active_actions(self) -> List[Dict[str, Any]]:
        """Get all currently active actions."""
        if self.redis.is_connected:
            return await self.redis.get_all_active_actions()
        return []
    
    async def complete_action(self, action_id: str, result: Dict[str, Any]):
        """Mark action as complete and move to historical storage."""
        # Update in PostgreSQL
        if self.postgres.is_connected:
            await self.postgres.save_action({
                "action_id": action_id,
                "execution_status": "completed",
                "actual_impact": result
            })
        
        # Remove from active tracking in Redis
        if self.redis.is_connected:
            await self.redis.deactivate_action(action_id)
    
    # ==================== Metrics Operations ====================
    
    async def cache_path_metrics(self, path_id: str, metrics: Dict[str, Any]):
        """Cache path metrics in Redis and optionally persist to PostgreSQL."""
        # Cache in Redis for fast access
        if self.redis.is_connected:
            await self.redis.cache_metrics(path_id, metrics)
        
        # Persist key metrics to PostgreSQL for analytics
        if self.postgres.is_connected:
            for metric_type in ["success_rate", "avg_latency_ms", "retry_rate"]:
                if metric_type in metrics:
                    await self.postgres.record_metric(
                        path_id=path_id,
                        metric_type=metric_type,
                        value=metrics[metric_type],
                        metadata={"source": "agent"}
                    )
    
    async def get_path_metrics(self, path_id: str) -> Optional[Dict[str, Any]]:
        """Get cached path metrics."""
        if self.redis.is_connected:
            return await self.redis.get_cached_metrics(path_id)
        return None
    
    async def cache_global_metrics(self, metrics: Dict[str, Any]):
        """Cache global system metrics."""
        if self.redis.is_connected:
            await self.redis.cache_global_metrics(metrics)
    
    async def get_global_metrics(self) -> Optional[Dict[str, Any]]:
        """Get cached global metrics."""
        if self.redis.is_connected:
            return await self.redis.get_global_metrics()
        return None
    
    # ==================== Incident Operations ====================
    
    async def save_incident(self, incident_data: Dict[str, Any]):
        """Save incident to PostgreSQL."""
        if self.postgres.is_connected:
            await self.postgres.save_incident(incident_data)
    
    async def get_similar_incidents(
        self,
        health_state: str,
        limit: int = 10
    ) -> List[Dict[str, Any]]:
        """Get similar past incidents for context."""
        if self.postgres.is_connected:
            return await self.postgres.get_similar_incidents(health_state, limit)
        return []
    
    # ==================== Pattern Operations ====================
    
    async def save_pattern(self, pattern_data: Dict[str, Any]):
        """Save learned pattern to PostgreSQL."""
        if self.postgres.is_connected:
            await self.postgres.save_pattern(pattern_data)
    
    async def get_matching_patterns(
        self,
        pattern_type: str,
        min_success_rate: float = 0.5
    ) -> List[Dict[str, Any]]:
        """Get patterns matching the given type."""
        if self.postgres.is_connected:
            return await self.postgres.get_matching_patterns(
                pattern_type, min_success_rate
            )
        return []
    
    async def get_all_patterns(self) -> List[Dict[str, Any]]:
        """Get all active learned patterns."""
        if self.postgres.is_connected:
            return await self.postgres.get_all_active_patterns()
        return []
    
    # ==================== Hypothesis Operations ====================
    
    async def save_hypothesis(self, hypothesis_data: Dict[str, Any]):
        """Save hypothesis for learning feedback."""
        if self.postgres.is_connected:
            await self.postgres.save_hypothesis(hypothesis_data)
    
    async def provide_hypothesis_feedback(
        self,
        hypothesis_id: str,
        was_correct: bool,
        feedback: Optional[str] = None
    ):
        """Provide feedback on hypothesis correctness for learning."""
        if self.postgres.is_connected:
            await self.postgres.update_hypothesis_feedback(
                hypothesis_id, was_correct, feedback
            )
    
    # ==================== Agent State Operations ====================
    
    async def save_agent_state(self, agent_id: str, state: Dict[str, Any]):
        """Save agent state for recovery."""
        if self.redis.is_connected:
            await self.redis.save_agent_state(agent_id, state)
    
    async def get_agent_state(self, agent_id: str) -> Optional[Dict[str, Any]]:
        """Get saved agent state."""
        if self.redis.is_connected:
            return await self.redis.get_agent_state(agent_id)
        return None
    
    # ==================== Circuit Breaker Operations ====================
    
    async def set_circuit_breaker(
        self,
        path_id: str,
        state: str,
        ttl_seconds: int = 300
    ):
        """Set circuit breaker state."""
        if self.redis.is_connected:
            await self.redis.set_circuit_breaker(path_id, state, ttl_seconds)
    
    async def get_circuit_breaker(self, path_id: str) -> Optional[Dict[str, Any]]:
        """Get circuit breaker state."""
        if self.redis.is_connected:
            return await self.redis.get_circuit_breaker(path_id)
        return None
    
    async def get_all_circuit_breakers(self) -> Dict[str, Dict[str, Any]]:
        """Get all circuit breaker states."""
        if self.redis.is_connected:
            return await self.redis.get_all_circuit_breakers()
        return {}
    
    # ==================== Rate Limiting ====================
    
    async def check_rate_limit(
        self,
        key: str,
        max_requests: int,
        window_seconds: int
    ) -> bool:
        """Check if action is within rate limits."""
        if self.redis.is_connected:
            return await self.redis.check_rate_limit(key, max_requests, window_seconds)
        return True  # Allow if Redis unavailable
    
    # ==================== Distributed Locking ====================
    
    async def acquire_lock(
        self,
        lock_name: str,
        ttl_seconds: int = 30
    ) -> Optional[str]:
        """Acquire distributed lock."""
        if self.redis.is_connected:
            return await self.redis.acquire_lock(lock_name, ttl_seconds)
        return "no_lock"  # Allow if Redis unavailable
    
    async def release_lock(self, lock_name: str, token: str) -> bool:
        """Release distributed lock."""
        if self.redis.is_connected:
            return await self.redis.release_lock(lock_name, token)
        return True
    
    # ==================== Adaptive Thresholds ====================
    
    async def update_threshold(
        self,
        path_id: str,
        metric_type: str,
        baseline: float,
        threshold: float,
        sample_count: int
    ):
        """Update adaptive threshold."""
        if self.postgres.is_connected:
            await self.postgres.update_adaptive_threshold(
                path_id, metric_type, baseline, threshold, sample_count
            )
    
    async def get_threshold(
        self,
        path_id: str,
        metric_type: str
    ) -> Optional[Dict[str, Any]]:
        """Get adaptive threshold."""
        if self.postgres.is_connected:
            return await self.postgres.get_adaptive_threshold(path_id, metric_type)
        return None
    
    # ==================== Analytics ====================
    
    async def get_intervention_report(self, days: int = 30) -> List[Dict[str, Any]]:
        """Get intervention effectiveness report."""
        if self.postgres.is_connected:
            return await self.postgres.get_intervention_effectiveness_report(days)
        return []
    
    async def get_incident_stats(self, days: int = 30) -> Dict[str, Any]:
        """Get incident resolution statistics."""
        if self.postgres.is_connected:
            return await self.postgres.get_incident_resolution_stats(days)
        return {}
    
    async def get_action_success_rate(
        self,
        intervention_type: str,
        days: int = 30
    ) -> Dict[str, Any]:
        """Get success rate for an intervention type."""
        if self.postgres.is_connected:
            return await self.postgres.get_action_success_rate(intervention_type, days)
        return {}
    
    async def get_metric_history(
        self,
        path_id: str,
        metric_type: str,
        hours: int = 24
    ) -> List[Dict[str, Any]]:
        """Get metric history for analysis."""
        if self.postgres.is_connected:
            return await self.postgres.get_metric_history(path_id, metric_type, hours)
        return []
    
    async def get_metric_stats(
        self,
        path_id: str,
        metric_type: str,
        hours: int = 24
    ) -> Dict[str, Any]:
        """Get statistical summary of metrics."""
        if self.postgres.is_connected:
            return await self.postgres.get_metric_stats(path_id, metric_type, hours)
        return {}
    
    # ==================== Audit Logging ====================
    
    async def log_audit(
        self,
        event_type: str,
        actor: str,
        resource_type: str,
        resource_id: str,
        action: str,
        details: Optional[Dict] = None
    ):
        """Log audit event."""
        if self.postgres.is_connected:
            await self.postgres.log_audit_event(
                event_type, actor, resource_type, resource_id, action, details
            )
    
    # ==================== Health Check ====================
    
    async def health_check(self) -> Dict[str, Any]:
        """Comprehensive health check of all storage systems."""
        redis_health = await self.redis.health_check() if self.redis.is_connected else {"healthy": False, "error": "Not connected"}
        postgres_health = await self.postgres.health_check() if self.postgres.is_connected else {"healthy": False, "error": "Not connected"}
        
        overall_healthy = redis_health.get("healthy", False) and postgres_health.get("healthy", False)
        
        return {
            "healthy": overall_healthy,
            "redis": redis_health,
            "postgres": postgres_health,
            "timestamp": datetime.utcnow().isoformat()
        }
    
    # ==================== Time Series Operations ====================
    
    async def append_time_series(
        self,
        series_name: str,
        value: float,
        max_entries: int = 1000
    ):
        """Append to a time series in Redis."""
        if self.redis.is_connected:
            await self.redis.append_time_series(series_name, value, max_entries=max_entries)
    
    async def get_time_series(
        self,
        series_name: str,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        limit: int = 100
    ) -> List[tuple]:
        """Get time series data."""
        if self.redis.is_connected:
            return await self.redis.get_time_series(series_name, start_time, end_time, limit)
        return []
    
    # ==================== Pub/Sub ====================
    
    async def publish_event(self, channel: str, event: Dict[str, Any]):
        """Publish event for agent coordination."""
        if self.redis.is_connected:
            await self.redis.publish_event(channel, event)
    
    async def subscribe(self, channel: str):
        """Subscribe to events channel."""
        if self.redis.is_connected:
            async for event in self.redis.subscribe(channel):
                yield event
