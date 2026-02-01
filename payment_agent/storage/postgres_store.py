"""
PostgreSQL Store - Persistent storage for historical data and learned patterns.
"""
import json
import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
import structlog

logger = structlog.get_logger(__name__)


class PostgresStore:
    """
    PostgreSQL-based storage for persistent data.
    
    Features:
    - Action history persistence
    - Learned patterns storage
    - Incident records
    - Audit logging
    - Analytics queries
    """
    
    # SQL for creating tables
    CREATE_TABLES_SQL = """
    -- Actions table
    CREATE TABLE IF NOT EXISTS actions (
        id SERIAL PRIMARY KEY,
        action_id VARCHAR(100) UNIQUE NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        executed_at TIMESTAMP WITH TIME ZONE,
        intervention_type VARCHAR(50) NOT NULL,
        target_paths JSONB NOT NULL DEFAULT '[]',
        parameters JSONB NOT NULL DEFAULT '{}',
        hypothesis_id VARCHAR(100),
        confidence_score FLOAT,
        risk_level VARCHAR(20),
        approval_status VARCHAR(20),
        approved_by VARCHAR(100),
        execution_status VARCHAR(20),
        actual_impact JSONB,
        rollback_triggered BOOLEAN DEFAULT FALSE,
        rollback_reason TEXT,
        agent_id VARCHAR(100),
        environment VARCHAR(20)
    );
    
    CREATE INDEX IF NOT EXISTS idx_actions_created_at ON actions(created_at);
    CREATE INDEX IF NOT EXISTS idx_actions_intervention_type ON actions(intervention_type);
    CREATE INDEX IF NOT EXISTS idx_actions_execution_status ON actions(execution_status);
    
    -- Incidents table
    CREATE TABLE IF NOT EXISTS incidents (
        id SERIAL PRIMARY KEY,
        incident_id VARCHAR(100) UNIQUE NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        resolved_at TIMESTAMP WITH TIME ZONE,
        health_state VARCHAR(50) NOT NULL,
        affected_paths JSONB NOT NULL DEFAULT '[]',
        severity VARCHAR(20),
        root_cause TEXT,
        actions_taken JSONB DEFAULT '[]',
        resolution_summary TEXT,
        duration_minutes INT,
        impact_metrics JSONB
    );
    
    CREATE INDEX IF NOT EXISTS idx_incidents_created_at ON incidents(created_at);
    CREATE INDEX IF NOT EXISTS idx_incidents_health_state ON incidents(health_state);
    
    -- Learned patterns table
    CREATE TABLE IF NOT EXISTS learned_patterns (
        id SERIAL PRIMARY KEY,
        pattern_id VARCHAR(100) UNIQUE NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        pattern_type VARCHAR(50) NOT NULL,
        conditions JSONB NOT NULL DEFAULT '{}',
        recommended_actions JSONB NOT NULL DEFAULT '[]',
        success_rate FLOAT,
        occurrence_count INT DEFAULT 0,
        last_matched_at TIMESTAMP WITH TIME ZONE,
        is_active BOOLEAN DEFAULT TRUE
    );
    
    CREATE INDEX IF NOT EXISTS idx_patterns_type ON learned_patterns(pattern_type);
    CREATE INDEX IF NOT EXISTS idx_patterns_active ON learned_patterns(is_active);
    
    -- Hypotheses table
    CREATE TABLE IF NOT EXISTS hypotheses (
        id SERIAL PRIMARY KEY,
        hypothesis_id VARCHAR(100) UNIQUE NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        health_state VARCHAR(50) NOT NULL,
        affected_paths JSONB NOT NULL DEFAULT '[]',
        confidence FLOAT NOT NULL,
        supporting_evidence JSONB,
        root_cause_analysis TEXT,
        recommended_actions JSONB DEFAULT '[]',
        predicted_duration_minutes INT,
        was_correct BOOLEAN,
        feedback TEXT
    );
    
    CREATE INDEX IF NOT EXISTS idx_hypotheses_created_at ON hypotheses(created_at);
    CREATE INDEX IF NOT EXISTS idx_hypotheses_health_state ON hypotheses(health_state);
    
    -- Metrics history table (for analytics)
    CREATE TABLE IF NOT EXISTS metrics_history (
        id SERIAL PRIMARY KEY,
        recorded_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        path_id VARCHAR(100),
        metric_type VARCHAR(50) NOT NULL,
        value FLOAT NOT NULL,
        metadata JSONB DEFAULT '{}'
    );
    
    CREATE INDEX IF NOT EXISTS idx_metrics_recorded_at ON metrics_history(recorded_at);
    CREATE INDEX IF NOT EXISTS idx_metrics_path_id ON metrics_history(path_id);
    CREATE INDEX IF NOT EXISTS idx_metrics_type ON metrics_history(metric_type);
    
    -- Audit log table
    CREATE TABLE IF NOT EXISTS audit_log (
        id SERIAL PRIMARY KEY,
        timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        event_type VARCHAR(50) NOT NULL,
        actor VARCHAR(100),
        resource_type VARCHAR(50),
        resource_id VARCHAR(100),
        action VARCHAR(50),
        details JSONB,
        ip_address VARCHAR(45),
        user_agent TEXT
    );
    
    CREATE INDEX IF NOT EXISTS idx_audit_timestamp ON audit_log(timestamp);
    CREATE INDEX IF NOT EXISTS idx_audit_event_type ON audit_log(event_type);
    
    -- Adaptive thresholds table
    CREATE TABLE IF NOT EXISTS adaptive_thresholds (
        id SERIAL PRIMARY KEY,
        path_id VARCHAR(100) NOT NULL,
        metric_type VARCHAR(50) NOT NULL,
        baseline_value FLOAT NOT NULL,
        current_threshold FLOAT NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        sample_count INT DEFAULT 0,
        UNIQUE(path_id, metric_type)
    );
    
    CREATE INDEX IF NOT EXISTS idx_thresholds_path ON adaptive_thresholds(path_id);
    """
    
    def __init__(self, config):
        self.config = config
        self._pool = None
        self._is_connected = False
    
    async def connect(self):
        """Establish PostgreSQL connection pool."""
        try:
            import asyncpg
            
            self._pool = await asyncpg.create_pool(
                self.config.database.postgres_url,
                min_size=5,
                max_size=self.config.database.pool_size,
                max_inactive_connection_lifetime=300
            )
            
            # Create tables if they don't exist
            async with self._pool.acquire() as conn:
                await conn.execute(self.CREATE_TABLES_SQL)
            
            self._is_connected = True
            logger.info("postgres_connected", pool_size=self.config.database.pool_size)
            
        except Exception as e:
            logger.error("postgres_connection_failed", error=str(e))
            raise
    
    async def disconnect(self):
        """Close PostgreSQL connection pool."""
        if self._pool:
            await self._pool.close()
            self._is_connected = False
            logger.info("postgres_disconnected")
    
    @property
    def is_connected(self) -> bool:
        return self._is_connected
    
    # ==================== Actions ====================
    
    async def save_action(self, action_data: Dict[str, Any]):
        """Save action to database."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO actions (
                    action_id, executed_at, intervention_type, target_paths,
                    parameters, hypothesis_id, confidence_score, risk_level,
                    approval_status, approved_by, execution_status, actual_impact,
                    rollback_triggered, rollback_reason, agent_id, environment
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
                ON CONFLICT (action_id) DO UPDATE SET
                    executed_at = EXCLUDED.executed_at,
                    execution_status = EXCLUDED.execution_status,
                    actual_impact = EXCLUDED.actual_impact,
                    rollback_triggered = EXCLUDED.rollback_triggered,
                    rollback_reason = EXCLUDED.rollback_reason
            """,
                action_data.get("action_id"),
                action_data.get("executed_at"),
                action_data.get("intervention_type"),
                json.dumps(action_data.get("target_paths", [])),
                json.dumps(action_data.get("parameters", {})),
                action_data.get("hypothesis_id"),
                action_data.get("confidence_score"),
                action_data.get("risk_level"),
                action_data.get("approval_status"),
                action_data.get("approved_by"),
                action_data.get("execution_status"),
                json.dumps(action_data.get("actual_impact")) if action_data.get("actual_impact") else None,
                action_data.get("rollback_triggered", False),
                action_data.get("rollback_reason"),
                action_data.get("agent_id"),
                action_data.get("environment")
            )
    
    async def get_action(self, action_id: str) -> Optional[Dict[str, Any]]:
        """Get action by ID."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM actions WHERE action_id = $1", action_id
            )
            return dict(row) if row else None
    
    async def get_recent_actions(
        self, 
        limit: int = 100,
        intervention_type: Optional[str] = None,
        since: Optional[datetime] = None
    ) -> List[Dict[str, Any]]:
        """Get recent actions with optional filters."""
        query = "SELECT * FROM actions WHERE 1=1"
        params = []
        param_idx = 1
        
        if intervention_type:
            query += f" AND intervention_type = ${param_idx}"
            params.append(intervention_type)
            param_idx += 1
        
        if since:
            query += f" AND created_at >= ${param_idx}"
            params.append(since)
            param_idx += 1
        
        query += f" ORDER BY created_at DESC LIMIT ${param_idx}"
        params.append(limit)
        
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(query, *params)
            return [dict(row) for row in rows]
    
    async def get_action_success_rate(
        self,
        intervention_type: str,
        days: int = 30
    ) -> Dict[str, Any]:
        """Calculate action success rate for a given intervention type."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT 
                    COUNT(*) as total,
                    COUNT(*) FILTER (WHERE NOT rollback_triggered) as successful,
                    COUNT(*) FILTER (WHERE rollback_triggered) as rolled_back,
                    AVG(confidence_score) as avg_confidence
                FROM actions 
                WHERE intervention_type = $1 
                AND created_at >= NOW() - INTERVAL '%s days'
            """ % days, intervention_type)
            
            total = row["total"] or 0
            return {
                "intervention_type": intervention_type,
                "total": total,
                "successful": row["successful"] or 0,
                "rolled_back": row["rolled_back"] or 0,
                "success_rate": (row["successful"] or 0) / max(total, 1),
                "avg_confidence": row["avg_confidence"]
            }
    
    # ==================== Incidents ====================
    
    async def save_incident(self, incident_data: Dict[str, Any]):
        """Save incident to database."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO incidents (
                    incident_id, resolved_at, health_state, affected_paths,
                    severity, root_cause, actions_taken, resolution_summary,
                    duration_minutes, impact_metrics
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (incident_id) DO UPDATE SET
                    resolved_at = EXCLUDED.resolved_at,
                    resolution_summary = EXCLUDED.resolution_summary,
                    duration_minutes = EXCLUDED.duration_minutes
            """,
                incident_data.get("incident_id"),
                incident_data.get("resolved_at"),
                incident_data.get("health_state"),
                json.dumps(incident_data.get("affected_paths", [])),
                incident_data.get("severity"),
                incident_data.get("root_cause"),
                json.dumps(incident_data.get("actions_taken", [])),
                incident_data.get("resolution_summary"),
                incident_data.get("duration_minutes"),
                json.dumps(incident_data.get("impact_metrics")) if incident_data.get("impact_metrics") else None
            )
    
    async def get_similar_incidents(
        self,
        health_state: str,
        limit: int = 10
    ) -> List[Dict[str, Any]]:
        """Get similar past incidents for context."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT * FROM incidents 
                WHERE health_state = $1 
                AND resolved_at IS NOT NULL
                ORDER BY created_at DESC 
                LIMIT $2
            """, health_state, limit)
            return [dict(row) for row in rows]
    
    # ==================== Learned Patterns ====================
    
    async def save_pattern(self, pattern_data: Dict[str, Any]):
        """Save or update a learned pattern."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO learned_patterns (
                    pattern_id, pattern_type, conditions, recommended_actions,
                    success_rate, occurrence_count
                ) VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (pattern_id) DO UPDATE SET
                    updated_at = NOW(),
                    success_rate = EXCLUDED.success_rate,
                    occurrence_count = learned_patterns.occurrence_count + 1,
                    last_matched_at = NOW()
            """,
                pattern_data.get("pattern_id"),
                pattern_data.get("pattern_type"),
                json.dumps(pattern_data.get("conditions", {})),
                json.dumps(pattern_data.get("recommended_actions", [])),
                pattern_data.get("success_rate"),
                pattern_data.get("occurrence_count", 1)
            )
    
    async def get_matching_patterns(
        self,
        pattern_type: str,
        min_success_rate: float = 0.5,
        limit: int = 10
    ) -> List[Dict[str, Any]]:
        """Get patterns that might match current conditions."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT * FROM learned_patterns 
                WHERE pattern_type = $1 
                AND success_rate >= $2
                AND is_active = TRUE
                ORDER BY success_rate DESC, occurrence_count DESC
                LIMIT $3
            """, pattern_type, min_success_rate, limit)
            return [dict(row) for row in rows]
    
    async def get_all_active_patterns(self) -> List[Dict[str, Any]]:
        """Get all active learned patterns."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT * FROM learned_patterns 
                WHERE is_active = TRUE
                ORDER BY success_rate DESC
            """)
            return [dict(row) for row in rows]
    
    # ==================== Hypotheses ====================
    
    async def save_hypothesis(self, hypothesis_data: Dict[str, Any]):
        """Save hypothesis for learning feedback."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO hypotheses (
                    hypothesis_id, health_state, affected_paths, confidence,
                    supporting_evidence, root_cause_analysis, recommended_actions,
                    predicted_duration_minutes
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (hypothesis_id) DO UPDATE SET
                    was_correct = EXCLUDED.was_correct,
                    feedback = EXCLUDED.feedback
            """,
                hypothesis_data.get("hypothesis_id"),
                hypothesis_data.get("health_state"),
                json.dumps(hypothesis_data.get("affected_paths", [])),
                hypothesis_data.get("confidence"),
                json.dumps(hypothesis_data.get("supporting_evidence")),
                hypothesis_data.get("root_cause_analysis"),
                json.dumps(hypothesis_data.get("recommended_actions", [])),
                hypothesis_data.get("predicted_duration_minutes")
            )
    
    async def update_hypothesis_feedback(
        self,
        hypothesis_id: str,
        was_correct: bool,
        feedback: Optional[str] = None
    ):
        """Update hypothesis with correctness feedback for learning."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                UPDATE hypotheses 
                SET was_correct = $2, feedback = $3
                WHERE hypothesis_id = $1
            """, hypothesis_id, was_correct, feedback)
    
    # ==================== Metrics History ====================
    
    async def record_metric(
        self,
        path_id: str,
        metric_type: str,
        value: float,
        metadata: Optional[Dict] = None
    ):
        """Record a metric data point."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO metrics_history (path_id, metric_type, value, metadata)
                VALUES ($1, $2, $3, $4)
            """, path_id, metric_type, value, json.dumps(metadata or {}))
    
    async def get_metric_history(
        self,
        path_id: str,
        metric_type: str,
        hours: int = 24
    ) -> List[Dict[str, Any]]:
        """Get metric history for analysis."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT recorded_at, value, metadata
                FROM metrics_history
                WHERE path_id = $1 
                AND metric_type = $2
                AND recorded_at >= NOW() - INTERVAL '%s hours'
                ORDER BY recorded_at
            """ % hours, path_id, metric_type)
            return [dict(row) for row in rows]
    
    async def get_metric_stats(
        self,
        path_id: str,
        metric_type: str,
        hours: int = 24
    ) -> Dict[str, Any]:
        """Get statistical summary of metrics."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT 
                    COUNT(*) as count,
                    AVG(value) as mean,
                    STDDEV(value) as stddev,
                    MIN(value) as min,
                    MAX(value) as max,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY value) as median,
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY value) as p95,
                    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY value) as p99
                FROM metrics_history
                WHERE path_id = $1 
                AND metric_type = $2
                AND recorded_at >= NOW() - INTERVAL '%s hours'
            """ % hours, path_id, metric_type)
            return dict(row) if row else {}
    
    # ==================== Adaptive Thresholds ====================
    
    async def update_adaptive_threshold(
        self,
        path_id: str,
        metric_type: str,
        baseline_value: float,
        current_threshold: float,
        sample_count: int
    ):
        """Update adaptive threshold based on learning."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO adaptive_thresholds (
                    path_id, metric_type, baseline_value, current_threshold, sample_count
                ) VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (path_id, metric_type) DO UPDATE SET
                    baseline_value = EXCLUDED.baseline_value,
                    current_threshold = EXCLUDED.current_threshold,
                    sample_count = EXCLUDED.sample_count,
                    updated_at = NOW()
            """, path_id, metric_type, baseline_value, current_threshold, sample_count)
    
    async def get_adaptive_threshold(
        self,
        path_id: str,
        metric_type: str
    ) -> Optional[Dict[str, Any]]:
        """Get adaptive threshold for a path/metric."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT * FROM adaptive_thresholds
                WHERE path_id = $1 AND metric_type = $2
            """, path_id, metric_type)
            return dict(row) if row else None
    
    # ==================== Audit Logging ====================
    
    async def log_audit_event(
        self,
        event_type: str,
        actor: str,
        resource_type: str,
        resource_id: str,
        action: str,
        details: Optional[Dict] = None
    ):
        """Log an audit event."""
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO audit_log (
                    event_type, actor, resource_type, resource_id, action, details
                ) VALUES ($1, $2, $3, $4, $5, $6)
            """, event_type, actor, resource_type, resource_id, action, json.dumps(details or {}))
    
    # ==================== Health Check ====================
    
    async def health_check(self) -> Dict[str, Any]:
        """Check PostgreSQL health."""
        try:
            start = datetime.utcnow()
            async with self._pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            latency_ms = (datetime.utcnow() - start).total_seconds() * 1000
            
            return {
                "healthy": True,
                "latency_ms": latency_ms,
                "pool_size": self._pool.get_size(),
                "pool_free": self._pool.get_idle_size()
            }
        except Exception as e:
            return {
                "healthy": False,
                "error": str(e)
            }
    
    # ==================== Analytics Queries ====================
    
    async def get_intervention_effectiveness_report(
        self,
        days: int = 30
    ) -> List[Dict[str, Any]]:
        """Generate intervention effectiveness report."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT 
                    intervention_type,
                    COUNT(*) as total_actions,
                    COUNT(*) FILTER (WHERE NOT rollback_triggered) as successful,
                    COUNT(*) FILTER (WHERE rollback_triggered) as rolled_back,
                    ROUND(AVG(confidence_score)::numeric, 3) as avg_confidence,
                    ROUND(
                        (COUNT(*) FILTER (WHERE NOT rollback_triggered)::float / 
                        NULLIF(COUNT(*), 0) * 100)::numeric, 2
                    ) as success_rate_pct
                FROM actions
                WHERE created_at >= NOW() - INTERVAL '%s days'
                GROUP BY intervention_type
                ORDER BY total_actions DESC
            """ % days)
            return [dict(row) for row in rows]
    
    async def get_incident_resolution_stats(
        self,
        days: int = 30
    ) -> Dict[str, Any]:
        """Get incident resolution statistics."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT 
                    COUNT(*) as total_incidents,
                    COUNT(*) FILTER (WHERE resolved_at IS NOT NULL) as resolved,
                    AVG(duration_minutes) FILTER (WHERE resolved_at IS NOT NULL) as avg_resolution_minutes,
                    COUNT(*) FILTER (WHERE severity = 'critical') as critical_count,
                    COUNT(*) FILTER (WHERE severity = 'high') as high_count
                FROM incidents
                WHERE created_at >= NOW() - INTERVAL '%s days'
            """ % days)
            return dict(row) if row else {}
