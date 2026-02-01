-- Payment Operations Agent - Database Initialization
-- Creates all required tables for persistent storage

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ==========================================================================
-- Actions Table - Stores all agent actions
-- ==========================================================================
CREATE TABLE IF NOT EXISTS actions (
    id SERIAL PRIMARY KEY,
    action_id VARCHAR(64) UNIQUE NOT NULL,
    intervention_type VARCHAR(100) NOT NULL,
    target_path VARCHAR(255),
    parameters JSONB DEFAULT '{}',
    confidence FLOAT,
    hypothesis_id VARCHAR(64),
    triggering_health_state VARCHAR(50),
    
    -- Approval tracking
    approval_status VARCHAR(20) DEFAULT 'auto_approved',
    approved_by VARCHAR(100),
    approved_at TIMESTAMP,
    
    -- Execution tracking
    execution_status VARCHAR(20) DEFAULT 'pending',
    execution_result JSONB,
    executed_at TIMESTAMP,
    
    -- Impact and evaluation
    expected_impact JSONB,
    actual_impact JSONB,
    effectiveness_score FLOAT,
    
    -- Rollback tracking
    rollback_triggered BOOLEAN DEFAULT FALSE,
    rollback_reason TEXT,
    rollback_at TIMESTAMP,
    
    -- Timestamps
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_actions_intervention_type ON actions(intervention_type);
CREATE INDEX idx_actions_execution_status ON actions(execution_status);
CREATE INDEX idx_actions_created_at ON actions(created_at);
CREATE INDEX idx_actions_target_path ON actions(target_path);

-- ==========================================================================
-- Incidents Table - Stores detected incidents
-- ==========================================================================
CREATE TABLE IF NOT EXISTS incidents (
    id SERIAL PRIMARY KEY,
    incident_id VARCHAR(64) UNIQUE NOT NULL,
    health_state VARCHAR(50) NOT NULL,
    severity VARCHAR(20),
    affected_paths TEXT[],
    root_cause TEXT,
    
    -- Resolution tracking
    resolution_actions TEXT[],
    resolution_notes TEXT,
    
    -- Timestamps
    detected_at TIMESTAMP NOT NULL,
    resolved_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Metadata
    metadata JSONB DEFAULT '{}'
);

CREATE INDEX idx_incidents_health_state ON incidents(health_state);
CREATE INDEX idx_incidents_detected_at ON incidents(detected_at);
CREATE INDEX idx_incidents_severity ON incidents(severity);

-- ==========================================================================
-- Learned Patterns Table - Stores ML-learned patterns
-- ==========================================================================
CREATE TABLE IF NOT EXISTS learned_patterns (
    id SERIAL PRIMARY KEY,
    pattern_id VARCHAR(64) UNIQUE NOT NULL,
    pattern_type VARCHAR(100) NOT NULL,
    trigger_conditions JSONB NOT NULL,
    recommended_actions TEXT[],
    
    -- Confidence tracking
    success_rate FLOAT DEFAULT 0.0,
    sample_size INTEGER DEFAULT 0,
    confidence_lower FLOAT,
    confidence_upper FLOAT,
    
    -- Status
    is_active BOOLEAN DEFAULT TRUE,
    
    -- Timestamps
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_applied TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Metadata
    metadata JSONB DEFAULT '{}'
);

CREATE INDEX idx_patterns_type ON learned_patterns(pattern_type);
CREATE INDEX idx_patterns_success_rate ON learned_patterns(success_rate);
CREATE INDEX idx_patterns_active ON learned_patterns(is_active);

-- ==========================================================================
-- Hypotheses Table - Stores reasoning hypotheses
-- ==========================================================================
CREATE TABLE IF NOT EXISTS hypotheses (
    id SERIAL PRIMARY KEY,
    hypothesis_id VARCHAR(64) UNIQUE NOT NULL,
    health_state VARCHAR(50) NOT NULL,
    root_cause TEXT,
    confidence FLOAT,
    evidence JSONB,
    recommended_action VARCHAR(100),
    
    -- Feedback tracking
    was_correct BOOLEAN,
    feedback_notes TEXT,
    
    -- Timestamps
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    feedback_at TIMESTAMP
);

CREATE INDEX idx_hypotheses_health_state ON hypotheses(health_state);
CREATE INDEX idx_hypotheses_was_correct ON hypotheses(was_correct);

-- ==========================================================================
-- Metrics History Table - Time-series metrics
-- ==========================================================================
CREATE TABLE IF NOT EXISTS metrics_history (
    id SERIAL PRIMARY KEY,
    path_id VARCHAR(255) NOT NULL,
    metric_type VARCHAR(50) NOT NULL,
    value FLOAT NOT NULL,
    recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    metadata JSONB DEFAULT '{}'
);

CREATE INDEX idx_metrics_path_type ON metrics_history(path_id, metric_type);
CREATE INDEX idx_metrics_recorded_at ON metrics_history(recorded_at);

-- Partitioning for metrics (if needed for large scale)
-- This can be enabled later for production

-- ==========================================================================
-- Audit Log Table - All audit events
-- ==========================================================================
CREATE TABLE IF NOT EXISTS audit_log (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    actor VARCHAR(100) NOT NULL,
    resource_type VARCHAR(50),
    resource_id VARCHAR(255),
    action VARCHAR(100),
    details JSONB,
    ip_address VARCHAR(45),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_audit_event_type ON audit_log(event_type);
CREATE INDEX idx_audit_actor ON audit_log(actor);
CREATE INDEX idx_audit_created_at ON audit_log(created_at);
CREATE INDEX idx_audit_resource ON audit_log(resource_type, resource_id);

-- ==========================================================================
-- Adaptive Thresholds Table
-- ==========================================================================
CREATE TABLE IF NOT EXISTS adaptive_thresholds (
    id SERIAL PRIMARY KEY,
    path_id VARCHAR(255) NOT NULL,
    metric_type VARCHAR(50) NOT NULL,
    baseline_value FLOAT,
    threshold_value FLOAT,
    sample_count INTEGER DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    UNIQUE(path_id, metric_type)
);

CREATE INDEX idx_thresholds_path ON adaptive_thresholds(path_id);

-- ==========================================================================
-- Agent State Table - For recovery
-- ==========================================================================
CREATE TABLE IF NOT EXISTS agent_state (
    id SERIAL PRIMARY KEY,
    agent_id VARCHAR(64) UNIQUE NOT NULL,
    state_data JSONB NOT NULL,
    saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ==========================================================================
-- Functions and Triggers
-- ==========================================================================

-- Auto-update updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Apply trigger to actions table
CREATE TRIGGER update_actions_updated_at
    BEFORE UPDATE ON actions
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Apply trigger to learned_patterns table
CREATE TRIGGER update_patterns_updated_at
    BEFORE UPDATE ON learned_patterns
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- ==========================================================================
-- Views for Analytics
-- ==========================================================================

-- Intervention effectiveness view
CREATE OR REPLACE VIEW v_intervention_effectiveness AS
SELECT 
    intervention_type,
    COUNT(*) as total_actions,
    COUNT(*) FILTER (WHERE NOT rollback_triggered AND execution_status = 'completed') as successful_actions,
    COUNT(*) FILTER (WHERE rollback_triggered) as rolled_back_actions,
    ROUND(AVG(effectiveness_score)::numeric, 3) as avg_effectiveness,
    ROUND(
        (COUNT(*) FILTER (WHERE NOT rollback_triggered AND execution_status = 'completed')::float / 
        NULLIF(COUNT(*), 0) * 100)::numeric, 2
    ) as success_rate_pct
FROM actions
WHERE created_at > CURRENT_TIMESTAMP - INTERVAL '30 days'
GROUP BY intervention_type;

-- Daily incident summary view
CREATE OR REPLACE VIEW v_daily_incidents AS
SELECT 
    DATE(detected_at) as incident_date,
    health_state,
    COUNT(*) as incident_count,
    COUNT(*) FILTER (WHERE resolved_at IS NOT NULL) as resolved_count,
    AVG(EXTRACT(EPOCH FROM (resolved_at - detected_at))/60) as avg_resolution_minutes
FROM incidents
WHERE detected_at > CURRENT_TIMESTAMP - INTERVAL '30 days'
GROUP BY DATE(detected_at), health_state
ORDER BY incident_date DESC;

-- ==========================================================================
-- Seed Data (Optional - for testing)
-- ==========================================================================

-- Insert some sample thresholds
INSERT INTO adaptive_thresholds (path_id, metric_type, baseline_value, threshold_value, sample_count)
VALUES 
    ('razorpay_upi', 'success_rate', 0.985, 0.95, 1000),
    ('razorpay_upi', 'latency_ms', 150, 300, 1000),
    ('payu_cards', 'success_rate', 0.975, 0.94, 1000),
    ('payu_cards', 'latency_ms', 200, 400, 1000),
    ('cashfree_netbanking', 'success_rate', 0.96, 0.92, 1000)
ON CONFLICT (path_id, metric_type) DO NOTHING;

-- Grant permissions (if needed)
-- GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO agent;
-- GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO agent;

-- Done
SELECT 'Database initialization complete' as status;
