"""
Agent Memory Systems Module.
Implements working, episodic, semantic, and procedural memory for the agent.
"""
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from collections import deque
import json

from payment_agent.models.entities import (
    Transaction, PaymentPath, RollingMetrics, HealthState
)
from .state_machine import AgentState, InterventionType


# ============================================================================
# HYPOTHESIS AND ACTION ENTITIES
# ============================================================================

@dataclass
class Hypothesis:
    """Agent hypothesis about a payment issue."""
    hypothesis_id: str
    created_at: datetime = field(default_factory=datetime.utcnow)
    health_state: HealthState = HealthState.STATE_UNKNOWN
    affected_paths: List[str] = field(default_factory=list)
    confidence: float = 0.0
    supporting_evidence: List[Dict[str, Any]] = field(default_factory=list)
    contradicting_evidence: List[Dict[str, Any]] = field(default_factory=list)
    root_cause_analysis: str = ""
    predicted_duration_minutes: int = 30
    recommended_actions: List[str] = field(default_factory=list)
    action_priority: int = 0
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "hypothesis_id": self.hypothesis_id,
            "created_at": self.created_at.isoformat(),
            "health_state": self.health_state.value,
            "affected_paths": self.affected_paths,
            "confidence": self.confidence,
            "supporting_evidence": self.supporting_evidence,
            "root_cause_analysis": self.root_cause_analysis,
            "predicted_duration_minutes": self.predicted_duration_minutes,
            "recommended_actions": self.recommended_actions
        }


@dataclass
class Action:
    """Intervention action entity."""
    action_id: str
    created_at: datetime = field(default_factory=datetime.utcnow)
    intervention_type: str = "alert_only"
    target_path_ids: List[str] = field(default_factory=list)
    target_path: str = ""  # Primary target path (convenience field)
    parameters: Dict[str, Any] = field(default_factory=dict)
    risk_level: str = "LOW"
    approval_status: str = "pending"
    approved_by: Optional[str] = None
    approved_at: Optional[datetime] = None
    hypothesis_id: Optional[str] = None
    confidence_score: float = 0.0
    expected_impact: Dict[str, Any] = field(default_factory=dict)
    actual_impact: Optional[Dict[str, Any]] = None
    executed_at: Optional[datetime] = None
    execution_status: str = "pending"
    rollback_triggered: bool = False
    rollback_reason: Optional[str] = None
    rollback_at: Optional[datetime] = None
    expires_at: Optional[datetime] = None
    ttl_seconds: int = 600
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "action_id": self.action_id,
            "created_at": self.created_at.isoformat(),
            "intervention_type": self.intervention_type,
            "target_path_ids": self.target_path_ids,
            "parameters": self.parameters,
            "risk_level": self.risk_level,
            "approval_status": self.approval_status,
            "confidence_score": self.confidence_score,
            "execution_status": self.execution_status,
            "executed_at": self.executed_at.isoformat() if self.executed_at else None,
            "rollback_triggered": self.rollback_triggered
        }


@dataclass
class Incident:
    """Aggregated incident spanning multiple transactions/actions."""
    incident_id: str
    created_at: datetime = field(default_factory=datetime.utcnow)
    resolved_at: Optional[datetime] = None
    health_state: HealthState = HealthState.STATE_UNKNOWN
    affected_paths: List[str] = field(default_factory=list)
    hypotheses: List[str] = field(default_factory=list)
    actions_taken: List[str] = field(default_factory=list)
    impact_metrics: Dict[str, Any] = field(default_factory=dict)
    resolution_summary: str = ""
    learned_patterns: List[str] = field(default_factory=list)


@dataclass
class LearnedPattern:
    """A pattern learned from past incidents."""
    pattern_id: str
    created_at: datetime = field(default_factory=datetime.utcnow)
    pattern_type: str = ""  # e.g., "bank_maintenance", "gateway_throttling"
    conditions: Dict[str, Any] = field(default_factory=dict)
    recommended_actions: List[str] = field(default_factory=list)
    success_rate: float = 0.0
    occurrence_count: int = 0
    last_occurrence: Optional[datetime] = None


@dataclass 
class Alert:
    """Alert entity for monitoring and notifications."""
    alert_id: str
    created_at: datetime = field(default_factory=datetime.utcnow)
    severity: str = "info"  # info | warning | error | critical
    title: str = ""
    message: str = ""
    source_component: str = ""
    related_path_ids: List[str] = field(default_factory=list)
    acknowledged: bool = False
    acknowledged_at: Optional[datetime] = None
    acknowledged_by: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "created_at": self.created_at.isoformat(),
            "severity": self.severity,
            "title": self.title,
            "message": self.message,
            "source_component": self.source_component,
            "acknowledged": self.acknowledged
        }


# ============================================================================
# MEMORY SYSTEMS
# ============================================================================

@dataclass
class WorkingMemory:
    """
    Short-term working memory for current operational context.
    Stores the current state and recently observed data.
    """
    # Current state
    current_agent_state: AgentState = AgentState.IDLE
    
    # Global metrics - initialize to None (no fake data!)
    global_success_rate: Optional[float] = None
    global_avg_latency_ms: Optional[float] = None
    global_txn_volume_per_minute: int = 0
    
    # Payment path states
    payment_paths: Dict[str, PaymentPath] = field(default_factory=dict)
    
    # Active hypotheses and actions
    active_hypotheses: List[Hypothesis] = field(default_factory=list)
    pending_actions: List[Action] = field(default_factory=list)
    executing_actions: List[Action] = field(default_factory=list)
    
    # Recent data (bounded queues)
    recent_transactions: deque = field(default_factory=lambda: deque(maxlen=10000))
    recent_alerts: deque = field(default_factory=lambda: deque(maxlen=100))
    
    # System timestamps
    last_observation_at: Optional[datetime] = None
    last_analysis_at: Optional[datetime] = None
    last_action_at: Optional[datetime] = None
    
    def update_global_metrics(self, success_rate: float, latency_ms: float, volume: int):
        """Update global metrics."""
        self.global_success_rate = success_rate
        self.global_avg_latency_ms = latency_ms
        self.global_txn_volume_per_minute = volume
    
    def add_transaction(self, txn: Transaction):
        """Add a transaction to recent history."""
        self.recent_transactions.append(txn)
    
    def add_hypothesis(self, hypothesis: Hypothesis):
        """Add a new hypothesis."""
        self.active_hypotheses.append(hypothesis)
        # Keep only recent hypotheses
        if len(self.active_hypotheses) > 20:
            self.active_hypotheses = self.active_hypotheses[-20:]
    
    def add_alert(self, alert: Alert):
        """Add an alert."""
        self.recent_alerts.append(alert)
    
    def get_degraded_paths(self) -> List[PaymentPath]:
        """Get payment paths that are degraded or worse."""
        return [
            p for p in self.payment_paths.values()
            if p.health_state != HealthState.STATE_HEALTHY
        ]
    
    def to_dict(self) -> Dict[str, Any]:
        """Serialize working memory to dictionary."""
        return {
            "current_agent_state": self.current_agent_state.name,
            "global_success_rate": round(self.global_success_rate, 4),
            "global_avg_latency_ms": round(self.global_avg_latency_ms, 2),
            "global_txn_volume_per_minute": self.global_txn_volume_per_minute,
            "payment_paths_count": len(self.payment_paths),
            "degraded_paths_count": len(self.get_degraded_paths()),
            "active_hypotheses_count": len(self.active_hypotheses),
            "pending_actions_count": len(self.pending_actions),
            "recent_transactions_count": len(self.recent_transactions),
            "recent_alerts_count": len(self.recent_alerts),
            "last_observation_at": self.last_observation_at.isoformat() if self.last_observation_at else None,
            "last_analysis_at": self.last_analysis_at.isoformat() if self.last_analysis_at else None
        }


@dataclass
class EpisodicMemory:
    """
    Long-term memory of past incidents and actions.
    Used for learning from experience.
    """
    past_incidents: List[Incident] = field(default_factory=list)
    action_history: List[Action] = field(default_factory=list)
    
    def add_incident(self, incident: Incident):
        """Add a resolved incident to memory."""
        self.past_incidents.append(incident)
        # Keep bounded
        if len(self.past_incidents) > 500:
            self.past_incidents = self.past_incidents[-500:]
    
    def add_action(self, action: Action):
        """Add a completed action to history."""
        self.action_history.append(action)
        if len(self.action_history) > 1000:
            self.action_history = self.action_history[-1000:]
    
    def get_similar_incidents(
        self, 
        health_state: HealthState, 
        affected_banks: List[str] = None,
        limit: int = 5
    ) -> List[Incident]:
        """Find similar past incidents for learning."""
        similar = []
        for incident in reversed(self.past_incidents):
            if incident.health_state == health_state:
                if affected_banks:
                    overlap = set(incident.affected_paths) & set(affected_banks)
                    if overlap:
                        similar.append(incident)
                else:
                    similar.append(incident)
            if len(similar) >= limit:
                break
        return similar
    
    def get_action_success_rate(self, intervention_type: str) -> Tuple[float, int]:
        """Get success rate for a type of intervention."""
        matching = [
            a for a in self.action_history 
            if a.intervention_type == intervention_type and a.executed_at
        ]
        if not matching:
            return 0.0, 0
        
        successful = len([a for a in matching if not a.rollback_triggered])
        return successful / len(matching), len(matching)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "past_incidents_count": len(self.past_incidents),
            "action_history_count": len(self.action_history),
            "recent_incidents": [
                {
                    "id": i.incident_id,
                    "state": i.health_state.value,
                    "created": i.created_at.isoformat(),
                    "resolved": i.resolved_at.isoformat() if i.resolved_at else None
                }
                for i in self.past_incidents[-5:]
            ]
        }


@dataclass
class SemanticMemory:
    """
    Domain knowledge about payment ecosystem patterns and rules.
    Contains learned patterns and static knowledge.
    """
    learned_patterns: Dict[str, LearnedPattern] = field(default_factory=dict)
    
    # Bank maintenance windows (day_of_week, start_hour, end_hour)
    # 0 = Monday, 6 = Sunday
    bank_maintenance_windows: Dict[str, List[Tuple[int, int, int]]] = field(
        default_factory=lambda: {
            "SBI": [(6, 0, 4)],      # Sunday 12am-4am
            "HDFC": [(6, 2, 4)],     # Sunday 2am-4am
            "ICICI": [(6, 1, 3)],    # Sunday 1am-3am
            "AXIS": [(6, 2, 5)],     # Sunday 2am-5am
            "KOTAK": [(6, 0, 3)],    # Sunday 12am-3am
        }
    )
    
    # Known gateway rate limits
    gateway_rate_limits: Dict[str, int] = field(
        default_factory=lambda: {
            "razorpay": 5000,    # TPS
            "payu": 3000,
            "ccavenue": 2000,
            "cashfree": 4000,
            "juspay": 4500,
        }
    )
    
    # Error code severity mapping
    error_severity: Dict[str, str] = field(
        default_factory=lambda: {
            "U30": "high",      # Device fingerprint mismatch
            "U16": "high",      # Risk threshold exceeded
            "U28": "medium",    # Unable to process
            "ZA": "medium",     # Transaction declined
            "ZM": "low",        # Invalid MPIN (user error)
            "timeout": "high",  # Network timeout
        }
    )
    
    def add_pattern(self, pattern: LearnedPattern):
        """Add or update a learned pattern."""
        if pattern.pattern_id in self.learned_patterns:
            existing = self.learned_patterns[pattern.pattern_id]
            existing.occurrence_count += 1
            existing.last_occurrence = datetime.utcnow()
            # Update success rate with exponential moving average
            existing.success_rate = 0.9 * existing.success_rate + 0.1 * pattern.success_rate
        else:
            self.learned_patterns[pattern.pattern_id] = pattern
    
    def is_maintenance_window(self, bank: str, timestamp: datetime = None) -> bool:
        """Check if bank is in maintenance window."""
        timestamp = timestamp or datetime.utcnow()
        windows = self.bank_maintenance_windows.get(bank, [])
        
        for day_of_week, start_hour, end_hour in windows:
            if timestamp.weekday() == day_of_week:
                if start_hour <= timestamp.hour < end_hour:
                    return True
        return False
    
    def get_relevant_patterns(
        self, 
        health_state: HealthState,
        affected_paths: List[str] = None
    ) -> List[LearnedPattern]:
        """Get patterns relevant to current situation."""
        relevant = []
        for pattern in self.learned_patterns.values():
            if pattern.conditions.get("health_state") == health_state.value:
                relevant.append(pattern)
        return sorted(relevant, key=lambda p: p.success_rate, reverse=True)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "learned_patterns_count": len(self.learned_patterns),
            "patterns": [
                {
                    "id": p.pattern_id,
                    "type": p.pattern_type,
                    "success_rate": round(p.success_rate, 2),
                    "occurrences": p.occurrence_count
                }
                for p in self.learned_patterns.values()
            ]
        }


@dataclass
class ProceduralMemory:
    """
    Action templates and execution patterns.
    Stores how to perform interventions.
    """
    action_templates: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    
    def __post_init__(self):
        """Initialize default action templates."""
        self.action_templates = {
            "STATE_PSP_OUTAGE": [
                {
                    "intervention_type": "circuit_breaker",
                    "risk_level": "MEDIUM",
                    "parameters": {"state": "open", "duration_seconds": 300},
                    "priority": 1
                },
                {
                    "intervention_type": "disable_retries",
                    "risk_level": "LOW",
                    "parameters": {},
                    "priority": 2
                },
                {
                    "intervention_type": "route_change",
                    "risk_level": "HIGH",
                    "parameters": {"to_fallback": True, "percentage": 100},
                    "priority": 3
                }
            ],
            "STATE_RETRY_STORM": [
                {
                    "intervention_type": "disable_retries",
                    "risk_level": "LOW",
                    "parameters": {},
                    "priority": 1
                },
                {
                    "intervention_type": "exponential_backoff",
                    "risk_level": "LOW",
                    "parameters": {"base_delay_ms": 1000, "max_delay_ms": 10000},
                    "priority": 2
                }
            ],
            "STATE_GATEWAY_THROTTLING": [
                {
                    "intervention_type": "load_balance",
                    "risk_level": "MEDIUM",
                    "parameters": {"distribute_to_alternates": True},
                    "priority": 1
                },
                {
                    "intervention_type": "throttle_adjustment",
                    "risk_level": "LOW",
                    "parameters": {"reduce_by_percent": 30},
                    "priority": 2
                }
            ],
            "STATE_LATENCY_SPIKE": [
                {
                    "intervention_type": "circuit_breaker",
                    "risk_level": "MEDIUM",
                    "parameters": {"state": "open", "duration_seconds": 180},
                    "priority": 1
                },
                {
                    "intervention_type": "route_change",
                    "risk_level": "HIGH",
                    "parameters": {"to_fallback": True, "percentage": 50},
                    "priority": 2
                }
            ],
            "STATE_2FA_DEGRADATION": [
                {
                    "intervention_type": "alert_only",
                    "risk_level": "LOW",
                    "parameters": {"escalate_to": "ops_team"},
                    "priority": 1
                }
            ]
        }
    
    def get_action_templates(self, health_state: HealthState) -> List[Dict[str, Any]]:
        """Get action templates for a health state."""
        return self.action_templates.get(health_state.value, [])
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "available_templates": list(self.action_templates.keys()),
            "template_count": sum(len(v) for v in self.action_templates.values())
        }


# ============================================================================
# COMBINED MEMORY MANAGER
# ============================================================================

class MemoryManager:
    """
    Unified interface for all memory systems.
    Coordinates between working, episodic, semantic, and procedural memory.
    """
    
    def __init__(self):
        self.working = WorkingMemory()
        self.episodic = EpisodicMemory()
        self.semantic = SemanticMemory()
        self.procedural = ProceduralMemory()
    
    def get_context_for_reasoning(self) -> Dict[str, Any]:
        """
        Build context for LLM reasoning from all memory systems.
        """
        return {
            "current_state": self.working.to_dict(),
            "degraded_paths": [
                {
                    "path_id": p.path_id,
                    "health_state": p.health_state.value,
                    "success_rate": p.rolling_metrics.success_rate_5m,
                    "latency_ms": p.rolling_metrics.avg_latency_ms
                }
                for p in self.working.get_degraded_paths()
            ],
            "similar_past_incidents": [
                {
                    "id": i.incident_id,
                    "health_state": i.health_state.value,
                    "actions_taken": i.actions_taken,
                    "resolution": i.resolution_summary
                }
                for hyp in self.working.active_hypotheses
                for i in self.episodic.get_similar_incidents(hyp.health_state)[:2]
            ],
            "known_maintenance": [
                bank for bank in self.semantic.bank_maintenance_windows.keys()
                if self.semantic.is_maintenance_window(bank)
            ],
            "available_actions": list(self.procedural.action_templates.keys())
        }
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "working_memory": self.working.to_dict(),
            "episodic_memory": self.episodic.to_dict(),
            "semantic_memory": self.semantic.to_dict(),
            "procedural_memory": self.procedural.to_dict()
        }
