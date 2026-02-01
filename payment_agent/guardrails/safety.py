"""
Safety Guard Module.
Enforces operational safety constraints on agent actions.
"""
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, field
import logging

from payment_agent.agent.memory import Action
from payment_agent.agent.config import SafetyConstraints

logger = logging.getLogger(__name__)


@dataclass
class SafetyViolation:
    """Record of a safety constraint violation."""
    violation_id: str
    timestamp: datetime
    constraint_name: str
    action_id: str
    action_type: str
    attempted_value: Any
    limit_value: Any
    message: str
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "violation_id": self.violation_id,
            "timestamp": self.timestamp.isoformat(),
            "constraint_name": self.constraint_name,
            "action_type": self.action_type,
            "message": self.message
        }


class SafetyGuard:
    """
    Multi-level safety guardrails for agent actions.
    
    Enforces:
    - Maximum traffic redirect percentages
    - Minimum confidence thresholds
    - Rate limits on actions
    - Blocked action lists
    - Approval requirements
    """
    
    def __init__(self, constraints: SafetyConstraints = None):
        self.constraints = constraints or SafetyConstraints()
        self.violation_counter = 0
        self.violations: List[SafetyViolation] = []
        
        # Rate limiting state
        self.action_timestamps: List[datetime] = []
        self.high_risk_action_timestamps: List[datetime] = []
    
    def validate_action(self, action: Action) -> Tuple[bool, Optional[str]]:
        """
        Validate an action against safety constraints.
        
        Args:
            action: The action to validate
            
        Returns:
            Tuple of (is_valid, error_message)
        """
        # Check blocked actions
        if action.intervention_type in self.constraints.blocked_auto_actions:
            self._record_violation(
                "blocked_action",
                action,
                action.intervention_type,
                "blocked",
                f"Action type '{action.intervention_type}' is permanently blocked"
            )
            return False, f"Action type '{action.intervention_type}' is blocked"
        
        # Check minimum confidence
        if action.confidence_score < self.constraints.min_confidence_for_action:
            self._record_violation(
                "low_confidence",
                action,
                action.confidence_score,
                self.constraints.min_confidence_for_action,
                f"Confidence {action.confidence_score:.2f} below minimum"
            )
            return False, f"Confidence {action.confidence_score:.2f} below threshold"
        
        # Check rate limits
        if not self._check_rate_limits(action):
            return False, "Rate limit exceeded"
        
        # Check parameter limits
        param_error = self._validate_parameters(action)
        if param_error:
            return False, param_error
        
        return True, None
    
    def requires_approval(self, action: Action) -> bool:
        """Check if action requires human approval."""
        # Always require approval for high risk
        if action.risk_level in ["HIGH", "CRITICAL"]:
            return True
        
        # Check approval required list
        if action.intervention_type in self.constraints.approval_required_actions:
            return True
        
        # Check confidence threshold for auto-execution
        if action.confidence_score < self.constraints.min_confidence_for_auto_action:
            return True
        
        # Check traffic redirect percentage
        if action.intervention_type == "route_change":
            pct = action.parameters.get("percentage", 0)
            if pct > self.constraints.max_auto_traffic_redirect_pct:
                return True
        
        # Check circuit breaker duration
        if action.intervention_type == "circuit_breaker":
            duration = action.parameters.get("duration_seconds", 0)
            if duration > self.constraints.max_auto_circuit_breaker_duration_sec:
                return True
        
        return False
    
    def can_auto_execute(self, action: Action) -> Tuple[bool, str]:
        """
        Check if action can be auto-executed without approval.
        
        Returns:
            Tuple of (can_auto_execute, reason)
        """
        # First validate
        valid, error = self.validate_action(action)
        if not valid:
            return False, error
        
        # Check if approval required
        if self.requires_approval(action):
            return False, "Requires human approval"
        
        return True, "Safe for auto-execution"
    
    def _check_rate_limits(self, action: Action) -> bool:
        """Check rate limits."""
        now = datetime.utcnow()
        
        # Clean old timestamps
        one_minute_ago = now - timedelta(minutes=1)
        one_hour_ago = now - timedelta(hours=1)
        
        self.action_timestamps = [
            t for t in self.action_timestamps if t > one_minute_ago
        ]
        self.high_risk_action_timestamps = [
            t for t in self.high_risk_action_timestamps if t > one_hour_ago
        ]
        
        # Check per-minute limit
        if len(self.action_timestamps) >= self.constraints.max_actions_per_minute:
            self._record_violation(
                "rate_limit_minute",
                action,
                len(self.action_timestamps),
                self.constraints.max_actions_per_minute,
                "Actions per minute limit exceeded"
            )
            return False
        
        # Check high-risk hourly limit
        if action.risk_level in ["HIGH", "CRITICAL"]:
            if len(self.high_risk_action_timestamps) >= self.constraints.max_high_risk_actions_per_hour:
                self._record_violation(
                    "rate_limit_high_risk",
                    action,
                    len(self.high_risk_action_timestamps),
                    self.constraints.max_high_risk_actions_per_hour,
                    "High-risk actions per hour limit exceeded"
                )
                return False
        
        # Record this action
        self.action_timestamps.append(now)
        if action.risk_level in ["HIGH", "CRITICAL"]:
            self.high_risk_action_timestamps.append(now)
        
        return True
    
    def _validate_parameters(self, action: Action) -> Optional[str]:
        """Validate action parameters against limits."""
        params = action.parameters
        
        if action.intervention_type == "route_change":
            pct = params.get("percentage", 0)
            if pct > self.constraints.max_traffic_redirect_pct:
                return f"Traffic redirect {pct}% exceeds maximum {self.constraints.max_traffic_redirect_pct}%"
        
        if action.intervention_type == "retry_adjustment":
            new_count = params.get("retry_count", 0)
            if not (self.constraints.min_retry_count <= new_count <= self.constraints.max_retry_count):
                return f"Retry count {new_count} outside allowed range"
        
        if action.intervention_type == "circuit_breaker":
            duration = params.get("duration_seconds", 0)
            if duration > self.constraints.max_circuit_breaker_duration_sec:
                return f"Circuit breaker duration {duration}s exceeds maximum"
        
        return None
    
    def _record_violation(
        self,
        constraint_name: str,
        action: Action,
        attempted: Any,
        limit: Any,
        message: str
    ):
        """Record a safety violation."""
        self.violation_counter += 1
        
        violation = SafetyViolation(
            violation_id=f"vio_{self.violation_counter}",
            timestamp=datetime.utcnow(),
            constraint_name=constraint_name,
            action_id=action.action_id,
            action_type=action.intervention_type,
            attempted_value=attempted,
            limit_value=limit,
            message=message
        )
        
        self.violations.append(violation)
        
        # Keep bounded
        if len(self.violations) > 100:
            self.violations = self.violations[-100:]
        
        logger.warning(f"Safety violation: {message}")
    
    def get_recent_violations(self, count: int = 10) -> List[Dict]:
        """Get recent safety violations."""
        return [v.to_dict() for v in self.violations[-count:]]
    
    def get_stats(self) -> Dict[str, Any]:
        """Get safety statistics."""
        return {
            "total_violations": self.violation_counter,
            "recent_actions_per_minute": len(self.action_timestamps),
            "recent_high_risk_actions_per_hour": len(self.high_risk_action_timestamps),
            "constraints": {
                "max_actions_per_minute": self.constraints.max_actions_per_minute,
                "max_high_risk_per_hour": self.constraints.max_high_risk_actions_per_hour,
                "min_confidence": self.constraints.min_confidence_for_action,
                "min_auto_confidence": self.constraints.min_confidence_for_auto_action
            }
        }
