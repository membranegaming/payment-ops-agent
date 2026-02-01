"""
Rollback Manager Module.
Manages automatic and manual rollback of agent actions.
"""
from datetime import datetime
from typing import Dict, List, Optional, Any, Callable
from dataclasses import dataclass, field
import logging

from payment_agent.agent.memory import Action

logger = logging.getLogger(__name__)


@dataclass
class RollbackRecord:
    """Record of a rollback operation."""
    rollback_id: str
    action_id: str
    intervention_type: str
    target_paths: List[str]
    rollback_at: datetime = field(default_factory=datetime.utcnow)
    trigger: str = "automatic"  # automatic | manual | safety
    reason: str = ""
    success: bool = True
    pre_rollback_state: Dict[str, Any] = field(default_factory=dict)
    post_rollback_state: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "rollback_id": self.rollback_id,
            "action_id": self.action_id,
            "intervention_type": self.intervention_type,
            "target_paths": self.target_paths,
            "rollback_at": self.rollback_at.isoformat(),
            "trigger": self.trigger,
            "reason": self.reason,
            "success": self.success
        }


class RollbackManager:
    """
    Manages rollback operations for agent actions.
    
    Features:
    - Automatic rollback on degradation
    - Manual rollback by operators
    - State restoration
    - Rollback history tracking
    """
    
    # Rollback handlers for each intervention type
    ROLLBACK_HANDLERS = {
        "circuit_breaker": "rollback_circuit_breaker",
        "route_change": "rollback_route_change",
        "disable_retries": "rollback_disable_retries",
        "load_balance": "rollback_load_balance",
        "exponential_backoff": "rollback_backoff",
        "throttle_adjustment": "rollback_throttle",
    }
    
    def __init__(self, actor=None):
        self.actor = actor  # Reference to Actor for executing rollbacks
        self.rollback_counter = 0
        self.rollback_history: List[RollbackRecord] = []
        
        # State snapshots before actions
        self.pre_action_states: Dict[str, Dict[str, Any]] = {}
    
    def capture_pre_action_state(
        self, 
        action: Action,
        current_state: Dict[str, Any] = None
    ):
        """Capture state before action for potential rollback."""
        self.pre_action_states[action.action_id] = {
            "action": action,
            "captured_at": datetime.utcnow().isoformat(),
            "state": current_state or {}
        }
        logger.debug(f"Pre-action state captured for {action.action_id}")
    
    async def rollback(
        self, 
        action: Action,
        trigger: str = "automatic",
        reason: str = ""
    ) -> RollbackRecord:
        """
        Rollback an action.
        
        Args:
            action: The action to rollback
            trigger: What triggered the rollback
            reason: Human-readable reason
            
        Returns:
            RollbackRecord with result
        """
        self.rollback_counter += 1
        
        logger.info(
            f"Rolling back action {action.action_id}: {action.intervention_type} "
            f"trigger={trigger} reason={reason}"
        )
        
        # Get pre-action state if available
        pre_state = self.pre_action_states.get(action.action_id, {}).get("state", {})
        
        # Perform rollback
        success = True
        post_state = {}
        
        try:
            if self.actor:
                result = await self.actor.rollback(action)
                success = result.get("success", True)
                post_state = result
            else:
                # Simulated rollback
                logger.info(f"[SIMULATED] Rollback for {action.action_id}")
        except Exception as e:
            logger.error(f"Rollback failed: {e}")
            success = False
        
        # Create record
        record = RollbackRecord(
            rollback_id=f"rb_{self.rollback_counter}",
            action_id=action.action_id,
            intervention_type=action.intervention_type,
            target_paths=action.target_path_ids,
            trigger=trigger,
            reason=reason,
            success=success,
            pre_rollback_state=pre_state,
            post_rollback_state=post_state
        )
        
        self.rollback_history.append(record)
        
        # Clean up pre-action state
        self.pre_action_states.pop(action.action_id, None)
        
        # Update action
        action.rollback_triggered = True
        action.rollback_reason = reason
        action.rollback_at = datetime.utcnow()
        
        logger.info(f"Rollback {'succeeded' if success else 'failed'}: {record.rollback_id}")
        
        return record
    
    async def rollback_by_id(
        self, 
        action_id: str,
        trigger: str = "manual",
        reason: str = ""
    ) -> Optional[RollbackRecord]:
        """Rollback by action ID (requires pre-captured state)."""
        if action_id not in self.pre_action_states:
            logger.warning(f"No pre-action state found for {action_id}")
            return None
        
        action = self.pre_action_states[action_id].get("action")
        if not action:
            return None
        
        return await self.rollback(action, trigger, reason)
    
    def should_auto_rollback(
        self, 
        action: Action,
        evaluation: Dict[str, Any]
    ) -> tuple:
        """
        Determine if automatic rollback should be triggered.
        
        Args:
            action: The executed action
            evaluation: Evaluation results
            
        Returns:
            Tuple of (should_rollback, reason)
        """
        # Check explicit rollback flag from evaluator
        if evaluation.get("should_rollback", False):
            return True, evaluation.get("reason", "Evaluator triggered rollback")
        
        # Check for degradation
        if evaluation.get("outcome") == "degraded":
            return True, f"Degradation detected: {evaluation.get('reason', 'metrics worsened')}"
        
        # Check for severe metric drops
        for deg in evaluation.get("degradations", []):
            sr_change = deg.get("success_rate_change", 0)
            if sr_change <= -0.10:  # More than 10% drop
                return True, f"Severe success rate drop on {deg.get('path_id')}"
            
            latency_change = deg.get("latency_change_pct", 0)
            if latency_change >= 50:  # More than 50% latency increase
                return True, f"Severe latency increase on {deg.get('path_id')}"
        
        return False, ""
    
    def get_rollback_history(self, limit: int = 50) -> List[Dict]:
        """Get recent rollback history."""
        return [r.to_dict() for r in self.rollback_history[-limit:]]
    
    def get_stats(self) -> Dict[str, Any]:
        """Get rollback statistics."""
        total = len(self.rollback_history)
        successful = sum(1 for r in self.rollback_history if r.success)
        
        by_trigger = {}
        for r in self.rollback_history:
            by_trigger[r.trigger] = by_trigger.get(r.trigger, 0) + 1
        
        return {
            "total_rollbacks": total,
            "successful_rollbacks": successful,
            "success_rate": successful / total if total > 0 else 1.0,
            "by_trigger": by_trigger,
            "pending_states": len(self.pre_action_states)
        }
