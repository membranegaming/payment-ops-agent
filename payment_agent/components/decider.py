"""
Decider Component.
Selects optimal interventions based on hypotheses.
"""
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
import logging

from payment_agent.agent.memory import Hypothesis, Action
from payment_agent.agent.state_machine import RiskLevel

logger = logging.getLogger(__name__)


class Decider:
    """
    Decision component - selects interventions based on hypotheses.
    
    Responsibilities:
    - Match hypotheses to action templates
    - Evaluate trade-offs (success rate vs latency vs cost)
    - Determine risk level and approval requirements
    - Create action objects with parameters
    """
    
    # Risk levels for different intervention types
    INTERVENTION_RISK = {
        "alert_only": "LOW",
        "disable_retries": "LOW",
        "exponential_backoff": "LOW",
        "throttle_adjustment": "LOW",
        "circuit_breaker": "MEDIUM",
        "load_balance": "MEDIUM",
        "enable_fallback": "MEDIUM",
        "route_change": "HIGH",
        "block_bin": "HIGH",
    }
    
    # Minimum confidence required for each risk level
    CONFIDENCE_THRESHOLDS = {
        "LOW": 0.60,
        "MEDIUM": 0.70,
        "HIGH": 0.80,
        "CRITICAL": 0.90,
    }
    
    # Default TTL for actions (seconds)
    ACTION_TTL = {
        "circuit_breaker": 300,      # 5 minutes
        "disable_retries": 600,      # 10 minutes
        "route_change": 900,         # 15 minutes
        "load_balance": 600,
        "exponential_backoff": 1800, # 30 minutes
        "alert_only": 3600,          # 1 hour
    }
    
    def __init__(self, config=None):
        self.config = config
        self.action_counter = 0
        
        # From config or defaults
        self.min_confidence = 0.70
        self.min_auto_confidence = 0.85
        
        if config:
            self.min_confidence = config.safety.min_confidence_for_action
            self.min_auto_confidence = config.safety.min_confidence_for_auto_action
    
    async def decide(
        self,
        hypothesis: Hypothesis,
        available_actions: List[Dict[str, Any]],
        learned_patterns: List[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Decide on an intervention based on hypothesis.
        
        Args:
            hypothesis: The hypothesis to act on
            available_actions: Available action templates from procedural memory
            learned_patterns: Optional list of successful patterns from storage
            
        Returns:
            Decision dict with action and approval requirement, or None
        """
        learned_patterns = learned_patterns or []
        
        if hypothesis.confidence < self.min_confidence:
            logger.info(
                f"Hypothesis {hypothesis.hypothesis_id} confidence {hypothesis.confidence:.2f} "
                f"below threshold {self.min_confidence}"
            )
            return None
        
        # Score each available action
        scored_actions = []
        for template in available_actions:
            score = self._score_action(template, hypothesis)
            scored_actions.append((score, template))
        
        # Sort by score
        scored_actions.sort(key=lambda x: x[0], reverse=True)
        
        if not scored_actions:
            logger.info(f"No suitable actions for hypothesis {hypothesis.hypothesis_id}")
            return None
        
        # Select best action
        best_score, best_template = scored_actions[0]
        
        if best_score < 0.3:  # Minimum action score threshold
            logger.info(f"Best action score {best_score:.2f} too low, defaulting to alert")
            best_template = {
                "intervention_type": "alert_only",
                "risk_level": "LOW",
                "parameters": {}
            }
        
        # Create action
        action = self._create_action(best_template, hypothesis)
        
        # Determine if approval is required
        requires_approval = self._requires_approval(action, hypothesis)
        
        logger.info(
            f"Decision: {action.intervention_type} for {hypothesis.health_state.value}, "
            f"requires_approval={requires_approval}"
        )
        
        return {
            "action": action,
            "requires_approval": requires_approval,
            "decision_score": best_score,
            "alternatives": [
                {"type": t["intervention_type"], "score": s}
                for s, t in scored_actions[1:3]
            ]
        }
    
    def _score_action(self, template: Dict[str, Any], hypothesis: Hypothesis) -> float:
        """Score an action based on fit with hypothesis."""
        score = 0.5  # Base score
        
        intervention_type = template.get("intervention_type", "")
        risk_level = template.get("risk_level", "LOW")
        
        # 1. Check if action is recommended
        if intervention_type in hypothesis.recommended_actions:
            score += 0.3
        
        # 2. Risk vs confidence trade-off
        risk_penalty = {
            "LOW": 0.0,
            "MEDIUM": 0.1,
            "HIGH": 0.2,
            "CRITICAL": 0.3
        }.get(risk_level, 0.1)
        
        confidence_bonus = hypothesis.confidence * 0.2
        score += confidence_bonus - risk_penalty
        
        # 3. Priority bonus
        priority = template.get("priority", 5)
        score += (10 - priority) * 0.02
        
        # 4. Health state specific bonuses
        if hypothesis.health_state.value == "STATE_RETRY_STORM":
            if intervention_type in ["disable_retries", "exponential_backoff"]:
                score += 0.2
        elif hypothesis.health_state.value == "STATE_PSP_OUTAGE":
            if intervention_type in ["circuit_breaker", "route_change"]:
                score += 0.2
        elif hypothesis.health_state.value == "STATE_LATENCY_SPIKE":
            if intervention_type == "circuit_breaker":
                score += 0.15
        
        return min(1.0, max(0.0, score))
    
    def _create_action(self, template: Dict[str, Any], hypothesis: Hypothesis) -> Action:
        """Create an Action object from template and hypothesis."""
        self.action_counter += 1
        
        intervention_type = template.get("intervention_type", "alert_only")
        risk_level = template.get("risk_level", self.INTERVENTION_RISK.get(intervention_type, "LOW"))
        ttl = self.ACTION_TTL.get(intervention_type, 600)
        
        # Use first affected path as primary target
        target_path = hypothesis.affected_paths[0] if hypothesis.affected_paths else ""
        
        return Action(
            action_id=f"act_{self.action_counter}_{uuid.uuid4().hex[:6]}",
            created_at=datetime.utcnow(),
            intervention_type=intervention_type,
            target_path_ids=hypothesis.affected_paths,
            target_path=target_path,
            parameters=template.get("parameters", {}),
            risk_level=risk_level,
            approval_status="pending",
            hypothesis_id=hypothesis.hypothesis_id,
            confidence_score=hypothesis.confidence,
            expected_impact={
                "success_rate_improvement": self._estimate_improvement(intervention_type),
                "latency_reduction_pct": self._estimate_latency_reduction(intervention_type),
                "affected_paths_count": len(hypothesis.affected_paths)
            },
            ttl_seconds=ttl,
            expires_at=datetime.utcnow() + timedelta(seconds=ttl)
        )
    
    def _requires_approval(self, action: Action, hypothesis: Hypothesis) -> bool:
        """Determine if action requires human approval."""
        # High risk always requires approval
        if action.risk_level in ["HIGH", "CRITICAL"]:
            return True
        
        # Low confidence requires approval for non-alert actions
        if hypothesis.confidence < self.min_auto_confidence:
            if action.intervention_type != "alert_only":
                return True
        
        # Multiple paths affected
        if len(action.target_path_ids) >= 5:
            return True
        
        return False
    
    def _estimate_improvement(self, intervention_type: str) -> float:
        """Estimate expected success rate improvement."""
        estimates = {
            "circuit_breaker": 0.15,
            "route_change": 0.20,
            "disable_retries": 0.10,
            "load_balance": 0.12,
            "exponential_backoff": 0.08,
            "alert_only": 0.0,
        }
        return estimates.get(intervention_type, 0.05)
    
    def _estimate_latency_reduction(self, intervention_type: str) -> float:
        """Estimate expected latency reduction percentage."""
        estimates = {
            "circuit_breaker": 30,
            "route_change": 25,
            "load_balance": 20,
            "disable_retries": 5,
            "alert_only": 0,
        }
        return estimates.get(intervention_type, 0)
