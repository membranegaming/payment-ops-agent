"""
Production-Ready Learner Component.
ML-based pattern extraction with persistent learning and feedback loops.
"""
import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
from collections import defaultdict
import structlog
import uuid
import json
import math

from payment_agent.agent.memory import Action, Incident, LearnedPattern

logger = structlog.get_logger(__name__)


class PatternConfidence:
    """Calculate pattern confidence with Bayesian updating."""
    
    def __init__(self, prior_successes: float = 1, prior_failures: float = 1):
        """
        Initialize with Beta distribution prior.
        Default: uniform prior (1,1)
        """
        self.successes = prior_successes
        self.failures = prior_failures
    
    @property
    def mean(self) -> float:
        """Expected success rate (posterior mean)."""
        return self.successes / (self.successes + self.failures)
    
    @property
    def sample_size(self) -> int:
        """Total observations."""
        return int(self.successes + self.failures - 2)  # Subtract priors
    
    def update(self, success: bool):
        """Update with new observation."""
        if success:
            self.successes += 1
        else:
            self.failures += 1
    
    def confidence_interval(self, z: float = 1.96) -> tuple:
        """
        Calculate Wilson score confidence interval.
        Default z=1.96 for 95% CI.
        """
        n = self.sample_size + 2  # Include priors
        p = self.mean
        
        denominator = 1 + z**2 / n
        center = (p + z**2 / (2*n)) / denominator
        spread = z * math.sqrt(p*(1-p)/n + z**2/(4*n**2)) / denominator
        
        return (max(0, center - spread), min(1, center + spread))
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "successes": self.successes,
            "failures": self.failures,
            "mean": round(self.mean, 4),
            "sample_size": self.sample_size,
            "confidence_interval_95": [round(x, 4) for x in self.confidence_interval()]
        }


class InterventionPattern:
    """Learned intervention pattern with statistical tracking."""
    
    def __init__(
        self,
        pattern_id: str,
        intervention_type: str,
        health_state: str,
        trigger_conditions: Dict[str, Any],
        parameters: Dict[str, Any] = None
    ):
        self.pattern_id = pattern_id
        self.intervention_type = intervention_type
        self.health_state = health_state
        self.trigger_conditions = trigger_conditions
        self.parameters = parameters or {}
        
        self.confidence = PatternConfidence()
        self.created_at = datetime.utcnow()
        self.last_used_at: Optional[datetime] = None
        self.effectiveness_scores: List[float] = []
        
        # Track contexts where this worked/failed
        self.successful_contexts: List[Dict] = []
        self.failed_contexts: List[Dict] = []
    
    def record_outcome(self, success: bool, effectiveness: float, context: Dict = None):
        """Record an outcome for this pattern."""
        self.confidence.update(success)
        self.effectiveness_scores.append(effectiveness)
        self.last_used_at = datetime.utcnow()
        
        if context:
            if success:
                self.successful_contexts.append(context)
                if len(self.successful_contexts) > 20:
                    self.successful_contexts = self.successful_contexts[-20:]
            else:
                self.failed_contexts.append(context)
                if len(self.failed_contexts) > 20:
                    self.failed_contexts = self.failed_contexts[-20:]
    
    @property
    def avg_effectiveness(self) -> float:
        if not self.effectiveness_scores:
            return 0.5
        return sum(self.effectiveness_scores) / len(self.effectiveness_scores)
    
    @property
    def is_reliable(self) -> bool:
        """Pattern is reliable if we have enough data and good success rate."""
        return (
            self.confidence.sample_size >= 5 and
            self.confidence.mean >= 0.6
        )
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "pattern_id": self.pattern_id,
            "intervention_type": self.intervention_type,
            "health_state": self.health_state,
            "trigger_conditions": self.trigger_conditions,
            "parameters": self.parameters,
            "confidence": self.confidence.to_dict(),
            "avg_effectiveness": round(self.avg_effectiveness, 4),
            "created_at": self.created_at.isoformat(),
            "last_used_at": self.last_used_at.isoformat() if self.last_used_at else None,
            "is_reliable": self.is_reliable
        }
    
    def to_learned_pattern(self) -> LearnedPattern:
        """Convert to LearnedPattern for memory storage."""
        return LearnedPattern(
            pattern_id=self.pattern_id,
            pattern_type=f"{self.intervention_type}_{self.health_state}",
            conditions=self.trigger_conditions,
            recommended_actions=[self.intervention_type],
            success_rate=self.confidence.mean,
            sample_size=self.confidence.sample_size,
            last_applied=self.last_used_at,
            metadata={
                "parameters": self.parameters,
                "avg_effectiveness": self.avg_effectiveness,
                "confidence_interval": self.confidence.confidence_interval()
            }
        )


class Learner:
    """
    Production-ready Learning component with ML-based pattern extraction.
    
    Features:
    - Bayesian confidence tracking for patterns
    - Persistent pattern storage
    - Multi-dimensional pattern matching
    - Automatic threshold adjustment
    - Feedback loop for continuous improvement
    """
    
    def __init__(self, config = None, storage = None):
        self.config = config
        self.storage = storage
        
        # Pattern storage
        self.patterns: Dict[str, InterventionPattern] = {}
        self.pattern_counter = 0
        
        # Threshold learning
        self.threshold_observations: Dict[str, List[Dict]] = defaultdict(list)
        
        # Learning session tracking
        self.learning_sessions: List[Dict] = []
    
    async def learn(
        self,
        actions: List[Action],
        incidents: List[Incident] = None,
        effectiveness_data: List[Dict] = None
    ) -> List[LearnedPattern]:
        """
        Learn patterns from actions, incidents, and historical effectiveness.
        
        Returns:
            List of new or updated patterns
        """
        log = logger.bind(
            action_count=len(actions),
            incident_count=len(incidents) if incidents else 0
        )
        log.info("learning_session_started")
        
        patterns = []
        
        # 1. Learn from individual action outcomes
        action_patterns = await self._learn_from_actions(actions)
        patterns.extend(action_patterns)
        
        # 2. Learn from incidents (problem → solution mappings)
        if incidents:
            incident_patterns = await self._learn_from_incidents(incidents)
            patterns.extend(incident_patterns)
        
        # 3. Learn from historical effectiveness data
        if effectiveness_data:
            effectiveness_patterns = await self._learn_from_effectiveness(
                effectiveness_data
            )
            patterns.extend(effectiveness_patterns)
        
        # 4. Discover correlations between actions
        correlation_patterns = await self._discover_correlations(actions)
        patterns.extend(correlation_patterns)
        
        # 5. Update adaptive thresholds
        await self._update_thresholds(actions)
        
        # 6. Persist patterns
        await self._persist_patterns(patterns)
        
        # Track learning session
        session = {
            "timestamp": datetime.utcnow().isoformat(),
            "actions_analyzed": len(actions),
            "patterns_generated": len(patterns),
            "pattern_types": list(set(p.pattern_type for p in patterns))
        }
        self.learning_sessions.append(session)
        
        log.info(
            "learning_session_complete",
            patterns_generated=len(patterns)
        )
        
        return patterns
    
    async def _learn_from_actions(
        self,
        actions: List[Action]
    ) -> List[LearnedPattern]:
        """Learn intervention patterns from action outcomes."""
        patterns = []
        
        # Group by intervention type and health state
        grouped: Dict[tuple, List[Action]] = defaultdict(list)
        
        for action in actions:
            if action.executed_at:  # Only analyze executed actions
                key = (action.intervention_type, action.triggering_health_state)
                grouped[key].append(action)
        
        for (int_type, health_state), group_actions in grouped.items():
            if len(group_actions) < 3:
                continue  # Need sufficient samples
            
            # Calculate success metrics
            successful = [a for a in group_actions if not a.rollback_triggered]
            success_rate = len(successful) / len(group_actions)
            
            # Calculate average effectiveness
            effectiveness_scores = [
                a.actual_impact.get("effectiveness_score", 0.5)
                for a in group_actions
                if a.actual_impact
            ]
            avg_effectiveness = (
                sum(effectiveness_scores) / len(effectiveness_scores)
                if effectiveness_scores else 0.5
            )
            
            # Extract common trigger conditions from successful actions
            trigger_conditions = self._extract_trigger_conditions(successful)
            
            # Extract optimal parameters
            optimal_params = self._extract_optimal_parameters(successful)
            
            # Create or update pattern
            pattern_key = f"{int_type}:{health_state}"
            
            if pattern_key in self.patterns:
                # Update existing pattern
                pattern = self.patterns[pattern_key]
                for action in group_actions:
                    success = not action.rollback_triggered
                    eff = (
                        action.actual_impact.get("effectiveness_score", 0.5)
                        if action.actual_impact else 0.5
                    )
                    pattern.record_outcome(
                        success=success,
                        effectiveness=eff,
                        context={
                            "path": action.target_path,
                            "confidence": action.confidence_score,
                            "timestamp": action.executed_at.isoformat() if action.executed_at else None
                        }
                    )
            else:
                # Create new pattern
                self.pattern_counter += 1
                pattern = InterventionPattern(
                    pattern_id=f"lp_{self.pattern_counter}_{uuid.uuid4().hex[:6]}",
                    intervention_type=int_type,
                    health_state=health_state,
                    trigger_conditions=trigger_conditions,
                    parameters=optimal_params
                )
                
                # Initialize with historical data
                for action in group_actions:
                    success = not action.rollback_triggered
                    eff = (
                        action.actual_impact.get("effectiveness_score", 0.5)
                        if action.actual_impact else 0.5
                    )
                    pattern.record_outcome(success, eff)
                
                self.patterns[pattern_key] = pattern
            
            # Only include reliable patterns
            if pattern.is_reliable:
                patterns.append(pattern.to_learned_pattern())
        
        return patterns
    
    def _extract_trigger_conditions(
        self,
        successful_actions: List[Action]
    ) -> Dict[str, Any]:
        """Extract common trigger conditions from successful actions."""
        if not successful_actions:
            return {}
        
        conditions = {}
        
        # Analyze success rate ranges
        success_rates = [
            a.context.get("success_rate_before")
            for a in successful_actions
            if a.context and a.context.get("success_rate_before")
        ]
        if success_rates:
            conditions["success_rate_range"] = {
                "min": min(success_rates),
                "max": max(success_rates),
                "avg": sum(success_rates) / len(success_rates)
            }
        
        # Analyze latency ranges
        latencies = [
            a.context.get("latency_before")
            for a in successful_actions
            if a.context and a.context.get("latency_before")
        ]
        if latencies:
            conditions["latency_range"] = {
                "min": min(latencies),
                "max": max(latencies),
                "avg": sum(latencies) / len(latencies)
            }
        
        # Analyze confidence levels
        confidences = [a.confidence for a in successful_actions]
        if confidences:
            conditions["min_confidence"] = min(confidences)
        
        return conditions
    
    def _extract_optimal_parameters(
        self,
        successful_actions: List[Action]
    ) -> Dict[str, Any]:
        """Extract optimal parameters from successful actions."""
        if not successful_actions:
            return {}
        
        params = {}
        
        # Collect all parameter values
        param_values: Dict[str, List] = defaultdict(list)
        
        for action in successful_actions:
            if action.parameters:
                for key, value in action.parameters.items():
                    if isinstance(value, (int, float)):
                        param_values[key].append(value)
        
        # Calculate optimal (median) for each parameter
        for key, values in param_values.items():
            if values:
                sorted_vals = sorted(values)
                median_idx = len(sorted_vals) // 2
                params[key] = sorted_vals[median_idx]
        
        return params
    
    async def _learn_from_incidents(
        self,
        incidents: List[Incident]
    ) -> List[LearnedPattern]:
        """Learn problem → solution mappings from incidents."""
        patterns = []
        
        # Group by health state (problem type)
        by_state: Dict[str, List[Incident]] = defaultdict(list)
        
        for incident in incidents:
            if incident.resolved_at:  # Only resolved incidents
                by_state[incident.health_state].append(incident)
        
        for health_state, state_incidents in by_state.items():
            if len(state_incidents) < 2:
                continue
            
            # Find most effective resolution actions
            resolutions: Dict[str, List[float]] = defaultdict(list)
            
            for incident in state_incidents:
                if incident.resolution_actions:
                    for action_type in incident.resolution_actions:
                        # Calculate resolution time as effectiveness proxy
                        if incident.detected_at and incident.resolved_at:
                            resolution_time = (
                                incident.resolved_at - incident.detected_at
                            ).total_seconds()
                            # Normalize: faster is better (0-1)
                            effectiveness = max(0, 1 - resolution_time / 3600)
                            resolutions[action_type].append(effectiveness)
            
            # Create pattern for best resolution action
            if resolutions:
                best_action = max(
                    resolutions.keys(),
                    key=lambda k: sum(resolutions[k]) / len(resolutions[k])
                )
                
                self.pattern_counter += 1
                pattern = LearnedPattern(
                    pattern_id=f"ip_{self.pattern_counter}_{uuid.uuid4().hex[:6]}",
                    pattern_type=f"incident_resolution_{health_state}",
                    conditions={"health_state": health_state},
                    recommended_actions=[best_action],
                    success_rate=sum(resolutions[best_action]) / len(resolutions[best_action]),
                    sample_size=len(resolutions[best_action]),
                    metadata={"source": "incident_learning"}
                )
                patterns.append(pattern)
        
        return patterns
    
    async def _learn_from_effectiveness(
        self,
        effectiveness_data: List[Dict]
    ) -> List[LearnedPattern]:
        """Learn from historical effectiveness reports."""
        patterns = []
        
        for record in effectiveness_data:
            int_type = record.get("intervention_type")
            success_rate = record.get("success_rate", 0)
            sample_size = record.get("sample_size", 0)
            
            if not int_type or sample_size < 5:
                continue
            
            # Only create patterns for effective interventions
            if success_rate >= 0.6:
                self.pattern_counter += 1
                pattern = LearnedPattern(
                    pattern_id=f"ep_{self.pattern_counter}_{uuid.uuid4().hex[:6]}",
                    pattern_type=f"effective_{int_type}",
                    conditions=record.get("conditions", {}),
                    recommended_actions=[int_type],
                    success_rate=success_rate,
                    sample_size=sample_size,
                    metadata={
                        "source": "effectiveness_report",
                        "avg_resolution_time": record.get("avg_resolution_time")
                    }
                )
                patterns.append(pattern)
        
        return patterns
    
    async def _discover_correlations(
        self,
        actions: List[Action]
    ) -> List[LearnedPattern]:
        """Discover correlations between sequential actions."""
        patterns = []
        
        if len(actions) < 5:
            return patterns
        
        # Sort by execution time
        sorted_actions = sorted(
            [a for a in actions if a.executed_at],
            key=lambda a: a.executed_at
        )
        
        # Look for sequences where second action succeeds after first
        sequence_success: Dict[tuple, int] = defaultdict(int)
        sequence_total: Dict[tuple, int] = defaultdict(int)
        
        for i in range(len(sorted_actions) - 1):
            first = sorted_actions[i]
            second = sorted_actions[i + 1]
            
            # Check if related (same path or health state)
            if first.target_path == second.target_path:
                key = (first.intervention_type, second.intervention_type)
                sequence_total[key] += 1
                
                if not second.rollback_triggered:
                    sequence_success[key] += 1
        
        # Create patterns for successful sequences
        for seq, total in sequence_total.items():
            if total >= 3:  # Need enough samples
                success_rate = sequence_success[seq] / total
                
                if success_rate >= 0.7:
                    self.pattern_counter += 1
                    pattern = LearnedPattern(
                        pattern_id=f"sp_{self.pattern_counter}_{uuid.uuid4().hex[:6]}",
                        pattern_type=f"sequence_{seq[0]}_then_{seq[1]}",
                        conditions={"prior_action": seq[0]},
                        recommended_actions=[seq[1]],
                        success_rate=success_rate,
                        sample_size=total,
                        metadata={"pattern_type": "sequence_correlation"}
                    )
                    patterns.append(pattern)
        
        return patterns
    
    async def _update_thresholds(self, actions: List[Action]):
        """Update adaptive thresholds based on action data."""
        for action in actions:
            if not action.context or not action.actual_impact:
                continue
            
            path_id = action.target_path
            
            # Record observation
            observation = {
                "success_rate_before": action.context.get("success_rate_before"),
                "action_successful": not action.rollback_triggered,
                "timestamp": datetime.utcnow().isoformat()
            }
            
            self.threshold_observations[path_id].append(observation)
            
            # Keep bounded
            if len(self.threshold_observations[path_id]) > 100:
                self.threshold_observations[path_id] = \
                    self.threshold_observations[path_id][-100:]
        
        # Calculate and update thresholds if we have storage
        if self.storage:
            for path_id, observations in self.threshold_observations.items():
                if len(observations) < 10:
                    continue
                
                # Find success rate threshold that best predicts action success
                success_rates = [
                    o["success_rate_before"]
                    for o in observations
                    if o["success_rate_before"] is not None
                ]
                
                if success_rates:
                    # Simple heuristic: actions are needed when success rate is low
                    avg_sr = sum(success_rates) / len(success_rates)
                    std_sr = (
                        sum((x - avg_sr)**2 for x in success_rates) / len(success_rates)
                    ) ** 0.5
                    
                    # Threshold = avg - 1 std deviation
                    threshold = avg_sr - std_sr
                    
                    try:
                        await self.storage.update_threshold(
                            path_id=path_id,
                            metric_type="success_rate",
                            baseline=avg_sr,
                            threshold=threshold,
                            sample_count=len(observations)
                        )
                    except Exception as e:
                        logger.warning(
                            "threshold_update_failed",
                            path_id=path_id,
                            error=str(e)
                        )
    
    async def _persist_patterns(self, patterns: List[LearnedPattern]):
        """Persist patterns to storage."""
        if not self.storage:
            return
        
        for pattern in patterns:
            try:
                await self.storage.save_pattern({
                    "pattern_id": pattern.pattern_id,
                    "pattern_type": pattern.pattern_type,
                    "trigger_conditions": pattern.conditions,
                    "recommended_actions": pattern.recommended_actions,
                    "success_rate": pattern.success_rate,
                    "sample_size": pattern.sample_size,
                    "metadata": pattern.metadata
                })
            except Exception as e:
                logger.warning(
                    "pattern_persist_failed",
                    pattern_id=pattern.pattern_id,
                    error=str(e)
                )
    
    def get_pattern_for_situation(
        self,
        health_state: str,
        context: Dict[str, Any]
    ) -> Optional[InterventionPattern]:
        """Get best matching pattern for a situation."""
        matching = []
        
        for pattern in self.patterns.values():
            if pattern.health_state == health_state and pattern.is_reliable:
                # Score based on how well context matches trigger conditions
                score = self._match_score(pattern.trigger_conditions, context)
                if score > 0:
                    matching.append((pattern, score))
        
        if not matching:
            return None
        
        # Return highest scoring pattern
        matching.sort(key=lambda x: (x[1], x[0].confidence.mean), reverse=True)
        return matching[0][0]
    
    def _match_score(
        self,
        conditions: Dict[str, Any],
        context: Dict[str, Any]
    ) -> float:
        """Calculate match score between conditions and context."""
        if not conditions:
            return 0.5  # No conditions = partial match
        
        matches = 0
        total = 0
        
        for key, expected in conditions.items():
            total += 1
            actual = context.get(key)
            
            if actual is None:
                continue
            
            if isinstance(expected, dict):
                # Range check
                if "min" in expected and "max" in expected:
                    if expected["min"] <= actual <= expected["max"]:
                        matches += 1
            elif actual == expected:
                matches += 1
        
        return matches / total if total > 0 else 0
    
    def provide_feedback(
        self,
        pattern_id: str,
        success: bool,
        effectiveness: float,
        context: Dict = None
    ):
        """Provide feedback on pattern usage."""
        for pattern in self.patterns.values():
            if pattern.pattern_id == pattern_id:
                pattern.record_outcome(success, effectiveness, context)
                logger.debug(
                    "pattern_feedback_recorded",
                    pattern_id=pattern_id,
                    success=success
                )
                return
    
    def get_all_patterns(self) -> List[Dict[str, Any]]:
        """Get all patterns with their statistics."""
        return [p.to_dict() for p in self.patterns.values()]
    
    def get_reliable_patterns(self) -> List[Dict[str, Any]]:
        """Get only reliable patterns."""
        return [
            p.to_dict() 
            for p in self.patterns.values() 
            if p.is_reliable
        ]
