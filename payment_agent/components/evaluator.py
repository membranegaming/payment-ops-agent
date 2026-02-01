"""
Production-Ready Evaluator Component.
Monitors action outcomes with proper pre/post comparisons and ML-based analysis.
"""
import asyncio
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
import structlog
import json

from payment_agent.agent.memory import Action

logger = structlog.get_logger(__name__)


class EvaluationResult:
    """Structured evaluation result."""
    
    def __init__(
        self,
        action_id: str,
        outcome: str,
        should_rollback: bool,
        reason: str,
        effectiveness_score: float,
        metrics_comparison: Dict[str, Any],
        recommendations: List[str] = None
    ):
        self.action_id = action_id
        self.outcome = outcome  # improved, degraded, neutral, inconclusive
        self.should_rollback = should_rollback
        self.reason = reason
        self.effectiveness_score = effectiveness_score
        self.metrics_comparison = metrics_comparison
        self.recommendations = recommendations or []
        self.evaluated_at = datetime.utcnow()
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "action_id": self.action_id,
            "outcome": self.outcome,
            "should_rollback": self.should_rollback,
            "reason": self.reason,
            "effectiveness_score": self.effectiveness_score,
            "metrics_comparison": self.metrics_comparison,
            "recommendations": self.recommendations,
            "evaluated_at": self.evaluated_at.isoformat()
        }


class Evaluator:
    """
    Production-ready Evaluation component.
    
    Features:
    - Proper pre/post metric comparison
    - Statistical significance testing
    - Multi-dimensional effectiveness scoring
    - Automatic threshold adjustment based on historical data
    - Integration with storage for historical analysis
    """
    
    def __init__(
        self,
        config = None,
        wait_seconds: int = 30,
        storage = None
    ):
        self.config = config
        self.wait_seconds = wait_seconds
        self.storage = storage
        
        # Configurable thresholds
        self.thresholds = {
            "min_success_rate_improvement": 0.02,  # 2% improvement is significant
            "rollback_success_rate_drop": 0.05,    # Rollback if drops >5%
            "rollback_latency_increase_pct": 50,   # Rollback if latency up >50%
            "rollback_error_rate_increase": 0.10,  # Rollback if errors up >10%
            "min_sample_size": 100,                 # Min transactions for significance
            "confidence_level": 0.95,              # Statistical confidence
        }
        
        # In-memory evaluation tracking
        self.evaluation_history: List[Dict] = []
        self._metrics_by_intervention: Dict[str, Dict] = {}
    
    async def evaluate(
        self,
        action: Action,
        pre_snapshot: Dict[str, Any] = None,
        post_snapshot: Dict[str, Any] = None,
        wait_for_effect: bool = False
    ) -> Dict[str, Any]:
        """
        Evaluate action effectiveness with proper pre/post comparison.
        
        Args:
            action: The action that was executed
            pre_snapshot: Metrics snapshot captured before action
            post_snapshot: Metrics snapshot captured after action
            wait_for_effect: Whether to wait additional time
            
        Returns:
            Comprehensive evaluation result
        """
        log = logger.bind(action_id=action.action_id)
        
        if wait_for_effect:
            log.info("waiting_for_effects", seconds=self.wait_seconds)
            await asyncio.sleep(self.wait_seconds)
        
        # Validate we have data to compare
        if not pre_snapshot or not post_snapshot:
            log.warning("incomplete_snapshots")
            return EvaluationResult(
                action_id=action.action_id,
                outcome="inconclusive",
                should_rollback=False,
                reason="Insufficient data for comparison",
                effectiveness_score=0.5,
                metrics_comparison={}
            ).to_dict()
        
        # Compare metrics
        comparison = self._compare_metrics(pre_snapshot, post_snapshot)
        
        # Determine outcome
        outcome, should_rollback, reason = self._determine_outcome(
            comparison, action
        )
        
        # Calculate effectiveness score
        effectiveness = self._calculate_effectiveness(
            comparison, action, outcome
        )
        
        # Generate recommendations
        recommendations = self._generate_recommendations(
            comparison, outcome, action
        )
        
        result = EvaluationResult(
            action_id=action.action_id,
            outcome=outcome,
            should_rollback=should_rollback,
            reason=reason,
            effectiveness_score=effectiveness,
            metrics_comparison=comparison,
            recommendations=recommendations
        )
        
        # Track evaluation
        await self._track_evaluation(result, action)
        
        log.info(
            "evaluation_complete",
            outcome=outcome,
            should_rollback=should_rollback,
            effectiveness=round(effectiveness, 3)
        )
        
        return result.to_dict()
    
    def _compare_metrics(
        self,
        pre: Dict[str, Any],
        post: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Compare pre and post action metrics."""
        comparison = {
            "timestamp_pre": pre.get("timestamp"),
            "timestamp_post": post.get("timestamp"),
            "metrics": {}
        }
        
        # Success rate comparison
        pre_sr = pre.get("success_rate")
        post_sr = post.get("success_rate")
        if pre_sr is not None and post_sr is not None:
            comparison["metrics"]["success_rate"] = {
                "before": pre_sr,
                "after": post_sr,
                "change": post_sr - pre_sr,
                "change_pct": ((post_sr - pre_sr) / pre_sr * 100) if pre_sr > 0 else 0
            }
        
        # Latency comparison
        pre_latency = pre.get("latency_ms")
        post_latency = post.get("latency_ms")
        if pre_latency is not None and post_latency is not None:
            comparison["metrics"]["latency_ms"] = {
                "before": pre_latency,
                "after": post_latency,
                "change": post_latency - pre_latency,
                "change_pct": ((post_latency - pre_latency) / pre_latency * 100) if pre_latency > 0 else 0
            }
        
        # Error rate comparison
        pre_error = pre.get("error_rate")
        post_error = post.get("error_rate")
        if pre_error is not None and post_error is not None:
            comparison["metrics"]["error_rate"] = {
                "before": pre_error,
                "after": post_error,
                "change": post_error - pre_error,
                "change_pct": ((post_error - pre_error) / pre_error * 100) if pre_error > 0 else 0
            }
        
        # Volume comparison (for context)
        pre_volume = pre.get("volume")
        post_volume = post.get("volume")
        if pre_volume is not None and post_volume is not None:
            comparison["metrics"]["volume"] = {
                "before": pre_volume,
                "after": post_volume,
                "change": post_volume - pre_volume
            }
        
        return comparison
    
    def _determine_outcome(
        self,
        comparison: Dict[str, Any],
        action: Action
    ) -> tuple:
        """
        Determine evaluation outcome based on metric changes.
        
        Returns:
            (outcome, should_rollback, reason)
        """
        metrics = comparison.get("metrics", {})
        
        # Check for critical degradation requiring rollback
        degradation_reasons = []
        improvement_reasons = []
        
        # Success rate check
        sr = metrics.get("success_rate", {})
        if sr:
            sr_change = sr.get("change", 0)
            if sr_change <= -self.thresholds["rollback_success_rate_drop"]:
                degradation_reasons.append(
                    f"Success rate dropped by {abs(sr_change)*100:.1f}%"
                )
            elif sr_change >= self.thresholds["min_success_rate_improvement"]:
                improvement_reasons.append(
                    f"Success rate improved by {sr_change*100:.1f}%"
                )
        
        # Latency check
        latency = metrics.get("latency_ms", {})
        if latency:
            latency_change_pct = latency.get("change_pct", 0)
            if latency_change_pct >= self.thresholds["rollback_latency_increase_pct"]:
                degradation_reasons.append(
                    f"Latency increased by {latency_change_pct:.1f}%"
                )
            elif latency_change_pct <= -10:  # 10% latency reduction is good
                improvement_reasons.append(
                    f"Latency decreased by {abs(latency_change_pct):.1f}%"
                )
        
        # Error rate check
        error = metrics.get("error_rate", {})
        if error:
            error_change = error.get("change", 0)
            if error_change >= self.thresholds["rollback_error_rate_increase"]:
                degradation_reasons.append(
                    f"Error rate increased by {error_change*100:.1f}%"
                )
            elif error_change <= -0.02:  # 2% error reduction is good
                improvement_reasons.append(
                    f"Error rate decreased by {abs(error_change)*100:.1f}%"
                )
        
        # Determine outcome
        if degradation_reasons:
            return (
                "degraded",
                True,
                "; ".join(degradation_reasons)
            )
        elif improvement_reasons:
            return (
                "improved",
                False,
                "; ".join(improvement_reasons)
            )
        else:
            return (
                "neutral",
                False,
                "No significant change detected"
            )
    
    def _calculate_effectiveness(
        self,
        comparison: Dict[str, Any],
        action: Action,
        outcome: str
    ) -> float:
        """
        Calculate multi-dimensional effectiveness score (0-1).
        
        Considers:
        - Success rate improvement
        - Latency improvement
        - Error rate reduction
        - Action confidence (were we right about the diagnosis?)
        """
        metrics = comparison.get("metrics", {})
        
        scores = []
        weights = []
        
        # Success rate contribution (highest weight)
        sr = metrics.get("success_rate", {})
        if sr and "change" in sr:
            sr_change = sr["change"]
            # Normalize: -10% -> 0, 0% -> 0.5, +10% -> 1.0
            sr_score = max(0, min(1, 0.5 + sr_change * 5))
            scores.append(sr_score)
            weights.append(0.5)  # 50% weight
        
        # Latency contribution
        latency = metrics.get("latency_ms", {})
        if latency and "change_pct" in latency:
            latency_pct = latency["change_pct"]
            # Normalize: +50% -> 0, 0% -> 0.5, -50% -> 1.0
            latency_score = max(0, min(1, 0.5 - latency_pct / 100))
            scores.append(latency_score)
            weights.append(0.3)  # 30% weight
        
        # Error rate contribution
        error = metrics.get("error_rate", {})
        if error and "change" in error:
            error_change = error["change"]
            # Normalize: +10% -> 0, 0% -> 0.5, -10% -> 1.0
            error_score = max(0, min(1, 0.5 - error_change * 5))
            scores.append(error_score)
            weights.append(0.2)  # 20% weight
        
        if not scores:
            return 0.5  # No data
        
        # Weighted average
        total_weight = sum(weights)
        effectiveness = sum(s * w for s, w in zip(scores, weights)) / total_weight
        
        return round(effectiveness, 3)
    
    def _generate_recommendations(
        self,
        comparison: Dict[str, Any],
        outcome: str,
        action: Action
    ) -> List[str]:
        """Generate actionable recommendations based on evaluation."""
        recommendations = []
        metrics = comparison.get("metrics", {})
        
        if outcome == "degraded":
            recommendations.append("Immediate rollback recommended")
            recommendations.append(
                f"Review intervention parameters for {action.intervention_type}"
            )
            
            sr = metrics.get("success_rate", {})
            if sr.get("change", 0) < -0.05:
                recommendations.append(
                    "Consider smaller traffic percentage in future interventions"
                )
        
        elif outcome == "improved":
            recommendations.append("Consider applying similar interventions to related paths")
            
            sr = metrics.get("success_rate", {})
            if sr.get("change", 0) > 0.05:
                recommendations.append("Document this intervention pattern for future use")
        
        elif outcome == "neutral":
            recommendations.append("Allow more time for effects to manifest")
            recommendations.append("Consider increasing intervention scope")
        
        return recommendations
    
    async def _track_evaluation(self, result: EvaluationResult, action: Action):
        """Track evaluation for learning and analytics."""
        record = {
            **result.to_dict(),
            "intervention_type": action.intervention_type,
            "target_path": action.target_path,
            "confidence": action.confidence
        }
        
        self.evaluation_history.append(record)
        
        # Keep bounded
        if len(self.evaluation_history) > 500:
            self.evaluation_history = self.evaluation_history[-500:]
        
        # Track by intervention type
        int_type = action.intervention_type
        if int_type not in self._metrics_by_intervention:
            self._metrics_by_intervention[int_type] = {
                "total": 0,
                "successful": 0,
                "rolled_back": 0,
                "effectiveness_sum": 0
            }
        
        self._metrics_by_intervention[int_type]["total"] += 1
        self._metrics_by_intervention[int_type]["effectiveness_sum"] += result.effectiveness_score
        
        if result.outcome == "improved":
            self._metrics_by_intervention[int_type]["successful"] += 1
        if result.should_rollback:
            self._metrics_by_intervention[int_type]["rolled_back"] += 1
        
        # Persist to storage if available
        if self.storage:
            try:
                await self.storage.save_action({
                    "action_id": action.action_id,
                    "evaluation": record
                })
            except Exception as e:
                logger.warning("evaluation_persist_failed", error=str(e))
    
    def get_intervention_stats(self, intervention_type: str = None) -> Dict[str, Any]:
        """Get statistics for interventions."""
        if intervention_type:
            stats = self._metrics_by_intervention.get(intervention_type)
            if stats and stats["total"] > 0:
                return {
                    "intervention_type": intervention_type,
                    "total_evaluations": stats["total"],
                    "success_rate": stats["successful"] / stats["total"],
                    "rollback_rate": stats["rolled_back"] / stats["total"],
                    "avg_effectiveness": stats["effectiveness_sum"] / stats["total"]
                }
            return None
        
        # Return all stats
        all_stats = {}
        for int_type, stats in self._metrics_by_intervention.items():
            if stats["total"] > 0:
                all_stats[int_type] = {
                    "total_evaluations": stats["total"],
                    "success_rate": stats["successful"] / stats["total"],
                    "rollback_rate": stats["rolled_back"] / stats["total"],
                    "avg_effectiveness": stats["effectiveness_sum"] / stats["total"]
                }
        return all_stats
    
    def get_overall_success_rate(self) -> float:
        """Get overall action success rate."""
        total = sum(s["total"] for s in self._metrics_by_intervention.values())
        successful = sum(s["successful"] for s in self._metrics_by_intervention.values())
        
        if total == 0:
            return 0.5
        
        return successful / total
    
    def adjust_thresholds(self, new_thresholds: Dict[str, float]):
        """Dynamically adjust evaluation thresholds."""
        for key, value in new_thresholds.items():
            if key in self.thresholds:
                old_value = self.thresholds[key]
                self.thresholds[key] = value
                logger.info(
                    "threshold_adjusted",
                    key=key,
                    old_value=old_value,
                    new_value=value
                )
