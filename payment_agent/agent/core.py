"""
Payment Operations Agent Core Module - Production Ready.
The main orchestrator implementing the observe → reason → decide → act → learn loop.

Features:
- Full storage integration (Redis + PostgreSQL)
- Graceful shutdown with state persistence
- Distributed coordination via pub/sub
- Comprehensive metrics and audit logging
- Health monitoring and circuit breakers
"""
import asyncio
import uuid
import signal
import structlog
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List
from contextlib import asynccontextmanager

from .config import AgentConfig, DEFAULT_CONFIG
from .state_machine import AgentState, AgentStateMachine
from .memory import (
    MemoryManager, WorkingMemory, EpisodicMemory, 
    SemanticMemory, ProceduralMemory, Hypothesis, Action, Alert, Incident
)

# Handle import for both package and direct execution
try:
    from ..storage import StorageManager
except ImportError:
    from storage import StorageManager

logger = structlog.get_logger(__name__)


class PaymentOperationsAgent:
    """
    Production-ready Agentic AI system for real-time payment operations management.
    
    Implements the complete observe → analyze → reason → decide → act → evaluate → learn loop
    with full persistence, distributed coordination, and observability.
    
    Features:
    - Real-time transaction stream monitoring (Kafka/webhook)
    - Multi-layered anomaly detection with adaptive thresholds
    - LLM-powered hypothesis formation (mandatory in production)
    - Autonomous interventions with safety guardrails
    - Continuous learning from outcomes with pattern persistence
    - Full state persistence and recovery
    - Distributed coordination for multi-agent deployments
    """
    
    def __init__(self, config: AgentConfig = None):
        self.config = config or DEFAULT_CONFIG
        self.agent_id = f"agent_{uuid.uuid4().hex[:8]}"
        
        # Initialize state machine
        self.state_machine = AgentStateMachine(initial_state=AgentState.IDLE)
        
        # Initialize memory systems
        self.memory = MemoryManager()
        
        # Initialize storage manager
        self.storage = StorageManager(self.config)
        
        # Component references (will be set by component modules)
        self.observer = None
        self.analyzer = None
        self.reasoner = None
        self.decider = None
        self.actor = None
        self.evaluator = None
        self.learner = None
        
        # Guardrail references
        self.safety_guardrails = None
        self.approval_manager = None
        self.rollback_manager = None
        
        # Runtime state
        self.is_running = False
        self.is_shutting_down = False
        self.start_time: Optional[datetime] = None
        self._tasks: List[asyncio.Task] = []
        self._shutdown_event = asyncio.Event()
        
        # Metrics
        self.metrics = {
            "cycle_count": 0,
            "actions_taken": 0,
            "actions_succeeded": 0,
            "actions_failed": 0,
            "rollbacks_triggered": 0,
            "hypotheses_formed": 0,
            "anomalies_detected": 0,
            "llm_calls": 0,
            "llm_errors": 0,
            "storage_errors": 0,
        }
        
        logger.info(
            "agent_initialized",
            agent_id=self.agent_id,
            environment=self.config.environment,
            simulation_mode=self.config.simulation_mode
        )
    
    def set_components(
        self,
        observer=None,
        analyzer=None,
        reasoner=None,
        decider=None,
        actor=None,
        evaluator=None,
        learner=None
    ):
        """Set cognitive component references."""
        self.observer = observer
        self.analyzer = analyzer
        self.reasoner = reasoner
        self.decider = decider
        self.actor = actor
        self.evaluator = evaluator
        self.learner = learner
        
        logger.debug(
            "components_set",
            observer=observer is not None,
            analyzer=analyzer is not None,
            reasoner=reasoner is not None,
            decider=decider is not None,
            actor=actor is not None,
            evaluator=evaluator is not None,
            learner=learner is not None
        )
    
    def set_guardrails(self, safety=None, approval=None, rollback=None):
        """Set guardrail component references."""
        self.safety_guardrails = safety
        self.approval_manager = approval
        self.rollback_manager = rollback
    
    async def initialize(self):
        """Initialize all agent systems including storage."""
        logger.info("initializing_agent", agent_id=self.agent_id)
        
        # Initialize storage
        await self.storage.initialize()
        
        # Try to recover previous state
        await self._recover_state()
        
        # Load learned patterns from storage
        await self._load_learned_patterns()
        
        # Set up signal handlers for graceful shutdown
        self._setup_signal_handlers()
        
        logger.info(
            "agent_initialized",
            storage_healthy=self.storage.is_healthy
        )
    
    async def _recover_state(self):
        """Recover agent state from previous run."""
        try:
            saved_state = await self.storage.get_agent_state(self.agent_id)
            if saved_state:
                logger.info(
                    "recovering_state",
                    agent_id=self.agent_id,
                    saved_at=saved_state.get("saved_at")
                )
                
                # Recover metrics
                if "metrics" in saved_state:
                    self.metrics.update(saved_state["metrics"])
                
                # Recover pending actions
                pending_actions = await self.storage.get_active_actions()
                for action_data in pending_actions:
                    action = Action(**action_data)
                    self.memory.working.pending_actions.append(action)
                
                logger.info(
                    "state_recovered",
                    pending_actions=len(pending_actions)
                )
        except Exception as e:
            logger.warning("state_recovery_failed", error=str(e))
    
    async def _load_learned_patterns(self):
        """Load learned patterns from persistent storage."""
        try:
            patterns = await self.storage.get_all_patterns()
            for pattern in patterns:
                self.memory.semantic.add_pattern(pattern)
            
            logger.info("patterns_loaded", count=len(patterns))
        except Exception as e:
            logger.warning("pattern_loading_failed", error=str(e))
    
    def _setup_signal_handlers(self):
        """Set up handlers for graceful shutdown."""
        try:
            loop = asyncio.get_event_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(
                    sig,
                    lambda s=sig: asyncio.create_task(self._signal_handler(s))
                )
        except (NotImplementedError, RuntimeError):
            # Signal handlers not available (Windows or non-main thread)
            pass
    
    async def _signal_handler(self, sig):
        """Handle shutdown signals gracefully."""
        logger.info("shutdown_signal_received", signal=sig.name)
        await self.stop()
    
    async def start(self):
        """Start the agent's main loops."""
        if self.is_running:
            logger.warning("agent_already_running")
            return
        
        # Initialize if not already done
        if not self.storage._is_initialized:
            await self.initialize()
        
        self.is_running = True
        self.start_time = datetime.utcnow()
        
        logger.info(
            "agent_starting",
            agent_id=self.agent_id,
            environment=self.config.environment,
            simulation_mode=self.config.simulation_mode
        )
        
        # Log audit event
        await self.storage.log_audit(
            event_type="agent_start",
            actor=self.agent_id,
            resource_type="agent",
            resource_id=self.agent_id,
            action="start",
            details={"config": self.config.environment}
        )
        
        self.state_machine.transition_to(AgentState.OBSERVING, "Agent started")
        
        # Start concurrent loops
        self._tasks = [
            asyncio.create_task(self._observation_loop(), name="observation"),
            asyncio.create_task(self._analysis_loop(), name="analysis"),
            asyncio.create_task(self._approval_check_loop(), name="approval"),
            asyncio.create_task(self._health_check_loop(), name="health"),
            asyncio.create_task(self._state_persistence_loop(), name="persistence"),
        ]
        
        if self.config.enable_learning:
            self._tasks.append(
                asyncio.create_task(self._learning_loop(), name="learning")
            )
        
        # Publish agent online event
        await self.storage.publish_event("agent_events", {
            "type": "agent_online",
            "agent_id": self.agent_id,
            "timestamp": datetime.utcnow().isoformat()
        })
        
        try:
            await asyncio.gather(*self._tasks)
        except asyncio.CancelledError:
            logger.info("agent_tasks_cancelled")
    
    async def stop(self):
        """Stop the agent gracefully with state persistence."""
        if self.is_shutting_down:
            return
        
        logger.info("agent_stopping", agent_id=self.agent_id)
        self.is_shutting_down = True
        self.is_running = False
        
        # Save current state
        await self._save_state()
        
        # Cancel all running tasks
        for task in self._tasks:
            task.cancel()
        
        # Wait for tasks to complete
        await asyncio.gather(*self._tasks, return_exceptions=True)
        
        # Publish agent offline event
        try:
            await self.storage.publish_event("agent_events", {
                "type": "agent_offline",
                "agent_id": self.agent_id,
                "timestamp": datetime.utcnow().isoformat()
            })
        except Exception:
            pass
        
        # Log audit event
        await self.storage.log_audit(
            event_type="agent_stop",
            actor=self.agent_id,
            resource_type="agent",
            resource_id=self.agent_id,
            action="stop",
            details={"metrics": self.metrics}
        )
        
        # Shutdown storage
        await self.storage.shutdown()
        
        self.state_machine.transition_to(AgentState.IDLE, "Agent stopped")
        
        runtime = (datetime.utcnow() - self.start_time).total_seconds() if self.start_time else 0
        
        logger.info(
            "agent_stopped",
            agent_id=self.agent_id,
            runtime_seconds=runtime,
            cycles=self.metrics["cycle_count"],
            actions=self.metrics["actions_taken"],
            rollbacks=self.metrics["rollbacks_triggered"]
        )
    
    async def _save_state(self):
        """Save current agent state for recovery."""
        try:
            state = {
                "agent_id": self.agent_id,
                "metrics": self.metrics,
                "state": self.state_machine.current_state.value,
                "saved_at": datetime.utcnow().isoformat(),
                "pending_actions_count": len(self.memory.working.pending_actions)
            }
            await self.storage.save_agent_state(self.agent_id, state)
            
            # Save pending actions
            for action in self.memory.working.pending_actions:
                await self.storage.save_action(action.__dict__)
            
            logger.debug("state_saved")
        except Exception as e:
            logger.error("state_save_failed", error=str(e))
            self.metrics["storage_errors"] += 1
    
    async def _observation_loop(self):
        """Continuous observation of payment streams."""
        while self.is_running:
            try:
                if self.observer:
                    observation = await self.observer.observe()
                    
                    if observation:
                        self.memory.working.last_observation_at = datetime.utcnow()
                        
                        # Update global metrics
                        sr = observation.get("global_success_rate")
                        latency = observation.get("global_latency_ms")
                        volume = observation.get("txn_volume", 0)
                        
                        if sr is not None:
                            self.memory.working.update_global_metrics(
                                success_rate=sr,
                                latency_ms=latency if latency is not None else 0,
                                volume=volume
                            )
                            
                            # Cache in storage
                            await self.storage.cache_global_metrics({
                                "success_rate": sr,
                                "latency_ms": latency,
                                "volume": volume,
                                "timestamp": datetime.utcnow().isoformat()
                            })
                        
                        # Update payment paths
                        for path_id, path_data in observation.get("payment_paths", {}).items():
                            self.memory.working.payment_paths[path_id] = path_data
                            
                            # Cache path metrics
                            await self.storage.cache_path_metrics(path_id, path_data)
                
                await asyncio.sleep(self.config.observation_interval_seconds)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("observation_loop_error", error=str(e))
                await asyncio.sleep(1)
    
    async def _analysis_loop(self):
        """Periodic analysis for anomaly detection and reasoning."""
        while self.is_running:
            try:
                self.metrics["cycle_count"] += 1
                cycle = self.metrics["cycle_count"]
                
                # Phase 1: ANALYZE
                if self.analyzer:
                    self.state_machine.transition_to(
                        AgentState.ANALYZING, 
                        f"Cycle {cycle} analysis"
                    )
                    
                    # Load adaptive thresholds from storage (for future use)
                    # thresholds = await self._load_adaptive_thresholds()
                    
                    analysis = await self.analyzer.analyze(
                        self.memory.working.payment_paths,
                        self.memory.working.recent_transactions
                    )
                    
                    self.memory.working.last_analysis_at = datetime.utcnow()
                    
                    # Track anomalies detected
                    anomaly_count = len(analysis.get("anomalies", [])) if analysis else 0
                    self.metrics["anomalies_detected"] += anomaly_count
                    
                    # If anomalies detected, proceed to reasoning
                    if analysis and analysis.get("requires_action", False):
                        await self._reason_and_decide(analysis)
                    else:
                        self.state_machine.transition_to(
                            AgentState.OBSERVING,
                            "No anomalies detected"
                        )
                
                await asyncio.sleep(self.config.analysis_interval_seconds)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("analysis_loop_error", error=str(e), cycle=cycle)
                self.state_machine.transition_to(AgentState.OBSERVING, f"Error: {e}")
                await asyncio.sleep(1)
    
    async def _load_adaptive_thresholds(self) -> Dict[str, Dict[str, float]]:
        """Load adaptive thresholds from storage."""
        thresholds = {}
        try:
            for path_id in self.memory.working.payment_paths.keys():
                for metric_type in ["success_rate", "latency_ms", "retry_rate"]:
                    threshold_data = await self.storage.get_threshold(path_id, metric_type)
                    if threshold_data:
                        if path_id not in thresholds:
                            thresholds[path_id] = {}
                        thresholds[path_id][metric_type] = threshold_data["threshold_value"]
        except Exception as e:
            logger.warning("threshold_loading_failed", error=str(e))
        return thresholds
    
    async def _reason_and_decide(self, analysis: Dict[str, Any]):
        """Reason about anomalies and decide on actions."""
        try:
            # Phase 2: REASON
            self.state_machine.transition_to(
                AgentState.REASONING,
                f"Processing {len(analysis.get('anomalies', []))} anomalies"
            )
            
            # Get similar past incidents for context (when storage available)
            # similar_incidents = await self.storage.get_similar_incidents(
            #     analysis.get("health_state", "unknown"),
            #     limit=5
            # )
            
            hypotheses = []
            if self.reasoner:
                self.metrics["llm_calls"] += 1
                
                try:
                    hypotheses = await self.reasoner.form_hypotheses(
                        anomalies=analysis.get("anomalies", []),
                        patterns=analysis.get("patterns", []),
                        context=self.memory.get_context_for_reasoning()
                    )
                    
                    self.metrics["hypotheses_formed"] += len(hypotheses)
                    
                    # Save hypotheses for learning
                    for hypothesis in hypotheses:
                        self.memory.working.add_hypothesis(hypothesis)
                        await self.storage.save_hypothesis({
                            "hypothesis_id": hypothesis.hypothesis_id,
                            "health_state": hypothesis.health_state.value if hasattr(hypothesis.health_state, 'value') else str(hypothesis.health_state),
                            "root_cause_analysis": hypothesis.root_cause_analysis,
                            "confidence": hypothesis.confidence,
                            "supporting_evidence": hypothesis.supporting_evidence,
                            "recommended_actions": hypothesis.recommended_actions,
                            "created_at": datetime.utcnow().isoformat()
                        })
                        
                except Exception as e:
                    self.metrics["llm_errors"] += 1
                    logger.error("reasoning_failed", error=str(e))
                    raise
            
            if not hypotheses:
                self.state_machine.transition_to(
                    AgentState.OBSERVING,
                    "No hypotheses formed"
                )
                return
            
            # Phase 3: DECIDE
            self.state_machine.transition_to(
                AgentState.DECIDING,
                f"Evaluating {len(hypotheses)} hypotheses"
            )
            
            if self.decider:
                for hypothesis in hypotheses:
                    if hypothesis.confidence >= self.config.safety.min_confidence_for_action:
                        # Check rate limits before deciding
                        rate_key = f"action:{hypothesis.health_state}"
                        if not await self.storage.check_rate_limit(
                            rate_key,
                            max_requests=self.config.safety.max_actions_per_minute,
                            window_seconds=60
                        ):
                            logger.warning(
                                "action_rate_limited",
                                health_state=hypothesis.health_state
                            )
                            continue
                        
                        # Get matching patterns for better decisions
                        matching_patterns = await self.storage.get_matching_patterns(
                            hypothesis.health_state,
                            min_success_rate=0.6
                        )
                        
                        decision = await self.decider.decide(
                            hypothesis=hypothesis,
                            available_actions=self.memory.procedural.get_action_templates(
                                hypothesis.health_state
                            ),
                            learned_patterns=matching_patterns
                        )
                        
                        if decision and decision.get("action"):
                            action = decision["action"]
                            await self._execute_action(
                                action,
                                decision.get("requires_approval", False)
                            )
            
            self.state_machine.transition_to(AgentState.OBSERVING, "Decision cycle complete")
            
        except Exception as e:
            logger.error("reasoning_decision_error", error=str(e))
            await self._add_alert("error", "Reasoning Failed", str(e), "reasoner")
            self.state_machine.transition_to(AgentState.ALERTING, f"Error: {e}")
    
    async def _execute_action(self, action: Action, requires_approval: bool):
        """Execute or queue an action with full tracking."""
        # Acquire distributed lock to prevent duplicate actions
        lock_key = f"action_lock:{action.target_path}:{action.intervention_type}"
        lock_token = await self.storage.acquire_lock(lock_key, ttl_seconds=300)
        
        if not lock_token:
            logger.warning(
                "action_lock_failed",
                action_id=action.action_id,
                reason="Another agent is handling this"
            )
            return
        
        try:
            if requires_approval:
                self.state_machine.transition_to(
                    AgentState.AWAITING_APPROVAL,
                    f"Action {action.action_id} requires approval"
                )
                action.approval_status = "pending"
                self.memory.working.pending_actions.append(action)
                
                # Save pending action to storage
                await self.storage.save_action({
                    "action_id": action.action_id,
                    "intervention_type": action.intervention_type,
                    "target_path": action.target_path,
                    "parameters": action.parameters,
                    "approval_status": "pending",
                    "confidence": action.confidence_score,
                    "created_at": datetime.utcnow().isoformat(),
                    "ttl_seconds": 3600  # 1 hour TTL for pending actions
                })
                
                await self._add_alert(
                    "warning",
                    f"Approval Required: {action.intervention_type}",
                    f"Action {action.action_id} requires human approval",
                    "decider"
                )
                return
            
            # Execute directly
            self.state_machine.transition_to(
                AgentState.ACTING,
                f"Executing {action.intervention_type}"
            )
            
            # Log audit before execution
            await self.storage.log_audit(
                event_type="action_execute",
                actor=self.agent_id,
                resource_type="payment_path",
                resource_id=action.target_path,
                action=action.intervention_type,
                details={
                    "action_id": action.action_id,
                    "parameters": action.parameters,
                    "confidence": action.confidence
                }
            )
            
            if self.actor:
                # Capture pre-action snapshot for evaluation
                pre_snapshot = await self._capture_snapshot(action.target_path)
                
                result = await self.actor.execute(action)
                action.executed_at = datetime.utcnow()
                action.execution_status = "completed" if result.get("success") else "failed"
                
                self.metrics["actions_taken"] += 1
                if result.get("success"):
                    self.metrics["actions_succeeded"] += 1
                else:
                    self.metrics["actions_failed"] += 1
                
                # Save action result to storage
                await self.storage.save_action({
                    "action_id": action.action_id,
                    "intervention_type": action.intervention_type,
                    "target_path": action.target_path,
                    "parameters": action.parameters,
                    "execution_status": action.execution_status,
                    "execution_result": result,
                    "executed_at": action.executed_at.isoformat(),
                    "confidence": action.confidence
                })
                
                # Evaluate impact
                if self.evaluator:
                    self.state_machine.transition_to(
                        AgentState.EVALUATING,
                        f"Evaluating action {action.action_id}"
                    )
                    
                    # Capture post-action snapshot
                    await asyncio.sleep(self.config.evaluation_delay_seconds)
                    post_snapshot = await self._capture_snapshot(action.target_path)
                    
                    evaluation = await self.evaluator.evaluate(
                        action,
                        pre_snapshot=pre_snapshot,
                        post_snapshot=post_snapshot
                    )
                    action.actual_impact = evaluation
                    
                    # Update action with evaluation
                    await self.storage.save_action({
                        "action_id": action.action_id,
                        "actual_impact": evaluation,
                        "evaluation_result": "success" if not evaluation.get("should_rollback") else "rollback"
                    })
                    
                    # Check if rollback needed
                    if evaluation.get("should_rollback", False):
                        await self._rollback_action(
                            action,
                            evaluation.get("reason", "Impact degradation")
                        )
                    else:
                        # Record success
                        self.memory.episodic.add_action(action)
                        
                        # Provide positive feedback for hypothesis learning
                        await self.storage.provide_hypothesis_feedback(
                            action.hypothesis_id,
                            was_correct=True,
                            feedback="Action successful"
                        )
                        
        finally:
            # Release distributed lock
            await self.storage.release_lock(lock_key, lock_token)
    
    async def _capture_snapshot(self, path_id: str) -> Dict[str, Any]:
        """Capture current metrics snapshot for a path."""
        snapshot = {
            "timestamp": datetime.utcnow().isoformat(),
            "path_id": path_id
        }
        
        # Get from working memory
        if path_id in self.memory.working.payment_paths:
            path_data = self.memory.working.payment_paths[path_id]
            snapshot.update({
                "success_rate": path_data.get("success_rate"),
                "latency_ms": path_data.get("latency_ms"),
                "error_rate": path_data.get("error_rate"),
                "volume": path_data.get("volume")
            })
        
        # Also get from cache
        cached = await self.storage.get_path_metrics(path_id)
        if cached:
            snapshot["cached_metrics"] = cached
        
        return snapshot
    
    async def _rollback_action(self, action: Action, reason: str):
        """Rollback a failed action with full tracking."""
        self.state_machine.transition_to(
            AgentState.ROLLING_BACK,
            f"Rolling back {action.action_id}: {reason}"
        )
        
        action.rollback_triggered = True
        action.rollback_reason = reason
        action.rollback_at = datetime.utcnow()
        self.metrics["rollbacks_triggered"] += 1
        
        # Log audit
        await self.storage.log_audit(
            event_type="action_rollback",
            actor=self.agent_id,
            resource_type="payment_path",
            resource_id=action.target_path,
            action="rollback",
            details={
                "action_id": action.action_id,
                "reason": reason
            }
        )
        
        if self.rollback_manager:
            await self.rollback_manager.rollback(action)
        
        # Update action in storage
        await self.storage.save_action({
            "action_id": action.action_id,
            "rollback_triggered": True,
            "rollback_reason": reason,
            "rollback_at": action.rollback_at.isoformat()
        })
        
        await self._add_alert(
            "error",
            f"Action Rolled Back: {action.intervention_type}",
            f"Action {action.action_id} was rolled back: {reason}",
            "evaluator"
        )
        
        # Provide negative feedback for hypothesis learning
        await self.storage.provide_hypothesis_feedback(
            action.hypothesis_id,
            was_correct=False,
            feedback=f"Rollback triggered: {reason}"
        )
        
        self.memory.episodic.add_action(action)
    
    async def _approval_check_loop(self):
        """Check for approved actions."""
        while self.is_running:
            try:
                pending = self.memory.working.pending_actions.copy()
                
                for action in pending:
                    # Refresh action status from storage
                    stored_action = await self.storage.get_action(action.action_id)
                    if stored_action:
                        action.approval_status = stored_action.get(
                            "approval_status",
                            action.approval_status
                        )
                    
                    if action.approval_status == "approved":
                        self.memory.working.pending_actions.remove(action)
                        
                        # Log audit
                        await self.storage.log_audit(
                            event_type="action_approved",
                            actor=action.approved_by or "operator",
                            resource_type="action",
                            resource_id=action.action_id,
                            action="approve"
                        )
                        
                        await self._execute_action(action, requires_approval=False)
                        
                    elif action.approval_status == "rejected":
                        self.memory.working.pending_actions.remove(action)
                        
                        # Log audit
                        await self.storage.log_audit(
                            event_type="action_rejected",
                            actor=action.approved_by or "operator",
                            resource_type="action",
                            resource_id=action.action_id,
                            action="reject"
                        )
                        
                        await self._add_alert(
                            "info",
                            f"Action Rejected: {action.intervention_type}",
                            f"Action {action.action_id} was rejected",
                            "approval"
                        )
                        
                    elif action.expires_at and datetime.utcnow() > action.expires_at:
                        action.approval_status = "timeout"
                        self.memory.working.pending_actions.remove(action)
                        
                        # Update storage
                        await self.storage.save_action({
                            "action_id": action.action_id,
                            "approval_status": "timeout"
                        })
                
                await asyncio.sleep(1)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("approval_check_error", error=str(e))
                await asyncio.sleep(1)
    
    async def _learning_loop(self):
        """Periodic learning from past incidents with pattern persistence."""
        while self.is_running:
            try:
                if self.learner and self.memory.episodic.action_history:
                    self.state_machine.transition_to(
                        AgentState.LEARNING,
                        "Analyzing past actions"
                    )
                    
                    # Get recent actions and incidents from storage
                    recent_actions = self.memory.episodic.action_history[-50:]
                    recent_incidents = self.memory.episodic.past_incidents[-20:]
                    
                    # Get historical effectiveness data
                    effectiveness_data = await self.storage.get_intervention_report(days=30)
                    
                    patterns = await self.learner.learn(
                        actions=recent_actions,
                        incidents=recent_incidents,
                        effectiveness_data=effectiveness_data
                    )
                    
                    # Save learned patterns to storage
                    for pattern in patterns:
                        await self.storage.save_pattern({
                            "pattern_type": pattern.get("pattern_type"),
                            "trigger_conditions": pattern.get("trigger_conditions"),
                            "recommended_actions": pattern.get("recommended_actions"),
                            "success_rate": pattern.get("success_rate", 0.0),
                            "sample_size": pattern.get("sample_size", 0),
                            "metadata": pattern
                        })
                        
                        self.memory.semantic.add_pattern(pattern)
                    
                    # Update adaptive thresholds based on metrics
                    await self._update_adaptive_thresholds()
                    
                    self.state_machine.transition_to(
                        AgentState.OBSERVING,
                        f"Learned {len(patterns)} patterns"
                    )
                
                await asyncio.sleep(self.config.learning_interval_seconds)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("learning_loop_error", error=str(e))
                await asyncio.sleep(60)
    
    async def _update_adaptive_thresholds(self):
        """Update adaptive thresholds based on historical data."""
        try:
            for path_id in self.memory.working.payment_paths.keys():
                for metric_type in ["success_rate", "latency_ms", "retry_rate"]:
                    # Get metric statistics
                    stats = await self.storage.get_metric_stats(
                        path_id, metric_type, hours=168  # 1 week
                    )
                    
                    if stats and stats.get("avg") is not None:
                        # Calculate adaptive threshold
                        baseline = stats["avg"]
                        std_dev = stats.get("stddev", 0)
                        
                        # Threshold = mean + 2 standard deviations
                        if metric_type == "success_rate":
                            # For success rate, threshold is below baseline
                            threshold = max(0, baseline - 2 * std_dev)
                        else:
                            # For latency/errors, threshold is above baseline
                            threshold = baseline + 2 * std_dev
                        
                        await self.storage.update_threshold(
                            path_id=path_id,
                            metric_type=metric_type,
                            baseline=baseline,
                            threshold=threshold,
                            sample_count=stats.get("count", 0)
                        )
                        
        except Exception as e:
            logger.warning("threshold_update_failed", error=str(e))
    
    async def _health_check_loop(self):
        """Periodic health checks."""
        while self.is_running:
            try:
                health = await self.storage.health_check()
                
                if not health["healthy"]:
                    # Use debug level to avoid spamming logs when Redis/Postgres are not connected
                    logger.debug("health_check_failed", health=health)
                
                await asyncio.sleep(30)  # Check every 30 seconds
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("health_check_error", error=str(e))
                await asyncio.sleep(30)
    
    async def _state_persistence_loop(self):
        """Periodic state persistence for recovery."""
        while self.is_running:
            try:
                await self._save_state()
                await asyncio.sleep(60)  # Save every minute
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("state_persistence_error", error=str(e))
                self.metrics["storage_errors"] += 1
                await asyncio.sleep(60)
    
    async def _add_alert(self, severity: str, title: str, message: str, source: str):
        """Add an alert to working memory and publish."""
        alert = Alert(
            alert_id=f"alert_{uuid.uuid4().hex[:8]}",
            severity=severity,
            title=title,
            message=message,
            source_component=source
        )
        self.memory.working.add_alert(alert)
        
        # Publish alert event
        await self.storage.publish_event("alerts", {
            "alert_id": alert.alert_id,
            "severity": severity,
            "title": title,
            "message": message,
            "source": source,
            "timestamp": datetime.utcnow().isoformat()
        })
    
    async def approve_action(self, action_id: str, approved_by: str = "operator") -> bool:
        """Approve a pending action."""
        for action in self.memory.working.pending_actions:
            if action.action_id == action_id:
                action.approval_status = "approved"
                action.approved_by = approved_by
                action.approved_at = datetime.utcnow()
                
                # Update in storage
                await self.storage.save_action({
                    "action_id": action_id,
                    "approval_status": "approved",
                    "approved_by": approved_by,
                    "approved_at": action.approved_at.isoformat()
                })
                
                logger.info(
                    "action_approved",
                    action_id=action_id,
                    approved_by=approved_by
                )
                return True
        return False
    
    async def reject_action(self, action_id: str, rejected_by: str = "operator") -> bool:
        """Reject a pending action."""
        for action in self.memory.working.pending_actions:
            if action.action_id == action_id:
                action.approval_status = "rejected"
                action.approved_by = rejected_by
                action.approved_at = datetime.utcnow()
                
                # Update in storage
                await self.storage.save_action({
                    "action_id": action_id,
                    "approval_status": "rejected",
                    "approved_by": rejected_by,
                    "approved_at": action.approved_at.isoformat()
                })
                
                logger.info(
                    "action_rejected",
                    action_id=action_id,
                    rejected_by=rejected_by
                )
                return True
        return False
    
    async def get_status(self) -> Dict[str, Any]:
        """Get current agent status with health information."""
        storage_health = await self.storage.health_check()
        
        return {
            "agent_id": self.agent_id,
            "is_running": self.is_running,
            "environment": self.config.environment,
            "simulation_mode": self.config.simulation_mode,
            "state_machine": self.state_machine.to_dict(),
            "memory_summary": {
                "pending_actions": len(self.memory.working.pending_actions),
                "active_alerts": len(self.memory.working.recent_alerts),
                "hypotheses_count": len(self.memory.working.active_hypotheses),
                "learned_patterns": len(self.memory.semantic.learned_patterns)
            },
            "metrics": self.metrics,
            "storage_health": storage_health,
            "uptime_seconds": (datetime.utcnow() - self.start_time).total_seconds() if self.start_time else 0
        }
    
    async def get_analytics(self) -> Dict[str, Any]:
        """Get comprehensive analytics."""
        intervention_report = await self.storage.get_intervention_report(days=30)
        incident_stats = await self.storage.get_incident_stats(days=30)
        
        return {
            "intervention_effectiveness": intervention_report,
            "incident_statistics": incident_stats,
            "agent_metrics": self.metrics,
            "generated_at": datetime.utcnow().isoformat()
        }


# Async context manager for clean startup/shutdown
@asynccontextmanager
async def create_agent(config: AgentConfig = None):
    """Create and manage agent lifecycle."""
    agent = PaymentOperationsAgent(config)
    try:
        await agent.initialize()
        yield agent
    finally:
        if agent.is_running:
            await agent.stop()
        else:
            await agent.storage.shutdown()
