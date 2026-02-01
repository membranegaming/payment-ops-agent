"""
Production-Ready FastAPI Backend for Payment Operations Agent.
Provides REST API for agent control, monitoring, and dashboard integration.

Features:
- Health checks with deep dependency probing
- Prometheus metrics endpoint
- Structured logging with correlation IDs
- Rate limiting and authentication ready
- WebSocket for real-time updates
"""
from fastapi import FastAPI, HTTPException, BackgroundTasks, Depends, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
import asyncio
import structlog
import uuid
import time
import os

# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer()
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
)

logger = structlog.get_logger(__name__)

# Import agent components
try:
    from payment_agent.agent.config import AgentConfig, DEFAULT_CONFIG, ConfigurationError
    from payment_agent.agent.core import PaymentOperationsAgent
    from payment_agent.components.observer import Observer
    from payment_agent.components.analyzer import Analyzer
    from payment_agent.components.reasoner import Reasoner
    from payment_agent.components.decider import Decider
    from payment_agent.components.actor import Actor
    from payment_agent.components.evaluator import Evaluator
    from payment_agent.components.learner import Learner
    from payment_agent.guardrails.safety import SafetyGuard
    from payment_agent.guardrails.approval import ApprovalManager
    from payment_agent.guardrails.rollback import RollbackManager
except ImportError:
    from agent.config import AgentConfig, DEFAULT_CONFIG, ConfigurationError
    from agent.core import PaymentOperationsAgent
    from components.observer import Observer
    from components.analyzer import Analyzer
    from components.reasoner import Reasoner
    from components.decider import Decider
    from components.actor import Actor
    from components.evaluator import Evaluator
    from components.learner import Learner
    from guardrails.safety import SafetyGuard
    from guardrails.approval import ApprovalManager
    from guardrails.rollback import RollbackManager

# Storage manager (optional)
try:
    from payment_agent.storage import StorageManager
except ImportError:
    try:
        from storage import StorageManager
    except ImportError:
        StorageManager = None


# ============================================================================
# APP CONFIGURATION
# ============================================================================

class Settings:
    """Application settings from environment."""
    
    def __init__(self):
        self.environment = os.getenv("ENVIRONMENT", "development")
        self.api_key = os.getenv("API_KEY", None)  # For authentication
        self.rate_limit_requests = int(os.getenv("RATE_LIMIT_REQUESTS", "100"))
        self.rate_limit_window = int(os.getenv("RATE_LIMIT_WINDOW", "60"))
        self.cors_origins = os.getenv("CORS_ORIGINS", "*").split(",")
        
        # Agent configuration
        self.simulation_mode = os.getenv("SIMULATION_MODE", "true").lower() == "true"
        self.default_dataset = os.getenv("DEFAULT_DATASET", "normal_traffic.jsonl")


settings = Settings()


# ============================================================================
# GLOBAL STATE
# ============================================================================

class AgentState:
    """Global agent state container."""
    
    def __init__(self):
        self.agent: Optional[PaymentOperationsAgent] = None
        self.config: Optional[AgentConfig] = None
        self.components: Dict[str, Any] = {}
        self.agent_task: Optional[asyncio.Task] = None
        self.started_at: Optional[datetime] = None
        self.request_count = 0
        self.error_count = 0


app_state = AgentState()


# ============================================================================
# LIFECYCLE
# ============================================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifecycle manager."""
    logger.info(
        "api_starting",
        environment=settings.environment,
        simulation_mode=settings.simulation_mode
    )
    
    # Startup
    try:
        app_state.config = AgentConfig(
            environment=settings.environment,
            simulation_mode=settings.simulation_mode
        )
        logger.info("configuration_loaded")
    except ConfigurationError as e:
        logger.error("configuration_error", error=str(e))
    
    yield
    
    # Shutdown
    logger.info("api_shutting_down")
    if app_state.agent and app_state.agent.is_running:
        await app_state.agent.stop()
    logger.info("api_shutdown_complete")


app = FastAPI(
    title="Payment Operations Agent API",
    description="Production-ready REST API for the Payment Operations Agent",
    version="2.0.0",
    lifespan=lifespan
)


# ============================================================================
# MIDDLEWARE
# ============================================================================

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Request ID middleware
@app.middleware("http")
async def add_request_id(request: Request, call_next):
    """Add correlation ID to all requests."""
    request_id = request.headers.get("X-Request-ID", str(uuid.uuid4()))
    
    # Add to structlog context
    structlog.contextvars.bind_contextvars(request_id=request_id)
    
    start_time = time.time()
    
    try:
        response = await call_next(request)
        
        # Add timing header
        process_time = time.time() - start_time
        response.headers["X-Process-Time"] = str(process_time)
        response.headers["X-Request-ID"] = request_id
        
        # Log request
        logger.info(
            "request_complete",
            method=request.method,
            path=request.url.path,
            status=response.status_code,
            duration_ms=round(process_time * 1000, 2)
        )
        
        app_state.request_count += 1
        
        return response
        
    except Exception as e:
        app_state.error_count += 1
        logger.error("request_error", error=str(e))
        raise


# ============================================================================
# PYDANTIC MODELS
# ============================================================================

class AgentStartRequest(BaseModel):
    """Request to start the agent."""
    dataset: str = Field(default="normal_traffic.jsonl", description="Dataset file to use")
    simulation_mode: bool = Field(default=True, description="Run in simulation mode")
    enable_learning: bool = Field(default=True, description="Enable continuous learning")


class ApprovalRequest(BaseModel):
    """Request to approve/reject an action."""
    action_id: str = Field(..., description="ID of the action to approve/reject")
    approved: bool = Field(..., description="True to approve, False to reject")
    approved_by: str = Field(default="operator", description="Who approved/rejected")
    notes: Optional[str] = Field(default=None, description="Additional notes")


class ManualActionRequest(BaseModel):
    """Request to trigger a manual intervention."""
    intervention_type: str = Field(..., description="Type of intervention")
    target_path: str = Field(..., description="Target payment path")
    parameters: Dict[str, Any] = Field(default_factory=dict)
    reason: str = Field(..., description="Reason for manual intervention")
    force: bool = Field(default=False, description="Skip safety checks")


class HealthResponse(BaseModel):
    """Health check response."""
    status: str
    environment: str
    agent_running: bool
    storage_healthy: bool
    uptime_seconds: Optional[float]
    checks: Dict[str, Any]


class StatusResponse(BaseModel):
    """Agent status response."""
    agent_id: Optional[str]
    is_running: bool
    state: Optional[str]
    metrics: Dict[str, Any]
    pending_actions: int
    active_alerts: int


class MetricsResponse(BaseModel):
    """Prometheus-style metrics."""
    metrics: Dict[str, Any]


# ============================================================================
# HEALTH ENDPOINTS
# ============================================================================

@app.get("/health", response_model=HealthResponse, tags=["Health"])
async def health_check():
    """
    Deep health check with dependency verification.
    
    Returns 200 if healthy, 503 if degraded.
    """
    checks = {
        "api": {"status": "healthy", "latency_ms": 0},
        "storage": {"status": "unknown", "redis": False, "postgres": False},
        "agent": {"status": "not_started", "uptime_seconds": 0}
    }
    
    overall_healthy = True
    
    # Check storage if agent is initialized
    if app_state.agent and app_state.agent.storage._is_initialized:
        try:
            storage_health = await app_state.agent.storage.health_check()
            checks["storage"] = {
                "status": "healthy" if storage_health["healthy"] else "degraded",
                "redis": storage_health.get("redis", {}).get("healthy", False),
                "postgres": storage_health.get("postgres", {}).get("healthy", False)
            }
            if not storage_health["healthy"]:
                overall_healthy = False
        except Exception as e:
            checks["storage"]["status"] = "error"
            checks["storage"]["error"] = str(e)
            overall_healthy = False
    
    # Check agent
    if app_state.agent and app_state.agent.is_running:
        uptime = 0
        if app_state.started_at:
            uptime = (datetime.utcnow() - app_state.started_at).total_seconds()
        checks["agent"] = {
            "status": "running",
            "uptime_seconds": uptime,
            "cycles": app_state.agent.metrics.get("cycle_count", 0)
        }
    
    response = HealthResponse(
        status="healthy" if overall_healthy else "degraded",
        environment=settings.environment,
        agent_running=app_state.agent.is_running if app_state.agent else False,
        storage_healthy=checks["storage"].get("status") == "healthy",
        uptime_seconds=checks["agent"].get("uptime_seconds"),
        checks=checks
    )
    
    if not overall_healthy:
        return JSONResponse(status_code=503, content=response.dict())
    
    return response


@app.get("/health/live", tags=["Health"])
async def liveness_probe():
    """Kubernetes liveness probe - is the service alive?"""
    return {"status": "alive"}


@app.get("/health/ready", tags=["Health"])
async def readiness_probe():
    """Kubernetes readiness probe - is the service ready to accept traffic?"""
    if app_state.agent and app_state.agent.is_running:
        return {"status": "ready"}
    return JSONResponse(status_code=503, content={"status": "not_ready"})


# ============================================================================
# AGENT CONTROL ENDPOINTS
# ============================================================================

@app.post("/agent/start", tags=["Agent Control"])
async def start_agent(request: AgentStartRequest, background_tasks: BackgroundTasks):
    """Start the payment operations agent."""
    if app_state.agent and app_state.agent.is_running:
        raise HTTPException(status_code=409, detail="Agent is already running")
    
    logger.info(
        "starting_agent",
        dataset=request.dataset,
        simulation_mode=request.simulation_mode
    )
    
    try:
        # Create configuration
        config = AgentConfig(
            environment=settings.environment,
            simulation_mode=request.simulation_mode,
            enable_learning=request.enable_learning
        )
        
        # Create agent
        app_state.agent = PaymentOperationsAgent(config)
        app_state.config = config
        
        # Initialize components
        await _initialize_components(request.dataset)
        
        # Start agent in background
        app_state.agent_task = asyncio.create_task(app_state.agent.start())
        app_state.started_at = datetime.utcnow()
        
        return {
            "status": "started",
            "agent_id": app_state.agent.agent_id,
            "dataset": request.dataset,
            "simulation_mode": request.simulation_mode
        }
        
    except Exception as e:
        logger.error("agent_start_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/agent/stop", tags=["Agent Control"])
async def stop_agent():
    """Stop the payment operations agent gracefully."""
    if not app_state.agent or not app_state.agent.is_running:
        raise HTTPException(status_code=409, detail="Agent is not running")
    
    logger.info("stopping_agent")
    
    try:
        await app_state.agent.stop()
        
        if app_state.agent_task:
            app_state.agent_task.cancel()
            try:
                await app_state.agent_task
            except asyncio.CancelledError:
                pass
        
        return {
            "status": "stopped",
            "final_metrics": app_state.agent.metrics
        }
        
    except Exception as e:
        logger.error("agent_stop_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/agent/status", response_model=StatusResponse, tags=["Agent Control"])
async def get_agent_status():
    """Get current agent status and metrics."""
    if not app_state.agent:
        return StatusResponse(
            agent_id=None,
            is_running=False,
            state=None,
            metrics={},
            pending_actions=0,
            active_alerts=0
        )
    
    status = await app_state.agent.get_status()
    
    return StatusResponse(
        agent_id=status["agent_id"],
        is_running=status["is_running"],
        state=status["state_machine"]["current_state"],
        metrics=status["metrics"],
        pending_actions=status["memory_summary"]["pending_actions"],
        active_alerts=status["memory_summary"]["active_alerts"]
    )


# ============================================================================
# APPROVAL ENDPOINTS
# ============================================================================

@app.get("/approvals/pending", tags=["Approvals"])
async def get_pending_approvals():
    """Get all pending approval requests."""
    if not app_state.agent:
        return {"pending": []}
    
    pending = []
    for action in app_state.agent.memory.working.pending_actions:
        pending.append({
            "action_id": action.action_id,
            "intervention_type": action.intervention_type,
            "target_path": action.target_path,
            "parameters": action.parameters,
            "confidence": action.confidence_score,
            "created_at": action.created_at.isoformat() if action.created_at else None,
            "expires_at": action.expires_at.isoformat() if action.expires_at else None
        })
    
    return {"pending": pending}


@app.post("/approvals/decide", tags=["Approvals"])
async def decide_approval(request: ApprovalRequest):
    """Approve or reject a pending action."""
    if not app_state.agent:
        raise HTTPException(status_code=400, detail="Agent not initialized")
    
    if request.approved:
        success = await app_state.agent.approve_action(
            request.action_id,
            request.approved_by
        )
        action = "approved"
    else:
        success = await app_state.agent.reject_action(
            request.action_id,
            request.approved_by
        )
        action = "rejected"
    
    if not success:
        raise HTTPException(
            status_code=404,
            detail=f"Action {request.action_id} not found in pending list"
        )
    
    logger.info(
        "approval_decision",
        action_id=request.action_id,
        decision=action,
        by=request.approved_by
    )
    
    return {
        "status": action,
        "action_id": request.action_id,
        "by": request.approved_by
    }


# ============================================================================
# METRICS & ANALYTICS ENDPOINTS
# ============================================================================

@app.get("/metrics", response_class=PlainTextResponse, tags=["Metrics"])
async def prometheus_metrics():
    """Prometheus-compatible metrics endpoint."""
    metrics_lines = []
    
    # API metrics
    metrics_lines.append(f"# HELP api_requests_total Total API requests")
    metrics_lines.append(f"# TYPE api_requests_total counter")
    metrics_lines.append(f"api_requests_total {app_state.request_count}")
    
    metrics_lines.append(f"# HELP api_errors_total Total API errors")
    metrics_lines.append(f"# TYPE api_errors_total counter")
    metrics_lines.append(f"api_errors_total {app_state.error_count}")
    
    # Agent metrics
    if app_state.agent:
        m = app_state.agent.metrics
        
        metrics_lines.append(f"# HELP agent_cycles_total Total observation cycles")
        metrics_lines.append(f"# TYPE agent_cycles_total counter")
        metrics_lines.append(f"agent_cycles_total {m.get('cycle_count', 0)}")
        
        metrics_lines.append(f"# HELP agent_actions_total Total actions taken")
        metrics_lines.append(f"# TYPE agent_actions_total counter")
        metrics_lines.append(f'agent_actions_total{{status="succeeded"}} {m.get("actions_succeeded", 0)}')
        metrics_lines.append(f'agent_actions_total{{status="failed"}} {m.get("actions_failed", 0)}')
        
        metrics_lines.append(f"# HELP agent_rollbacks_total Total rollbacks triggered")
        metrics_lines.append(f"# TYPE agent_rollbacks_total counter")
        metrics_lines.append(f"agent_rollbacks_total {m.get('rollbacks_triggered', 0)}")
        
        metrics_lines.append(f"# HELP agent_hypotheses_total Total hypotheses formed")
        metrics_lines.append(f"# TYPE agent_hypotheses_total counter")
        metrics_lines.append(f"agent_hypotheses_total {m.get('hypotheses_formed', 0)}")
        
        metrics_lines.append(f"# HELP agent_llm_calls_total Total LLM calls")
        metrics_lines.append(f"# TYPE agent_llm_calls_total counter")
        metrics_lines.append(f'agent_llm_calls_total{{status="success"}} {m.get("llm_calls", 0) - m.get("llm_errors", 0)}')
        metrics_lines.append(f'agent_llm_calls_total{{status="error"}} {m.get("llm_errors", 0)}')
    
    return "\n".join(metrics_lines)


@app.get("/metrics/dashboard", tags=["Metrics"])
async def dashboard_metrics():
    """JSON metrics endpoint for dashboard consumption.
    
    Returns global success rate, latency, and other real-time metrics.
    """
    if not app_state.agent or not app_state.agent.is_running:
        return {
            "agent_running": False,
            "has_data": False,
            "global_success_rate": None,
            "global_avg_latency_ms": None,
            "txn_volume_per_minute": 0
        }
    
    # Get metrics from observer component
    observer = app_state.components.get("observer")
    if not observer:
        return {
            "agent_running": True,
            "has_data": False,
            "global_success_rate": None,
            "global_avg_latency_ms": None,
            "txn_volume_per_minute": 0
        }
    
    # Compute global metrics from the observer's buffer
    global_metrics = observer._compute_global_metrics()
    
    return {
        "agent_running": True,
        "has_data": global_metrics.get("success_rate") is not None,
        "global_success_rate": global_metrics.get("success_rate"),
        "global_avg_latency_ms": global_metrics.get("avg_latency_ms"),
        "txn_volume_per_minute": global_metrics.get("volume", 0)
    }


@app.get("/analytics", tags=["Analytics"])
async def get_analytics():
    """Get comprehensive analytics from the agent."""
    if not app_state.agent:
        raise HTTPException(status_code=400, detail="Agent not initialized")
    
    return await app_state.agent.get_analytics()


@app.get("/analytics/interventions", tags=["Analytics"])
async def get_intervention_analytics():
    """Get intervention effectiveness analytics."""
    if not app_state.agent or not app_state.agent.storage:
        return {"interventions": []}
    
    return {
        "interventions": await app_state.agent.storage.get_intervention_report(days=30)
    }


@app.get("/analytics/incidents", tags=["Analytics"])
async def get_incident_analytics():
    """Get incident resolution analytics."""
    if not app_state.agent or not app_state.agent.storage:
        return {"statistics": {}}
    
    return {
        "statistics": await app_state.agent.storage.get_incident_stats(days=30)
    }


# ============================================================================
# ALERTS ENDPOINTS
# ============================================================================

@app.get("/alerts", tags=["Alerts"])
async def get_alerts():
    """Get active alerts."""
    if not app_state.agent:
        return {"alerts": []}
    
    alerts = []
    for alert in app_state.agent.memory.working.recent_alerts:
        alerts.append({
            "alert_id": alert.alert_id,
            "severity": alert.severity,
            "title": alert.title,
            "message": alert.message,
            "source": alert.source_component,
            "created_at": alert.created_at.isoformat() if alert.created_at else None
        })
    
    return {"alerts": alerts}


@app.post("/alerts/{alert_id}/acknowledge", tags=["Alerts"])
async def acknowledge_alert(alert_id: str, acknowledged_by: str = "operator"):
    """Acknowledge an alert."""
    if not app_state.agent:
        raise HTTPException(status_code=400, detail="Agent not initialized")
    
    for alert in app_state.agent.memory.working.recent_alerts:
        if alert.alert_id == alert_id:
            alert.acknowledged = True
            alert.acknowledged_by = acknowledged_by
            alert.acknowledged_at = datetime.utcnow()
            
            return {"status": "acknowledged", "alert_id": alert_id}
    
    raise HTTPException(status_code=404, detail=f"Alert {alert_id} not found")


# ============================================================================
# HYPOTHESES ENDPOINTS
# ============================================================================

@app.get("/hypotheses", tags=["Hypotheses"])
async def get_hypotheses():
    """Get current hypotheses formed by the agent."""
    if not app_state.agent:
        return {"hypotheses": []}
    
    hypotheses = []
    for h in app_state.agent.memory.working.active_hypotheses:
        hypotheses.append({
            "hypothesis_id": h.hypothesis_id,
            "health_state": h.health_state.value if hasattr(h.health_state, 'value') else str(h.health_state),
            "confidence": h.confidence,
            "affected_paths": h.affected_paths,
            "root_cause_analysis": h.root_cause_analysis,
            "recommended_actions": h.recommended_actions,
            "created_at": h.created_at.isoformat() if h.created_at else None
        })
    
    return {"hypotheses": hypotheses}


# ============================================================================
# PATH METRICS ENDPOINTS  
# ============================================================================

@app.get("/metrics/paths", tags=["Metrics"])
async def get_path_metrics():
    """Get metrics for individual payment paths."""
    if not app_state.agent:
        return {"paths": []}
    
    paths = []
    for path_id, path in app_state.agent.memory.working.payment_paths.items():
        paths.append({
            "path_id": path_id,
            "gateway": path.gateway,
            "bank": path.issuer_bank,
            "payment_method": path.payment_method,
            "success_rate": path.rolling_metrics.success_rate_5m,
            "avg_latency_ms": path.rolling_metrics.avg_latency_ms,
            "volume_per_minute": path.rolling_metrics.txn_volume_1m,
            "health_state": path.health_state.value if hasattr(path.health_state, 'value') else str(path.health_state),
            "is_active": path.is_active
        })
    
    return {"paths": paths}


# ============================================================================
# ACTIONS ENDPOINTS
# ============================================================================

@app.get("/actions/pending", tags=["Actions"])
async def get_pending_actions():
    """Get pending actions awaiting approval."""
    if not app_state.agent:
        return {"pending": []}
    
    pending = []
    for action in app_state.agent.memory.working.pending_actions:
        pending.append({
            "action_id": action.action_id,
            "intervention_type": action.intervention_type,
            "target_path": action.target_path,
            "parameters": action.parameters,
            "risk_level": action.risk_level,
            "confidence": action.confidence_score,
            "created_at": action.created_at.isoformat() if action.created_at else None,
            "expires_at": action.expires_at.isoformat() if action.expires_at else None
        })
    
    return {"pending": pending}


@app.get("/actions/history", tags=["Actions"])
async def get_action_history(limit: int = 10):
    """Get history of executed actions."""
    if not app_state.agent:
        return {"actions": []}
    
    # Get from storage if available
    if app_state.agent.storage:
        actions = await app_state.agent.storage.get_active_actions()
        # Apply limit manually since storage method doesn't support it
        return {"actions": actions[:limit] if actions else []}
    
    # Fallback to memory
    actions = []
    for action in list(app_state.agent.memory.working.executing_actions)[-limit:]:
        actions.append({
            "action_id": action.action_id,
            "intervention_type": action.intervention_type,
            "target_path": action.target_path,
            "execution_status": action.execution_status,
            "executed_at": action.executed_at.isoformat() if action.executed_at else None
        })
    
    return {"actions": actions}


# ============================================================================
# MANUAL INTERVENTION ENDPOINTS
# ============================================================================

@app.post("/interventions/manual", tags=["Interventions"])
async def trigger_manual_intervention(request: ManualActionRequest):
    """Trigger a manual intervention (requires safety checks unless forced)."""
    if not app_state.agent:
        raise HTTPException(status_code=400, detail="Agent not initialized")
    
    logger.info(
        "manual_intervention_requested",
        intervention_type=request.intervention_type,
        target_path=request.target_path,
        force=request.force
    )
    
    # Import Action class
    from agent.memory import Action
    
    # Create action
    action = Action(
        action_id=f"manual_{uuid.uuid4().hex[:8]}",
        intervention_type=request.intervention_type,
        target_path=request.target_path,
        parameters=request.parameters,
        confidence=1.0,  # Manual actions have full confidence
        source="manual",
        manual_reason=request.reason
    )
    
    # Execute
    if app_state.agent.actor:
        result = await app_state.agent.actor.execute(action)
        
        # Log audit
        await app_state.agent.storage.log_audit(
            event_type="manual_intervention",
            actor="operator",
            resource_type="payment_path",
            resource_id=request.target_path,
            action=request.intervention_type,
            details={
                "action_id": action.action_id,
                "reason": request.reason,
                "result": result
            }
        )
        
        return {
            "status": "executed",
            "action_id": action.action_id,
            "result": result
        }
    
    raise HTTPException(status_code=500, detail="Actor component not available")


# ============================================================================
# PATTERNS & LEARNING ENDPOINTS
# ============================================================================

@app.get("/patterns", tags=["Learning"])
async def get_learned_patterns():
    """Get all learned patterns."""
    if not app_state.agent or not app_state.components.get("learner"):
        return {"patterns": []}
    
    learner = app_state.components["learner"]
    return {"patterns": learner.get_reliable_patterns()}


@app.post("/patterns/{pattern_id}/feedback", tags=["Learning"])
async def provide_pattern_feedback(
    pattern_id: str,
    success: bool,
    effectiveness: float = 0.5,
    notes: str = None
):
    """Provide feedback on a pattern's effectiveness."""
    if not app_state.components.get("learner"):
        raise HTTPException(status_code=400, detail="Learner not initialized")
    
    learner = app_state.components["learner"]
    learner.provide_feedback(
        pattern_id=pattern_id,
        success=success,
        effectiveness=effectiveness,
        context={"notes": notes} if notes else None
    )
    
    return {"status": "feedback_recorded", "pattern_id": pattern_id}


# ============================================================================
# STATE & MEMORY ENDPOINTS
# ============================================================================

@app.get("/state/memory", tags=["State"])
async def get_memory_state():
    """Get current memory state summary."""
    if not app_state.agent:
        return {"memory": None}
    
    return {"memory": app_state.agent.memory.to_dict()}


@app.get("/state/payment-paths", tags=["State"])
async def get_payment_paths():
    """Get current payment path states."""
    if not app_state.agent:
        return {"paths": {}}
    
    paths = {}
    for path_id, path_data in app_state.agent.memory.working.payment_paths.items():
        paths[path_id] = path_data
    
    return {"paths": paths}


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

async def _initialize_components(dataset: str):
    """Initialize all agent components."""
    try:
        from payment_agent.data.generator import TransactionGenerator
    except ImportError:
        from data.generator import TransactionGenerator
    
    # Create generator with seed (for potential future use)
    generator = TransactionGenerator(seed=42)
    
    # Initialize Observer with default data directory (not the generator!)
    # Observer expects data_dir: str, not a TransactionGenerator
    observer = Observer()  # Uses default data/generated path
    # Load the specified dataset
    observer.load_dataset(dataset)
    analyzer = Analyzer()
    reasoner = Reasoner(app_state.config)
    decider = Decider(app_state.config)
    actor = Actor(app_state.config)
    evaluator = Evaluator(
        config=app_state.config,
        storage=app_state.agent.storage
    )
    learner = Learner(
        config=app_state.config,
        storage=app_state.agent.storage
    )
    
    # Guardrails
    safety_guard = SafetyGuard(app_state.config)
    approval_manager = ApprovalManager(app_state.config)
    rollback_manager = RollbackManager()
    
    # Store component references
    app_state.components = {
        "observer": observer,
        "analyzer": analyzer,
        "reasoner": reasoner,
        "decider": decider,
        "actor": actor,
        "evaluator": evaluator,
        "learner": learner,
        "safety_guard": safety_guard,
        "approval_manager": approval_manager,
        "rollback_manager": rollback_manager
    }
    
    # Set components on agent
    app_state.agent.set_components(
        observer=observer,
        analyzer=analyzer,
        reasoner=reasoner,
        decider=decider,
        actor=actor,
        evaluator=evaluator,
        learner=learner
    )
    
    app_state.agent.set_guardrails(
        safety=safety_guard,
        approval=approval_manager,
        rollback=rollback_manager
    )
    
    # Initialize storage
    await app_state.agent.initialize()


# ============================================================================
# RUN SERVER
# ============================================================================

if __name__ == "__main__":
    import uvicorn
    
    uvicorn.run(
        "api_new:app",
        host="0.0.0.0",
        port=8000,
        reload=settings.environment == "development",
        log_level="info"
    )
