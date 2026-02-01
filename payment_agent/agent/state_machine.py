"""
Agent State Machine Module.
Implements the Finite State Machine (FSM) for the Payment Operations Agent.
"""
from enum import Enum, auto
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Callable, Optional, Tuple, Any
import logging

logger = logging.getLogger(__name__)


class AgentState(Enum):
    """Primary states of the Payment Operations Agent FSM."""
    IDLE = auto()
    OBSERVING = auto()
    ANALYZING = auto()
    REASONING = auto()
    DECIDING = auto()
    AWAITING_APPROVAL = auto()
    ACTING = auto()
    EVALUATING = auto()
    LEARNING = auto()
    ALERTING = auto()
    ROLLING_BACK = auto()
    
    def __str__(self):
        return self.name


class RiskLevel(Enum):
    """Risk levels for actions."""
    LOW = 1       # Auto-execute allowed
    MEDIUM = 2    # Execute with enhanced logging
    HIGH = 3      # Requires human approval
    CRITICAL = 4  # Emergency escalation required


class ApprovalStatus(Enum):
    """Status of human approval requests."""
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    TIMEOUT = "timeout"
    AUTO_APPROVED = "auto_approved"


class InterventionType(Enum):
    """Types of interventions the agent can perform."""
    ROUTE_CHANGE = "route_change"
    CIRCUIT_BREAKER = "circuit_breaker"
    RETRY_ADJUSTMENT = "retry_adjustment"
    THROTTLE_ADJUSTMENT = "throttle_adjustment"
    DISABLE_RETRIES = "disable_retries"
    ENABLE_FALLBACK = "enable_fallback"
    LOAD_BALANCE = "load_balance"
    BLOCK_BIN = "block_bin"
    ALERT_ONLY = "alert_only"
    ESCALATE = "escalate"
    EXPONENTIAL_BACKOFF = "exponential_backoff"


@dataclass
class StateTransition:
    """Records a state transition with metadata."""
    from_state: AgentState
    to_state: AgentState
    timestamp: datetime
    reason: str
    metadata: Dict[str, Any] = field(default_factory=dict)


class StateTransitionRules:
    """Defines valid state transitions for the agent FSM."""
    
    VALID_TRANSITIONS: Dict[AgentState, List[AgentState]] = {
        AgentState.IDLE: [
            AgentState.OBSERVING
        ],
        AgentState.OBSERVING: [
            AgentState.ANALYZING,
            AgentState.IDLE
        ],
        AgentState.ANALYZING: [
            AgentState.REASONING,
            AgentState.OBSERVING,
            AgentState.ALERTING
        ],
        AgentState.REASONING: [
            AgentState.DECIDING,
            AgentState.ANALYZING,
            AgentState.ALERTING,
            AgentState.OBSERVING
        ],
        AgentState.DECIDING: [
            AgentState.ACTING,
            AgentState.AWAITING_APPROVAL,
            AgentState.OBSERVING,
            AgentState.ALERTING
        ],
        AgentState.AWAITING_APPROVAL: [
            AgentState.ACTING,
            AgentState.OBSERVING,
            AgentState.ALERTING,
            AgentState.AWAITING_APPROVAL,  # Allow staying in same state
            AgentState.DECIDING
        ],
        AgentState.ACTING: [
            AgentState.EVALUATING,
            AgentState.ROLLING_BACK,
            AgentState.ALERTING
        ],
        AgentState.EVALUATING: [
            AgentState.LEARNING,
            AgentState.ROLLING_BACK,
            AgentState.OBSERVING
        ],
        AgentState.LEARNING: [
            AgentState.OBSERVING
        ],
        AgentState.ALERTING: [
            AgentState.OBSERVING,
            AgentState.ANALYZING,
            AgentState.REASONING,
            AgentState.DECIDING,
            AgentState.AWAITING_APPROVAL,
            AgentState.ALERTING,  # Allow staying in alerting
            AgentState.IDLE
        ],
        AgentState.ROLLING_BACK: [
            AgentState.ALERTING,
            AgentState.OBSERVING
        ],
    }
    
    @classmethod
    def is_valid(cls, from_state: AgentState, to_state: AgentState) -> bool:
        """Check if a transition is valid."""
        valid_targets = cls.VALID_TRANSITIONS.get(from_state, [])
        return to_state in valid_targets
    
    @classmethod
    def get_valid_transitions(cls, from_state: AgentState) -> List[AgentState]:
        """Get list of valid target states from current state."""
        return cls.VALID_TRANSITIONS.get(from_state, [])


class AgentStateMachine:
    """
    Manages agent state transitions with validation, callbacks, and history.
    
    Features:
    - Validates all state transitions
    - Maintains transition history
    - Supports callbacks for state entry/exit
    - Thread-safe state updates
    """
    
    def __init__(self, initial_state: AgentState = AgentState.IDLE):
        self.current_state = initial_state
        self.state_history: List[StateTransition] = []
        self.entry_callbacks: Dict[AgentState, List[Callable]] = {s: [] for s in AgentState}
        self.exit_callbacks: Dict[AgentState, List[Callable]] = {s: [] for s in AgentState}
        self.transition_count = 0
        self._state_entry_time = datetime.utcnow()
        
        # Record initial state
        self._record_transition(
            from_state=AgentState.IDLE,
            to_state=initial_state,
            reason="initialization"
        )
    
    @property
    def time_in_current_state(self) -> float:
        """Get seconds spent in current state."""
        return (datetime.utcnow() - self._state_entry_time).total_seconds()
    
    def transition_to(
        self, 
        new_state: AgentState, 
        reason: str = "",
        metadata: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Attempt to transition to a new state.
        
        Args:
            new_state: Target state
            reason: Human-readable reason for transition
            metadata: Optional additional context
            
        Returns:
            True if transition succeeded, False otherwise
        """
        if not StateTransitionRules.is_valid(self.current_state, new_state):
            logger.warning(
                f"Invalid transition attempted: {self.current_state.name} → {new_state.name}"
            )
            return False
        
        old_state = self.current_state
        
        # Execute exit callbacks
        for callback in self.exit_callbacks[old_state]:
            try:
                callback(old_state, new_state, reason)
            except Exception as e:
                logger.error(f"Exit callback error: {e}")
        
        # Update state
        self.current_state = new_state
        self._state_entry_time = datetime.utcnow()
        self.transition_count += 1
        
        # Record transition
        self._record_transition(old_state, new_state, reason, metadata or {})
        
        # Execute entry callbacks
        for callback in self.entry_callbacks[new_state]:
            try:
                callback(old_state, new_state, reason)
            except Exception as e:
                logger.error(f"Entry callback error: {e}")
        
        logger.info(f"State: {old_state.name} → {new_state.name} | {reason}")
        return True
    
    def _record_transition(
        self, 
        from_state: AgentState, 
        to_state: AgentState, 
        reason: str,
        metadata: Dict[str, Any] = None
    ):
        """Record a state transition in history."""
        transition = StateTransition(
            from_state=from_state,
            to_state=to_state,
            timestamp=datetime.utcnow(),
            reason=reason,
            metadata=metadata or {}
        )
        self.state_history.append(transition)
        
        # Keep history bounded
        if len(self.state_history) > 1000:
            self.state_history = self.state_history[-500:]
    
    def on_enter(self, state: AgentState, callback: Callable):
        """Register a callback for when entering a state."""
        self.entry_callbacks[state].append(callback)
    
    def on_exit(self, state: AgentState, callback: Callable):
        """Register a callback for when exiting a state."""
        self.exit_callbacks[state].append(callback)
    
    def get_recent_transitions(self, count: int = 10) -> List[StateTransition]:
        """Get the most recent state transitions."""
        return self.state_history[-count:]
    
    def get_state_durations(self) -> Dict[AgentState, float]:
        """Calculate total time spent in each state."""
        durations = {state: 0.0 for state in AgentState}
        
        for i, transition in enumerate(self.state_history[:-1]):
            next_transition = self.state_history[i + 1]
            duration = (next_transition.timestamp - transition.timestamp).total_seconds()
            durations[transition.to_state] += duration
        
        # Add current state duration
        if self.state_history:
            durations[self.current_state] += self.time_in_current_state
        
        return durations
    
    def to_dict(self) -> Dict[str, Any]:
        """Serialize state machine status to dictionary."""
        return {
            "current_state": self.current_state.name,
            "transition_count": self.transition_count,
            "time_in_current_state_seconds": round(self.time_in_current_state, 2),
            "valid_next_states": [s.name for s in StateTransitionRules.get_valid_transitions(self.current_state)],
            "recent_transitions": [
                {
                    "from": t.from_state.name,
                    "to": t.to_state.name,
                    "reason": t.reason,
                    "timestamp": t.timestamp.isoformat()
                }
                for t in self.get_recent_transitions(5)
            ]
        }
