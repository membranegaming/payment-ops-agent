"""
Circuit Breaker Tool.
Manages circuit breaker states for payment paths.
"""
from datetime import datetime, timedelta
from typing import Dict, Optional, Any
from dataclasses import dataclass, field
from enum import Enum
import logging

logger = logging.getLogger(__name__)


class CircuitState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"       # Normal operation
    OPEN = "open"           # Blocking requests
    HALF_OPEN = "half_open" # Testing recovery


@dataclass
class CircuitBreakerConfig:
    """Configuration for circuit breaker."""
    failure_threshold: int = 5           # Failures before opening
    success_threshold: int = 3           # Successes to close from half-open
    timeout_seconds: int = 300           # Duration to stay open
    half_open_max_requests: int = 10     # Requests allowed in half-open


@dataclass
class CircuitStatus:
    """Status of a circuit breaker."""
    path_id: str
    state: CircuitState = CircuitState.CLOSED
    failure_count: int = 0
    success_count: int = 0
    opened_at: Optional[datetime] = None
    closes_at: Optional[datetime] = None
    last_failure_at: Optional[datetime] = None
    half_open_requests: int = 0
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "path_id": self.path_id,
            "state": self.state.value,
            "failure_count": self.failure_count,
            "success_count": self.success_count,
            "opened_at": self.opened_at.isoformat() if self.opened_at else None,
            "closes_at": self.closes_at.isoformat() if self.closes_at else None
        }


class CircuitBreaker:
    """
    Circuit breaker pattern implementation for payment paths.
    
    States:
    - CLOSED: Normal operation, tracking failures
    - OPEN: Blocking all requests after failures exceed threshold
    - HALF_OPEN: Testing if path has recovered
    """
    
    def __init__(self, config: CircuitBreakerConfig = None):
        self.config = config or CircuitBreakerConfig()
        self.circuits: Dict[str, CircuitStatus] = {}
    
    def get_circuit(self, path_id: str) -> CircuitStatus:
        """Get or create circuit status for a path."""
        if path_id not in self.circuits:
            self.circuits[path_id] = CircuitStatus(path_id=path_id)
        return self.circuits[path_id]
    
    def can_proceed(self, path_id: str) -> bool:
        """Check if a request can proceed through the circuit."""
        circuit = self.get_circuit(path_id)
        
        if circuit.state == CircuitState.CLOSED:
            return True
        
        if circuit.state == CircuitState.OPEN:
            # Check if timeout has passed
            if circuit.closes_at and datetime.utcnow() >= circuit.closes_at:
                self._transition_to_half_open(circuit)
                return True
            return False
        
        if circuit.state == CircuitState.HALF_OPEN:
            # Allow limited requests
            if circuit.half_open_requests < self.config.half_open_max_requests:
                circuit.half_open_requests += 1
                return True
            return False
        
        return True
    
    def record_success(self, path_id: str):
        """Record a successful transaction."""
        circuit = self.get_circuit(path_id)
        
        if circuit.state == CircuitState.HALF_OPEN:
            circuit.success_count += 1
            if circuit.success_count >= self.config.success_threshold:
                self._transition_to_closed(circuit)
        elif circuit.state == CircuitState.CLOSED:
            # Reset failure count on success
            circuit.failure_count = 0
    
    def record_failure(self, path_id: str):
        """Record a failed transaction."""
        circuit = self.get_circuit(path_id)
        now = datetime.utcnow()
        
        circuit.failure_count += 1
        circuit.last_failure_at = now
        
        if circuit.state == CircuitState.CLOSED:
            if circuit.failure_count >= self.config.failure_threshold:
                self._transition_to_open(circuit)
        elif circuit.state == CircuitState.HALF_OPEN:
            # Any failure in half-open returns to open
            self._transition_to_open(circuit)
    
    def force_open(self, path_id: str, duration_seconds: int = None):
        """Force open a circuit (agent intervention)."""
        circuit = self.get_circuit(path_id)
        duration = duration_seconds or self.config.timeout_seconds
        
        circuit.state = CircuitState.OPEN
        circuit.opened_at = datetime.utcnow()
        circuit.closes_at = circuit.opened_at + timedelta(seconds=duration)
        
        logger.info(f"Circuit FORCE OPENED: {path_id} for {duration}s")
    
    def force_close(self, path_id: str):
        """Force close a circuit (reset to normal)."""
        circuit = self.get_circuit(path_id)
        self._transition_to_closed(circuit)
        logger.info(f"Circuit FORCE CLOSED: {path_id}")
    
    def _transition_to_open(self, circuit: CircuitStatus):
        """Transition circuit to OPEN state."""
        circuit.state = CircuitState.OPEN
        circuit.opened_at = datetime.utcnow()
        circuit.closes_at = circuit.opened_at + timedelta(seconds=self.config.timeout_seconds)
        logger.info(f"Circuit OPENED: {circuit.path_id}")
    
    def _transition_to_half_open(self, circuit: CircuitStatus):
        """Transition circuit to HALF_OPEN state."""
        circuit.state = CircuitState.HALF_OPEN
        circuit.success_count = 0
        circuit.half_open_requests = 0
        logger.info(f"Circuit HALF-OPEN: {circuit.path_id}")
    
    def _transition_to_closed(self, circuit: CircuitStatus):
        """Transition circuit to CLOSED state."""
        circuit.state = CircuitState.CLOSED
        circuit.failure_count = 0
        circuit.success_count = 0
        circuit.opened_at = None
        circuit.closes_at = None
        circuit.half_open_requests = 0
        logger.info(f"Circuit CLOSED: {circuit.path_id}")
    
    def get_all_statuses(self) -> Dict[str, Dict]:
        """Get status of all circuits."""
        return {
            path_id: circuit.to_dict()
            for path_id, circuit in self.circuits.items()
        }
    
    def get_open_circuits(self) -> list:
        """Get list of open circuits."""
        return [
            circuit.to_dict()
            for circuit in self.circuits.values()
            if circuit.state != CircuitState.CLOSED
        ]
