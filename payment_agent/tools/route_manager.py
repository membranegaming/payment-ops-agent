"""
Route Manager Tool.
Manages traffic routing and load balancing for payment paths.
"""
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field
import logging
import random

logger = logging.getLogger(__name__)


@dataclass
class RouteWeight:
    """Weight configuration for a payment route."""
    path_id: str
    weight: float = 1.0              # 0.0 to 1.0
    is_fallback: bool = False
    enabled: bool = True
    last_updated: datetime = field(default_factory=datetime.utcnow)
    updated_by: str = "system"
    reason: str = ""
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "path_id": self.path_id,
            "weight": self.weight,
            "is_fallback": self.is_fallback,
            "enabled": self.enabled,
            "last_updated": self.last_updated.isoformat(),
            "updated_by": self.updated_by
        }


@dataclass
class RoutingDecision:
    """Result of a routing decision."""
    selected_path: str
    available_paths: List[str]
    decision_reason: str
    timestamp: datetime = field(default_factory=datetime.utcnow)


class RouteManager:
    """
    Manages traffic routing across payment paths.
    
    Features:
    - Weighted random routing
    - Fallback path selection
    - Dynamic weight adjustment
    - Route history tracking
    """
    
    def __init__(self):
        self.routes: Dict[str, RouteWeight] = {}
        self.fallback_routes: Dict[str, List[str]] = {}  # path_id -> [fallback_ids]
        self.routing_history: List[RoutingDecision] = []
    
    def register_route(
        self, 
        path_id: str, 
        weight: float = 1.0,
        is_fallback: bool = False,
        fallback_for: List[str] = None
    ):
        """Register a new route."""
        self.routes[path_id] = RouteWeight(
            path_id=path_id,
            weight=weight,
            is_fallback=is_fallback
        )
        
        # Register as fallback for other routes
        if fallback_for:
            for primary_id in fallback_for:
                if primary_id not in self.fallback_routes:
                    self.fallback_routes[primary_id] = []
                self.fallback_routes[primary_id].append(path_id)
        
        logger.info(f"Route registered: {path_id} weight={weight}")
    
    def select_route(self, candidate_paths: List[str]) -> RoutingDecision:
        """Select a route from candidates using weighted random selection."""
        # Filter to enabled routes with weight > 0
        available = [
            self.routes.get(p, RouteWeight(path_id=p))
            for p in candidate_paths
            if self.routes.get(p, RouteWeight(path_id=p)).enabled
            and self.routes.get(p, RouteWeight(path_id=p)).weight > 0
        ]
        
        if not available:
            # Try fallbacks
            for path_id in candidate_paths:
                if path_id in self.fallback_routes:
                    for fallback_id in self.fallback_routes[path_id]:
                        if (fallback_id in self.routes 
                            and self.routes[fallback_id].enabled):
                            available.append(self.routes[fallback_id])
                            break
        
        if not available:
            # Last resort: return first candidate
            decision = RoutingDecision(
                selected_path=candidate_paths[0] if candidate_paths else "",
                available_paths=candidate_paths,
                decision_reason="no_available_routes_defaulting"
            )
            self._log_decision(decision)
            return decision
        
        # Weighted random selection
        total_weight = sum(r.weight for r in available)
        if total_weight == 0:
            selected = random.choice(available)
        else:
            r = random.uniform(0, total_weight)
            cumulative = 0
            selected = available[0]
            for route in available:
                cumulative += route.weight
                if r <= cumulative:
                    selected = route
                    break
        
        decision = RoutingDecision(
            selected_path=selected.path_id,
            available_paths=[r.path_id for r in available],
            decision_reason=f"weighted_selection_weight={selected.weight}"
        )
        self._log_decision(decision)
        
        return decision
    
    def adjust_weight(
        self, 
        path_id: str, 
        new_weight: float,
        reason: str = "",
        updated_by: str = "agent"
    ):
        """Adjust the weight of a route."""
        if path_id not in self.routes:
            self.routes[path_id] = RouteWeight(path_id=path_id)
        
        old_weight = self.routes[path_id].weight
        self.routes[path_id].weight = max(0.0, min(1.0, new_weight))
        self.routes[path_id].last_updated = datetime.utcnow()
        self.routes[path_id].updated_by = updated_by
        self.routes[path_id].reason = reason
        
        logger.info(
            f"Route weight adjusted: {path_id} {old_weight:.2f} -> {new_weight:.2f} "
            f"reason={reason}"
        )
    
    def redirect_traffic(
        self, 
        from_path: str, 
        to_path: str,
        percentage: float = 100.0,
        reason: str = ""
    ):
        """Redirect traffic from one path to another."""
        # Reduce weight of from_path
        from_weight = 1.0 - (percentage / 100.0)
        self.adjust_weight(from_path, from_weight, f"redirect_to_{to_path}", "agent")
        
        # Increase weight of to_path
        to_weight = percentage / 100.0
        if to_path in self.routes:
            current = self.routes[to_path].weight
            self.adjust_weight(to_path, min(1.0, current + to_weight), reason, "agent")
        else:
            self.register_route(to_path, to_weight)
        
        logger.info(f"Traffic redirect: {from_path} -> {to_path} ({percentage}%)")
    
    def disable_route(self, path_id: str, reason: str = ""):
        """Disable a route completely."""
        if path_id in self.routes:
            self.routes[path_id].enabled = False
            self.routes[path_id].reason = reason
            self.routes[path_id].last_updated = datetime.utcnow()
            logger.info(f"Route disabled: {path_id} reason={reason}")
    
    def enable_route(self, path_id: str):
        """Re-enable a route."""
        if path_id in self.routes:
            self.routes[path_id].enabled = True
            self.routes[path_id].last_updated = datetime.utcnow()
            logger.info(f"Route enabled: {path_id}")
    
    def reset_route(self, path_id: str):
        """Reset route to default state."""
        if path_id in self.routes:
            self.routes[path_id].weight = 1.0
            self.routes[path_id].enabled = True
            self.routes[path_id].last_updated = datetime.utcnow()
            self.routes[path_id].reason = "reset"
            logger.info(f"Route reset: {path_id}")
    
    def _log_decision(self, decision: RoutingDecision):
        """Log routing decision."""
        self.routing_history.append(decision)
        if len(self.routing_history) > 1000:
            self.routing_history = self.routing_history[-500:]
    
    def get_all_routes(self) -> Dict[str, Dict]:
        """Get all route configurations."""
        return {
            path_id: route.to_dict()
            for path_id, route in self.routes.items()
        }
    
    def get_route_stats(self) -> Dict[str, Any]:
        """Get routing statistics."""
        enabled = sum(1 for r in self.routes.values() if r.enabled)
        disabled = len(self.routes) - enabled
        
        return {
            "total_routes": len(self.routes),
            "enabled_routes": enabled,
            "disabled_routes": disabled,
            "recent_decisions": len(self.routing_history)
        }
