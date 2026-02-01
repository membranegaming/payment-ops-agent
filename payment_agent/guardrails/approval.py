"""
Approval Manager Module.
Manages human-in-the-loop approval workflows.
"""
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Callable
from dataclasses import dataclass, field
import logging

from payment_agent.agent.memory import Action

logger = logging.getLogger(__name__)


@dataclass
class ApprovalRequest:
    """A request for human approval."""
    request_id: str
    action: Action
    created_at: datetime = field(default_factory=datetime.utcnow)
    expires_at: Optional[datetime] = None
    status: str = "pending"  # pending | approved | rejected | expired
    reviewed_by: Optional[str] = None
    reviewed_at: Optional[datetime] = None
    review_notes: str = ""
    priority: int = 1  # 1=low, 2=medium, 3=high
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "request_id": self.request_id,
            "action_id": self.action.action_id,
            "action_type": self.action.intervention_type,
            "target_paths": self.action.target_path_ids,
            "risk_level": self.action.risk_level,
            "confidence": self.action.confidence_score,
            "created_at": self.created_at.isoformat(),
            "expires_at": self.expires_at.isoformat() if self.expires_at else None,
            "status": self.status,
            "reviewed_by": self.reviewed_by,
            "priority": self.priority
        }


class ApprovalManager:
    """
    Manages approval workflows for high-risk actions.
    
    Features:
    - Queue pending approvals
    - Expiration handling
    - Approval/rejection with audit
    - Priority ordering
    - Callback notifications
    """
    
    def __init__(self, default_timeout_seconds: int = 300):
        self.default_timeout = default_timeout_seconds
        self.pending_requests: Dict[str, ApprovalRequest] = {}
        self.completed_requests: List[ApprovalRequest] = []
        self.request_counter = 0
        
        # Callbacks for UI notifications
        self.on_approval_requested: Optional[Callable] = None
        self.on_approval_completed: Optional[Callable] = None
    
    def request_approval(
        self, 
        action: Action,
        timeout_seconds: int = None,
        priority: int = None
    ) -> ApprovalRequest:
        """
        Create a new approval request.
        
        Args:
            action: The action requiring approval
            timeout_seconds: Optional custom timeout
            priority: 1=low, 2=medium, 3=high
            
        Returns:
            The created ApprovalRequest
        """
        self.request_counter += 1
        
        # Calculate expiration
        timeout = timeout_seconds or self.default_timeout
        expires_at = datetime.utcnow() + timedelta(seconds=timeout)
        
        # Determine priority based on risk level if not provided
        if priority is None:
            priority = {
                "LOW": 1,
                "MEDIUM": 2,
                "HIGH": 3,
                "CRITICAL": 3
            }.get(action.risk_level, 2)
        
        request = ApprovalRequest(
            request_id=f"apr_{self.request_counter}",
            action=action,
            expires_at=expires_at,
            priority=priority
        )
        
        self.pending_requests[request.request_id] = request
        
        logger.info(
            f"Approval requested: {request.request_id} for {action.intervention_type} "
            f"(priority={priority}, expires={expires_at.isoformat()})"
        )
        
        # Notify callback
        if self.on_approval_requested:
            self.on_approval_requested(request)
        
        return request
    
    def approve(
        self, 
        request_id: str,
        approved_by: str = "operator",
        notes: str = ""
    ) -> bool:
        """Approve a pending request."""
        if request_id not in self.pending_requests:
            logger.warning(f"Approval request not found: {request_id}")
            return False
        
        request = self.pending_requests.pop(request_id)
        request.status = "approved"
        request.reviewed_by = approved_by
        request.reviewed_at = datetime.utcnow()
        request.review_notes = notes
        
        # Update the action
        request.action.approval_status = "approved"
        request.action.approved_by = approved_by
        request.action.approved_at = request.reviewed_at
        
        self.completed_requests.append(request)
        
        logger.info(f"Approval granted: {request_id} by {approved_by}")
        
        if self.on_approval_completed:
            self.on_approval_completed(request, "approved")
        
        return True
    
    def reject(
        self, 
        request_id: str,
        rejected_by: str = "operator",
        notes: str = ""
    ) -> bool:
        """Reject a pending request."""
        if request_id not in self.pending_requests:
            logger.warning(f"Approval request not found: {request_id}")
            return False
        
        request = self.pending_requests.pop(request_id)
        request.status = "rejected"
        request.reviewed_by = rejected_by
        request.reviewed_at = datetime.utcnow()
        request.review_notes = notes
        
        request.action.approval_status = "rejected"
        
        self.completed_requests.append(request)
        
        logger.info(f"Approval rejected: {request_id} by {rejected_by}")
        
        if self.on_approval_completed:
            self.on_approval_completed(request, "rejected")
        
        return True
    
    def check_expirations(self) -> List[ApprovalRequest]:
        """Check for and handle expired requests."""
        now = datetime.utcnow()
        expired = []
        
        for request_id, request in list(self.pending_requests.items()):
            if request.expires_at and now > request.expires_at:
                request.status = "expired"
                request.action.approval_status = "timeout"
                
                self.pending_requests.pop(request_id)
                self.completed_requests.append(request)
                expired.append(request)
                
                logger.info(f"Approval expired: {request_id}")
        
        return expired
    
    def get_pending_requests(self, sort_by_priority: bool = True) -> List[Dict]:
        """Get all pending approval requests."""
        requests = list(self.pending_requests.values())
        
        if sort_by_priority:
            requests.sort(key=lambda r: (-r.priority, r.created_at))
        
        return [r.to_dict() for r in requests]
    
    def get_request(self, request_id: str) -> Optional[ApprovalRequest]:
        """Get a specific request."""
        return self.pending_requests.get(request_id)
    
    def get_completed_requests(self, limit: int = 50) -> List[Dict]:
        """Get recent completed requests."""
        return [r.to_dict() for r in self.completed_requests[-limit:]]
    
    def get_stats(self) -> Dict[str, Any]:
        """Get approval statistics."""
        completed = self.completed_requests
        approved = [r for r in completed if r.status == "approved"]
        rejected = [r for r in completed if r.status == "rejected"]
        expired = [r for r in completed if r.status == "expired"]
        
        return {
            "pending_count": len(self.pending_requests),
            "total_completed": len(completed),
            "approved_count": len(approved),
            "rejected_count": len(rejected),
            "expired_count": len(expired),
            "approval_rate": len(approved) / len(completed) if completed else 0
        }
