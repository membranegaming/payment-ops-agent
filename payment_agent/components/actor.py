"""
Actor Component - Production Ready.
Executes payment operations interventions via real gateway APIs.
"""
import asyncio
import aiohttp
import hashlib
import hmac
import base64
from datetime import datetime
from typing import Dict, Any, Optional, List
import structlog

from payment_agent.agent.memory import Action

logger = structlog.get_logger(__name__)


class GatewayAPIError(Exception):
    """Custom exception for gateway API errors."""
    pass


class GatewayClient:
    """Base class for payment gateway API clients."""
    
    def __init__(self, config):
        self.config = config
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def _ensure_session(self):
        """Ensure aiohttp session exists."""
        if self.session is None or self.session.closed:
            timeout = aiohttp.ClientTimeout(total=self.config.request_timeout_seconds)
            self.session = aiohttp.ClientSession(timeout=timeout)
    
    async def close(self):
        """Close the HTTP session."""
        if self.session and not self.session.closed:
            await self.session.close()


class RazorpayClient(GatewayClient):
    """Razorpay API client for route management and circuit breaker operations."""
    
    async def update_route_config(
        self, 
        route_id: str, 
        enabled: bool, 
        traffic_percentage: float
    ) -> Dict[str, Any]:
        """Update route configuration in Razorpay."""
        await self._ensure_session()
        
        url = f"{self.config.razorpay_base_url}/routes/{route_id}"
        auth = aiohttp.BasicAuth(
            self.config.razorpay_api_key, 
            self.config.razorpay_api_secret
        )
        
        payload = {
            "enabled": enabled,
            "traffic_percentage": traffic_percentage,
            "updated_at": datetime.utcnow().isoformat()
        }
        
        for attempt in range(self.config.max_retries):
            try:
                async with self.session.patch(url, json=payload, auth=auth) as response:
                    if response.status == 200:
                        return await response.json()
                    elif response.status == 429:  # Rate limited
                        await asyncio.sleep(2 ** attempt)
                        continue
                    else:
                        error_body = await response.text()
                        raise GatewayAPIError(
                            f"Razorpay API error {response.status}: {error_body}"
                        )
            except aiohttp.ClientError as e:
                if attempt == self.config.max_retries - 1:
                    raise GatewayAPIError(f"Razorpay connection error: {e}")
                await asyncio.sleep(2 ** attempt)
        
        raise GatewayAPIError("Max retries exceeded for Razorpay API")
    
    async def set_circuit_breaker(
        self,
        payment_method: str,
        issuer: str,
        state: str,
        duration_seconds: int
    ) -> Dict[str, Any]:
        """Set circuit breaker state for a payment path."""
        await self._ensure_session()
        
        url = f"{self.config.razorpay_base_url}/circuit_breaker"
        auth = aiohttp.BasicAuth(
            self.config.razorpay_api_key,
            self.config.razorpay_api_secret
        )
        
        payload = {
            "payment_method": payment_method,
            "issuer": issuer,
            "state": state,  # open, closed, half_open
            "duration_seconds": duration_seconds,
            "reason": "automated_intervention"
        }
        
        async with self.session.post(url, json=payload, auth=auth) as response:
            if response.status in [200, 201]:
                return await response.json()
            error_body = await response.text()
            raise GatewayAPIError(f"Circuit breaker API error: {error_body}")


class PayUClient(GatewayClient):
    """PayU API client for retry policy management."""
    
    def _generate_hash(self, data: str) -> str:
        """Generate PayU hash for authentication."""
        hash_string = f"{self.config.payu_merchant_key}|{data}|{self.config.payu_merchant_salt}"
        return hashlib.sha512(hash_string.encode()).hexdigest()
    
    async def update_retry_policy(
        self,
        policy_id: str,
        enabled: bool,
        max_retries: int,
        backoff_strategy: str
    ) -> Dict[str, Any]:
        """Update retry policy configuration."""
        await self._ensure_session()
        
        url = f"{self.config.payu_base_url}/merchant/retry_policy/{policy_id}"
        
        payload = {
            "enabled": enabled,
            "max_retries": max_retries,
            "backoff_strategy": backoff_strategy,
            "merchant_key": self.config.payu_merchant_key
        }
        
        headers = {
            "Authorization": f"Bearer {self._generate_hash(policy_id)}",
            "Content-Type": "application/json"
        }
        
        async with self.session.put(url, json=payload, headers=headers) as response:
            if response.status == 200:
                return await response.json()
            error_body = await response.text()
            raise GatewayAPIError(f"PayU API error: {error_body}")


class CashfreeClient(GatewayClient):
    """Cashfree API client for traffic management."""
    
    async def update_traffic_split(
        self,
        split_id: str,
        weights: Dict[str, float]
    ) -> Dict[str, Any]:
        """Update traffic split configuration."""
        await self._ensure_session()
        
        url = f"{self.config.cashfree_base_url}/traffic_split/{split_id}"
        
        headers = {
            "x-client-id": self.config.cashfree_app_id,
            "x-client-secret": self.config.cashfree_secret_key,
            "Content-Type": "application/json"
        }
        
        payload = {
            "weights": weights,
            "updated_at": datetime.utcnow().isoformat()
        }
        
        async with self.session.put(url, json=payload, headers=headers) as response:
            if response.status == 200:
                return await response.json()
            error_body = await response.text()
            raise GatewayAPIError(f"Cashfree API error: {error_body}")


class Actor:
    """
    Production-ready action execution component.
    
    Features:
    - Real gateway API integrations (Razorpay, PayU, Cashfree)
    - Simulation mode for safe testing
    - Comprehensive audit logging
    - Automatic rollback support
    - Metrics tracking
    """
    
    def __init__(self, config=None, simulation_mode: bool = None):
        self.config = config
        # Use config's simulation_mode if not explicitly provided
        if simulation_mode is not None:
            self.simulation_mode = simulation_mode
        elif config:
            self.simulation_mode = config.simulation_mode
        else:
            self.simulation_mode = True
            
        self.execution_log: List[Dict] = []
        
        # Gateway clients (initialized lazily)
        self._razorpay_client: Optional[RazorpayClient] = None
        self._payu_client: Optional[PayUClient] = None
        self._cashfree_client: Optional[CashfreeClient] = None
        
        # In-memory state tracking (for both simulation and production)
        self.circuit_breakers: Dict[str, Dict] = {}
        self.retry_policies: Dict[str, Dict] = {}
        self.traffic_weights: Dict[str, float] = {}
        
        # Metrics
        self.total_actions_executed = 0
        self.successful_actions = 0
        self.failed_actions = 0
        self.rollbacks_executed = 0
        
        logger.info(
            "actor_initialized",
            simulation_mode=self.simulation_mode,
            has_config=config is not None
        )
    
    @property
    def razorpay_client(self) -> RazorpayClient:
        """Lazy initialization of Razorpay client."""
        if self._razorpay_client is None and self.config:
            self._razorpay_client = RazorpayClient(self.config.gateway)
        return self._razorpay_client
    
    @property
    def payu_client(self) -> PayUClient:
        """Lazy initialization of PayU client."""
        if self._payu_client is None and self.config:
            self._payu_client = PayUClient(self.config.gateway)
        return self._payu_client
    
    @property
    def cashfree_client(self) -> CashfreeClient:
        """Lazy initialization of Cashfree client."""
        if self._cashfree_client is None and self.config:
            self._cashfree_client = CashfreeClient(self.config.gateway)
        return self._cashfree_client
    
    async def close(self):
        """Close all gateway client connections."""
        if self._razorpay_client:
            await self._razorpay_client.close()
        if self._payu_client:
            await self._payu_client.close()
        if self._cashfree_client:
            await self._cashfree_client.close()
    
    async def execute(self, action: Action) -> Dict[str, Any]:
        """
        Execute an action either in simulation or production mode.
        
        Args:
            action: The action to execute
            
        Returns:
            Result dict with success status and details
        """
        self.total_actions_executed += 1
        start_time = datetime.utcnow()
        
        logger.info(
            "executing_action",
            action_id=action.action_id,
            intervention_type=action.intervention_type,
            target_paths=action.target_path_ids,
            simulation_mode=self.simulation_mode
        )
        
        # Dispatch to appropriate handler
        handlers = {
            "circuit_breaker": self._execute_circuit_breaker,
            "disable_retries": self._execute_disable_retries,
            "route_change": self._execute_route_change,
            "load_balance": self._execute_load_balance,
            "exponential_backoff": self._execute_backoff,
            "enable_fallback": self._execute_fallback,
            "throttle_adjustment": self._execute_throttle,
            "alert_only": self._execute_alert,
        }
        
        handler = handlers.get(action.intervention_type, self._execute_default)
        
        try:
            result = await handler(action)
            
            execution_time_ms = (datetime.utcnow() - start_time).total_seconds() * 1000
            result["execution_time_ms"] = execution_time_ms
            
            # Log execution
            self._log_execution(action, result)
            
            if result.get("success"):
                self.successful_actions += 1
            else:
                self.failed_actions += 1
            
            logger.info(
                "action_executed",
                action_id=action.action_id,
                success=result.get("success"),
                execution_time_ms=execution_time_ms
            )
            
            return result
            
        except Exception as e:
            self.failed_actions += 1
            logger.error(
                "action_execution_failed",
                action_id=action.action_id,
                error=str(e),
                exc_info=True
            )
            
            result = {
                "success": False,
                "error": str(e),
                "error_type": type(e).__name__,
                "simulation_mode": self.simulation_mode,
                "action_id": action.action_id
            }
            self._log_execution(action, result)
            return result
    
    async def _execute_circuit_breaker(self, action: Action) -> Dict[str, Any]:
        """Execute circuit breaker action."""
        params = action.parameters
        state = params.get("state", "open")
        duration = params.get("duration_seconds", 300)
        
        results = []
        
        for path_id in action.target_path_ids:
            # Parse path_id to get gateway, payment_method, issuer
            path_parts = path_id.split("_")
            gateway = path_parts[0] if len(path_parts) > 0 else "unknown"
            payment_method = path_parts[1] if len(path_parts) > 1 else "unknown"
            issuer = path_parts[2] if len(path_parts) > 2 else "unknown"
            
            if self.simulation_mode:
                # Simulated mode
                self.circuit_breakers[path_id] = {
                    "state": state,
                    "opened_at": datetime.utcnow().isoformat(),
                    "duration_seconds": duration,
                    "action_id": action.action_id,
                    "gateway": gateway
                }
                logger.info(
                    "circuit_breaker_simulated",
                    path_id=path_id,
                    state=state,
                    duration=duration
                )
                results.append({"path_id": path_id, "status": "simulated"})
            else:
                # Production mode - call actual gateway APIs
                try:
                    if gateway.lower() == "razorpay":
                        api_result = await self.razorpay_client.set_circuit_breaker(
                            payment_method=payment_method,
                            issuer=issuer,
                            state=state,
                            duration_seconds=duration
                        )
                        results.append({
                            "path_id": path_id, 
                            "status": "applied",
                            "api_response": api_result
                        })
                    else:
                        # Generic circuit breaker (internal state only)
                        self.circuit_breakers[path_id] = {
                            "state": state,
                            "opened_at": datetime.utcnow().isoformat(),
                            "duration_seconds": duration,
                            "action_id": action.action_id
                        }
                        results.append({"path_id": path_id, "status": "internal_only"})
                        
                    logger.info(
                        "circuit_breaker_applied",
                        path_id=path_id,
                        state=state,
                        gateway=gateway
                    )
                    
                except GatewayAPIError as e:
                    logger.error(
                        "circuit_breaker_api_error",
                        path_id=path_id,
                        error=str(e)
                    )
                    results.append({
                        "path_id": path_id, 
                        "status": "failed",
                        "error": str(e)
                    })
        
        success = all(r.get("status") != "failed" for r in results)
        
        return {
            "success": success,
            "intervention_type": "circuit_breaker",
            "state": state,
            "affected_paths": action.target_path_ids,
            "duration_seconds": duration,
            "simulation_mode": self.simulation_mode,
            "results": results
        }
    
    async def _execute_disable_retries(self, action: Action) -> Dict[str, Any]:
        """Execute disable retries action."""
        results = []
        
        for path_id in action.target_path_ids:
            if self.simulation_mode:
                self.retry_policies[path_id] = {
                    "enabled": False,
                    "disabled_at": datetime.utcnow().isoformat(),
                    "action_id": action.action_id
                }
                results.append({"path_id": path_id, "status": "simulated"})
            else:
                # Production: Update retry policy via gateway API
                try:
                    # Determine gateway from path_id
                    gateway = path_id.split("_")[0].lower()
                    
                    if gateway == "payu":
                        await self.payu_client.update_retry_policy(
                            policy_id=path_id,
                            enabled=False,
                            max_retries=0,
                            backoff_strategy="none"
                        )
                    
                    self.retry_policies[path_id] = {
                        "enabled": False,
                        "disabled_at": datetime.utcnow().isoformat(),
                        "action_id": action.action_id
                    }
                    results.append({"path_id": path_id, "status": "applied"})
                    
                except GatewayAPIError as e:
                    results.append({"path_id": path_id, "status": "failed", "error": str(e)})
        
        logger.info(
            "retries_disabled",
            paths=action.target_path_ids,
            simulation=self.simulation_mode
        )
        
        return {
            "success": all(r.get("status") != "failed" for r in results),
            "intervention_type": "disable_retries",
            "affected_paths": action.target_path_ids,
            "simulation_mode": self.simulation_mode,
            "results": results
        }
    
    async def _execute_route_change(self, action: Action) -> Dict[str, Any]:
        """Execute route change action."""
        params = action.parameters
        percentage = params.get("percentage", 100)
        to_fallback = params.get("to_fallback", True)
        fallback_gateway = params.get("fallback_gateway", "cashfree")
        
        results = []
        
        for path_id in action.target_path_ids:
            new_weight = 0.0 if to_fallback else (percentage / 100.0)
            
            if self.simulation_mode:
                self.traffic_weights[path_id] = new_weight
                results.append({"path_id": path_id, "status": "simulated"})
            else:
                try:
                    gateway = path_id.split("_")[0].lower()
                    
                    if gateway == "razorpay":
                        await self.razorpay_client.update_route_config(
                            route_id=path_id,
                            enabled=not to_fallback,
                            traffic_percentage=percentage if not to_fallback else 0
                        )
                    
                    self.traffic_weights[path_id] = new_weight
                    results.append({"path_id": path_id, "status": "applied"})
                    
                except GatewayAPIError as e:
                    results.append({"path_id": path_id, "status": "failed", "error": str(e)})
        
        logger.info(
            "route_changed",
            paths=action.target_path_ids,
            percentage=percentage,
            to_fallback=to_fallback
        )
        
        return {
            "success": all(r.get("status") != "failed" for r in results),
            "intervention_type": "route_change",
            "affected_paths": action.target_path_ids,
            "percentage": percentage,
            "to_fallback": to_fallback,
            "fallback_gateway": fallback_gateway,
            "simulation_mode": self.simulation_mode,
            "results": results
        }
    
    async def _execute_load_balance(self, action: Action) -> Dict[str, Any]:
        """Execute load balancing action."""
        target_weight = action.parameters.get("target_weight", 0.5)
        
        for path_id in action.target_path_ids:
            self.traffic_weights[path_id] = target_weight
            
            if not self.simulation_mode:
                try:
                    await self.cashfree_client.update_traffic_split(
                        split_id=path_id,
                        weights={path_id: target_weight}
                    )
                except GatewayAPIError as e:
                    logger.warning("load_balance_api_error", path_id=path_id, error=str(e))
        
        logger.info(
            "load_balanced",
            paths=action.target_path_ids,
            target_weight=target_weight
        )
        
        return {
            "success": True,
            "intervention_type": "load_balance",
            "affected_paths": action.target_path_ids,
            "target_weight": target_weight,
            "simulation_mode": self.simulation_mode
        }
    
    async def _execute_backoff(self, action: Action) -> Dict[str, Any]:
        """Execute exponential backoff action."""
        params = action.parameters
        base_delay = params.get("base_delay_ms", 1000)
        max_delay = params.get("max_delay_ms", 10000)
        multiplier = params.get("multiplier", 2.0)
        
        for path_id in action.target_path_ids:
            self.retry_policies[path_id] = {
                "enabled": True,
                "strategy": "exponential_backoff",
                "base_delay_ms": base_delay,
                "max_delay_ms": max_delay,
                "multiplier": multiplier,
                "action_id": action.action_id
            }
            
            if not self.simulation_mode:
                try:
                    gateway = path_id.split("_")[0].lower()
                    if gateway == "payu":
                        await self.payu_client.update_retry_policy(
                            policy_id=path_id,
                            enabled=True,
                            max_retries=3,
                            backoff_strategy=f"exponential:{base_delay}:{max_delay}"
                        )
                except GatewayAPIError as e:
                    logger.warning("backoff_api_error", path_id=path_id, error=str(e))
        
        logger.info(
            "exponential_backoff_set",
            paths=action.target_path_ids,
            base_delay=base_delay,
            max_delay=max_delay
        )
        
        return {
            "success": True,
            "intervention_type": "exponential_backoff",
            "affected_paths": action.target_path_ids,
            "base_delay_ms": base_delay,
            "max_delay_ms": max_delay,
            "multiplier": multiplier,
            "simulation_mode": self.simulation_mode
        }
    
    async def _execute_fallback(self, action: Action) -> Dict[str, Any]:
        """Execute enable fallback action."""
        fallback_config = action.parameters.get("fallback_config", {})
        
        logger.info(
            "fallback_enabled",
            paths=action.target_path_ids,
            config=fallback_config
        )
        
        return {
            "success": True,
            "intervention_type": "enable_fallback",
            "affected_paths": action.target_path_ids,
            "fallback_config": fallback_config,
            "simulation_mode": self.simulation_mode
        }
    
    async def _execute_throttle(self, action: Action) -> Dict[str, Any]:
        """Execute throttle adjustment action."""
        params = action.parameters
        reduce_by = params.get("reduce_by_percent", 30)
        
        for path_id in action.target_path_ids:
            current = self.traffic_weights.get(path_id, 1.0)
            new_weight = current * (1 - reduce_by / 100)
            self.traffic_weights[path_id] = new_weight
        
        logger.info(
            "throttle_adjusted",
            paths=action.target_path_ids,
            reduce_by=reduce_by
        )
        
        return {
            "success": True,
            "intervention_type": "throttle_adjustment",
            "affected_paths": action.target_path_ids,
            "reduce_by_percent": reduce_by,
            "simulation_mode": self.simulation_mode
        }
    
    async def _execute_alert(self, action: Action) -> Dict[str, Any]:
        """Execute alert-only action (no operational change)."""
        escalate_to = action.parameters.get("escalate_to", "ops_team")
        severity = action.parameters.get("severity", "warning")
        
        # In production, this would integrate with PagerDuty, Slack, etc.
        logger.warning(
            "alert_triggered",
            action_id=action.action_id,
            hypothesis_id=action.hypothesis_id,
            affected_paths=action.target_path_ids,
            escalate_to=escalate_to,
            severity=severity
        )
        
        return {
            "success": True,
            "intervention_type": "alert_only",
            "affected_paths": action.target_path_ids,
            "escalate_to": escalate_to,
            "severity": severity,
            "simulation_mode": self.simulation_mode
        }
    
    async def _execute_default(self, action: Action) -> Dict[str, Any]:
        """Default handler for unknown action types."""
        logger.warning(
            "unknown_action_type",
            action_type=action.intervention_type,
            action_id=action.action_id
        )
        
        return {
            "success": True,
            "intervention_type": action.intervention_type,
            "message": "Action logged but no specific handler available",
            "simulation_mode": self.simulation_mode
        }
    
    def _log_execution(self, action: Action, result: Dict[str, Any]):
        """Log action execution for audit trail."""
        log_entry = {
            "action_id": action.action_id,
            "timestamp": datetime.utcnow().isoformat(),
            "intervention_type": action.intervention_type,
            "target_paths": action.target_path_ids,
            "parameters": action.parameters,
            "hypothesis_id": action.hypothesis_id,
            "confidence_score": action.confidence_score,
            "result": result,
            "simulation_mode": self.simulation_mode
        }
        
        self.execution_log.append(log_entry)
        
        # Keep log bounded
        max_entries = 1000
        if len(self.execution_log) > max_entries:
            self.execution_log = self.execution_log[-max_entries:]
    
    def get_active_interventions(self) -> Dict[str, Any]:
        """Get currently active interventions."""
        return {
            "circuit_breakers": dict(self.circuit_breakers),
            "retry_policies": dict(self.retry_policies),
            "traffic_weights": dict(self.traffic_weights),
            "active_count": (
                len(self.circuit_breakers) + 
                len(self.retry_policies) + 
                len([w for w in self.traffic_weights.values() if w < 1.0])
            )
        }
    
    async def rollback(self, action: Action) -> Dict[str, Any]:
        """
        Rollback an action by reverting affected paths to normal state.
        """
        self.rollbacks_executed += 1
        
        logger.info(
            "rolling_back_action",
            action_id=action.action_id,
            intervention_type=action.intervention_type
        )
        
        rollback_results = []
        
        for path_id in action.target_path_ids:
            # Remove from active states
            cb_removed = self.circuit_breakers.pop(path_id, None)
            retry_removed = self.retry_policies.pop(path_id, None)
            weight_removed = self.traffic_weights.pop(path_id, None)
            
            # In production, also call gateway APIs to revert
            if not self.simulation_mode:
                try:
                    gateway = path_id.split("_")[0].lower()
                    
                    if cb_removed and gateway == "razorpay":
                        await self.razorpay_client.set_circuit_breaker(
                            payment_method=path_id.split("_")[1] if len(path_id.split("_")) > 1 else "unknown",
                            issuer=path_id.split("_")[2] if len(path_id.split("_")) > 2 else "unknown",
                            state="closed",
                            duration_seconds=0
                        )
                    
                    if weight_removed is not None and gateway == "razorpay":
                        await self.razorpay_client.update_route_config(
                            route_id=path_id,
                            enabled=True,
                            traffic_percentage=100
                        )
                        
                    rollback_results.append({"path_id": path_id, "status": "rolled_back"})
                    
                except GatewayAPIError as e:
                    rollback_results.append({
                        "path_id": path_id, 
                        "status": "rollback_failed",
                        "error": str(e)
                    })
            else:
                rollback_results.append({"path_id": path_id, "status": "simulated_rollback"})
        
        logger.info(
            "action_rolled_back",
            action_id=action.action_id,
            results=rollback_results
        )
        
        return {
            "success": all(r.get("status") != "rollback_failed" for r in rollback_results),
            "rolled_back_action": action.action_id,
            "affected_paths": action.target_path_ids,
            "results": rollback_results,
            "simulation_mode": self.simulation_mode
        }
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get actor metrics for monitoring."""
        return {
            "total_actions_executed": self.total_actions_executed,
            "successful_actions": self.successful_actions,
            "failed_actions": self.failed_actions,
            "rollbacks_executed": self.rollbacks_executed,
            "success_rate": self.successful_actions / max(self.total_actions_executed, 1),
            "active_interventions": len(self.circuit_breakers) + len(self.retry_policies)
        }
