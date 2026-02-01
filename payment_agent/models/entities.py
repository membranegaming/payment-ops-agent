"""
Core data models for the Payment Operations Agent.
Based on the canonical model v2.0 from the design document.
"""
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from datetime import datetime
from enum import Enum
import uuid


# ============================================================================
# ENUMS
# ============================================================================

class PaymentMethod(Enum):
    """Indian payment methods"""
    UPI = "upi"
    CARD = "card"
    NETBANKING = "netbanking"
    WALLET = "wallet"
    IMPS = "imps"
    NEFT = "neft"


class CardNetwork(Enum):
    """Card networks in India"""
    RUPAY = "rupay"
    VISA = "visa"
    MASTERCARD = "mastercard"
    AMEX = "amex"


class HealthState(Enum):
    """Payment path health states"""
    STATE_HEALTHY = "STATE_HEALTHY"
    STATE_PSP_OUTAGE = "STATE_PSP_OUTAGE"
    STATE_GATEWAY_THROTTLING = "STATE_GATEWAY_THROTTLING"
    STATE_LATENCY_SPIKE = "STATE_LATENCY_SPIKE"
    STATE_RETRY_STORM = "STATE_RETRY_STORM"
    STATE_BIN_ATTACK = "STATE_BIN_ATTACK"
    STATE_2FA_DEGRADATION = "STATE_2FA_DEGRADATION"
    STATE_MULTI_FACTOR_DEGRADATION = "STATE_MULTI_FACTOR_DEGRADATION"
    STATE_BANK_OUTAGE = "STATE_BANK_OUTAGE"
    STATE_BANK_MAINTENANCE = "STATE_BANK_MAINTENANCE"
    STATE_NETWORK_ISSUE = "STATE_NETWORK_ISSUE"
    STATE_UNKNOWN = "STATE_UNKNOWN"


class CircuitBreakerState(Enum):
    """Circuit breaker states"""
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


# ============================================================================
# CONSTANTS - Indian Payment Ecosystem
# ============================================================================

INDIAN_BANKS = [
    "SBI", "HDFC", "ICICI", "AXIS", "KOTAK", "PNB", "BOB", "CANARA",
    "UNION", "IDBI", "YES", "INDUSIND", "FEDERAL", "IDFC", "RBL",
    "BANDHAN", "AU_SMALL", "EQUITAS", "UJJIVAN", "PAYTM_BANK"
]

UPI_PSPS = [
    "paytm", "phonepe", "gpay", "amazonpay", "whatsapp",
    "bhim", "cred", "mobikwik", "freecharge", "jupiter"
]

GATEWAYS = ["razorpay", "payu", "ccavenue", "paytm", "phonepe", "billdesk", "cashfree", "juspay"]

MERCHANT_CATEGORIES = [
    "retail", "grocery", "restaurants", "travel", "entertainment",
    "utilities", "education", "healthcare", "ecommerce", "fuel"
]

UPI_ERROR_CODES = {
    "U30": "Device fingerprint mismatch",
    "U16": "Risk threshold exceeded",
    "U28": "Unable to process request",
    "U29": "Address resolution failed",
    "U31": "Suspect transaction",
    "U66": "Device not registered",
    "U67": "Account blocked",
    "U69": "Collect expired",
    "ZA": "Transaction declined",
    "ZM": "Invalid MPIN",
    "ZR": "Invalid response from issuer",
    "ZS": "Transaction not permitted",
    "ZX": "Invalid transaction",
    "ZY": "Transaction limit exceeded",
    "00": "Success",
}

FAILURE_CATEGORIES = [
    "PSP_UNAVAILABLE", "BANK_TIMEOUT", "INSUFFICIENT_FUNDS", "FRAUD_SUSPECTED",
    "INVALID_CREDENTIALS", "NETWORK_ERROR", "RATE_LIMITED", "2FA_FAILED"
]


# ============================================================================
# CORE ENTITIES
# ============================================================================

@dataclass
class Transaction:
    """
    Atomic payment transaction - the fundamental signal unit.
    Optimized for Indian payment ecosystem (UPI, RuPay, IMPS, NEFT, Wallets).
    """
    # Primary identifiers
    transaction_id: str
    timestamp: datetime
    merchant_id: str
    merchant_category: str
    amount: float
    currency: str = "INR"
    
    # Payment method specific
    payment_method: str = "upi"
    upi_handle: Optional[str] = None
    card_network: Optional[str] = None
    issuer_bank: str = "SBI"
    issuer_country: str = "IN"
    bin: Optional[str] = None
    
    # Gateway routing
    gateway: str = "razorpay"
    gateway_region: str = "ap-south-1"
    country: str = "IN"
    
    # Status and response
    status: str = "success"
    response_code: Optional[str] = "00"
    response_code_raw: Optional[str] = None
    failure_category: Optional[str] = None
    
    # Performance metrics
    latency_ms: int = 500
    gateway_latency_ms: int = 400
    network_latency_ms: int = 100
    
    # Retry logic
    retry_count: int = 0
    max_retries_allowed: int = 3
    is_retry: bool = False
    original_transaction_id: Optional[str] = None
    retry_delay_ms: int = 0
    
    # Risk and fraud
    risk_score: float = 0.01
    fraud_signals: List[str] = field(default_factory=list)
    
    # Two-factor authentication
    two_factor_attempted: bool = False
    two_factor_success: Optional[bool] = None
    two_factor_version: Optional[str] = None
    
    # Additional attributes
    tokenized: bool = False
    recurring: bool = False
    customer_id: str = ""
    session_id: str = ""
    idempotency_key: str = ""
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert transaction to dictionary for serialization"""
        return {
            "transaction_id": self.transaction_id,
            "timestamp": self.timestamp.isoformat(),
            "merchant_id": self.merchant_id,
            "merchant_category": self.merchant_category,
            "amount": self.amount,
            "currency": self.currency,
            "payment_method": self.payment_method,
            "upi_handle": self.upi_handle,
            "card_network": self.card_network,
            "issuer_bank": self.issuer_bank,
            "issuer_country": self.issuer_country,
            "bin": self.bin,
            "gateway": self.gateway,
            "gateway_region": self.gateway_region,
            "country": self.country,
            "status": self.status,
            "response_code": self.response_code,
            "response_code_raw": self.response_code_raw,
            "failure_category": self.failure_category,
            "latency_ms": self.latency_ms,
            "gateway_latency_ms": self.gateway_latency_ms,
            "network_latency_ms": self.network_latency_ms,
            "retry_count": self.retry_count,
            "max_retries_allowed": self.max_retries_allowed,
            "is_retry": self.is_retry,
            "original_transaction_id": self.original_transaction_id,
            "retry_delay_ms": self.retry_delay_ms,
            "risk_score": self.risk_score,
            "fraud_signals": self.fraud_signals,
            "two_factor_attempted": self.two_factor_attempted,
            "two_factor_success": self.two_factor_success,
            "two_factor_version": self.two_factor_version,
            "tokenized": self.tokenized,
            "recurring": self.recurring,
            "customer_id": self.customer_id,
            "session_id": self.session_id,
            "idempotency_key": self.idempotency_key,
        }


@dataclass
class RollingMetrics:
    """Rolling window metrics for a payment path"""
    success_rate_1m: float = 0.0
    success_rate_5m: float = 0.0
    success_rate_15m: float = 0.0
    success_rate_1h: float = 0.0
    avg_latency_ms: float = 0.0
    p50_latency_ms: float = 0.0
    p95_latency_ms: float = 0.0
    p99_latency_ms: float = 0.0
    retry_rate: float = 0.0
    retry_success_rate: float = 0.0
    txn_volume_1m: int = 0
    txn_volume_5m: int = 0
    abandonment_rate: float = 0.0
    cost_per_txn_inr: float = 0.0


@dataclass
class Baseline:
    """Baseline metrics for a payment path"""
    success_rate: float = 0.94
    avg_latency_ms: float = 900.0
    p95_latency_ms: float = 1200.0
    retry_rate: float = 0.08
    computed_at: datetime = field(default_factory=datetime.utcnow)
    sample_size: int = 500000


@dataclass
class PaymentPath:
    """Payment path entity - primary control surface"""
    path_id: str
    payment_method: str
    card_network: Optional[str] = None
    issuer_bank: str = ""
    issuer_country: str = "IN"
    gateway: str = ""
    region: str = "ap-south-1"
    
    rolling_metrics: RollingMetrics = field(default_factory=RollingMetrics)
    baseline: Baseline = field(default_factory=Baseline)
    
    degradation_score: float = 0.0
    degradation_velocity: float = 0.0
    error_code_distribution: Dict[str, float] = field(default_factory=dict)
    
    health_state: HealthState = HealthState.STATE_HEALTHY
    health_state_confidence: float = 1.0
    health_state_since: datetime = field(default_factory=datetime.utcnow)
    
    circuit_breaker_state: CircuitBreakerState = CircuitBreakerState.CLOSED
    circuit_breaker_opened_at: Optional[datetime] = None
    circuit_breaker_half_open_at: Optional[datetime] = None
    cooldown_until: Optional[datetime] = None
    
    last_action_taken: Optional[str] = None
    last_action_at: Optional[datetime] = None
    
    fallback_paths: List[str] = field(default_factory=list)
    fallback_priority: int = 0
    
    is_active: bool = True
    traffic_weight: float = 1.0
    min_traffic_weight: float = 0.0
    max_traffic_weight: float = 1.0
    
    def calculate_degradation_score(self) -> float:
        """Calculate degradation score based on baseline comparison"""
        success_delta = self.baseline.success_rate - self.rolling_metrics.success_rate_5m
        latency_ratio = self.rolling_metrics.avg_latency_ms / max(self.baseline.avg_latency_ms, 1)
        retry_delta = self.rolling_metrics.retry_rate - self.baseline.retry_rate
        
        score = (
            0.5 * max(0, success_delta) +
            0.3 * max(0, (latency_ratio - 1) / 5) +
            0.2 * max(0, retry_delta)
        )
        return min(1.0, score)
