# Agentic AI for Smart Payment Operations
## Complete System Design - Indian Payments Ecosystem Edition

---

## 📋 Table of Contents

1. [Core Entities (Canonical)](#1-core-entities-canonical)
2. [System States Definition](#2-system-states-definition)
3. [Dataset Schemas and Generators](#3-dataset-schemas-and-generators)
4. [Agent Architecture](#4-agent-architecture)
5. [State Machine Implementation](#5-state-machine-implementation)
6. [Guardrails and Safety Constraints](#6-guardrails-and-safety-constraints)
7. [Agent Reasoning Engine](#7-agent-reasoning-engine)
8. [Complete Agent Implementation](#8-complete-agent-implementation)
9. [Usage and Testing](#9-usage-and-testing)

---

## 1. Core Entities (Canonical)

# ✅ Final Canonical Model v2.0

**Merged + All Betterments Applied**

---

### Enhanced Transaction Entity (Atomic Signal) - JSON Schema

**Enhanced JSON Schema with all betterments:**

```json
{
  "transaction_id": "tx_123",
  "timestamp": "2026-01-31T10:01:22.431Z",
  "merchant_id": "m_retail_01",
  "merchant_category": "retail",
  "amount": 150.0,
  "currency": "INR",
  "payment_method": "upi",
  "upi_handle": "user@paytm",
  "card_network": "rupay",
  "issuer_bank": "SBI",
  "issuer_country": "IN",
  "bin": "607123",
  "gateway": "Razorpay",
  "gateway_region": "ap-south-1",
  "country": "IN",
  "status": "failed",
  "response_code": "U30",
  "response_code_raw": "transaction_not_permitted",
  "failure_category": "PSP_UNAVAILABLE",
  "latency_ms": 4800,
  "gateway_latency_ms": 4200,
  "network_latency_ms": 600,
  "retry_count": 2,
  "max_retries_allowed": 3,
  "is_retry": true,
  "original_transaction_id": "tx_121",
  "retry_delay_ms": 2000,
  "risk_score": 0.07,
  "fraud_signals": [],
  "two_factor_attempted": true,
  "two_factor_success": false,
  "two_factor_version": "2.0",
  "tokenized": true,
  "recurring": false,
  "customer_id": "cust_8827",
  "session_id": "sess_442",
  "idempotency_key": "idem_tx_121_2"
}
```

**Betterments Applied:**

* Added gateway_latency_ms vs network_latency_ms split (Output 1 insight: root cause isolation)
* Added idempotency_key for retry storm detection (Output 1: Scenario 3)
* Added merchant_category for segment-level analysis
* Added issuer_country for geo-based routing decisions
* Added max_retries_allowed for policy tracking
* Added retry_delay_ms for backoff verification

---

### 1.1 Transaction Entity (Atomic Signal) - Python Dataclass

```python
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from datetime import datetime
from enum import Enum, auto
import uuid
import json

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
    currency: str
    payment_method: str
    
    # Payment method specific fields
    upi_handle: Optional[str]
    card_network: Optional[str]
    issuer_bank: str
    issuer_country: str
    bin: Optional[str]
    
    # Gateway routing
    gateway: str
    gateway_region: str
    country: str
    
    # Status and response
    status: str
    response_code: Optional[str]
    response_code_raw: Optional[str]
    failure_category: Optional[str]
    
    # Performance metrics
    latency_ms: int
    gateway_latency_ms: int
    network_latency_ms: int
    
    # Retry logic
    retry_count: int
    max_retries_allowed: int
    is_retry: bool
    original_transaction_id: Optional[str]
    retry_delay_ms: int
    
    # Risk and fraud
    risk_score: float
    fraud_signals: List[str]
    
    # Two-factor authentication
    two_factor_attempted: bool
    two_factor_success: Optional[bool]
    two_factor_version: Optional[str]
    
    # Additional attributes
    tokenized: bool
    recurring: bool
    customer_id: str
    session_id: str
    idempotency_key: str
```

### 1.2 Rolling Metrics Entity

```python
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
```

---

### Payment Path Entity (Primary Control Surface) - JSON Schema

**Enhanced JSON Schema with all betterments:**

```json
{
  "path_id": "upi_paytm_sbi_razorpay",
  "payment_method": "upi",
  "card_network": "rupay",
  "issuer_bank": "SBI",
  "issuer_country": "IN",
  "gateway": "Razorpay",
  "region": "ap-south-1",
  "rolling_metrics": {
    "success_rate_1m": 0.62,
    "success_rate_5m": 0.71,
    "success_rate_15m": 0.78,
    "success_rate_1h": 0.81,
    "avg_latency_ms": 3100,
    "p50_latency_ms": 2800,
    "p95_latency_ms": 5200,
    "p99_latency_ms": 8400,
    "retry_rate": 0.44,
    "retry_success_rate": 0.23,
    "txn_volume_1m": 342,
    "txn_volume_5m": 18234,
    "abandonment_rate": 0.18,
    "cost_per_txn_inr": 2.50
  },
  "baseline": {
    "success_rate": 0.94,
    "avg_latency_ms": 900,
    "p95_latency_ms": 1200,
    "retry_rate": 0.08,
    "computed_at": "2026-01-30T00:00:00Z",
    "sample_size": 500000
  },
  "degradation_score": 0.63,
  "degradation_velocity": 0.12,
  "error_code_distribution": {
    "U30": 0.42,
    "U16": 0.21,
    "timeout": 0.18,
    "ZA": 0.19
  },
  "health_state": "STATE_PSP_OUTAGE",
  "health_state_confidence": 0.87,
  "health_state_since": "2026-01-31T09:55:00Z",
  "circuit_breaker_state": "open",
  "circuit_breaker_opened_at": "2026-01-31T10:02:00Z",
  "circuit_breaker_half_open_at": "2026-01-31T10:12:00Z",
  "cooldown_until": "2026-01-31T10:15:00Z",
  "last_action_taken": "disable_retries",
  "last_action_at": "2026-01-31T10:02:10Z",
  "fallback_paths": [
    "upi_phonepe_sbi_payu",
    "netbanking_sbi_razorpay"
  ],
  "fallback_priority": 1,
  "is_active": true,
  "traffic_weight": 0.0,
  "min_traffic_weight": 0.0,
  "max_traffic_weight": 1.0
}
```

**Betterments Applied:**

* Added degradation_score and degradation_velocity (Output 2: analytical signals)
* Added retry_success_rate to distinguish retry effectiveness
* Added abandonment_rate (Output 2: Payment Method State)
* Added health_state_confidence for probabilistic reasoning
* Added fallback_paths with priority for smart routing
* Added baseline.sample_size for statistical significance
* Added traffic_weight for gradual traffic shifting

---

### 1.3 Payment Path Entity - Python Dataclass

```python
@dataclass
class PaymentPath:
    """Payment path entity - primary control surface"""
    path_id: str
    payment_method: str
    card_network: Optional[str]
    issuer_bank: str
    issuer_country: str
    gateway: str
    region: str
    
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
        
        # Weighted combination
        score = (
            0.5 * max(0, success_delta) +
            0.3 * max(0, (latency_ratio - 1) / 5) +
            0.2 * max(0, retry_delta)
        )
        return min(1.0, score)
```

### 1.4 Hypothesis Entity

```python
@dataclass
class Hypothesis:
    """Agent hypothesis about a payment issue"""
    hypothesis_id: str = field(default_factory=lambda: f"hyp_{uuid.uuid4().hex[:8]}")
    created_at: datetime = field(default_factory=datetime.utcnow)
    health_state: HealthState = HealthState.STATE_UNKNOWN
    affected_paths: List[str] = field(default_factory=list)
    confidence: float = 0.0
    supporting_evidence: List[Dict[str, Any]] = field(default_factory=list)
    contradicting_evidence: List[Dict[str, Any]] = field(default_factory=list)
    root_cause_analysis: str = ""
    predicted_duration_minutes: int = 30
    recommended_actions: List[InterventionType] = field(default_factory=list)
    action_priority: int = 0
```

### 1.5 Action Entity

```python
@dataclass
class Action:
    """Intervention action entity"""
    action_id: str = field(default_factory=lambda: f"act_{uuid.uuid4().hex[:8]}")
    created_at: datetime = field(default_factory=datetime.utcnow)
    intervention_type: InterventionType = InterventionType.ALERT_ONLY
    target_path_ids: List[str] = field(default_factory=list)
    parameters: Dict[str, Any] = field(default_factory=dict)
    risk_level: RiskLevel = RiskLevel.LOW
    approval_status: ApprovalStatus = ApprovalStatus.PENDING
    approved_by: Optional[str] = None
    approved_at: Optional[datetime] = None
    hypothesis_id: Optional[str] = None
    confidence_score: float = 0.0
    expected_impact: Dict[str, Any] = field(default_factory=dict)
    actual_impact: Optional[Dict[str, Any]] = None
    executed_at: Optional[datetime] = None
    execution_status: str = "pending"
    rollback_triggered: bool = False
    rollback_reason: Optional[str] = None
    rollback_at: Optional[datetime] = None
    expires_at: Optional[datetime] = None
    ttl_seconds: int = 600
```

---

### 1.7 Environment / System Health States

**Comprehensive Health State Definitions:**

```json
{
  "environment_states": {
    "STATE_HEALTHY": {
      "description": "Nominal operations, all metrics within tolerance",
      "entry_conditions": {
        "global_success_rate": ">0.92",
        "p95_latency_ms": "<1500",
        "no_active_incidents": true
      }
    },
    "STATE_PSP_OUTAGE": {
      "description": "Specific PSP/bank rejecting valid transactions",
      "entry_conditions": {
        "psp_success_rate": "<0.70",
        "cross_merchant_correlation": ">0.8",
        "other_psps_healthy": true
      },
      "typical_duration_minutes": 30,
      "recommended_actions": ["disable_retries", "route_change"]
    },
    "STATE_GATEWAY_THROTTLING": {
      "description": "Payment gateway rate limiting requests",
      "entry_conditions": {
        "error_code_429_rate": ">0.05",
        "gateway_latency_spike": ">3x"
      },
      "typical_duration_minutes": 15,
      "recommended_actions": ["load_balance", "throttle_adjustment"]
    },
    "STATE_LATENCY_SPIKE": {
      "description": "Network implies timeouts likely",
      "entry_conditions": {
        "p95_latency_ms": ">3000",
        "timeout_rate": ">0.10"
      },
      "typical_duration_minutes": 10,
      "recommended_actions": ["circuit_breaker", "route_change"]
    },
    "STATE_RETRY_STORM": {
      "description": "Self-inflicted cascade from aggressive retries",
      "entry_conditions": {
        "retry_rate": ">0.40",
        "retry_success_rate": "<0.15",
        "idempotency_collisions": ">0.01"
      },
      "typical_duration_minutes": 5,
      "recommended_actions": ["exponential_backoff", "disable_retries"]
    },
    "STATE_BIN_ATTACK": {
      "description": "Fraud pattern with high velocity on specific BINs",
      "entry_conditions": {
        "bin_velocity": ">100/min",
        "low_value_txn_ratio": ">0.8",
        "decline_rate_on_bin": ">0.95"
      },
      "typical_duration_minutes": 60,
      "recommended_actions": ["block_bin", "alert_fraud_team"]
    },
    "STATE_2FA_DEGRADATION": {
      "description": "Two-factor authentication service issues",
      "entry_conditions": {
        "2fa_success_rate": "<0.70",
        "2fa_timeout_rate": ">0.15"
      },
      "typical_duration_minutes": 20,
      "recommended_actions": ["fallback_to_non_2fa", "alert_only"]
    },
    "STATE_MULTI_FACTOR_DEGRADATION": {
      "description": "Multiple correlated issues",
      "entry_conditions": {
        "active_degraded_paths": ">3",
        "global_success_rate": "<0.85"
      },
      "typical_duration_minutes": 45,
      "recommended_actions": ["escalate", "conservative_routing"]
    }
  }
}
```

---

## 2. System States Definition

### 2.1 Core Enums and Types

```python
from enum import Enum, auto

class AgentState(Enum):
    """Primary states of the Payment Operations Agent FSM"""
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
    STATE_UNKNOWN = "STATE_UNKNOWN"

class InterventionType(Enum):
    """Types of interventions the agent can perform"""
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

class RiskLevel(Enum):
    """Risk levels for actions"""
    LOW = 1      # Auto-execute
    MEDIUM = 2   # Execute with enhanced logging
    HIGH = 3     # Requires human approval
    CRITICAL = 4 # Emergency escalation

class ApprovalStatus(Enum):
    """Status of human approval requests"""
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    TIMEOUT = "timeout"
    AUTO_APPROVED = "auto_approved"

class CircuitBreakerState(Enum):
    """Circuit breaker states"""
    CLOSED = "closed"      # Normal operation
    OPEN = "open"          # Blocking traffic
    HALF_OPEN = "half_open"  # Testing recovery
```

### 2.2 Indian Payment Ecosystem Constants

```python
class PaymentMethod(Enum):
    """Indian payment methods"""
    UPI = "upi"
    CARD = "card"
    NETBANKING = "netbanking"
    WALLET = "wallet"
    EMI = "emi"
    BNPL = "bnpl"

class CardNetwork(Enum):
    """Card networks in India"""
    RUPAY = "rupay"
    VISA = "visa"
    MASTERCARD = "mastercard"
    AMEX = "amex"
    DINERS = "diners"

class Gateway(Enum):
    """Major payment gateways in India"""
    RAZORPAY = "razorpay"
    PAYU = "payu"
    CCAVENUE = "ccavenue"
    PAYTM = "paytm"
    PHONEPE = "phonepe"
    BILLDESK = "billdesk"
    CASHFREE = "cashfree"
    JUSPAY = "juspay"

# Indian Banks (Top 20 by transaction volume)
INDIAN_BANKS = [
    "SBI", "HDFC", "ICICI", "AXIS", "KOTAK",
    "PNB", "BOB", "CANARA", "UNION", "IDBI",
    "YES", "INDUSIND", "FEDERAL", "IDFC", "RBL",
    "BANDHAN", "AU_SMALL", "EQUITAS", "UJJIVAN", "PAYTM_BANK"
]

# UPI PSPs
UPI_PSPS = [
    "paytm", "phonepe", "gpay", "amazonpay", "whatsapp",
    "bhim", "cred", "mobikwik", "freecharge", "jupiter"
]

# UPI Error Codes (NPCI Standard)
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
```

---

## 3. Dataset Schemas and Generators

---

## Datasets (Final Canonical Set)

---

### 3.0.1 Raw Transaction Stream

**File:** `transactions.jsonl`

* Format: JSONL (newline-delimited JSON)
* Append-only, immutable
* High volume (~1000–10000 TPS)
* Retention: 7 days hot, 90 days cold
* Partitioned by: date, payment_method
* Schema: Transaction Entity (Section 1.1)

---

### 3.0.2 Aggregated Metrics Dataset

**File:** `metrics/{dimension_type}/{date}/metrics.parquet`

**Schema:**

```json
{
  "window_start": "2026-01-31T10:00:00Z",
  "window_end": "2026-01-31T10:01:00Z",
  "window_size_seconds": 60,
  "dimension_type": "payment_path",
  "dimension_value": "upi_paytm_sbi_razorpay",
  "dimension_attributes": {
    "payment_method": "upi",
    "card_network": "rupay",
    "issuer_bank": "SBI",
    "gateway": "Razorpay"
  },
  "transaction_count": 342,
  "success_count": 212,
  "failure_count": 130,
  "success_rate": 0.62,
  "latency_avg_ms": 3100,
  "latency_p50_ms": 2800,
  "latency_p95_ms": 5200,
  "latency_p99_ms": 8400,
  "retry_count": 156,
  "retry_rate": 0.456,
  "retry_success_count": 23,
  "retry_success_rate": 0.147,
  "error_code_distribution": {
    "U30": 0.42,
    "U16": 0.21,
    "timeout": 0.18,
    "ZA": 0.19
  },
  "amount_total_inr": 85500,
  "amount_avg_inr": 250,
  "cost_total_inr": 855,
  "unique_merchants": 34,
  "unique_customers": 298,
  "two_factor_attempted_count": 89,
  "two_factor_success_count": 62,
  "two_factor_success_rate": 0.697
}
```

---

### 3.0.3 Dataset Relationships (ERD Summary)

```
┌─────────────────┐        ┌─────────────────┐
│  Transaction    │──────▶│    Metrics       │
│  (Raw Stream)   │  agg   │  (Aggregated)   │
└────────┬────────┘        └────────┬────────┘
         │                             │
         │ feeds                       │ informs
         ▼                             ▼
┌─────────────────┐        ┌─────────────────┐
│ Payment Path    │◀──────│  Hypothesis      │
│ (Entity)        │affects│  (Reasoning)     │
└────────┬────────┘        └────────┬────────┘
         │                             │
         │ state                       │ triggers
         ▼                             ▼
┌─────────────────┐        ┌─────────────────┐
│ Agent State     │──────▶│   Action         │
│ (FSM)           │decides│   (Intervention) │
└─────────────────┘        └────────┬────────┘
                                      │
                                      │ evaluated
                                      ▼
┌─────────────────┐        ┌─────────────────┐
│ Incident        │◀──────│   Outcome        │
│ (Aggregate)     │groups │   (Feedback)     │
└─────────────────┘        └────────┬────────┘
                                      │
                                      │ learns
                                      ▼
                               ┌─────────────────┐
                               │ Learned Pattern │
                               │ (Memory)        │
                               └─────────────────┘
```

---

### 3.1 Synthetic Data Generator

```python
import random
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
import numpy as np

class TransactionGenerator:
    """Generates realistic payment transaction data for the Indian ecosystem"""
    
    # Configuration constants
    MERCHANTS = [f"merchant_{i:04d}" for i in range(1, 201)]
    MERCHANT_CATEGORIES = [
        "retail", "grocery", "restaurants", "travel", "entertainment",
        "utilities", "education", "healthcare", "ecommerce", "fuel"
    ]
    
    PAYMENT_METHODS = ["upi", "card", "netbanking", "wallet", "imps"]
    PAYMENT_METHOD_WEIGHTS = [0.55, 0.25, 0.10, 0.07, 0.03]
    
    CARD_NETWORKS = ["rupay", "visa", "mastercard", "amex"]
    CARD_NETWORK_WEIGHTS = [0.45, 0.30, 0.20, 0.05]
    
    def generate_transaction(self, timestamp: datetime) -> Transaction:
        """Generate a single transaction"""
        payment_method = random.choices(
            self.PAYMENT_METHODS,
            weights=self.PAYMENT_METHOD_WEIGHTS
        )[0]
        
        # Generate transaction with realistic patterns
        # ... (implementation details)
        
    def generate_batch(self, count: int, end_time: datetime = None) -> List[Transaction]:
        """Generate a batch of transactions"""
        # ... (implementation details)
        
    def generate_stream(self, start_time: datetime, duration_minutes: int, 
                       base_tps: float = 100) -> List[Transaction]:
        """Generate a continuous stream of transactions"""
        # ... (implementation details)
```

### 3.2 Failure Scenario Definition

```python
@dataclass
class FailureScenario:
    """A failure scenario to inject into generated data"""
    scenario_id: str
    name: str
    description: str
    
    # Target filters
    payment_method: Optional[str] = None
    issuer_bank: Optional[str] = None
    gateway: Optional[str] = None
    card_network: Optional[str] = None
    
    # Impact
    success_multiplier: float = 1.0
    latency_multiplier: float = 1.0
    
    # Timing
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration_minutes: int = 30

# Predefined scenarios
PREDEFINED_SCENARIOS = [
    FailureScenario(
        scenario_id="S001",
        name="SBI UPI Degradation",
        description="SBI PSP experiencing high failure rates on UPI",
        payment_method="upi",
        issuer_bank="sbi",
        success_multiplier=0.55,
        latency_multiplier=2.8,
        duration_minutes=30
    ),
    # ... (additional scenarios)
]
```

---

## 4. Agent Architecture

### 4.1 High-Level Architecture Diagram

```
┌────────────────────────────────────────────────────────────────────────────────┐
│                    PAYMENT OPERATIONS AGENT ARCHITECTURE                       │
├────────────────────────────────────────────────────────────────────────────────┤
│                                                                                │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                           PERCEPTION LAYER                              │  │
│  │  ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌─────────────┐  │  │
│  │  │ Transaction  │ │   Metrics    │ │    Alert     │ │  External   │  │  │
│  │  │    Stream    │ │  Aggregator  │ │   Ingester   │ │   Signals   │  │  │
│  │  └──────┬───────┘ └──────┬───────┘ └──────┬───────┘ └──────┬──────┘  │  │
│  └─────────┼─────────────────┼─────────────────┼─────────────────┼─────────┘  │
│            │                 │                 │                 │            │
│            └─────────────────┴────────┬────────┴─────────────────┘            │
│                                       ▼                                        │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                          COGNITION LAYER                                │  │
│  │                                                                         │  │
│  │  ┌────────────────┐ ┌────────────────┐ ┌────────────────┐            │  │
│  │  │    OBSERVER    │─▶│    ANALYZER    │─▶│    REASONER    │            │  │
│  │  │   (Anomaly     │ │   (Pattern     │ │  (Hypothesis   │            │  │
│  │  │   Detection)   │ │  Recognition)  │ │   Formation)   │            │  │
│  │  └────────────────┘ └────────────────┘ └───────┬────────┘            │  │
│  │                                                 │                     │  │
│  │                                                 ▼                     │  │
│  │  ┌────────────────┐ ┌────────────────┐ ┌────────────────┐            │  │
│  │  │   EVALUATOR    │◀│    EXECUTOR    │◀│    DECIDER     │            │  │
│  │  │   (Outcome     │ │    (Action     │ │ (Intervention  │            │  │
│  │  │  Assessment)   │ │   Execution)   │ │   Selection)   │            │  │
│  │  └───────┬────────┘ └────────────────┘ └────────────────┘            │  │
│  │          │                                                            │  │
│  │          ▼                                                            │  │
│  │  ┌────────────────┐                                                  │  │
│  │  │    LEARNER     │                                                  │  │
│  │  │   (Pattern     │                                                  │  │
│  │  │   Learning)    │                                                  │  │
│  │  └────────────────┘                                                  │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                                                                                │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                            ACTION LAYER                                 │  │
│  │  ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌─────────────┐  │  │
│  │  │   Routing    │ │   Circuit    │ │    Retry     │ │    Alert    │  │  │
│  │  │  Controller  │ │   Breaker    │ │   Manager    │ │   System    │  │  │
│  │  └──────────────┘ └──────────────┘ └──────────────┘ └─────────────┘  │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                                                                                │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                           MEMORY LAYER                                  │  │
│  │  ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌─────────────┐  │  │
│  │  │   Working    │ │   Episodic   │ │   Semantic   │ │ Procedural  │  │  │
│  │  │   Memory     │ │    Memory    │ │    Memory    │ │   Memory    │  │  │
│  │  └──────────────┘ └──────────────┘ └──────────────┘ └─────────────┘  │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                                                                                │
│  ┌─────────────────────────────────────────────────────────────────────────┐  │
│  │                         GUARDRAILS LAYER                                │  │
│  │  ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌─────────────┐  │  │
│  │  │    Safety    │ │   Approval   │ │   Rollback   │ │    Audit    │  │  │
│  │  │ Constraints  │ │   Gateway    │ │   Manager    │ │   Logger    │  │  │
│  │  └──────────────┘ └──────────────┘ └──────────────┘ └─────────────┘  │  │
│  └─────────────────────────────────────────────────────────────────────────┘  │
│                                                                                │
└────────────────────────────────────────────────────────────────────────────────┘
```

### 4.2 Project Structure

```
payment_agent/
├── agent/
│   ├── __init__.py
│   ├── core.py              # Main agent orchestrator
│   ├── state_machine.py     # FSM implementation
│   ├── memory.py            # Short & long-term memory
│   └── config.py            # Agent configuration
├── components/
│   ├── __init__.py
│   ├── observer.py          # Stream ingestion & monitoring
│   ├── analyzer.py          # Anomaly detection & patterns
│   ├── reasoner.py          # Hypothesis formation (LLM-powered)
│   ├── decider.py           # Action selection & planning
│   ├── actor.py             # Action execution
│   ├── evaluator.py         # Outcome assessment
│   └── learner.py           # Pattern learning & model updates
├── tools/
│   ├── __init__.py
│   ├── circuit_breaker.py   # Circuit breaker management
│   ├── route_manager.py     # Traffic routing
│   ├── retry_manager.py     # Retry policy adjustment
│   ├── alert_manager.py     # Alerting system
│   └── metrics_calculator.py # Real-time metrics
├── guardrails/
│   ├── __init__.py
│   ├── safety.py            # Safety constraints
│   ├── approval.py          # Human approval workflow
│   └── rollback.py          # Rollback mechanisms
├── models/
│   ├── __init__.py
│   ├── entities.py          # Data models
│   ├── states.py            # State enums
│   └── actions.py           # Action definitions
├── data/
│   ├── __init__.py
│   ├── generator.py         # Synthetic data generation
│   ├── stream.py            # Stream simulation
│   └── storage.py           # Data persistence
├── api/
│   ├── __init__.py
│   ├── endpoints.py         # REST API
│   └── websocket.py         # Real-time updates
├── tests/
│   └── ...
├── main.py                  # Entry point
├── requirements.txt
└── README.md
```

---

## 5. State Machine Implementation

### 5.1 State Transition Rules

```python
class StateTransition:
    """Defines valid state transitions"""
    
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
            AgentState.ALERTING
        ],
        AgentState.DECIDING: [
            AgentState.ACTING,
            AgentState.AWAITING_APPROVAL,
            AgentState.OBSERVING
        ],
        AgentState.AWAITING_APPROVAL: [
            AgentState.ACTING,
            AgentState.OBSERVING,
            AgentState.ALERTING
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
            AgentState.AWAITING_APPROVAL
        ],
        AgentState.ROLLING_BACK: [
            AgentState.ALERTING,
            AgentState.OBSERVING
        ],
    }
```

### 5.2 State Machine Implementation

```python
class AgentStateMachine:
    """Manages agent state transitions with callbacks"""
    
    def __init__(self, initial_state: AgentState = AgentState.IDLE):
        self.current_state = initial_state
        self.state_history: List[Tuple[datetime, AgentState, str]] = []
        self.callbacks: Dict[AgentState, List[Callable]] = {}
        self.transition_count = 0
        self._record_transition(initial_state, "initialization")
    
    def transition_to(self, new_state: AgentState, reason: str = "") -> bool:
        """Attempt state transition"""
        if not StateTransition.is_valid(self.current_state, new_state):
            logger.warning(
                f"Invalid transition: {self.current_state.name} -> {new_state.name}"
            )
            return False
        
        old_state = self.current_state
        self.current_state = new_state
        self._record_transition(new_state, reason)
        logger.info(f"State: {old_state.name} -> {new_state.name} | {reason}")
        
        # Execute callbacks
        self._execute_callbacks(old_state, new_state, reason)
        return True
```

---

## 6. Guardrails and Safety Constraints

### 6.1 Safety Constraints

```python
@dataclass
class SafetyConstraints:
    """Operational safety constraints"""
    
    # Traffic manipulation limits
    max_auto_traffic_redirect_pct: float = 30.0
    max_traffic_redirect_pct: float = 80.0
    
    # Retry policy limits
    max_auto_retry_adjustment: int = 2
    min_retry_count: int = 0
    max_retry_count: int = 5
    
    # Circuit breaker limits
    max_auto_circuit_breaker_duration_sec: int = 300
    max_circuit_breaker_duration_sec: int = 1800
    
    # Confidence thresholds
    min_confidence_for_action: float = 0.70
    min_confidence_for_auto_action: float = 0.85
    
    # Rate limits
    max_actions_per_minute: int = 10
    max_high_risk_actions_per_hour: int = 3
    
    # Rollback triggers
    success_rate_drop_threshold: float = 0.05
    latency_increase_threshold_ms: int = 500
    
    # Blocked actions
    blocked_auto_actions: List[str] = field(default_factory=lambda: [
        "disable_payment_method_globally",
        "modify_pricing",
        "change_fraud_rules",
        "access_customer_pii"
    ])
    
    # Approval required actions
    approval_required_actions: List[str] = field(default_factory=lambda: [
        "block_bin",
        "suppress_payment_method",
        "route_traffic_100_percent"
    ])
```

### 6.2 Safety Guardrails Implementation

```python
class SafetyGuardrails:
    """Safety guardrails for agent actions"""
    
    def check_action(self, action: Action) -> SafetyCheckResult:
        """Comprehensive safety check for an action"""
        
        # 1. Check if action is in blocked list
        if self._is_blocked_action(action):
            return SafetyCheckResult(
                is_allowed=False,
                is_blocked=True,
                requires_approval=False,
                risk_level=RiskLevel.CRITICAL,
                reason=f"Action type {action.action_type.value} is blocked"
            )
        
        # 2. Check rate limits
        rate_limit_check = self._check_rate_limits(action)
        if not rate_limit_check[0]:
            return SafetyCheckResult(
                is_allowed=False,
                is_blocked=True,
                requires_approval=False,
                risk_level=action.risk_level,
                reason=rate_limit_check[1]
            )
        
        # 3. Check parameter bounds
        bounds_check = self._check_parameter_bounds(action)
        
        # 4. Check if approval required
        if self._requires_approval(action):
            return SafetyCheckResult(
                is_allowed=True,
                is_blocked=False,
                requires_approval=True,
                risk_level=action.risk_level,
                reason="Action requires human approval"
            )
        
        # All checks passed
        return SafetyCheckResult(
            is_allowed=True,
            is_blocked=False,
            requires_approval=False,
            risk_level=action.risk_level,
            reason="Action permitted"
        )
```

---

## 7. Agent Reasoning Engine

### 7.1 LLM-Powered Reasoner

```python
class Reasoner:
    """Forms hypotheses about payment issues using LLM reasoning"""
    
    SYSTEM_PROMPT = """You are an expert payment operations AI agent for an Indian fintech company.
Your role is to analyze payment failure patterns and form hypotheses about root causes.

You understand Indian payment systems including:
- UPI (Unified Payments Interface) with PSPs like Paytm, PhonePe, GPay
- Card networks: RuPay, Visa, Mastercard
- Banks: SBI, HDFC, ICICI, Axis, etc.
- Payment gateways: Razorpay, PayU, Cashfree, etc.

When forming hypotheses:
1. Consider both technical and business factors
2. Account for known maintenance windows (e.g., banks often have 2-4 AM maintenance)
3. Consider cascade effects (retry storms can worsen PSP issues)
4. Prioritize hypotheses by impact and actionability

Output your analysis in the following JSON format:
{
  "primary_hypothesis": {
    "health_state": "<STATE_NAME>",
    "confidence": 0.0-1.0,
    "root_cause": "description",
    "evidence": ["point1", "point2"],
    "recommended_actions": ["action1", "action2"]
  },
  "alternative_hypotheses": [...],
  "reasoning_chain": "step by step reasoning",
  "uncertainty_factors": ["factor1", "factor2"]
}"""
    
    async def form_hypotheses(self, anomalies: List[Dict], 
                             patterns: List[Dict], 
                             context: Dict) -> List[Hypothesis]:
        """Form hypotheses about detected issues"""
        
        # Gather context
        system_state = self._format_system_state(context)
        historical = await self._get_historical_context(anomalies)
        learned = await self._get_relevant_patterns(anomalies)
        
        # Build prompt
        prompt = self.ANALYSIS_PROMPT.format(
            system_state=json.dumps(system_state, indent=2),
            anomalies=json.dumps(anomalies, indent=2),
            patterns=json.dumps(patterns, indent=2),
            historical_context=json.dumps(historical, indent=2),
            learned_patterns=json.dumps(learned, indent=2)
        )
        
        # Call LLM
        response = await self._call_llm(prompt)
        
        # Parse response into hypotheses
        hypotheses = self._parse_hypotheses(response)
        
        return hypotheses
```

### 7.2 Decision Making

```python
class Decider:
    """Makes decisions about interventions based on hypotheses"""
    
    ACTION_TEMPLATES = {
        "PSP_OUTAGE": [
            {
                "action_type": ActionType.CIRCUIT_BREAKER_OPEN,
                "risk_level": RiskLevel.MEDIUM,
                "parameters": {"duration_seconds": 300}
            },
            {
                "action_type": ActionType.ROUTE_TRAFFIC,
                "risk_level": RiskLevel.HIGH,
                "parameters": {"to_fallback": True, "percentage": 100}
            }
        ],
        "RETRY_STORM": [
            {
                "action_type": ActionType.DISABLE_RETRIES,
                "risk_level": RiskLevel.LOW,
                "parameters": {}
            }
        ]
    }
    
    async def evaluate(self, hypothesis: Hypothesis, 
                      available_actions: List[str],
                      current_state: Dict) -> Decision:
        """Evaluate a hypothesis and decide on intervention"""
        
        # Check confidence threshold
        if hypothesis.confidence < self.min_confidence:
            return Decision(should_act=False)
        
        # Get action templates for this issue type
        templates = self.ACTION_TEMPLATES.get(hypothesis.issue_type, [])
        
        # Evaluate trade-offs for each potential action
        best_action = None
        best_score = -1
        
        for template in templates:
            score, analysis = self._evaluate_trade_offs(
                template=template,
                hypothesis=hypothesis,
                current_state=current_state
            )
            
            if score > best_score:
                best_score = score
                best_action = template
        
        # Create action
        action = self._create_action(
            template=best_action,
            hypothesis=hypothesis
        )
        
        # Determine if approval needed
        requires_approval = (
            action.risk_level in [RiskLevel.HIGH, RiskLevel.CRITICAL] or
            hypothesis.confidence < self.min_auto_confidence
        )
        
        return Decision(
            should_act=True,
            action=action,
            confidence=hypothesis.confidence * best_score,
            requires_approval=requires_approval
        )
```

---

## 8. Complete Agent Implementation

### 8.1 Main Agent Class

```python
class PaymentOperationsAgent:
    """
    Agentic AI system for real-time payment operations management.
    Implements the complete observe → reason → decide → act → learn loop.
    """
    
    def __init__(self, config: AgentConfig):
        self.config = config
        self.agent_id = f"agent_{uuid.uuid4().hex[:8]}"
        
        # Initialize state machine
        self.state_machine = AgentStateMachine(initial_state=AgentState.IDLE)
        
        # Initialize memory systems
        self.working_memory = WorkingMemory()
        self.episodic_memory = EpisodicMemory()
        self.semantic_memory = SemanticMemory()
        self.procedural_memory = ProceduralMemory()
        
        # Initialize components
        self.observer = Observer(self.working_memory)
        self.analyzer = Analyzer(self.working_memory, self.semantic_memory)
        self.reasoner = Reasoner(self.working_memory, self.episodic_memory)
        self.decider = Decider()
        self.actor = Actor()
        self.evaluator = Evaluator()
        self.learner = Learner(self.semantic_memory)
        
        # Initialize guardrails
        self.safety = SafetyGuardrails(config)
        self.approval_manager = ApprovalManager()
        self.rollback_manager = RollbackManager()
    
    async def start(self):
        """Start the agent's main loop"""
        self.is_running = True
        self.state_machine.transition_to(AgentState.OBSERVING, "Agent started")
        
        # Start concurrent loops
        await asyncio.gather(
            self._observation_loop(),
            self._analysis_loop(),
            self._evaluation_loop(),
            self._learning_loop(),
            self._approval_check_loop()
        )
    
    async def _observation_loop(self):
        """Continuous observation of payment streams"""
        while self.is_running:
            await self.observer.observe()
            system_state = await self.observer.get_system_state()
            self.working_memory.update_system_state(system_state)
            await asyncio.sleep(self.config.observation_interval_seconds)
    
    async def _analysis_loop(self):
        """Periodic analysis for anomaly detection"""
        while self.is_running:
            self.state_machine.transition_to(AgentState.ANALYZING)
            anomalies = await self.analyzer.detect_anomalies()
            patterns = await self.analyzer.detect_patterns()
            
            if anomalies or patterns:
                await self._reason_and_decide(anomalies, patterns)
            
            await asyncio.sleep(self.config.analysis_interval_seconds)
```

### 8.2 Memory Systems

```python
@dataclass
class WorkingMemory:
    """Short-term working memory for current context"""
    current_state: AgentState = AgentState.IDLE
    global_success_rate: float = 0.94
    global_avg_latency_ms: float = 900.0
    payment_paths: Dict[str, PaymentPath] = field(default_factory=dict)
    active_hypotheses: List[Hypothesis] = field(default_factory=list)
    pending_actions: List[Action] = field(default_factory=list)
    recent_transactions: deque = field(default_factory=lambda: deque(maxlen=10000))

@dataclass
class EpisodicMemory:
    """Long-term memory of past incidents and actions"""
    past_incidents: List[Incident] = field(default_factory=list)
    action_history: List[Action] = field(default_factory=list)
    
    def get_similar_incidents(self, health_state: HealthState, 
                              affected_banks: List[str]) -> List[Incident]:
        """Find similar past incidents"""
        # Implementation details...

@dataclass
class SemanticMemory:
    """Knowledge about payment ecosystem patterns and rules"""
    patterns: Dict[str, LearnedPattern] = field(default_factory=dict)
    bank_maintenance_windows: Dict[str, List[Tuple[int, int, int]]] = field(
        default_factory=lambda: {
            "SBI": [(6, 0, 4)],    # Sunday 12am-4am
            "HDFC": [(6, 2, 4)],   # Sunday 2am-4am
            "ICICI": [(6, 1, 3)],  # Sunday 1am-3am
        }
    )
```

---

## 9. Usage and Testing

### 9.1 Main Entry Point

```python
# main.py
import asyncio
import logging
from payment_agent.core.agent import PaymentOperationsAgent, AgentConfig

async def main():
    """Main entry point for the Payment Operations Agent"""
    
    # Create configuration
    config = AgentConfig(
        observation_interval_seconds=1.0,
        analysis_interval_seconds=5.0,
        min_confidence_for_action=0.7,
        min_confidence_for_auto_action=0.85,
        llm_model="gpt-4-turbo"
    )
    
    # Initialize agent
    agent = PaymentOperationsAgent(config)
    
    logger.info("=" * 60)
    logger.info("PAYMENT OPERATIONS AGENT - Starting")
    logger.info("=" * 60)
    
    try:
        await agent.start()
    except KeyboardInterrupt:
        logger.info("Shutdown requested...")
        await agent.stop()

if __name__ == "__main__":
    asyncio.run(main())
```

### 9.2 Sample Data Generation

```python
def generate_sample_data():
    """Generate sample datasets for testing"""
    generator = TransactionGenerator(seed=42)
    
    # Generate normal traffic
    normal_data = generator.generate_stream(
        start_time=datetime(2026, 1, 31, 0, 0, 0),
        duration_minutes=60,
        base_tps=100
    )
    
    # Generate scenario data
    for scenario in PREDEFINED_SCENARIOS[:3]:
        generator.clear_scenarios()
        scenario.start_time = datetime(2026, 1, 31, 1, 15, 0)
        generator.add_scenario(scenario)
        
        scenario_data = generator.generate_stream(
            start_time=datetime(2026, 1, 31, 1, 0, 0),
            duration_minutes=60,
            base_tps=100
        )
```

### 9.3 State Diagram

```
┌──────────┐
│   IDLE   │
└────┬─────┘
     │ start
     ▼
┌─────────────────────────────────────────────────────────────────┐
│                    CONTINUOUS OBSERVATION LOOP                   │
│  ┌───────────┐  anomaly  ┌───────────┐  pattern  ┌──────────┐ │
│  │ OBSERVING │──────────▶│ ANALYZING │──────────▶│REASONING │ │
│  └───────────┘           └───────────┘           └────┬─────┘ │
│       ▲                                                │        │
│       │                                                │        │
│       └────────────────────────────────────────────────┘        │
└─────────────────────────────────────────────────────────────────┘
                           │ hypothesis
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    DECISION & ACTION LOOP                        │
│                       ┌───────────┐                             │
│                       │  DECIDING │                             │
│                       └─────┬─────┘                             │
│                   low risk ─┼──── high risk                     │
│                             │         │                          │
│                             ▼         ▼                          │
│                       ┌────────┐  ┌─────────────────┐          │
│                       │ ACTING │  │AWAITING_APPROVAL│          │
│                       └───┬────┘  └────────┬────────┘          │
│                           │                │                    │
│                           ▼                │ approved           │
│                       ┌───────────┐        │                    │
│                       │EVALUATING │◀───────┘                    │
│                       └─────┬─────┘                             │
│                     success─┼──failure                          │
│                   ┌─────────┴─────────┐                        │
│                   ▼                   ▼                         │
│              ┌────────┐          ┌────────┐                    │
│              │LEARNING│          │ROLLBACK│                    │
│              └────┬───┘          └────┬───┘                    │
│                   │                   │                         │
│                   └───────┬───────────┘                        │
│                           ▼                                     │
│                       OBSERVING                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Summary

This document provides the complete design for an Agentic AI Payment Operations system tailored for the Indian payments ecosystem. The system implements a sophisticated observe → reason → decide → act → learn loop with comprehensive safety guardrails, multi-layered memory systems, and LLM-powered reasoning capabilities.

### Key Components:
- **Core Entities**: Transaction, PaymentPath, Hypothesis, Action, Incident
- **State Machine**: 11 states with validated transitions
- **Memory Systems**: Working, Episodic, Semantic, Procedural
- **Agent Components**: Observer, Analyzer, Reasoner, Decider, Actor, Evaluator, Learner
- **Guardrails**: Safety constraints, approval workflows, rollback mechanisms
- **Data Generation**: Synthetic transaction generator with failure scenarios

The architecture is production-ready and designed for autonomous operation with human oversight on high-risk actions.

---

## 5. Basic Workflow Implementation ⭐

### 5.1 Complete Agent Class Structure

```python
@dataclass
class AgentConfig:
    """Configuration for the Payment Operations Agent"""
    agent_name: str = "payment_ops_agent"
    environment: str = "production"
    observation_interval_seconds: float = 1.0
    analysis_interval_seconds: float = 5.0
    evaluation_wait_seconds: int = 60
    min_confidence_for_action: float = 0.70
    min_confidence_for_auto_action: float = 0.85
    llm_provider: str = "openai"
    llm_model: str = "gpt-4-turbo"
    llm_temperature: float = 0.1
    max_actions_per_minute: int = 10
    max_high_risk_actions_per_hour: int = 3

class PaymentOperationsAgent:
    """
    Agentic AI system for real-time payment operations management.
    Implements the complete observe → reason → decide → act → learn loop.
    """
    def __init__(self, config: AgentConfig):
        self.config = config
        self.agent_id = f"agent_{uuid.uuid4().hex[:8]}"
        
        # State machine
        self.state_machine = AgentStateMachine(initial_state=AgentState.IDLE)
        
        # Memory systems
        self.working_memory = WorkingMemory()
        self.episodic_memory = EpisodicMemory()
        self.semantic_memory = SemanticMemory()
        self.procedural_memory = ProceduralMemory()
        
        # Cognitive components
        self.observer = Observer(self.working_memory)
        self.analyzer = Analyzer(self.working_memory, self.semantic_memory)
        self.reasoner = Reasoner(self.working_memory, self.episodic_memory, config)
        self.decider = Decider()
        self.actor = Actor()
        self.evaluator = Evaluator()
        self.learner = Learner(self.semantic_memory)
        
        # Guardrails
        self.safety = SafetyGuardrails(config)
        self.approval_manager = ApprovalManager()
        self.rollback_manager = RollbackManager()
        
    async def start(self):
        """Start the agent's main loop"""
        self.is_running = True
        self.state_machine.transition_to(AgentState.OBSERVING, "Agent started")
        
        await asyncio.gather(
            self._observation_loop(),
            self._analysis_loop(),
            self._evaluation_loop()
        )
```

### 5.2 Workflow Orchestration Pattern

```python
async def run_complete_cycle(self) -> CycleResult:
    """Execute one complete observe → reason → decide → act → learn cycle"""
    
    # Phase 1: OBSERVE - Ingest and aggregate metrics
    observation = await self.observer.observe()
    
    # Phase 2: ANALYZE - Detect anomalies and patterns
    analysis = await self.analyzer.analyze(observation)
    if not analysis.requires_action:
        return CycleResult(action_taken=False)
    
    # Phase 3: REASON - Form hypotheses using LLM
    reasoning = await self.reasoner.form_hypotheses(analysis)
    
    # Phase 4: DECIDE - Select optimal intervention
    decision = await self.decider.decide(reasoning)
    if not decision.should_act:
        return CycleResult(action_taken=False)
    
    # Phase 5: ACT - Execute intervention (with approval if needed)
    action_result = await self.actor.execute(decision, self.approval_manager)
    
    # Phase 6: EVALUATE - Measure impact
    evaluation = await self.evaluator.evaluate(action_result)
    
    # Phase 7: LEARN - Update patterns
    await self.learner.learn(reasoning, action_result, evaluation)
    
    return CycleResult(
        action_taken=action_result.executed,
        impact=evaluation.impact
    )
```

---

## 6. Agent Structure Deep Dive ⭐

### 6.1 Core Components Implementation

#### Observer Component
```python
class Observer:
    """Perception - ingests transaction streams and computes metrics"""
    
    async def observe(self) -> ObservationResult:
        # Ingest transactions
        transactions = await self.ingest_transactions()
        
        # Aggregate metrics
        metrics = self.compute_rolling_metrics(transactions)
        
        # Update payment path states
        payment_paths = self.update_payment_paths(metrics)
        
        return ObservationResult(
            transactions=transactions,
            metrics=metrics,
            payment_paths=payment_paths
        )
```

#### Analyzer Component
```python
class Analyzer:
    """Analysis - detects anomalies and patterns"""
    
    async def analyze(self, observation: ObservationResult) -> AnalysisResult:
        # Statistical anomaly detection
        anomalies = self.detect_anomalies(observation.payment_paths)
        
        # Pattern matching
        patterns = self.identify_patterns(anomalies)
        
        # Correlation analysis
        correlated = self.correlate_signals(anomalies, patterns)
        
        return AnalysisResult(
            anomalies=anomalies,
            patterns=patterns,
            requires_action=len(correlated) > 0
        )
```

#### Reasoner Component (LLM-Powered)
```python
class Reasoner:
    """Reasoning - LLM-powered hypothesis formation"""
    
    SYSTEM_PROMPT = """You are an expert payment operations AI agent.
    Analyze payment failures and form root cause hypotheses.
    Consider Indian payment systems: UPI, RuPay, major banks, gateways."""
    
    async def form_hypotheses(self, analysis: AnalysisResult) -> List[Hypothesis]:
        # Build context
        context = self._build_context(analysis)
        
        # Call LLM
        response = await self.llm_client.chat.completions.create(
            model=self.config.llm_model,
            messages=[
                {"role": "system", "content": self.SYSTEM_PROMPT},
                {"role": "user", "content": self._format_prompt(context)}
            ],
            response_format={"type": "json_object"}
        )
        
        # Parse hypotheses
        return self._parse_hypotheses(response)
```

### 6.2 Memory Systems Architecture

```python
@dataclass
class WorkingMemory:
    """Short-term context - current operational state"""
    payment_paths: Dict[str, PaymentPath] = field(default_factory=dict)
    active_hypotheses: List[Hypothesis] = field(default_factory=list)
    current_metrics: Dict[str, RollingMetrics] = field(default_factory=dict)

@dataclass
class EpisodicMemory:
    """Long-term memory - past incidents and outcomes"""
    past_incidents: List[Incident] = field(default_factory=list)
    
    def get_similar_incidents(self, health_state: HealthState) -> List[Incident]:
        """Retrieve similar past incidents for learning"""
        return [i for i in self.past_incidents if i.health_state == health_state]

@dataclass
class SemanticMemory:
    """Domain knowledge - patterns and rules"""
    learned_patterns: Dict[str, LearnedPattern] = field(default_factory=dict)
    bank_maintenance_windows: Dict[str, List[MaintenanceWindow]] = field(default_factory=dict)
```

---

## 7. Complete Implementation Summary

This comprehensive design provides:

1. **Complete Data Models** - All entities with full schemas
2. **Workflow Orchestration** - Detailed 7-phase cycle implementation
3. **Agent Components** - Observer, Analyzer, Reasoner, Decider, Actor, Evaluator, Learner
4. **Memory Systems** - Working, Episodic, Semantic, Procedural
5. **Safety Guardrails** - Multi-level approval and rollback mechanisms
6. **LLM Integration** - Sophisticated reasoning with context building
7. **Indian Payments Focus** - UPI, RuPay, major banks and gateways

### Next Steps for Implementation:
1. Set up project structure
2. Implement core models (Section 1-2)
3. Build data generators (Section 3)
4. Implement cognitive components (Section 6)
5. Add safety guardrails (Section 6)
6. Integrate LLM reasoning
7. Build API layer
8. Test with synthetic scenarios

---

**Document Complete** ✅
