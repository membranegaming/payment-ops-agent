"""
Synthetic Transaction Data Generator for Payment Operations Agent.
Generates realistic payment transaction data for the Indian ecosystem.
"""
import random
import uuid
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

from payment_agent.models.entities import (
    Transaction, INDIAN_BANKS, UPI_PSPS, GATEWAYS, 
    MERCHANT_CATEGORIES, UPI_ERROR_CODES, FAILURE_CATEGORIES
)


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
    success_multiplier: float = 1.0  # 1.0 = no change, 0.5 = 50% success
    latency_multiplier: float = 1.0  # 1.0 = no change, 2.0 = 2x latency
    error_codes: List[str] = field(default_factory=list)
    
    # Timing
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration_minutes: int = 30
    
    def is_active(self, timestamp: datetime) -> bool:
        """Check if scenario is active at given timestamp"""
        if self.start_time is None:
            return False
        end = self.end_time or (self.start_time + timedelta(minutes=self.duration_minutes))
        return self.start_time <= timestamp <= end
    
    def matches_transaction(self, txn_attrs: Dict) -> bool:
        """Check if transaction matches scenario filters"""
        if self.payment_method and txn_attrs.get("payment_method") != self.payment_method:
            return False
        if self.issuer_bank and txn_attrs.get("issuer_bank") != self.issuer_bank:
            return False
        if self.gateway and txn_attrs.get("gateway") != self.gateway:
            return False
        if self.card_network and txn_attrs.get("card_network") != self.card_network:
            return False
        return True


# Predefined failure scenarios for testing
PREDEFINED_SCENARIOS = [
    FailureScenario(
        scenario_id="S001",
        name="SBI UPI Degradation",
        description="SBI PSP experiencing high failure rates on UPI",
        payment_method="upi",
        issuer_bank="SBI",
        success_multiplier=0.55,
        latency_multiplier=2.8,
        error_codes=["U30", "U28", "ZA"],
        duration_minutes=30
    ),
    FailureScenario(
        scenario_id="S002",
        name="Razorpay Gateway Throttling",
        description="Razorpay rate limiting due to high load",
        gateway="razorpay",
        success_multiplier=0.70,
        latency_multiplier=3.5,
        error_codes=["ZS", "timeout"],
        duration_minutes=15
    ),
    FailureScenario(
        scenario_id="S003",
        name="HDFC Card Network Issue",
        description="HDFC bank having issues with card transactions",
        payment_method="card",
        issuer_bank="HDFC",
        success_multiplier=0.40,
        latency_multiplier=4.0,
        error_codes=["ZR", "ZM", "timeout"],
        duration_minutes=45
    ),
    FailureScenario(
        scenario_id="S004",
        name="Retry Storm",
        description="Self-inflicted cascade from aggressive retries",
        success_multiplier=0.25,
        latency_multiplier=5.0,
        error_codes=["U28", "timeout", "ZA"],
        duration_minutes=10
    ),
    FailureScenario(
        scenario_id="S005",
        name="2FA Service Degradation",
        description="Two-factor authentication service experiencing issues",
        payment_method="card",
        success_multiplier=0.60,
        latency_multiplier=2.0,
        error_codes=["2fa_timeout", "2fa_failed"],
        duration_minutes=20
    ),
]


class TransactionGenerator:
    """
    Generates realistic payment transaction data for the Indian ecosystem.
    
    Features:
    - Realistic distribution of payment methods (UPI dominant)
    - Time-based patterns (business hours, weekends)
    - Failure scenario injection
    - Retry logic simulation
    """
    
    # Payment method distribution (India-specific: UPI dominant)
    PAYMENT_METHODS = ["upi", "card", "netbanking", "wallet", "imps"]
    PAYMENT_METHOD_WEIGHTS = [0.55, 0.25, 0.10, 0.07, 0.03]
    
    # Card network distribution
    CARD_NETWORKS = ["rupay", "visa", "mastercard", "amex"]
    CARD_NETWORK_WEIGHTS = [0.45, 0.30, 0.20, 0.05]
    
    def __init__(self, seed: int = 42):
        """Initialize generator with random seed for reproducibility"""
        self.rng = np.random.default_rng(seed)
        random.seed(seed)
        self.merchants = [f"merchant_{i:04d}" for i in range(1, 201)]
        self.customers = [f"cust_{i:05d}" for i in range(1, 10001)]
        self.active_scenarios: List[FailureScenario] = []
        
        # Normalize weights to ensure they sum to 1.0
        bank_weights = np.array([
            0.18, 0.15, 0.12, 0.10, 0.08,  # SBI, HDFC, ICICI, AXIS, KOTAK
            0.06, 0.05, 0.04, 0.03, 0.03,  # PNB, BOB, CANARA, UNION, IDBI
            0.03, 0.03, 0.02, 0.02, 0.02,  # YES, INDUSIND, FEDERAL, IDFC, RBL
            0.01, 0.01, 0.01, 0.01, 0.01   # Small banks
        ])
        self.bank_weights = bank_weights / bank_weights.sum()
        
        gateway_weights = np.array([0.30, 0.20, 0.15, 0.12, 0.10, 0.05, 0.05, 0.03])
        self.gateway_weights = gateway_weights / gateway_weights.sum()
        
    def add_scenario(self, scenario: FailureScenario) -> None:
        """Add a failure scenario"""
        self.active_scenarios.append(scenario)
        
    def clear_scenarios(self) -> None:
        """Clear all failure scenarios"""
        self.active_scenarios = []
    
    def generate_transaction(self, timestamp: datetime) -> Transaction:
        """Generate a single realistic transaction"""
        
        # Select payment method
        payment_method = self.rng.choice(
            self.PAYMENT_METHODS, 
            p=self.PAYMENT_METHOD_WEIGHTS
        )
        
        # Select bank and gateway
        issuer_bank = self.rng.choice(INDIAN_BANKS, p=self.bank_weights)
        gateway = self.rng.choice(GATEWAYS, p=self.gateway_weights)
        
        # Generate transaction attributes
        txn_id = f"tx_{uuid.uuid4().hex[:12]}"
        merchant_id = random.choice(self.merchants)
        merchant_category = random.choice(MERCHANT_CATEGORIES)
        customer_id = random.choice(self.customers)
        
        # Amount distribution (realistic for India)
        amount = self._generate_amount()
        
        # Payment method specific fields
        upi_handle = None
        card_network = None
        bin_number = None
        
        if payment_method == "upi":
            psp = random.choice(UPI_PSPS)
            upi_handle = f"user{random.randint(1000, 9999)}@{psp}"
        elif payment_method == "card":
            card_network = self.rng.choice(
                self.CARD_NETWORKS, 
                p=self.CARD_NETWORK_WEIGHTS
            )
            bin_number = f"{random.randint(400000, 699999)}"
        
        # Create base transaction attributes for scenario matching
        txn_attrs = {
            "payment_method": payment_method,
            "issuer_bank": issuer_bank,
            "gateway": gateway,
            "card_network": card_network
        }
        
        # Determine success and latency based on scenarios
        base_success_rate = 0.94
        base_latency = int(self.rng.normal(loc=800, scale=200))
        base_latency = max(100, min(base_latency, 3000))
        
        # Apply active scenarios
        for scenario in self.active_scenarios:
            if scenario.is_active(timestamp) and scenario.matches_transaction(txn_attrs):
                base_success_rate *= scenario.success_multiplier
                base_latency = int(base_latency * scenario.latency_multiplier)
        
        # Determine success/failure
        is_success = self.rng.random() < base_success_rate
        status = "success" if is_success else "failed"
        
        # Generate response codes
        response_code = "00"
        response_code_raw = "success"
        failure_category = None
        
        if not is_success:
            # Select error code based on active scenarios or random
            available_errors = list(UPI_ERROR_CODES.keys())
            for scenario in self.active_scenarios:
                if scenario.is_active(timestamp) and scenario.matches_transaction(txn_attrs):
                    if scenario.error_codes:
                        available_errors = scenario.error_codes
                        break
            
            response_code = random.choice([e for e in available_errors if e != "00"])
            response_code_raw = UPI_ERROR_CODES.get(response_code, "unknown_error")
            failure_category = random.choice(FAILURE_CATEGORIES)
        
        # Split latency between gateway and network
        gateway_latency = int(base_latency * 0.8)
        network_latency = base_latency - gateway_latency
        
        # Retry logic
        is_retry = random.random() < 0.08  # 8% retry rate baseline
        retry_count = random.randint(1, 3) if is_retry else 0
        original_txn_id = f"tx_{uuid.uuid4().hex[:12]}" if is_retry else None
        
        # Risk score (higher for failed transactions)
        risk_score = self.rng.uniform(0.01, 0.15) if is_success else self.rng.uniform(0.10, 0.50)
        
        # 2FA for card transactions
        two_factor_attempted = payment_method == "card" and amount > 2000
        two_factor_success = is_success if two_factor_attempted else None
        
        return Transaction(
            transaction_id=txn_id,
            timestamp=timestamp,
            merchant_id=merchant_id,
            merchant_category=merchant_category,
            amount=amount,
            currency="INR",
            payment_method=payment_method,
            upi_handle=upi_handle,
            card_network=card_network,
            issuer_bank=issuer_bank,
            issuer_country="IN",
            bin=bin_number,
            gateway=gateway,
            gateway_region="ap-south-1",
            country="IN",
            status=status,
            response_code=response_code,
            response_code_raw=response_code_raw,
            failure_category=failure_category,
            latency_ms=base_latency,
            gateway_latency_ms=gateway_latency,
            network_latency_ms=network_latency,
            retry_count=retry_count,
            max_retries_allowed=3,
            is_retry=is_retry,
            original_transaction_id=original_txn_id,
            retry_delay_ms=random.randint(500, 2000) if is_retry else 0,
            risk_score=round(risk_score, 4),
            fraud_signals=[],
            two_factor_attempted=two_factor_attempted,
            two_factor_success=two_factor_success,
            two_factor_version="2.0" if two_factor_attempted else None,
            tokenized=random.random() < 0.3,
            recurring=random.random() < 0.05,
            customer_id=customer_id,
            session_id=f"sess_{uuid.uuid4().hex[:8]}",
            idempotency_key=f"idem_{txn_id}"
        )
    
    def _generate_amount(self) -> float:
        """Generate realistic transaction amount for India"""
        # Mixed distribution: mostly small, some medium, few large
        tier = self.rng.choice(
            ["small", "medium", "large", "very_large"],
            p=[0.50, 0.35, 0.12, 0.03]
        )
        
        if tier == "small":
            return round(self.rng.uniform(10, 500), 2)
        elif tier == "medium":
            return round(self.rng.uniform(500, 5000), 2)
        elif tier == "large":
            return round(self.rng.uniform(5000, 50000), 2)
        else:
            return round(self.rng.uniform(50000, 200000), 2)
    
    def generate_batch(
        self, 
        count: int, 
        start_time: datetime = None,
        time_spread_seconds: int = 60
    ) -> List[Transaction]:
        """Generate a batch of transactions within a time window"""
        start_time = start_time or datetime.utcnow()
        transactions = []
        
        for _ in range(count):
            # Spread transactions across the time window
            offset_seconds = self.rng.uniform(0, time_spread_seconds)
            timestamp = start_time + timedelta(seconds=offset_seconds)
            transactions.append(self.generate_transaction(timestamp))
        
        return sorted(transactions, key=lambda t: t.timestamp)
    
    def generate_stream(
        self,
        start_time: datetime,
        duration_minutes: int,
        base_tps: float = 100
    ) -> List[Transaction]:
        """
        Generate a continuous stream of transactions.
        
        Args:
            start_time: Start time for the stream
            duration_minutes: Duration of the stream in minutes
            base_tps: Base transactions per second
        
        Returns:
            List of transactions sorted by timestamp
        """
        transactions = []
        current_time = start_time
        end_time = start_time + timedelta(minutes=duration_minutes)
        
        while current_time < end_time:
            # Vary TPS based on time of day (business hours pattern)
            hour = current_time.hour
            tps_multiplier = self._get_tps_multiplier(hour)
            actual_tps = base_tps * tps_multiplier
            
            # Generate transactions for this second
            txn_count = int(self.rng.poisson(actual_tps))
            
            for _ in range(txn_count):
                offset_ms = self.rng.uniform(0, 1000)
                timestamp = current_time + timedelta(milliseconds=offset_ms)
                transactions.append(self.generate_transaction(timestamp))
            
            current_time += timedelta(seconds=1)
        
        return sorted(transactions, key=lambda t: t.timestamp)
    
    def _get_tps_multiplier(self, hour: int) -> float:
        """Get TPS multiplier based on hour (India time patterns)"""
        # Peak hours: 10-14, 18-22
        # Low: 0-6
        if 0 <= hour < 6:
            return 0.2
        elif 6 <= hour < 9:
            return 0.5
        elif 9 <= hour < 14:
            return 1.2
        elif 14 <= hour < 17:
            return 0.8
        elif 17 <= hour < 22:
            return 1.3
        else:
            return 0.4


def save_transactions_jsonl(
    transactions: List[Transaction], 
    filepath: str
) -> None:
    """Save transactions to JSONL format"""
    path = Path(filepath)
    path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(filepath, 'w') as f:
        for txn in transactions:
            f.write(json.dumps(txn.to_dict()) + '\n')
    
    print(f"✅ Saved {len(transactions)} transactions to {filepath}")


def save_transactions_parquet(
    transactions: List[Transaction],
    filepath: str
) -> None:
    """Save transactions to Parquet format"""
    path = Path(filepath)
    path.parent.mkdir(parents=True, exist_ok=True)
    
    # Convert to DataFrame
    data = [txn.to_dict() for txn in transactions]
    df = pd.DataFrame(data)
    
    # Save to parquet
    df.to_parquet(filepath, compression='snappy', index=False)
    
    print(f"✅ Saved {len(transactions)} transactions to {filepath}")


def generate_sample_datasets(output_dir: str = "payment_agent/data/generated") -> Dict[str, str]:
    """
    Generate sample datasets for testing and development.
    
    Returns:
        Dictionary mapping dataset names to file paths
    """
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    
    generator = TransactionGenerator(seed=42)
    datasets = {}
    
    # 1. Normal traffic (1 hour)
    print("📊 Generating normal traffic dataset...")
    normal_start = datetime(2026, 1, 31, 10, 0, 0)
    normal_transactions = generator.generate_stream(
        start_time=normal_start,
        duration_minutes=60,
        base_tps=100
    )
    
    normal_jsonl = str(output_path / "normal_traffic.jsonl")
    save_transactions_jsonl(normal_transactions, normal_jsonl)
    datasets["normal_traffic"] = normal_jsonl
    
    # 2. SBI UPI Outage scenario
    print("📊 Generating SBI UPI outage scenario...")
    generator.clear_scenarios()
    scenario = PREDEFINED_SCENARIOS[0]  # SBI UPI Degradation
    scenario.start_time = datetime(2026, 1, 31, 11, 15, 0)
    generator.add_scenario(scenario)
    
    outage_start = datetime(2026, 1, 31, 11, 0, 0)
    outage_transactions = generator.generate_stream(
        start_time=outage_start,
        duration_minutes=60,
        base_tps=100
    )
    
    outage_jsonl = str(output_path / "sbi_upi_outage.jsonl")
    save_transactions_jsonl(outage_transactions, outage_jsonl)
    datasets["sbi_upi_outage"] = outage_jsonl
    
    # 3. Gateway throttling scenario
    print("📊 Generating gateway throttling scenario...")
    generator.clear_scenarios()
    scenario = PREDEFINED_SCENARIOS[1]  # Razorpay Gateway Throttling
    scenario.start_time = datetime(2026, 1, 31, 12, 30, 0)
    generator.add_scenario(scenario)
    
    throttle_start = datetime(2026, 1, 31, 12, 0, 0)
    throttle_transactions = generator.generate_stream(
        start_time=throttle_start,
        duration_minutes=60,
        base_tps=100
    )
    
    throttle_jsonl = str(output_path / "gateway_throttling.jsonl")
    save_transactions_jsonl(throttle_transactions, throttle_jsonl)
    datasets["gateway_throttling"] = throttle_jsonl
    
    # 4. Multiple scenarios (complex)
    print("📊 Generating multi-scenario dataset...")
    generator.clear_scenarios()
    
    # Add multiple overlapping scenarios
    s1 = PREDEFINED_SCENARIOS[0].copy() if hasattr(PREDEFINED_SCENARIOS[0], 'copy') else FailureScenario(
        scenario_id="S001", name="SBI UPI Degradation", description="SBI PSP issues",
        payment_method="upi", issuer_bank="SBI", success_multiplier=0.55, latency_multiplier=2.8,
        error_codes=["U30", "U28", "ZA"], duration_minutes=30
    )
    s1.start_time = datetime(2026, 1, 31, 13, 10, 0)
    
    s2 = FailureScenario(
        scenario_id="S002", name="Razorpay Throttling", description="Gateway issues",
        gateway="razorpay", success_multiplier=0.70, latency_multiplier=3.5,
        error_codes=["ZS", "timeout"], duration_minutes=15
    )
    s2.start_time = datetime(2026, 1, 31, 13, 20, 0)
    
    generator.add_scenario(s1)
    generator.add_scenario(s2)
    
    multi_start = datetime(2026, 1, 31, 13, 0, 0)
    multi_transactions = generator.generate_stream(
        start_time=multi_start,
        duration_minutes=60,
        base_tps=100
    )
    
    multi_jsonl = str(output_path / "multi_scenario.jsonl")
    save_transactions_jsonl(multi_transactions, multi_jsonl)
    datasets["multi_scenario"] = multi_jsonl
    
    # Save one dataset as parquet for variety
    parquet_path = str(output_path / "normal_traffic.parquet")
    save_transactions_parquet(normal_transactions, parquet_path)
    datasets["normal_traffic_parquet"] = parquet_path
    
    print("\n" + "="*60)
    print("✅ DATASET GENERATION COMPLETE")
    print("="*60)
    
    total_txns = sum([
        len(normal_transactions),
        len(outage_transactions),
        len(throttle_transactions),
        len(multi_transactions)
    ])
    
    print(f"📈 Total transactions generated: {total_txns:,}")
    print(f"📁 Output directory: {output_path.absolute()}")
    print("\nGenerated files:")
    for name, path in datasets.items():
        print(f"  • {name}: {path}")
    
    return datasets


if __name__ == "__main__":
    # Generate sample datasets when run directly
    generate_sample_datasets()
