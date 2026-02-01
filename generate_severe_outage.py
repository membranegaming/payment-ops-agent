"""Generate a severe outage dataset for testing the AI agent."""
import json
from datetime import datetime, timedelta
from pathlib import Path
import random
import uuid
import numpy as np

# Simple transaction generator with SEVERE failures
def generate_severe_outage_dataset():
    output_dir = Path("payment_agent/data/generated")
    output_dir.mkdir(parents=True, exist_ok=True)
    
    banks = ["SBI", "HDFC", "ICICI", "AXIS", "KOTAK", "PNB"]
    gateways = ["razorpay", "payu", "ccavenue", "phonepe"]
    error_codes = ["U30", "U28", "ZA", "timeout", "ZS"]
    
    transactions = []
    start_time = datetime(2026, 1, 31, 10, 0, 0)
    
    # Generate 10000 transactions with VERY LOW success rate
    for i in range(10000):
        timestamp = start_time + timedelta(seconds=i * 0.5)
        
        # 40% success rate overall - SEVERE degradation
        is_success = random.random() < 0.40
        
        txn = {
            "transaction_id": f"tx_{uuid.uuid4().hex[:12]}",
            "timestamp": timestamp.isoformat(),
            "merchant_id": f"merchant_{random.randint(1, 100):04d}",
            "merchant_category": random.choice(["retail", "grocery", "ecommerce"]),
            "amount": round(random.uniform(100, 5000), 2),
            "currency": "INR",
            "payment_method": random.choice(["upi", "card"]),
            "upi_handle": f"user{random.randint(1000, 9999)}@paytm",
            "card_network": random.choice(["rupay", "visa", "mastercard"]),
            "issuer_bank": random.choice(banks),
            "issuer_country": "IN",
            "bin": f"{random.randint(400000, 599999)}",
            "gateway": random.choice(gateways),
            "gateway_region": "ap-south-1",
            "country": "IN",
            "status": "success" if is_success else "failed",
            "response_code": "00" if is_success else random.choice(error_codes),
            "response_code_raw": "success" if is_success else "error",
            "failure_category": None if is_success else "PSP_UNAVAILABLE",
            "latency_ms": random.randint(200, 800) if is_success else random.randint(2000, 5000),
            "gateway_latency_ms": random.randint(100, 500),
            "network_latency_ms": random.randint(50, 200),
            "retry_count": 0 if is_success else random.randint(1, 3),
            "max_retries_allowed": 3,
            "is_retry": random.random() < 0.1,
            "original_transaction_id": None,
            "retry_delay_ms": 0,
            "risk_score": round(random.uniform(0.01, 0.15), 4),
            "fraud_signals": [],
            "two_factor_attempted": False,
            "two_factor_success": None,
            "two_factor_version": None,
            "tokenized": False,
            "recurring": False,
            "customer_id": f"cust_{random.randint(1, 1000):05d}",
            "session_id": f"sess_{uuid.uuid4().hex[:8]}",
            "idempotency_key": f"idem_tx_{uuid.uuid4().hex[:12]}"
        }
        transactions.append(txn)
    
    # Save to file
    filepath = output_dir / "severe_outage.jsonl"
    with open(filepath, 'w') as f:
        for txn in transactions:
            f.write(json.dumps(txn) + '\n')
    
    # Calculate stats
    successes = sum(1 for t in transactions if t['status'] == 'success')
    print(f"✅ Generated {len(transactions)} transactions")
    print(f"📊 Success rate: {successes/len(transactions)*100:.1f}%")
    print(f"📁 Saved to: {filepath}")
    
    return filepath

if __name__ == "__main__":
    generate_severe_outage_dataset()
