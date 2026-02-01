"""
Observer Component.
Ingests transaction streams and computes rolling metrics for payment paths.
"""
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Iterator
from pathlib import Path
from collections import defaultdict
import logging
import numpy as np

from payment_agent.models.entities import (
    Transaction, PaymentPath, RollingMetrics, Baseline, HealthState
)

logger = logging.getLogger(__name__)


class Observer:
    """
    Perception component - ingests transaction streams and computes metrics.
    
    Responsibilities:
    - Ingest transactions from JSONL files or simulated streams
    - Compute rolling metrics (1m, 5m, 15m, 1h windows)
    - Update payment path health states
    - Detect basic threshold violations
    """
    
    def __init__(self, data_dir: str = None):
        # Default to data/generated relative to the package root
        if data_dir is None:
            # Get the directory where this file is located
            current_dir = Path(__file__).parent.parent
            data_dir = current_dir / "data" / "generated"
        self.data_dir = Path(data_dir)
        self.current_file: Optional[str] = None
        self.file_iterator: Optional[Iterator] = None
        self.transactions_buffer: List[Transaction] = []
        self.payment_paths: Dict[str, PaymentPath] = {}
        self.last_observation_time: Optional[datetime] = None
        
        # Metrics windows (in seconds)
        self.window_sizes = {
            "1m": 60,
            "5m": 300,
            "15m": 900,
            "1h": 3600
        }
        
        # Transaction buffer for each window
        self.window_buffers: Dict[str, List[Transaction]] = {
            "1m": [],
            "5m": [],
            "15m": [],
            "1h": []
        }
        
        # Simulation state
        self.simulation_time: Optional[datetime] = None
        self.simulation_speed: float = 1.0  # 1.0 = real-time
        self.batch_size: int = 100  # Transactions per observation
    
    def load_dataset(self, filename: str) -> bool:
        """Load a dataset file for streaming."""
        filepath = self.data_dir / filename
        if not filepath.exists():
            logger.error(f"Dataset not found: {filepath}")
            return False
        
        self.current_file = str(filepath)
        self._open_file()
        logger.info(f"Loaded dataset: {filename}")
        return True
    
    def _open_file(self):
        """Open file for streaming."""
        self.file_iterator = open(self.current_file, 'r')
    
    def _parse_transaction(self, line: str) -> Optional[Transaction]:
        """Parse a JSON line into a Transaction."""
        try:
            data = json.loads(line.strip())
            return Transaction(
                transaction_id=data["transaction_id"],
                timestamp=datetime.fromisoformat(data["timestamp"]),
                merchant_id=data["merchant_id"],
                merchant_category=data["merchant_category"],
                amount=data["amount"],
                currency=data.get("currency", "INR"),
                payment_method=data["payment_method"],
                upi_handle=data.get("upi_handle"),
                card_network=data.get("card_network"),
                issuer_bank=data["issuer_bank"],
                issuer_country=data.get("issuer_country", "IN"),
                bin=data.get("bin"),
                gateway=data["gateway"],
                gateway_region=data.get("gateway_region", "ap-south-1"),
                country=data.get("country", "IN"),
                status=data["status"],
                response_code=data.get("response_code"),
                response_code_raw=data.get("response_code_raw"),
                failure_category=data.get("failure_category"),
                latency_ms=data["latency_ms"],
                gateway_latency_ms=data.get("gateway_latency_ms", 0),
                network_latency_ms=data.get("network_latency_ms", 0),
                retry_count=data.get("retry_count", 0),
                max_retries_allowed=data.get("max_retries_allowed", 3),
                is_retry=data.get("is_retry", False),
                original_transaction_id=data.get("original_transaction_id"),
                retry_delay_ms=data.get("retry_delay_ms", 0),
                risk_score=data.get("risk_score", 0.0),
                fraud_signals=data.get("fraud_signals", []),
                two_factor_attempted=data.get("two_factor_attempted", False),
                two_factor_success=data.get("two_factor_success"),
                two_factor_version=data.get("two_factor_version"),
                tokenized=data.get("tokenized", False),
                recurring=data.get("recurring", False),
                customer_id=data.get("customer_id", ""),
                session_id=data.get("session_id", ""),
                idempotency_key=data.get("idempotency_key", "")
            )
        except Exception as e:
            logger.warning(f"Failed to parse transaction: {e}")
            return None
    
    async def observe(self) -> Dict[str, Any]:
        """
        Perform one observation cycle.
        
        Returns:
            Observation result with global metrics and payment path states
        """
        # Read batch of transactions
        new_transactions = self._read_batch()
        
        if not new_transactions:
            # Reset to beginning of file if exhausted
            if self.file_iterator:
                self.file_iterator.close()
                self._open_file()
                new_transactions = self._read_batch()
        
        # Update buffers
        self._update_buffers(new_transactions)
        
        # Compute metrics for each payment path
        self._update_payment_paths()
        
        # Compute global metrics
        global_metrics = self._compute_global_metrics()
        
        self.last_observation_time = datetime.utcnow()
        
        return {
            "timestamp": self.last_observation_time.isoformat(),
            "transactions_processed": len(new_transactions),
            "global_success_rate": global_metrics["success_rate"],
            "global_latency_ms": global_metrics["avg_latency_ms"],
            "txn_volume": global_metrics["volume"],
            "payment_paths": self.payment_paths.copy()
        }
    
    def _read_batch(self) -> List[Transaction]:
        """Read a batch of transactions from the file."""
        transactions = []
        
        if not self.file_iterator:
            return transactions
        
        for _ in range(self.batch_size):
            try:
                line = next(self.file_iterator)
                txn = self._parse_transaction(line)
                if txn:
                    transactions.append(txn)
            except StopIteration:
                break
        
        return transactions
    
    def _update_buffers(self, transactions: List[Transaction]):
        """Update rolling window buffers with new transactions."""
        now = datetime.utcnow()
        
        # Add new transactions to all buffers with current ingestion time
        for txn in transactions:
            # Store ingestion time for buffer management (separate from original txn timestamp)
            txn._ingestion_time = now
            for window_name in self.window_buffers:
                self.window_buffers[window_name].append(txn)
        
        # Prune old transactions from each buffer based on ingestion time
        for window_name, window_seconds in self.window_sizes.items():
            cutoff = now - timedelta(seconds=window_seconds)
            self.window_buffers[window_name] = [
                txn for txn in self.window_buffers[window_name]
                if getattr(txn, '_ingestion_time', now) >= cutoff
            ]
    
    def _update_payment_paths(self):
        """Update payment path metrics from buffered transactions."""
        # Group transactions by path
        path_transactions: Dict[str, List[Transaction]] = defaultdict(list)
        
        for txn in self.window_buffers["5m"]:
            path_id = self._get_path_id(txn)
            path_transactions[path_id].append(txn)
        
        # Update or create payment paths
        for path_id, txns in path_transactions.items():
            if path_id not in self.payment_paths:
                self.payment_paths[path_id] = self._create_payment_path(path_id, txns[0])
            
            self._update_path_metrics(self.payment_paths[path_id], txns)
    
    def _get_path_id(self, txn: Transaction) -> str:
        """Generate path ID from transaction attributes."""
        parts = [txn.payment_method, txn.issuer_bank, txn.gateway]
        if txn.card_network:
            parts.insert(1, txn.card_network)
        return "_".join(parts).lower()
    
    def _create_payment_path(self, path_id: str, sample_txn: Transaction) -> PaymentPath:
        """Create a new payment path from a sample transaction."""
        return PaymentPath(
            path_id=path_id,
            payment_method=sample_txn.payment_method,
            card_network=sample_txn.card_network,
            issuer_bank=sample_txn.issuer_bank,
            gateway=sample_txn.gateway,
            region=sample_txn.gateway_region
        )
    
    def _update_path_metrics(self, path: PaymentPath, transactions: List[Transaction]):
        """Update metrics for a payment path."""
        if not transactions:
            return
        
        # Compute success rate
        successful = sum(1 for t in transactions if t.status == "success")
        path.rolling_metrics.success_rate_5m = successful / len(transactions)
        
        # Compute latency metrics
        latencies = [t.latency_ms for t in transactions]
        path.rolling_metrics.avg_latency_ms = np.mean(latencies)
        path.rolling_metrics.p50_latency_ms = np.percentile(latencies, 50)
        path.rolling_metrics.p95_latency_ms = np.percentile(latencies, 95)
        path.rolling_metrics.p99_latency_ms = np.percentile(latencies, 99)
        
        # Compute retry rate
        retries = sum(1 for t in transactions if t.is_retry)
        path.rolling_metrics.retry_rate = retries / len(transactions)
        
        # Volume
        path.rolling_metrics.txn_volume_5m = len(transactions)
        
        # Error code distribution
        error_counts: Dict[str, int] = defaultdict(int)
        failed = [t for t in transactions if t.status != "success"]
        for t in failed:
            if t.response_code:
                error_counts[t.response_code] += 1
        
        if failed:
            path.error_code_distribution = {
                code: count / len(failed) 
                for code, count in error_counts.items()
            }
        
        # Update degradation score
        path.degradation_score = path.calculate_degradation_score()
        
        # Update health state
        path.health_state = self._determine_health_state(path)
    
    def _determine_health_state(self, path: PaymentPath) -> HealthState:
        """Determine health state based on metrics."""
        sr = path.rolling_metrics.success_rate_5m
        latency = path.rolling_metrics.avg_latency_ms
        retry_rate = path.rolling_metrics.retry_rate
        
        # Check for specific patterns
        if retry_rate > 0.40:
            return HealthState.STATE_RETRY_STORM
        
        if sr < 0.60 and latency > 3000:
            return HealthState.STATE_PSP_OUTAGE
        
        if latency > 3000:
            return HealthState.STATE_LATENCY_SPIKE
        
        if sr < 0.70:
            return HealthState.STATE_GATEWAY_THROTTLING
        
        if sr >= 0.90:
            return HealthState.STATE_HEALTHY
        
        return HealthState.STATE_UNKNOWN
    
    def _compute_global_metrics(self) -> Dict[str, Any]:
        """Compute global metrics across all paths."""
        all_txns = self.window_buffers["5m"]
        
        if not all_txns:
            return {
                "success_rate": None,  # No data - don't fake it
                "avg_latency_ms": None,
                "volume": 0
            }
        
        successful = sum(1 for t in all_txns if t.status == "success")
        latencies = [t.latency_ms for t in all_txns]
        
        return {
            "success_rate": successful / len(all_txns),
            "avg_latency_ms": np.mean(latencies),
            "volume": len(all_txns)
        }
    
    def get_payment_paths(self) -> Dict[str, PaymentPath]:
        """Get current payment path states."""
        return self.payment_paths.copy()
    
    def get_degraded_paths(self) -> List[PaymentPath]:
        """Get paths that are not healthy."""
        return [
            p for p in self.payment_paths.values()
            if p.health_state != HealthState.STATE_HEALTHY
        ]
