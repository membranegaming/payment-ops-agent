"""
Analyzer Component.
Detects anomalies and patterns in payment path metrics.
"""
from datetime import datetime
from typing import Dict, List, Any, Optional, Tuple
from dataclasses import dataclass, field
import logging
import numpy as np

from payment_agent.models.entities import PaymentPath, HealthState, Transaction

logger = logging.getLogger(__name__)


@dataclass
class Anomaly:
    """Detected anomaly in a payment path."""
    anomaly_id: str
    detected_at: datetime
    path_id: str
    anomaly_type: str  # success_rate_drop, latency_spike, retry_surge, etc.
    severity: str  # low, medium, high, critical
    current_value: float
    baseline_value: float
    deviation_pct: float
    context: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "anomaly_id": self.anomaly_id,
            "detected_at": self.detected_at.isoformat(),
            "path_id": self.path_id,
            "anomaly_type": self.anomaly_type,
            "severity": self.severity,
            "current_value": self.current_value,
            "baseline_value": self.baseline_value,
            "deviation_pct": round(self.deviation_pct, 2)
        }


@dataclass
class Pattern:
    """Detected pattern across multiple signals."""
    pattern_id: str
    detected_at: datetime
    pattern_type: str  # correlated_failure, cascade, retry_storm, etc.
    affected_paths: List[str]
    confidence: float
    supporting_signals: List[Dict[str, Any]]
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "pattern_id": self.pattern_id,
            "detected_at": self.detected_at.isoformat(),
            "pattern_type": self.pattern_type,
            "affected_paths": self.affected_paths,
            "confidence": round(self.confidence, 2)
        }


class Analyzer:
    """
    Analysis component - detects anomalies and patterns in payment data.
    
    Responsibilities:
    - Statistical anomaly detection using Z-scores
    - Threshold-based alerting
    - Pattern recognition across payment paths
    - Correlation analysis
    """
    
    # Thresholds for anomaly detection
    THRESHOLDS = {
        "success_rate_drop_pct": 10.0,      # >=10% drop from baseline
        "latency_spike_multiplier": 2.0,    # >=2x baseline latency
        "retry_rate_threshold": 0.30,       # >=30% retry rate
        "volume_drop_pct": 50.0,            # >=50% volume drop
        "error_concentration": 0.40,        # >=40% of failures from one error code
    }
    
    # Severity thresholds
    SEVERITY_THRESHOLDS = {
        "critical": {"success_rate": 0.60, "latency_multiplier": 4.0},
        "high": {"success_rate": 0.70, "latency_multiplier": 3.0},
        "medium": {"success_rate": 0.80, "latency_multiplier": 2.0},
        "low": {"success_rate": 0.90, "latency_multiplier": 1.5},
    }
    
    def __init__(self):
        self.anomaly_counter = 0
        self.pattern_counter = 0
        self.historical_baselines: Dict[str, Dict[str, float]] = {}
    
    async def analyze(
        self, 
        payment_paths: Dict[str, PaymentPath],
        recent_transactions: List[Transaction] = None
    ) -> Dict[str, Any]:
        """
        Analyze payment paths for anomalies and patterns.
        
        Args:
            payment_paths: Current payment path states
            recent_transactions: Recent transaction buffer
            
        Returns:
            Analysis result with anomalies, patterns, and action flag
        """
        anomalies = []
        patterns = []
        
        # Detect anomalies per path
        for path_id, path in payment_paths.items():
            path_anomalies = self._detect_path_anomalies(path)
            anomalies.extend(path_anomalies)
        
        # Detect cross-path patterns
        patterns = self._detect_patterns(payment_paths, anomalies)
        
        # Determine if action is required
        requires_action = self._should_take_action(anomalies, patterns)
        
        logger.info(
            f"Analysis complete: {len(anomalies)} anomalies, "
            f"{len(patterns)} patterns, requires_action={requires_action}"
        )
        
        return {
            "timestamp": datetime.utcnow().isoformat(),
            "anomalies": [a.to_dict() for a in anomalies],
            "patterns": [p.to_dict() for p in patterns],
            "requires_action": requires_action,
            "summary": self._generate_summary(anomalies, patterns)
        }
    
    def _detect_path_anomalies(self, path: PaymentPath) -> List[Anomaly]:
        """Detect anomalies in a single payment path."""
        anomalies = []
        now = datetime.utcnow()
        metrics = path.rolling_metrics
        baseline = path.baseline
        
        # 1. Success rate drop
        if baseline.success_rate > 0:
            sr_drop_pct = (baseline.success_rate - metrics.success_rate_5m) / baseline.success_rate * 100
            if sr_drop_pct >= self.THRESHOLDS["success_rate_drop_pct"]:
                self.anomaly_counter += 1
                anomalies.append(Anomaly(
                    anomaly_id=f"anom_{self.anomaly_counter}",
                    detected_at=now,
                    path_id=path.path_id,
                    anomaly_type="success_rate_drop",
                    severity=self._get_severity_for_success_rate(metrics.success_rate_5m),
                    current_value=metrics.success_rate_5m,
                    baseline_value=baseline.success_rate,
                    deviation_pct=sr_drop_pct,
                    context={
                        "error_distribution": path.error_code_distribution,
                        "health_state": path.health_state.value
                    }
                ))
        
        # 2. Latency spike
        if baseline.avg_latency_ms > 0:
            latency_multiplier = metrics.avg_latency_ms / baseline.avg_latency_ms
            if latency_multiplier >= self.THRESHOLDS["latency_spike_multiplier"]:
                self.anomaly_counter += 1
                anomalies.append(Anomaly(
                    anomaly_id=f"anom_{self.anomaly_counter}",
                    detected_at=now,
                    path_id=path.path_id,
                    anomaly_type="latency_spike",
                    severity=self._get_severity_for_latency(latency_multiplier),
                    current_value=metrics.avg_latency_ms,
                    baseline_value=baseline.avg_latency_ms,
                    deviation_pct=(latency_multiplier - 1) * 100,
                    context={
                        "p95_latency": metrics.p95_latency_ms,
                        "p99_latency": metrics.p99_latency_ms
                    }
                ))
        
        # 3. Retry surge
        if metrics.retry_rate >= self.THRESHOLDS["retry_rate_threshold"]:
            self.anomaly_counter += 1
            anomalies.append(Anomaly(
                anomaly_id=f"anom_{self.anomaly_counter}",
                detected_at=now,
                path_id=path.path_id,
                anomaly_type="retry_surge",
                severity="high" if metrics.retry_rate > 0.40 else "medium",
                current_value=metrics.retry_rate,
                baseline_value=baseline.retry_rate,
                deviation_pct=(metrics.retry_rate - baseline.retry_rate) / max(baseline.retry_rate, 0.01) * 100,
                context={
                    "retry_success_rate": metrics.retry_success_rate
                }
            ))
        
        # 4. Error code concentration
        for error_code, ratio in path.error_code_distribution.items():
            if ratio >= self.THRESHOLDS["error_concentration"]:
                self.anomaly_counter += 1
                anomalies.append(Anomaly(
                    anomaly_id=f"anom_{self.anomaly_counter}",
                    detected_at=now,
                    path_id=path.path_id,
                    anomaly_type="error_concentration",
                    severity="high",
                    current_value=ratio,
                    baseline_value=0.0,
                    deviation_pct=ratio * 100,
                    context={
                        "error_code": error_code,
                        "error_description": self._get_error_description(error_code)
                    }
                ))
        
        return anomalies
    
    def _detect_patterns(
        self, 
        payment_paths: Dict[str, PaymentPath],
        anomalies: List[Anomaly]
    ) -> List[Pattern]:
        """Detect patterns across multiple payment paths."""
        patterns = []
        now = datetime.utcnow()
        
        # Group anomalies by type
        by_type: Dict[str, List[Anomaly]] = {}
        for anom in anomalies:
            by_type.setdefault(anom.anomaly_type, []).append(anom)
        
        # Pattern 1: Correlated bank failure (same bank, multiple paths)
        bank_failures: Dict[str, List[str]] = {}
        for path in payment_paths.values():
            if path.health_state != HealthState.STATE_HEALTHY:
                bank_failures.setdefault(path.issuer_bank, []).append(path.path_id)
        
        for bank, paths in bank_failures.items():
            if len(paths) >= 2:
                self.pattern_counter += 1
                patterns.append(Pattern(
                    pattern_id=f"pat_{self.pattern_counter}",
                    detected_at=now,
                    pattern_type="bank_correlated_failure",
                    affected_paths=paths,
                    confidence=min(0.9, 0.5 + 0.1 * len(paths)),
                    supporting_signals=[
                        {"bank": bank, "degraded_paths": len(paths)}
                    ]
                ))
        
        # Pattern 2: Gateway overload (same gateway, multiple paths with latency)
        gateway_issues: Dict[str, List[str]] = {}
        for path in payment_paths.values():
            if path.health_state in [HealthState.STATE_GATEWAY_THROTTLING, HealthState.STATE_LATENCY_SPIKE]:
                gateway_issues.setdefault(path.gateway, []).append(path.path_id)
        
        for gateway, paths in gateway_issues.items():
            if len(paths) >= 2:
                self.pattern_counter += 1
                patterns.append(Pattern(
                    pattern_id=f"pat_{self.pattern_counter}",
                    detected_at=now,
                    pattern_type="gateway_overload",
                    affected_paths=paths,
                    confidence=min(0.85, 0.4 + 0.15 * len(paths)),
                    supporting_signals=[
                        {"gateway": gateway, "affected_paths": len(paths)}
                    ]
                ))
        
        # Pattern 3: Retry storm detection
        retry_anomalies = by_type.get("retry_surge", [])
        if len(retry_anomalies) >= 2:
            affected = [a.path_id for a in retry_anomalies]
            self.pattern_counter += 1
            patterns.append(Pattern(
                pattern_id=f"pat_{self.pattern_counter}",
                detected_at=now,
                pattern_type="retry_storm",
                affected_paths=affected,
                confidence=0.8,
                supporting_signals=[
                    {"avg_retry_rate": np.mean([a.current_value for a in retry_anomalies])}
                ]
            ))
        
        # Pattern 4: Widespread degradation
        degraded_count = sum(1 for p in payment_paths.values() if p.health_state != HealthState.STATE_HEALTHY)
        if degraded_count >= 3:
            self.pattern_counter += 1
            patterns.append(Pattern(
                pattern_id=f"pat_{self.pattern_counter}",
                detected_at=now,
                pattern_type="widespread_degradation",
                affected_paths=[p.path_id for p in payment_paths.values() if p.health_state != HealthState.STATE_HEALTHY],
                confidence=0.7,
                supporting_signals=[
                    {"degraded_paths": degraded_count, "total_paths": len(payment_paths)}
                ]
            ))
        
        return patterns
    
    def _should_take_action(self, anomalies: List[Anomaly], patterns: List[Pattern]) -> bool:
        """Determine if the detected issues warrant action."""
        # Action required if:
        # - Any critical or high severity anomaly
        # - Any pattern with confidence >= 0.7
        # - Multiple medium severity anomalies
        
        critical_high = sum(1 for a in anomalies if a.severity in ["critical", "high"])
        medium = sum(1 for a in anomalies if a.severity == "medium")
        high_conf_patterns = sum(1 for p in patterns if p.confidence >= 0.7)
        
        return critical_high > 0 or medium >= 3 or high_conf_patterns > 0
    
    def _get_severity_for_success_rate(self, rate: float) -> str:
        """Get severity level based on success rate."""
        for severity, thresholds in self.SEVERITY_THRESHOLDS.items():
            if rate <= thresholds["success_rate"]:
                return severity
        return "low"
    
    def _get_severity_for_latency(self, multiplier: float) -> str:
        """Get severity level based on latency multiplier."""
        for severity, thresholds in self.SEVERITY_THRESHOLDS.items():
            if multiplier >= thresholds["latency_multiplier"]:
                return severity
        return "low"
    
    def _get_error_description(self, code: str) -> str:
        """Get human-readable error description."""
        descriptions = {
            "U30": "Device fingerprint mismatch",
            "U16": "Risk threshold exceeded",
            "U28": "Unable to process request",
            "ZA": "Transaction declined",
            "ZM": "Invalid MPIN",
            "ZR": "Invalid response from issuer",
            "ZS": "Transaction not permitted",
            "timeout": "Request timeout"
        }
        return descriptions.get(code, f"Error code {code}")
    
    def _generate_summary(self, anomalies: List[Anomaly], patterns: List[Pattern]) -> str:
        """Generate human-readable summary."""
        if not anomalies and not patterns:
            return "No significant anomalies detected"
        
        parts = []
        
        if anomalies:
            severity_counts = {}
            for a in anomalies:
                severity_counts[a.severity] = severity_counts.get(a.severity, 0) + 1
            
            severity_str = ", ".join(f"{count} {sev}" for sev, count in severity_counts.items())
            parts.append(f"{len(anomalies)} anomalies detected ({severity_str})")
        
        if patterns:
            pattern_types = [p.pattern_type for p in patterns]
            parts.append(f"{len(patterns)} patterns: {', '.join(pattern_types)}")
        
        return "; ".join(parts)
