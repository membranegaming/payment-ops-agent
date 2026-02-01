"""
Agent Configuration Module - Production Ready.
Defines all configuration parameters for the Payment Operations Agent.
"""
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any
import os
from pathlib import Path
from enum import Enum
from dotenv import load_dotenv

# Load .env from multiple possible locations
_package_dir = Path(__file__).parent.parent  # payment_agent/
_project_root = _package_dir.parent  # TAQNEEQ/

# Try package-level .env first, then project root
if (_package_dir / ".env").exists():
    load_dotenv(_package_dir / ".env")
elif (_project_root / ".env").exists():
    load_dotenv(_project_root / ".env")
else:
    load_dotenv()  # Try default locations


class Environment(Enum):
    """Deployment environments."""
    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"


class LLMProvider(Enum):
    """Supported LLM providers."""
    GOOGLE = "google"
    OPENAI = "openai"
    ANTHROPIC = "anthropic"


@dataclass
class DatabaseConfig:
    """Database configuration for persistent storage."""
    # Redis for caching and real-time state
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    redis_password: Optional[str] = field(default_factory=lambda: os.getenv("REDIS_PASSWORD"))
    
    # PostgreSQL for persistent storage
    postgres_url: str = field(default_factory=lambda: os.getenv(
        "DATABASE_URL", 
        "postgresql://localhost:5432/payment_agent"
    ))
    
    # Connection pool settings
    pool_size: int = 10
    max_overflow: int = 20
    pool_timeout: int = 30


@dataclass
class KafkaConfig:
    """Kafka configuration for real-time transaction streams."""
    bootstrap_servers: str = field(default_factory=lambda: os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    ))
    consumer_group: str = "payment_agent_consumer"
    transaction_topic: str = field(default_factory=lambda: os.getenv(
        "KAFKA_TRANSACTION_TOPIC", "payment.transactions"
    ))
    auto_offset_reset: str = "latest"
    enable_auto_commit: bool = True
    session_timeout_ms: int = 30000
    
    # Security
    security_protocol: str = field(default_factory=lambda: os.getenv(
        "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"
    ))
    sasl_mechanism: Optional[str] = field(default_factory=lambda: os.getenv("KAFKA_SASL_MECHANISM"))
    sasl_username: Optional[str] = field(default_factory=lambda: os.getenv("KAFKA_SASL_USERNAME"))
    sasl_password: Optional[str] = field(default_factory=lambda: os.getenv("KAFKA_SASL_PASSWORD"))


@dataclass
class GatewayConfig:
    """Payment gateway API configuration."""
    # Razorpay
    razorpay_api_key: Optional[str] = field(default_factory=lambda: os.getenv("RAZORPAY_API_KEY"))
    razorpay_api_secret: Optional[str] = field(default_factory=lambda: os.getenv("RAZORPAY_API_SECRET"))
    razorpay_base_url: str = "https://api.razorpay.com/v1"
    
    # PayU
    payu_merchant_key: Optional[str] = field(default_factory=lambda: os.getenv("PAYU_MERCHANT_KEY"))
    payu_merchant_salt: Optional[str] = field(default_factory=lambda: os.getenv("PAYU_MERCHANT_SALT"))
    payu_base_url: str = "https://info.payu.in"
    
    # Cashfree
    cashfree_app_id: Optional[str] = field(default_factory=lambda: os.getenv("CASHFREE_APP_ID"))
    cashfree_secret_key: Optional[str] = field(default_factory=lambda: os.getenv("CASHFREE_SECRET_KEY"))
    cashfree_base_url: str = "https://api.cashfree.com/pg"
    
    # API timeout and retry settings
    request_timeout_seconds: int = 30
    max_retries: int = 3
    retry_backoff_factor: float = 0.5


@dataclass 
class ObservabilityConfig:
    """Observability and monitoring configuration."""
    # Prometheus metrics
    metrics_enabled: bool = True
    metrics_port: int = 9090
    metrics_path: str = "/metrics"
    
    # Structured logging
    log_level: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))
    log_format: str = "json"  # json | console
    log_file: Optional[str] = field(default_factory=lambda: os.getenv("LOG_FILE"))
    
    # OpenTelemetry tracing
    tracing_enabled: bool = field(default_factory=lambda: os.getenv("OTEL_ENABLED", "false").lower() == "true")
    otlp_endpoint: str = field(default_factory=lambda: os.getenv(
        "OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317"
    ))
    service_name: str = "payment-operations-agent"


@dataclass
class SafetyConstraints:
    """Operational safety constraints for agent actions."""
    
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
    
    # Blocked actions (never allow auto-execute)
    blocked_auto_actions: List[str] = field(default_factory=lambda: [
        "disable_payment_method_globally",
        "modify_pricing",
        "change_fraud_rules",
        "access_customer_pii"
    ])
    
    # Actions requiring human approval
    approval_required_actions: List[str] = field(default_factory=lambda: [
        "block_bin",
        "suppress_payment_method",
        "route_traffic_100_percent"
    ])


@dataclass
class AdaptiveThresholds:
    """Adaptive thresholds that learn from historical data."""
    # Base thresholds (will be adjusted dynamically)
    base_success_rate_drop_pct: float = 10.0
    base_latency_spike_multiplier: float = 2.0
    base_retry_rate_threshold: float = 0.30
    base_volume_drop_pct: float = 50.0
    
    # Learning parameters
    learning_rate: float = 0.1
    min_samples_for_adaptation: int = 100
    adaptation_window_hours: int = 24
    
    # Bounds to prevent extreme thresholds
    min_success_rate_threshold: float = 0.50
    max_success_rate_threshold: float = 0.98
    min_latency_multiplier: float = 1.5
    max_latency_multiplier: float = 5.0


@dataclass
class AgentConfig:
    """
    Production-ready configuration for the Payment Operations Agent.
    All settings can be overridden via environment variables.
    """
    # Agent identity
    agent_name: str = field(default_factory=lambda: os.getenv("AGENT_NAME", "payment_ops_agent"))
    agent_version: str = "1.0.0"
    environment: str = field(default_factory=lambda: os.getenv("ENVIRONMENT", "development"))
    
    # Timing intervals (seconds)
    observation_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("OBSERVATION_INTERVAL", "1.0"))
    )
    analysis_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("ANALYSIS_INTERVAL", "5.0"))
    )
    evaluation_wait_seconds: int = field(
        default_factory=lambda: int(os.getenv("EVALUATION_WAIT", "60"))
    )
    learning_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("LEARNING_INTERVAL", "300.0"))
    )
    
    # LLM Configuration (REQUIRED for production)
    llm_provider: str = field(default_factory=lambda: os.getenv("LLM_PROVIDER", "google"))
    llm_model: str = field(default_factory=lambda: os.getenv("LLM_MODEL", "gemini-1.5-flash"))
    llm_temperature: float = field(
        default_factory=lambda: float(os.getenv("LLM_TEMPERATURE", "0.1"))
    )
    llm_max_tokens: int = field(
        default_factory=lambda: int(os.getenv("LLM_MAX_TOKENS", "4096"))
    )
    llm_timeout_seconds: int = 30
    llm_max_retries: int = 3
    
    # API Keys (loaded from environment - REQUIRED)
    google_api_key: Optional[str] = field(
        default_factory=lambda: os.getenv("GOOGLE_API_KEY")
    )
    openai_api_key: Optional[str] = field(
        default_factory=lambda: os.getenv("OPENAI_API_KEY")
    )
    anthropic_api_key: Optional[str] = field(
        default_factory=lambda: os.getenv("ANTHROPIC_API_KEY")
    )
    groq_api_key: Optional[str] = field(
        default_factory=lambda: os.getenv("GROQ_API_KEY")
    )
    
    # Sub-configurations
    safety: SafetyConstraints = field(default_factory=SafetyConstraints)
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    gateway: GatewayConfig = field(default_factory=GatewayConfig)
    observability: ObservabilityConfig = field(default_factory=ObservabilityConfig)
    adaptive_thresholds: AdaptiveThresholds = field(default_factory=AdaptiveThresholds)
    
    # Feature flags
    enable_auto_actions: bool = field(
        default_factory=lambda: os.getenv("ENABLE_AUTO_ACTIONS", "true").lower() == "true"
    )
    enable_learning: bool = field(
        default_factory=lambda: os.getenv("ENABLE_LEARNING", "true").lower() == "true"
    )
    simulation_mode: bool = field(
        default_factory=lambda: os.getenv("SIMULATION_MODE", "false").lower() == "true"
    )
    use_kafka_stream: bool = field(
        default_factory=lambda: os.getenv("USE_KAFKA_STREAM", "false").lower() == "true"
    )
    use_persistent_storage: bool = field(
        default_factory=lambda: os.getenv("USE_PERSISTENT_STORAGE", "true").lower() == "true"
    )
    
    # Data paths (for file-based fallback)
    data_dir: str = field(default_factory=lambda: os.getenv(
        "DATA_DIR",
        str(Path(os.path.dirname(os.path.abspath(__file__))).parent / "data" / "generated")
    ))
    default_dataset: str = "normal_traffic.jsonl"
    
    # API Server settings
    api_host: str = field(default_factory=lambda: os.getenv("API_HOST", "0.0.0.0"))
    api_port: int = field(default_factory=lambda: int(os.getenv("API_PORT", "8000")))
    
    # Dashboard settings
    dashboard_refresh_interval_seconds: float = 2.0
    max_log_entries: int = 1000
    max_action_history: int = 500
    
    # Health thresholds
    healthy_success_rate_threshold: float = 0.92
    degraded_success_rate_threshold: float = 0.80
    critical_success_rate_threshold: float = 0.60
    healthy_latency_threshold_ms: float = 1500.0
    degraded_latency_threshold_ms: float = 3000.0
    critical_latency_threshold_ms: float = 5000.0
    
    def validate(self) -> None:
        """
        Validate configuration. Raises ConfigurationError if invalid.
        In production mode, LLM API key is REQUIRED.
        """
        errors = []
        
        # Validate LLM configuration
        api_key = self.get_api_key()
        if not api_key:
            if self.environment == "production":
                errors.append(
                    f"LLM API key is REQUIRED for production. "
                    f"Set {self.llm_provider.upper()}_API_KEY environment variable."
                )
            else:
                print(f"⚠️  Warning: {self.llm_provider.upper()}_API_KEY not set. "
                      f"LLM reasoning will use fallback rules in development.")
        
        # Validate gateway credentials for non-simulation mode
        if not self.simulation_mode:
            if not self.gateway.razorpay_api_key:
                errors.append("RAZORPAY_API_KEY required for production mode")
        
        # Validate Kafka config if enabled
        if self.use_kafka_stream:
            if not self.kafka.bootstrap_servers:
                errors.append("KAFKA_BOOTSTRAP_SERVERS required when USE_KAFKA_STREAM=true")
        
        # Validate database config if persistent storage enabled
        if self.use_persistent_storage:
            if not self.database.redis_url:
                errors.append("REDIS_URL required when USE_PERSISTENT_STORAGE=true")
        
        if errors:
            error_msg = "Configuration validation failed:\n" + "\n".join(f"  - {e}" for e in errors)
            raise ConfigurationError(error_msg)
        
        print(f"✅ Configuration validated for environment: {self.environment}")
    
    def get_api_key(self) -> Optional[str]:
        """Get the appropriate API key based on provider."""
        if self.llm_provider == "google":
            return self.google_api_key
        elif self.llm_provider == "openai":
            return self.openai_api_key
        elif self.llm_provider == "anthropic":
            return self.anthropic_api_key
        elif self.llm_provider == "groq":
            return self.groq_api_key
        return None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert config to dictionary (excluding sensitive data)."""
        return {
            "agent_name": self.agent_name,
            "agent_version": self.agent_version,
            "environment": self.environment,
            "llm_provider": self.llm_provider,
            "llm_model": self.llm_model,
            "simulation_mode": self.simulation_mode,
            "use_kafka_stream": self.use_kafka_stream,
            "use_persistent_storage": self.use_persistent_storage,
            "enable_auto_actions": self.enable_auto_actions,
            "enable_learning": self.enable_learning,
        }


class ConfigurationError(Exception):
    """Raised when configuration validation fails."""
    pass


def load_config() -> AgentConfig:
    """Load and validate configuration."""
    config = AgentConfig()
    config.validate()
    return config


# Default configuration instance
DEFAULT_CONFIG = AgentConfig()
