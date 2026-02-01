"""
Reasoner Component - Production Ready.
LLM-powered hypothesis formation about payment issues with retry logic and proper error handling.
"""
import json
import uuid
import asyncio
import re
from datetime import datetime
from typing import Dict, List, Any, Optional
import logging
import structlog

from payment_agent.agent.memory import Hypothesis
from payment_agent.models.entities import HealthState

# Use structured logging for production
logger = structlog.get_logger(__name__)


class LLMError(Exception):
    """Custom exception for LLM-related errors."""
    pass


class Reasoner:
    """
    Production-ready reasoning component - forms hypotheses about payment issues using LLM.
    
    Features:
    - Multiple LLM provider support (Google, OpenAI, Anthropic)
    - Automatic retry with exponential backoff
    - Structured JSON response parsing with validation
    - Fallback to rule-based reasoning only in development mode
    - Comprehensive error handling and logging
    """
    
    SYSTEM_PROMPT = """You are an expert payment operations AI agent for an Indian fintech company.
Your role is to analyze payment failure patterns and form hypotheses about root causes.

You understand Indian payment systems including:
- UPI (Unified Payments Interface) with PSPs like Paytm, PhonePe, GPay
- Card networks: RuPay, Visa, Mastercard
- Major banks: SBI, HDFC, ICICI, Axis, Kotak, PNB, etc.
- Payment gateways: Razorpay, PayU, Cashfree, CCAvenue, etc.

When forming hypotheses, consider:
1. Technical factors (PSP outages, gateway throttling, network issues)
2. Timing patterns (bank maintenance windows typically 2-4 AM on Sundays)
3. Cascade effects (retry storms can worsen PSP issues)
4. Error code patterns (U30, U16, ZA codes indicate specific issues)
5. Geographic patterns (regional connectivity issues)
6. Time-based patterns (end of month salary days, festival periods)

IMPORTANT: Analyze the data critically and provide actionable insights.

You MUST respond in valid JSON format with this structure:
{
  "primary_hypothesis": {
    "health_state": "STATE_PSP_OUTAGE | STATE_GATEWAY_THROTTLING | STATE_LATENCY_SPIKE | STATE_RETRY_STORM | STATE_2FA_DEGRADATION | STATE_MULTI_FACTOR_DEGRADATION | STATE_NETWORK_ISSUE | STATE_BANK_MAINTENANCE",
    "confidence": 0.0-1.0,
    "root_cause": "detailed description of the likely root cause",
    "evidence": ["evidence point 1", "evidence point 2", "..."],
    "recommended_actions": ["action1", "action2"],
    "urgency": "critical | high | medium | low",
    "affected_components": ["component1", "component2"]
  },
  "alternative_hypotheses": [
    {
      "health_state": "...",
      "confidence": 0.0-1.0,
      "root_cause": "...",
      "evidence": ["..."],
      "recommended_actions": ["..."]
    }
  ],
  "reasoning_chain": "detailed step by step reasoning explaining your analysis",
  "predicted_duration_minutes": 15-120,
  "risk_assessment": "description of potential business impact"
}"""

    ANALYSIS_PROMPT = """Analyze these payment system anomalies and form hypotheses:

## Current System State
{system_state}

## Detected Anomalies (CRITICAL - Analyze These)
{anomalies}

## Detected Patterns
{patterns}

## Historical Context (Past Similar Incidents)
{historical_context}

## Known Information
- Current time: {current_time}
- Day of week: {day_of_week}
- Banks in maintenance: {maintenance_banks}
- Recent actions taken: {recent_actions}

## Key Questions to Answer:
1. What is the most likely root cause?
2. Is this a cascading failure or isolated incident?
3. What is the blast radius (affected users/merchants)?
4. What immediate action should be taken?

Provide your analysis in the required JSON format. Be specific and actionable."""

    def __init__(self, config=None):
        self.config = config
        self.llm_client = None
        self.hypothesis_counter = 0
        self._is_production = config and config.environment == "production"
        
        # Retry configuration
        self.max_retries = config.llm_max_retries if config else 3
        self.base_delay = 1.0  # Base delay for exponential backoff
        
        # Metrics
        self.total_llm_calls = 0
        self.successful_llm_calls = 0
        self.failed_llm_calls = 0
        self.total_hypotheses_formed = 0
        
        # Initialize LLM client based on provider
        self._init_llm_client()
    
    def _init_llm_client(self):
        """Initialize the LLM client with proper error handling."""
        if not self.config:
            raise LLMError("Configuration is required for Reasoner initialization")
        
        api_key = self.config.get_api_key()
        
        if not api_key:
            if self._is_production:
                raise LLMError(
                    f"LLM API key is REQUIRED for production. "
                    f"Set {self.config.llm_provider.upper()}_API_KEY environment variable."
                )
            else:
                logger.warning(
                    "llm_api_key_missing",
                    provider=self.config.llm_provider,
                    message="Running without LLM - will use rule-based fallback"
                )
                return
        
        try:
            if self.config.llm_provider == "google":
                # Use the new google-genai library
                from google import genai
                self.genai_client = genai.Client(api_key=api_key)
                self.llm_client = "google"  # Just a marker
                logger.info(
                    "llm_client_initialized",
                    provider="google",
                    model=self.config.llm_model
                )
            elif self.config.llm_provider == "openai":
                from openai import AsyncOpenAI
                self.llm_client = AsyncOpenAI(api_key=api_key)
                logger.info(
                    "llm_client_initialized",
                    provider="openai",
                    model=self.config.llm_model
                )
            elif self.config.llm_provider == "anthropic":
                from anthropic import AsyncAnthropic
                self.llm_client = AsyncAnthropic(api_key=api_key)
                logger.info(
                    "llm_client_initialized",
                    provider="anthropic",
                    model=self.config.llm_model
                )
            elif self.config.llm_provider == "groq":
                from groq import Groq
                import os
                # Groq reads GROQ_API_KEY from environment automatically
                self.groq_client = Groq()
                self.llm_client = "groq"  # Marker
                logger.info(
                    "llm_client_initialized",
                    provider="groq",
                    model=self.config.llm_model
                )
            else:
                raise LLMError(f"Unsupported LLM provider: {self.config.llm_provider}")
                
        except ImportError as e:
            raise LLMError(f"Failed to import LLM client library: {e}")
        except Exception as e:
            raise LLMError(f"Failed to initialize LLM client: {e}")
    
    async def form_hypotheses(
        self,
        anomalies: List[Dict[str, Any]],
        patterns: List[Dict[str, Any]],
        context: Dict[str, Any]
    ) -> List[Hypothesis]:
        """
        Form hypotheses about detected anomalies using LLM reasoning.
        
        In production mode, LLM is REQUIRED. In development, falls back to rules.
        
        Args:
            anomalies: Detected anomalies from analyzer
            patterns: Detected patterns from analyzer
            context: Memory context including past incidents
            
        Returns:
            List of hypotheses ordered by confidence
            
        Raises:
            LLMError: If LLM call fails in production mode
        """
        if not anomalies and not patterns:
            logger.debug("no_anomalies_or_patterns", message="Nothing to analyze")
            return []
        
        logger.info(
            "forming_hypotheses",
            anomaly_count=len(anomalies),
            pattern_count=len(patterns)
        )
        
        # In production, LLM is required
        if not self.llm_client:
            if self._is_production:
                raise LLMError("LLM client not available in production mode")
            else:
                logger.warning("using_rule_based_fallback", reason="LLM client not available")
                return self._rule_based_hypotheses(anomalies, patterns, context)
        
        try:
            # Build prompt
            prompt = self._build_prompt(anomalies, patterns, context)
            
            # Call LLM with retry logic
            response = await self._call_llm_with_retry(prompt)
            
            # Parse and validate response
            hypotheses = self._parse_response(response, anomalies, patterns)
            
            if not hypotheses:
                logger.warning("no_hypotheses_parsed", raw_response_length=len(response))
                # In production, this is an error condition
                if self._is_production:
                    raise LLMError("LLM returned no valid hypotheses")
                return self._rule_based_hypotheses(anomalies, patterns, context)
            
            self.total_hypotheses_formed += len(hypotheses)
            logger.info(
                "hypotheses_formed",
                count=len(hypotheses),
                top_confidence=hypotheses[0].confidence if hypotheses else 0
            )
            
            return hypotheses
            
        except LLMError:
            raise  # Re-raise LLM errors
        except Exception as e:
            self.failed_llm_calls += 1
            logger.error("hypothesis_formation_failed", error=str(e), exc_info=True)
            
            if self._is_production:
                raise LLMError(f"Failed to form hypotheses: {e}")
            return self._rule_based_hypotheses(anomalies, patterns, context)
    
    def _build_prompt(
        self,
        anomalies: List[Dict[str, Any]],
        patterns: List[Dict[str, Any]],
        context: Dict[str, Any]
    ) -> str:
        """Build the analysis prompt with rich context."""
        now = datetime.utcnow()
        
        return self.ANALYSIS_PROMPT.format(
            system_state=json.dumps(context.get("current_state", {}), indent=2),
            anomalies=json.dumps(anomalies, indent=2),
            patterns=json.dumps(patterns, indent=2),
            historical_context=json.dumps(context.get("similar_past_incidents", [])[:5], indent=2),
            current_time=now.isoformat(),
            day_of_week=now.strftime("%A"),
            maintenance_banks=", ".join(context.get("known_maintenance", [])) or "None reported",
            recent_actions=json.dumps(context.get("recent_actions", [])[:3], indent=2)
        )
    
    async def _call_llm_with_retry(self, prompt: str) -> str:
        """
        Call LLM with exponential backoff retry logic.
        
        Args:
            prompt: The prompt to send to the LLM
            
        Returns:
            LLM response text
            
        Raises:
            LLMError: If all retries fail
        """
        last_error = None
        
        for attempt in range(self.max_retries):
            try:
                self.total_llm_calls += 1
                
                logger.debug(
                    "llm_call_attempt",
                    attempt=attempt + 1,
                    max_retries=self.max_retries
                )
                
                response = await self._call_llm(prompt)
                self.successful_llm_calls += 1
                
                return response
                
            except Exception as e:
                last_error = e
                self.failed_llm_calls += 1
                
                if attempt < self.max_retries - 1:
                    delay = self.base_delay * (2 ** attempt)
                    logger.warning(
                        "llm_call_retry",
                        attempt=attempt + 1,
                        delay_seconds=delay,
                        error=str(e)
                    )
                    await asyncio.sleep(delay)
                else:
                    logger.error(
                        "llm_call_failed_all_retries",
                        attempts=self.max_retries,
                        error=str(e)
                    )
        
        raise LLMError(f"LLM call failed after {self.max_retries} attempts: {last_error}")
    
    async def _call_llm(self, prompt: str) -> str:
        """Call the LLM based on provider."""
        timeout = self.config.llm_timeout_seconds if self.config else 30
        
        if self.config.llm_provider == "google":
            # Google Gemini with new google-genai library
            import asyncio
            loop = asyncio.get_event_loop()
            
            def call_google():
                response = self.genai_client.models.generate_content(
                    model=self.config.llm_model,
                    contents=f"{self.SYSTEM_PROMPT}\n\n{prompt}",
                    config={
                        "temperature": self.config.llm_temperature,
                        "max_output_tokens": self.config.llm_max_tokens,
                    }
                )
                return response.text
            
            response = await loop.run_in_executor(None, call_google)
            return response
            
        elif self.config.llm_provider == "openai":
            # OpenAI async API
            response = await asyncio.wait_for(
                self.llm_client.chat.completions.create(
                    model=self.config.llm_model,
                    messages=[
                        {"role": "system", "content": self.SYSTEM_PROMPT},
                        {"role": "user", "content": prompt}
                    ],
                    temperature=self.config.llm_temperature,
                    max_tokens=self.config.llm_max_tokens,
                    response_format={"type": "json_object"}
                ),
                timeout=timeout
            )
            return response.choices[0].message.content
            
        elif self.config.llm_provider == "anthropic":
            # Anthropic async API
            response = await asyncio.wait_for(
                self.llm_client.messages.create(
                    model=self.config.llm_model,
                    max_tokens=self.config.llm_max_tokens,
                    system=self.SYSTEM_PROMPT,
                    messages=[{"role": "user", "content": prompt}]
                ),
                timeout=timeout
            )
            return response.content[0].text
        
        elif self.config.llm_provider == "groq":
            # Groq API (sync, run in executor)
            import asyncio
            loop = asyncio.get_event_loop()
            
            def call_groq():
                response = self.groq_client.chat.completions.create(
                    model=self.config.llm_model,
                    messages=[
                        {"role": "system", "content": self.SYSTEM_PROMPT},
                        {"role": "user", "content": prompt}
                    ],
                    temperature=self.config.llm_temperature,
                    max_completion_tokens=self.config.llm_max_tokens,
                    top_p=1,
                    stream=False,
                    stop=None
                )
                return response.choices[0].message.content
            
            response = await loop.run_in_executor(None, call_groq)
            return response
        
        raise LLMError(f"Unsupported LLM provider: {self.config.llm_provider}")
    
    def _parse_response(
        self,
        response: str,
        anomalies: List[Dict[str, Any]],
        patterns: List[Dict[str, Any]]
    ) -> List[Hypothesis]:
        """Parse and validate LLM response into Hypothesis objects."""
        hypotheses = []
        
        try:
            # Extract JSON from response
            data = self._extract_json(response)
            
            # Validate required fields
            if "primary_hypothesis" not in data:
                logger.warning("missing_primary_hypothesis", response_preview=response[:200])
                return []
            
            # Parse primary hypothesis
            primary = data["primary_hypothesis"]
            if self._validate_hypothesis_data(primary):
                hyp = self._create_hypothesis(
                    primary,
                    anomalies,
                    data.get("predicted_duration_minutes", 30),
                    data.get("reasoning_chain", "")
                )
                hypotheses.append(hyp)
            
            # Parse alternative hypotheses
            for alt in data.get("alternative_hypotheses", []):
                if alt.get("confidence", 0) >= 0.3 and self._validate_hypothesis_data(alt):
                    hyp = self._create_hypothesis(
                        alt,
                        anomalies,
                        data.get("predicted_duration_minutes", 30),
                        ""
                    )
                    hypotheses.append(hyp)
            
        except json.JSONDecodeError as e:
            logger.error("json_parse_error", error=str(e), response_preview=response[:500])
        except Exception as e:
            logger.error("hypothesis_parse_error", error=str(e), exc_info=True)
        
        return sorted(hypotheses, key=lambda h: h.confidence, reverse=True)
    
    def _validate_hypothesis_data(self, data: Dict) -> bool:
        """Validate hypothesis data has required fields."""
        required_fields = ["health_state", "confidence", "root_cause"]
        for field in required_fields:
            if field not in data:
                logger.warning("missing_hypothesis_field", field=field)
                return False
        
        # Validate confidence is in valid range
        confidence = data.get("confidence", 0)
        if not 0 <= confidence <= 1:
            logger.warning("invalid_confidence_value", confidence=confidence)
            return False
        
        return True
    
    def _extract_json(self, text: str) -> Dict:
        """Extract JSON from text response with multiple strategies."""
        # Strategy 1: Direct parse
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            pass
        
        # Strategy 2: Find JSON block in markdown code block
        code_block_match = re.search(r'```(?:json)?\s*([\s\S]*?)```', text)
        if code_block_match:
            try:
                return json.loads(code_block_match.group(1).strip())
            except json.JSONDecodeError:
                pass
        
        # Strategy 3: Find any JSON object
        json_match = re.search(r'\{[\s\S]*\}', text)
        if json_match:
            try:
                return json.loads(json_match.group())
            except json.JSONDecodeError:
                pass
        
        raise ValueError(f"Could not extract JSON from response: {text[:200]}...")
    
    def _create_hypothesis(
        self,
        data: Dict,
        anomalies: List[Dict],
        predicted_duration: int,
        reasoning_chain: str
    ) -> Hypothesis:
        """Create a Hypothesis object from parsed data."""
        self.hypothesis_counter += 1
        
        # Map health state string to enum
        health_state_str = data.get("health_state", "STATE_UNKNOWN")
        try:
            health_state = HealthState(health_state_str)
        except ValueError:
            logger.warning("unknown_health_state", state=health_state_str)
            health_state = HealthState.STATE_UNKNOWN
        
        # Get affected paths from anomalies
        affected_paths = list(set(a.get("path_id", "") for a in anomalies if a.get("path_id")))
        
        return Hypothesis(
            hypothesis_id=f"hyp_{self.hypothesis_counter}_{uuid.uuid4().hex[:6]}",
            created_at=datetime.utcnow(),
            health_state=health_state,
            affected_paths=affected_paths,
            confidence=float(data.get("confidence", 0.5)),
            supporting_evidence=[
                {
                    "type": "llm_analysis",
                    "points": data.get("evidence", []),
                    "reasoning_chain": reasoning_chain,
                    "urgency": data.get("urgency", "medium"),
                    "affected_components": data.get("affected_components", [])
                }
            ],
            root_cause_analysis=data.get("root_cause", ""),
            predicted_duration_minutes=predicted_duration,
            recommended_actions=data.get("recommended_actions", [])
        )
    
    def _rule_based_hypotheses(
        self,
        anomalies: List[Dict[str, Any]],
        patterns: List[Dict[str, Any]],
        context: Dict[str, Any]
    ) -> List[Hypothesis]:
        """
        Fallback rule-based hypothesis formation.
        Only used in development mode when LLM is unavailable.
        """
        logger.info("using_rule_based_reasoning", anomaly_count=len(anomalies))
        
        hypotheses = []
        affected_paths = list(set(a.get("path_id", "") for a in anomalies if a.get("path_id")))
        
        # Check for retry storm pattern
        retry_anomalies = [a for a in anomalies if a.get("anomaly_type") == "retry_surge"]
        if len(retry_anomalies) >= 2:
            self.hypothesis_counter += 1
            hypotheses.append(Hypothesis(
                hypothesis_id=f"hyp_{self.hypothesis_counter}_rule",
                created_at=datetime.utcnow(),
                health_state=HealthState.STATE_RETRY_STORM,
                affected_paths=affected_paths,
                confidence=0.75,
                supporting_evidence=[{"type": "rule", "rule": "multiple_retry_surges"}],
                root_cause_analysis="Multiple paths showing high retry rates indicates a retry storm",
                predicted_duration_minutes=10,
                recommended_actions=["disable_retries", "exponential_backoff"]
            ))
        
        # Check for PSP outage pattern
        sr_drops = [
            a for a in anomalies 
            if a.get("anomaly_type") == "success_rate_drop" 
            and a.get("severity") in ["critical", "high"]
        ]
        if sr_drops:
            self.hypothesis_counter += 1
            hypotheses.append(Hypothesis(
                hypothesis_id=f"hyp_{self.hypothesis_counter}_rule",
                created_at=datetime.utcnow(),
                health_state=HealthState.STATE_PSP_OUTAGE,
                affected_paths=affected_paths,
                confidence=0.70,
                supporting_evidence=[{"type": "rule", "rule": "severe_success_rate_drop"}],
                root_cause_analysis="Significant success rate drop suggests PSP or bank outage",
                predicted_duration_minutes=30,
                recommended_actions=["circuit_breaker", "route_change"]
            ))
        
        # Check for latency spike
        latency_spikes = [a for a in anomalies if a.get("anomaly_type") == "latency_spike"]
        if latency_spikes:
            self.hypothesis_counter += 1
            hypotheses.append(Hypothesis(
                hypothesis_id=f"hyp_{self.hypothesis_counter}_rule",
                created_at=datetime.utcnow(),
                health_state=HealthState.STATE_LATENCY_SPIKE,
                affected_paths=affected_paths,
                confidence=0.65,
                supporting_evidence=[{"type": "rule", "rule": "latency_spike_detected"}],
                root_cause_analysis="Latency spikes may indicate network congestion or gateway throttling",
                predicted_duration_minutes=15,
                recommended_actions=["circuit_breaker", "alert_only"]
            ))
        
        # Default hypothesis if nothing matches
        if not hypotheses and anomalies:
            self.hypothesis_counter += 1
            hypotheses.append(Hypothesis(
                hypothesis_id=f"hyp_{self.hypothesis_counter}_rule",
                created_at=datetime.utcnow(),
                health_state=HealthState.STATE_UNKNOWN,
                affected_paths=affected_paths,
                confidence=0.50,
                supporting_evidence=[{"type": "rule", "rule": "anomaly_detected"}],
                root_cause_analysis="Anomalies detected but root cause unclear - manual investigation recommended",
                predicted_duration_minutes=30,
                recommended_actions=["alert_only"]
            ))
        
        self.total_hypotheses_formed += len(hypotheses)
        return sorted(hypotheses, key=lambda h: h.confidence, reverse=True)
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get reasoner metrics for monitoring."""
        return {
            "total_llm_calls": self.total_llm_calls,
            "successful_llm_calls": self.successful_llm_calls,
            "failed_llm_calls": self.failed_llm_calls,
            "success_rate": self.successful_llm_calls / max(self.total_llm_calls, 1),
            "total_hypotheses_formed": self.total_hypotheses_formed
        }
