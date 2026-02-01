"""Test reasoner with Google LLM."""
import asyncio
import os
from payment_agent.agent.config import AgentConfig
from payment_agent.components.reasoner import Reasoner

async def test_reasoner():
    print(f"LLM Provider from env: {os.getenv('LLM_PROVIDER')}")
    print(f"LLM Model from env: {os.getenv('LLM_MODEL')}")
    print(f"Google API Key set: {'Yes' if os.getenv('GOOGLE_API_KEY') else 'No'}")
    
    config = AgentConfig()
    print(f"\nConfig LLM Provider: {config.llm_provider}")
    print(f"Config LLM Model: {config.llm_model}")
    print(f"Config API Key available: {'Yes' if config.get_api_key() else 'No'}")
    
    try:
        reasoner = Reasoner(config)
        print(f"\nReasoner LLM client: {reasoner.llm_client}")
        
        # Test with a simple anomaly
        test_anomalies = [{
            "anomaly_type": "success_rate_drop",
            "path_id": "upi_sbi_razorpay",
            "severity": "high",
            "current_value": 0.72,
            "baseline_value": 0.94,
            "deviation_pct": 23.4
        }]
        
        test_patterns = []
        test_context = {
            "current_state": {"global_success_rate": 0.72},
            "similar_past_incidents": [],
            "recent_actions": []
        }
        
        print("\nCalling form_hypotheses...")
        hypotheses = await reasoner.form_hypotheses(test_anomalies, test_patterns, test_context)
        
        print(f"\nHypotheses formed: {len(hypotheses)}")
        for h in hypotheses:
            print(f"  - {h.health_state}: {h.confidence:.2f} confidence")
            print(f"    Root cause: {h.root_cause_analysis[:100]}...")
            
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(test_reasoner())
