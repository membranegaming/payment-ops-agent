"""Test script to diagnose agent pipeline."""
import asyncio
from payment_agent.components.observer import Observer
from payment_agent.components.analyzer import Analyzer

async def test():
    obs = Observer()
    obs.load_dataset('sbi_upi_outage.jsonl')
    
    # Run a few observations to build up data
    for i in range(5):
        r = await obs.observe()
        print(f"Obs {i}: SR={r.get('global_success_rate')}, Paths={len(r.get('payment_paths', {}))}")
    
    # Now analyze
    analyzer = Analyzer()
    result = await analyzer.analyze(obs.payment_paths, [])
    print(f"\nAnalysis Result:")
    print(f"  Anomalies: {len(result.get('anomalies', []))}")
    print(f"  Patterns: {len(result.get('patterns', []))}")
    print(f"  Requires action: {result.get('requires_action')}")
    
    if result.get('anomalies'):
        print("\nTop anomalies:")
        for a in result['anomalies'][:3]:
            print(f"  - {a.get('anomaly_type')}: {a.get('severity')} on {a.get('path_id')}")

if __name__ == "__main__":
    asyncio.run(test())
