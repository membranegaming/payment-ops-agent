"""
Payment Operations Agent Entry Point.
Main module for running the agent.
"""
import asyncio
import argparse
import logging
import sys
import os

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s:%(funcName)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Add current directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from agent.config import AgentConfig
from agent.core import PaymentOperationsAgent
from components.observer import Observer
from components.analyzer import Analyzer
from components.reasoner import Reasoner
from components.decider import Decider
from components.actor import Actor
from components.evaluator import Evaluator
from components.learner import Learner
from guardrails.safety import SafetyGuard
from guardrails.approval import ApprovalManager
from guardrails.rollback import RollbackManager


async def run_agent(
    dataset: str = "normal_traffic.jsonl",
    simulation_mode: bool = True,
    duration_seconds: int = None
):
    """
    Run the payment operations agent.
    
    Args:
        dataset: Dataset file to load
        simulation_mode: Whether to run in simulation mode
        duration_seconds: How long to run (None = indefinitely)
    """
    # Initialize configuration
    config = AgentConfig(simulation_mode=simulation_mode)
    config.validate()
    
    # Initialize components
    observer = Observer(config.data_dir)
    analyzer = Analyzer()
    reasoner = Reasoner(config)
    decider = Decider(config)
    actor = Actor(simulation_mode=simulation_mode)
    evaluator = Evaluator(wait_seconds=config.evaluation_wait_seconds)
    learner = Learner()
    
    # Initialize guardrails
    safety_guard = SafetyGuard(config.safety)
    approval_manager = ApprovalManager()
    rollback_manager = RollbackManager(actor)
    
    # Load dataset
    if not observer.load_dataset(dataset):
        logger.error(f"Failed to load dataset: {dataset}")
        return
    
    # Create agent
    agent = PaymentOperationsAgent(config)
    
    # Set components
    agent.set_components(
        observer=observer,
        analyzer=analyzer,
        reasoner=reasoner,
        decider=decider,
        actor=actor,
        evaluator=evaluator,
        learner=learner
    )
    
    agent.set_guardrails(
        safety=safety_guard,
        approval=approval_manager,
        rollback=rollback_manager
    )
    
    # Run agent
    try:
        if duration_seconds:
            # Run for specified duration
            async def run_with_timeout():
                agent_task = asyncio.create_task(agent.start())
                await asyncio.sleep(duration_seconds)
                await agent.stop()
                agent_task.cancel()
            
            await run_with_timeout()
        else:
            # Run indefinitely
            await agent.start()
            
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        if agent.is_running:
            await agent.stop()


def main():
    """Main entry point with CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Payment Operations Agent - Agentic AI for Payment Management"
    )
    
    parser.add_argument(
        "--dataset",
        type=str,
        default="normal_traffic.jsonl",
        help="Dataset file to load (default: normal_traffic.jsonl)"
    )
    
    parser.add_argument(
        "--live",
        action="store_true",
        help="Run in live mode (not simulation)"
    )
    
    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help="Duration to run in seconds (default: indefinitely)"
    )
    
    parser.add_argument(
        "--api",
        action="store_true",
        help="Start the FastAPI server instead of running agent directly"
    )
    
    parser.add_argument(
        "--dashboard",
        action="store_true",
        help="Start the Streamlit dashboard"
    )
    
    args = parser.parse_args()
    
    if args.api:
        # Start FastAPI server
        import uvicorn
        uvicorn.run(
            "api:app",
            host="0.0.0.0",
            port=8000,
            reload=True,
            log_level="info"
        )
    elif args.dashboard:
        # Start Streamlit dashboard
        import subprocess
        subprocess.run([
            sys.executable, "-m", "streamlit", "run",
            "streamlit_app/app.py",
            "--server.port", "8501"
        ])
    else:
        # Run agent directly
        asyncio.run(run_agent(
            dataset=args.dataset,
            simulation_mode=not args.live,
            duration_seconds=args.duration
        ))


if __name__ == "__main__":
    main()
