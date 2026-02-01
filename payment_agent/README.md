# Agentic AI for Smart Payment Operations

Complete implementation of an autonomous AI agent for managing payment operations in the Indian payments ecosystem.

## Features

- **Real-time Monitoring**: Continuous observation of payment transaction streams
- **Intelligent Analysis**: Multi-layered anomaly detection and pattern recognition
- **LLM-Powered Reasoning**: Sophisticated root cause hypothesis formation
- **Autonomous Actions**: Circuit breakers, routing changes, retry management
- **Safety Guardrails**: Multi-level approval workflows and rollback mechanisms
- **Learning**: Episodic and semantic memory for continuous improvement

## Architecture

The system implements a complete observe → analyze → reason → decide → act → evaluate → learn loop with the following components:

- **Observer**: Transaction stream ingestion and metrics aggregation
- **Analyzer**: Anomaly detection and pattern matching
- **Reasoner**: LLM-powered hypothesis formation
- **Decider**: Action selection with trade-off analysis
- **Actor**: Intervention execution
- **Evaluator**: Impact measurement and validation
- **Learner**: Pattern learning and memory updates

## Installation

```bash
# Install dependencies
pip install -r requirements.txt

# Set up environment variables
cp .env.example .env
# Edit .env with your API keys and configuration
```

## Configuration

Edit `.env` file:

```
# LLM Configuration
OPENAI_API_KEY=your_key_here
LLM_MODEL=gpt-4-turbo

# Agent Configuration
OBSERVATION_INTERVAL_SECONDS=1.0
ANALYSIS_INTERVAL_SECONDS=5.0
MIN_CONFIDENCE_FOR_ACTION=0.70
MIN_CONFIDENCE_FOR_AUTO_ACTION=0.85

# Safety Settings
MAX_ACTIONS_PER_MINUTE=10
MAX_HIGH_RISK_ACTIONS_PER_HOUR=3
```

## Usage

### Basic Usage

```python
import asyncio
from payment_agent.agent.core import PaymentOperationsAgent, AgentConfig

async def main():
    config = AgentConfig(
        llm_model="gpt-4-turbo",
        min_confidence_for_action=0.7
    )
    
    agent = PaymentOperationsAgent(config)
    await agent.start()

if __name__ == "__main__":
    asyncio.run(main())
```

### Running the Agent

```bash
python payment_agent/main.py
```

### Generate Sample Data

```bash
python payment_agent/data/generate_samples.py
```

## Project Structure

```
payment_agent/
├── agent/              # Core agent orchestration
├── components/         # Cognitive components
├── tools/              # Action execution tools
├── guardrails/         # Safety and approval
├── models/             # Data models
├── data/               # Data generation
├── api/                # REST API
└── tests/              # Test suite
```

## Documentation

- [System Design](docs/DESIGN.md)
- [API Reference](docs/API.md)
- [Deployment Guide](docs/DEPLOYMENT.md)

## License

MIT License
