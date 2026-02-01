"""
Payment Operations Agent Dashboard.
Real-time monitoring and control interface for the payment agent.
"""
import streamlit as st
import plotly.graph_objects as go
import plotly.express as px
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import asyncio
import sys
import os

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from agent.config import AgentConfig
from agent.core import PaymentOperationsAgent
from agent.state_machine import AgentState
from agent.memory import Hypothesis, Action, Alert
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
import requests

# API Configuration
API_BASE_URL = "http://localhost:8000"

def api_call(method, endpoint, json=None):
    """Make API call with error handling - no caching."""
    headers = {
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Pragma": "no-cache",
        "Expires": "0"
    }
    try:
        if method == "GET":
            resp = requests.get(f"{API_BASE_URL}{endpoint}", headers=headers, timeout=5)
        else:
            resp = requests.post(f"{API_BASE_URL}{endpoint}", json=json, headers=headers, timeout=5)
        return resp.json() if resp.ok else None
    except:
        return None

# ============================================================================
# PAGE CONFIG
# ============================================================================

st.set_page_config(
    page_title="Payment Ops Agent",
    page_icon="🔮",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Note: Auto-refresh removed - use the Refresh button at the bottom of the page
# or enable auto-refresh in sidebar if needed

# ============================================================================
# CUSTOM CSS - Premium Dark Theme
# ============================================================================

st.markdown("""
<style>
    /* Main theme colors */
    :root {
        --bg-primary: #0f0f1a;
        --bg-secondary: #1a1a2e;
        --bg-card: #16213e;
        --accent-primary: #7c3aed;
        --accent-secondary: #a78bfa;
        --accent-success: #10b981;
        --accent-warning: #f59e0b;
        --accent-error: #ef4444;
        --text-primary: #f8fafc;
        --text-secondary: #94a3b8;
        --border-color: #334155;
    }
    
    /* Hide Streamlit branding */
    #MainMenu {visibility: hidden;}
    footer {visibility: hidden;}
    
    /* Main container styling */
    .stApp {
        background: linear-gradient(135deg, #0f0f1a 0%, #1a1a2e 50%, #16213e 100%);
    }
    
    /* Sidebar styling */
    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, #1a1a2e 0%, #16213e 100%);
        border-right: 1px solid #334155;
    }
    
    /* Metric cards */
    .metric-card {
        background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
        border: 1px solid #334155;
        border-radius: 12px;
        padding: 1.5rem;
        margin-bottom: 1rem;
        box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.3);
    }
    
    .metric-value {
        font-size: 2.5rem;
        font-weight: 700;
        background: linear-gradient(135deg, #7c3aed 0%, #a78bfa 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
    }
    
    .metric-label {
        font-size: 0.875rem;
        color: #94a3b8;
        text-transform: uppercase;
        letter-spacing: 0.05em;
    }
    
    /* Status badges */
    .status-healthy { 
        background: linear-gradient(135deg, #10b981 0%, #34d399 100%);
        color: white;
        padding: 0.25rem 0.75rem;
        border-radius: 9999px;
        font-size: 0.75rem;
        font-weight: 600;
    }
    
    .status-degraded {
        background: linear-gradient(135deg, #f59e0b 0%, #fbbf24 100%);
        color: #1a1a2e;
        padding: 0.25rem 0.75rem;
        border-radius: 9999px;
        font-size: 0.75rem;
        font-weight: 600;
    }
    
    .status-critical {
        background: linear-gradient(135deg, #ef4444 0%, #f87171 100%);
        color: white;
        padding: 0.25rem 0.75rem;
        border-radius: 9999px;
        font-size: 0.75rem;
        font-weight: 600;
    }
    
    /* Glassmorphism panels */
    .glass-panel {
        background: rgba(22, 33, 62, 0.7);
        backdrop-filter: blur(10px);
        border: 1px solid rgba(255, 255, 255, 0.1);
        border-radius: 16px;
        padding: 1.5rem;
    }
    
    /* Agent state indicator */
    .state-indicator {
        display: inline-flex;
        align-items: center;
        gap: 0.5rem;
        padding: 0.5rem 1rem;
        background: rgba(124, 58, 237, 0.2);
        border: 1px solid rgba(124, 58, 237, 0.5);
        border-radius: 8px;
        font-weight: 600;
    }
    
    .state-dot {
        width: 10px;
        height: 10px;
        border-radius: 50%;
        animation: pulse 2s infinite;
    }
    
    @keyframes pulse {
        0%, 100% { opacity: 1; }
        50% { opacity: 0.5; }
    }
    
    /* Action buttons */
    .stButton > button {
        background: linear-gradient(135deg, #7c3aed 0%, #a78bfa 100%);
        color: white;
        border: none;
        border-radius: 8px;
        font-weight: 600;
        transition: all 0.3s ease;
    }
    
    .stButton > button:hover {
        transform: translateY(-2px);
        box-shadow: 0 10px 20px rgba(124, 58, 237, 0.3);
    }
    
    /* Tables */
    .dataframe {
        background: #1a1a2e !important;
        border-radius: 8px;
    }
    
    /* Hypothesis cards */
    .hypothesis-card {
        background: linear-gradient(135deg, rgba(124, 58, 237, 0.1) 0%, rgba(167, 139, 250, 0.1) 100%);
        border: 1px solid rgba(124, 58, 237, 0.3);
        border-radius: 12px;
        padding: 1rem;
        margin-bottom: 0.75rem;
    }
    
    /* Alert styling */
    .alert-critical {
        background: rgba(239, 68, 68, 0.1);
        border-left: 4px solid #ef4444;
        padding: 1rem;
        border-radius: 8px;
        margin-bottom: 0.5rem;
    }
    
    .alert-warning {
        background: rgba(245, 158, 11, 0.1);
        border-left: 4px solid #f59e0b;
        padding: 1rem;
        border-radius: 8px;
        margin-bottom: 0.5rem;
    }
    
    .alert-info {
        background: rgba(59, 130, 246, 0.1);
        border-left: 4px solid #3b82f6;
        padding: 1rem;
        border-radius: 8px;
        margin-bottom: 0.5rem;
    }
</style>
""", unsafe_allow_html=True)

# ============================================================================
# MOCK DATA GENERATOR
# ============================================================================

def generate_mock_data():
    """Generate mock data for demonstration."""
    now = datetime.utcnow()
    
    # Mock metrics history
    metrics = []
    for i in range(60):
        t = now - timedelta(minutes=60-i)
        base_sr = 0.92 + np.random.normal(0, 0.02)
        # Add a dip at minute 30
        if 25 <= i <= 35:
            base_sr -= 0.15
        metrics.append({
            "timestamp": t,
            "success_rate": max(0.5, min(1.0, base_sr)),
            "avg_latency_ms": 900 + np.random.normal(0, 100) + (500 if 25 <= i <= 35 else 0),
            "txn_volume": int(5000 + np.random.normal(0, 500))
        })
    
    # Mock payment paths
    paths = [
        {"path_id": "upi_sbi_razorpay", "health": "healthy", "success_rate": 0.94, "latency": 850},
        {"path_id": "upi_hdfc_payu", "health": "degraded", "success_rate": 0.78, "latency": 1500},
        {"path_id": "card_visa_razorpay", "health": "healthy", "success_rate": 0.91, "latency": 920},
        {"path_id": "card_rupay_icici", "health": "critical", "success_rate": 0.62, "latency": 3200},
        {"path_id": "upi_axis_cashfree", "health": "healthy", "success_rate": 0.93, "latency": 780}
    ]
    
    return {"metrics": metrics, "paths": paths}


# ============================================================================
# SESSION STATE INITIALIZATION
# ============================================================================

if 'agent' not in st.session_state:
    st.session_state.agent = None
    
if 'observer' not in st.session_state:
    st.session_state.observer = Observer()
    
if 'metrics_history' not in st.session_state:
    st.session_state.metrics_history = []
    
if 'hypotheses' not in st.session_state:
    st.session_state.hypotheses = []
    
if 'pending_actions' not in st.session_state:
    st.session_state.pending_actions = []
    
if 'alerts' not in st.session_state:
    st.session_state.alerts = []

if 'agent_state' not in st.session_state:
    # Check if agent is already running on startup
    startup_status = api_call("GET", "/agent/status")
    if startup_status and startup_status.get("is_running"):
        st.session_state.agent_state = startup_status.get("state", "OBSERVING")
    else:
        st.session_state.agent_state = "IDLE"
    
if 'simulation_data' not in st.session_state:
    # Generate mock data for demonstration
    st.session_state.simulation_data = generate_mock_data()


# ============================================================================
# SIDEBAR
# ============================================================================

with st.sidebar:
    st.markdown("## 🔮 Payment Ops Agent")
    st.markdown("---")
    
    # Dataset selection (BEFORE start button so user can choose first)
    st.markdown("### Dataset")
    dataset = st.selectbox(
        "Select scenario",
        ["severe_outage.jsonl", "normal_traffic.jsonl", "sbi_upi_outage.jsonl", "multi_scenario.jsonl", "gateway_throttling.jsonl"],
        label_visibility="collapsed",
        key="dataset_selector"
    )
    
    st.markdown("---")
    
    # Simulation settings
    st.markdown("### Settings")
    simulation_mode = st.toggle("Simulation Mode", value=True, key="sim_mode")
    auto_actions = st.toggle("Auto Actions", value=True, key="auto_act")
    auto_refresh = st.toggle("Auto Refresh (5s)", value=False, key="auto_refresh")
    
    # Handle auto-refresh if enabled
    if auto_refresh:
        import time
        if 'last_refresh' not in st.session_state:
            st.session_state.last_refresh = time.time()
        if time.time() - st.session_state.last_refresh > 5:
            st.session_state.last_refresh = time.time()
            st.rerun()
    
    st.markdown("---")
    
    # Agent controls
    st.markdown("### Agent Control")
    
    col1, col2 = st.columns(2)
    with col1:
        if st.button("▶️ Start", use_container_width=True):
            # Check if already running first
            status_check = api_call("GET", "/agent/status")
            if status_check and status_check.get("is_running"):
                # Auto-stop then restart with new dataset
                st.info("Restarting agent with new dataset...")
                api_call("POST", "/agent/stop")
                import time
                time.sleep(1)  # Brief pause for clean shutdown
            
            # Start the agent with selected dataset
            result = api_call("POST", "/agent/start", {
                "dataset": dataset,
                "simulation_mode": simulation_mode,
                "enable_auto_actions": auto_actions
            })
            if result and result.get("status") == "started":
                st.session_state.agent_state = "OBSERVING"
                st.success(f"Agent started with {dataset}!")
                st.rerun()  # Refresh to show new data
    with col2:
        if st.button("⏹️ Stop", use_container_width=True):
            # Actually call the API to stop the agent!
            result = api_call("POST", "/agent/stop")
            if result:
                st.session_state.agent_state = "IDLE"
                st.success("Agent stopped")
            else:
                st.session_state.agent_state = "IDLE"
                st.info("Agent already stopped")
    
    st.markdown("---")
    
    # Fetch current state from API
    status = api_call("GET", "/agent/status")
    if status and status.get("is_running"):
        # API returns 'state' directly, not nested under 'state_machine'
        st.session_state.agent_state = status.get("state", "OBSERVING")
    
    # Current state display
    state_colors = {
        "IDLE": "#6b7280",
        "OBSERVING": "#3b82f6",
        "ANALYZING": "#8b5cf6",
        "REASONING": "#a855f7",
        "DECIDING": "#d946ef",
        "ACTING": "#10b981",
        "EVALUATING": "#f59e0b",
        "LEARNING": "#06b6d4",
        "ALERTING": "#ef4444"
    }
    
    current_state = st.session_state.agent_state
    color = state_colors.get(current_state, "#6b7280")
    
    st.markdown(f"""
        <div style="
            display: flex; 
            align-items: center; 
            gap: 10px;
            padding: 12px;
            background: rgba(124, 58, 237, 0.1);
            border: 1px solid rgba(124, 58, 237, 0.3);
            border-radius: 8px;
        ">
            <div style="
                width: 12px; 
                height: 12px; 
                background: {color}; 
                border-radius: 50%;
                box-shadow: 0 0 10px {color};
            "></div>
            <span style="font-weight: 600; color: {color};">{current_state}</span>
        </div>
    """, unsafe_allow_html=True)
    
    st.markdown("---")
    
    # Quick stats - fetch from API
    metrics = api_call("GET", "/agent/status")
    if metrics and metrics.get("metrics"):
        st.markdown("### Quick Stats")
        st.metric("Cycles", metrics["metrics"].get("cycle_count", 0))
        st.metric("Actions", metrics["metrics"].get("actions_taken", 0))
        st.metric("Rollbacks", metrics["metrics"].get("rollbacks_triggered", 0))
    else:
        st.markdown("### Quick Stats")
        st.metric("Cycles", "0")
        st.metric("Actions", "0")
        st.metric("Rollbacks", "0")
    
    # State History - Show recent transitions
    st.markdown("---")
    st.markdown("### State History")
    if metrics and metrics.get("state_machine"):
        state_machine = metrics["state_machine"]
        recent = state_machine.get("recent_transitions", [])
        if recent:
            for t in reversed(recent[-5:]):
                from_state = t.get("from", "?")
                to_state = t.get("to", "?")
                reason = t.get("reason", "")[:30]
                st.markdown(f"""
                    <div style="font-size: 0.75rem; color: #94a3b8; padding: 2px 0;">
                        {from_state} → <span style="color: #7c3aed;">{to_state}</span>
                        <br><span style="color: #64748b; font-size: 0.65rem;">{reason}</span>
                    </div>
                """, unsafe_allow_html=True)
        else:
            st.markdown("<span style='color: #64748b; font-size: 0.75rem;'>No transitions yet</span>", unsafe_allow_html=True)
    else:
        st.markdown("<span style='color: #64748b; font-size: 0.75rem;'>Start agent to see history</span>", unsafe_allow_html=True)


# ============================================================================
# MAIN CONTENT
# ============================================================================

# Header
st.markdown("""
    <h1 style="
        background: linear-gradient(135deg, #7c3aed 0%, #a78bfa 50%, #c4b5fd 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        font-size: 2.5rem;
        font-weight: 800;
        margin-bottom: 0;
    ">Payment Operations Agent</h1>
    <p style="color: #94a3b8; margin-top: 0.5rem;">
        Real-time AI-powered payment monitoring and autonomous intervention
    </p>
""", unsafe_allow_html=True)

# Top metrics row - fetch from API
api_metrics = api_call("GET", "/metrics/dashboard")
agent_running = api_metrics.get("agent_running", False) if api_metrics else False
has_data = api_metrics.get("has_data", False) if api_metrics else False

# Handle None values properly - don't fake data!
sr_raw = api_metrics.get("global_success_rate") if api_metrics else None
latency_raw = api_metrics.get("global_avg_latency_ms") if api_metrics else None
volume = api_metrics.get("txn_volume_per_minute", 0) if api_metrics else 0

# Get hypotheses count
hypotheses_data = api_call("GET", "/hypotheses")
hyp_count = len(hypotheses_data.get("hypotheses", [])) if hypotheses_data else 0

col1, col2, col3, col4 = st.columns(4)

with col1:
    if sr_raw is not None:
        sr = sr_raw
        sr_display = f"{sr*100:.1f}%"
        sr_status = "✓ Healthy" if sr >= 0.9 else "⚠ Below threshold"
        sr_color = "#10b981" if sr >= 0.9 else "#ef4444"
    else:
        sr_display = "—"
        sr_status = "⏳ Awaiting data" if agent_running else "⚠ Agent not running"
        sr_color = "#94a3b8"
    
    st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Global Success Rate</div>
            <div class="metric-value">{sr_display}</div>
            <div style="color: {sr_color}; font-size: 0.875rem;">
                {sr_status}
            </div>
        </div>
    """, unsafe_allow_html=True)

with col2:
    if latency_raw is not None:
        latency = latency_raw
        latency_display = f"{latency:.0f}ms"
        latency_status = "✓ Normal" if latency < 1000 else "⚠ Elevated"
        latency_color = "#10b981" if latency < 1000 else "#f59e0b"
    else:
        latency_display = "—"
        latency_status = "⏳ Awaiting data" if agent_running else "⚠ Agent not running"
        latency_color = "#94a3b8"
    
    st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Avg Latency</div>
            <div class="metric-value">{latency_display}</div>
            <div style="color: {latency_color}; font-size: 0.875rem;">
                {latency_status}
            </div>
        </div>
    """, unsafe_allow_html=True)

with col3:
    volume_display = f"{volume/1000:.1f}K/min" if volume > 0 else "0/min"
    st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Transaction Volume</div>
            <div class="metric-value">{volume_display}</div>
            <div style="color: #94a3b8; font-size: 0.875rem;">Current rate</div>
        </div>
    """, unsafe_allow_html=True)

with col4:
    st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Active Hypotheses</div>
            <div class="metric-value">{hyp_count}</div>
            <div style="color: {'#f59e0b' if hyp_count > 0 else '#10b981'}; font-size: 0.875rem;">
                {f'{hyp_count} issue(s) detected' if hyp_count > 0 else 'No issues'}
            </div>
        </div>
    """, unsafe_allow_html=True)

# Tabs for main content
tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "📊 Real-Time Metrics", 
    "🛤️ Payment Paths", 
    "🧠 Hypotheses & Actions",
    "⚠️ Alerts",
    "✅ Approval Queue"
])

with tab1:
    # Success Rate Chart
    st.markdown("### Success Rate Trend")
    
    # Fetch real metrics history or use mock if not available
    if 'metrics_history' not in st.session_state:
        st.session_state.metrics_history = []
    
    # Add current metrics to history ONLY if we have real data (not None)
    if api_metrics and api_metrics.get("global_success_rate") is not None:
        st.session_state.metrics_history.append({
            "timestamp": datetime.utcnow(),
            "success_rate": api_metrics.get("global_success_rate"),
            "avg_latency_ms": api_metrics.get("global_avg_latency_ms") or 0,
            "txn_volume": api_metrics.get("txn_volume_per_minute", 0)
        })
        # Keep only last 60 data points
        if len(st.session_state.metrics_history) > 60:
            st.session_state.metrics_history = st.session_state.metrics_history[-60:]
    
    # Only show chart if we have real data
    if st.session_state.metrics_history:
        metrics_df = pd.DataFrame(st.session_state.metrics_history)
    elif agent_running:
        st.info("⏳ Collecting data... Chart will appear once metrics are available.")
        metrics_df = None
    else:
        st.warning("⚠ Agent not running. Start the agent to see real-time metrics.")
        metrics_df = None
    
    if metrics_df is not None and len(metrics_df) > 0:
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=metrics_df["timestamp"],
            y=metrics_df["success_rate"] * 100,
            mode='lines',
            name='Success Rate',
            line=dict(color='#7c3aed', width=3),
            fill='tozeroy',
            fillcolor='rgba(124, 58, 237, 0.1)'
        ))
        
        # Add threshold line
        fig.add_hline(y=90, line_dash="dash", line_color="#f59e0b", 
                      annotation_text="Healthy Threshold (90%)")
        
        fig.update_layout(
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)',
            font=dict(color='#94a3b8'),
            xaxis=dict(gridcolor='rgba(51, 65, 85, 0.5)'),
            yaxis=dict(gridcolor='rgba(51, 65, 85, 0.5)', range=[50, 100]),
            margin=dict(l=0, r=0, t=30, b=0),
            height=300
        )
        
        st.plotly_chart(fig, use_container_width=True)
        
        col1, col2 = st.columns(2)
        
        with col1:
            st.markdown("### Latency Distribution")
            fig2 = go.Figure()
            fig2.add_trace(go.Scatter(
                x=metrics_df["timestamp"],
                y=metrics_df["avg_latency_ms"],
                mode='lines',
                name='Avg Latency',
                line=dict(color='#10b981', width=2)
            ))
            fig2.update_layout(
                paper_bgcolor='rgba(0,0,0,0)',
                plot_bgcolor='rgba(0,0,0,0)',
                font=dict(color='#94a3b8'),
                xaxis=dict(gridcolor='rgba(51, 65, 85, 0.5)'),
                yaxis=dict(gridcolor='rgba(51, 65, 85, 0.5)'),
                margin=dict(l=0, r=0, t=30, b=0),
                height=250
            )
            st.plotly_chart(fig2, use_container_width=True)
        
        with col2:
            st.markdown("### Transaction Volume")
            fig3 = go.Figure()
            fig3.add_trace(go.Bar(
                x=metrics_df["timestamp"][-20:],
                y=metrics_df["txn_volume"][-20:],
                marker_color='#3b82f6'
            ))
            fig3.update_layout(
                paper_bgcolor='rgba(0,0,0,0)',
                plot_bgcolor='rgba(0,0,0,0)',
                font=dict(color='#94a3b8'),
                xaxis=dict(gridcolor='rgba(51, 65, 85, 0.5)'),
                yaxis=dict(gridcolor='rgba(51, 65, 85, 0.5)'),
                margin=dict(l=0, r=0, t=30, b=0),
                height=250
            )
            st.plotly_chart(fig3, use_container_width=True)

with tab2:
    st.markdown("### Payment Path Health")
    
    # Fetch real paths from API
    paths_data = api_call("GET", "/metrics/paths")
    if paths_data and paths_data.get("paths"):
        paths = []
        for p in paths_data["paths"]:
            health = "healthy"
            if p.get("health_state", "") != "STATE_HEALTHY":
                health = "degraded" if p.get("success_rate", 1) > 0.7 else "critical"
            paths.append({
                "path_id": p.get("path_id", "unknown"),
                "health": health,
                "success_rate": p.get("success_rate", 0),  # Use real data, not fake 0.94
                "latency": p.get("avg_latency_ms", 0)
            })
    else:
        # No fake mock data - show empty state when no real paths
        paths = []
    
    # Health overview
    col1, col2, col3 = st.columns(3)
    healthy = len([p for p in paths if p["health"] == "healthy"])
    degraded = len([p for p in paths if p["health"] == "degraded"])
    critical = len([p for p in paths if p["health"] == "critical"])
    
    with col1:
        st.metric("Healthy", healthy, delta=None)
    with col2:
        st.metric("Degraded", degraded, delta=None)
    with col3:
        st.metric("Critical", critical, delta=None)
    
    st.markdown("---")
    
    if not paths:
        st.info("No payment paths detected yet. Start the agent to see data.")
    
    # Path cards
    for path in paths:
        health = path["health"]
        status_class = f"status-{health}"
        
        col1, col2, col3, col4 = st.columns([3, 2, 2, 1])
        
        with col1:
            st.markdown(f"**{path['path_id']}**")
        with col2:
            st.markdown(f"Success Rate: **{path['success_rate']*100:.1f}%**")
        with col3:
            st.markdown(f"Latency: **{path['latency']:.0f}ms**")
        with col4:
            if health == "healthy":
                st.markdown("🟢 Healthy")
            elif health == "degraded":
                st.markdown("🟡 Degraded")
            else:
                st.markdown("🔴 Critical")
        
        st.markdown("---")


with tab3:
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("### Active Hypotheses")
        
        # Fetch REAL hypotheses from API
        hyp_response = api_call("GET", "/hypotheses")
        if hyp_response and hyp_response.get("hypotheses"):
            hypotheses = []
            for h in hyp_response["hypotheses"]:
                hypotheses.append({
                    "id": h.get("hypothesis_id", "unknown"),
                    "state": h.get("health_state", "STATE_UNKNOWN"),
                    "confidence": h.get("confidence", 0.5),
                    "affected": h.get("affected_paths", []),
                    "cause": h.get("root_cause_analysis", "No analysis available")
                })
        else:
            hypotheses = []
        
        if not hypotheses:
            st.info("No active hypotheses. Agent will form hypotheses when anomalies are detected.")
        
        for hyp in hypotheses:
            st.markdown(f"""
                <div class="hypothesis-card">
                    <div style="display: flex; justify-content: space-between; margin-bottom: 0.5rem;">
                        <span style="font-weight: 600; color: #a78bfa;">{hyp['state']}</span>
                        <span style="color: #f59e0b;">Confidence: {hyp['confidence']*100:.0f}%</span>
                    </div>
                    <p style="color: #94a3b8; font-size: 0.875rem; margin-bottom: 0.5rem;">
                        {hyp['cause']}
                    </p>
                    <div style="color: #64748b; font-size: 0.75rem;">
                        Affected: {', '.join(hyp['affected']) if hyp['affected'] else 'None'}
                    </div>
                </div>
            """, unsafe_allow_html=True)
    
    with col2:
        st.markdown("### Recent Actions")
        
        # Fetch REAL actions from API
        actions_response = api_call("GET", "/actions/history?limit=10")
        if actions_response and actions_response.get("actions"):
            actions = []
            for a in actions_response["actions"]:
                actions.append({
                    "id": a.get("action_id", "unknown"),
                    "type": a.get("intervention_type", "unknown"),
                    "risk": a.get("risk_level", "LOW"),
                    "target": ", ".join(a.get("target_path_ids", [])),
                    "status": a.get("execution_status", "unknown")
                })
        else:
            actions = []
        
        if not actions:
            st.info("No actions taken yet. Actions will appear here when the agent intervenes.")
        
        for act in actions:
            risk_color = {"LOW": "#10b981", "MEDIUM": "#f59e0b", "HIGH": "#ef4444"}.get(act["risk"], "#94a3b8")
            
            st.markdown(f"""
                <div style="
                    background: rgba(16, 185, 129, 0.1);
                    border: 1px solid rgba(16, 185, 129, 0.3);
                    border-radius: 8px;
                    padding: 1rem;
                    margin-bottom: 0.75rem;
                ">
                    <div style="display: flex; justify-content: space-between; margin-bottom: 0.5rem;">
                        <span style="font-weight: 600; color: #10b981;">{act['type'].upper()}</span>
                        <span style="color: {risk_color}; font-size: 0.75rem;">{act['risk']} RISK</span>
                    </div>
                    <div style="color: #94a3b8; font-size: 0.875rem;">
                        Target: {act['target'] or 'N/A'}
                    </div>
                    <div style="color: #64748b; font-size: 0.75rem;">
                        Status: {act['status']}
                    </div>
                </div>
            """, unsafe_allow_html=True)


with tab4:
    st.markdown("### Recent Alerts")
    
    # Fetch REAL alerts from API
    alerts_response = api_call("GET", "/alerts?limit=20")
    if alerts_response and alerts_response.get("alerts"):
        alerts = []
        for a in alerts_response["alerts"]:
            created = a.get("created_at", "")
            try:
                created_dt = datetime.fromisoformat(created.replace("Z", "+00:00"))
                time_ago = (datetime.utcnow() - created_dt.replace(tzinfo=None)).seconds // 60
                time_str = f"{time_ago} min ago" if time_ago > 0 else "just now"
            except:
                time_str = "recently"
            alerts.append({
                "severity": a.get("severity", "info"),
                "title": a.get("title", "Alert"),
                "message": a.get("message", ""),
                "time": time_str
            })
    else:
        alerts = []
    
    if not alerts:
        st.info("No alerts yet. Alerts will appear here when the agent detects issues.")
    
    for alert in alerts:
        alert_class = f"alert-{alert['severity']}"
        icon = {"critical": "🔴", "warning": "🟡", "error": "🔴", "info": "🔵"}.get(alert["severity"], "⚪")
        
        st.markdown(f"""
            <div class="{alert_class}">
                <div style="display: flex; justify-content: space-between;">
                    <span style="font-weight: 600;">{icon} {alert['title']}</span>
                    <span style="color: #64748b; font-size: 0.75rem;">{alert['time']}</span>
                </div>
                <p style="color: #94a3b8; margin: 0.5rem 0 0 0; font-size: 0.875rem;">{alert['message']}</p>
            </div>
        """, unsafe_allow_html=True)


with tab5:
    st.markdown("### Pending Approvals")
    
    # Fetch REAL pending actions from API
    pending_response = api_call("GET", "/actions/pending")
    if pending_response and pending_response.get("actions"):
        pending = []
        for p in pending_response["actions"]:
            pending.append({
                "id": p.get("action_id", "unknown"),
                "action": p.get("intervention_type", "unknown"),
                "target": ", ".join(p.get("target_path_ids", [])),
                "confidence": p.get("confidence_score", 0.5),
                "risk": p.get("risk_level", "LOW"),
                "expires": "5:00",
                "reason": f"Triggered by hypothesis for {p.get('intervention_type', 'issue')}"
            })
    else:
        pending = []
    
    if not pending:
        st.info("No pending approvals. High-risk actions will appear here for your approval.")
    else:
        # Show count and Approve All button
        st.markdown(f"**{len(pending)} pending approvals**")
        col1, col2, col3 = st.columns([1, 1, 2])
        with col1:
            if st.button("✅ Approve All", key="approve_all_btn", use_container_width=True):
                result = api_call("POST", "/approvals/approve-all")
                if result and result.get("status") == "approved_all":
                    st.success(f"Approved {result.get('approved_count', 0)} actions!")
                    st.rerun()
                else:
                    st.error("Failed to approve actions")
        with col2:
            if st.button("🔄 Refresh", key="refresh_pending", use_container_width=True):
                st.rerun()
        
        st.markdown("---")
    
    for req in pending:
        st.markdown(f"""
            <div style="
                background: linear-gradient(135deg, rgba(245, 158, 11, 0.1) 0%, rgba(251, 191, 36, 0.1) 100%);
                border: 1px solid rgba(245, 158, 11, 0.3);
                border-radius: 12px;
                padding: 1.5rem;
                margin-bottom: 1rem;
            ">
                <div style="display: flex; justify-content: space-between; margin-bottom: 1rem;">
                    <span style="font-size: 1.25rem; font-weight: 700; color: #f59e0b;">
                        {req['action'].upper()}
                    </span>
                    <span style="color: #f59e0b;">Expires in {req['expires']}</span>
                </div>
                <p style="color: #f8fafc; margin-bottom: 0.5rem;">
                    <strong>Target:</strong> {req['target']}
                </p>
                <p style="color: #94a3b8; margin-bottom: 1rem;">
                    {req['reason']}
                </p>
                <div style="display: flex; gap: 1rem;">
                    <span style="color: #f59e0b;">Confidence: {req['confidence']*100:.0f}%</span>
                    <span style="color: #f59e0b;">Risk: {req['risk']}</span>
                </div>
            </div>
        """, unsafe_allow_html=True)
        
        col1, col2, col3 = st.columns([1, 1, 2])
        with col1:
            if st.button("✅ Approve", key=f"approve_{req['id']}", use_container_width=True):
                result = api_call("POST", "/approvals/approve", {"request_id": req['id']})
                if result:
                    st.success("Action approved!")
                    st.rerun()
        with col2:
            if st.button("❌ Reject", key=f"reject_{req['id']}", use_container_width=True):
                result = api_call("POST", "/approvals/reject", {"request_id": req['id']})
                if result:
                    st.info("Action rejected")
                    st.rerun()


# Auto-refresh
st.markdown("---")
col1, col2 = st.columns([3, 1])
with col2:
    if st.button("🔄 Refresh", use_container_width=True):
        st.rerun()
