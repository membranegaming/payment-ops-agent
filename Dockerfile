# Payment Operations Agent - Production Docker Image
# Multi-stage build for optimized image size

# ============================================================================
# Stage 1: Builder
# ============================================================================
FROM python:3.11-slim as builder

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip wheel --no-cache-dir --no-deps --wheel-dir /app/wheels -r requirements.txt

# ============================================================================
# Stage 2: Production
# ============================================================================
FROM python:3.11-slim as production

WORKDIR /app

# Create non-root user for security
RUN groupadd -r agent && useradd -r -g agent agent

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy wheels and install
COPY --from=builder /app/wheels /wheels
RUN pip install --no-cache /wheels/*

# Copy application code
COPY payment_agent/ ./payment_agent/
COPY pyproject.toml .

# Install the package
RUN pip install -e .

# Set ownership
RUN chown -R agent:agent /app

# Switch to non-root user
USER agent

# Environment variables with defaults
ENV ENVIRONMENT=production \
    SIMULATION_MODE=false \
    LOG_LEVEL=INFO \
    API_HOST=0.0.0.0 \
    API_PORT=8000

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:${API_PORT}/health/live || exit 1

# Expose port
EXPOSE 8000

# Run the API server
CMD ["python", "-m", "uvicorn", "payment_agent.api:app", "--host", "0.0.0.0", "--port", "8000"]
