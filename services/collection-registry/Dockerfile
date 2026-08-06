# syntax=docker/dockerfile:1.7
# Collection Registry Service Dockerfile
#
# Multi-stage; see services/api-gateway/Dockerfile for the rationale behind the
# --prefix builder and the editable install of services/shared.
FROM python:3.12-slim AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        gcc \
        g++ \
    && rm -rf /var/lib/apt/lists/*

COPY services/shared/ /app/shared/
COPY services/collection-registry/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

# curl is required by this service's compose healthcheck.
RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /install /usr/local
COPY services/shared/ /app/shared/

# Copy application code
COPY services/collection-registry/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=collection-registry
ENV SERVICE_VERSION=1.0.0

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app
USER app

# Expose port
EXPOSE 8003

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:8003/health || exit 1

# Run the application
CMD ["python", "-m", "app.main"]