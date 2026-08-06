# syntax=docker/dockerfile:1.7
# Memory Service Dockerfile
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
COPY services/memory-service/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

# No apt packages at runtime. curl was previously installed but is unused: this
# service's healthcheck is pure Python (see below and the compose override).
COPY --from=builder /install /usr/local
COPY services/shared/ /app/shared/

# Copy application code
COPY services/memory-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=memory-service
ENV SERVICE_VERSION=1.0.0

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app
USER app

# Health check (for worker service, check if the worker process is running).
#
# The previous form imported psutil, which is not in this service's
# requirements.txt and is not installed -- so the check raised ModuleNotFoundError
# and reported unhealthy on every probe. It went unnoticed because
# docker-compose.yaml overrides it with a /proc-based check. This is that same
# stdlib-only check, so the image is now correct when run outside compose (plain
# `docker run`, or a Kubernetes probe that inherits the image healthcheck).
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "import os,sys; sys.exit(0 if any('worker' in open('/proc/'+p+'/cmdline').read() for p in os.listdir('/proc') if p.isdigit()) else 1)" || exit 1

# Run the worker
CMD ["python", "-m", "app.worker"]