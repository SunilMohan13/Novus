# syntax=docker/dockerfile:1.7
# Query Service Dockerfile
#
# Built on novus-python-ai-base for CPU-only torch; the previous `torch==2.13.0`
# pin resolved to the CUDA wheel and added ~3.6GB of nvidia/triton to an image
# whose only torch workload is a cross-encoder rerank on CPU. See
# services/base/Dockerfile.ai.
ARG AI_BASE_IMAGE=novus-python-ai-base:1.0

FROM ${AI_BASE_IMAGE} AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        ca-certificates \
        gcc \
        g++ \
        openssl \
    && rm -rf /var/lib/apt/lists/*

COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system

COPY services/shared/ /app/shared/
COPY services/query-service/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM ${AI_BASE_IMAGE}

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

# curl is required by this service's compose healthcheck.
RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        ca-certificates \
        curl \
        openssl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /install /usr/local

# Trust the CA of a TLS-inspecting proxy, if one is in use. This service runs the mounted
# llm-service code in-process, so it calls api.openai.com itself. See scripts/install-extra-ca.sh.
#
# Both steps run in this stage: install-extra-ca certifi patches the bundle found
# via `import certifi`, which must be the runtime interpreter's copy.
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system \
    && install-extra-ca certifi

# The cross-encoder reranker weights (cross-encoder/ms-marco-MiniLM-L-6-v2) are
# fetched to the shared novus_model_cache volume by the model-warmer service
# instead of being downloaded into a container-local HF_HOME on every restart.
ENV HF_HOME=/models/hf \
    SENTENCE_TRANSFORMERS_HOME=/models/hf \
    TORCH_HOME=/models/torch
RUN mkdir -p /models/hf /models/torch && chmod -R 755 /models

COPY services/shared/ /app/shared/

# Copy application code
COPY services/query-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=query-service
ENV SERVICE_VERSION=1.0.0

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app /models
USER app

# Expose port
EXPOSE 8002

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:8002/health || exit 1

# Run the application
CMD ["python", "-m", "app.main"]