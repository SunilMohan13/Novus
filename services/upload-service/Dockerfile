# syntax=docker/dockerfile:1.7
# Upload Service Dockerfile with NLP Support
#
# Deliberately NOT built on novus-python-ai-base: this service needs no torch at
# all. It previously installed torch, transformers, sentencepiece and accelerate,
# which made it the second-largest image in the platform (10.3GB), but nothing
# here imports any of them -- its only ML surface is spaCy NER, and its single use
# of the mounted llm_service is `get_llm`, a chat client. The embedding paths that
# would need sentence-transformers are never called, and that import is lazy
# anyway. See services/upload-service/requirements.txt for the full argument.
FROM python:3.12-slim AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# git was only needed to install packages from VCS URLs. The one such dependency
# was the en-core-web-lg model wheel, which is no longer installed at build time,
# so git leaves the image with it.
#
# No wget: nothing here invokes it — the healthcheck uses curl — and fetching its .deb
# fails consistently on an inspected network, so carrying it only bought build failures.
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
COPY services/upload-service/requirements.txt .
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
        ca-certificates \
        curl \
        openssl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /install /usr/local

# Trust the CA of a TLS-inspecting proxy, if one is in use. This service runs the mounted
# llm-service code in-process for metadata extraction, so it calls api.openai.com itself,
# and it also pulls models from Hugging Face. See scripts/install-extra-ca.sh.
#
# Both steps run in this stage: install-extra-ca certifi patches the bundle found
# via `import certifi`, which must be the runtime interpreter's copy.
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system \
    && install-extra-ca certifi

# Model cache now points at the shared novus_model_cache volume rather than a
# container-local /app/models. The en_core_web_lg model (~590MB) used to be baked
# in as a wheel; the model-warmer service downloads it here once instead.
#
# TRANSFORMERS_CACHE is gone: transformers removed the variable, and this service
# no longer depends on transformers at all.
ENV HF_HOME=/models/hf \
    SPACY_DATA=/models/spacy
RUN mkdir -p /models/hf /models/spacy && chmod -R 755 /models

# Required, not redundant: the editable install's .pth resolves to /app/shared, so
# the directory has to exist in the final image for base_config, logging_config and
# the rest of the shared modules to import. compose also bind-mounts
# ./services/shared over this path, which would hide its absence in the default
# stack while leaving the image broken on its own.
COPY services/shared/ /app/shared/

# Runs as the model-warmer-spacy compose service to unpack en_core_web_lg into /models.
# This image is the only one that can do it: spaCy's thinc extension is built against
# the numpy 1.x ABI and cannot be installed beside the docling stack, which requires
# numpy 2.x. See services/pdf-processing-service/Dockerfile.
COPY scripts/warm-models.py /app/warm-models.py

# Copy application code
COPY services/upload-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:/app/shared:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=upload-service
ENV SERVICE_VERSION=1.0.0

# Create directories for uploads
# Directory creation and ownership share one layer: a later `chown -R` would make
# overlayfs copy every path it touches into a new layer instead of referencing it.
RUN mkdir -p /tmp/uploads \
    && chmod 755 /tmp/uploads \
    && useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app /tmp/uploads /models
USER app

# Expose port
EXPOSE 8001

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:8001/health || exit 1

# Run the application
CMD ["python", "-m", "app.main"]