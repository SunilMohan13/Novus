# syntax=docker/dockerfile:1.7
# Embedding Service Dockerfile
#
# Built on novus-python-ai-base, which supplies CPU-only torch. Previously this
# image installed `torch==2.13.0` from PyPI, i.e. the CUDA build, giving it a
# 2.9GB nvidia/ tree and a 652MB triton/ tree that were never executed -- this
# service has no GPU allocated in docker-compose.yaml. Sharing the base also means
# the torch layer is stored and pulled once for all four AI services instead of
# four times. Build it first:
#     docker build -f services/base/Dockerfile.ai -t novus-python-ai-base:1.0 .
# scripts/build-images.sh and start-system.sh do this automatically.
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

# Patched in the builder as well so package downloads survive an inspecting proxy.
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system

# torch is already present from the base image, so the `torch==2.13.0+cpu` line in
# requirements.txt resolves as already-satisfied and is not copied into /install --
# it stays in the shared base layer.
COPY services/shared/ /app/shared/
COPY services/embedding-service/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM ${AI_BASE_IMAGE}

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

# No curl: this service's healthcheck is pure Python, in both compose and the image.
RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        ca-certificates \
        openssl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /install /usr/local

# Trust the CA of a TLS-inspecting proxy, if one is in use. This service reaches
# api.openai.com for embeddings and huggingface.co for the local fallback weights.
# See scripts/install-extra-ca.sh.
#
# Both steps run here rather than in the builder: install-extra-ca certifi locates
# the bundle via `import certifi`, so it has to run against the interpreter that
# will actually serve traffic, after /install has landed in /usr/local.
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
ENV REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system \
    && install-extra-ca certifi

COPY services/shared/ /app/shared/

# Runs as the model-warmer-embeddings compose service to fetch the sentence-transformer
# weights into /models. Warmed from this image so the artifacts are written by the same
# sentence-transformers/transformers versions that will read them; see the note in
# services/pdf-processing-service/Dockerfile for why a single shared warmer image is
# not possible.
COPY scripts/warm-models.py /app/warm-models.py

# Copy application code
COPY services/embedding-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=embedding-service
ENV SERVICE_VERSION=1.0.0

# Model weights are not baked into this image and are not written under /app.
# They live on the shared novus_model_cache volume, mounted at /models and
# populated by the model-warmer service, so that:
#   - the image does not carry weights it may never use, and
#   - the weights are not re-downloaded into a container-local directory on every
#     restart, which is what the old HF_HOME=/tmp/model_cache caused.
# The directory is created and owned by app so the volume mount inherits a
# writable path even on first boot.
ENV HF_HOME=/models/hf \
    SENTENCE_TRANSFORMERS_HOME=/models/hf \
    TORCH_HOME=/models/torch

# Directory creation, user creation and ownership are one layer on purpose: a
# `chown -R` in a later layer rewrites the metadata of every path it touches,
# which makes overlayfs copy those files into the new layer rather than reference
# them. Keeping it in the same layer as the mkdir avoids a second copy.
RUN mkdir -p /models/hf /models/torch \
    && chmod -R 755 /models \
    && useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app /models
USER app

# Health check (for worker service, check if the worker process is running).
# Rewritten off psutil, which is not in this service's requirements.txt and so was
# never installed -- the image-level check raised ModuleNotFoundError on every
# probe. compose overrides it with an equivalent /proc check, which masked it.
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "import os,sys; sys.exit(0 if any('worker' in open('/proc/'+p+'/cmdline').read() for p in os.listdir('/proc') if p.isdigit()) else 1)" || exit 1

# Run the worker
CMD ["python", "-m", "app.worker"]