# syntax=docker/dockerfile:1.7
# Knowledge Compiler Service Dockerfile
#
# Also the image behind community-detector, which runs app.community_job from it
# (see docker-compose.yaml) -- so anything removed here must still satisfy that
# entrypoint.
#
# Multi-stage: build-essential is needed only to compile sdists and is confined to
# the builder.
FROM python:3.12-slim AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        build-essential \
        ca-certificates \
        openssl \
    && rm -rf /var/lib/apt/lists/*

# The system trust store is patched in the builder too, so that any package fetch
# through a TLS-inspecting proxy succeeds while building.
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system

COPY services/shared/ /app/shared/
COPY services/knowledge-compiler/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

# ca-certificates and openssl are runtime requirements, not build ones:
# update-ca-certificates and the openssl parse in install-extra-ca both run here.
RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        ca-certificates \
        openssl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /install /usr/local

# Trust the CA of a TLS-inspecting proxy, if one is in use. This image runs the
# bundled llm-service code in-process for entity extraction, so it calls
# api.openai.com itself. See scripts/install-extra-ca.sh.
#
# Both steps must run in *this* stage, not the builder. install-extra-ca certifi
# resolves the bundle with `import certifi`, so it patches whichever certifi the
# running interpreter will actually import -- which only exists here, after
# /install has been copied into /usr/local. Patching the builder's copy instead
# would leave every httpx-based call (OpenAI SDK, huggingface_hub) failing
# verification at runtime while the build looked clean.
COPY certs/ /tmp/extra-ca/
COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
RUN install-extra-ca system \
    && install-extra-ca certifi

COPY services/shared/ /app/shared/

COPY services/knowledge-compiler/app/ /app/app/
COPY services/llm-service/app/ /app/llm_service/

ENV PYTHONPATH="/app:/app/shared"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=knowledge-compiler

RUN useradd --create-home --shell /bin/bash app && chown -R app:app /app
USER app

CMD ["python", "-m", "app.worker"]
