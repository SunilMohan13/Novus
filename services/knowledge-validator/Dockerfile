# syntax=docker/dockerfile:1.7
# Knowledge Validator Service Dockerfile
#
# Multi-stage; see services/api-gateway/Dockerfile for the rationale behind the
# --prefix builder and the editable install of services/shared.
FROM python:3.12-slim AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

COPY services/shared/ /app/shared/
COPY services/knowledge-validator/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

COPY --from=builder /install /usr/local
COPY services/shared/ /app/shared/

COPY services/knowledge-validator/app/ /app/app/

ENV PYTHONPATH="/app:/app/shared"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=knowledge-validator

RUN useradd --create-home --shell /bin/bash app && chown -R app:app /app
USER app

CMD ["python", "-m", "app.worker"]
