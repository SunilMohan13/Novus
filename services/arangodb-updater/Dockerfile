# syntax=docker/dockerfile:1.7
# ArangoDB Updater Service Dockerfile
#
# Multi-stage. The previous single stage shipped build-essential,
# libpoppler-cpp-dev, pkg-config and python3-dev in the runtime layer -- roughly
# half this image. None of them are needed to run a Kafka consumer that writes
# through python-arango:
#   - build-essential/python3-dev only matter while compiling an sdist.
#   - libpoppler-cpp-dev is a PDF-rendering *build* header. Nothing in this
#     service reads PDFs at all; that work lives in pdf-processing-service.
# They are kept in the builder so any sdist in the set still compiles.
FROM python:3.12-slim AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        build-essential \
        libpoppler-cpp-dev \
        pkg-config \
        python3-dev \
    && rm -rf /var/lib/apt/lists/*

COPY services/shared/ /app/shared/
COPY services/arangodb-updater/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

RUN groupadd -r app && useradd -r -g app app

COPY --from=builder /install /usr/local
COPY services/shared/ /app/shared/

COPY services/arangodb-updater/app/ ./app/

RUN chown -R app:app /app
USER app

EXPOSE 8007

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import app.config; print('ok')" || exit 1

CMD ["python", "-m", "app.worker"]
