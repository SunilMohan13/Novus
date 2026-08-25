# syntax=docker/dockerfile:1.7
# API Gateway Service Dockerfile
#
# Multi-stage. gcc and g++ exist only to compile any sdist in the dependency set
# and have no business in a running gateway, so the builder installs into an
# isolated --prefix that the runtime stage copies wholesale into /usr/local.
FROM python:3.12-slim AS builder

WORKDIR /app

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        gcc \
        g++ \
    && rm -rf /var/lib/apt/lists/*

# The shared package is still installed editable, which matters for two reasons
# beyond layer caching:
#   - The generated _editable_impl_novus_shared.pth contains a single line,
#     "/app/shared", so its only real effect is putting that directory on
#     sys.path. (Note that `import novus_shared` does not actually resolve, here
#     or in the pre-existing images -- the modules are imported top-level.)
#   - It is what installs structlog and colorlog, which are declared in
#     services/shared/pyproject.toml and in no service requirements.txt. A
#     --no-deps install here would break logging_config at startup.
# Doing it in the builder keeps hatchling and the toolchain out of the final
# image; the .pth path stays valid because the runtime stage copies the same
# source to the same /app/shared.
COPY services/shared/ /app/shared/
COPY services/api-gateway/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt \
    && pip install --no-cache-dir --prefix=/install -e /app/shared/ \
    && find /install -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && find /install -type f -name "*.pyc" -delete


FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1

# curl is retained deliberately: the compose healthcheck for this service shells
# out to it. Worker services whose healthchecks are pure Python do not install it.
RUN apt-get update && apt-get install -y --no-install-recommends \
        -o Acquire::Retries=5 -o Acquire::http::Timeout=60 \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /install /usr/local
COPY services/shared/ /app/shared/

# Copy application code
COPY services/api-gateway/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=api-gateway
ENV SERVICE_VERSION=1.0.0

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app
USER app

# Expose port
EXPOSE 8000

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

# Run the application
CMD ["python", "-m", "app.main"]