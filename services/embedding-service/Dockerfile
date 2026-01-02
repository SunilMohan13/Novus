# Embedding Service Dockerfile
FROM python:3.12-slim

# Set working directory
WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy and install shared utilities FIRST (better Docker layer caching)
COPY services/shared/ /app/shared/
RUN pip install --no-cache-dir -e /app/shared/

# Copy requirements and install dependencies
COPY services/embedding-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY services/embedding-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=embedding-service
ENV SERVICE_VERSION=1.0.0

# Create directories for models
RUN mkdir -p /app/models && chmod 755 /app/models

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app
USER app

# Health check (for worker service, check if process is running)
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "import psutil; exit(0 if any('worker.py' in p.cmdline() for p in psutil.process_iter()) else 1)" || exit 1

# Run the worker
CMD ["python", "-m", "app.worker"]