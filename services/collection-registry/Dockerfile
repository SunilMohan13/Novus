# Collection Registry Service Dockerfile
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
COPY services/collection-registry/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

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