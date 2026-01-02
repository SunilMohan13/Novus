# Upload Service Dockerfile with ML/NLP Support
FROM python:3.12-slim

# Set working directory
WORKDIR /app

# Install system dependencies including ML requirements
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    curl \
    wget \
    git \
    && rm -rf /var/lib/apt/lists/*

# Set environment variables for model caching
ENV TRANSFORMERS_CACHE=/app/models/transformers
ENV HF_HOME=/app/models/huggingface
ENV TORCH_HOME=/app/models/torch
ENV SPACY_DATA=/app/models/spacy

# Create model cache directories
RUN mkdir -p $TRANSFORMERS_CACHE $HF_HOME $TORCH_HOME $SPACY_DATA

# Copy and install shared utilities FIRST (better Docker layer caching)
COPY services/shared/ /app/shared/
RUN pip install --no-cache-dir -e /app/shared/

# Copy requirements and install dependencies
COPY services/upload-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY services/upload-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:/app/shared:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=upload-service
ENV SERVICE_VERSION=1.0.0

# Create directories for uploads
RUN mkdir -p /tmp/uploads && chmod 755 /tmp/uploads

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash app \
    && chown -R app:app /app \
    && chown -R app:app /tmp/uploads \
    && chown -R app:app /app/models
USER app

# Expose port
EXPOSE 8001

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:8001/health || exit 1

# Run the application
CMD ["python", "-m", "app.main"]