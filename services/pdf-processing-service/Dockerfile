# PDF Processing Service Dockerfile
FROM python:3.12-slim

# Set working directory
WORKDIR /app

# Install system dependencies including those needed for PDF processing
RUN apt-get update && apt-get install -y \
    curl \
    g++ \
    gcc \
    libfontconfig1-dev \
    libgl1-mesa-dri \
    libglib2.0-0 \
    libjpeg-dev \
    libpng-dev \
    libtiff-dev \
    poppler-utils \
    tesseract-ocr \
    tesseract-ocr-eng \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /tmp/processing \
    && chmod 755 /tmp/processing

# Copy and install shared utilities FIRST (better Docker layer caching)
COPY services/shared/ /app/shared/
RUN pip install --no-cache-dir -e /app/shared/

# Copy requirements and install dependencies
COPY services/pdf-processing-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY services/pdf-processing-service/app/ /app/app/

# Set environment variables
ENV PYTHONPATH="/app:$PYTHONPATH"
ENV PYTHONUNBUFFERED=1
ENV SERVICE_NAME=pdf-processing-service
ENV SERVICE_VERSION=1.0.0

# Create non-root user for security  
RUN useradd --create-home --shell /bin/bash app \
    && mkdir -p /tmp/model_cache \
    && chown -R app:app /app \
    && chown -R app:app /tmp/processing \
    && chown -R app:app /tmp/model_cache
USER app

# Health check (for worker service, check if process is running)
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "import psutil; exit(0 if any('worker.py' in p.cmdline() for p in psutil.process_iter()) else 1)" || exit 1

# Run the worker
CMD ["python", "-m", "app.worker"]