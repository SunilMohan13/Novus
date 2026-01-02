FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpoppler-cpp-dev \
    pkg-config \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

COPY services/arangodb-updater/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY services/arangodb-updater/app/ ./app/

EXPOSE 8007

CMD ["python", "-m", "app.worker"]

