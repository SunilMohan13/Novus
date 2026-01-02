#!/bin/bash

# Script to scale PDF processing workers
# Usage: ./scale-pdf-workers.sh [number_of_workers]

set -e

WORKERS=${1:-2}  # Default to 2 workers if not specified

echo "🚀 Scaling PDF Processing Workers"
echo "=================================="
echo "Target worker count: $WORKERS"
echo ""

# Check if docker-compose is available
if ! command -v docker-compose &> /dev/null; then
    echo "❌ Error: docker-compose not found"
    exit 1
fi

# Stop existing pdf-processing-service instances
echo "📦 Stopping existing PDF processing workers..."
docker-compose stop pdf-processing-service 2>/dev/null || true
docker-compose rm -f pdf-processing-service 2>/dev/null || true

# Scale up the service
echo "🔄 Starting $WORKERS PDF processing workers..."
docker-compose up -d --scale pdf-processing-service=$WORKERS

# Wait a bit for containers to start
sleep 3

# Check status
echo ""
echo "✅ Worker Status:"
echo "================"
docker-compose ps pdf-processing-service

# Show worker consumer group info
echo ""
echo "📊 Kafka Consumer Group Info:"
echo "=============================="
echo "Consumer Group: pdf-processing-workers"
echo "Workers: $WORKERS"
echo ""
echo "To verify Kafka consumer group:"
echo "  docker-compose exec kafka kafka-consumer-groups.sh \\"
echo "    --bootstrap-server localhost:9092 \\"
echo "    --describe \\"
echo "    --group pdf-processing-workers"

echo ""
echo "🎉 Scaling complete!"
echo ""
echo "📝 Quick Commands:"
echo "  View logs: docker-compose logs -f pdf-processing-service"
echo "  Check status: docker-compose ps pdf-processing-service"
echo "  Scale to N: ./scale-pdf-workers.sh N"
echo ""

