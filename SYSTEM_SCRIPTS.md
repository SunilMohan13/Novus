# Novus System Management Scripts

This document describes the system management scripts available for the Novus platform.

## 📋 Available Scripts

### 1. `start-system.sh` - System Startup
**Purpose**: Complete Docker build and startup with health checks

**Usage**:
```bash
./start-system.sh [options]
```

**Options**:
- `--build` - Force rebuild all Docker images
- `--clean` - Clean all volumes and data (WARNING: destructive)
- `--no-monitoring` - Skip monitoring stack (Prometheus, Grafana, etc.)
- `--no-chat` - Skip chat UI
- `--dev` - Development mode (verbose logging)
- `--help` - Show help message

**Examples**:
```bash
# Start with existing images
./start-system.sh

# First time or after code changes
./start-system.sh --build

# Clean rebuild (removes all data)
./start-system.sh --clean --build

# Start without monitoring
./start-system.sh --no-monitoring

# Development mode with verbose logs
./start-system.sh --dev
```

**What it does**:
1. ✅ Checks prerequisites (Docker, Docker Compose, disk space)
2. ✅ Validates environment configuration (.env file)
3. ✅ Optionally cleans volumes and data
4. ✅ Builds Docker images (if --build flag used)
5. ✅ Starts infrastructure services (Kafka, Redis, MongoDB, etc.)
6. ✅ Waits for infrastructure to be ready
7. ✅ Starts core services (API Gateway, Upload, Query, etc.)
8. ✅ Starts monitoring services (optional)
9. ✅ Starts chat UI (optional)
10. ✅ Performs health checks
11. ✅ Displays access information
12. ✅ Optionally shows logs

**Startup Order**:
1. **Infrastructure** (with health checks):
   - Zookeeper → Kafka
   - Redis
   - MongoDB
   - MinIO
   - Weaviate
   - ArangoDB

2. **Core Services**:
   - Collection Registry
   - Upload Service
   - PDF Processing Service
   - Embedding Service
   - Weaviate Manager
   - ArangoDB Updater
   - Knowledge Compiler
   - Knowledge Validator
   - Community Detector
   - Knowledge Freshness
   - Memory Service
   - Query Service
   - API Gateway

3. **AI Platform**:
   - LiteLLM proxy
   - Langfuse + Langfuse Postgres

4. **Monitoring** (optional):
   - Prometheus
   - Grafana
   - Jaeger
   - Pushgateway
   - Loki
   - Promtail
   - Redis Exporter

5. **UI** (optional):
   - Novus Chat

> **Stale reference:** the script still lists `cadvisor` in its startup sequence, but cAdvisor is
> not defined in `docker-compose.yaml` at all, so that step is a no-op. Start the default stack
> with `docker compose up -d` to get exactly what the Compose file defines.

---

### 2. `stop-system.sh` - System Shutdown
**Purpose**: Graceful shutdown of all services

**Usage**:
```bash
./stop-system.sh [options]
```

**Options**:
- `--clean` - Remove volumes and data (WARNING: destructive)
- `--force` - Force stop without graceful shutdown
- `--help` - Show help message

**Examples**:
```bash
# Graceful shutdown
./stop-system.sh

# Force stop all containers
./stop-system.sh --force

# Stop and remove all data
./stop-system.sh --clean
```

**What it does**:
1. Stops services in reverse order (graceful shutdown)
2. Removes containers
3. Optionally removes volumes and data
4. Shows shutdown status

---

### 3. `system-status.sh` - System Status
**Purpose**: Check system status and health

**Usage**:
```bash
./system-status.sh [options]
```

**Options**:
- `--health` - Show detailed health checks for all services
- `--logs [service]` - Show logs for a specific service
- `--metrics` - Show resource usage metrics
- `--help` - Show help message

**Examples**:
```bash
# Quick status overview
./system-status.sh

# Detailed health checks
./system-status.sh --health

# View resource usage
./system-status.sh --metrics

# View logs for specific service
./system-status.sh --logs api-gateway
./system-status.sh --logs embedding-service
```

**What it shows**:
- Container status (running/stopped)
- Service health checks (healthy/unhealthy)
- Kafka topics and consumer groups
- Access URLs
- Quick commands

---

### 4. `test-system.sh` - System Testing
**Purpose**: Comprehensive system testing

**Usage**:
```bash
./test-system.sh [options]
```

**Options**:
- `--quick` - Quick test (health checks only) - Default
- `--full` - Full test (including upload and query)
- `--help` - Show help message

**Examples**:
```bash
# Quick health checks
./test-system.sh

# Comprehensive testing
./test-system.sh --full
```

**What it tests**:
- Container health
- Infrastructure services (Kafka, Redis, MongoDB, etc.)
- Core services (API Gateway, Upload, Query, etc.)
- Monitoring services (Prometheus, Grafana, Jaeger)
- Kafka topics and configuration
- API endpoints
- Upload functionality (--full mode)
- Query functionality (--full mode)

**Output**:
- Test results with pass/fail status
- Success rate percentage
- Troubleshooting tips for failures

---

### 5. `scale-pdf-workers.sh` - Scale PDF Workers
**Purpose**: Scale PDF processing workers for better performance

**Usage**:
```bash
./scale-pdf-workers.sh [number_of_workers]
```

**Examples**:
```bash
# Scale to 3 workers
./scale-pdf-workers.sh 3

# Scale to 1 worker (default)
./scale-pdf-workers.sh 1

# Scale to 5 workers for high load
./scale-pdf-workers.sh 5
```

**What it does**:
1. Stops existing PDF processing workers
2. Scales to specified number of workers
3. Shows worker status
4. Displays Kafka consumer group information

---

## 🔄 Common Workflows

### First Time Setup
```bash
# 1. Copy environment file
cp env.example .env

# 2. Edit .env and fill in the required secrets — Compose refuses to start without them:
#    JWT_SECRET, MONGO_URI, MONGO_INITDB_ROOT_USERNAME, MONGO_INITDB_ROOT_PASSWORD,
#    ARANGO_ROOT_PASSWORD, ARANGO_PASSWORD, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD,
#    MINIO_ACCESS_KEY, MINIO_SECRET_KEY, WEAVIATE_API_KEY, LITELLM_MASTER_KEY,
#    GRAFANA_ADMIN_PASSWORD (plus OPENAI_API_KEY for hosted models)
nano .env

# 3. Build and start system
./start-system.sh --build

# 4. Wait for startup (10-20 minutes first time)

# 5. Test system
./test-system.sh

# 6. Check status
./system-status.sh --health
```

### Daily Development
```bash
# Start system
./start-system.sh

# Check status
./system-status.sh

# View logs
./system-status.sh --logs api-gateway

# Stop system
./stop-system.sh
```

### After Code Changes
```bash
# Rebuild and restart
./stop-system.sh
./start-system.sh --build

# Or rebuild specific service
docker-compose build api-gateway
docker-compose up -d api-gateway
```

### Performance Tuning
```bash
# Check resource usage
./system-status.sh --metrics

# Scale PDF workers based on load
./scale-pdf-workers.sh 3

# Monitor performance
docker-compose logs -f pdf-processing-service
```

### Troubleshooting
```bash
# Check system health
./system-status.sh --health

# Run tests
./test-system.sh --full

# Check specific service logs
./system-status.sh --logs embedding-service

# Restart problematic service
docker-compose restart embedding-service

# Clean restart (last resort)
./stop-system.sh --clean
./start-system.sh --build
```

---

## 🎯 Quick Reference

### System Lifecycle
```bash
# Start
./start-system.sh --build

# Status
./system-status.sh

# Test
./test-system.sh

# Stop
./stop-system.sh
```

### Monitoring
```bash
# Health checks
./system-status.sh --health

# Resource usage
./system-status.sh --metrics

# Service logs
./system-status.sh --logs [service-name]

# All logs
docker-compose logs -f
```

### Service Management
```bash
# Restart service
docker-compose restart [service-name]

# Rebuild service
docker-compose build [service-name]
docker-compose up -d [service-name]

# Scale workers
./scale-pdf-workers.sh [number]

# View service status
docker-compose ps
```

### Data Management
```bash
# Backup data (before clean)
docker-compose down
tar -czf novus-backup-$(date +%Y%m%d).tar.gz data/

# Clean all data
./stop-system.sh --clean

# Restore data
tar -xzf novus-backup-YYYYMMDD.tar.gz
./start-system.sh
```

---

## 🔧 Script Customization

### Environment Variables
All scripts respect these environment variables:

```bash
# Docker Compose command (auto-detected)
COMPOSE_CMD="docker-compose"  # or "docker compose"

# Service URLs (for health checks)
API_GATEWAY_URL="http://localhost:8000"
UPLOAD_SERVICE_URL="http://localhost:8001"
QUERY_SERVICE_URL="http://localhost:8002"
```

### Modifying Scripts
Scripts are located in the project root:
- `start-system.sh` - Startup logic
- `stop-system.sh` - Shutdown logic
- `system-status.sh` - Status checks
- `test-system.sh` - Testing logic
- `scale-pdf-workers.sh` - Worker scaling

All scripts use:
- Color-coded output
- Error handling (`set -e`)
- Help messages (`--help`)
- Consistent formatting

---

## 📊 Health Check Endpoints

### Core Services
- API Gateway: `http://localhost:8000/health`
- Upload Service: `http://localhost:8001/health`
- Query Service: `http://localhost:8002/health`
- Collection Registry: `http://localhost:8003/health`
- PDF Processing Service (metrics): `http://localhost:8004/metrics`

Embedding Service, Weaviate Manager, ArangoDB Updater, Knowledge Compiler, Knowledge Validator,
Community Detector, Knowledge Freshness, and Memory Service are background workers with no
published ports. Check them with
`docker compose ps` and `docker compose logs -f <service>`.

### Infrastructure
- Weaviate: `http://localhost:8080/v1/.well-known/ready`
- ArangoDB: `http://localhost:8529/_api/version`
- MinIO: `http://localhost:9000/minio/health/live`
- Redis: `redis-cli ping` (via Docker exec)
- MongoDB: `mongosh --eval "db.adminCommand('ping')"` (via Docker exec)
- Kafka: `kafka-broker-api-versions.sh` (via Docker exec)

### AI Platform
- LiteLLM: `http://localhost:4000/health`
- Langfuse: `http://localhost:3001`

### Monitoring
- Prometheus: `http://localhost:9090/-/healthy`
- Grafana: `http://localhost:3000/api/health`
- Jaeger: `http://localhost:16686`
- Loki: `http://localhost:3100/ready`

---

## 🐛 Common Issues

### Scripts not executable
```bash
chmod +x *.sh
```

### Docker Compose not found
```bash
# Install Docker Compose
# Or use: docker compose (without hyphen)
```

### Port conflicts
```bash
# Check what's using ports
lsof -i :8000
lsof -i :9092

# Stop conflicting services
sudo systemctl stop [service-name]
```

### Out of disk space
```bash
# Clean Docker
docker system prune -a --volumes

# Check disk usage
df -h
docker system df
```

### Services not starting
```bash
# Check logs
./system-status.sh --logs [service-name]

# Check Docker resources
docker stats

# Increase Docker memory/CPU (Docker Desktop → Settings)
```

---

## 💡 Tips

1. **First run**: Be patient, initial build takes 10-20 minutes
2. **Development**: Use `--dev` flag for verbose logging
3. **Production**: Set strong passwords in `.env`
4. **Performance**: Monitor with `./system-status.sh --metrics`
5. **Debugging**: Always check logs first with `./system-status.sh --logs`
6. **Updates**: Rebuild with `./start-system.sh --build` after code changes
7. **Backup**: Backup `data/` directory before using `--clean`
8. **Scaling**: Adjust PDF workers based on load with `./scale-pdf-workers.sh`

---

## 📚 Additional Resources

- **Quick Start**: See the Quick Start section of `README.md`
- **Full Documentation**: See `SERVICES_DOCUMENTATION.md`
- **Architecture**: See `Desgin-Document.md`
- **Architecture Decisions**: See `docs/adr/`
- **Monitoring**: See `monitoring/README.md`
- **README**: See `README.md`

