#!/bin/bash

################################################################################
# Novus System Startup Script
################################################################################
# This script handles the complete Docker build and startup process for the
# Novus RAG platform with proper dependency ordering and health checks.
#
# Usage:
#   ./start-system.sh [options]
#
# Options:
#   --build           Force rebuild all Docker images
#   --clean           Clean all volumes and data (WARNING: destructive)
#   --no-monitoring   Skip monitoring stack (Prometheus, Grafana, etc.)
#   --no-chat         Skip chat UI
#   --dev             Development mode (verbose logging)
#   --help            Show this help message
################################################################################

set -e  # Exit on error

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
MAGENTA='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Script configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/.env"
ENV_EXAMPLE="${SCRIPT_DIR}/env.example"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yaml"

# Default options
BUILD_IMAGES=false
CLEAN_VOLUMES=false
SKIP_MONITORING=false
SKIP_CHAT=false
DEV_MODE=false

################################################################################
# Helper Functions
################################################################################

print_header() {
    echo ""
    echo -e "${CYAN}================================================================================================${NC}"
    echo -e "${CYAN}$1${NC}"
    echo -e "${CYAN}================================================================================================${NC}"
    echo ""
}

print_step() {
    echo -e "${GREEN}▶${NC} $1"
}

print_substep() {
    echo -e "  ${BLUE}•${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}⚠${NC}  $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

print_success() {
    echo -e "${GREEN}✓${NC} $1"
}

print_info() {
    echo -e "${MAGENTA}ℹ${NC}  $1"
}

show_help() {
    cat << EOF
${GREEN}Novus System Startup Script${NC}

${CYAN}Usage:${NC}
  ./start-system.sh [options]

${CYAN}Options:${NC}
  --build           Force rebuild all Docker images
  --clean           Clean all volumes and data (WARNING: destructive)
  --no-monitoring   Skip monitoring stack (Prometheus, Grafana, Jaeger, etc.)
  --no-chat         Skip chat UI (novus-chat)
  --dev             Development mode (verbose logging, no daemon mode)
  --help            Show this help message

${CYAN}Examples:${NC}
  ./start-system.sh                    # Start with existing images
  ./start-system.sh --build            # Rebuild and start
  ./start-system.sh --clean --build    # Clean rebuild (fresh start)
  ./start-system.sh --no-monitoring    # Start without monitoring stack

${CYAN}Services Started:${NC}
  Infrastructure:
    - Zookeeper, Kafka (Message Queue)
    - Redis (Cache)
    - MongoDB (Auth & Metadata)
    - MinIO (Object Storage)
    - Weaviate (Vector DB)
    - ArangoDB (Graph DB)
  
  Core Services:
    - API Gateway (Port 8000)
    - Upload Service (Port 8001)
    - Query Service (Port 8002)
    - Collection Registry (Port 8003)
    - PDF Processing Service (Port 8004)
    - Embedding Service
    - Weaviate Manager
    - ArangoDB Updater
    - Memory Service (Port 8005)
  
  Monitoring (optional):
    - Prometheus (Port 9090)
    - Grafana (Port 3000)
    - Jaeger (Port 16686)
    - cAdvisor (Port 8080)
    - Pushgateway (Port 9091)
    - Loki (Port 3100)
    - Promtail
  
  UI (optional):
    - Novus Chat (Port 4200)

EOF
    exit 0
}

check_prerequisites() {
    print_step "Checking prerequisites..."
    
    # Check Docker
    if ! command -v docker &> /dev/null; then
        print_error "Docker is not installed. Please install Docker first."
        echo "  Visit: https://docs.docker.com/get-docker/"
        exit 1
    fi
    print_substep "Docker: $(docker --version)"
    
    # Check Docker Compose
    if ! command -v docker-compose &> /dev/null && ! docker compose version &> /dev/null; then
        print_error "Docker Compose is not installed. Please install Docker Compose first."
        echo "  Visit: https://docs.docker.com/compose/install/"
        exit 1
    fi
    
    if command -v docker-compose &> /dev/null; then
        print_substep "Docker Compose: $(docker-compose --version)"
        COMPOSE_CMD="docker-compose"
    else
        print_substep "Docker Compose: $(docker compose version)"
        COMPOSE_CMD="docker compose"
    fi
    
    # Check if Docker daemon is running
    if ! docker info &> /dev/null; then
        print_error "Docker daemon is not running. Please start Docker."
        exit 1
    fi
    print_substep "Docker daemon is running"
    
    # Check available disk space (warn if less than 10GB)
    if command -v df &> /dev/null; then
        AVAILABLE_SPACE=$(df -BG . | awk 'NR==2 {print $4}' | sed 's/G//')
        if [ "$AVAILABLE_SPACE" -lt 10 ]; then
            print_warning "Low disk space: ${AVAILABLE_SPACE}GB available (recommended: 10GB+)"
        else
            print_substep "Available disk space: ${AVAILABLE_SPACE}GB"
        fi
    fi
    
    print_success "Prerequisites check passed"
}

check_environment_file() {
    print_step "Checking environment configuration..."
    
    if [ ! -f "$ENV_FILE" ]; then
        print_warning ".env file not found"
        
        if [ -f "$ENV_EXAMPLE" ]; then
            print_substep "Creating .env from env.example..."
            cp "$ENV_EXAMPLE" "$ENV_FILE"
            print_success ".env file created from template"
            print_warning "Please review and update .env file with your configuration"
            print_info "Required variables: OPENAI_API_KEY, JWT_SECRET, etc."
            
            # Ask user if they want to continue
            read -p "Continue with default values? (y/n) " -n 1 -r
            echo
            if [[ ! $REPLY =~ ^[Yy]$ ]]; then
                print_info "Please configure .env file and run the script again"
                exit 0
            fi
        else
            print_error "env.example not found. Cannot create .env file."
            exit 1
        fi
    else
        print_success ".env file found"

        # docker-compose has no fallback defaults for these, so a missing value
        # surfaces as an opaque interpolation error mid-startup. Fail early instead.
        print_substep "Checking required environment variables..."

        local required_vars=(
            JWT_SECRET
            MONGO_URI
            MONGO_INITDB_ROOT_USERNAME
            MONGO_INITDB_ROOT_PASSWORD
            ARANGO_PASSWORD
            ARANGO_ROOT_PASSWORD
            MINIO_ROOT_USER
            MINIO_ROOT_PASSWORD
            WEAVIATE_API_KEY
            GRAFANA_ADMIN_PASSWORD
            LITELLM_MASTER_KEY
        )

        local missing_vars=()
        for var in "${required_vars[@]}"; do
            if ! grep -qE "^${var}=.+" "$ENV_FILE"; then
                missing_vars+=("$var")
            fi
        done

        if [ ${#missing_vars[@]} -gt 0 ]; then
            print_error "Missing or empty required variables in .env: ${missing_vars[*]}"
            print_info "See the PLATFORM SECURITY section of env.example for the full list."
            print_info "Generate a value with: python3 -c \"import secrets; print(secrets.token_urlsafe(32))\""
            exit 1
        fi

        print_success "Required environment variables present"

        if ! grep -q "^OPENAI_API_KEY=." "$ENV_FILE"; then
            print_warning "OPENAI_API_KEY not set in .env (embeddings may fail)"
        fi

        # api-gateway raises at startup when CORS runs with credentials and "*".
        if grep -qE '^CORS_ORIGINS=.*"\*"' "$ENV_FILE"; then
            print_error "CORS_ORIGINS contains '*', which api-gateway rejects when credentials are enabled"
            print_info "Set explicit origins, e.g. CORS_ORIGINS=[\"http://localhost:4200\"]"
            exit 1
        fi
    fi
}

clean_system() {
    print_header "CLEANING SYSTEM (Destructive Operation)"
    
    print_warning "This will remove all containers, volumes, and data!"
    read -p "Are you sure? Type 'yes' to confirm: " -r
    echo
    
    if [ "$REPLY" != "yes" ]; then
        print_info "Clean operation cancelled"
        return
    fi
    
    print_step "Stopping all containers..."
    $COMPOSE_CMD down -v --remove-orphans 2>/dev/null || true
    
    print_step "Removing volumes..."
    docker volume ls -q | grep novus | xargs -r docker volume rm 2>/dev/null || true
    
    print_step "Removing temporary data..."
    rm -rf ./data/upload-temp/* 2>/dev/null || true
    rm -rf /tmp/processing/* 2>/dev/null || true
    
    print_success "System cleaned"
}

# Shared base image for every service that needs torch. It installs the CPU-only
# wheel from the PyTorch CPU index, so the five AI images share one ~430MB torch layer
# instead of each pulling the default CUDA wheel and its ~3.6GB of nvidia/ and triton/
# payload. Nothing in this platform uses a GPU.
#
# It has to be built here rather than by compose: compose has no notion of an image
# that is only ever a FROM target, so `docker compose build` would fail on a clean
# machine with "pull access denied for novus-python-ai-base".
AI_BASE_IMAGE="novus-python-ai-base:1.0"

build_ai_base_image() {
    print_step "Building shared AI base image (${AI_BASE_IMAGE})..."
    print_substep "CPU-only torch, shared by the embedding, query, upload, PDF and warmer images"

    local build_args=(
        --file "${SCRIPT_DIR}/services/base/Dockerfile.ai"
        --tag "${AI_BASE_IMAGE}"
    )
    if [ "$DEV_MODE" = true ]; then
        build_args+=(--progress=plain)
    fi

    if ! docker build "${build_args[@]}" "${SCRIPT_DIR}"; then
        print_error "Failed to build ${AI_BASE_IMAGE}"
        print_substep "Every AI service FROMs this image, so no service build can succeed without it."
        exit 1
    fi
    print_success "Base image ${AI_BASE_IMAGE} ready"
}

build_images() {
    print_header "BUILDING DOCKER IMAGES"

    # Must precede the compose build: the AI service Dockerfiles FROM this image.
    build_ai_base_image

    print_step "Building all service images..."
    print_substep "This may take 10-20 minutes on first run..."
    
    if [ "$DEV_MODE" = true ]; then
        $COMPOSE_CMD build --progress=plain
    else
        $COMPOSE_CMD build --parallel
    fi
    
    print_success "All images built successfully"
}

start_infrastructure() {
    print_header "STARTING INFRASTRUCTURE SERVICES"
    
    # Start infrastructure in order
    local infrastructure_services=(
        "zookeeper"
        "kafka"
        "redis"
        "mongo"
        "minio"
        "weaviate"
        "arangodb"
    )
    
    for service in "${infrastructure_services[@]}"; do
        print_step "Starting $service..."
        $COMPOSE_CMD up -d "$service"
        sleep 2
    done
    
    print_step "Waiting for infrastructure services to be healthy..."
    sleep 10
    
    # Check Kafka
    print_substep "Checking Kafka..."
    local kafka_ready=false
    for i in {1..30}; do
        if docker exec kafka kafka-broker-api-versions.sh --bootstrap-server localhost:9092 &> /dev/null; then
            kafka_ready=true
            break
        fi
        sleep 2
    done
    
    if [ "$kafka_ready" = false ]; then
        print_warning "Kafka may not be fully ready yet"
    else
        print_substep "Kafka is ready"
    fi
    
    # Check Redis
    print_substep "Checking Redis..."
    if docker exec redis redis-cli ping &> /dev/null; then
        print_substep "Redis is ready"
    else
        print_warning "Redis may not be fully ready yet"
    fi
    
    # Check MongoDB
    print_substep "Checking MongoDB..."
    if docker exec novus-mongo mongosh --eval "db.adminCommand('ping')" &> /dev/null; then
        print_substep "MongoDB is ready"
    else
        print_warning "MongoDB may not be fully ready yet"
    fi
    
    # Check Weaviate
    print_substep "Checking Weaviate..."
    if curl -s http://localhost:8080/v1/.well-known/ready &> /dev/null; then
        print_substep "Weaviate is ready"
    else
        print_warning "Weaviate may not be fully ready yet"
    fi
    
    print_success "Infrastructure services started"
}

# Populate the shared model cache volume before any AI service starts.
#
# compose already gates upload/embedding/query/pdf on this with
# `service_completed_successfully`, so this stage is not strictly required for
# correctness. It exists for visibility: on a cold volume the downloads take several
# minutes, and without its own stage that time looks like upload-service hanging with
# no explanation.
warm_model_cache() {
    print_header "WARMING MODEL CACHE"

    # Three warmers rather than one because the model stacks cannot share a single
    # environment; each runs inside the service image that consumes its artifacts.
    # See the block comment above model-warmer-docling in docker-compose.yaml.
    local warmers=(
        "model-warmer-docling"
        "model-warmer-embeddings"
        "model-warmer-spacy"
    )

    print_step "Downloading and verifying model artifacts..."
    print_substep "First run only; several minutes. Cached on the novus model_cache volume afterwards."

    for warmer in "${warmers[@]}"; do
        print_step "Running ${warmer}..."

        # Attached, so download progress is visible. --no-deps because a warmer needs
        # nothing but the volume, and resolving its image's service dependencies here
        # would invert the ordering this function exists to enforce.
        $COMPOSE_CMD up --no-deps "$warmer"

        local exit_code
        exit_code="$(docker inspect -f '{{.State.ExitCode}}' "$warmer" 2>/dev/null || echo "unknown")"

        if [ "$exit_code" != "0" ]; then
            print_error "${warmer} failed (exit code: ${exit_code})"
            print_substep "Services depending on it are gated and will not start."
            print_substep "Logs: ${COMPOSE_CMD} logs ${warmer}"
            print_substep "A CERTIFICATE_VERIFY_FAILED means this network re-signs TLS; see certs/README.md."
            print_substep "To skip a model this deployment does not use, set its WARM_* variable to false."
            exit 1
        fi

        print_substep "${warmer} completed"
    done

    print_success "Model cache ready"
}

start_core_services() {
    print_header "STARTING CORE SERVICES"
    
    # Start core services
    local core_services=(
        "collection-registry"
        "upload-service"
        "pdf-processing-service"
        "embedding-service"
        "weaviate-manager"
        "arangodb-updater"
        "memory-service"
        "query-service"
        "api-gateway"
    )
    
    for service in "${core_services[@]}"; do
        print_step "Starting $service..."
        $COMPOSE_CMD up -d "$service"
        sleep 3
    done
    
    print_step "Waiting for core services to initialize..."
    sleep 10
    
    # Check API Gateway health
    print_substep "Checking API Gateway..."
    local api_ready=false
    for i in {1..30}; do
        if curl -s http://localhost:8000/health &> /dev/null; then
            api_ready=true
            break
        fi
        sleep 2
    done
    
    if [ "$api_ready" = true ]; then
        print_substep "API Gateway is ready"
    else
        print_warning "API Gateway may not be fully ready yet"
    fi
    
    print_success "Core services started"
}

start_monitoring() {
    if [ "$SKIP_MONITORING" = true ]; then
        print_info "Skipping monitoring stack (--no-monitoring flag set)"
        return
    fi
    
    print_header "STARTING MONITORING SERVICES"
    
    local monitoring_services=(
        "prometheus"
        "grafana"
        "jaeger"
        "cadvisor"
        "pushgateway"
        "loki"
        "promtail"
        "redis-exporter"
    )
    
    for service in "${monitoring_services[@]}"; do
        print_step "Starting $service..."
        $COMPOSE_CMD up -d "$service" 2>/dev/null || print_warning "$service not found in docker-compose.yaml"
        sleep 2
    done
    
    print_success "Monitoring services started"
}

start_chat_ui() {
    if [ "$SKIP_CHAT" = true ]; then
        print_info "Skipping chat UI (--no-chat flag set)"
        return
    fi
    
    print_header "STARTING CHAT UI"
    
    print_step "Starting novus-chat..."
    $COMPOSE_CMD up -d novus-chat 2>/dev/null || print_warning "novus-chat not found in docker-compose.yaml"
    
    print_success "Chat UI started"
}

show_status() {
    print_header "SYSTEM STATUS"
    
    print_step "Container Status:"
    $COMPOSE_CMD ps
    
    echo ""
    print_step "Service Health Checks:"
    
    # Check each service
    check_service_health "API Gateway" "http://localhost:8000/health"
    check_service_health "Upload Service" "http://localhost:8001/health"
    check_service_health "Query Service" "http://localhost:8002/health"
    check_service_health "Collection Registry" "http://localhost:8003/health"
    check_service_health "Weaviate" "http://localhost:8080/v1/.well-known/ready"
    check_service_health "ArangoDB" "http://localhost:8529/_api/version"
    check_service_health "MinIO" "http://localhost:9000/minio/health/live"
    
    if [ "$SKIP_MONITORING" = false ]; then
        check_service_health "Prometheus" "http://localhost:9090/-/healthy"
        check_service_health "Grafana" "http://localhost:3000/api/health"
    fi
}

check_service_health() {
    local service_name=$1
    local health_url=$2
    
    if curl -s -f "$health_url" &> /dev/null; then
        print_substep "${GREEN}✓${NC} $service_name: ${GREEN}Healthy${NC}"
    else
        print_substep "${YELLOW}⚠${NC} $service_name: ${YELLOW}Not Ready${NC}"
    fi
}

show_access_info() {
    print_header "ACCESS INFORMATION"
    
    echo -e "${CYAN}Core Services:${NC}"
    echo -e "  ${GREEN}•${NC} API Gateway:          http://localhost:8000"
    echo -e "  ${GREEN}•${NC} API Documentation:    http://localhost:8000/docs"
    echo -e "  ${GREEN}•${NC} Upload Service:       http://localhost:8001"
    echo -e "  ${GREEN}•${NC} Query Service:        http://localhost:8002"
    echo -e "  ${GREEN}•${NC} Collection Registry:  http://localhost:8003"
    echo ""
    
    echo -e "${CYAN}Databases:${NC}"
    echo -e "  ${GREEN}•${NC} Weaviate:             http://localhost:8080"
    echo -e "  ${GREEN}•${NC} ArangoDB:             http://localhost:8529"
    echo -e "      Username: root"
    echo -e "      Password: novus123"
    echo -e "  ${GREEN}•${NC} MongoDB:              mongodb://localhost:27017"
    echo -e "      Username: novus"
    echo -e "      Password: novus"
    echo ""
    
    echo -e "${CYAN}Storage:${NC}"
    echo -e "  ${GREEN}•${NC} MinIO Console:        http://localhost:9001"
    echo -e "      Username: minioadmin"
    echo -e "      Password: minioadmin123"
    echo ""
    
    if [ "$SKIP_MONITORING" = false ]; then
        echo -e "${CYAN}Monitoring:${NC}"
        echo -e "  ${GREEN}•${NC} Prometheus:           http://localhost:9090"
        echo -e "  ${GREEN}•${NC} Grafana:              http://localhost:3000"
        echo -e "      Username: admin"
        echo -e "      Password: admin"
        echo -e "  ${GREEN}•${NC} Jaeger:               http://localhost:16686"
        echo -e "  ${GREEN}•${NC} cAdvisor:             http://localhost:8080"
        echo ""
    fi
    
    if [ "$SKIP_CHAT" = false ]; then
        echo -e "${CYAN}User Interface:${NC}"
        echo -e "  ${GREEN}•${NC} Novus Chat:           http://localhost:4200"
        echo ""
    fi
    
    echo -e "${CYAN}Useful Commands:${NC}"
    echo -e "  ${GREEN}•${NC} View logs:            ${YELLOW}docker-compose logs -f [service-name]${NC}"
    echo -e "  ${GREEN}•${NC} Stop system:          ${YELLOW}docker-compose down${NC}"
    echo -e "  ${GREEN}•${NC} Restart service:      ${YELLOW}docker-compose restart [service-name]${NC}"
    echo -e "  ${GREEN}•${NC} Scale PDF workers:    ${YELLOW}./scale-pdf-workers.sh [number]${NC}"
    echo -e "  ${GREEN}•${NC} Check status:         ${YELLOW}docker-compose ps${NC}"
    echo ""
}

show_logs_option() {
    echo ""
    print_info "System startup complete!"
    echo ""
    
    if [ "$DEV_MODE" = true ]; then
        print_step "Starting log stream (Ctrl+C to exit)..."
        sleep 2
        $COMPOSE_CMD logs -f
    else
        read -p "Would you like to view logs? (y/n) " -n 1 -r
        echo
        if [[ $REPLY =~ ^[Yy]$ ]]; then
            print_step "Starting log stream (Ctrl+C to exit)..."
            $COMPOSE_CMD logs -f
        fi
    fi
}

################################################################################
# Main Script
################################################################################

main() {
    # Parse command line arguments
    while [[ $# -gt 0 ]]; do
        case $1 in
            --build)
                BUILD_IMAGES=true
                shift
                ;;
            --clean)
                CLEAN_VOLUMES=true
                shift
                ;;
            --no-monitoring)
                SKIP_MONITORING=true
                shift
                ;;
            --no-chat)
                SKIP_CHAT=true
                shift
                ;;
            --dev)
                DEV_MODE=true
                shift
                ;;
            --help)
                show_help
                ;;
            *)
                print_error "Unknown option: $1"
                echo "Use --help for usage information"
                exit 1
                ;;
        esac
    done
    
    # Print banner
    clear
    echo -e "${CYAN}"
    cat << "EOF"
╔═══════════════════════════════════════════════════════════════════════════════╗
║                                                                               ║
║   ███╗   ██╗ ██████╗ ██╗   ██╗██╗   ██╗███████╗                               ║
║   ████╗  ██║██╔═══██╗██║   ██║██║   ██║██╔════╝                               ║
║   ██╔██╗ ██║██║   ██║██║   ██║██║   ██║███████╗                               ║
║   ██║╚██╗██║██║   ██║╚██╗ ██╔╝██║   ██║╚════██║                               ║
║   ██║ ╚████║╚██████╔╝ ╚████╔╝ ╚██████╔╝███████║                               ║
║   ╚═╝  ╚═══╝ ╚═════╝   ╚═══╝   ╚═════╝ ╚══════╝                               ║
║                                                                               ║
║                    Enterprise RAG Platform - System Startup                   ║
║                                                                               ║
╚═══════════════════════════════════════════════════════════════════════════════╝
EOF
    echo -e "${NC}"
    
    print_info "Starting Novus system initialization..."
    echo ""
    
    # Run startup sequence
    check_prerequisites
    check_environment_file
    
    if [ "$CLEAN_VOLUMES" = true ]; then
        clean_system
    fi
    
    if [ "$BUILD_IMAGES" = true ]; then
        build_images
    fi
    
    start_infrastructure
    # Must precede start_core_services: upload, pdf-processing, embedding and query all
    # gate on this completing, and their weights come off the volume it populates.
    warm_model_cache
    start_core_services
    start_monitoring
    start_chat_ui
    
    # Wait a bit for services to stabilize
    print_step "Waiting for services to stabilize..."
    sleep 5
    
    show_status
    show_access_info
    show_logs_option
}

# Trap Ctrl+C
trap 'echo -e "\n${YELLOW}Interrupted by user${NC}"; exit 130' INT

# Run main function
main "$@"

