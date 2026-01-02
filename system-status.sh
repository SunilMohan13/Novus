#!/bin/bash

################################################################################
# Novus System Status Script
################################################################################
# This script provides detailed status information about the Novus platform
#
# Usage:
#   ./system-status.sh [options]
#
# Options:
#   --health          Show health checks for all services
#   --logs [service]  Show logs for a specific service
#   --metrics         Show resource usage metrics
#   --help            Show this help message
################################################################################

set -e

# Color codes
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m'

# Detect compose command
if command -v docker-compose &> /dev/null; then
    COMPOSE_CMD="docker-compose"
else
    COMPOSE_CMD="docker compose"
fi

################################################################################
# Helper Functions
################################################################################

print_header() {
    echo ""
    echo -e "${CYAN}═══════════════════════════════════════════════════════════════════${NC}"
    echo -e "${CYAN}$1${NC}"
    echo -e "${CYAN}═══════════════════════════════════════════════════════════════════${NC}"
    echo ""
}

print_success() {
    echo -e "${GREEN}✓${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}⚠${NC}  $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

print_info() {
    echo -e "${BLUE}ℹ${NC}  $1"
}

show_help() {
    cat << EOF
${GREEN}Novus System Status Script${NC}

${CYAN}Usage:${NC}
  ./system-status.sh [options]

${CYAN}Options:${NC}
  --health          Show health checks for all services
  --logs [service]  Show logs for a specific service
  --metrics         Show resource usage metrics
  --help            Show this help message

${CYAN}Examples:${NC}
  ./system-status.sh                    # Show basic status
  ./system-status.sh --health           # Show detailed health checks
  ./system-status.sh --logs api-gateway # Show logs for API gateway
  ./system-status.sh --metrics          # Show resource usage

EOF
    exit 0
}

check_service_health() {
    local service_name=$1
    local health_url=$2
    
    if curl -s -f "$health_url" &> /dev/null; then
        print_success "$service_name: ${GREEN}Healthy${NC}"
    else
        print_error "$service_name: ${RED}Unhealthy${NC}"
    fi
}

show_container_status() {
    print_header "CONTAINER STATUS"
    
    $COMPOSE_CMD ps --format table
}

show_health_checks() {
    print_header "SERVICE HEALTH CHECKS"
    
    echo -e "${CYAN}Core Services:${NC}"
    check_service_health "API Gateway        " "http://localhost:8000/health"
    check_service_health "Upload Service     " "http://localhost:8001/health"
    check_service_health "Query Service      " "http://localhost:8002/health"
    check_service_health "Collection Registry" "http://localhost:8003/health"
    check_service_health "Memory Service     " "http://localhost:8005/health"
    
    echo ""
    echo -e "${CYAN}Databases:${NC}"
    check_service_health "Weaviate           " "http://localhost:8080/v1/.well-known/ready"
    check_service_health "ArangoDB           " "http://localhost:8529/_api/version"
    check_service_health "MinIO              " "http://localhost:9000/minio/health/live"
    
    echo ""
    echo -e "${CYAN}Monitoring:${NC}"
    check_service_health "Prometheus         " "http://localhost:9090/-/healthy"
    check_service_health "Grafana            " "http://localhost:3000/api/health"
    check_service_health "Jaeger             " "http://localhost:16686"
}

show_resource_metrics() {
    print_header "RESOURCE USAGE METRICS"
    
    echo -e "${CYAN}Container Resource Usage:${NC}"
    docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}\t{{.BlockIO}}"
}

show_logs() {
    local service=$1
    
    if [ -z "$service" ]; then
        print_error "Please specify a service name"
        echo ""
        echo "Available services:"
        $COMPOSE_CMD ps --services
        exit 1
    fi
    
    print_header "LOGS FOR: $service"
    $COMPOSE_CMD logs -f --tail=100 "$service"
}

show_kafka_status() {
    print_header "KAFKA STATUS"
    
    echo -e "${CYAN}Topics:${NC}"
    docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null || print_error "Cannot connect to Kafka"
    
    echo ""
    echo -e "${CYAN}Consumer Groups:${NC}"
    docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>/dev/null || print_error "Cannot connect to Kafka"
}

show_quick_status() {
    print_header "NOVUS SYSTEM STATUS"
    
    # Count running containers
    local total_containers=$($COMPOSE_CMD ps -q | wc -l)
    local running_containers=$($COMPOSE_CMD ps -q --status running | wc -l)
    
    echo -e "${CYAN}System Overview:${NC}"
    echo -e "  Total Containers:   $total_containers"
    echo -e "  Running Containers: ${GREEN}$running_containers${NC}"
    
    if [ "$running_containers" -eq 0 ]; then
        echo ""
        print_warning "No containers are running!"
        print_info "Start the system with: ${YELLOW}./start-system.sh${NC}"
        return
    fi
    
    echo ""
    show_container_status
    
    echo ""
    echo -e "${CYAN}Quick Health Checks:${NC}"
    check_service_health "API Gateway" "http://localhost:8000/health"
    check_service_health "Weaviate   " "http://localhost:8080/v1/.well-known/ready"
    check_service_health "ArangoDB   " "http://localhost:8529/_api/version"
    
    echo ""
    echo -e "${CYAN}Access URLs:${NC}"
    echo -e "  API Gateway:  ${BLUE}http://localhost:8000${NC}"
    echo -e "  API Docs:     ${BLUE}http://localhost:8000/docs${NC}"
    echo -e "  Grafana:      ${BLUE}http://localhost:3000${NC}"
    echo -e "  Prometheus:   ${BLUE}http://localhost:9090${NC}"
    echo -e "  Jaeger:       ${BLUE}http://localhost:16686${NC}"
    
    echo ""
    print_info "For detailed status, run: ${YELLOW}./system-status.sh --health${NC}"
    print_info "For logs, run: ${YELLOW}./system-status.sh --logs [service-name]${NC}"
}

################################################################################
# Main Script
################################################################################

main() {
    if [ $# -eq 0 ]; then
        show_quick_status
        exit 0
    fi
    
    case $1 in
        --health)
            show_health_checks
            echo ""
            show_kafka_status
            ;;
        --logs)
            show_logs "$2"
            ;;
        --metrics)
            show_resource_metrics
            ;;
        --help)
            show_help
            ;;
        *)
            echo "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
}

main "$@"

