#!/bin/bash

################################################################################
# Novus System Shutdown Script
################################################################################
# This script handles graceful shutdown of the Novus platform
#
# Usage:
#   ./stop-system.sh [options]
#
# Options:
#   --clean           Remove volumes and data (WARNING: destructive)
#   --force           Force stop without graceful shutdown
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

# Script configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLEAN_VOLUMES=false
FORCE_STOP=false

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
    echo -e "${CYAN}================================================================================================${NC}"
    echo -e "${CYAN}$1${NC}"
    echo -e "${CYAN}================================================================================================${NC}"
    echo ""
}

print_step() {
    echo -e "${GREEN}▶${NC} $1"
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
    echo -e "${BLUE}ℹ${NC}  $1"
}

show_help() {
    cat << EOF
${GREEN}Novus System Shutdown Script${NC}

${CYAN}Usage:${NC}
  ./stop-system.sh [options]

${CYAN}Options:${NC}
  --clean    Remove volumes and data (WARNING: destructive)
  --force    Force stop without graceful shutdown
  --help     Show this help message

${CYAN}Examples:${NC}
  ./stop-system.sh              # Graceful shutdown
  ./stop-system.sh --force      # Force stop all containers
  ./stop-system.sh --clean      # Stop and remove all data

EOF
    exit 0
}

stop_services() {
    print_header "STOPPING NOVUS SERVICES"
    
    if [ "$FORCE_STOP" = true ]; then
        print_step "Force stopping all services..."
        $COMPOSE_CMD kill
    else
        print_step "Gracefully stopping services..."
        
        # Stop services in reverse order
        local services=(
            "novus-chat"
            "api-gateway"
            "query-service"
            "memory-service"
            "arangodb-updater"
            "weaviate-manager"
            "embedding-service"
            "pdf-processing-service"
            "upload-service"
            "collection-registry"
            "promtail"
            "loki"
            "pushgateway"
            "cadvisor"
            "jaeger"
            "grafana"
            "prometheus"
            "redis-exporter"
        )
        
        for service in "${services[@]}"; do
            if $COMPOSE_CMD ps -q "$service" &> /dev/null; then
                print_step "Stopping $service..."
                $COMPOSE_CMD stop "$service" 2>/dev/null || true
            fi
        done
        
        print_step "Stopping infrastructure services..."
        $COMPOSE_CMD stop
    fi
    
    print_success "All services stopped"
}

remove_containers() {
    print_step "Removing containers..."
    $COMPOSE_CMD down --remove-orphans
    print_success "Containers removed"
}

clean_volumes() {
    if [ "$CLEAN_VOLUMES" = false ]; then
        return
    fi
    
    print_header "CLEANING VOLUMES AND DATA"
    
    print_warning "This will permanently delete all data!"
    read -p "Are you sure? Type 'yes' to confirm: " -r
    echo
    
    if [ "$REPLY" != "yes" ]; then
        print_info "Clean operation cancelled"
        return
    fi
    
    print_step "Removing volumes..."
    $COMPOSE_CMD down -v
    
    print_step "Cleaning temporary files..."
    rm -rf ./data/upload-temp/* 2>/dev/null || true
    rm -rf /tmp/processing/* 2>/dev/null || true
    
    print_success "Volumes and data cleaned"
}

show_status() {
    print_header "SHUTDOWN COMPLETE"
    
    # Check if any containers are still running
    local running_containers=$($COMPOSE_CMD ps -q 2>/dev/null | wc -l)
    
    if [ "$running_containers" -eq 0 ]; then
        print_success "All Novus containers have been stopped"
    else
        print_warning "$running_containers containers still running"
        echo ""
        $COMPOSE_CMD ps
    fi
    
    echo ""
    print_info "To start the system again, run: ${YELLOW}./start-system.sh${NC}"
    echo ""
}

################################################################################
# Main Script
################################################################################

main() {
    # Parse arguments
    while [[ $# -gt 0 ]]; do
        case $1 in
            --clean)
                CLEAN_VOLUMES=true
                shift
                ;;
            --force)
                FORCE_STOP=true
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
    echo -e "${CYAN}"
    cat << "EOF"
╔═══════════════════════════════════════════════════════════════════════════════╗
║                                                                               ║
║                    Novus System Shutdown - Stopping Services                  ║
║                                                                               ║
╚═══════════════════════════════════════════════════════════════════════════════╝
EOF
    echo -e "${NC}"
    
    cd "$SCRIPT_DIR"
    
    stop_services
    remove_containers
    clean_volumes
    show_status
}

# Trap Ctrl+C
trap 'echo -e "\n${YELLOW}Interrupted by user${NC}"; exit 130' INT

# Run main
main "$@"

