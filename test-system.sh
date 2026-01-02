#!/bin/bash

################################################################################
# Novus System Test Script
################################################################################
# This script performs comprehensive testing of the Novus platform
#
# Usage:
#   ./test-system.sh [options]
#
# Options:
#   --quick           Quick test (health checks only)
#   --full            Full test (including upload and query)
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

# Test configuration
TEST_MODE="quick"
PASSED_TESTS=0
FAILED_TESTS=0
TOTAL_TESTS=0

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

print_test() {
    echo -e "${BLUE}[TEST]${NC} $1"
    ((TOTAL_TESTS++))
}

print_pass() {
    echo -e "${GREEN}[PASS]${NC} $1"
    ((PASSED_TESTS++))
}

print_fail() {
    echo -e "${RED}[FAIL]${NC} $1"
    ((FAILED_TESTS++))
}

print_skip() {
    echo -e "${YELLOW}[SKIP]${NC} $1"
}

print_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

show_help() {
    cat << EOF
${GREEN}Novus System Test Script${NC}

${CYAN}Usage:${NC}
  ./test-system.sh [options]

${CYAN}Options:${NC}
  --quick    Quick test (health checks only) - Default
  --full     Full test (including upload and query)
  --help     Show this help message

${CYAN}Examples:${NC}
  ./test-system.sh              # Quick health checks
  ./test-system.sh --full       # Comprehensive testing

EOF
    exit 0
}

test_service_health() {
    local service_name=$1
    local health_url=$2
    
    print_test "Testing $service_name health"
    
    if curl -s -f "$health_url" -o /dev/null -w "%{http_code}" | grep -q "200"; then
        print_pass "$service_name is healthy"
        return 0
    else
        print_fail "$service_name is not responding"
        return 1
    fi
}

test_service_api() {
    local service_name=$1
    local api_url=$2
    local expected_status=$3
    
    print_test "Testing $service_name API"
    
    local status_code=$(curl -s -o /dev/null -w "%{http_code}" "$api_url")
    
    if [ "$status_code" -eq "$expected_status" ]; then
        print_pass "$service_name API returned $status_code"
        return 0
    else
        print_fail "$service_name API returned $status_code (expected $expected_status)"
        return 1
    fi
}

test_infrastructure() {
    print_header "TESTING INFRASTRUCTURE SERVICES"
    
    # Test Kafka
    print_test "Testing Kafka connectivity"
    if docker exec kafka kafka-broker-api-versions.sh --bootstrap-server localhost:9092 &> /dev/null; then
        print_pass "Kafka is accessible"
    else
        print_fail "Kafka is not accessible"
    fi
    
    # Test Redis
    print_test "Testing Redis connectivity"
    if docker exec redis redis-cli ping | grep -q "PONG"; then
        print_pass "Redis is responding"
    else
        print_fail "Redis is not responding"
    fi
    
    # Test MongoDB
    print_test "Testing MongoDB connectivity"
    if docker exec novus-mongo mongosh --quiet --eval "db.adminCommand('ping').ok" 2>/dev/null | grep -q "1"; then
        print_pass "MongoDB is responding"
    else
        print_fail "MongoDB is not responding"
    fi
    
    # Test MinIO
    test_service_health "MinIO" "http://localhost:9000/minio/health/live"
    
    # Test Weaviate
    test_service_health "Weaviate" "http://localhost:8080/v1/.well-known/ready"
    
    # Test ArangoDB
    test_service_health "ArangoDB" "http://localhost:8529/_api/version"
}

test_core_services() {
    print_header "TESTING CORE SERVICES"
    
    # Test API Gateway
    test_service_health "API Gateway" "http://localhost:8000/health"
    
    # Test Upload Service
    test_service_health "Upload Service" "http://localhost:8001/health"
    
    # Test Query Service
    test_service_health "Query Service" "http://localhost:8002/health"
    
    # Test Collection Registry
    test_service_health "Collection Registry" "http://localhost:8003/health"
    
    # Test Memory Service
    test_service_health "Memory Service" "http://localhost:8005/health"
}

test_monitoring_services() {
    print_header "TESTING MONITORING SERVICES"
    
    # Test Prometheus
    print_test "Testing Prometheus"
    if curl -s http://localhost:9090/-/healthy &> /dev/null; then
        print_pass "Prometheus is healthy"
    else
        print_skip "Prometheus not running (optional)"
    fi
    
    # Test Grafana
    print_test "Testing Grafana"
    if curl -s http://localhost:3000/api/health &> /dev/null; then
        print_pass "Grafana is healthy"
    else
        print_skip "Grafana not running (optional)"
    fi
    
    # Test Jaeger
    print_test "Testing Jaeger"
    if curl -s http://localhost:16686 &> /dev/null; then
        print_pass "Jaeger is accessible"
    else
        print_skip "Jaeger not running (optional)"
    fi
}

test_kafka_topics() {
    print_header "TESTING KAFKA CONFIGURATION"
    
    print_test "Checking Kafka topics"
    local topics=$(docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null)
    
    local expected_topics=("upload_events" "chunk_events" "embedding_events" "status_updates")
    local found_topics=0
    
    for topic in "${expected_topics[@]}"; do
        if echo "$topics" | grep -q "$topic"; then
            print_pass "Topic '$topic' exists"
            ((found_topics++))
        else
            print_fail "Topic '$topic' not found"
        fi
    done
    
    if [ $found_topics -eq ${#expected_topics[@]} ]; then
        print_pass "All required Kafka topics exist"
    else
        print_fail "Some Kafka topics are missing"
    fi
}

test_api_endpoints() {
    print_header "TESTING API ENDPOINTS"
    
    # Test API Gateway docs
    test_service_api "API Gateway Docs" "http://localhost:8000/docs" 200
    
    # Test API Gateway OpenAPI
    test_service_api "API Gateway OpenAPI" "http://localhost:8000/openapi.json" 200
}

test_upload_functionality() {
    print_header "TESTING UPLOAD FUNCTIONALITY"
    
    print_info "Creating test PDF..."
    
    # Create a simple test PDF
    local test_file="/tmp/novus_test_$(date +%s).txt"
    cat > "$test_file" << EOF
This is a test document for Novus RAG system.
It contains sample text to test the document processing pipeline.
The system should extract this text, chunk it, and generate embeddings.
EOF
    
    print_test "Uploading test document"
    
    local response=$(curl -s -w "\n%{http_code}" -X POST "http://localhost:8001/upload" \
        -F "file=@$test_file" \
        -F "tenant_id=test_tenant" \
        -F "topic=TestTopic" \
        -F "device=TestDevice" 2>/dev/null)
    
    local http_code=$(echo "$response" | tail -n1)
    local body=$(echo "$response" | head -n-1)
    
    if [ "$http_code" -eq 200 ] || [ "$http_code" -eq 201 ]; then
        print_pass "Document uploaded successfully (HTTP $http_code)"
        print_info "Response: $body"
    else
        print_fail "Document upload failed (HTTP $http_code)"
        print_info "Response: $body"
    fi
    
    # Cleanup
    rm -f "$test_file"
}

test_query_functionality() {
    print_header "TESTING QUERY FUNCTIONALITY"
    
    print_test "Testing query endpoint"
    
    local response=$(curl -s -w "\n%{http_code}" -X POST "http://localhost:8002/query" \
        -H "Content-Type: application/json" \
        -d '{
            "query": "test query",
            "tenant_id": "test_tenant",
            "top_k": 5
        }' 2>/dev/null)
    
    local http_code=$(echo "$response" | tail -n1)
    local body=$(echo "$response" | head -n-1)
    
    if [ "$http_code" -eq 200 ]; then
        print_pass "Query endpoint is working (HTTP $http_code)"
    else
        print_fail "Query endpoint failed (HTTP $http_code)"
        print_info "Response: $body"
    fi
}

test_container_health() {
    print_header "TESTING CONTAINER HEALTH"
    
    print_test "Checking container status"
    
    local total_containers=$(docker-compose ps -q | wc -l)
    local running_containers=$(docker-compose ps -q --status running | wc -l)
    
    print_info "Total containers: $total_containers"
    print_info "Running containers: $running_containers"
    
    if [ "$running_containers" -gt 0 ]; then
        print_pass "Containers are running"
    else
        print_fail "No containers are running"
    fi
    
    # Check for unhealthy containers
    print_test "Checking for unhealthy containers"
    local unhealthy=$(docker ps --filter health=unhealthy --format "{{.Names}}" | wc -l)
    
    if [ "$unhealthy" -eq 0 ]; then
        print_pass "No unhealthy containers found"
    else
        print_fail "$unhealthy unhealthy containers found"
        docker ps --filter health=unhealthy --format "table {{.Names}}\t{{.Status}}"
    fi
}

show_summary() {
    print_header "TEST SUMMARY"
    
    echo -e "${CYAN}Total Tests:${NC}  $TOTAL_TESTS"
    echo -e "${GREEN}Passed:${NC}       $PASSED_TESTS"
    echo -e "${RED}Failed:${NC}       $FAILED_TESTS"
    
    local success_rate=0
    if [ $TOTAL_TESTS -gt 0 ]; then
        success_rate=$((PASSED_TESTS * 100 / TOTAL_TESTS))
    fi
    
    echo -e "${CYAN}Success Rate:${NC} $success_rate%"
    echo ""
    
    if [ $FAILED_TESTS -eq 0 ]; then
        echo -e "${GREEN}✓ All tests passed!${NC}"
        echo ""
        return 0
    else
        echo -e "${RED}✗ Some tests failed${NC}"
        echo ""
        echo "Troubleshooting tips:"
        echo "  1. Check service logs: ./system-status.sh --logs [service-name]"
        echo "  2. Check system health: ./system-status.sh --health"
        echo "  3. Restart failed services: docker-compose restart [service-name]"
        echo "  4. Try clean restart: ./stop-system.sh --clean && ./start-system.sh --build"
        echo ""
        return 1
    fi
}

################################################################################
# Main Script
################################################################################

main() {
    # Parse arguments
    while [[ $# -gt 0 ]]; do
        case $1 in
            --quick)
                TEST_MODE="quick"
                shift
                ;;
            --full)
                TEST_MODE="full"
                shift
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
    done
    
    # Print banner
    echo -e "${CYAN}"
    cat << "EOF"
╔═══════════════════════════════════════════════════════════════════╗
║                                                                   ║
║                   Novus System Test Suite                        ║
║                                                                   ║
╚═══════════════════════════════════════════════════════════════════╝
EOF
    echo -e "${NC}"
    
    print_info "Test mode: $TEST_MODE"
    echo ""
    
    # Run tests based on mode
    test_container_health
    test_infrastructure
    test_core_services
    test_monitoring_services
    test_kafka_topics
    test_api_endpoints
    
    if [ "$TEST_MODE" = "full" ]; then
        test_upload_functionality
        test_query_functionality
    else
        print_info "Skipping upload/query tests (use --full for comprehensive testing)"
    fi
    
    # Show summary
    show_summary
}

# Trap Ctrl+C
trap 'echo -e "\n${YELLOW}Tests interrupted by user${NC}"; exit 130' INT

# Run main
main "$@"

