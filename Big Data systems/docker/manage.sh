#!/bin/bash

# Air Quality Analytics Pipeline - Management Script
# SIMPLIFIED: Runs only infrastructure in Docker, apps locally to avoid Java/PySpark issues

set -e

DOCKER_DIR="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose-infrastructure.yml"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

print_header() {
    echo -e "${BLUE}=== $1 ===${NC}"
}

print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

print_info() {
    echo -e "${YELLOW}ℹ $1${NC}"
}

case "${1:-help}" in
    start)
        print_header "Starting Infrastructure Services"
        docker-compose -f "$COMPOSE_FILE" up -d
        print_success "Infrastructure started"
        echo ""
        print_info "Docker services started. Now run local Python apps:"
        echo "  Terminal 1: python3 producer.py"
        echo "  Terminal 2: python3 consumer.py"
        echo "  Terminal 3: python3 dashboard.py"
        echo ""
        print_info "Monitor at:"
        echo "  - Kafka UI: http://localhost:8089"
        echo "  - Spark Master: http://localhost:8080"
        echo "  - Dashboard: http://localhost:8050 (once running)"
        ;;

    stop)
        print_header "Stopping Infrastructure Services"
        docker-compose -f "$COMPOSE_FILE" down
        print_success "Infrastructure stopped"
        ;;

    restart)
        print_header "Restarting Infrastructure Services"
        docker-compose -f "$COMPOSE_FILE" down
        docker-compose -f "$COMPOSE_FILE" up -d
        print_success "Infrastructure restarted"
        ;;

    status|ps)
        print_header "Infrastructure Status"
        docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
        ;;

    logs)
        SERVICE="${2:-}"
        if [ -n "$SERVICE" ]; then
            docker-compose -f "$COMPOSE_FILE" logs -f "$SERVICE"
        else
            print_header "Available services:"
            docker-compose -f "$COMPOSE_FILE" config --services
        fi
        ;;

    health)
        print_header "Health Check"
        
        # Zookeeper
        if docker exec zookeeper nc -z localhost 2181 >/dev/null 2>&1; then
            print_success "Zookeeper: Healthy"
        else
            print_error "Zookeeper: Unhealthy"
        fi
        
        # Kafka
        if docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
            TOPICS=$(docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | wc -l)
            print_success "Kafka: Healthy ($TOPICS topics)"
        else
            print_error "Kafka: Unhealthy"
        fi
        
        # Cassandra
        if docker exec cassandra cqlsh -e "describe keyspaces" >/dev/null 2>&1; then
            KEYSPACES=$(docker exec cassandra cqlsh -e "describe keyspaces" 2>/dev/null | grep -o 'air_quality' | wc -l)
            if [ "$KEYSPACES" -gt 0 ]; then
                print_success "Cassandra: Healthy (schema initialized)"
            else
                print_error "Cassandra: Healthy but schema not initialized"
            fi
        else
            print_error "Cassandra: Unhealthy"
        fi
        
        # Spark Master
        if curl -s http://localhost:8080 | grep -q "Spark Master" >/dev/null 2>&1; then
            print_success "Spark Master: Running"
        else
            print_error "Spark Master: Not responding"
        fi
        ;;

    clean)
        print_header "Cleaning Docker Resources"
        docker-compose -f "$COMPOSE_FILE" down -v
        print_success "All containers and volumes removed"
        ;;

    query)
        QUERY="${2:-SELECT * FROM air_quality_analytics.raw_measurements LIMIT 5;}"
        print_header "Cassandra Query"
        docker exec cassandra cqlsh -e "$QUERY"
        ;;

    monitor)
        print_header "Real-time Monitoring (Ctrl+C to stop)"
        while true; do
            clear
            echo "=== Air Quality Pipeline Monitor ==="
            echo "Time: $(date)"
            echo ""
            
            # Containers
            echo "--- Docker Containers ---"
            docker ps --format "table {{.Names}}\t{{.Status}}"
            echo ""
            
            # Kafka Topics
            echo "--- Kafka Topics ---"
            docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe 2>/dev/null | head -5
            echo ""
            
            # Cassandra Data
            echo "--- Cassandra Rows ---"
            docker exec cassandra cqlsh -e "SELECT COUNT(*) as row_count FROM air_quality_analytics.raw_measurements;" 2>/dev/null | tail -3
            echo ""
            
            echo "Refreshing in 10 seconds... (Ctrl+C to stop)"
            sleep 10
        done
        ;;

    shell)
        SERVICE="${2:-zookeeper}"
        print_header "Opening shell in $SERVICE container"
        docker exec -it "$SERVICE" /bin/bash || docker exec -it "$SERVICE" /bin/sh
        ;;

    init-db)
        print_header "Initializing Cassandra Schema"
        docker exec cassandra cqlsh -f /docker-entrypoint-initdb.d/init.cql
        print_success "Schema initialized"
        ;;

    reset-db)
        print_header "Resetting Cassandra Database"
        docker exec cassandra cqlsh -e "DROP KEYSPACE air_quality_analytics;"
        print_info "Keyspace dropped, restarting to re-initialize..."
        docker-compose -f "$COMPOSE_FILE" restart cassandra
        sleep 30
        print_success "Database reset and re-initialized"
        ;;

    help|*)
        cat << 'EOF'
Air Quality Analytics Pipeline - Management Script

SIMPLIFIED SETUP: Infrastructure in Docker, Python apps run locally

Usage: ./manage.sh [command]

Infrastructure Commands:
  start              Start Docker infrastructure (Kafka, Cassandra, Spark, Zookeeper)
  stop               Stop Docker infrastructure
  restart            Restart Docker infrastructure
  clean              Remove all Docker containers and volumes

Monitoring Commands:
  status|ps          Show running containers
  health             Check health of all services
  logs [service]     Show logs for a service
  monitor            Real-time monitoring dashboard

Database Commands:
  query [CQL]        Execute CQL query on Cassandra
  init-db            Initialize Cassandra schema
  reset-db           Reset Cassandra database (warning: deletes data)

Utility Commands:
  shell [service]    Open shell in a container (default: zookeeper)

Quick Start:
  1. ./manage.sh start                 # Start infrastructure only
  2. python3 producer.py               # Terminal 1
  3. python3 consumer.py               # Terminal 2
  4. python3 dashboard.py              # Terminal 3

Services & Ports:
  Kafka UI        http://localhost:8089    (Topic monitoring)
  Spark Master    http://localhost:8080    (Cluster status)
  Dashboard       http://localhost:8050    (Real-time visualization)
  Kafka           localhost:9092           (Message broker)
  Cassandra       localhost:9042           (Time-series DB)
  Zookeeper       localhost:2181           (Coordination)

Benefits of Local Python Apps:
  ✓ Avoid Java/PySpark Docker compatibility issues
  ✓ Faster development and instant restarts
  ✓ Better debugging (see all logs directly)
  ✓ Lower memory usage
  ✓ See QUICKSTART_LOCAL.md for detailed instructions
EOF
        ;;
esac

