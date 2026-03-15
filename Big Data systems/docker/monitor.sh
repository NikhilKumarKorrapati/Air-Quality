#!/bin/bash
# Air Quality Analytics Pipeline - Monitoring Script

set -e

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_header() {
    echo -e "${BLUE}================================${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}================================${NC}"
}

print_status() {
    echo -e "${GREEN}✓${NC} $1"
}

print_error() {
    echo -e "${RED}✗${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}⚠${NC} $1"
}

# Check if Docker containers are running
check_containers() {
    print_header "Container Status"
    
    containers=("zookeeper" "kafka" "cassandra" "spark-master" "spark-worker-1" "spark-worker-2" "producer" "consumer" "dashboard")
    
    for container in "${containers[@]}"; do
        if docker ps --filter "name=$container" --filter "status=running" | grep -q "$container"; then
            print_status "$container is running"
        else
            print_error "$container is not running"
        fi
    done
}

# Check Kafka topics and messages
check_kafka() {
    print_header "Kafka Status"
    
    if docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list &> /dev/null; then
        print_status "Kafka broker is accessible"
        
        topics=$(docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list)
        if echo "$topics" | grep -q "air-quality-measurements"; then
            print_status "Topic 'air-quality-measurements' exists"
            
            # Count messages
            message_count=$(docker exec kafka kafka-run-class kafka.tools.JmxTool --object-name kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions 2>/dev/null || echo "N/A")
            echo "  Message topic created and ready for data"
        else
            print_warning "Topic 'air-quality-measurements' not yet created (will be created on first message)"
        fi
    else
        print_error "Cannot connect to Kafka broker"
    fi
}

# Check Cassandra database
check_cassandra() {
    print_header "Cassandra Status"
    
    if docker exec cassandra cqlsh -e "DESCRIBE KEYSPACES" &> /dev/null; then
        print_status "Cassandra is accessible"
        
        if docker exec cassandra cqlsh -e "USE air_quality_analytics; DESCRIBE TABLES;" &> /dev/null; then
            print_status "Database 'air_quality_analytics' exists"
            
            # Count records in each table
            tables=("raw_measurements" "measurements_by_location" "parameter_analysis" "unhealthy_readings" "location_insights")
            for table in "${tables[@]}"; do
                count=$(docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT COUNT(*) FROM $table LIMIT 1;" 2>/dev/null | grep -oP '\d+' | tail -1 || echo "0")
                if [ "$count" != "0" ]; then
                    echo "  • $table: $count records"
                fi
            done
        else
            print_warning "Database 'air_quality_analytics' not initialized yet"
        fi
    else
        print_error "Cannot connect to Cassandra"
    fi
}

# Check Spark cluster
check_spark() {
    print_header "Spark Cluster Status"
    
    if curl -s http://localhost:7077 &> /dev/null; then
        print_status "Spark Master is accessible"
        
        if curl -s http://localhost:8080 &> /dev/null; then
            print_status "Spark Master Web UI is running"
        else
            print_warning "Spark Master Web UI unavailable"
        fi
        
        # Check worker nodes
        if curl -s http://localhost:8081 &> /dev/null; then
            print_status "Spark Worker 1 is accessible"
        fi
        
        if curl -s http://localhost:8082 &> /dev/null; then
            print_status "Spark Worker 2 is accessible"
        fi
    else
        print_error "Cannot connect to Spark Master"
    fi
}

# Check Producer status
check_producer() {
    print_header "Producer Status"
    
    if docker exec producer pgrep -f "python producer.py" &> /dev/null; then
        print_status "Producer is running"
        
        last_lines=$(docker logs --tail 5 producer 2>/dev/null | grep -i "published\|fetching" | tail -2)
        if [ -n "$last_lines" ]; then
            echo "  Recent activity:"
            echo "$last_lines" | sed 's/^/    /'
        fi
    else
        print_error "Producer is not running"
        print_warning "View logs with: docker logs producer"
    fi
}

# Check Consumer status
check_consumer() {
    print_header "Consumer Status"
    
    if docker exec consumer pgrep -f "python consumer.py" &> /dev/null; then
        print_status "Consumer is running"
        
        last_lines=$(docker logs --tail 5 consumer 2>/dev/null | grep -i "streaming\|error" | tail -2)
        if [ -n "$last_lines" ]; then
            echo "  Recent activity:"
            echo "$last_lines" | sed 's/^/    /'
        fi
    else
        print_error "Consumer is not running"
        print_warning "View logs with: docker logs consumer"
    fi
}

# Check Dashboard status
check_dashboard() {
    print_header "Dashboard Status"
    
    if curl -s http://localhost:8050 &> /dev/null; then
        print_status "Dashboard is running at http://localhost:8050"
    else
        print_error "Dashboard is not accessible"
        print_warning "View logs with: docker logs dashboard"
    fi
}

# System resources
check_resources() {
    print_header "System Resources"
    
    # Total memory used by containers
    total_memory=$(docker stats --no-stream --format "{{.MemUsage}}" 2>/dev/null | \
                   grep -oP '\d+' | awk '{sum+=$1} END {print sum "M"}' || echo "N/A")
    
    echo "  Total memory used by containers: $total_memory"
    
    # CPU usage
    echo "  Docker resource usage:"
    docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}" 2>/dev/null | \
        head -10 | sed 's/^/    /'
}

# Quick health summary
quick_health() {
    print_header "Quick Health Summary"
    
    healthy=0
    total=0
    
    services=("zookeeper" "kafka" "cassandra" "spark-master" "producer" "consumer" "dashboard")
    
    for service in "${services[@]}"; do
        total=$((total + 1))
        if docker ps --filter "name=$service" --filter "status=running" | grep -q "$service"; then
            healthy=$((healthy + 1))
        fi
    done
    
    echo "  Services running: $healthy/$total"
    
    if [ $healthy -eq $total ]; then
        print_status "All services are healthy"
    elif [ $healthy -ge 5 ]; then
        print_warning "Most services are running"
    else
        print_error "Several services are down"
    fi
}

# Main menu
if [ $# -eq 0 ]; then
    # Run all checks
    check_containers
    echo ""
    
    if docker ps --filter "name=zookeeper" --filter "status=running" | grep -q "zookeeper"; then
        check_kafka
        echo ""
    fi
    
    if docker ps --filter "name=cassandra" --filter "status=running" | grep -q "cassandra"; then
        check_cassandra
        echo ""
    fi
    
    if docker ps --filter "name=spark-master" --filter "status=running" | grep -q "spark-master"; then
        check_spark
        echo ""
    fi
    
    if docker ps --filter "name=producer" --filter "status=running" | grep -q "producer"; then
        check_producer
        echo ""
    fi
    
    if docker ps --filter "name=consumer" --filter "status=running" | grep -q "consumer"; then
        check_consumer
        echo ""
    fi
    
    check_dashboard
    echo ""
    
    check_resources
    echo ""
    
    quick_health
else
    case $1 in
        containers)
            check_containers
            ;;
        kafka)
            check_kafka
            ;;
        cassandra)
            check_cassandra
            ;;
        spark)
            check_spark
            ;;
        producer)
            check_producer
            ;;
        consumer)
            check_consumer
            ;;
        dashboard)
            check_dashboard
            ;;
        resources)
            check_resources
            ;;
        *)
            echo "Usage: $0 [option]"
            echo ""
            echo "Options:"
            echo "  (none)      Run all health checks"
            echo "  containers  Check container status"
            echo "  kafka       Check Kafka status"
            echo "  cassandra   Check Cassandra status"
            echo "  spark       Check Spark cluster"
            echo "  producer    Check producer status"
            echo "  consumer    Check consumer status"
            echo "  dashboard   Check dashboard status"
            echo "  resources   Check system resources"
            exit 1
            ;;
    esac
fi

echo ""
echo -e "${BLUE}Monitoring complete!${NC}"
