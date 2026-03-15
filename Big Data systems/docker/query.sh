#!/bin/bash
# Air Quality Analytics - Common Cassandra Queries

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

print_header() {
    echo -e "${BLUE}$1${NC}"
}

# Execute CQL query
run_query() {
    local query=$1
    local description=$2
    
    print_header "Query: $description"
    echo "CQL: $query"
    echo ""
    
    docker exec cassandra cqlsh << EOF
USE air_quality_analytics;
$query
EOF
    
    echo ""
}

case ${1:-help} in
    
    latest-measurements)
        run_query "SELECT location_name, parameter, value, aqi_category, measurement_utc FROM raw_measurements LIMIT 10;" \
                  "Latest 10 measurements"
        ;;
    
    unhealthy-readings)
        run_query "SELECT country, city, parameter, value, aqi_category, measurement_utc FROM unhealthy_readings WHERE measurement_date = CAST(NOW() AS DATE) LIMIT 20;" \
                  "Unhealthy readings today"
        ;;
    
    hazardous-alerts)
        run_query "SELECT location_name, country, city, parameter, value, measurement_utc FROM unhealthy_readings WHERE measurement_date = CAST(NOW() AS DATE) AND severity_level = 'Critical' ALLOW FILTERING;" \
                  "Critical/Hazardous readings today"
        ;;
    
    top-polluted-locations)
        run_query "SELECT country, city, location_name, avg_value, measurement_date FROM measurements_by_location WHERE measurement_date = CAST(NOW() AS DATE) ORDER BY avg_value DESC LIMIT 20 ALLOW FILTERING;" \
                  "Top 20 most polluted locations today"
        ;;
    
    pm25-spike)
        run_query "SELECT country, city, avg_value, measurement_hour FROM parameter_analysis WHERE parameter = 'pm25' AND measurement_date = CAST(NOW() AS DATE) ORDER BY avg_value DESC LIMIT 15 ALLOW FILTERING;" \
                  "PM2.5 spikes today"
        ;;
    
    no2-spike)
        run_query "SELECT country, city, avg_value, measurement_hour FROM parameter_analysis WHERE parameter = 'no2' AND measurement_date = CAST(NOW() AS DATE) ORDER BY avg_value DESC LIMIT 15 ALLOW FILTERING;" \
                  "NO2 spikes today"
        ;;
    
    o3-spike)
        run_query "SELECT country, city, avg_value, measurement_hour FROM parameter_analysis WHERE parameter = 'o3' AND measurement_date = CAST(NOW() AS DATE) ORDER BY avg_value DESC LIMIT 15 ALLOW FILTERING;" \
                  "O3 spikes today"
        ;;
    
    active-countries)
        run_query "SELECT DISTINCT country FROM location_insights LIMIT 50 ALLOW FILTERING;" \
                  "Active reporting countries"
        ;;
    
    active-cities)
        run_query "SELECT country, city, COUNT(DISTINCT location_id) as sensor_count FROM location_insights GROUP BY country, city LIMIT 50 ALLOW FILTERING;" \
                  "Active cities and sensor count"
        ;;
    
    aqi-distribution)
        run_query "SELECT aqi_category, COUNT(*) as count FROM unhealthy_readings WHERE measurement_date = CAST(NOW() AS DATE) GROUP BY aqi_category ALLOW FILTERING;" \
                  "AQI category distribution today"
        ;;
    
    parameter-stats)
        run_query "SELECT parameter, avg_value, min_value, max_value FROM parameter_analysis WHERE measurement_date = CAST(NOW() AS DATE) GROUP BY parameter LIMIT 20 ALLOW FILTERING;" \
                  "Parameter statistics today"
        ;;
    
    hourly-trends)
        run_query "SELECT parameter, measurement_hour, avg_value FROM parameter_analysis WHERE measurement_date = CAST(NOW() AS DATE) AND parameter = 'pm25' ORDER BY measurement_hour DESC LIMIT 25 ALLOW FILTERING;" \
                  "Hourly PM2.5 trends today"
        ;;
    
    record-count)
        print_header "Record counts by table"
        
        echo "USE air_quality_analytics;" > /tmp/cql_commands.cql
        echo "SELECT COUNT(*) FROM raw_measurements;" >> /tmp/cql_commands.cql
        echo "SELECT COUNT(*) FROM measurements_by_location;" >> /tmp/cql_commands.cql
        echo "SELECT COUNT(*) FROM parameter_analysis;" >> /tmp/cql_commands.cql
        echo "SELECT COUNT(*) FROM unhealthy_readings;" >> /tmp/cql_commands.cql
        
        docker exec cassandra bash -c 'cqlsh << '\''EOF'\''
USE air_quality_analytics;
DESCRIBE TABLES;
EOF' 2>/dev/null || echo "Tables available"
        
        echo ""
        echo "  Raw Measurements:"
        docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT COUNT(*) as count FROM raw_measurements LIMIT 1;"
        
        echo ""
        echo "  Location Aggregates:"
        docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT COUNT(*) as count FROM measurements_by_location LIMIT 1;"
        
        echo ""
        echo "  Parameter Analysis:"
        docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT COUNT(*) as count FROM parameter_analysis LIMIT 1;"
        
        echo ""
        echo "  Unhealthy Readings:"
        docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT COUNT(*) as count FROM unhealthy_readings LIMIT 1;"
        
        echo ""
        ;;
    
    schema)
        print_header "Database Schema"
        docker exec cassandra cqlsh -e "USE air_quality_analytics; DESCRIBE TABLES;"
        echo ""
        docker exec cassandra cqlsh -e "USE air_quality_analytics; DESCRIBE TABLE raw_measurements;"
        echo ""
        ;;
    
    shell)
        print_header "Opening Cassandra Shell"
        docker exec -it cassandra cqlsh
        ;;
    
    *)
        echo "Air Quality Analytics - Cassandra Query Helper"
        echo ""
        echo "Usage: $0 <query>"
        echo ""
        echo "Available queries:"
        echo "  latest-measurements      Show latest 10 measurements"
        echo "  unhealthy-readings       Show unhealthy readings today"
        echo "  hazardous-alerts         Show critical/hazardous readings"
        echo "  top-polluted-locations   Show most polluted locations"
        echo "  pm25-spike               Show PM2.5 spikes"
        echo "  no2-spike                Show NO2 spikes"
        echo "  o3-spike                 Show O3 spikes"
        echo "  active-countries         Show countries reporting data"
        echo "  active-cities            Show cities and sensor counts"
        echo "  aqi-distribution         Show AQI category distribution"
        echo "  parameter-stats          Show parameter statistics"
        echo "  hourly-trends            Show hourly PM2.5 trends"
        echo "  record-count             Show record counts by table"
        echo "  schema                   Show database schema"
        echo "  shell                    Open interactive Cassandra shell"
        echo ""
        exit 1
        ;;
esac
