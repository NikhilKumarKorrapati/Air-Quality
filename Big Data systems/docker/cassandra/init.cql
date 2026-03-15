-- Create keyspace for air quality analytics
CREATE KEYSPACE IF NOT EXISTS air_quality_analytics
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE air_quality_analytics;

-- Raw measurements from OpenAQ API
CREATE TABLE IF NOT EXISTS raw_measurements (
    measurement_id UUID,
    location_id TEXT,
    location_name TEXT,
    measurement_utc TIMESTAMP,
    measurement_date DATE,
    parameter TEXT,
    value DOUBLE,
    unit TEXT,
    aqi_category TEXT,
    city TEXT,
    country TEXT,
    latitude DOUBLE,
    longitude DOUBLE,
    sensor_type TEXT,
    ingestion_timestamp TIMESTAMP,
    PRIMARY KEY ((location_id, measurement_date), measurement_utc, parameter, measurement_id)
) WITH CLUSTERING ORDER BY (measurement_utc DESC)
    AND default_time_to_live = 7776000;

-- Aggregated measurements by location and parameter
CREATE TABLE IF NOT EXISTS measurements_by_location (
    country TEXT,
    city TEXT,
    location_id TEXT,
    location_name TEXT,
    measurement_date DATE,
    parameter TEXT,
    avg_value DOUBLE,
    min_value DOUBLE,
    max_value DOUBLE,
    measurement_count BIGINT,
    last_updated TIMESTAMP,
    PRIMARY KEY ((country, city), location_id, measurement_date, parameter)
) WITH CLUSTERING ORDER BY (location_id DESC, measurement_date DESC)
    AND default_time_to_live = 7776000;

-- Global parameter analysis
CREATE TABLE IF NOT EXISTS parameter_analysis (
    parameter TEXT,
    measurement_date DATE,
    country TEXT,
    aqi_category TEXT,
    measurement_count BIGINT,
    avg_value DOUBLE,
    measurement_hour INT,
    PRIMARY KEY ((parameter, measurement_date), country, aqi_category, measurement_hour)
) WITH CLUSTERING ORDER BY (country DESC, aqi_category ASC)
    AND default_time_to_live = 7776000;

-- Unhealthy readings alert log
CREATE TABLE IF NOT EXISTS unhealthy_readings (
    measurement_date DATE,
    measurement_utc TIMESTAMP,
    location_id TEXT,
    location_name TEXT,
    country TEXT,
    city TEXT,
    parameter TEXT,
    value DOUBLE,
    aqi_category TEXT,
    latitude DOUBLE,
    longitude DOUBLE,
    severity_level TEXT,
    PRIMARY KEY ((measurement_date, aqi_category), measurement_utc, location_id)
) WITH CLUSTERING ORDER BY (measurement_utc DESC, location_id ASC)
    AND default_time_to_live = 2592000;

-- Location insights
CREATE TABLE IF NOT EXISTS location_insights (
    country TEXT,
    city TEXT,
    location_id TEXT,
    location_name TEXT,
    latitude DOUBLE,
    longitude DOUBLE,
    parameters_monitored LIST<TEXT>,
    active_sensors INT,
    last_measurement_time TIMESTAMP,
    status TEXT,
    PRIMARY KEY ((country, city), location_id)
) WITH default_time_to_live = 7776000;
