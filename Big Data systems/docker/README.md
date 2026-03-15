# Real-Time Air Quality Analytics Pipeline

A real-time data engineering pipeline that ingests air quality measurements from the **OpenAQ v3 API**, streams them through **Apache Kafka**, processes with **Apache Spark Structured Streaming**, stores in **Apache Cassandra**, and visualizes via a **Plotly/Dash** dashboard.

## Architecture

```
OpenAQ v3 API  →  Producer (Python)  →  Kafka  →  Consumer (PySpark)  →  Cassandra  →  Dashboard (Dash)
```

| Component | Technology | Description |
|-----------|-----------|-------------|
| Data Source | OpenAQ v3 REST API | Real-time air quality measurements (PM2.5, PM10, NO2, O3, SO2, CO) |
| Ingestion | Python + kafka-python | Fetches data from API, publishes to Kafka topic |
| Message Broker | Apache Kafka 7.5.0 | Buffers and distributes measurement events |
| Stream Processing | PySpark Structured Streaming | Windowed aggregations, AQI classification, unhealthy alerts |
| Storage | Apache Cassandra 4.1 | Time-series storage with 5 denormalized tables |
| Visualization | Plotly / Dash | Real-time dashboard on `localhost:8050` |

> **Note:** Infrastructure services (Kafka, Cassandra, Spark, Zookeeper) run in Docker containers. Python applications (producer, consumer, dashboard) run locally.

## Prerequisites

- **Docker & Docker Compose** — for infrastructure services
- **Python 3.9+** — for running the applications
- **Java 17** — required by PySpark (Java 18+ is incompatible)
- **Homebrew** (macOS) — for installing Java 17

## Step-by-Step Setup & Run Instructions

### Step 1: Install Java 17

PySpark 3.4.1 requires Java 17 (Java 18+ breaks `Subject.getSubject`).

```bash
brew install openjdk@17
```

Set `JAVA_HOME` for the current session:

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
```

To make it permanent, add to `~/.zshrc`:

```bash
echo 'export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home' >> ~/.zshrc
source ~/.zshrc
```

Verify:

```bash
java -version
# Should show: openjdk version "17.x.x"
```

### Step 2: Install Python Dependencies

```bash
cd docker/
pip3 install -r requirements.txt
```

### Step 3: Start Infrastructure Services

```bash
cd docker/
docker compose -f docker-compose-infrastructure.yml up -d
```

This starts:
- **Zookeeper** on port `2181`
- **Kafka** on port `9092`
- **Kafka UI** on port `8089` (web: http://localhost:8089)
- **Cassandra** on port `9042`
- **Spark Master** on port `7077` (web: http://localhost:8080)
- **Spark Workers** on ports `8081`, `8082`

### Step 4: Wait for Services to Become Healthy

```bash
docker compose -f docker-compose-infrastructure.yml ps
```

Wait until `kafka`, `cassandra`, and `zookeeper` show `(healthy)` status. Cassandra may take 1-2 minutes.

### Step 5: Initialize Cassandra Schema

```bash
docker exec -i cassandra cqlsh < cassandra/init.cql
```

Verify tables were created:

```bash
docker exec cassandra cqlsh -e "USE air_quality_analytics; DESCRIBE TABLES;"
```

Expected output: `raw_measurements`, `measurements_by_location`, `parameter_analysis`, `unhealthy_readings`, `location_insights`

### Step 6: Run the Producer

Open a new terminal:

```bash
cd docker/
python3 producer.py
```

The producer will:
1. Connect to Kafka on `localhost:9092`
2. Fetch measurements from OpenAQ v3 API for 6 pollutants (PM2.5, PM10, NO2, O3, SO2, CO)
3. Enrich with location name, city, and country from `/v3/locations/{id}`
4. Classify AQI category (Good → Hazardous)
5. Publish to Kafka topic `air-quality-measurements`
6. Repeat every 60 seconds

Expected output:
```
Kafka producer initialized successfully
Successfully fetched 600 total measurements from OpenAQ
Successfully published 600/600 measurements
```

### Step 7: Run the Consumer (Spark Streaming)

Open a new terminal:

```bash
cd docker/
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
python3 consumer.py
```

The consumer will:
1. Create a local Spark session
2. Download Kafka + Cassandra connector JARs (first run only)
3. Read from Kafka topic via Structured Streaming
4. Write raw measurements to `raw_measurements` table
5. Compute hourly aggregates → `measurements_by_location`
6. Analyze by parameter → `parameter_analysis`
7. Flag unhealthy readings → `unhealthy_readings`

Expected output:
```
Spark session initialized
Started streaming write to raw_measurements
Started streaming write to measurements_by_location
Started streaming write to parameter_analysis
Started streaming write to unhealthy_readings
Streaming queries started, waiting for termination...
```

### Step 8: Run the Dashboard

Open a new terminal:

```bash
cd docker/
python3 dashboard.py
```

Open http://localhost:8050 in your browser.

The dashboard displays:
- Active reporting countries count
- Unhealthy readings count (last 7 days)
- Critical alerts (Hazardous + Very Unhealthy)
- Unhealthy readings distribution pie chart
- Parameter distribution bar chart
- Top 15 most affected locations
- Global monitoring station map

### Step 9: Verify Data in Cassandra (optional)

```bash
docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT COUNT(*) FROM raw_measurements;"
docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT * FROM raw_measurements LIMIT 5;"
docker exec cassandra cqlsh -e "USE air_quality_analytics; SELECT * FROM unhealthy_readings LIMIT 5;"
```

## Stopping the Pipeline

1. Stop the producer: `Ctrl+C` in the producer terminal
2. Stop the consumer: `Ctrl+C` in the consumer terminal
3. Stop the dashboard: `Ctrl+C` in the dashboard terminal
4. Stop infrastructure:

```bash
docker compose -f docker-compose-infrastructure.yml down
```

To also remove volumes (deletes all stored data):

```bash
docker compose -f docker-compose-infrastructure.yml down -v
```

## Project Structure

```
docker/
├── cassandra/
│   └── init.cql                         # Cassandra schema (5 tables)
├── config.py                            # Centralized configuration
├── consumer.py                          # Spark Structured Streaming consumer
├── dashboard.py                         # Plotly/Dash visualization
├── docker-compose-infrastructure.yml    # Docker services definition
├── Dockerfile                           # (optional) Custom Docker image
├── manage.sh                            # Infrastructure management script
├── monitor.sh                           # Monitoring utilities
├── producer.py                          # OpenAQ API data producer
├── query.sh                             # Cassandra query utilities
├── requirements.txt                     # Python dependencies
└── README.md                            # This file
```

## Kafka Topic

| Topic | Partitions | Purpose |
|-------|-----------|---------|
| `air-quality-measurements` | Auto-created | All ingested air quality records |

## Cassandra Tables

| Table | Partition Key | Purpose |
|-------|--------------|---------|
| `raw_measurements` | `(location_id, measurement_date)` | All raw measurements |
| `measurements_by_location` | `(country, city)` | Hourly aggregates by location |
| `parameter_analysis` | `(parameter, measurement_date)` | Global pollutant analysis |
| `unhealthy_readings` | `(measurement_date, aqi_category)` | Alerts for unhealthy AQI |
| `location_insights` | `(country, city)` | Station metadata and status |

## Troubleshooting

| Issue | Solution |
|-------|---------|
| `getSubject is not supported` | Set `JAVA_HOME` to Java 17: `export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home` |
| `DNS lookup failed for kafka:9092` | Kafka listener config issue — ensure `docker-compose-infrastructure.yml` maps port `9092:29092` with `PLAINTEXT_HOST://localhost:9092` |
| `NoBrokersAvailable` | Wait for Kafka to become healthy: `docker compose -f docker-compose-infrastructure.yml ps` |
| `Cassandra connection refused` | Wait for Cassandra health check to pass (~60s after start) |
| Spark jars download slow | First run downloads ~75MB of JARs; subsequent runs use cache in `~/.ivy2/` |
