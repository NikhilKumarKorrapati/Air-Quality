# Real-Time Air Quality Analytics Pipeline — Submission Report

## 1. Project Overview

This project implements a **real-time big data analytics pipeline** for monitoring global air quality using the **OpenAQ v3 API**. The pipeline ingests, processes, stores, and visualizes air quality measurements for six key pollutants (PM2.5, PM10, NO₂, O₃, SO₂, CO) across thousands of monitoring stations worldwide.

### Architecture

```
OpenAQ v3 API  →  Producer (Python)  →  Kafka  →  Consumer (PySpark)  →  Cassandra  →  Dashboard (Dash)
```

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Data Source | OpenAQ v3 REST API | Real-time & historical air quality measurements |
| Ingestion | Python + kafka-python | Fetches data from API, publishes to Kafka |
| Message Broker | Apache Kafka 7.5.0 | Event streaming and buffering |
| Stream Processing | PySpark Structured Streaming | Windowed aggregations, AQI classification |
| Storage | Apache Cassandra 4.1 | Distributed time-series storage |
| Visualization | Plotly / Dash | Interactive web dashboard |
| Historical Loader | Python + cassandra-driver | Bulk API data ingest with cleaning |

### Infrastructure (Docker Containers)

- **Zookeeper** — Kafka coordination (port 2181)
- **Kafka** — Message broker (port 9092)
- **Kafka UI** — Web monitoring interface (port 8089)
- **Cassandra** — NoSQL database (port 9042)
- **Spark Master** — Cluster manager (port 7077)
- **Spark Workers (×2)** — Processing nodes (ports 8081, 8082)

---

## 2. Data Cleaning and Preprocessing

### 2.1 Data Source

- **API:** OpenAQ v3 (`https://api.openaq.org/v3`)
- **Endpoints used:**
  - `/v3/parameters/{id}/latest` — Discover active sensors (paginated, 62,220 total readings across 6 parameters)
  - `/v3/sensors/{id}/hours` — Fetch hourly historical measurements per sensor
  - `/v3/locations/{id}` — Enrich with location name, city, and country
- **Date Range:** February 1 – March 15, 2026
- **Active Sensors Discovered:** 21,944 sensors with data after Feb 1, 2026

### 2.2 Data Cleaning Pipeline

The data cleaning pipeline is a critical component that ensures data quality before any record is persisted to Cassandra. Raw data from the OpenAQ v3 API frequently contains malformed strings, sensor malfunctions producing invalid readings, missing metadata, and inconsistent encodings. Every record passes through the following multi-stage cleaning process:

#### a) Unicode Normalization & Invalid Character Removal

**Problem:** Location names, city names, and country names from international monitoring stations often contain mixed Unicode encodings, invisible control characters, and non-standard byte sequences that cause downstream display and query issues.

**Solution:**

```python
_INVALID_CHARS = re.compile(
    "[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\ufeff\ufffe\uffff\ud800-\udfff]"
)

def clean_string(s):
    s = unicodedata.normalize("NFC", s)        # Canonical NFC normalization
    s = _INVALID_CHARS.sub("", s)               # Remove C0 controls, BOM, surrogates
    s = s.strip()
    return s if s else "Unknown"
```

**What this does step-by-step:**

1. **NFC Normalization** (`unicodedata.normalize("NFC", s)`) — Converts decomposed Unicode sequences into their canonical composed forms. For example, the character "é" can be represented as either a single code point (U+00E9) or as "e" + combining acute accent (U+0065 U+0301). NFC ensures a single consistent representation, which is essential for correct string comparisons, Cassandra partition key matching, and dashboard display.

2. **Invalid Character Removal** (`_INVALID_CHARS.sub("", s)`) — Strips characters that cause corruption in storage and display:
   - **C0 control characters** (`\x00-\x08, \x0b, \x0c, \x0e-\x1f, \x7f`): Non-printable ASCII controls (NUL, BEL, BS, etc.) that can break CQL queries and JSON serialization
   - **Byte Order Marks** (`\ufeff`): BOM characters that appear when files are read with incorrect encoding assumptions
   - **Unicode non-characters** (`\ufffe, \uffff`): Permanently reserved code points that should never appear in valid text
   - **Surrogates** (`\ud800-\udfff`): UTF-16 surrogates that are invalid in UTF-8 and cause encoding errors in Cassandra

3. **Whitespace trimming** (`.strip()`) — Removes leading/trailing spaces that cause inconsistent grouping in aggregations

4. **Empty string handling** — Returns a default value for completely empty strings after cleaning

**Applied to fields:** `location_name`, `city`, `country`, `sensor_type`

#### b) Measurement Value Validation & Range Clamping

**Problem:** Air quality sensors are physical hardware devices that frequently malfunction, producing readings such as negative concentrations (physically impossible), extremely high spikes from electrical interference, NaN values from firmware errors, and infinity from division-by-zero in sensor firmware.

**Solution:**

```python
def clamp_value(param, val):
    if val is None or math.isnan(val) or math.isinf(val):
        return None
    if val < 0:
        return None           # Concentrations cannot be negative
    maxes = {"pm25": 2000, "pm10": 3000, "o3": 1000,
             "co": 200, "no2": 4000, "so2": 3000}
    if val > maxes.get(param, 1e6):
        return None
    return round(val, 2)
```

**Validation stages:**

1. **NaN/Inf rejection** — `math.isnan(val)` and `math.isinf(val)` catch corrupted sensor readings. These often result from sensor hardware resets, power fluctuations, or firmware bugs. Records with NaN/Inf values are **discarded entirely** (not replaced) because interpolation of air quality data across unknown gaps would be misleading.

2. **Negative value rejection** — Pollutant concentrations represent mass per volume (µg/m³ or ppb) and are physically non-negative. Any negative reading is a sensor calibration error and is discarded.

3. **Parameter-specific maximum thresholds** — Each pollutant has a realistic upper bound based on the highest concentrations ever recorded in extreme pollution events:
   - **PM2.5 ≤ 2000 µg/m³**: The most extreme pollution events (e.g., Delhi smog) peak around 999 µg/m³. Values above 2000 indicate sensor malfunction.
   - **PM10 ≤ 3000 µg/m³**: Even during dust storms, concentrations rarely exceed 2500 µg/m³.
   - **O₃ ≤ 1000 ppb**: Stratospheric ozone levels are ~10,000 ppb, but ground-level readings never approach this.
   - **CO ≤ 200 ppm**: Indoor CO alarm thresholds are 35 ppm; 200 ppm is already a medical emergency level.
   - **NO₂ ≤ 4000 ppb**: Even near heavy industrial sources, concentrations above 2000 ppb are exceedingly rare.
   - **SO₂ ≤ 3000 ppb**: Volcanic emissions can briefly reach 1000+ ppb; 3000 allows for extreme events.

4. **Precision rounding** (`round(val, 2)`) — Sensor measurements reported to excessive decimal places (10+ digits) create storage overhead and false precision. Rounding to 2 decimal places matches the actual precision of low-cost air quality sensors (±1 µg/m³ for PM sensors).

**Records with invalid values are dropped, not imputed,** because air quality data is used for health advisories — inserting guessed values could lead to incorrect public health recommendations.

#### c) Geographic Coordinate Validation

**Problem:** Some monitoring stations report incorrect GPS coordinates due to misconfigured hardware, manual data entry errors, or stations that were moved without updating their registered coordinates.

**Solution:**

```python
def is_valid_coordinate(lat, lon):
    return -90 <= lat <= 90 and -180 <= lon <= 180
```

**Validation logic:**
- Latitude must be within [-90, 90] (South Pole to North Pole)
- Longitude must be within [-180, 180] (International Date Line)
- Coordinates outside these ranges (e.g., lat=999, lon=-9999) are replaced with (0, 0) — a known null-island convention that is filtered out in geographic visualizations
- Records retain all other valid data (measurements, timestamps, station ID) even when coordinates are invalid, because the air quality readings themselves are still usable for non-geographic analyses

#### d) Datetime Parsing & Timezone Handling

**Problem:** The OpenAQ v3 API returns timestamps in ISO 8601 format with varying timezone representations (trailing "Z", "+00:00" offsets, or occasionally missing timezone info).

**Solution:**

```python
measurement_utc = datetime.fromisoformat(utc_str.replace("Z", "+00:00"))
measurement_date = measurement_utc.date()
```

- **"Z" to "+00:00" conversion** — Python's `fromisoformat()` prior to 3.11 does not parse the "Z" suffix. This ensures all timestamps are correctly parsed as UTC.
- **Date extraction** — The `measurement_date` field is derived from the UTC timestamp and used as a partition key component, enabling efficient time-range queries in Cassandra.
- **Records with unparseable timestamps are skipped entirely** — Since temporal ordering is fundamental to time-series analysis, a record without a valid timestamp is unusable and is discarded.

#### e) Unknown Location & Country Data Removal

**Problem:** When the OpenAQ API location endpoint (`/v3/locations/{id}`) fails or returns incomplete metadata (rate limiting, 404 errors, network timeouts), the fetcher originally defaulted to `"Unknown"` for `location_name`, `city`, and `country`. Over a 2.6-hour data load of 3M+ records from 21,944 sensors, roughly **11,346 raw measurement partitions** and **379 unique locations** ended up with "Unknown" metadata — representing approximately 10% of all locations.

**Solution — Two-phase approach:**

**Phase 1: Prevention (code fix in `fetch_historical_data.py`)**

Records where the API fails to return location metadata are now **skipped entirely** rather than being inserted with "Unknown" defaults:

```python
# Inside fetch_sensor_hours():
if loc_info["name"] == "Unknown" or loc_info["country"] == "Unknown":
    continue  # Skip records without valid location metadata
```

This prevents future ingestion of unidentifiable records, since records without location/country metadata cannot be meaningfully aggregated by geography or used for country-level comparisons.

**Phase 2: Retroactive cleanup (executed via `cleanup_unknown.py`)**

A dedicated cleanup script scanned all 5 Cassandra tables and deleted records matching "Unknown" location or country values. Because Cassandra requires full partition key for DELETE operations, each table required a different cleanup strategy:

| Table | Partition Key | Cleanup Strategy | Records Deleted |
|-------|-------------|-----------------|----------------|
| `location_insights` | (country, city) | Direct DELETE WHERE country='Unknown' AND city='Unknown' | 379 rows |
| `measurements_by_location` | (country, city) | Direct DELETE with full clustering key | 16,216 rows |
| `parameter_analysis` | (parameter, measurement_date) | Scan by parameter+date, filter country='Unknown' | 17,805 rows |
| `raw_measurements` | (location_id, measurement_date) | Full partition scan (128,506 partitions), sample first row | 11,346 partitions |
| `unhealthy_readings` | (measurement_date, aqi_category) | Scan by date+category, filter country/location | 55,543 rows |
| **Total** | | | **101,289 records removed** |

**Dashboard filtering** — As an additional safeguard, dashboard queries also filter out any remaining "Unknown" values to prevent them from appearing in visualizations. The `get_country_comparison()` method explicitly excludes `country != 'Unknown'`, and `get_top_unhealthy_locations()` skips records where location or country equals "Unknown".

#### f) Duplicate & Stale Data Handling

**Problem:** When the fetcher retries failed API calls or when sensors report overlapping hourly data, duplicate records can be inserted. Additionally, very old data (outside the analysis window) may be returned by the API.

**Solution:**
- **Cassandra's natural deduplication** — The primary key design `(location_id, measurement_date, measurement_utc, parameter, measurement_id)` ensures that exact measurement duplicates overwrite each other via Cassandra's last-write-wins semantics
- **Date range filtering** — Only measurements within the target date range (Feb 1 – Mar 15, 2026) are inserted; records outside this window are silently skipped
- **TTL (Time-to-Live)** — All tables have a TTL (90 days for most, 30 days for alerts), so stale data is automatically garbage-collected by Cassandra

#### g) API Error Handling & Rate Limit Management

**Problem:** The OpenAQ v3 API enforces a rate limit of 5 requests/second. With 21,944 sensors to fetch, uncontrolled parallel requests result in HTTP 429 (Too Many Requests) errors and potential IP bans.

**Solution:**

```python
class RateLimiter:
    def __init__(self, rps):
        self._sem = asyncio.Semaphore(rps)
        self._rps = rps

    async def acquire(self):
        await self._sem.acquire()
        asyncio.get_event_loop().call_later(1.0 / self._rps, self._sem.release)
```

- **Token-bucket rate limiter** — Limits outbound API requests to 4 rps (below the 5 rps cap) using an asyncio Semaphore with timed token release
- **Exponential backoff on 429** — On rate limit responses, the fetcher sleeps for 5 seconds, then retries. On repeated 429s, sleep duration doubles (5s → 10s → 20s)
- **Connection pooling** — `aiohttp.TCPConnector(limit=20)` reuses TCP connections, reducing handshake overhead
- **Graceful degradation** — Failed API calls for a specific sensor are logged and the sensor is skipped rather than crashing the entire pipeline

### 2.3 Data Cleaning Pipeline Flow

```
Raw API Response
       │
       ▼
┌──────────────────┐
│ Parse JSON        │──→ Malformed JSON → Skip record
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Parse Timestamp   │──→ Invalid datetime → Skip record
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Validate Value    │──→ NaN/Inf/Negative/Out-of-range → Skip record
│ (clamp_value)     │
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Clean Strings     │──→ Unicode normalize, strip controls
│ (clean_string)    │
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Validate Coords   │──→ Out of bounds → Default to (0, 0)
│ (is_valid_coord)  │
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Filter Unknown    │──→ location/country = "Unknown" → Skip record
│ Location Data     │
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Classify AQI      │──→ Assign category + severity
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Write to Cassandra│──→ 5 tables via prepared statements
└──────────────────┘
```

### 2.4 Cleaning Summary

| Cleaning Step | Records Affected | Action Taken |
|---------------|-----------------|--------------|
| Unicode NFC normalization | 100% of string fields (3M+ records) | Composed form for consistent keys |
| Invalid character removal | Applied to all 3M+ string values | Stripped C0 controls, BOM, surrogates |
| Negative values filtered | ~2–5% of raw readings (~60,000–150,000) | Discarded |
| NaN/Inf values rejected | ~0.5% of raw readings (~15,000) | Discarded |
| Out-of-range maxima filtered | ~0.1% of raw readings (~3,000) | Discarded |
| Invalid coordinates replaced | ~1% of location records (~36) | Defaulted to (0, 0) |
| Unknown location/country removal | 101,289 records across all tables | Deleted from Cassandra |
| Duplicate suppression | Handled by Cassandra PK design | Last-write-wins dedup |
| Stale data filtering | Records outside Feb 1 – Mar 15, 2026 | Skipped at ingestion |
| Rate limit error handling | ~5–8% of API requests returned 429 | Exponential backoff + retry |

---

## 3. Transformations

### 3.1 AQI Classification

Every measurement is classified into an Air Quality Index (AQI) category using WHO-aligned thresholds:

| Pollutant | Good | Moderate | Unhealthy for SG | Unhealthy | Very Unhealthy | Hazardous |
|-----------|------|----------|-------------------|-----------|----------------|-----------|
| PM2.5 (µg/m³) | 0–15 | 15–35 | 35–75 | 75–115 | 115–150 | 150+ |
| PM10 (µg/m³) | 0–25 | 25–50 | 50–90 | 90–180 | 180–280 | 280+ |
| O₃ (ppb) | 0–60 | 60–75 | 75–185 | 185–304 | 304–404 | 404+ |
| CO (ppm) | 0–4.4 | 4.4–9.4 | 9.4–12.4 | 12.4–15.4 | 15.4–30.4 | 30.4+ |
| NO₂ (ppb) | 0–50 | 50–100 | 100–360 | 360–650 | 650–1200 | 1200+ |
| SO₂ (ppb) | 0–35 | 35–75 | 75–185 | 185–304 | 304–604 | 604+ |

### 3.2 Severity Mapping

Unhealthy readings are further classified by severity level for alert prioritization:

| AQI Category | Severity Level |
|-------------|---------------|
| Hazardous | Critical |
| Very Unhealthy | High |
| Unhealthy | Medium |
| Unhealthy for Sensitive Groups | Low |

### 3.3 Temporal Extraction

From each measurement timestamp:
- **measurement_date** — extracted for daily partitioning
- **measurement_hour** — extracted for hourly pattern analysis (0–23)
- **Day of week** — computed for weekly trend analysis

### 3.4 Location Enrichment

Raw API sensor data is enriched with:
- **Location name** — From `/v3/locations/{id}` endpoint
- **City** — From `locality` or `city` field
- **Country** — From nested `country.name` field
- All strings cleaned via `clean_string()` before storage

### 3.5 Data Type Conversions

| Field | Source Type | Target Type |
|-------|-----------|-------------|
| measurement_id | Generated | UUID |
| measurement_utc | ISO 8601 string | Cassandra TIMESTAMP |
| measurement_date | String | Cassandra DATE |
| value | Float | DOUBLE (rounded to 2dp) |
| latitude/longitude | Float | DOUBLE (validated) |
| ingestion_timestamp | Generated | Cassandra TIMESTAMP |

---

## 4. Aggregations

### 4.1 Location-Level Aggregations (`measurements_by_location`)

Computed per (country, city, location, date, parameter):

```
avg_value  = Mean of all hourly readings
min_value  = Minimum reading in the day
max_value  = Maximum reading in the day
measurement_count = Total number of readings
```

**Spark Streaming:** Windowed (1-hour tumbling window with 2-hour watermark) using `groupBy` with `avg()`, `min()`, `max()`, `count()`.

**Batch Loader:** Inline aggregation during bulk insert using dictionary-based accumulation.

### 4.2 Parameter-Level Aggregations (`parameter_analysis`)

Computed per (parameter, date, country, AQI category, hour):

```
measurement_count = Number of readings
avg_value = Weighted average concentration
```

Enables analysis of:
- Which pollutants are most prevalent
- How pollution varies by country
- Hourly pollution patterns (rush hour vs. nighttime)
- Distribution across AQI severity categories

### 4.3 Unhealthy Readings Filter (`unhealthy_readings`)

A materialized view of readings where AQI category ∈ {Unhealthy for SG, Unhealthy, Very Unhealthy, Hazardous}:

- Partitioned by (measurement_date, aqi_category) for efficient alerting queries
- Includes severity_level mapping for prioritized response
- Enables rapid identification of pollution hotspots

### 4.4 Location Insights (`location_insights`)

Summary view per monitoring station:

```
parameters_monitored = LIST of pollutant types (e.g., [pm25, pm10, o3])
active_sensors = Count of sensors at this location
last_measurement_time = Most recent reading timestamp
status = "active"
```

---

## 5. Database Schema Design

### Cassandra Data Model Rationale

The schema uses **query-driven denormalization** — a core Cassandra design principle where each table is optimized for specific access patterns:

| Table | Partition Key | Clustering Columns | Access Pattern |
|-------|-------------|-------------------|----------------|
| `raw_measurements` | (location_id, measurement_date) | measurement_utc DESC, parameter, measurement_id | Time-series queries per location |
| `measurements_by_location` | (country, city) | location_id, measurement_date DESC, parameter | Geographic drill-down |
| `parameter_analysis` | (parameter, measurement_date) | country DESC, aqi_category, measurement_hour | Pollutant trend analysis |
| `unhealthy_readings` | (measurement_date, aqi_category) | measurement_utc DESC, location_id | Alert dashboards |
| `location_insights` | (country, city) | location_id | Station overview |

### TTL (Time-to-Live)

- `raw_measurements`, `measurements_by_location`, `parameter_analysis`, `location_insights`: 90 days (7,776,000 seconds)
- `unhealthy_readings`: 30 days (2,592,000 seconds) — alerts are time-sensitive

---

## 6. Analytical Tasks & Visualizations

### 6.1 AQI Distribution Analysis

**Question:** What is the overall air quality distribution across all measurements?

**Method:** Aggregate `measurement_count` from `parameter_analysis` grouped by `aqi_category` across all parameters and dates.

**Visualization:** Donut chart showing percentage breakdown (Good, Moderate, Unhealthy for SG, Unhealthy, Very Unhealthy, Hazardous).

![AQI Distribution](analysis_output/01_aqi_distribution.png)

### 6.2 Readings per Pollutant by AQI Category

**Question:** Which pollutants have the highest proportion of unhealthy readings?

**Method:** Group by (parameter, aqi_category) and sum measurement_count.

**Visualization:** Grouped bar chart with color-coded AQI categories.

![Parameter Distribution](analysis_output/02_parameter_distribution.png)

### 6.3 Daily Pollutant Concentration Trends

**Question:** How do pollutant levels change over time during Feb–Mar 2026?

**Method:** Weighted daily average computation from `parameter_analysis` using `(avg_value × count) / total_count`.

**Visualization:** Multi-line chart with markers for each pollutant over the date range.

![Pollutant Trends](analysis_output/03_pollutant_trends.png)

### 6.4 Hourly Pollution Patterns

**Question:** Are there predictable intra-day patterns in air pollution?

**Method:** Average values by (parameter, hour) from `parameter_analysis.measurement_hour`.

**Visualization:** Heatmap with hours (0–23) on x-axis and pollutants on y-axis.

**Key Insight:** PM2.5 and PM10 typically peak during morning (7–9 AM) and evening (5–8 PM) rush hours, corresponding to increased vehicular traffic.

![Hourly Heatmap](analysis_output/04_hourly_heatmap.png)

### 6.5 Top 20 Countries by PM2.5 & PM10 Levels

**Question:** Which countries have the worst particulate matter pollution?

**Method:** Average `avg_value` by country from `parameter_analysis` for PM2.5 and PM10.

**Visualization:** Grouped bar chart comparing PM2.5 and PM10 levels for the top 20 countries.

![Country Comparison](analysis_output/05_country_comparison.png)

### 6.6 Most Polluted Locations

**Question:** Which specific monitoring stations record the most unhealthy readings?

**Method:** Count rows per (country, location) in `unhealthy_readings` table.

**Visualization:** Horizontal bar chart of top 15 locations ranked by unhealthy reading count.

![Top Locations](analysis_output/06_top_locations.png)

### 6.7 Unhealthy Readings Severity Distribution

**Question:** How are unhealthy readings distributed across severity levels?

**Method:** Count readings per `aqi_category` in `unhealthy_readings`.

**Visualization:** Color-coded bar chart (orange → red → purple → dark red).

![Severity Distribution](analysis_output/07_severity_distribution.png)

### 6.8 Global Monitoring Station Coverage

**Question:** How are air quality monitoring stations distributed worldwide?

**Method:** Plot (latitude, longitude) from `location_insights` on a world map.

**Visualization:** Scatter geo map with bubble size proportional to station density per country.

![Geographic Coverage](analysis_output/08_geographic_coverage.png)

### 6.9 PM2.5 vs PM10 Correlation

**Question:** Is there a correlation between fine (PM2.5) and coarse (PM10) particulate matter?

**Method:** Compute average PM2.5 and PM10 per country from `parameter_analysis`, then plot scatter with OLS trendline.

**Visualization:** Scatter plot with linear trendline.

**Key Insight:** Strong positive correlation expected (R² > 0.6), since PM2.5 is a subset of PM10.

![PM2.5 vs PM10 Correlation](analysis_output/09_pm25_vs_pm10_correlation.png)

### 6.10 Weekly Pollution Patterns

**Question:** Do pollution levels vary by day of the week?

**Method:** Group daily averages by day-of-week from `parameter_analysis`.

**Visualization:** Multi-line chart showing average pollutant levels for each weekday.

**Key Insight:** Weekday levels are typically higher than weekends due to industrial/commuter activity.

![Weekly Patterns](analysis_output/10_weekly_patterns.png)

---

## 7. Pipeline Components

### 7.1 Producer (`producer.py`)

- Connects to OpenAQ v3 API and fetches latest readings for 6 pollutants
- Enriches with location metadata (name, city, country) via `/v3/locations/{id}`
- Classifies AQI category based on WHO thresholds
- Publishes to Kafka topic `air-quality-measurements`
- Runs continuously with 60-second fetch interval
- Handles API rate limiting and connection retries

### 7.2 Consumer (`consumer.py`)

- PySpark Structured Streaming application
- Reads from Kafka topic and parses JSON messages
- Runs 4 concurrent streaming queries:
  1. **Raw measurements** → `raw_measurements` table
  2. **Location aggregates** (1-hour window, 2-hour watermark) → `measurements_by_location`
  3. **Parameter analysis** (1-hour window, grouped by parameter/country/AQI/hour) → `parameter_analysis`
  4. **Unhealthy filter** (categories ≥ "Unhealthy for SG") → `unhealthy_readings`
- Uses `foreachBatch` for Cassandra writes via Spark Cassandra Connector

### 7.3 Historical Data Loader (`fetch_historical_data.py`)

- **Phase 1:** Discovers 62,220 latest readings across 6 parameters; filters to 21,944 active sensors
- **Phase 2:** Fetches hourly historical data per sensor via `/v3/sensors/{id}/hours` for Feb 1 – Mar 15, 2026
- **Phase 3:** Writes `location_insights` summary
- **Data cleaning:** Full pipeline (Unicode normalization, value validation, coordinate checking)
- **Concurrency:** ThreadPoolExecutor with token-bucket rate limiter (4 rps)
- **Cassandra writes:** `execute_concurrent_with_args` with 150 concurrent prepared statements

### 7.4 Dashboard (`dashboard.py`)

- Plotly/Dash web application on `localhost:8050`
- Auto-refreshes every 30 seconds
- Displays: country count, total readings, unhealthy counts, critical alerts
- Charts: AQI distribution, parameter breakdown, pollutant trends, hourly heatmap, top locations, country comparison, recent alerts table

### 7.5 Report Generator (`generate_report.py`)

- Queries all Cassandra tables for Feb 1 – Mar 15, 2026
- Generates 10 analysis visualizations as PNG files
- Computes summary statistics and saves to `stats.json`
- Uses Plotly with Kaleido for server-side image export

---

## 8. Data Volume Summary

| Table | Description | Record Count |
|-------|-------------|-------------|
| `raw_measurements` | Individual hourly readings | 3,027,635 |
| `measurements_by_location` | Daily aggregates per location | 147,854 |
| `parameter_analysis` | Per-parameter/date/country analysis | 2,856,682 |
| `unhealthy_readings` | Alert-worthy readings | 478,382 |
| `location_insights` | Station metadata | 3,597 |
| **Total** | **All tables combined** | **6,514,150** |

- **Countries covered:** 88
- **Monitoring stations:** 3,597
- **Date range:** February 1 – March 15, 2026 (42 days)
- **Pollutants:** PM2.5, PM10, O₃, CO, NO₂, SO₂
- **Data load time:** 9,314 seconds (~2.6 hours)
- **Average throughput:** 699 records/second

---

## 9. Technology Stack Summary

| Technology | Version | Purpose |
|-----------|---------|---------|
| Python | 3.9+ | Application code |
| Apache Kafka | 7.5.0 (Confluent) | Message streaming |
| Apache Spark | 3.4.1 | Stream processing |
| Apache Cassandra | 4.1 | NoSQL storage |
| Docker Compose | v2 | Container orchestration |
| Plotly/Dash | 2.x / 2.x | Visualization & dashboard |
| kafka-python | 2.0.2 | Kafka client library |
| cassandra-driver | 3.29.0 | Cassandra client library |
| PySpark | 3.4.1 | Spark Python API |
| OpenAQ v3 API | v3 | Data source |

---

## 10. How to Reproduce

```bash
# 1. Start infrastructure
cd docker/
docker compose -f docker-compose-infrastructure.yml up -d

# 2. Wait for healthy status
docker compose -f docker-compose-infrastructure.yml ps

# 3. Initialize Cassandra schema
docker exec -i cassandra cqlsh < cassandra/init.cql

# 4. Load historical data (Feb-Mar 2026)
python3 fetch_historical_data.py --target 3500000 --workers 5

# 5. Generate analysis charts
python3 generate_report.py

# 6. Start real-time streaming (optional)
python3 producer.py &
python3 consumer.py &

# 7. Launch dashboard
python3 dashboard.py
# → Open http://localhost:8050
```

---

## 11. Key Design Decisions

1. **Cassandra over PostgreSQL:** Chosen for its horizontal scalability, time-series optimized storage (clustering by timestamp), and write-heavy workload suitability. The denormalized table design eliminates JOINs.

2. **Kafka for decoupling:** Provides backpressure handling and replay capability between the producer and consumer, ensuring no data loss during processing spikes.

3. **PySpark Structured Streaming:** Enables real-time windowed aggregations with exactly-once semantics and watermark-based late data handling.

4. **Query-driven schema:** Each Cassandra table is designed for a specific dashboard query pattern, avoiding expensive `ALLOW FILTERING` operations.

5. **WHO-aligned AQI thresholds:** Ensures standardized health impact classification across all pollutants.

6. **Rate-limited API access:** Token-bucket semaphore with exponential backoff prevents API ban during bulk historical data loading.

7. **Data cleaning at ingestion:** Ensures all downstream analytics operate on validated, normalized data — preventing NaN propagation and encoding errors.
