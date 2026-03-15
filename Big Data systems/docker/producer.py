#!/usr/bin/env python3
"""
OpenAQ Data Producer
Fetches air quality measurements from OpenAQ API and publishes to Kafka
"""

import json
import logging
import time
from datetime import datetime, timedelta
from typing import List, Dict, Any
import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError
import math
import re
import unicodedata
import uuid

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Suppress noisy Kafka DNS/connection warnings when running locally
logging.getLogger('kafka.conn').setLevel(logging.ERROR)
logging.getLogger('kafka.client').setLevel(logging.ERROR)

# Configuration
OPENAQ_API_BASE_URL = "https://api.openaq.org/v3"
OPENAQ_API_KEY = "3e053c2bbfd33042f532e6141714d40104f645b0be65479365cafafb34cf210d"
# Use localhost when running locally, kafka when running in Docker
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
KAFKA_TOPIC = "air-quality-measurements"
API_FETCH_INTERVAL = 60  # seconds
BATCH_SIZE = 100  # measurements per request

# Parameter ID → name/unit mapping (OpenAQ v3)
PARAMETER_MAP = {
    1: ('pm10', 'μg/m³'),
    2: ('pm25', 'μg/m³'),
    3: ('o3', 'ppb'),
    4: ('co', 'ppm'),
    5: ('no2', 'ppb'),
    6: ('so2', 'ppb'),
}

# ── Data-cleaning helpers ──────────────────────────────────────────────────────
_INVALID_CHARS = re.compile(
    r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f"
    r"\ufeff\ufffe\uffff"
    r"\ud800-\udfff"
    r"]"
)

def clean_string(s):
    """Remove invalid/non-printable characters; normalise Unicode; strip."""
    if not s or not isinstance(s, str):
        return s or ""
    s = unicodedata.normalize("NFC", s)
    s = _INVALID_CHARS.sub("", s)
    s = s.strip()
    return s if s else "Unknown"

def is_valid_coordinate(lat, lon):
    """Validate geographic coordinates."""
    if lat is None or lon is None:
        return False
    return -90 <= lat <= 90 and -180 <= lon <= 180

def clamp_value(param, val):
    """Reject clearly impossible values (negative concentrations, etc.)."""
    if val is None or math.isnan(val) or math.isinf(val):
        return None
    if val < 0:
        return None
    maxes = {"pm25": 2000, "pm10": 3000, "o3": 1000,
             "co": 200, "no2": 4000, "so2": 3000}
    if val > maxes.get(param, 1e6):
        return None
    return round(val, 2)


class OpenAQProducer:
    """Produces air quality data from OpenAQ API to Kafka"""
    
    def __init__(self):
        """Initialize the producer"""
        self.producer = None
        self.session = requests.Session()
        self.last_fetch_time = None
        self.location_cache = {}  # locationsId → {name, city, country}
        self.initialize_producer()
    
    def initialize_producer(self):
        """Initialize Kafka producer with retry logic"""
        max_retries = 5
        retry_count = 0
        
        # Try to use snappy compression, fall back to no compression if not available
        compression_type = 'snappy'
        try:
            import snappy
            logger.info("Snappy compression available")
        except ImportError:
            logger.warning("Snappy compression not available, using no compression")
            compression_type = None
        
        while retry_count < max_retries:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=3,
                    max_in_flight_requests_per_connection=5,
                    compression_type=compression_type
                )
                logger.info("Kafka producer initialized successfully")
                return
            except Exception as e:
                retry_count += 1
                logger.warning(f"Failed to initialize producer (attempt {retry_count}/{max_retries}): {e}")
                if retry_count < max_retries:
                    time.sleep(5)
                else:
                    raise
    
    def get_measurements(self, limit: int = BATCH_SIZE) -> List[Dict[str, Any]]:
        """
        Fetch measurements from OpenAQ API using /parameters/{id}/latest endpoint
        
        Args:
            limit: Maximum number of measurements to fetch per parameter
            
        Returns:
            List of measurement records (each tagged with _parameter and _unit)
        """
        try:
            all_measurements = []
            headers = {"X-API-Key": OPENAQ_API_KEY}
            
            for param_id, (param_name, param_unit) in PARAMETER_MAP.items():
                try:
                    url = f"{OPENAQ_API_BASE_URL}/parameters/{param_id}/latest"
                    
                    params = {
                        "limit": limit,
                        "sort": "desc"
                    }
                    
                    logger.debug(f"Fetching from {url}")
                    response = self.session.get(url, params=params, headers=headers, timeout=15)
                    response.raise_for_status()
                    
                    data = response.json()
                    results = data.get('results', [])
                    # Tag each result with the parameter info
                    for r in results:
                        r['_parameter'] = param_name
                        r['_unit'] = param_unit
                    all_measurements.extend(results)
                    
                    logger.debug(f"Fetched {len(results)} measurements for {param_name}")
                    
                except Exception as e:
                    logger.warning(f"Error fetching parameter {param_name} (id={param_id}): {e}")
                    continue
            
            logger.info(f"Successfully fetched {len(all_measurements)} total measurements from OpenAQ")
            return all_measurements
            
        except Exception as e:
            logger.error(f"Unexpected error fetching measurements: {e}")
            return []
    
    def _get_location_info(self, locations_id: int) -> Dict[str, str]:
        """Fetch and cache location details (name, city, country) from OpenAQ."""
        if locations_id in self.location_cache:
            return self.location_cache[locations_id]

        info = {'name': 'Unknown', 'city': 'Unknown', 'country': 'Unknown'}
        try:
            url = f"{OPENAQ_API_BASE_URL}/locations/{locations_id}"
            headers = {"X-API-Key": OPENAQ_API_KEY}
            resp = self.session.get(url, headers=headers, timeout=5)
            if resp.status_code == 200:
                loc = resp.json().get('results', [{}])[0] if resp.json().get('results') else {}
                info['name'] = loc.get('name', 'Unknown')
                # City may be nested under locality or city
                info['city'] = (loc.get('locality') or loc.get('city') or 'Unknown')
                country = loc.get('country', {})
                info['country'] = country.get('name', 'Unknown') if isinstance(country, dict) else str(country)
        except Exception as e:
            logger.debug(f"Could not fetch location {locations_id}: {e}")

        self.location_cache[locations_id] = info
        return info

    def transform_measurement(self, measurement: Dict[str, Any]) -> Dict[str, Any]:
        """
        Transform OpenAQ measurement into our schema.
        Expects _parameter and _unit tags added during fetch.
        
        Args:
            measurement: Raw measurement from API
            
        Returns:
            Transformed measurement record
        """
        try:
            # Parse datetime from the new format
            datetime_obj = measurement.get('datetime', {})
            measurement_utc = datetime_obj.get('utc', datetime.utcnow().isoformat())
            measurement_date = measurement_utc.split('T')[0] if 'T' in measurement_utc else datetime.utcnow().date().isoformat()
            
            try:
                measurement_dt = datetime.fromisoformat(measurement_utc.replace('Z', '+00:00'))
                measurement_hour = measurement_dt.hour
            except:
                measurement_hour = datetime.utcnow().hour
            
            # Extract coordinates
            coords = measurement.get('coordinates', {})
            latitude = float(coords.get('latitude', 0))
            longitude = float(coords.get('longitude', 0))

            # Validate coordinates
            if not is_valid_coordinate(latitude, longitude):
                latitude, longitude = 0.0, 0.0

            # Use the tagged parameter/unit from get_measurements
            parameter = measurement.get('_parameter', 'pm25')
            unit = measurement.get('_unit', 'μg/m³')

            # Clean and validate measurement value
            raw_value = float(measurement.get('value', 0))
            value = clamp_value(parameter, raw_value)
            if value is None:
                logger.debug(f"Rejected invalid value {raw_value} for {parameter}")
                return None

            # Enrich with location details
            locations_id = measurement.get('locationsId', 0)
            loc_info = self._get_location_info(locations_id)

            # Clean string fields
            location_name = clean_string(loc_info['name'])
            city = clean_string(loc_info['city'])
            country = clean_string(loc_info['country'])

            # Skip records with Unknown location/country
            if location_name == 'Unknown' or country == 'Unknown':
                logger.debug(f"Skipping record with Unknown location/country for location {locations_id}")
                return None

            aqi_category = self._get_aqi_category(parameter, value)
            
            transformed = {
                'measurement_id': str(uuid.uuid4()),
                'location_id': str(locations_id),
                'location_name': location_name,
                'measurement_utc': measurement_utc,
                'measurement_date': measurement_date,
                'measurement_hour': measurement_hour,
                'parameter': parameter,
                'value': value,
                'unit': unit,
                'aqi_category': aqi_category,
                'city': city,
                'country': country,
                'latitude': latitude,
                'longitude': longitude,
                'sensor_type': 'ground-level',
                'sensor_id': measurement.get('sensorsId', None),
                'ingestion_timestamp': datetime.utcnow().isoformat() + 'Z'
            }
            
            return transformed
            
        except Exception as e:
            logger.error(f"Error transforming measurement: {e}")
            logger.debug(f"Problematic measurement data: {measurement}")
            return None
    
    @staticmethod
    def _get_aqi_category(parameter: str, value: float) -> str:
        """
        Determine AQI category based on parameter and value
        
        Args:
            parameter: Pollutant parameter (e.g., 'pm25', 'no2', 'o3')
            value: Measured value
            
        Returns:
            AQI category string
        """
        # WHO guideline reference values
        aqi_ranges = {
            'pm25': {  # μg/m³
                'Good': (0, 15),
                'Moderate': (15, 35),
                'Unhealthy for Sensitive Groups': (35, 75),
                'Unhealthy': (75, 115),
                'Very Unhealthy': (115, 150),
                'Hazardous': (150, float('inf'))
            },
            'pm10': {  # μg/m³
                'Good': (0, 25),
                'Moderate': (25, 50),
                'Unhealthy for Sensitive Groups': (50, 90),
                'Unhealthy': (90, 180),
                'Very Unhealthy': (180, 280),
                'Hazardous': (280, float('inf'))
            },
            'no2': {  # ppb
                'Good': (0, 50),
                'Moderate': (50, 100),
                'Unhealthy for Sensitive Groups': (100, 360),
                'Unhealthy': (360, 650),
                'Very Unhealthy': (650, 1200),
                'Hazardous': (1200, float('inf'))
            },
            'o3': {  # ppb
                'Good': (0, 60),
                'Moderate': (60, 75),
                'Unhealthy for Sensitive Groups': (75, 185),
                'Unhealthy': (185, 304),
                'Very Unhealthy': (304, 404),
                'Hazardous': (404, float('inf'))
            }
        }
        
        param_ranges = aqi_ranges.get(parameter.lower(), aqi_ranges.get('pm25'))
        
        for category, (min_val, max_val) in param_ranges.items():
            if min_val <= value < max_val:
                return category
        
        return 'Hazardous'
    
    def publish_measurement(self, measurement: Dict[str, Any]) -> bool:
        """
        Publish measurement to Kafka
        
        Args:
            measurement: Measurement record to publish
            
        Returns:
            True if successful, False otherwise
        """
        try:
            future = self.producer.send(KAFKA_TOPIC, value=measurement)
            record_metadata = future.get(timeout=10)
            
            logger.debug(f"Published measurement to {record_metadata.topic} "
                        f"partition {record_metadata.partition} "
                        f"offset {record_metadata.offset}")
            return True
            
        except KafkaError as e:
            logger.error(f"Kafka error while publishing: {e}")
            return False
        except Exception as e:
            logger.error(f"Error publishing measurement: {e}")
            return False
    
    def run(self):
        """Main producer loop"""
        logger.info("Starting OpenAQ Producer...")
        
        try:
            while True:
                try:
                    logger.info(f"Fetching measurements... (interval: {API_FETCH_INTERVAL}s)")
                    measurements = self.get_measurements(limit=BATCH_SIZE)
                    
                    if not measurements:
                        logger.warning("No measurements fetched from OpenAQ API")
                        time.sleep(API_FETCH_INTERVAL)
                        continue
                    
                    published_count = 0
                    for measurement in measurements:
                        transformed = self.transform_measurement(measurement)
                        if transformed and self.publish_measurement(transformed):
                            published_count += 1
                    
                    logger.info(f"Successfully published {published_count}/{len(measurements)} measurements")
                    
                    # Flush producer
                    self.producer.flush()
                    
                    # Wait before next fetch
                    time.sleep(API_FETCH_INTERVAL)
                    
                except Exception as e:
                    logger.error(f"Error in producer loop: {e}")
                    time.sleep(API_FETCH_INTERVAL)
                    
        except KeyboardInterrupt:
            logger.info("Received interrupt signal, shutting down...")
        finally:
            if self.producer:
                self.producer.flush()
                self.producer.close()
            logger.info("Producer shut down successfully")

if __name__ == "__main__":
    producer = OpenAQProducer()
    producer.run()
