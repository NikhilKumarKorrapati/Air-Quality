# Configuration file for Air Quality Analytics Pipeline

# Kafka Configuration
# Use localhost when running locally, 'kafka' when running in Docker
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "air-quality-measurements"
KAFKA_GROUP_ID = "air-quality-consumer-group"
KAFKA_AUTO_OFFSET_RESET = "earliest"
KAFKA_SESSION_TIMEOUT_MS = 60000

# OpenAQ API Configuration
# Using v3 API with X-API-Key header authentication
OPENAQ_API_BASE_URL = "https://api.openaq.org/v3"
OPENAQ_API_KEY = "3e053c2bbfd33042f532e6141714d40104f645b0be65479365cafafb34cf210d"
OPENAQ_MEASUREMENTS_ENDPOINT = "/measurements"
API_FETCH_INTERVAL = 60  # seconds
API_REQUEST_TIMEOUT = 30  # seconds
BATCH_SIZE = 100  # measurements per request
MAX_RETRIES = 5

# Cassandra Configuration
# Use localhost when running locally, 'cassandra' when running in Docker
CASSANDRA_HOST = "localhost"
CASSANDRA_PORT = 9042
CASSANDRA_KEYSPACE = "air_quality_analytics"
CASSANDRA_REPLICATION_FACTOR = 1
CASSANDRA_CONSISTENCY_LEVEL = "ONE"

# Spark Configuration
# Use localhost when running locally, 'spark-master' when running in Docker
SPARK_MASTER_URL = "spark://localhost:7077"
SPARK_APP_NAME = "AirQualityAnalytics"
SPARK_STREAMING_BATCH_INTERVAL = 5  # seconds
SPARK_STREAMING_CHECKPOINT = "/tmp/spark-checkpoint"

# Dashboard Configuration
DASHBOARD_HOST = "0.0.0.0"
DASHBOARD_PORT = 8050
DASHBOARD_DEBUG = True

# Logging Configuration
LOG_LEVEL = "INFO"
LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"

# Data Processing Configuration
AGGREGATION_WINDOW = "1 hour"
UNHEALTHY_THRESHOLD = 75  # AQI threshold for alerting
RETENTION_DAYS = 90

# Monitored Parameters
MONITORED_PARAMETERS = [
    "pm25",
    "pm10", 
    "no2",
    "o3",
    "so2",
    "co"
]

# AQI Categories
AQI_CATEGORIES = [
    "Good",
    "Moderate",
    "Unhealthy for Sensitive Groups",
    "Unhealthy",
    "Very Unhealthy",
    "Hazardous"
]

# WHO Guideline Reference Values
AQI_RANGES = {
    "pm25": {  # μg/m³
        "Good": (0, 15),
        "Moderate": (15, 35),
        "Unhealthy for Sensitive Groups": (35, 75),
        "Unhealthy": (75, 115),
        "Very Unhealthy": (115, 150),
        "Hazardous": (150, float('inf'))
    },
    "pm10": {  # μg/m³
        "Good": (0, 25),
        "Moderate": (25, 50),
        "Unhealthy for Sensitive Groups": (50, 90),
        "Unhealthy": (90, 180),
        "Very Unhealthy": (180, 280),
        "Hazardous": (280, float('inf'))
    },
    "no2": {  # ppb
        "Good": (0, 50),
        "Moderate": (50, 100),
        "Unhealthy for Sensitive Groups": (100, 360),
        "Unhealthy": (360, 650),
        "Very Unhealthy": (650, 1200),
        "Hazardous": (1200, float('inf'))
    },
    "o3": {  # ppb
        "Good": (0, 60),
        "Moderate": (60, 75),
        "Unhealthy for Sensitive Groups": (75, 185),
        "Unhealthy": (185, 304),
        "Very Unhealthy": (304, 404),
        "Hazardous": (404, float('inf'))
    }
}
