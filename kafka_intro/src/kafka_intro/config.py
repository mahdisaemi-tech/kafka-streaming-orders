"""Kafka configuration constants for the ShopFlow project."""

# Broker connection
BOOTSTRAP_SERVERS = "localhost:9092"

# Default topic settings
DEFAULT_NUM_PARTITIONS = 3
DEFAULT_REPLICATION_FACTOR = 1

# Topic naming convention: <domain>.<entity>
TOPIC_PREFIX = "shop"

# ShopFlow topic names
TOPIC_ORDERS = f"{TOPIC_PREFIX}.orders"
TOPIC_PRODUCTS = f"{TOPIC_PREFIX}.products"
TOPIC_CUSTOMERS = f"{TOPIC_PREFIX}.customers"

# Retention settings (milliseconds)
DEFAULT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000  # 7 days

# Consumer group IDs
CONSUMER_GROUP_ANALYTICS = "analytics-group"
CONSUMER_GROUP_FRAUD = "fraud-detection-group"
