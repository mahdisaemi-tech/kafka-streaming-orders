"""Topic management utilities for ShopFlow Kafka topics."""

import re
from dataclasses import dataclass

from kafka_intro.config import (
    DEFAULT_NUM_PARTITIONS,
    DEFAULT_REPLICATION_FACTOR,
    TOPIC_CUSTOMERS,
    TOPIC_ORDERS,
    TOPIC_PRODUCTS,
)


@dataclass
class TopicConfig:
    """Configuration for a Kafka topic."""

    name: str
    partitions: int = DEFAULT_NUM_PARTITIONS
    replication_factor: int = DEFAULT_REPLICATION_FACTOR


def validate_topic_name(name: str) -> bool:
    """Validate that a topic name follows the dot-separated lowercase convention.

    Rules:
    - Must contain at least one dot (e.g., 'shop.orders')
    - All parts must be lowercase
    - No empty parts (no leading/trailing/consecutive dots)
    - Only lowercase letters, digits, hyphens, and dots allowed

    Returns:
        True if the name is valid, False otherwise.
    """
    if "." not in name:
        return False

    parts = name.split(".")
    for part in parts:
        if not part:
            return False
        # Each part must be lowercase alphanumeric or hyphen
        if not re.match(r"^[a-z0-9-]+$", part):
            return False

    return True


def get_default_topics() -> list[TopicConfig]:
    """Return the default ShopFlow topic configurations.

    Returns a list of TopicConfig for:
    - shop.orders (3 partitions)
    - shop.products (2 partitions)
    - shop.customers (1 partition)
    """
    return [
        TopicConfig(name=TOPIC_ORDERS, partitions=3),
        TopicConfig(name=TOPIC_PRODUCTS, partitions=2),
        TopicConfig(name=TOPIC_CUSTOMERS, partitions=1),
    ]
