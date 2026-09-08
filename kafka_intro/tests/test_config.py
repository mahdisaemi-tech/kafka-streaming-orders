"""Tests for Kafka configuration constants."""

from kafka_intro.config import (
    BOOTSTRAP_SERVERS,
    CONSUMER_GROUP_ANALYTICS,
    CONSUMER_GROUP_FRAUD,
    DEFAULT_NUM_PARTITIONS,
    DEFAULT_REPLICATION_FACTOR,
    DEFAULT_RETENTION_MS,
    TOPIC_CUSTOMERS,
    TOPIC_ORDERS,
    TOPIC_PREFIX,
    TOPIC_PRODUCTS,
)


def test_bootstrap_servers_default():
    """Bootstrap server should point to localhost:9092 for local dev."""
    assert BOOTSTRAP_SERVERS == "localhost:9092"


def test_default_partitions():
    """Default partition count should be 3."""
    assert DEFAULT_NUM_PARTITIONS == 3


def test_default_replication_factor():
    """Replication factor should be 1 for local dev (single broker)."""
    assert DEFAULT_REPLICATION_FACTOR == 1


def test_topic_prefix():
    """Topic prefix should be 'shop' for the ShopFlow domain."""
    assert TOPIC_PREFIX == "shop"


def test_topic_names_follow_convention():
    """Topic names should follow dot-separated <domain>.<entity> convention."""
    for topic in [TOPIC_ORDERS, TOPIC_PRODUCTS, TOPIC_CUSTOMERS]:
        parts = topic.split(".")
        assert len(parts) == 2, f"Topic '{topic}' should have exactly 2 dot-separated parts"
        assert parts[0] == TOPIC_PREFIX, f"Topic '{topic}' should start with '{TOPIC_PREFIX}'"
        assert parts[1].islower(), f"Entity name in '{topic}' should be lowercase"


def test_topic_orders_name():
    """Orders topic should be 'shop.orders'."""
    assert TOPIC_ORDERS == "shop.orders"


def test_topic_products_name():
    """Products topic should be 'shop.products'."""
    assert TOPIC_PRODUCTS == "shop.products"


def test_topic_customers_name():
    """Customers topic should be 'shop.customers'."""
    assert TOPIC_CUSTOMERS == "shop.customers"


def test_retention_ms_is_seven_days():
    """Default retention should be 7 days in milliseconds."""
    seven_days_ms = 7 * 24 * 60 * 60 * 1000
    assert DEFAULT_RETENTION_MS == seven_days_ms


def test_consumer_groups_are_distinct():
    """Consumer group IDs must be unique."""
    assert CONSUMER_GROUP_ANALYTICS != CONSUMER_GROUP_FRAUD
