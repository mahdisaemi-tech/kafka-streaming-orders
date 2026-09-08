"""TDD tests for topic management utilities."""

from kafka_intro.config import (
    CONSUMER_GROUP_ANALYTICS,
    CONSUMER_GROUP_FRAUD,
    DEFAULT_NUM_PARTITIONS,
    DEFAULT_REPLICATION_FACTOR,
    DEFAULT_RETENTION_MS,
    TOPIC_CUSTOMERS,
    TOPIC_ORDERS,
    TOPIC_PRODUCTS,
)
from kafka_intro.topic_manager import TopicConfig, get_default_topics, validate_topic_name

# --- TopicConfig dataclass tests ---


def test_topic_config_defaults():
    """TopicConfig should use default partitions and replication factor."""
    config = TopicConfig(name="shop.test")
    assert config.name == "shop.test"
    assert config.partitions == DEFAULT_NUM_PARTITIONS
    assert config.replication_factor == DEFAULT_REPLICATION_FACTOR


def test_topic_config_custom_partitions():
    """TopicConfig should accept custom partition count."""
    config = TopicConfig(name="shop.orders", partitions=6)
    assert config.partitions == 6


def test_topic_config_replication():
    """Replication factor should default to 1 for dev environment."""
    config = TopicConfig(name="shop.orders")
    assert config.replication_factor == 1


# --- validate_topic_name tests ---


def test_topic_name_validation_valid():
    """Valid dot-separated lowercase names should pass validation."""
    assert validate_topic_name("shop.orders") is True
    assert validate_topic_name("shop.products") is True
    assert validate_topic_name("payments.transactions") is True
    assert validate_topic_name("inventory.stock-updates") is True


def test_topic_name_validation_multi_segment():
    """Names with more than two segments should be valid."""
    assert validate_topic_name("team.shop.orders") is True


def test_topic_name_validation_no_dot():
    """Names without a dot should be invalid."""
    assert validate_topic_name("orders") is False


def test_topic_name_validation_uppercase():
    """Names with uppercase letters should be invalid."""
    assert validate_topic_name("Shop.Orders") is False
    assert validate_topic_name("shop.ORDERS") is False


def test_topic_name_validation_empty_parts():
    """Names with empty parts (consecutive/leading/trailing dots) should be invalid."""
    assert validate_topic_name(".orders") is False
    assert validate_topic_name("shop.") is False
    assert validate_topic_name("shop..orders") is False


def test_topic_name_validation_special_chars():
    """Names with spaces or special characters should be invalid."""
    assert validate_topic_name("shop.my orders") is False
    assert validate_topic_name("shop.orders!") is False


def test_topic_name_validation_empty_string():
    """Empty string should be invalid."""
    assert validate_topic_name("") is False


# --- get_default_topics tests ---


def test_get_default_topics_returns_list():
    """get_default_topics should return a list of TopicConfig objects."""
    topics = get_default_topics()
    assert isinstance(topics, list)
    assert all(isinstance(t, TopicConfig) for t in topics)


def test_get_default_topics_count():
    """Should return exactly 3 default topics."""
    topics = get_default_topics()
    assert len(topics) == 3


def test_get_default_topics_names():
    """Default topics should include orders, products, and customers."""
    topics = get_default_topics()
    names = {t.name for t in topics}
    assert names == {TOPIC_ORDERS, TOPIC_PRODUCTS, TOPIC_CUSTOMERS}


def test_get_default_topics_partitions():
    """Each default topic should have the correct partition count."""
    topics = get_default_topics()
    topic_map = {t.name: t for t in topics}

    assert topic_map[TOPIC_ORDERS].partitions == 3
    assert topic_map[TOPIC_PRODUCTS].partitions == 2
    assert topic_map[TOPIC_CUSTOMERS].partitions == 1


def test_get_default_topics_replication():
    """All default topics should have replication factor 1 for dev."""
    topics = get_default_topics()
    for topic in topics:
        assert topic.replication_factor == 1, (
            f"Topic '{topic.name}' should have replication_factor=1"
        )


# --- Config constants tests ---


def test_retention_ms_is_seven_days():
    """Default retention should be exactly 7 days in milliseconds."""
    seven_days_ms = 7 * 24 * 60 * 60 * 1000
    assert DEFAULT_RETENTION_MS == seven_days_ms


def test_consumer_groups_are_distinct():
    """Consumer group IDs must be unique so each service tracks offsets independently."""
    assert CONSUMER_GROUP_ANALYTICS != CONSUMER_GROUP_FRAUD


def test_consumer_group_ids_are_non_empty():
    """Consumer group IDs must be non-empty strings."""
    for group_id in [CONSUMER_GROUP_ANALYTICS, CONSUMER_GROUP_FRAUD]:
        assert isinstance(group_id, str)
        assert len(group_id) > 0
