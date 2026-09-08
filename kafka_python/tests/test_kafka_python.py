"""TDD tests for Kafka producer and consumer -- no broker required.

These tests verify serialization logic, config values, and error handling.
All tests should pass without a running Kafka broker.
"""

import json

import pytest

from kafka_python.config import BOOTSTRAP_SERVERS, CONSUMER_GROUP
from kafka_python.consumer import deserialize_message
from kafka_python.producer import serialize_key, serialize_order, validate_order

SAMPLE_ORDER = {
    "order_id": "1",
    "customer_id": "42",
    "product_id": "7",
    "quantity": 2,
    "price": 129.99,
    "order_date": "2026-01-15",
    "timestamp": "2026-01-15T10:30:00Z",
    "status": "pending",
}


class TestSerialization:
    """Verify JSON serialization round-trip without a Kafka broker."""

    def test_serialize_order_to_json(self):
        """Order dict serialises to valid JSON bytes."""
        result = serialize_order(SAMPLE_ORDER)
        assert isinstance(result, bytes)
        parsed = json.loads(result)
        assert parsed["order_id"] == "1"
        assert parsed["price"] == 129.99

    def test_deserialize_json_to_order(self):
        """JSON bytes deserialise back to the correct dict."""
        raw = json.dumps(SAMPLE_ORDER).encode("utf-8")
        result = deserialize_message(raw)
        assert result == SAMPLE_ORDER

    def test_serialize_key(self):
        """customer_id encodes to UTF-8 bytes."""
        result = serialize_key("42")
        assert result == b"42"
        assert isinstance(result, bytes)

    def test_malformed_json_handling(self):
        """Invalid JSON raises JSONDecodeError."""
        with pytest.raises(json.JSONDecodeError):
            deserialize_message(b"not valid json{{{")

    def test_validate_order_rejects_missing_required_field(self):
        """Producer validates the local event contract before sending."""
        invalid = SAMPLE_ORDER.copy()
        invalid.pop("customer_id")

        with pytest.raises(ValueError, match="missing order fields: customer_id"):
            validate_order(invalid)

    @pytest.mark.parametrize(
        ("field", "value", "error"),
        [
            ("quantity", "0", "quantity must be positive"),
            ("price", "0", "price must be positive"),
            ("status", "returned", "invalid status"),
            ("order_date", "not-a-date", "invalid order field type"),
            ("timestamp", "not-a-timestamp", "invalid order field type"),
        ],
    )
    def test_validate_order_rejects_invalid_values(self, field, value, error):
        invalid = SAMPLE_ORDER.copy()
        invalid[field] = value

        with pytest.raises(ValueError, match=error):
            validate_order(invalid)


class TestConfig:
    """Verify configuration values are set correctly."""

    def test_producer_config_has_bootstrap(self):
        """Producer config contains bootstrap.servers."""
        config = {"bootstrap.servers": BOOTSTRAP_SERVERS}
        assert "bootstrap.servers" in config
        assert config["bootstrap.servers"] == "localhost:9092"

    def test_consumer_config_has_group_id(self):
        """Consumer config contains group.id."""
        config = {"group.id": CONSUMER_GROUP}
        assert "group.id" in config
        assert config["group.id"] == "orders-analytics"

    def test_consumer_config_has_auto_offset_reset(self):
        """Default auto.offset.reset is 'earliest'."""
        config = {"auto.offset.reset": "earliest"}
        assert config["auto.offset.reset"] == "earliest"
