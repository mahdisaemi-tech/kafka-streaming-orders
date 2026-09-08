"""Kafka producer for order events.

Reads orders from a CSV file, serialises each row as JSON,
and produces the messages to the shop.orders topic.

Kafka-Producer für Bestellereignisse.

Liest Bestellungen aus einer CSV-Datei, serialisiert jede Zeile als JSON,
und sendet die Nachrichten an das Topic `shop.orders`.
"""

import csv
import json
from datetime import date, datetime
from pathlib import Path

from confluent_kafka import Producer

from kafka_python.config import BOOTSTRAP_SERVERS, ORDERS_TOPIC

DATA_FILE = Path(__file__).resolve().parents[3] / "data" / "orders.csv"
REQUIRED_ORDER_FIELDS = {
    "order_id",
    "customer_id",
    "product_id",
    "quantity",
    "price",
    "order_date",
    "timestamp",
    "status",
}
VALID_STATUSES = {"pending", "delivered", "cancelled"}


def validate_order(order: dict) -> None:
    """Validate the local order event contract before producing to Kafka."""
    missing = sorted(field for field in REQUIRED_ORDER_FIELDS if not order.get(field))
    if missing:
        raise ValueError(f"missing order fields: {', '.join(missing)}")
    try:
        quantity = int(order["quantity"])
        price = float(order["price"])
        date.fromisoformat(str(order["order_date"]))
        datetime.fromisoformat(str(order["timestamp"]).replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"invalid order field type: {exc}") from exc
    if quantity <= 0:
        raise ValueError("quantity must be positive")
    if price <= 0:
        raise ValueError("price must be positive")
    if order["status"] not in VALID_STATUSES:
        raise ValueError(f"invalid status: {order['status']}")


def serialize_order(order: dict) -> bytes:
    """Serialise an order dict to JSON bytes."""
    return json.dumps(order).encode("utf-8")


def serialize_key(customer_id: str) -> bytes:
    """Encode a customer_id as UTF-8 bytes for use as a Kafka message key."""
    return str(customer_id).encode("utf-8")


def delivery_callback(err, msg):
    """Print delivery confirmation or failure for a produced message."""
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}")
    else:
        print(
            f"[OK] Delivered to {msg.topic()}[{msg.partition()}] "
            f"offset={msg.offset()}"
        )


def read_orders(filepath: Path) -> list[dict]:
    """Read orders from a CSV file and return a list of dicts."""
    with open(filepath, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return list(reader)


def produce_orders(producer: Producer, orders: list[dict], topic: str) -> int:
    """Produce all orders to the given topic. Returns count of undelivered messages."""
    for order in orders:
        validate_order(order)
        producer.produce(
            topic=topic,
            key=serialize_key(order["customer_id"]),
            value=serialize_order(order),
            on_delivery=delivery_callback,
        )
        producer.poll(0)

    remaining = producer.flush(timeout=10)
    return remaining


def main():
    """Entry point: read CSV orders and produce them to Kafka."""
    config = {"bootstrap.servers": BOOTSTRAP_SERVERS}
    producer = Producer(config)

    orders = read_orders(DATA_FILE)
    print(f"Producing {len(orders)} order events to topic '{ORDERS_TOPIC}'...")

    remaining = produce_orders(producer, orders, ORDERS_TOPIC)

    if remaining > 0:
        print(f"[WARNING] {remaining} messages were not delivered.")
    else:
        print(f"All {len(orders)} messages delivered successfully.")


if __name__ == "__main__":
    main()
