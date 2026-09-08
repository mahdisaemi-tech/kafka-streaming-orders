"""Kafka consumer for order events.

Subscribes to the shop.orders topic, deserialises JSON messages,
and prints formatted order summaries.
Abonniert das Thema shop.orders, deserialisiert JSON-Nachrichten,
und gibt formatierte Bestellübersichten aus.
"""


import json

from confluent_kafka import Consumer, KafkaError, KafkaException

from kafka_python.config import BOOTSTRAP_SERVERS, CONSUMER_GROUP, ORDERS_TOPIC


def deserialize_message(raw_bytes: bytes) -> dict:
    """Deserialise raw message bytes from JSON to a Python dict."""
    return json.loads(raw_bytes.decode("utf-8"))


def format_order(order: dict) -> str:
    """Return a human-readable summary line for an order."""
    return (
        f"Order {order['order_id']:>4} | "
        f"Customer {order['customer_id']:>3} | "
        f"Product {order['product_id']:>3} | "
        f"Qty: {order['quantity']} | "
        f"${float(order['price']):.2f} | "
        f"Status: {order['status']}"
    )


def create_consumer() -> Consumer:
    """Create and return a configured Kafka consumer."""
    config = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    return Consumer(config)


def consume_batch(
    consumer: Consumer,
    topic: str,
    limit: int = 10,
    timeout_s: float = 1.0,
    max_empty_polls: int = 5,
) -> list[dict]:
    """Consume up to limit messages from topic, then stop.

    This is intentionally bounded for reproducible local demo runs.
    """
    consumer.subscribe([topic])
    orders = []

    empty_polls = 0

    try:
        while len(orders) < limit and empty_polls < max_empty_polls:
            message = consumer.poll(timeout=timeout_s)
            if message is None:
                empty_polls += 1
                continue
            empty_polls = 0
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())
            orders.append(deserialize_message(message.value()))
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()

    return orders


def main():
    """Entry point: consume and print one bounded local demo batch."""
    try:
        consumer = create_consumer()
        orders = consume_batch(consumer, ORDERS_TOPIC, limit=10)
        for order in orders:
            print(format_order(order))
        print(f"Received {len(orders)} messages.")
    except KafkaException as exc:
        print(f"Fatal Kafka error: {exc}")
        raise


if __name__ == "__main__":
    main()
