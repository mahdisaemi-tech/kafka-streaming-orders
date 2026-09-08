# Kafka Streaming Orders

Small event-streaming project for an e-commerce order domain. It defines Kafka topic conventions, produces validated order events from CSV, and consumes bounded batches from a local Kafka broker.

## What it shows

- Kafka broker setup with Docker Compose
- topic naming validation and default topic configuration
- Python producer using `confluent-kafka`
- local order schema validation before producing events
- bounded Python consumer for local batch reads
- broker-free unit tests for serialization, topic config, and bounded consumption

## Architecture

```mermaid
flowchart LR
    csv[data/orders.csv] --> schema[validate_order schema check]
    schema --> producer[kafka_python producer]
    producer --> topic[(Kafka topic: shop.orders)]
    topic --> consumer[kafka_python bounded consumer]

    intro[kafka_intro topic rules] -. validates .-> topic
```

## Project structure

```text
kafka_intro/    topic configuration and validation utilities
kafka_python/   producer, consumer, bounded batch helper, tests
data/           sample order events
docker-compose.yml Kafka broker for local runs
```


## Run tests

```bash
cd kafka_intro
uv run pytest tests -q

cd ../kafka_python
uv run pytest tests -q
```

## Run Kafka locally

Start Kafka:

```bash
docker compose up kafka -d
```

Create the topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh   --create   --topic shop.orders   --partitions 3   --replication-factor 1   --bootstrap-server localhost:9092
```

Run the producer first:

```bash
cd kafka_python
uv run python -m kafka_python.producer
```

Then run one bounded consumer batch:

```bash
cd kafka_python
uv run python -m kafka_python.consumer
```

## Execution Evidence

![Kafka Python tests and ruff](docs/images/kafka-tests-ruff(01).png)

![Kafka intro tests and ruff](docs/images/kafka-tests-ruff(02).png)

![Kafka topic created and listed](docs/images/kafka-topic-created.png)

![Kafka producer delivery output](docs/images/kafka-producer-output.png)

![Kafka consumer output](docs/images/kafka-consumer-output.png)

## Schema Validation

The producer validates required fields, numeric quantity/price, allowed statuses, order dates, and event timestamps before sending records to Kafka.

Schema Registry is different: it is an external service for storing versioned schemas and enforcing compatibility, usually with Avro, Protobuf, or JSON Schema. This project does not implement Schema Registry; it shows lightweight producer-side schema validation.

## Consumer Offset Note

The bounded demo consumer commits offsets after each message is deserialized and returns the batch to the CLI for printing. It does not write to a durable sink, so the project documents Kafka offset handling without claiming durable end-to-end delivery guarantees.

## Local Checks

Use these shell checks before publishing changes:

```bash
cd kafka_intro
uv run pytest tests -q

cd ../kafka_python
uv run pytest tests -q

cd ../kafka_python
uv run ruff check src tests

cd ../kafka_intro
uv run ruff check src tests
```

Keep broker/runtime output out of Git: `.venv/`, `.pytest_cache/`, `__pycache__/`, and `output/`.

## Notes

This is a local development project with one Kafka broker and replication factor 1. Production Kafka would use multiple brokers, stronger delivery guarantees, monitoring, schema management, and secure authentication.
