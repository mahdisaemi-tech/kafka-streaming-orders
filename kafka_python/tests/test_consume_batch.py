from kafka_python.consumer import consume_batch


class FakeMessage:
    def __init__(self, value):
        self._value = value

    def error(self):
        return None

    def value(self):
        return self._value


class FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)
        self.subscribed = []
        self.closed = False
        self.commits = 0

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout):
        if not self.messages:
            return None
        value = self.messages.pop(0)
        if value is None:
            return None
        return FakeMessage(value)

    def commit(self, message=None, asynchronous=False):
        self.commits += 1

    def close(self):
        self.closed = True


def test_consume_batch_stops_at_limit_and_closes_consumer():
    consumer = FakeConsumer([
        b'{"order_id": "1"}',
        b'{"order_id": "2"}',
        b'{"order_id": "3"}',
    ])

    result = consume_batch(consumer, "shop.orders", limit=2, timeout_s=0)

    assert result == [{"order_id": "1"}, {"order_id": "2"}]
    assert consumer.subscribed == ["shop.orders"]
    assert consumer.closed is True
    assert consumer.commits == 2


def test_consume_batch_waits_through_empty_polls():
    consumer = FakeConsumer([None, b'{"order_id": "1"}', None, None])

    result = consume_batch(
        consumer,
        "shop.orders",
        limit=2,
        timeout_s=0,
        max_empty_polls=2,
    )

    assert result == [{"order_id": "1"}]
    assert consumer.closed is True
