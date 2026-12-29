import json
import logging
import time
from streaming.contracts import validate


class Delivery:
    """Fail a cycle if broker delivery failed even when flush returns zero."""
    def __init__(self, producer):
        self.producer = producer
        self.failed = 0

    def callback(self, error, message):
        if error is not None:
            self.failed += 1
            logging.error(json.dumps({"event": "delivery_error", "code": error.code()}))

    def send(self, topic, key, row):
        validate(row, weather=topic == "weather.hourly.raw")
        data = json.dumps(row, allow_nan=False)
        deadline = time.monotonic() + 5
        while True:
            try:
                self.producer.produce(topic, key=key, value=data, on_delivery=self.callback)
                self.producer.poll(0)
                return
            except BufferError:
                if time.monotonic() >= deadline:
                    raise
                self.producer.poll(.25)

    def confirm(self):
        pending = self.producer.flush(30)
        if pending or self.failed:
            raise RuntimeError(f"Kafka failures={self.failed} pending={pending}")
