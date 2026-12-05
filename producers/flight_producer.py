import os
import json
import time

from dotenv import load_dotenv
from confluent_kafka import Producer

from producers.opensky_client import get_flights

load_dotenv()

producer = Producer({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092"
    ),
    "enable.idempotence": True,
    "acks": "all"
})

try:

    while True:

        flights = get_flights()

        for flight in flights:

            producer.produce(
                "aviation.flights.raw",
                key=flight["icao24"],
                value=json.dumps(flight)
            )

            producer.poll(0)

        remaining = producer.flush(30)

        if remaining:
            raise RuntimeError(
                "Messages Kafka non confirmés"
            )

        print("Positions soumises :", len(flights))

        time.sleep(120)

finally:
    producer.flush(30)