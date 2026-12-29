"""OpenSky -> Kafka  aviation.flights.raw (live mode only).

python -m producers.flight_producer --once
python -m producers.flight_producer --interval 120
"""
from __future__ import annotations

import argparse
from producers.delivery import Delivery
import os
import time
from dotenv import load_dotenv
from confluent_kafka import Producer
from producers.opensky_client import get_flights


def main():
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=int, default=120)
    args = parser.parse_args()
    if args.interval < 60:
        parser.error("Respecter les quotas OpenSky; choisir un intervalle >=60s")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                         "enable.idempotence": True, "acks": "all"})
    delivery = Delivery(producer)
    try:
        while True:
            flights = get_flights()
            for flight in flights:
                flight["mode"] = "live"
                flight["source"] = "opensky"
                delivery.send("aviation.flights.raw", flight["icao24"], flight)
            delivery.confirm()
            print("Positions OpenSky publiees:", len(flights), flush=True)
            if args.once:
                break
            time.sleep(args.interval)
    finally:
        producer.flush(30)


if __name__ == "__main__":
    main()
