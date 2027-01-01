"""FlyItalyADSB / adsb.lol / OpenSky -> Kafka  aviation.flights.raw (live mode only).

python -m producers.flight_producer --once
python -m producers.flight_producer --interval 240
"""
from __future__ import annotations

import argparse
from producers.delivery import Delivery
import os
import time
from dotenv import load_dotenv
from confluent_kafka import Producer
from producers import adsblol_client


def main(provider=None):
    load_dotenv()
    provider = provider or os.getenv("FLIGHT_PROVIDER", "flyitalyadsb")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=int, default=int(os.getenv('FLIGHT_INTERVAL_S', '10' if provider == 'flyitalyadsb' else '180')))
    args = parser.parse_args()
    if provider == "opensky":
        from producers.opensky_client import get_flights
        minimum = 60
    elif provider == "flyitalyadsb":
        minimum = adsblol_client.FLY_INTERVAL

        def get_flights():
            return adsblol_client.get_flights(args.interval, args.once, flyitaly=True)
    elif provider == "adsb.lol":
        minimum = adsblol_client.MIN_INTERVAL

        def get_flights():
            return adsblol_client.get_flights(args.interval, args.once)
    else:
        parser.error("FLIGHT_PROVIDER: flyitalyadsb, adsb.lol ou opensky")
    if args.interval < minimum:
        parser.error(f"Intervalle minimum {minimum}s")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                         "enable.idempotence": True, "acks": "all"})
    delivery = Delivery(producer)
    try:
        while True:
            flights = get_flights()
            for flight in flights:
                flight["mode"] = "live"
                flight["source"] = provider
                delivery.send("aviation.flights.raw", flight["icao24"], flight)
            delivery.confirm()
            print(f"Positions {provider} publiees:", len(flights), flush=True)
            if args.once:
                break
            time.sleep(args.interval)
    finally:
        producer.flush(30)


if __name__ == "__main__":
    main()
