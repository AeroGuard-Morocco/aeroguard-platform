"""Explicit adsb.lol entry point using the common Kafka producer."""
from producers.flight_producer import main

if __name__ == "__main__":
    main("adsb.lol")
