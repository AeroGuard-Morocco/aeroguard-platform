"""Create Kafka topics idempotently with bounded startup retries."""
import os
import time
from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = ("aviation.flights.raw", "weather.hourly.raw", "aviation.flights.scored")


def main():
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    config = {"bootstrap.servers": broker}
    if broker == "127.0.0.1:9092":
        config["broker.address.family"] = "v4"
    admin = AdminClient(config)
    topics = None
    for attempt in range(1, 16):
        try:
            topics = set(admin.list_topics(timeout=7).topics)
            break
        except Exception as exc:
            print(f"Kafka indisponible (tentative {attempt}/15): {str(exc)[:100]}", flush=True)
            if attempt == 15:
                raise
            time.sleep(4)
    missing = [NewTopic(t, num_partitions=3, replication_factor=1) for t in TOPICS if t not in topics]
    for topic, future in admin.create_topics(missing).items() if missing else []:
        try:
            future.result(20)
            print("Cree:", topic)
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise RuntimeError(f"Impossible de creer {topic}: {exc}") from exc
    print("Topics Kafka prets:", ", ".join(TOPICS))


if __name__ == "__main__":
    main()
