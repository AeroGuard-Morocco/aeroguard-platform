"""Flink 1.20 PyFlink: Kafka flights + weather -> ML/rules -> Kafka scored.

Start: docker compose exec flink-jobmanager flink run -py /opt/flink/usrlib/streaming/flink_job.py

Run weather producers BEFORE flight producers in replay, because this is a
cell/hour join with bounded processing-time grace and no retroactive correction.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from streaming.scoring_core import ModelBundle, enrich_event, grid_id, score_flight, utc_hour
from streaming.contracts import valid_input


def flight_key(raw):
    x = json.loads(raw)
    return f"{x['mode']}:{grid_id(x['latitude'],x['longitude'])}"


def weather_key(raw):
    x = json.loads(raw)
    return f"{x['mode']}:{x['grid_id']}"


def plane_key(raw):
    x = json.loads(raw)
    return f"{x['mode']}:{x['icao24']}"


def main():
    # Lazy import lets unit tests import the pure functions without PyFlink installed.
    from pyflink.common import Configuration, Types, WatermarkStrategy
    from pyflink.common.time import Time
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import (
        KafkaSource, KafkaOffsetsInitializer, KafkaSink,
        KafkaRecordSerializationSchema, DeliveryGuarantee,
    )
    from pyflink.datastream.functions import KeyedCoProcessFunction, KeyedProcessFunction
    from pyflink.datastream.state import ListStateDescriptor, MapStateDescriptor, ValueStateDescriptor, StateTtlConfig

    class WeatherJoin(KeyedCoProcessFunction):
        def open(self, runtime_context):
            desc = MapStateDescriptor("weather_by_hour", Types.STRING(), Types.STRING())
            desc.enable_time_to_live(StateTtlConfig.new_builder(
                Time.hours(int(os.getenv("FLINK_WEATHER_TTL_HOURS", "48")))).build())
            self.hours = runtime_context.get_map_state(desc)
            self.pending = runtime_context.get_list_state(ListStateDescriptor("waiting", Types.STRING()))
            self.deadline = runtime_context.get_state(ValueStateDescriptor("release", Types.LONG()))
            self.grace = max(0, int(os.getenv("FLINK_WEATHER_GRACE_MS", "20000")))

        def on_timer(self, timestamp, ctx):
            for raw in self.pending.get():
                x = json.loads(raw)
                value = self.hours.get(utc_hour(x["event_ts"]))
                yield json.dumps(enrich_event(x, json.loads(value) if value else None), allow_nan=False)
            self.pending.clear()
            self.deadline.clear()

        def process_element1(self, raw_flight, ctx):
            try:
                x = json.loads(raw_flight)
                if x["mode"] == "live" and x.get("source") not in ("opensky", "adsb.lol", "flyitalyadsb"):
                    raise ValueError("Invalid live source")
                hour = utc_hour(x["event_ts"])
                value = self.hours.get(hour)
                # Preserve arrival order for the whole cell while waiting.
                deadline = self.deadline.value()
                if self.grace and (not value or deadline is not None):
                    if deadline is None:
                        timers = ctx.timer_service()
                        deadline = timers.current_processing_time() + self.grace
                        self.deadline.update(deadline)
                        timers.register_processing_time_timer(deadline)
                    self.pending.add(raw_flight)
                    return
                meteo = json.loads(value) if value else None
                yield json.dumps(enrich_event(x, meteo), allow_nan=False)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                print("FLIGHT_INVALID", str(exc)[:120], flush=True)

        def process_element2(self, raw_weather, ctx):
            try:
                row = json.loads(raw_weather)
                if row["mode"] == "live" and row.get("source") != "open_meteo":
                    raise ValueError("Invalid live weather")
                hour = row["weather_hour"][:13]
                self.hours.put(hour, json.dumps(row, allow_nan=False))
            except (KeyError, TypeError, ValueError) as exc:
                print("WEATHER_INVALID", str(exc)[:120], flush=True)
            return []

    class FlightScore(KeyedProcessFunction):
        def open(self, runtime_context):
            desc = ValueStateDescriptor("previous_flight", Types.STRING())
            desc.enable_time_to_live(StateTtlConfig.new_builder(
                Time.hours(int(os.getenv("FLINK_AIRCRAFT_TTL_HOURS", "24")))).build())
            self.last = runtime_context.get_state(desc)
            self.models = ModelBundle(os.getenv("AEROGUARD_MODEL_DIR", "/opt/flink/usrlib/ml/models"))
            self.horizon = int(os.getenv("PREDICT_HORIZON_S", "60"))
            if not self.models.models:
                print("Modeles absents: alertes par regles uniquement jusqu'a entrainement et redeploiement", flush=True)

        def process_element(self, raw, ctx):
            try:
                row = json.loads(raw)
                stored = self.last.value()
                previous = json.loads(stored) if stored else None
                if previous and row["event_ts"] <= previous["event_ts"]:
                    return
                scored = score_flight(row, previous, self.models, self.horizon)
                self.last.update(json.dumps(row, allow_nan=False))
                yield json.dumps(scored, allow_nan=False)
            except Exception as exc:
                # Errors in model scoring must be observable in Flink logs.
                raise RuntimeError(f"Flink scoring failed for aircraft: {exc}") from exc

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(int(os.getenv("FLINK_PARALLELISM", "1")))
    env.enable_checkpointing(60000)

    # Connector jar bundled in /opt/flink/lib by Dockerfile.
    # This explicitly registers the connector with the Python job classpath.
    jar = os.getenv("FLINK_KAFKA_JAR", "/opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar")
    env.add_jars("file://" + jar)

    def source(topic, group):
        src = (KafkaSource.builder()
               .set_bootstrap_servers(bootstrap)
               .set_topics(topic)
               .set_group_id(group)
               .set_value_only_deserializer(SimpleStringSchema())
               .set_starting_offsets(KafkaOffsetsInitializer.earliest())
               .build())
        return env.from_source(src, WatermarkStrategy.no_watermarks(), topic,
                               type_info=Types.STRING())

    flight_stream = source("aviation.flights.raw", "aeroguard-flink-flights-v1").filter(valid_input)
    weather_stream = source("weather.hourly.raw", "aeroguard-flink-weather-v1").filter(
        lambda raw: valid_input(raw, weather=True))
    joined = (flight_stream.connect(weather_stream)
              .key_by(flight_key, weather_key, key_type=Types.STRING())
              .process(WeatherJoin(), output_type=Types.STRING()))
    scored = (joined.key_by(plane_key, key_type=Types.STRING())
              .process(FlightScore(), output_type=Types.STRING()))

    sink = (KafkaSink.builder().set_bootstrap_servers(bootstrap)
            .set_record_serializer(
                KafkaRecordSerializationSchema.builder()
                .set_topic("aviation.flights.scored")
                .set_value_serialization_schema(SimpleStringSchema())
                .build())
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build())
    scored.sink_to(sink)
    env.execute("AeroGuard Kafka-Weather-ML-Flink")


if __name__ == "__main__":
    main()
