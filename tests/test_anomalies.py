import pytest

from lakehouse.spark_session import get_spark_session
from streaming.anomalies import evaluate


def test_signals_boundaries_missing_weather_and_corrections():
    spark = get_spark_session(app_name="test-anomalies", driver_memory="1g")
    try:
        profile = {"version": "test-v1", "thresholds": {
            "ground_speed_mps": 270, "vertical_rate_mps": 18, "wind_at_altitude": 50}}
        data = spark.createDataFrame([
            (1, False, 270., -18., True, 50.),
            (2, False, 271., -19., True, 51.),
            (3, False, 280., None, False, 51.),
            (4, True, 280., 20., True, 51.),
            (5, None, 280., 20., True, 51.),
            (6, False, float("nan"), float("inf"), True, None),
            (7, False, None, 19., None, 60.),
        ], "id INT, on_ground BOOLEAN, ground_speed_mps DOUBLE, vertical_rate_mps DOUBLE, "
           "weather_upper_match BOOLEAN, wind_at_altitude DOUBLE")
        rows = evaluate(data, profile).orderBy("id").collect()
        assert [r.id for r in rows if r.has_signal] == [2, 3, 7]
        assert [s.code for s in rows[1].signals] == [
            "HIGH_GROUND_SPEED", "HIGH_ABS_VERTICAL_RATE", "HIGH_WIND_250HPA"]
        assert rows[1].signals[1].observed == -19
        assert len(rows[2].signals) == len(rows[6].signals) == 1
        from pyspark.sql import functions as F
        corrected = data.filter("id = 2").withColumn("wind_at_altitude", F.lit(45.))
        assert len(evaluate(corrected, profile).first().signals) == 2
    finally:
        spark.stop()


def test_invalid_threshold():
    with pytest.raises(ValueError, match="Seuil invalide"):
        evaluate(None, {"version": "test", "thresholds": {
            "ground_speed_mps": -1, "vertical_rate_mps": 18, "wind_at_altitude": 50}})
