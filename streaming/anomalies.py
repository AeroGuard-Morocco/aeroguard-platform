"""Indicateurs statistiques par position enrichie pour le rejeu historique."""

import math

from pyspark.sql import DataFrame, functions as F

RULES = {
    "ground_speed_mps": "HIGH_GROUND_SPEED",
    "vertical_rate_mps": "HIGH_ABS_VERTICAL_RATE",
    "wind_at_altitude": "HIGH_WIND_250HPA",
}


def metric(name):
    value = F.col(name)
    eligible = (F.col("on_ground").eqNullSafe(False) & value.isNotNull()
                & ~F.isnan(value) & (F.abs(value) < float("inf")))
    if name == "wind_at_altitude":
        eligible = eligible & F.col("weather_upper_match").eqNullSafe(True)
    if name == "vertical_rate_mps":
        value = F.abs(value)
    else:
        eligible = eligible & (value >= 0)
    return F.when(eligible, value)


def evaluate(positions: DataFrame, config: dict) -> DataFrame:
    """Conserver une ligne par position, y compris après retrait d'un signal."""
    thresholds = config["thresholds"]
    if set(thresholds) != set(RULES) or not config["version"].strip():
        raise ValueError("Profil statistique incomplet")
    flags = []
    for name, code in RULES.items():
        limit = thresholds[name]
        if type(limit) not in (int, float) or not math.isfinite(limit) or limit <= 0:
            raise ValueError(f"Seuil invalide pour {name}")
        flags.append(F.when(metric(name) > limit, F.struct(
            F.lit(code).alias("code"), F.lit(name).alias("field"),
            F.col(name).alias("observed"), F.lit(float(limit)).alias("threshold_mps"),
        )))
    return positions.withColumns({
        "rule_version": F.lit(config["version"]),
        "signals": F.array_compact(F.array(*flags)),
    }).withColumn("has_signal", F.size("signals") > 0)
