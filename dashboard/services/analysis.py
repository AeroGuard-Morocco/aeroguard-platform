"""Pure analytic labels and computations shared by views and tests."""
RULES = {
    "VERTICAL_RATE_REVIEW": ("Variation verticale inhabituelle", "|taux vertical déclaré| > 20 m/s"),
    "ALTITUDE_JUMP_REVIEW": ("Saut d’altitude", "|variation observée par seconde| > 60 m/s"),
    "SPEED_REVIEW": ("Vitesse atypique en vol", "vitesse > 300 m/s ou vitesse < 60 m/s au-dessus de 3 000 m"),
    "TURN_RATE_REVIEW": ("Changement rapide de direction", "|rotation en vol| > 6 °/s"),
    "GROUND_INCONSISTENT": ("Incohérence au sol", "état au sol et altitude > 500 m ou vitesse > 100 m/s"),
    "STALE_POSITION": ("Position ancienne à la collecte", "âge indiqué par la source > 30 s"),
    "ML_STATISTICAL_OUTLIER": ("Observation statistiquement atypique", "score supérieur au seuil de validation"),
    "DEMO_VERTICAL_RATE": ("Exemple synthétique de variation verticale", "scénario fictif"),
}


def codes(row):
    result = list(row.get("rules_triggered") or [])
    if row.get("alert_type") and row["alert_type"] not in result:
        result.append(row["alert_type"])
    if row.get("anomaly_flag") and "ML_STATISTICAL_OUTLIER" not in result:
        result.append("ML_STATISTICAL_OUTLIER")
    return result


def explain(code):
    return RULES.get(code, (code, "seuil non documenté"))


def target_time(row):
    horizon = row.get("prediction_horizon_s")
    return row["event_ts"] + horizon if horizon and horizon > 0 else None


def prediction_table(records, observations):
    observed = {(r.get("source"), r["icao24"], r["event_ts"]): r for r in observations}
    output = []
    for p in records:
        target = target_time(p)
        actual = observed.get((p.get("source"), p["icao24"], target), {})
        entry = dict(p)
        entry["target_ts"] = target
        for k in ("altitude_m", "velocity_mps"):
            prediction, measurement = p.get("predicted_"+k), actual.get(k)
            entry["future_observed_"+k] = measurement
            entry["error_"+k] = prediction - measurement if None not in (prediction, measurement) else None
        output.append(entry)
    return output
