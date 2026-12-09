"""AeroGuard Morocco - M3 : chargement, segments, caracteristiques et regles.

Ce module est partage par l'entrainement (ml/train.py), le notebook EDA et le
dashboard Streamlit. Il ne fait aucun appel reseau.
"""
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
ENRICHED_PATH = ROOT / "data" / "processed" / "history_enriched.jsonl"
SCORED_PATH = ROOT / "data" / "gold" / "positions_scored.parquet"

# Deux positions du meme avion separees de plus de 3 minutes = nouveau segment.
# Les fenetres mensuelles (1 h le 1er du mois) ne sont donc jamais reliees entre elles.
SEGMENT_GAP_S = 180

# Les modeles ne notent que la phase en route (croisiere) : c'est le regime dominant
# de la zone pilote (survols) et celui ou la meteo a 250 hPa (~10,5 km) est pertinente.
# Les phases montee/approche restent couvertes par les regles R1-R6.
CRUISE_MIN_ALTITUDE_M = 7000

# Caracteristiques cinematiques (modele A) : valeur instantanee + variation
# (en valeur absolue) depuis la position precedente du meme segment.
KINEMATIC_FEATURES = [
    "altitude_m",              # altitude barometrique (m)
    "velocity_mps",            # vitesse sol (m/s)
    "abs_vertical_rate_mps",   # |taux vertical declare| (m/s)
    "abs_climb_rate_obs_mps",  # |variation d'altitude observee| / dt (m/s)
    "abs_accel_mps2",          # |variation de vitesse| / dt (m/s2)
    "abs_turn_rate_dps",       # |variation de route sol| / dt (deg/s)
]

# Pour la prediction (Random Forest), le signe compte : on garde les valeurs signees.
SIGNED_KINEMATIC_FEATURES = [
    "altitude_m", "velocity_mps", "vertical_rate_mps",
    "climb_rate_obs_mps", "accel_mps2", "turn_rate_dps",
]

# Variables meteo (modele B = A + meteo). Surface (ERA5) et 250 hPa (GFS, depuis 2021).
WEATHER_FEATURES = [
    "temperature_2m",
    "wind_speed_10m",
    "pressure_msl",
    "cloud_cover",
    "precipitation",
    "temperature_250hPa",
    "wind_speed_250hPa",
    "relative_humidity_250hPa",
]

# ---------------------------------------------------------------------------
# Regles de signalement (M3.2) : versionnees, seuils configurables.
# Les seuils sont experimentaux ; une valeur manquante ne declenche jamais une regle.
# ---------------------------------------------------------------------------
RULES_VERSION = "rules-v1"

THRESHOLDS = {
    "ground_max_altitude_m": 500,
    "ground_max_speed_mps": 100,
    "max_abs_vertical_rate_mps": 20,      # ~3 900 ft/min
    "max_abs_climb_obs_mps": 60,          # saut d'altitude physiquement improbable
    "min_speed_at_altitude_mps": 60,
    "altitude_for_min_speed_m": 3000,
    "max_speed_mps": 300,
    "max_abs_turn_rate_dps": 6,           # 2x un virage standard (3 deg/s)
    "max_position_age_s": 30,
}

RULES = {
    "R1_sol_incoherent": {
        "type": "qualité",
        "description": "Déclaré au sol mais altitude ou vitesse de vol",
        "champs": ["on_ground", "altitude_m", "velocity_mps"],
    },
    "R2_taux_vertical_extreme": {
        "type": "atypicité",
        "description": "Taux vertical déclaré au-delà du seuil",
        "champs": ["vertical_rate_mps"],
    },
    "R3_saut_altitude": {
        "type": "qualité",
        "description": "Variation d'altitude entre deux positions physiquement improbable",
        "champs": ["altitude_m", "event_ts"],
    },
    "R4_vitesse_hors_enveloppe": {
        "type": "atypicité",
        "description": "Vitesse trop faible en altitude ou trop élevée",
        "champs": ["velocity_mps", "altitude_m", "on_ground"],
    },
    "R5_virage_brusque": {
        "type": "atypicité",
        "description": "Taux de virage au-delà du seuil (en vol)",
        "champs": ["heading_deg", "event_ts", "on_ground"],
    },
    "R6_position_ancienne": {
        "type": "qualité",
        "description": "Position transmise trop ancienne au moment de la capture",
        "champs": ["position_age_s"],
    },
}


def load_enriched(path=ENRICHED_PATH):
    """Lit le JSONL enrichi (M1) et ajoute l'horodatage UTC et le mois."""
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(
            f"{path} introuvable. Recuperez les donnees avec : git lfs pull"
        )
    df = pd.read_json(path, lines=True)
    df["ts"] = pd.to_datetime(df["event_ts"], unit="s", utc=True)
    df["month"] = df["ts"].dt.strftime("%Y-%m")
    return df


def add_segments(df, gap_s=SEGMENT_GAP_S):
    """Decoupe chaque avion en segments continus ; segment_id = icao24-debut."""
    df = df.sort_values(["icao24", "event_ts"]).reset_index(drop=True)
    gap = df.groupby("icao24")["event_ts"].diff()
    seg_num = (gap.isna() | (gap > gap_s)).cumsum()
    start = df.groupby(seg_num)["event_ts"].transform("min")
    df["segment_id"] = df["icao24"] + "-" + start.astype(str)
    return df


def add_kinematics(df):
    """Derivees entre deux positions consecutives d'un meme segment."""
    s = df.groupby("segment_id", sort=False)
    dt = s["event_ts"].diff()
    df["dt_prev_s"] = dt
    df["climb_rate_obs_mps"] = s["altitude_m"].diff() / dt
    df["accel_mps2"] = s["velocity_mps"].diff() / dt
    dh = (s["heading_deg"].diff() + 180) % 360 - 180   # -180..180 deg
    df["turn_rate_dps"] = dh / dt
    for col in ("vertical_rate_mps", "climb_rate_obs_mps", "accel_mps2", "turn_rate_dps"):
        df[f"abs_{col}"] = df[col].abs()
    return df


def apply_rules(df, t=THRESHOLDS):
    """Ajoute une colonne booleenne par regle et la liste des regles declenchees."""
    airborne = df["on_ground"] == 0
    flags = {
        "R1_sol_incoherent": (df["on_ground"] == 1) & (
            (df["altitude_m"] > t["ground_max_altitude_m"])
            | (df["velocity_mps"] > t["ground_max_speed_mps"])
        ),
        "R2_taux_vertical_extreme": df["vertical_rate_mps"].abs() > t["max_abs_vertical_rate_mps"],
        "R3_saut_altitude": df["climb_rate_obs_mps"].abs() > t["max_abs_climb_obs_mps"],
        "R4_vitesse_hors_enveloppe": airborne & (
            ((df["velocity_mps"] < t["min_speed_at_altitude_mps"])
             & (df["altitude_m"] > t["altitude_for_min_speed_m"]))
            | (df["velocity_mps"] > t["max_speed_mps"])
        ),
        "R5_virage_brusque": airborne & (df["turn_rate_dps"].abs() > t["max_abs_turn_rate_dps"]),
        "R6_position_ancienne": df["position_age_s"] > t["max_position_age_s"],
    }
    for name, flag in flags.items():
        df[name] = flag.fillna(False).astype(bool)
    names = np.array(list(flags))
    matrix = df[list(flags)].to_numpy()
    df["rules_triggered"] = [", ".join(names[row]) for row in matrix]
    df["rule_alert"] = matrix.any(axis=1)
    df["rules_version"] = RULES_VERSION
    return df


def build_dataset(path=ENRICHED_PATH):
    """Pipeline complet M3 : lecture -> segments -> cinematique -> regles."""
    df = load_enriched(path)
    df = add_segments(df)
    df = add_kinematics(df)
    return apply_rules(df)


def explain(X, center, scale, top_n=2):
    """Pour chaque ligne : les caracteristiques les plus eloignees de la mediane
    d'entrainement (ecart normalise par l'ecart interquartile)."""
    z = ((X - center) / scale).abs().to_numpy()
    order = np.argsort(-z, axis=1)[:, :top_n]
    cols, vals = X.columns.to_numpy(), X.to_numpy()
    return ["; ".join(f"{cols[j]} = {vals[i, j]:.2f} (mediane {center[cols[j]]:.2f})"
                      for j in row) for i, row in enumerate(order)]
