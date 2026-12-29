# Évaluation à 60 s

iceberg-ml-20261228T223015Z

109891 lignes Gold, 8889 observations dans la cohorte test commune.
Les erreurs portent sur les variations à 60 s. La persistance prédit une variation nulle.

| Variation | Variante | Effectif | MAE | RMSE | R² | RMSE persistance | Gain RMSE |
|---|---|---:|---:|---:|---:|---:|---:|
| altitude (m) | A | 6159 | 22.902 | 62.365 | 0.907 | 204.667 | 69.53 % |
| altitude (m) | B | 6159 | 22.784 | 62.314 | 0.907 | 204.667 | 69.55 % |
| velocity (m/s) | A | 6159 | 1.291 | 2.221 | 0.086 | 2.336 | 4.92 % |
| velocity (m/s) | B | 6159 | 1.259 | 2.197 | 0.106 | 2.336 | 5.95 % |

## Isolation Forest

Scores non supervises sans labels reels d'incident; ce ne sont pas des probabilites de danger.

- A signale 80 observations sur 8889 (0.90%).
- B signale 48 observations sur 8889 (0.54%).

## Valeurs absentes dans l’échantillon Gold

- abs_accel_mps2 — 8592
- abs_climb_rate_obs_mps — 10346
- abs_turn_rate_dps — 9507
- abs_vertical_rate_mps — 3566
- accel_mps2 — 8592
- altitude_m — 2759
- altitude_next_delta_m — 10346
- climb_rate_obs_mps — 10346
- cloud_cover — 1636
- horizon_s — 7710
- on_ground — 209
- precipitation — 1636
- pressure_msl — 1636
- relative_humidity_250hPa — 23757
- speed_next_delta_mps — 8592
- temperature_250hPa — 23757
- temperature_2m — 1636
- turn_rate_dps — 9507
- velocity_mps — 711
- vertical_rate_mps — 3566
- wind_speed_10m — 1636
- wind_speed_250hPa — 23757
