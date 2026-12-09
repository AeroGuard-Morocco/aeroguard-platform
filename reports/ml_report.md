# Rapport d'expérience ML — AeroGuard Morocco (M3)

Généré automatiquement par `python ml/train.py` le 2026-12-09T19:46:31+00:00 (UTC).

## 1. Cohortes (identiques pour les modèles A et B d'une même expérience)

| Étape | Positions |
|---|---|
| positions | 109892 |
| en_vol | 107133 |
| en_vol_cinematique_complete | 97941 |
| cohorte_meteo_complete (Random Forest) | 75906 |
| phase en route >= 7000 m (Isolation Forest) | 57033 |

| Split | Mois | Isolation Forest | Random Forest |
|---|---|---|---|
| train | 2021-04 -> 2023-12 | 21960 | 29390 |
| validation | 2024-01 -> 2024-12 | 10354 | 14266 |
| test | 2025-01 -> 2026-11 | 24719 | 32250 |

Les variables à 250 hPa n'existent qu'à partir de 2021 : les cohortes commencent donc en 2021. Isolation Forest : phase en route uniquement (altitude ≥ 7 000 m).

## 2. Isolation Forest : A (cinématique) vs B (cinématique + météo)

Seuil = 99e centile des scores de validation (2024). Sans étiquettes réelles, on compare le taux de signalement, sa stabilité mensuelle et la détection de cas synthétiques.

| Modèle | Taux train | Taux validation | Taux test | Taux mensuel test (moy ± écart-type) | Détection synthétique |
|---|---|---|---|---|---|
| A | 1.00% | 1.00% | 0.97% | 0.97% ± 0.49% | 78.50% |
| B | 1.02% | 1.00% | 0.72% | 0.69% ± 0.64% | 35.50% |

| Cas synthétique (test, 100 chacun) | A | B |
|---|---|---|
| chute de vitesse de 30 % en 60 s | 100.00% | 51.00% |
| montée/descente de 15 m/s en croisière | 14.00% | 8.00% |
| virage de 2°/s en croisière | 100.00% | 43.00% |
| virage de 4°/s en croisière | 100.00% | 40.00% |

Recouvrement des signalements sur le test : Jaccard = 0.42 (les deux : 124, seulement A : 116, seulement B : 54).

Météo médiane des positions signalées **seulement par B** vs ensemble du test :

| Variable | Seulement B | Tout le test |
|---|---|---|
| temperature_2m | 16.2 | 20.3 |
| wind_speed_10m | 1.9 | 3.2 |
| pressure_msl | 1018.5 | 1018.2 |
| cloud_cover | 10.0 | 21.0 |
| precipitation | 0.0 | 0.0 |
| temperature_250hPa | -52.0 | -49.0 |
| wind_speed_250hPa | 25.0 | 22.4 |
| relative_humidity_250hPa | 20.0 | 44.0 |

## 3. Random Forest : position suivante (≈ 60 s)

Entraînement 27294 lignes, test 29533 lignes ; 5 sauts d'altitude improbables exclus de la cible. Pas de réglage d'hyperparamètres (valeurs fixes).

**Cible : altitude_next_delta_m**

| Modèle | MAE | RMSE | R² |
|---|---|---|---|
| baseline_persistance | 184.322 | 324.382 | -0.000 |
| baseline_physique_vz_x_dt | 43.154 | 98.622 | 0.908 |
| rf_A | 36.626 | 78.838 | 0.941 |
| rf_B | 37.094 | 78.919 | 0.941 |

Importances (RF B) : vertical_rate_mps 0.920, climb_rate_obs_mps 0.032, altitude_m 0.017, accel_mps2 0.012, velocity_mps 0.005, turn_rate_dps 0.002, wind_speed_10m 0.002, horizon_s 0.002

**Cible : speed_next_delta_mps**

| Modèle | MAE | RMSE | R² |
|---|---|---|---|
| baseline_persistance | 3.129 | 5.939 | -0.003 |
| rf_A | 1.980 | 3.584 | 0.635 |
| rf_B | 1.979 | 3.585 | 0.635 |

Importances (RF B) : climb_rate_obs_mps 0.392, altitude_m 0.298, velocity_mps 0.093, accel_mps2 0.080, vertical_rate_mps 0.040, turn_rate_dps 0.019, wind_speed_250hPa 0.013, wind_speed_10m 0.012

## 4. Lecture

- Ajouter la météo change la MAE d'altitude de -1.3% (positif = amélioration).
- Isolation Forest : A signale 0.97% du test, B 0.72% ; détection synthétique A 78.50% vs B 35.50%.
- Les résultats mesurent une association sur des fenêtres d'une heure par mois ; ils ne démontrent ni causalité météorologique ni prédiction d'accident.
