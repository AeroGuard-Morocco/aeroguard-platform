# Membre 3 — Analyse, Machine Learning et Dashboard

Ce dossier regroupe la partie **Data Science & BI** d'AeroGuard Morocco :
exploration des données enrichies, règles de signalement, modèles comparés **avec et sans météo**,
et tableau de bord Streamlit.

**Question de recherche :** sur les périodes couvertes, l'ajout de variables météo améliore-t-il la détection
de comportements de trajectoire inhabituels, par rapport à la cinématique seule ?

**Réponse courte (données actuelles) :** non, pas de manière mesurable à cette résolution
(cellule météo de 1°, pas horaire, une heure de trafic par mois). Le modèle retenu pour les alertes est
**Isolation Forest A (cinématique seule) + 6 règles**.

---

## 1. Démarrage rapide (4 commandes)

Depuis la racine du dépôt, dans le terminal de VS Code, avec **Python 3.11** (version commune de l'équipe) :

```powershell
py -3.11 -m venv .venv            # Ubuntu WSL2 : python3.11 -m venv .venv
.venv\Scripts\activate            # Ubuntu WSL2 : source .venv/bin/activate
pip install -r requirements-m3.txt
git lfs pull --include="data/processed/history_enriched.jsonl"
```

Puis :

| Étape | Commande | Durée | Résultat |
|---|---|---|---|
| Entraîner et évaluer | `python ml/train.py` | ~30 s | modèles, scores, rapport |
| Ouvrir le dashboard | `streamlit run dashboard/app.py` | — | http://localhost:8501 |
| Lancer les tests | `python -m pytest tests` | ~2 s | 6 tests |
| Voir l'exploration | ouvrir `notebooks/01_exploration.ipynb` | — | graphiques déjà exécutés |

Dans VS Code, les deux premières étapes sont aussi disponibles dans **Exécuter et déboguer (F5)** :
« 1. Entraîner les modèles » puis « 2. Dashboard Streamlit ».

---

## 2. Ce qui a été fait (missions M3 du plan)

| Mission | Livrable | Fichier |
|---|---|---|
| M3.1 Explorer les données | Notebook EDA exécuté, couverture, trous, distributions | `notebooks/01_exploration.ipynb` |
| M3.2 Définir les signalements | 6 règles versionnées (`rules-v1`), seuils configurables | `ml/features.py` |
| M3.3 Comparer les modèles | Isolation Forest A vs B + Random Forest avec/sans météo | `ml/train.py`, `reports/ml_report.md` |
| M3.4 Construire Streamlit | Carte, trafic, alertes, trajectoire, qualité, modèles | `dashboard/app.py` |
| Livraison à M2 | Modèle, empreinte SHA-256, caractéristiques, seuil | `ml/models/model_card.json` |
| M3.5 Recette et déploiement | À faire en semaine 4 : service Streamlit dans le Compose intégré, guide de lancement, captures, vidéo | `docker-compose.yml` |

Les versions sont figées dans `requirements-m3.txt` et testées ensemble sous Python 3.11 :
numpy 1.26 et pandas 2.2 restent compatibles avec PySpark 3.5.3, qui charge le modèle côté M2.

```
ml/features.py          lecture, segments, dérivées, règles (code partagé)
ml/train.py             entraînement + évaluation + rapport (une seule commande)
dashboard/app.py        application Streamlit
notebooks/01_exploration.ipynb
reports/ml_report.md    rapport d'expérience (généré)
reports/ml_metrics.json métriques (généré, lu par le dashboard)
tests/test_features.py  tests des segments et des règles
data/gold/positions_scored.parquet   positions + règles + scores (généré, non versionné)
ml/models/              modèles .joblib + model_card.json (générés, non versionnés)
```

---

## 3. Exploration : ce que disent les données

Source : `data/processed/history_enriched.jsonl` (jointure aérien + météo de M1).

| Constat | Valeur | Conséquence |
|---|---|---|
| Volume | 109 892 positions, 2 869 avions, 7 710 segments | — |
| Couverture | **1 h par mois** (12:00–13:00 UTC le 1er), 2017-01 → 2026-12 | Ce n'est pas une série continue |
| Mois absent | **2018-06** (aucune archive) | Affiché comme absent, jamais interpolé |
| COVID | trafic quasi nul d'avril à octobre 2020 | Visible dans l'onglet Trafic |
| Phase de vol | ~77 % des positions au-dessus de 7 000 m | La zone pilote est surtout **survolée** |
| Météo surface (ERA5) | 98,5 % des positions (absente en 2026-12) | — |
| Météo 250 hPa (GFS) | 0 % avant avril 2021, 100 % ensuite | Cohortes ML à partir de 2021-04 |
| Météo « à l'altitude » | 29 % (écart altitude / 250 hPa ≤ 1 000 m) | Jamais de vent de surface présenté comme vent en croisière |
| Corrélation cinématique × météo | \|r\| ≤ 0,10 partout | Apport attendu faible, à mesurer |
| Variance météo entre les mois | 74 à 98 % pour température, pression et 250 hPa | La météo décrit surtout « quel mois » |
| Artefacts | sauts d'altitude jusqu'à 3 000 m/s, « au sol » à plus de 200 m/s | Traités par les règles de qualité |

Une trajectoire (`segment_id`) est coupée dès que deux positions d'un avion sont séparées de plus de
3 minutes : aucune dérivée n'est calculée entre deux mois.

---

## 4. Règles de signalement (`rules-v1`)

Une valeur manquante ne déclenche jamais une règle. Les seuils sont dans `THRESHOLDS` (`ml/features.py`).

| Règle | Type | Condition | Positions |
|---|---|---|---|
| R1_sol_incoherent | qualité | au sol et (altitude > 500 m ou vitesse > 100 m/s) | 159 |
| R2_taux_vertical_extreme | atypicité | \|taux vertical\| > 20 m/s | 318 |
| R3_saut_altitude | qualité | \|Δaltitude / Δt\| > 60 m/s | 271 |
| R4_vitesse_hors_enveloppe | atypicité | en vol, < 60 m/s au-dessus de 3 000 m ou > 300 m/s | 5 |
| R5_virage_brusque | atypicité | en vol, \|taux de virage\| > 6 °/s | 8 |
| R6_position_ancienne | qualité | âge de la position > 30 s | 1 825 |

---

## 5. Choix des modèles

Les quatre modèles proposés dans le plan ont été construits, mais ils n'ont pas le même rôle :

| Modèle | Rôle | Décision |
|---|---|---|
| **Isolation Forest A** (cinématique) | Détection d'anomalies | ✅ **Retenu pour les alertes** |
| Isolation Forest B (cinématique + météo) | Même chose avec météo | Comparaison (question de recherche) |
| Random Forest avec météo | Altitude / vitesse à la position suivante | Comparaison **chiffrée** (MAE, RMSE, R²) |
| Random Forest sans météo | Référence de prédiction | Comparaison + 2 baselines |

**Pourquoi garder le Random Forest ?** Il n'existe pas d'étiquettes d'anomalies réelles, donc l'Isolation
Forest ne peut être évalué qu'indirectement. La prédiction de la position suivante, elle, a une vérité terrain :
c'est une deuxième mesure, indépendante, de l'apport de la météo.

**Deux choix issus de l'exploration :**

1. **Isolation Forest limité à la phase en route (≥ 7 000 m).** Entraîné sur toutes les phases, le modèle
   signalait surtout des décollages et approches, rares dans une zone de survol mais normaux, et ne
   détectait **aucun** cas synthétique. C'est aussi la phase où la météo à 250 hPa (~10,5 km) a un sens.
   Les phases basses restent couvertes par les règles.
2. **Taux en valeur absolue** (|taux vertical|, |virage|, |accélération|) et `max_samples=2048` : les
   anomalies sont alors isolées d'un seul côté. Combinés au point 1, ces choix font passer la détection des
   cas synthétiques de 0 % à 78 % pour le modèle A.

**Protocole** (respecte le « protocole ML minimal » du plan) :
* même cohorte pour A et B (positions en vol, caractéristiques complètes, météo surface + 250 hPa) ;
* découpage temporel : **train 2021–2023**, **validation 2024**, **test 2025–2026** ;
* seuil d'alerte = 99ᵉ centile des scores de **validation**, jamais appris sur le test ;
* pas d'imputation : une position avec une caractéristique manquante n'est pas notée ;
* cas synthétiques injectés uniquement dans une copie du test, isolés des résultats réels.

---

## 6. Résultats

Source de vérité : `reports/ml_report.md` (régénéré à chaque `python ml/train.py`). Valeurs de la version actuelle :

**Isolation Forest (phase en route)**

| Modèle | Taux de signalement test | Stabilité mensuelle | Détection synthétique |
|---|---|---|---|
| A — cinématique | 0,97 % | ± 0,49 % | **78 %** |
| B — + météo | 0,72 % | ± 0,64 % | 36 % |

| Cas synthétique (100 chacun) | A | B |
|---|---|---|
| chute de vitesse de 30 % en 60 s | 100 % | 51 % |
| virage de 2 °/s en croisière | 100 % | 43 % |
| virage de 4 °/s en croisière | 100 % | 40 % |
| montée/descente de 15 m/s en croisière | 14 % | 8 % |

Les positions signalées **seulement par B** sont des situations météo peu courantes (air très sec à 250 hPa,
humidité médiane 20 % contre 44 %) : B repère une météo rare plutôt qu'une trajectoire inhabituelle.

**Random Forest (position suivante, ≈ 60 s, test 2025–2026)**

| Modèle | MAE altitude (m) | MAE vitesse (m/s) |
|---|---|---|
| Persistance (rien ne change) | 184,3 | 3,13 |
| Physique (taux vertical × Δt) | 43,2 | — |
| RF sans météo | **36,6** | **1,98** |
| RF avec météo | 37,1 | 1,98 |

Le Random Forest bat les baselines, mais la météo n'améliore pas la prédiction. Les variables météo
pèsent 1 % (altitude) et 7 % (vitesse) de l'importance du RF B sans réduire l'erreur : une forêt aléatoire
attribue toujours un peu d'importance à des variables continues, même peu utiles.

**Conclusion :** à cette résolution, la météo n'aide ni à détecter ni à prédire ; elle **dilue** la détection.
Ce résultat est une association mesurée sur des fenêtres d'une heure par mois : il ne démontre ni causalité
météorologique ni prédiction d'accident, et le score n'est pas une probabilité.

---

## 7. Le dashboard

`streamlit run dashboard/app.py`. Barre latérale : mode, période, sources de signalement.

| Onglet | Contenu |
|---|---|
| 🗺️ Carte | Positions d'une fenêtre mensuelle, en rouge les positions signalées |
| 📈 Trafic | Positions et avions par fenêtre (mois absents signalés), compagnies, altitudes |
| 🚨 Alertes | Compteurs par règle / modèle, table avec explication et météo, export CSV |
| 🛩️ Trajectoire | Un segment signalé : carte, profils altitude/vitesse, contexte météo |
| 🌦️ Qualité & météo | Couverture météo par fenêtre, valeurs manquantes, règles |
| 🤖 Modèles | Comparaison A/B, cas synthétiques, MAE, importances, conclusion |

En-tête : dates des données, mode, heure de traitement et indicateurs clés. Le mode **Direct** affiche un état
« sans données » tant que MongoDB (M2) n'est pas alimenté.

---

## 8. Livraison à M2 (Spark Streaming)

`ml/models/model_card.json` contient tout ce qu'il faut pour charger le modèle A dans Spark :

* fichier `isoforest_A.joblib` et son **SHA-256** ;
* liste **ordonnée** des caractéristiques : `altitude_m, velocity_mps, abs_vertical_rate_mps,
  abs_climb_rate_obs_mps, abs_accel_mps2, abs_turn_rate_dps` ;
* prétraitement : aucun (calcul des dérivées depuis la position précédente du même avion, voir
  `add_kinematics`) ;
* valeurs manquantes : position non notée ; périmètre : en vol, altitude ≥ 7 000 m ;
* seuil d'alerte et versions `isoforest-v1` / `rules-v1` ;
* `environment` : versions de Python, scikit-learn, numpy et pandas utilisées. Un fichier `.joblib` doit être
  chargé avec la **même version de scikit-learn** : le plus simple est de relancer `python ml/train.py`
  dans l'environnement Spark.

En streaming, les dérivées exigent de garder la dernière position de chaque avion entre micro-lots.

---

## 9. Dictionnaire des indicateurs

| Indicateur | Définition |
|---|---|
| Positions | nombre d'observations ADS-B dans la période |
| Avions distincts | nombre d'`icao24` distincts |
| Fenêtres présentes | mois ayant au moins une position / mois attendus |
| Météo surface | % de positions avec `weather_surface_match` vrai |
| Météo 250 hPa | % de positions avec `wind_speed_250hPa` renseigné |
| Positions signalées | positions déclenchant au moins une source choisie (règles, IF A, IF B) |
| `climb_rate_obs_mps` | (altitude − altitude précédente) / Δt dans le segment |
| `accel_mps2` | (vitesse − vitesse précédente) / Δt |
| `turn_rate_dps` | variation de route sol ramenée à [−180°, 180°] / Δt |
| `if_A_score` | `-score_samples` de l'Isolation Forest A (plus haut = plus atypique) |
| `if_A_reason` | les 2 caractéristiques les plus éloignées de la médiane d'entraînement |

---

## 10. Limites et suite

* Une heure par mois et une zone pilote (32–36°N, 9–5°W) : les résultats ne couvrent pas tout le trafic marocain.
* Météo au pas de 1° et d'une heure : trop grossière pour décrire la situation d'un vol précis.
* Les seuils des règles et le centile d'alerte sont expérimentaux.
* Suite, selon la répartition du plan :
  * **M3** (déploiement, principal) : ajouter Streamlit au `docker-compose.yml`, guide de lancement, recette, vidéo ;
  * **M2** (Spark et MongoDB, principal) : charger le modèle A dans Spark et alimenter `positions_current` et
    `alerts`, que le mode Direct lira (M3 en support) ;
  * **M1** (Airflow, principal) : planifier `python ml/train.py` dans un DAG.
