# J4.4 — Repérage des observations atypiques

Le [profil history-p995-v1](../../configs/anomalies.yaml) décrit la rareté de trois mesures dans le rejeu historique. Il ne permet pas de conclure à un danger, à un incident, ni à une relation causale entre le vent et la trajectoire. Il n’existe pas de vérité terrain annotée dans ce contrôle.

## Choix des seuils

Le 99,5ᵉ percentile est calculé séparément pour chaque mesure éligible avant le 1er janvier 2025 UTC. Les seuils sont figés avant l’évaluation sur 2025–2026. Seule une valeur strictement supérieure déclenche un signal. Les valeurs égales au seuil, fréquentes en météo, expliquent en partie la différence entre le taux observé et 0,5 %.

| Code | Mesure | Seuil en m/s | Condition supplémentaire |
|---|---|---:|---|
| HIGH_GROUND_SPEED | ground_speed_mps | 273,8385412 | Vitesse non négative |
| HIGH_ABS_VERTICAL_RATE | valeur absolue de vertical_rate_mps | 18,6944 | La valeur signée est conservée |
| HIGH_WIND_250HPA | wind_at_altitude | 50,68 | Vent non négatif et weather_upper_match vrai |

Les règles ne considèrent que les positions explicitement en vol et les valeurs finies. Une mesure absente ne déclenche aucun signal pour cette mesure. Les autres règles restent applicables. Le vent retenu est celui du niveau 250 hPa associé par la [jointure Silver](silver_streaming.md). Une même observation météo peut être associée à plusieurs positions. La calibration est pondérée par les positions et ne représente pas une distribution de cellules météo indépendantes.

## Résultats locaux sur Silver enrichie

| Période | Positions | Positions signalées | Vitesse sol | Taux vertical | Vent | Total signaux |
|---|---:|---:|---:|---:|---:|---:|
| Calibration 2017–2024 | 72 784 | 760 | 350 | 345 | 69 | 764 |
| Évaluation 2025–2026 | 37 108 | 636 | 474 | 162 | 1 | 637 |

La vitesse au sol dépasse le seuil dans 350 cas sur 70 262 mesures éligibles pendant la calibration et dans 474 cas sur 36 325 ensuite. Le taux passe de 0,50 % à 1,30 %. Le vent présente 69 dépassements sur 16 594 mesures éligibles, puis 1 sur 15 098. Examiner la couverture temporelle, les modèles météo et la composition du trafic avant de fixer des niveaux de priorité. Ces proportions ne mesurent ni la précision ni le rappel.

## Reproduction

Depuis la racine du dépôt, après la validation J4.3 avec Java 17 et le venv du projet, lancer les deux contrôles.

```bash
env PYTHONPATH=. .venv/bin/python -B tests/validate_anomalies.py
.venv/bin/python -m pytest tests/test_anomalies.py -q
```

Le premier contrôle recalcule les quantiles avec Spark sur la table Delta de test, vérifie les paramètres du profil et affiche les effectifs par période. Il ne modifie aucune table.

La fonction PySpark [evaluate](../../streaming/anomalies.py) conserve une ligne par position et ajoute rule_version, has_signal et signals. Chaque élément de signals contient le code, le champ, la mesure observée et le seuil. Une correction météo peut retirer un signal. Le futur consommateur doit donc réévaluer les positions modifiées, y compris celles dont la liste devient vide. La publication continue et l’écriture des alertes MongoDB restent à intégrer.
