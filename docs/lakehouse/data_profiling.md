# Task 2.1 — Profilage des données

Profilage validé, réalisé par lecture progressive des trois JSONL avec le Python du venv. Les doublons de lignes ont été recherchés par empreinte du JSON canonique. Les types ci-dessous sont les types effectivement lus dans le JSON, avant tout cast Spark.

## Volumes et clés

| Fichier | Lignes | Champs | Lignes vides / JSON invalides | Clés candidates sans doublon ni null | Doublons de lignes |
|---|---:|---:|---:|---|---:|
| `data/raw/history_normalized.jsonl` | 109 892 | 16 | 0 / 0 | `event_id`, `(icao24, event_ts)`, `(icao24, snapshot_ts)` | 0 |
| `data/processed/history_enriched.jsonl` | 109 892 | 39 | 0 / 0 | Identiques au brut | 0 |
| `data/weather/replay.jsonl` | 46 080 | 21 | 0 / 0 | `(grid_id, weather_hour)`, `(grid_id, weather_hour, mode)` | 0 |

Les deux fichiers aviation ont **2 869 adresses ICAO distinctes**. L’enrichi conserve les 16 champs aviation, leurs valeurs et l’ordre des lignes. Le nombre de doublons éliminés par le normaliseur avant l’export reste inconnu.

## Inventaire des champs

Chaque champ listé est présent sur toutes les lignes de son fichier, soit **0 champ absent (0 %)**. Le taux de `null` utilise le nombre de lignes du fichier comme dénominateur. Les nombres décimaux sont distingués des entiers tels que lus dans le JSON.

### Seize champs communs aux deux fichiers aviation

| Champ | Type observé | Exemple | Nulls dans chacun des fichiers |
|---|---|---|---:|
| `event_id` | texte | `046ace374f7b…` | 0 (0 %) |
| `event_ts` | entier | `1483272068` | 0 (0 %) |
| `icao24` | texte | `407171` | 0 (0 %) |
| `callsign` | texte | `BZE07A` | 0 (0 %) |
| `latitude` | décimal | `34.414078` | 0 (0 %) |
| `longitude` | décimal | `-6.419715` | 0 (0 %) |
| `altitude_m` | décimal ou null | `14935.2` | 2 759 (2,51 %) |
| `geo_altitude_m` | décimal ou null | `14938.8576` | 6 727 (6,12 %) |
| `velocity_mps` | décimal ou null | `214.1630372` | 711 (0,65 %) |
| `vertical_rate_mps` | décimal ou null | `-0.32512` | 3 566 (3,25 %) |
| `heading_deg` | décimal ou null | `214.5` | 1 758 (1,60 %) |
| `on_ground` | booléen ou null | `false` | 209 (0,19 %) |
| `source` | texte | `adsbexchange` | 0 (0 %) |
| `mode` | texte | `replay` | 0 (0 %) |
| `snapshot_ts` | décimal | `1483272068.6` | 0 (0 %) |
| `position_age_s` | décimal | `0.0` | 0 (0 %) |

`callsign` présente **4 003 chaînes vides (3,64 %)** dans chacun des fichiers. Le code confirme les conversions pieds → m, nœuds → m/s et pieds/min → m/s. `heading_deg` reprend la route `track`. Le filtre historique vérifie les coordonnées et accepte un âge de position de 0 à 60 s.

### Seize champs communs à la météo et à l’aviation enrichie

| Champ | Type observé | Exemple | Nulls enrichi | Nulls météo |
|---|---|---|---:|---:|
| `grid_id` | texte | `32:-6` | 0 (0 %) | 0 (0 %) |
| `weather_hour` | texte | `2017-01-01T00` | 0 (0 %) | 0 (0 %) |
| `weather_model` | texte | `era5` | 0 (0 %) | 0 (0 %) |
| `temperature_2m` | décimal ou null | `-2.2` | 1 636 (1,49 %) | 384 (0,83 %) |
| `relative_humidity_2m` | entier ou null | `67` | 1 636 (1,49 %) | 384 (0,83 %) |
| `precipitation` | décimal ou null | `0.0` | 1 636 (1,49 %) | 384 (0,83 %) |
| `wind_speed_10m` | décimal ou null | `1.25` | 1 636 (1,49 %) | 384 (0,83 %) |
| `wind_direction_10m` | entier ou null | `151` | 1 636 (1,49 %) | 384 (0,83 %) |
| `pressure_msl` | décimal ou null | `1026.8` | 1 636 (1,49 %) | 384 (0,83 %) |
| `cloud_cover` | entier ou null | `21` | 1 636 (1,49 %) | 384 (0,83 %) |
| `visibility` | décimal ou null | `24140.0` | 23 758 (21,62 %) | 19 584 (42,50 %) |
| `temperature_250hPa` | décimal ou null | `-50.0` | 23 758 (21,62 %) | 19 584 (42,50 %) |
| `wind_speed_250hPa` | décimal ou null | `35.46` | 23 758 (21,62 %) | 19 584 (42,50 %) |
| `wind_direction_250hPa` | entier ou null | `275` | 23 758 (21,62 %) | 19 584 (42,50 %) |
| `relative_humidity_250hPa` | entier ou null | `33` | 23 758 (21,62 %) | 19 584 (42,50 %) |
| `geopotential_height_250hPa` | décimal ou null | `10666.67` | 23 758 (21,62 %) | 19 584 (42,50 %) |

Le téléchargeur historique demande explicitement °C et m/s. Les unités de l’humidité (%), de la précipitation (mm et fenêtre horaire), de la pression (hPa), des directions (degrés), de la nébulosité (%), de la visibilité (m) et de la hauteur géopotentielle (m géopotentiels) restent des hypothèses à confirmer. GFS fournit `visibility` avec les champs à 250 hPa, sans niveau indiqué pour la visibilité.

### Sept champs supplémentaires de l’aviation enrichie

| Champ | Type observé | Exemple | Nulls |
|---|---|---|---:|
| `weather_fetched_ts` | entier | `1796564727` | 0 (0 %) |
| `weather_surface_match` | booléen | `true` | 0 (0 %) |
| `weather_upper_match` | booléen | `false` | 0 (0 %) |
| `weather_altitude_gap_m` | décimal ou null | `140.4` | 30 176 (27,46 %) |
| `wind_at_altitude` | décimal ou null | `26.68` | 78 200 (71,16 %) |
| `temperature_at_altitude` | décimal ou null | `-50.5` | 78 200 (71,16 %) |
| `wind_direction_at_altitude` | entier ou null | `271` | 78 200 (71,16 %) |
| `humidity_at_altitude` | entier ou null | `24` | 78 200 (71,16 %) |

### Cinq champs supplémentaires du fichier météo

| Champ | Type observé | Exemple | Nulls |
|---|---|---|---:|
| `mode` | texte | `replay` | 0 (0 %) |
| `source` | texte | `open_meteo` | 0 (0 %) |
| `surface_model` | texte ou null | `era5` | 384 (0,83 %) |
| `upper_model` | texte ou null | `gfs_seamless` | 19 584 (42,50 %) |
| `fetched_ts` | entier | `1796564716` | 0 (0 %) |

## Périodes et emprise

| Donnée | Format et période observés |
|---|---|
| `event_ts`, brut et enrichi | Secondes Unix entières, du 2017-01-01 12:01:08 au 2026-12-01 12:58:59 UTC. 119 dates, toutes le premier jour du mois. Juin 2018 est absent. 1 465 observations à 11 h, 108 422 à 12 h et 5 à 13 h UTC. |
| `snapshot_ts`, brut et enrichi | Secondes Unix fractionnaires, du 2017-01-01 12:01:08.600 au 2026-12-01 12:58:59.001 UTC. |
| `weather_hour`, enrichi | `YYYY-MM-DDTHH` UTC, de 2017-01-01T12 à 2026-12-01T12, 204 heures distinctes et 2 353 couples cellule–heure. |
| `weather_hour`, météo | Même format, de 2017-01-01T00 à 2026-12-01T23, 120 dates de 24 heures par cellule et 2 880 heures distinctes. |
| `fetched_ts`, météo | Secondes Unix, le 2026-12-06 de 13:45:16 à 14:40:41 UTC. |
| `weather_fetched_ts`, enrichi | Secondes Unix, le 2026-12-06 de 13:45:21 à 14:40:41 UTC. |
| Coordonnées aviation | Latitudes 32,000241° à 35,999963°. Longitudes −8,999989° à −5,000153°. Le filtre historique par défaut est `[32, 36) × [−9, −5)`. Le client Live soumet 32/36/−9/−5 à OpenSky. |
| Grille météo | 16 cellules, indices de latitude 32 à 35 et de longitude −9 à −6. Les centres nominaux de requête sont 32,5 à 35,5° N et −8,5 à −5,5°. Le fichier conserve l’identifiant de cellule. |

## Couverture météo

| Indicateur | Météo, sur 46 080 lignes | Enrichi, sur 109 892 positions |
|---|---:|---:|
| Couple cellule–heure retrouvé | 46 080 couples de référence | 109 892 (100 %), sur 2 353 couples distincts |
| Sept champs de surface ERA5 | 45 696 (99,17 %) | 108 256 (98,51 %) |
| Cinq champs à 250 hPa, avec visibilité également disponible | 26 496 (57,50 %) | 86 134 (78,38 %) |
| ERA5 et GFS | 26 112 (56,67 %) | 84 498 (76,89 %) |
| ERA5 seul | 19 584 (42,50 %) | 23 758 (21,62 %) |
| GFS seul | 384 (0,83 %) | 1 636 (1,49 %) |
| Écart entre altitude géométrique et hauteur géopotentielle calculable | — | 79 716 (72,54 %) |
| Correspondance altitude retenue | — | 31 692 (28,84 %) |

Le brut aviation ne porte aucune mesure météo. Les 51 dates ERA5 seules vont de janvier 2017 à mars 2021. Le 1er décembre 2026 contient uniquement GFS. Ces résultats sont cohérents avec la date de début GFS du 23 mars 2021 et les délais de publication codés (six jours ERA5 et deux jours GFS). La couverture en altitude concerne un seul niveau, 250 hPa. La tolérance par défaut du script est de 1 000 m. Le lot ne consigne pas la valeur appliquée.

Points observés à examiner avec le Membre 1. Juin 2018 est absent de l’aviation, 3,64 % des indicatifs sont vides et 299 positions marquées au sol possèdent aussi une altitude géométrique. Ce dernier cas appelle une revue de la sémantique du marqueur historique `alt_baro='ground'`. Les absences de météo dépendent du modèle et de la date. Elles n’indiquent pas un défaut de la position aérienne.

## Producteurs et configuration observés

| Élément | Observation |
|---|---|
| Kafka aviation | `aviation.flights.raw` est le seul topic publié par le code. Clé `icao24`, objet JSON plat par position, idempotence activée et `acks=all`. Aucun en-tête applicatif ni version de schéma émis. |
| OpenSky | 13 champs émis, soit les 16 du brut aviation sans `source`, `snapshot_ts` et `position_age_s`. `event_ts` vient de `s[3]`, le temps de position. `last_contact` n’est pas publié. Les stats Live ne sont pas mesurées. |
| Rejeu et météo | Aucun producteur Kafka Replay ou Open-Meteo trouvé. Les clients météo écrivent des JSONL et le script d’enrichissement joint les fichiers hors ligne. |
| README et Compose | Le README présente l’architecture cible. Le Compose expose Kafka sur `localhost:9092` et `kafka:19092` selon le réseau, sans déclaration explicite des topics applicatifs. |
