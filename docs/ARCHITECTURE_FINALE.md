# Architecture AeroGuard Morocco

## Flux et contrats

OpenSky produit des positions dans aviation.flights.raw, indexées par icao24, avec event_ts UTC en secondes et event_id stable dérivé de l’avion et du temps. Open-Meteo produit dans weather.hourly.raw pour les 16 cellules de 1° entre 32 et 36° N et 9 et 5° O. Le produit météo live est une prévision horaire. La coordonnée de cellule utilise le plancher, y compris pour les longitudes négatives.

Le job Flink regroupe par mode et cellule puis recherche l’heure UTC de l’événement. Une météo absente ouvre une attente de 20 s de temps de traitement pour la cellule. À expiration, la position sort avec des indicateurs de correspondance faux si la météo manque encore. Les observations arrivées ensuite ne corrigent pas les sorties passées. L’état précédent par avion ignore les temps identiques ou antérieurs. Une interruption supérieure à 180 s coupe le calcul des dérivées.

Le consommateur de aviation.flights.scored acquitte après les écritures MongoDB. positions_history, predictions et alerts utilisent mode et event_id. positions_current conserve le plus grand event_ts par mode et avion. Le redémarrage du consommateur relève de Compose. Les checkpoints Flink ne constituent pas une sauvegarde durable du cluster local.

Streamlit filtre le mode live sur la source opensky et un âge de 0 à 600 s avant pagination. LIVE_MAX_AGE_S règle la fenêtre. Le contrôle E2E exige strictement moins de 600 s, lit au plus 500 messages récents par partition et compare les positions à la vue exécutée par Streamlit AppTest. La sonde HTTP vérifie séparément le serveur. La réception live, le rejeu historique et la simulation demo restent distincts.

## Historique et apprentissage

Spark 3.5.3, Java 17 et Iceberg utilisent le catalogue Hadoop ag. Les anciennes commandes Delta et replay.simulator appartiennent à une filière distincte. Utiliser scripts.pipeline pour la filière Iceberg. Les archives Readsb et caches météo ou les JSONL normalisés alimentent Bronze. Silver rejette les identifiants et coordonnées invalides et contrôle les valeurs renseignées de vitesse (0–600 m/s) et d’altitude (−1000 à 30000 m). Ces bornes sont des filtres techniques. La jointure gauche conserve les vols sans météo. Gold regroupe les jours échantillonnés par période et cellule et expose aussi les positions au-dessus et en dessous de 7000 m.

Sur la cohorte commune en vol à partir de 7000 m avec météo d’altitude, les variantes A utilisent la cinématique et B ajoute la météo. Le découpage par jours réserve les derniers jours au test. Les régressions prédisent les variations observées exactement 60 s plus tard dans le même segment et la même journée UTC. La persistance prédit une variation nulle. Les métriques portent sur les variations. Le seuil Isolation Forest est le 99e percentile de validation. Ce score ne mesure aucune probabilité d’accident.

Le manifeste stocke version, empreintes SHA-256 et ordre des variables. Le charger uniquement depuis un entraînement de confiance. Le répertoire ml est monté en lecture seule dans les deux services Flink. L’embarquement exige de redémarrer le job après remplacement du bundle. Les modèles statistiques restent expérimentaux.
